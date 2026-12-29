// Copyright 2026, Shiguredo Inc.
// SPDX-License-Identifier: Apache-2.0

//! PostgreSQL 接続の tokio I/O 実装。
//!
//! sans I/O な状態機械 (内部実装) に対し、TCP/TLS/Unix ドメインソケット
//! 接続、タイムアウト、読み書きを行う。

mod tls;

use crate::batch::Batch;
use crate::converters::Value;
use crate::error::{Error, Result};
use shiguredo_postgres::connection::{AuthState, Connection as InnerConnection};

// 以下は sans I/O 実装 (shiguredo_postgres) から再エクスポートした型。
// 利用者は shiguredo_tokio_postgres クレートだけに依存すればよい。
// ドキュメントは sans I/O 実装側のものが引き継がれる。
pub use shiguredo_postgres::connection::{
    ChannelBinding, ConnectOptions, Notification, PreparedStatement, QueryResult, RequireAuth,
    SslMode, TargetSessionAttrs, TlsVersion,
};
use std::collections::HashMap;
use std::future::poll_fn;
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::net::{TcpStream, UnixStream};
use tokio::time::timeout;
use tokio_rustls::TlsConnector;

/// キャンセル要求後の後始末に許す時間。
const CANCEL_RECOVERY_TIMEOUT: Duration = Duration::from_secs(5);

/// 送信メッセージを 1 回の write にまとめる上限。
///
/// これを超えるメッセージ (COPY データなど) はコピーせず直接書き込む。
const WRITE_COALESCE_LIMIT: usize = 64 * 1024;

/// [`Connection::copy_in`] が 1 つの CopyData に載せるデータの最大バイト数。
const COPY_IN_CHUNK_SIZE: usize = 64 * 1024;

/// 受信用のバッファの大きさ。1 回の read で受け取る最大バイト数になる。
///
/// 受信したバイト列は分割のされ方によらず同じフレーム列に組み立てられるため、
/// この値はプロトコルの正しさに影響せず、read の回数だけを左右する。
const READ_BUFFER_SIZE: usize = 4 * 1024;

/// 最後に同期が確認された後のワイヤー状態。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WirePhase {
    Idle,
    Writing,
    Reading,
    Recovering,
    Rows,
    CopyIn,
    CopyInFinished,
    CopyOut,
    CopyOutFinished,
}

/// 応答待ちで中断された要求から復帰できるかどうか。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Interruption {
    /// キャンセルして同期を確認できれば、接続を再利用できる。
    Recoverable,
    /// 文の準備。Parse が成功する前にキャンセルできた場合だけ再利用できる。
    ///
    /// Parse が成功していた場合は、サーバーに残った文を追跡できないため接続を閉じる。
    Prepare,
    /// 復帰させない。文の解放、バッチ、COPY が該当する。
    Unrecoverable,
}

/// キャッシュする文と最終使用順。
struct CachedStatement {
    statement: PreparedStatement,
    last_used: u64,
}

/// 自動準備した文を特定するキー。
///
/// 同じ SQL でもパラメーターの型 OID が異なれば別の文になる。
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct StatementKey {
    sql: String,
    parameter_oids: Vec<u32>,
}

impl StatementKey {
    fn new(sql: &str, parameter_oids: &[u32]) -> Self {
        Self {
            sql: sql.to_string(),
            parameter_oids: parameter_oids.to_vec(),
        }
    }
}

/// 接続の状態を表すストリーム。
enum ConnectionStream {
    Plain(TcpStream),
    Tls(Box<tokio_rustls::client::TlsStream<TcpStream>>),
    Unix(UnixStream),
}

/// キャンセル要求の接続先。
#[derive(Debug, Clone, Copy)]
enum CancelTarget {
    /// TCP 接続。TLS を使うかどうかも保持する。
    Tcp {
        /// 元の接続が確立したピアのアドレス。
        addr: std::net::SocketAddr,
        /// 元の接続が TLS を使っていたかどうか。
        tls: bool,
    },
    /// Unix ドメインソケット。接続先は [`ConnectOptions`] から求める。
    Unix,
}

/// 実行中のクエリをキャンセルするためのトークン。
///
/// 元の接続から独立して保持でき、別のタスクから実行中のクエリをキャンセルできる。
/// キャンセル要求は新しい接続で送るため、元の接続を借りたままでも使える。
/// 対象のクエリは元の接続側でエラーになる。
///
/// トークンは [`Connection::cancel_token`] で作る。
/// 接続が閉じた後にキャンセルしても、サーバーは対象のバックエンドを
/// 見つけられないため何も起きない。
#[derive(Clone)]
pub struct CancelToken {
    options: ConnectOptions,
    target: CancelTarget,
    process_id: u32,
    secret_key: u32,
}

impl std::fmt::Debug for CancelToken {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // キャンセル鍵はバックエンドを操作できる秘密であるため、出力に含めない。
        formatter
            .debug_struct("CancelToken")
            .field("target", &self.target)
            .field("process_id", &self.process_id)
            .finish_non_exhaustive()
    }
}

impl CancelToken {
    /// キャンセル要求を送信する。
    ///
    /// 元の接続と同じピアへ接続し、同じ TLS の設定でハンドシェイクする。
    /// 平文への降格は行わない。
    /// サーバーが接続を閉じるまで待ち、応答本文が届いた場合はエラーを返す。
    /// 接続の確立からサーバーの切断までに `connect_timeout` を適用する。
    pub async fn cancel(&self) -> Result<()> {
        tokio::time::timeout(self.options.connect_timeout, self.cancel_inner())
            .await
            .map_err(|_| Error::operational("Timed out sending the cancel request"))?
    }

    /// `cancel` の本体。全体のタイムアウトは呼び出し側で適用する。
    async fn cancel_inner(&self) -> Result<()> {
        fn io_error(error: io::Error) -> Error {
            Error::operational(format!("Cancel request transport failed: {error}"))
        }
        // DNS を引き直さず、元の接続と同じピアへ接続する。
        let mut stream = match self.target {
            CancelTarget::Tcp { addr, tls } => {
                let mut plain = TcpStream::connect(addr).await.map_err(io_error)?;
                // libpq と同じく、キャンセル要求の接続にも同じ TCP の設定を使う。
                configure_tcp(&plain, &self.options)?;
                if tls {
                    plain
                        .write_all(&crate::protocol::ssl_request_message())
                        .await
                        .map_err(io_error)?;
                    if plain.read_u8().await.map_err(io_error)? != b'S' {
                        return Err(Error::operational(
                            "Server rejected TLS for the cancel request",
                        ));
                    }
                    establish_tls(plain, &self.options).await?
                } else {
                    ConnectionStream::Plain(plain)
                }
            }
            CancelTarget::Unix => {
                connect_target(&ConnectTarget::unix(&self.options), &self.options).await?
            }
        };
        let message = crate::protocol::cancel_request_message(self.process_id, self.secret_key);
        stream
            .write_all_and_flush(&message)
            .await
            .map_err(io_error)?;
        // キャンセル専用接続に応答の本文はない。EOF は処理済みを表すが、
        // 対象クエリにキャンセルが効いたかまでは分からない。
        // rustls は close_notify なしの EOF を UnexpectedEof にするため、
        // どちらもサーバーが接続を閉じたものとして扱う。
        match stream.read(&mut [0]).await {
            Ok(0) => {}
            Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => {}
            Err(error) => return Err(io_error(error)),
            Ok(_) => {
                return Err(Error::operational(
                    "Unexpected response to the cancel request",
                ));
            }
        }
        Ok(())
    }
}

/// OAuth トークンプロバイダ。
///
/// 認証フロー中にトークンが拒否されたときに新しいトークンを返す。
/// プール内で接続が別タスクに渡されるため `Send` である必要がある。
type OAuthTokenProvider = Box<
    dyn FnMut() -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<String>> + Send>>
        + Send,
>;

/// 書き込み側で進める操作。
#[derive(Debug, Clone, Copy)]
enum WriteOperation<'a> {
    /// データを書き込む。
    Write(&'a [u8]),
    /// ストリーム内のバッファを書き出す。
    Flush,
}

impl WriteOperation<'_> {
    /// エラーメッセージに使う操作名。
    fn name(self) -> &'static str {
        match self {
            Self::Write(_) => "write",
            Self::Flush => "flush",
        }
    }
}

/// 書き込み側の操作を 1 回進めた結果。
#[derive(Debug, Clone, Copy)]
enum WriteProgress {
    /// 書き込めたバイト数。
    Written(usize),
    /// ストリーム内のバッファを書き出し終えた。
    Flushed,
    /// 書き込みを待つ間に受信したバイト数。
    Received(usize),
    /// 受信側が閉じたか、受信に失敗した。
    ReceiveClosed,
}

/// ストリームの種類によらず、書き込み側の操作を 1 回試みる。
fn poll_write_operation<S: AsyncWrite>(
    stream: Pin<&mut S>,
    cx: &mut Context<'_>,
    operation: WriteOperation<'_>,
) -> Poll<io::Result<WriteProgress>> {
    match operation {
        WriteOperation::Write(data) => stream.poll_write(cx, data).map_ok(WriteProgress::Written),
        WriteOperation::Flush => stream.poll_flush(cx).map_ok(|()| WriteProgress::Flushed),
    }
}

impl ConnectionStream {
    async fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        match self {
            Self::Plain(s) => s.read(buf).await,
            Self::Tls(s) => s.read(buf).await,
            Self::Unix(s) => s.read(buf).await,
        }
    }

    /// 受信を挟まずにデータをすべて書き込み、ストリーム内のバッファを書き出す。
    ///
    /// 応答の本文がないキャンセル要求の送信に使う。
    async fn write_all_and_flush(&mut self, data: &[u8]) -> io::Result<()> {
        match self {
            Self::Plain(s) => {
                s.write_all(data).await?;
                s.flush().await
            }
            Self::Tls(s) => {
                s.write_all(data).await?;
                s.flush().await
            }
            Self::Unix(s) => {
                s.write_all(data).await?;
                s.flush().await
            }
        }
    }

    /// 受信を 1 回試みる。
    fn poll_read(
        &mut self,
        cx: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match self {
            Self::Plain(s) => Pin::new(s).poll_read(cx, buffer),
            Self::Tls(s) => Pin::new(s.as_mut()).poll_read(cx, buffer),
            Self::Unix(s) => Pin::new(s).poll_read(cx, buffer),
        }
    }

    /// 書き込み側の操作を 1 回試みる。
    fn poll_write_operation(
        &mut self,
        cx: &mut Context<'_>,
        operation: WriteOperation<'_>,
    ) -> Poll<io::Result<WriteProgress>> {
        match self {
            Self::Plain(s) => poll_write_operation(Pin::new(s), cx, operation),
            Self::Tls(s) => poll_write_operation(Pin::new(s.as_mut()), cx, operation),
            Self::Unix(s) => poll_write_operation(Pin::new(s), cx, operation),
        }
    }

    /// 書き込み側の操作を 1 回進める。
    ///
    /// `receive_buffer` を渡した場合は、書き込みが進まない間に届いたデータを受信する。
    /// サーバーは応答を書き切れなくなると要求を読まなくなる。大きな要求を書いている間に
    /// 応答を読まないと、双方が相手の読み取りを待ったまま止まるため、書き込みを優先しつつ
    /// 書き込めない間だけ受信する。
    ///
    /// 受信したデータは `WriteProgress::Received` としてすぐに返すため、この Future を
    /// 途中で破棄しても受信済みのデータは失われない。
    async fn write_or_receive(
        &mut self,
        operation: WriteOperation<'_>,
        mut receive_buffer: Option<&mut [u8]>,
    ) -> io::Result<WriteProgress> {
        poll_fn(|cx| {
            if let Poll::Ready(result) = self.poll_write_operation(cx, operation) {
                return Poll::Ready(result);
            }
            let Some(buffer) = receive_buffer.as_deref_mut() else {
                return Poll::Pending;
            };
            let mut read_buffer = ReadBuf::new(buffer);
            match self.poll_read(cx, &mut read_buffer) {
                Poll::Ready(Ok(())) if read_buffer.filled().is_empty() => {
                    Poll::Ready(Ok(WriteProgress::ReceiveClosed))
                }
                Poll::Ready(Ok(())) => {
                    Poll::Ready(Ok(WriteProgress::Received(read_buffer.filled().len())))
                }
                // 受信の失敗は書き込みの失敗として扱わない。切断は続く書き込みか、
                // 応答を読む段階の受信が報告する。
                Poll::Ready(Err(_)) => Poll::Ready(Ok(WriteProgress::ReceiveClosed)),
                Poll::Pending => Poll::Pending,
            }
        })
        .await
    }

    async fn shutdown(&mut self) -> std::io::Result<()> {
        match self {
            Self::Plain(s) => s.shutdown().await,
            Self::Tls(s) => s.shutdown().await,
            Self::Unix(s) => s.shutdown().await,
        }
    }
}

/// PostgreSQL 接続。
pub struct Connection {
    inner: InnerConnection,
    stream: Option<ConnectionStream>,
    /// 受信ごとのヒープ確保を避けるため、接続内で使い回す。
    read_buffer: Box<[u8; READ_BUFFER_SIZE]>,
    /// 送信キューをまとめて書き込むためのバッファ。接続内で使い回す。
    write_buffer: Vec<u8>,
    /// 自動準備した文のみをキャッシュする。明示的に準備した文は利用者が管理する。
    statement_cache: HashMap<StatementKey, CachedStatement>,
    statement_clock: u64,
    phase: WirePhase,
    /// 現在の要求を送信する直前に観測した同期応答の番号。
    request_ready_sequence: u64,
    /// 現在の要求が応答待ちで中断された場合に、復帰できるかどうか。
    request_interruption: Interruption,
    /// トランザクションが commit / rollback されずに破棄されたかどうか。
    ///
    /// 次の要求を送る前にロールバックする。
    transaction_dirty: bool,
    /// `next_row` で逐次取得している結果セットの列情報。
    ///
    /// 行ごとに複製しないよう最初の行で作って共有し、新しい要求の送信時に捨てる。
    stream_fields: Option<Arc<[crate::protocol::FieldDescription]>>,
}

impl Connection {
    /// 新規接続を確立する。
    ///
    /// TCP または Unix ドメインソケット接続、TLS ネゴシエーション (必要な場合)、
    /// 認証、ReadyForQuery の受信までを行う。
    ///
    /// `target_session_attrs` が設定されている場合は、認証後にサーバーの属性を確認し、
    /// 条件に合わない候補は飛ばして次のアドレスを試す。名前解決で複数のアドレスが
    /// 見つかった場合は、この設定を明示しなければエラーにする。
    ///
    /// `host` が `/` で始まる場合は Unix ドメインソケットとして扱う。
    /// ソケットファイルは libpq と同じく `<host>/.s.PGSQL.<port>` になる。
    /// Unix ドメインソケットは `SslMode::Disabled` を明示して使う。
    /// TCP の既定は証明書と接続先の名前を検証する TLS で、平文には切り替えない。
    ///
    /// `ConnectOptions::oauth_token` のトークンをサーバーが拒否した場合は
    /// `OperationalError` を返す。拒否されたときにトークンを取り直すには
    /// [`Connection::connect_with_oauth`] を使う。
    pub async fn connect(options: ConnectOptions) -> Result<Self> {
        Self::connect_inner(options, None).await
    }

    /// 新規接続を確立する (OAuth トークンプロバイダ付き)。
    ///
    /// サーバーが OAuth 認証 (OAUTHBEARER) を要求し、トークンが拒否された
    /// 場合に `token_provider` から新しいトークンを取得して
    /// 接続をやり直す。トークンの再取得は、解決したアドレスをまたいで最大 3 回まで。
    ///
    /// `token_provider` は呼び出されるたびに新しいトークンを返す。
    /// 初回のトークンは `ConnectOptions::oauth_token` に設定する。
    /// `token_provider` が返したエラーは、そのまま呼び出し側へ返す。
    /// `connect_timeout` はアドレスごとに適用し、同じアドレスへの張り直しと
    /// `target_session_attrs` の検証もその期限に含める。
    /// 期限切れで次のアドレスへ進む場合は、最後に取得したトークンから続ける。
    pub async fn connect_with_oauth<F, Fut>(
        options: ConnectOptions,
        mut token_provider: F,
    ) -> Result<Self>
    where
        F: FnMut() -> Fut + Send + 'static,
        Fut: std::future::Future<Output = Result<String>> + Send + 'static,
    {
        // 認証フローで使い回せるように Box 化する。
        let mut provider: OAuthTokenProvider = Box::new(move || Box::pin(token_provider()));
        Self::connect_inner(options, Some(&mut provider)).await
    }

    /// 接続を確立し、認証を完了させる。
    ///
    /// `token_provider` が `None` の場合、サーバーに拒否された OAuth トークンは取り直さない。
    async fn connect_inner(
        options: ConnectOptions,
        token_provider: Option<&mut OAuthTokenProvider>,
    ) -> Result<Self> {
        // 名前解決やソケットの接続より先に、設定の誤りを返す。
        options.validate()?;
        let connect_timeout = options.connect_timeout;
        let targets = timeout(connect_timeout, resolve_targets(&options))
            .await
            .map_err(|_| {
                timed_out(
                    &format_args!("{:?} port {}", options.host, options.port),
                    connect_timeout,
                )
            })??;
        Self::connect_targets(&options, targets, token_provider).await
    }

    /// 宛先を順に試し、最初に認証まで完了した接続を返す。
    async fn connect_targets(
        options: &ConnectOptions,
        targets: Vec<ConnectTarget>,
        mut token_provider: Option<&mut OAuthTokenProvider>,
    ) -> Result<Self> {
        ensure_target_session_attrs_for_targets(options, targets.len())?;
        let connect_timeout = options.connect_timeout;
        // PostgreSQL 19 文書 §32.1.2 Parameter Key Words の connect_timeout と同じく、
        // 期限は宛先ごとに適用し、ソケットの接続から認証の完了までを 1 つの期限で数える
        // (src/interfaces/libpq/fe-connect.c の pqConnectDBComplete)。
        // 名前が複数のアドレスに解決される場合、到達できない宛先と期限内に応答しない宛先は
        // 飛ばして次を試す。全体を 1 つの期限で包むと、先頭の宛先が応答しないだけで
        // 期限を使い切り、到達できる宛先を試せない。サーバーが返した認証の失敗などは、
        // 宛先を変えても結果が変わらないため、その場で返す。
        // 将来この数え方が変わった場合はここを見直す。
        // トークンの再取得の回数と最後に取得したトークンは、宛先をまたいで持ち越す。
        // 宛先ごとに戻すと、回数の上限が宛先の数だけ増え、拒否済みのトークンから
        // やり直すことになる。
        // `prefer-standby` は、まずスタンバイだけを対象にした 1 回目の試行を行い、
        // すべての候補が条件に合わなければ 2 回目に属性を検証せず接続する。
        let mut oauth = OAuthRetry::default();
        let mut last_error = None;
        let passes = if options.target_session_attrs == Some(TargetSessionAttrs::PreferStandby) {
            2
        } else {
            1
        };
        for pass in 0..passes {
            for target in &targets {
                let attempt = Self::establish(
                    options,
                    target,
                    token_provider.as_deref_mut(),
                    &mut oauth,
                    pass,
                );
                match timeout(connect_timeout, attempt).await {
                    Ok(Ok(conn)) => return Ok(conn),
                    Ok(Err(EstablishError::Unreachable(error))) => {
                        tracing::debug!(target_address = %target, error = %error, "Connection target is unreachable");
                        last_error = Some(error);
                    }
                    Ok(Err(EstablishError::Failed(error))) => return Err(error),
                    Ok(Err(EstablishError::TargetSessionAttrs(error))) => {
                        tracing::debug!(
                            target_address = %target,
                            error = %error,
                            "Connection target does not satisfy target_session_attrs"
                        );
                        last_error = Some(error);
                    }
                    Err(_) => {
                        tracing::debug!(target_address = %target, "Connection target timed out");
                        last_error = Some(timed_out(target, connect_timeout));
                    }
                }
            }
        }
        // 宛先は 1 つ以上あるため、ここへ来るのは最後の宛先が失敗した場合だけである。
        Err(last_error.unwrap_or_else(|| Error::internal("No connection target was attempted")))
    }

    /// 1 つの宛先に接続し、認証を完了させる。時間は呼び出し側が制限する。
    async fn establish(
        options: &ConnectOptions,
        target: &ConnectTarget,
        token_provider: Option<&mut OAuthTokenProvider>,
        oauth: &mut OAuthRetry,
        pass: u8,
    ) -> std::result::Result<Self, EstablishError> {
        let stream = connect_target(target, options)
            .await
            .map_err(EstablishError::Unreachable)?;
        // 前の宛先でトークンを取り直していれば、そのトークンで認証する。
        let options = match &oauth.token {
            Some(token) => ConnectOptions {
                oauth_token: Some(token.clone()),
                ..options.clone()
            },
            None => options.clone(),
        };
        let inner = InnerConnection::connect(options).map_err(EstablishError::Failed)?;
        let mut conn = Self {
            inner,
            stream: Some(stream),
            read_buffer: Box::new([0; READ_BUFFER_SIZE]),
            write_buffer: Vec::new(),
            statement_cache: HashMap::new(),
            statement_clock: 0,
            phase: WirePhase::Idle,
            request_ready_sequence: 0,
            request_interruption: Interruption::Unrecoverable,
            transaction_dirty: false,
            stream_fields: None,
        };

        conn.authenticate(target, token_provider, oauth)
            .await
            .map_err(EstablishError::Failed)?;

        // target_session_attrs が指定されている場合は、認証後にサーバーの属性を確認する。
        // 条件に合わない候補は接続を閉じ、次の宛先を試す。
        if let Some(attrs) =
            target_session_attrs_for_pass(conn.inner.options().target_session_attrs, pass)
            && let Err(error) = conn.validate_target_session_attrs(attrs).await
        {
            let _ = conn.close().await;
            return Err(EstablishError::TargetSessionAttrs(error));
        }

        tracing::info!(
            port = conn.inner.options().port,
            server_version = conn.inner.server_version().unwrap_or("unknown"),
            backend_pid = conn.inner.backend_process_id(),
            "Connected to PostgreSQL server"
        );
        Ok(conn)
    }

    /// OAuth トークンの再取得の上限回数。
    const MAX_OAUTH_RETRIES: u32 = 3;

    /// 認証フローを実行する。
    ///
    /// sans I/O の状態機械と連携して、
    /// SSL 要求 → TLS アップグレード → スタートアップ →
    /// 認証 → ReadyForQuery まで進める。
    ///
    /// OAuth 認証でトークンが拒否された場合は `token_provider` から
    /// 新しいトークンを取得して接続をやり直す。
    /// 張り直しは、最初の接続と同じ宛先 `target` に対して行う。
    /// 全体のタイムアウトは呼び出し側で適用する。
    async fn authenticate(
        &mut self,
        target: &ConnectTarget,
        mut token_provider: Option<&mut OAuthTokenProvider>,
        oauth: &mut OAuthRetry,
    ) -> Result<()> {
        loop {
            match self.authenticate_attempt().await {
                Ok(()) => return Ok(()),
                Err(Error::NeedOAuthToken) => {
                    // プロバイダがなければ、拒否されたトークンに代わるものを用意できない。
                    let Some(provider) = token_provider.as_deref_mut() else {
                        return Err(Error::operational("Server rejected the OAuth token"));
                    };
                    oauth.attempts += 1;
                    if oauth.attempts > Self::MAX_OAUTH_RETRIES {
                        return Err(Error::operational(format!(
                            "OAuth authentication failed after {} attempts",
                            Self::MAX_OAUTH_RETRIES + 1
                        )));
                    }
                    // プロバイダのエラーは利用者が返したものなので、原因を失わないようそのまま返す。
                    let token = provider().await?;
                    tracing::debug!(
                        attempt = oauth.attempts,
                        "OAuth token rejected, retrying with a new token"
                    );
                    oauth.token = Some(token.clone());
                    // サーバーは同一接続での再認証を受け付けないため
                    // (RFC 7628 では kvsep 応答のみ)、接続を張り直す。
                    let mut options = self.inner.options().clone();
                    options.oauth_token = Some(token);
                    let stream = connect_target(target, &options).await?;
                    self.inner = InnerConnection::connect(options)?;
                    self.stream = Some(stream);
                }
                Err(e) => return Err(e),
            }
        }
    }

    /// 接続先のセッション属性を検証する。
    ///
    /// 認証と起動が完了した接続に対して、`target_session_attrs` の条件を確認する。
    /// 条件に合わない場合は運用エラーを返し、呼び出し側は接続を閉じて次の候補を試す。
    async fn validate_target_session_attrs(&mut self, attrs: TargetSessionAttrs) -> Result<()> {
        match attrs {
            TargetSessionAttrs::Any => Ok(()),
            TargetSessionAttrs::PreferStandby => Err(Error::internal(
                "target_session_attrs=prefer-standby was not resolved to a connection pass",
            )),
            TargetSessionAttrs::ReadWrite | TargetSessionAttrs::ReadOnly => {
                let value = self
                    .simple_query_single_value("SHOW transaction_read_only")
                    .await?;
                let read_only = match value {
                    Value::Text(value) => value,
                    other => {
                        return Err(Error::internal(format!(
                            "Unexpected transaction_read_only value: {other:?}"
                        )));
                    }
                };
                match (attrs, read_only.as_str()) {
                    (TargetSessionAttrs::ReadWrite, "off")
                    | (TargetSessionAttrs::ReadOnly, "on") => Ok(()),
                    (TargetSessionAttrs::ReadWrite, "on") => Err(Error::operational(
                        "target_session_attrs=read-write requires a read-write server, but transaction_read_only is on",
                    )),
                    (TargetSessionAttrs::ReadOnly, "off") => Err(Error::operational(
                        "target_session_attrs=read-only requires a read-only server, but transaction_read_only is off",
                    )),
                    (_, other) => Err(Error::internal(format!(
                        "Unexpected transaction_read_only value: {other:?}"
                    ))),
                }
            }
            TargetSessionAttrs::Primary | TargetSessionAttrs::Standby => {
                let in_recovery = match self
                    .simple_query_single_value("SELECT pg_is_in_recovery()")
                    .await?
                {
                    Value::Bool(value) => value,
                    other => {
                        return Err(Error::internal(format!(
                            "Unexpected pg_is_in_recovery() value: {other:?}"
                        )));
                    }
                };
                match (attrs, in_recovery) {
                    (TargetSessionAttrs::Primary, false) | (TargetSessionAttrs::Standby, true) => {
                        Ok(())
                    }
                    (TargetSessionAttrs::Primary, true) => Err(Error::operational(
                        "target_session_attrs=primary requires a primary server, but pg_is_in_recovery() is true",
                    )),
                    (TargetSessionAttrs::Standby, false) => Err(Error::operational(
                        "target_session_attrs=standby requires a standby server, but pg_is_in_recovery() is false",
                    )),
                    _ => Err(Error::internal(
                        "Unexpected target_session_attrs validation state",
                    )),
                }
            }
        }
    }

    /// 固定の SQL を単純クエリプロトコルで実行し、1 行 1 列の値を取り出す。
    async fn simple_query_single_value(&mut self, sql: &str) -> Result<Value> {
        self.query(sql, false).await?;
        let (_, rows) = self.take_result_rows()?;
        let mut rows = rows.into_iter();
        let row = rows
            .next()
            .ok_or_else(|| Error::internal("Session attribute query returned no rows"))?;
        if rows.next().is_some() {
            return Err(Error::internal(
                "Session attribute query returned multiple rows",
            ));
        }
        let mut values = row.into_iter();
        let value = values
            .next()
            .ok_or_else(|| Error::internal("Session attribute query returned no columns"))?;
        if values.next().is_some() {
            return Err(Error::internal(
                "Session attribute query returned multiple columns",
            ));
        }
        Ok(value)
    }

    /// 認証を 1 回試行する。
    async fn authenticate_attempt(&mut self) -> Result<()> {
        let mut state = self.inner.request_authentication_start()?;
        let mut ssl_response = self.inner.options().ssl_mode != SslMode::Disabled;
        loop {
            match state {
                AuthState::NeedRead => {
                    // 1 回の read で複数メッセージが届いた場合に備え、
                    // 受信キューが空のときだけ読み込む。
                    if self.inner.is_recv_queue_empty() {
                        if ssl_response {
                            // PostgreSQL 19 文書 §54.2.10 (将来変更される可能性がある)。
                            // TLS ハンドシェイク前の平文を認証応答に混ぜない。
                            self.pump_read_limited(1).await?;
                        } else {
                            self.pump_read().await?;
                        }
                    }
                    ssl_response = false;
                    state = self.inner.request_authentication_continue()?;
                }
                AuthState::Send => {
                    // TLS への切り替え前に平文を読み過ぎないよう、認証中は書き込みだけを行う。
                    self.pump_write(false).await?;
                    state = AuthState::NeedRead;
                }
                AuthState::Success => return Ok(()),
            }
            if self.inner.needs_tls_upgrade() {
                self.upgrade_to_tls().await?;
                self.inner.set_secure(true);
                match channel_binding_data(
                    self.stream
                        .as_ref()
                        .ok_or_else(|| Error::interface("No stream after TLS upgrade"))?,
                    self.inner.options().channel_binding,
                ) {
                    Ok(data) => self.inner.set_channel_binding_data(data),
                    Err(error)
                        if self.inner.options().channel_binding != ChannelBinding::Require =>
                    {
                        // Prefer では、証明書の署名アルゴリズムなどからハッシュを
                        // 計算できない場合に通常の SCRAM-SHA-256 へフォールバックする。
                        tracing::debug!(
                            error = %error,
                            "Channel binding data is unavailable; continuing without channel binding"
                        );
                        self.inner.set_channel_binding_data(None);
                    }
                    Err(error) => return Err(error),
                }
                state = self.inner.request_authentication_send_startup()?;
            }
        }
    }

    /// 平文ストリームを TLS ストリームにアップグレードする。
    async fn upgrade_to_tls(&mut self) -> Result<()> {
        let stream = self
            .stream
            .take()
            .ok_or_else(|| Error::interface("No stream to upgrade"))?;
        let plain = match stream {
            ConnectionStream::Plain(s) => s,
            ConnectionStream::Tls(_) => {
                return Err(Error::interface("Already TLS"));
            }
            ConnectionStream::Unix(_) => {
                return Err(Error::interface(
                    "TLS upgrade is not supported on Unix domain sockets",
                ));
            }
        };

        self.stream = Some(establish_tls(plain, self.inner.options()).await?);
        Ok(())
    }

    /// 送信キューの内容をすべて書き込む。
    ///
    /// 拡張クエリでは Bind / Describe / Execute / Sync を別メッセージとして
    /// 積むため、そのまま書くと 1 クエリで 4 回の write が発生する。
    /// 小さなメッセージは 1 回の write にまとめ、システムコールを減らす。
    /// フレームの境界はバイト列に埋め込まれているため、書き込みの分割・結合は
    /// 受信側の走査結果を変えない。
    ///
    /// `receive_while_blocked` が真の場合は、書き込めない間に届いた応答を
    /// 受信キューへ移す。認証中は TLS への切り替え前のデータを読み過ぎないよう
    /// 偽を渡す。
    async fn pump_write(&mut self, receive_while_blocked: bool) -> Result<()> {
        self.write_buffer.clear();
        while let Some(data) = self.inner.pop_send_queue() {
            // 大きなメッセージ (COPY データなど) はコピーせず、そのまま書く。
            if data.len() >= WRITE_COALESCE_LIMIT {
                self.flush_write_buffer(receive_while_blocked).await?;
                self.write_all(&data, receive_while_blocked).await?;
                continue;
            }
            if self.write_buffer.len() + data.len() > WRITE_COALESCE_LIMIT {
                self.flush_write_buffer(receive_while_blocked).await?;
            }
            self.write_buffer.extend_from_slice(&data);
        }
        self.flush_write_buffer(receive_while_blocked).await?;
        self.flush(receive_while_blocked).await
    }

    /// まとめた送信バッファを書き出す。
    async fn flush_write_buffer(&mut self, receive_while_blocked: bool) -> Result<()> {
        if self.write_buffer.is_empty() {
            return Ok(());
        }
        // self を可変借用したままバッファを渡せないため、一度取り出して戻す。
        // 容量はそのまま残るので、次の要求で確保し直さない。
        let mut buffer = std::mem::take(&mut self.write_buffer);
        let result = self.write_all(&buffer, receive_while_blocked).await;
        buffer.clear();
        self.write_buffer = buffer;
        result
    }

    /// サーバーからデータを読み込み、内部の受信バッファに供給する。
    ///
    /// 受信バッファに完全なメッセージが蓄積されるまで繰り返し読み込む。
    async fn pump_read(&mut self) -> Result<()> {
        self.pump_read_limited(self.read_buffer.len()).await
    }

    async fn pump_read_limited(&mut self, limit: usize) -> Result<()> {
        loop {
            let read = match self.stream.as_mut() {
                Some(stream) => stream.read(&mut self.read_buffer[..limit]).await,
                None => return Err(Error::interface("No stream available")),
            };
            let n = match read {
                Ok(0) => {
                    self.force_close();
                    return Err(Error::operational(
                        "Lost connection to PostgreSQL server during query",
                    ));
                }
                Ok(n) => n,
                Err(e) => {
                    self.force_close();
                    return Err(Error::operational(format!(
                        "Lost connection to PostgreSQL server during query ({})",
                        e
                    )));
                }
            };
            tracing::debug!(n, "pump_read received");
            let added = match self.inner.feed_bytes(&self.read_buffer[..n]) {
                Ok(added) => added,
                Err(error) => {
                    self.force_close();
                    return Err(error);
                }
            };
            if added > 0 {
                break;
            }
        }
        Ok(())
    }

    /// データをすべて書き込む。
    async fn write_all(&mut self, data: &[u8], receive_while_blocked: bool) -> Result<()> {
        let mut written = 0;
        // 受信側が閉じた後は受信を試みない。
        let mut receive = receive_while_blocked;
        while written < data.len() {
            let operation = WriteOperation::Write(&data[written..]);
            match self.write_step(operation, &mut receive).await? {
                WriteProgress::Written(0) => {
                    self.force_close();
                    return Err(Error::operational(
                        "Failed to write to PostgreSQL server (no bytes were accepted)",
                    ));
                }
                WriteProgress::Written(n) => written += n,
                WriteProgress::Flushed
                | WriteProgress::Received(_)
                | WriteProgress::ReceiveClosed => {}
            }
        }
        Ok(())
    }

    /// ストリーム内のバッファを書き出す。
    async fn flush(&mut self, receive_while_blocked: bool) -> Result<()> {
        let mut receive = receive_while_blocked;
        loop {
            if let WriteProgress::Flushed =
                self.write_step(WriteOperation::Flush, &mut receive).await?
            {
                return Ok(());
            }
        }
    }

    /// 書き込み側の操作を 1 回進め、その間に受信したデータを受信キューへ移す。
    ///
    /// 受信側が閉じた場合は `receive` を偽にして、以後の受信をやめる。
    async fn write_step(
        &mut self,
        operation: WriteOperation<'_>,
        receive: &mut bool,
    ) -> Result<WriteProgress> {
        let Some(stream) = self.stream.as_mut() else {
            return Err(Error::interface("No stream available"));
        };
        let receive_buffer = receive.then_some(&mut self.read_buffer[..]);
        let progress = match stream.write_or_receive(operation, receive_buffer).await {
            Ok(progress) => progress,
            Err(error) => {
                self.force_close();
                return Err(Error::operational(format!(
                    "Failed to {} to PostgreSQL server ({error})",
                    operation.name()
                )));
            }
        };
        match progress {
            WriteProgress::Received(n) => {
                tracing::debug!(n, "Received while writing");
                if let Err(error) = self.inner.feed_bytes(&self.read_buffer[..n]) {
                    self.force_close();
                    return Err(error);
                }
            }
            WriteProgress::ReceiveClosed => *receive = false,
            WriteProgress::Written(_) | WriteProgress::Flushed => {}
        }
        Ok(progress)
    }

    /// 新しい要求を始める。ストリーム行の読み残しだけは安全に回収できる。
    ///
    /// 終了が確認されないまま破棄されたトランザクションが残っている場合は、
    /// 要求を送る前にロールバックする。
    pub(crate) async fn ensure_idle(&mut self) -> Result<()> {
        if !self.is_open() {
            return Err(Error::interface("Connection is closed"));
        }
        match self.phase {
            WirePhase::Idle => {}
            WirePhase::Rows => self.finish_rows().await?,
            WirePhase::CopyIn
            | WirePhase::CopyInFinished
            | WirePhase::CopyOut
            | WirePhase::CopyOutFinished => {
                return Err(Error::interface("COPY is still in progress"));
            }
            WirePhase::Writing | WirePhase::Reading | WirePhase::Recovering => {
                self.force_close();
                return Err(Error::interface(
                    "Connection was interrupted before synchronization",
                ));
            }
        }
        if self.transaction_dirty {
            self.rollback_abandoned_transaction().await?;
        }
        Ok(())
    }

    /// 終了が確認されないまま破棄されたトランザクションをロールバックする。
    ///
    /// 破棄されたトランザクションを開いたまま次の文を実行すると、その文は
    /// 利用者が捨てたトランザクションの中で実行され、後のロールバックで黙って失われる。
    /// 同期済みのアイドル状態で呼ぶこと。
    async fn rollback_abandoned_transaction(&mut self) -> Result<()> {
        // 先に記録を消し、ここで送る ROLLBACK が再びこの処理に入らないようにする。
        self.transaction_dirty = false;
        if self.transaction_status() == crate::constants::transaction_status::IDLE {
            // サーバーが既にトランザクションを閉じている。
            return Ok(());
        }
        tracing::debug!("Rolling back abandoned transaction");
        self.inner.send_query("ROLLBACK")?;
        self.write_request(Interruption::Unrecoverable).await?;
        let result = self.read_query_result(false).await;
        self.finish_response(result, WirePhase::Idle).await?;
        if self.transaction_status() != crate::constants::transaction_status::IDLE {
            self.force_close();
            return Err(Error::internal("Connection is not idle after rollback"));
        }
        Ok(())
    }

    /// 要求をキューに積んでから、最初の await より先に書き込み中と記録する。
    async fn start_request<F>(&mut self, interruption: Interruption, send: F) -> Result<()>
    where
        F: FnOnce(&mut InnerConnection) -> Result<()>,
    {
        self.ensure_idle().await?;
        send(&mut self.inner)?;
        self.write_request(interruption).await
    }

    /// 新しい要求の同期番号を記録して送信する。
    async fn write_request(&mut self, interruption: Interruption) -> Result<()> {
        self.request_ready_sequence = self.inner.ready_sequence();
        self.request_interruption = interruption;
        // 逐次取得の列情報は要求ごとに異なるため、前の要求のものを使わない。
        self.stream_fields = None;
        self.write_pending().await
    }

    /// 新しい要求または継続中の COPY フレームを書き切る。
    async fn write_pending(&mut self) -> Result<()> {
        self.phase = WirePhase::Writing;
        self.pump_write(true).await?;
        self.phase = WirePhase::Reading;
        Ok(())
    }

    fn saw_ready(&self) -> bool {
        self.request_ready_sequence != self.inner.ready_sequence()
    }

    /// 未読の応答を捨て、現在の要求に対応する ReadyForQuery を確認する。
    async fn recover_ready(&mut self) -> Result<()> {
        self.phase = WirePhase::Recovering;
        if !self.saw_ready() {
            self.read_until(InnerConnection::drain_to_ready).await?;
        }
        if !self.saw_ready() {
            return Err(Error::internal("Missing ReadyForQuery during recovery"));
        }
        self.phase = WirePhase::Idle;
        Ok(())
    }

    /// 結果を公開する前に、同期済みか明示的に継続可能な段階かを確定する。
    async fn finish_response<T>(
        &mut self,
        result: Result<T>,
        continuation: WirePhase,
    ) -> Result<T> {
        if self.saw_ready() {
            self.phase = WirePhase::Idle;
            return result;
        }
        match result {
            Ok(value) if continuation != WirePhase::Idle => {
                self.phase = continuation;
                Ok(value)
            }
            Ok(_) => {
                self.force_close();
                Err(Error::internal("Missing ReadyForQuery after response"))
            }
            Err(error) => {
                // 正常なサーバーエラーには同期応答が続く。ローカルエラーでは
                // プロトコル上の位置を確定できないため、この接続を閉じる。
                if error.code().is_none_or(str::is_empty) || self.recover_ready().await.is_err() {
                    self.force_close();
                }
                Err(error)
            }
        }
    }

    fn require_phase(&self, expected: WirePhase) -> Result<()> {
        if !self.is_open() {
            return Err(Error::interface("Connection is closed"));
        }
        if self.phase != expected {
            return Err(Error::interface(
                "Operation is not valid in the current connection state",
            ));
        }
        Ok(())
    }

    /// 読み込みが `NeedMoreData` で中断した場合は受信してから再試行する。
    async fn read_until<T, F>(&mut self, read: F) -> Result<T>
    where
        F: Fn(&mut InnerConnection) -> Result<T>,
    {
        loop {
            match read(&mut self.inner) {
                Ok(value) => return Ok(value),
                Err(Error::NeedMoreData) => self.pump_read().await?,
                Err(e) => return Err(e),
            }
        }
    }

    /// 結果セットを読み込む。
    async fn read_query_result(&mut self, unbuffered: bool) -> Result<i64> {
        loop {
            match self.inner.read_query_result(unbuffered) {
                Ok(affected) => return Ok(affected),
                Err(Error::NeedMoreData) => self.pump_read().await?,
                Err(e) => return Err(e),
            }
        }
    }

    /// クエリを実行する (単純クエリプロトコル)。
    pub async fn query(&mut self, sql: &str, unbuffered: bool) -> Result<i64> {
        tracing::debug!(unbuffered, "Executing query");
        self.start_request(Interruption::Recoverable, |inner| inner.send_query(sql))
            .await?;
        self.finish_query(unbuffered).await
    }

    /// バッファード結果の完了、または最初の行セットの読み出し開始を確定する。
    async fn finish_query(&mut self, unbuffered: bool) -> Result<i64> {
        let result = self.read_query_result(unbuffered).await;
        let continuation = if unbuffered {
            WirePhase::Rows
        } else {
            WirePhase::Idle
        };
        self.finish_response(result, continuation).await
    }

    /// パラメーター付きクエリを実行する (拡張クエリプロトコル)。
    ///
    /// 自動準備する文は `statement_cache_capacity` 件まで保持する。
    /// 容量が 0 の場合は `execute_uncached` と同じ動作になる。
    /// キャッシュ済みの文が Bind 完了前に失効し、接続が同期済みかつ
    /// トランザクション外であれば、一度だけ再準備して実行する。
    /// トランザクション内では、失敗したトランザクションの中で再実行できないため
    /// エラーを返す。失効した文はキャッシュから外すので、ロールバック後の実行で
    /// 準備し直される。
    pub async fn execute(&mut self, sql: &str, args: &[Value], unbuffered: bool) -> Result<i64> {
        self.execute_with_types(sql, &[], args, unbuffered).await
    }

    /// パラメーターの型 OID を明示してクエリを実行する (拡張クエリプロトコル)。
    ///
    /// `$1` の型が SQL の文脈だけでは決まらない場合に使う。
    /// `parameter_oids` の要素数は `args` の要素数と一致する必要がある。
    /// 同じ SQL でも型 OID が異なる場合は別の文としてキャッシュする。
    pub async fn execute_typed(
        &mut self,
        sql: &str,
        parameter_oids: &[u32],
        args: &[Value],
        unbuffered: bool,
    ) -> Result<i64> {
        self.execute_with_types(sql, parameter_oids, args, unbuffered)
            .await
    }

    /// 型 OID の指定を伴う実行の本体。
    async fn execute_with_types(
        &mut self,
        sql: &str,
        parameter_oids: &[u32],
        args: &[Value],
        unbuffered: bool,
    ) -> Result<i64> {
        if !parameter_oids.is_empty() && parameter_oids.len() != args.len() {
            return Err(Error::interface(format!(
                "Parameter type count mismatch: expected {}, got {}",
                args.len(),
                parameter_oids.len()
            )));
        }
        if self.inner.options().statement_cache_capacity == 0 {
            if parameter_oids.is_empty() {
                return self.execute_uncached(sql, args, unbuffered).await;
            }
            return self
                .execute_uncached_typed(sql, parameter_oids, args, unbuffered)
                .await;
        }
        let key = StatementKey::new(sql, parameter_oids);
        self.ensure_idle().await?;
        self.cache_statement(&key, args.len()).await?;
        let result = self.execute_cached(&key, args, unbuffered).await;
        let invalidated_before_execution = result.as_ref().err().is_some_and(|error| {
            matches!(error.code(), Some("26000" | "0A000")) && !self.inner.bind_complete_seen()
        });
        if !invalidated_before_execution || !self.is_open() || self.phase != WirePhase::Idle {
            return result;
        }
        // 失効した文をキャッシュに残すと、同じ SQL が以後も同じ文名で失敗し続ける。
        // PostgreSQL 19 文書 §54.2.3 (Extended Query) のとおり、Close は存在しない文名に
        // 対してもエラーにならない。サーバー実装 src/backend/tcop/postgres.c の Close の
        // 処理は、失敗したトランザクションの中でも文を破棄する。将来この扱いが変わる
        // 可能性がある。
        if self.transaction_status() != crate::constants::transaction_status::IDLE {
            // 失敗したトランザクションの中では再実行できない。文を外すだけにして、
            // 呼び出し元には元のエラーを返す。
            if let Err(error) = self.evict_statement(&key).await {
                tracing::warn!(error = %error, "Failed to evict an invalidated statement");
            }
            return result;
        }
        self.evict_statement(&key).await?;
        self.cache_statement(&key, args.len()).await?;
        self.execute_cached(&key, args, unbuffered).await
    }

    /// 名前付きステートメントを作らず、パースから実行までを 1 往復で送信する。
    ///
    /// 既存のキャッシュを参照せず、実行結果もキャッシュに追加しない。
    pub async fn execute_uncached(
        &mut self,
        sql: &str,
        args: &[Value],
        unbuffered: bool,
    ) -> Result<i64> {
        self.start_request(Interruption::Recoverable, |inner| {
            inner.send_execute(sql, args)
        })
        .await?;
        self.finish_query(unbuffered).await
    }

    /// パラメーターの型 OID を明示し、キャッシュを使わずに実行する。
    pub async fn execute_uncached_typed(
        &mut self,
        sql: &str,
        parameter_oids: &[u32],
        args: &[Value],
        unbuffered: bool,
    ) -> Result<i64> {
        self.start_request(Interruption::Recoverable, |inner| {
            inner.send_execute_typed(sql, parameter_oids, args)
        })
        .await?;
        self.finish_query(unbuffered).await
    }

    /// クエリを実行し、ちょうど 1 行を取得する。
    ///
    /// 0 行または 2 行以上を返した場合はエラーになる。
    /// 0 行を許す場合は [`Connection::query_opt`] を使う。
    pub async fn query_one(&mut self, sql: &str, args: &[Value]) -> Result<crate::row::Row> {
        self.execute(sql, args, false).await?;
        let (fields, rows) = self.take_result_rows()?;
        let count = rows.len();
        match count {
            1 => Ok(crate::row::Row::new(
                fields.into(),
                rows.into_iter()
                    .next()
                    .expect("Rows has exactly one element as checked above"),
            )),
            0 => Err(Error::interface("Query returned no rows")),
            _ => Err(Error::interface(format!(
                "Query returned {count} rows but exactly one was expected"
            ))),
        }
    }

    /// クエリを実行し、0 行または 1 行を取得する。
    ///
    /// 2 行以上を返した場合はエラーになる。
    pub async fn query_opt(
        &mut self,
        sql: &str,
        args: &[Value],
    ) -> Result<Option<crate::row::Row>> {
        self.execute(sql, args, false).await?;
        let (fields, rows) = self.take_result_rows()?;
        let count = rows.len();
        match count {
            0 => Ok(None),
            1 => Ok(Some(crate::row::Row::new(
                fields.into(),
                rows.into_iter()
                    .next()
                    .expect("Rows has exactly one element as checked above"),
            ))),
            _ => Err(Error::interface(format!(
                "Query returned {count} rows but at most one was expected"
            ))),
        }
    }

    /// クエリを実行し、すべての行を取得する。
    ///
    /// 結果をすべて受信してから返す。行数を検査する場合は [`Connection::query_one`] か
    /// [`Connection::query_opt`] を使う。大きな結果を 1 行ずつ処理する場合は、
    /// `unbuffered = true` で実行して [`Connection::next_row`] を使う。
    pub async fn query_all(&mut self, sql: &str, args: &[Value]) -> Result<Vec<crate::row::Row>> {
        self.execute(sql, args, false).await?;
        let (fields, rows) = self.take_result_rows()?;
        // 列の情報は行ごとに複製せず、同じ結果セットの行で共有する。
        let fields: Arc<[crate::protocol::FieldDescription]> = fields.into();
        Ok(rows
            .into_iter()
            .map(|values| crate::row::Row::new(Arc::clone(&fields), values))
            .collect())
    }

    /// 実行済みの結果セットを取り出し、フィールドと行に分ける。
    fn take_result_rows(
        &mut self,
    ) -> Result<(Vec<crate::protocol::FieldDescription>, Vec<Vec<Value>>)> {
        let result = self
            .inner
            .take_result()
            .ok_or_else(|| Error::internal("Query result is not available"))?;
        Ok((result.fields, result.rows))
    }

    /// 利用者が管理するステートメントを準備する。
    ///
    /// 文は作成元の接続に属する。不要になった文は `deallocate` で解放する。
    ///
    /// プレースホルダーは 65,535 個まで使える。それを超える文は Bind で引数を送れず、
    /// 実行できない。サーバーは個数を表せない応答を返すため、応答を解釈できずに
    /// `Error::InternalError` を返して接続を閉じる。
    pub async fn prepare(&mut self, sql: &str) -> Result<PreparedStatement> {
        self.start_request(Interruption::Prepare, |inner| inner.send_prepare(sql))
            .await?;
        let result = self.read_until(InnerConnection::read_prepare_result).await;
        if result.is_err() && self.inner.parse_complete_seen() {
            // Parse が成功していても、メタデータを確定できなかった文は管理できない。
            self.force_close();
            return result;
        }
        self.finish_response(result, WirePhase::Idle).await
    }

    /// パラメーターの型 OID を明示してステートメントを準備する。
    ///
    /// 型 OID の 0 は未指定を表し、そのパラメーターの型はサーバーが推論する。
    /// SQL のパラメーターより少ない数だけ指定した場合、残りも未指定として扱う。
    /// 指定した型 OID とサーバーが返した型 OID が異なる場合はエラーになり、接続を閉じる。
    pub async fn prepare_typed(
        &mut self,
        sql: &str,
        parameter_oids: &[u32],
    ) -> Result<PreparedStatement> {
        self.start_request(Interruption::Prepare, |inner| {
            inner.send_prepare_typed(sql, parameter_oids)
        })
        .await?;
        let result = self.read_until(InnerConnection::read_prepare_result).await;
        let result = match result {
            // 指定した型だけ、サーバーが返した型と一致するか確認する。
            // 指定がないパラメーターはサーバーが推論した型をそのまま使う。
            Ok(statement) if !requested_types_match(parameter_oids, statement.parameter_oids()) => {
                // 指定と異なる型で準備された文は、呼び出し側の期待と一致しない。
                let error = Error::interface(format!(
                    "Prepared statement parameter types differ from the requested types: requested {:?}, got {:?}",
                    parameter_oids,
                    statement.parameter_oids()
                ));
                self.force_close();
                Err(error)
            }
            other => other,
        };
        if result.is_err() && self.inner.parse_complete_seen() {
            // Parse が成功していても、メタデータを確定できなかった文は管理できない。
            self.force_close();
            return result;
        }
        self.finish_response(result, WirePhase::Idle).await
    }

    /// 同じ接続で準備したステートメントを実行する。
    ///
    /// 明示的に準備した文は自動で再準備しない。失効時には準備し直す。
    pub async fn execute_prepared(
        &mut self,
        statement: &PreparedStatement,
        args: &[Value],
        unbuffered: bool,
    ) -> Result<i64> {
        self.check_statement_owner(statement)?;
        self.start_request(Interruption::Recoverable, |inner| {
            inner.send_execute_prepared(statement, args)
        })
        .await?;
        self.finish_query(unbuffered).await
    }

    /// 同じ接続で明示的に準備した文をサーバー側で解放する。
    pub async fn deallocate(&mut self, statement: &PreparedStatement) -> Result<()> {
        self.check_statement_owner(statement)?;
        self.deallocate_name(statement.name()).await
    }

    fn check_statement_owner(&self, statement: &PreparedStatement) -> Result<()> {
        if self.inner.owns_statement(statement) {
            Ok(())
        } else {
            Err(Error::interface(
                "Prepared statement belongs to another connection",
            ))
        }
    }

    async fn deallocate_name(&mut self, name: &str) -> Result<()> {
        self.start_request(Interruption::Unrecoverable, |inner| {
            inner.send_deallocate(name)
        })
        .await?;
        let result = self
            .read_until(InnerConnection::read_deallocate_result)
            .await;
        self.finish_response(result, WirePhase::Idle).await
    }

    async fn cache_statement(&mut self, key: &StatementKey, argument_count: usize) -> Result<()> {
        if self.statement_cache.contains_key(key) {
            return Ok(());
        }
        // PostgreSQL 19 文書 §54.7 Message Formats の Bind は、パラメーターの個数を Int16 で
        // 持つため、65,535 個を超える引数は送れない。先に文を準備すると、サーバーは個数が
        // Int16 に収まらない ParameterDescription を返し、応答を解釈できずに接続を失う。
        // 実行できない文は準備する前に拒否して、接続を使える状態に保つ。
        // 将来プロトコルがこの上限を変えた場合はここを見直す。
        if argument_count > usize::from(u16::MAX) {
            return Err(Error::interface(format!(
                "Bind parameter count exceeds {}",
                u16::MAX
            )));
        }
        // 先に追い出すので、キャッシュとサーバー上の自動準備文の両方を上限内に保つ。
        if self.statement_cache.len() >= self.inner.options().statement_cache_capacity {
            let oldest = self
                .statement_cache
                .iter()
                .max_by_key(|(_, entry)| self.statement_clock.wrapping_sub(entry.last_used))
                .map(|(key, _)| key.clone())
                .ok_or_else(|| Error::internal("Statement cache is unexpectedly empty"))?;
            self.evict_statement(&oldest).await?;
        }
        let statement = self.prepare_typed(&key.sql, &key.parameter_oids).await?;
        if statement.parameter_oids().len() != argument_count {
            let expected = statement.parameter_oids().len();
            self.deallocate_name(statement.name()).await?;
            return Err(Error::interface(format!(
                "Parameter count mismatch: expected {expected}, got {argument_count}"
            )));
        }
        self.statement_cache.insert(
            key.clone(),
            CachedStatement {
                statement,
                last_used: self.statement_clock,
            },
        );
        Ok(())
    }

    async fn evict_statement(&mut self, key: &StatementKey) -> Result<()> {
        if let Some(entry) = self.statement_cache.remove(key)
            && let Err(error) = self.deallocate_name(entry.statement.name()).await
        {
            // 解放を確認できない文をサーバーに蓄積させない。
            self.force_close();
            return Err(error);
        }
        Ok(())
    }

    async fn execute_cached(
        &mut self,
        key: &StatementKey,
        args: &[Value],
        unbuffered: bool,
    ) -> Result<i64> {
        let entry = self
            .statement_cache
            .get_mut(key)
            .ok_or_else(|| Error::internal("Cached statement not found"))?;
        self.statement_clock = self.statement_clock.wrapping_add(1);
        entry.last_used = self.statement_clock;
        self.inner.send_execute_prepared(&entry.statement, args)?;
        self.write_request(Interruption::Recoverable).await?;
        self.finish_query(unbuffered).await
    }

    /// バッチクエリを実行する。
    ///
    /// 複数のステートメントを 1 往復で送信する。
    /// 戻り値の長さはバッチ内のステートメント数と同じで、
    /// ステートメントごとの影響行数またはエラーを持つ。
    /// 途中のステートメントでエラーが起きた場合、後続のステートメントは
    /// サーバーで実行されず、未実行を表すエラーが入る。
    ///
    /// バッチは最後に 1 回だけ同期するため、明示的なトランザクションの外では 1 つの
    /// 暗黙のトランザクションとして実行される。結果のどれかがエラーなら、成功として返った
    /// ステートメントの変更も含めて取り消される。遅延制約の違反のようにコミット時に起きた
    /// エラーは、最後のステートメントの結果に入る。
    pub async fn batch_execute(&mut self, batch: Batch) -> Result<Vec<Result<i64>>> {
        let statements = batch.into_statements();
        let count = statements.len();
        if count == 0 {
            return Ok(Vec::new());
        }
        tracing::debug!(statement_count = count, "Executing batch");
        self.start_request(Interruption::Unrecoverable, |inner| {
            inner.send_batch(&statements)
        })
        .await?;
        let result = self
            .read_until(|inner| inner.read_batch_results(count))
            .await;
        self.finish_response(result, WirePhase::Idle).await
    }

    /// バッチクエリを実行し、ステートメントごとの結果セットを返す。
    ///
    /// 複数の `SELECT` や `RETURNING` の行をステートメントごとに取得できる。
    /// 1 往復で送信するが、結果はすべて読み込んでから返す。
    /// 途中のステートメントでエラーが起きた場合、後続のステートメントは
    /// サーバーで実行されず、未実行を表すエラーが入る。
    /// エラーがあったときの変更の取り消しは [`Connection::batch_execute`] と同じである。
    pub async fn batch_execute_rows(&mut self, batch: Batch) -> Result<Vec<Result<QueryResult>>> {
        let statements = batch.into_statements();
        let count = statements.len();
        if count == 0 {
            return Ok(Vec::new());
        }
        tracing::debug!(statement_count = count, "Executing batch with rows");
        self.start_request(Interruption::Unrecoverable, |inner| {
            inner.send_batch(&statements)
        })
        .await?;
        let result = self
            .read_until(|inner| inner.read_batch_row_results())
            .await;
        self.finish_response(result, WirePhase::Idle).await
    }

    /// CopyIn を実行する。
    ///
    /// `sql` は `COPY ... FROM STDIN` 形式の SQL で、`data` は COPY の
    /// 行データ (テキストまたはバイナリ形式) 全体を渡す。
    /// 影響を受けた行数を返す。
    ///
    /// `data` は内部で複数の CopyData に分けて送るため、1 つのメッセージの上限を超える
    /// 大きさでも渡せる。データを少しずつ用意する場合は `copy_in_begin` /
    /// `send_copy_data` / `send_copy_done` / `finish_copy_in` を使う。
    pub async fn copy_in(&mut self, sql: &str, data: &[u8]) -> Result<i64> {
        self.copy_in_begin(sql).await?;
        // PostgreSQL 19 文書 §54.2.6 COPY Operations のとおり、CopyData の区切りは
        // 行の区切りと一致しなくてよい。将来この規則が変わった場合はここを見直す。
        // 1 つにまとめて送ると、上限を超えるデータは COPY を始めた後で拒否され、
        // 接続が COPY の途中のまま残る。送信キューが持つ複製も小さく保てる。
        for chunk in data.chunks(COPY_IN_CHUNK_SIZE) {
            self.send_copy_data(chunk).await?;
        }
        self.send_copy_done().await?;
        self.finish_copy_in().await
    }

    /// CopyIn を開始する。
    ///
    /// サーバーが CopyIn を受け付けるまで待つ。
    /// その後 `send_copy_data` でデータを送り、
    /// `send_copy_done` の後に `finish_copy_in` で結果を読み込む。
    ///
    /// `sql` が `COPY ... FROM STDIN` ではない場合、サーバーはその文を実行してしまう。
    /// 結果は読み捨てて `Error::InterfaceError` を返し、接続はそのまま使い続けられる。
    pub async fn copy_in_begin(&mut self, sql: &str) -> Result<()> {
        self.start_request(Interruption::Unrecoverable, |inner| inner.send_copy_in(sql))
            .await?;
        let response = self
            .read_until(InnerConnection::read_copy_in_response)
            .await;
        self.finish_response(response, WirePhase::CopyIn).await?;
        Ok(())
    }

    /// CopyIn 中のデータを送信する。
    pub async fn send_copy_data(&mut self, data: &[u8]) -> Result<()> {
        self.require_phase(WirePhase::CopyIn)?;
        self.inner.send_copy_data(data)?;
        self.write_pending().await?;
        self.phase = WirePhase::CopyIn;
        Ok(())
    }

    /// CopyIn の完了を送信する。
    pub async fn send_copy_done(&mut self) -> Result<()> {
        self.require_phase(WirePhase::CopyIn)?;
        self.inner.send_copy_done()?;
        self.write_pending().await?;
        self.phase = WirePhase::CopyInFinished;
        Ok(())
    }

    /// CopyIn の失敗を送信する。
    ///
    /// `finish_copy_in` でエラー応答と同期応答を回収するまで、接続は再利用できない。
    pub async fn send_copy_fail(&mut self, message: &str) -> Result<()> {
        self.require_phase(WirePhase::CopyIn)?;
        self.inner.send_copy_fail(message)?;
        self.write_pending().await?;
        self.phase = WirePhase::CopyInFinished;
        Ok(())
    }

    /// CopyIn の結果と同期応答を読み込む。
    pub async fn finish_copy_in(&mut self) -> Result<i64> {
        self.require_phase(WirePhase::CopyInFinished)?;
        self.phase = WirePhase::Reading;
        let result = self.read_until(InnerConnection::finish_copy_in).await;
        self.finish_response(result, WirePhase::Idle).await
    }

    /// CopyOut を実行してすべてのデータを取得する。
    ///
    /// `sql` は `COPY ... TO STDOUT` 形式の SQL。
    /// 大きなデータを扱う場合は `copy_out_begin` / `read_copy_out_data` で
    /// 分割読み込みする。
    pub async fn copy_out(&mut self, sql: &str) -> Result<Vec<u8>> {
        self.copy_out_begin(sql).await?;
        let mut all = Vec::new();
        while let Some(data) = self.read_copy_out_data().await? {
            all.extend_from_slice(&data);
        }
        self.finish_copy_out().await?;
        Ok(all)
    }

    /// CopyOut を開始する。
    ///
    /// サーバーが CopyOut を受け付けるまで待つ。
    /// その後 `read_copy_out_data` でデータを読み、
    /// `None` が返ったら `finish_copy_out` で結果を読み込む。
    ///
    /// `sql` が `COPY ... TO STDOUT` ではない場合、サーバーはその文を実行してしまう。
    /// 結果は読み捨てて `Error::InterfaceError` を返し、接続はそのまま使い続けられる。
    /// `COPY ... FROM STDIN` だった場合は、サーバーがデータを待つ状態から同期できないため、
    /// 接続を閉じて `Error::InterfaceError` を返す。
    ///
    /// PostgreSQL 19 文書 §54.2.6 COPY Operations のとおり、フロントエンドには COPY OUT を
    /// 中止するメッセージがない。読み取りを途中でやめる場合は、[`Connection::cancel_token`] で
    /// 取り消しを要求してから `read_copy_out_data` がエラー (SQLSTATE 57014) を返すまで
    /// 読み進める。エラーの後は同じ接続を使い続けられる。読み残したまま別の要求を出すと
    /// `Error::InterfaceError` になる。
    pub async fn copy_out_begin(&mut self, sql: &str) -> Result<()> {
        self.start_request(Interruption::Unrecoverable, |inner| {
            inner.send_copy_out(sql)
        })
        .await?;
        let response = self
            .read_until(InnerConnection::read_copy_out_response)
            .await;
        self.finish_response(response, WirePhase::CopyOut).await?;
        Ok(())
    }

    /// CopyOut 中のデータを一つ読み込む。
    ///
    /// データが 1 つ届くたびに `Some(data)` を返し、
    /// CopyOut の終了時に `None` を返す。
    pub async fn read_copy_out_data(&mut self) -> Result<Option<Vec<u8>>> {
        self.require_phase(WirePhase::CopyOut)?;
        self.phase = WirePhase::Reading;
        let result = self.read_until(InnerConnection::read_copy_out_data).await;
        let continuation = if matches!(result, Ok(None)) {
            WirePhase::CopyOutFinished
        } else {
            WirePhase::CopyOut
        };
        self.finish_response(result, continuation).await
    }

    /// CopyOut の結果と同期応答を読み込む。
    pub async fn finish_copy_out(&mut self) -> Result<i64> {
        self.require_phase(WirePhase::CopyOutFinished)?;
        self.phase = WirePhase::Reading;
        let result = self.read_until(InnerConnection::finish_copy_out).await;
        self.finish_response(result, WirePhase::Idle).await
    }

    /// `unbuffered = true` で開始したクエリの最初の結果セットから次の行を取得する。
    ///
    /// 最初の結果セットを読み切ったときは残りの結果セットをバッファせずに
    /// 同期応答まで処理し、`None` を返す。サーバーエラーはその時点で返す。
    /// 読み取りを途中でやめる場合は `finish_rows` で読み残しを破棄できる。
    /// 行は [`Connection::query_all`] と同じく [`crate::row::Row`] で返し、
    /// 列番号と列名から型付きで取り出せる。
    pub async fn next_row(&mut self) -> Result<Option<crate::row::Row>> {
        if self.is_open() && self.phase == WirePhase::Idle {
            return Ok(None);
        }
        self.require_phase(WirePhase::Rows)?;
        self.phase = WirePhase::Reading;
        let result = self.read_until(InnerConnection::read_next_row).await;
        let continuation = if matches!(result, Ok(None)) {
            WirePhase::Idle
        } else {
            WirePhase::Rows
        };
        let Some(values) = self.finish_response(result, continuation).await? else {
            return Ok(None);
        };
        Ok(Some(crate::row::Row::new(self.stream_fields()?, values)))
    }

    /// タイムアウト付きで次の行を取得する。
    ///
    /// `unbuffered = true` のクエリで行を読み続ける場合、[`Connection::next_row`]
    /// 自体はタイムアウトを持たない。ここでは行の取得に上限を設け、
    /// 超えた場合はサーバーへキャンセルを送って接続を回復させる。
    /// 回復できなかった場合は接続を閉じる。
    pub async fn next_row_with_timeout(
        &mut self,
        timeout_duration: Duration,
    ) -> Result<Option<crate::row::Row>> {
        match timeout(timeout_duration, self.next_row()).await {
            Ok(result) => result,
            Err(_) => Err(self.handle_query_timeout(timeout_duration).await),
        }
    }

    /// 逐次取得している結果セットの列情報を返す。
    ///
    /// 読んだ行の結果セットは接続が保持しているため、最初の行でその列情報を共有用に作る。
    fn stream_fields(&mut self) -> Result<Arc<[crate::protocol::FieldDescription]>> {
        if let Some(fields) = &self.stream_fields {
            return Ok(Arc::clone(fields));
        }
        let fields: Arc<[crate::protocol::FieldDescription]> = self
            .inner
            .result()
            .ok_or_else(|| {
                Error::internal("Row description of the streamed result is not available")
            })?
            .fields
            .clone()
            .into();
        self.stream_fields = Some(Arc::clone(&fields));
        Ok(fields)
    }

    /// 未読のストリーム行と後続結果セットを破棄し、接続を同期する。
    ///
    /// ポータルを中断する操作ではない。サーバーが処理を終えるまで待機する。
    /// 未読のクエリエラーは破棄し、プロトコルや通信のエラーは呼び出し元に返す。
    pub async fn finish_rows(&mut self) -> Result<()> {
        if self.is_open() && self.phase == WirePhase::Idle {
            return Ok(());
        }
        self.require_phase(WirePhase::Rows)?;
        let result = self.recover_ready().await;
        if result.is_err() {
            self.force_close();
        }
        result
    }

    /// サーバーへの疎通を確認する。
    ///
    /// 空のクエリを送信してサーバーの応答を確認する。
    pub async fn ping(&mut self) -> Result<()> {
        self.query("", false).await?;
        Ok(())
    }

    /// トランザクションを開始する。
    ///
    /// 既にトランザクション内の場合はエラーを返す。
    /// トランザクションを閉じるときは `Transaction::commit` または
    /// `Transaction::rollback` を呼ぶ。
    /// どちらも呼ばずに破棄した場合は、この接続で次の要求を送る前に
    /// ロールバックされる。
    pub async fn begin(&mut self) -> Result<crate::transaction::Transaction<'_>> {
        crate::transaction::Transaction::begin(self).await
    }

    /// トランザクションを開始する (オプション指定)。
    pub async fn begin_with(
        &mut self,
        options: crate::transaction::TxOptions,
    ) -> Result<crate::transaction::Transaction<'_>> {
        crate::transaction::Transaction::begin_with(self, options).await
    }

    /// 次の非同期通知を待つ。
    ///
    /// 事前に `LISTEN` クエリを実行しておくこと。
    /// クエリ実行中でないアイドル状態で呼び出すこと。
    /// クエリ結果の読み残しがある状態では動作しない。
    pub async fn next_notification(&mut self) -> Result<Notification> {
        self.require_phase(WirePhase::Idle)?;
        // サーバーはトランザクション内のセッションへ通知を配送しない。破棄された
        // トランザクションが開いたままだと待ち続けるため、先にロールバックする。
        if self.transaction_dirty {
            self.rollback_abandoned_transaction().await?;
        }
        loop {
            if let Some(notification) = self.inner.pop_notification() {
                return Ok(notification);
            }
            // 受信キューにメッセージがあれば処理し、なければ読み込む。
            if self.inner.is_recv_queue_empty() {
                self.pump_read().await?;
            }
            match self.inner.read_query_packet() {
                Ok(Some(packet)) => {
                    // 要求を送っていないアイドル状態に届く応答は、サーバーが接続を
                    // 終了するときの ErrorResponse (管理者による切断やサーバーの停止など)
                    // だけである。SQLSTATE を保ったまま返し、接続は再利用しない。
                    let error = if packet.message_type == crate::constants::backend::ERROR_RESPONSE
                    {
                        match crate::protocol::ErrorResponse::parse(&packet) {
                            Ok(response) => crate::error::from_error_response(&response),
                            Err(error) => error,
                        }
                    } else {
                        Error::internal("Unexpected message while waiting for notification")
                    };
                    self.force_close();
                    return Err(error);
                }
                Ok(None) | Err(Error::NeedMoreData) => continue,
                Err(error) => {
                    self.force_close();
                    return Err(error);
                }
            }
        }
    }

    /// 受信済みの非同期通知をすべて取り出す。
    pub fn drain_notifications(&mut self) -> Vec<Notification> {
        self.inner.drain_notifications()
    }

    /// 受信した NOTICE を一つ取り出す。
    ///
    /// クエリ実行中にサーバーが送ってきた NOTICE (警告等) を取得する。
    pub fn pop_notice(&mut self) -> Option<crate::protocol::NoticeResponse> {
        self.inner.pop_notice()
    }

    /// クエリをタイムアウト付きで実行する (単純クエリプロトコル)。
    ///
    /// タイムアウトはエラーを返す。要求を送り終えた場合はキャンセルを試み、
    /// 同期を確認できない場合は接続を閉じる。サーバー側の実行結果は保証しない。
    pub async fn query_with_timeout(
        &mut self,
        sql: &str,
        unbuffered: bool,
        timeout_duration: Duration,
    ) -> Result<i64> {
        match timeout(timeout_duration, self.query(sql, unbuffered)).await {
            Ok(result) => result,
            Err(_) => Err(self.handle_query_timeout(timeout_duration).await),
        }
    }

    /// パラメータ付きクエリをタイムアウト付きで実行する (拡張クエリプロトコル)。
    ///
    /// タイムアウトはエラーを返す。要求を送り終えた場合はキャンセルを試み、
    /// 同期を確認できない場合は接続を閉じる。サーバー側の実行結果は保証しない。
    pub async fn execute_with_timeout(
        &mut self,
        sql: &str,
        args: &[Value],
        unbuffered: bool,
        timeout_duration: Duration,
    ) -> Result<i64> {
        match timeout(timeout_duration, self.execute(sql, args, unbuffered)).await {
            Ok(result) => result,
            Err(_) => Err(self.handle_query_timeout(timeout_duration).await),
        }
    }

    async fn handle_query_timeout(&mut self, duration: Duration) -> Error {
        if self.phase != WirePhase::Idle
            && self.is_open()
            && let Err(error) = self.cancel_request().await
        {
            if self.is_open() {
                // 取り消しが届く前に問い合わせが終わった場合など。接続は同期済みで使える。
                tracing::debug!(
                    error = %error,
                    "Cancellation after query timeout was not confirmed"
                );
            } else {
                // 接続を失うと、利用者は張り直しが必要になる。原因を追えるよう警告で残す。
                tracing::warn!(
                    error = %error,
                    "Connection closed because cancellation after query timeout failed"
                );
            }
        }
        Error::operational(format!("Query timed out after {duration:?}"))
    }

    /// 応答待ちで中断されたクエリ、または読み取り中の行ストリームをキャンセルする。
    ///
    /// クエリの Future が接続を借りたまま並行して呼ぶことはできない。
    /// 書き込みの完了が不明、文の解放中、バッチの実行中、COPY 中の場合は接続を閉じる。
    /// 文の準備中はキャンセルを送り、Parse が成功する前に中断できた場合だけ接続を
    /// 再利用できる状態に戻す。
    /// アイドル状態ではキャンセルを送信しない。
    pub async fn cancel_request(&mut self) -> Result<()> {
        if !self.is_open() || self.phase == WirePhase::Idle {
            return Err(Error::interface(
                "No interruptible query on this connection",
            ));
        }
        if self.request_interruption == Interruption::Unrecoverable
            || !matches!(self.phase, WirePhase::Reading | WirePhase::Rows)
        {
            self.force_close();
            return Err(Error::interface(
                "Interrupted connection cannot be recovered safely",
            ));
        }
        self.phase = WirePhase::Recovering;
        let recovery = async {
            self.send_cancel_request().await?;
            let canceled = self
                .read_until(InnerConnection::drain_canceled_request)
                .await?;
            if !self.saw_ready() {
                return Err(Error::operational("Query cancellation was not confirmed"));
            }
            if !canceled {
                // キャンセル要求が届く前にクエリが完了した。同期は確認できているため、
                // 接続は再利用できる。呼び出し側にはキャンセル未確認としてエラーを返す。
                return Err(Error::operational(
                    "Query completed before cancellation was confirmed",
                ));
            }
            Ok(())
        };
        let result = match timeout(CANCEL_RECOVERY_TIMEOUT, recovery).await {
            Ok(result) => result,
            Err(_) => Err(Error::operational(
                "Timed out recovering after cancel request",
            )),
        };
        // 準備の途中で Parse が成功していた場合、サーバーには名前付きの文が残る。
        // 準備済みの文はトランザクションのロールバックでは消えず、名前を利用者へ
        // 渡せていないため解放もできない。蓄積させないよう接続を閉じる。
        let statement_may_remain =
            self.request_interruption == Interruption::Prepare && self.inner.parse_complete_seen();
        if !statement_may_remain && (result.is_ok() || (self.saw_ready() && !self.inner.is_busy()))
        {
            self.phase = WirePhase::Idle;
        } else {
            self.force_close();
        }
        result
    }

    /// 別接続で CancelRequest を送信し、サーバーがその接続を閉じるまで待つ。
    async fn send_cancel_request(&mut self) -> Result<()> {
        self.cancel_token()?.cancel().await
    }

    /// 応答を待ったまま放棄する要求を、サーバー側で止める。
    ///
    /// 接続を閉じる直前に呼ぶ。キャンセルの成否は確認しない。接続はこの後で破棄
    /// するため、キャンセルが次の要求に当たることはない。
    async fn cancel_abandoned_request(&mut self) {
        // PostgreSQL 19 文書 §54.2.8 (Canceling Requests in Progress) のとおり、
        // キャンセルは別の接続で要求し、効いたかどうかは通知されない。
        // 将来、プロトコル仕様が変わる可能性がある。
        let token = match self.cancel_token() {
            Ok(token) => token,
            Err(error) => {
                tracing::debug!(error = %error, "Cannot cancel the abandoned request");
                return;
            }
        };
        match timeout(CANCEL_RECOVERY_TIMEOUT, token.cancel()).await {
            Ok(Ok(())) => {}
            Ok(Err(error)) => {
                tracing::debug!(error = %error, "Failed to cancel the abandoned request");
            }
            Err(_) => tracing::debug!("Timed out canceling the abandoned request"),
        }
    }

    /// 実行中のクエリを別タスクからキャンセルするためのトークンを作る。
    ///
    /// トークンは元の接続の接続先 (確立済みのソケットの相手のアドレス)、TLS の設定、
    /// バックエンドのキーを保持する。接続が閉じていてソケットがない場合と、サーバーが
    /// キーを送らなかった場合はエラーを返す。トークンを使う時点で接続が閉じていたり、
    /// 対象のクエリが既に終わっていたりする可能性がある。
    pub fn cancel_token(&self) -> Result<CancelToken> {
        fn io_error(error: io::Error) -> Error {
            Error::operational(format!("Cancel request transport failed: {error}"))
        }
        let process_id = self.inner.backend_process_id();
        if process_id == 0 {
            return Err(Error::operational(
                "No backend cancellation key was supplied",
            ));
        }
        // PostgreSQL 19 文書 §54.2.8 / §54.2.10。将来、プロトコル仕様が変わる可能性がある。
        // 接続先は確立済みストリームのピアから取り、キャンセル時に DNS を引き直さない。
        let target = match self.stream.as_ref() {
            Some(ConnectionStream::Plain(plain)) => CancelTarget::Tcp {
                addr: plain.peer_addr().map_err(io_error)?,
                tls: false,
            },
            Some(ConnectionStream::Tls(original)) => CancelTarget::Tcp {
                addr: original.get_ref().0.peer_addr().map_err(io_error)?,
                tls: true,
            },
            Some(ConnectionStream::Unix(_)) => CancelTarget::Unix,
            None => return Err(Error::interface("No stream to cancel")),
        };
        Ok(CancelToken {
            options: self.inner.options().clone(),
            target,
            process_id,
            secret_key: self.inner.backend_secret_key(),
        })
    }

    /// カーソルを作成する。
    pub fn cursor(&mut self) -> crate::cursor::Cursor<'_> {
        crate::cursor::Cursor::new(self)
    }

    /// 接続を閉じる。
    ///
    /// 同期済みの接続では Terminate を送ってから閉じる。
    /// 要求の応答を待っている接続 (実行中の Future を破棄した接続など) では、
    /// 追加のプロトコルメッセージを送らず、別の接続でキャンセル要求を送ってから破棄する。
    /// サーバーはソケットを読み書きするまで切断に気付かないため、キャンセルしないと
    /// 実行中の処理がロックや接続枠を持ったまま続く。キャンセル要求の送信に失敗しても、
    /// 接続は破棄する。
    ///
    /// `close` を呼ばずに接続を破棄した場合、キャンセル要求は送られない。
    pub async fn close(&mut self) -> Result<()> {
        if !self.is_open() {
            self.force_close();
            return Ok(());
        }
        if self.is_busy() {
            self.cancel_abandoned_request().await;
            self.force_close();
            return Ok(());
        }
        self.inner.close()?;
        // Terminate の後に応答は届かないため、書き込みだけを行う。
        let result = self.pump_write(false).await;
        if let Some(mut stream) = self.stream.take() {
            let _ = stream.shutdown().await;
        }
        self.statement_cache.clear();
        result
    }

    /// 強制的に接続を閉じる。
    ///
    /// Terminate の送信やストリームの graceful shutdown を行わず、
    /// 即座に接続を破棄する。
    pub fn force_close(&mut self) {
        self.inner.force_close();
        self.stream.take();
        self.statement_cache.clear();
    }

    /// 自動準備した文のキャッシュを空にする。
    ///
    /// サーバー側のプリペアドステートメントを破棄した後 (`DISCARD ALL` 等) に呼ぶ。
    pub(crate) fn clear_statement_cache(&mut self) {
        self.statement_cache.clear();
    }

    /// 直前の結果と受信済みの NOTICE を捨てる。
    ///
    /// プールが返却された接続に対して呼び、前の利用者が受け取ったデータを
    /// 次の利用者に見せない。非同期通知は LISTEN の登録と一緒に扱うため、ここでは捨てない。
    pub(crate) fn discard_received_data(&mut self) {
        // 捨てるのは読み込みが完了した結果だけである。未完了の結果は同期の回復に必要で、
        // その接続をプールは再利用しない。
        drop(self.inner.take_result());
        self.stream_fields = None;
        while self.inner.pop_notice().is_some() {}
    }

    /// 接続が開いているかどうか。
    pub fn is_open(&self) -> bool {
        self.inner.is_open() && self.stream.is_some()
    }

    /// 要求の送信開始から同期応答の受信まで、または回復中であるかどうか。
    pub fn is_busy(&self) -> bool {
        self.phase != WirePhase::Idle
    }

    /// サーバーバージョンを取得する。
    pub fn server_version(&self) -> Option<&str> {
        self.inner.server_version()
    }

    /// バックエンドプロセス ID を取得する。
    pub fn backend_process_id(&self) -> u32 {
        self.inner.backend_process_id()
    }

    /// 現在のトランザクション状態を取得する。
    pub fn transaction_status(&self) -> u8 {
        self.inner.transaction_status()
    }

    /// 現在の結果セットを取得する。
    pub fn result(&self) -> Option<&QueryResult> {
        self.inner.result()
    }

    /// 現在の結果セットを可変で取得する。
    ///
    /// 逐次取得する場合は `next_row` を使う。このメソッドでは通信しない。
    pub fn result_mut(&mut self) -> Option<&mut QueryResult> {
        self.inner.result_mut()
    }

    /// 型 OID に対応するデコーダを登録する。
    ///
    /// 登録したデコーダは組み込みのデコーダより優先される。
    pub fn register_converter(&mut self, type_oid: u32, converter: crate::converters::Converter) {
        self.inner.register_converter(type_oid, converter);
    }

    /// トランザクションの破棄を記録する。
    ///
    /// `Transaction` が commit / rollback されずに破棄されたときに呼ばれる。
    pub(crate) fn mark_transaction_dirty(&mut self) {
        self.transaction_dirty = true;
    }
}

/// 指定したパラメーターの型 OID が、サーバーが返した型 OID と矛盾しないかを調べる。
///
/// PostgreSQL 19 文書 §54.7 Message Formats の Parse では、指定する型の数は SQL の
/// パラメーター数と一致しなくてよく、0 は未指定と同じ意味を持つ。
/// この規則は将来のプロトコルで変わる可能性がある。
fn requested_types_match(requested: &[u32], actual: &[u32]) -> bool {
    requested.len() <= actual.len()
        && requested
            .iter()
            .zip(actual)
            .all(|(requested, actual)| *requested == 0 || requested == actual)
}

/// OAuth のトークンの再取得の状況。宛先をまたいで持ち越す。
#[derive(Debug, Default)]
struct OAuthRetry {
    /// トークンを取り直した回数。
    attempts: u32,
    /// 最後に取得したトークン。まだ取り直していなければ `None`。
    token: Option<String>,
}

/// 宛先への接続が期限内に終わらなかったことを表すエラーを作る。
fn timed_out(target: &dyn std::fmt::Display, connect_timeout: Duration) -> Error {
    Error::operational(format!(
        "Timed out connecting to PostgreSQL server on {target} after {connect_timeout:?}"
    ))
}

/// 接続を試みる 1 つの宛先。
#[derive(Debug, Clone)]
enum ConnectTarget {
    /// TCP のアドレス。
    Tcp(std::net::SocketAddr),
    /// Unix ドメインソケットのパス。
    Unix(String),
}

impl ConnectTarget {
    /// 接続設定が指す Unix ドメインソケットを返す。
    ///
    /// libpq と同じく、ソケットファイルは `<host>/.s.PGSQL.<port>` にある。
    fn unix(options: &ConnectOptions) -> Self {
        let directory = options.host.trim_end_matches('/');
        Self::Unix(format!("{directory}/.s.PGSQL.{}", options.port))
    }
}

impl std::fmt::Display for ConnectTarget {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Tcp(addr) => write!(formatter, "{addr}"),
            Self::Unix(path) => write!(formatter, "Unix domain socket {path}"),
        }
    }
}

/// 1 つの宛先への接続の確立に失敗した理由。
enum EstablishError {
    /// 宛先のソケットに接続できなかった。別の宛先を試す余地がある。
    Unreachable(Error),
    /// 接続先のセッション属性が要求に合わなかった。別の宛先を試す余地がある。
    TargetSessionAttrs(Error),
    /// 接続後の手順が失敗した。宛先を変えても結果は変わらない。
    Failed(Error),
}

/// 接続先の候補を、試す順に求める。
///
/// 名前が複数のアドレスに解決される場合は、解決された順にすべて返す。
async fn resolve_targets(options: &ConnectOptions) -> Result<Vec<ConnectTarget>> {
    if options.host.starts_with('/') {
        return Ok(vec![ConnectTarget::unix(options)]);
    }
    if options.ssl_mode == SslMode::Disabled && options.host.eq_ignore_ascii_case("localhost") {
        // ローカル開発用の名前だけは DNS や hosts ファイルを参照せず、ループバックに固定する。
        return Ok(vec![
            ConnectTarget::Tcp((std::net::Ipv4Addr::LOCALHOST, options.port).into()),
            ConnectTarget::Tcp((std::net::Ipv6Addr::LOCALHOST, options.port).into()),
        ]);
    }
    let targets: Vec<ConnectTarget> =
        tokio::net::lookup_host((options.host.as_str(), options.port))
            .await
            .map_err(|error| {
                Error::operational(format!(
                    "Can't resolve PostgreSQL server host {:?} ({error})",
                    options.host
                ))
            })?
            .map(ConnectTarget::Tcp)
            .collect();
    if targets.is_empty() {
        return Err(Error::operational(format!(
            "PostgreSQL server host {:?} resolved to no address",
            options.host
        )));
    }
    Ok(targets)
}

/// 名前解決で複数のアドレスになった場合、属性検証なしのフォールバックを拒否する。
///
/// フォールバック先が書き込み可能なサーバーか読み取り専用のサーバーかを区別しないまま
/// 接続すると、意図しないサーバーへ接続する危険がある。複数の候補がある場合は、
/// `target_session_attrs` を明示することを求める。
fn ensure_target_session_attrs_for_targets(
    options: &ConnectOptions,
    target_count: usize,
) -> Result<()> {
    if target_count > 1 && options.target_session_attrs.is_none() {
        return Err(Error::interface(
            "target_session_attrs must be specified when the host resolves to multiple addresses",
        ));
    }
    Ok(())
}

/// 指定された接続試行で検証すべきセッション属性を返す。
///
/// `prefer-standby` は 1 回目の試行でスタンバイを要求し、2 回目の試行では属性を
/// 検証せずに接続する。
fn target_session_attrs_for_pass(
    attrs: Option<TargetSessionAttrs>,
    pass: u8,
) -> Option<TargetSessionAttrs> {
    match (attrs, pass) {
        (Some(TargetSessionAttrs::PreferStandby), 0) => Some(TargetSessionAttrs::Standby),
        (Some(TargetSessionAttrs::PreferStandby), _) => None,
        (Some(TargetSessionAttrs::Any), _) | (None, _) => None,
        (Some(attrs), _) => Some(attrs),
    }
}

/// 宛先へのストリームを確立する。
///
/// ここでは時間を制限しない。呼び出し側が、接続の確立から後続の処理までを
/// まとめて `connect_timeout` で制限する。
async fn connect_target(
    target: &ConnectTarget,
    options: &ConnectOptions,
) -> Result<ConnectionStream> {
    let unreachable = |error: io::Error| {
        Error::operational(format!(
            "Can't connect to PostgreSQL server on {target} ({error})"
        ))
    };
    match target {
        ConnectTarget::Unix(path) => {
            let stream = UnixStream::connect(path).await.map_err(unreachable)?;
            Ok(ConnectionStream::Unix(stream))
        }
        ConnectTarget::Tcp(addr) => {
            let stream = TcpStream::connect(addr).await.map_err(unreachable)?;
            configure_tcp(&stream, options)?;
            Ok(ConnectionStream::Plain(stream))
        }
    }
}

/// TCP ソケットに接続設定の TCP オプションを適用する。
///
/// 通常の接続とキャンセル要求の接続の両方で使う。値の組み合わせと範囲は
/// [`ConnectOptions::validate`] で検証済みのため、ここでは OS が対応しているかだけを見る。
fn configure_tcp(stream: &TcpStream, options: &ConnectOptions) -> Result<()> {
    stream
        .set_nodelay(true)
        .map_err(|e| Error::operational(format!("Failed to set TCP_NODELAY: {}", e)))?;
    let socket = socket2::SockRef::from(stream);
    // PostgreSQL 19 文書 §32.1.2 Parameter Key Words のとおり、キープアライブは既定で有効にし
    // (src/interfaces/libpq/fe-connect.c の useKeepalives)、指定のない調整値は OS の既定値のままにする。
    // libpq は対応していない OS では調整値を黙って無視するが、ここでは指定が効かないことをエラーにする。
    // 将来 libpq の既定値や解釈が変わった場合はここを見直す。
    if options.keepalives {
        let tuned = options.keepalives_idle.is_some()
            || options.keepalives_interval.is_some()
            || options.keepalives_count.is_some();
        if tuned {
            socket
                .set_tcp_keepalive(&tcp_keepalive(options)?)
                .map_err(|e| Error::operational(format!("Failed to set TCP keepalive: {e}")))?;
        } else {
            socket
                .set_keepalive(true)
                .map_err(|e| Error::operational(format!("Failed to set SO_KEEPALIVE: {e}")))?;
        }
    }
    if let Some(timeout) = options.tcp_user_timeout {
        set_tcp_user_timeout(&socket, timeout)?;
    }
    Ok(())
}

/// キープアライブの調整値を組み立てる。
fn tcp_keepalive(options: &ConnectOptions) -> Result<socket2::TcpKeepalive> {
    let mut keepalive = socket2::TcpKeepalive::new();
    let (idle, interval) = (options.keepalives_idle, options.keepalives_interval);
    if let Some(idle) = idle {
        keepalive = with_keepalive_time(keepalive, idle)?;
    }
    if let Some(interval) = interval {
        keepalive = with_keepalive_interval(keepalive, interval)?;
    }
    if let Some(count) = options.keepalives_count {
        keepalive = with_keepalive_retries(keepalive, count)?;
    }
    Ok(keepalive)
}

/// 無通信時間を設定する (`TCP_KEEPIDLE` またはそれに相当するオプション)。
#[cfg(any(
    target_os = "android",
    target_os = "freebsd",
    target_os = "ios",
    target_os = "linux",
    target_os = "macos",
    target_os = "netbsd",
    windows
))]
fn with_keepalive_time(
    keepalive: socket2::TcpKeepalive,
    idle: Duration,
) -> Result<socket2::TcpKeepalive> {
    Ok(keepalive.with_time(idle))
}

/// 無通信時間を設定できない OS ではエラーにする。
#[cfg(not(any(
    target_os = "android",
    target_os = "freebsd",
    target_os = "ios",
    target_os = "linux",
    target_os = "macos",
    target_os = "netbsd",
    windows
)))]
fn with_keepalive_time(
    _keepalive: socket2::TcpKeepalive,
    _idle: Duration,
) -> Result<socket2::TcpKeepalive> {
    Err(Error::not_supported(
        "keepalives_idle is not supported on this platform",
    ))
}

/// 再送間隔を設定する (`TCP_KEEPINTVL` またはそれに相当するオプション)。
#[cfg(any(
    target_os = "android",
    target_os = "freebsd",
    target_os = "ios",
    target_os = "linux",
    target_os = "macos",
    target_os = "netbsd",
    windows
))]
fn with_keepalive_interval(
    keepalive: socket2::TcpKeepalive,
    interval: Duration,
) -> Result<socket2::TcpKeepalive> {
    Ok(keepalive.with_interval(interval))
}

/// 再送間隔を設定できない OS ではエラーにする。
#[cfg(not(any(
    target_os = "android",
    target_os = "freebsd",
    target_os = "ios",
    target_os = "linux",
    target_os = "macos",
    target_os = "netbsd",
    windows
)))]
fn with_keepalive_interval(
    _keepalive: socket2::TcpKeepalive,
    _interval: Duration,
) -> Result<socket2::TcpKeepalive> {
    Err(Error::not_supported(
        "keepalives_interval is not supported on this platform",
    ))
}

/// 切断と判断するまでの回数を設定する (`TCP_KEEPCNT`)。
#[cfg(any(
    target_os = "android",
    target_os = "freebsd",
    target_os = "ios",
    target_os = "linux",
    target_os = "macos",
    target_os = "netbsd",
    windows
))]
fn with_keepalive_retries(
    keepalive: socket2::TcpKeepalive,
    count: u32,
) -> Result<socket2::TcpKeepalive> {
    Ok(keepalive.with_retries(count))
}

/// 切断と判断するまでの回数を設定できない OS ではエラーにする。
#[cfg(not(any(
    target_os = "android",
    target_os = "freebsd",
    target_os = "ios",
    target_os = "linux",
    target_os = "macos",
    target_os = "netbsd",
    windows
)))]
fn with_keepalive_retries(
    _keepalive: socket2::TcpKeepalive,
    _count: u32,
) -> Result<socket2::TcpKeepalive> {
    Err(Error::not_supported(
        "keepalives_count is not supported on this platform",
    ))
}

/// 確認応答を待つ時間の上限を設定する (`TCP_USER_TIMEOUT`)。
#[cfg(any(target_os = "android", target_os = "linux"))]
fn set_tcp_user_timeout(socket: &socket2::SockRef<'_>, timeout: Duration) -> Result<()> {
    socket
        .set_tcp_user_timeout(Some(timeout))
        .map_err(|e| Error::operational(format!("Failed to set TCP_USER_TIMEOUT: {e}")))
}

/// `TCP_USER_TIMEOUT` がない OS ではエラーにする。
#[cfg(not(any(target_os = "android", target_os = "linux")))]
fn set_tcp_user_timeout(_socket: &socket2::SockRef<'_>, _timeout: Duration) -> Result<()> {
    Err(Error::not_supported(
        "tcp_user_timeout is not supported on this platform",
    ))
}

/// PostgreSQL サーバーと TLS ハンドシェイクを行う。
async fn establish_tls(plain: TcpStream, options: &ConnectOptions) -> Result<ConnectionStream> {
    let config = tls::build_tls_config(options).await?;
    let connector = TlsConnector::from(Arc::new(config));
    let server_name = tls::server_name_from_host(&options.host)?;
    let tls = connector
        .connect(server_name, plain)
        .await
        .map_err(|error| Error::operational(format!("TLS handshake failed: {error}")))?;
    Ok(ConnectionStream::Tls(Box::new(tls)))
}

/// 検証済み TLS 接続からチャネルバインディング用の証明書ハッシュを取り出す。
///
/// チャネルバインディングを無効にしている場合や TLS を使っていない場合は `None` を返す。
/// TLS の検証自体はハンドシェイクで完了しており、この関数はピア証明書の
/// 署名アルゴリズムからハッシュを選ぶだけである。
fn channel_binding_data(
    stream: &ConnectionStream,
    channel_binding: ChannelBinding,
) -> Result<Option<Vec<u8>>> {
    if channel_binding == ChannelBinding::Disable {
        return Ok(None);
    }
    let ConnectionStream::Tls(tls) = stream else {
        return Ok(None);
    };
    let (_, connection) = tls.get_ref();
    let certificate = connection
        .peer_certificates()
        .and_then(|certificates| certificates.first())
        .ok_or_else(|| {
            Error::operational("No server certificate is available for channel binding")
        })?;
    tls::tls_server_end_point_hash(certificate).map(Some)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 接続設定のポートを指す IPv4 ループバックの宛先を返す。
    fn loopback_target(options: &ConnectOptions) -> ConnectTarget {
        ConnectTarget::Tcp((std::net::Ipv4Addr::LOCALHOST, options.port).into())
    }

    /// 実際の TCP 接続を作り、ソケットに設定されたオプションを読み戻す。
    async fn connected_socket(
        listener: &tokio::net::TcpListener,
        options: ConnectOptions,
    ) -> TcpStream {
        let port = listener
            .local_addr()
            .expect("待ち受けアドレスを取得できません")
            .port();
        let options = ConnectOptions { port, ..options };
        match connect_target(&loopback_target(&options), &options)
            .await
            .expect("ローカルの待ち受けに接続できません")
        {
            ConnectionStream::Plain(stream) => stream,
            _ => panic!("TCP 接続のはずが別の種類の接続になりました"),
        }
    }

    /// 待ち受けていないポート (接続を拒否される宛先) を返す。
    ///
    /// 一度待ち受けて得たポートを閉じて返す。閉じたポートへの接続はすぐに拒否される。
    async fn refused_target() -> ConnectTarget {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("ローカルで待ち受けできません");
        let address = listener
            .local_addr()
            .expect("待ち受けアドレスを取得できません");
        drop(listener);
        ConnectTarget::Tcp(address)
    }

    /// 接続を受け付けても何も応答しない宛先を返す。
    ///
    /// TCP 接続はカーネルの待ち行列で確立するため accept しない。クライアントは起動の
    /// メッセージを送った後、応答を待ち続ける。待ち受けは呼び出し側が保持する。
    async fn silent_target() -> (tokio::net::TcpListener, ConnectTarget) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("ローカルで待ち受けできません");
        let address = listener
            .local_addr()
            .expect("待ち受けアドレスを取得できません");
        (listener, ConnectTarget::Tcp(address))
    }

    /// 宛先ごとの試行を確かめる接続設定。期限を短くし、平文で接続する。
    ///
    /// 接続先はサーバーではないため、ユーザー名は起動のメッセージを組み立てるためだけに使う。
    fn short_timeout_options() -> ConnectOptions {
        ConnectOptions {
            host: "127.0.0.1".into(),
            user: "postgres".into(),
            ssl_mode: SslMode::Disabled,
            connect_timeout: Duration::from_millis(300),
            // 複数の宛先を試すテストなので、属性を検証せずにフォールバックすることを明示する。
            target_session_attrs: Some(TargetSessionAttrs::Any),
            ..ConnectOptions::default()
        }
    }

    /// 宛先を順に試すとき、期限を宛先ごとに数え直し、到達できない宛先と応答しない宛先を
    /// 飛ばして次を試すことを確認する。すべて失敗した場合は最後の宛先のエラーを返す。
    ///
    /// 期限を全体で 1 つにすると、応答しない宛先が 2 つ続くときの所要時間が期限 1 回分になり、
    /// 2 つ目の宛先を試せない。所要時間の下限で、宛先ごとに数えていることを確かめる。
    #[tokio::test]
    async fn test_connect_targets_tries_each_target_with_its_own_timeout() {
        let options = short_timeout_options();
        let timeout = options.connect_timeout;

        // 拒否される宛先の次に応答しない宛先: 期限切れになり、そのエラーを返す。
        let (_silent, silent) = silent_target().await;
        let refused = refused_target().await;
        let started = std::time::Instant::now();
        let Err(error) =
            Connection::connect_targets(&options, vec![refused.clone(), silent.clone()], None)
                .await
        else {
            panic!("応答しない宛先に接続できました");
        };
        assert!(
            started.elapsed() >= timeout,
            "拒否された後に次の宛先を待っていません: {error}"
        );
        assert!(
            error.message().contains(&silent.to_string()),
            "最後の宛先のエラーを返していません: {error}"
        );

        // 応答しない宛先が 2 つ: 期限を宛先ごとに使う。
        let (_second_listener, second) = silent_target().await;
        let started = std::time::Instant::now();
        let Err(error) =
            Connection::connect_targets(&options, vec![silent.clone(), second.clone()], None).await
        else {
            panic!("応答しない宛先に接続できました");
        };
        assert!(
            started.elapsed() >= timeout * 2,
            "期限を宛先ごとに数えていません: {:?}",
            started.elapsed()
        );
        assert!(
            error.message().contains(&second.to_string()),
            "最後の宛先のエラーを返していません: {error}"
        );

        // 応答しない宛先の次に拒否される宛先: 期限切れの後に次を試し、拒否のエラーを返す。
        let started = std::time::Instant::now();
        let Err(error) =
            Connection::connect_targets(&options, vec![silent, refused.clone()], None).await
        else {
            panic!("拒否される宛先に接続できました");
        };
        assert!(
            started.elapsed() >= timeout,
            "期限切れの前に次の宛先へ進みました"
        );
        assert!(
            error.message().contains(&refused.to_string())
                && !error.message().contains("Timed out"),
            "最後の宛先の拒否のエラーを返していません: {error}"
        );
    }

    /// 複数の宛先がある場合は target_session_attrs の明示を要求し、
    /// 単一の宛先または属性を明示した場合は許可することを確認する。
    #[test]
    fn test_multiple_targets_require_target_session_attrs() {
        let mut options = short_timeout_options();
        options.target_session_attrs = None;
        let error = ensure_target_session_attrs_for_targets(&options, 2)
            .expect_err("複数の宛先で属性未指定を受理しました");
        assert!(
            error.message().contains("target_session_attrs"),
            "案内にキー名が含まれていません: {error}"
        );
        ensure_target_session_attrs_for_targets(&options, 1)
            .expect("単一の宛先で属性未指定を拒否しました");

        options.target_session_attrs = Some(TargetSessionAttrs::Any);
        ensure_target_session_attrs_for_targets(&options, 2)
            .expect("属性を明示した複数の宛先を拒否しました");
    }

    /// 複数の宛先で属性未指定の接続要求が、ソケット接続を試みる前に拒否されることを確認する。
    #[tokio::test]
    async fn test_connect_targets_requires_target_session_attrs_for_multiple_targets() {
        let mut options = short_timeout_options();
        options.target_session_attrs = None;
        let first = refused_target().await;
        let second = refused_target().await;
        let Err(error) = Connection::connect_targets(&options, vec![first, second], None).await
        else {
            panic!("複数の宛先で属性未指定の接続を受理しました");
        };
        assert!(
            matches!(error, Error::InterfaceError { .. }),
            "属性未指定のエラーが InterfaceError ではありません: {error:?}"
        );
        assert!(
            error.message().contains("target_session_attrs"),
            "属性未指定の案内にキー名が含まれていません: {error}"
        );
    }

    /// prefer-standby は 1 回目だけ standby を要求し、2 回目は属性を検証しないことを確認する。
    #[test]
    fn test_target_session_attrs_for_pass() {
        assert_eq!(
            target_session_attrs_for_pass(Some(TargetSessionAttrs::PreferStandby), 0),
            Some(TargetSessionAttrs::Standby),
            "prefer-standby の 1 回目が standby ではありません"
        );
        assert_eq!(
            target_session_attrs_for_pass(Some(TargetSessionAttrs::PreferStandby), 1),
            None,
            "prefer-standby の 2 回目で属性を要求しています"
        );
        assert_eq!(
            target_session_attrs_for_pass(Some(TargetSessionAttrs::ReadWrite), 0),
            Some(TargetSessionAttrs::ReadWrite),
            "read-write の検証対象が一致しません"
        );
        assert_eq!(
            target_session_attrs_for_pass(Some(TargetSessionAttrs::ReadWrite), 1),
            Some(TargetSessionAttrs::ReadWrite),
            "read-write の検証対象が一致しません"
        );
        assert_eq!(
            target_session_attrs_for_pass(Some(TargetSessionAttrs::Any), 0),
            None,
            "any で属性を検証しています"
        );
        assert_eq!(
            target_session_attrs_for_pass(None, 0),
            None,
            "未指定で属性を検証しています"
        );
    }

    /// キープアライブと TCP_USER_TIMEOUT の設定が、実際のソケットに反映されることを確認する。
    #[tokio::test]
    async fn test_connect_stream_applies_tcp_settings() {
        // 接続はカーネルの待ち行列で確立するため、accept しなくてよい。
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("ローカルで待ち受けできません");
        let base = ConnectOptions {
            host: "127.0.0.1".into(),
            ssl_mode: SslMode::Disabled,
            ..ConnectOptions::default()
        };

        // 既定ではキープアライブを有効にし、調整値は OS の既定値のままにする。
        let stream = connected_socket(&listener, base.clone()).await;
        let socket = socket2::SockRef::from(&stream);
        assert!(
            socket.keepalive().expect("SO_KEEPALIVE を読めません"),
            "既定でキープアライブが有効になっていません"
        );
        assert!(
            socket.tcp_nodelay().expect("TCP_NODELAY を読めません"),
            "TCP_NODELAY が有効になっていません"
        );

        // keepalives=false ではキープアライブを有効にしない。
        let stream = connected_socket(
            &listener,
            ConnectOptions {
                keepalives: false,
                ..base.clone()
            },
        )
        .await;
        assert!(
            !socket2::SockRef::from(&stream)
                .keepalive()
                .expect("SO_KEEPALIVE を読めません"),
            "keepalives=false なのにキープアライブが有効です"
        );

        // 調整値はそれぞれのソケットオプションに秒と回数で設定する。
        let stream = connected_socket(
            &listener,
            ConnectOptions {
                keepalives_idle: Some(Duration::from_secs(37)),
                keepalives_interval: Some(Duration::from_secs(7)),
                keepalives_count: Some(4),
                ..base.clone()
            },
        )
        .await;
        let socket = socket2::SockRef::from(&stream);
        assert!(socket.keepalive().expect("SO_KEEPALIVE を読めません"));
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        {
            assert_eq!(
                socket
                    .tcp_keepalive_time()
                    .expect("キープアライブの無通信時間を読めません"),
                Duration::from_secs(37)
            );
            assert_eq!(
                socket
                    .tcp_keepalive_interval()
                    .expect("キープアライブの再送間隔を読めません"),
                Duration::from_secs(7)
            );
            assert_eq!(
                socket
                    .tcp_keepalive_retries()
                    .expect("キープアライブの回数を読めません"),
                4
            );
        }

        // TCP_USER_TIMEOUT は Linux と Android でだけ設定でき、ほかの OS ではエラーにする。
        let options = ConnectOptions {
            port: listener
                .local_addr()
                .expect("待ち受けアドレスを取得できません")
                .port(),
            tcp_user_timeout: Some(Duration::from_millis(1500)),
            ..base
        };
        #[cfg(any(target_os = "android", target_os = "linux"))]
        {
            let ConnectionStream::Plain(stream) =
                connect_target(&loopback_target(&options), &options)
                    .await
                    .expect("tcp_user_timeout を指定した接続に失敗しました")
            else {
                panic!("TCP 接続のはずが別の種類の接続になりました");
            };
            assert_eq!(
                socket2::SockRef::from(&stream)
                    .tcp_user_timeout()
                    .expect("TCP_USER_TIMEOUT を読めません"),
                Some(Duration::from_millis(1500))
            );
        }
        #[cfg(not(any(target_os = "android", target_os = "linux")))]
        {
            let error = match connect_target(&loopback_target(&options), &options).await {
                Ok(_) => panic!("対応していない OS で tcp_user_timeout を受け付けました"),
                Err(error) => error,
            };
            assert_eq!(
                error.message(),
                "tcp_user_timeout is not supported on this platform"
            );
        }
    }
}
