// Copyright 2026, Shiguredo Inc.
// SPDX-License-Identifier: Apache-2.0

//! Sans I/O な接続状態機械のテスト。
//!
//! サーバーが送信するはずのワイヤプロトコルのバイト列を
//! ヘルパーで組み立てて `feed_bytes` で供給し、
//! クライアントの状態遷移と送信メッセージを検証する。

#[path = "helpers/helpers.rs"]
mod helpers;
#[path = "test_connection/lifecycle.rs"]
mod lifecycle;
#[path = "test_connection/request_gate.rs"]
mod request_gate;

use base64ct::{Base64, Encoding};
use helpers::{
    ScramServer, authentication_cleartext, authentication_md5, authentication_ok,
    authentication_sasl, authentication_sasl_continue, authentication_sasl_final, backend_key_data,
    bind_complete, build_message, command_complete, data_row, error_response, notice_response,
    parameter_description, parameter_status, parse_client_message, parse_complete, ready_for_query,
    row_description, row_description_with_format,
};
use shiguredo_postgres::connection::result::QueryResult;
use shiguredo_postgres::connection::{
    AuthState, ChannelBinding, ConnectOptions, Connection, RequireAuth, SslMode,
};
use shiguredo_postgres::constants::{auth, backend, frontend, oid, transaction_status};
use shiguredo_postgres::converters::Value;
use shiguredo_postgres::error::Error;
use shiguredo_postgres::protocol::PostgresPacket;

fn options() -> ConnectOptions {
    ConnectOptions {
        host: "127.0.0.1".to_string(),
        port: 5432,
        user: "postgres".to_string(),
        password: b"password".to_vec(),
        database: Some("mydb".to_string()),
        ssl_mode: SslMode::Disabled,
        ..Default::default()
    }
}

/// 送信キューからメッセージを取り出して分解する。
fn pop_client_message(conn: &mut Connection) -> (u8, Vec<u8>) {
    let raw = conn
        .pop_send_queue()
        .expect("送信キューにメッセージがありません");
    let (message_type, payload) = parse_client_message(&raw);
    (message_type, payload.to_vec())
}

/// 単純クエリを送信キューに追加し、供給済みの応答から結果を読み込む。
///
/// Sans I/O の接続は送信と受信を別々に進める。テストでは応答を先に供給しておき、
/// 送信の直後に読み込む。応答が足りない場合は `Error::NeedMoreData` を返し、
/// その後は `read_query_result` で再開する。
fn run_query(conn: &mut Connection, sql: &str, unbuffered: bool) -> Result<i64, Error> {
    conn.send_query(sql)?;
    conn.read_query_result(unbuffered)
}

/// パラメーター付きクエリを送信キューに追加し、供給済みの応答から結果を読み込む。
fn run_execute(
    conn: &mut Connection,
    sql: &str,
    parameters: &[Value],
    unbuffered: bool,
) -> Result<i64, Error> {
    conn.send_execute(sql, parameters)?;
    conn.read_query_result(unbuffered)
}

/// 認証済みの接続を作成する。
fn connect_authenticated() -> Connection {
    connect_authenticated_with(options())
}

/// 指定した接続設定で認証済みの接続を作成する。
fn connect_authenticated_with(options: ConnectOptions) -> Connection {
    let mut conn = Connection::connect(options).expect("接続を作成できません");
    assert_eq!(
        conn.request_authentication_start()
            .expect("認証を開始できません"),
        AuthState::Send
    );
    let startup = conn
        .pop_send_queue()
        .expect("送信キューにメッセージがありません");
    // スタートアップメッセージに user と database が含まれる。
    assert!(startup.windows(5).any(|w| w == b"user\0"));
    assert!(startup.windows(9).any(|w| w == b"database\0"));

    let mut server_data = Vec::new();
    server_data.extend_from_slice(&authentication_ok());
    server_data.extend_from_slice(&parameter_status("server_version", "17.0"));
    server_data.extend_from_slice(&parameter_status("client_encoding", "UTF8"));
    server_data.extend_from_slice(&backend_key_data(12345, 67890));
    server_data.extend_from_slice(&ready_for_query(transaction_status::IDLE));
    conn.feed_bytes(&server_data)
        .expect("サーバー応答を供給できません");

    while conn
        .request_authentication_continue()
        .expect("認証を継続できません")
        != AuthState::Success
    {}
    assert!(conn.is_open());
    assert_eq!(conn.server_version(), Some("17.0"));
    assert_eq!(conn.backend_process_id(), 12345);
    assert_eq!(conn.backend_secret_key(), 67890);
    assert_eq!(conn.transaction_status(), transaction_status::IDLE);
    assert_eq!(conn.ready_sequence(), 1);
    conn
}

/// ポート 0、接続タイムアウト 0、最大メッセージサイズ 0、NOTICE と非同期通知のキューの上限 0、
/// 予約済みの起動パラメーターを、
/// `Connection::connect` が `InterfaceError` で拒否することを確認する。
#[test]
fn test_connect_options_validation() {
    // ポート 0 はエラー。
    let bad = ConnectOptions {
        port: 0,
        ..options()
    };
    assert!(matches!(
        Connection::connect(bad),
        Err(Error::InterfaceError { .. })
    ));

    // タイムアウト 0 はエラー。
    let bad = ConnectOptions {
        connect_timeout: std::time::Duration::ZERO,
        ..options()
    };
    assert!(matches!(
        Connection::connect(bad),
        Err(Error::InterfaceError { .. })
    ));

    // 最大メッセージサイズ 0 はエラー。
    let bad = ConnectOptions {
        max_message_size: 0,
        ..options()
    };
    assert!(matches!(
        Connection::connect(bad),
        Err(Error::InterfaceError { .. })
    ));

    // NOTICE と非同期通知のキューの上限 0 はエラー。
    for bad in [
        ConnectOptions {
            max_notice_queue: 0,
            ..options()
        },
        ConnectOptions {
            max_notification_queue: 0,
            ..options()
        },
    ] {
        assert!(matches!(
            Connection::connect(bad),
            Err(Error::InterfaceError { .. })
        ));
    }

    // 予約済みの起動パラメーターは、サーバーへ接続する前に拒否する。
    let bad = ConnectOptions {
        runtime_params: vec![("DateStyle".to_string(), "German".to_string())],
        ..options()
    };
    assert!(matches!(
        Connection::connect(bad),
        Err(Error::InterfaceError { .. })
    ));
}

/// スタートアップメッセージに user と database を含め、
/// AuthenticationOk から ReadyForQuery までの応答で認証が完了し、サーバーの版、
/// バックエンドのプロセス ID と秘密鍵、トランザクション状態、同期番号が反映されることを確認する。
#[test]
fn test_authentication_success() {
    connect_authenticated();
}

/// スタートアップメッセージから (名前, 値) の並びを取り出す。
fn startup_parameters(message: &[u8]) -> Vec<(String, String)> {
    // 長さ 4 バイトとプロトコルバージョン 4 バイトの後に、NUL 終端の名前と値が交互に並ぶ。
    let mut fields = message[8..].split(|byte| *byte == 0).map(|field| {
        String::from_utf8(field.to_vec()).expect("起動パラメーターが UTF-8 ではありません")
    });
    let mut parameters = Vec::new();
    while let Some(name) = fields.next().filter(|name| !name.is_empty()) {
        let value = fields.next().expect("起動パラメーターの値がありません");
        parameters.push((name, value));
    }
    parameters
}

/// 平文のローカル接続でスタートアップメッセージを組み立て、その起動パラメーターを返す。
fn sent_startup_parameters(options: ConnectOptions) -> Vec<(String, String)> {
    let mut conn = Connection::connect(options).expect("接続を作成できません");
    assert_eq!(
        conn.request_authentication_start()
            .expect("認証を開始できませんでした"),
        AuthState::Send
    );
    let message = conn.pop_send_queue().expect("StartupMessage がありません");
    startup_parameters(&message)
}

/// options はそのまま送り、固定の client_encoding と DateStyle より前に置くことを確認する。
#[test]
fn test_startup_message_options() {
    let parameters = sent_startup_parameters(ConnectOptions {
        options: Some("-c search_path=app -c client_encoding=LATIN1".to_string()),
        runtime_params: vec![("statement_timeout".to_string(), "5s".to_string())],
        ..options()
    });
    let names: Vec<&str> = parameters.iter().map(|(name, _)| name.as_str()).collect();
    assert_eq!(
        names,
        [
            "user",
            "database",
            "options",
            "statement_timeout",
            "client_encoding",
            "DateStyle"
        ],
        "起動パラメーターの並びが異なります"
    );
    assert_eq!(
        parameters[2].1, "-c search_path=app -c client_encoding=LATIN1",
        "options の値が変わっています"
    );

    // libpq と同じく、空の options は送らない。
    let parameters = sent_startup_parameters(ConnectOptions {
        options: Some(String::new()),
        ..options()
    });
    assert!(
        parameters.iter().all(|(name, _)| name != "options"),
        "空の options を送りました"
    );

    // NUL を含む options はサーバーへ接続する前に拒否する。
    let error = Connection::connect(ConnectOptions {
        options: Some("-c search_path=a\0b".to_string()),
        ..options()
    })
    .err()
    .expect("NUL を含む options を受理しました");
    assert_eq!(
        error.message(),
        "Connection settings must not contain NUL bytes"
    );
}

/// ユーザー名が空の場合は、認証の開始を `InterfaceError` で拒否することを確認する。
#[test]
fn test_authentication_empty_user() {
    let options = ConnectOptions {
        user: String::new(),
        ..options()
    };
    let mut conn = Connection::connect(options).expect("接続を作成できません");
    assert!(matches!(
        conn.request_authentication_start(),
        Err(Error::InterfaceError { .. })
    ));
}

/// SSLRequest に対する応答と、I/O 層からの TLS 検証完了イベントを処理する。
fn start_verified_tls(options: ConnectOptions) -> Connection {
    start_verified_tls_with_binding(options, None)
}

/// 検証済み TLS と、指定したチャネルバインディングデータで認証を開始する。
fn start_verified_tls_with_binding(
    mut options: ConnectOptions,
    channel_binding_data: Option<Vec<u8>>,
) -> Connection {
    options.ssl_mode = SslMode::VerifyFull;
    let mut conn = Connection::connect(options).expect("接続を作成できません");
    assert_eq!(
        conn.request_authentication_start()
            .expect("認証を開始できませんでした"),
        AuthState::Send
    );
    conn.pop_send_queue().expect("SSLRequest がありません");
    conn.feed_bytes(b"S")
        .expect("TLS 応答を供給できませんでした");
    assert_eq!(
        conn.request_authentication_continue()
            .expect("TLS 応答を処理できませんでした"),
        AuthState::Send
    );
    conn.set_secure(true);
    conn.set_channel_binding_data(channel_binding_data);
    assert_eq!(
        conn.request_authentication_send_startup()
            .expect("StartupMessage を構築できませんでした"),
        AuthState::Send
    );
    conn.pop_send_queue().expect("StartupMessage がありません");
    conn
}

#[test]
fn test_authentication_rejects_md5() {
    // TLS の有無に関係なく、MD5 の応答は送信しない。
    for mut conn in [start_plain_authentication(), start_verified_tls(options())] {
        conn.feed_bytes(&authentication_md5(&[1, 2, 3, 4]))
            .expect("サーバー応答を供給できませんでした");
        assert!(matches!(
            conn.request_authentication_continue(),
            Err(e @ Error::NotSupportedError { .. }) if e.message().contains("MD5")
        ));
        assert!(
            conn.pop_send_queue().is_none(),
            "MD5 の応答を送信しようとしました"
        );
        assert!(!conn.is_open());
    }
}

/// TLS で検証した接続と、平文を明示的に許可した外部ホストへの接続では、平文パスワードの要求を
/// `NotSupportedError` で拒否してパスワードを送らずに接続を閉じることを確認する。
/// sslmode=disable のループバックと Unix ソケットの接続では、平文パスワードで認証を完了できる。
#[test]
fn test_authentication_allows_cleartext_only_for_local_development() {
    // 別ホストへの平文接続でも、そのサーバーへ平文のパスワードは送らない。
    let remote = start_plain_authentication_with(ConnectOptions {
        host: "container.example".to_string(),
        ..options()
    });
    for mut conn in [start_verified_tls(options()), remote] {
        conn.feed_bytes(&authentication_cleartext())
            .expect("平文パスワード要求を供給できませんでした");
        assert!(matches!(
            conn.request_authentication_continue(),
            Err(e @ Error::NotSupportedError { .. }) if e.message().contains("Cleartext")
        ));
        assert!(
            conn.pop_send_queue().is_none(),
            "パスワードを送信しようとしました"
        );
        assert!(!conn.is_open());
    }

    // 明示的な sslmode=disable によるループバックと Unix 接続は認証できる。
    for host in ["127.0.0.1", "localhost", "::1", "/"] {
        let mut conn = start_plain_authentication_with(ConnectOptions {
            host: host.to_string(),
            ..options()
        });
        send_cleartext_password(&mut conn);
        conn.feed_bytes(&authentication_ok())
            .expect("認証成功を供給できませんでした");
        assert_eq!(
            conn.request_authentication_continue()
                .expect("認証成功を処理できませんでした"),
            AuthState::NeedRead
        );
        conn.feed_bytes(&ready_for_query(transaction_status::IDLE))
            .expect("ReadyForQuery を供給できませんでした");
        assert_eq!(
            conn.request_authentication_continue()
                .expect("起動を完了できませんでした"),
            AuthState::Success
        );
    }
}

/// ローカル開発用の平文認証応答を処理し、パスワードメッセージを送信キューから取り出す。
fn send_cleartext_password(conn: &mut Connection) {
    conn.feed_bytes(&authentication_cleartext())
        .expect("平文パスワード要求を供給できませんでした");
    assert_eq!(
        conn.request_authentication_continue()
            .expect("ローカルの平文認証が拒否されました"),
        AuthState::Send
    );
    let (message_type, payload) = pop_client_message(conn);
    assert_eq!(message_type, frontend::PASSWORD);
    assert_eq!(payload, b"password\0");
}

/// 余分なデータを含む平文パスワード要求、SCRAM の開始後の平文パスワード要求、パスワード送信後の
/// 重複した要求を拒否し、パスワードを含むエラー応答の内容がエラーに残らないことを確認する。
#[test]
fn test_authentication_validates_cleartext_phase_and_protects_password() {
    // AuthenticationCleartextPassword には方式コード以外のデータはない。
    let mut conn = start_plain_authentication();
    let mut malformed = auth::CLEARTEXT_PASSWORD.to_be_bytes().to_vec();
    malformed.push(0);
    assert_startup_rejected(
        &mut conn,
        &build_message(backend::AUTHENTICATION_REQUEST, &malformed),
    );

    // SCRAM 開始後に別方式へ変更する要求を拒否する。
    let (mut conn, _) = start_scram_authentication();
    assert_startup_rejected(&mut conn, &authentication_cleartext());

    // 認証中の重複要求で、二度目の送信を行ってはいけない。
    let mut conn = start_plain_authentication();
    send_cleartext_password(&mut conn);
    assert_startup_rejected(&mut conn, &authentication_cleartext());

    // サーバーがエラーに資格情報を含めてもその内容はエラーに残らない。
    let mut conn = start_plain_authentication();
    send_cleartext_password(&mut conn);
    conn.feed_bytes(&error_response("28P01", "password"))
        .expect("エラー応答を供給できませんでした");
    let error = conn
        .request_authentication_continue()
        .expect_err("エラー応答後に認証を続行しました");
    assert!(matches!(error, Error::OperationalError { .. }));
    assert!(!format!("{error:?}").contains("password"));
}

fn start_plain_authentication() -> Connection {
    start_plain_authentication_with(options())
}

fn start_plain_authentication_with(options: ConnectOptions) -> Connection {
    let mut conn = Connection::connect(options).expect("接続を作成できません");
    assert_eq!(
        conn.request_authentication_start()
            .expect("認証を開始できませんでした"),
        AuthState::Send
    );
    conn.pop_send_queue().expect("StartupMessage がありません");
    conn
}

/// 不正な起動応答で接続が破棄され、同期境界や送信キューが変わらないことを確認する。
fn assert_startup_rejected(conn: &mut Connection, frame: &[u8]) {
    let before = conn.ready_sequence();
    conn.feed_bytes(frame)
        .expect("起動応答を供給できませんでした");
    assert!(matches!(
        conn.request_authentication_continue(),
        Err(Error::InternalError { .. })
    ));
    assert_eq!(conn.ready_sequence(), before);
    assert!(!conn.is_open());
    assert!(conn.pop_send_queue().is_none());
}

/// AuthenticationOk の前の ReadyForQuery、余分なデータを含む AuthenticationOk、
/// AuthenticationOk の後の重複した AuthenticationOk、idle でない ReadyForQuery、
/// 形式が不正な ReadyForQuery を受け取った場合に、起動を拒否して接続を破棄することを確認する。
#[test]
fn test_authentication_requires_valid_ok_and_ready() {
    let mut conn = start_plain_authentication();
    // ReadyForQuery は AuthenticationOk に代わる成功通知ではない。
    assert_startup_rejected(&mut conn, &ready_for_query(transaction_status::IDLE));

    let mut conn = start_plain_authentication();
    let mut malformed_ok = 0_u32.to_be_bytes().to_vec();
    malformed_ok.push(0);
    assert_startup_rejected(&mut conn, &build_message(b'R', &malformed_ok));

    for frame in [
        authentication_ok(),
        ready_for_query(transaction_status::IN_TRANSACTION),
        build_message(b'Z', b"II"),
    ] {
        let mut conn = start_plain_authentication();
        conn.feed_bytes(&authentication_ok())
            .expect("認証成功を供給できませんでした");
        assert_eq!(
            conn.request_authentication_continue()
                .expect("認証成功を処理できませんでした"),
            AuthState::NeedRead
        );
        // 起動途中の重複 AuthenticationOk と、idle でない/形式不正の Ready を拒否する。
        assert_startup_rejected(&mut conn, &frame);
    }
}

#[test]
fn test_authentication_rejects_parameter_status_breaking_decoding() {
    // 起動時に送った client_encoding=UTF8 と DateStyle=ISO を、サーバーが別の値で
    // 報告した場合は、行を正しく復号できないため認証を終えずに接続を閉じる。
    for (name, value) in [
        ("client_encoding", "SQL_ASCII"),
        ("DateStyle", "Postgres, MDY"),
    ] {
        let mut conn = start_plain_authentication();
        conn.feed_bytes(&authentication_ok())
            .expect("認証成功を供給できませんでした");
        assert_eq!(
            conn.request_authentication_continue()
                .expect("認証成功を処理できませんでした"),
            AuthState::NeedRead
        );
        conn.feed_bytes(&parameter_status(name, value))
            .expect("ParameterStatus を供給できませんでした");
        let error = conn
            .request_authentication_continue()
            .expect_err("復号の前提を崩す起動時の値を受理しました");
        assert!(
            matches!(error, Error::NotSupportedError(_)),
            "未サポートエラーではありません: {error:?}"
        );
        assert!(!conn.is_open());
    }

    // pgbouncer などの接続プーラーは、起動時に送った値を正規化せずにそのまま報告する。
    // PostgreSQL と同じ規則で解釈し、出力形式が ISO の `ISO` は受理する。
    let mut conn = start_plain_authentication();
    let mut server_data = Vec::new();
    server_data.extend_from_slice(&authentication_ok());
    server_data.extend_from_slice(&parameter_status("client_encoding", "UTF8"));
    server_data.extend_from_slice(&parameter_status("DateStyle", "ISO"));
    server_data.extend_from_slice(&backend_key_data(12345, 67890));
    server_data.extend_from_slice(&ready_for_query(transaction_status::IDLE));
    conn.feed_bytes(&server_data)
        .expect("サーバー応答を供給できません");
    while conn
        .request_authentication_continue()
        .expect("接続プーラーが報告した起動時の値を拒否しました")
        != AuthState::Success
    {}
    assert!(conn.is_open());
}

/// 実際のクライアントの初期応答を使い、対応する SCRAM server-first を構築する。
fn start_scram_authentication() -> (Connection, String) {
    let mut conn = start_plain_authentication();
    conn.feed_bytes(&authentication_sasl(&["SCRAM-SHA-256"]))
        .expect("認証要求を供給できませんでした");
    assert_eq!(
        conn.request_authentication_continue()
            .expect("SCRAM を開始できませんでした"),
        AuthState::Send
    );
    let (_, payload) = pop_client_message(&mut conn);
    let payload = payload
        .strip_prefix(b"SCRAM-SHA-256\0")
        .expect("SCRAM の初期応答ではありません");
    let client_first =
        std::str::from_utf8(&payload[4..]).expect("SCRAM の初期応答が UTF-8 ではありません");
    let server_first = ScramServer::new().server_first(client_first);
    (conn, server_first)
}

/// SCRAM の開始後に AuthenticationOk、再度の SASL 要求、SASLFinal が届いた場合と、
/// クライアント最終メッセージを送った後に AuthenticationOk や再度の SASLContinue が届いた場合に、
/// 起動を拒否して接続を破棄することを確認する。
#[test]
fn test_authentication_enforces_scram_order() {
    for frame in [
        authentication_ok(),
        authentication_sasl(&["SCRAM-SHA-256"]),
        authentication_sasl_final(b""),
    ] {
        let (mut conn, _) = start_scram_authentication();
        assert_startup_rejected(&mut conn, &frame);
    }

    for continue_again in [false, true] {
        let (mut conn, server_first) = start_scram_authentication();
        let challenge = authentication_sasl_continue(server_first.as_bytes());
        conn.feed_bytes(&challenge)
            .expect("SCRAM の最初の応答を供給できませんでした");
        assert_eq!(
            conn.request_authentication_continue()
                .expect("SCRAM の最初の応答を処理できませんでした"),
            AuthState::Send
        );
        pop_client_message(&mut conn);
        // 証明待ちの状態では AuthenticationOk も、PBKDF2 の再実行要求も拒否する。
        let invalid = if continue_again {
            challenge
        } else {
            authentication_ok()
        };
        assert_startup_rejected(&mut conn, &invalid);
    }
}

/// SASL の認証方式の一覧に終端がない場合と、終端の後に余分なデータがある場合に、
/// 認証方式を選ばずに起動を拒否することを確認する。
#[test]
fn test_authentication_rejects_malformed_sasl_list() {
    for mechanisms in [b"SCRAM-SHA-256\0".as_slice(), b"OTHER\0\0SCRAM-SHA-256\0\0"] {
        let mut conn = start_plain_authentication();
        let mut payload = 10_u32.to_be_bytes().to_vec();
        payload.extend_from_slice(mechanisms);
        // リストの正しい終端を確認するまでは認証方式を選ばない。
        assert_startup_rejected(&mut conn, &build_message(b'R', &payload));
    }
}

/// SCRAM-SHA-256 の認証で、SASL 初期応答とクライアント最終メッセージの形式を確認し、
/// サーバー最終メッセージ、AuthenticationOk、ReadyForQuery を経て認証が完了することを確認する。
#[test]
fn test_authentication_scram() {
    let mut conn = Connection::connect(options()).expect("接続を作成できません");
    conn.request_authentication_start()
        .expect("認証を開始できません");
    conn.pop_send_queue();

    // サーバーが SCRAM-SHA-256 を要求する。
    conn.feed_bytes(&authentication_sasl(&["SCRAM-SHA-256"]))
        .expect("サーバー応答を供給できません");
    assert_eq!(
        conn.request_authentication_continue()
            .expect("認証を継続できません"),
        AuthState::Send
    );

    // SASL 初期応答を検証する。
    let (message_type, payload) = pop_client_message(&mut conn);
    assert_eq!(message_type, frontend::PASSWORD);
    let mechanism_end = payload
        .iter()
        .position(|&b| b == 0)
        .expect("NUL 終端が見つかりません");
    assert_eq!(&payload[..mechanism_end], b"SCRAM-SHA-256");
    let response_len = i32::from_be_bytes([
        payload[mechanism_end + 1],
        payload[mechanism_end + 2],
        payload[mechanism_end + 3],
        payload[mechanism_end + 4],
    ]) as usize;
    let client_first =
        std::str::from_utf8(&payload[mechanism_end + 5..mechanism_end + 5 + response_len])
            .expect("クライアント最初のメッセージを UTF-8 として解釈できません");
    assert!(client_first.starts_with("n,,n=,r="));

    // サーバー最初のメッセージを送る。
    let server = ScramServer::new();
    let server_first = server.server_first(client_first);
    conn.feed_bytes(&authentication_sasl_continue(server_first.as_bytes()))
        .expect("サーバー応答を供給できません");
    assert_eq!(
        conn.request_authentication_continue()
            .expect("認証を継続できません"),
        AuthState::Send
    );

    // SASL 応答 (クライアント最終メッセージ) を検証する。
    let (message_type, payload) = pop_client_message(&mut conn);
    assert_eq!(message_type, frontend::PASSWORD);
    // SASL 応答は長さフィールドなしのペイロードそのもの。
    let client_final = std::str::from_utf8(&payload)
        .expect("クライアント最終メッセージを UTF-8 として解釈できません");
    assert!(client_final.starts_with("c=biws,r="));
    assert!(client_final.contains(",p="));

    // サーバー最終メッセージを送る。
    let client_first_bare = client_first
        .strip_prefix("n,,")
        .expect("GS2 ヘッダーを除去できません");
    let server_final = server
        .server_final(client_final, b"password", client_first_bare, &server_first)
        .expect("クライアント証明を検証できません");
    conn.feed_bytes(&authentication_sasl_final(server_final.as_bytes()))
        .expect("サーバー応答を供給できません");
    assert_eq!(
        conn.request_authentication_continue()
            .expect("認証を継続できません"),
        AuthState::NeedRead
    );

    // AuthenticationOk と ReadyForQuery で認証完了。
    conn.feed_bytes(&authentication_ok())
        .expect("サーバー応答を供給できません");
    conn.feed_bytes(&ready_for_query(transaction_status::IDLE))
        .expect("サーバー応答を供給できません");
    assert_eq!(
        conn.request_authentication_continue()
            .expect("認証を継続できません"),
        AuthState::NeedRead
    );
    assert_eq!(
        conn.request_authentication_continue()
            .expect("認証を継続できません"),
        AuthState::Success
    );
}

/// SCRAM の交換の途中でサーバーが認証失敗のエラー応答を返した場合に、
/// SQLSTATE 28P01 のエラーを返すことを確認する。
#[test]
fn test_authentication_scram_wrong_password() {
    let mut conn = Connection::connect(options()).expect("接続を作成できません");
    conn.request_authentication_start()
        .expect("認証を開始できません");
    conn.pop_send_queue();

    conn.feed_bytes(&authentication_sasl(&["SCRAM-SHA-256"]))
        .expect("サーバー応答を供給できません");
    conn.request_authentication_continue()
        .expect("認証を継続できません");
    let (_, payload) = pop_client_message(&mut conn);
    let mechanism_end = payload
        .iter()
        .position(|&b| b == 0)
        .expect("NUL 終端が見つかりません");
    let response_len = i32::from_be_bytes([
        payload[mechanism_end + 1],
        payload[mechanism_end + 2],
        payload[mechanism_end + 3],
        payload[mechanism_end + 4],
    ]) as usize;
    let client_first =
        std::str::from_utf8(&payload[mechanism_end + 5..mechanism_end + 5 + response_len])
            .expect("クライアント最初のメッセージを UTF-8 として解釈できません");

    let server = ScramServer::new();
    let server_first = server.server_first(client_first);
    conn.feed_bytes(&authentication_sasl_continue(server_first.as_bytes()))
        .expect("サーバー応答を供給できません");
    conn.request_authentication_continue()
        .expect("認証を継続できません");
    let (_, payload) = pop_client_message(&mut conn);
    // SASL 応答は長さフィールドなしのペイロードそのもの。
    std::str::from_utf8(&payload).expect("クライアント最終メッセージを UTF-8 として解釈できません");

    // サーバーが認証失敗としてエラー応答を返す。
    conn.feed_bytes(&error_response(
        "28P01",
        "password authentication failed for user \"postgres\"",
    ))
    .expect("サーバー応答を供給できません");
    assert!(matches!(
        conn.request_authentication_continue(),
        Err(e) if e.code() == Some("28P01")
    ));
}

/// 対応しない認証方式 (GSSAPI) の要求を `NotSupportedError` で拒否することを確認する。
#[test]
fn test_authentication_unsupported_method() {
    let mut conn = Connection::connect(options()).expect("接続を作成できません");
    conn.request_authentication_start()
        .expect("認証を開始できません");
    conn.pop_send_queue();

    // 未対応の認証方式 (GSSAPI = 7)。
    let mut payload = 7_u32.to_be_bytes().to_vec();
    payload.extend_from_slice(b"test-data");
    conn.feed_bytes(&build_message(b'R', &payload))
        .expect("サーバー応答を供給できません");
    assert!(matches!(
        conn.request_authentication_continue(),
        Err(Error::NotSupportedError { .. })
    ));
}

/// SCRAM-SHA-256 を含まない SASL の認証方式の一覧を `NotSupportedError` で拒否することを確認する。
#[test]
fn test_authentication_sasl_unsupported_mechanism() {
    let mut conn = Connection::connect(options()).expect("接続を作成できません");
    conn.request_authentication_start()
        .expect("認証を開始できません");
    conn.pop_send_queue();

    // SCRAM-SHA-256 を含まないメカニズムリスト。
    conn.feed_bytes(&authentication_sasl(&["SCRAM-SHA-1", "PLAIN"]))
        .expect("サーバー応答を供給できません");
    assert!(matches!(
        conn.request_authentication_continue(),
        Err(Error::NotSupportedError { .. })
    ));
}

/// require_auth が認証を省略したサーバーを拒否することを確認する。
#[test]
fn test_require_auth_rejects_unauthenticated_server() {
    let options = ConnectOptions {
        require_auth: RequireAuth::parse("scram-sha-256").expect("認証要件を解析できません"),
        ..options()
    };
    let mut conn = start_plain_authentication_with(options);
    conn.feed_bytes(&authentication_ok())
        .expect("認証成功を供給できませんでした");
    let error = conn
        .request_authentication_continue()
        .expect_err("認証を省略したサーバーを受理しました");
    assert!(
        matches!(error, Error::OperationalError(_)),
        "認証要件のエラーではありません: {error:?}"
    );
    assert!(!conn.is_open(), "拒否した接続が開いたままです");
}

/// require_auth=none なら認証を省略したサーバーを受け入れることを確認する。
#[test]
fn test_require_auth_allows_none() {
    let options = ConnectOptions {
        require_auth: RequireAuth::parse("none").expect("認証要件を解析できません"),
        ..options()
    };
    let mut conn = start_plain_authentication_with(options);
    conn.feed_bytes(&authentication_ok())
        .expect("認証成功を供給できませんでした");
    assert_eq!(
        conn.request_authentication_continue()
            .expect("認証を省略したサーバーを拒否しました"),
        AuthState::NeedRead
    );
    conn.feed_bytes(&ready_for_query(transaction_status::IDLE))
        .expect("ReadyForQuery を供給できませんでした");
    assert_eq!(
        conn.request_authentication_continue()
            .expect("起動を完了できませんでした"),
        AuthState::Success
    );
}

/// require_auth が許可しない平文パスワード要求へ応答しないことを確認する。
#[test]
fn test_require_auth_rejects_cleartext() {
    let options = ConnectOptions {
        require_auth: RequireAuth::parse("scram-sha-256").expect("認証要件を解析できません"),
        ..options()
    };
    let mut conn = start_plain_authentication_with(options);
    conn.feed_bytes(&authentication_cleartext())
        .expect("平文パスワード要求を供給できませんでした");
    let error = conn
        .request_authentication_continue()
        .expect_err("許可しない平文パスワード要求を受理しました");
    assert!(
        matches!(error, Error::OperationalError(_)),
        "認証要件のエラーではありません: {error:?}"
    );
    assert!(
        conn.pop_send_queue().is_none(),
        "拒否した認証要求へ応答しました"
    );
}

/// require_auth が許可した SCRAM を OAuth より優先して選ぶことを確認する。
#[test]
fn test_require_auth_selects_allowed_sasl_mechanism() {
    let options = ConnectOptions {
        oauth_token: Some("token-placeholder".to_string()),
        require_auth: RequireAuth::parse("scram-sha-256").expect("認証要件を解析できません"),
        ..options()
    };
    let mut conn = start_verified_tls(options);
    conn.feed_bytes(&authentication_sasl(&["OAUTHBEARER", "SCRAM-SHA-256"]))
        .expect("SASL の認証要求を供給できませんでした");
    assert_eq!(
        conn.request_authentication_continue()
            .expect("SCRAM-SHA-256 を開始できませんでした"),
        AuthState::Send
    );
    let (_, payload) = pop_client_message(&mut conn);
    assert!(
        payload.starts_with(b"SCRAM-SHA-256\0"),
        "require_auth が許可した認証方式を選んでいません"
    );
}

/// SCRAM-SHA-256-PLUS を選び、c= 属性に TLS 証明書ハッシュを含めることを確認する。
#[test]
fn test_channel_binding_plus_authentication() {
    let options = ConnectOptions {
        channel_binding: ChannelBinding::Require,
        ..options()
    };
    let binding_data = vec![0xAB; 32];
    let mut conn = start_verified_tls_with_binding(options, Some(binding_data.clone()));
    conn.feed_bytes(&authentication_sasl(&[
        "SCRAM-SHA-256",
        "SCRAM-SHA-256-PLUS",
    ]))
    .expect("SASL の認証要求を供給できませんでした");
    assert_eq!(
        conn.request_authentication_continue()
            .expect("SCRAM-SHA-256-PLUS を開始できませんでした"),
        AuthState::Send
    );
    let (message_type, payload) = pop_client_message(&mut conn);
    assert_eq!(message_type, frontend::PASSWORD);
    let mechanism_end = payload
        .iter()
        .position(|&byte| byte == 0)
        .expect("メカニズム名の終端がありません");
    assert_eq!(&payload[..mechanism_end], b"SCRAM-SHA-256-PLUS");
    let response_len = i32::from_be_bytes([
        payload[mechanism_end + 1],
        payload[mechanism_end + 2],
        payload[mechanism_end + 3],
        payload[mechanism_end + 4],
    ]) as usize;
    let client_first =
        std::str::from_utf8(&payload[mechanism_end + 5..mechanism_end + 5 + response_len])
            .expect("クライアント最初のメッセージを UTF-8 として解釈できません");
    assert!(
        client_first.starts_with("p=tls-server-end-point,,"),
        "PLUS の GS2 ヘッダーが一致しません: {client_first}"
    );

    let server = ScramServer::new();
    let server_first = server.server_first(client_first);
    conn.feed_bytes(&authentication_sasl_continue(server_first.as_bytes()))
        .expect("サーバー最初のメッセージを供給できませんでした");
    assert_eq!(
        conn.request_authentication_continue()
            .expect("SCRAM のクライアント最終メッセージを作成できませんでした"),
        AuthState::Send
    );
    let (message_type, payload) = pop_client_message(&mut conn);
    assert_eq!(message_type, frontend::PASSWORD);
    let client_final = std::str::from_utf8(&payload)
        .expect("クライアント最終メッセージを UTF-8 として解釈できません");
    let mut channel_binding_input = b"p=tls-server-end-point,,".to_vec();
    channel_binding_input.extend_from_slice(&binding_data);
    let expected_prefix = format!("c={},r=", Base64::encode_string(&channel_binding_input));
    assert!(
        client_final.starts_with(&expected_prefix),
        "c= 属性にチャネルバインディングデータが含まれていません: {client_final}"
    );
}

/// channel_binding=require が TLS 証明書ハッシュのない接続を拒否することを確認する。
#[test]
fn test_channel_binding_require_rejects_missing_data() {
    let options = ConnectOptions {
        channel_binding: ChannelBinding::Require,
        ..options()
    };
    let mut conn = start_verified_tls_with_binding(options, None);
    conn.feed_bytes(&authentication_sasl(&[
        "SCRAM-SHA-256",
        "SCRAM-SHA-256-PLUS",
    ]))
    .expect("SASL の認証要求を供給できませんでした");
    let error = conn
        .request_authentication_continue()
        .expect_err("チャネルバインディングデータなしで PLUS を開始しました");
    assert!(
        matches!(error, Error::NotSupportedError(_)),
        "未サポートエラーではありません: {error:?}"
    );
}

/// channel_binding=disable は PLUS が提示されても通常の SCRAM を選ぶことを確認する。
#[test]
fn test_channel_binding_disable_uses_scram() {
    let options = ConnectOptions {
        channel_binding: ChannelBinding::Disable,
        ..options()
    };
    let mut conn = start_verified_tls_with_binding(options, Some(vec![0xAB; 32]));
    conn.feed_bytes(&authentication_sasl(&[
        "SCRAM-SHA-256",
        "SCRAM-SHA-256-PLUS",
    ]))
    .expect("SASL の認証要求を供給できませんでした");
    assert_eq!(
        conn.request_authentication_continue()
            .expect("SCRAM-SHA-256 を開始できませんでした"),
        AuthState::Send
    );
    let (_, payload) = pop_client_message(&mut conn);
    assert!(
        payload.starts_with(b"SCRAM-SHA-256\0"),
        "無効化したチャネルバインディングを選びました"
    );
}

/// channel_binding=prefer はデータがなければ通常の SCRAM へフォールバックすることを確認する。
#[test]
fn test_channel_binding_prefer_falls_back_to_scram() {
    let mut conn = start_verified_tls_with_binding(options(), None);
    conn.feed_bytes(&authentication_sasl(&[
        "SCRAM-SHA-256",
        "SCRAM-SHA-256-PLUS",
    ]))
    .expect("SASL の認証要求を供給できませんでした");
    assert_eq!(
        conn.request_authentication_continue()
            .expect("SCRAM-SHA-256 を開始できませんでした"),
        AuthState::Send
    );
    let (_, payload) = pop_client_message(&mut conn);
    assert!(
        payload.starts_with(b"SCRAM-SHA-256\0"),
        "フォールバック時に SCRAM-SHA-256-PLUS を選びました"
    );
    let mechanism_end = payload
        .iter()
        .position(|&byte| byte == 0)
        .expect("メカニズム名の終端がありません");
    let response_len = i32::from_be_bytes([
        payload[mechanism_end + 1],
        payload[mechanism_end + 2],
        payload[mechanism_end + 3],
        payload[mechanism_end + 4],
    ]) as usize;
    let client_first =
        std::str::from_utf8(&payload[mechanism_end + 5..mechanism_end + 5 + response_len])
            .expect("クライアント最初のメッセージを UTF-8 として解釈できません");
    assert!(
        client_first.starts_with("y,,"),
        "TLS 接続のフォールバックで y,, を使っていません: {client_first}"
    );
}

/// channel_binding=require は PLUS を提示しないサーバーを拒否することを確認する。
#[test]
fn test_channel_binding_require_rejects_without_plus() {
    let options = ConnectOptions {
        channel_binding: ChannelBinding::Require,
        ..options()
    };
    let mut conn = start_verified_tls_with_binding(options, Some(vec![0xAB; 32]));
    conn.feed_bytes(&authentication_sasl(&["SCRAM-SHA-256"]))
        .expect("SASL の認証要求を供給できませんでした");
    let error = conn
        .request_authentication_continue()
        .expect_err("PLUS なしで channel_binding=require を開始しました");
    assert!(
        matches!(error, Error::NotSupportedError(_)),
        "未サポートエラーではありません: {error:?}"
    );
}

/// channel_binding=require が認証を省略したサーバーを拒否することを確認する。
#[test]
fn test_channel_binding_require_rejects_unauthenticated_server() {
    let options = ConnectOptions {
        channel_binding: ChannelBinding::Require,
        ..options()
    };
    let mut conn = start_verified_tls_with_binding(options, Some(vec![0xAB; 32]));
    conn.feed_bytes(&authentication_ok())
        .expect("認証成功を供給できませんでした");
    let error = conn
        .request_authentication_continue()
        .expect_err("認証を省略したサーバーで channel_binding=require を受理しました");
    assert!(
        matches!(error, Error::NotSupportedError(_)),
        "未サポートエラーではありません: {error:?}"
    );
}

fn start_oauth_authentication() -> Connection {
    let mut conn = start_verified_tls(ConnectOptions {
        oauth_token: Some("token-placeholder".to_string()),
        ..options()
    });
    // 外部トークンが設定されている場合、検証済み TLS では OAUTHBEARER を選ぶ。
    conn.feed_bytes(&authentication_sasl(&["SCRAM-SHA-256", "OAUTHBEARER"]))
        .expect("サーバー応答を供給できません");
    assert_eq!(
        conn.request_authentication_continue()
            .expect("OAuth 認証を開始できませんでした"),
        AuthState::Send
    );
    conn
}

/// 検証済み TLS でトークンを設定すると OAUTHBEARER を選んでホストとポートを含まない初期応答を送り、
/// SASLFinal なしで AuthenticationOk と ReadyForQuery を受けて認証が完了することを確認する。
#[test]
fn test_authentication_oauth() {
    let mut conn = start_oauth_authentication();
    let (message_type, payload) = pop_client_message(&mut conn);
    assert_eq!(message_type, frontend::PASSWORD);
    let initial = payload
        .strip_prefix(b"OAUTHBEARER\0")
        .expect("選ばれた認証方式が OAUTHBEARER ではありません");
    let (length, response) = initial.split_at(4);
    let len = u32::from_be_bytes(length.try_into().expect("長さが 4 バイトではありません"));
    assert_eq!(len as usize, response.len());
    // RFC 7628 の初期応答。libpq と同じく host / port は含めない。
    assert_eq!(response, b"n,,\x01auth=Bearer token-placeholder\x01\x01");

    // PostgreSQL の OAuth 成功時は SASLFinal がなく、直接 AuthenticationOk を受信する。
    conn.feed_bytes(&authentication_ok())
        .expect("認証成功を供給できませんでした");
    conn.feed_bytes(&ready_for_query(transaction_status::IDLE))
        .expect("ReadyForQuery を供給できませんでした");
    assert_eq!(
        conn.request_authentication_continue()
            .expect("認証成功を処理できませんでした"),
        AuthState::NeedRead
    );
    assert_eq!(
        conn.request_authentication_continue()
            .expect("起動を完了できませんでした"),
        AuthState::Success
    );
}

#[test]
fn test_authentication_oauth_requires_verified_tls() {
    // TLS が必須でも名前を検証しないモードでは OAuth トークンを設定できない。
    for (host, ssl_mode) in [
        ("127.0.0.1", SslMode::Disabled),
        ("/", SslMode::Disabled),
        ("127.0.0.1", SslMode::Required),
        ("127.0.0.1", SslMode::VerifyCa),
    ] {
        assert!(
            Connection::connect(ConnectOptions {
                host: host.to_string(),
                oauth_token: Some("token-placeholder".to_string()),
                ssl_mode,
                ..options()
            })
            .is_err()
        );
    }
}

#[test]
fn test_authentication_oauth_does_not_send_invalid_tokens() {
    // 空・空白を含む値・サーバーの受信上限を超える値は、TLS でも送信しない。
    let oversized = "a".repeat(65_535);
    for token in ["", "token placeholder", &oversized] {
        let mut conn = start_verified_tls(ConnectOptions {
            oauth_token: Some(token.to_string()),
            ..options()
        });
        conn.feed_bytes(&authentication_sasl(&["OAUTHBEARER"]))
            .expect("サーバー応答を供給できませんでした");
        assert!(matches!(
            conn.request_authentication_continue(),
            Err(Error::InterfaceError { .. })
        ));
        assert!(conn.pop_send_queue().is_none());
    }
}

/// OAuth トークンを送り、サーバーの拒否 (RFC 7628 §3.2.3 のエラー応答) を受け取った接続を返す。
///
/// 拒否を受けたクライアントが 0x01 の 1 バイトだけの応答を返すことも確かめる。
fn start_rejected_oauth_authentication() -> Connection {
    let mut conn = start_oauth_authentication();
    pop_client_message(&mut conn);

    conn.feed_bytes(&authentication_sasl_continue(
        br#"{ "status": "invalid_token" }"#,
    ))
    .expect("サーバー応答を供給できません");
    // 拒否を受けた時点では失敗を確定させず、サーバーが交換を終えるための応答を送る。
    assert_eq!(
        conn.request_authentication_continue()
            .expect("トークンの拒否への応答を用意できませんでした"),
        AuthState::Send
    );
    // SASLResponse (型 'p') の本文は kvsep の 1 バイトだけで、トークンを再送しない。
    assert_eq!(
        conn.pop_send_queue()
            .expect("トークンの拒否への応答が送信キューにありません"),
        build_message(b'p', &[0x01])
    );
    assert!(conn.pop_send_queue().is_none());
    assert!(conn.is_open());
    conn
}

/// トークンの拒否に 0x01 の 1 バイトだけで応答し、
/// その後のエラー応答で `NeedOAuthToken` を返すことを確認する。
/// エラーにはサーバーの本文を含めず、接続を閉じて何も送らない。
#[test]
fn test_authentication_oauth_token_rejected() {
    let mut conn = start_rejected_oauth_authentication();

    // サーバーは 0x01 の応答を受けてから、エラー応答で認証の失敗を確定させる。
    // 本文は呼び出し側へ渡さず、新しいトークンでの接続のやり直しを求める。
    conn.feed_bytes(&error_response("28000", "token-placeholder"))
        .expect("サーバー応答を供給できません");
    let error = conn
        .request_authentication_continue()
        .expect_err("拒否された接続で認証を続行しました");
    assert!(matches!(error, Error::NeedOAuthToken));
    assert!(!format!("{error:?}").contains("token-placeholder"));
    assert!(!conn.is_open());
    assert!(conn.pop_send_queue().is_none());
}

#[test]
fn test_authentication_oauth_rejected_server_must_fail_the_exchange() {
    // 拒否を伝えた後のサーバーに許されるのはエラー応答だけである。
    // 成功や追加のチャレンジを返すサーバーとは認証を続けない。
    for response in [
        authentication_ok(),
        authentication_sasl_continue(br#"{ "status": "invalid_token" }"#),
        authentication_sasl_final(b""),
    ] {
        let mut conn = start_rejected_oauth_authentication();
        assert_startup_rejected(&mut conn, &response);
    }
}

/// OAUTHBEARER の初期応答を送った後に SASLFinal が届いた場合に、
/// 起動を拒否して接続を破棄することを確認する。
#[test]
fn test_authentication_oauth_rejects_sasl_final() {
    let mut conn = start_oauth_authentication();
    pop_client_message(&mut conn);

    // OAUTHBEARER の成功に SASLFinal は使わない。
    assert_startup_rejected(&mut conn, &authentication_sasl_final(b""));
}

/// OAuth 認証の途中と AuthenticationOk の後のどちらでエラー応答が届いても、
/// エラーにサーバーの本文を含めず、SQLSTATE だけを残すことを確認する。
#[test]
fn test_authentication_oauth_does_not_expose_server_error_fields() {
    for authenticated in [false, true] {
        let mut conn = start_oauth_authentication();
        pop_client_message(&mut conn);
        if authenticated {
            conn.feed_bytes(&authentication_ok())
                .expect("認証成功を供給できませんでした");
            assert_eq!(
                conn.request_authentication_continue()
                    .expect("認証成功を処理できませんでした"),
                AuthState::NeedRead
            );
        }
        // エラーに認証情報を反映するサーバーでも、呼び出し側へ返す本文は固定である。
        conn.feed_bytes(&error_response("28P01", "token-placeholder"))
            .expect("サーバー応答を供給できませんでした");
        let error = conn
            .request_authentication_continue()
            .expect_err("エラー応答後に認証を続行しました");
        assert!(matches!(error, Error::OperationalError { .. }));
        assert!(!format!("{error:?}").contains("token-placeholder"));
        // SQLSTATE は残り、認証の失敗であることを呼び出し側が判定できる。
        assert_eq!(error.code(), Some("28P01"));
    }
}

#[test]
fn test_startup_error_after_credentials_keeps_sqlstate_class() {
    // 資格情報を送った後のエラーでも、SQLSTATE のクラスに応じた種別になる。
    // 接続数の上限 (53300) や起動中 (57P03) は再試行でき、
    // 存在しないデータベース (3D000) は設定の誤りである。
    for (code, is_expected_kind) in [
        (
            "53300",
            (|error| matches!(error, Error::OperationalError { .. })) as fn(&Error) -> bool,
        ),
        ("57P03", |error| {
            matches!(error, Error::OperationalError { .. })
        }),
        ("3D000", |error| {
            matches!(error, Error::ProgrammingError { .. })
        }),
    ] {
        let mut conn = start_oauth_authentication();
        pop_client_message(&mut conn);
        conn.feed_bytes(&authentication_ok())
            .expect("認証成功を供給できませんでした");
        conn.request_authentication_continue()
            .expect("認証成功を処理できませんでした");
        conn.feed_bytes(&error_response(code, "token-placeholder"))
            .expect("サーバー応答を供給できませんでした");
        let error = conn
            .request_authentication_continue()
            .expect_err("エラー応答後に認証を続行しました");
        assert!(
            is_expected_kind(&error),
            "{code} の種別が違います: {error:?}"
        );
        assert_eq!(error.code(), Some(code));
        assert!(!format!("{error:?}").contains("token-placeholder"));
    }
}

#[test]
fn test_startup_error_after_credentials_drops_malformed_sqlstate() {
    // SQLSTATE の形式 (数字と英大文字の 5 文字) に合わない値は、資格情報の断片を
    // 運べるため残さない。
    for code in ["token", "28p01", "28P0", "28P011", "28 01", ""] {
        let mut conn = start_oauth_authentication();
        pop_client_message(&mut conn);
        conn.feed_bytes(&error_response(code, "token-placeholder"))
            .expect("サーバー応答を供給できませんでした");
        let error = conn
            .request_authentication_continue()
            .expect_err("エラー応答後に認証を続行しました");
        assert!(matches!(error, Error::OperationalError { .. }));
        assert_eq!(error.code(), None, "{code:?} が SQLSTATE として残りました");
        let debug = format!("{error:?}");
        assert!(
            !debug.contains("token"),
            "{code:?} がエラーに残りました: {debug}"
        );
    }
}

#[test]
fn test_empty_password_is_rejected_before_sending() {
    // パスワードの設定漏れは、サーバーへ何も送らずに接続の失敗として返す。
    // 平文と SCRAM のどちらを求められても、認証メッセージを送信キューに積まない。
    let sasl = {
        let mut payload = 10_u32.to_be_bytes().to_vec();
        payload.extend_from_slice(b"SCRAM-SHA-256\0\0");
        build_message(b'R', &payload)
    };
    for (label, request) in [("平文", authentication_cleartext()), ("SCRAM", sasl)] {
        let mut conn = start_plain_authentication_with(ConnectOptions {
            password: Vec::new(),
            ..options()
        });
        conn.feed_bytes(&request)
            .expect("サーバー応答を供給できません");
        let error = conn
            .request_authentication_continue()
            .expect_err("空のパスワードのまま認証を続けました");
        assert!(
            matches!(error, Error::OperationalError { .. }),
            "{label} で接続の失敗になっていません: {error:?}"
        );
        assert_eq!(
            error.message(),
            "No password supplied for password authentication"
        );
        assert!(
            conn.pop_send_queue().is_none(),
            "{label} で認証メッセージを送信キューに積みました"
        );
        assert!(!conn.is_open(), "{label} で接続が開いたままです");
    }
}

/// UTF-8 として不正な本文を持つ、エラー応答と同じ形式のペイロードを組み立てる。
///
/// 本文は EUC-JP の「接続」で、サーバーのメッセージのロケールが UTF-8 でない場合を表す。
fn non_utf8_field_payload(code: &str) -> Vec<u8> {
    let mut payload = Vec::new();
    payload.push(b'S');
    payload.extend_from_slice(b"FATAL\0");
    payload.push(b'C');
    payload.extend_from_slice(code.as_bytes());
    payload.push(0);
    payload.push(b'M');
    payload.extend_from_slice(&[0xC0, 0xDC, 0xC2, 0xB3]);
    payload.push(0);
    payload.push(0);
    payload
}

#[test]
fn test_startup_error_in_non_utf8_encoding_keeps_sqlstate() {
    // 起動の途中のエラーは client_encoding へ変換されずに届くことがある。
    // 本文を読めなくても、接続数の上限 (53300) であることは呼び出し側へ伝える。
    let mut conn = Connection::connect(options()).expect("接続を作成できません");
    conn.request_authentication_start()
        .expect("認証を開始できません");
    conn.pop_send_queue();

    conn.feed_bytes(&build_message(b'E', &non_utf8_field_payload("53300")))
        .expect("サーバー応答を供給できません");
    let error = conn
        .request_authentication_continue()
        .expect_err("エラー応答後に認証を続行しました");
    assert!(
        matches!(error, Error::OperationalError { .. }),
        "接続数の上限が運用上のエラーになっていません: {error:?}"
    );
    assert_eq!(error.code(), Some("53300"));
    // 読めない部分は置換文字になり、不正なバイト列を文字列に持ち込まない。
    assert!(error.message().contains('\u{FFFD}'));
    assert!(!conn.is_open());
}

#[test]
fn test_startup_error_with_broken_structure_is_rejected() {
    // 本文の文字コードは問わないが、フィールドの構造が壊れた応答は受け付けない。
    let mut payload = non_utf8_field_payload("53300");
    // 終端の 0 を落とす。
    payload.pop();
    let mut conn = Connection::connect(options()).expect("接続を作成できません");
    conn.request_authentication_start()
        .expect("認証を開始できません");
    conn.pop_send_queue();
    assert_startup_rejected(&mut conn, &build_message(b'E', &payload));
}

#[test]
fn test_startup_notice_in_non_utf8_encoding_does_not_fail_startup() {
    // 起動の途中の NOTICE も変換されずに届くことがある。本文を読めないことを理由に
    // 接続を失敗させない。
    let mut conn = Connection::connect(options()).expect("接続を作成できません");
    conn.request_authentication_start()
        .expect("認証を開始できません");
    conn.pop_send_queue();

    conn.feed_bytes(&authentication_ok())
        .expect("サーバー応答を供給できません");
    conn.feed_bytes(&build_message(b'N', &non_utf8_field_payload("01000")))
        .expect("サーバー応答を供給できません");
    conn.feed_bytes(&ready_for_query(transaction_status::IDLE))
        .expect("サーバー応答を供給できません");
    assert_eq!(
        conn.request_authentication_continue()
            .expect("認証成功を処理できませんでした"),
        AuthState::NeedRead
    );
    assert_eq!(
        conn.request_authentication_continue()
            .expect("NOTICE を処理できませんでした"),
        AuthState::NeedRead
    );
    assert_eq!(
        conn.request_authentication_continue()
            .expect("起動完了を処理できませんでした"),
        AuthState::Success
    );
    let notice = conn.pop_notice().expect("NOTICE がキューにありません");
    assert_eq!(notice.code, "01000");
    assert!(notice.message.contains('\u{FFFD}'));
}

#[test]
fn test_error_in_non_utf8_encoding_is_rejected_after_startup() {
    // 起動を終えた接続では client_encoding を UTF8 に固定している。
    // UTF-8 でない本文は前提の崩れなので、置換せずに接続を閉じる。
    let mut conn = connect_authenticated();
    conn.feed_bytes(&build_message(b'E', &non_utf8_field_payload("42601")))
        .expect("サーバー応答を供給できません");
    let error = run_query(&mut conn, "SELECT 1", false).expect_err("不正な応答を受け付けました");
    assert!(
        matches!(error, Error::InternalError { .. }),
        "プロトコルの前提の崩れとして扱われていません: {error:?}"
    );
    assert_eq!(error.code(), None);
}

#[test]
fn test_authentication_notice_is_queued() {
    // 認証中に届いた NOTICE も利用者が確認できるようにキューへ積まれる。
    let mut conn = Connection::connect(options()).expect("接続を作成できません");
    conn.request_authentication_start()
        .expect("認証を開始できません");
    conn.pop_send_queue();

    conn.feed_bytes(&authentication_ok())
        .expect("サーバー応答を供給できません");
    conn.feed_bytes(&notice_response("01000", "startup notice"))
        .expect("サーバー応答を供給できません");
    conn.feed_bytes(&ready_for_query(transaction_status::IDLE))
        .expect("サーバー応答を供給できません");
    assert_eq!(
        conn.request_authentication_continue()
            .expect("認証を継続できません"),
        AuthState::NeedRead
    );
    assert_eq!(
        conn.request_authentication_continue()
            .expect("認証を継続できません"),
        AuthState::NeedRead
    );
    assert_eq!(
        conn.request_authentication_continue()
            .expect("認証を継続できません"),
        AuthState::Success
    );

    let notice = conn
        .pop_notice()
        .expect("認証中の NOTICE がキューに積まれていません");
    assert_eq!(notice.code, "01000", "SQLSTATE が一致しません");
    assert_eq!(
        notice.message, "startup notice",
        "NOTICE のメッセージが一致しません"
    );
}

#[test]
fn test_notice_queue_is_bounded() {
    // 上限を超えた NOTICE は古いものから捨て、メモリを無制限に増やさない。
    let mut bounded = options();
    bounded.max_notice_queue = 2;
    let mut conn = connect_authenticated_with(bounded);

    conn.send_query("SELECT 1").expect("クエリを送信できません");
    let mut server_data = Vec::new();
    for message in ["first", "second", "third"] {
        server_data.extend_from_slice(&notice_response("01000", message));
    }
    server_data.extend_from_slice(&command_complete("SELECT 1"));
    server_data.extend_from_slice(&ready_for_query(transaction_status::IDLE));
    conn.feed_bytes(&server_data)
        .expect("クエリの応答を供給できません");
    conn.read_query_result(false)
        .expect("クエリの結果を読み込めません");

    assert_eq!(
        conn.pop_notice().expect("NOTICE を取得できません").message,
        "second"
    );
    assert_eq!(
        conn.pop_notice().expect("NOTICE を取得できません").message,
        "third"
    );
    assert!(conn.pop_notice().is_none());
}

#[test]
fn test_authentication_oauth_without_token() {
    // トークンなしでサーバーが OAUTHBEARER のみ提供する場合は失敗する。
    let mut conn = Connection::connect(options()).expect("接続を作成できません");
    conn.request_authentication_start()
        .expect("認証を開始できません");
    conn.pop_send_queue();

    conn.feed_bytes(&authentication_sasl(&["OAUTHBEARER"]))
        .expect("サーバー応答を供給できません");
    assert!(matches!(
        conn.request_authentication_continue(),
        Err(Error::NotSupportedError { .. })
    ));
}

/// 単純クエリの SELECT の応答から行の値、件数、コマンドタグを読み取り、
/// 結果が完了状態になることを確認する。
#[test]
fn test_query_select() {
    let mut conn = connect_authenticated();

    // サーバー応答を先に供給しておく。
    let mut server_data = Vec::new();
    server_data.extend_from_slice(&row_description(&[("?column?", oid::INT4)]));
    server_data.extend_from_slice(&data_row(&[Some(b"1")]));
    server_data.extend_from_slice(&command_complete("SELECT 1"));
    server_data.extend_from_slice(&ready_for_query(transaction_status::IDLE));
    conn.feed_bytes(&server_data)
        .expect("サーバー応答を供給できません");

    let affected = run_query(&mut conn, "SELECT 1", false).expect("クエリを実行できません");
    assert_eq!(affected, 1);

    let result = conn.result().expect("クエリ結果を取得できません");
    assert_eq!(result.rows.len(), 1);
    assert_eq!(result.rows[0][0], Value::Int4(1));
    assert_eq!(result.tag.as_deref(), Some("SELECT 1"));
    assert!(result.is_done());
}

#[test]
fn test_query_rejects_binary_result_format() {
    // 拡張クエリの Bind で結果形式コードを 0 件 (すべてテキスト) で要求しているため、
    // サーバーがバイナリ形式を返した場合は復号せずに拒否する。
    let mut conn = connect_authenticated();

    let mut server_data = Vec::new();
    server_data.extend_from_slice(&row_description_with_format(&[("?column?", oid::INT4)], 1));
    // バイナリの INT4 1 は NUL を 3 個含むが、UTF-8 としては不正ではない。
    server_data.extend_from_slice(&data_row(&[Some(&[0, 0, 0, 1])]));
    server_data.extend_from_slice(&command_complete("SELECT 1"));
    server_data.extend_from_slice(&ready_for_query(transaction_status::IDLE));
    conn.feed_bytes(&server_data)
        .expect("サーバー応答を供給できません");

    let error =
        run_query(&mut conn, "SELECT 1", false).expect_err("バイナリ形式の結果を受理しました");
    assert!(
        matches!(error, Error::InternalError(_)),
        "内部エラーではありません: {error:?}"
    );
}

/// NULL と空文字列を区別して復号し、TEXT / INT8 / BOOL の列の値に変換することを確認する。
#[test]
fn test_query_with_null_and_empty() {
    let mut conn = connect_authenticated();

    let mut server_data = Vec::new();
    server_data.extend_from_slice(&row_description(&[
        ("a", oid::TEXT),
        ("b", oid::INT8),
        ("c", oid::BOOL),
    ]));
    server_data.extend_from_slice(&data_row(&[None, Some(b"42"), Some(b"t")]));
    server_data.extend_from_slice(&data_row(&[Some(b""), None, Some(b"f")]));
    server_data.extend_from_slice(&command_complete("SELECT 2"));
    server_data.extend_from_slice(&ready_for_query(transaction_status::IDLE));
    conn.feed_bytes(&server_data)
        .expect("サーバー応答を供給できません");

    run_query(&mut conn, "SELECT a, b, c FROM t", false).expect("クエリを実行できません");
    let result = conn.result().expect("クエリ結果を取得できません");
    assert_eq!(result.rows.len(), 2);
    assert_eq!(result.rows[0][0], Value::Null);
    assert_eq!(result.rows[0][1], Value::Int8(42));
    assert_eq!(result.rows[0][2], Value::Bool(true));
    assert_eq!(result.rows[1][0], Value::Text(String::new()));
    assert_eq!(result.rows[1][1], Value::Null);
    assert_eq!(result.rows[1][2], Value::Bool(false));
}

#[test]
fn test_query_rejects_data_row_with_wrong_field_count() {
    // libpq の getAnotherTuple は、行の列数が RowDescription のフィールド数と
    // 一致しないメッセージを "unexpected field count in D message" として拒否する。
    // 列数が少ないまま受理すると、列名から引く値の位置がずれてパニックしうる。
    // 列数が多いまま受理すると、宣言されたフィールドに対応しない値が混ざる。
    let cases: [&[Option<&[u8]>]; 2] = [&[Some(b"1")], &[Some(b"1"), Some(b"2"), Some(b"3")]];
    for values in cases {
        let mut conn = connect_authenticated();

        let mut server_data = Vec::new();
        server_data.extend_from_slice(&row_description(&[("a", oid::INT4), ("b", oid::INT4)]));
        server_data.extend_from_slice(&data_row(values));
        server_data.extend_from_slice(&command_complete("SELECT 1"));
        server_data.extend_from_slice(&ready_for_query(transaction_status::IDLE));
        conn.feed_bytes(&server_data)
            .expect("サーバー応答を供給できません");

        let error = run_query(&mut conn, "SELECT a, b FROM t", false)
            .expect_err("列数の異なる行を受理しました");
        assert!(
            matches!(error, Error::InternalError(_)),
            "列数の不一致がプロトコルエラーになりません: {error}"
        );
    }
}

#[test]
fn test_query_after_force_close_reports_closed_connection() {
    // 読み込み途中の結果を持ったまま接続を閉じても、次の操作は閉じていることを返す。
    // 途中の結果を回収しようとして NeedMoreData を返すと、Sans I/O の呼び出し側は
    // 受け付けられないデータを待ち続けてしまう。
    let mut conn = connect_authenticated();

    // 行記述と行だけを届け、結果を読み込み途中にする。
    let mut server_data = Vec::new();
    server_data.extend_from_slice(&row_description(&[("a", oid::TEXT)]));
    server_data.extend_from_slice(&data_row(&[Some(b"x")]));
    conn.feed_bytes(&server_data)
        .expect("サーバー応答を供給できません");
    assert!(matches!(
        run_query(&mut conn, "SELECT a FROM t", false),
        Err(Error::NeedMoreData)
    ));

    // 長さが 4 未満のフレームは同期を失ったものとして接続を閉じる。
    assert!(
        conn.feed_bytes(&[backend::DATA_ROW, 0, 0, 0, 3]).is_err(),
        "不正な長さのフレームを受理しました"
    );
    assert!(!conn.is_open());
    // 途中まで読んだ行は残さない。
    assert!(conn.result().is_none());
    for error in [
        run_query(&mut conn, "SELECT 1", false).expect_err("閉じた接続でクエリを実行できました"),
        conn.read_packet()
            .expect_err("閉じた接続から受信メッセージを読めました"),
    ] {
        assert!(
            matches!(&error, Error::InterfaceError { message } if message == "Connection is closed"),
            "閉じた接続のエラーではありません: {error:?}"
        );
    }
}

#[test]
fn test_query_rejects_parameter_status_breaking_decoding() {
    // 行は UTF-8、日付・時刻は ISO 形式として復号する。PostgreSQL は SET による変更を
    // ReadyForQuery の直前の ParameterStatus で通知するため、同じ応答サイクルの行も
    // すでに変更後の設定で届いている。前提を崩す通知を受けたら、サイクルを失敗にして閉じる。
    // GUC 名は大文字と小文字を区別しない。
    for (name, value) in [
        ("client_encoding", "LATIN1"),
        ("DateStyle", "German, DMY"),
        ("datestyle", "SQL, MDY"),
    ] {
        let mut conn = connect_authenticated();

        let mut server_data = Vec::new();
        server_data.extend_from_slice(&command_complete("SET"));
        server_data.extend_from_slice(&row_description(&[("a", oid::TEXT)]));
        // LATIN1 の "Ã©" は UTF-8 の "é" と同じバイト列で、UTF-8 としても妥当になる。
        server_data.extend_from_slice(&data_row(&[Some("é".as_bytes())]));
        server_data.extend_from_slice(&command_complete("SELECT 1"));
        server_data.extend_from_slice(&parameter_status(name, value));
        server_data.extend_from_slice(&ready_for_query(transaction_status::IDLE));
        conn.feed_bytes(&server_data)
            .expect("サーバー応答を供給できません");

        let error = run_query(&mut conn, "SET ...; SELECT a FROM t", false)
            .expect_err("復号の前提を崩す変更を受理しました");
        assert!(
            matches!(error, Error::NotSupportedError(_)),
            "未サポートエラーではありません: {error:?}"
        );
        assert!(!conn.is_open());
        // 誤った前提で復号した行は残さない。
        assert!(conn.result().is_none());
    }

    // ISO のままの日付順序の変更と、PostgreSQL が正規化しない UNICODE (UTF8 の別名) は受理する。
    for (name, value) in [("DateStyle", "ISO, DMY"), ("client_encoding", "UNICODE")] {
        let mut conn = connect_authenticated();

        let mut server_data = Vec::new();
        server_data.extend_from_slice(&command_complete("SET"));
        server_data.extend_from_slice(&parameter_status(name, value));
        server_data.extend_from_slice(&ready_for_query(transaction_status::IDLE));
        conn.feed_bytes(&server_data)
            .expect("サーバー応答を供給できません");

        run_query(&mut conn, "SET ...", false).expect("復号の前提を保つ変更を拒否しました");
        assert!(conn.is_open());
        assert_eq!(
            conn.server_parameters().get(name).map(String::as_str),
            Some(value)
        );
    }

    // 接続を経由せず結果に直接供給した場合も拒否する。
    let packet = PostgresPacket {
        message_type: backend::PARAMETER_STATUS,
        data: b"client_encoding\0LATIN1\0".to_vec(),
    };
    assert!(
        QueryResult::new().feed_packet(packet).is_err(),
        "結果に直接供給した前提を崩す通知を受理しました"
    );
}

/// 応答が届く前のクエリは `NeedMoreData` を返し、応答を供給した後に
/// `read_query_result` で結果の読み込みを再開できることを確認する。
#[test]
fn test_query_need_more_data_resume() {
    let mut conn = connect_authenticated();

    // サーバー応答がまだ届いていない状態では NeedMoreData。
    assert!(matches!(
        run_query(&mut conn, "SELECT 1", false),
        Err(Error::NeedMoreData)
    ));

    // 応答を供給してから再開する。クエリは送信済みなので再送しない。
    let mut server_data = Vec::new();
    server_data.extend_from_slice(&row_description(&[("?column?", oid::INT4)]));
    server_data.extend_from_slice(&data_row(&[Some(b"1")]));
    server_data.extend_from_slice(&command_complete("SELECT 1"));
    server_data.extend_from_slice(&ready_for_query(transaction_status::IDLE));
    conn.feed_bytes(&server_data)
        .expect("サーバー応答を供給できません");

    let affected = conn
        .read_query_result(false)
        .expect("クエリ結果を読み取れません");
    assert_eq!(affected, 1);
}

/// 行を返さない INSERT で、コマンドタグの件数を影響行数として返し、結果に行がないことを確認する。
#[test]
fn test_query_insert() {
    let mut conn = connect_authenticated();

    let mut server_data = Vec::new();
    server_data.extend_from_slice(&command_complete("INSERT 0 5"));
    server_data.extend_from_slice(&ready_for_query(transaction_status::IDLE));
    conn.feed_bytes(&server_data)
        .expect("サーバー応答を供給できません");

    let affected =
        run_query(&mut conn, "INSERT INTO t VALUES (1)", false).expect("クエリを実行できません");
    assert_eq!(affected, 5);
    assert!(
        conn.result()
            .expect("クエリ結果を取得できません")
            .rows
            .is_empty()
    );
}

/// 空のクエリに対する EmptyQueryResponse で、影響行数 0 を返すことを確認する。
#[test]
fn test_query_empty_query() {
    let mut conn = connect_authenticated();

    conn.feed_bytes(&build_empty_query_response())
        .expect("サーバー応答を供給できません");
    conn.feed_bytes(&ready_for_query(transaction_status::IDLE))
        .expect("サーバー応答を供給できません");

    let affected = run_query(&mut conn, "", false).expect("クエリを実行できません");
    assert_eq!(affected, 0);
}

/// サーバーのエラー応答を SQLSTATE 付きのエラーとして返し、続く ReadyForQuery を読み飛ばして
/// 次のクエリを実行できることを確認する。
#[test]
fn test_query_server_error() {
    let mut conn = connect_authenticated();

    // エラー応答を先に供給する。
    conn.feed_bytes(&error_response("42P01", "relation \"foo\" does not exist"))
        .expect("サーバー応答を供給できません");
    // エラー後の ReadyForQuery も供給する。
    conn.feed_bytes(&ready_for_query(transaction_status::IDLE))
        .expect("サーバー応答を供給できません");

    assert!(matches!(
        run_query(&mut conn, "SELECT * FROM foo", false),
        Err(e) if e.code() == Some("42P01")
    ));

    // エラー後も次のクエリを実行できる (ReadyForQuery は読み飛ばされる)。
    let mut server_data = Vec::new();
    server_data.extend_from_slice(&row_description(&[("?column?", oid::INT4)]));
    server_data.extend_from_slice(&data_row(&[Some(b"2")]));
    server_data.extend_from_slice(&command_complete("SELECT 1"));
    server_data.extend_from_slice(&ready_for_query(transaction_status::IDLE));
    conn.feed_bytes(&server_data)
        .expect("サーバー応答を供給できません");

    let affected = run_query(&mut conn, "SELECT 2", false).expect("クエリを実行できません");
    assert_eq!(affected, 1);
}

/// エラー応答の後の ReadyForQuery が届く前に次のクエリを実行すると `NeedMoreData` で中断し、
/// ReadyForQuery が届いた後は読み残しを回収して次のクエリを実行できることを確認する。
#[test]
fn test_query_resume_after_error_cleanup() {
    let mut conn = connect_authenticated();

    // エラー応答だけが届いた状態。
    conn.feed_bytes(&error_response("42P01", "relation \"foo\" does not exist"))
        .expect("サーバー応答を供給できません");
    assert!(matches!(
        run_query(&mut conn, "SELECT * FROM foo", false),
        Err(e) if e.code() == Some("42P01")
    ));

    // ReadyForQuery がまだ届いていない状態で次のクエリを実行すると
    // 読み残しの回収が NeedMoreData で中断する。クエリは送信されない。
    assert!(matches!(
        run_query(&mut conn, "SELECT 1", false),
        Err(Error::NeedMoreData)
    ));

    // ReadyForQuery が届いたら読み残しの回収を再開でき、クエリも実行できる。
    conn.feed_bytes(&ready_for_query(transaction_status::IDLE))
        .expect("サーバー応答を供給できません");
    let mut server_data = Vec::new();
    server_data.extend_from_slice(&row_description(&[("?column?", oid::INT4)]));
    server_data.extend_from_slice(&data_row(&[Some(b"1")]));
    server_data.extend_from_slice(&command_complete("SELECT 1"));
    server_data.extend_from_slice(&ready_for_query(transaction_status::IDLE));
    conn.feed_bytes(&server_data)
        .expect("サーバー応答を供給できません");

    let affected = run_query(&mut conn, "SELECT 1", false).expect("クエリを実行できません");
    assert_eq!(affected, 1);
}

/// パラメーター付きの実行で Parse、Bind、Describe、Execute、Sync の順に送り、Parse に SQL を、
/// Bind にパラメーターの値を含め、結果の値を読み取れることを確認する。
#[test]
fn test_execute_with_parameters() {
    let mut conn = connect_authenticated();

    // サーバー応答を先に供給しておく。
    let mut server_data = Vec::new();
    server_data.extend_from_slice(&parse_complete());
    server_data.extend_from_slice(&bind_complete());
    server_data.extend_from_slice(&parameter_description(&[oid::TEXT]));
    server_data.extend_from_slice(&row_description(&[("name", oid::TEXT)]));
    server_data.extend_from_slice(&data_row(&[Some(b"hello")]));
    server_data.extend_from_slice(&command_complete("SELECT 1"));
    server_data.extend_from_slice(&ready_for_query(transaction_status::IDLE));
    conn.feed_bytes(&server_data)
        .expect("サーバー応答を供給できません");

    let affected = run_execute(
        &mut conn,
        "SELECT $1::text",
        &[Value::Text("hello".to_string())],
        false,
    )
    .expect("パラメータ付きクエリを実行できません");
    assert_eq!(affected, 1);
    assert_eq!(
        conn.result().expect("クエリ結果を取得できません").rows[0][0],
        Value::Text("hello".to_string())
    );

    // 送信メッセージの順序: Parse, Bind, Describe, Execute, Sync。
    let messages: Vec<(u8, Vec<u8>)> = (0..5)
        .map(|_| {
            let raw = conn
                .pop_send_queue()
                .expect("送信キューにメッセージがありません");
            let (message_type, payload) = parse_client_message(&raw);
            (message_type, payload.to_vec())
        })
        .collect();
    assert_eq!(messages[0].0, frontend::PARSE);
    assert_eq!(messages[1].0, frontend::BIND);
    assert_eq!(messages[2].0, frontend::DESCRIBE);
    assert_eq!(messages[3].0, frontend::EXECUTE);
    assert_eq!(messages[4].0, frontend::SYNC);
    // Parse メッセージにクエリが含まれる。
    assert!(messages[0].1.windows(16).any(|w| w == b"SELECT $1::text\0"));
    // Bind メッセージにパラメータが含まれる。
    assert!(messages[1].1.windows(5).any(|w| w == b"hello"));
}

/// NULL のパラメーターを付けた実行が完了し、送信したメッセージに NULL を表す長さ -1 が
/// 含まれることを確認する。
#[test]
fn test_execute_with_null_parameter() {
    let mut conn = connect_authenticated();

    conn.feed_bytes(&command_complete("INSERT 0 1"))
        .expect("サーバー応答を供給できません");
    conn.feed_bytes(&ready_for_query(transaction_status::IDLE))
        .expect("サーバー応答を供給できません");

    let affected = run_execute(
        &mut conn,
        "INSERT INTO t VALUES ($1)",
        &[Value::Null],
        false,
    )
    .expect("パラメータ付きクエリを実行できません");
    assert_eq!(affected, 1);

    // NULL パラメータは長さ -1 で送られる。
    let messages: Vec<u8> = (0..5)
        .flat_map(|_| {
            let raw = conn
                .pop_send_queue()
                .expect("送信キューにメッセージがありません");
            let (message_type, payload) = parse_client_message(&raw);
            let mut out = vec![message_type];
            out.extend_from_slice(payload);
            out
        })
        .collect();
    assert!(messages.windows(4).any(|w| w == [0xff, 0xff, 0xff, 0xff]));
}

/// アンバッファードモードのクエリが行記述まで読んで返り、その後に行を 1 行ずつ読めること、
/// コマンド完了と ReadyForQuery で結果が完了して件数が反映されることを確認する。
#[test]
fn test_unbuffered_query() {
    let mut conn = connect_authenticated();

    // サーバー応答を先に供給しておく。
    let mut server_data = Vec::new();
    server_data.extend_from_slice(&row_description(&[("num", oid::INT4)]));
    server_data.extend_from_slice(&data_row(&[Some(b"1")]));
    server_data.extend_from_slice(&data_row(&[Some(b"2")]));
    server_data.extend_from_slice(&command_complete("SELECT 2"));
    server_data.extend_from_slice(&ready_for_query(transaction_status::IDLE));
    conn.feed_bytes(&server_data)
        .expect("サーバー応答を供給できません");

    // アンバッファードモードでは行記述までで返る。
    let affected =
        run_query(&mut conn, "SELECT 1 UNION SELECT 2", true).expect("クエリを実行できません");
    assert_eq!(affected, 0);
    assert_eq!(
        conn.result()
            .expect("クエリ結果を取得できません")
            .rows
            .len(),
        0
    );

    // 1 行ずつ読み込む。
    let packet = conn.read_packet().expect("パケットを読み取れません");
    let row = conn
        .result_mut()
        .expect("クエリ結果を取得できません")
        .read_rowdata_packet_unbuffered(packet)
        .expect("行データを読み取れません")
        .expect("行データが返りませんでした");
    assert_eq!(row[0], Value::Int4(1));

    let packet = conn.read_packet().expect("パケットを読み取れません");
    let row = conn
        .result_mut()
        .expect("クエリ結果を取得できません")
        .read_rowdata_packet_unbuffered(packet)
        .expect("行データを読み取れません")
        .expect("行データが返りませんでした");
    assert_eq!(row[0], Value::Int4(2));

    // コマンド完了で結果セットが終了する。
    let packet = conn.read_packet().expect("パケットを読み取れません");
    let row = conn
        .result_mut()
        .expect("クエリ結果を取得できません")
        .read_rowdata_packet_unbuffered(packet)
        .expect("行データを読み取れません");
    assert!(row.is_none());

    let packet = conn.read_packet().expect("パケットを読み取れません");
    let row = conn
        .result_mut()
        .expect("クエリ結果を取得できません")
        .read_rowdata_packet_unbuffered(packet)
        .expect("行データを読み取れません");
    assert!(row.is_none());
    assert!(conn.result().expect("クエリ結果を取得できません").is_done());
    assert_eq!(
        conn.result()
            .expect("クエリ結果を取得できません")
            .affected_rows,
        2
    );
}

/// アンバッファードの複文の途中で次のクエリを送ると、最後の ReadyForQuery を受け取るまで
/// `NeedMoreData` を返して何も送らず、受け取った後に送信できることを確認する。
#[test]
fn test_unbuffered_finish_on_next_query() {
    let mut conn = connect_authenticated();

    // アンバッファードクエリを開始する。
    let mut server_data = Vec::new();
    server_data.extend_from_slice(&row_description(&[("num", oid::INT4)]));
    server_data.extend_from_slice(&data_row(&[Some(b"1")]));
    server_data.extend_from_slice(&command_complete("SELECT 1"));
    server_data.extend_from_slice(&row_description(&[("num", oid::INT4)]));
    server_data.extend_from_slice(&data_row(&[Some(b"2")]));
    server_data.extend_from_slice(&command_complete("SELECT 1"));
    conn.feed_bytes(&server_data)
        .expect("サーバー応答を供給できません");
    run_query(&mut conn, "SELECT 1; SELECT 2", true)
        .expect("アンバッファードクエリを開始できません");
    assert_eq!(pop_client_message(&mut conn).0, frontend::QUERY);
    let ready_before = conn.ready_sequence();

    // 複文の読み残しを捨てても、最後の ReadyForQuery を受信するまでは送信しない。
    assert!(matches!(
        conn.send_query("SELECT 3"),
        Err(Error::NeedMoreData)
    ));
    assert_eq!(conn.ready_sequence(), ready_before);
    assert!(conn.pop_send_queue().is_none());
    assert!(conn.is_busy());
    assert!(
        !conn
            .result()
            .expect("前の結果が残っていません")
            .has_next_rowset()
    );

    conn.feed_bytes(&ready_for_query(transaction_status::IDLE))
        .expect("前のクエリの同期応答を供給できません");
    conn.send_query("SELECT 3")
        .expect("次のクエリを送信できません");
    assert_eq!(pop_client_message(&mut conn).0, frontend::QUERY);
    assert_eq!(conn.ready_sequence(), ready_before + 1);
}

/// 証明書に関する設定の組み合わせを、接続する前に検証することを確認する。
#[test]
fn test_tls_trust_settings_are_validated_before_connecting() {
    // CA の指定がない verify-ca は、検証する相手がないため拒否する。
    let error = Connection::connect(ConnectOptions {
        ssl_mode: SslMode::VerifyCa,
        ..options()
    })
    .err()
    .expect("CA の指定がない verify-ca を受理しました");
    assert_eq!(error.message(), "sslmode=verify-ca requires sslrootcert");

    // OS の証明書ストアは、接続先の名前を照合する verify-full でだけ使える。
    for ssl_mode in [SslMode::Required, SslMode::VerifyCa] {
        let error = Connection::connect(ConnectOptions {
            ssl_mode,
            ssl_ca: Some("system".to_string()),
            ..options()
        })
        .err()
        .expect("名前を照合しないモードで OS の証明書ストアを受理しました");
        assert_eq!(
            error.message(),
            "sslrootcert=system requires sslmode=verify-full"
        );
    }
    Connection::connect(ConnectOptions {
        ssl_mode: SslMode::VerifyFull,
        ssl_ca: Some("system".to_string()),
        ..options()
    })
    .expect("verify-full で OS の証明書ストアを指定できません");

    // クライアント証明書と秘密鍵は、片方だけでは指定できない。
    for (ssl_cert, ssl_key) in [
        (Some("client.crt".to_string()), None),
        (None, Some("client.key".to_string())),
    ] {
        let error = Connection::connect(ConnectOptions {
            ssl_mode: SslMode::VerifyFull,
            ssl_cert,
            ssl_key,
            ..options()
        })
        .err()
        .expect("クライアント証明書と秘密鍵の片方だけの指定を受理しました");
        assert_eq!(
            error.message(),
            "sslcert and sslkey must be specified together"
        );
    }
}

/// 試験する TLS のモードと、そのモードに必要な CA の指定を返す。
fn tls_modes() -> [(SslMode, Option<String>); 3] {
    [
        (SslMode::VerifyFull, None),
        (SslMode::Required, None),
        // verify-ca は CA の指定を必須とする。下位層はファイルを読まない。
        (SslMode::VerifyCa, Some("ca.pem".to_string())),
    ]
}

/// TLS を使う各モードで最初に SSLRequest を送り、
/// サーバーの 'S' の応答だけでは StartupMessage を送らず、
/// I/O 層が TLS の検証完了を通知した後にだけ送ることを確認する。
#[test]
fn test_tls_modes_require_handshake_before_startup() {
    for (ssl_mode, ssl_ca) in tls_modes() {
        let mut conn = Connection::connect(ConnectOptions {
            ssl_mode,
            ssl_ca,
            ..options()
        })
        .expect("接続を作成できません");
        let state = conn
            .request_authentication_start()
            .expect("認証を開始できません");
        assert_eq!(state, AuthState::Send);

        // SSL 要求メッセージを検証する。
        let ssl_request = conn
            .pop_send_queue()
            .expect("送信キューにメッセージがありません");
        assert_eq!(ssl_request.len(), 8);
        let code = u32::from_be_bytes([
            ssl_request[4],
            ssl_request[5],
            ssl_request[6],
            ssl_request[7],
        ]);
        assert_eq!(code, 80_877_103);

        // 読み込み不足で再開しても、TLS 応答を PostgreSQL メッセージと誤解釈しない。
        assert!(matches!(
            conn.request_authentication_continue(),
            Err(Error::NeedMoreData)
        ));
        // サーバーが 'S' で応答する。
        conn.feed_bytes(b"S").expect("サーバー応答を供給できません");
        assert_eq!(
            conn.request_authentication_continue()
                .expect("認証を継続できません"),
            AuthState::Send
        );
        assert!(conn.needs_tls_upgrade());
        assert!(!conn.is_secure());

        // 'S' だけでは TLS は成立していないため、StartupMessage を許可しない。
        assert!(matches!(
            conn.request_authentication_send_startup(),
            Err(Error::InterfaceError { .. })
        ));
        assert!(conn.pop_send_queue().is_none());
        // I/O 層が TLS 検証完了を通知した場合だけ StartupMessage を送信する。
        conn.set_secure(true);
        assert_eq!(
            conn.request_authentication_send_startup()
                .expect("スタートアップメッセージを送信できません"),
            AuthState::Send
        );
        assert!(!conn.needs_tls_upgrade());
        let startup = conn
            .pop_send_queue()
            .expect("送信キューにメッセージがありません");
        let version = u32::from_be_bytes([startup[4], startup[5], startup[6], startup[7]]);
        assert_eq!(version, 196_608);
    }
}

/// TLS を使う各モードで、サーバーが SSLRequest を 'N' で断った場合は `OperationalError` を返し、
/// 平文の StartupMessage を送らずに接続を閉じることを確認する。
#[test]
fn test_tls_modes_reject_plaintext_fallback() {
    for (ssl_mode, ssl_ca) in tls_modes() {
        let mut conn = Connection::connect(ConnectOptions {
            ssl_mode,
            ssl_ca,
            ..options()
        })
        .expect("接続を作成できません");
        conn.request_authentication_start()
            .expect("認証を開始できません");
        conn.pop_send_queue();

        // サーバーが 'N' で応答するとエラーになる。
        conn.feed_bytes(b"N").expect("サーバー応答を供給できません");
        assert!(matches!(
            conn.request_authentication_continue(),
            Err(Error::OperationalError { .. })
        ));
        assert!(
            conn.pop_send_queue().is_none(),
            "平文の起動メッセージを送信しようとしました"
        );
        assert!(!conn.is_open());
    }
}

/// SSLRequest への応答が 'S' でも 'N' でもない場合は `InternalError` を返すことを確認する。
#[test]
fn test_tls_invalid_response() {
    let mut conn = Connection::connect(ConnectOptions {
        ssl_mode: SslMode::VerifyFull,
        ..options()
    })
    .expect("接続を作成できません");
    conn.request_authentication_start()
        .expect("認証を開始できません");
    conn.pop_send_queue();

    // 'S' / 'N' 以外の応答はエラー。
    conn.feed_bytes(b"X").expect("サーバー応答を供給できません");
    assert!(matches!(
        conn.request_authentication_continue(),
        Err(Error::InternalError { .. })
    ));
}

/// 起動中に届いたエラー応答を、SQLSTATE 付きのエラーとして返すことを確認する。
#[test]
fn test_authentication_error_response() {
    let mut conn = Connection::connect(options()).expect("接続を作成できません");
    conn.request_authentication_start()
        .expect("認証を開始できません");
    conn.pop_send_queue();

    conn.feed_bytes(&error_response("28P01", "password authentication failed"))
        .expect("サーバー応答を供給できません");
    assert!(matches!(
        conn.request_authentication_continue(),
        Err(e) if e.code() == Some("28P01")
    ));
}

/// close で Terminate を送って接続を閉じ、2 回目の close も成功し、
/// 閉じた後のクエリは `InterfaceError` になることを確認する。
#[test]
fn test_close() {
    let mut conn = connect_authenticated();
    conn.close().expect("接続を閉じられません");
    assert!(!conn.is_open());
    let (message_type, _) = pop_client_message(&mut conn);
    assert_eq!(message_type, frontend::TERMINATE);
    // 二重 close は無害。
    conn.close().expect("接続を閉じられません");
    // クローズ後のクエリはエラー。
    assert!(matches!(
        run_query(&mut conn, "SELECT 1", false),
        Err(Error::InterfaceError { .. })
    ));
}

/// 応答待ちの要求を残したまま `force_close` で接続を閉じ、送信キューに何も残らないことを確認する。
#[test]
fn test_force_close() {
    let mut conn = connect_authenticated();
    // 応答が届いていない要求を残したまま閉じる。
    assert!(matches!(
        run_query(&mut conn, "SELECT 1", false),
        Err(Error::NeedMoreData)
    ));
    conn.force_close();
    assert!(!conn.is_open());
    assert!(conn.pop_send_queue().is_none());
}

/// 空クエリ応答メッセージを組み立てる。
fn build_empty_query_response() -> Vec<u8> {
    build_message(b'I', &[])
}
