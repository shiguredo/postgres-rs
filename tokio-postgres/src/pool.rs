// Copyright 2026, Shiguredo Inc.
// SPDX-License-Identifier: Apache-2.0

//! コネクションプール。
//!
//! マネージャタスクが接続のライフサイクルを管理する。
//! アイドル接続と待機者キューは短い Mutex で保護し、貸出・返却の
//! 高速経路はチャネル往復を避けて直接アイドル接続や待機者を操作する。
//! 後始末が `Fast` で返却のフックがない場合、健全な接続の返却はマネージャを介さず、
//! 待機者へ直接渡すかアイドルへ戻す。後始末、フック、ロールバックが必要な場合は
//! マネージャへ要求を送る。
//!
//! 接続の確立、ロールバック、クローズは `JoinSet` で管理する別タスクが
//! 担当する。マネージャはこれらの完了を待たないため、接続の確立中でも
//! 返却や他の取得要求を処理できる。タスクが panic した場合も `JoinSet`
//! が完了として返すため、接続数の会計が失われない。
//!
//! 接続数は「貸出中 + アイドル + 確立中 + 後始末中 + 破棄中」の合計が
//! `max_size` を超えないように管理する。

use crate::batch::Batch;
use crate::connection::{ConnectOptions, Connection};
use crate::constants::transaction_status;
use crate::converters::Value;
use crate::error::{Error, Result};
use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::future::Future;
use std::hash::{BuildHasher, Hasher};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::time::Duration;
use tokio::sync::{Notify, mpsc, oneshot};
use tokio::task::{Id, JoinError, JoinSet};
use tokio::time::Instant;

/// 接続を使用する前に生存確認を行うアイドル時間。
const PING_AFTER_IDLE: Duration = Duration::from_secs(1);

/// 返却時の後始末の各段階 (ロールバック、セッションの初期化、`after_release`) に許す時間。
///
/// 段階ごとに適用するため、後始末全体では最大でこの 3 倍かかる。
const CLEANUP_TIMEOUT: Duration = Duration::from_secs(5);

/// プール停止時に接続を閉じるのに許す時間。
const CLOSE_TIMEOUT: Duration = Duration::from_secs(5);

/// 接続を可変で借りて非同期処理を行うフックの戻り値。
///
/// 接続の借用期間をフックの実行期間に閉じ込めるため、ライフタイムを引数に持つ。
pub type HookFuture<'a> = Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>>;

/// 接続を可変で受け取り、結果を返す非同期フック。
///
/// 接続の初期化や後始末に SQL を実行できる。エラーを返すと接続は破棄される。
/// フックは `Arc` で共有するため、同じフックが複数のタスクから同時に呼ばれる。
pub type ConnectionHook = Arc<dyn for<'a> Fn(&'a mut Connection) -> HookFuture<'a> + Send + Sync>;

/// 接続を確立する処理。
///
/// [`PoolConfig::connector`] に設定すると、プールは接続の確立をこの処理に委ねる。
/// OAuth のトークン更新を含む接続など、[`Connection::connect`] 以外の経路を使う場合に使う。
pub type Connector = Arc<
    dyn Fn(ConnectOptions) -> Pin<Box<dyn Future<Output = Result<Connection>> + Send>>
        + Send
        + Sync,
>;

/// 接続確立前に呼ばれるフック。
type BeforeConnectHook = Arc<dyn Fn(&mut ConnectOptions) + Send + Sync>;

/// 接続クローズ前に呼ばれるフック。
type BeforeCloseHook = Arc<dyn Fn(&mut Connection) + Send + Sync>;

/// 接続の貸出・返却を観測するフック。
type ConnectionObserver = Arc<dyn Fn(&Connection) + Send + Sync>;

/// 接続をプールに戻すときのセッション状態の扱い。
///
/// 既定は [`RecyclingMethod::Clean`] で、返却のたびに `DISCARD ALL` を実行する。
/// 性能を優先し、セッション状態を利用者間で共有してよい場合だけ
/// [`RecyclingMethod::Fast`] を明示する。
///
/// どの方法でも、前の利用者が読み込んだ直前の結果と受信済みの NOTICE は返却時に捨てる。
/// [`crate::connection::Connection::register_converter`] で登録した変換は接続に残るため、
/// プールの接続には `after_connect` で登録する。
#[derive(Clone, Default)]
pub enum RecyclingMethod {
    /// トランザクションをロールバックするだけで、セッション状態は残す。
    ///
    /// `SET`、一時テーブル、`LISTEN`、セッション単位のアドバイザリロックなどは
    /// 次の利用者に持ち越される。`LISTEN` の登録が残るため、前の利用者が取り出さなかった
    /// 非同期通知も次の利用者に渡る。状態を残したくない場合は [`RecyclingMethod::Clean`] か
    /// [`RecyclingMethod::Custom`] を使う。
    Fast,
    /// トランザクションをロールバックし、`DISCARD ALL` でセッションを初期化する。
    ///
    /// `DISCARD ALL` はサーバー側のプリペアドステートメントも破棄するため、
    /// この接続の文キャッシュと、利用者が保持する [`crate::connection::PreparedStatement`] は
    /// 無効になる。取得し直した接続で古い文を実行するとエラーになる。
    /// 前の利用者が取り出さなかった非同期通知も捨てる。
    #[default]
    Clean,
    /// 利用者が指定した非同期フックでセッションを後始末する。
    ///
    /// フックはトランザクションのロールバック後に呼ばれる。
    /// エラーを返した接続は破棄する。
    ///
    /// フックの成功後に `DEALLOCATE ALL` を実行し、サーバー側のプリペアドステートメントを
    /// すべて解放する。貸出中に自動準備した文をサーバーに残さないためで、
    /// [`RecyclingMethod::Clean`] と同じく、この接続の文キャッシュと、利用者が保持する
    /// [`crate::connection::PreparedStatement`] は無効になる。
    ///
    /// 非同期通知は、フックが `LISTEN` を解除するかどうかに合わせてフックの中で扱う。
    /// 解除する場合は [`crate::connection::Connection::drain_notifications`] で
    /// 受信済みの通知も捨てる。
    Custom(ConnectionHook),
}

impl fmt::Debug for RecyclingMethod {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Fast => f.write_str("Fast"),
            Self::Clean => f.write_str("Clean"),
            Self::Custom(_) => f.write_str("Custom"),
        }
    }
}

/// プール設定。
///
/// `before_connect`、`after_connect`、`after_release`、`on_acquire`、
/// `on_release`、`before_close` はパニックさせないこと。フックのパニックは
/// タスクの終了やプールの会計を壊しうるため、呼び出し側で捕捉する契約には
/// していない。
#[derive(Clone)]
pub struct PoolConfig {
    /// 最大接続数。
    ///
    /// 貸出中・アイドル・確立中・後始末中・破棄中の接続の合計の上限。
    pub max_size: usize,
    /// 最小アイドル接続数。
    ///
    /// プール起動時にこの数だけ接続を確立する。
    /// 起動後はこの数を下回らないよう随時補充する。
    /// 下限を保つための接続も [`PoolConfig::max_idle_time`] と
    /// [`PoolConfig::max_lifetime`] の対象で、破棄した分は新しい接続で補充する。
    pub min_idle: usize,
    /// 最小接続数。
    ///
    /// 貸出中・アイドル・確立中・後始末中の合計の下限。
    /// 貸出中の接続が多い場合でも、この数までは接続を維持する。
    pub min_size: usize,
    /// アイドル接続の最大生存時間。超過した接続は破棄される。
    ///
    /// 長くアイドルだった接続は経路上の機器に切断されていることがあるため、
    /// [`PoolConfig::min_idle`] や [`PoolConfig::min_size`] を保つための接続も破棄し、
    /// 新しい接続で補充する。0 の場合、アイドルに戻した接続は再利用されない。
    pub max_idle_time: Duration,
    /// 接続の最大生存時間。超過した接続は再利用されない。
    ///
    /// 0 は指定できない。寿命を設けない場合は [`Duration::MAX`] を指定する。
    pub max_lifetime: Duration,
    /// 接続の最大生存時間に加えるジッターの最大値。
    ///
    /// 接続ごとに 0 からこの値までの範囲で寿命をばらつかせ、
    /// 同時に作られた接続が一斉に失効するのを防ぐ。
    /// 寿命とジッターの加算が [`Duration::MAX`] を超える場合は、
    /// パニックせず上限に張り付く。
    pub max_lifetime_jitter: Duration,
    /// 接続取得のタイムアウト。
    pub acquire_timeout: Duration,
    /// アイドル接続の点検と最小アイドル接続の補充を行う間隔。
    pub health_check_interval: Duration,
    /// アイドル接続の生存確認 (Ping) のタイムアウト。
    ///
    /// 0 の場合はタイムアウトしない。
    pub ping_timeout: Duration,
    /// 接続を確立する前に呼ばれるフック。
    ///
    /// 接続オプションを書き換えるために使う。
    /// マネージャとは別のタスクで同期的に呼ばれるため、重い処理を書かないこと。
    pub before_connect: Option<BeforeConnectHook>,
    /// 接続を確立する処理。
    ///
    /// `None` の場合は [`Connection::connect`] を使う。
    /// OAuth のトークン更新を含む接続など、別の経路を使う場合に設定する。
    ///
    /// 戻らない処理がプールの起動と接続の枠を塞がないよう、呼び出し全体に
    /// `connect_timeout` を 1 回だけ適用する。[`Connection::connect`] のように解決した
    /// アドレスを順に試す処理では、先頭のアドレスが応答しないだけで期限を使い切り、
    /// 次のアドレスを試せない。複数のアドレスを試す場合は、`connect_timeout` を
    /// アドレスの数に見合う長さにする。
    pub connector: Option<Connector>,
    /// 接続を確立した後に呼ばれる非同期フック。
    ///
    /// 初期化 SQL (`search_path` や `statement_timeout` の設定など) を実行できる。
    /// エラーを返した接続は破棄し、接続の確立は失敗する。
    /// このフックで設定した状態は [`RecyclingMethod::Clean`] の `DISCARD ALL` で
    /// 初期化される。接続ごとに固定したい設定は
    /// [`ConnectOptions::runtime_params`] を使う。
    pub after_connect: Option<ConnectionHook>,
    /// 接続をアイドルに戻す直前に呼ばれる非同期フック。
    ///
    /// トランザクションのロールバックと [`PoolConfig::recycling`] の処理の後に呼ばれる。
    /// エラーを返した接続は破棄する。
    pub after_release: Option<ConnectionHook>,
    /// 接続を閉じる直前に呼ばれるフック。
    ///
    /// マネージャとは別のタスクで同期的に呼ばれる。`discard()` では、応答待ちの接続を
    /// 除いて呼び出し元で同期的に実行される。重い処理を書かないこと。
    pub before_close: Option<BeforeCloseHook>,
    /// 接続を貸し出す直前に呼ばれる非同期フック。
    ///
    /// エラーを返した接続は破棄し、別の接続で取得をやり直す。
    /// 取得のタイムアウトはこのやり直しを含めて判定する。
    pub on_acquire: Option<ConnectionHook>,
    /// 利用者が接続を返却したときに呼ばれるフック。
    ///
    /// [`Pool::acquire`] などが返した接続 1 本につき 1 回呼ばれる。貸出前の生存確認や
    /// [`PoolConfig::on_acquire`] で使えないと判断した接続は利用者へ渡っていないため、
    /// 破棄しても呼ばれない。
    /// 通常はマネージャタスク内で同期的に呼ばれる。`discard()` では、応答待ちの接続を
    /// 除いて呼び出し元で同期的に実行される。重い処理を書かないこと。
    pub on_release: Option<ConnectionObserver>,
    /// 接続をプールに戻すときのセッション状態の扱い。
    ///
    /// 既定は [`RecyclingMethod::Clean`] で、返却のたびに `DISCARD ALL` を実行する。
    /// [`RecyclingMethod::Fast`] は `SET` や `LISTEN` などの状態を次の利用者へ残す。
    /// [`RecyclingMethod::Custom`] は利用者のフックの後に `DEALLOCATE ALL` を実行する。
    pub recycling: RecyclingMethod,
}

impl fmt::Debug for PoolConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PoolConfig")
            .field("max_size", &self.max_size)
            .field("min_idle", &self.min_idle)
            .field("min_size", &self.min_size)
            .field("max_idle_time", &self.max_idle_time)
            .field("max_lifetime", &self.max_lifetime)
            .field("max_lifetime_jitter", &self.max_lifetime_jitter)
            .field("acquire_timeout", &self.acquire_timeout)
            .field("health_check_interval", &self.health_check_interval)
            .field("ping_timeout", &self.ping_timeout)
            .field("before_connect", &self.before_connect.is_some())
            .field("connector", &self.connector.is_some())
            .field("after_connect", &self.after_connect.is_some())
            .field("after_release", &self.after_release.is_some())
            .field("before_close", &self.before_close.is_some())
            .field("on_acquire", &self.on_acquire.is_some())
            .field("on_release", &self.on_release.is_some())
            .field("recycling", &self.recycling)
            .finish()
    }
}

impl Default for PoolConfig {
    fn default() -> Self {
        Self {
            max_size: 10,
            min_idle: 1,
            min_size: 0,
            max_idle_time: Duration::from_secs(600),
            max_lifetime: Duration::from_secs(1800),
            max_lifetime_jitter: Duration::ZERO,
            acquire_timeout: Duration::from_secs(30),
            health_check_interval: Duration::from_secs(30),
            ping_timeout: Duration::from_secs(5),
            before_connect: None,
            connector: None,
            after_connect: None,
            after_release: None,
            before_close: None,
            on_acquire: None,
            on_release: None,
            recycling: RecyclingMethod::Clean,
        }
    }
}

impl PoolConfig {
    /// 接続を確立する処理を設定する。
    ///
    /// 設定した処理は接続を確立するたびに呼ばれる。
    #[must_use]
    pub fn with_connector<F, Fut>(mut self, connector: F) -> Self
    where
        F: Fn(ConnectOptions) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Connection>> + Send + 'static,
    {
        self.connector = Some(Arc::new(move |options| Box::pin(connector(options))));
        self
    }

    /// 接続確立後に実行する非同期フックを設定する。
    #[must_use]
    pub fn with_after_connect<F>(mut self, hook: F) -> Self
    where
        F: for<'a> Fn(&'a mut Connection) -> HookFuture<'a> + Send + Sync + 'static,
    {
        self.after_connect = Some(Arc::new(hook));
        self
    }

    /// 接続をアイドルに戻す直前に実行する非同期フックを設定する。
    #[must_use]
    pub fn with_after_release<F>(mut self, hook: F) -> Self
    where
        F: for<'a> Fn(&'a mut Connection) -> HookFuture<'a> + Send + Sync + 'static,
    {
        self.after_release = Some(Arc::new(hook));
        self
    }

    /// 接続を貸し出す直前に実行する非同期フックを設定する。
    ///
    /// フックがエラーを返した接続は破棄され、取得は別の接続でやり直される。
    #[must_use]
    pub fn with_on_acquire<F>(mut self, hook: F) -> Self
    where
        F: for<'a> Fn(&'a mut Connection) -> HookFuture<'a> + Send + Sync + 'static,
    {
        self.on_acquire = Some(Arc::new(hook));
        self
    }

    /// 接続をプールに戻すときのセッション状態の扱いを設定する。
    #[must_use]
    pub fn with_recycling(mut self, recycling: RecyclingMethod) -> Self {
        self.recycling = recycling;
        self
    }
}

/// アイドル接続と待機者キュー。取得・返却の高速経路とマネージャで共有する。
///
/// 待機者キューも同じ Mutex で保護する。待機者の追加とアイドル接続の確認を
/// 同じロック区間で行わないと、高速返却と取得要求が競合したときに
/// 返却された接続が待機者から取り残されるためである。
struct IdleState {
    connections: VecDeque<ManagedConnection>,
    /// 取得要求の待機キュー。到着順に並ぶ。
    waiters: VecDeque<Waiter>,
    /// マネージャが待機キューから取り出して処理中の取得要求の数。
    ///
    /// 取り出した待機者を、接続の受け渡し・新規接続の確立依頼・再キューイング・
    /// 破棄のいずれかで処理し終えるまで数える。処理中は待機キューから待機者が
    /// 見えないため、この値が 0 でない間も高速経路を止める必要がある。
    /// ディスパッチはマネージャの同期処理の中だけで行われ、同時に 1 人までである。
    /// 接続の確立を依頼した待機者は貸出枠を確保済みなので、追い越されない。
    dispatching: usize,
    /// マネージャのチャネルへ送信済みで、まだ処理されていない `acquire` の取得要求の数。
    ///
    /// マネージャが要求を受け取って待機者キューへ入れるか、取得を割り当てるか、
    /// キャンセルを処理するまで数える。この間も高速経路と Direct Handoff を
    /// 止め、待機者キューの外にある先行要求を追い越さないようにする。
    pending_acquires: usize,
}

impl IdleState {
    fn new(connections: VecDeque<ManagedConnection>) -> Self {
        Self {
            connections,
            waiters: VecDeque::new(),
            dispatching: 0,
            pending_acquires: 0,
        }
    }

    /// アイドル接続の高速経路を使ってよいかどうか。
    ///
    /// 待機キューに要求がある間、マネージャが取り出した待機者を処理している間、
    /// マネージャのチャネルへ送った `acquire` の取得要求がまだ処理されていない間は、
    /// 先行する要求を追い越すことになるため使わない。
    fn can_use_fast_path(&self) -> bool {
        // 待機者数は `waiters` の長さを正とし、別のカウンタに複製しない。
        // キュー操作のたびに 2 つの値を同期させる必要がなくなり、
        // キャンセル済みの待機者もキューから消えるまで同じように数えられる。
        self.waiters.is_empty() && self.can_handoff()
    }

    /// アイドル接続を末尾へ追加する。
    ///
    /// 先頭が最も古く、末尾が最も新しい順序を保つ。取得は末尾から行うため、
    /// 直近まで使われていた接続が優先して再利用される。古い接続から使うと、
    /// 生存確認の発生が増え、接続ごとのプリペアドステートメントのキャッシュも
    /// 温まりにくく、余剰な接続が使い回されて `idle_since` が更新され続けるため、
    /// `max_idle_time` による縮退が進まない。
    fn push_idle(&mut self, conn: ManagedConnection) {
        self.connections.push_back(conn);
    }

    /// 直近まで使われていたアイドル接続を末尾から取り出す。
    fn pop_idle(&mut self) -> Option<ManagedConnection> {
        self.connections.pop_back()
    }

    /// アイドル接続が 1 本もないかどうか。
    fn idle_is_empty(&self) -> bool {
        self.connections.is_empty()
    }

    /// マネージャを経由せずに待機者へ接続を渡してよいかどうか。
    ///
    /// マネージャが待機者を取り出して処理している間は、先頭の待機者が
    /// キューから見えない。その間に 2 番目の待機者へ渡すと、先頭の
    /// ディスパッチが失敗して再キューイングされたときに順序が崩れる。
    /// チャネルに滞留している取得要求がある間も、その要求を追い越さないよう
    /// Direct Handoff を行わない。
    fn can_handoff(&self) -> bool {
        self.dispatching == 0 && self.pending_acquires == 0
    }

    /// 待機者をキューの末尾へ追加する。
    fn push_waiter_back(&mut self, waiter: Waiter) {
        self.waiters.push_back(waiter);
    }

    /// チャネルへ送る `acquire` の取得要求を、高速経路から見えるように計上する。
    fn begin_pending_acquire(&mut self) {
        self.pending_acquires += 1;
    }

    /// 処理を終えた `acquire` の取得要求を、未処理の取得要求から外す。
    fn finish_pending_acquire(&mut self) {
        if self.pending_acquires == 0 {
            debug_assert!(
                self.pending_acquires > 0,
                "pending acquire counter underflowed"
            );
            tracing::error!("Connection pool pending acquire counter underflowed");
            return;
        }
        self.pending_acquires -= 1;
    }

    /// ディスパッチに失敗した待機者をキューの先頭へ戻し、ディスパッチの計数を戻す。
    ///
    /// このメソッドは [`IdleState::pop_waiter`] が取り出した待機者にだけ使う。
    fn push_waiter_front(&mut self, waiter: Waiter) {
        self.waiters.push_front(waiter);
        debug_assert_eq!(
            self.dispatching, 1,
            "dispatching must be 1 when a waiter is requeued"
        );
        self.dispatching = self.dispatching.saturating_sub(1);
    }

    /// 待機者を追加し、同じロック区間でアイドル接続の有無を確認する。
    ///
    /// アイドル接続があれば先頭の生きた待機者を取り出し、ディスパッチ中として
    /// 計上する。返された待機者は、呼び出し側がロックを解放してから処理する。
    /// 高速返却が待機者の追加と同時にアイドル接続を増やしても、この確認を
    /// 同じ区間で行うことで取り残さない。
    fn enqueue_waiter(&mut self, waiter: Waiter, inner: Option<&PoolInner>) -> Option<Waiter> {
        self.push_waiter_back(waiter);
        if self.connections.is_empty() {
            return None;
        }
        self.pop_waiter(inner)
    }

    /// 待機キューの先頭から生きた待機者を取り出し、ディスパッチ中として計上する。
    ///
    /// 取り出すまでにキャンセルされた待機者は、待ち時間を確定させて読み飛ばす。
    fn pop_waiter(&mut self, inner: Option<&PoolInner>) -> Option<Waiter> {
        loop {
            let waiter = self.waiters.pop_front()?;
            if !waiter.reply.is_closed() {
                debug_assert_eq!(
                    self.dispatching, 0,
                    "dispatching must be zero before a waiter is taken"
                );
                self.dispatching += 1;
                return Some(waiter);
            }
            if let Some(inner) = inner {
                record_capacity_wait(&waiter, Instant::now(), inner);
            }
        }
    }

    /// Direct Handoff の対象になる先頭の生きた待機者を取り出す。
    ///
    /// マネージャが待機者を取り出して処理している間は、先頭の待機者が
    /// キューから見えない。その間に 2 番目の待機者へ渡すと、先頭の
    /// ディスパッチが失敗して再キューイングされたときに順序が崩れるため、
    /// `dispatching` が 0 でない間は取り出さず `None` を返す。
    /// 接続を持つ側が同じロック区間で待機者を取り出すため、`dispatching` は
    /// 加算しない。接続を持たない待機者がキュー外に出る区間が生じないからである。
    fn take_handoff_waiter(&mut self, inner: Option<&PoolInner>) -> Option<Waiter> {
        if !self.can_handoff() {
            return None;
        }
        loop {
            let waiter = self.waiters.pop_front()?;
            if !waiter.reply.is_closed() {
                return Some(waiter);
            }
            if let Some(inner) = inner {
                record_capacity_wait(&waiter, Instant::now(), inner);
            }
        }
    }

    /// ディスパッチを終えたことを記録する。
    fn finish_dispatch(&mut self) {
        debug_assert_eq!(
            self.dispatching, 1,
            "dispatching must be 1 when a dispatch finishes"
        );
        self.dispatching = self.dispatching.saturating_sub(1);
    }

    /// キャンセル済みの待機者を取り除き、待ち時間を確定させる。
    fn prune_canceled_waiters(&mut self, inner: Option<&PoolInner>) -> usize {
        let now = Instant::now();
        self.waiters.retain(|waiter| {
            if waiter.reply.is_closed() {
                if let Some(inner) = inner {
                    record_capacity_wait(waiter, now, inner);
                }
                false
            } else {
                true
            }
        });
        self.waiters.len()
    }

    /// アイドル接続をその場で選別し、検査に失敗した接続だけを取り出す。
    ///
    /// 健全な接続は元の位置に残るため、「先頭が最も古く、末尾が最も新しい」
    /// 順序は保たれる。破棄対象がない場合は `Vec::new()` だけでヒープ割り当てを
    /// 行わない。取り出した接続の破棄は、ロックを解放してから呼び出し側が行う。
    fn take_unhealthy_idle(
        &mut self,
        mut check: impl FnMut(&ManagedConnection) -> std::result::Result<(), DiscardReason>,
    ) -> Vec<(ManagedConnection, DiscardReason)> {
        let mut removed = Vec::new();
        let mut index = 0;
        while index < self.connections.len() {
            match check(&self.connections[index]) {
                Ok(()) => index += 1,
                Err(reason) => {
                    let conn = self
                        .connections
                        .remove(index)
                        .expect("index must point at an existing idle connection");
                    removed.push((conn, reason));
                }
            }
        }
        removed
    }

    /// 待機キューを空にし、待機者をすべて取り出す。
    fn take_all_waiters(&mut self) -> Vec<Waiter> {
        self.waiters.drain(..).collect()
    }
}

/// マネージャと高速経路で共有するプール状態。
struct PoolShared {
    idle: Mutex<IdleState>,
    /// 貸出中の接続数。
    active: AtomicUsize,
    /// 貸出中の接続数が 0 になったことを待機者へ知らせる。
    active_zero: Notify,
}

impl PoolShared {
    fn lock_idle(&self) -> MutexGuard<'_, IdleState> {
        self.idle.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// 貸出中の接続数を 1 減らし、0 になったら待機者へ知らせる。
    ///
    /// `close_with_timeout` は貸出数だけでなく、高速経路がアイドル接続を
    /// 取り出した後まだ貸出を確定していない接続も待つ必要がある。
    /// `active` はその両方を含むため、0 への遷移を通知する。
    fn release_active(&self) {
        let previous = self.active.fetch_sub(1, Ordering::AcqRel);
        let mut became_zero = previous == 1;
        if previous == 0 {
            debug_assert!(previous > 0, "connection pool counter underflowed");
            became_zero = recover_counter_underflow(&self.active, "active");
        }
        if became_zero {
            self.active_zero.notify_waiters();
        }
    }
}

/// 会計カウンタが 0 から減算されてラップしたときに値を復旧し、復旧できたかを返す。
///
/// プールの会計カウンタは、各減算に対応する増算が完了していることを前提に減算する。
/// 戻り値が 0 だった場合は増算と減算の対応が崩れており、カウンタは
/// `usize::MAX` にラップしている。並行して増算された場合はその増算を
/// 打ち消さないよう、ラップした値のときだけ 0 に戻す。
/// ホットパスは `fetch_sub` の 1 命令に保ち、復旧は異常時だけ行う。
///
/// 戻り値は 0 に戻せたかどうか。並行更新で比較交換に失敗した場合は `false` を返し、
/// 観測した値をログに残す。
fn recover_counter_underflow(counter: &AtomicUsize, name: &'static str) -> bool {
    match counter.compare_exchange(usize::MAX, 0, Ordering::AcqRel, Ordering::Acquire) {
        Ok(_) => {
            tracing::error!(
                counter = name,
                reset = true,
                "Connection pool counter underflowed"
            );
            true
        }
        // 並行更新があれば比較交換に失敗する。その場合は増算を優先して値に触れない。
        Err(observed) => {
            tracing::error!(
                counter = name,
                observed,
                reset = false,
                "Connection pool counter underflowed"
            );
            false
        }
    }
}

/// プールの内部状態。
struct PoolInner {
    request_tx: mpsc::UnboundedSender<PoolRequest>,
    /// アイドル接続と貸出数。高速経路と共有する。
    shared: Arc<PoolShared>,
    config: PoolConfig,
    /// プールの起動時刻。
    ///
    /// 枠待ちの計測時刻は、この時刻からの経過ナノ秒に 1 を足した値で表す。
    /// 0 を未設定として扱うためである。
    started_at: Instant,
    /// プールが閉じられたかどうか。
    closed: AtomicBool,
    /// 停止処理が完了したかどうか。
    shutdown_complete: AtomicBool,
    /// 停止処理の完了を待つタスクへ知らせる。
    shutdown_complete_notify: Notify,
    /// マネージャの外で生存確認した接続もリセット前の世代なら貸し出さない。
    generation: AtomicU64,
    /// 貸し出しに成功した延べ数。
    acquired_total: AtomicU64,
    /// 取得がタイムアウトした延べ数。
    acquire_timeout_total: AtomicU64,
    /// 取得に要した時間の合計 (ナノ秒)。
    acquire_duration_total_nanos: AtomicU64,
    /// 枠待ちに入った取得試行の延べ数。
    capacity_wait_total: AtomicU64,
    /// 枠待ちを終えた取得試行の待ち時間の合計 (ナノ秒)。
    capacity_wait_duration_total_nanos: AtomicU64,
    /// 現在貸し出している接続数。
    lease_count: AtomicUsize,
    /// 貸出数が 0 になったことを待機者へ知らせる。
    lease_zero: Notify,
}

impl PoolInner {
    /// プール起動時刻からの経過ナノ秒に 1 を足した値を返す。
    ///
    /// 枠待ちの共有状態は 0 を未設定として扱うため、1 を足す。
    /// 経過時間が u64 の上限を超える場合は上限に丸める。
    fn elapsed_nanos(&self, at: Instant) -> u64 {
        elapsed_nanos_since(self.started_at, at)
    }

    /// 貸出数を 1 増やし、貸出を確定できたかを返す。
    ///
    /// `close` は `IdleState` のロックを取ってから `closed` を立てる。
    /// `reset` も同じロックの下で世代を進める。貸出の確定も同じロックの下で
    /// `closed` と世代を確認してから数えることで、停止完了後やリセット後に
    /// 古い接続の貸出が増える競合を防ぐ。
    fn lease_acquired(&self, generation: u64) -> std::result::Result<(), DiscardReason> {
        let _idle = self.shared.lock_idle();
        if self.closed.load(Ordering::Acquire) {
            return Err(DiscardReason::Shutdown);
        }
        if self.generation.load(Ordering::Acquire) != generation {
            return Err(DiscardReason::Reset);
        }
        self.lease_count.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    fn lease_released(&self) {
        let previous = self.lease_count.fetch_sub(1, Ordering::AcqRel);
        let mut reset = false;
        if previous == 0 {
            // 会計破綻はテストで検出する。リリースビルドでは記録だけに留める。
            debug_assert!(previous > 0, "connection pool counter underflowed");
            reset = recover_counter_underflow(&self.lease_count, "lease_count");
        }
        // 0 に戻せた場合も、待機者へ貸出数が 0 になったことを知らせる。
        if previous == 1 || reset {
            self.lease_zero.notify_waiters();
        }
    }
}

/// マネージャタスクへの要求。
enum PoolRequest {
    /// 接続を 1 つ取得する。
    Acquire { waiter: Waiter },
    /// 空きがあれば接続を 1 つ取得する。
    TryAcquire {
        reply: oneshot::Sender<Option<PooledConnection>>,
    },
    /// 接続を返却する。理由が指定された接続は再利用しない。
    ///
    /// `delivered` は利用者へ渡した接続かどうかで、真の場合だけ `on_release` を呼ぶ。
    Release {
        conn: ManagedConnection,
        discard: Option<DiscardReason>,
        delivered: bool,
    },
    /// 高速取得の検査で使えなかったアイドル接続を破棄する。
    ///
    /// 貸出前の接続なので `on_release` フックは呼ばない。
    DiscardIdle {
        conn: ManagedConnection,
        reason: DiscardReason,
    },
    /// 高速取得でアイドル接続が尽きたときに、補充を促す。
    Wake,
    /// 呼び出し元で接続を破棄し、貸出枠を 1 つ解放する。
    Discard { reason: DiscardReason },
    /// プールの状態を取得する。
    Stat { reply: oneshot::Sender<PoolStat> },
    /// すべての接続を破棄し、プールを開いたままにする。
    Reset { ack: oneshot::Sender<()> },
    /// プールを閉じる。
    Close { ack: oneshot::Sender<()> },
}

/// プールの状態のスナップショット。
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PoolStat {
    /// 最大接続数。
    pub max_size: usize,
    /// 現在の接続数 (貸出中・アイドル・確立中・後始末中・破棄中の合計)。
    pub total: usize,
    /// 貸出中の接続数。
    pub active: usize,
    /// アイドル接続数。
    pub idle: usize,
    /// 確立中の接続数。
    pub creating: usize,
    /// 後始末中の接続数。
    pub cleaning: usize,
    /// 破棄中の接続数。
    pub closing: usize,
    /// 最大接続数に達しているため、空き枠を待っている取得試行の数。
    pub waiting: usize,
    /// これまでに貸し出した接続の延べ数。`try_acquire` の成功を含む。
    pub acquired_total: u64,
    /// `acquire` と `acquire_with_timeout` がタイムアウトした延べ数。
    pub acquire_timeout_total: u64,
    /// 成功した `acquire` と `acquire_with_timeout` の処理時間の合計。
    ///
    /// 接続の確立・生存確認・試行のやり直しを含む。`try_acquire` は含まない。
    pub acquire_duration_total: Duration,
    /// 最大接続数に達し、再利用できるアイドル接続もなく、キューに入った取得試行の延べ数。
    ///
    /// `try_acquire` は計上しない。再試行などで同じ呼び出しが再び待った場合はその都度数える。
    pub capacity_wait_total: u64,
    /// 枠待ちを終えた取得試行の待ち時間の合計。
    ///
    /// キューに入ってから再利用できる接続または新規接続用の枠を確保する時点までを計上する。
    /// その前にタイムアウトやキャンセルで終了した場合は、その時点までを計上する。
    /// 接続を確保した後の貸出フック、接続の確立、生存確認の時間は含まない。
    pub capacity_wait_duration_total: Duration,
    /// これまでに確立した接続の延べ数。確立後の検査で破棄された接続も含む。
    pub created_total: u64,
    /// これまでに破棄が完了した接続の延べ数。現在クローズ処理中の接続は含まない。
    pub closed_total: u64,
    /// 確立済みの接続を破棄すると決めた理由ごとの延べ数。
    ///
    /// 接続 1 件につき最初に確定した理由を 1 件だけ計上する。クローズ処理中の接続も
    /// 含む。接続の確立自体に失敗した場合は含まない。
    pub discarded: PoolDiscardStat,
}

/// 確立済みの接続を破棄すると決めた理由ごとの統計。
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PoolDiscardStat {
    /// 利用者が `discard()` を呼んだ接続の数。
    pub explicit: u64,
    /// 検査時点で既に閉じていた接続の数。
    pub already_closed: u64,
    /// 最大生存時間に達した接続の数。
    pub lifetime_expired: u64,
    /// 最大アイドル時間に達した接続の数。
    pub idle_expired: u64,
    /// リセット前の世代に属する接続の数。
    pub reset: u64,
    /// 処理の途中など、プロトコルの同期を確認できなかった接続の数。
    pub unsynchronized: u64,
    /// 貸出前の検査や返却時の判定で、トランザクションが残っていた接続の数。
    ///
    /// 返却時のロールバックの後にも残っていた接続は `rollback_failed` に数える。
    pub transaction_not_idle: u64,
    /// `after_release` または `on_acquire` がエラーを返した接続と、`on_acquire` の
    /// 実行中に取得が取り消された接続の数。
    pub rejected_by_hook: u64,
    /// 接続の後始末 (`DISCARD ALL` やカスタムの後始末) に失敗した接続の数。
    pub recycle_failed: u64,
    /// 生存確認の失敗・タイムアウト・実行中の取得キャンセルで破棄した接続の数。
    pub ping_failed: u64,
    /// ロールバックを実行できなかった接続の数。
    pub rollback_failed: u64,
    /// プールの停止に伴って破棄した接続の数。
    pub shutdown: u64,
}

#[derive(Debug, Clone, Copy)]
enum DiscardReason {
    Explicit,
    AlreadyClosed,
    LifetimeExpired,
    IdleExpired,
    Reset,
    Unsynchronized,
    TransactionNotIdle,
    RejectedByHook,
    RecycleFailed,
    PingFailed,
    RollbackFailed,
    Shutdown,
}

impl PoolDiscardStat {
    fn record(&mut self, reason: DiscardReason) {
        let counter = match reason {
            DiscardReason::Explicit => &mut self.explicit,
            DiscardReason::AlreadyClosed => &mut self.already_closed,
            DiscardReason::LifetimeExpired => &mut self.lifetime_expired,
            DiscardReason::IdleExpired => &mut self.idle_expired,
            DiscardReason::Reset => &mut self.reset,
            DiscardReason::Unsynchronized => &mut self.unsynchronized,
            DiscardReason::TransactionNotIdle => &mut self.transaction_not_idle,
            DiscardReason::RejectedByHook => &mut self.rejected_by_hook,
            DiscardReason::RecycleFailed => &mut self.recycle_failed,
            DiscardReason::PingFailed => &mut self.ping_failed,
            DiscardReason::RollbackFailed => &mut self.rollback_failed,
            DiscardReason::Shutdown => &mut self.shutdown,
        };
        *counter += 1;
    }
}

/// プールがライフサイクルを管理する接続。
struct ManagedConnection {
    conn: Box<Connection>,
    /// 接続を確立した時刻。
    created_at: Instant,
    /// この接続に適用する最大生存時間 (ジッター込み)。
    lifetime: Duration,
    /// 接続を確立したときのプールの世代。
    generation: u64,
    /// アイドルキューに入った時刻。直ちに貸し出す場合は `None`。
    idle_since: Option<Instant>,
}

/// 貸し出す接続がどこから来たかを表す。
///
/// アイドルキューから取り出した接続だけが `max_idle_time` の対象になる。
/// 返却直後の接続は、貸出中に古くなった `idle_since` を持っていても
/// 直ちに貸し出せる。新規確立の接続も同じくアイドル期限の対象外である。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LeaseOrigin {
    /// アイドルキューから取り出した接続。
    Idle,
    /// 利用者から返却された直後の接続。
    Returned,
    /// 確立が完了した直後の接続。
    New,
}

impl ManagedConnection {
    /// 接続の返却・点検・引き渡しで共通の安全条件を確認する。
    ///
    /// 寿命は呼び出し元が同期区間で 1 回だけ取得した `now` で判定する。
    /// `Instant::now` をここで取ると、同じ区間で他の判定に使う時刻とずれるためである。
    fn check(&self, generation: u64, now: Instant) -> std::result::Result<(), DiscardReason> {
        if self.generation != generation {
            return Err(DiscardReason::Reset);
        }
        if !self.conn.is_open() {
            return Err(DiscardReason::AlreadyClosed);
        }
        // 作成時刻より前の `now` が渡されても、寿命切れと誤判定しない。
        if now.saturating_duration_since(self.created_at) >= self.lifetime {
            return Err(DiscardReason::LifetimeExpired);
        }
        if self.conn.is_busy() {
            return Err(DiscardReason::Unsynchronized);
        }
        match self.conn.transaction_status() {
            transaction_status::IDLE => Ok(()),
            transaction_status::IN_TRANSACTION | transaction_status::FAILED => {
                Err(DiscardReason::TransactionNotIdle)
            }
            _ => Err(DiscardReason::Unsynchronized),
        }
    }

    /// アイドルキューから出すときはアイドル時間も確認する。
    fn check_idle(
        &self,
        generation: u64,
        max_idle_time: Duration,
        now: Instant,
    ) -> std::result::Result<(), DiscardReason> {
        self.check(generation, now)?;
        if self
            .idle_since
            .is_some_and(|since| now.saturating_duration_since(since) >= max_idle_time)
        {
            return Err(DiscardReason::IdleExpired);
        }
        Ok(())
    }
}

/// 応答を待っている接続のキャンセル要求を、別タスクで送る。
///
/// プール停止後やタスク中断時は接続クローズの完了を待てないため、キャンセル要求の
/// 送信だけを別タスクへ委ねる。呼び出し側はこの後で接続を即座に破棄するため、
/// 遅れて届いたキャンセルが次の要求に当たることはない。送信に失敗しても、
/// 接続の破棄は呼び出し側で続ける。
fn spawn_cancel_request_for_busy_connection(conn: &Connection) {
    if !conn.is_open() || !conn.is_busy() {
        return;
    }
    let token = match conn.cancel_token() {
        Ok(token) => token,
        Err(error) => {
            tracing::debug!(error = %error, "Cannot cancel an abandoned pooled request");
            return;
        }
    };
    match tokio::runtime::Handle::try_current() {
        Ok(handle) => {
            handle.spawn(async move {
                if let Err(error) = token.cancel().await {
                    tracing::debug!(error = %error, "Failed to cancel an abandoned pooled request");
                }
            });
        }
        Err(_) => {
            tracing::debug!("No Tokio runtime is available to cancel an abandoned pooled request");
        }
    }
}

/// `before_close` を呼んでから接続を物理クローズする。
///
/// 接続確立・後始末の中断ガードと、停止中に返却された接続の破棄で
/// 同じ順序を使う。フックを追加したときに片方だけ漏れないよう集約する。
fn force_close_with_before_close(conn: &mut Connection, before_close: Option<&BeforeCloseHook>) {
    if let Some(hook) = before_close {
        hook(conn);
    }
    // 応答待ちの接続では、サーバー側の処理を止めるためにキャンセル要求を送る。
    // 接続のクローズを待てない経路なので、送信だけを別タスクに任せる。
    spawn_cancel_request_for_busy_connection(conn);
    conn.force_close();
}

/// 接続確立中にタスクが中断された接続を、フック付きで閉じるガード。
///
/// `JoinSet::shutdown` は接続確立タスクを中断する。接続を確立した後、
/// `after_connect` の実行中やマネージャへの返却前に中断された場合でも、
/// 接続を開いたまま drop しないよう、ガードの Drop で `before_close` を
/// 呼んでから強制クローズする。正常にマネージャへ返すときは `take` で
/// ガードを解除する。
struct PendingConnectionGuard {
    conn: Option<Connection>,
    before_close: Option<BeforeCloseHook>,
}

impl PendingConnectionGuard {
    fn new(conn: Connection, before_close: Option<BeforeCloseHook>) -> Self {
        Self {
            conn: Some(conn),
            before_close,
        }
    }

    fn connection_mut(&mut self) -> &mut Connection {
        self.conn
            .as_mut()
            .expect("Pending connection is already taken")
    }

    fn take(mut self) -> Connection {
        self.conn
            .take()
            .expect("Pending connection is already taken")
    }
}

impl Drop for PendingConnectionGuard {
    fn drop(&mut self) {
        if let Some(mut conn) = self.conn.take() {
            force_close_with_before_close(&mut conn, self.before_close.as_ref());
        }
    }
}

/// 後始末中にタスクが中断された接続を、フック付きで閉じるガード。
///
/// ロールバック、セッション初期化、`after_release` の途中で停止処理が
/// タスクを中断しても、接続を `before_close` なしで drop しない。
struct CleanupConnectionGuard {
    conn: Option<ManagedConnection>,
    before_close: Option<BeforeCloseHook>,
}

impl CleanupConnectionGuard {
    fn new(conn: ManagedConnection, before_close: Option<BeforeCloseHook>) -> Self {
        Self {
            conn: Some(conn),
            before_close,
        }
    }

    fn connection_mut(&mut self) -> &mut ManagedConnection {
        self.conn
            .as_mut()
            .expect("Cleanup connection is already taken")
    }

    fn take(mut self) -> ManagedConnection {
        self.conn
            .take()
            .expect("Cleanup connection is already taken")
    }
}

impl Drop for CleanupConnectionGuard {
    fn drop(&mut self) {
        if let Some(mut conn) = self.conn.take() {
            force_close_with_before_close(&mut conn.conn, self.before_close.as_ref());
        }
    }
}

/// 枠待ちの開始時刻とキャンセル時刻を共有する状態。
///
/// 待機者を消費するマネージャや Direct Handoff と、取得 Future が同じ
/// `Arc` を参照する。時刻はプール起動時刻からの経過ナノ秒に 1 を足した
/// 値で表し、0 を未設定として扱う。
#[derive(Default)]
struct CapacityWait {
    /// 待機者キューへ入った時刻。
    queued_at_nanos: AtomicU64,
    /// 取得 Future が破棄された時刻。
    canceled_at_nanos: AtomicU64,
    /// 枠待ちの計上を確定したかどうか。
    ///
    /// 待機者を消費する経路は複数あるため、計上が 1 回だけになるよう
    /// 確定処理が比較交換で立てる。
    recorded: AtomicBool,
}

/// 取得試行の応答先と、枠待ちを計測するための共有状態。
struct Waiter {
    reply: oneshot::Sender<Result<PooledConnection>>,
    capacity_wait: Arc<CapacityWait>,
}

/// `on_acquire` 実行後の取得失敗。
enum AcquireHookFailure {
    /// フックが接続を拒否した。
    Rejected(Error),
    /// フック実行中に接続が不健全になった。
    Invalid(DiscardReason),
}

/// 取得 Future が破棄された時刻を共有状態へ記録する。
///
/// `reply_rx` より先に Drop されるよう、`Pool::request_connection` で宣言順を守る。
/// キャンセル時刻は最初の破棄だけを記録し、以降の比較交換は失敗させる。
struct AcquireCancellation {
    /// 破棄時にキャンセル時刻を書く共有状態。正常に応答を受け取った場合は外す。
    capacity_wait: Option<Arc<CapacityWait>>,
    /// キャンセル時刻の基準になるプール起動時刻。
    started_at: Instant,
}

impl Drop for AcquireCancellation {
    fn drop(&mut self) {
        if let Some(capacity_wait) = self.capacity_wait.take() {
            let canceled_at = elapsed_nanos_since(self.started_at, Instant::now());
            let _ = capacity_wait.canceled_at_nanos.compare_exchange(
                0,
                canceled_at,
                Ordering::AcqRel,
                Ordering::Acquire,
            );
        }
    }
}

/// コネクションプール。
///
/// 内部的にマネージャタスクを起動し、接続のライフサイクルを管理する。
/// `Clone` して複数タスクから共有できる。
///
/// 返却時の自動ロールバックは未完了のトランザクションだけを対象とする。
/// [`PoolConfig::recycling`] が [`RecyclingMethod::Fast`] の場合、コミット済みの
/// セッション設定 (`SET`)、一時テーブル、`LISTEN`、セッション単位の
/// アドバイザリロックなどは次の利用者に持ち越される。
/// [`RecyclingMethod::Clean`] なら `DISCARD ALL` で初期化し、
/// [`RecyclingMethod::Custom`] なら任意の後始末を実行できる。
#[derive(Clone)]
pub struct Pool {
    inner: Arc<PoolInner>,
}

impl Pool {
    /// プールを生成し、マネージャタスクを起動する。
    ///
    /// `min_idle` 分の接続を確立してから戻る。
    /// いずれかの接続の確立に失敗した場合は、確立済みの接続を閉じてエラーを返す。
    pub async fn start(options: ConnectOptions, config: PoolConfig) -> Result<Self> {
        Self::start_inner(options, config, true).await
    }

    /// 接続を確立せずにプールを生成し、マネージャタスクを起動する。
    ///
    /// `min_idle` と `min_size` の接続はバックグラウンドで確立する。
    /// データベースがまだ起動していない場合でもプールを生成できる。
    pub async fn start_lazy(options: ConnectOptions, config: PoolConfig) -> Result<Self> {
        Self::start_inner(options, config, false).await
    }

    async fn start_inner(
        options: ConnectOptions,
        config: PoolConfig,
        establish_min_idle: bool,
    ) -> Result<Self> {
        validate_config(&config)?;
        // 接続を後から確立する場合も、設定の誤りは起動時に返す。接続を確立するたびに
        // 同じ誤りで失敗し続けるプールを作らない。`before_connect` は設定を書き換え、
        // `connector` は設定の解釈を利用者に委ねるため、どちらかがある場合は
        // 接続を確立する時点の検証に任せる。
        if config.before_connect.is_none() && config.connector.is_none() {
            options.validate()?;
        }

        let mut idle: VecDeque<ManagedConnection> = VecDeque::new();
        if establish_min_idle && config.min_idle > 0 {
            // 起動時の接続確立も並列に行う。
            let mut connectors = JoinSet::new();
            for index in 0..config.min_idle {
                let options = options.clone();
                let lifetime = connection_lifetime(&config, index as u64);
                let before_connect = config.before_connect.clone();
                let connector = config.connector.clone();
                let after_connect = config.after_connect.clone();
                let before_close = config.before_close.clone();
                connectors.spawn(establish_connection(
                    options,
                    connector,
                    before_connect,
                    after_connect,
                    before_close,
                    lifetime,
                    0,
                ));
            }

            let mut first_error = None;
            while let Some(result) = connectors.join_next().await {
                match result {
                    Ok(Ok(mut conn)) => {
                        // 確立タスクの完了を待った後なので、時刻を取り直す。
                        let now = Instant::now();
                        match conn.check(0, now) {
                            Ok(()) => {
                                conn.idle_since = Some(now);
                                idle.push_back(conn);
                            }
                            Err(reason) => {
                                if conn.conn.is_open() {
                                    close_connection(conn.conn, config.before_close.clone()).await;
                                }
                                first_error = Some(unusable_connection_error(reason));
                            }
                        }
                    }
                    Ok(Err(error)) => {
                        if first_error.is_none() {
                            first_error = Some(error);
                        }
                    }
                    Err(join_error) => {
                        tracing::error!(
                            error = %join_error,
                            "Connection establishment task failed during startup"
                        );
                        if first_error.is_none() {
                            first_error =
                                Some(Error::internal("Connection establishment task failed"));
                        }
                    }
                }

                if first_error.is_some() {
                    // JoinSet::shutdown は完了済みタスクの結果を捨てるため、
                    // 中断したあとに結果を取り出し、before_close を通して閉じる。
                    connectors.abort_all();
                    while let Some(result) = connectors.join_next().await {
                        if let Ok(Ok(conn)) = result
                            && conn.conn.is_open()
                        {
                            close_connection(conn.conn, config.before_close.clone()).await;
                        }
                    }
                    break;
                }
            }

            if let Some(error) = first_error {
                close_idle_connections(idle, config.before_close.clone()).await;
                return Err(error);
            }
        }

        let startup_connections = idle.len() as u64;
        let shared = Arc::new(PoolShared {
            idle: Mutex::new(IdleState::new(idle)),
            active: AtomicUsize::new(0),
            active_zero: Notify::new(),
        });
        let (request_tx, request_rx) = mpsc::unbounded_channel();
        let inner = Arc::new(PoolInner {
            request_tx,
            shared: Arc::clone(&shared),
            config: config.clone(),
            started_at: Instant::now(),
            closed: AtomicBool::new(false),
            shutdown_complete: AtomicBool::new(false),
            shutdown_complete_notify: Notify::new(),
            generation: AtomicU64::new(0),
            acquired_total: AtomicU64::new(0),
            acquire_timeout_total: AtomicU64::new(0),
            acquire_duration_total_nanos: AtomicU64::new(0),
            capacity_wait_total: AtomicU64::new(0),
            capacity_wait_duration_total_nanos: AtomicU64::new(0),
            lease_count: AtomicUsize::new(0),
            lease_zero: Notify::new(),
        });
        let manager = PoolManager {
            options,
            config,
            inner: Arc::downgrade(&inner),
            shared,
            creating: 0,
            replenishing: 0,
            replenishment_paused: false,
            cleaning: 0,
            closing: 0,
            created_total: startup_connections,
            closed_total: 0,
            discarded: PoolDiscardStat::default(),
            lifetime_counter: startup_connections,
            generation: 0,
            request_rx,
            connectors: JoinSet::new(),
            connector_waiters: HashMap::new(),
            replenishers: JoinSet::new(),
            cleanups: JoinSet::new(),
            closers: JoinSet::new(),
        };
        tokio::spawn(manager.run());

        tracing::info!(
            max_size = inner.config.max_size,
            min_idle = inner.config.min_idle,
            "Connection pool started"
        );

        Ok(Self { inner })
    }

    /// プールから接続を 1 つ取得する。
    ///
    /// アイドル接続があればそれを返し、なければ新規接続を生成する。
    /// 最大接続数に達している場合は、空きが出るまで待機する。
    /// アイドル状態が長い接続は、使用前に生存確認を行う。
    pub async fn acquire(&self) -> Result<PooledConnection> {
        self.acquire_with_timeout(self.inner.config.acquire_timeout)
            .await
    }

    /// 指定したタイムアウトで接続を 1 つ取得する。
    ///
    /// 待ち時間が指定したタイムアウトを超えた場合はエラーを返す。
    /// タイムアウトが 0 の場合は待機せず、同期的に完了できる取得だけを行う。
    pub async fn acquire_with_timeout(
        &self,
        acquire_timeout: Duration,
    ) -> Result<PooledConnection> {
        if self.inner.closed.load(Ordering::Acquire) {
            return Err(Error::interface("Connection pool is closed"));
        }

        let started = Instant::now();
        if acquire_timeout.is_zero() {
            // タイムアウトが 0 の場合は、待機せずに完了する高速経路だけを使う。
            // tokio::time::timeout は内側の Future を 1 回 poll するため、
            // 通常経路に流すと ping や接続確立を開始してから打ち切り、
            // 健全なアイドル接続を破棄してしまう。
            return match self.try_acquire_without_waiting() {
                Some(mut lease) => {
                    self.record_acquired(started);
                    lease.delivered = true;
                    Ok(lease)
                }
                None => {
                    self.inner
                        .acquire_timeout_total
                        .fetch_add(1, Ordering::Relaxed);
                    Err(Error::operational(
                        "Timed out waiting for a connection from the pool",
                    ))
                }
            };
        }
        // 待機せずに完了できる取得は、タイマーを構築せずにここで完了させる。
        // 生存確認や貸出フックが必要な接続は、通常経路に任せる。
        if let Some(mut lease) = self.try_acquire_without_waiting() {
            self.record_acquired(started);
            lease.delivered = true;
            return Ok(lease);
        }

        match tokio::time::timeout(acquire_timeout, self.acquire_with_retry(started)).await {
            Ok(result) => result,
            Err(_) => {
                self.inner
                    .acquire_timeout_total
                    .fetch_add(1, Ordering::Relaxed);
                Err(Error::operational(
                    "Timed out waiting for a connection from the pool",
                ))
            }
        }
    }

    /// 空きがあれば接続を 1 つ取得する。
    ///
    /// 最大接続数の空きは待たない。アイドル接続がない場合は `None` を返す。
    /// マネージャへの問い合わせと、設定されている [`PoolConfig::on_acquire`] の
    /// 実行は待つ。生存確認は行わない。
    /// 新規接続の確立も行わない。
    /// アイドル状態が長い接続でも、このメソッドは生存確認 (`ping`) を行わない。
    /// 生存確認を含めて取得したい場合は [`Pool::acquire`] か、
    /// [`PoolConfig::on_acquire`] を使うこと。
    ///
    /// [`PoolConfig::on_acquire`] が接続を拒否した場合と、取り出した接続が取得後に
    /// 寿命切れや停止で使えなくなった場合は、その接続を破棄して `None` を返す。
    /// アイドル接続の検査で使えない接続が見つかった場合は、別のアイドル接続を試す。
    /// フックが返したエラーはデバッグログにだけ残る。
    pub async fn try_acquire(&self) -> Result<Option<PooledConnection>> {
        if self.inner.closed.load(Ordering::Acquire) {
            return Err(Error::interface("Connection pool is closed"));
        }

        // 高速経路の接続は貸出直前に検査を通過しているため、直後の再検査は行わない。
        // マネージャから受け取った接続だけは、応答を待つ間に世代が進んだり
        // 停止したりしうるため、受け取り直後に検査し直す。
        let (lease, from_manager) = match self.try_fast_acquire() {
            Some(lease) => (Some(lease), false),
            None => {
                let (reply_tx, reply_rx) = oneshot::channel();
                self.inner
                    .request_tx
                    .send(PoolRequest::TryAcquire { reply: reply_tx })
                    .map_err(|_| Error::interface("Connection pool manager is gone"))?;
                (
                    reply_rx
                        .await
                        .map_err(|_| Error::interface("Connection pool manager is gone"))?,
                    true,
                )
            }
        };
        let Some(mut lease) = lease else {
            return Ok(None);
        };
        if from_manager {
            let now = Instant::now();
            match self.check_lease(&lease, now) {
                Ok(()) => {}
                Err(DiscardReason::Shutdown) => {
                    lease.discard_on_drop = Some(DiscardReason::Shutdown);
                    return Err(Error::interface("Connection pool is closed"));
                }
                Err(reason) => {
                    lease.discard_on_drop = Some(reason);
                    return Ok(None);
                }
            }
        }
        match self.run_on_acquire_hook(&mut lease).await {
            Ok(()) => {}
            Err(AcquireHookFailure::Rejected(_)) => return Ok(None),
            Err(AcquireHookFailure::Invalid(DiscardReason::Shutdown)) => {
                return Err(Error::interface("Connection pool is closed"));
            }
            Err(AcquireHookFailure::Invalid(_)) => return Ok(None),
        }
        self.inner.acquired_total.fetch_add(1, Ordering::Relaxed);
        lease.delivered = true;
        Ok(Some(lease))
    }

    /// 取得と生存確認を繰り返す。
    ///
    /// `started` は取得の入口で取った開始時刻である。同期経路と通常経路で
    /// 取得時間の集計をそろえるため、呼び出し元から受け取る。
    async fn acquire_with_retry(&self, started: Instant) -> Result<PooledConnection> {
        // 貸出フックが拒否した接続のエラー。すべて拒否された場合はこれを返す。
        let mut rejected = None;
        // 生存確認の前後に貸出条件が崩れた接続を捨てながら取得を試みる。
        // 試行回数は最大接続数に 1 を加えた数に制限する。
        for _ in 0..=self.inner.config.max_size {
            // 高速経路が貸し出す接続は、貸出直前の検査を通過しているため
            // ここで再検査しない。マネージャから受け取った接続だけは、応答を
            // 待つ間に世代や停止状態が変わりうるため、受け取り直後に検査し直す。
            let (mut lease, now) = match self.try_fast_acquire() {
                Some(lease) => {
                    // 生存確認の要否の判定に使う時刻を、この同期区間で 1 回だけ取る。
                    (lease, Instant::now())
                }
                None => {
                    let mut lease = self.request_connection().await?;
                    let now = Instant::now();
                    if let Err(reason) = self.check_lease(&lease, now) {
                        lease.discard_on_drop = Some(reason);
                        if matches!(reason, DiscardReason::Shutdown) {
                            return Err(Error::interface("Connection pool is closed"));
                        }
                        continue;
                    }
                    (lease, now)
                }
            };

            // アイドル状態が長い接続だけ生存確認を行う。
            let needs_ping = lease
                .managed()
                .idle_since
                .is_some_and(|since| now.saturating_duration_since(since) >= PING_AFTER_IDLE);
            if needs_ping {
                // 生存確認が途中でキャンセルされた場合は接続を再利用しない。
                lease.discard_on_drop = Some(DiscardReason::PingFailed);
                if !self.is_alive(&mut lease).await {
                    lease.discard_with_reason(DiscardReason::PingFailed);
                    continue;
                }
                lease.discard_on_drop = None;
                // 生存確認を待った後なので、時刻を取り直して再検査する。
                let now = Instant::now();
                if let Err(reason) = self.check_lease(&lease, now) {
                    lease.discard_on_drop = Some(reason);
                    if matches!(reason, DiscardReason::Shutdown) {
                        return Err(Error::interface("Connection pool is closed"));
                    }
                    continue;
                }
            }

            match self.run_on_acquire_hook(&mut lease).await {
                Ok(()) => {}
                Err(AcquireHookFailure::Rejected(error)) => {
                    rejected = Some(error);
                    continue;
                }
                Err(AcquireHookFailure::Invalid(DiscardReason::Shutdown)) => {
                    return Err(Error::interface("Connection pool is closed"));
                }
                Err(AcquireHookFailure::Invalid(_)) => continue,
            }

            self.record_acquired(started);
            lease.delivered = true;
            return Ok(lease);
        }

        Err(rejected.unwrap_or_else(|| {
            Error::operational("Failed to acquire a healthy connection from the pool")
        }))
    }

    /// 待機せずに完了できるアイドル接続の取得を試みる。
    ///
    /// 待機者なし・ディスパッチなし・未処理の `acquire` 要求なし・末尾のアイドル時間が
    /// `PING_AFTER_IDLE` 未満・貸出フックなしという、生存確認もフックも不要な場合だけ、
    /// 末尾の 1 本を貸し出し対象にする。末尾の `idle_since` を同じロック区間で
    /// 確認してから取り出すため、`PING_AFTER_IDLE` 以上の接続を生存確認せずに
    /// 返すことはない。
    /// 検査に失敗した接続は破棄し、`None` を返して通常のタイムアウト経路へ進む。
    fn try_acquire_without_waiting(&self) -> Option<PooledConnection> {
        if self.inner.closed.load(Ordering::Acquire) || self.inner.config.on_acquire.is_some() {
            return None;
        }
        // 末尾のアイドル時間の確認と貸出しに使う時刻を、この同期区間で 1 回だけ取る。
        let now = Instant::now();
        let conn = self.pop_idle_for_fast_path(|conn| {
            conn.idle_since
                .is_none_or(|since| now.saturating_duration_since(since) < PING_AFTER_IDLE)
        })?;
        match self.make_fast_lease(conn, now) {
            Ok(lease) => Some(lease),
            Err((conn, reason)) => {
                // 末尾の接続が使えなかった場合は、通常のタイムアウト経路に任せる。
                self.discard_idle_for_fast_path(conn, reason);
                None
            }
        }
    }

    /// アイドル接続をマネージャを介さずに取得する。
    ///
    /// 待機中の要求、マネージャが処理中の待機者、マネージャのチャネルに滞留している
    /// 取得要求のいずれかがある場合、または高速経路で取り出せるアイドル接続がない場合は
    /// `None` を返し、呼び出し側がマネージャ経由の取得へフォールバックする。
    /// 取り出した接続が検査に失敗した場合は `PoolRequest::DiscardIdle` に回して
    /// 破棄し、次の健全な接続を試す。貸出フックの実行とその後の再検査は
    /// 呼び出し側が行う。
    fn try_fast_acquire(&self) -> Option<PooledConnection> {
        if self.inner.closed.load(Ordering::Acquire) {
            return None;
        }
        // 検査に失敗した接続を捨てて、次の健全な接続が見つかるまで繰り返す。
        // 各回でロックを取り直し、待機者がキューへ入っていないことを確認する。
        // 1 回目だけ確認して複数回取り出すと、1 本目を捨てた後に待機者が
        // キューへ入り、追い越しが起きるためである。
        loop {
            let conn = self.pop_idle_for_fast_path(|_| true)?;
            // 検査に使う時刻は、この同期区間で 1 回だけ取る。
            let now = Instant::now();
            match self.make_fast_lease(conn, now) {
                Ok(lease) => return Some(lease),
                Err((conn, reason)) => self.discard_idle_for_fast_path(conn, reason),
            }
        }
    }

    /// 高速取得経路の条件を確認して、末尾のアイドル接続を取り出す。
    ///
    /// `accept` が `false` を返した接続は取り出さずに `None` を返す。取り出した
    /// 接続は貸出中として数え、呼び出し側が [`Pool::make_fast_lease`] で検査する。
    /// 待機者とディスパッチの確認は毎回このメソッドの 1 回のロック取得で行う。
    fn pop_idle_for_fast_path(
        &self,
        accept: impl Fn(&ManagedConnection) -> bool,
    ) -> Option<ManagedConnection> {
        let (conn, replenish) = {
            let mut idle = self.inner.shared.lock_idle();
            // 待機中または処理中の待機者がいる場合は順番を守るため高速経路を使わない。
            if !idle.can_use_fast_path() {
                return None;
            }
            // LIFO: 直近まで使われていた末尾の接続を優先して再利用する。
            if !idle.connections.back().is_some_and(&accept) {
                return None;
            }
            let conn = idle.pop_idle()?;
            // 検査に失敗しても DiscardIdle で戻せるよう、先に貸出中へ移す。
            self.inner.shared.active.fetch_add(1, Ordering::AcqRel);
            // アイドルが尽き、まだ最大接続数に余裕がある場合だけ補充を促す。
            // max_size に達している場合に起こすと、無駄な起床が増える。
            let replenish = idle.idle_is_empty()
                && self.inner.config.min_idle > 0
                && self.inner.shared.active.load(Ordering::Acquire) < self.inner.config.max_size;
            (conn, replenish)
        };
        if replenish {
            let _ = self.inner.request_tx.send(PoolRequest::Wake);
        }
        Some(conn)
    }

    /// 高速取得の検査に失敗した接続を、マネージャへ破棄依頼として渡す。
    ///
    /// 貸出中として数えた枠は、マネージャが破棄を終えた時点で解放される。
    /// マネージャがいない場合はここで枠を戻す。
    fn discard_idle_for_fast_path(&self, conn: ManagedConnection, reason: DiscardReason) {
        let request = PoolRequest::DiscardIdle { conn, reason };
        if let Err(error) = self.inner.request_tx.send(request) {
            // 会計を 0 にして close_with_timeout を起こす前に、接続を実際に
            // drop してソケットを閉じる。通知が先行すると、停止成功の時点で
            // 物理クローズが終わっていない競合が生じる。
            drop(error.0);
            self.inner.shared.release_active();
        }
    }

    /// 高速経路用の貸出検査。マネージャの `make_lease` と同じ条件を使う。
    ///
    /// `now` は呼び出し元が同期区間で 1 回だけ取得した時刻を使う。貸し出す直前に
    /// `closed` と `generation` を読み直し、旧世代・停止中の接続を貸し出さない。
    /// この読み直しがあるため、直後の `Pool::check_lease` による再検査は不要である。
    fn make_fast_lease(
        &self,
        conn: ManagedConnection,
        now: Instant,
    ) -> std::result::Result<PooledConnection, (ManagedConnection, DiscardReason)> {
        let generation = self.inner.generation.load(Ordering::Acquire);
        if self.inner.closed.load(Ordering::Acquire) {
            return Err((conn, DiscardReason::Shutdown));
        }
        if let Err(reason) = conn.check_idle(generation, self.inner.config.max_idle_time, now) {
            return Err((conn, reason));
        }
        // 貸出フックは接続を渡した後の取得側タスクで実行する。
        // ここで実行すると、フックの待ち時間がマネージャや高速経路を塞ぐ。
        // 停止とリセットの最終確認は、`IdleState` のロック下で
        // `lease_acquired` が 1 回だけ行う。
        if let Err(reason) = self.inner.lease_acquired(generation) {
            return Err((conn, reason));
        }
        Ok(PooledConnection {
            conn: Some(conn),
            inner: Arc::clone(&self.inner),
            released: false,
            delivered: false,
            discard_on_drop: None,
        })
    }

    /// 貸出の成功を記録する。
    ///
    /// 同期経路と通常経路で集計の規則が変わらないよう、加算を 1 か所にまとめる。
    fn record_acquired(&self, started: Instant) {
        self.inner.acquired_total.fetch_add(1, Ordering::Relaxed);
        let elapsed = started.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
        self.inner
            .acquire_duration_total_nanos
            .fetch_add(elapsed, Ordering::Relaxed);
    }

    /// 貸出前フックを実行し、フック後の接続を再検査する。
    ///
    /// フック実行中に取得 Future が破棄・panic しても、途中まで実行した
    /// 接続をプールへ戻さないよう、フックを呼ぶ前に破棄予定を立てる。
    /// フックと再検査を最後まで完了した場合だけ破棄予定を解除する。
    async fn run_on_acquire_hook(
        &self,
        lease: &mut PooledConnection,
    ) -> std::result::Result<(), AcquireHookFailure> {
        let Some(hook) = &self.inner.config.on_acquire else {
            return Ok(());
        };
        lease.discard_on_drop = Some(DiscardReason::RejectedByHook);
        if let Err(error) = hook(lease.connection_mut()).await {
            tracing::debug!(error = %error, "on_acquire hook rejected a pooled connection");
            return Err(AcquireHookFailure::Rejected(error));
        }
        // フックの実行中に寿命が尽きたり、接続が使えなくなったりする。
        let now = Instant::now();
        if let Err(reason) = self.check_lease(lease, now) {
            lease.discard_on_drop = Some(reason);
            return Err(AcquireHookFailure::Invalid(reason));
        }
        lease.discard_on_drop = None;
        Ok(())
    }

    /// マネージャに接続を 1 つ要求する。
    async fn request_connection(&self) -> Result<PooledConnection> {
        let (reply, mut reply_rx) = oneshot::channel();
        let capacity_wait = Arc::new(CapacityWait::default());
        // `reply_rx` より先に Drop されるように宣言する。マネージャが応答先の
        // 閉鎖を検出した時点で、キャンセルされた時刻を取得できる。
        let mut cancellation = AcquireCancellation {
            capacity_wait: Some(Arc::clone(&capacity_wait)),
            started_at: self.inner.started_at,
        };
        // マネージャが要求を待機者キューへ入れるまでの間も、高速経路が
        // この取得要求を追い越さないように計上する。
        self.inner.shared.lock_idle().begin_pending_acquire();
        if self
            .inner
            .request_tx
            .send(PoolRequest::Acquire {
                waiter: Waiter {
                    reply,
                    capacity_wait,
                },
            })
            .is_err()
        {
            self.inner.shared.lock_idle().finish_pending_acquire();
            return Err(Error::interface("Connection pool manager is gone"));
        }
        let result = (&mut reply_rx).await;
        cancellation.capacity_wait = None;
        result.map_err(|_| Error::interface("Connection pool manager is gone"))?
    }

    /// マネージャから受け取った後や、生存確認後の接続を再確認する。
    ///
    /// `now` は呼び出し元が同期区間で 1 回だけ取得した時刻を使う。
    fn check_lease(
        &self,
        lease: &PooledConnection,
        now: Instant,
    ) -> std::result::Result<(), DiscardReason> {
        if self.inner.closed.load(Ordering::Acquire) {
            return Err(DiscardReason::Shutdown);
        }
        lease
            .managed()
            .check(self.inner.generation.load(Ordering::Acquire), now)
    }

    /// 接続の生存確認を行う。
    async fn is_alive(&self, lease: &mut PooledConnection) -> bool {
        let ping = lease.connection_mut().ping();
        if self.inner.config.ping_timeout.is_zero() {
            ping.await.is_ok()
        } else {
            tokio::time::timeout(self.inner.config.ping_timeout, ping)
                .await
                .is_ok_and(|result| result.is_ok())
        }
    }

    /// プールの状態を取得する。
    ///
    /// マネージャタスクに問い合わせるため、非同期関数になっている。
    pub async fn stat(&self) -> Result<PoolStat> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.inner
            .request_tx
            .send(PoolRequest::Stat { reply: reply_tx })
            .map_err(|_| Error::interface("Connection pool manager is gone"))?;
        reply_rx
            .await
            .map_err(|_| Error::interface("Connection pool manager is gone"))
    }

    /// プールの設定を取得する。
    pub fn config(&self) -> PoolConfig {
        self.inner.config.clone()
    }

    /// すべての接続を破棄し、プールを開いたままにする。
    ///
    /// 貸出中の接続は返却時に破棄される。
    /// アイドル接続の物理クローズと新しい接続の確立は待たない。
    /// ネットワーク障害やサーバー再起動の後に接続を作り直すときに使う。
    pub async fn reset(&self) -> Result<()> {
        if self.inner.closed.load(Ordering::Acquire) {
            return Err(Error::interface("Connection pool is closed"));
        }

        let (ack_tx, ack_rx) = oneshot::channel();
        self.inner
            .request_tx
            .send(PoolRequest::Reset { ack: ack_tx })
            .map_err(|_| Error::interface("Connection pool manager is gone"))?;
        ack_rx
            .await
            .map_err(|_| Error::interface("Connection pool manager is gone"))
    }

    /// プールを閉じる。
    ///
    /// マネージャタスクに停止を通知し、アイドル接続を閉じる。
    /// 貸出中の接続は、返却時に破棄される。
    /// 別のタスクが停止処理中の場合、その完了を待って `Ok(())` を返す。
    pub async fn close(&self) -> Result<()> {
        if self.inner.shutdown_complete.load(Ordering::Acquire) {
            return Ok(());
        }

        // 貸出の確定は `IdleState` のロック下で `closed` を確認する。
        // 停止側も同じロックの下で `closed` を立て、貸出数と停止完了の
        // 線形化点をそろえる。
        let already_closed = {
            let _idle = self.inner.shared.lock_idle();
            self.inner.closed.swap(true, Ordering::AcqRel)
        };
        if !already_closed {
            let (ack_tx, ack_rx) = oneshot::channel();
            if self
                .inner
                .request_tx
                .send(PoolRequest::Close { ack: ack_tx })
                .is_err()
            {
                self.inner.shutdown_complete.store(true, Ordering::Release);
                self.inner.shutdown_complete_notify.notify_waiters();
                return Err(Error::interface("Connection pool manager is already gone"));
            }
            let result = ack_rx
                .await
                .map_err(|_| Error::interface("Connection pool manager is already gone"));
            // マネージャは停止処理の最後に完了を記録する。ack の受信が
            // 先に失敗した場合も、同時に close を呼んだタスクを永久に
            // 待たせないよう、ここでも完了を確定する。
            self.inner.shutdown_complete.store(true, Ordering::Release);
            self.inner.shutdown_complete_notify.notify_waiters();
            result
        } else {
            self.wait_for_shutdown().await;
            Ok(())
        }
    }

    /// 別のタスクが開始した停止処理の完了を待つ。
    async fn wait_for_shutdown(&self) {
        loop {
            // カウント確認より前に待機登録し、完了通知を取りこぼさない。
            let notified = self.inner.shutdown_complete_notify.notified();
            tokio::pin!(notified);
            let _ = notified.as_mut().enable();
            if self.inner.shutdown_complete.load(Ordering::Acquire) {
                return;
            }
            notified.await;
        }
    }

    /// プールを閉じ、貸出中の接続がすべて返却されるまで待つ。
    ///
    /// 返却された接続は、貸出数の解放前にソケットを閉じる。
    /// 高速経路がアイドル接続を取り出した後、まだ貸出を確定していない接続も
    /// 待つ。停止と貸出の確定は同じ `IdleState` のロックで直列化する。
    /// そのため、この関数が成功した時点でプールが管理していた接続の
    /// 物理クローズも完了している。
    /// 停止処理と貸出中の接続の返却待ちの両方に同じタイムアウトを適用する。
    /// 指定したタイムアウトを超えた場合はエラーを返す。
    /// タイムアウトした場合もプール自体は閉じられている。
    pub async fn close_with_timeout(&self, timeout: Duration) -> Result<()> {
        let close_and_wait = async {
            self.close().await?;

            let wait_for_zero = async {
                loop {
                    // カウント確認前に待機登録し、0 への遷移を取りこぼさない。
                    // 貸出数と active の両方を待ち、高速経路がアイドル接続を
                    // 取り出した後まだ貸出を確定していない状態も含める。
                    let lease_notified = self.inner.lease_zero.notified();
                    let active_notified = self.inner.shared.active_zero.notified();
                    tokio::pin!(lease_notified);
                    tokio::pin!(active_notified);
                    let _ = lease_notified.as_mut().enable();
                    let _ = active_notified.as_mut().enable();
                    if self.inner.lease_count.load(Ordering::Acquire) == 0
                        && self.inner.shared.active.load(Ordering::Acquire) == 0
                    {
                        break;
                    }
                    tokio::select! {
                        _ = lease_notified => {}
                        _ = active_notified => {}
                    }
                }
                Ok::<(), Error>(())
            };
            wait_for_zero.await
        };
        tokio::time::timeout(timeout, close_and_wait)
            .await
            .map_err(|_| {
                Error::operational("Timed out waiting for pooled connections to be released")
            })??;
        Ok(())
    }

    /// プールから接続を借りてサーバーとの疎通を確認する。
    ///
    /// 内部で [`Pool::acquire`] により接続を取得し、[`Connection::ping`] を実行する。
    /// 接続はこのメソッドの終了時にプールへ返却される。ping に失敗した接続は再利用せず、
    /// [`PoolStat::discarded`] の [`PoolDiscardStat::ping_failed`] として破棄する。
    /// ping の応答待ちにタイムアウトは設けない。
    ///
    /// 疎通を確認できた場合は `Ok(())` を返す。接続の取得に失敗した場合と、
    /// ping が失敗した場合はエラーを返す。
    pub async fn ping(&self) -> Result<()> {
        let mut lease = self.acquire().await?;
        match lease.connection_mut().ping().await {
            Ok(()) => Ok(()),
            Err(error) => {
                // ping に失敗した接続は、プロトコル状態を問わず再利用しない。
                // 応答待ちの接続もマネージャを経由して破棄される。
                lease.discard_with_reason(DiscardReason::PingFailed);
                Err(error)
            }
        }
    }

    /// プールの接続で SQL を実行し、影響を受けた行数を返す。
    ///
    /// 内部で [`Pool::acquire`] により接続を取得し、[`Connection::execute`] を
    /// `unbuffered = false` で実行する。接続はこのメソッドの終了時にプールへ返却される。
    /// 実行に失敗した接続は、プロトコル状態が同期済みで再利用できる場合だけ返却し、
    /// それ以外は破棄する。
    ///
    /// 接続の取得に失敗した場合、SQL の実行に失敗した場合、サーバーがエラーを返した
    /// 場合はエラーを返す。
    pub async fn execute(&self, sql: &str, args: &[Value]) -> Result<i64> {
        let mut lease = self.acquire().await?;
        lease.connection_mut().execute(sql, args, false).await
    }

    /// プールの接続で SQL を実行し、すべての行を取得する。
    ///
    /// 内部で [`Pool::acquire`] により接続を取得し、[`Connection::query_all`] を
    /// 実行する。接続はこのメソッドの終了時にプールへ返却される。実行に失敗した接続は、
    /// プロトコル状態が同期済みで再利用できる場合だけ返却し、それ以外は破棄する。
    ///
    /// すべての結果を受信して [`crate::row::Row`] のベクターで返す。0 行の場合は
    /// 空のベクターを返す。接続の取得に失敗した場合、SQL の実行に失敗した場合、
    /// サーバーがエラーを返した場合はエラーを返す。
    pub async fn query_all(&self, sql: &str, args: &[Value]) -> Result<Vec<crate::row::Row>> {
        let mut lease = self.acquire().await?;
        lease.connection_mut().query_all(sql, args).await
    }

    /// プールの接続で SQL を実行し、ちょうど 1 行を取得する。
    ///
    /// 内部で [`Pool::acquire`] により接続を取得し、[`Connection::query_one`] を
    /// 実行する。接続はこのメソッドの終了時にプールへ返却される。実行に失敗した接続は、
    /// プロトコル状態が同期済みで再利用できる場合だけ返却し、それ以外は破棄する。
    ///
    /// 1 行を [`crate::row::Row`] で返す。接続の取得に失敗した場合、SQL の実行に
    /// 失敗した場合、サーバーがエラーを返した場合、0 行または 2 行以上を返した場合は
    /// エラーを返す。0 行を許す場合は [`Pool::query_opt`] を使う。
    pub async fn query_one(&self, sql: &str, args: &[Value]) -> Result<crate::row::Row> {
        let mut lease = self.acquire().await?;
        lease.connection_mut().query_one(sql, args).await
    }

    /// プールの接続で SQL を実行し、0 行または 1 行を取得する。
    ///
    /// 内部で [`Pool::acquire`] により接続を取得し、[`Connection::query_opt`] を
    /// 実行する。接続はこのメソッドの終了時にプールへ返却される。実行に失敗した接続は、
    /// プロトコル状態が同期済みで再利用できる場合だけ返却し、それ以外は破棄する。
    ///
    /// 0 行の場合は `None`、1 行の場合は `Some(Row)` を返す。接続の取得に失敗した場合、
    /// SQL の実行に失敗した場合、サーバーがエラーを返した場合、2 行以上を返した場合は
    /// エラーを返す。
    pub async fn query_opt(&self, sql: &str, args: &[Value]) -> Result<Option<crate::row::Row>> {
        let mut lease = self.acquire().await?;
        lease.connection_mut().query_opt(sql, args).await
    }

    /// プールの接続でバッチクエリを実行する。
    ///
    /// 内部で [`Pool::acquire`] により接続を取得し、[`Connection::batch_execute`] を
    /// 実行する。`batch` はこのメソッドが消費し、接続は終了時にプールへ返却される。
    /// 実行に失敗した接続は、プロトコル状態が同期済みで再利用できる場合だけ返却し、
    /// それ以外は破棄する。
    ///
    /// バッチ内のステートメントと同じ数の、ステートメントごとの影響行数またはエラーを
    /// 返す。空のバッチには空のベクターを返す。ステートメント単位のエラーは `Ok` の
    /// 中の `Err` として返し、後続のステートメントは実行されない。エラーがあった場合の
    /// 変更の取り消しは [`Connection::batch_execute`] と同じである。
    ///
    /// 接続の取得に失敗した場合と、バッチの送信または応答の読み込みに失敗した場合は、
    /// バッチ全体のエラーとして `Err` を返す。
    pub async fn batch_execute(&self, batch: Batch) -> Result<Vec<Result<i64>>> {
        let mut lease = self.acquire().await?;
        lease.connection_mut().batch_execute(batch).await
    }

    /// プールの接続で `COPY ... FROM STDIN` を実行し、データを取り込む。
    ///
    /// `sql` には `COPY ... FROM STDIN` 形式の SQL を渡す。`data` は COPY の行データ
    /// (テキスト形式) 全体を渡す。内部で [`Pool::acquire`] により接続を
    /// 取得し、[`Connection::copy_in`] を実行する。接続はこのメソッドの終了時に
    /// プールへ返却される。実行に失敗した接続は、プロトコル状態が同期済みで再利用できる
    /// 場合だけ返却し、それ以外は破棄する。
    ///
    /// 取り込んだ行数を返す。接続の取得に失敗した場合、SQL の実行に失敗した場合、
    /// データの形式が不正な場合、サーバーがエラーを返した場合はエラーを返す。
    pub async fn copy_in(&self, sql: &str, data: &[u8]) -> Result<i64> {
        let mut lease = self.acquire().await?;
        lease.connection_mut().copy_in(sql, data).await
    }

    /// プールの接続で `COPY ... TO STDOUT` を実行し、すべてのデータを取得する。
    ///
    /// `sql` には `COPY ... TO STDOUT` 形式の SQL を渡す。内部で [`Pool::acquire`] により
    /// 接続を取得し、[`Connection::copy_out`] を実行する。接続はこのメソッドの終了時に
    /// プールへ返却される。実行に失敗した接続は、プロトコル状態が同期済みで再利用できる
    /// 場合だけ返却し、それ以外は破棄する。
    /// データ全体をメモリーに読み込むため、大きな結果には向かない。
    ///
    /// COPY のデータ全体を `Vec<u8>` で返す。接続の取得に失敗した場合、SQL の実行に
    /// 失敗した場合、サーバーがエラーを返した場合はエラーを返す。
    pub async fn copy_out(&self, sql: &str) -> Result<Vec<u8>> {
        let mut lease = self.acquire().await?;
        lease.connection_mut().copy_out(sql).await
    }
}

/// プールから貸し出された接続。
///
/// `Drop` 時に自動的にプールへ返却される。
/// 明示的に破棄したい場合は `discard()` を呼ぶ。
pub struct PooledConnection {
    conn: Option<ManagedConnection>,
    inner: Arc<PoolInner>,
    released: bool,
    /// 利用者へ渡したかどうか。
    ///
    /// 生存確認や貸出前の検査で使えなかった接続は利用者へ渡らない。そのような
    /// 接続の返却では、返却を通知する `on_release` フックを呼ばない。
    delivered: bool,
    /// 生存確認中に取得 Future が破棄されても、不完全な接続を再利用しない。
    discard_on_drop: Option<DiscardReason>,
}

impl PooledConnection {
    fn managed(&self) -> &ManagedConnection {
        self.conn
            .as_ref()
            .expect("Pooled connection is already consumed")
    }

    /// 内部の接続への参照を取得する。
    pub fn connection(&self) -> &Connection {
        &self.managed().conn
    }

    /// 内部の接続への可変参照を取得する。
    pub fn connection_mut(&mut self) -> &mut Connection {
        &mut self
            .conn
            .as_mut()
            .expect("Pooled connection is already consumed")
            .conn
    }

    /// 接続をプールに返却せず破棄する。
    ///
    /// 要求の応答を待っている接続 (実行中の Future を破棄した接続など) は、
    /// マネージャがキャンセル要求を送ってから閉じる。それ以外の接続は、
    /// この呼び出しの中で閉じる。
    pub fn discard(self) {
        self.discard_with_reason(DiscardReason::Explicit);
    }

    fn discard_with_reason(mut self, reason: DiscardReason) {
        self.discard_on_drop = Some(reason);
        // 応答待ちの接続は、サーバー側の処理を止めてから閉じる。キャンセル要求の送信は
        // 待ち合わせを伴い、ここでは待てないため、マネージャの破棄タスクへ渡す。
        let awaiting_response = self
            .conn
            .as_ref()
            .is_some_and(|conn| conn.conn.is_open() && conn.conn.is_busy());
        match self.conn.take() {
            Some(conn) if awaiting_response => {
                // プールが停止済みの場合は、`release` がその場で閉じる。
                self.release(PoolRequest::Release {
                    conn,
                    discard: Some(reason),
                    delivered: self.delivered,
                });
            }
            conn => {
                if let Some(conn) = conn {
                    discard_managed_connection(&self.inner, conn, self.delivered);
                }
                self.release(PoolRequest::Discard { reason });
            }
        }
        tracing::debug!(?reason, "Connection discarded from pool");
    }

    /// フックもロールバックも不要な健全な接続を、マネージャを介さずに返却する。
    ///
    /// 待機者がいれば、先頭の生きた待機者へ貸出を移転する (Direct Handoff)。
    /// マネージャが待機者を取り出して処理している間は、先頭の待機者が
    /// キューから見えないため移転しない。接続が未同期・トランザクション中・
    /// 寿命切れの場合、フックが設定されている場合も `false` を返し、
    /// マネージャ経由の返却へフォールバックする。
    fn try_fast_release(&mut self) -> bool {
        if self.discard_on_drop.is_some()
            || self.inner.closed.load(Ordering::Acquire)
            || self.inner.config.on_release.is_some()
            || self.inner.config.after_release.is_some()
            || !matches!(self.inner.config.recycling, RecyclingMethod::Fast)
        {
            return false;
        }
        let Some(mut conn) = self.conn.take() else {
            return false;
        };
        // 検査とアイドル時刻の記録に使う時刻を、この同期区間で 1 回だけ取る。
        let now = Instant::now();
        // 待機者の確認と取り出しは接続の検査と同じロック区間で行う。別々の
        // ロック取得に分けると、その間にマネージャのディスパッチが割り込み、
        // 先頭待機者の順序が崩れる可能性があるためである。
        let handoff = {
            let mut idle = self.inner.shared.lock_idle();
            // reset は idle ロックの中で世代を進め、close も同じロックの中で
            // closed を立てる。そのため、この判定と停止・リセットは排他できる。
            if self.inner.closed.load(Ordering::Acquire) || !idle.can_handoff() {
                drop(idle);
                self.conn = Some(conn);
                return false;
            }
            let generation = self.inner.generation.load(Ordering::Acquire);
            if conn.check(generation, now).is_err() {
                drop(idle);
                self.conn = Some(conn);
                return false;
            }
            match idle.take_handoff_waiter(Some(self.inner.as_ref())) {
                Some(waiter) => {
                    // 貸出をそのまま移転するため、送り手と受け手を合わせた
                    // `active` と `lease_count` は増減しない。直ちに貸し出すので
                    // アイドル時刻は付けない。
                    conn.idle_since = None;
                    record_capacity_wait(&waiter, now, &self.inner);
                    let lease = PooledConnection {
                        conn: Some(conn),
                        inner: Arc::clone(&self.inner),
                        released: false,
                        delivered: false,
                        discard_on_drop: None,
                    };
                    Some((waiter, lease))
                }
                None => {
                    // 待機者がいない場合はアイドルキューへ戻す。
                    conn.idle_since = Some(now);
                    idle.push_idle(conn);
                    self.inner.shared.release_active();
                    self.inner.lease_released();
                    None
                }
            }
        };
        // 送信はロックを解放してから行う。`PooledConnection` の Drop は
        // `lock_idle` を取り直すため、ロック保持中に接続を drop してはならない。
        if let Some((waiter, lease)) = handoff
            && waiter.reply.send(Ok(lease)).is_err()
        {
            // 送信に失敗した接続は、ここまでに drop されて既存の返却経路
            // (高速返却またはマネージャ経由) に委ねられている。
            tracing::debug!("Failed to hand a connection directly to a waiter");
        }
        self.released = true;
        true
    }

    /// 接続をプールに返却する。
    fn release(&mut self, request: PoolRequest) {
        // 停止と返却が競合した場合も、貸出数の解放前にソケットを閉じる。
        // close_with_timeout が貸出数の 0 を観測した時点で、
        // 返却された接続の物理クローズも完了していることを保証するため。
        let request = match request {
            PoolRequest::Release {
                conn,
                discard,
                delivered,
            } if self.inner.closed.load(Ordering::Acquire) => {
                // Drop が closed を読んだ後に停止が始まる競合経路でも、
                // 通常の返却と同じフック契約を守る。
                discard_managed_connection(&self.inner, conn, delivered);
                PoolRequest::Discard {
                    reason: discard.unwrap_or(DiscardReason::Shutdown),
                }
            }
            other => other,
        };
        self.released = true;
        self.inner.lease_released();
        // 非同期コンテキスト外から返却するため、送信は同期で行う。
        // チャネルは無制限だが、マネージャが既に終了している場合は送信に失敗する。
        if let Err(error) = self.inner.request_tx.send(request) {
            // マネージャがいないため、この要求は処理されない。
            // 要求が接続を保持している場合は、フックとキャンセル要求を通してから
            // 接続を閉じる。貸出数は既に戻してあるので、貸出中の数もここで戻す。
            match error.0 {
                PoolRequest::Release {
                    conn, delivered, ..
                } => discard_managed_connection(&self.inner, conn, delivered),
                PoolRequest::DiscardIdle { conn, .. } => {
                    discard_managed_connection(&self.inner, conn, false);
                }
                _ => {}
            }
            self.inner.shared.release_active();
            tracing::debug!("Failed to return a connection to the pool");
        }
    }
}

impl std::ops::Deref for PooledConnection {
    type Target = Connection;

    fn deref(&self) -> &Self::Target {
        self.connection()
    }
}

impl std::ops::DerefMut for PooledConnection {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.connection_mut()
    }
}

impl Drop for PooledConnection {
    fn drop(&mut self) {
        if self.released {
            return;
        }
        // プールが閉じている場合は、貸出数の解放前にソケットを閉じる。
        // close_with_timeout が貸出数の 0 を観測した時点で、返却された接続の
        // 物理クローズも完了していることを保証するため。
        if self.inner.closed.load(Ordering::Acquire) {
            if let Some(conn) = self.conn.take() {
                // 停止処理中でも、利用者から返却された接続は通常の返却と同じ
                // フック契約を守る。フックを飛ばすと、接続の後始末や監査を
                // 前提にした利用者が停止時だけ通知を受け取れなくなる。
                discard_managed_connection(&self.inner, conn, self.delivered);
            }
            self.release(PoolRequest::Discard {
                reason: self.discard_on_drop.unwrap_or(DiscardReason::Shutdown),
            });
            return;
        }
        // 前の利用者が受け取った結果と NOTICE を、どの返却経路でも次の利用者に渡さない。
        // 後始末の問い合わせが残す分は、後始末の完了時にもう一度捨てる。
        if let Some(conn) = self.conn.as_mut() {
            conn.conn.discard_received_data();
        }
        if self.try_fast_release() {
            return;
        }
        let request = match self.conn.take() {
            Some(conn) => PoolRequest::Release {
                conn,
                discard: self.discard_on_drop,
                delivered: self.delivered,
            },
            None => {
                // 明示的な破棄中にフックが panic した場合にも貸出枠を戻す。
                PoolRequest::Discard {
                    reason: self
                        .discard_on_drop
                        .expect("Missing pooled connection discard reason"),
                }
            }
        };
        self.release(request);
    }
}

/// 設定を検証する。
fn validate_config(config: &PoolConfig) -> Result<()> {
    if config.max_size == 0 {
        return Err(Error::interface("max_size must be greater than 0"));
    }
    if config.min_idle > config.max_size {
        return Err(Error::interface("min_idle must not exceed max_size"));
    }
    if config.min_size > config.max_size {
        return Err(Error::interface("min_size must not exceed max_size"));
    }
    if config.health_check_interval.is_zero() {
        return Err(Error::interface(
            "health_check_interval must be greater than 0",
        ));
    }
    // 寿命が 0 の接続は確立した時点で寿命切れになり、1 本も貸し出せない。
    if config.max_lifetime.is_zero() {
        return Err(Error::interface("max_lifetime must be greater than 0"));
    }
    Ok(())
}

/// 接続の寿命をジッター込みで計算する。
fn connection_lifetime(config: &PoolConfig, index: u64) -> Duration {
    if config.max_lifetime_jitter.is_zero() {
        return config.max_lifetime;
    }

    let mut hasher = std::collections::hash_map::RandomState::new().build_hasher();
    hasher.write_u64(index);
    let span = config
        .max_lifetime_jitter
        .as_nanos()
        .saturating_add(1)
        .min(u128::from(u64::MAX)) as u64;
    let jitter = hasher.finish() % span;
    // 利用者が極端に大きい `max_lifetime` とジッターを指定しても、
    // `Duration` の加算で panic しない。上限に張り付いた接続は
    // 実質的に寿命切れにならず、通常の停止・リセット経路で破棄される。
    config
        .max_lifetime
        .checked_add(Duration::from_nanos(jitter))
        .unwrap_or(Duration::MAX)
}

/// マネージャタスクの本体。
///
/// 接続のライフサイクルを管理する。アイドル接続は共有キューに置き、
/// 高速経路と受け渡す。接続の確立やロールバックは `JoinSet` のタスクに
/// 任せ、ここでは待たない。
struct PoolManager {
    options: ConnectOptions,
    config: PoolConfig,
    inner: Weak<PoolInner>,
    /// アイドル接続と貸出数。高速経路と共有する。
    shared: Arc<PoolShared>,
    /// 確立中の接続数。
    creating: usize,
    /// アイドル補充のために確立中の接続数。
    replenishing: usize,
    /// 補充に失敗した場合は次のヘルスチェックまで再試行しない。
    replenishment_paused: bool,
    /// 後始末中の接続数。
    cleaning: usize,
    /// 破棄中の接続数。
    closing: usize,
    /// 確立した接続の延べ数。
    created_total: u64,
    /// 破棄した接続の延べ数。
    closed_total: u64,
    discarded: PoolDiscardStat,
    /// 次に作る接続のジッター計算に使う番号。
    lifetime_counter: u64,
    /// 接続の世代。リセットするたびに増える。
    generation: u64,
    request_rx: mpsc::UnboundedReceiver<PoolRequest>,
    /// 接続確立タスク (取得要求付き)。
    connectors: JoinSet<Result<ManagedConnection>>,
    /// 取得要求と接続確立タスクの対応。
    ///
    /// 待機者をタスクの外に置くことで、接続確立タスクが panic して
    /// `JoinError` になった場合も、待機者へエラーを返せる。タスク内だけに
    /// 待機者を持つと、タスクの panic とともに待機者が失われ、取得側は
    /// マネージャが消えたと誤認する。
    connector_waiters: HashMap<Id, Waiter>,
    /// 接続確立タスク (アイドル補充用)。
    replenishers: JoinSet<Result<ManagedConnection>>,
    /// トランザクション後始末タスク。
    /// 後始末の結果。失敗した場合は理由と、マネージャが閉じる接続を返す。
    cleanups: JoinSet<std::result::Result<ManagedConnection, (DiscardReason, ManagedConnection)>>,
    /// 接続破棄タスク。
    closers: JoinSet<()>,
}

impl PoolManager {
    async fn run(mut self) {
        let mut interval = tokio::time::interval(self.config.health_check_interval);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        loop {
            tokio::select! {
                request = self.request_rx.recv() => {
                    match request {
                        Some(PoolRequest::Acquire { waiter }) => {
                            self.handle_acquire(waiter);
                            // 要求が待機者キューへ入るか、貸出または確立へ進んだ後に、
                            // 未処理の取得要求としての計上を外す。
                            self.shared.lock_idle().finish_pending_acquire();
                            self.maybe_replenish();
                        }
                        Some(PoolRequest::TryAcquire { reply }) => {
                            self.handle_try_acquire(reply);
                        }
                        Some(PoolRequest::Release {
                            conn,
                            discard,
                            delivered,
                        }) => {
                            self.handle_release(conn, discard, delivered);
                        }
                        Some(PoolRequest::DiscardIdle { conn, reason }) => {
                            self.shared.release_active();
                            self.discard_connection(conn, reason);
                            self.try_serve_waiters();
                            self.maybe_replenish();
                        }
                        Some(PoolRequest::Wake) => {
                            self.maybe_replenish();
                        }
                        Some(PoolRequest::Discard { reason }) => {
                            self.shared.release_active();
                            self.record_closed(reason);
                            self.try_serve_waiters();
                            self.maybe_replenish();
                        }
                        Some(PoolRequest::Stat { reply }) => {
                            self.prune_canceled_waiters();
                            let _ = reply.send(self.snapshot());
                        }
                        Some(PoolRequest::Reset { ack }) => {
                            self.reset();
                            let _ = ack.send(());
                        }
                        Some(PoolRequest::Close { ack }) => {
                            self.shutdown().await;
                            let _ = ack.send(());
                            break;
                        }
                        None => {
                            self.shutdown().await;
                            break;
                        }
                    }
                }
                Some(result) = self.connectors.join_next_with_id() => {
                    self.handle_connector_result(result);
                }
                Some(result) = self.replenishers.join_next() => {
                    self.handle_replenisher_result(result);
                }
                Some(result) = self.cleanups.join_next() => {
                    self.handle_cleanup_result(result);
                }
                Some(result) = self.closers.join_next() => {
                    self.handle_closer_result(result);
                }
                _ = interval.tick() => {
                    self.prune_canceled_waiters();
                    self.replenishment_paused = false;
                    self.evict_idle();
                    self.try_serve_waiters();
                    self.maybe_replenish();
                }
            }
        }

        tracing::info!("Connection pool closed");
    }

    /// 現在の接続数 (貸出中・アイドル・確立中・後始末中・破棄中) を返す。
    fn total(&self) -> usize {
        let idle = self.shared.lock_idle();
        self.total_locked(&idle)
    }

    fn total_locked(&self, idle: &IdleState) -> usize {
        idle.connections.len()
            + self.shared.active.load(Ordering::Acquire)
            + self.creating
            + self.cleaning
            + self.closing
    }

    /// 現在の状態を取得する。
    fn snapshot(&self) -> PoolStat {
        let (
            acquired_total,
            acquire_timeout_total,
            acquire_duration_total_nanos,
            capacity_wait_total,
            capacity_wait_duration_total_nanos,
        ) = match self.inner.upgrade() {
            Some(inner) => (
                inner.acquired_total.load(Ordering::Relaxed),
                inner.acquire_timeout_total.load(Ordering::Relaxed),
                inner.acquire_duration_total_nanos.load(Ordering::Relaxed),
                inner.capacity_wait_total.load(Ordering::Relaxed),
                inner
                    .capacity_wait_duration_total_nanos
                    .load(Ordering::Relaxed),
            ),
            None => (0, 0, 0, 0, 0),
        };
        let idle = self.shared.lock_idle();
        PoolStat {
            max_size: self.config.max_size,
            total: self.total_locked(&idle),
            active: self.shared.active.load(Ordering::Acquire),
            idle: idle.connections.len(),
            creating: self.creating,
            cleaning: self.cleaning,
            closing: self.closing,
            waiting: idle.waiters.len(),
            acquired_total,
            acquire_timeout_total,
            acquire_duration_total: Duration::from_nanos(acquire_duration_total_nanos),
            capacity_wait_total,
            capacity_wait_duration_total: Duration::from_nanos(capacity_wait_duration_total_nanos),
            created_total: self.created_total,
            closed_total: self.closed_total,
            discarded: self.discarded,
        }
    }

    /// 空きがあれば新規接続を作らずに渡す。
    fn handle_try_acquire(&mut self, reply: oneshot::Sender<Option<PooledConnection>>) {
        let waiting = self.prune_canceled_waiters();
        // 待機中の要求がある場合は、順番を守るため割り込まない。
        if waiting > 0 || reply.is_closed() {
            let _ = reply.send(None);
            return;
        }

        let lease = self.take_idle_lease().map(|(lease, _)| lease);
        let took_idle = lease.is_some();
        let _ = reply.send(lease);
        if took_idle {
            self.maybe_replenish();
        }
    }

    /// 接続を返却する。
    ///
    /// `on_release` は利用者へ渡した接続の返却でだけ呼ぶ。生存確認や貸出前の検査で
    /// 使えなかった接続は利用者へ渡っていないため、返却の通知を出さない。
    fn handle_release(
        &mut self,
        conn: ManagedConnection,
        discard: Option<DiscardReason>,
        delivered: bool,
    ) {
        self.shared.release_active();

        if delivered && let Some(hook) = &self.config.on_release {
            hook(&conn.conn);
        }

        // 返却の判定に使う時刻を、この同期区間で 1 回だけ取る。
        let now = Instant::now();
        match discard.map_or_else(|| conn.check(self.generation, now), Err) {
            Ok(()) if self.needs_release_cleanup() => {
                // 非同期フックやセッションの初期化が必要な場合は、
                // マネージャを塞がないよう別タスクで実行する。
                self.spawn_cleanup(conn, false);
            }
            // 直前に同じ `now` で `conn.check` を通しているため、再検査しない。
            Ok(()) => self.offer_checked(conn, now),
            Err(DiscardReason::TransactionNotIdle) if discard.is_none() => {
                // プロトコルが同期済みで、開いたトランザクションがあるときだけ
                // マネージャとは別のタスクでロールバックする。
                self.spawn_cleanup(conn, true);
            }
            Err(reason) => self.discard_connection(conn, reason),
        }

        self.try_serve_waiters();
        self.maybe_replenish();
    }

    /// 返却時に非同期の後始末が必要かどうか。
    fn needs_release_cleanup(&self) -> bool {
        self.config.after_release.is_some()
            || !matches!(self.config.recycling, RecyclingMethod::Fast)
    }

    /// 接続を待機中の要求に渡すか、アイドルに追加する。
    ///
    /// `now` は呼び出し元が同じ同期区間で取得した時刻を使う。再検査と
    /// アイドル時刻の記録で別々の時刻を使わないためである。
    fn offer(&mut self, conn: ManagedConnection, now: Instant) {
        // 後始末から戻った接続は、再検査してからアイドルキューへ入れる。
        if let Err(reason) = conn.check(self.generation, now) {
            self.discard_connection(conn, reason);
            return;
        }
        self.offer_checked(conn, now);
    }

    /// 共通の生存条件を検査済みの接続を、待機者へ渡すかアイドルへ追加する。
    ///
    /// 呼び出し側は、同じ `generation` と `now` で [`ManagedConnection::check`]
    /// を通過済みでなければならない。同じ同期区間で同じ検査を繰り返さないため、
    /// この事前条件を型ではなくコメントで表している。
    fn offer_checked(&mut self, mut conn: ManagedConnection, now: Instant) {
        if let Some(waiter) = self.pop_waiter() {
            if let Some((lease, available_at)) = self.make_lease(conn, now, LeaseOrigin::Returned) {
                self.finish_wait(&waiter, available_at);
                // 受信側が既に破棄されている場合、接続は Drop 経由で返却される。
                let _ = waiter.reply.send(Ok(lease));
                self.shared.lock_idle().finish_dispatch();
            } else {
                self.shared.lock_idle().push_waiter_front(waiter);
            }
        } else {
            let mut idle = self.shared.lock_idle();
            // 時刻と追加を同じロック区間で行い、末尾が最も新しい順序を保つ。
            conn.idle_since = Some(now);
            idle.push_idle(conn);
        }
    }

    /// 検査を通過した接続だけを貸し出す。
    ///
    /// `now` は呼び出し元が同じ同期区間で取得した時刻を使う。貸出の検査と
    /// 枠待ちの終了時刻を同じ時刻で記録するためである。
    ///
    /// `max_idle_time` はアイドルキューにいた時間だけを対象にする。返却直後の
    /// 接続は、以前にアイドルへ入った時刻が `idle_since` に残っていても、
    /// 貸出中に経過した時間をアイドル時間として扱わない。返却直後の接続は
    /// ここで `idle_since` を消し、次に実際にアイドルへ入るまで期限判定に
    /// 使わない。
    fn make_lease(
        &mut self,
        mut conn: ManagedConnection,
        now: Instant,
        origin: LeaseOrigin,
    ) -> Option<(PooledConnection, Instant)> {
        let inner = self.inner.upgrade()?;
        if inner.closed.load(Ordering::Acquire) {
            self.discard_connection(conn, DiscardReason::Shutdown);
            return None;
        }
        match origin {
            // アイドルキューから取り出した接続だけ、アイドル期限を検査する。
            LeaseOrigin::Idle => {
                if let Err(reason) =
                    conn.check_idle(self.generation, self.config.max_idle_time, now)
                {
                    self.discard_connection(conn, reason);
                    return None;
                }
            }
            // 返却直後と新規確立の接続は、共通の生存条件だけを検査する。
            // 返却直後の接続に古い `idle_since` が残っていても破棄しない。
            // 呼び出し元が同じ `generation` と `now` で `check` を通過済みで
            // あるため、ここでは再検査しない。debug ビルドでは契約違反を検出する。
            LeaseOrigin::Returned | LeaseOrigin::New => {
                debug_assert!(
                    conn.check(self.generation, now).is_ok(),
                    "returned or new connection must be checked before make_lease"
                );
                // 貸出中の接続を、次の返却までアイドル期限の判定対象にしない。
                conn.idle_since = None;
            }
        }
        if let Err(reason) = inner.lease_acquired(self.generation) {
            self.discard_connection(conn, reason);
            return None;
        }
        self.shared.active.fetch_add(1, Ordering::AcqRel);
        Some((
            PooledConnection {
                conn: Some(conn),
                inner,
                released: false,
                delivered: false,
                discard_on_drop: None,
            },
            now,
        ))
    }

    /// 枠待ちを終了させ、実際の待ち時間を合計に加える。
    fn finish_wait(&self, waiter: &Waiter, end: Instant) {
        if let Some(inner) = self.inner.upgrade() {
            record_capacity_wait(waiter, end, &inner);
        }
    }

    /// キャンセル済みの要求を除き、待ち時間を確定させる。
    fn prune_canceled_waiters(&mut self) -> usize {
        let inner = self.inner.upgrade();
        self.shared
            .lock_idle()
            .prune_canceled_waiters(inner.as_deref())
    }

    /// 待機中の要求を取り出す。既に破棄された要求は読み飛ばす。
    fn pop_waiter(&mut self) -> Option<Waiter> {
        let inner = self.inner.upgrade();
        self.shared.lock_idle().pop_waiter(inner.as_deref())
    }

    /// 新しい取得要求を処理し、枯渇時だけ枠待ちを開始する。
    fn handle_acquire(&mut self, waiter: Waiter) {
        // 先客を待たせないよう、新しい要求より先に既存の待機者を処理する。
        // 待機者をキューへ入れた直後の再確認は `enqueue_waiter` が同じロック区間で
        // 行うため、ここで `try_serve_waiters` を再度呼ぶことはしない。
        self.try_serve_waiters();
        if waiter.reply.is_closed() {
            return;
        }
        if let Err(waiter) = self.try_dispatch(waiter) {
            self.enqueue_waiter(waiter);
        }
    }

    /// 新しい待機者をキューへ入れる。
    ///
    /// 待機者の追加とアイドル接続の確認を 1 回のロック取得で行う。アイドル接続が
    /// あれば先頭の待機者を取り出してディスパッチし、ロックを解放してから処理する。
    /// 待機キューへ入れた直後に待機者を処理し直す往復を、この同一区間の確認で置き換える。
    fn enqueue_waiter(&mut self, waiter: Waiter) {
        let now = Instant::now();
        let inner = self.inner.upgrade();
        if let Some(inner) = &inner {
            // 同じ取得試行が待機をやり直すことがあるため、開始ごとに確定状態を戻す。
            waiter
                .capacity_wait
                .recorded
                .store(false, Ordering::Release);
            waiter
                .capacity_wait
                .queued_at_nanos
                .store(inner.elapsed_nanos(now), Ordering::Release);
            inner.capacity_wait_total.fetch_add(1, Ordering::Relaxed);
        }
        let popped = {
            let mut idle = self.shared.lock_idle();
            idle.enqueue_waiter(waiter, inner.as_deref())
        };
        if let Some(waiter) = popped {
            // ディスパッチを確定した場合も再キューイングした場合も、
            // 取り出し時に加算した `dispatching` をここで戻す。
            if let Err(waiter) = self.try_dispatch(waiter) {
                self.shared.lock_idle().push_waiter_front(waiter);
            } else {
                self.shared.lock_idle().finish_dispatch();
            }
        }
    }

    /// 待機中の要求を処理する。
    fn try_serve_waiters(&mut self) {
        while let Some(waiter) = self.pop_waiter() {
            if let Err(waiter) = self.try_dispatch(waiter) {
                self.shared.lock_idle().push_waiter_front(waiter);
                break;
            }
            self.shared.lock_idle().finish_dispatch();
        }
    }

    /// 接続を貸し出すか、接続の確立に必要な枠を確保する。
    fn try_dispatch(&mut self, waiter: Waiter) -> std::result::Result<(), Waiter> {
        if let Some((lease, available_at)) = self.take_idle_lease() {
            self.finish_wait(&waiter, available_at);
            let _ = waiter.reply.send(Ok(lease));
        } else if self.total() < self.config.max_size {
            self.finish_wait(&waiter, Instant::now());
            self.spawn_connector(waiter);
        } else {
            return Err(waiter);
        }
        Ok(())
    }

    /// 再利用可能なアイドル接続を取り出す。
    fn take_idle_lease(&mut self) -> Option<(PooledConnection, Instant)> {
        loop {
            let conn = {
                let mut idle = self.shared.lock_idle();
                // LIFO: 直近まで使われていた末尾の接続を優先して再利用する。
                idle.pop_idle()
            };
            let conn = conn?;
            // 検査に使う時刻は、取り出した接続ごとに 1 回だけ取る。
            let now = Instant::now();
            if let Some(lease) = self.make_lease(conn, now, LeaseOrigin::Idle) {
                return Some(lease);
            }
        }
    }

    /// アイドル接続の点検を行う。
    fn evict_idle(&mut self) {
        // 点検はこの同期区間で完結するため、時刻は 1 回だけ取る。
        let now = Instant::now();
        let generation = self.generation;
        let max_idle_time = self.config.max_idle_time;
        let removed = {
            let mut idle = self.shared.lock_idle();
            // ロックを保持したまま選別し、破棄対象だけを外へ出す。健全な接続は
            // その場に残るため、点検中にアイドルキューが空になることはない。
            idle.take_unhealthy_idle(|conn| conn.check_idle(generation, max_idle_time, now))
        };
        // 破棄は `&mut self` を使うため、ロックを解放してから行う。
        for (conn, reason) in removed {
            self.discard_connection(conn, reason);
        }
    }

    /// アイドル接続と接続数の下限を維持する。
    fn maybe_replenish(&mut self) {
        if self.replenishment_paused {
            return;
        }
        // 補充の要否は 1 回のロック取得で判定する。`spawn_replenisher` は
        // `creating` と `replenishing` を同期的に増やすため、ロックを解放しても
        // 何回起動すればよいかはこの時点で確定できる。
        let spawn_count = {
            let idle = self.shared.lock_idle();
            let idle_len = idle.connections.len();
            let total = self.total_locked(&idle);
            let idle_needed = self
                .config
                .min_idle
                .saturating_sub(idle_len + self.replenishing);
            let total_needed = self.config.min_size.saturating_sub(total);
            // total は補充を 1 回起動するたびに 1 増える。両方の下限を満たす
            // 最小の起動回数を、最大接続数の空きで上限を付けて求める。
            idle_needed
                .max(total_needed)
                .min(self.config.max_size.saturating_sub(total))
        };
        for _ in 0..spawn_count {
            self.spawn_replenisher();
        }
    }

    /// 次の接続に適用する寿命を返す。
    fn next_lifetime(&mut self) -> Duration {
        let lifetime = connection_lifetime(&self.config, self.lifetime_counter);
        self.lifetime_counter += 1;
        lifetime
    }

    /// 取得要求に紐づく接続確立タスクを起動する。
    fn spawn_connector(&mut self, waiter: Waiter) {
        self.spawn_connection(Some(waiter));
    }

    /// アイドル補充用の接続確立タスクを起動する。
    fn spawn_replenisher(&mut self) {
        self.spawn_connection(None);
    }

    fn spawn_connection(&mut self, waiter: Option<Waiter>) {
        self.creating += 1;
        let connection = establish_connection(
            self.options.clone(),
            self.config.connector.clone(),
            self.config.before_connect.clone(),
            self.config.after_connect.clone(),
            self.config.before_close.clone(),
            self.next_lifetime(),
            self.generation,
        );
        match waiter {
            Some(waiter) => {
                // タスク ID と待機者を対応付けてからイベントループへ戻る。
                // 接続確立タスクが直ちに panic しても、対応表から待機者を
                // 取り出してエラーを返せるようにするためである。
                let task = self.connectors.spawn(connection);
                self.connector_waiters.insert(task.id(), waiter);
            }
            None => {
                self.replenishing += 1;
                self.replenishers.spawn(connection);
            }
        }
    }

    /// 返却された接続の後始末を行うタスクを起動する。
    ///
    /// `rollback` が `true` の場合はトランザクションをロールバックしてから、
    /// セッションの初期化と返却フックを実行する。
    /// マネージャを塞がないよう、すべての待ち合わせをこのタスクで行う。
    fn spawn_cleanup(&mut self, conn: ManagedConnection, rollback: bool) {
        self.cleaning += 1;
        let recycling = self.config.recycling.clone();
        let after_release = self.config.after_release.clone();
        let before_close = self.config.before_close.clone();
        // タスクが一度も poll されずに中断されても、接続をフックなしで drop しない。
        // ガードは async ブロックの外で作る。中で作ると、タスクを中断したときに
        // async ブロックごと破棄されてガードが存在しなくなる。
        let mut guard = CleanupConnectionGuard::new(conn, before_close);
        self.cleanups.spawn(async move {
            let outcome = async {
                let conn = guard.connection_mut();
                if rollback {
                    // 利用者が破棄した `Transaction` の記録があれば、`ensure_idle` がその
                    // ROLLBACK を送る。記録がないままトランザクションの中にある場合 (利用者が
                    // BEGIN を直接送った場合など) だけ、ここで ROLLBACK を送る。続けて
                    // ROLLBACK を送ると、2 回目はトランザクションがないという警告を返すだけの
                    // 往復になる。
                    let rollback = async {
                        conn.conn.ensure_idle().await?;
                        if conn.conn.transaction_status() != transaction_status::IDLE {
                            conn.conn.query("ROLLBACK", false).await?;
                        }
                        Ok::<(), Error>(())
                    };
                    match tokio::time::timeout(CLEANUP_TIMEOUT, rollback).await {
                        Ok(Ok(_)) => {}
                        Ok(Err(error)) => {
                            tracing::debug!(error = %error, "Failed to roll back a pooled connection");
                            return Err(DiscardReason::RollbackFailed);
                        }
                        Err(_) => {
                            tracing::debug!("Timed out rolling back a pooled connection");
                            return Err(DiscardReason::RollbackFailed);
                        }
                    }
                }
                // ロールバック後もトランザクションが残っていれば再利用しない。
                if conn.conn.transaction_status() != transaction_status::IDLE {
                    return Err(DiscardReason::RollbackFailed);
                }
                if let Err(error) = reset_connection_session(&mut conn.conn, &recycling).await {
                    tracing::debug!(error = %error, "Failed to reset a pooled connection");
                    return Err(DiscardReason::RecycleFailed);
                }
                if let Some(hook) = after_release {
                    match tokio::time::timeout(CLEANUP_TIMEOUT, hook(&mut conn.conn)).await {
                        Ok(Ok(())) => {}
                        Ok(Err(error)) => {
                            tracing::debug!(
                                error = %error,
                                "after_release hook rejected a pooled connection"
                            );
                            return Err(DiscardReason::RejectedByHook);
                        }
                        Err(_) => {
                            tracing::debug!("Timed out running the after_release hook");
                            return Err(DiscardReason::RejectedByHook);
                        }
                    }
                }
                // ロールバック、セッションの初期化、フックが残した結果と NOTICE を捨てる。
                conn.conn.discard_received_data();
                Ok(())
            }
            .await;
            // 失敗した接続はこのタスクで閉じずにマネージャへ返す。期限切れで要求の途中に
            // ある接続をここで閉じるとキャンセル要求が送られず、サーバーの処理が続いたまま
            // 枠が空いて、`max_size` を超えるバックエンドが残る。マネージャは破棄の経路で
            // キャンセル要求を送ってから閉じる。
            match outcome {
                Ok(()) => Ok(guard.take()),
                Err(reason) => Err((reason, guard.take())),
            }
        });
    }

    /// 停止時に接続確立タスクを中断し、完了済みの結果も取りこぼさず破棄する。
    ///
    /// `JoinSet::shutdown` は `join_next` の結果を捨てるため、完了済みの
    /// 接続が `before_close` なしで drop される。ここでは `abort_all` の後に
    /// すべての結果を取り出し、接続は通常の破棄経路へ流す。
    async fn drain_connectors_for_shutdown(&mut self) {
        self.connectors.abort_all();
        while let Some(result) = self.connectors.join_next_with_id().await {
            self.creating = self.creating.saturating_sub(1);
            match result {
                Ok((task_id, outcome)) => {
                    let waiter = self.connector_waiters.remove(&task_id);
                    if let Some(waiter) = waiter {
                        self.finish_wait(&waiter, Instant::now());
                        let _ = waiter
                            .reply
                            .send(Err(Error::interface("Connection pool is closed")));
                    }
                    match outcome {
                        Ok(conn) => {
                            self.created_total += 1;
                            self.discard_connection(conn, DiscardReason::Shutdown);
                        }
                        Err(error) => {
                            tracing::debug!(
                                error = %error,
                                "Connection establishment was aborted during shutdown"
                            );
                        }
                    }
                }
                Err(join_error) => {
                    // 直前の abort_all による中断は停止の一部であり、失敗ではない。
                    // panic で終わったタスクだけを失敗として報告する。
                    let aborted = join_error.is_cancelled();
                    if let Some(waiter) = self.connector_waiters.remove(&join_error.id()) {
                        self.finish_wait(&waiter, Instant::now());
                        let error = if aborted {
                            Error::interface("Connection pool is closed")
                        } else {
                            Error::internal("Connection establishment task failed")
                        };
                        let _ = waiter.reply.send(Err(error));
                    }
                    if aborted {
                        tracing::debug!("Connection establishment was aborted during shutdown");
                    } else {
                        tracing::error!(
                            error = %join_error,
                            "Connection establishment task failed"
                        );
                    }
                }
            }
        }
        // 対応表に残った待機者があれば、停止エラーを返して取りこぼさない。
        let remaining: Vec<Waiter> = self
            .connector_waiters
            .drain()
            .map(|(_, waiter)| waiter)
            .collect();
        for waiter in remaining {
            self.finish_wait(&waiter, Instant::now());
            let _ = waiter
                .reply
                .send(Err(Error::interface("Connection pool is closed")));
        }
    }

    /// 停止時にアイドル補充タスクを中断し、完了済みの結果も破棄する。
    async fn drain_replenishers_for_shutdown(&mut self) {
        self.replenishers.abort_all();
        while let Some(result) = self.replenishers.join_next().await {
            self.creating = self.creating.saturating_sub(1);
            self.replenishing = self.replenishing.saturating_sub(1);
            match result {
                Ok(Ok(conn)) => {
                    self.created_total += 1;
                    self.discard_connection(conn, DiscardReason::Shutdown);
                }
                Ok(Err(error)) => {
                    tracing::debug!(
                        error = %error,
                        "Idle connection replenishment was aborted during shutdown"
                    );
                }
                Err(join_error) if join_error.is_cancelled() => {
                    // 直前の abort_all による中断は停止の一部であり、失敗ではない。
                    tracing::debug!("Idle connection replenishment was aborted during shutdown");
                }
                Err(join_error) => {
                    tracing::error!(
                        error = %join_error,
                        "Connection replenishment task failed during shutdown"
                    );
                }
            }
        }
    }

    /// 停止時に後始末タスクを中断し、完了済みの結果も破棄する。
    async fn drain_cleanups_for_shutdown(&mut self) {
        self.cleanups.abort_all();
        while let Some(result) = self.cleanups.join_next().await {
            self.cleaning = self.cleaning.saturating_sub(1);
            match result {
                Ok(Ok(conn)) => self.discard_connection(conn, DiscardReason::Shutdown),
                Ok(Err((reason, conn))) => self.discard_connection(conn, reason),
                Err(join_error) if join_error.is_cancelled() => {
                    // 直前の abort_all で中断した後始末は、接続ごと破棄されている。
                    // 後始末の失敗ではなく、停止による破棄として計上する。
                    tracing::debug!("Connection cleanup was aborted during shutdown");
                    self.record_closed(DiscardReason::Shutdown);
                }
                Err(join_error) => {
                    // 後始末の panic は、利用者の再利用処理かフックの中で起きる。
                    tracing::error!(error = %join_error, "Connection cleanup task failed");
                    self.record_closed(DiscardReason::RecycleFailed);
                }
            }
        }
    }

    /// 理由を一度だけ計上し、別タスクで接続を閉じる。
    fn discard_connection(&mut self, conn: ManagedConnection, reason: DiscardReason) {
        if !conn.conn.is_open() {
            self.record_closed(reason);
            return;
        }
        self.discarded.record(reason);
        self.closing += 1;
        let before_close = self.config.before_close.clone();
        self.closers
            .spawn(close_connection(conn.conn, before_close));
    }

    /// 既に閉じた接続の破棄を計上する。
    fn record_closed(&mut self, reason: DiscardReason) {
        self.discarded.record(reason);
        self.closed_total += 1;
    }

    /// 接続確立タスクの完了を処理する。
    fn handle_connector_result(
        &mut self,
        result: std::result::Result<(Id, Result<ManagedConnection>), JoinError>,
    ) {
        self.creating = self.creating.saturating_sub(1);

        match result {
            Ok((task_id, Ok(conn))) => {
                let waiter = self.connector_waiters.remove(&task_id);
                self.created_total += 1;
                // 確立タスクの完了を待った後なので、時刻を取り直す。
                let now = Instant::now();
                match conn.check(self.generation, now) {
                    Ok(()) => match waiter {
                        Some(waiter) if !waiter.reply.is_closed() => {
                            let response = self
                                .make_lease(conn, now, LeaseOrigin::New)
                                .map(|(lease, _)| lease)
                                .ok_or_else(|| {
                                    Error::operational(
                                        "New pooled connection became unusable before checkout",
                                    )
                                });
                            let _ = waiter.reply.send(response);
                        }
                        // 直前に同じ `now` で `conn.check` を通している。
                        _ => self.offer_checked(conn, now),
                    },
                    Err(reason) => {
                        self.discard_connection(conn, reason);
                        if let Some(waiter) = waiter {
                            if matches!(reason, DiscardReason::Reset) {
                                self.handle_acquire(waiter);
                            } else {
                                let _ = waiter.reply.send(Err(unusable_connection_error(reason)));
                            }
                        }
                    }
                }
                self.try_serve_waiters();
                self.maybe_replenish();
            }
            Ok((task_id, Err(error))) => {
                let waiter = self.connector_waiters.remove(&task_id);
                if let Some(waiter) = waiter {
                    let _ = waiter.reply.send(Err(error));
                }
                self.try_serve_waiters();
                self.maybe_replenish();
            }
            Err(join_error) => {
                tracing::error!(error = %join_error, "Connection establishment task failed");
                // タスク内に待機者を閉じ込めていないため、panic した場合も
                // 対応表から取り出して明示的なエラーを返せる。
                if let Some(waiter) = self.connector_waiters.remove(&join_error.id()) {
                    let _ = waiter
                        .reply
                        .send(Err(Error::internal("Connection establishment task failed")));
                }
                self.try_serve_waiters();
                self.maybe_replenish();
            }
        }
    }

    /// アイドル補充タスクの完了を処理する。
    fn handle_replenisher_result(
        &mut self,
        result: std::result::Result<Result<ManagedConnection>, JoinError>,
    ) {
        self.creating = self.creating.saturating_sub(1);
        self.replenishing = self.replenishing.saturating_sub(1);

        match result {
            Ok(Ok(conn)) => {
                self.created_total += 1;
                // 補充タスクの完了を待った後なので、時刻を取り直す。
                let now = Instant::now();
                match conn.check(self.generation, now) {
                    // 直前に同じ `now` で `conn.check` を通している。
                    Ok(()) => self.offer_checked(conn, now),
                    Err(reason) => {
                        if !matches!(reason, DiscardReason::Reset) {
                            self.replenishment_paused = true;
                        }
                        self.discard_connection(conn, reason);
                    }
                }
                self.try_serve_waiters();
                self.maybe_replenish();
            }
            Ok(Err(error)) => {
                self.replenishment_paused = true;
                tracing::warn!(error = %error, "Failed to replenish an idle connection");
                self.try_serve_waiters();
            }
            Err(join_error) => {
                self.replenishment_paused = true;
                tracing::error!(error = %join_error, "Connection replenishment task failed");
                self.try_serve_waiters();
            }
        }
    }

    /// トランザクション後始末タスクの完了を処理する。
    fn handle_cleanup_result(
        &mut self,
        result: std::result::Result<
            std::result::Result<ManagedConnection, (DiscardReason, ManagedConnection)>,
            JoinError,
        >,
    ) {
        self.cleaning = self.cleaning.saturating_sub(1);

        match result {
            Ok(Ok(conn)) => {
                // 後始末タスクの完了を待った後なので、時刻を取り直す。
                let now = Instant::now();
                // 検査は offer の中で 1 回だけ行う。
                self.offer(conn, now);
            }
            // 応答待ちのまま失敗した接続には、破棄の経路でキャンセル要求を送る。
            Ok(Err((reason, conn))) => self.discard_connection(conn, reason),
            Err(join_error) => {
                // 後始末の panic は、利用者の再利用処理かフックの中で起きる。
                tracing::error!(error = %join_error, "Connection cleanup task failed");
                self.record_closed(DiscardReason::RecycleFailed);
            }
        }

        self.try_serve_waiters();
        self.maybe_replenish();
    }

    /// 接続破棄タスクの完了を処理する。
    fn handle_closer_result(&mut self, result: std::result::Result<(), JoinError>) {
        self.handle_closer_completion(result);
        self.try_serve_waiters();
        self.maybe_replenish();
    }

    /// 接続破棄タスクの完了を集計する。停止中は待機者の処理と補充を行わない。
    fn handle_closer_completion(&mut self, result: std::result::Result<(), JoinError>) {
        self.closing = self.closing.saturating_sub(1);
        self.closed_total += 1;
        if let Err(join_error) = result {
            tracing::error!(error = %join_error, "Connection close task failed");
        }
    }

    /// 接続をすべて破棄し、プールを開いたままにする。
    fn reset(&mut self) {
        let connections = {
            let mut idle = self.shared.lock_idle();
            self.generation += 1;
            if let Some(inner) = self.inner.upgrade() {
                inner.generation.store(self.generation, Ordering::Release);
            }
            std::mem::take(&mut idle.connections)
        };
        self.replenishment_paused = false;
        for conn in connections {
            self.discard_connection(conn, DiscardReason::Reset);
        }
        self.try_serve_waiters();
        self.maybe_replenish();
        tracing::debug!("Connection pool reset");
    }

    /// プールを停止する。
    async fn shutdown(&mut self) {
        tracing::info!("Connection pool shutting down");
        let waiters = self.shared.lock_idle().take_all_waiters();
        for waiter in waiters {
            self.finish_wait(&waiter, Instant::now());
            let _ = waiter
                .reply
                .send(Err(Error::interface("Connection pool is closed")));
        }

        let connections = {
            let mut idle = self.shared.lock_idle();
            idle.connections.drain(..).collect::<Vec<_>>()
        };
        for conn in connections {
            self.discard_connection(conn, DiscardReason::Shutdown);
        }
        self.drain_closers().await;

        // 進行中の接続確立・後始末を中止する。完了済みの結果も `join_next`
        // で取り出し、接続をフックなしで捨てない。
        self.drain_connectors_for_shutdown().await;
        self.drain_replenishers_for_shutdown().await;
        self.drain_cleanups_for_shutdown().await;

        // 以降の送信を失敗させ、受理済みの要求をすべて取り出す。
        // 閉じずに drain すると、drain の後に送られた要求がキューに残ったまま
        // 捨てられ、active が減らない。
        self.request_rx.close();
        // 停止中にキューへ入った要求は、通常の run ループでは処理されない。
        // ここで取り出さずに request_rx を破棄すると、Release / DiscardIdle が
        // 持つ接続が開いたまま残り、active も減らない。待機者とアイドル接続は
        // 上で処理済みなので、残っているのは停止と競合した返却・破棄である。
        //
        // `try_recv` は、送信側が受理された要求をキューへ積み終える前に空を返すことが
        // ある。tokio は `close` の後に `recv` が `None` を返すまで読むことで、受理済みの
        // 要求を 1 つも落とさないことを保証している。`close` 済みなので、`recv` は
        // 受理済みの要求を返し終えたら `None` を返し、新しい要求を待ち続けない。
        while let Some(request) = self.request_rx.recv().await {
            match request {
                // 返却は通常の返却と同じく、貸出数を戻してから接続を閉じる。
                PoolRequest::Release {
                    conn,
                    discard,
                    delivered,
                } => {
                    self.shared.release_active();
                    if delivered && let Some(hook) = &self.config.on_release {
                        hook(&conn.conn);
                    }
                    self.discard_connection(conn, discard.unwrap_or(DiscardReason::Shutdown));
                }
                // 高速取得の検査に失敗した接続も、貸出数を戻してから閉じる。
                PoolRequest::DiscardIdle { conn, reason } => {
                    self.shared.release_active();
                    self.discard_connection(conn, reason);
                }
                // 利用者の discard は、呼び出し元が貸出数の解放前にソケットを
                // 閉じている。ここで閉じ直すと二重のクローズになるため、
                // 貸出数と破棄の集計だけを戻す。
                PoolRequest::Discard { reason } => {
                    self.shared.release_active();
                    self.record_closed(reason);
                }
                // 取得要求は未処理の計上を外す。そのほかの取得・統計・リセット・
                // 停止は停止中に再処理しない。応答先は要求の破棄で閉じるため、
                // 呼び出し元はエラーを受け取る。
                PoolRequest::Acquire { .. } => {
                    self.shared.lock_idle().finish_pending_acquire();
                }
                PoolRequest::TryAcquire { .. }
                | PoolRequest::Wake
                | PoolRequest::Stat { .. }
                | PoolRequest::Reset { .. }
                | PoolRequest::Close { .. } => {}
            }
        }
        // 取り出した要求の接続も、shutdown から戻る前に物理クローズを終える。
        // close_with_timeout は shutdown の完了後に返るため、この待ち合わせで
        // 停止中に解放された接続のクローズも保証できる。
        self.drain_closers().await;

        // 同時に close を呼んだタスクを待たせないよう、停止処理の完了を
        // 記録してからマネージャの応答を返す。マネージャが Weak を
        // 取得できない場合は、呼び出し側も存在しないため通知は不要である。
        if let Some(inner) = self.inner.upgrade() {
            inner.shutdown_complete.store(true, Ordering::Release);
            inner.shutdown_complete_notify.notify_waiters();
        }
        tracing::info!("Connection pool shut down");
    }

    /// 進行中の物理クローズがすべて終わるまで待つ。
    async fn drain_closers(&mut self) {
        while let Some(result) = self.closers.join_next().await {
            self.handle_closer_completion(result);
        }
    }
}

/// 基準時刻からの経過ナノ秒に 1 を足した値を返す。
///
/// 枠待ちの共有状態は 0 を未設定として扱うため、1 を足す。
/// 経過時間が u64 の上限を超える場合は上限に丸める。
fn elapsed_nanos_since(start: Instant, at: Instant) -> u64 {
    let elapsed = at.saturating_duration_since(start).as_nanos();
    elapsed.min(u128::from(u64::MAX - 1)) as u64 + 1
}

/// 枠待ちを終えた取得試行の待ち時間を、1 回だけ合計へ加算する。
///
/// タイムアウトやキャンセルの時刻は、マネージャがそれを検知した時刻とは異なるため、
/// 取得 Future が記録したキャンセル時刻と完了時刻のうち早い方を使う。
/// 待機者を消費するのはマネージャと Direct Handoff の両方あるため、
/// `recorded` の比較交換で確定できた最初の 1 回だけ加算する。
/// キャンセル時刻がキュー投入より前の場合は、待機していない取得として 0 を加算する。
fn record_capacity_wait(waiter: &Waiter, end: Instant, inner: &PoolInner) {
    let capacity_wait = &waiter.capacity_wait;
    let queued_at = capacity_wait.queued_at_nanos.load(Ordering::Acquire);
    if queued_at == 0 {
        // まだキューへ入っていない待機者は計上しない。確定済みにもしない。
        return;
    }
    if capacity_wait
        .recorded
        .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
        .is_err()
    {
        return;
    }
    let completed_at = inner.elapsed_nanos(end);
    let canceled_at = capacity_wait.canceled_at_nanos.load(Ordering::Acquire);
    let end = if canceled_at == 0 {
        completed_at
    } else {
        completed_at.min(canceled_at)
    };
    let nanos = end.saturating_sub(queued_at);
    inner
        .capacity_wait_duration_total_nanos
        .fetch_add(nanos, Ordering::Relaxed);
}

/// 接続を確立し、確立直後のフックまで実行する。
///
/// フックは接続の確立元タスクで実行する。ここでエラーになった接続は
/// プールに戻さず、初期化に失敗した接続として破棄する。
async fn establish_connection(
    mut options: ConnectOptions,
    connector: Option<Connector>,
    before_connect: Option<BeforeConnectHook>,
    after_connect: Option<ConnectionHook>,
    before_close: Option<BeforeCloseHook>,
    lifetime: Duration,
    generation: u64,
) -> Result<ManagedConnection> {
    if let Some(hook) = before_connect {
        hook(&mut options);
    }
    // 接続の確立と確立直後のフックに上限を設ける。ここが戻らないと
    // `Pool::start` と `creating` の枠が恒久的に塞がる。
    let connect_timeout = options.connect_timeout;
    let conn = match connector {
        Some(connector) => tokio::time::timeout(connect_timeout, connector(options))
            .await
            .map_err(|_| Error::operational("Timed out establishing a pooled connection"))??,
        None => Connection::connect(options).await?,
    };
    // 接続確立後にタスクが中断されても、確立済みの接続に before_close を
    // 通してから閉じる。マネージャへ返すときは take でガードを解除する。
    let close_hook = before_close.clone();
    let mut conn = PendingConnectionGuard::new(conn, before_close);
    let created_at = Instant::now();
    if let Some(hook) = after_connect {
        let error = match tokio::time::timeout(connect_timeout, hook(conn.connection_mut())).await {
            Ok(Ok(())) => None,
            Ok(Err(error)) => {
                tracing::debug!(error = %error, "after_connect hook rejected a new pooled connection");
                Some(error)
            }
            Err(_) => Some(Error::operational(
                "Timed out running the after_connect hook",
            )),
        };
        if let Some(error) = error {
            // 期限切れのフックは要求の途中で止まっていることがある。ガードの Drop で
            // 閉じるとキャンセル要求が送られず、サーバーの処理が続いたまま枠が空くため、
            // 破棄と同じ経路でキャンセル要求を送ってから閉じる。このタスクが終わるまで
            // 確立中の枠は空かない。
            close_connection(Box::new(conn.take()), close_hook).await;
            return Err(error);
        }
    }
    let conn = conn.take();
    Ok(ManagedConnection {
        conn: Box::new(conn),
        created_at,
        lifetime,
        generation,
        idle_since: None,
    })
}

/// 返却された接続のセッション状態を初期化する。
///
/// `Clean` と `Custom` は、サーバー側のプリペアドステートメントを破棄してから
/// クライアント側の文キャッシュを消す。順序を逆にしたり片方だけを行ったりすると、
/// 名前を知る者のいない文がサーバーに残るか、存在しない文をキャッシュが指し続ける。
async fn reset_connection_session(
    conn: &mut Connection,
    recycling: &RecyclingMethod,
) -> Result<()> {
    match recycling {
        RecyclingMethod::Fast => Ok(()),
        RecyclingMethod::Clean => {
            // PostgreSQL 19 文書の SQL コマンドリファレンス DISCARD にあるとおり、DISCARD ALL は
            // トランザクションブロック内では実行できない。呼び出し前に
            // トランザクションをロールバックしておく。
            match tokio::time::timeout(CLEANUP_TIMEOUT, conn.query("DISCARD ALL", false)).await {
                Ok(Ok(_)) => {
                    conn.clear_statement_cache();
                    // DISCARD ALL は LISTEN の登録も解除する。解除までに届いた通知は
                    // 前の利用者宛てなので、次の利用者に渡さない。
                    drop(conn.drain_notifications());
                    Ok(())
                }
                Ok(Err(error)) => Err(error),
                Err(_) => Err(Error::operational("Timed out discarding the session state")),
            }
        }
        RecyclingMethod::Custom(hook) => {
            // フックと文の解放をまとめて 1 つの期限で数える。
            let reset = async {
                hook(conn).await?;
                // フックが文を解放したかどうかは分からない。キャッシュだけを消すと、
                // 貸出中に自動準備した文が接続の寿命までサーバーに積み上がる。
                // PostgreSQL 19 の src/backend/commands/prepare.c の DropAllPreparedStatements は、
                // 準備済みの文がなければ何もせずに戻るため、DEALLOCATE ALL は対象の文が
                // なくても成功する。将来この扱いが変わった場合はここを見直す。
                conn.query("DEALLOCATE ALL", false).await?;
                conn.clear_statement_cache();
                Ok(())
            };
            match tokio::time::timeout(CLEANUP_TIMEOUT, reset).await {
                Ok(result) => result,
                Err(_) => Err(Error::operational("Timed out resetting the session state")),
            }
        }
    }
}

fn unusable_connection_error(reason: DiscardReason) -> Error {
    Error::operational(format!("New pooled connection is not usable ({reason:?})"))
}

/// 返却経路から外れた接続にフックを実行し、物理クローズする。
///
/// `on_release` と `before_close` の順序を 1 箇所に集約する。停止中に
/// 貸出中の接続を drop する経路でも、通常の返却と同じ順序でフックを呼ぶ。
/// `on_release` は利用者へ渡した接続 (`delivered` が真) でだけ呼ぶ。
fn discard_managed_connection(inner: &PoolInner, mut conn: ManagedConnection, delivered: bool) {
    if delivered && let Some(hook) = &inner.config.on_release {
        hook(&conn.conn);
    }
    force_close_with_before_close(&mut conn.conn, inner.config.before_close.as_ref());
}

/// アイドル接続をまとめて閉じる。
async fn close_idle_connections(
    idle: VecDeque<ManagedConnection>,
    before_close: Option<BeforeCloseHook>,
) {
    let mut closers = JoinSet::new();
    for idle_conn in idle {
        closers.spawn(close_connection(idle_conn.conn, before_close.clone()));
    }
    while closers.join_next().await.is_some() {}
}

/// 接続を閉じる。
async fn close_connection(mut conn: Box<Connection>, before_close: Option<BeforeCloseHook>) {
    if let Some(hook) = before_close {
        hook(&mut conn);
    }
    if !conn.is_busy()
        && !matches!(
            conn.transaction_status(),
            transaction_status::IDLE
                | transaction_status::IN_TRANSACTION
                | transaction_status::FAILED
        )
    {
        // 状態を確認できない接続に Terminate を足さず、ソケットをそのまま閉じる。
        conn.force_close();
        return;
    }
    // 応答待ちの接続では、`close` がキャンセル要求を送ってからソケットを閉じる。
    // 送らずに閉じると、サーバー側の処理がロックと接続枠を持ったまま続き、
    // プールの外に `max_size` を超えるバックエンドが残る。
    // 時間切れの場合は、関数を抜けるときに接続を破棄してソケットを閉じる。
    match tokio::time::timeout(CLOSE_TIMEOUT, conn.close()).await {
        Ok(Ok(())) => {}
        Ok(Err(error)) => tracing::debug!(error = %error, "Failed to close a pooled connection"),
        Err(_) => tracing::debug!("Timed out closing a pooled connection"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 待機者のディスパッチ計数を検証するためのマネージャを作る。
    ///
    /// 接続は持たず、接続確立・後始末・破棄のタスクも空のままにする。
    /// 戻り値の `Arc<PoolInner>` は、マネージャが持つ `Weak` を生かしておくために返す。
    fn test_manager(config: PoolConfig) -> (PoolManager, Arc<PoolInner>) {
        let shared = Arc::new(PoolShared {
            idle: Mutex::new(IdleState::new(VecDeque::new())),
            active: AtomicUsize::new(0),
            active_zero: Notify::new(),
        });
        let (request_tx, request_rx) = mpsc::unbounded_channel();
        let inner = Arc::new(PoolInner {
            request_tx,
            shared: Arc::clone(&shared),
            config: config.clone(),
            started_at: Instant::now(),
            closed: AtomicBool::new(false),
            shutdown_complete: AtomicBool::new(false),
            shutdown_complete_notify: Notify::new(),
            generation: AtomicU64::new(0),
            acquired_total: AtomicU64::new(0),
            acquire_timeout_total: AtomicU64::new(0),
            acquire_duration_total_nanos: AtomicU64::new(0),
            capacity_wait_total: AtomicU64::new(0),
            capacity_wait_duration_total_nanos: AtomicU64::new(0),
            lease_count: AtomicUsize::new(0),
            lease_zero: Notify::new(),
        });
        let manager = PoolManager {
            options: ConnectOptions::default(),
            config,
            inner: Arc::downgrade(&inner),
            shared,
            creating: 0,
            replenishing: 0,
            replenishment_paused: false,
            cleaning: 0,
            closing: 0,
            created_total: 0,
            closed_total: 0,
            discarded: PoolDiscardStat::default(),
            lifetime_counter: 0,
            generation: 0,
            request_rx,
            connectors: JoinSet::new(),
            connector_waiters: HashMap::new(),
            replenishers: JoinSet::new(),
            cleanups: JoinSet::new(),
            closers: JoinSet::new(),
        };
        (manager, inner)
    }

    /// 応答先と枠待ちの共有状態を持つ待機者を作る。
    ///
    /// 戻り値の受信側を生かしておけば生きた待機者、drop すればキャンセル済みの
    /// 待機者として扱える。
    fn test_waiter() -> (Waiter, oneshot::Receiver<Result<PooledConnection>>) {
        let (reply, reply_rx) = oneshot::channel();
        (
            Waiter {
                reply,
                capacity_wait: Arc::new(CapacityWait::default()),
            },
            reply_rx,
        )
    }

    /// 確定した枠待ち時間の合計を返す。
    fn capacity_wait_duration(inner: &PoolInner) -> Duration {
        Duration::from_nanos(
            inner
                .capacity_wait_duration_total_nanos
                .load(Ordering::Relaxed),
        )
    }

    /// 高速経路が待機者と処理中の待機者の両方を見て可否を決めることを確認する。
    #[test]
    fn test_fast_path_requires_no_waiting_or_dispatching_waiter() {
        let mut idle = IdleState::new(VecDeque::new());
        assert!(
            idle.can_use_fast_path(),
            "待機者がいないのに高速経路を使えません"
        );

        let (waiter, _reply_rx) = test_waiter();
        idle.push_waiter_back(waiter);
        assert!(
            !idle.can_use_fast_path(),
            "待機中の要求があるのに高速経路を使えました"
        );
        idle.take_all_waiters();

        idle.dispatching = 1;
        assert!(
            !idle.can_use_fast_path(),
            "処理中の待機者がいるのに高速経路を使えました"
        );
        idle.dispatching = 0;
    }

    /// チャネルへ送ったがまだ処理されていない取得要求が、高速取得と
    /// Direct Handoff を止めることを確認する。
    #[test]
    fn test_pending_acquire_blocks_fast_path_and_handoff() {
        let mut idle = IdleState::new(VecDeque::new());
        idle.begin_pending_acquire();
        assert!(
            !idle.can_use_fast_path(),
            "未処理の取得要求があるのに高速取得を行えました"
        );
        assert!(
            !idle.can_handoff(),
            "未処理の取得要求があるのに Direct Handoff を行えました"
        );

        idle.finish_pending_acquire();
        assert!(
            idle.can_use_fast_path(),
            "未処理の取得要求がないのに高速取得を拒否しました"
        );
        assert!(
            idle.can_handoff(),
            "未処理の取得要求がないのに Direct Handoff を拒否しました"
        );
    }

    /// 待機者を取り出してから処理を終えるまで、高速経路が止まり続けることを確認する。
    #[test]
    fn test_dispatching_blocks_fast_path_until_waiter_is_requeued() {
        let config = PoolConfig {
            max_size: 1,
            min_idle: 0,
            ..Default::default()
        };
        let (mut manager, _inner) = test_manager(config);
        // 貸出枠を使い切り、取り出した待機者への貸出が必ず失敗する状態にする。
        manager.shared.active.store(1, Ordering::Release);

        let (waiter, reply_rx) = test_waiter();
        manager.shared.lock_idle().push_waiter_back(waiter);
        {
            let idle = manager.shared.lock_idle();
            assert!(
                !idle.can_use_fast_path(),
                "待機者がいるのに高速経路を使えました"
            );
        }

        let waiter = manager
            .pop_waiter()
            .expect("生きた待機者を取り出せませんでした");
        {
            let idle = manager.shared.lock_idle();
            assert_eq!(idle.dispatching, 1, "処理中の待機者が計上されていません");
            assert!(
                !idle.can_use_fast_path(),
                "処理中の待機者がいるのに高速経路を使えました"
            );
        }

        let waiter = manager
            .try_dispatch(waiter)
            .expect_err("空きがないのに待機者へ接続を渡しました");
        // 再キューイングするまでは計数を戻さないこと。
        assert_eq!(
            manager.shared.lock_idle().dispatching,
            1,
            "処理に失敗した時点でディスパッチの計数が変わりました"
        );

        manager.shared.lock_idle().push_waiter_front(waiter);
        {
            let idle = manager.shared.lock_idle();
            assert_eq!(
                idle.dispatching, 0,
                "再キューイングの後もディスパッチの計数が残っています"
            );
            assert_eq!(idle.waiters.len(), 1, "待機者が待機キューへ戻っていません");
        }

        // キャンセル済みの待機者は読み飛ばし、処理中に数えないこと。
        drop(reply_rx);
        assert!(
            manager.pop_waiter().is_none(),
            "キャンセル済みの待機者を取り出しました"
        );
        let idle = manager.shared.lock_idle();
        assert_eq!(
            idle.dispatching, 0,
            "キャンセル済みの待機者を処理中に数えました"
        );
        assert_eq!(
            idle.waiters.len(),
            0,
            "キャンセル済みの待機者が待機キューに残っています"
        );
    }

    /// 待機者へ接続の確立を割り当てたとき、計数が戻ることを確認する。
    #[tokio::test]
    async fn test_finish_dispatch_releases_fast_path() {
        let config = PoolConfig {
            max_size: 1,
            min_idle: 0,
            ..Default::default()
        };
        let (mut manager, _inner) = test_manager(config);

        // 受信側を生かしたままにして、待機者がキャンセル扱いにならないようにする。
        let (waiter, _reply_rx) = test_waiter();
        manager.shared.lock_idle().push_waiter_back(waiter);
        // 接続も貸出もないため、待機者は新しい接続の確立へ回る。
        manager.try_serve_waiters();
        assert_eq!(manager.creating, 1, "接続確立タスクが起動されていません");
        {
            let idle = manager.shared.lock_idle();
            assert_eq!(
                idle.dispatching, 0,
                "ディスパッチを終えても計数が残っています"
            );
            assert_eq!(idle.waiters.len(), 0, "待機者が待機キューに残っています");
            assert!(
                idle.can_use_fast_path(),
                "ディスパッチを終えても高速経路を使えません"
            );
        }
        // 起動した接続確立タスクを残さない。
        manager.connectors.shutdown().await;
    }

    /// キャンセル時刻と完了時刻のうち早い方を採用し、確定処理を繰り返さないことを確認する。
    #[test]
    fn test_capacity_wait_uses_cancellation_instant() {
        let config = PoolConfig {
            max_size: 1,
            min_idle: 0,
            ..Default::default()
        };
        let (_manager, inner) = test_manager(config);
        let started_at = inner.started_at;
        let (waiter, _reply_rx) = test_waiter();
        // キュー投入は開始直後、キャンセルは開始から 25ms とする。
        waiter
            .capacity_wait
            .queued_at_nanos
            .store(inner.elapsed_nanos(started_at), Ordering::Release);
        let elapsed = Duration::from_millis(25);
        assert!(
            waiter
                .capacity_wait
                .canceled_at_nanos
                .compare_exchange(
                    0,
                    inner.elapsed_nanos(started_at + elapsed),
                    Ordering::AcqRel,
                    Ordering::Acquire,
                )
                .is_ok(),
            "キャンセル時刻を記録できませんでした"
        );
        // マネージャによるキャンセルの検知は開始から 1s 後まで遅れる。
        let detected_at = started_at + Duration::from_secs(1);

        record_capacity_wait(&waiter, detected_at, &inner);
        assert_eq!(
            capacity_wait_duration(&inner),
            elapsed,
            "キャンセルの検出遅れが枠待ち時間に加算されました"
        );
        record_capacity_wait(&waiter, detected_at, &inner);
        assert_eq!(
            capacity_wait_duration(&inner),
            elapsed,
            "同じ枠待ち時間が重複計上されました"
        );
    }

    /// キャンセルされずに完了した場合は、キュー投入から完了までの時間を計上することを確認する。
    #[test]
    fn test_capacity_wait_uses_completion_instant_without_cancellation() {
        let config = PoolConfig {
            max_size: 1,
            min_idle: 0,
            ..Default::default()
        };
        let (_manager, inner) = test_manager(config);
        let started_at = inner.started_at;
        let (waiter, _reply_rx) = test_waiter();
        // キュー投入は開始から 10ms、完了は開始から 60ms とする。
        waiter.capacity_wait.queued_at_nanos.store(
            inner.elapsed_nanos(started_at + Duration::from_millis(10)),
            Ordering::Release,
        );

        record_capacity_wait(&waiter, started_at + Duration::from_millis(60), &inner);
        assert_eq!(
            capacity_wait_duration(&inner),
            Duration::from_millis(50),
            "完了までの枠待ち時間が計上されませんでした"
        );
    }

    /// キュー投入前にキャンセルされた取得を、待機した取得として計上しないことを確認する。
    #[test]
    fn test_capacity_wait_ignores_cancellation_before_queueing() {
        let config = PoolConfig {
            max_size: 1,
            min_idle: 0,
            ..Default::default()
        };
        let (_manager, inner) = test_manager(config);
        let started_at = inner.started_at;
        let (waiter, _reply_rx) = test_waiter();

        // キューへ入る前の確定では、計上も確定もしない。
        record_capacity_wait(&waiter, started_at + Duration::from_millis(5), &inner);
        assert_eq!(
            capacity_wait_duration(&inner),
            Duration::ZERO,
            "待機していない取得の枠待ち時間が計上されました"
        );
        assert!(
            !waiter.capacity_wait.recorded.load(Ordering::Acquire),
            "キューへ入る前の確定で待機が計上済みになりました"
        );

        // キューへ入った後の確定では、待ち時間が計上される。
        waiter.capacity_wait.queued_at_nanos.store(
            inner.elapsed_nanos(started_at + Duration::from_millis(10)),
            Ordering::Release,
        );
        record_capacity_wait(&waiter, started_at + Duration::from_millis(30), &inner);
        assert_eq!(
            capacity_wait_duration(&inner),
            Duration::from_millis(20),
            "キューへ入った後の待ち時間が計上されませんでした"
        );
    }

    /// 取得 Future の破棄が最初のキャンセル時刻だけを記録することを確認する。
    #[test]
    fn test_acquire_cancellation_records_first_instant_only() {
        let config = PoolConfig {
            max_size: 1,
            min_idle: 0,
            ..Default::default()
        };
        let (_manager, inner) = test_manager(config);
        let capacity_wait = Arc::new(CapacityWait::default());
        let first = AcquireCancellation {
            capacity_wait: Some(Arc::clone(&capacity_wait)),
            started_at: inner.started_at,
        };
        drop(first);
        let recorded = capacity_wait.canceled_at_nanos.load(Ordering::Acquire);
        assert_ne!(
            recorded, 0,
            "取得 Future の破棄がキャンセル時刻に記録されませんでした"
        );

        let second = AcquireCancellation {
            capacity_wait: Some(Arc::clone(&capacity_wait)),
            started_at: inner.started_at,
        };
        drop(second);
        assert_eq!(
            capacity_wait.canceled_at_nanos.load(Ordering::Acquire),
            recorded,
            "2 回目の破棄で最初のキャンセル時刻が上書きされました"
        );
    }

    /// Direct Handoff で消費した待機者を、別の経路の確定処理が重複計上しないことを確認する。
    #[test]
    fn test_capacity_wait_direct_handoff_records_once() {
        let config = PoolConfig {
            max_size: 1,
            min_idle: 0,
            ..Default::default()
        };
        let (_manager, inner) = test_manager(config);
        let started_at = inner.started_at;
        let (waiter, _reply_rx) = test_waiter();
        // キュー投入時刻を開始直後として記録する。
        waiter
            .capacity_wait
            .queued_at_nanos
            .store(inner.elapsed_nanos(started_at), Ordering::Release);
        let mut idle = IdleState::new(VecDeque::new());
        idle.push_waiter_back(waiter);

        // Direct Handoff の完了側と同じ順序で待機者を取り出し、待ち時間を確定する。
        let waiter = idle
            .take_handoff_waiter(Some(inner.as_ref()))
            .expect("生きた待機者を取り出せませんでした");
        record_capacity_wait(&waiter, started_at + Duration::from_millis(30), &inner);
        assert_eq!(
            capacity_wait_duration(&inner),
            Duration::from_millis(30),
            "Direct Handoff の枠待ち時間が計上されませんでした"
        );

        // 待機者の掃除など、別の経路から同じ待機者の確定処理が走っても増えない。
        record_capacity_wait(&waiter, started_at + Duration::from_millis(90), &inner);
        assert_eq!(
            capacity_wait_duration(&inner),
            Duration::from_millis(30),
            "同じ待機者の枠待ち時間が重複計上されました"
        );
    }

    /// Direct Handoff がマネージャのディスパッチ中には行われないことを確認する。
    #[test]
    fn test_direct_handoff_requires_no_dispatching_waiter() {
        let config = PoolConfig {
            max_size: 1,
            min_idle: 0,
            ..Default::default()
        };
        let (_manager, inner) = test_manager(config);
        let mut idle = IdleState::new(VecDeque::new());
        let (waiter, _reply_rx) = test_waiter();
        idle.push_waiter_back(waiter);

        // マネージャが先頭の待機者を取り出している間は、2 番目の待機者へ
        // 渡して順序を崩さないよう Direct Handoff を行わない。
        idle.dispatching = 1;
        assert!(
            !idle.can_handoff(),
            "処理中の待機者がいるのに Direct Handoff を許可しました"
        );
        assert!(
            idle.take_handoff_waiter(Some(inner.as_ref())).is_none(),
            "処理中の待機者がいるのに Direct Handoff を行いました"
        );
        assert_eq!(
            idle.waiters.len(),
            1,
            "Direct Handoff の拒否で待機者が失われました"
        );
        assert_eq!(
            idle.dispatching, 1,
            "Direct Handoff の拒否でディスパッチの計数が変わりました"
        );

        // ディスパッチが終われば、先頭の待機者を取り出せる。
        idle.dispatching = 0;
        assert!(
            idle.can_handoff(),
            "処理中の待機者がいないのに Direct Handoff を拒否しました"
        );
        assert!(
            idle.take_handoff_waiter(Some(inner.as_ref())).is_some(),
            "処理中の待機者がいないのに Direct Handoff を行えません"
        );
        assert_eq!(idle.waiters.len(), 0, "待機者を取り出せませんでした");
        assert_eq!(
            idle.dispatching, 0,
            "Direct Handoff でディスパッチの計数が加算されました"
        );
    }

    /// キャンセル済みの待機者を Direct Handoff の対象にしないことを確認する。
    #[test]
    fn test_direct_handoff_skips_canceled_waiter() {
        let config = PoolConfig {
            max_size: 1,
            min_idle: 0,
            ..Default::default()
        };
        let (_manager, inner) = test_manager(config);
        let mut idle = IdleState::new(VecDeque::new());
        let (waiter, reply_rx) = test_waiter();
        let capacity_wait = Arc::clone(&waiter.capacity_wait);
        let started_at = inner.started_at;
        // キュー投入時刻を開始直後として記録する。
        capacity_wait
            .queued_at_nanos
            .store(inner.elapsed_nanos(started_at), Ordering::Release);
        idle.push_waiter_back(waiter);
        drop(reply_rx);
        let elapsed = Duration::from_millis(10);
        capacity_wait
            .canceled_at_nanos
            .store(inner.elapsed_nanos(started_at + elapsed), Ordering::Release);

        assert!(
            idle.take_handoff_waiter(Some(inner.as_ref())).is_none(),
            "キャンセル済みの待機者に接続を渡しました"
        );
        assert_eq!(
            idle.waiters.len(),
            0,
            "キャンセル済みの待機者が待機キューに残っています"
        );
        assert!(
            capacity_wait_duration(&inner) > Duration::ZERO,
            "キャンセル済みの待機者の枠待ち時間が記録されていません"
        );
    }

    /// 補充の要否を 1 回のロック取得で判定し、必要な数だけ起動することを確認する。
    #[tokio::test]
    async fn test_maybe_replenish_starts_required_connections() {
        let config = PoolConfig {
            max_size: 3,
            min_idle: 3,
            min_size: 0,
            ..Default::default()
        };
        let (mut manager, _inner) = test_manager(config);

        manager.maybe_replenish();
        assert_eq!(
            manager.replenishing, 3,
            "min_idle 分の補充が起動されていません"
        );
        assert_eq!(manager.creating, 3, "確立中の接続数が一致しません");

        // 最大接続数に達しているため、これ以上は起動しない。
        manager.maybe_replenish();
        assert_eq!(
            manager.replenishing, 3,
            "最大接続数を超えて補充が起動されました"
        );
        // 起動した接続確立タスクを残さない。
        manager.replenishers.shutdown().await;
    }

    /// 設定の検証が不正な値を拒否することを確認する。
    #[test]
    fn test_validate_config_rejects_invalid_values() {
        let max_size_zero = PoolConfig {
            max_size: 0,
            ..Default::default()
        };
        assert!(
            validate_config(&max_size_zero).is_err(),
            "max_size が 0 の設定が受け入れられました"
        );

        let min_idle_too_large = PoolConfig {
            max_size: 2,
            min_idle: 3,
            ..Default::default()
        };
        assert!(
            validate_config(&min_idle_too_large).is_err(),
            "min_idle が max_size を超える設定が受け入れられました"
        );

        let min_size_too_large = PoolConfig {
            max_size: 2,
            min_size: 3,
            ..Default::default()
        };
        assert!(
            validate_config(&min_size_too_large).is_err(),
            "min_size が max_size を超える設定が受け入れられました"
        );

        let health_check_zero = PoolConfig {
            health_check_interval: Duration::ZERO,
            ..Default::default()
        };
        assert!(
            validate_config(&health_check_zero).is_err(),
            "health_check_interval が 0 の設定が受け入れられました"
        );

        // 寿命が 0 では、確立した接続がすべて寿命切れになり貸し出せない。
        let max_lifetime_zero = PoolConfig {
            max_lifetime: Duration::ZERO,
            ..Default::default()
        };
        assert!(
            validate_config(&max_lifetime_zero).is_err(),
            "max_lifetime が 0 の設定が受け入れられました"
        );
        // 寿命を設けない指定は受け入れる。
        let max_lifetime_unlimited = PoolConfig {
            max_lifetime: Duration::MAX,
            ..Default::default()
        };
        assert!(
            validate_config(&max_lifetime_unlimited).is_ok(),
            "寿命を設けない設定が拒否されました"
        );
    }

    /// 寿命のジッターが設定範囲に収まることを確認する。
    #[test]
    fn test_connection_lifetime_applies_jitter() {
        let config = PoolConfig {
            max_lifetime: Duration::from_secs(10),
            max_lifetime_jitter: Duration::from_secs(2),
            ..Default::default()
        };
        for index in 0..32 {
            let lifetime = connection_lifetime(&config, index);
            assert!(
                lifetime >= config.max_lifetime,
                "寿命が最大生存時間を下回りました"
            );
            assert!(
                lifetime <= config.max_lifetime + config.max_lifetime_jitter,
                "寿命が最大生存時間とジッターの合計を超えました"
            );
        }

        let no_jitter = PoolConfig {
            max_lifetime: Duration::from_secs(10),
            ..Default::default()
        };
        assert_eq!(
            connection_lifetime(&no_jitter, 0),
            Duration::from_secs(10),
            "ジッターなしの寿命が最大生存時間と一致しません"
        );
    }

    /// 寿命とジッターの加算が `Duration` の上限を超えても panic しないことを確認する。
    #[test]
    fn test_connection_lifetime_saturates_at_duration_max() {
        let config = PoolConfig {
            max_lifetime: Duration::MAX - Duration::from_nanos(1),
            max_lifetime_jitter: Duration::from_secs(1),
            ..Default::default()
        };

        for index in 0..64 {
            let lifetime = connection_lifetime(&config, index);
            assert!(
                lifetime >= config.max_lifetime,
                "飽和した寿命が最大生存時間を下回りました"
            );
        }
    }

    /// 接続を作らない設定でも統計の取得と停止ができることを確認する。
    #[tokio::test]
    async fn test_stat_and_close_without_connections() {
        let config = PoolConfig {
            max_size: 4,
            min_idle: 0,
            min_size: 0,
            ..Default::default()
        };
        let pool = Pool::start(ConnectOptions::default(), config)
            .await
            .expect("プールの生成に失敗しました");

        let stat = pool.stat().await.expect("統計の取得に失敗しました");
        assert_eq!(stat.max_size, 4, "最大接続数が一致しません");
        assert_eq!(stat.total, 0, "接続数が一致しません");
        assert_eq!(stat.idle, 0, "アイドル接続数が一致しません");
        assert_eq!(stat.active, 0, "貸出中の接続数が一致しません");
        assert_eq!(stat.waiting, 0, "待機中の要求数が一致しません");
        assert_eq!(stat.acquired_total, 0, "貸出数の合計が一致しません");
        assert_eq!(
            stat.acquire_timeout_total, 0,
            "取得タイムアウト数が一致しません"
        );
        assert_eq!(
            stat.acquire_duration_total,
            Duration::ZERO,
            "取得時間の合計が一致しません"
        );
        assert_eq!(stat.created_total, 0, "確立した接続数が一致しません");
        assert_eq!(stat.closed_total, 0, "破棄した接続数が一致しません");

        pool.close().await.expect("プールの停止に失敗しました");

        // 停止後は新しい接続を取得できないこと。
        let result = pool.acquire().await;
        assert!(result.is_err(), "停止したプールから接続を取得できました");
    }

    /// 停止が冪等であることを確認する。
    #[tokio::test]
    async fn test_close_is_idempotent() {
        let config = PoolConfig {
            max_size: 2,
            min_idle: 0,
            ..Default::default()
        };
        let pool = Pool::start(ConnectOptions::default(), config)
            .await
            .expect("プールの生成に失敗しました");

        pool.close().await.expect("1 回目の停止に失敗しました");
        pool.close()
            .await
            .expect("2 回目の停止でエラーになりました");
    }

    /// 取得の成功を記録すると、貸出数と取得時間の合計が加算されることを確認する。
    #[tokio::test]
    async fn test_record_acquired_updates_stats() {
        let config = PoolConfig {
            max_size: 1,
            min_idle: 0,
            ..Default::default()
        };
        let pool = Pool::start_lazy(ConnectOptions::default(), config)
            .await
            .expect("プールの生成に失敗しました");

        let started = Instant::now()
            .checked_sub(Duration::from_millis(1))
            .expect("開始時刻を過去にずらせませんでした");
        pool.record_acquired(started);

        assert_eq!(
            pool.inner.acquired_total.load(Ordering::Relaxed),
            1,
            "貸出数の合計が記録されていません"
        );
        assert!(
            pool.inner
                .acquire_duration_total_nanos
                .load(Ordering::Relaxed)
                >= 1_000_000,
            "取得時間の合計が記録されていません"
        );
        pool.close().await.expect("プールの停止に失敗しました");
    }

    /// 設定を取得できることを確認する。
    #[tokio::test]
    async fn test_config_is_available() {
        let config = PoolConfig {
            max_size: 3,
            min_idle: 0,
            ..Default::default()
        };
        let pool = Pool::start(ConnectOptions::default(), config)
            .await
            .expect("プールの生成に失敗しました");

        let config = pool.config();
        assert_eq!(config.max_size, 3, "最大接続数が一致しません");
        pool.close().await.expect("プールの停止に失敗しました");
    }

    /// 接続を確立しない遅延起動ができることを確認する。
    #[tokio::test]
    async fn test_start_lazy_without_connections() {
        let config = PoolConfig {
            max_size: 2,
            min_idle: 0,
            ..Default::default()
        };
        let pool = Pool::start_lazy(ConnectOptions::default(), config)
            .await
            .expect("プールの生成に失敗しました");

        let stat = pool.stat().await.expect("統計の取得に失敗しました");
        assert_eq!(stat.total, 0, "接続数が一致しません");
        pool.close().await.expect("プールの停止に失敗しました");
    }

    /// 接続がない場合に try_acquire が None を返すことを確認する。
    #[tokio::test]
    async fn test_try_acquire_without_connections() {
        let config = PoolConfig {
            max_size: 2,
            min_idle: 0,
            ..Default::default()
        };
        let pool = Pool::start(ConnectOptions::default(), config)
            .await
            .expect("プールの生成に失敗しました");

        let lease = pool.try_acquire().await.expect("即時取得に失敗しました");
        assert!(lease.is_none(), "接続がないのに即時取得できました");
        pool.close().await.expect("プールの停止に失敗しました");
    }

    /// 接続がない状態でもリセットできることを確認する。
    #[tokio::test]
    async fn test_reset_without_connections() {
        let config = PoolConfig {
            max_size: 2,
            min_idle: 0,
            ..Default::default()
        };
        let pool = Pool::start(ConnectOptions::default(), config)
            .await
            .expect("プールの生成に失敗しました");

        pool.reset().await.expect("リセットに失敗しました");
        pool.close().await.expect("プールの停止に失敗しました");
    }

    /// 貸出中の接続がない場合、close_with_timeout が待たずに完了することを確認する。
    #[tokio::test]
    async fn test_close_with_timeout_without_leases() {
        let config = PoolConfig {
            max_size: 2,
            min_idle: 0,
            ..Default::default()
        };
        let pool = Pool::start(ConnectOptions::default(), config)
            .await
            .expect("プールの生成に失敗しました");

        pool.close_with_timeout(Duration::from_secs(1))
            .await
            .expect("プールの停止に失敗しました");
    }

    /// 0 から減算されてラップしたカウンタを復旧できることを確認する。
    #[test]
    fn test_recover_counter_underflow_resets_wrapped_value() {
        let counter = AtomicUsize::new(0);
        // 0 から減算したときと同じ状態を作る。
        let previous = counter.fetch_sub(1, Ordering::AcqRel);
        assert_eq!(previous, 0, "減算前の値が 0 ではありません");
        assert_eq!(
            counter.load(Ordering::Acquire),
            usize::MAX,
            "0 からの減算でカウンタがラップしていません"
        );

        assert!(
            recover_counter_underflow(&counter, "test_counter"),
            "ラップしたカウンタを復旧できませんでした"
        );
        assert_eq!(
            counter.load(Ordering::Acquire),
            0,
            "復旧後のカウンタが 0 ではありません"
        );
    }

    /// 復旧の比較交換より前に値が変わった場合、その値を上書きしないことを確認する。
    #[test]
    fn test_recover_counter_underflow_keeps_concurrently_changed_value() {
        let counter = AtomicUsize::new(0);
        // 0 から減算してラップさせた後、並行更新を模して別の値にする。
        let _ = counter.fetch_sub(1, Ordering::AcqRel);
        counter.store(7, Ordering::Release);

        assert!(
            !recover_counter_underflow(&counter, "test_counter"),
            "値が変わっているのに復旧に成功しました"
        );
        assert_eq!(
            counter.load(Ordering::Acquire),
            7,
            "比較交換に失敗したのにカウンタの値を上書きしました"
        );
    }

    /// 停止中にキューへ残った破棄要求でも、貸出数と破棄の集計が戻ることを確認する。
    #[tokio::test]
    async fn test_shutdown_processes_pending_discard_request() {
        let config = PoolConfig {
            max_size: 1,
            min_idle: 0,
            ..Default::default()
        };
        let (mut manager, inner) = test_manager(config);
        // 貸出中の接続 1 本分を計上した状態にする。
        manager.shared.active.store(1, Ordering::Release);
        inner
            .request_tx
            .send(PoolRequest::Discard {
                reason: DiscardReason::Shutdown,
            })
            .expect("停止中の破棄要求を送信できませんでした");

        manager.shutdown().await;

        assert_eq!(
            manager.shared.active.load(Ordering::Acquire),
            0,
            "停止中に届いた破棄要求で貸出中の接続数が戻っていません"
        );
        assert_eq!(
            manager.closed_total, 1,
            "停止中に届いた破棄要求が破棄として計上されていません"
        );
    }

    /// 接続確立タスクが panic しても、待機者へエラーが返ることを確認する。
    ///
    /// 待機者をタスク内だけに持つ実装では、JoinError の時点で待機者が
    /// 失われ、取得側には「マネージャが消えた」という誤ったエラーが返る。
    #[tokio::test]
    async fn test_connector_panic_reports_error_to_waiter() {
        let config = PoolConfig {
            max_size: 1,
            min_idle: 0,
            acquire_timeout: Duration::from_secs(5),
            ..Default::default()
        }
        .with_connector(|_options| async {
            panic!("接続確立タスクの panic を検証します");
        });
        let pool = Pool::start_lazy(ConnectOptions::default(), config)
            .await
            .expect("プールの起動に失敗しました");

        let error = match pool.acquire().await {
            Ok(_) => panic!("接続確立タスクの panic 後も取得が成功しました"),
            Err(error) => error,
        };
        assert_eq!(
            error.message(),
            "Connection establishment task failed",
            "接続確立タスクの panic が待機者へ正しく伝わりませんでした"
        );

        pool.close().await.expect("プールの停止に失敗しました");
    }

    /// 接続確立処理が返したエラーが、そのまま待機者へ届くことを確認する。
    #[tokio::test]
    async fn test_connector_error_reports_to_waiter() {
        let config = PoolConfig {
            max_size: 1,
            min_idle: 0,
            acquire_timeout: Duration::from_secs(5),
            ..Default::default()
        }
        .with_connector(|_options| async {
            Err::<Connection, _>(Error::interface("connector failed in test"))
        });
        let pool = Pool::start_lazy(ConnectOptions::default(), config)
            .await
            .expect("プールの起動に失敗しました");

        let error = match pool.acquire().await {
            Ok(_) => panic!("接続確立処理のエラー後も取得が成功しました"),
            Err(error) => error,
        };
        assert_eq!(
            error.message(),
            "connector failed in test",
            "接続確立処理のエラーが待機者へ伝わりませんでした"
        );

        pool.close().await.expect("プールの停止に失敗しました");
    }

    /// 停止フラグが立った後は、高速経路でも貸出数を増やさないことを確認する。
    #[tokio::test]
    async fn test_lease_acquired_rejects_after_close() {
        let config = PoolConfig {
            max_size: 1,
            min_idle: 0,
            ..Default::default()
        };
        let (_manager, inner) = test_manager(config);
        inner.closed.store(true, Ordering::Release);

        assert!(
            inner.lease_acquired(0).is_err(),
            "停止後の貸出確定が成功しました"
        );
        assert_eq!(
            inner.lease_count.load(Ordering::Acquire),
            0,
            "停止後の貸出確定で貸出数が増えました"
        );
    }

    /// リセットで世代が進んだ後は、古い世代の貸出確定を拒否する。
    #[tokio::test]
    async fn test_lease_acquired_rejects_stale_generation() {
        let config = PoolConfig {
            max_size: 1,
            min_idle: 0,
            ..Default::default()
        };
        let (_manager, inner) = test_manager(config);
        inner.generation.store(1, Ordering::Release);

        assert!(
            matches!(inner.lease_acquired(0), Err(DiscardReason::Reset)),
            "古い世代の貸出確定が拒否されませんでした"
        );
        assert_eq!(
            inner.lease_count.load(Ordering::Acquire),
            0,
            "古い世代の貸出確定で貸出数が増えました"
        );
    }
}
