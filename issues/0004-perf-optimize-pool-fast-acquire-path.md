# プール高速取得経路の時刻取得・重複検査・フォールバックを削減する

- Created: 2026-11-25
- Completed: 2026-11-30
- Branch: develop
- Polished: 2026-11-30

## 目的

アイドル接続が存在する最速の取得・返却パスにおいて、不要な時刻取得、重複する健全性検査、タイマー構造体の生成、および 1 本の検査失敗によるスローパスへのフォールバックを削減する。ベンチマーク基盤がリポジトリにないため性能の数値目標は置かず、時刻取得回数・検査回数と振る舞いのテストで完了を判定する。

## 現状

`postgres/src/pool.rs` の高速取得・返却パス (`Pool::acquire_with_timeout` → `Pool::acquire_with_retry` → `Pool::try_fast_acquire` → `Pool::make_fast_lease` および `PooledConnection::try_fast_release`) では、1 往復の間に次の無駄が発生する。

- 最速経路 (アイドルあり、待機者なし、`idle_since` が `PING_AFTER_IDLE` 未満、`on_acquire` 未設定) で `Instant::now` / `elapsed` が 9 回呼ばれる。内訳は `tokio::time::timeout` の構築 1、`acquire_with_retry` の `started` 1、`ManagedConnection::check_idle` の `created_at.elapsed()` と `idle_since.elapsed()` の 2、直後の `Pool::check_lease` 1、`PING_AFTER_IDLE` 判定 1、`started.elapsed()` 1、`PooledConnection::try_fast_release` の `check` 1 と `idle_since` 設定 1 である。ping 経路では取得後の再検査が増え、`on_acquire` 経路でも増える
- `Pool::make_fast_lease` で `ManagedConnection::check_idle` を通過した直後に、`Pool::acquire_with_retry` が `await` を挟まず `Pool::check_lease` を再実行しており、寿命・状態の検査が重複している
- `Pool::try_fast_acquire` はキューから取り出した 1 本が検査に失敗しただけで `PoolRequest::DiscardIdle` を送って `None` を返すため、他に健全なアイドル接続が残っていても `Pool::request_connection` や `PoolRequest::TryAcquire` のスローパスへフォールバックする
- `acquire_timeout` がいくつであっても毎回 `tokio::time::timeout` を構築している

0003 の LIFO を適用すると、アイドル接続の並びは先頭が最も古く末尾が最も新しい。取り出しは末尾から行うため、末尾が `IdleExpired` なら全件が `IdleExpired` になり、「期限切れの後ろに健全な接続がある」状況は起こらない。検査に失敗した 1 本を捨てて次へ進むループが必要なのは、寿命切れ・クローズ・未同期など、作成時刻やプロトコル状態に起因する失敗である。

## 設計方針

- 0003 の後に実装する。`idle.connections` の取り出しは `IdleState` の単一メソッド (`pop_back`) に従い、ループの各回で `waiting == 0` かつ `dispatching == 0` を同一のロック取得の中で確認する。1 回目だけ確認して複数回取り出すと、1 本目を捨てた後に待機者がキューへ入り、追い越しが起きる
- `ManagedConnection` の `created_at` と `lifetime` はそのまま維持し、`ManagedConnection::check` と `ManagedConnection::check_idle` が呼び出し元から単一の `now: Instant` を受け取る形に変える。寿命は `now.saturating_duration_since(self.created_at) >= self.lifetime` で判定する。`expires_at` の追加は行わない (ジッターの二重管理と加算のオーバーフローを避けるため)
- `now` は同期区間ごとに 1 回取得し、`.await` を挟んだ後の再検査では取り直す。対象は `ManagedConnection::check` の全呼び出し元 (起動時の検査、`Pool::check_lease`、`PooledConnection::try_fast_release`、`PoolManager::handle_release`、`PoolManager::offer`、接続確立・補充・後始末の結果処理) と `ManagedConnection::check_idle` の全呼び出し元 (`Pool::make_fast_lease`、`PoolManager::make_lease`、`PoolManager::evict_idle`) である
- 高速経路で `ManagedConnection::check_idle` を通過した直後の `Pool::check_lease` による再検査を省略する。`Pool::make_fast_lease` は貸し出す直前に `closed` と `generation` を読み直し、旧世代・停止中の接続を貸し出さない。`ping` と `on_acquire` の実行後の再検査は維持する
- `Pool::try_fast_acquire` は、キューから取り出した接続の検査に失敗したら `PoolRequest::DiscardIdle` に回し、次の健全な接続が見つかるまでループする。各回でロックを取り直し、待機者のガードを確認してから取り出す
- `Pool::acquire_with_timeout` の入口で `started` を 1 回取り、`IdleState` のロック下で末尾 (LIFO の最新) の `idle_since` を確認する。待機者なし・`dispatching == 0`・アイドルあり・末尾の `idle_since` が `PING_AFTER_IDLE` 未満・`on_acquire` 未設定なら、`tokio::time::timeout` を構築せずに末尾の 1 本だけを貸出対象として取得を試みる。末尾が検査に失敗した場合は破棄して通常の timeout 経路へ進み、通常経路の `Pool::try_fast_acquire` がループする。同期経路が返す接続は必ず末尾の 1 本であり、`idle_since` が `PING_AFTER_IDLE` 以上の接続を ping せずに返すことはない
- 同期経路で取得した場合も `PoolStat::acquired_total` と `PoolStat::acquire_duration_total` を `Pool::acquire_with_retry` と同じ規則で加算する
- `acquire_timeout == 0` は「待機しない。同期的に完了できる取得だけを許す」と定義する。`try_fast_acquire` のループにより、期限切れの末尾を捨てて健全な接続を同期的に返せる場合は成功する

## 完了条件

- 最速経路 (待機者なし、`dispatching == 0`、アイドルあり、`idle_since` が `PING_AFTER_IDLE` 未満、`on_acquire` 未設定) の取得 1 回と返却 1 回で、`Instant::now` / `elapsed` の呼び出しが 9 回から 4 回以下になること。対象は `Pool::acquire_with_timeout`、`Pool::acquire_with_retry`、`Pool::try_fast_acquire`、`Pool::make_fast_lease`、`ManagedConnection::check`、`ManagedConnection::check_idle`、`PooledConnection::try_fast_release` とし、コード上で列挙して確認する
- `Pool::try_fast_acquire` の直後の `Pool::check_lease` による再検査がなくなり、代わりに `closed` と `generation` の読み直しが `Pool::make_fast_lease` に残っていること
- ループの各回で `waiting == 0` かつ `dispatching == 0` を同一ロック下で確認し、待機者を追い越さないこと
- `max_size = 2`、`min_idle = 0`、`max_lifetime = 3s`、`health_check_interval = 10s` とし、1 本目を作成して 400ms 待ってから 2 本目を作成する。1 本目の作成から 2.45s の時点で 2 本目を先に、1 本目を後に返却する (返却時点の年齢は 1 本目 2.45s、2 本目 2.05s でいずれも寿命内)。その後、1 本目の作成から 3.05s 経過した時点 (2 本目の作成から 2.65s、`idle_since` は 0.6s) で取得し、末尾の寿命切れの 1 本目を捨てて 2 本目を返すこと。この取得はマネージャタスクを poll しない同じタスクで Future を poll して `Ready` になり、フォールバックした場合の `Pool::request_connection` の `reply_rx.await` による `Pending` と区別できること
- ループの失敗分岐: 同じ配置で `PoolConfig::with_on_acquire` に何もしないフックを設定して同期経路を無効化し、通常経路の `Pool::try_fast_acquire` が末尾の寿命切れの 1 本目を `PoolRequest::DiscardIdle` に回してから 2 本目を返すこと。この取得もマネージャタスクを poll しない同じタスクで Future を poll して `Ready` になること
- `acquire_timeout = 0` で待機せず、同期的に完了できる取得だけが成功すること
- `PoolStat::acquired_total` と `PoolStat::acquire_duration_total` が高速経路の成功時にも加算されること
- 寿命切れ・アイドル期限切れ・リセット・停止・タイムアウトに関する既存および新規テストがすべて通ること
- ベンチマークは追加しない。criterion と benches が無く、測定基盤の新設は本 issue の範囲外とする

## 解決方法

- `ManagedConnection::check` と `check_idle` が単一の `now` を受け取り、`.await` を挟んだ後の再検査では取り直すようにした
- 高速取得を、検査に失敗した接続を捨てて次の健全な接続を試すループにし、末尾で `closed` と `generation` を読み直したうえで重複する `check_lease` を省略した
- `tokio::time::timeout` を構築せずに完了できる同期経路を追加し、同期経路の成功でも貸出数と取得時間の合計を記録するようにした
- `postgres/tests/test_pool.rs` に、寿命切れの読み飛ばし、ループの失敗分岐、timeout 0、統計のテストを追加した
