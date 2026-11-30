# プール飽和時のロック回数削減と待機者への直接受け渡しを導入する

- Created: 2026-11-25
- Completed: {YYYY-MM-DD}
- Branch: develop
- Polished: 2026-11-30

## 目的

コネクションプールが `max_size` に達して待機者が存在する飽和時について、1 回の取得・返却で発生するマネージャタスクとの往復と `PoolShared::lock_idle` の取得回数を減らし、健全な接続の返却を待機者へ直接渡せるようにする。スループットやレイテンシの数値改善は本 issue では主張せず、削減した往復とロック区間、および Direct Handoff の成立で完了を判定する。

リポジトリにはベンチマークのターゲットも criterion 依存もなく、AGENTS.md の「Premature Optimization is the Root of All Evil」に照らして測定基盤の新設は本 issue の範囲外とする。数値目標は置かず、構造 (呼び出し回数とロック区間) と振る舞い (Direct Handoff の成立) で完了を判定する。

## 現状

飽和時 (`waiting > 0`、`idle == 0`、`total == max_size`) の処理は、`PoolShared::lock_idle` の取得・解放が細かく分割されている。生きた待機者 1 人・キャンセル済み待機者なしの飽和時で、1 件の `PoolRequest::Acquire` あたり 12 回、待機者 1 人の `PoolRequest::Release` あたり 3 回の `lock_idle` を取る。キャンセル済み待機者がいる場合は `PoolManager::pop_waiter` が読み飛ばすたびに取り直し、待機者が複数の場合は `PoolManager::offer` の後にもう 1 人を取り出すため、`PoolManager::make_lease` が失敗する場合は 7 回になるなど、いずれもさらに増える。

- `PoolManager::handle_acquire` は `PoolManager::try_serve_waiters`、`PoolManager::try_dispatch` (内部で `PoolManager::take_idle_lease` と `PoolManager::total` が個別にロック)、`PoolManager::push_waiting_back`、再度の `PoolManager::try_serve_waiters`、さらに呼び出し元の `PoolManager::run` における `PoolManager::maybe_replenish` まで含め、1 件の `PoolRequest::Acquire` 処理で多数回ロックを繰り返す
- `PoolManager::handle_release` でも、`PoolManager::offer` で待機者へ接続を渡した後に `PoolManager::try_serve_waiters` と `PoolManager::maybe_replenish` で再度ロックを取得する
- `PoolManager::maybe_replenish` はループの各反復ごとに `PoolShared::lock_idle` を取り直している
- `waiting > 0` の間は `PooledConnection::try_fast_release` が常にマネージャ経由の `PoolRequest::Release` にフォールバックするため、返却タスク → マネージャタスク → 待機タスクの 2 回の wakeup が入る。フォールバックの条件は `waiting > 0` だけではなく、`discard_on_drop` が設定されている場合、停止中の場合、`on_release` または `after_release` が設定されている場合、`RecyclingMethod::Fast` 以外の場合も含む
- 待機者キューは `PoolManager::waiting` が所有し、`IdleState` には `waiting` のミラーしかない。そのため高速経路は待機者へ直接接続を渡せない
- 枠待ちの計測値 (`capacity_wait_total`、`capacity_wait_duration_total`) は `PoolManager` 専有で、待機者の消費がマネージャに限られる前提になっている

## 設計方針

- 0001 を先に実装する。0001 が導入する `IdleState::dispatching` (マネージャがキューから取り出して処理中の待機者数) は本 issue でも維持し、キュー移動後も高速経路の可否判定を `waiting == 0 && dispatching == 0` で行う
- 待機者キューを `IdleState` の保護下へ移す。`VecDeque<Waiter>`、`waiting`、`dispatching` を同じロックで保護し、待機者の追加・取り出し・キャンセル除去を 1 箇所にまとめる
- `PooledConnection::try_fast_release` が健全な接続 (フック・後始末が不要かつ `RecyclingMethod::Fast`) を返却するとき、ロック下で先頭の生きた待機者を取り出し、貸出の準備 (`active` と `lease_count` の加算) まで行う。`oneshot::Sender::send` はロックを解放してから実行する
- ロック保持中に `PooledConnection` を drop しない。送信に失敗した場合はロック解放後にその `PooledConnection` を drop し、既存の返却経路 (高速返却またはマネージャ経由) に委ねる。`std::sync::Mutex` は再入不可で、`PooledConnection` の `Drop` は `try_fast_release` 経由で `lock_idle` を再取得するためである
- 送信に失敗し、かつ次の生きた待機者もいない場合は、アイドルキューへの返却または停止時の破棄を行う。接続数会計 (`total <= max_size`) と `Pool::close_with_timeout` の物理クローズ保証は現行どおり崩さない
- 枠待ちの計測値を `PoolInner` のアトミック (`AtomicU64`) へ移し、マネージャと高速経路のどちらが待機者を消費しても `record_capacity_wait` と同じ規則で記録できるようにする。`PoolStat` の公開項目と意味は変えない
- `PoolManager::handle_acquire` が新しい待機者をキューへ入れるときは、`IdleState` のロックを 1 回取り、待機者の追加とアイドル接続の確認を同一区間で行う。アイドル接続があれば待機者を取り出してロック解放後にディスパッチする。現行の `PoolManager::push_waiting_back` の直後にある 2 回目の `PoolManager::try_serve_waiters` は、この同一ロック区間の確認に置き換える
- `PoolManager::maybe_replenish` のループではロックを 1 回だけ取る
- 待機者キューを移動しても、`PoolManager::handle_acquire`・`PoolManager::try_dispatch`・`PoolManager::offer` の責務と `Pool::close_with_timeout` の待機条件は変えない

## 完了条件

- `max_size = 1`、1 本貸出中で、`Pool::stat` の `waiting` が 1 になったことを確認してから貸出中の接続を drop し、同じタスクで待機者の Future を poll すると `Ready` になること。マネージャタスクを poll しないため、Direct Handoff が成立していなければ `Pending` のままになる (`postgres/tests/test_pool.rs` の統合テスト)
- 送信直前に待機者がキャンセルされた場合でも接続が失われず、`total <= max_size` と `lease_count` の会計が保たれること
- 飽和時の取得 1 回で `PoolManager::try_serve_waiters` が 1 回だけ呼ばれ、`PoolManager::maybe_replenish` がループ内でロックを取り直さないこと
- 待機者のキュー投入とアイドル接続の確認が同一のロック区間で行われ、高速返却と取得要求が競合しても返却された接続が待機者から取り残されないこと
- `PoolStat::capacity_wait_total` と `capacity_wait_duration_total` の意味が変わらないこと (既存テスト)
- `Pool::close_with_timeout`・`Pool::reset`・キャンセル競合を含む全テストが通ること
- ベンチマークは追加しない。criterion と benches が無く、測定基盤の新設は本 issue の範囲外とする
