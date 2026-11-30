# PoolManager の pop_waiter で待機者の追い越し・横取りが起きるウィンドウを修正する

- Created: 2026-11-25
- Completed: 2026-11-30
- Branch: develop
- Polished: 2026-11-30

## 目的

コネクションプールの待機キューにおける FIFO の取得順序保証を回復し、先頭待機者が後続タスクや高速経路によって追い越される並行性バグを修正する。

## 現状

`postgres/src/pool.rs` の `PoolManager::pop_waiter` は、`PoolShared::lock_idle` のロック下で `self.waiting.pop_front()` を実行し、`idle.waiting = self.waiting.len()` を更新してからロックを解放する。呼び出し元の `PoolManager::try_serve_waiters` は、取り出した待機者の `PoolManager::try_dispatch` に失敗すると `PoolManager::push_waiting_front` で先頭へ戻す。この間、`idle.waiting` は待機者の実数 (キューに残っている数と取り出して処理中の 1 人の合計) より 1 少なくなる (待機者が 1 人だけなら 0 になる) ウィンドウが存在する。

同じウィンドウは `PoolManager::offer` にもある。`offer` は `pop_waiter` の直後に `PoolManager::make_lease` を呼び、`ManagedConnection::check_idle` が `IdleExpired` を返すなどして失敗すると `push_waiting_front` で待機者を戻す。`ManagedConnection::idle_since` は貸出時に消されないため、長く貸し出した後の返却では `IdleExpired` が起こり得る。

このウィンドウ中に別タスクで `PooledConnection::try_fast_release` がアイドル接続を戻すと、`Pool::try_fast_acquire` は `idle.waiting == 0` を根拠に高速経路を実行し、待機者がいるにもかかわらず後続タスクが接続を取得できる。

`PoolManager::handle_acquire` は `PoolManager::try_serve_waiters` の直後に新しい待機者の `PoolManager::try_dispatch` を呼ぶ。上記ウィンドウ中に高速返却された接続があると、先頭待機者が先頭へ戻された直後の新しい待機者がその接続を取得でき、追い越しが成立する。高速経路を止める `dispatching` を導入すればこの経路も同時に閉じるため、`handle_acquire` の呼び出し順は変更しない。

## 設計方針

- `IdleState` にマネージャがキューから取り出して処理中の待機者数 (`dispatching`) を持たせ、高速経路は `waiting == 0` かつ `dispatching == 0` のときだけアイドル接続を使う
- `PoolManager::pop_waiter` で生きた待機者を取り出すとき、同一の `PoolShared::lock_idle` のロック下で `dispatching` を加算する。キャンセル済みの待機者はその場で読み飛ばし、`dispatching` を加算しない
- 取り出した待機者を `PoolManager::try_dispatch` で処理した後、ディスパッチの確定・先頭への再キューイング・破棄のいずれの場合も `dispatching` を減算する。`PoolManager::offer` の経路も同じ規則に従う
- `dispatching` の加減算と `idle.waiting` の更新は同一のロック取得の中で行い、待機者の実数と 2 つのカウンタが食い違わないようにする
- 既存の `pop_waiter` / `try_dispatch` の構造は変えず、`total()` の再入や `reply.send` のロック内実行を持ち込まない。`std::sync::Mutex` は再入不可であり、送信失敗時の `PooledConnection` の `Drop` は `try_fast_release` 経由で `lock_idle` を再取得するためである
- 本 issue は 0002 の待機者キューの移動より先に実装する。0002 は `idle.waiting` を直接持つ前提を置き換えるため、順序を逆にすると本修正を作り直すことになる

## 完了条件

- 高速経路の可否判定を `IdleState` のメソッドに切り出し、`waiting == 0` かつ `dispatching == 0` のときだけ真になることを単体テストで検証すること
- 生きた待機者を `PoolManager::pop_waiter` が取り出してから `dispatching` を減算するまでの間、`dispatching` が 1 以上であり続けることを単体テストで検証すること。`postgres/tests/test_pool.rs` の `#[tokio::test]` は既定で current_thread のため、`.await` を挟まないこのウィンドウを確率的にしか再現できず、回帰試験にならない
- 待機者が存在する間は `Pool::try_fast_acquire` がアイドル接続を取得せず、`PooledConnection::try_fast_release` も返却した接続をアイドルキューへ入れないこと。待機者へ直接渡す経路 (0002 で導入する Direct Handoff) はこの条件に反しない
- 待機者 2 人が FIFO 順に接続を取得することを `postgres/tests/test_pool.rs` の統合テストで確認すること
- 既存の `postgres/tests/test_pool.rs` と `postgres/src/pool.rs` のユニットテストがすべて通ること

## 解決方法

- `IdleState` に `dispatching` を追加し、高速経路の可否を `waiting == 0` かつ `dispatching == 0` で判定する `IdleState::can_use_fast_path` を導入した
- `PoolManager::pop_waiter` が生きた待機者を取り出すときに同一ロック下で `dispatching` を加算し、`PoolManager::push_waiting_front` と `PoolManager::finish_dispatch` で減算するようにした
- `postgres/src/pool.rs` の単体テストに可否判定と計数の検証を、`postgres/tests/test_pool.rs` に待機者 2 人の FIFO 引き渡しテストを追加した
