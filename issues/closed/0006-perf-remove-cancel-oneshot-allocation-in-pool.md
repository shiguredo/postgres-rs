# プール待機要求のキャンセル通知用 oneshot 割り当てを削減する

- Created: 2026-11-25
- Completed: 2026-11-30
- Branch: develop
- Polished: 2026-11-30

## 目的

プール取得がスローパスに入った際に毎回確保している `canceled_at` 用の `oneshot::channel()` (tokio 内部の `Arc<Inner>` と waker 領域) を、キャンセル時刻だけを共有する小さな `Arc<CapacityWait>` に置き換え、確保サイズと初期化コストを下げる。

ヒープ割り当ての回数は 1 回のまま減らない。性能の数値改善は主張せず、キャンセル時刻の精度と一度だけの計上を保ったまま、共有状態を単純化できることを完了条件にする。

## 現状

`postgres/src/pool.rs` の `Pool::request_connection` は、マネージャからの応答を受け取る `reply` に加え、`AcquireCancellation` が取得 Future の破棄時刻を `record_capacity_wait` へ伝えるためだけに 2 本目の `oneshot::channel()` (`canceled_at`) を毎回確保している。

- `AcquireCancellation::drop` は `sender.send(Instant::now())` を呼ぶだけである
- モジュール関数 `record_capacity_wait` は `waiter.canceled_at.try_recv()` と完了時刻のうち早い方を採用し、`waiter.queued_at.take()` で 1 回だけ計上する
- `waiter.queued_at` は `PoolManager::handle_acquire` がキューへ入れるときに設定するため、Future 側からは直接読めない

0002 を適用すると、待機者キューは `IdleState` の保護下へ移り、枠待ちの計測値は `PoolInner` のアトミックへ移る。待機者を消費するのはマネージャだけではなくなり、`PooledConnection::try_fast_release` の Direct Handoff も完了側になる。

## 設計方針

- 0002 の後に実装する。0002 の `IdleState` の待機者キューと `PoolInner` の `capacity_wait_*` アトミックを前提にし、完了側はマネージャと `PooledConnection::try_fast_release` の両方とする
- `CapacityWait` を導入する。フィールドは `queued_at_nanos: AtomicU64`、`canceled_at_nanos: AtomicU64`、`recorded: AtomicBool` とする。時刻は 0 を未設定として扱うため、プール起動時刻からの経過ナノ秒に 1 を足した値で表す。`queued_at_nanos` も `canceled_at_nanos` も、設定する側が `now + 1` を書く
- `Waiter` は `Arc<CapacityWait>` を保持し、Future 側の `AcquireCancellation` も同じ `Arc` を保持する。`AcquireCancellation::drop` は `canceled_at_nanos` に `compare_exchange(0, now + 1)` を行い、最初のキャンセル時刻だけを書く
- 確定処理を 1 箇所に集約する。`recorded.compare_exchange(false, true)` が成功したときだけ、`queued_at_nanos` が設定済みなら終了時刻を求めて `capacity_wait_duration_total` に加算する。`canceled_at_nanos` が 0 (未キャンセル) なら完了時刻を、設定済みなら `min(完了時刻, キャンセル時刻)` を終了時刻とし、`終了時刻 - queued_at` を加算する。2 回目以降の呼び出しでは加算しない
- `capacity_wait_total` は現行どおりキュー投入時に 1 回だけ加算する
- キュー投入前にキャンセルされた場合は、`queued_at` より前のキャンセル時刻になるため、差を 0 として扱う。待機していない取得を計上しない
- キャンセル通知に `oneshot::Sender` を使わない。`AcquireCancellation` は `Arc<CapacityWait>` の書き込みだけで完結する

## 完了条件

- `Pool::request_connection` が `canceled_at` 用の `oneshot::channel()` を確保しなくなること
- 単体テストで、キャンセル時刻 (開始から 25ms) と完了時刻 (開始から 1s) のうち早い方を採用して 25ms だけ計上されること。確定処理を 2 回呼んでも増えないこと
- 単体テストで、キャンセルされずに完了した場合は `完了時刻 - queued_at` が計上されること
- 単体テストで、`queued_at` より前にキャンセルされた場合は 0 が計上され、`capacity_wait_total` が増えないこと
- 既存の `test_capacity_wait_uses_cancellation_instant` を新しい共有状態に合わせて更新し、25ms の採用と二重計上なしを維持すること
- `test_capacity_wait_counts_only_queued_acquisitions` を含む枠待ち計測テストがすべて通ること
- 0002 の Direct Handoff 経由で待機者が消費された場合も、確定処理の `recorded` により二重計上しないこと
- `postgres/tests/test_pool.rs` と `postgres/src/pool.rs` のユニットテストがすべて通ること

## 解決方法

- キャンセル時刻だけを共有する `Arc<CapacityWait>` を導入し、`canceled_at` 用の `oneshot::channel()` を廃止した。`AcquireCancellation::drop` は最初の破棄時刻だけをアトミックに書く
- 完了時刻とキャンセル時刻の早い方を、`recorded` の比較交換で確定できた 1 回だけ `capacity_wait_duration_total_nanos` に加算する。待機のやり直しごとに `recorded` を戻す
- `postgres/src/pool.rs` の単体テストを新しい共有状態に更新し、待機前のキャンセル、通常完了、二重計上、Direct Handoff の計上を確認するテストを追加した
