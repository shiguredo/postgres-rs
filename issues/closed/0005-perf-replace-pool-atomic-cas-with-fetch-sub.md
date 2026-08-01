# プールの active / lease_count のデクリメントを CAS ループから fetch_sub に置き換える

- Created: 2026-11-25
- Completed: 2026-11-30
- Branch: develop
- Polished: 2026-11-30

## 目的

高競合時の `PoolShared::active` および `PoolInner::lease_count` のデクリメントを単一のアトミック命令にし、`AtomicUsize::try_update` による CAS の再試行ループをなくす。

リポジトリにベンチマーク基盤がないため、性能の数値改善は主張しない。本 issue は会計更新の簡素化として扱い、競合下でも会計が崩れないことを完了条件にする。

## 現状

`postgres/src/pool.rs` では、アンダーフロー防止のために次の 4 箇所で `AtomicUsize::try_update` と `saturating_sub(1)` による CAS ループを使用している。

- `PoolInner::lease_released`
- `PooledConnection::try_fast_release`
- `Pool::try_fast_acquire` 内の `PoolRequest::DiscardIdle` 送信失敗時のロールバック
- `PoolManager::release_active`

マルチスレッドで取得・返却が競合すると CAS ループがリトライを繰り返す。また `Pool::try_fast_acquire` は `self.inner.shared.active.fetch_add(1, Ordering::AcqRel)` の戻り値を使わず、直後に `self.inner.shared.active.load(Ordering::Acquire)` を呼び出している。この `load` は、`idle` ロックの外で走る `PoolManager::release_active` やロールバックの減算による並行更新を観測するための読み取りであり、単純な重複ではない。

0002 の Direct Handoff は貸出の移転であり、`active` と `lease_count` を増減しない。増減の対象は、移転でない取得と返却、および `PoolRequest::DiscardIdle` / `PoolRequest::Release` / `PoolRequest::Discard` の処理に限られる。

## 設計方針

- 0004 の後に実装する。0002 の Direct Handoff の移転経路はカウンタを増減しないため対象外とする
- 上記 4 箇所の `try_update` を `fetch_sub(1, Ordering::AcqRel)` に置き換える。戻り値が 0 の場合は会計破綻なので、`compare_exchange(usize::MAX, 0, Ordering::AcqRel, Ordering::Acquire)` でラップした値だけを 0 に戻し、`tracing::error!` を出したうえで `debug_assert!(previous > 0)` でテスト時に検出する。ホットパスは `fetch_sub` のままとし、異常時だけ CAS を 1 回試す
- 各減算は直前に対応する増算があることを前提にする。`active` の加算は `Pool::try_fast_acquire` と `PoolManager::make_lease` にあり、`lease_count` の加算は `PoolInner::lease_acquired` にある。0002 の移転は増算ではなく、移転で引き継いだ貸出の解放は移転前の `lease_acquired` と対になる。マネージャが要求を処理し終えた静止状態では `active == lease_count + 未処理の DiscardIdle / Release / Discard` が成り立つ
- 0004 後の `Pool::try_fast_acquire` は検査に失敗した接続を `DiscardIdle` に回すループになるため、そのロールバックも同じ規則で置き換える
- `Pool::try_fast_acquire` の `fetch_add` の戻り値は、並行減算を観測する `active.load` の置き換えには使わない。戻り値の未使用はそのまま残す

## 完了条件

- 4 箇所の `try_update` が `fetch_sub` と 0 検出時の復旧に置き換わっていること
- 複数タスクから取得・`drop`・`discard` を繰り返した静止点 (停止前) で `PoolStat::active` が 0、`PoolStat::total` が `max_size` 以下であることを確認し、その後 `Pool::close_with_timeout` が `Ok(())` を返すこと。停止中にキューへ入った要求も `PoolManager::shutdown` で処理され、`active` の減算と接続の物理クローズが保たれること
- 既存の `postgres/tests/test_pool.rs` と `postgres/src/pool.rs` のユニットテストがすべて通ること
- ベンチマークは追加しない。criterion と benches が無く、測定基盤の新設は本 issue の範囲外とする

## 解決方法

- `PoolInner::lease_released`、`PooledConnection::try_fast_release`、`Pool::discard_idle_for_fast_path` のロールバック、`PoolManager::release_active` の `try_update` を `fetch_sub` に置き換え、戻り値が 0 のときだけ CAS で 0 に戻す復旧を追加した
- `PoolManager::shutdown` で受信側を閉じてから未処理の `Release` / `DiscardIdle` / `Discard` を取り出し、`active` の減算と接続の物理クローズを行うようにした。送信に失敗した返却も `active` を戻す
- `postgres/tests/test_pool.rs` に高並行の取得・返却・破棄と停止競合のテストを、`postgres/src/pool.rs` に復旧 CAS と停止中の要求処理の単体テストを追加した
