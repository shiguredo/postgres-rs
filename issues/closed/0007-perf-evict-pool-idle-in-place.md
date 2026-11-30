# PoolManager::evict_idle をインプレース選別に変更する

- Created: 2026-11-25
- Completed: 2026-11-30
- Branch: develop
- Polished: 2026-11-30

## 目的

定期ヘルスチェックの点検時に、アイドル接続キューを一時的に空にせず、健全な接続をその場に残す。破棄対象がない場合にヒープ割り当てを行わない。時刻取得の削減は 0004 が扱うため、本 issue では主張しない。

## 現状

`postgres/src/pool.rs` の `PoolManager::evict_idle` は `health_check_interval` ごとに次の処理を行っている。

- `std::mem::take(&mut idle.connections)` でアイドル接続をすべて抜き出してロックを解放するため、点検が終わるまで `idle.connections` が一時的に空になり、その間の `Pool::try_fast_acquire` が健全な接続があるにもかかわらずスローパスへフォールバックする
- 毎回 `VecDeque::with_capacity(connections.len())` を新規確保して全要素を移し替え、さらに逆順で `push_front` し直している
- ループ内の各接続で `ManagedConnection::check_idle` を通じて `created_at.elapsed()` と `idle_since.elapsed()` を毎回呼び出している。この 1 回化は 0004 の設計方針で `ManagedConnection::check` / `check_idle` が `now` を受け取る形に変更される

0003 により、アイドル接続の並びは「先頭が最も古く、末尾が最も新しい」不変条件を持つ。点検はこの順序を保つ必要がある。

## 設計方針

- 0004 の後に実装する。`ManagedConnection::check` / `check_idle` の `now` 受け取りは 0004 の設計に従い、本 issue では時刻取得の回数を変更しない
- 0003 の「`idle.connections` の操作は `IdleState` の単一メソッドに集約する」方針に従い、選別も `IdleState` のメソッドとして実装する
- 点検開始時に `now = Instant::now()` を 1 回取得する
- `PoolShared::lock_idle` のロック下で、添字を先頭から進めながら各接続を検査する。検査に失敗した要素だけを `VecDeque::remove(index)` で取り出してローカルの `Vec::new()` に移し、健全な要素はその場に残す。添字は取り出したときに進めないため、健全な接続の相対順序は保たれる
- 計算量は最悪 O(n^2) だが、n はアイドル接続数 (`max_size` 以下) であり、破棄対象がない通常時は O(n) で割り当ては発生しない
- ロックを解放した後、集めた接続に対して `PoolManager::discard_connection` を呼ぶ。`discard_connection` は `&mut self` を必要とするため、ロック保持中には呼べない
- 0002 の待機者キューの移動後も `IdleState` のロックは `idle.connections` と待機者キューを保護する。点検中のロック保持は検査と取り出しだけに限定し、破棄処理を持ち込まない

## 完了条件

- `PoolManager::evict_idle` が `std::mem::take` を使わず、`VecDeque::with_capacity` と逆順 `push_front` も使わないこと (`Vec::new()` と `VecDeque::remove` のみ)
- 破棄対象がない点検の前後で、アイドル接続の相対順序が変わらないこと。`max_size = 3`、`min_idle = 0`、`health_check_interval = 50ms`、`max_idle_time` と `max_lifetime` を 1min にする。3 本を同時に貸出状態で保持して `Connection::backend_process_id` を記録し、その順に 3 本を drop してアイドルへ戻す。200ms 待って点検を複数回またいだ後、3 回取得して `backend_process_id` が返却の逆順になること
- 破棄対象がある点検で、健全な接続の相対順序が保たれること。`max_size = 3`、`min_idle = 0`、`health_check_interval = 50ms`、`max_lifetime = 3s` とする。1 本目を取得して保持し、400ms 後に 2 本目、さらに 400ms 後に 3 本目を取得して保持する。3 本目を先に、次に 2 本目、最後に 1 本目の順に drop してアイドルへ戻す (この時点でいずれも寿命内)。1 本目の作成から 3.05s 経過するまで待ち、`PoolStat::discarded.lifetime_expired` が 1 以上になるまで上限 250ms でポーリングする。その後 2 回取得すると、1 本目が破棄されて 2 本目、3 本目の順に返ること
- 点検 1 回あたりの `Instant::now` が 1 回であること (0004 の `now` 受け取りによる。コードで確認する)
- 寿命切れ・アイドル期限切れ・点検の既存テストがすべて通ること
- ヒープ割り当て回数をテストで測らない。グローバルアロケータによる計測は本 issue の範囲外とし、破棄対象がない場合に確保を行わないことをコード上で確認する

## 解決方法

- `IdleState` に `take_unhealthy_idle` を追加し、`PoolShared::lock_idle` のロック下でアイドル接続をインプレース選別して、破棄対象だけを取り出すようにした
- `PoolManager::evict_idle` は点検開始時に `now` を 1 回だけ取得し、ロックを解放してから取り出した接続を破棄する。健全な接続はその場に残るため、点検中にキューが空にならず、順序も保たれる
- `postgres/tests/test_pool.rs` に、破棄対象がない場合と寿命切れを破棄する場合の順序を `backend_process_id` で確認するテストを追加した
