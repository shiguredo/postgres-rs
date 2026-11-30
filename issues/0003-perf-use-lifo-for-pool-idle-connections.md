# プールのアイドル接続取得を FIFO から LIFO に変更する

- Created: 2026-11-25
- Completed: 2026-11-30
- Branch: develop
- Polished: 2026-11-30

## 目的

アイドル接続の再利用効率を高め、不要な生存確認 (`Connection::ping`) の発生と、使われないアイドル接続の滞留を抑える。

効果が現れる条件は限られる。ping の抑制は、平均取得間隔 `T` が `PING_AFTER_IDLE` (1 秒) 未満かつ、FIFO での巡回間隔 (アイドル接続数を `N` としておよそ `N * T`) が `PING_AFTER_IDLE` 以上である場合に限る。プリペアドステートメントキャッシュのヒット率向上は `RecyclingMethod::Fast` かつ `ConnectOptions::statement_cache_capacity > 0` の場合に限る。いずれも測定手段が公開されていないため、完了条件では LIFO の構造と `max_idle_time` による縮退で判定する。

## 現状

0002 実装前の現行コードでは、`PooledConnection::try_fast_release` と `PoolManager::offer` が `idle.connections.push_back` で末尾へ返却し、`Pool::try_fast_acquire` と `PoolManager::take_idle_lease` が `idle.connections.pop_front` で先頭から取り出す FIFO 構造になっている。

0002 実装後は、待機者キューが `IdleState` の保護下へ移り、`PoolManager::handle_acquire` が待機者の追加とアイドル接続の確認を同一ロック区間で行う。`PooledConnection::try_fast_release` も待機者がいれば直接受け渡すため、上記の push / pop は全経路ではなくなる。それでも `idle.connections` の取り出しは FIFO のままである。

アイドル接続の並びは、返却時に `idle_since = Some(Instant::now())` を設定して末尾へ追加するため、先頭が最も古く、末尾が最も新しい。`PoolManager::evict_idle` は健全な接続を元の順序で `kept` に積み、逆順の `push_front` で戻すため、この順序を保っている。

FIFO では取得のたびに最も古い接続が選ばれるため、次の性能劣化が起きる。

- 1 本の接続が巡回するまでの経過時間が `PING_AFTER_IDLE` を超えやすくなり、不要なネットワーク 1 RTT の `Connection::ping` が発生する
- クエリが全接続へ薄く分散するため、接続ごとの自動プリペアドステートメントキャッシュのヒット率が下がる
- 負荷が低下しても全接続の `idle_since` が更新され続けるため、`PoolConfig::max_idle_time` による縮退が進みにくい。縮退の下限は `min_idle` で、`PoolManager::maybe_replenish` は `idle_len + replenishing < min_idle` の間だけ補充する

## 設計方針

- 0002 の後に実装する。0002 の Direct Handoff と待機者キューの移動を前提とし、`idle.connections` の push と pop は `IdleState` の単一メソッドに集約する
- `idle.connections` の取り出しは `Pool::try_fast_acquire` と `PoolManager::take_idle_lease` の 2 箇所に限られ、その両方を `pop_back` に統一する。待機者キューは FIFO のまま変えない (0001 の FIFO 保証を保つ)。Direct Handoff は待機者への受け渡しであり、LIFO と ping 抑制の対象外とする
- 返却は現行どおり `push_back` とし、「先頭が最も古く、末尾が最も新しい」不変条件を維持する
- `PoolManager::evict_idle` は現行の逆順 `push_front` でこの不変条件を保っているため変更しない。0007 のインプレース選別でも同じ順序を維持する
- 0004 が前提とする「期限切れ接続の後ろに健全な接続がある」状況は、この順序では起こらない。LIFO は末尾 (最新) から取り出すため、末尾が idle 期限切れなら全件が期限切れになる。0004 の完了条件は、寿命切れやクローズなど idle 以外の検査失敗を対象に書き直す
- 縮退の下限は `min_idle` とし、余剰を `idle - min_idle` と定義する。`min_idle` が 2 以上の場合、LIFO では使われない接続が `max_idle_time` ごとに破棄された直後に補充されるため、縮退の確認は `min_idle = 1` で行う

## 完了条件

- LIFO 順序: `max_size = 2`、`min_idle = 0` で接続を 2 本確立し、返却した順に `Connection::backend_process_id` を記録する。その後の 2 回の取得で、直近に返却した接続の `backend_process_id` が先に返り、次に古い接続が返ること
- 縮退: `max_size = 2`、`min_idle = 1`、`max_idle_time = 50ms`、`health_check_interval = 25ms` とする。接続を 2 本確立して両方返却した後、片方だけを 10ms 間隔で取得・返却し続け、`max_idle_time + health_check_interval` 以上待つ。使われない接続が破棄されて `PoolStat::discarded.idle_expired` が 1 以上になり、`PoolStat::idle` が 1 になること。待ちは上限付きのポーリングとし、固定の sleep だけに頼らない
- ping の抑制は公開された統計がないため完了条件に含めない。LIFO の構造テストと、`T < PING_AFTER_IDLE < N * T` という条件の明記で代替する
- プリペアドステートメントキャッシュのヒット率は測定手段がないため完了条件に含めない
- `postgres/tests/test_pool.rs` と `postgres/src/pool.rs` の既存テストがすべて通ること

## 解決方法

- `Pool::try_fast_acquire` と `PoolManager::take_idle_lease` のアイドル接続の取り出しを `pop_back` に変更し、直近まで使われていた接続を優先する LIFO にした
- `IdleState` に `push_idle` / `pop_idle` / `idle_is_empty` を追加し、アイドルキューの操作と「先頭が最も古く、末尾が最も新しい」順序の不変条件を 1 箇所に集約した
- `postgres/tests/test_pool.rs` に、`backend_process_id` で再利用順を確認する LIFO のテストと、使われない接続が `max_idle_time` で縮退することを確認するテストを追加した
