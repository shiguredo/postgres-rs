# 待機者へ渡す返却済み接続に idle 期限を適用して健全な接続を破棄するのを修正する

- Created: 2026-11-30
- Completed: 2026-11-30
- Branch: develop
- Polished: {YYYY-MM-DD}

## 目的

待機者へ接続を渡す経路で、貸出から戻ったばかりの健全な接続が `ManagedConnection::idle_since` の古さだけで `DiscardReason::IdleExpired` と判定され、破棄されるのを防ぐ。長時間の貸出が `max_idle_time` を超えただけで接続が失われるため、待機者は新しい接続の確立を待たされ、プールの統計にも idle 期限切れとして計上される。

## 現状

`tokio-postgres/src/pool.rs` の `PoolManager::make_lease` は、呼び出し元を問わず `ManagedConnection::check_idle` で寿命と idle 期限の両方を検査する。`check_idle` は `idle_since` が `Some` のとき、`now - idle_since >= max_idle_time` なら `DiscardReason::IdleExpired` を返す。

- `PoolManager::take_idle_lease` が呼ぶ場合はアイドルキューから取り出した接続なので、`idle_since` による判定は正しい
- `PoolManager::handle_connector_result` が呼ぶ場合は確立直後の接続で `idle_since` は `None` なので、判定は働かない
- `PoolManager::offer` が呼ぶ場合は、貸出から戻った接続を待機者へ渡す経路である。`ManagedConnection::idle_since` はアイドルキューへ戻した時刻を保持したまま貸し出され、貸出中に更新も消去もされない。したがって `max_idle_time` より長く貸し出した接続は、返却時に待機者がいると `IdleExpired` として破棄される

再現手順:

1. `max_size = 1`、`min_idle = 0`、`max_idle_time` を短く設定してプールを起動する
2. 接続を 1 本取得し、`max_idle_time` より長く保持する
3. 別タスクから `Pool::acquire` を呼び、待機させる
4. 保持していた接続を返却する
5. 待機者へ渡す直前の `PoolManager::make_lease` が `IdleExpired` を返し、接続が破棄される。`PoolStat::discarded.idle_expired` が増え、待機者は新しい接続の確立を待つ

## 設計方針

- 貸出から戻った接続の検査では idle 期限を適用せず、`ManagedConnection::check` の条件だけを使う
- アイドルキューから取り出す経路 (`PoolManager::take_idle_lease`) は現行どおり `check_idle` を使い、`max_idle_time` を超えた接続を破棄する
- `PoolManager::make_lease` の呼び出し元ごとに検査を分ける。具体的には `make_lease` に「アイドルキュー由来かどうか」を渡すか、`check` と `check_idle` を呼び分ける別の関数に分ける
- `idle_since` の意味を「アイドルキューにいる間だけ有効」と統一する案も検討するが、`take_idle_lease` の検査が成立しなくなるため、呼び出し元で検査を分ける方を優先する
- `PoolManager::offer` の既存の再検査 (`ManagedConnection::check`) は残す

## 完了条件

- `max_idle_time` より長く貸し出した健全な接続を、待機者がいる状態で返却しても `IdleExpired` で破棄されず、待機者へ渡ること
- このとき `PoolStat::discarded.idle_expired` が増えないこと
- アイドルキューで `max_idle_time` を超えた接続は、従来どおり `IdleExpired` として破棄されること
- 長く貸し出した接続の返却で待機者が待たされないことを確認するテストを `tokio-postgres/tests/test_pool.rs` に追加すること
- 既存の `tokio-postgres/tests/test_pool.rs` と `tokio-postgres/src/pool.rs` のユニットテストがすべて通ること

## 解決方法

`PoolManager::make_lease` に `LeaseOrigin` を導入し、アイドルキューから取り出した接続だけ `check_idle` で `max_idle_time` を検査するようにした。返却直後と新規確立の接続は `check` だけを使い、貸出時に `idle_since` を消す。これにより、長く貸し出した健全な接続を待機者へ渡すときに `IdleExpired` と誤判定しない。

回帰テスト `test_returned_connection_is_not_idle_expired_for_waiter` を `tokio-postgres/tests/test_pool.rs` に追加し、`max_idle_time` を超えて貸し出した接続を待機者が受け取れることと、`PoolStat::discarded.idle_expired` が増えないことを確認した。
