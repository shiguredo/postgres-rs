# postgres-rs

[![License](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](https://opensource.org/licenses/Apache-2.0)

## 時雨堂のオープンソースソフトウェアについて

利用前に <https://github.com/shiguredo/oss> をお読みください。

> [!WARNING]
> このライブラリは開発中であり、仕様が積極的に変更される場合があります。

## 概要

`postgres-rs` は PostgreSQL クライアントの Rust 実装です。

- `shiguredo_tokio_postgres` - tokio 上で動作する非同期 PostgreSQL クライアント
- `shiguredo_postgres` - Sans I/O な PostgreSQL プロトコル実装

PostgreSQL 16 / 17 / 18 / 19 で動作を確認しています。

## 主な機能

- 単純クエリプロトコル
- 拡張クエリプロトコル
  - パラメーター付きクエリ
  - パラメーターの型 OID の明示
- 接続に紐付くプリペアドステートメント
  - 容量制限付きキャッシュ
  - 実行前の失効時の自動再準備
- 名前付きステートメントを作らない 1 往復のパラメーター付きクエリ
- 行の取得
  - 行の逐次取得
  - 行数の検査付き取得
  - すべての行の取得
  - 列番号・列名からの型付き取得
  - 配列の取得 (NULL を含む配列と多次元配列にも対応)
- バッチクエリ
  - 複数ステートメントを 1 往復で送信
  - ステートメントごとの結果セット取得
- 複数結果セット
  - 単純クエリでの複数ステートメント
- COPY プロトコル
  - CopyIn
  - CopyOut
  - 表名・列名・行データから組み立てる構造化 COPY
- LISTEN / NOTIFY
- トランザクション
  - セーブポイント
  - 自動ロールバック
- コネクションプール
  - 生存確認
  - プールから直接実行できるクエリ・バッチ・COPY
  - 最小接続の維持
  - 統計取得
  - リセット
  - セッションの初期化
  - 接続生成処理の差し替え
- 接続ライフサイクルのフック
  - 確立前
  - 確立後 (非同期)
  - 貸出前 (非同期、拒否可能)
  - 返却後 (非同期)
  - 解放時
  - クローズ前
- クエリタイムアウト
  - サーバー側キャンセル
  - 別タスクからのキャンセル
- 接続設定
  - 起動パラメーター
  - 起動時のコマンドラインオプション (接続文字列と URL でも指定できる)
  - TCP キープアライブ (既定で有効) と送信タイムアウト
  - 接続先の属性検証
- 認証
  - SCRAM-SHA-256
  - SCRAM-SHA-256-PLUS (チャネルバインディング)
  - 認証方式の制限
  - サーバー側で認証要求を省略する方式
  - ローカル開発用の平文パスワード
  - OAuth
    - OAUTHBEARER
    - PostgreSQL 18 以降
    - 検証済み TLS が必須
- TLS
  - 既定はホスト名と証明書チェーンを検証
  - 開発用の平文接続は明示指定
  - TLS 1.2 / 1.3 の範囲指定
  - SNI の無効化
  - クライアント証明書 (秘密鍵は PKCS#8 / PKCS#1 / SEC1)
  - チャネルバインディング
- Unix ドメインソケット
- 接続文字列
  - libpq 形式
  - `postgres://` URL
  - キーの許可リストによる未許可キーの拒否
- 型変換
  - bool / 整数 / 浮動小数 / NUMERIC / oid / oid8 (PostgreSQL 19 以降) / bytea / UUID / JSON / JSONB / date / time / timestamp / timestamptz / interval / inet / cidr / macaddr / macaddr8 と、それらの配列
  - interval は既定の IntervalStyle のときに変換し、ほかの形式はテキストとして返す
  - timetz / 範囲型などそれ以外の型はテキストとして返す
  - 範囲型など主な組み込み型の配列は、要素がテキストの配列として返す
  - 独自の変換の登録

対応しない機能とその理由は [意図的に実装しない機能](docs/unsupported-features.md) を参照してください。

## インストール

crates.io には公開していません。リリースまでは `develop` ブランチを git 依存で指定してください。リリース後は `tag` に [Releases](https://github.com/shiguredo/postgres-rs/releases) のタグを指定できます。

```toml
[dependencies]
shiguredo_tokio_postgres = { git = "https://github.com/shiguredo/postgres-rs", branch = "develop" }
tokio = { version = "1.54", features = ["macros", "rt-multi-thread"] }
```

- Rust 1.95 以降が必要です
- 対応 OS は Linux / macOS などの Unix 系 OS です。Windows には対応していません
- 以下の例は tokio のマクロとマルチスレッドランタイムを使います

## 使い方

### 単一接続

以下はローカル開発向けの例です。

```rust
use shiguredo_tokio_postgres::connection::{ConnectOptions, Connection, SslMode};
use shiguredo_tokio_postgres::converters::Value;
use shiguredo_tokio_postgres::cursor::Cursor;

#[tokio::main]
async fn main() {
    let options = ConnectOptions {
        host: "127.0.0.1".to_string(),
        port: 5432,
        user: "postgres".to_string(),
        password: b"password".to_vec(),
        database: Some("mydb".to_string()),
        ssl_mode: SslMode::Disabled,
        ..Default::default()
    };

    let mut conn = Connection::connect(options).await.expect("接続に失敗しました");
    let mut cursor = Cursor::new(&mut conn);

    // パラメーター付きクエリ
    cursor
        .execute(
            "SELECT id, name FROM users WHERE age > $1",
            &[Value::Int4(20)],
        )
        .await
        .expect("クエリの実行に失敗しました");

    for row in cursor.fetch_all().expect("結果の取得に失敗しました") {
        println!("{:?}", row);
    }

    conn.close().await.expect("接続のクローズに失敗しました");
}
```

### 接続文字列

接続文字列 (libpq 形式) や URL から接続することもできます。

```rust
let options = ConnectOptions::from_conninfo(
    "host=127.0.0.1 port=5432 user=postgres password=password dbname=mydb sslmode=disable",
)
.expect("接続文字列の解析に失敗しました");

let options = ConnectOptions::from_url(
    "postgres://postgres:password@127.0.0.1:5432/mydb?sslmode=disable",
)
.expect("接続文字列の解析に失敗しました");
```

URL ではクエリ文字列に同じキーを指定します。未対応のキーは無視せずエラーにします。
接続文字列の値に空白を含める場合は単一引用符で囲み、値の中の `'` と `\` は `\` でエスケープします (libpq と同じ規則)。空の値は `''` と書きます。
信頼できない接続文字列を扱う場合は、許可するキーを明示します。空の許可リストはすべてのキーを拒否します。

```rust
use shiguredo_tokio_postgres::connection::ConnectOptions;

let options = ConnectOptions::from_conninfo_with_allowed_keys(
    "host=127.0.0.1 port=5432 user=postgres password=password dbname=mydb sslmode=verify-full",
    &["host", "port", "user", "password", "database", "sslmode"],
)
.expect("接続文字列の解析に失敗しました");
```

| キー | 内容 |
| --- | --- |
| `host` | ホスト名、IP アドレス、または Unix ドメインソケットのディレクトリ (`/` で始まる)。既定は `localhost`。カンマで区切った複数のホストは指定できない |
| `port` | ポート番号。既定は 5432。空の値は既定のポートになる |
| `dbname` / `database` | データベース名 |
| `user` / `password` | ユーザー名とパスワード |
| `application_name` | サーバーに通知するアプリケーション名 |
| `options` | 起動時のコマンドラインオプション (`-c search_path=app` など) |
| `connect_timeout` | 接続確立のタイムアウト (秒)。既定は 10。ソケットの接続から認証と接続先の属性検証の完了までを通して数える。`0` (無期限) は指定できない |
| `sslmode` | `verify-full` (既定) / `verify-ca` / `require` / `disable` |
| `sslrootcert` / `sslcert` / `sslkey` | CA 証明書、クライアント証明書、クライアント秘密鍵のファイルパス |
| `sslsni` | SNI を送るか (`1` は送る、`0` は送らない)。既定は `1` |
| `ssl_min_protocol_version` / `ssl_max_protocol_version` | `TLSv1.2` / `TLSv1.3`。既定の最小は `TLSv1.2` |
| `channel_binding` | SCRAM 認証でチャネルバインディングを使う方針 (`disable` / `prefer` / `require`)。既定は `prefer` |
| `require_auth` | サーバーに要求する認証方式 (`scram-sha-256`、`oauth`、`none` などと `!` による否定指定)。空の場合はすべての方式を許可する |
| `target_session_attrs` | 接続先の属性 (`any` / `read-write` / `read-only` / `primary` / `standby` / `prefer-standby`)。名前解決で複数のアドレスが見つかる場合は指定が必要 |
| `keepalives` | TCP キープアライブを使うか (`0` は使わない)。既定は使う |
| `keepalives_idle` / `keepalives_interval` | キープアライブの無通信時間と再送間隔 (秒)。`0` は OS の既定値 |
| `keepalives_count` | 切断と判断するまでに失ってよいキープアライブの数。`0` は OS の既定値 |
| `tcp_user_timeout` | 送信データの確認応答を待つ上限 (ミリ秒)。`0` は OS の既定値。Linux と Android のみ |

認証方式の要件は libpq と同じ方式名を受け付けますが、この実装が実際に完了できるのは SCRAM-SHA-256、検証済み TLS での OAUTHBEARER、ローカル開発接続での平文パスワード、認証省略だけです。それ以外の方式だけを要求する設定では接続は失敗します。

ホスト名が複数のアドレスに解決される場合は、解決された順に接続を試みます。到達できないアドレスと、接続の期限内に認証まで完了しないアドレスは飛ばして次を試します。期限はアドレスごとに数え直します。サーバーが認証の失敗などを返した場合は、ほかのアドレスを試さずにそのエラーを返します。複数のアドレスが見つかる場合は、次に説明する接続先の属性を指定しなければ接続を拒否します。

パスワードを使う認証を求められたときにパスワードが空の場合は、サーバーへ送らずにエラーを返します。

### 接続先の属性

名前解決で複数のアドレスが見つかる場合は、フォールバック先の属性を検証するため、値を明示しなければ接続を拒否します。`localhost` のように IPv4 と IPv6 の両方に解決される名前も対象です。アドレスが 1 つだけなら未指定でも接続できます。

書き込み可能なサーバーだけを使う例です。

```rust
use shiguredo_tokio_postgres::connection::ConnectOptions;

let options = ConnectOptions::from_conninfo(
    "host=db.example.com dbname=mydb user=app sslmode=verify-full \
     target_session_attrs=read-write",
)
.expect("接続文字列の解析に失敗しました");
```

`read-write` は書き込み可能なサーバーだけを使い、`read-only` は読み取り専用のサーバーだけを使います。`primary` と `standby` はプライマリとスタンバイを限定し、`prefer-standby` はスタンバイを優先して、見つからなければほかのサーバーを使います。`any` は属性を検証せず、最初に接続できた候補を使います。条件に合わない候補は破棄して次を試します。

### プリペアドステートメント

同じ SQL を繰り返す場合は、接続ごとにステートメントをキャッシュします。一度だけの SQL ではキャッシュを使わずに実行する方法もあります。

```rust
use shiguredo_tokio_postgres::connection::{ConnectOptions, Connection};
use shiguredo_tokio_postgres::converters::Value;

#[tokio::main]
async fn main() {
    let options = ConnectOptions::from_url(
        "postgres://postgres:password@127.0.0.1:5432/mydb?sslmode=disable",
    )
    .expect("接続文字列の解析に失敗しました");
    let mut conn = Connection::connect(options).await.expect("接続に失敗しました");

    // ステートメントキャッシュ: 同じ SQL は 2 回目以降に再パースされない
    conn.execute("SELECT $1::int", &[Value::Int4(1)], false)
        .await
        .expect("クエリの実行に失敗しました");

    // 一度だけの SQL はキャッシュを使わずに実行する
    conn.execute_uncached("SELECT 1", &[], false)
        .await
        .expect("クエリの実行に失敗しました");

    // 明示的な準備と実行
    let statement = conn.prepare("SELECT $1::int + $2::int").await.expect("プリペアドステートメントの準備に失敗しました");
    conn.execute_prepared(&statement, &[Value::Int4(1), Value::Int4(2)], false)
        .await
        .expect("クエリの実行に失敗しました");
    conn.deallocate(&statement).await.expect("準備済みの文を解放できません");
}
```

### 行の逐次取得

大量の行を少しずつ処理する場合は、結果を逐次取得します。読み取りを途中でやめる場合は、残りの行を破棄してから次のクエリを実行します。

```rust
conn.execute_uncached("SELECT n FROM generate_series(1, $1::int) AS n", &[Value::Int4(100_000)], true)
    .await?;
while let Some(row) = conn.next_row().await? {
    let n: i32 = row.get_by_name("n")?;
    println!("{n}");
}
// 読み取りを途中でやめる場合は、次のクエリの前に残りの行を破棄する
// conn.finish_rows().await?;
```

### 行と型付きの値

列の値は、列番号または列名を指定して Rust の型として取り出せます。NULL を含む列も扱えます。

```rust
use shiguredo_tokio_postgres::connection::{ConnectOptions, Connection};
use shiguredo_tokio_postgres::converters::{IpNetwork, Value};
use shiguredo_tokio_postgres::datetime::{Interval, Timestamptz};

#[tokio::main]
async fn main() {
    let options = ConnectOptions::from_url(
        "postgres://postgres:password@127.0.0.1:5432/mydb?sslmode=disable",
    )
    .expect("接続文字列の解析に失敗しました");
    let mut conn = Connection::connect(options).await.expect("接続に失敗しました");

    let rows = conn
        .query_all(
            "SELECT id, name, nickname, tags, client_addr, session_timeout, created_at \
             FROM users WHERE age > $1",
            &[Value::Int4(20)],
        )
        .await
        .expect("クエリの実行に失敗しました");
    for row in &rows {
        let id: i32 = row.get_by_name("id").expect("id を取得できません");
        let name: String = row.get_by_name("name").expect("name を取得できません");
        // NULL を許す列は get_opt / get_opt_by_name で Option として取り出す
        let nickname: Option<String> = row
            .get_opt_by_name("nickname")
            .expect("nickname を取得できません");
        // 配列は Vec<T>、NULL を含みうる配列は Vec<Option<T>> で取り出す
        let tags: Vec<Option<String>> = row.get_by_name("tags").expect("tags を取得できません");
        let client_addr: IpNetwork = row
            .get_by_name("client_addr")
            .expect("client_addr を取得できません");
        let session_timeout: Interval = row
            .get_by_name("session_timeout")
            .expect("session_timeout を取得できません");
        let created_at: Timestamptz = row
            .get_by_name("created_at")
            .expect("created_at を取得できません");
        println!(
            "{id} {name} {nickname:?} {tags:?} {client_addr:?} {session_timeout:?} {created_at:?}"
        );
    }
}
```

変換できない値はテキストのまま返ります。パラメーターはテキスト形式で送るため、型はクエリの文脈で決まります。

| PostgreSQL の型 | `Value` | 取り出せる Rust の型 |
| --- | --- | --- |
| `boolean` | `Bool` | `bool` |
| `smallint` | `Int2` | `i16` / `i32` / `i64` |
| `integer` | `Int4` | `i32` / `i64` |
| `bigint` | `Int8` | `i64` |
| `real` | `Float4` | `f32` / `f64` |
| `double precision` | `Float8` | `f64` |
| `numeric` | `Numeric` (文字列) | `String` |
| `text` / `varchar` / `char` / `name` | `Text` | `String` |
| `bytea` | `Bytes` | `Vec<u8>` |
| `oid` | `Oid` | `u32` / `u64` |
| `oid8` (PostgreSQL 19 以降) | `Oid8` | `u64` |
| `uuid` | `Uuid` | `u128` |
| `json` / `jsonb` | `Json` (文字列) | `String` |
| `date` / `time` / `timestamp` / `timestamptz` | `Date` / `Time` / `Timestamp` / `Timestamptz` | `datetime` モジュールの同名の型 |
| `interval` | `Interval` | `datetime::Interval` |
| `inet` | `Inet` | `converters::IpNetwork`、ホストアドレスは `IpAddr` でも取り出せる |
| `cidr` | `Cidr` | `converters::IpNetwork` |
| `macaddr` / `macaddr8` | `MacAddr` / `MacAddr8` | `[u8; 6]` / `[u8; 8]` |
| 配列 | `Array` | `Vec<T>` / `Vec<Option<T>>` (多次元は入れ子の `Vec`) |
| それ以外 | `Text` | `String` |

### トランザクション

```rust
use shiguredo_tokio_postgres::connection::{ConnectOptions, Connection};
use shiguredo_tokio_postgres::converters::Value;

#[tokio::main]
async fn main() {
    let options = ConnectOptions::from_url(
        "postgres://postgres:password@127.0.0.1:5432/mydb?sslmode=disable",
    )
    .expect("接続文字列の解析に失敗しました");
    let mut conn = Connection::connect(options).await.expect("接続に失敗しました");

    let mut tx = conn.begin().await.expect("トランザクションの開始に失敗しました");
    tx.execute(
        "INSERT INTO users (name) VALUES ($1)",
        &[Value::Text("alice".to_string())],
    )
    .await
    .expect("クエリの実行に失敗しました");
    // エラー時は tx.rollback() を呼ぶ。commit / rollback せずに破棄した場合は、
    // その接続で次の要求を送る前に自動的にロールバックされる
    tx.commit().await.expect("コミットに失敗しました");

    // セーブポイント
    let mut tx = conn.begin().await.expect("トランザクションの開始に失敗しました");
    tx.execute("UPDATE users SET name = 'bob'", &[]).await.expect("クエリの実行に失敗しました");
    tx.savepoint("sp1").await.expect("セーブポイントの作成に失敗しました");
    tx.execute("DELETE FROM users", &[]).await.expect("クエリの実行に失敗しました");
    tx.rollback_to_savepoint("sp1").await.expect("セーブポイントへのロールバックに失敗しました");
    tx.commit().await.expect("コミットに失敗しました");
}
```

### バッチクエリ

複数のステートメントを 1 往復で送信します。

```rust
use shiguredo_tokio_postgres::batch::Batch;
use shiguredo_tokio_postgres::connection::{ConnectOptions, Connection};
use shiguredo_tokio_postgres::converters::Value;

#[tokio::main]
async fn main() {
    let options = ConnectOptions::from_url(
        "postgres://postgres:password@127.0.0.1:5432/mydb?sslmode=disable",
    )
    .expect("接続文字列の解析に失敗しました");
    let mut conn = Connection::connect(options).await.expect("接続に失敗しました");

    let mut batch = Batch::new();
    batch.append("INSERT INTO users (name) VALUES ($1)", &[Value::Text("a".to_string())]);
    batch.append("INSERT INTO users (name) VALUES ($1)", &[Value::Text("b".to_string())]);
    batch.append("SELECT COUNT(*) FROM users", &[]);

    // ステートメントごとの結果 (影響行数またはエラー) が返る
    let results = conn.batch_execute(batch).await.expect("バッチの実行に失敗しました");
    for result in results {
        match result {
            Ok(affected) => println!("affected rows: {affected}"),
            Err(error) => println!("statement failed: {error}"),
        }
    }
}
```

バッチは最後に 1 回だけ同期するため、明示的なトランザクションの外では 1 つの暗黙のトランザクションとして実行されます。
結果のどれかがエラーなら、成功として返ったステートメントの変更も含めて取り消されます。
エラーになったステートメントより後ろはサーバーで実行されず、未実行を表すエラーが入ります。
遅延制約の違反のようにコミット時に起きたエラーは、最後のステートメントの結果に入ります。

### COPY

```rust
use shiguredo_tokio_postgres::connection::{ConnectOptions, Connection};

#[tokio::main]
async fn main() {
    let options = ConnectOptions::from_url(
        "postgres://postgres:password@127.0.0.1:5432/mydb?sslmode=disable",
    )
    .expect("接続文字列の解析に失敗しました");
    let mut conn = Connection::connect(options).await.expect("接続に失敗しました");

    // CopyIn
    conn.copy_in(
        "COPY users (name) FROM STDIN",
        b"alice\nbob\ncherry\n",
    )
    .await
    .expect("COPY の実行に失敗しました");

    // CopyOut
    let data = conn
        .copy_out("COPY users (name) TO STDOUT")
        .await
        .expect("COPY の実行に失敗しました");
    print!("{}", String::from_utf8_lossy(&data));
}
```

大量のデータを少しずつ送る場合は、COPY 入力のまま複数回に分けて送ります。読み取りも同様に分割できます。入力の途中でやめる場合は、サーバーへ中止理由を送り、応答と同期を回収します。

```rust
// 入力を分割して送る
conn.copy_in_begin("COPY users (name) FROM STDIN").await?;
conn.send_copy_data(b"alice\n").await?;
conn.send_copy_data(b"bob\n").await?;
conn.send_copy_done().await?;
let affected = conn.finish_copy_in().await?;

// 出力を分割して読む
conn.copy_out_begin("COPY users (name) TO STDOUT").await?;
while let Some(chunk) = conn.read_copy_out_data().await? {
    print!("{}", String::from_utf8_lossy(&chunk));
}
let affected = conn.finish_copy_out().await?;

// 出力を途中でやめる場合は、キャンセルを要求してからエラーになるまで読み続ける
```

表名・列名・行データから COPY を組み立てる場合は、識別子の引用と値の変換を行ってくれる API を使います。

```rust
use shiguredo_tokio_postgres::converters::Value;
use shiguredo_tokio_postgres::copy_from::copy_from_rows;

let rows = vec![
    vec![Value::Int4(1), Value::Text("alice".to_string())],
    vec![Value::Int4(2), Value::Null],
];
let affected = copy_from_rows(
    &mut conn,
    &["public", "users"],
    &["id", "name"],
    &rows,
)
.await?;

// 行を都度生成する場合は copy_from_with を使う
```

### LISTEN / NOTIFY

```rust
use shiguredo_tokio_postgres::connection::{ConnectOptions, Connection};

#[tokio::main]
async fn main() {
    let options = ConnectOptions::from_url(
        "postgres://postgres:password@127.0.0.1:5432/mydb?sslmode=disable",
    )
    .expect("接続文字列の解析に失敗しました");
    let mut conn = Connection::connect(options).await.expect("接続に失敗しました");

    conn.query("LISTEN channel_name", false).await.expect("クエリの実行に失敗しました");

    // 通知を待つ (事前に別の接続から NOTIFY を送っておく)
    let notification = conn.next_notification().await.expect("通知の取得に失敗しました");
    println!("channel={} payload={}", notification.channel, notification.payload);
}
```

### クエリタイムアウト

タイムアウトするとサーバーにキャンセル要求を送ります。

```rust
use shiguredo_tokio_postgres::connection::{ConnectOptions, Connection};
use std::time::Duration;

#[tokio::main]
async fn main() {
    let options = ConnectOptions::from_url(
        "postgres://postgres:password@127.0.0.1:5432/mydb?sslmode=disable",
    )
    .expect("接続文字列の解析に失敗しました");
    let mut conn = Connection::connect(options).await.expect("接続に失敗しました");

    let result = conn
        .query_with_timeout("SELECT pg_sleep(10)", false, Duration::from_secs(1))
        .await;
    assert!(result.is_err());

    // 回復できた接続だけを再利用する。
    if conn.is_open() && !conn.is_busy() {
        conn.ping().await.expect("Ping に失敗しました");
    }
}
```

### TLS とクライアント証明書

既定では、OS の証明書ストアで証明書の信頼チェーンと接続先の名前を検証します。
CA やクライアント証明書、秘密鍵は接続設定で指定します。

```rust
use shiguredo_tokio_postgres::connection::{ConnectOptions, Connection};

#[tokio::main]
async fn main() {
    let options = ConnectOptions::from_conninfo(
        "host=db.example.com dbname=mydb user=app \
         sslrootcert=/etc/tokio-postgres/ca.pem sslcert=/etc/tokio-postgres/client.pem \
         sslkey=/etc/tokio-postgres/client.key target_session_attrs=read-write",
    )
    .expect("接続文字列の解析に失敗しました");
    let mut conn = Connection::connect(options).await.expect("接続に失敗しました");
    conn.ping().await.expect("Ping に失敗しました");
}
```

| `sslmode` | 検証の内容 |
| --- | --- |
| `verify-full` (既定) | 証明書の信頼チェーンと接続先の名前を検証する。`sslrootcert` がなければ OS の証明書ストアを使う (`sslrootcert=system` と同じ) |
| `verify-ca` | 信頼チェーンだけを検証する。`sslrootcert` に CA のファイルを指定する必要がある。OS の証明書ストアは使えない |
| `require` | TLS を必須とする。`sslrootcert` を指定した場合だけ信頼チェーンを検証する |
| `disable` | 平文で接続する。通信は暗号化されず、接続先の身元も検証しない |

平文接続は明示指定です。ローカル以外のホストへ接続する場合は、信頼できる開発用ネットワークと開発専用の資格情報に限って使ってください。ローカル以外への平文接続では、接続時に警告ログを出します。

- TLS の接続に失敗しても、平文には切り替えません
- 秘密鍵は PEM または DER の PKCS#8、PKCS#1 (RSA)、SEC1 (EC) を受け付けます。暗号化された鍵には対応しません
- 秘密鍵のファイルは通常ファイルにしてください (シンボリックリンクはたどります)。権限は `0600` 以下、所有者が root の場合は `0640` 以下でなければ、TLS のハンドシェイクを始める前に拒否します (libpq と同じ規則)
- サーバー証明書には subjectAltName が必要です。接続先の名前を検証するモードでは CN だけの証明書を受け付けません
- TLS の ALPN で `postgresql` を申し出ます。別のプロトコルだけを話す TLS サーバーとはハンドシェイクが成立しません

### チャネルバインディングと認証方式の要件

TLS のサーバー証明書に SCRAM 認証を結び付けるチャネルバインディングを利用できます。
TLS 接続でサーバーが対応していれば既定で使い、使えることを必須にすることもできます。
OAuth 認証ではチャネルバインディングを使えないため、必須にすると OAuth 接続は失敗します。

サーバーに要求する認証方式も指定できます。認証を必須にする場合は、許可する方式を明示するか、認証省略を禁止します。
禁止する方式だけを指定する書き方では、認証を省略したサーバーを許可することに注意してください。
要件を省略した場合は、従来どおりすべての認証方式を許可します。

```rust
use shiguredo_tokio_postgres::connection::{ConnectOptions, Connection};

#[tokio::main]
async fn main() {
    let options = ConnectOptions::from_conninfo(
        // TLS 接続で SCRAM-SHA-256-PLUS を必須にし、認証方式は SCRAM に限定する
        "host=db.example.com dbname=mydb user=app sslmode=verify-full \
         channel_binding=require require_auth=scram-sha-256 \
         target_session_attrs=read-write",
    )
    .expect("接続文字列の解析に失敗しました");
    let mut conn = Connection::connect(options).await.expect("接続に失敗しました");
    conn.ping().await.expect("Ping に失敗しました");
}
```

### OAuth 認証

PostgreSQL 18 以降の OAuth 認証に対応しています。トークンの取得は利用者が行います。

```rust
use shiguredo_tokio_postgres::connection::{ConnectOptions, Connection};

#[tokio::main]
async fn main() {
    // 静的なトークンで接続する場合。
    let options = ConnectOptions {
        oauth_token: Some("access-token".to_string()),
        ..ConnectOptions::from_url(
            "postgres://user@db.example.com/mydb?sslmode=verify-full&target_session_attrs=read-write",
        )
            .expect("接続文字列の解析に失敗しました")
    };
    let mut conn = Connection::connect(options).await.expect("接続に失敗しました");
    conn.close().await.expect("接続のクローズに失敗しました");

    // トークンプロバイダ付きで接続する場合。
    // トークンが拒否されたときに新しいトークンを取得して再接続する。
    let options = ConnectOptions {
        oauth_token: Some("initial-token".to_string()),
        ..ConnectOptions::from_url(
            "postgres://user@db.example.com/mydb?sslmode=verify-full&target_session_attrs=read-write",
        )
            .expect("接続文字列の解析に失敗しました")
    };
    let mut conn = Connection::connect_with_oauth(options, || {
        // ここで OAuth 2.0 / OIDC フロー (リフレッシュ等) を行い、
        // 新しいアクセストークンを返す。
        async { Ok("new-access-token".to_string()) }
    })
    .await
    .expect("OAuth 接続に失敗しました");
    conn.close().await.expect("接続のクローズに失敗しました");
}
```

### 非同期並列クエリ

```rust
use shiguredo_tokio_postgres::connection::{ConnectOptions, Connection, SslMode};
use shiguredo_tokio_postgres::cursor::Cursor;

#[tokio::main]
async fn main() {
    let options = ConnectOptions {
        host: "127.0.0.1".to_string(),
        port: 5432,
        user: "postgres".to_string(),
        password: b"password".to_vec(),
        database: Some("mydb".to_string()),
        ssl_mode: SslMode::Disabled,
        ..Default::default()
    };

    // 複数の接続を並列に確立してクエリを実行する
    let handles: Vec<_> = (0..4)
        .map(|i| {
            let opts = options.clone();
            tokio::spawn(async move {
                let mut conn = Connection::connect(opts).await.expect("接続に失敗しました");
                let mut cursor = Cursor::new(&mut conn);
                cursor
                    .query(&format!("SELECT {} AS num", i))
                    .await
                    .expect("クエリの実行に失敗しました");
                let rows = cursor.fetch_all().expect("結果の取得に失敗しました");
                rows[0][0].clone()
            })
        })
        .collect();

    for handle in handles {
        println!("{:?}", handle.await.expect("タスクの実行に失敗しました"));
    }
}
```

### コネクションプール

接続をプールして複数のタスクで共有できます。既定では、接続を返却するたびにセッションを初期化し、変更した設定、一時テーブル、通知の登録、準備した文を次の利用者へ持ち越しません。

性能を優先し、セッション状態を共有してよい場合だけ初期化を省略します。省略した場合も未完了のトランザクションはロールバックし、前の利用者の結果と NOTICE は捨てます。通知は、初期化しない場合に限り登録と一緒に次の利用者へ渡ります。

最大接続数の空きを待たずに取得する方法もあります。その場合、アイドル状態が長い接続でも生存確認は行いません。マネージャへの問い合わせと貸出前の検証は待ちます。生存確認を含めて取得する場合は、通常の取得を使うか貸出前の検証フックを設定します。

```rust
use shiguredo_tokio_postgres::connection::{ConnectOptions, SslMode};
use shiguredo_tokio_postgres::cursor::Cursor;
use shiguredo_tokio_postgres::pool::{Pool, PoolConfig, RecyclingMethod};

#[tokio::main]
async fn main() {
    let options = ConnectOptions {
        host: "127.0.0.1".to_string(),
        port: 5432,
        user: "postgres".to_string(),
        password: b"password".to_vec(),
        database: Some("mydb".to_string()),
        ssl_mode: SslMode::Disabled,
        ..Default::default()
    };

    let config = PoolConfig {
        max_size: 10,
        min_idle: 2,
        // セッション状態を次の利用者へ残す場合は RecyclingMethod::Fast を指定する
        recycling: RecyclingMethod::Clean,
        ..Default::default()
    };

    let pool = Pool::start(options, config)
        .await
        .expect("プールの生成に失敗しました");

    // 複数タスクからプールを共有する
    let mut handles = Vec::new();
    for i in 0..8 {
        let pool = pool.clone();
        handles.push(tokio::spawn(async move {
            // acquire で接続を借りる。drop で自動的に返却される
            let mut pooled = pool
                .acquire()
                .await
                .expect("接続の取得に失敗しました");
            let mut cursor = Cursor::new(pooled.connection_mut());
            cursor
                .query(&format!("SELECT {} AS task_id", i))
                .await
                .expect("SELECT の実行に失敗しました");
            let rows = cursor.fetch_all().expect("結果取得に失敗しました");
            rows[0][0].clone()
        }));
    }

    for handle in handles {
        println!("{:?}", handle.await.expect("タスクの実行に失敗しました"));
    }

    pool.close().await.expect("プールの停止に失敗しました");
}
```

空きを待たずに取得する例です。

```rust
let pooled = pool
    .try_acquire()
    .await
    .expect("空き接続の取得に失敗しました")
    .expect("空き接続がありません");
```

接続確立後に 1 回だけ実行する処理をフックとして登録できます。
フックは非同期関数で、エラーを返した接続は破棄されます。
サーバーの確認や、接続ごとに固定したい変換の登録など、セッション状態に依存しない初期化に使います。

```rust
use shiguredo_tokio_postgres::error::Error;
use shiguredo_tokio_postgres::pool::PoolConfig;

let config = PoolConfig::default().with_after_connect(|conn| {
    Box::pin(async move {
        // 読み取り専用のスタンバイにつながった接続は使わない。
        let row = conn.query_one("SELECT pg_is_in_recovery()", &[]).await?;
        if row.get::<bool>(0)? {
            return Err(Error::operational("Connected to a standby server"));
        }
        Ok(())
    })
});
```

既定の設定では、接続を返却するたびにセッションが初期化されるため、フックの中で設定した値や作った一時テーブルは最初の返却で消えます。接続後も残すべき設定は、起動パラメーターで指定してください。

```rust
use shiguredo_tokio_postgres::connection::ConnectOptions;

let options = ConnectOptions {
    runtime_params: vec![("search_path".to_string(), "app, public".to_string())],
    ..ConnectOptions::from_url("postgres://app@db.example.com/mydb")
        .expect("接続文字列の解析に失敗しました")
};
```

貸出前の検証や返却後の後始末もフックで登録できます。貸出前の検証でエラーを返した接続は破棄され、別の接続で取得をやり直します。独自の非同期処理でセッションを初期化する方法もあります。

```rust
use std::sync::Arc;
use shiguredo_tokio_postgres::pool::{PoolConfig, RecyclingMethod};

let config = PoolConfig::default()
    .with_on_acquire(|conn| {
        Box::pin(async move {
            // 貸出前の検証。エラーなら接続を破棄して取得をやり直す
            conn.ping().await
        })
    })
    .with_after_release(|conn| {
        Box::pin(async move {
            // 返却後の後始末
            Ok(())
        })
    });

let config = PoolConfig {
    recycling: RecyclingMethod::Custom(Arc::new(|conn| {
        Box::pin(async move {
            // 独自の非同期処理でセッションを初期化する
            // フックの後にサーバー側のプリペアドステートメントが解放される
            Ok(())
        })
    })),
    ..PoolConfig::default()
};
```

## ライセンス

Apache License 2.0

```text
Copyright 2026 Shiguredo Inc.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
```
