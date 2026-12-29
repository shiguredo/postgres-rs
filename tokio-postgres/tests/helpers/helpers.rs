// Copyright 2026, Shiguredo Inc.
// SPDX-License-Identifier: Apache-2.0

//! PostgreSQL 統合テスト用のヘルパー。

#![expect(
    clippy::panic,
    reason = "テスト用コンテナの起動と接続の失敗はテストの失敗として扱う"
)]

use shiguredo_container::core::IntoContainerPort;
use shiguredo_container::core::wait::LogWaitStrategy;
use shiguredo_container::{
    AsyncRunner, ContainerAsync, ContainerRequest, GenericImage, ImageExt, WaitFor,
};
use shiguredo_tokio_postgres::connection::{
    ConnectOptions, Connection, SslMode, TargetSessionAttrs,
};
use shiguredo_tokio_postgres::converters::Value;
use shiguredo_tokio_postgres::pool::{Pool, PoolConfig};
use std::time::Duration;

/// tracing subscriber を一度だけ初期化する。
pub fn init_tracing() {
    let _ = tracing_subscriber::fmt::try_init();
}

/// テスト対象の PostgreSQL バージョン。
///
/// 環境変数 `POSTGRES_VERSION` で指定する (デフォルトは照合基準の 19)。
/// CI では matrix で 19 / 18 / 17 / 16 を切り替えて実行する。
pub fn postgres_version() -> String {
    std::env::var("POSTGRES_VERSION").unwrap_or_else(|_| "19".to_string())
}

/// PostgreSQL のメジャーバージョン番号を取り出す。
///
/// `19` や `19.0` のようなタグから先頭の数字だけを取り出す。
/// イメージ内のディレクトリ名 (`/usr/lib/postgresql/<major>/bin`) に使う。
fn postgres_major(version: &str) -> String {
    version.chars().take_while(|c| c.is_ascii_digit()).collect()
}

/// PostgreSQL コンテナのイメージを組み立てる。
fn postgres_image(version: &str) -> ContainerRequest<GenericImage> {
    GenericImage::new("postgres", version)
        .with_exposed_port(5432.tcp())
        // 同じ行を initdb の一時サーバーと本番サーバーの両方が出力する。
        // 一時サーバーは TCP で待ち受けないため、本番サーバーの 2 回目まで待つ。
        // どちらのストリームに出るかはコンテナランタイムによって異なるため、
        // stdout と stderr を合わせて数える。
        .with_ready_conditions(vec![WaitFor::log(
            LogWaitStrategy::stdout_or_stderr("database system is ready to accept connections")
                .with_times(2),
        )])
        // Apple Container はイメージの ENV を継承しないため、
        // データディレクトリと PATH を明示的に指定する。
        .with_env_var("PGDATA", "/var/lib/postgresql/data")
        .with_env_var(
            "PATH",
            format!(
                "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin:/usr/lib/postgresql/{}/bin",
                postgres_major(version)
            ),
        )
}

/// 環境変数で指定された外部 PostgreSQL の接続オプションを組み立てる。
///
/// `POSTGRES_TEST_HOST` が設定されている場合はコンテナを起動せず、
/// 同じホストの PostgreSQL を使ってテストする。ポートは
/// `POSTGRES_TEST_PORT`、ユーザーは `POSTGRES_TEST_USER`、パスワードは
/// `POSTGRES_TEST_PASSWORD`、データベースは `POSTGRES_TEST_DB` で指定する。
/// 平文接続と平文パスワードの制約に従うため、ローカルの接続先だけを受け付ける。
/// サーバーバージョンを検証するテストでは `POSTGRES_VERSION` も実際の
/// メジャーバージョンに合わせる。
fn external_postgres_options() -> Option<ConnectOptions> {
    let host = std::env::var("POSTGRES_TEST_HOST").ok()?;
    assert!(
        matches!(host.as_str(), "localhost" | "127.0.0.1" | "::1") || host.starts_with('/'),
        "外部 PostgreSQL のテストはローカルの接続先に限ります"
    );
    let port = std::env::var("POSTGRES_TEST_PORT")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(5432);
    let user = std::env::var("POSTGRES_TEST_USER").unwrap_or_else(|_| "postgres".to_string());
    let password =
        std::env::var("POSTGRES_TEST_PASSWORD").unwrap_or_else(|_| "password".to_string());
    let database = std::env::var("POSTGRES_TEST_DB").unwrap_or_else(|_| "test".to_string());
    Some(ConnectOptions {
        host,
        port,
        user,
        password: password.into_bytes(),
        database: Some(database),
        // 応答しない接続でテストが長く止まらないよう、認証タイムアウトを短くする。
        connect_timeout: Duration::from_secs(5),
        ssl_mode: SslMode::Disabled,
        target_session_attrs: Some(TargetSessionAttrs::Any),
        ..Default::default()
    })
}

/// テスト用 PostgreSQL に接続するための接続オプションを組み立てる。
///
/// 環境変数 `POSTGRES_TEST_HOST` があれば外部 PostgreSQL を使い、
/// なければ PostgreSQL コンテナを起動する。戻り値の 2 番目はコンテナを
/// テストの間だけ保持するためのもので、外部 PostgreSQL の場合は `None` になる。
pub async fn build_postgres_options() -> (ConnectOptions, Option<ContainerAsync<GenericImage>>) {
    if let Some(options) = external_postgres_options() {
        return (options, None);
    }
    let version = postgres_version();
    let node = postgres_image(&version)
        .with_env_var("POSTGRES_PASSWORD", "password")
        .with_env_var("POSTGRES_DB", "test")
        .start()
        .await
        .unwrap_or_else(|e| panic!("PostgreSQL {} コンテナの起動に失敗しました: {}", version, e));

    // ローカルのポート転送だけを使う。リモートのコンテナ環境には平文で接続しない。
    let host = node
        .get_host()
        .await
        .expect("コンテナのホストを取得できません")
        .to_string();
    assert!(
        matches!(host.as_str(), "localhost" | "127.0.0.1"),
        "テストにはローカルのポート転送が必要です"
    );
    let port = node
        .get_host_port_ipv4(5432)
        .await
        .expect("転送ポートを取得できません");

    let options = ConnectOptions {
        host,
        port,
        user: "postgres".to_string(),
        password: b"password".to_vec(),
        database: Some("test".to_string()),
        // 応答しない接続でテストが長く止まらないよう、認証タイムアウトを短くする。
        connect_timeout: Duration::from_secs(5),
        ssl_mode: SslMode::Disabled,
        target_session_attrs: Some(TargetSessionAttrs::Any),
        ..Default::default()
    };
    (options, Some(node))
}

/// PostgreSQL に接続する。
///
/// テスト用 PostgreSQL は接続可能になってから返るため、リトライしない。
pub async fn connect(options: &ConnectOptions) -> Connection {
    Connection::connect(options.clone())
        .await
        .unwrap_or_else(|e| {
            panic!(
                "PostgreSQL ({}:{}) への接続に失敗しました: {e}",
                options.host, options.port
            )
        })
}

/// プールを起動する。
///
/// コンテナは本番サーバーの起動まで待ってから返るため、リトライしない。
pub async fn start_pool(options: &ConnectOptions, config: PoolConfig) -> Pool {
    Pool::start(options.clone(), config)
        .await
        .unwrap_or_else(|e| panic!("プールの起動に失敗しました: {e}"))
}

/// 指定したバックエンドが、期限までにサーバーから消えるのを待つ。
///
/// `observer` には対象とは別の接続を渡す。サーバーがバックエンドを終了させるのは
/// 切断やキャンセルを処理した後なので、期限付きで繰り返し確認する。
pub async fn wait_for_backend_exit(observer: &mut Connection, pid: u32, limit: Duration) {
    let pid = i32::try_from(pid).expect("バックエンド PID が範囲外です");
    let deadline = std::time::Instant::now() + limit;
    loop {
        let row = observer
            .query_one(
                "SELECT COUNT(*) FROM pg_stat_activity WHERE pid = $1",
                &[Value::Int4(pid)],
            )
            .await
            .expect("pg_stat_activity の参照に失敗しました");
        if row.get::<i64>(0).expect("件数を取得できません") == 0 {
            return;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "バックエンド {pid} が {limit:?} 経ってもサーバーに残っています"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// 指定したバックエンドが、指定した SQL を実行中かどうかを返す。
pub async fn backend_is_running(observer: &mut Connection, pid: u32, sql: &str) -> bool {
    let pid = i32::try_from(pid).expect("バックエンド PID が範囲外です");
    let row = observer
        .query_one(
            "SELECT EXISTS (SELECT 1 FROM pg_stat_activity \
             WHERE pid = $1 AND state = 'active' AND query = $2)",
            &[Value::Int4(pid), Value::Text(sql.to_string())],
        )
        .await
        .expect("pg_stat_activity の参照に失敗しました");
    row.get::<bool>(0).expect("実行状態を取得できません")
}

/// テーブルを作成する。
pub async fn create_test_table(conn: &mut Connection) {
    conn.query("DROP TABLE IF EXISTS test_items", false)
        .await
        .expect("DROP TABLE の実行に失敗しました");
    conn.query(
        "CREATE TABLE test_items (
            id SERIAL PRIMARY KEY,
            name TEXT NOT NULL,
            quantity INTEGER NOT NULL DEFAULT 0
        )",
        false,
    )
    .await
    .expect("CREATE TABLE の実行に失敗しました");
}
