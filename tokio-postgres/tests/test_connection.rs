// Copyright 2026, Shiguredo Inc.
// SPDX-License-Identifier: Apache-2.0

//! connection モジュールの統合テスト。
//!
//! コンテナ上の PostgreSQL に対して、起動パラメーター、型指定付きクエリ、
//! バッチの結果セット取得、時間切れとキャンセル、通知待ち中の切断、
//! キャッシュ済みの文の失効を検証する。

// このテストバイナリでは一部のヘルパーだけを使うため、
// 残りのヘルパーが未使用になることを想定する。
#[expect(dead_code)]
#[path = "helpers/helpers.rs"]
mod helpers;

use shiguredo_tokio_postgres::batch::Batch;
use shiguredo_tokio_postgres::connection::Connection;
use shiguredo_tokio_postgres::constants::oid;
use shiguredo_tokio_postgres::converters::Value;
use std::time::{Duration, Instant};

/// 起動パラメーターがスタートアップメッセージで送られることを確認する。
#[tokio::test]
async fn test_runtime_params_are_sent_in_startup() {
    helpers::init_tracing();
    let (mut options, _node) = helpers::build_postgres_options().await;
    options.runtime_params = vec![
        ("search_path".to_string(), "pg_catalog".to_string()),
        ("statement_timeout".to_string(), "1234ms".to_string()),
    ];
    let mut conn = helpers::connect(&options).await;

    let row = conn
        .query_one(
            "SELECT current_setting('search_path'), current_setting('statement_timeout')",
            &[],
        )
        .await
        .expect("設定値の取得に失敗しました");
    assert_eq!(
        row.get::<String>(0).expect("search_path を取得できません"),
        "pg_catalog",
        "search_path が起動パラメーターの値と一致しません"
    );
    assert_eq!(
        row.get::<String>(1)
            .expect("statement_timeout を取得できません"),
        "1234ms",
        "statement_timeout が起動パラメーターの値と一致しません"
    );
}

/// options の `-c` 指定が反映され、固定の client_encoding と DateStyle は変わらないことを確認する。
#[tokio::test]
async fn test_options_are_applied_before_runtime_params() {
    helpers::init_tracing();
    let (mut options, _node) = helpers::build_postgres_options().await;
    // サーバーは options を起動パラメーターより先に処理するため、search_path は
    // runtime_params の値が残り、client_encoding と DateStyle は固定値が残る。
    options.options = Some(
        "-c search_path=public -c statement_timeout=4321ms -c client_encoding=LATIN1 -c DateStyle=German"
            .to_string(),
    );
    options.runtime_params = vec![("search_path".to_string(), "pg_catalog".to_string())];
    let mut conn = helpers::connect(&options).await;

    let row = conn
        .query_one(
            "SELECT current_setting('search_path'), current_setting('statement_timeout'), \
             current_setting('client_encoding'), current_setting('DateStyle')",
            &[],
        )
        .await
        .expect("設定値の取得に失敗しました");
    assert_eq!(
        row.get::<String>(0).expect("search_path を取得できません"),
        "pg_catalog",
        "search_path に runtime_params の値が残っていません"
    );
    assert_eq!(
        row.get::<String>(1)
            .expect("statement_timeout を取得できません"),
        "4321ms",
        "statement_timeout に options の値が反映されていません"
    );
    assert_eq!(
        row.get::<String>(2)
            .expect("client_encoding を取得できません"),
        "UTF8",
        "client_encoding が固定値から変わっています"
    );
    // German が日付の順序を DMY にした後で ISO を適用するため、出力形式だけが ISO に戻る。
    let date_style = row.get::<String>(3).expect("DateStyle を取得できません");
    assert!(
        date_style.starts_with("ISO,"),
        "DateStyle の出力形式が ISO ではありません: {date_style}"
    );
}

/// 予約済みの起動パラメーターが接続の確立前に拒否されることを確認する。
#[tokio::test]
async fn test_reserved_runtime_param_is_rejected() {
    helpers::init_tracing();
    let (mut options, _node) = helpers::build_postgres_options().await;
    options.runtime_params = vec![("user".to_string(), "other".to_string())];

    let error = Connection::connect(options)
        .await
        .err()
        .expect("予約済みの起動パラメーターが受理されました");
    assert_eq!(
        error.message(),
        "Runtime parameter `user` is reserved",
        "エラーメッセージが一致しません"
    );
}

/// 型 OID を明示して準備した文を実行できることを確認する。
#[tokio::test]
async fn test_prepare_typed_and_execute_prepared() {
    helpers::init_tracing();
    let (options, _node) = helpers::build_postgres_options().await;
    let mut conn = helpers::connect(&options).await;

    let statement = conn
        .prepare_typed("SELECT $1", &[oid::INT4])
        .await
        .expect("型指定付きの準備に失敗しました");
    assert_eq!(
        statement.parameter_oids(),
        &[oid::INT4],
        "サーバーが返したパラメーターの型が一致しません"
    );

    conn.execute_prepared(&statement, &[Value::Int4(7)], false)
        .await
        .expect("準備済み文の実行に失敗しました");
    let result = conn.result().expect("結果がありません");
    assert_eq!(result.rows[0][0], Value::Int4(7), "実行結果が一致しません");

    conn.deallocate(&statement)
        .await
        .expect("文の解放に失敗しました");
}

/// 型 OID の明示が結果の型に反映されることを確認する。
#[tokio::test]
async fn test_execute_typed_applies_the_requested_type() {
    helpers::init_tracing();
    let (options, _node) = helpers::build_postgres_options().await;
    let mut conn = helpers::connect(&options).await;

    // 整数として解釈させる。
    conn.execute_typed("SELECT $1", &[oid::INT4], &[Value::Int4(9)], false)
        .await
        .expect("INTEGER 指定の実行に失敗しました");
    let result = conn.result().expect("結果がありません");
    assert_eq!(result.rows[0][0], Value::Int4(9), "実行結果が一致しません");

    // 同じ SQL でも型 OID が違えば別の文として扱われる。
    conn.execute_typed(
        "SELECT $1",
        &[oid::TEXT],
        &[Value::Text("hello".to_string())],
        false,
    )
    .await
    .expect("TEXT 指定の実行に失敗しました");
    let result = conn.result().expect("結果がありません");
    assert_eq!(
        result.rows[0][0],
        Value::Text("hello".to_string()),
        "実行結果が一致しません"
    );
}

/// バッチの各ステートメントの行を取得できることを確認する。
#[tokio::test]
async fn test_batch_execute_rows_returns_each_result_set() {
    helpers::init_tracing();
    let (options, _node) = helpers::build_postgres_options().await;
    let mut conn = helpers::connect(&options).await;

    let mut batch = Batch::new();
    batch.append("SELECT 1::int4 AS a", &[]);
    batch.append("SELECT $1::int4 AS b", &[Value::Int4(2)]);
    batch.append("CREATE TEMP TABLE batch_rows_tmp (value int4)", &[]);
    batch.append("SELECT 'x'::text AS c", &[]);

    let results = conn
        .batch_execute_rows(batch)
        .await
        .expect("行付きバッチの実行に失敗しました");
    assert_eq!(results.len(), 4, "結果の数が一致しません");

    let first = results[0].as_ref().expect("1 件目の結果");
    assert_eq!(first.fields[0].name, "a", "列名が一致しません");
    assert_eq!(first.rows[0][0], Value::Int4(1), "1 件目の行が一致しません");

    let second = results[1].as_ref().expect("2 件目の結果");
    assert_eq!(
        second.rows[0][0],
        Value::Int4(2),
        "2 件目の行が一致しません"
    );

    let third = results[2].as_ref().expect("3 件目の結果");
    assert!(third.rows.is_empty(), "行を返さない文に行があります");
    assert_eq!(
        third.tag.as_deref(),
        Some("CREATE TABLE"),
        "3 件目のコマンドタグが一致しません"
    );

    let fourth = results[3].as_ref().expect("4 件目の結果");
    assert_eq!(
        fourth.rows[0][0],
        Value::Text("x".to_string()),
        "4 件目の行が一致しません"
    );

    // バッチの後も接続を再利用できる。
    conn.ping().await.expect("バッチ後の ping に失敗しました");
}

/// 途中でエラーになったバッチの後続が未実行として返ることを確認する。
#[tokio::test]
async fn test_batch_execute_rows_reports_unexecuted_statements() {
    helpers::init_tracing();
    let (options, _node) = helpers::build_postgres_options().await;
    let mut conn = helpers::connect(&options).await;

    let mut batch = Batch::new();
    batch.append("SELECT 1::int4 AS a", &[]);
    batch.append("SELECT * FROM no_such_table", &[]);
    batch.append("SELECT 3::int4 AS c", &[]);

    let results = conn
        .batch_execute_rows(batch)
        .await
        .expect("行付きバッチの実行に失敗しました");
    assert_eq!(results.len(), 3, "結果の数が一致しません");
    assert!(results[0].is_ok(), "1 件目は成功するはずです");
    assert!(
        matches!(&results[1], Err(error) if error.code() == Some("42P01")),
        "2 件目は SQLSTATE 42P01 が期待されます"
    );
    assert!(
        results[2].is_err(),
        "3 件目はエラー後に実行されないためエラーになるはずです"
    );

    conn.ping()
        .await
        .expect("バッチエラー後の ping に失敗しました");
}

/// 要求も応答もソケットのバッファを大きく超えるバッチが、止まらずに完了することを確認する。
///
/// サーバーは応答を書き切れなくなると要求を読まなくなる。要求を書き切るまで応答を
/// 読まない実装では、双方が相手の読み取りを待ったまま止まる。
#[tokio::test]
async fn test_large_batch_completes_without_stalling() {
    helpers::init_tracing();
    let (options, _node) = helpers::build_postgres_options().await;
    let mut conn = helpers::connect(&options).await;

    // 要求は約 6 MB、応答は約 64 MB になる。どちらもソケットのバッファに収まらない。
    const STATEMENTS: usize = 6000;
    let parameter = "p".repeat(1000);
    let mut batch = Batch::new();
    for _ in 0..STATEMENTS {
        batch.append(
            "SELECT repeat('x', 10000), $1::text",
            &[Value::Text(parameter.clone())],
        );
    }

    // 止まった場合にテストが終わらなくなるのを避けるため、期限を設ける。
    let results = tokio::time::timeout(Duration::from_secs(120), conn.batch_execute_rows(batch))
        .await
        .expect("大きなバッチが期限内に完了しませんでした")
        .expect("大きなバッチの実行に失敗しました");
    assert_eq!(results.len(), STATEMENTS, "結果の数が一致しません");
    for (index, result) in results.iter().enumerate() {
        let result = result
            .as_ref()
            .unwrap_or_else(|error| panic!("{index} 件目の文が失敗しました: {error}"));
        assert_eq!(result.rows.len(), 1, "{index} 件目の行数が一致しません");
        assert!(
            matches!(&result.rows[0][0], Value::Text(text) if text.len() == 10000),
            "{index} 件目の 1 列目の長さが一致しません"
        );
        assert_eq!(
            result.rows[0][1],
            Value::Text(parameter.clone()),
            "{index} 件目の 2 列目が一致しません"
        );
    }

    conn.ping()
        .await
        .expect("大きなバッチの後の ping に失敗しました");
}

/// 型 OID の 0 を未指定として扱い、サーバーが推論した型で実行できることを確認する。
#[tokio::test]
async fn test_execute_typed_accepts_unspecified_type() {
    helpers::init_tracing();
    let (options, _node) = helpers::build_postgres_options().await;
    let mut conn = helpers::connect(&options).await;

    // 0 は「型を指定しない」を表し、サーバーが SQL から int4 と推論する。
    conn.execute_typed("SELECT $1::int4 + 1", &[0], &[Value::Int4(1)], false)
        .await
        .expect("型を指定しない実行に失敗しました");
    let result = conn.result().expect("結果がありません");
    assert_eq!(result.rows[0][0], Value::Int4(2), "実行結果が一致しません");
    assert!(conn.is_open(), "型を指定しない実行の後に接続が閉じています");
}

/// SQL のパラメーターより少ない数の型だけを指定して準備できることを確認する。
#[tokio::test]
async fn test_prepare_typed_accepts_partial_types() {
    helpers::init_tracing();
    let (options, _node) = helpers::build_postgres_options().await;
    let mut conn = helpers::connect(&options).await;

    // 1 つ目だけ指定し、2 つ目はサーバーの推論に任せる。
    let statement = conn
        .prepare_typed("SELECT $1::int4, $2::text", &[oid::INT4])
        .await
        .expect("一部の型だけを指定した準備に失敗しました");
    assert_eq!(
        statement.parameter_oids(),
        &[oid::INT4, oid::TEXT],
        "サーバーが返した型が一致しません"
    );
    conn.deallocate(&statement)
        .await
        .expect("文の解放に失敗しました");
    assert!(conn.is_open(), "準備の後に接続が閉じています");
}

/// 文の準備がロック待ちで時間切れになった場合も、キャンセルして接続を再利用できることを確認する。
///
/// キャッシュが有効な場合、初回の実行は文の準備 (Parse) から始まる。テーブルのロックは
/// Parse の解析で取るため、ロック待ちの時間切れは準備の途中で起きる。
#[tokio::test]
async fn test_execute_with_timeout_cancels_statement_preparation() {
    helpers::init_tracing();
    let (options, _node) = helpers::build_postgres_options().await;
    let mut locker = helpers::connect(&options).await;
    let mut conn = helpers::connect(&options).await;
    let mut monitor = helpers::connect(&options).await;

    locker
        .query("CREATE TABLE prepare_timeout_items (id int4)", false)
        .await
        .expect("テーブルの作成に失敗しました");
    locker
        .query("BEGIN", false)
        .await
        .expect("トランザクションの開始に失敗しました");
    locker
        .query(
            "LOCK TABLE prepare_timeout_items IN ACCESS EXCLUSIVE MODE",
            false,
        )
        .await
        .expect("テーブルのロックに失敗しました");

    let error = conn
        .execute_with_timeout(
            "SELECT * FROM prepare_timeout_items WHERE id = $1",
            &[Value::Int4(1)],
            false,
            Duration::from_millis(500),
        )
        .await
        .expect_err("ロック待ちの実行が時間切れになりませんでした");
    assert!(
        error.message().contains("timed out"),
        "時間切れ以外のエラーになりました: {error}"
    );

    // キャンセルが届いて同期が取れているため、接続はそのまま使える。
    assert!(conn.is_open(), "準備中の時間切れで接続が閉じられました");
    assert!(
        !conn.is_busy(),
        "準備中の時間切れの後も接続が要求の途中です"
    );

    // サーバー側のバックエンドがロックを待ったまま残っていないことを確認する。
    let pid = i32::try_from(conn.backend_process_id())
        .expect("バックエンドのプロセス ID が i32 に収まりません");
    let row = monitor
        .query_one(
            "SELECT COUNT(*) FROM pg_locks WHERE pid = $1 AND NOT granted",
            &[Value::Int4(pid)],
        )
        .await
        .expect("ロックの状態を取得できません");
    assert_eq!(
        row.get::<i64>(0).expect("件数を取得できません"),
        0,
        "時間切れになったバックエンドがロックを待ったまま残っています"
    );

    locker
        .query("ROLLBACK", false)
        .await
        .expect("ロックの解放に失敗しました");
    // ロックが外れた後は、同じ接続で同じ文を実行できる。
    conn.execute(
        "SELECT * FROM prepare_timeout_items WHERE id = $1",
        &[Value::Int4(1)],
        false,
    )
    .await
    .expect("時間切れの後の再実行に失敗しました");
}

/// 通知を待つ接続をサーバーが終了させた場合に、サーバーのエラーがそのまま返ることを確認する。
#[tokio::test]
async fn test_next_notification_reports_server_termination() {
    helpers::init_tracing();
    let (options, _node) = helpers::build_postgres_options().await;
    let mut listener = helpers::connect(&options).await;
    let mut admin = helpers::connect(&options).await;

    listener
        .query("LISTEN termination_channel", false)
        .await
        .expect("LISTEN の実行に失敗しました");
    let pid = i32::try_from(listener.backend_process_id())
        .expect("バックエンドのプロセス ID が i32 に収まりません");
    admin
        .execute(
            "SELECT pg_terminate_backend($1)",
            &[Value::Int4(pid)],
            false,
        )
        .await
        .expect("バックエンドの終了に失敗しました");

    // サーバーは接続を閉じる前に ErrorResponse を送る。待機が終わらない場合に
    // テストが止まらないよう、期限を設ける。
    let error = tokio::time::timeout(Duration::from_secs(30), listener.next_notification())
        .await
        .expect("サーバーが終了させた接続の通知待ちが終わりませんでした")
        .expect_err("終了させた接続から通知が返りました");
    assert_eq!(
        error.code(),
        Some("57P01"),
        "管理者による終了の SQLSTATE が返りませんでした: {error}"
    );
    assert!(
        !listener.is_open(),
        "サーバーが終了させた接続が開いたままです"
    );
}

/// 別タスクから実行中のクエリをキャンセルできることを確認する。
#[tokio::test]
async fn test_cancel_token_cancels_a_running_query() {
    helpers::init_tracing();
    let (options, _node) = helpers::build_postgres_options().await;
    let mut conn = helpers::connect(&options).await;

    let token = conn
        .cancel_token()
        .expect("キャンセルトークンの作成に失敗しました");
    let pid = i32::try_from(conn.backend_process_id()).expect("バックエンド PID が範囲外です");
    let mut monitor = helpers::connect(&options).await;
    let cancel = tokio::spawn(async move {
        // サーバーはコマンドを待っている間に受け取ったキャンセルを無視するため、
        // クエリが実行中になったことを pg_stat_activity で確かめてから送る。
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let row = monitor
                .query_one(
                    "SELECT EXISTS (SELECT 1 FROM pg_stat_activity \
                     WHERE pid = $1 AND state = 'active' AND query = 'SELECT pg_sleep(10)')",
                    &[Value::Int4(pid)],
                )
                .await
                .expect("pg_stat_activity の参照に失敗しました");
            if row.get::<bool>(0).expect("実行状態を取得できません") {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "クエリが実行中になりませんでした"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        token.cancel().await
    });

    let error = conn
        .query("SELECT pg_sleep(10)", false)
        .await
        .expect_err("キャンセルしたクエリが成功しました");
    // 57014 は query_canceled。ほかの理由で失敗した場合と区別する。
    assert_eq!(
        error.code(),
        Some("57014"),
        "キャンセルによるエラーが返りませんでした: {error}"
    );
    cancel
        .await
        .expect("キャンセルタスクが失敗しました")
        .expect("キャンセル要求の送信に失敗しました");

    // キャンセル後も接続を再利用できる。
    conn.ping()
        .await
        .expect("キャンセル後の ping に失敗しました");
}

/// トランザクション内で失効したキャッシュ済みの文が、次の実行で準備し直されることを確認する。
///
/// 失敗したトランザクションの中では再実行できないため、失効を検出した実行はエラーに
/// なる。失効した文がキャッシュに残ると、ロールバックした後も同じ SQL が同じ文名で
/// 失敗し続ける。
#[tokio::test]
async fn test_invalidated_statement_is_evicted_inside_transaction() {
    helpers::init_tracing();
    let (options, _node) = helpers::build_postgres_options().await;
    let mut conn = helpers::connect(&options).await;
    conn.query("DROP TABLE IF EXISTS invalidated_in_transaction", false)
        .await
        .expect("DROP TABLE の実行に失敗しました");
    conn.query(
        "CREATE TABLE invalidated_in_transaction (id INTEGER)",
        false,
    )
    .await
    .expect("CREATE TABLE の実行に失敗しました");
    let sql = "SELECT * FROM invalidated_in_transaction WHERE id = $1";

    // 文をキャッシュに載せてから、結果の列を増やして準備済みの文を失効させる。
    conn.execute(sql, &[Value::Int4(1)], false)
        .await
        .expect("キャッシュ前の実行に失敗しました");
    conn.query(
        "ALTER TABLE invalidated_in_transaction ADD COLUMN note TEXT",
        false,
    )
    .await
    .expect("ALTER TABLE の実行に失敗しました");

    // 1 回目のトランザクションは、失効を検出してエラーになる。
    // 0A000 は feature_not_supported で、結果の型が変わったキャッシュ済みの計画を示す。
    {
        let mut transaction = conn
            .begin()
            .await
            .expect("トランザクションの開始に失敗しました");
        let error = transaction
            .execute(sql, &[Value::Int4(1)])
            .await
            .expect_err("失効した文の実行が成功しました");
        assert_eq!(
            error.code(),
            Some("0A000"),
            "失効を示すエラーが返りませんでした: {error}"
        );
        transaction
            .rollback()
            .await
            .expect("ロールバックに失敗しました");
    }

    // 2 回目のトランザクションでは、準備し直した文で実行できる。
    let mut transaction = conn
        .begin()
        .await
        .expect("トランザクションの開始に失敗しました");
    transaction
        .execute(sql, &[Value::Int4(1)])
        .await
        .expect("失効した文がキャッシュに残り、準備し直されませんでした");
    transaction
        .rollback()
        .await
        .expect("ロールバックに失敗しました");
}

/// 応答待ちのまま閉じた接続の処理が、サーバー側に残らないことを確認する。
///
/// サーバーはソケットを読み書きするまで切断に気付かない。キャンセルを要求せずに
/// ソケットを閉じると、実行中の処理はロックと接続枠を持ったまま最後まで続く。
#[tokio::test]
async fn test_close_cancels_abandoned_request() {
    helpers::init_tracing();
    let (options, _node) = helpers::build_postgres_options().await;
    let mut conn = helpers::connect(&options).await;
    let mut observer = helpers::connect(&options).await;
    let pid = conn.backend_process_id();
    let sql = "SELECT pg_sleep(30)";

    // 実行中の Future を破棄する。接続は応答待ちのまま残る。
    let abandoned = tokio::time::timeout(Duration::from_millis(500), conn.query(sql, false)).await;
    assert!(abandoned.is_err(), "30 秒かかるクエリが完了しました");
    assert!(conn.is_busy(), "応答待ちの接続が busy になっていません");
    assert!(
        helpers::backend_is_running(&mut observer, pid, sql).await,
        "破棄したクエリがサーバーで実行中になっていません"
    );

    conn.close().await.expect("接続のクローズに失敗しました");
    assert!(!conn.is_open(), "閉じた接続が開いたままです");

    // キャンセルしなければ、バックエンドは pg_sleep が終わる 30 秒後まで残る。
    helpers::wait_for_backend_exit(&mut observer, pid, Duration::from_secs(10)).await;
}
