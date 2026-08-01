// Copyright 2026, Shiguredo Inc.
// SPDX-License-Identifier: Apache-2.0

//! 追加機能 (プリペアドステートメント・バッチ・COPY・通知・トランザクション・
//! タイムアウト・拡張型・エラー詳細等) の統合テスト。
//!
//! コンテナ上で PostgreSQL を起動し、実際のサーバーに対して動作を確認する。

#![expect(clippy::panic, reason = "テストの前提が崩れた場合はテストを失敗させる")]

// このテストバイナリでは一部のヘルパーだけを使うため、
// 残りのヘルパーが未使用になることを想定する。
#[expect(dead_code)]
#[path = "helpers/helpers.rs"]
mod helpers;

use shiguredo_tokio_postgres::batch::Batch;
use shiguredo_tokio_postgres::connection::Connection;
use shiguredo_tokio_postgres::constants::oid;
use shiguredo_tokio_postgres::converters::Value;
use shiguredo_tokio_postgres::cursor::{Cursor, DictCursor};
use shiguredo_tokio_postgres::datetime::Date;
use shiguredo_tokio_postgres::error::Error;
use shiguredo_tokio_postgres::transaction::{IsolationLevel, TxOptions};
use std::time::Duration;

/// サーバー上のプリペアドステートメントの数を確認する。
async fn count_prepared_statements(conn: &mut Connection) -> i64 {
    let mut cursor = Cursor::new(conn);
    cursor
        .query("SELECT COUNT(*) FROM pg_prepared_statements")
        .await
        .expect("pg_prepared_statements の参照に失敗しました");
    let rows = cursor.fetch_all().expect("結果取得に失敗しました");
    match rows[0][0] {
        Value::Int8(count) => count,
        ref other => panic!("プリペアドステートメント数の型が想定外です: {:?}", other),
    }
}

/// 明示的に準備した文のパラメータ型 OID と実行結果を確認する。
/// パラメータ数を誤った実行がエラーになり、準備した文がサーバーに残ることも確かめる。
#[tokio::test]
async fn test_explicit_prepared_statement() {
    helpers::init_tracing();
    let (options, _node) = helpers::build_postgres_options().await;
    let mut conn = helpers::connect(&options).await;

    let statement = conn
        .prepare("SELECT $1::int + $2::int")
        .await
        .expect("プリペアドステートメントの準備に失敗しました");
    assert_eq!(
        statement.parameter_oids(),
        &[oid::INT4, oid::INT4],
        "パラメータ型 OID が一致しません"
    );

    let affected = conn
        .execute_prepared(&statement, &[Value::Int4(10), Value::Int4(32)], false)
        .await
        .expect("プリペアドステートメントの実行に失敗しました");
    assert_eq!(affected, 1, "SELECT の影響行数が一致しません");

    let rows = conn.result().expect("結果がありません").rows.clone();
    assert_eq!(rows[0][0], Value::Int4(42), "計算結果が一致しません");

    // パラメータ数を間違えるとエラーになる。
    let result = conn
        .execute_prepared(&statement, &[Value::Int4(1)], false)
        .await;
    assert!(
        result.is_err(),
        "パラメータ数の不一致はエラーになるはずです"
    );

    // プリペアドステートメントは pg_prepared_statements に残る。
    assert!(
        count_prepared_statements(&mut conn).await >= 1,
        "プリペアドステートメントがサーバーに残っていません"
    );
}

/// 同じ SQL を繰り返し実行してもサーバー上の準備済み文は 1 つのままで、
/// 異なる SQL は別の文として準備されることを確認する。
#[tokio::test]
async fn test_statement_cache_reuse() {
    helpers::init_tracing();
    let (options, _node) = helpers::build_postgres_options().await;
    let mut conn = helpers::connect(&options).await;

    // 同じ SQL を繰り返し実行してもプリペアドステートメントは増えない。
    for _ in 0..5 {
        conn.execute("SELECT $1::int", &[Value::Int4(7)], false)
            .await
            .expect("クエリの実行に失敗しました");
    }
    assert_eq!(
        count_prepared_statements(&mut conn).await,
        1,
        "ステートメントキャッシュが機能していません"
    );

    // 異なる SQL は別のステートメントとして準備される。
    conn.execute("SELECT $1::text", &[Value::Text("a".to_string())], false)
        .await
        .expect("クエリの実行に失敗しました");
    assert_eq!(
        count_prepared_statements(&mut conn).await,
        2,
        "異なる SQL がキャッシュされていません"
    );
}

/// 準備した文は、名前が同じでも別の接続では実行も解放もできないことを確認する。
/// 準備した接続では実行と解放ができ、解放した文がサーバーに残らないことも確かめる。
#[tokio::test]
async fn test_statement_owner_and_explicit_deallocation() {
    let (options, _node) = helpers::build_postgres_options().await;
    let mut first = helpers::connect(&options).await;
    let mut second = helpers::connect(&options).await;
    let first_statement = first
        .prepare("SELECT 1")
        .await
        .expect("最初の文を準備できません");
    let second_statement = second
        .prepare("SELECT 2")
        .await
        .expect("二番目の文を準備できません");
    // 接続ごとの名前が同じでも、異なる接続の文は実行も解放もできない。
    assert_eq!(
        first_statement.name(),
        second_statement.name(),
        "接続間で同名になる想定です"
    );
    second
        .execute_prepared(&first_statement, &[], false)
        .await
        .expect_err("別接続の文を実行できました");
    second
        .deallocate(&first_statement)
        .await
        .expect_err("別接続の文を解放できました");
    second
        .execute_prepared(&second_statement, &[], false)
        .await
        .expect("元の接続で実行できません");
    assert_eq!(
        second.result().expect("結果がありません").rows[0][0],
        Value::Int4(2),
        "別の文が実行されました"
    );
    second
        .deallocate(&second_statement)
        .await
        .expect("文を解放できません");
    assert_eq!(
        count_prepared_statements(&mut second).await,
        0,
        "サーバーに解放した文が残っています"
    );
}

/// 文のキャッシュが容量を超えると最も長く使われなかった文だけをサーバーから解放し、
/// `execute_uncached` と容量 0 の接続では名前付きの文を作らないことを確認する。
#[tokio::test]
async fn test_bounded_cache_and_uncached_execution() {
    let (mut options, _node) = helpers::build_postgres_options().await;
    options.statement_cache_capacity = 2;
    let mut conn = helpers::connect(&options).await;
    for sql in [
        "SELECT $1::int + 1",
        "SELECT $1::int + 2",
        "SELECT $1::int + 1",
        "SELECT $1::int + 3",
    ] {
        conn.execute(sql, &[Value::Int4(4)], false)
            .await
            .expect("キャッシュ付き実行に失敗しました");
    }
    conn.query(
        "SELECT statement FROM pg_prepared_statements ORDER BY statement",
        false,
    )
    .await
    .expect("サーバー上の準備済み文を列挙できません");
    assert_eq!(
        conn.result().expect("結果がありません").rows,
        vec![
            vec![Value::Text("SELECT $1::int + 1".into())],
            vec![Value::Text("SELECT $1::int + 3".into())]
        ],
        "最も長く使われなかった文だけが解放されるはずです"
    );
    conn.execute_uncached("SELECT $1::int + 4", &[Value::Int4(4)], false)
        .await
        .expect("無名実行に失敗しました");
    assert_eq!(
        count_prepared_statements(&mut conn).await,
        2,
        "無名実行でキャッシュが変化しました"
    );

    options.statement_cache_capacity = 0;
    let mut uncached = helpers::connect(&options).await;
    uncached
        .execute("SELECT $1::int", &[Value::Int4(7)], false)
        .await
        .expect("容量 0 で実行できません");
    assert_eq!(
        count_prepared_statements(&mut uncached).await,
        0,
        "容量 0 で名前付きの文が作成されました"
    );
}

/// Bind の後にサーバーエラーになった文を再実行せず、
/// 元の SQLSTATE のままエラーを返すことを確認する。
#[tokio::test]
async fn test_does_not_retry_server_error_after_bind() {
    let (options, _node) = helpers::build_postgres_options().await;
    let mut conn = helpers::connect(&options).await;
    conn.query(
        "CREATE TEMP SEQUENCE attempts; \
         CREATE FUNCTION pg_temp.fail_after_bind() RETURNS int LANGUAGE plpgsql VOLATILE AS \
         $$ BEGIN PERFORM nextval('attempts'); RAISE EXCEPTION USING ERRCODE = '0A000'; END; $$",
        false,
    )
    .await
    .expect("実行回数を記録する関数を作成できません");
    let error = conn
        .execute("SELECT pg_temp.fail_after_bind()", &[], false)
        .await
        .expect_err("サーバーエラーが返りません");
    assert_eq!(error.code(), Some("0A000"), "元の SQLSTATE が失われました");
    // nextval はクエリの失敗でも戻らないため、誤って再実行した場合は値が増える。
    conn.query("SELECT last_value FROM attempts", false)
        .await
        .expect("実行回数を取得できません");
    assert_eq!(
        conn.result().expect("結果がありません").rows[0][0],
        Value::Int8(1),
        "Bind 完了後に SQL を再実行しました"
    );
}

/// 行の逐次取得で全行を順に読め、読み終えると接続がビジーでなくなることを確認する。
/// 読み残しのある複文を `finish_rows` で回収した後、次のクエリの結果を取り違えないことも確かめる。
#[tokio::test]
async fn test_streaming_rows_and_early_finish() {
    let (options, _node) = helpers::build_postgres_options().await;
    let mut conn = helpers::connect(&options).await;
    conn.execute_uncached(
        "SELECT generate_series(1, $1::int)",
        &[Value::Int4(512)],
        true,
    )
    .await
    .expect("行の逐次取得を開始できません");
    for expected in 1..=512 {
        let row = conn
            .next_row()
            .await
            .expect("行を読み取れません")
            .expect("行が足りません");
        assert_eq!(
            row.get_by_name::<i32>("generate_series")
                .expect("列名から値を取得できません"),
            expected,
            "行順序が一致しません"
        );
    }
    assert!(
        conn.next_row()
            .await
            .expect("同期を確認できません")
            .is_none(),
        "余分な行が残っています"
    );
    assert!(!conn.is_busy(), "正常な完了後に接続がビジーです");

    // 読み残しのある複文でも、次のクエリを送る前に応答を使い切る。
    conn.query("SELECT generate_series(1, 512); SELECT 999", true)
        .await
        .expect("複文を開始できません");
    assert_eq!(
        conn.next_row()
            .await
            .expect("先頭行を取得できません")
            .expect("先頭行がありません")
            .into_values(),
        vec![Value::Int4(1)],
        "先頭行が一致しません"
    );
    conn.finish_rows()
        .await
        .expect("複文の読み残しを回収できません");
    conn.query("SELECT 42", false)
        .await
        .expect("回収済み接続を再利用できません");
    assert_eq!(
        conn.result().expect("結果がありません").rows[0][0],
        Value::Int4(42),
        "前の応答と取り違えました"
    );
}

/// バッチの各文の件数が返り、バッチで挿入した行をその後のクエリで数えられることを確認する。
#[tokio::test]
async fn test_batch_execute() {
    helpers::init_tracing();
    let (options, _node) = helpers::build_postgres_options().await;
    let mut conn = helpers::connect(&options).await;
    helpers::create_test_table(&mut conn).await;

    let mut batch = Batch::new();
    batch.append("SELECT $1::int + 1", &[Value::Int4(1)]);
    batch.append(
        "INSERT INTO test_items (name, quantity) VALUES ($1, $2)",
        &[Value::Text("apple".to_string()), Value::Int4(5)],
    );
    batch.append(
        "INSERT INTO test_items (name, quantity) VALUES ($1, $2)",
        &[Value::Text("banana".to_string()), Value::Int4(3)],
    );
    batch.append("SELECT 42", &[]);

    let results = conn
        .batch_execute(batch)
        .await
        .expect("バッチの実行に失敗しました");
    assert_eq!(results.len(), 4, "結果の数が一致しません");
    assert_eq!(*results[0].as_ref().expect("1 件目の結果"), 1);
    assert_eq!(*results[1].as_ref().expect("2 件目の結果"), 1);
    assert_eq!(*results[2].as_ref().expect("3 件目の結果"), 1);
    assert_eq!(*results[3].as_ref().expect("4 件目の結果"), 1);

    // バッチ後の接続は正常に使える。
    let mut cursor = Cursor::new(&mut conn);
    cursor
        .query("SELECT COUNT(*) FROM test_items")
        .await
        .expect("SELECT の実行に失敗しました");
    let rows = cursor.fetch_all().expect("結果取得に失敗しました");
    assert_eq!(rows[0][0], Value::Int8(2), "件数が一致しません");
}

/// バッチの途中の文が失敗した場合、前の文は成功し、失敗した文は SQLSTATE 42P01 のエラー、
/// 後続の文はエラーになり、その後も接続を使えることを確認する。
#[tokio::test]
async fn test_batch_error_midway() {
    helpers::init_tracing();
    let (options, _node) = helpers::build_postgres_options().await;
    let mut conn = helpers::connect(&options).await;
    helpers::create_test_table(&mut conn).await;

    let mut batch = Batch::new();
    batch.append("SELECT 1", &[]);
    // 存在しないテーブルへの INSERT はエラーになる。
    batch.append("INSERT INTO no_such_table VALUES (1)", &[]);
    batch.append("SELECT 3", &[]);

    let results = conn
        .batch_execute(batch)
        .await
        .expect("バッチの実行に失敗しました");
    assert_eq!(results.len(), 3, "結果の数が一致しません");
    assert!(results[0].is_ok(), "1 件目は成功するはずです");
    assert!(
        matches!(&results[1], Err(e) if e.code() == Some("42P01")),
        "2 件目は SQLSTATE 42P01 が期待されるが {:?}",
        results[1]
    );
    assert!(
        results[2].is_err(),
        "3 件目はエラー後に実行されないためエラーになるはずです"
    );

    // エラー後も接続は正常に使える。
    conn.ping()
        .await
        .expect("バッチエラー後の ping に失敗しました");
}

/// 単純クエリプロトコルの複文で返る 2 つの結果セットを、`next_rowset` で順に読めることを確認する。
#[tokio::test]
async fn test_multiple_result_sets() {
    helpers::init_tracing();
    let (options, _node) = helpers::build_postgres_options().await;
    let mut conn = helpers::connect(&options).await;

    // 単純クエリプロトコルで複数ステートメントを送ると複数の結果セットが返る。
    conn.query("SELECT 1 AS a; SELECT 2 AS b", false)
        .await
        .expect("複数ステートメントの実行に失敗しました");

    let result = conn.result().expect("結果がありません");
    assert_eq!(
        result.rows[0][0],
        Value::Int4(1),
        "1 つ目の結果セットが一致しません"
    );
    assert!(result.has_next_rowset(), "2 つ目の結果セットがありません");

    // 次の結果セットに切り替える。
    let mut result = result.clone();
    assert!(
        result.next_rowset(),
        "2 つ目の結果セットへの移動に失敗しました"
    );
    assert_eq!(
        result.rows[0][0],
        Value::Int4(2),
        "2 つ目の結果セットが一致しません"
    );
    assert!(!result.has_next_rowset(), "3 つ目の結果セットはありません");
}

/// 復号の前提を保つ DateStyle と client_encoding の変更は受け付けて日付を復号でき、前提を崩す変更は
/// 未サポートのエラーにして、同じ応答の行を残さずに接続を閉じることを確認する。
#[tokio::test]
async fn test_parameter_status_breaking_decoding_closes_connection() {
    helpers::init_tracing();
    let (options, _node) = helpers::build_postgres_options().await;

    // ISO のままの日付順序の変更と、正規化されずに報告される UTF8 の別名 UNICODE は受理する。
    let mut conn = helpers::connect(&options).await;
    conn.query(
        "SET DateStyle = 'ISO, DMY'; SET client_encoding = 'UNICODE'",
        false,
    )
    .await
    .expect("復号の前提を保つ変更が拒否されました");
    conn.query("SELECT DATE '2026-11-23'", false)
        .await
        .expect("変更後のクエリの実行に失敗しました");
    let rows = &conn.result().expect("結果がありません").rows;
    assert!(
        matches!(rows[0][0], Value::Date(_)),
        "日付として復号されていません: {:?}",
        rows[0][0]
    );

    // サーバーは変更を応答の最後に通知するため、同じ応答の行も返さずに接続を閉じる。
    // 行は ASCII にして、UTF-8 として不正な行ではなく通知で拒否されることを確かめる。
    for sql in [
        "SET client_encoding = 'LATIN1'; SELECT 'x'",
        "SET DateStyle = 'German'; SELECT DATE '2026-11-23'",
    ] {
        let mut conn = helpers::connect(&options).await;
        let error = conn
            .query(sql, false)
            .await
            .expect_err("復号の前提を崩す変更を受理しました");
        assert!(
            matches!(error, Error::NotSupportedError(_)),
            "未サポートエラーではありません: {error:?}"
        );
        assert!(!conn.is_open(), "接続が閉じていません");
        assert!(
            conn.result().is_none(),
            "誤った前提で復号した行が残っています"
        );
    }
}

/// `copy_in` で取り込んだ行が通常のクエリから見え、
/// `copy_out` で同じデータを取り出せることを確認する。
#[tokio::test]
async fn test_copy_in_and_out() {
    helpers::init_tracing();
    let (options, _node) = helpers::build_postgres_options().await;
    let mut conn = helpers::connect(&options).await;
    helpers::create_test_table(&mut conn).await;

    let affected = conn
        .copy_in(
            "COPY test_items (name, quantity) FROM STDIN",
            b"apple\t5\nbanana\t3\ncherry\t7\n",
        )
        .await
        .expect("CopyIn に失敗しました");
    assert_eq!(affected, 3, "CopyIn の影響行数が一致しません");

    // COPY で挿入したデータを通常のクエリで確認する。
    let mut cursor = Cursor::new(&mut conn);
    cursor
        .query("SELECT COUNT(*) FROM test_items")
        .await
        .expect("SELECT の実行に失敗しました");
    let rows = cursor.fetch_all().expect("結果取得に失敗しました");
    assert_eq!(rows[0][0], Value::Int8(3), "件数が一致しません");

    // CopyOut でデータを取り出す。
    let data = conn
        .copy_out("COPY test_items (name, quantity) TO STDOUT")
        .await
        .expect("CopyOut に失敗しました");
    assert_eq!(
        data, b"apple\t5\nbanana\t3\ncherry\t7\n",
        "CopyOut のデータが一致しません"
    );
}

/// `copy_in_begin` の後に CopyData を分けて送り、
/// CopyDone の後の `finish_copy_in` が取り込んだ件数を返すことを確認する。
#[tokio::test]
async fn test_copy_in_chunked() {
    helpers::init_tracing();
    let (options, _node) = helpers::build_postgres_options().await;
    let mut conn = helpers::connect(&options).await;
    helpers::create_test_table(&mut conn).await;

    conn.copy_in_begin("COPY test_items (name, quantity) FROM STDIN")
        .await
        .expect("CopyIn の開始に失敗しました");
    conn.send_copy_data(b"apple\t5\n")
        .await
        .expect("CopyData の送信に失敗しました");
    conn.send_copy_data(b"banana\t3\n")
        .await
        .expect("CopyData の送信に失敗しました");
    conn.send_copy_done()
        .await
        .expect("CopyDone の送信に失敗しました");
    let affected = conn
        .finish_copy_in()
        .await
        .expect("CopyIn の完了に失敗しました");
    assert_eq!(affected, 2, "CopyIn の影響行数が一致しません");
}

/// `copy_in` は、1 つの CopyData に収めない大きさのデータを分割して送る。
///
/// 分割の境界は行の途中に来る。行が欠けたりつながったりせずに取り込まれることを、
/// 件数と内容の合計で確かめる。
#[tokio::test]
async fn test_copy_in_splits_large_data() {
    helpers::init_tracing();
    let (options, _node) = helpers::build_postgres_options().await;
    let mut conn = helpers::connect(&options).await;
    helpers::create_test_table(&mut conn).await;

    // 行の長さを変えて、分割の境界が行のさまざまな位置に来るようにする。
    // 全体は分割の単位の数倍になる。
    let mut data = Vec::new();
    let mut expected_quantity = 0_i64;
    let rows = 20_000_i64;
    for index in 0..rows {
        let name = "x".repeat(1 + (index % 37) as usize);
        data.extend_from_slice(format!("{name}{index}\t{index}\n").as_bytes());
        expected_quantity += index;
    }
    assert!(
        data.len() > 4 * 64 * 1024,
        "分割を確かめるにはデータが小さすぎます"
    );

    let affected = conn
        .copy_in("COPY test_items (name, quantity) FROM STDIN", &data)
        .await
        .expect("CopyIn に失敗しました");
    assert_eq!(affected, rows, "CopyIn の影響行数が一致しません");

    let row = conn
        .query_one(
            "SELECT COUNT(*), SUM(quantity)::int8, COUNT(DISTINCT name) FROM test_items",
            &[],
        )
        .await
        .expect("取り込んだ行の集計に失敗しました");
    assert_eq!(
        row.get::<i64>(0).expect("件数を読み取れませんでした"),
        rows,
        "取り込んだ件数が一致しません"
    );
    assert_eq!(
        row.get::<i64>(1).expect("合計を読み取れませんでした"),
        expected_quantity,
        "取り込んだ値の合計が一致しません"
    );
    assert_eq!(
        row.get::<i64>(2)
            .expect("名前の種類数を読み取れませんでした"),
        rows,
        "行がつながるか欠けるかしています"
    );
}

/// 引数が上限を超える文を、サーバーへ送る前に拒否して接続を保つことを確認する。
///
/// Bind が運べる引数は 65,535 個までである。上限ちょうどは実行でき、上限を超える引数は
/// サーバーへ送る前に拒否して、同じ接続を使い続けられることを確かめる。
#[tokio::test]
async fn test_parameter_count_limit_keeps_connection_usable() {
    helpers::init_tracing();
    let (options, _node) = helpers::build_postgres_options().await;
    let mut conn = helpers::connect(&options).await;
    let pid = conn.backend_process_id();

    for (count, accepted) in [(65_535_usize, true), (65_536, false)] {
        let placeholders: Vec<String> = (1..=count).map(|i| format!("(${i}::int4)")).collect();
        let sql = format!(
            "SELECT COUNT(*) FROM (VALUES {}) AS t(v)",
            placeholders.join(",")
        );
        let args: Vec<Value> = (0..count)
            .map(|i| Value::Int4(i32::try_from(i).expect("引数の番号が int4 に収まりません")))
            .collect();
        let result = conn.query_one(&sql, &args).await;
        if accepted {
            let row = result.expect("上限ちょうどの引数で問い合わせに失敗しました");
            assert_eq!(
                row.get::<i64>(0).expect("件数を読み取れませんでした"),
                i64::try_from(count).expect("件数が int8 に収まりません")
            );
        } else {
            let error = result.expect_err("上限を超える引数を受け付けました");
            assert!(
                matches!(error, Error::InterfaceError { .. }),
                "引数の数の誤りとして扱われていません: {error:?}"
            );
        }
        // どちらの場合も接続は閉じられず、同じバックエンドで次の文を実行できる。
        assert!(
            conn.is_open(),
            "引数 {count} 個の問い合わせで接続が閉じました"
        );
        let row = conn
            .query_one("SELECT pg_backend_pid()", &[])
            .await
            .expect("後続の問い合わせに失敗しました");
        assert_eq!(
            row.get::<i32>(0)
                .expect("プロセス ID を読み取れませんでした"),
            i32::try_from(pid).expect("プロセス ID が int4 に収まりません"),
            "別のバックエンドに接続し直しています"
        );
    }
}

/// `send_copy_fail` で中止した COPY は行を取り込まず、接続はそのまま使い続けられる。
///
/// PostgreSQL 19 文書 §54.2.6 COPY Operations のとおり、CopyFail を受けたサーバーは
/// エラー応答で COPY を終える。種別バイトを取り違えるとサーバーは接続を終了するため、
/// 利用者の指定した理由が返ることと、同じ接続で次の文が動くことの両方を確かめる。
#[tokio::test]
async fn test_copy_in_fail_keeps_connection_usable() {
    helpers::init_tracing();
    let (options, _node) = helpers::build_postgres_options().await;
    let mut conn = helpers::connect(&options).await;
    helpers::create_test_table(&mut conn).await;
    let pid = conn.backend_process_id();

    conn.copy_in_begin("COPY test_items (name, quantity) FROM STDIN")
        .await
        .expect("CopyIn の開始に失敗しました");
    conn.send_copy_data(b"apple\t5\n")
        .await
        .expect("CopyData の送信に失敗しました");
    conn.send_copy_fail("abandoned by test")
        .await
        .expect("CopyFail の送信に失敗しました");
    let error = conn
        .finish_copy_in()
        .await
        .expect_err("中止した COPY が成功しました");
    // 57014 は query_canceled で、サーバーが CopyFail を受けて COPY を中止したことを表す。
    assert_eq!(error.code(), Some("57014"), "想定外のエラーです: {error:?}");
    assert!(
        error.to_string().contains("abandoned by test"),
        "中止の理由がエラーに含まれていません: {error}"
    );

    // 接続は閉じられず、同じバックエンドで次の文を実行できる。
    assert!(conn.is_open(), "COPY の中止で接続が閉じました");
    let row = conn
        .query_one("SELECT COUNT(*), pg_backend_pid() FROM test_items", &[])
        .await
        .expect("COPY の中止後の問い合わせに失敗しました");
    assert_eq!(
        row.get::<i64>(0).expect("件数を読み取れませんでした"),
        0,
        "中止した COPY の行が取り込まれています"
    );
    assert_eq!(
        row.get::<i32>(1)
            .expect("プロセス ID を読み取れませんでした"),
        pid as i32,
        "接続が張り直されています"
    );
}

/// LISTEN した接続が、別の接続の NOTIFY のチャネル名とペイロードを受け取れることを確認する。
#[tokio::test]
async fn test_listen_notify() {
    helpers::init_tracing();
    let (options, _node) = helpers::build_postgres_options().await;
    let mut listener = helpers::connect(&options).await;
    let mut notifier = helpers::connect(&options).await;

    listener
        .query("LISTEN test_channel", false)
        .await
        .expect("LISTEN の実行に失敗しました");

    notifier
        .query("NOTIFY test_channel, 'hello payload'", false)
        .await
        .expect("NOTIFY の実行に失敗しました");

    let notification = tokio::time::timeout(Duration::from_secs(5), listener.next_notification())
        .await
        .expect("通知の受信がタイムアウトしました")
        .expect("通知の受信に失敗しました");
    assert_eq!(
        notification.channel, "test_channel",
        "チャネル名が一致しません"
    );
    assert_eq!(
        notification.payload, "hello payload",
        "ペイロードが一致しません"
    );
}

/// トランザクションでロールバックした変更は残らず、コミットした変更だけが残ることを確認する。
#[tokio::test]
async fn test_transaction_commit_and_rollback() {
    helpers::init_tracing();
    let (options, _node) = helpers::build_postgres_options().await;
    let mut conn = helpers::connect(&options).await;

    let mut cursor = Cursor::new(&mut conn);
    cursor
        .query("DROP TABLE IF EXISTS tx_api_test")
        .await
        .expect("DROP TABLE の実行に失敗しました");
    cursor
        .query("CREATE TABLE tx_api_test (v INTEGER)")
        .await
        .expect("CREATE TABLE の実行に失敗しました");

    // ロールバックした変更は残らない。
    {
        let mut tx = conn.begin().await.expect("BEGIN に失敗しました");
        tx.execute("INSERT INTO tx_api_test VALUES ($1)", &[Value::Int4(1)])
            .await
            .expect("INSERT の実行に失敗しました");
        tx.rollback().await.expect("ROLLBACK に失敗しました");
    }

    // コミットした変更は残る。
    {
        let mut tx = conn.begin().await.expect("BEGIN に失敗しました");
        tx.execute("INSERT INTO tx_api_test VALUES ($1)", &[Value::Int4(2)])
            .await
            .expect("INSERT の実行に失敗しました");
        tx.commit().await.expect("COMMIT に失敗しました");
    }

    let mut cursor = Cursor::new(&mut conn);
    cursor
        .query("SELECT COUNT(*) FROM tx_api_test")
        .await
        .expect("SELECT の実行に失敗しました");
    let rows = cursor.fetch_all().expect("結果取得に失敗しました");
    assert_eq!(
        rows[0][0],
        Value::Int8(1),
        "コミット・ロールバックが正しくありません"
    );
}

/// コミットもロールバックもせずに破棄したトランザクションの変更が、次の `begin` の後に
/// 残っていないことを確認する。
#[tokio::test]
async fn test_transaction_auto_rollback_on_drop() {
    helpers::init_tracing();
    let (options, _node) = helpers::build_postgres_options().await;
    let mut conn = helpers::connect(&options).await;

    let mut cursor = Cursor::new(&mut conn);
    cursor
        .query("DROP TABLE IF EXISTS tx_drop_test")
        .await
        .expect("DROP TABLE の実行に失敗しました");
    cursor
        .query("CREATE TABLE tx_drop_test (v INTEGER)")
        .await
        .expect("CREATE TABLE の実行に失敗しました");

    // commit / rollback せずにトランザクションを破棄する。
    {
        let mut tx = conn.begin().await.expect("BEGIN に失敗しました");
        tx.execute("INSERT INTO tx_drop_test VALUES ($1)", &[Value::Int4(1)])
            .await
            .expect("INSERT の実行に失敗しました");
        // drop で tx が破棄される。
    }

    // 次の begin() で自動的にロールバックされてから開始される。
    let mut tx = conn.begin().await.expect("破棄後の BEGIN に失敗しました");
    let rows = {
        let mut cursor = Cursor::new(tx.conn());
        cursor
            .query("SELECT COUNT(*) FROM tx_drop_test")
            .await
            .expect("SELECT の実行に失敗しました");
        cursor
            .fetch_all()
            .expect("結果取得に失敗しました")
            .iter()
            .map(|row| row.to_vec())
            .collect::<Vec<_>>()
    };
    assert_eq!(
        rows[0][0],
        Value::Int8(0),
        "破棄されたトランザクションの変更が残っています"
    );
    tx.rollback().await.expect("ROLLBACK に失敗しました");
}

/// 大文字・空白・二重引用符を含む名前のセーブポイントまでロールバックするとその後の変更が消え、
/// 解放したセーブポイントの後の変更はコミットで残ることを確認する。
#[tokio::test]
async fn test_transaction_savepoint() {
    helpers::init_tracing();
    let (options, _node) = helpers::build_postgres_options().await;
    let mut conn = helpers::connect(&options).await;

    let mut cursor = Cursor::new(&mut conn);
    cursor
        .query("DROP TABLE IF EXISTS tx_savepoint_test")
        .await
        .expect("DROP TABLE の実行に失敗しました");
    cursor
        .query("CREATE TABLE tx_savepoint_test (v INTEGER)")
        .await
        .expect("CREATE TABLE の実行に失敗しました");

    let mut tx = conn.begin().await.expect("BEGIN に失敗しました");
    tx.execute(
        "INSERT INTO tx_savepoint_test VALUES ($1)",
        &[Value::Int4(1)],
    )
    .await
    .expect("INSERT の実行に失敗しました");

    // 大文字、空白、二重引用符を含む名前も単一の識別子として扱う。
    let savepoint = "Phase \"One\"";
    tx.savepoint(savepoint)
        .await
        .expect("SAVEPOINT に失敗しました");
    tx.execute(
        "INSERT INTO tx_savepoint_test VALUES ($1)",
        &[Value::Int4(2)],
    )
    .await
    .expect("INSERT の実行に失敗しました");
    tx.rollback_to_savepoint(savepoint)
        .await
        .expect("ROLLBACK TO SAVEPOINT に失敗しました");

    // セーブポイント以降の変更を破棄する。
    tx.savepoint("sp2").await.expect("SAVEPOINT に失敗しました");
    tx.execute(
        "INSERT INTO tx_savepoint_test VALUES ($1)",
        &[Value::Int4(3)],
    )
    .await
    .expect("INSERT の実行に失敗しました");
    tx.release_savepoint("sp2")
        .await
        .expect("RELEASE SAVEPOINT に失敗しました");

    tx.commit().await.expect("COMMIT に失敗しました");

    let mut cursor = Cursor::new(&mut conn);
    cursor
        .query("SELECT v FROM tx_savepoint_test ORDER BY v")
        .await
        .expect("SELECT の実行に失敗しました");
    let rows = cursor.fetch_all().expect("結果取得に失敗しました");
    let values: Vec<_> = rows.iter().map(|row| row[0].clone()).collect();
    assert_eq!(
        values,
        vec![Value::Int4(1), Value::Int4(3)],
        "セーブポイントのロールバックが正しくありません"
    );
}

/// 読み取り専用トランザクションで書き込みが失敗し、分離レベル付きでトランザクションを開始でき、
/// トランザクション中の BEGIN はエラーにならずに NOTICE が届くことを確認する。
#[tokio::test]
async fn test_transaction_options() {
    helpers::init_tracing();
    let (options, _node) = helpers::build_postgres_options().await;
    let mut conn = helpers::connect(&options).await;

    // 読み取り専用トランザクションでは書き込みができない。
    let mut tx = conn
        .begin_with(TxOptions {
            read_only: true,
            ..Default::default()
        })
        .await
        .expect("BEGIN に失敗しました");
    let result = tx
        .query("CREATE TABLE should_fail (v INTEGER)", false)
        .await;
    assert!(
        result.is_err(),
        "読み取り専用トランザクションでの書き込みは失敗するはずです"
    );
    // エラー後のトランザクションをロールバックして閉じる。
    tx.rollback().await.expect("ROLLBACK に失敗しました");

    // 分離レベル付きのトランザクションも開始できる。
    let tx = conn
        .begin_with(TxOptions {
            isolation_level: Some(IsolationLevel::Serializable),
            ..Default::default()
        })
        .await
        .expect("BEGIN に失敗しました");
    tx.rollback().await.expect("ROLLBACK に失敗しました");

    // トランザクション中の BEGIN はサーバーが NOTICE を送るだけで
    // エラーにはならない (ネストしたトランザクションは作成されない)。
    let mut tx = conn.begin().await.expect("BEGIN に失敗しました");
    let result = tx.query("BEGIN", false).await;
    assert!(
        result.is_ok(),
        "トランザクション中の BEGIN はエラーにならないはずです"
    );
    let notice = tx
        .conn()
        .pop_notice()
        .expect("トランザクション中の BEGIN で NOTICE が届きません");
    assert!(
        notice.message.contains("already a transaction in progress"),
        "NOTICE のメッセージが一致しません: {}",
        notice.message
    );
    tx.rollback().await.expect("ROLLBACK に失敗しました");
}

/// `query_with_timeout` が期限を過ぎた問い合わせを完了まで待たずにエラーにし、
/// `execute_with_timeout` も期限切れでエラーになり、どちらの後も接続を使えることを確認する。
#[tokio::test]
async fn test_query_timeout_cancel() {
    helpers::init_tracing();
    let (options, _node) = helpers::build_postgres_options().await;
    let mut conn = helpers::connect(&options).await;

    // 5 秒かかるクエリを 500ms でタイムアウトさせる。
    let started = std::time::Instant::now();
    let result = conn
        .query_with_timeout("SELECT pg_sleep(5)", false, Duration::from_millis(500))
        .await;
    assert!(result.is_err(), "タイムアウトはエラーになるはずです");
    assert!(
        started.elapsed() < Duration::from_secs(3),
        "タイムアウトが効いていません ({}ms)",
        started.elapsed().as_millis()
    );

    // キャンセル後も接続は正常に使える。
    conn.ping()
        .await
        .expect("キャンセル後の接続が正常ではありません");

    // 拡張クエリプロトコルでも同様にタイムアウトする。
    let result = conn
        .execute_with_timeout("SELECT pg_sleep(5)", &[], false, Duration::from_millis(500))
        .await;
    assert!(result.is_err(), "execute のタイムアウトが効いていません");
    conn.ping()
        .await
        .expect("execute キャンセル後の接続が正常ではありません");
}

/// 接続した直後の `ping` が成功することを確認する。
#[tokio::test]
async fn test_ping() {
    helpers::init_tracing();
    let (options, _node) = helpers::build_postgres_options().await;
    let mut conn = helpers::connect(&options).await;

    conn.ping().await.expect("ping に失敗しました");
}

/// NUMERIC、UUID、JSONB、NULL を含む INTEGER[] を挿入して読み出すと、同じ値に戻ることを確認する。
#[tokio::test]
async fn test_extended_types() {
    helpers::init_tracing();
    let (options, _node) = helpers::build_postgres_options().await;
    let mut conn = helpers::connect(&options).await;

    let mut cursor = Cursor::new(&mut conn);
    cursor
        .query("DROP TABLE IF EXISTS extended_type_test")
        .await
        .expect("DROP TABLE の実行に失敗しました");
    cursor
        .query(
            "CREATE TABLE extended_type_test (
                n NUMERIC,
                u UUID,
                j JSONB,
                ia INTEGER[]
            )",
        )
        .await
        .expect("CREATE TABLE の実行に失敗しました");

    let uuid = 0x123e4567e89b12d3a456426614174000_u128;
    cursor
        .execute(
            "INSERT INTO extended_type_test VALUES ($1, $2, $3, $4)",
            &[
                Value::Numeric("12345678901234567890.12345".to_string()),
                Value::Uuid(uuid),
                Value::Json("{\"key\": \"value\"}".to_string()),
                Value::Array {
                    element_type: oid::INT4,
                    values: vec![Value::Int4(1), Value::Null, Value::Int4(-3)],
                },
            ],
        )
        .await
        .expect("INSERT の実行に失敗しました");

    cursor
        .query("SELECT n, u, j, ia FROM extended_type_test")
        .await
        .expect("SELECT の実行に失敗しました");
    let rows = cursor.fetch_all().expect("結果取得に失敗しました");
    let row = &rows[0];
    assert_eq!(
        row[0],
        Value::Numeric("12345678901234567890.12345".to_string()),
        "NUMERIC が一致しません"
    );
    assert_eq!(row[1], Value::Uuid(uuid), "UUID が一致しません");
    assert_eq!(
        row[2],
        Value::Json("{\"key\": \"value\"}".to_string()),
        "JSONB が一致しません"
    );
    assert_eq!(
        row[3],
        Value::Array {
            element_type: oid::INT4,
            values: vec![Value::Int4(1), Value::Null, Value::Int4(-3)],
        },
        "配列が一致しません"
    );
}

/// numeric[] と date[] が、要素の型を持つ配列として復号されることを確認する。
#[tokio::test]
async fn test_numeric_array_and_date_array() {
    helpers::init_tracing();
    let (options, _node) = helpers::build_postgres_options().await;
    let mut conn = helpers::connect(&options).await;

    let mut cursor = Cursor::new(&mut conn);
    cursor
        .execute(
            "SELECT ARRAY['1.5', '2.25']::numeric[], ARRAY['2024-01-15']::date[]",
            &[],
        )
        .await
        .expect("SELECT の実行に失敗しました");
    let rows = cursor.fetch_all().expect("結果取得に失敗しました");
    assert_eq!(
        rows[0][0],
        Value::Array {
            element_type: oid::NUMERIC,
            values: vec![
                Value::Numeric("1.5".to_string()),
                Value::Numeric("2.25".to_string()),
            ],
        },
        "numeric 配列が一致しません"
    );
    let date = Date::from_ymd(2024, 1, 15).expect("日付が無効です");
    assert_eq!(
        rows[0][1],
        Value::Array {
            element_type: oid::DATE,
            values: vec![Value::Date(date)],
        },
        "date 配列が一致しません"
    );
}

/// NULL と区切り文字を含む text[]、多次元の int[]、`bytea_output = 'escape'` の bytea を
/// 正しく復号できることを確認する。
#[tokio::test]
async fn test_text_array_nested_array_and_bytea_escape() {
    helpers::init_tracing();
    let (options, _node) = helpers::build_postgres_options().await;
    let mut conn = helpers::connect(&options).await;

    // TEXT 配列が配列としてデコードされること。
    let mut cursor = Cursor::new(&mut conn);
    cursor
        .execute("SELECT ARRAY['a', 'b,c', NULL]::text[]", &[])
        .await
        .expect("TEXT 配列の SELECT に失敗しました");
    let rows = cursor.fetch_all().expect("結果取得に失敗しました");
    assert_eq!(
        rows[0][0],
        Value::Array {
            element_type: oid::TEXT,
            values: vec![
                Value::Text("a".to_string()),
                Value::Text("b,c".to_string()),
                Value::Null,
            ],
        },
        "TEXT 配列が一致しません"
    );

    // 多次元配列が入れ子の配列としてデコードされること。
    let mut cursor = Cursor::new(&mut conn);
    cursor
        .execute("SELECT '{{1,2},{3,4}}'::int[]", &[])
        .await
        .expect("多次元配列の SELECT に失敗しました");
    let rows = cursor.fetch_all().expect("結果取得に失敗しました");
    assert_eq!(
        rows[0][0],
        Value::Array {
            element_type: oid::INT4,
            values: vec![
                Value::Array {
                    element_type: oid::INT4,
                    values: vec![Value::Int4(1), Value::Int4(2)],
                },
                Value::Array {
                    element_type: oid::INT4,
                    values: vec![Value::Int4(3), Value::Int4(4)],
                },
            ],
        },
        "多次元配列が一致しません"
    );

    // bytea_output = escape の出力もデコードできること。
    conn.query("SET bytea_output = 'escape'", false)
        .await
        .expect("bytea_output の設定に失敗しました");
    let mut cursor = Cursor::new(&mut conn);
    cursor
        .execute("SELECT '\\x00ff'::bytea", &[])
        .await
        .expect("bytea の SELECT に失敗しました");
    let rows = cursor.fetch_all().expect("結果取得に失敗しました");
    assert_eq!(
        rows[0][0],
        Value::Bytes(vec![0x00, 0xff]),
        "bytea (escape 形式) が一致しません"
    );
}

/// 一意制約違反のエラーから SQLSTATE、制約名、詳細、メッセージを、構文エラーから SQLSTATE と
/// 位置を取り出せることを確認する。
#[tokio::test]
async fn test_error_details() {
    helpers::init_tracing();
    let (options, _node) = helpers::build_postgres_options().await;
    let mut conn = helpers::connect(&options).await;

    let mut cursor = Cursor::new(&mut conn);
    cursor
        .query("DROP TABLE IF EXISTS error_detail_test")
        .await
        .expect("DROP TABLE の実行に失敗しました");
    cursor
        .query("CREATE TABLE error_detail_test (v INTEGER UNIQUE)")
        .await
        .expect("CREATE TABLE の実行に失敗しました");
    cursor
        .execute(
            "INSERT INTO error_detail_test VALUES ($1)",
            &[Value::Int4(1)],
        )
        .await
        .expect("INSERT の実行に失敗しました");

    // 一意制約違反では制約名と詳細が取得できる。
    let result = cursor
        .execute(
            "INSERT INTO error_detail_test VALUES ($1)",
            &[Value::Int4(1)],
        )
        .await;
    match result {
        Err(e) => {
            assert_eq!(e.code(), Some("23505"), "SQLSTATE が一致しません");
            assert_eq!(
                e.constraint(),
                Some("error_detail_test_v_key"),
                "制約名が一致しません"
            );
            assert!(e.detail().is_some(), "エラー詳細が取得できません: {:?}", e);
            assert!(
                e.message().contains("duplicate key"),
                "メッセージが一致しません"
            );
        }
        Ok(_) => panic!("一意制約違反がエラーになりません"),
    }

    // 構文エラーでは位置が取得できる。
    let result = cursor.query("SELECT FROM").await;
    match result {
        Err(e) => {
            assert_eq!(e.code(), Some("42601"), "SQLSTATE が一致しません");
            assert!(
                e.position().is_some(),
                "エラー位置が取得できません: {:?}",
                e
            );
        }
        Ok(_) => panic!("構文エラーがエラーになりません"),
    }
}

/// RAISE NOTICE で届いた NOTICE を `pop_notice` で取り出せることを確認する。
#[tokio::test]
async fn test_notice_queue() {
    helpers::init_tracing();
    let (options, _node) = helpers::build_postgres_options().await;
    let mut conn = helpers::connect(&options).await;

    conn.query("DO $$ BEGIN RAISE NOTICE 'hello notice'; END $$", false)
        .await
        .expect("RAISE NOTICE の実行に失敗しました");

    let notice = conn.pop_notice().expect("NOTICE が受信できません");
    assert_eq!(
        notice.message, "hello notice",
        "NOTICE のメッセージが一致しません"
    );
}

/// enum 型の OID に `register_converter` で登録した独自のデコーダが、その型の列の復号に
/// 使われることを確認する。
#[tokio::test]
async fn test_custom_converter() {
    helpers::init_tracing();
    let (options, _node) = helpers::build_postgres_options().await;
    let mut conn = helpers::connect(&options).await;

    let mut cursor = Cursor::new(&mut conn);
    cursor
        .query("DROP TYPE IF EXISTS custom_mood CASCADE")
        .await
        .expect("DROP TYPE の実行に失敗しました");
    cursor
        .query("CREATE TYPE custom_mood AS ENUM ('happy', 'sad')")
        .await
        .expect("CREATE TYPE の実行に失敗しました");

    // enum 型の OID を取得する。
    cursor
        .execute(
            "SELECT oid FROM pg_type WHERE typname = $1",
            &[Value::Text("custom_mood".to_string())],
        )
        .await
        .expect("pg_type の参照に失敗しました");
    let rows = cursor.fetch_all().expect("結果取得に失敗しました");
    let Value::Oid(type_oid) = rows[0][0] else {
        panic!("型 OID が取得できません: {:?}", rows[0][0]);
    };

    // 独自デコーダを登録する。値の先頭に接頭辞を付ける。
    conn.register_converter(type_oid, |s| Value::Text(format!("mood:{}", s)));

    let mut cursor = Cursor::new(&mut conn);
    cursor
        .query("SELECT 'happy'::custom_mood")
        .await
        .expect("SELECT の実行に失敗しました");
    let rows = cursor.fetch_all().expect("結果取得に失敗しました");
    assert_eq!(
        rows[0][0],
        Value::Text("mood:happy".to_string()),
        "独自デコーダが適用されていません"
    );
}

/// キャッシュした文の結果の型が DDL で変わった後も、
/// 同じ SQL を `execute` で実行できることを確認する。
#[tokio::test]
async fn test_statement_invalidation_on_ddl() {
    helpers::init_tracing();
    let (options, _node) = helpers::build_postgres_options().await;
    let mut conn = helpers::connect(&options).await;

    {
        let mut cursor = Cursor::new(&mut conn);
        cursor
            .query("DROP TABLE IF EXISTS inval_test")
            .await
            .expect("DROP TABLE の実行に失敗しました");
        cursor
            .query("CREATE TABLE inval_test (v INTEGER)")
            .await
            .expect("CREATE TABLE の実行に失敗しました");
    }

    // ステートメントキャッシュに SELECT を登録する。
    conn.execute("SELECT v FROM inval_test", &[], false)
        .await
        .expect("SELECT の実行に失敗しました");

    // DDL で列の型を変更するとキャッシュされたプランが無効になる
    // (0A000: cached plan must not change result type)。
    conn.query("ALTER TABLE inval_test ALTER COLUMN v TYPE BIGINT", false)
        .await
        .expect("ALTER TABLE の実行に失敗しました");

    // 自動再準備されて再実行できる。
    conn.execute("SELECT v FROM inval_test", &[], false)
        .await
        .expect("DDL 後の SELECT の自動再準備に失敗しました");
}

/// 失敗した取得が、前回実行したクエリの行を返さないことを確認する。
#[tokio::test]
async fn test_cursor_does_not_return_stale_rows_after_failed_execute() {
    let (options, _container) = helpers::build_postgres_options().await;
    let mut conn = helpers::connect(&options).await;
    let mut cursor = Cursor::new(&mut conn);
    cursor
        .execute("SELECT 1 AS one", &[])
        .await
        .expect("SELECT の実行に失敗しました");
    assert_eq!(cursor.fetch_all().expect("行を取得できません").len(), 1);
    assert!(
        cursor
            .execute("SELECT * FROM table_that_does_not_exist", &[])
            .await
            .is_err()
    );
    assert!(
        matches!(cursor.fetch_all(), Err(Error::InterfaceError { .. })),
        "失敗した実行のあとに古い行を返しました"
    );
}

/// 閉じたカーソルからの取得を拒否することを確認する。
#[tokio::test]
async fn test_cursor_rejects_fetch_after_close() {
    let (options, _container) = helpers::build_postgres_options().await;
    let mut conn = helpers::connect(&options).await;
    let mut cursor = Cursor::new(&mut conn);
    cursor
        .execute("SELECT 1 AS one", &[])
        .await
        .expect("SELECT の実行に失敗しました");
    cursor.close().await.expect("カーソルを閉じられません");
    assert!(
        matches!(cursor.fetch_all(), Err(Error::InterfaceError { .. })),
        "閉じたカーソルから行を取得できてしまいました"
    );
}

/// 重複した列名を辞書形式で黙って上書きしないことを確認する。
#[tokio::test]
async fn test_dict_cursor_rejects_duplicate_column_names() {
    let (options, _container) = helpers::build_postgres_options().await;
    let mut conn = helpers::connect(&options).await;
    let mut cursor = DictCursor::new(Cursor::new(&mut conn));
    cursor
        .query("SELECT 1 AS a, 2 AS a")
        .await
        .expect("SELECT の実行に失敗しました");
    assert!(
        matches!(cursor.fetch_one(), Err(Error::InterfaceError { .. })),
        "重複した列名を黙って上書きしました"
    );
}

/// `next_row_with_timeout` は期限内に届いた行を返し、期限を超えたらキャンセル要求を送って
/// 接続を使える状態に戻すことを確認する。
///
/// サーバーは送信バッファが埋まるまで行をまとめて送るため、十分な数の行を流した後に
/// pg_sleep で止まる問い合わせを使う。止まった後の行は期限内に届かない。
#[tokio::test]
async fn test_next_row_with_timeout_reads_rows_and_recovers() {
    helpers::init_tracing();
    let (options, _node) = helpers::build_postgres_options().await;
    let mut conn = helpers::connect(&options).await;

    // 期限内に届く行は、終わりまで読める。
    conn.query("SELECT g FROM generate_series(1, 3) g", true)
        .await
        .expect("行の逐次取得を開始できません");
    let mut rows = 0;
    while conn
        .next_row_with_timeout(Duration::from_secs(5))
        .await
        .expect("期限内の行を読めません")
        .is_some()
    {
        rows += 1;
    }
    assert_eq!(rows, 3, "期限内に届いた行の数が違います");

    // 途中で止まる問い合わせは、届いた行を読んだ後に期限切れになる。
    conn.query(
        "SELECT g::text FROM generate_series(1, 20000) g UNION ALL SELECT '' FROM pg_sleep(30)",
        true,
    )
    .await
    .expect("行の逐次取得を開始できません");
    let mut read = 0;
    let error = loop {
        match conn.next_row_with_timeout(Duration::from_secs(1)).await {
            Ok(Some(_)) => read += 1,
            Ok(None) => panic!("pg_sleep の前に結果が終わりました"),
            Err(error) => break error,
        }
    };
    assert!(read > 0, "止まる前に届いた行を読めていません");
    assert!(
        matches!(error, Error::OperationalError(_)),
        "期限切れが運用上のエラーになっていません: {error:?}"
    );
    // キャンセル要求で処理を止め、同じ接続で次の問い合わせを実行できる。
    assert!(
        conn.is_open() && !conn.is_busy(),
        "期限切れの後に接続が使える状態に戻っていません"
    );
    let row = conn
        .query_one("SELECT 42::int4", &[])
        .await
        .expect("期限切れの後の問い合わせに失敗しました");
    assert_eq!(row.get::<i32>(0).expect("値を取り出せません"), 42);
}

/// カーソルの列の情報、行数、件数を指定した取り出しを確認する。
#[tokio::test]
async fn test_cursor_fetch_many_and_description() {
    helpers::init_tracing();
    let (options, _node) = helpers::build_postgres_options().await;
    let mut conn = helpers::connect(&options).await;

    let mut cursor = Cursor::new(&mut conn);
    cursor
        .query("SELECT g AS n, g::text AS s FROM generate_series(1, 5) g")
        .await
        .expect("問い合わせに失敗しました");
    let names: Vec<&str> = cursor
        .description()
        .iter()
        .map(|field| field.name.as_str())
        .collect();
    assert_eq!(names, ["n", "s"], "列の名前が違います");
    assert_eq!(cursor.row_count(), 5, "行数が違います");
    // 残りより多く求めた場合は残りだけを返し、読み終えた後は空を返す。
    assert_eq!(cursor.fetch_many(2).expect("行を取り出せません").len(), 2);
    assert_eq!(cursor.fetch_many(10).expect("行を取り出せません").len(), 3);
    assert!(cursor.fetch_many(1).expect("行を取り出せません").is_empty());

    // 列名をキーにした取り出しでも、件数の指定が効く。
    let mut cursor = Cursor::new(&mut conn);
    cursor
        .query("SELECT g AS n FROM generate_series(1, 3) g")
        .await
        .expect("問い合わせに失敗しました");
    let mut dict = DictCursor::new(cursor);
    let first = dict.fetch_many(2).expect("行を取り出せません");
    let values: Vec<Option<&Value>> = first.iter().map(|row| row.get("n")).collect();
    assert_eq!(values, [Some(&Value::Int4(1)), Some(&Value::Int4(2))]);
    assert_eq!(dict.fetch_many(5).expect("行を取り出せません").len(), 1);
}

/// 行の列名による参照と、NULL を `None` として取り出す操作を確認する。
#[tokio::test]
async fn test_row_lookup_by_name() {
    helpers::init_tracing();
    let (options, _node) = helpers::build_postgres_options().await;
    let mut conn = helpers::connect(&options).await;

    let row = conn
        .query_one("SELECT 1::int4 AS a, NULL::text AS b", &[])
        .await
        .expect("問い合わせに失敗しました");
    assert_eq!(row.column_name(0), Some("a"));
    assert_eq!(row.column_name(5), None, "存在しない列の名前を返しました");
    assert_eq!(
        row.value_by_name("a").expect("列 a を参照できません"),
        &Value::Int4(1)
    );
    assert!(
        matches!(row.value_by_name("x"), Err(Error::InterfaceError { .. })),
        "存在しない列を参照できました"
    );
    assert_eq!(
        row.get_opt_by_name::<String>("b")
            .expect("NULL の列を取り出せません"),
        None
    );
    assert_eq!(
        row.get_opt_by_name::<i32>("a")
            .expect("列 a を取り出せません"),
        Some(1)
    );
}

/// COPY OUT を途中でやめる手順 (キャンセル要求を送り、エラーまで読み進める) の後に、
/// 同じ接続を使い続けられることを確認する。
///
/// PostgreSQL 19 文書 §54.2.6 COPY Operations のとおり、フロントエンドには COPY OUT を
/// 中止するメッセージがない。
#[tokio::test]
async fn test_copy_out_can_be_canceled_midway() {
    helpers::init_tracing();
    let (options, _node) = helpers::build_postgres_options().await;
    let mut conn = helpers::connect(&options).await;

    conn.copy_out_begin("COPY (SELECT g FROM generate_series(1, 50000000) g) TO STDOUT")
        .await
        .expect("COPY OUT を開始できません");
    let token = conn
        .cancel_token()
        .expect("キャンセル用のトークンを作れません");
    let mut chunks = 0;
    let error = loop {
        match conn.read_copy_out_data().await {
            Ok(Some(_)) => {
                chunks += 1;
                if chunks == 10 {
                    token.cancel().await.expect("キャンセル要求を送れません");
                }
            }
            Ok(None) => panic!("キャンセルする前に COPY OUT が終わりました"),
            Err(error) => break error,
        }
    };
    assert_eq!(
        error.code(),
        Some("57014"),
        "取り消しのエラーではありません: {error}"
    );
    assert!(
        conn.is_open() && !conn.is_busy(),
        "取り消した後に接続が使える状態に戻っていません"
    );
    let row = conn
        .query_one("SELECT 7::int4", &[])
        .await
        .expect("取り消した後の問い合わせに失敗しました");
    assert_eq!(row.get::<i32>(0).expect("値を取り出せません"), 7);
}

/// COPY でない文を `copy_in` / `copy_out` に渡した場合の扱いを確認する。
///
/// 行を返す文は応答を読み捨てて呼び出し側の誤りとして返し、同じ接続を使い続けられる。
/// `copy_out` に `COPY ... FROM STDIN` を渡した場合は、サーバーがデータを待つ状態から
/// 同期できないため、接続を閉じる。
#[tokio::test]
async fn test_copy_with_non_copy_statement() {
    helpers::init_tracing();
    let (options, _node) = helpers::build_postgres_options().await;
    let mut conn = helpers::connect(&options).await;
    helpers::create_test_table(&mut conn).await;

    let error = conn
        .copy_in("SELECT g FROM generate_series(1, 1000) g", b"1\n")
        .await
        .expect_err("COPY でない文を COPY FROM STDIN として受け付けました");
    assert!(
        matches!(error, Error::InterfaceError { .. }),
        "呼び出し側の誤りとして返っていません: {error:?}"
    );
    let error = conn
        .copy_out("SELECT 1")
        .await
        .expect_err("COPY でない文を COPY TO STDOUT として受け付けました");
    assert!(
        matches!(error, Error::InterfaceError { .. }),
        "呼び出し側の誤りとして返っていません: {error:?}"
    );
    let row = conn
        .query_one("SELECT 3::int4", &[])
        .await
        .expect("誤用の後の問い合わせに失敗しました");
    assert_eq!(row.get::<i32>(0).expect("値を取り出せません"), 3);

    let error = conn
        .copy_out("COPY test_items FROM STDIN")
        .await
        .expect_err("COPY FROM STDIN を COPY TO STDOUT として受け付けました");
    assert!(
        matches!(error, Error::InterfaceError { .. }),
        "呼び出し側の誤りとして返っていません: {error:?}"
    );
    assert!(
        !conn.is_open(),
        "サーバーがデータを待つ接続を開いたままにしました"
    );
}
