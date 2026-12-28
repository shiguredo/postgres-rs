// Copyright 2026, Shiguredo Inc.
// SPDX-License-Identifier: Apache-2.0

//! copy_from モジュールの統合テスト。
//!
//! コンテナ上の PostgreSQL に対して、構造化 CopyFrom API が識別子を引用し、
//! COPY テキスト形式で値を送り、エラー時に COPY を中止して接続を再利用できることを
//! 検証する。

// このテストバイナリでは一部のヘルパーだけを使うため、
// 残りのヘルパーが未使用になることを想定する。
#[expect(dead_code)]
#[path = "helpers/helpers.rs"]
mod helpers;

use shiguredo_tokio_postgres::connection::Connection;
use shiguredo_tokio_postgres::converters::Value;
use shiguredo_tokio_postgres::copy_from::{copy_from_rows, copy_from_with};
use shiguredo_tokio_postgres::cursor::Cursor;
use shiguredo_tokio_postgres::error::{Error, Result};

/// テスト用のテーブルを削除して作り直す。
async fn create_table(connection: &mut Connection, name: &str, definition: &str) {
    let drop_sql = format!("DROP TABLE IF EXISTS {name}");
    connection
        .query(&drop_sql, false)
        .await
        .expect("テスト用テーブルを削除できませんでした");
    let create_sql = format!("CREATE TABLE {name} ({definition})");
    connection
        .query(&create_sql, false)
        .await
        .expect("テスト用テーブルを作成できませんでした");
}

/// 構造化 API がスキーマ・テーブル・列の識別子を引用し、COPY テキスト形式の
/// 特殊文字、制御文字、NULL、bytea を正しく取り込むことを確認する。
#[tokio::test]
async fn test_copy_from_rows_inserts_values() {
    helpers::init_tracing();
    let (options, _node) = helpers::build_postgres_options().await;
    let mut conn = helpers::connect(&options).await;

    conn.query(
        "DROP SCHEMA IF EXISTS \"copy \"\"from\"\" schema\" CASCADE",
        false,
    )
    .await
    .expect("既存のテスト用スキーマを削除できませんでした");
    conn.query("CREATE SCHEMA \"copy \"\"from\"\" schema\"", false)
        .await
        .expect("テスト用スキーマを作成できませんでした");
    conn.query(
        "CREATE TABLE \"copy \"\"from\"\" schema\".\"copy \"\"from\"\" items\" (
            \"id\" int4 NOT NULL,
            \"select\" text,
            \"odd\"\"column\" int4,
            \"flag\" bool,
            \"body\" bytea
        )",
        false,
    )
    .await
    .expect("テスト用テーブルを作成できませんでした");

    let rows = vec![
        vec![
            Value::Int4(1),
            Value::Text("plain".to_string()),
            Value::Int4(10),
            Value::Bool(true),
            Value::Bytes(vec![0x00, 0x01, 0xfe, 0xff]),
        ],
        vec![
            Value::Int4(2),
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Null,
        ],
        vec![
            Value::Int4(3),
            Value::Text("tab\tline\nret\rback\\slash \\N\x08\x0b\x0c\x07\x7f".to_string()),
            Value::Int4(-5),
            Value::Bool(false),
            Value::Bytes(Vec::new()),
        ],
        vec![
            Value::Int4(4),
            Value::Text(String::new()),
            Value::Int4(0),
            Value::Bool(true),
            Value::Bytes(vec![0xde, 0xad, 0xbe, 0xef]),
        ],
    ];

    let affected = copy_from_rows(
        &mut conn,
        &["copy \"from\" schema", "copy \"from\" items"],
        &["id", "select", "odd\"column", "flag", "body"],
        &rows,
    )
    .await
    .expect("copy_from_rows に失敗しました");
    assert_eq!(affected, 4, "取り込んだ行数が一致しません");

    let mut cursor = Cursor::new(&mut conn);
    cursor
        .query(
            "SELECT \"id\", \"select\", \"odd\"\"column\", \"flag\", \"body\" \
             FROM \"copy \"\"from\"\" schema\".\"copy \"\"from\"\" items\" \
             ORDER BY \"id\"",
        )
        .await
        .expect("取り込んだ行の取得に失敗しました");
    let actual = cursor.fetch_all().expect("結果の取得に失敗しました");
    assert_eq!(actual.len(), rows.len(), "取得した行数が一致しません");
    for (actual, expected) in actual.iter().zip(rows.iter()) {
        assert_eq!(
            actual.as_slice(),
            expected.as_slice(),
            "取り込んだ値が一致しません"
        );
    }
}

/// copy_from_with が行を都度取得し、64 KiB を超えるデータを分割して送り、
/// すべての行を欠落や重複なく取り込むことを確認する。
#[tokio::test]
async fn test_copy_from_with_streams_rows_in_chunks() {
    helpers::init_tracing();
    let (options, _node) = helpers::build_postgres_options().await;
    let mut conn = helpers::connect(&options).await;
    create_table(
        &mut conn,
        "copy_from_stream",
        "id int4 NOT NULL, name text NOT NULL",
    )
    .await;

    let total = 20_000_i32;
    let mut next_id = 0_i32;
    let affected = copy_from_with(
        &mut conn,
        &["copy_from_stream"],
        &["id", "name"],
        move || -> Result<Option<Vec<Value>>> {
            if next_id >= total {
                return Ok(None);
            }
            let id = next_id;
            next_id += 1;
            // 行の長さを変えて、64 KiB の分割位置が行の途中に来るようにする。
            let name_length = 1 + usize::try_from(id % 37).expect("行番号が範囲外です");
            let name = "x".repeat(name_length);
            Ok(Some(vec![Value::Int4(id), Value::Text(name)]))
        },
    )
    .await
    .expect("copy_from_with に失敗しました");

    let total_i64 = i64::from(total);
    assert_eq!(affected, total_i64, "取り込んだ行数が一致しません");
    let row = conn
        .query_one(
            "SELECT COUNT(*), SUM(id)::int8, COUNT(DISTINCT name), \
             MIN(length(name))::int8, MAX(length(name))::int8 \
             FROM copy_from_stream",
            &[],
        )
        .await
        .expect("取り込んだ行の集計に失敗しました");
    assert_eq!(
        row.get::<i64>(0).expect("件数を読み取れませんでした"),
        total_i64,
        "取り込んだ件数が一致しません"
    );
    assert_eq!(
        row.get::<i64>(1).expect("合計を読み取れませんでした"),
        total_i64 * (total_i64 - 1) / 2,
        "取り込んだ値の合計が一致しません"
    );
    assert_eq!(
        row.get::<i64>(2)
            .expect("名前の種類数を読み取れませんでした"),
        37,
        "行がつながるか欠けるかしています"
    );
    assert_eq!(
        row.get::<i64>(3).expect("最小長を読み取れませんでした"),
        1,
        "名前の最小長が一致しません"
    );
    assert_eq!(
        row.get::<i64>(4).expect("最大長を読み取れませんでした"),
        37,
        "名前の最大長が一致しません"
    );
}

/// 行の生成エラーでは COPY を中止し、接続を同じバックエンドのまま
/// 再利用できることを確認する。
#[tokio::test]
async fn test_copy_from_with_generator_error_aborts_copy() {
    helpers::init_tracing();
    let (options, _node) = helpers::build_postgres_options().await;
    let mut conn = helpers::connect(&options).await;
    create_table(&mut conn, "copy_from_generator_error", "name text NOT NULL").await;
    let pid = conn.backend_process_id();

    let mut generated = 0_u32;
    let error = copy_from_with(
        &mut conn,
        &["copy_from_generator_error"],
        &["name"],
        move || -> Result<Option<Vec<Value>>> {
            if generated == 0 {
                generated += 1;
                // 64 KiB を超える行を先に送り、CopyFail の時点でサーバーが
                // データを受け取っている状態にする。
                return Ok(Some(vec![Value::Text("x".repeat(70 * 1024))]));
            }
            Err(Error::interface("row generator failed"))
        },
    )
    .await
    .expect_err("行の生成に失敗した COPY が成功しました");

    assert!(
        matches!(error, Error::InterfaceError { .. }),
        "行の生成エラーが InterfaceError ではありません: {error:?}"
    );
    assert_eq!(
        error.message(),
        "row generator failed",
        "行の生成エラーがそのまま返っていません"
    );
    assert!(conn.is_open(), "COPY の中止で接続が閉じました");
    assert!(!conn.is_busy(), "COPY の中止後も接続が BUSY のままです");
    let row = conn
        .query_one("SELECT COUNT(*) FROM copy_from_generator_error", &[])
        .await
        .expect("中止後の問い合わせに失敗しました");
    assert_eq!(
        row.get::<i64>(0).expect("件数を読み取れませんでした"),
        0,
        "中止した COPY の行が取り込まれています"
    );
    let row = conn
        .query_one("SELECT pg_backend_pid()", &[])
        .await
        .expect("バックエンド ID の取得に失敗しました");
    assert_eq!(
        row.get::<i32>(0)
            .expect("バックエンド ID を読み取れませんでした"),
        i32::try_from(pid).expect("バックエンド ID が int4 に収まりません"),
        "COPY の中止で別のバックエンドに接続し直しています"
    );
}

/// 行の列数が指定と一致しない場合に COPY を中止し、接続を再利用できることを
/// 確認する。
#[tokio::test]
async fn test_copy_from_rows_row_length_mismatch_aborts_copy() {
    helpers::init_tracing();
    let (options, _node) = helpers::build_postgres_options().await;
    let mut conn = helpers::connect(&options).await;
    create_table(
        &mut conn,
        "copy_from_mismatch",
        "id int4 NOT NULL, name text NOT NULL",
    )
    .await;

    let rows = vec![
        vec![Value::Int4(1), Value::Text("ok".to_string())],
        vec![Value::Int4(2)],
    ];
    let error = copy_from_rows(&mut conn, &["copy_from_mismatch"], &["id", "name"], &rows)
        .await
        .expect_err("列数が足りない行が受理されました");
    assert!(
        matches!(error, Error::InterfaceError { .. }),
        "列数のエラーが InterfaceError ではありません: {error:?}"
    );
    assert!(conn.is_open(), "COPY の中止で接続が閉じました");
    assert!(!conn.is_busy(), "COPY の中止後も接続が BUSY のままです");
    let row = conn
        .query_one("SELECT COUNT(*) FROM copy_from_mismatch", &[])
        .await
        .expect("中止後の問い合わせに失敗しました");
    assert_eq!(
        row.get::<i64>(0).expect("件数を読み取れませんでした"),
        0,
        "中止した COPY の行が取り込まれています"
    );
}

/// NUL を含む値では COPY を中止し、接続を再利用できることを確認する。
#[tokio::test]
async fn test_copy_from_rows_rejects_nul_value() {
    helpers::init_tracing();
    let (options, _node) = helpers::build_postgres_options().await;
    let mut conn = helpers::connect(&options).await;
    create_table(&mut conn, "copy_from_nul", "name text").await;

    let rows = vec![vec![Value::Text("before\0after".to_string())]];
    let error = copy_from_rows(&mut conn, &["copy_from_nul"], &["name"], &rows)
        .await
        .expect_err("NUL を含む値が受理されました");
    assert!(
        matches!(error, Error::InterfaceError { .. }),
        "NUL のエラーが InterfaceError ではありません: {error:?}"
    );
    assert!(conn.is_open(), "COPY の中止で接続が閉じました");
    assert!(!conn.is_busy(), "COPY の中止後も接続が BUSY のままです");
    let row = conn
        .query_one("SELECT COUNT(*) FROM copy_from_nul", &[])
        .await
        .expect("中止後の問い合わせに失敗しました");
    assert_eq!(
        row.get::<i64>(0).expect("件数を読み取れませんでした"),
        0,
        "中止した COPY の行が取り込まれています"
    );
}

/// 不正な識別子と列の指定をサーバーへ送る前に拒否し、接続を変更しないことを
/// 確認する。
#[tokio::test]
async fn test_copy_from_rejects_invalid_identifiers() {
    helpers::init_tracing();
    let (options, _node) = helpers::build_postgres_options().await;
    let mut conn = helpers::connect(&options).await;
    create_table(&mut conn, "copy_from_invalid", "name text").await;

    let rows = vec![vec![Value::Text("x".to_string())]];
    let cases: [(&[&str], &[&str]); 8] = [
        (&[], &["name"]),
        (&["a", "b", "c"], &["name"]),
        (&["copy_from_invalid"], &[]),
        (&[""], &["name"]),
        (&["copy_from_invalid"], &[""]),
        (&["copy_from_invalid\0"], &["name"]),
        (&["copy_from_invalid"], &["na\0me"]),
        (&["", "copy_from_invalid"], &["name"]),
    ];
    for (table, columns) in cases {
        let error = copy_from_rows(&mut conn, table, columns, &rows)
            .await
            .expect_err("不正な識別子が受理されました");
        assert!(
            matches!(error, Error::InterfaceError { .. }),
            "InterfaceError ではありません: {error:?}"
        );
        assert!(conn.is_open(), "識別子の検証で接続が閉じました");
        assert!(!conn.is_busy(), "識別子の検証で接続が BUSY になりました");
    }
    let row = conn
        .query_one("SELECT COUNT(*) FROM copy_from_invalid", &[])
        .await
        .expect("識別子の検証後の問い合わせに失敗しました");
    assert_eq!(
        row.get::<i64>(0).expect("件数を読み取れませんでした"),
        0,
        "識別子の検証で行が取り込まれています"
    );
}

/// サーバーが行データを拒否した場合にエラーを返し、接続を再利用できることを
/// 確認する。
#[tokio::test]
async fn test_copy_from_rows_server_error_keeps_connection_usable() {
    helpers::init_tracing();
    let (options, _node) = helpers::build_postgres_options().await;
    let mut conn = helpers::connect(&options).await;
    create_table(
        &mut conn,
        "copy_from_server_error",
        "quantity int4 NOT NULL",
    )
    .await;

    let rows = vec![vec![Value::Text("not an integer".to_string())]];
    let error = copy_from_rows(&mut conn, &["copy_from_server_error"], &["quantity"], &rows)
        .await
        .expect_err("整数でない値が受理されました");
    assert_eq!(error.code(), Some("22P02"), "想定外のエラーです: {error:?}");
    assert!(conn.is_open(), "サーバーエラーで接続が閉じました");
    assert!(
        !conn.is_busy(),
        "サーバーエラーの後も接続が BUSY のままです"
    );
    let row = conn
        .query_one("SELECT COUNT(*) FROM copy_from_server_error", &[])
        .await
        .expect("サーバーエラー後の問い合わせに失敗しました");
    assert_eq!(
        row.get::<i64>(0).expect("件数を読み取れませんでした"),
        0,
        "拒否された COPY の行が取り込まれています"
    );
}
