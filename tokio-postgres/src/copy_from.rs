// Copyright 2026, Shiguredo Inc.
// SPDX-License-Identifier: Apache-2.0

//! COPY FROM STDIN へ行データを送る構造化 API。
//!
//! PostgreSQL の COPY テキスト形式で [`Value`] の行をエンコードし、
//! [`Connection`] の COPY 操作用メソッドを使って送信する。

use crate::connection::Connection;
use crate::converters::Value;
use crate::error::{Error, Result};

/// 1 つの CopyData に載せるデータの最大バイト数。
///
/// [`Connection::copy_in`] の分割単位と同じ 64 KiB にする。1 つのメッセージを
/// 大きくすると、送信キューが持つ複製も大きくなる。
const COPY_FROM_CHUNK_SIZE: usize = 64 * 1024;

/// 行のスライスを `COPY ... FROM STDIN` でテーブルへ挿入し、挿入した行数を返す。
///
/// `table` は `[スキーマ, テーブル]` または `[テーブル]` の識別子パーツで、
/// 各パーツを SQL の二重引用符で引用する。二重引用符そのものは 2 重にして
/// エスケープする。空文字列や NUL を含む識別子、空の `table`、3 つ以上の
/// テーブルパーツ、空の `columns` は [`Error::InterfaceError`] になる。
/// `columns` の各要素も同じ規則で引用する。PostgreSQL 19 文書 §4.1.1
/// Identifiers and Key Words のとおり、二重引用符で囲んだ識別子には NUL 以外の
/// 任意の文字を含められる。将来この規則が変わった場合はここを見直す。
///
/// `rows` の各行は `columns` と同じ個数の値を持つこと。値は
/// [`Value::to_bytes`] が返すテキスト表現を COPY テキスト形式へ変換して送る。
/// [`Value::Null`] は `\N` になり、空文字列は空のフィールドになる。
/// バックスラッシュ、タブ、改行、CR、制御文字は COPY テキスト形式のエスケープに
/// 変換する。[`Value::to_bytes`] が返したバイト列に NUL が含まれる場合は
/// [`Error::InterfaceError`] になる。
///
/// この関数は [`copy_from_with`] のクロージャ版で、`rows` の順に 1 行ずつ
/// 取り出して送る。
///
/// エラー時の契約は次のとおり。
///
/// - 識別子・列の指定が不正な場合は、サーバーへ要求を送る前に
///   [`Error::InterfaceError`] を返す。接続は変更しない。
/// - 行の個数と列の個数の不一致と、[`Value::to_bytes`] の結果に含まれる NUL では、
///   [`Connection::send_copy_fail`] で COPY を中止し、[`Connection::finish_copy_in`]
///   でサーバーのエラー応答と同期応答を回収してから [`Error::InterfaceError`] を
///   返す。中止が正常に完了した場合、接続はアイドル状態に戻り、そのまま使い続けられる。
///   中止の送信や回収が失敗した場合も返すエラーは元のままで、接続は既存の
///   [`Connection`] の規約に従う。利用できない状態になった場合は
///   [`Connection::is_open`] が偽になる。
/// - [`Connection::copy_in_begin`]、行データや CopyDone の送信、
///   [`Connection::finish_copy_in`] で起きたトランスポートエラーはそのまま返す。
///   この場合 COPY を中止するメッセージは送らず、接続の状態は
///   [`Connection::copy_in`] と同じである。
/// - サーバーが文の開始や行データを拒否した場合は、それぞれ
///   [`Connection::copy_in_begin`] と [`Connection::finish_copy_in`] が返す
///   サーバーエラーをそのまま返す。COPY が開始済みなら文はロールバックされ、
///   接続は同期済みのアイドル状態に戻る。
pub async fn copy_from_rows(
    connection: &mut Connection,
    table: &[&str],
    columns: &[&str],
    rows: &[Vec<Value>],
) -> Result<i64> {
    let mut rows = rows.iter();
    copy_from_with(
        connection,
        table,
        columns,
        move || -> Result<Option<Vec<Value>>> { Ok(rows.next().cloned()) },
    )
    .await
}

/// `next_row` から 1 行ずつ取り出して `COPY ... FROM STDIN` でテーブルへ挿入し、
/// 挿入した行数を返す。
///
/// `next_row` は呼び出すたびに次の 1 行を返す。`Ok(None)` を返すと入力を終える。
/// 行は取得のたびに COPY テキスト形式へエンコードし、64 KiB 程度の CopyData に
/// 分けて送る。すべての行を先にメモリへためない。
/// 行の値の個数が `columns` の個数と一致しない場合も、行のエンコードエラーとして
/// 扱う。
///
/// `table` と `columns` の引用と検証の規則は [`copy_from_rows`] と同じ。
///
/// エラー時の契約は次のとおり。
///
/// - 識別子・列の指定が不正な場合は、サーバーへ要求を送る前に
///   [`Error::InterfaceError`] を返す。接続は変更しない。
/// - `next_row` が返したエラー、行の個数と列の個数の不一致、[`Value::to_bytes`] の
///   結果に含まれる NUL では、[`Connection::send_copy_fail`] で COPY を中止し、
///   [`Connection::finish_copy_in`] でサーバーのエラー応答と同期応答を回収してから、
///   元のエラーを返す。中止が正常に完了した場合、接続はアイドル状態に戻り、
///   そのまま使い続けられる。中止の送信や回収が失敗した場合も返すエラーは元のままで、
///   接続は既存の [`Connection`] の規約に従う。利用できない状態になった場合は
///   [`Connection::is_open`] が偽になる。
/// - [`Connection::copy_in_begin`]、行データや CopyDone の送信、
///   [`Connection::finish_copy_in`] で起きたトランスポートエラーはそのまま返す。
///   この場合 COPY を中止するメッセージは送らず、接続の状態は
///   [`Connection::copy_in`] と同じである。
/// - サーバーが文の開始や行データを拒否した場合は、それぞれ
///   [`Connection::copy_in_begin`] と [`Connection::finish_copy_in`] が返す
///   サーバーエラーをそのまま返す。COPY が開始済みなら文はロールバックされ、
///   接続は同期済みのアイドル状態に戻る。
pub async fn copy_from_with<F>(
    connection: &mut Connection,
    table: &[&str],
    columns: &[&str],
    mut next_row: F,
) -> Result<i64>
where
    F: FnMut() -> Result<Option<Vec<Value>>>,
{
    let sql = copy_from_sql(table, columns)?;
    let column_count = columns.len();
    tracing::debug!(column_count, "Starting COPY FROM");
    connection.copy_in_begin(&sql).await?;

    let mut buffer = Vec::new();
    loop {
        let row = match next_row() {
            Ok(Some(row)) => row,
            Ok(None) => break,
            Err(error) => return abort_copy(connection, error).await,
        };
        if let Err(error) = encode_copy_text_row(&row, column_count, &mut buffer) {
            return abort_copy(connection, error).await;
        }
        // 行をため込みすぎないよう、一定量を超えたら送る。
        if buffer.len() >= COPY_FROM_CHUNK_SIZE {
            send_copy_buffer(connection, &mut buffer).await?;
        }
    }
    send_copy_buffer(connection, &mut buffer).await?;
    connection.send_copy_done().await?;
    let affected = connection.finish_copy_in().await?;
    tracing::debug!(affected_rows = affected, "Finished COPY FROM");
    Ok(affected)
}

/// `COPY "schema"."table" ("column", ...) FROM STDIN` を組み立てる。
///
/// `table` は 1 つまたは 2 つの識別子パーツ、`columns` は 1 つ以上の識別子パーツを
/// 受け付ける。空の `table`、3 つ以上のテーブルパーツ、空の `columns` は
/// [`Error::InterfaceError`] になる。
fn copy_from_sql(table: &[&str], columns: &[&str]) -> Result<String> {
    if table.is_empty() {
        return Err(Error::interface("COPY FROM requires a table identifier"));
    }
    if table.len() > 2 {
        return Err(Error::interface(
            "COPY FROM table identifier accepts one or two parts",
        ));
    }
    if columns.is_empty() {
        return Err(Error::interface("COPY FROM requires at least one column"));
    }
    let mut table_parts = Vec::new();
    for part in table {
        table_parts.push(quote_identifier(part)?);
    }
    let mut column_parts = Vec::new();
    for column in columns {
        column_parts.push(quote_identifier(column)?);
    }
    // PostgreSQL 19 文書 COPY (SQL コマンド) の構文に従い、テーブル名の後ろに
    // 列名のリストを括弧で並べる。列名を省略するとテーブルの全列が対象になるが、
    // この API では列と値の対応を明示するため必須にしている。
    Ok(format!(
        "COPY {} ({}) FROM STDIN",
        table_parts.join("."),
        column_parts.join(", ")
    ))
}

/// 識別子パーツを SQL の二重引用符で引用する。
///
/// 空文字列と NUL を含む識別子は [`Error::InterfaceError`] にする。
/// 二重引用符は 2 重にしてエスケープする。
fn quote_identifier(identifier: &str) -> Result<String> {
    if identifier.is_empty() {
        return Err(Error::interface("COPY FROM identifier must not be empty"));
    }
    if identifier.contains('\0') {
        return Err(Error::interface(
            "COPY FROM identifier must not contain NUL",
        ));
    }
    Ok(format!("\"{}\"", identifier.replace('"', "\"\"")))
}

/// 1 行を COPY テキスト形式で書き出す。
///
/// 各行は列の値をタブで区切り、末尾に改行を付ける。`column_count` と値の個数が
/// 一致しない行は [`Error::InterfaceError`] にする。
fn encode_copy_text_row(row: &[Value], column_count: usize, out: &mut Vec<u8>) -> Result<()> {
    if row.len() != column_count {
        return Err(Error::interface(format!(
            "COPY row has {} values but {} columns were specified",
            row.len(),
            column_count
        )));
    }
    for (index, value) in row.iter().enumerate() {
        if index > 0 {
            out.push(b'\t');
        }
        encode_copy_text_value(value, out)?;
    }
    out.push(b'\n');
    Ok(())
}

/// 1 つの値を COPY テキスト形式のフィールドとして書き出す。
///
/// [`Value::Null`] は `\N` にする。それ以外は [`Value::to_bytes`] の結果を
/// COPY テキスト形式の規則でエスケープする。NUL を含む値は
/// [`Error::InterfaceError`] にする。
///
/// PostgreSQL 19 文書 COPY (SQL コマンド) の Text Format 節では、フィールドの
/// 区切りはタブ、行の区切りは改行で、NULL はバックスラッシュと大文字の `N` の
/// 2 文字で表す。バックスラッシュ、タブ、改行、CR はバックスラッシュで始まる
/// エスケープに変換し、制御文字は文書化された専用エスケープまたは 8 進エスケープに
/// する。将来この規則が変わった場合はここを見直す。
fn encode_copy_text_value(value: &Value, out: &mut Vec<u8>) -> Result<()> {
    let Some(bytes) = value.to_bytes() else {
        out.extend_from_slice(b"\\N");
        return Ok(());
    };
    if bytes.contains(&0) {
        return Err(Error::interface("COPY value must not contain NUL"));
    }
    for &byte in &bytes {
        match byte {
            b'\\' => out.extend_from_slice(b"\\\\"),
            b'\t' => out.extend_from_slice(b"\\t"),
            b'\n' => out.extend_from_slice(b"\\n"),
            b'\r' => out.extend_from_slice(b"\\r"),
            // COPY テキスト形式には制御文字の専用エスケープがある。
            0x08 => out.extend_from_slice(b"\\b"),
            0x0b => out.extend_from_slice(b"\\v"),
            0x0c => out.extend_from_slice(b"\\f"),
            // その他の ASCII 制御文字は 3 桁の 8 進エスケープで送る。
            // COPY テキスト形式は 1 〜 3 桁の 8 進数を 1 バイトとして解釈する。
            0x01..=0x07 | 0x0e..=0x1f | 0x7f => push_octal_escape(out, byte),
            _ => out.push(byte),
        }
    }
    Ok(())
}

/// 1 バイトを 3 桁の 8 進エスケープ (`\ooo`) として書き出す。
fn push_octal_escape(out: &mut Vec<u8>, byte: u8) {
    const OCTAL_DIGITS: [u8; 8] = *b"01234567";
    out.push(b'\\');
    out.push(OCTAL_DIGITS[usize::from(byte >> 6)]);
    out.push(OCTAL_DIGITS[usize::from((byte >> 3) & 0x07)]);
    out.push(OCTAL_DIGITS[usize::from(byte & 0x07)]);
}

/// ためた COPY データを 64 KiB 以下の CopyData に分けて送り、バッファを空にする。
async fn send_copy_buffer(connection: &mut Connection, buffer: &mut Vec<u8>) -> Result<()> {
    if buffer.is_empty() {
        return Ok(());
    }
    // PostgreSQL 19 文書 §54.2.6 COPY Operations のとおり、CopyData の区切りは
    // 行の区切りと一致しなくてよい。1 つのメッセージが大きくなりすぎないよう
    // 分割する。
    for chunk in buffer.chunks(COPY_FROM_CHUNK_SIZE) {
        connection.send_copy_data(chunk).await?;
    }
    buffer.clear();
    Ok(())
}

/// COPY を中止し、サーバーのエラー応答と同期応答を回収してから `error` を返す。
///
/// CopyFail の送信や完了処理が失敗しても、呼び出し側には COPY を中止する原因となった
/// 元のエラーを返す。接続が使える状態かどうかは既存の [`Connection`] の規約に従う。
async fn abort_copy(connection: &mut Connection, error: Error) -> Result<i64> {
    tracing::debug!("Aborting COPY FROM after row error");
    match connection.send_copy_fail("copy_from aborted").await {
        Ok(()) => match connection.finish_copy_in().await {
            Ok(_) => {}
            Err(finish_error) => {
                if connection.is_open() {
                    // CopyFail を受けたサーバーはエラー応答を返す。これは正常な収束で、
                    // 接続は同期済みのアイドル状態に戻っている。
                    tracing::debug!(
                        error = %finish_error,
                        "COPY FROM abort was acknowledged with an error"
                    );
                } else {
                    tracing::warn!(
                        error = %finish_error,
                        "Connection closed while aborting COPY FROM"
                    );
                }
            }
        },
        Err(fail_error) => {
            tracing::warn!(
                error = %fail_error,
                "Failed to send CopyFail while aborting COPY FROM"
            );
        }
    }
    Err(error)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 識別子を二重引用符で引用し、二重引用符を 2 重にすることを確認する。
    #[test]
    fn test_quote_identifier() {
        assert_eq!(
            quote_identifier("plain").expect("識別子を引用できません"),
            "\"plain\"",
            "識別子の引用が一致しません"
        );
        assert_eq!(
            quote_identifier("odd\"name").expect("識別子を引用できません"),
            "\"odd\"\"name\"",
            "二重引用符のエスケープが一致しません"
        );
        for identifier in ["", "nul\0name"] {
            let error = quote_identifier(identifier).expect_err("不正な識別子が受理されました");
            assert!(
                matches!(error, Error::InterfaceError { .. }),
                "識別子のエラーが InterfaceError ではありません: {error:?}"
            );
        }
    }

    /// COPY 文のテーブルと列の並びを確認する。
    #[test]
    fn test_copy_from_sql() {
        let sql = copy_from_sql(&["public", "test_items"], &["name", "quantity"])
            .expect("COPY 文を組み立てられません");
        assert_eq!(
            sql, "COPY \"public\".\"test_items\" (\"name\", \"quantity\") FROM STDIN",
            "COPY 文が一致しません"
        );

        let sql = copy_from_sql(&["test_items"], &["select", "odd\"column"])
            .expect("COPY 文を組み立てられません");
        assert_eq!(
            sql, "COPY \"test_items\" (\"select\", \"odd\"\"column\") FROM STDIN",
            "単一パートの COPY 文が一致しません"
        );
    }

    /// 不正なテーブルと列の指定をすべてエラーにすることを確認する。
    #[test]
    fn test_copy_from_sql_rejects_invalid_arguments() {
        let cases: [(&[&str], &[&str]); 8] = [
            (&[], &["name"]),
            (&["a", "b", "c"], &["name"]),
            (&["test_items"], &[]),
            (&[""], &["name"]),
            (&["public", ""], &["name"]),
            (&["test_items"], &[""]),
            (&["test\0items"], &["name"]),
            (&["test_items"], &["na\0me"]),
        ];
        for (table, columns) in cases {
            let error = copy_from_sql(table, columns).expect_err("不正な指定が受理されました");
            assert!(
                matches!(error, Error::InterfaceError { .. }),
                "InterfaceError ではありません: {error:?}"
            );
        }
    }

    /// COPY テキスト形式の NULL、特殊文字、制御文字、値の変換を確認する。
    #[test]
    fn test_encode_copy_text_row() {
        let row = vec![
            Value::Null,
            Value::Text("tab\tline\nret\rback\\slash".to_string()),
            Value::Text("\\N".to_string()),
            Value::Text(String::new()),
            Value::Text("\x08\x0b\x0c\x07\x7f".to_string()),
            Value::Bytes(vec![0xde, 0xad]),
            Value::Int4(42),
            Value::Bool(false),
        ];
        let mut out = Vec::new();
        encode_copy_text_row(&row, row.len(), &mut out)
            .expect("COPY テキスト形式へエンコードできません");
        let expected = concat!(
            "\\N\t",
            "tab\\tline\\nret\\rback\\\\slash\t",
            "\\\\N\t",
            "\t",
            "\\b\\v\\f\\007\\177\t",
            "\\\\xdead\t",
            "42\t",
            "f\n",
        );
        assert_eq!(
            String::from_utf8(out).expect("ASCII 文字列として解釈できません"),
            expected,
            "COPY テキスト形式のエンコードが一致しません"
        );
    }

    /// COPY テキスト形式にできない NUL を含む値を拒否することを確認する。
    #[test]
    fn test_encode_copy_text_row_rejects_nul_value() {
        let mut out = Vec::new();
        let row = vec![Value::Text("before\0after".to_string())];
        let error =
            encode_copy_text_row(&row, 1, &mut out).expect_err("NUL を含む値が受理されました");
        assert!(
            matches!(error, Error::InterfaceError { .. }),
            "NUL のエラーが InterfaceError ではありません: {error:?}"
        );
    }

    /// 列数が一致しない行を拒否することを確認する。
    #[test]
    fn test_encode_copy_text_row_rejects_column_count_mismatch() {
        let mut out = Vec::new();
        let row = vec![Value::Int4(1), Value::Int4(2)];
        let error =
            encode_copy_text_row(&row, 1, &mut out).expect_err("列数より多い行が受理されました");
        assert!(
            matches!(error, Error::InterfaceError { .. }),
            "列数のエラーが InterfaceError ではありません: {error:?}"
        );

        let mut out = Vec::new();
        let row = vec![Value::Int4(1)];
        let error =
            encode_copy_text_row(&row, 2, &mut out).expect_err("列数より少ない行が受理されました");
        assert!(
            matches!(error, Error::InterfaceError { .. }),
            "列数のエラーが InterfaceError ではありません: {error:?}"
        );
    }
}
