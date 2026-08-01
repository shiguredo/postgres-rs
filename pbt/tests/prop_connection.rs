// Copyright 2026, Shiguredo Inc.
// SPDX-License-Identifier: Apache-2.0

//! connection モジュールの接続文字列と URL の解析の Property-Based Testing。
//!
//! 値をテスト側で独立に符号化 (引用、バックスラッシュによるエスケープ、パーセント符号化) して
//! 接続文字列や URL を組み立て、解析した設定が元の値と一致することを検証する。
//! 符号化の規則は PostgreSQL 19 文書 §32.1.1.1 Keyword/Value Connection Strings と
//! §32.1.1.2 Connection URIs による。規則が将来変われば、この符号化も見直す。

use shiguredo_postgres::connection::ConnectOptions;

/// 値に使う文字。区切りや引用に使う記号、空白、ASCII 以外の文字を含む。
const VALUE_CHARS: &[char] = &[
    'a',
    'Z',
    '0',
    '_',
    '-',
    ' ',
    '\t',
    '\'',
    '\\',
    '=',
    '%',
    '@',
    ':',
    '/',
    '?',
    '&',
    '#',
    '+',
    ',',
    ';',
    '"',
    'é',
    '日',
    '\u{3000}',
    '\u{1F600}',
];

/// 0 文字から 12 文字の値を引く。
fn sample_value(ctx: &mut noprop::TestCaseContext) -> String {
    let length = noprop::sample_usize_in(ctx, 0..=12);
    (0..length)
        .map(|_| noprop::sample_choice(ctx, VALUE_CHARS))
        .collect()
}

/// C ロケールの isspace が真になる文字か。libpq はこれらを接続文字列の区切りとして扱う。
fn is_c_space(c: char) -> bool {
    matches!(c, ' ' | '\t' | '\n' | '\r' | '\x0B' | '\x0C')
}

/// 値を単一引用符で囲んで書く。引用符とバックスラッシュはバックスラッシュでエスケープする。
fn quoted(value: &str) -> String {
    let mut out = String::from("'");
    for c in value.chars() {
        if c == '\'' || c == '\\' {
            out.push('\\');
        }
        out.push(c);
    }
    out.push('\'');
    out
}

/// 値を引用符なしで書く。空白とバックスラッシュ、先頭の単一引用符をエスケープする。
///
/// 空の値は引用符なしでは書けないため、呼び出し側が引用する。
fn unquoted(value: &str) -> String {
    let mut out = String::new();
    for (index, c) in value.chars().enumerate() {
        if is_c_space(c) || c == '\\' || (index == 0 && c == '\'') {
            out.push('\\');
        }
        out.push(c);
    }
    out
}

/// 値を引用ありと引用なしのどちらかで書く。
fn encode_conninfo_value(ctx: &mut noprop::TestCaseContext, value: &str) -> String {
    if value.is_empty() || noprop::sample_bool(ctx) {
        quoted(value)
    } else {
        unquoted(value)
    }
}

/// URL の非予約文字 (RFC 3986 2.3 節の unreserved) 以外をパーセント符号化する。
///
/// 16 進数の大文字と小文字はどちらも受け付けられるため、文字ごとに引いて混ぜる。
fn percent_encode(ctx: &mut noprop::TestCaseContext, value: &str) -> String {
    let mut out = String::new();
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
            out.push(char::from(byte));
        } else if noprop::sample_bool(ctx) {
            out.push_str(&format!("%{byte:02X}"));
        } else {
            out.push_str(&format!("%{byte:02x}"));
        }
    }
    out
}

/// 接続文字列に書いた user、password、dbname、application_name が、解析後の設定と一致する。
///
/// 値は引用ありと引用なしの両方で書き、キーと `=` の間と値の間の空白も変える。
#[test]
fn prop_conninfo_values_roundtrip() -> noprop::TestResult {
    let seed = noprop::seed_from_env_or_time("POSTGRES_RS_SEED")?;
    let mut runner = noprop::Runner::new(seed);
    runner.run(512, |ctx| {
        let user = sample_value(ctx);
        let password = sample_value(ctx);
        let database = sample_value(ctx);
        let application_name = sample_value(ctx);
        let mut conninfo = String::new();
        for (key, value) in [
            ("user", &user),
            ("password", &password),
            ("dbname", &database),
            ("application_name", &application_name),
        ] {
            // キーの前の空白と、`=` の前後の空白は省略できる。
            let before = noprop::sample_choice(ctx, &[" ", "\t", "  "]);
            let around = noprop::sample_choice(ctx, &["", " "]);
            let encoded = encode_conninfo_value(ctx, value);
            conninfo.push_str(&format!("{before}{key}{around}={around}{encoded}"));
        }
        let options = ConnectOptions::from_conninfo(&conninfo)
            .unwrap_or_else(|e| panic!("接続文字列 {conninfo:?} を解析できません: {e}"));
        assert_eq!(options.user, user, "{conninfo:?} の user が違います");
        assert_eq!(
            options.password,
            password.as_bytes(),
            "{conninfo:?} の password が違います"
        );
        assert_eq!(
            options.database.as_deref(),
            Some(database.as_str()),
            "{conninfo:?} の dbname が違います"
        );
        assert_eq!(
            options.application_name.as_deref(),
            Some(application_name.as_str()),
            "{conninfo:?} の application_name が違います"
        );
        Ok(())
    })?;
    Ok(())
}

/// URL の userinfo、パス、クエリに書いた値が、パーセント復号した後の設定と一致する。
///
/// 空のパスはデータベース名の指定なしとして扱う。
#[test]
fn prop_url_values_roundtrip() -> noprop::TestResult {
    let seed = noprop::seed_from_env_or_time("POSTGRES_RS_SEED")?;
    let mut runner = noprop::Runner::new(seed);
    runner.run(512, |ctx| {
        let user = sample_value(ctx);
        let password = sample_value(ctx);
        let database = sample_value(ctx);
        let application_name = sample_value(ctx);
        let url = format!(
            "postgres://{}:{}@localhost:5433/{}?application_name={}",
            percent_encode(ctx, &user),
            percent_encode(ctx, &password),
            percent_encode(ctx, &database),
            percent_encode(ctx, &application_name)
        );
        let options = ConnectOptions::from_url(&url)
            .unwrap_or_else(|e| panic!("URL {url:?} を解析できません: {e}"));
        assert_eq!(options.user, user, "{url:?} の user が違います");
        assert_eq!(
            options.password,
            password.as_bytes(),
            "{url:?} の password が違います"
        );
        assert_eq!(options.host, "localhost", "{url:?} の host が違います");
        assert_eq!(options.port, 5433, "{url:?} の port が違います");
        let expected_database = (!database.is_empty()).then_some(database.as_str());
        assert_eq!(
            options.database.as_deref(),
            expected_database,
            "{url:?} の dbname が違います"
        );
        assert_eq!(
            options.application_name.as_deref(),
            Some(application_name.as_str()),
            "{url:?} の application_name が違います"
        );
        Ok(())
    })?;
    Ok(())
}
