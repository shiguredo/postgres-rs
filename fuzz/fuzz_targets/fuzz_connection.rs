// Copyright 2026, Shiguredo Inc.
// SPDX-License-Identifier: Apache-2.0

//! 接続文字列と URL の解析、接続設定の検証の fuzz ターゲット。

#![no_main]

use libfuzzer_sys::fuzz_target;
use shiguredo_postgres::connection::ConnectOptions;

fuzz_target!(|data: &[u8]| {
    // 任意の文字列に対して、接続文字列と URL の解析、設定の検証がパニックしないことを検証する。
    let Ok(text) = std::str::from_utf8(data) else {
        return;
    };
    if let Ok(options) = ConnectOptions::from_conninfo(text) {
        let _ = options.validate();
    }
    // URL の解析は先頭のスキームで分岐するため、スキームを付けた入力も試す。
    for url in [text.to_string(), format!("postgres://{text}")] {
        if let Ok(options) = ConnectOptions::from_url(&url) {
            let _ = options.validate();
        }
    }
});
