// Copyright 2026, Shiguredo Inc.
// SPDX-License-Identifier: Apache-2.0

//! SASLprep の fuzz ターゲット。

#![no_main]

use libfuzzer_sys::fuzz_target;
use shiguredo_postgres::saslprep::saslprep;

fuzz_target!(|data: &[u8]| {
    // 任意の Unicode 文字列に対して、写像、禁止文字と双方向文字の検査、NFKC が
    // パニックしないことを検証する。
    let Ok(text) = std::str::from_utf8(data) else {
        return;
    };
    let result = saslprep(text);
    // 印字可能な ASCII だけの空でない文字列は、写像も正規化も恒等である。
    if !text.is_empty() && text.bytes().all(|byte| (0x20..=0x7E).contains(&byte)) {
        assert_eq!(
            result.as_deref(),
            Some(text),
            "印字可能な ASCII の文字列が変化しました"
        );
    }
});
