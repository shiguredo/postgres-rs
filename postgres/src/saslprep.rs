// Copyright 2026, Shiguredo Inc.
// SPDX-License-Identifier: Apache-2.0

//! SASLprep (RFC 4013)。
//!
//! SCRAM のパスワードに適用する。失敗したパスワードは呼び出し側が
//! 生のバイト列のまま使う。PostgreSQL の `pg_saslprep` と同じく、
//! 写像の結果が空なら失敗である。
//!
//! 禁止文字・未割り当て・双方向文字の検査は、NFKC の前の写像後の入力に対して行う。
//! RFC 4013 は正規化後の文字列を検査するが、PostgreSQL の `pg_saslprep` は
//! 写像後の入力を検査し、失敗した場合は生のパスワードを使う。SCRAM の
//! SaltedPassword をサーバーと一致させるため、PostgreSQL の順序に合わせる。
//!
//! 文字クラスは RFC 3454 (Unicode 3.2) の表を使う。この検査を通る文字は
//! Unicode 3.2 で割り当て済みの文字だけであり、Unicode の正規化は
//! 割り当て済みの文字に対して安定しているため、NFKC の表が Unicode 16.0 でも
//! 17.0 でも結果は変わらない。
//! RFC 4013 の後継の扱いや PostgreSQL の `pg_saslprep` が将来変わった場合は見直す。

mod classes;
mod nfkc;

use std::cmp::Ordering;

/// 符号位置が両端を含む範囲表にあるか。範囲は重ならず昇順である。
fn in_ranges(code: u32, ranges: &[(u32, u32)]) -> bool {
    ranges
        .binary_search_by(|(start, end)| {
            if code > *end {
                Ordering::Less
            } else if code < *start {
                Ordering::Greater
            } else {
                Ordering::Equal
            }
        })
        .is_ok()
}

/// RFC 4013 2.1 節の写像を 1 文字に適用する。
///
/// ASCII 以外の空白 (RFC 3454 の表 C.1.2) は空白 (U+0020) に、何にも写像しない文字
/// (表 B.1) は削除して `None` を返す。それ以外はそのまま返す。
fn map_code(code: u32) -> Option<u32> {
    if in_ranges(code, classes::NON_ASCII_SPACE) {
        Some(0x20)
    } else if in_ranges(code, classes::MAPPED_TO_NOTHING) {
        None
    } else {
        Some(code)
    }
}

/// RFC 4013 2.3 節の禁止文字か、2.5 節の未割り当ての符号位置 (RFC 3454 の表 A.1) か。
fn prohibited(code: u32) -> bool {
    in_ranges(code, classes::PROHIBITED) || in_ranges(code, classes::UNASSIGNED)
}

/// RFC 3454 6 節の双方向文字の規則に反するか。
///
/// RandALCat の文字 (右から左へ書く文字) を含む場合は、LCat の文字 (左から右へ書く文字) を
/// 含まず、先頭と末尾がどちらも RandALCat でなければならない。RandALCat の文字を含まない
/// 文字列は検査しない。`codes` は空でないことを呼び出し側が保証する。
fn bidirectional_violation(codes: &[u32]) -> bool {
    if !codes.iter().any(|code| in_ranges(*code, classes::RANDAL)) {
        return false;
    }
    if codes.iter().any(|code| in_ranges(*code, classes::LCAT)) {
        return true;
    }
    let first = codes[0];
    let last = codes[codes.len() - 1];
    !in_ranges(first, classes::RANDAL) || !in_ranges(last, classes::RANDAL)
}

/// `input` に SASLprep を適用する。禁止なら `None`。
pub fn saslprep(input: &str) -> Option<String> {
    if input.is_empty() {
        return None;
    }
    // 印字可能な ASCII は写像も NFKC も恒等で、禁止文字を含まない。
    if input.bytes().all(|byte| (0x20..=0x7E).contains(&byte)) {
        return Some(input.to_string());
    }
    let mut mapped = Vec::new();
    for ch in input.chars() {
        if let Some(code) = map_code(ch as u32) {
            mapped.push(code);
        }
    }
    if mapped.is_empty() {
        return None;
    }
    // PostgreSQL の pg_saslprep と同じく、NFKC の前の入力で禁止文字と
    // 双方向文字を検査する。ここで拒否した場合は呼び出し側が生のパスワードを使う。
    if mapped.iter().any(|code| prohibited(*code)) || bidirectional_violation(&mapped) {
        return None;
    }
    let normalized = nfkc::nfkc(&mapped);
    Some(
        normalized
            .into_iter()
            .map(|code| char::from_u32(code).expect("SASLprep output is a scalar value"))
            .collect(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_rfc4013_examples() {
        // RFC 4013 3. の例。
        assert_eq!(saslprep("I\u{00AD}X").as_deref(), Some("IX"));
        assert_eq!(saslprep("user").as_deref(), Some("user"));
        assert_eq!(saslprep("USER").as_deref(), Some("USER"));
        assert_eq!(saslprep("\u{00AA}").as_deref(), Some("a"));
        assert_eq!(saslprep("\u{2168}").as_deref(), Some("IX"));
        assert_eq!(saslprep("\u{0007}"), None);
        // アラビア文字のあとに ASCII 数字。RandAL と L が混在する。
        assert_eq!(saslprep("\u{0627}1"), None);
    }

    /// ASCII 以外の空白を空白に置き換え、
    /// 何もないものに対応付ける文字 (U+00AD、U+FEFF) を取り除くことを確認する。
    /// 結果が空文字列になる入力を拒否することも確認する。
    #[test]
    fn test_space_mapping_and_empty_mapping() {
        assert_eq!(saslprep("x\u{00A0}y").as_deref(), Some("x y"));
        assert_eq!(saslprep("\u{00AD}"), None);
        assert_eq!(saslprep(""), None);
        assert_eq!(saslprep("\u{FEFF}a").as_deref(), Some("a"));
    }

    #[test]
    fn test_checks_prohibited_characters_before_nfkc() {
        // PostgreSQL の pg_saslprep は NFKC 前の入力で禁止文字と未割り当てを検査する。
        // U+1D2C は NFKC で 'A' になるが、Unicode 3.2 では未割り当てのため拒否する。
        // 正規化後の文字列だけを検査すると受理してしまい、サーバーと SaltedPassword が
        // 食い違って SCRAM 認証に失敗する。
        assert_eq!(saslprep("\u{1D2C}"), None);
        // U+0340 は NFKC で U+0300 になるが、入力時点で禁止文字である。
        assert_eq!(saslprep("\u{0340}"), None);
        // U+A7F1 は Unicode 3.2 では未割り当てである。
        assert_eq!(saslprep("\u{A7F1}"), None);
    }
}
