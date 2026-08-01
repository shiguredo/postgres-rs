// Copyright 2026, Shiguredo Inc.
// SPDX-License-Identifier: Apache-2.0

//! saslprep モジュールの Property-Based Testing。
//!
//! 期待値は実装の表を使わず、RFC 4013 と Unicode の定義からテスト側で独立に決める。
//! 1 文字ずつの期待値を連結して文字列全体の期待値にできるよう、隣の文字と合成や
//! 並べ替えが起きない単位 (部品) を組み合わせて入力を作る。
//! RFC 4013 や Unicode の正規化の定義が将来変われば、この対応表も見直す。

use shiguredo_postgres::saslprep::saslprep;
use std::cell::Cell;

/// 入力の部品と、SASLprep 後の期待値。
///
/// どの部品も起点文字で始まり、結合文字で終わらないため、部品の境界をまたいだ
/// 合成や並べ替えは起きない。
const PARTS: &[(&str, &str)] = &[
    // 印字可能な ASCII はそのまま残る。
    ("a", "a"),
    ("Z", "Z"),
    ("0", "0"),
    ("~", "~"),
    (" ", " "),
    // RFC 4013 2.1 節: ASCII 以外の空白 (RFC 3454 の表 C.1.2) は U+0020 に写像する。
    ("\u{00A0}", " "),
    ("\u{2003}", " "),
    ("\u{3000}", " "),
    // U+200B は表 C.1.2 と表 B.1 の両方に載っている。PostgreSQL 19 の
    // src/common/saslprep.c の pg_saslprep は空白の判定を先に行い、U+0020 に写像する。
    ("\u{200B}", " "),
    // RFC 4013 2.1 節: 何にも写像しない文字 (RFC 3454 の表 B.1) は取り除く。
    ("\u{00AD}", ""),
    ("\u{200C}", ""),
    ("\u{FEFF}", ""),
    // 互換分解 (NFKC)。
    ("\u{FF21}", "A"),
    ("\u{FB01}", "fi"),
    ("\u{2168}", "IX"),
    ("\u{00AA}", "a"),
    ("\u{00B5}", "\u{03BC}"),
    // 正準分解した後に再合成する。分解済みの入力も合成済みの文字になる。
    ("e\u{0301}", "\u{00E9}"),
    ("\u{00E9}", "\u{00E9}"),
    // 結合クラスの異なる 2 つの結合文字は、どちらの順でも正規順序に並べ替えてから
    // 合成する。U+0323 (クラス 220) と U+0302 (クラス 230) で U+1EAD になる。
    ("a\u{0323}\u{0302}", "\u{1EAD}"),
    ("a\u{0302}\u{0323}", "\u{1EAD}"),
    // ハングルの字母は音節に合成する (Unicode Standard 3.12 節)。
    // 初声 U+1100 と中声 U+1161 は U+AC00 (가)、終声 U+11A8 を足すと U+AC01 (각) になる。
    ("\u{1100}\u{1161}", "\u{AC00}"),
    ("\u{1100}\u{1161}\u{11A8}", "\u{AC01}"),
    ("\u{1112}\u{1175}\u{11C2}", "\u{D7A3}"),
    ("\u{AC01}", "\u{AC01}"),
];

/// SASLprep の写像、互換分解、正規順序、再合成は、部品ごとの期待値を連結したものになる。
///
/// 写像の結果が空なら失敗 (`None`) になる。
#[test]
fn prop_saslprep_matches_independent_expectation() -> noprop::TestResult {
    let seed = noprop::seed_from_env_or_time("POSTGRES_RS_SEED")?;
    let mut runner = noprop::Runner::new(seed);
    // 空になる入力と、ASCII 以外を含む入力が一度も起きないと検証が空虚になるため数える。
    let emptied = Cell::new(0usize);
    let non_ascii = Cell::new(0usize);
    runner.run(512, |ctx| {
        let count = noprop::sample_usize_in(ctx, 1..=8);
        let mut input = String::new();
        let mut expected = String::new();
        for _ in 0..count {
            let (part, part_expected) = noprop::sample_choice(ctx, PARTS);
            input.push_str(part);
            expected.push_str(part_expected);
        }
        let result = saslprep(&input);
        if expected.is_empty() {
            emptied.set(emptied.get() + 1);
            assert_eq!(result, None, "写像の結果が空の {input:?} を受け付けました");
        } else {
            assert_eq!(
                result.as_deref(),
                Some(expected.as_str()),
                "{input:?} の SASLprep の結果が期待値と違います"
            );
        }
        if !input.is_ascii() {
            non_ascii.set(non_ascii.get() + 1);
        }
        Ok(())
    })?;
    assert!(
        emptied.get() > 0,
        "写像の結果が空になる入力が一度も検証されませんでした\n{runner}"
    );
    assert!(
        non_ascii.get() > 0,
        "ASCII 以外を含む入力が一度も検証されませんでした\n{runner}"
    );
    Ok(())
}

/// アラビア文字の基本の字母 (U+0628 から U+063A)。
///
/// RFC 3454 の表 D.1 の RandALCat (右から左へ書く文字) で、Unicode 3.2 で割り当て済み、
/// 分解を持たないため NFKC で変わらない。
fn sample_arabic_letter(ctx: &mut noprop::TestCaseContext) -> char {
    let code = noprop::sample_u32_in(ctx, 0x0628..=0x063A);
    char::from_u32(code).expect("アラビア文字の符号位置がスカラー値ではありません")
}

/// RFC 3454 6 節の双方向文字の規則を検証する。
///
/// RandALCat の文字だけの文字列はそのまま受け付ける。LCat の文字 (ASCII の英字) を
/// 含む場合と、先頭か末尾が RandALCat でない場合 (ASCII の数字) は失敗する。
#[test]
fn prop_saslprep_bidirectional_rule() -> noprop::TestResult {
    let seed = noprop::seed_from_env_or_time("POSTGRES_RS_SEED")?;
    let mut runner = noprop::Runner::new(seed);
    runner.run(256, |ctx| {
        let length = noprop::sample_usize_in(ctx, 1..=8);
        let arabic: String = (0..length).map(|_| sample_arabic_letter(ctx)).collect();
        match noprop::sample_usize_in(ctx, 0..=3) {
            0 => {
                assert_eq!(
                    saslprep(&arabic).as_deref(),
                    Some(arabic.as_str()),
                    "RandALCat だけの文字列が変化しました"
                );
            }
            1 => {
                // LCat の文字を任意の位置に混ぜる。
                let position = noprop::sample_usize_in(ctx, 0..=length);
                let mut mixed: Vec<char> = arabic.chars().collect();
                mixed.insert(position, 'a');
                let mixed: String = mixed.into_iter().collect();
                assert_eq!(
                    saslprep(&mixed),
                    None,
                    "LCat を含む {mixed:?} を受け付けました"
                );
            }
            2 => {
                // 先頭が RandALCat でない (数字は RandALCat でも LCat でもない)。
                let text = format!("1{arabic}");
                assert_eq!(
                    saslprep(&text),
                    None,
                    "先頭が数字の {text:?} を受け付けました"
                );
            }
            _ => {
                // 末尾が RandALCat でない。
                let text = format!("{arabic}1");
                assert_eq!(
                    saslprep(&text),
                    None,
                    "末尾が数字の {text:?} を受け付けました"
                );
            }
        }
        Ok(())
    })?;
    Ok(())
}
