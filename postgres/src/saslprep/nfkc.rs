// Copyright 2026, Shiguredo Inc.
// SPDX-License-Identifier: Apache-2.0

//! NFKC。Unicode Standard Annex #15 の分解、正規順序、再合成。
//!
//! 処理の順序と表の形は PostgreSQL 19.0 の `src/common/unicode_norm.c` の
//! `unicode_normalize` と同じにしている。分解表は Unicode 17.0 のデータである。
//! PostgreSQL 19 も Unicode 17.0 を使う (`src/include/common/unicode_version.h`)。
//! SASLprep の検査を通る文字は Unicode 3.2 で割り当て済みであり、割り当て済みの文字の
//! 正規化は安定しているため、Unicode の版が違う PostgreSQL とも結果は一致する。
//! PostgreSQL が正規化の処理や表の形を変えた場合は見直す。

mod decomp;
mod table;

/// 1 文字の分解。
#[derive(Clone, Copy)]
pub(super) struct Decomp {
    /// 符号位置。
    pub cp: u32,
    /// 正規結合クラス。
    pub class: u8,
    /// 下位 5 ビットが分解長。互換分解・インライン・再合成禁止のフラグを含む。
    pub flags: u8,
    /// インラインなら分解先の符号位置、そうでなければ `CODEPOINTS` の中の分解先の先頭の添字。
    pub index: u16,
}

// `flags` のビット。PostgreSQL 19.0 の unicode_norm_table.h の DECOMP_COMPAT、DECOMP_INLINE、
// DECOMP_NO_COMPOSE と同じ値である。
/// 互換分解 (NFKC だけが使う分解)。
const COMPAT: u8 = 0x20;
/// 分解先が 1 文字で、`CODEPOINTS` を使わず `index` に符号位置を直接持つ。
const INLINE: u8 = 0x40;
/// 合成除外など、再合成に使わない分解。
const NO_COMPOSE_BIT: u8 = 0x80;

// ハングル音節の算術的な分解と合成の定数。Unicode Standard の第 3 章 3.12 節
// Conjoining Jamo Behavior の定義による。音節は表に載せず、計算で求める。
/// ハングル音節の先頭 (가)。
const SBASE: u32 = 0xAC00;
/// 初声字母の先頭。
const LBASE: u32 = 0x1100;
/// 中声字母の先頭。
const VBASE: u32 = 0x1161;
/// 終声字母の先頭の 1 つ前。終声の添字 0 は「終声なし」を表す。
const TBASE: u32 = 0x11A7;
/// 初声の数。
const LCOUNT: u32 = 19;
/// 中声の数。
const VCOUNT: u32 = 21;
/// 終声の数 (「終声なし」を含む)。
const TCOUNT: u32 = 28;
/// ハングル音節の数。
const SCOUNT: u32 = LCOUNT * VCOUNT * TCOUNT;

/// 分解先の文字数。0 は分解しない (正規結合クラスだけを持つ) 文字を表す。
fn size(entry: &Decomp) -> usize {
    usize::from(entry.flags & 0x1F)
}

/// 分解先を `index` に直接持つか。
fn is_inline(entry: &Decomp) -> bool {
    entry.flags & INLINE != 0
}

/// 再合成に使わない分解か。互換分解は正準合成の対象にならないため、合成除外と同じく扱う。
fn no_compose(entry: &Decomp) -> bool {
    entry.flags & (NO_COMPOSE_BIT | COMPAT) != 0
}

/// 符号位置の表の項目を探す。表は符号位置の昇順に並んでいる。
fn lookup(code: u32) -> Option<&'static Decomp> {
    let index = decomp::DECOMP
        .binary_search_by_key(&code, |entry| entry.cp)
        .ok()?;
    Some(&decomp::DECOMP[index])
}

/// 正規結合クラス。表にない文字は 0 (起点文字) である。
fn class_of(code: u32) -> u8 {
    lookup(code).map(|entry| entry.class).unwrap_or(0)
}

/// `code` を完全に分解して `out` に足す。
///
/// 分解先にも分解できる文字があるため、表をたどって再帰的に分解する。
/// 互換分解と正準分解の両方を使う (NFKC の分解は互換分解である)。
fn decompose_into(code: u32, out: &mut Vec<u32>) {
    // ハングル音節は表に載っていないため、初声、中声、終声の字母に算術的に分ける。
    if (SBASE..SBASE + SCOUNT).contains(&code) {
        let sindex = code - SBASE;
        let lead = LBASE + sindex / (VCOUNT * TCOUNT);
        let vowel = VBASE + (sindex % (VCOUNT * TCOUNT)) / TCOUNT;
        let trail = sindex % TCOUNT;
        out.push(lead);
        out.push(vowel);
        if trail != 0 {
            out.push(TBASE + trail);
        }
        return;
    }
    let Some(entry) = lookup(code) else {
        out.push(code);
        return;
    };
    if size(entry) == 0 {
        out.push(code);
        return;
    }
    if is_inline(entry) {
        decompose_into(u32::from(entry.index), out);
        return;
    }
    let start = usize::from(entry.index);
    for &part in &table::CODEPOINTS[start..start + size(entry)] {
        decompose_into(part, out);
    }
}

/// 隣り合う結合文字を正規結合クラスの昇順に並べ替える (正規順序)。
///
/// 起点文字 (クラス 0) は並べ替えの境界になり、動かさない。同じクラスの文字の順序は保つ。
/// PostgreSQL の unicode_normalize と同じく、隣同士の交換を戻りながら繰り返す挿入整列で行う。
fn canonical_order(codes: &mut [u32]) {
    let mut index = 1;
    while index < codes.len() {
        let previous_class = class_of(codes[index - 1]);
        let next_class = class_of(codes[index]);
        if previous_class == 0 || next_class == 0 || previous_class <= next_class {
            index += 1;
            continue;
        }
        codes.swap(index - 1, index);
        // 交換した文字がさらに前の文字とも逆順でないかを確かめるため、1 つ戻る。
        if index > 1 {
            index -= 1;
        } else {
            index += 1;
        }
    }
}

/// 起点文字 `start` と `code` を合成した文字を返す。合成できなければ `None`。
///
/// ハングルの初声と中声、終声のない音節と終声は算術的に合成する。それ以外は分解表から、
/// 2 文字に正準分解され再合成の対象になる項目を探す。
fn recompose(start: u32, code: u32) -> Option<u32> {
    if (LBASE..LBASE + LCOUNT).contains(&start) && (VBASE..VBASE + VCOUNT).contains(&code) {
        let lindex = start - LBASE;
        let vindex = code - VBASE;
        return Some(SBASE + (lindex * VCOUNT + vindex) * TCOUNT);
    }
    if (SBASE..SBASE + SCOUNT).contains(&start)
        && (start - SBASE).is_multiple_of(TCOUNT)
        && code > TBASE
        && code < TBASE + TCOUNT
    {
        return Some(start + (code - TBASE));
    }
    for entry in decomp::DECOMP {
        if size(entry) != 2 || no_compose(entry) {
            continue;
        }
        let index = usize::from(entry.index);
        if table::CODEPOINTS[index] == start && table::CODEPOINTS[index + 1] == code {
            return Some(entry.cp);
        }
    }
    None
}

/// `codes` を NFKC にする。
///
/// 互換分解、正規順序、正準合成の順に行う。
pub(super) fn nfkc(codes: &[u32]) -> Vec<u32> {
    let mut decomposed = Vec::new();
    for &code in codes {
        decompose_into(code, &mut decomposed);
    }
    canonical_order(&mut decomposed);
    if decomposed.is_empty() {
        return decomposed;
    }
    // 正準合成。直前の起点文字と、間に挟まる結合文字に遮られない文字だけを合成する。
    // `last_class` は起点文字の後に残した結合文字の最後のクラスで、-1 は残した文字が
    // ないことを表す。同じかより大きいクラスの文字が間にあると、その後の文字は合成しない
    // (遮られる)。
    let mut composed = Vec::with_capacity(decomposed.len());
    composed.push(decomposed[0]);
    let mut starter_at = 0;
    let mut starter = decomposed[0];
    let mut last_class: i16 = -1;
    for &ch in &decomposed[1..] {
        let ch_class = i16::from(class_of(ch));
        if last_class < ch_class
            && let Some(composite) = recompose(starter, ch)
        {
            composed[starter_at] = composite;
            starter = composite;
        } else if ch_class == 0 {
            starter_at = composed.len();
            starter = ch;
            last_class = -1;
            composed.push(ch);
        } else {
            last_class = ch_class;
            composed.push(ch);
        }
    }
    composed
}

#[cfg(test)]
mod tests {
    use super::*;

    fn nfkc_str(text: &str) -> String {
        let codes: Vec<u32> = text.chars().map(|ch| ch as u32).collect();
        nfkc(&codes)
            .into_iter()
            .map(|code| char::from_u32(code).expect("NFKC の出力がスカラー値ではありません"))
            .collect()
    }

    /// NFKC が結合文字を合成し、序数標識、ローマ数字、合字、全角文字を互換分解し、
    /// ハングル音節をそのまま保つことを確認する。
    #[test]
    fn test_nfkc_examples() {
        assert_eq!(nfkc_str("a\u{0301}"), "á");
        assert_eq!(nfkc_str("\u{00AA}"), "a");
        assert_eq!(nfkc_str("\u{2168}"), "IX");
        assert_eq!(nfkc_str("\u{FB01}"), "fi");
        assert_eq!(nfkc_str("\u{FF21}"), "A");
        assert_eq!(nfkc_str("\u{AC00}"), "\u{AC00}");
    }
}
