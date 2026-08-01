// Copyright 2026, Shiguredo Inc.
// SPDX-License-Identifier: Apache-2.0

//! converters モジュールの Property-Based Testing。
//!
//! エンコード (to_bytes) とデコード (decoder_for) の往復が
//! 元の値を保持することを検証する。

#[path = "helpers/helpers.rs"]
mod helpers;

use helpers::{sample_bytes_capped, sample_len};
use shiguredo_postgres::constants::oid;
use shiguredo_postgres::converters::{IpNetwork, Value, decoder_for};
use shiguredo_postgres::datetime::{Date, Interval, Time, Timestamp, Timestamptz};
use std::cell::Cell;

/// NUL を含まない文字列をサンプリングする。
///
/// フォールバック系のテストは NUL を含まない文字列を使うため、
///
/// 生成後に NUL を置き換える。
fn sample_cstring(ctx: &mut noprop::TestCaseContext, max_len: usize) -> String {
    let len = sample_len(ctx, max_len);
    let s = noprop::sample_string(ctx, len);
    // NUL は C 文字列の終端と衝突するため置き換える。
    s.replace('\0', "a")
}

/// 任意のテキストをサンプリングする。
///
/// Text / Json は NUL を含めてもエンコード・デコードで保持されるため、
/// 置き換えは行わない。
fn sample_text(ctx: &mut noprop::TestCaseContext, max_len: usize) -> String {
    let len = sample_len(ctx, max_len);
    noprop::sample_string(ctx, len)
}

/// NaN と無限大を含む f64 をサンプリングする。
///
/// 有限値を 4/7、NaN・正の無限大・負の無限大を各 1/7 で生成する。
/// 256 ケースで特定の特殊値を見逃す確率は (6/7)^256 ≒ 1e-17 で無視できる。
fn sample_f64_arbitrary(ctx: &mut noprop::TestCaseContext) -> f64 {
    match noprop::sample_weighted_index(ctx, &[4, 1, 1, 1]) {
        0 => noprop::sample_f64(ctx),
        1 => f64::NAN,
        2 => f64::INFINITY,
        _ => f64::NEG_INFINITY,
    }
}

/// NaN と無限大を含む f32 をサンプリングする。
///
/// 分布は f64 と同じく有限値を 4/7、特殊値を各 1/7 とする。
fn sample_f32_arbitrary(ctx: &mut noprop::TestCaseContext) -> f32 {
    match noprop::sample_weighted_index(ctx, &[4, 1, 1, 1]) {
        0 => noprop::sample_f32(ctx),
        1 => f32::NAN,
        2 => f32::INFINITY,
        _ => f32::NEG_INFINITY,
    }
}

/// エンコード・デコードで往復が成立するスカラー値をサンプリングする。
///
/// 戻り値の添え字は呼び出し側のカバレッジ記録用で、16 種類の variant を
/// 均等な重みで選ぶ。NaN を含む float と特殊値を含む float は専用のテストで扱う。
fn sample_scalar(ctx: &mut noprop::TestCaseContext) -> (usize, Value) {
    // 16 variant を均等に選ぶ。256 ケースで特定 variant を見逃す確率は
    // (15/16)^256 ≒ 7e-8 で無視できる。
    let index = noprop::sample_weighted_index(ctx, &[1; 16]);
    let value = match index {
        0 => Value::Bool(noprop::sample_bool(ctx)),
        1 => Value::Int2(noprop::sample_i16(ctx)),
        2 => Value::Int4(noprop::sample_i32(ctx)),
        3 => Value::Int8(noprop::sample_i64(ctx)),
        4 => Value::Numeric(noprop::sample_i64(ctx).to_string()),
        5 => Value::Oid(noprop::sample_u32(ctx)),
        6 => Value::Text(sample_text(ctx, 64)),
        7 => Value::Bytes(sample_bytes_capped(ctx, 256)),
        8 => Value::Uuid(noprop::sample_u128(ctx)),
        9 => Value::Oid8(noprop::sample_u64(ctx)),
        10 => Value::Interval(sample_interval(ctx)),
        11 => Value::Inet(sample_ip_network(ctx)),
        12 => Value::Cidr(sample_ip_network(ctx)),
        13 => {
            let bytes = noprop::sample_u64(ctx).to_be_bytes();
            Value::MacAddr([bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5]])
        }
        14 => Value::MacAddr8(noprop::sample_u64(ctx).to_be_bytes()),
        _ => Value::Json(sample_text(ctx, 64)),
    };
    (index, value)
}

/// `INTERVAL` をサンプリングする。
///
/// 各フィールドは 0、±1、最小値、最大値の境界に意味のある確率 (1/4) を与える。
/// 0 のフィールドが混ざると、書き出しで省くフィールドと符号の付け方の組み合わせが増える。
/// 無限大もそれぞれ 1/8 の確率で選ぶ。
///
/// 時間部が `i64::MIN` の値は引かない。サーバーはこの値を入力として読めない表記で出力するため、
/// 送るときだけ単位付きの表記にしており、送る表記と返る表記が一致しない。この値は
/// interval モジュールの単体テストと統合テストで別に確かめる。
fn sample_interval(ctx: &mut noprop::TestCaseContext) -> Interval {
    match noprop::sample_weighted_index(ctx, &[6, 1, 1]) {
        0 => {
            let months = noprop::sample_with_boundaries(
                ctx,
                &[0, 1, -1, i32::MIN, i32::MAX],
                noprop::Ratio::one_nth(4),
                noprop::sample_i32,
            );
            let days = noprop::sample_with_boundaries(
                ctx,
                &[0, 1, -1, i32::MIN, i32::MAX],
                noprop::Ratio::one_nth(4),
                noprop::sample_i32,
            );
            let microseconds = noprop::sample_with_boundaries(
                ctx,
                &[0, 1, -1, 1_000_000, i64::MIN + 1, i64::MAX],
                noprop::Ratio::one_nth(4),
                |ctx| noprop::sample_i64(ctx).max(i64::MIN + 1),
            );
            // 3 つがすべて最小値またはすべて最大値の組み合わせは無限大になる。
            Interval::from_postgres(months, days, microseconds)
        }
        1 => Interval::NegInfinity,
        _ => Interval::Infinity,
    }
}

/// `INET` / `CIDR` の値をサンプリングする。
///
/// IPv4 と IPv6 を半々で選び、プレフィックス長は 0 と最大値の境界に 1/2 の確率を与える。
fn sample_ip_network(ctx: &mut noprop::TestCaseContext) -> IpNetwork {
    let address = if noprop::sample_bool(ctx) {
        std::net::IpAddr::V4(std::net::Ipv4Addr::from(noprop::sample_u32(ctx)))
    } else {
        std::net::IpAddr::V6(std::net::Ipv6Addr::from(noprop::sample_u128(ctx)))
    };
    let max = match address {
        std::net::IpAddr::V4(_) => 32,
        std::net::IpAddr::V6(_) => 128,
    };
    let prefix_len =
        noprop::sample_with_boundaries(ctx, &[0, max], noprop::Ratio::one_nth(2), |ctx| {
            noprop::sample_usize_in(ctx, 0..=max)
        });
    IpNetwork {
        address,
        prefix_len: u8::try_from(prefix_len).expect("プレフィックス長が u8 に収まりません"),
    }
}

/// 閉区間の年を一様に引く。幅は `u32` に収まる。
fn sample_year_in(ctx: &mut noprop::TestCaseContext, low: i32, high: i32) -> i32 {
    let span =
        u32::try_from(i64::from(high) - i64::from(low)).expect("年の幅が u32 に収まりません");
    let offset = noprop::sample_usize_in(
        ctx,
        0..=usize::try_from(span).expect("年の幅が usize に収まりません"),
    );
    low + i32::try_from(offset).expect("引いた年のオフセットが i32 に収まりません")
}

/// 時分秒とマイクロ秒を、1 日の中の通常の時刻として引く。
fn sample_hms_micro(ctx: &mut noprop::TestCaseContext) -> (u32, u32, u32, u32) {
    (
        noprop::sample_usize_in(ctx, 0..=23) as u32,
        noprop::sample_usize_in(ctx, 0..=59) as u32,
        noprop::sample_usize_in(ctx, 0..=59) as u32,
        noprop::sample_usize_in(ctx, 0..=999_999) as u32,
    )
}

/// 有効な日付の Value をサンプリングする。
///
/// 年は 4713 BC から 5874897 年まで。存在しない日付は捨てる。
/// 端の日と無限大は境界値として混ぜる。
fn sample_date(ctx: &mut noprop::TestCaseContext) -> Value {
    let edges = [
        Date::from_ymd(-4713, 11, 24).expect("DATE の下限が無効です"),
        Date::from_ymd(5874897, 12, 31).expect("DATE の上限が無効です"),
        Date::from_ymd(0, 2, 29).expect("1 BC の 2 月 29 日が無効です"),
        Date::Infinity,
        Date::NegInfinity,
    ];
    let date = noprop::sample_with_boundaries(ctx, &edges, noprop::Ratio::one_nth(4), |ctx| {
        noprop::sample_with_rejection(ctx, 10, |ctx| {
            // -4712 年以降は各月が存在するので、無効になるのは主に 2 月 29 日以外の日数超過。
            let year = sample_year_in(ctx, -4712, 5_874_897);
            let month = noprop::sample_usize_in(ctx, 1..=12) as u32;
            let day = noprop::sample_usize_in(ctx, 1..=31) as u32;
            Date::from_ymd(year, month, day)
        })
    });
    Value::Date(date)
}

/// 有効な時刻の Value をサンプリングする。
///
/// マイクロ秒精度。`24:00:00` は境界値として混ぜる。
fn sample_time(ctx: &mut noprop::TestCaseContext) -> Value {
    let end = Time::from_hms_micro(24, 0, 0, 0).expect("24:00:00 が無効です");
    let time = noprop::sample_with_boundaries(ctx, &[end], noprop::Ratio::one_nth(8), |ctx| {
        let (hour, minute, second, micro) = sample_hms_micro(ctx);
        Time::from_hms_micro(hour, minute, second, micro).expect("通常の時刻が無効です")
    });
    Value::Time(time)
}

/// 有効なタイムスタンプの Value をサンプリングする。
///
/// 年は TIMESTAMP の範囲 (4713 BC から 294276 年) から引く。
fn sample_timestamp(ctx: &mut noprop::TestCaseContext) -> Value {
    let edges = [
        Timestamp::from_ymd_hms_micro(-4713, 11, 24, 0, 0, 0, 0)
            .expect("TIMESTAMP の下限が無効です"),
        Timestamp::from_ymd_hms_micro(294276, 12, 31, 23, 59, 59, 999_999)
            .expect("TIMESTAMP の上限が無効です"),
        Timestamp::Infinity,
        Timestamp::NegInfinity,
    ];
    let timestamp = noprop::sample_with_boundaries(ctx, &edges, noprop::Ratio::one_nth(4), |ctx| {
        noprop::sample_with_rejection(ctx, 10, |ctx| {
            let year = sample_year_in(ctx, -4712, 294_276);
            let month = noprop::sample_usize_in(ctx, 1..=12) as u32;
            let day = noprop::sample_usize_in(ctx, 1..=31) as u32;
            let (hour, minute, second, micro) = sample_hms_micro(ctx);
            Timestamp::from_ymd_hms_micro(year, month, day, hour, minute, second, micro)
        })
    });
    Value::Timestamp(timestamp)
}

/// 有効なタイムスタンプ (UTC) の Value をサンプリングする。
fn sample_timestamptz(ctx: &mut noprop::TestCaseContext) -> Value {
    let edges = [
        Timestamptz::from_utc_ymd_hms_micro(-4713, 11, 24, 0, 0, 0, 0)
            .expect("TIMESTAMPTZ の下限が無効です"),
        Timestamptz::from_utc_ymd_hms_micro(294276, 12, 31, 23, 59, 59, 999_999)
            .expect("TIMESTAMPTZ の上限が無効です"),
        Timestamptz::Infinity,
        Timestamptz::NegInfinity,
    ];
    let timestamp = noprop::sample_with_boundaries(ctx, &edges, noprop::Ratio::one_nth(4), |ctx| {
        noprop::sample_with_rejection(ctx, 10, |ctx| {
            let year = sample_year_in(ctx, -4712, 294_276);
            let month = noprop::sample_usize_in(ctx, 1..=12) as u32;
            let day = noprop::sample_usize_in(ctx, 1..=31) as u32;
            let (hour, minute, second, micro) = sample_hms_micro(ctx);
            Timestamptz::from_utc_ymd_hms_micro(year, month, day, hour, minute, second, micro)
        })
    });
    Value::Timestamptz(timestamp)
}

/// 要素型ごとの配列の Value をサンプリングする。
///
/// 要素はその配列型 OID のデコーダーで往復できるスカラー値だけを使う。
/// 複合要素 (ネスト配列) はサポート対象外のため含めない。
/// 戻り値の添え字は呼び出し側のカバレッジ記録用である。
fn sample_array(ctx: &mut noprop::TestCaseContext) -> (usize, Value) {
    // 12 種類の要素型を均等に選ぶ。256 ケースで特定型を見逃す確率は
    // (11/12)^256 ≒ 2e-10 で無視できる。
    let index = noprop::sample_weighted_index(ctx, &[1; 12]);
    let count = sample_len(ctx, 8);
    let value = match index {
        0 => Value::Array {
            element_type: oid::BOOL,
            values: (0..count)
                .map(|_| Value::Bool(noprop::sample_bool(ctx)))
                .collect(),
        },
        1 => Value::Array {
            element_type: oid::INT2,
            values: (0..count)
                .map(|_| Value::Int2(noprop::sample_i16(ctx)))
                .collect(),
        },
        2 => Value::Array {
            element_type: oid::INT4,
            values: (0..count)
                .map(|_| Value::Int4(noprop::sample_i32(ctx)))
                .collect(),
        },
        3 => Value::Array {
            element_type: oid::INT8,
            values: (0..count)
                .map(|_| Value::Int8(noprop::sample_i64(ctx)))
                .collect(),
        },
        4 => Value::Array {
            element_type: oid::FLOAT4,
            values: (0..count)
                .map(|_| Value::Float4(noprop::sample_f32(ctx)))
                .collect(),
        },
        5 => Value::Array {
            element_type: oid::FLOAT8,
            values: (0..count)
                .map(|_| Value::Float8(noprop::sample_f64(ctx)))
                .collect(),
        },
        6 => Value::Array {
            element_type: oid::NUMERIC,
            values: (0..count)
                .map(|_| Value::Numeric(noprop::sample_i64(ctx).to_string()))
                .collect(),
        },
        7 => Value::Array {
            element_type: oid::BYTEA,
            values: (0..count)
                .map(|_| Value::Bytes(sample_bytes_capped(ctx, 64)))
                .collect(),
        },
        8 => Value::Array {
            element_type: oid::OID8,
            values: (0..count)
                .map(|_| Value::Oid8(noprop::sample_u64(ctx)))
                .collect(),
        },
        // interval は空白を含むため、要素は引用符で囲まれる。
        9 => Value::Array {
            element_type: oid::INTERVAL,
            values: (0..count)
                .map(|_| Value::Interval(sample_interval(ctx)))
                .collect(),
        },
        10 => Value::Array {
            element_type: oid::INET,
            values: (0..count)
                .map(|_| Value::Inet(sample_ip_network(ctx)))
                .collect(),
        },
        _ => Value::Array {
            element_type: oid::UUID,
            values: (0..count)
                .map(|_| Value::Uuid(noprop::sample_u128(ctx)))
                .collect(),
        },
    };
    (index, value)
}

/// 値をエンコードしてからテキスト形式でデコードする。
fn encode_decode(value: &Value, type_oid: u32) -> Value {
    let bytes = value
        .to_bytes()
        .expect("テキスト形式にエンコードできません");
    let s = std::str::from_utf8(&bytes).expect("テキスト形式が UTF-8 ではありません");
    decoder_for(type_oid)(s)
}

/// スカラー値に対応するデコーダーの OID を返す。
fn scalar_decoder_oid(value: &Value) -> u32 {
    match value {
        Value::Bool(_) => oid::BOOL,
        Value::Int2(_) => oid::INT2,
        Value::Int4(_) => oid::INT4,
        Value::Int8(_) => oid::INT8,
        Value::Float4(_) => oid::FLOAT4,
        Value::Float8(_) => oid::FLOAT8,
        Value::Numeric(_) => oid::NUMERIC,
        Value::Oid(_) => oid::OID,
        Value::Oid8(_) => oid::OID8,
        Value::Text(_) => oid::TEXT,
        Value::Bytes(_) => oid::BYTEA,
        Value::Uuid(_) => oid::UUID,
        Value::Json(_) => oid::JSON,
        Value::Interval(_) => oid::INTERVAL,
        Value::Inet(_) => oid::INET,
        Value::Cidr(_) => oid::CIDR,
        Value::MacAddr(_) => oid::MACADDR,
        Value::MacAddr8(_) => oid::MACADDR8,
        _ => unreachable!("スカラー以外の値が渡されました"),
    }
}

/// 要素型 OID に対応する配列型 OID を返す。
///
/// `Value::Array` が保持するのは要素型 OID のため、
/// 配列のデコードには対応する配列型 OID が必要になる。
fn array_oid_for(element_type: u32) -> u32 {
    match element_type {
        oid::BOOL => oid::array::BOOL,
        oid::INT2 => oid::array::INT2,
        oid::INT4 => oid::array::INT4,
        oid::INT8 => oid::array::INT8,
        oid::FLOAT4 => oid::array::FLOAT4,
        oid::FLOAT8 => oid::array::FLOAT8,
        oid::NUMERIC => oid::array::NUMERIC,
        oid::BYTEA => oid::array::BYTEA,
        oid::UUID => oid::array::UUID,
        oid::OID8 => oid::array::OID8,
        oid::INTERVAL => oid::array::INTERVAL,
        oid::INET => oid::array::INET,
        _ => unreachable!("対応する配列型 OID がありません"),
    }
}

/// スカラー値はエンコード・デコードの往復で元の値を保つ。
#[test]
fn prop_scalar_roundtrip() -> noprop::TestResult {
    let seed = noprop::seed_from_env_or_time("POSTGRES_RS_SEED")?;
    // 16 variant のうち 1 つでも欠けると検証が偏るため、ビットマスクで記録する。
    let seen = Cell::new(0u16);
    let mut runner = noprop::Runner::new(seed);
    runner.run(256, |ctx| {
        let (index, value) = sample_scalar(ctx);
        let decoded = encode_decode(&value, scalar_decoder_oid(&value));
        assert_eq!(decoded, value, "スカラー値の往復で値が変化しました");
        // 検証に成功した variant だけを記録する。失敗したケースで
        // ゲートを満たしてはならない。
        seen.set(seen.get() | (1 << index));
        Ok(())
    })?;
    assert_eq!(
        seen.get(),
        0xffff,
        "すべてのスカラー型が検証されませんでした: {:#018b}\n{runner}",
        seen.get()
    );
    Ok(())
}

/// float は特殊値を含めてエンコード・デコードの往復で元の値を保つ。
///
/// NaN は等価比較できないため、NaN 同士であることを個別に検証する。
#[test]
fn prop_float_roundtrip() -> noprop::TestResult {
    let seed = noprop::seed_from_env_or_time("POSTGRES_RS_SEED")?;
    // 特殊値が一度も出ないと分岐の検証が空虚になるため数える。
    let f8_nan = Cell::new(0usize);
    let f8_inf = Cell::new(0usize);
    let f4_nan = Cell::new(0usize);
    let f4_inf = Cell::new(0usize);
    let mut runner = noprop::Runner::new(seed);
    runner.run(256, |ctx| {
        let f8 = sample_f64_arbitrary(ctx);
        let f4 = sample_f32_arbitrary(ctx);

        let decoded = encode_decode(&Value::Float8(f8), oid::FLOAT8);
        match decoded {
            Value::Float8(decoded_f8) => {
                if f8.is_nan() {
                    assert!(decoded_f8.is_nan(), "FLOAT8 の NaN が保持されませんでした");
                } else {
                    assert_eq!(decoded_f8, f8, "FLOAT8 の往復で値が変化しました");
                }
            }
            other => panic!("FLOAT8 のデコードに失敗しました: {:?}", other),
        }

        let decoded = encode_decode(&Value::Float4(f4), oid::FLOAT4);
        match decoded {
            Value::Float4(decoded_f4) => {
                if f4.is_nan() {
                    assert!(decoded_f4.is_nan(), "FLOAT4 の NaN が保持されませんでした");
                } else {
                    assert_eq!(decoded_f4, f4, "FLOAT4 の往復で値が変化しました");
                }
            }
            other => panic!("FLOAT4 のデコードに失敗しました: {:?}", other),
        }

        if f8.is_nan() {
            f8_nan.set(f8_nan.get() + 1);
        }
        if f8.is_infinite() {
            f8_inf.set(f8_inf.get() + 1);
        }
        if f4.is_nan() {
            f4_nan.set(f4_nan.get() + 1);
        }
        if f4.is_infinite() {
            f4_inf.set(f4_inf.get() + 1);
        }
        Ok(())
    })?;
    assert!(
        f8_nan.get() > 0,
        "FLOAT8 の NaN が一度も検証されませんでした\n{runner}"
    );
    assert!(
        f8_inf.get() > 0,
        "FLOAT8 の無限大が一度も検証されませんでした\n{runner}"
    );
    assert!(
        f4_nan.get() > 0,
        "FLOAT4 の NaN が一度も検証されませんでした\n{runner}"
    );
    assert!(
        f4_inf.get() > 0,
        "FLOAT4 の無限大が一度も検証されませんでした\n{runner}"
    );
    Ok(())
}

/// FLOAT4 は 10 進表記に最も近い f32 に復号する。
///
/// 隣り合う f32 の中点は f64 で正確に表せる。中点をわずかに超える 10 進表記を
/// f64 として読むと中点そのものに丸められ、そこから f32 に縮めると偶数への丸めで
/// 下側の値になることがある。10 進表記から直接丸めた場合は、必ず上側の値になる。
/// 往復の検証は f32 の最短表記しか通らないため、この丸めの境界は別に検証する。
#[test]
fn prop_float4_decodes_to_nearest_value() -> noprop::TestResult {
    let seed = noprop::seed_from_env_or_time("POSTGRES_RS_SEED")?;
    // 中点から偶数へ丸めたときに下側になる場合と上側になる場合の両方を数える。
    // 片方しか出ないと、丸めを 2 回重ねる実装でも通ってしまう。
    let even_lower = Cell::new(0usize);
    let even_upper = Cell::new(0usize);
    let mut runner = noprop::Runner::new(seed);
    runner.run(256, |ctx| {
        // 10 進展開の桁数を抑えるため、2^-10 以上 2^11 未満の正の値を使う。
        let mantissa = noprop::sample_u64_in(ctx, 0..(1u64 << 23)) as u32;
        let exponent = noprop::sample_u64_in(ctx, 117..=137) as u32;
        let lower = f32::from_bits((exponent << 23) | mantissa);
        let upper = f32::from_bits(lower.to_bits() + 1);
        // 中点は仮数 25 ビットで表せるため、f64 の計算で誤差は出ない。
        let midpoint = f64::midpoint(f64::from(lower), f64::from(upper));
        // この範囲の f64 は、小数点以下 80 桁で正確に 10 進展開できる。
        let exact = format!("{midpoint:.80}");
        let decode = |text: &str| match decoder_for(oid::FLOAT4)(text) {
            Value::Float4(value) => value,
            other => panic!("FLOAT4 のデコードに失敗しました: {other:?} ({text})"),
        };

        // 中点をわずかに超える表記は上側の値になる。
        let above = format!("{exact}1");
        assert_eq!(
            decode(&above).to_bits(),
            upper.to_bits(),
            "中点を超える表記が上側の値になりませんでした: {above}"
        );
        // 中点よりひとつ小さい f64 の正確な表記は下側の値になる。
        let below = format!("{:.80}", f64::from_bits(midpoint.to_bits() - 1));
        assert_eq!(
            decode(&below).to_bits(),
            lower.to_bits(),
            "中点に届かない表記が下側の値になりませんでした: {below}"
        );
        // 中点ちょうどの表記は、仮数が偶数の側に丸める。
        let nearest_even = if lower.to_bits().is_multiple_of(2) {
            even_lower.set(even_lower.get() + 1);
            lower
        } else {
            even_upper.set(even_upper.get() + 1);
            upper
        };
        assert_eq!(
            decode(&exact).to_bits(),
            nearest_even.to_bits(),
            "中点ちょうどの表記が偶数の側に丸められませんでした: {exact}"
        );
        Ok(())
    })?;
    assert!(
        even_lower.get() > 0,
        "下側が偶数になる中点が一度も検証されませんでした\n{runner}"
    );
    assert!(
        even_upper.get() > 0,
        "上側が偶数になる中点が一度も検証されませんでした\n{runner}"
    );
    Ok(())
}

/// FLOAT4 は、有効数字 6 桁以下の 10 進数を同じ 10 進数として符号化する。
///
/// 有効数字 6 桁以下の 10 進数は、f32 に変換しても互いに区別できる。そのため、
/// f32 に一意に戻せる最短の表記は、元の 10 進数と同じ値になる。
/// f64 に広げてから文字列にする実装は、0.1 を 0.10000000149011612 と符号化し、
/// float4 以外の型に束縛したときに別の値を送る。往復の検証は float4 として読み戻すため、
/// この違いを検出できない。
#[test]
fn prop_float4_encodes_short_decimals_exactly() -> noprop::TestResult {
    let seed = noprop::seed_from_env_or_time("POSTGRES_RS_SEED")?;
    // 小数点より下に桁を持つ値と持たない値の両方を数える。
    let fractional = Cell::new(0usize);
    let integral = Cell::new(0usize);
    let mut runner = noprop::Runner::new(seed);
    runner.run(512, |ctx| {
        // 仮数は有効数字 6 桁以下、指数は f32 の正規化数に収まる範囲にする。
        let digits = noprop::sample_u64_in(ctx, 1..=999_999);
        let exponent = noprop::sample_u64_in(ctx, 0..=60) as i32 - 30;
        let negative = noprop::sample_u64_in(ctx, 0..=1) == 1;
        let sign = if negative { "-" } else { "" };
        let decimal = format!("{sign}{digits}e{exponent}");
        let value: f32 = decimal
            .parse()
            .expect("生成した 10 進数を f32 として解析できませんでした");
        if exponent < 0 {
            fractional.set(fractional.get() + 1);
        } else {
            integral.set(integral.get() + 1);
        }

        let bytes = Value::Float4(value)
            .to_bytes()
            .expect("FLOAT4 をエンコードできません");
        let encoded = std::str::from_utf8(&bytes).expect("テキスト形式が UTF-8 ではありません");
        // 表記の揺れ (指数表記や末尾の 0) に依存しないよう、f64 として読んだ値で比べる。
        // 同じ 10 進数は同じ f64 になり、f64 に広げた f32 の展開は別の f64 になる。
        let expected: f64 = decimal
            .parse()
            .expect("生成した 10 進数を f64 として解析できませんでした");
        let actual: f64 = encoded
            .parse()
            .expect("符号化した FLOAT4 を f64 として解析できませんでした");
        assert_eq!(
            actual.to_bits(),
            expected.to_bits(),
            "{decimal} の符号化が別の 10 進数になりました: {encoded}"
        );
        Ok(())
    })?;
    assert!(
        fractional.get() > 0,
        "小数を持つ値が一度も検証されませんでした\n{runner}"
    );
    assert!(
        integral.get() > 0,
        "整数の値が一度も検証されませんでした\n{runner}"
    );
    Ok(())
}

/// 日付はエンコード・デコードの往復で元の値を保つ。
#[test]
fn prop_date_roundtrip() -> noprop::TestResult {
    let seed = noprop::seed_from_env_or_time("POSTGRES_RS_SEED")?;
    let mut runner = noprop::Runner::new(seed);
    runner.run(256, |ctx| {
        let value = sample_date(ctx);
        let decoded = encode_decode(&value, oid::DATE);
        assert_eq!(decoded, value, "日付の往復で値が変化しました");
        Ok(())
    })?;
    Ok(())
}

/// 時刻はエンコード・デコードの往復で元の値を保つ。
#[test]
fn prop_time_roundtrip() -> noprop::TestResult {
    let seed = noprop::seed_from_env_or_time("POSTGRES_RS_SEED")?;
    let mut runner = noprop::Runner::new(seed);
    runner.run(256, |ctx| {
        let value = sample_time(ctx);
        let decoded = encode_decode(&value, oid::TIME);
        assert_eq!(decoded, value, "時刻の往復で値が変化しました");
        Ok(())
    })?;
    Ok(())
}

/// タイムスタンプはエンコード・デコードの往復で元の値を保つ。
#[test]
fn prop_timestamp_roundtrip() -> noprop::TestResult {
    let seed = noprop::seed_from_env_or_time("POSTGRES_RS_SEED")?;
    let mut runner = noprop::Runner::new(seed);
    runner.run(256, |ctx| {
        let value = sample_timestamp(ctx);
        let decoded = encode_decode(&value, oid::TIMESTAMP);
        assert_eq!(decoded, value, "タイムスタンプの往復で値が変化しました");
        Ok(())
    })?;
    Ok(())
}

/// タイムスタンプ (UTC) はエンコード・デコードの往復で元の値を保つ。
#[test]
fn prop_timestamptz_roundtrip() -> noprop::TestResult {
    let seed = noprop::seed_from_env_or_time("POSTGRES_RS_SEED")?;
    let mut runner = noprop::Runner::new(seed);
    runner.run(256, |ctx| {
        let value = sample_timestamptz(ctx);
        let decoded = encode_decode(&value, oid::TIMESTAMPTZ);
        assert_eq!(
            decoded, value,
            "タイムスタンプ (UTC) の往復で値が変化しました"
        );
        Ok(())
    })?;
    Ok(())
}

// PostgreSQL 19 の src/include/datatype/timestamp.h の MIN_TIMESTAMP と END_TIMESTAMP。
// 2000-01-01 00:00:00 からのマイクロ秒で、有限の TIMESTAMPTZ は MIN 以上 END 未満である。
// 実装の定数を参照せず、仕様の値をテスト側で独立に持つ。
const MIN_TIMESTAMP_USECS: i64 = -211_813_488_000_000_000;
const END_TIMESTAMP_USECS: i64 = 9_223_371_331_200_000_000;

/// 数値のタイムゾーンのオフセットの絶対値の上限 (15:59:59)。
///
/// PostgreSQL 19 の src/include/utils/datetime.h の MAX_TZDISP_HOUR は 15 で、
/// 分と秒は 59 まで表示される。
const MAX_OFFSET_SECONDS: i32 = 15 * 3600 + 59 * 60 + 59;

/// 1970-01-01 からの日数を、先発グレゴリオ暦の天文年・月・日に変換する。
///
/// 実装の `j2date` とは別の算法 (3 月始まりの年に直し、400 年周期と年内の日に分ける方法) で
/// 求め、独立の期待値にする。
fn ymd_from_unix_days(days: i64) -> (i64, u32, u32) {
    // 0000-03-01 (3 月始まりの年 0 の初日) からの日数にする。1970-01-01 はその 719,468 日後。
    let from_march_zero = days + 719_468;
    // 400 年 (146,097 日) の周期と、周期の中の日に分ける。
    let cycle = from_march_zero.div_euclid(146_097);
    let day_in_cycle = from_march_zero.rem_euclid(146_097);
    // 周期の中の年。4 年、100 年、400 年ごとのうるう日の数を引いてから 365 で割る。
    let year_in_cycle =
        (day_in_cycle - day_in_cycle / 1460 + day_in_cycle / 36_524 - day_in_cycle / 146_096) / 365;
    // 3 月 1 日を 0 とする年の中の日。
    let day_in_year =
        day_in_cycle - (365 * year_in_cycle + year_in_cycle / 4 - year_in_cycle / 100);
    // 3 月を 0 とする月。5 か月 153 日の周期で月の長さが繰り返すことを使う。
    let month_from_march = (5 * day_in_year + 2) / 153;
    let day = day_in_year - (153 * month_from_march + 2) / 5 + 1;
    let month = if month_from_march < 10 {
        month_from_march + 3
    } else {
        month_from_march - 9
    };
    // 1 月と 2 月は 3 月始まりの年の後半なので、暦の年は 1 つ進む。
    let year = year_in_cycle + cycle * 400 + i64::from(month <= 2);
    (
        year,
        u32::try_from(month).expect("月が u32 に収まりません"),
        u32::try_from(day).expect("日が u32 に収まりません"),
    )
}

/// UTC のマイクロ秒と東向きのオフセット秒から、`DateStyle=ISO` のサーバーが出力する
/// TIMESTAMPTZ の文字列を組み立てる。
///
/// 形式は PostgreSQL 19 の src/backend/utils/adt/datetime.c の EncodeDateTime と
/// EncodeTimezone に従う。年は 4 桁以上、小数秒は末尾の 0 を除き、オフセットは
/// 分と秒が 0 なら省く。紀元前は末尾に ` BC` を付ける。
fn format_timestamptz_with_offset(utc_usecs: i64, offset_seconds: i32) -> String {
    const USECS_PER_DAY: i64 = 86_400_000_000;
    let local = utc_usecs + i64::from(offset_seconds) * 1_000_000;
    let days = local.div_euclid(USECS_PER_DAY);
    let time = local.rem_euclid(USECS_PER_DAY);
    // 2000-01-01 は 1970-01-01 から 10957 日後である。
    let (year, month, day) = ymd_from_unix_days(days + 10_957);
    let (display_year, bc) = if year > 0 {
        (year, false)
    } else {
        (1 - year, true)
    };
    let seconds = time / 1_000_000;
    let micros = time % 1_000_000;
    let mut text = format!(
        "{display_year:04}-{month:02}-{day:02} {:02}:{:02}:{:02}",
        seconds / 3600,
        seconds / 60 % 60,
        seconds % 60
    );
    if micros != 0 {
        let fraction = format!("{micros:06}");
        text.push('.');
        text.push_str(fraction.trim_end_matches('0'));
    }
    let sign = if offset_seconds >= 0 { '+' } else { '-' };
    let magnitude = offset_seconds.unsigned_abs();
    text.push_str(&format!("{sign}{:02}", magnitude / 3600));
    if !magnitude.is_multiple_of(3600) {
        text.push_str(&format!(":{:02}", magnitude / 60 % 60));
        if !magnitude.is_multiple_of(60) {
            text.push_str(&format!(":{:02}", magnitude % 60));
        }
    }
    if bc {
        text.push_str(" BC");
    }
    text
}

/// 数値のタイムゾーンのオフセットを引く。
///
/// 0、上限と下限、日本標準時、America/New_York の地方平均時 (-04:56:02) を境界値として混ぜる。
fn sample_offset_seconds(ctx: &mut noprop::TestCaseContext) -> i32 {
    let edges = [
        0,
        MAX_OFFSET_SECONDS,
        -MAX_OFFSET_SECONDS,
        9 * 3600,
        -(4 * 3600 + 56 * 60 + 2),
    ];
    noprop::sample_with_boundaries(ctx, &edges, noprop::Ratio::one_nth(3), |ctx| {
        noprop::sample_i32_in(ctx, -MAX_OFFSET_SECONDS..=MAX_OFFSET_SECONDS)
    })
}

/// サーバーがセッションのタイムゾーンで表示した TIMESTAMPTZ は、オフセットによらず
/// 同じ UTC の瞬間に復号される。
///
/// 値域の両端では、現地の日時が TIMESTAMP の値域を越える
/// (例: `294277-01-01 08:59:59.999999+09`、`4714-11-23 19:03:58-04:56:02 BC`)。
/// PostgreSQL はこれらを出力するため、復号できなければならない。
/// 値域の外の瞬間は、どのオフセットで表示しても `Value::Text` のまま返る。
#[test]
fn prop_timestamptz_with_offset_decodes_to_same_instant() -> noprop::TestResult {
    let seed = noprop::seed_from_env_or_time("POSTGRES_RS_SEED")?;
    let mut runner = noprop::Runner::new(seed);
    let decoder = decoder_for(oid::TIMESTAMPTZ);
    // 値域の幅は i64 に収まらないため、i128 で求める。
    let span = u64::try_from(i128::from(END_TIMESTAMP_USECS) - i128::from(MIN_TIMESTAMP_USECS))
        .expect("TIMESTAMPTZ の値域の幅が u64 に収まりません");
    runner.run(512, |ctx| {
        let offset = sample_offset_seconds(ctx);
        // 値域の内側の瞬間。両端を境界値として混ぜる。
        let edges = [MIN_TIMESTAMP_USECS, END_TIMESTAMP_USECS - 1];
        let utc = noprop::sample_with_boundaries(ctx, &edges, noprop::Ratio::one_nth(3), |ctx| {
            let step = noprop::sample_u64_in(ctx, 0..span);
            i64::try_from(i128::from(MIN_TIMESTAMP_USECS) + i128::from(step))
                .expect("値域内の瞬間が i64 に収まりません")
        });
        let text = format_timestamptz_with_offset(utc, offset);
        let expected = Timestamptz::from_postgres(utc).expect("値域内の瞬間が無効です");
        assert_eq!(
            decoder(&text),
            Value::Timestamptz(expected),
            "オフセット付きの {text} が元の瞬間に復号されませんでした"
        );

        // 値域のすぐ外の瞬間 (1 日以内)。
        let beyond = noprop::sample_u64_in(ctx, 0..86_400_000_000);
        let beyond = i64::try_from(beyond).expect("1 日のマイクロ秒が i64 に収まりません");
        let outside = if noprop::sample_bool(ctx) {
            END_TIMESTAMP_USECS + beyond
        } else {
            MIN_TIMESTAMP_USECS - 1 - beyond
        };
        let text = format_timestamptz_with_offset(outside, offset);
        assert_eq!(
            decoder(&text),
            Value::Text(text.clone()),
            "値域の外の {text} を TIMESTAMPTZ として受理しました"
        );
        Ok(())
    })?;
    Ok(())
}

/// フラットな配列はエンコード・デコードの往復で元の値を保つ。
#[test]
fn prop_array_roundtrip() -> noprop::TestResult {
    let seed = noprop::seed_from_env_or_time("POSTGRES_RS_SEED")?;
    // 12 種類の要素型のうち 1 つでも欠けると検証が偏るため記録する。
    let seen = Cell::new(0u16);
    let non_empty = Cell::new(0usize);
    let mut runner = noprop::Runner::new(seed);
    runner.run(256, |ctx| {
        let (index, value) = sample_array(ctx);
        let Value::Array { element_type, .. } = &value else {
            unreachable!("配列だけを生成します");
        };
        // デコードには配列型 OID が必要。Value が持つのは要素型 OID のため、
        // 対応する配列型 OID に変換する。
        let decoded = encode_decode(&value, array_oid_for(*element_type));
        assert_eq!(decoded, value, "配列の往復で値が変化しました");
        seen.set(seen.get() | (1 << index));
        let Value::Array { values, .. } = &value else {
            unreachable!("配列だけを生成します");
        };
        if !values.is_empty() {
            non_empty.set(non_empty.get() + 1);
        }
        Ok(())
    })?;
    assert_eq!(
        seen.get(),
        0xfff,
        "すべての配列要素型が検証されませんでした: {:#014b}\n{runner}",
        seen.get()
    );
    assert!(
        non_empty.get() > 0,
        "非空の配列が一度も検証されませんでした\n{runner}"
    );
    Ok(())
}

/// 有効な表記の 1 文字を確率的に壊す。
///
/// 壊すかどうかは 1/2 で決め、置換、挿入、削除のどれかを行う。壊した場合は `true` を返す。
/// 区切りや引用に使う記号と数字を使うため、壊した後も有効な表記になる場合がある。
fn maybe_corrupt(ctx: &mut noprop::TestCaseContext, text: &str) -> (String, bool) {
    const CHARS: &[char] = &['x', '-', ' ', ':', '{', '}', '"', ',', '.', '9', '\\', 'e'];
    if text.is_empty() || noprop::sample_bool(ctx) {
        return (text.to_string(), false);
    }
    let mut chars: Vec<char> = text.chars().collect();
    let index = noprop::sample_usize_in(ctx, 0..chars.len());
    match noprop::sample_usize_in(ctx, 0..=2) {
        0 => chars[index] = noprop::sample_choice(ctx, CHARS),
        1 => chars.insert(index, noprop::sample_choice(ctx, CHARS)),
        _ => {
            chars.remove(index);
        }
    }
    (chars.into_iter().collect(), true)
}

/// 型ごとのフォールバックの性質を検証する。
///
/// `sample` は有効な値とその表記を返す。壊していない表記は元の値に復号される。
/// 壊した表記は、型に変換されるか (`is_typed`)、入力の文字列のまま `Value::Text` になる。
/// 型に変換される場合と `Value::Text` になる場合の両方に到達したことも確かめる。
fn check_fallback(
    type_oid: u32,
    name: &str,
    sample: impl Fn(&mut noprop::TestCaseContext) -> Value,
    is_typed: impl Fn(&Value, &str) -> bool,
) -> noprop::TestResult {
    let seed = noprop::seed_from_env_or_time("POSTGRES_RS_SEED")?;
    let mut runner = noprop::Runner::new(seed);
    let typed = Cell::new(0usize);
    let fallback = Cell::new(0usize);
    runner.run(512, |ctx| {
        let value = sample(ctx);
        let bytes = value.to_bytes().expect("NULL ではない値を符号化できません");
        let valid = String::from_utf8(bytes).expect("テキスト形式が UTF-8 ではありません");
        let (text, corrupted) = maybe_corrupt(ctx, &valid);
        let decoded = decoder_for(type_oid)(&text);
        if !corrupted {
            assert_eq!(
                decoded, value,
                "{name} の有効な表記 {text:?} が元の値に戻りません"
            );
        }
        match &decoded {
            Value::Text(kept) => {
                assert_eq!(kept, &text, "{name} のフォールバックで入力が変わりました");
                fallback.set(fallback.get() + 1);
            }
            other => {
                assert!(
                    is_typed(other, &text),
                    "{name} の {text:?} が想定外の値 {other:?} になりました"
                );
                typed.set(typed.get() + 1);
            }
        }
        Ok(())
    })?;
    assert!(
        typed.get() > 0 && fallback.get() > 0,
        "{name} の変換とフォールバックの両方に到達しませんでした\n{runner}"
    );
    Ok(())
}

/// NUMERIC は有効な表記を `Value::Numeric` に、それ以外を `Value::Text` にし、
/// どちらの場合も入力の文字列をそのまま保持する。
#[test]
fn prop_numeric_fallback() -> noprop::TestResult {
    check_fallback(
        oid::NUMERIC,
        "NUMERIC",
        |ctx| {
            let special = ["NaN", "Infinity", "-Infinity"];
            if noprop::sample_usize_in(ctx, 0..8) == 0 {
                return Value::Numeric(noprop::sample_choice(ctx, &special).to_string());
            }
            let sign = if noprop::sample_bool(ctx) { "-" } else { "" };
            let integer = noprop::sample_u64(ctx) % 1_000_000;
            let text = if noprop::sample_bool(ctx) {
                format!("{sign}{integer}.{:04}", noprop::sample_u64(ctx) % 10_000)
            } else {
                format!("{sign}{integer}")
            };
            Value::Numeric(text)
        },
        |value, text| matches!(value, Value::Numeric(kept) if kept == text),
    )
}

/// DATE は有効な表記を `Value::Date` に、それ以外を入力のまま `Value::Text` にする。
#[test]
fn prop_date_fallback() -> noprop::TestResult {
    check_fallback(oid::DATE, "DATE", sample_date, |value, _| {
        matches!(value, Value::Date(_))
    })
}

/// UUID は有効な表記を `Value::Uuid` に、それ以外を入力のまま `Value::Text` にする。
#[test]
fn prop_uuid_fallback() -> noprop::TestResult {
    check_fallback(
        oid::UUID,
        "UUID",
        |ctx| Value::Uuid(noprop::sample_u128(ctx)),
        |value, _| matches!(value, Value::Uuid(_)),
    )
}

/// INT4 の配列は有効な表記を `Value::Array` に、それ以外を入力のまま `Value::Text` にする。
#[test]
fn prop_array_fallback() -> noprop::TestResult {
    check_fallback(
        oid::array::INT4,
        "INT4 の配列",
        |ctx| {
            let length = noprop::sample_usize_in(ctx, 0..=4);
            Value::Array {
                element_type: oid::INT4,
                values: (0..length)
                    .map(|_| Value::Int4(noprop::sample_i32(ctx)))
                    .collect(),
            }
        },
        |value, _| matches!(value, Value::Array { .. }),
    )
}

/// NULL を `None` として要素をサンプリングする。NULL は 1/4 の確率で出す。
fn sample_nullable<T>(
    ctx: &mut noprop::TestCaseContext,
    mut sample: impl FnMut(&mut noprop::TestCaseContext) -> T,
) -> Option<T> {
    match noprop::sample_weighted_index(ctx, &[3, 1]) {
        0 => Some(sample(ctx)),
        _ => None,
    }
}

/// `Option` の要素を配列の要素に変換する。`None` は SQL NULL にする。
fn nullable_values<T>(elements: &[Option<T>], to_value: impl Fn(&T) -> Value) -> Vec<Value> {
    elements
        .iter()
        .map(|element| element.as_ref().map_or(Value::Null, &to_value))
        .collect()
}

/// 配列はエンコード・デコードの往復の後、`Vec<Option<T>>` として元の要素を取り出せる。
///
/// NULL を含まない配列だけが `Vec<T>` としても取り出せ、NULL を含む配列はエラーになる。
/// 1 次元の integer[] と text[]、2 次元の integer[] を検証する。
#[test]
fn prop_array_into_vec() -> noprop::TestResult {
    let seed = noprop::seed_from_env_or_time("POSTGRES_RS_SEED")?;
    // NULL の有無と 2 次元配列のどれかが一度も出ないと検証が空虚になるため数える。
    let with_null = Cell::new(0usize);
    let without_null = Cell::new(0usize);
    let nested = Cell::new(0usize);
    let mut runner = noprop::Runner::new(seed);
    runner.run(256, |ctx| {
        // integer[]
        let len = sample_len(ctx, 8);
        let ints: Vec<Option<i32>> = (0..len)
            .map(|_| sample_nullable(ctx, noprop::sample_i32))
            .collect();
        let value = Value::Array {
            element_type: oid::INT4,
            values: nullable_values(&ints, |v| Value::Int4(*v)),
        };
        let decoded = encode_decode(&value, oid::array::INT4);
        assert_eq!(
            Vec::<Option<i32>>::try_from(&decoded).expect("integer[] を取り出せません"),
            ints,
            "integer[] の要素が変化しました"
        );
        if ints.iter().all(Option::is_some) {
            let expected: Vec<i32> = ints.iter().flatten().copied().collect();
            assert_eq!(
                Vec::<i32>::try_from(&decoded).expect("NULL のない integer[] を取り出せません"),
                expected,
                "NULL のない integer[] の要素が変化しました"
            );
            without_null.set(without_null.get() + 1);
        } else {
            assert!(
                Vec::<i32>::try_from(&decoded).is_err(),
                "NULL を含む integer[] を Vec<i32> で取り出せました"
            );
            with_null.set(with_null.get() + 1);
        }

        // text[]。引用符が必要な文字や "NULL" という文字列も要素として保持する。
        let len = sample_len(ctx, 8);
        let texts: Vec<Option<String>> = (0..len)
            .map(|_| sample_nullable(ctx, |ctx| sample_cstring(ctx, 8)))
            .collect();
        let value = Value::Array {
            element_type: oid::TEXT,
            values: nullable_values(&texts, |v| Value::Text(v.clone())),
        };
        let decoded = encode_decode(&value, oid::array::TEXT);
        assert_eq!(
            Vec::<Option<String>>::try_from(&decoded).expect("text[] を取り出せません"),
            texts,
            "text[] の要素が変化しました"
        );

        // 2 次元の integer[]。PostgreSQL の多次元配列と同じく、行の長さをそろえる。
        let rows = noprop::sample_usize_in(ctx, 1..=3);
        let columns = noprop::sample_usize_in(ctx, 1..=3);
        let matrix: Vec<Vec<Option<i32>>> = (0..rows)
            .map(|_| {
                (0..columns)
                    .map(|_| sample_nullable(ctx, noprop::sample_i32))
                    .collect()
            })
            .collect();
        let value = Value::Array {
            element_type: oid::INT4,
            values: matrix
                .iter()
                .map(|row| Value::Array {
                    element_type: oid::INT4,
                    values: nullable_values(row, |v| Value::Int4(*v)),
                })
                .collect(),
        };
        let decoded = encode_decode(&value, oid::array::INT4);
        assert_eq!(
            Vec::<Vec<Option<i32>>>::try_from(&decoded)
                .expect("2 次元の integer[] を取り出せません"),
            matrix,
            "2 次元の integer[] の要素が変化しました"
        );
        nested.set(nested.get() + 1);
        Ok(())
    })?;
    assert!(
        with_null.get() > 0 && without_null.get() > 0 && nested.get() > 0,
        "NULL の有無または 2 次元配列が検証されませんでした\n{runner}"
    );
    Ok(())
}
