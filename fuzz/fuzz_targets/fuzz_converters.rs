// Copyright 2026, Shiguredo Inc.
// SPDX-License-Identifier: Apache-2.0

//! テキスト形式の値の復号と符号化の fuzz ターゲット。

#![no_main]

use libfuzzer_sys::fuzz_target;
use shiguredo_postgres::constants::oid;
use shiguredo_postgres::converters::{Value, decoder_for};

fuzz_target!(|data: &[u8]| {
    // データから導出した OID のデコーダーを任意の文字列で実行する。
    // 未知の OID は Text にフォールバックする。
    let derived_oid = data.iter().fold(0u32, |acc, &b| {
        acc.wrapping_mul(31).wrapping_add(u32::from(b))
    });

    // データから導出した OID と文字列でデコーダーを実行する。
    if let Ok(s) = std::str::from_utf8(data) {
        let _ = decoder_for(derived_oid)(s);

        // 定数として定義したすべての型のデコーダーを実行する。文字列として返す型でも、
        // 配列は要素の型ごとに解析の経路が違うため、すべての配列型を試す。
        let type_oids = [
            oid::BOOL,
            oid::BYTEA,
            oid::CHAR,
            oid::NAME,
            oid::INT8,
            oid::INT2,
            oid::INT4,
            oid::OID,
            oid::OID8,
            oid::TEXT,
            oid::JSON,
            oid::JSONB,
            oid::FLOAT4,
            oid::FLOAT8,
            oid::NUMERIC,
            oid::BPCHAR,
            oid::VARCHAR,
            oid::DATE,
            oid::TIME,
            oid::TIMESTAMP,
            oid::TIMESTAMPTZ,
            oid::UUID,
            oid::INTERVAL,
            oid::INET,
            oid::CIDR,
            oid::MACADDR,
            oid::MACADDR8,
            oid::TIMETZ,
            oid::MONEY,
            oid::BIT,
            oid::VARBIT,
            oid::XML,
            oid::POINT,
            oid::LINE,
            oid::LSEG,
            oid::PATH,
            oid::POLYGON,
            oid::CIRCLE,
            oid::TSVECTOR,
            oid::TSQUERY,
            oid::JSONPATH,
            oid::PG_LSN,
            oid::XID8,
            oid::INT4RANGE,
            oid::INT8RANGE,
            oid::NUMRANGE,
            oid::TSRANGE,
            oid::TSTZRANGE,
            oid::DATERANGE,
            oid::INT4MULTIRANGE,
            oid::INT8MULTIRANGE,
            oid::NUMMULTIRANGE,
            oid::TSMULTIRANGE,
            oid::TSTZMULTIRANGE,
            oid::DATEMULTIRANGE,
            oid::array::BOOL,
            oid::array::BYTEA,
            oid::array::CHAR,
            oid::array::NAME,
            oid::array::INT2,
            oid::array::INT4,
            oid::array::TEXT,
            oid::array::BPCHAR,
            oid::array::VARCHAR,
            oid::array::INT8,
            oid::array::FLOAT4,
            oid::array::FLOAT8,
            oid::array::OID,
            oid::array::OID8,
            oid::array::DATE,
            oid::array::TIME,
            oid::array::TIMESTAMP,
            oid::array::TIMESTAMPTZ,
            oid::array::NUMERIC,
            oid::array::JSON,
            oid::array::JSONB,
            oid::array::UUID,
            oid::array::INTERVAL,
            oid::array::TIMETZ,
            oid::array::INET,
            oid::array::CIDR,
            oid::array::MACADDR,
            oid::array::MACADDR8,
            oid::array::MONEY,
            oid::array::BIT,
            oid::array::VARBIT,
            oid::array::XML,
            oid::array::POINT,
            oid::array::LINE,
            oid::array::LSEG,
            oid::array::PATH,
            oid::array::POLYGON,
            oid::array::CIRCLE,
            oid::array::TSVECTOR,
            oid::array::TSQUERY,
            oid::array::JSONPATH,
            oid::array::PG_LSN,
            oid::array::XID8,
            oid::array::INT4RANGE,
            oid::array::INT8RANGE,
            oid::array::NUMRANGE,
            oid::array::TSRANGE,
            oid::array::TSTZRANGE,
            oid::array::DATERANGE,
            oid::array::INT4MULTIRANGE,
            oid::array::INT8MULTIRANGE,
            oid::array::NUMMULTIRANGE,
            oid::array::TSMULTIRANGE,
            oid::array::TSTZMULTIRANGE,
            oid::array::DATEMULTIRANGE,
        ];
        for type_oid in type_oids {
            let value = decoder_for(type_oid)(s);
            if matches!(value, Value::Text(_)) {
                continue;
            }
            // 型に変換できた値は、符号化してから同じ型で復号し直しても、同じ表記に符号化される。
            // 非数 (NaN) は自身と等しくないため、値ではなく符号化した表記で比べる。
            let encoded = value
                .to_bytes()
                .expect("復号できた値を符号化できませんでした");
            let encoded =
                std::str::from_utf8(&encoded).expect("テキスト形式が UTF-8 ではありません");
            let redecoded = decoder_for(type_oid)(encoded);
            let reencoded = redecoded
                .to_bytes()
                .expect("復号し直した値を符号化できませんでした");
            assert_eq!(
                reencoded,
                encoded.as_bytes(),
                "OID {type_oid} の値 {value:?} が符号化と復号の往復で変わりました"
            );
            // INTERVAL 以外のスカラー型は、符号化した表記を同じ型として読み戻せる。
            // INTERVAL は時間部が最小値の値だけ、サーバーが読める別の表記で送るため除く。
            if !matches!(value, Value::Array { .. } | Value::Interval(_)) {
                assert!(
                    !matches!(redecoded, Value::Text(_)),
                    "OID {type_oid} の符号化した表記 {encoded:?} を読み戻せませんでした"
                );
            }
        }
    }

    // 任意のバイト列を Text / Bytes としてエンコードしてからデコードしても
    // パニックしないことを検証する。
    let text = String::from_utf8_lossy(data);
    let text_value = Value::Text(text.into_owned());
    let encoded = text_value.to_bytes().expect("Text をエンコードできません");
    let encoded_str = std::str::from_utf8(&encoded).expect("テキスト形式が UTF-8 ではありません");
    let _ = decoder_for(oid::TEXT)(encoded_str);

    let bytes_value = Value::Bytes(data.to_vec());
    let encoded = bytes_value
        .to_bytes()
        .expect("Bytes をエンコードできません");
    let encoded_str = std::str::from_utf8(&encoded).expect("テキスト形式が UTF-8 ではありません");
    let _ = decoder_for(oid::BYTEA)(encoded_str);
});
