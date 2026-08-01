// Copyright 2026, Shiguredo Inc.
// SPDX-License-Identifier: Apache-2.0

//! SCRAM のサーバー最初・最終メッセージの処理の fuzz ターゲット。

#![no_main]

use libfuzzer_sys::fuzz_target;
use shiguredo_postgres::auth::ScramClient;

fuzz_target!(|data: &[u8]| {
    // 入力を 0xFF で 3 つに分け、パスワード、サーバー最初のメッセージの材料、
    // サーバー最終メッセージに使う。
    let mut parts = data.splitn(3, |byte| *byte == 0xFF);
    let password = parts.next().unwrap_or_default();
    let server_part = parts.next().unwrap_or_default();
    let final_part = parts.next().unwrap_or_default();

    // 任意のサーバー最初のメッセージの解析がパニックしないこと。
    // 任意入力の nonce がクライアントの nonce で始まることはないため、PBKDF2 には進まない。
    let server_text = String::from_utf8_lossy(server_part);
    let mut client = ScramClient::new().expect("nonce を生成できませんでした");
    let _ = client.handle_server_first(&server_text, password);

    // クライアントの nonce を延ばした正しい形のサーバー最初のメッセージを組み立て、
    // パスワードの前処理 (SASLprep と NFKC)、PBKDF2、ClientProof の計算まで進める。
    // 反復回数は入力から 1 から 4 に決め、1 回の実行を速く保つ。
    let mut client = ScramClient::new().expect("nonce を生成できませんでした");
    let client_first = client.client_first_message();
    let client_nonce = client_first
        .split_once("r=")
        .map(|(_, nonce)| nonce)
        .expect("クライアント最初のメッセージに nonce がありません");
    // nonce の文字は ',' を除く印字可能な ASCII である (RFC 5802 7 節の printable)。
    let suffix: String = server_part
        .iter()
        .map(|byte| char::from(b'!' + byte % 94))
        .map(|ch| if ch == ',' { '-' } else { ch })
        .collect();
    let suffix = if suffix.is_empty() {
        "x".to_string()
    } else {
        suffix
    };
    let iterations = 1 + server_part.first().copied().unwrap_or(0) % 4;
    let server_first = format!("r={client_nonce}{suffix},s=c2FsdA==,i={iterations}");
    let client_final = client
        .handle_server_first(&server_first, password)
        .expect("正しい形のサーバー最初のメッセージを拒否しました");
    assert!(
        client_final.starts_with(&format!("c=biws,r={client_nonce}{suffix},p=")),
        "クライアント最終メッセージの形が正しくありません"
    );

    // 署名を計算済みの状態で、任意のサーバー最終メッセージの解析と署名の比較が
    // パニックしないこと。
    let final_text = String::from_utf8_lossy(final_part);
    let _ = client.handle_server_final(&final_text);
});
