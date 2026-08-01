// Copyright 2026, Shiguredo Inc.
// SPDX-License-Identifier: Apache-2.0

//! 受信したバイト列からメッセージのフレームを組み立てる処理の fuzz ターゲット。

#![no_main]

use libfuzzer_sys::fuzz_target;
use shiguredo_postgres::connection::packet::PacketStream;

/// 与えた分け方でバイト列を供給し、エラーが起きたかと、組み立てたフレーム列を返す。
///
/// エラーが起きた時点で供給をやめる。エラーのときは受信キューが破棄されるため、
/// フレーム列は空になる。
fn feed<'a>(chunks: impl Iterator<Item = &'a [u8]>) -> (bool, Vec<(u8, Vec<u8>)>) {
    let mut stream = PacketStream::new(1024);
    let mut failed = false;
    for chunk in chunks {
        if stream.feed_bytes(chunk).is_err() {
            failed = true;
            break;
        }
    }
    let mut packets = Vec::new();
    while let Ok(packet) = stream.read_packet() {
        packets.push((packet.message_type, packet.data));
    }
    (failed, packets)
}

fuzz_target!(|data: &[u8]| {
    // 一度に全バイトを供給する。
    let whole = feed(std::iter::once(data));
    // 1 バイトずつ供給する。部分メッセージの蓄積を通る。
    let bytewise = feed(data.chunks(1));
    // 先頭のバイトで決めた位置で 2 つに分けて供給する。
    let split_at = data
        .first()
        .map_or(0, |byte| usize::from(*byte) % (data.len() + 1));
    let (head, tail) = data.split_at(split_at);
    let halves = feed([head, tail].into_iter());

    // 受信したバイト列の分け方によらず、同じフレーム列とエラーの有無になる。
    assert_eq!(bytewise, whole, "1 バイトずつの供給で結果が変わりました");
    assert_eq!(halves, whole, "2 つに分けた供給で結果が変わりました");
});
