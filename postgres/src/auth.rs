// Copyright 2026, Shiguredo Inc.
// SPDX-License-Identifier: Apache-2.0

//! PostgreSQL 認証で使用する暗号処理。
//!
//! 仕様は RFC 5802 (SCRAM) / RFC 7677 (SCRAM-SHA-256) と、
//! PostgreSQL の SASL 認証実装に基づく。
//! PostgreSQL の SCRAM 実装はクライアントがユーザー名を送らない
//! (スタートアップメッセージで送信済みのため) ため、
//! クライアント最初のメッセージは `n,,n=,r=<nonce>` の形式となる。
//!
//! PostgreSQL の実装は以下のファイルを参照:
//! - `src/interfaces/libpq/fe-auth-scram.c`
//! - `src/backend/libpq/auth-scram.c`

use crate::error::{Error, Result};
use aws_lc_rs::constant_time;
use aws_lc_rs::digest;
use aws_lc_rs::hmac;
use aws_lc_rs::pbkdf2;
use aws_lc_rs::rand;
use base64ct::{Base64, Encoding};
use std::num::NonZeroU32;

/// 認証 1 回で同期的に実行する PBKDF2 の反復上限。
///
/// PostgreSQL 19 の libpq (fe-auth-scram.c の read_server_first_message) は正値を要求するが、
/// 計算量を制限する上限はない。
/// 既定値の 4,096 より十分に高い上限を設け、サーバー指定の計算量を制限する。
/// この上限を超えるベリファイアを設定したサーバーとは認証できない。
const MAX_SCRAM_ITERATIONS: u32 = 600_000;

/// SCRAM のクライアントキー・サーバーキーの HMAC ラベル。
const SCRAM_CLIENT_KEY_LABEL: &[u8] = b"Client Key";
const SCRAM_SERVER_KEY_LABEL: &[u8] = b"Server Key";

/// SCRAM-SHA-256 クライアントの状態。
#[derive(Clone)]
pub struct ScramClient {
    client_nonce: String,
    client_first_bare: String,
    gs2_header: Vec<u8>,
    channel_binding_data: Option<Vec<u8>>,
    server_signature: Option<[u8; 32]>,
}

impl std::fmt::Debug for ScramClient {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // パスワード由来のサーバー署名を Debug 出力に含めない。
        formatter
            .debug_struct("ScramClient")
            .finish_non_exhaustive()
    }
}

impl ScramClient {
    /// クライアント nonce を生成して新しい SCRAM クライアントを作成する。
    ///
    /// nonce は PostgreSQL の libpq と同じく 18 バイトの乱数を
    /// base64 エンコードしたものを使う。
    pub fn new() -> Result<Self> {
        Self::new_inner(false, None)
    }

    /// TLS 接続でチャネルバインディングを使わずに SCRAM クライアントを作成する。
    ///
    /// GS2 ヘッダーはクライアントが TLS を使っているがチャネルバインディングを
    /// 使わないことを示す `y,,` になる。サーバーが PLUS を提供しない場合に使う。
    pub fn new_tls() -> Result<Self> {
        Self::new_inner(true, None)
    }

    /// TLS のサーバー証明書ハッシュを使う SCRAM-SHA-256-PLUS クライアントを作成する。
    ///
    /// `channel_binding_data` は RFC 5929 の `tls-server-end-point` に従って
    /// 計算したサーバー証明書のハッシュである。空の値は受け付けない。
    pub fn new_with_channel_binding(channel_binding_data: Vec<u8>) -> Result<Self> {
        if channel_binding_data.is_empty() {
            return Err(Error::interface("Channel binding data must not be empty"));
        }
        Self::new_inner(true, Some(channel_binding_data))
    }

    fn new_inner(has_tls: bool, channel_binding_data: Option<Vec<u8>>) -> Result<Self> {
        let mut raw_nonce = [0u8; 18];
        rand::fill(&mut raw_nonce)
            .map_err(|_| Error::internal("Failed to generate SCRAM client nonce".to_string()))?;
        let client_nonce = Base64::encode_string(&raw_nonce);
        let client_first_bare = format!("n=,r={}", client_nonce);
        let gs2_header = if channel_binding_data.is_some() {
            // RFC 5929 §4 / RFC 5802 §6 の GS2 ヘッダー。PLUS ではバインドする
            // チャネル種別を明示する。
            b"p=tls-server-end-point,,".to_vec()
        } else if has_tls {
            // TLS を使っているがバインディングは使わない。サーバーが PLUS を
            // 提供しなかった場合に、クライアントがバインディングを認識していることを示す。
            b"y,,".to_vec()
        } else {
            b"n,,".to_vec()
        };
        Ok(Self {
            client_nonce,
            client_first_bare,
            gs2_header,
            channel_binding_data,
            server_signature: None,
        })
    }

    /// クライアント最初のメッセージを返す。
    ///
    /// SASL 初期応答として送信する。
    pub fn client_first_message(&self) -> String {
        let mut message =
            String::from_utf8(self.gs2_header.clone()).expect("GS2 header must be ASCII");
        message.push_str(&self.client_first_bare);
        message
    }

    /// サーバー最初のメッセージを処理して、クライアント最終メッセージを返す。
    ///
    /// サーバー最初のメッセージは
    /// `r=<nonce>,s=<base64 salt>,i=<iterations>` の形式。
    /// クライアント最終メッセージは SASL 応答として送信する。
    /// 反復回数が 600,000 を超える場合や、既にクライアント最終メッセージを生成した場合は
    /// エラーを返す。
    pub fn handle_server_first(&mut self, server_first: &str, password: &[u8]) -> Result<String> {
        if self.server_signature.is_some() {
            return Err(Error::interface(
                "SCRAM server-first message was already processed",
            ));
        }
        let (nonce, salt, iterations) = parse_server_first(server_first)?;

        // RFC 5802 §5.1 ではクライアントの nonce にサーバー自身の nonce を追加する。
        // SCRAM の仕様が将来変更されたときはこの比較も見直す。
        if nonce.len() <= self.client_nonce.len() || !nonce.starts_with(&self.client_nonce) {
            return Err(Error::internal(
                "SCRAM server nonce must extend the client nonce",
            ));
        }

        let prepared_password = prepare_password(password);
        let salted_password = derive_salted_password(&prepared_password, &salt, iterations);

        let client_key = hmac_sha256(&salted_password, SCRAM_CLIENT_KEY_LABEL);
        let stored_key = sha256(&client_key);

        // RFC 5802 §6 の c= 属性は GS2 ヘッダーと、PLUS の場合はチャネルバインディング
        // データを連結したものを base64 エンコードする。PLUS でなければ GS2 ヘッダーだけになる。
        let mut channel_binding_input = self.gs2_header.clone();
        if let Some(data) = &self.channel_binding_data {
            channel_binding_input.extend_from_slice(data);
        }
        let client_final_without_proof = format!(
            "c={},r={}",
            Base64::encode_string(&channel_binding_input),
            nonce
        );
        let auth_message = format!(
            "{},{},{}",
            self.client_first_bare, server_first, client_final_without_proof
        );

        let client_signature = hmac_sha256(&stored_key, auth_message.as_bytes());
        let client_proof = xor(&client_key, &client_signature);

        let server_key = hmac_sha256(&salted_password, SCRAM_SERVER_KEY_LABEL);
        self.server_signature = Some(hmac_sha256(&server_key, auth_message.as_bytes()));

        Ok(format!(
            "{},p={}",
            client_final_without_proof,
            Base64::encode_string(&client_proof)
        ))
    }

    /// サーバー最終メッセージの署名を検証する。
    ///
    /// サーバー最終メッセージは `v=<base64 server signature>` の形式。
    /// `handle_server_first` が成功する前や、署名が一致しない場合はエラーを返す。
    pub fn handle_server_final(&self, server_final: &str) -> Result<()> {
        let Some(expected) = &self.server_signature else {
            return Err(Error::interface(
                "SCRAM server-final received before server-first",
            ));
        };
        let server_signature = parse_server_final(server_final)?;
        constant_time::verify_slices_are_equal(&server_signature, expected)
            .map_err(|_| Error::internal("SCRAM server signature mismatch"))
    }
}

/// サーバー最初のメッセージを解析して (nonce, salt, iterations) を返す。
///
/// 形式: `r=<nonce>,s=<base64 salt>,i=<iterations>`
///
/// RFC 5802 §5.1 は未知の optional extension を無視することを求める。
/// ただし `m=` で始まる mandatory extension は失敗させる。
fn parse_server_first(server_first: &str) -> Result<(&str, Vec<u8>, NonZeroU32)> {
    let mut attributes = server_first.split(',');
    let nonce = attributes
        .next()
        .and_then(|attribute| attribute.strip_prefix("r="))
        .filter(|nonce| !nonce.is_empty() && nonce.bytes().all(|b| matches!(b, 0x21..=0x7e)))
        .ok_or_else(|| Error::internal("Invalid or missing SCRAM server nonce"))?;
    let salt = attributes
        .next()
        .and_then(|attribute| attribute.strip_prefix("s="))
        .ok_or_else(|| Error::internal("Missing SCRAM salt"))?;
    // RFC 5802 §7 の iteration-count は "i=" posit-number で、posit-number は %x31-39 *DIGIT
    // (先頭が 1 から 9 の数字列) である。符号、先頭の 0、空白は文法に合わないため拒否する。
    // PostgreSQL 19 の libpq (src/interfaces/libpq/fe-auth-scram.c の read_server_first_message)
    // は strtol で読むためこれらも受け付けるが、PostgreSQL のサーバーはこの形でしか送らない。
    let count = attributes
        .next()
        .and_then(|attribute| attribute.strip_prefix("i="))
        .filter(|count| {
            let mut digits = count.bytes();
            matches!(digits.next(), Some(b'1'..=b'9')) && digits.all(|byte| byte.is_ascii_digit())
        })
        .and_then(|count| count.parse::<NonZeroU32>().ok())
        .ok_or_else(|| Error::internal("Invalid or missing SCRAM iteration count"))?;
    // 上限は計算量を制限するために意図して設けた制限で、サーバーの誤りではない。
    if count.get() > MAX_SCRAM_ITERATIONS {
        return Err(Error::not_supported(format!(
            "SCRAM iteration count exceeds the maximum of {MAX_SCRAM_ITERATIONS}"
        )));
    }
    for attribute in attributes {
        // RFC 5802 §7 の extensions は attr-val の並びである。未知の optional extension は無視する。
        // RFC 5802 §5.1 は `m` 属性を将来の拡張のために予約し、受け取った側は認証を
        // 失敗させなければならない (MUST) としているため、`m=` だけを拒否する。
        if attribute.starts_with("m=") {
            return Err(Error::internal("Unsupported mandatory SCRAM extension"));
        }
        if attribute.is_empty() || !attribute.bytes().all(|byte| matches!(byte, 0x21..=0x7e)) {
            return Err(Error::internal(
                "Invalid SCRAM server-first extension attribute",
            ));
        }
    }
    let salt =
        Base64::decode_vec(salt).map_err(|_| Error::internal("Invalid SCRAM salt base64"))?;
    Ok((nonce, salt, count))
}

/// サーバー最終メッセージを解析して署名を返す。
///
/// 形式: `v=<base64 server signature>[,<extensions>]` または `e=<server error>`。
/// 未知の optional extension は無視し、`e=` はサーバーが返したエラーとして扱う。
fn parse_server_final(server_final: &str) -> Result<[u8; 32]> {
    let mut attributes = server_final.split(',');
    let first = attributes
        .next()
        .ok_or_else(|| Error::internal("Missing SCRAM server signature"))?;
    if let Some(error) = first.strip_prefix("e=") {
        return Err(Error::internal(format!(
            "SCRAM server reported an authentication error: {error}"
        )));
    }
    let encoded = first
        .strip_prefix("v=")
        .ok_or_else(|| Error::internal("Missing SCRAM server signature"))?;
    for attribute in attributes {
        if attribute.starts_with("m=") {
            return Err(Error::internal("Unsupported mandatory SCRAM extension"));
        }
        if attribute.is_empty() || !attribute.bytes().all(|byte| matches!(byte, 0x21..=0x7e)) {
            return Err(Error::internal(
                "Invalid SCRAM server-final extension attribute",
            ));
        }
    }
    let mut signature = [0; 32];
    let decoded = Base64::decode(encoded, &mut signature)
        .map_err(|_| Error::internal("Invalid SCRAM server signature base64 or length"))?;
    if decoded.len() != 32 {
        return Err(Error::internal("Invalid SCRAM server signature length"));
    }
    Ok(signature)
}

/// SCRAM のパスワードに SASLprep (RFC 4013) を適用する。
///
/// PostgreSQL は UTF-8 として有効で禁止文字を含まないパスワードに
/// SASLprep を適用し、それ以外は生のバイト列を使う。
fn prepare_password(password: &[u8]) -> Vec<u8> {
    match std::str::from_utf8(password) {
        Ok(value) => match crate::saslprep::saslprep(value) {
            Some(prepared) => prepared.into_bytes(),
            None => password.to_vec(),
        },
        Err(_) => password.to_vec(),
    }
}

/// SaltedPassword = PBKDF2-HMAC-SHA256(password, salt, iterations, 32) を計算する。
///
/// RFC 5802 3. の Hi() 関数に相当する。
fn derive_salted_password(password: &[u8], salt: &[u8], iterations: NonZeroU32) -> [u8; 32] {
    let mut salted_password = [0u8; 32];
    pbkdf2::derive(
        pbkdf2::PBKDF2_HMAC_SHA256,
        iterations,
        salt,
        password,
        &mut salted_password,
    );
    salted_password
}

/// SHA-256 を計算する。
fn sha256(data: &[u8]) -> [u8; 32] {
    let digest = digest::digest(&digest::SHA256, data);
    let mut out = [0u8; 32];
    out.copy_from_slice(digest.as_ref());
    out
}

/// HMAC-SHA-256 を計算する。
fn hmac_sha256(key: &[u8], data: &[u8]) -> [u8; 32] {
    let key = hmac::Key::new(hmac::HMAC_SHA256, key);
    let tag = hmac::sign(&key, data);
    let mut out = [0u8; 32];
    out.copy_from_slice(tag.as_ref());
    out
}

/// 32 バイトの排他的論理和を計算する。
fn xor(a: &[u8; 32], b: &[u8; 32]) -> [u8; 32] {
    let mut out = [0u8; 32];
    for i in 0..32 {
        out[i] = a[i] ^ b[i];
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    /// RFC 7677 の SCRAM-SHA-256 テストベクタで検証する。
    #[test]
    fn test_scram_rfc7677_vector() {
        let client_nonce = "rOprNGfwEbeRWgbNEkqO";
        let client_first_bare = format!("n=user,r={}", client_nonce);
        let server_first = "r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096";
        let expected_client_final = "c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,p=dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ=";
        let server_final = "v=6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4=";

        let mut scram = ScramClient {
            client_nonce: client_nonce.to_string(),
            client_first_bare,
            gs2_header: b"n,,".to_vec(),
            channel_binding_data: None,
            server_signature: None,
        };
        let client_final = scram
            .handle_server_first(server_first, b"pencil")
            .expect("RFC 7677 のサーバー初期応答を受理できませんでした");
        assert_eq!(client_final, expected_client_final);
        scram
            .handle_server_final(server_final)
            .expect("RFC 7677 のサーバー署名を検証できませんでした");
    }

    /// サーバー最初のメッセージの解析を検証する。
    #[test]
    fn test_parse_server_first() {
        let (nonce, salt, iterations) =
            parse_server_first("r=abc123,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096")
                .expect("サーバー最初のメッセージを解析できません");
        assert_eq!(nonce, "abc123");
        assert_eq!(
            salt,
            Base64::decode_vec("W22ZaJ0SNY7soEsUEjb6gQ==").expect("base64 をデコードできません")
        );
        assert_eq!(iterations.get(), 4096);
    }

    /// 不正なサーバー最初のメッセージでエラーになることを検証する。
    #[test]
    fn test_parse_server_first_invalid() {
        // salt と反復回数がない。
        assert!(parse_server_first("r=abc123").is_err());
        // salt の base64 が不正。
        assert!(parse_server_first("r=abc123,s=!!!,i=4096").is_err());
        // nonce の次の属性が salt (`s=`) でない。
        assert!(parse_server_first("r=abc123,x=1").is_err());
        // RFC 5802 §7 の posit-number (先頭が 1 から 9 の数字列) に合わない反復回数。
        for count in ["0", "+5", "007", " 5", "5 ", "-1", "", "4096x"] {
            assert!(
                parse_server_first(&format!("r=abc123,s=W22ZaJ0SNY7soEsUEjb6gQ==,i={count}"))
                    .is_err(),
                "文法に合わない反復回数 {count:?} を受け付けました"
            );
        }
    }

    /// RFC 5802 の optional extension を無視し、mandatory extension を拒否する。
    #[test]
    fn test_parse_server_first_extensions() {
        // 未知の optional extension は無視する。
        let parsed = parse_server_first("r=abc123,s=AAAA,i=4096,x=1")
            .expect("optional extension を無視できませんでした");
        assert_eq!(parsed.0, "abc123");
        // mandatory extension は認証を失敗させる。
        assert!(parse_server_first("r=abc123,s=AAAA,i=4096,m=1").is_err());
        // 空の extension は本文の破損として拒否する。
        assert!(parse_server_first("r=abc123,s=AAAA,i=4096,").is_err());
    }

    /// サーバー最終メッセージの extension とエラーを扱う。
    #[test]
    fn test_parse_server_final_extensions() {
        let signature = Base64::encode_string(&[7_u8; 32]);
        // 未知の optional extension は無視する。
        let parsed = parse_server_final(&format!("v={signature},x=1"))
            .expect("optional extension を無視できませんでした");
        assert_eq!(parsed, [7_u8; 32]);
        // サーバーが返した認証エラーは署名の不一致として扱わない。
        let error = parse_server_final("e=invalid-proof").expect_err("e= を受理しました");
        assert!(error.to_string().contains("invalid-proof"));
        // mandatory extension は認証を失敗させる。
        assert!(parse_server_final(&format!("v={signature},m=1")).is_err());
    }

    /// SCRAM のパスワードに SASLprep が適用されることを検証する。
    #[test]
    fn test_prepare_password() {
        assert_eq!(prepare_password(b"pencil"), b"pencil");
        // U+00AD (SOFT HYPHEN) は SASLprep で削除される。
        assert_eq!(prepare_password("I\u{00AD}X".as_bytes()), b"IX");
        // 禁止文字を含む場合は生のバイト列を使う。
        assert_eq!(prepare_password(b"\0"), b"\0");
        // UTF-8 として不正な場合も生のバイト列を使う。
        assert_eq!(prepare_password(&[0xff, 0xfe]), vec![0xff, 0xfe]);
    }

    /// 反復回数の上限を PBKDF2 を実行せず解析段階で検証する。
    #[test]
    fn test_scram_iteration_limit() {
        let prefix = "r=abc123,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=";
        let exact_limit = format!("{prefix}600000");
        assert_eq!(
            parse_server_first(&exact_limit)
                .expect("上限ちょうどの反復回数を受理できませんでした")
                .2
                .get(),
            600_000
        );
        assert!(parse_server_first(&format!("{prefix}600001")).is_err());
        assert!(parse_server_first(&format!("{prefix}4294967296")).is_err());
    }
}
