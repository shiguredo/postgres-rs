// Copyright 2026, Shiguredo Inc.
// SPDX-License-Identifier: Apache-2.0

//! 接続設定に応じて TLS のサーバー証明書検証とクライアント認証を構成する。

use super::{ConnectOptions, SslMode, TlsVersion};
use crate::error::{Error, Result};
use aws_lc_rs::digest;
use rustls::client::WantsClientCert;
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::client::verify_server_cert_signed_by_trust_anchor;
use rustls::crypto::{WebPkiSupportedAlgorithms, verify_tls12_signature, verify_tls13_signature};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime, pem::PemObject};
use rustls::server::ParsedCertificate;
use rustls::{ClientConfig, ConfigBuilder, DigitallySignedStruct, RootCertStore, SignatureScheme};
use rustls_platform_verifier::BuilderVerifierExt;
use shiguredo_postgres::connection::SYSTEM_ROOT_CERTIFICATES;
use std::net::IpAddr;
use std::sync::Arc;
use x509_parser::parse_x509_certificate;
use x509_parser::signature_algorithm::SignatureAlgorithm;

/// TLS の ALPN で申し出る PostgreSQL のプロトコル識別子。
///
/// IANA の TLS ALPN Protocol IDs に登録された値で、PostgreSQL 19 の
/// src/include/libpq/pqcomm.h の PG_ALPN_PROTOCOL と同じである。
const ALPN_PROTOCOL: &[u8] = b"postgresql";

/// 検証済み TLS サーバー証明書の `tls-server-end-point` ハッシュを返す。
///
/// RFC 5929 §4.1 に従い、証明書の署名アルゴリズムに対応するハッシュを使う。
/// MD5 と SHA-1 の署名は SHA-256 に読み替える。対応しない署名アルゴリズムでは
/// エラーを返し、`channel_binding=require` の接続を成功させない。
pub(super) fn tls_server_end_point_hash(certificate: &CertificateDer<'_>) -> Result<Vec<u8>> {
    let (_, certificate_x509) = parse_x509_certificate(certificate.as_ref()).map_err(|error| {
        Error::operational(format!("Failed to parse server certificate: {error}"))
    })?;
    let algorithm = certificate_hash_algorithm(&certificate_x509)?;
    Ok(digest::digest(algorithm, certificate.as_ref())
        .as_ref()
        .to_vec())
}

/// 証明書の署名アルゴリズムから、`tls-server-end-point` に使うハッシュを選ぶ。
fn certificate_hash_algorithm(
    certificate: &x509_parser::certificate::X509Certificate<'_>,
) -> Result<&'static digest::Algorithm> {
    let oid = certificate.signature_algorithm.algorithm.to_id_string();
    match oid.as_str() {
        // MD5 と SHA-1 は SHA-256 に読み替える (RFC 5929 §4.1)。
        "1.2.840.113549.1.1.4" | "1.2.840.113549.1.1.5" | "1.2.840.10045.4.1" => {
            Ok(&digest::SHA256)
        }
        "1.2.840.113549.1.1.11" | "1.2.840.10045.4.3.2" => Ok(&digest::SHA256),
        "1.2.840.113549.1.1.12" | "1.2.840.10045.4.3.3" => Ok(&digest::SHA384),
        "1.2.840.113549.1.1.13" | "1.2.840.10045.4.3.4" => Ok(&digest::SHA512),
        // RSASSA-PSS はパラメーターのハッシュアルゴリズムを使う。
        "1.2.840.113549.1.1.10" => {
            let algorithm = SignatureAlgorithm::try_from(&certificate.signature_algorithm)
                .map_err(|error| {
                    Error::operational(format!(
                        "Failed to parse server certificate signature algorithm: {error}"
                    ))
                })?;
            let SignatureAlgorithm::RSASSA_PSS(parameters) = algorithm else {
                return Err(Error::operational(
                    "Server certificate has an unexpected signature algorithm",
                ));
            };
            digest_algorithm_for_oid(&parameters.hash_algorithm_oid().to_id_string())
        }
        _ => Err(Error::operational(format!(
            "Channel binding is not supported for server certificate signature algorithm {oid}"
        ))),
    }
}

/// RSASSA-PSS のハッシュアルゴリズム OID を aws-lc-rs のハッシュへ変換する。
fn digest_algorithm_for_oid(oid: &str) -> Result<&'static digest::Algorithm> {
    match oid {
        "1.2.840.113549.2.5" | "1.3.14.3.2.26" => Ok(&digest::SHA256),
        "2.16.840.1.101.3.4.2.1" => Ok(&digest::SHA256),
        "2.16.840.1.101.3.4.2.2" => Ok(&digest::SHA384),
        "2.16.840.1.101.3.4.2.3" => Ok(&digest::SHA512),
        _ => Err(Error::operational(format!(
            "Channel binding is not supported for server certificate hash algorithm {oid}"
        ))),
    }
}

/// ホスト名または IP アドレスから TLS の ServerName を生成する。
///
/// ブラケット付きの IPv6 アドレスは [`ConnectOptions::validate`] が接続前に拒否する。
pub(super) fn server_name_from_host(host: &str) -> Result<ServerName<'static>> {
    if let Ok(ip) = host.parse::<IpAddr>() {
        return Ok(ServerName::IpAddress(ip.into()));
    }
    ServerName::try_from(host.to_string())
        .map_err(|_| Error::operational("Invalid server hostname for TLS"))
}

/// 接続モードで指定された検証とクライアント認証を構成する。
pub(super) async fn build_tls_config(options: &ConnectOptions) -> Result<ClientConfig> {
    // `system` は OS の証明書ストアを表す。verify-full でだけ使えることは接続前に検証済みで、
    // ここでは CA の指定がない verify-full と同じく OS の証明書検証に任せる。
    let ca_path = options
        .ssl_ca
        .as_deref()
        .filter(|path| *path != SYSTEM_ROOT_CERTIFICATES);
    let roots = if let Some(ca_path) = ca_path {
        let mut root_store = RootCertStore::empty();
        let cert_file = tokio::fs::read(ca_path)
            .await
            .map_err(|error| Error::operational(format!("Failed to read CA file: {error}")))?;
        for cert in CertificateDer::pem_slice_iter(&cert_file) {
            let cert = cert
                .map_err(|error| Error::operational(format!("Failed to parse CA file: {error}")))?;
            root_store
                .add(cert)
                .map_err(|error| Error::operational(format!("Invalid CA certificate: {error}")))?;
        }
        if root_store.is_empty() {
            return Err(Error::operational("No trust anchors found in CA file"));
        }
        Some(root_store)
    } else {
        None
    };
    let config = configure_verifier(options.ssl_mode, roots, &protocol_versions(options))?;

    let config = if let (Some(cert_path), Some(key_path)) = (&options.ssl_cert, &options.ssl_key) {
        let cert_file = tokio::fs::read(cert_path)
            .await
            .map_err(|e| Error::operational(format!("Failed to read client cert file: {}", e)))?;
        let certs: Vec<CertificateDer<'static>> = CertificateDer::pem_slice_iter(&cert_file)
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(|e| Error::operational(format!("Failed to parse client cert file: {}", e)))?;

        let key_file = read_private_key_file(key_path).await?;
        config.with_client_auth_cert(certs, client_private_key(&key_file)?)
    } else {
        Ok(config.with_no_client_auth())
    };

    let mut config =
        config.map_err(|e| Error::operational(format!("Failed to build TLS config: {}", e)))?;
    // PostgreSQL 19 文書 §32.1.2 Parameter Key Words の sslsni と同じく、既定で SNI を送り、
    // 無効にした場合は送らない。rustls は IP アドレスの接続先には SNI を送らない。
    config.enable_sni = options.ssl_sni;
    // PostgreSQL 19 文書 §54.2.10 SSL Session Encryption と、libpq の
    // src/interfaces/libpq/fe-secure-openssl.c の initialize_SSL に従い、RFC 7301 の ALPN で
    // IANA に登録された "postgresql" を申し出る。別のプロトコルを話す TLS サーバーへ
    // 誘導されたとき、PostgreSQL 17 以降のサーバーと ALPN を検査する中継はハンドシェイクを
    // 拒否でき、プロトコルの取り違えを狙う攻撃を防げる。ALPN を知らない古いサーバーは
    // 拡張を無視するため、SSLRequest で始める接続を壊さない。申し出ていないプロトコルを
    // サーバーが選んだ場合は rustls がハンドシェイクを失敗させる。
    // 将来プロトコル識別子が増えた場合はここを見直す。
    config.alpn_protocols = vec![ALPN_PROTOCOL.to_vec()];
    Ok(config)
}

/// クライアント秘密鍵のファイル種別と権限を確認して読み込む。
///
/// PostgreSQL 19 の libpq (fe-secure-openssl.c の initialize_SSL) と同じ規則で検査する。
/// 通常ファイルであること (シンボリックリンクはたどる) を確認し、所有者が root の場合は
/// 0640 以下、それ以外の場合は 0600 以下の権限を求める。root 所有の 0640 を認めるのは、
/// 補助グループ経由で読むシステム共通の鍵を使えるようにするためである。
/// 将来 libpq が検査の規則を変えた場合はここを見直す。
///
/// 開く前に種別を確かめる。FIFO などを読み取りで開くと、書き手が現れるまで止まるため
/// (libpq も開く前に stat で確かめる)。検査と読み込みの間にファイルを差し替えられないよう、
/// 開いたファイルに対しても検査する。
async fn read_private_key_file(path: &str) -> Result<Vec<u8>> {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};
    use tokio::io::AsyncReadExt;

    let before_open = tokio::fs::metadata(path).await.map_err(|error| {
        Error::operational(format!("Failed to inspect client key file: {error}"))
    })?;
    if !before_open.file_type().is_file() {
        return Err(Error::operational("Client key file must be a regular file"));
    }
    let mut file = tokio::fs::File::open(path)
        .await
        .map_err(|error| Error::operational(format!("Failed to open client key file: {error}")))?;
    let metadata = file.metadata().await.map_err(|error| {
        Error::operational(format!("Failed to inspect client key file: {error}"))
    })?;
    if !metadata.file_type().is_file() {
        return Err(Error::operational("Client key file must be a regular file"));
    }
    // 所有者が root の場合は group の読み取りだけを追加で認める。libpq と同じく、
    // root 所有では S_IWGRP | S_IXGRP | S_IRWXO、それ以外では S_IRWXG | S_IRWXO を禁じる。
    let forbidden = if metadata.uid() == 0 { 0o037 } else { 0o077 };
    if metadata.permissions().mode() & forbidden != 0 {
        return Err(Error::operational(
            "Client key file has group or world access; permissions must be 0600 or less, or 0640 or less if owned by root",
        ));
    }
    let mut data = Vec::new();
    file.read_to_end(&mut data)
        .await
        .map_err(|error| Error::operational(format!("Failed to read client key file: {error}")))?;
    Ok(data)
}

/// 接続設定の最小と最大の範囲に入る TLS のバージョンを返す。
///
/// 範囲が空にならないことは [`ConnectOptions::validate`] で検証済み。
fn protocol_versions(options: &ConnectOptions) -> Vec<&'static rustls::SupportedProtocolVersion> {
    let max = options
        .ssl_max_protocol_version
        .unwrap_or(TlsVersion::Tls13);
    [
        (TlsVersion::Tls12, &rustls::version::TLS12),
        (TlsVersion::Tls13, &rustls::version::TLS13),
    ]
    .into_iter()
    .filter(|(version, _)| (options.ssl_min_protocol_version..=max).contains(version))
    .map(|(_, supported)| supported)
    .collect()
}

/// クライアント秘密鍵を読み込む。
///
/// PEM のラベルが `PRIVATE KEY` の PKCS#8、`RSA PRIVATE KEY` の PKCS#1 (RSA 鍵)、
/// `EC PRIVATE KEY` の SEC1 (EC 鍵) を受け付け、ファイルの中で最初に見つかった鍵を使う。
/// 証明書など鍵以外の PEM セクションは読み飛ばす。PEM の鍵が見つからない場合は、
/// ファイル全体を同じ 3 形式の DER として読む。
/// 暗号化された鍵 (ラベルが `ENCRYPTED PRIVATE KEY` のものなど) には対応しない。
fn client_private_key(data: &[u8]) -> Result<PrivateKeyDer<'static>> {
    // PostgreSQL 19 の src/interfaces/libpq/fe-secure-openssl.c (initialize_SSL) は sslkey を
    // PEM として読み、失敗した場合は DER として読み直す。同じ順で読み、暗号化されていない
    // PKCS#8、PKCS#1、SEC1 の 3 形式を受け付ける。
    // 将来 libpq が鍵の読み込み方法を変えた場合はここを見直す。
    match PrivateKeyDer::from_pem_slice(data) {
        Ok(key) => Ok(key),
        Err(rustls::pki_types::pem::Error::NoItemsFound) => PrivateKeyDer::try_from(data)
            .map(|key| key.clone_key())
            .map_err(|_| {
                Error::operational(
                    "No unencrypted PKCS#8, PKCS#1 RSA or SEC1 EC private key found in client key file",
                )
            }),
        Err(error) => Err(Error::operational(format!(
            "Failed to parse client key file: {error}"
        ))),
    }
}

/// モード別の検証を構成する。名前を照合しない場合も、ハンドシェイク署名は必須とする。
fn configure_verifier(
    mode: SslMode,
    roots: Option<RootCertStore>,
    versions: &[&'static rustls::SupportedProtocolVersion],
) -> Result<ConfigBuilder<ClientConfig, WantsClientCert>> {
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let algorithms = provider.signature_verification_algorithms;
    let builder = ClientConfig::builder_with_provider(provider)
        .with_protocol_versions(versions)
        .map_err(|error| {
            Error::operational(format!(
                "Failed to configure TLS protocol versions: {error}"
            ))
        })?;

    // PostgreSQL 19 文書 §32.19.1 Client Verification of Server Certificates では、 require に CA があれば verify-ca 相当になる。
    // 本実装は暗黙のファイルを探さず、明示された sslrootcert だけをこの互換規則に使う。
    // 将来 libpq の互換規則が変わった場合にはこの分岐を見直す。
    match (mode, roots) {
        (SslMode::VerifyFull, Some(roots)) => Ok(builder.with_root_certificates(roots)),
        (SslMode::VerifyFull, None) => builder.with_platform_verifier().map_err(|error| {
            Error::operational(format!("Failed to configure platform verifier: {error}"))
        }),
        (SslMode::VerifyCa, Some(roots)) | (SslMode::Required, Some(roots))
            if !roots.is_empty() =>
        {
            Ok(builder
                .dangerous()
                .with_custom_certificate_verifier(Arc::new(NoNameVerifier {
                    roots: Some(roots),
                    algorithms,
                })))
        }
        (SslMode::Required, None) => {
            Ok(builder
                .dangerous()
                .with_custom_certificate_verifier(Arc::new(NoNameVerifier {
                    roots: None,
                    algorithms,
                })))
        }
        // verify-ca に CA の指定が必要なことは接続前に検証済みで、ここには到達しない。
        (SslMode::VerifyCa | SslMode::Required, _) => {
            Err(Error::internal("No TLS trust anchors available"))
        }
        (SslMode::Disabled, _) => Err(Error::internal("TLS is disabled")),
    }
}

/// 明示されたモードに限り接続先の名前照合を省略する。信頼アンカーありなら信頼チェーンを検証する。
#[derive(Debug)]
struct NoNameVerifier {
    roots: Option<RootCertStore>,
    algorithms: WebPkiSupportedAlgorithms,
}

impl ServerCertVerifier for NoNameVerifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        now: UnixTime,
    ) -> std::result::Result<ServerCertVerified, rustls::Error> {
        let cert = ParsedCertificate::try_from(end_entity)?;
        if let Some(roots) = &self.roots {
            // RFC 5280 §6 のパス検証は rustls に委ねる。名前照合や失効確認はしない。
            // 将来 rustls の検証契約が変わった場合はこの呼び出しを見直す。
            verify_server_cert_signed_by_trust_anchor(
                &cert,
                roots,
                intermediates,
                now,
                self.algorithms.all,
            )?;
        }
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls12_signature(message, cert, dss, &self.algorithms)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls13_signature(message, cert, dss, &self.algorithms)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.algorithms.supported_schemes()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustls::pki_types::PrivatePkcs8KeyDer;

    /// サーバー証明書の署名ハッシュを tls-server-end-point として返すことを確認する。
    #[test]
    fn test_tls_server_end_point_hash() {
        let key = rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256)
            .expect("検証用サーバーの鍵を生成できません");
        let certificate = rcgen::CertificateParams::new(vec!["db.example.invalid".to_owned()])
            .expect("検証用サーバー名を設定できません")
            .self_signed(&key)
            .expect("検証用サーバー証明書を署名できません");
        let actual = tls_server_end_point_hash(certificate.der())
            .expect("チャネルバインディング用ハッシュを計算できません");
        let expected = digest::digest(&digest::SHA256, certificate.der().as_ref());
        assert_eq!(
            actual,
            expected.as_ref(),
            "tls-server-end-point のハッシュが一致しません"
        );
    }

    #[tokio::test]
    async fn test_certificate_verification_by_ssl_mode() {
        // プロセス内で生成した CA とサーバー証明書で、実際の TLS ハンドシェイクを検査する。
        let mut ca_params = rcgen::CertificateParams::default();
        ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        ca_params
            .key_usages
            .push(rcgen::KeyUsagePurpose::KeyCertSign);
        let ca_key = rcgen::KeyPair::generate().expect("検証用 CA の鍵を生成できません");
        let ca = ca_params
            .self_signed(&ca_key)
            .expect("検証用 CA を作成できません");
        let issuer = rcgen::Issuer::new(ca_params, ca_key);
        let key = rcgen::KeyPair::generate().expect("検証用サーバーの鍵を生成できません");
        let leaf = rcgen::CertificateParams::new(vec!["db.example.invalid".to_owned()])
            .expect("検証用サーバー名を設定できません")
            .signed_by(&key, &issuer)
            .expect("検証用サーバー証明書を署名できません");
        let other_ca = rcgen::generate_simple_self_signed(vec!["other.example.invalid".to_owned()])
            .expect("信頼チェーンの不一致を検査する証明書を生成できません");
        let mut trusted = RootCertStore::empty();
        trusted
            .add(ca.der().clone())
            .expect("検証用 CA を登録できません");
        let mut untrusted = RootCertStore::empty();
        untrusted
            .add(other_ca.cert.der().clone())
            .expect("比較用の証明書を登録できません");

        for version in [&rustls::version::TLS12, &rustls::version::TLS13] {
            let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
            let server = rustls::ServerConfig::builder_with_provider(provider)
                .with_protocol_versions(&[version])
                .expect("検証対象の TLS バージョンを設定できません")
                .with_no_client_auth()
                .with_single_cert(
                    vec![leaf.der().clone()],
                    PrivatePkcs8KeyDer::from(key.serialize_der()).into(),
                )
                .expect("サーバー証明書と鍵を設定できません");
            let server = tokio_rustls::TlsAcceptor::from(Arc::new(server));

            // 名前不一致と信頼チェーン不一致を別々に確認する。require は明示 CA があれば検証する。
            for (mode, roots, host, expected) in [
                (
                    SslMode::VerifyFull,
                    Some(&trusted),
                    "db.example.invalid",
                    true,
                ),
                (
                    SslMode::VerifyFull,
                    Some(&trusted),
                    "wrong.example.invalid",
                    false,
                ),
                (
                    SslMode::VerifyCa,
                    Some(&trusted),
                    "wrong.example.invalid",
                    true,
                ),
                (
                    SslMode::VerifyCa,
                    Some(&untrusted),
                    "db.example.invalid",
                    false,
                ),
                (
                    SslMode::Required,
                    Some(&trusted),
                    "wrong.example.invalid",
                    true,
                ),
                (
                    SslMode::Required,
                    Some(&untrusted),
                    "db.example.invalid",
                    false,
                ),
                (SslMode::Required, None, "wrong.example.invalid", true),
            ] {
                let config = configure_verifier(mode, roots.cloned(), rustls::DEFAULT_VERSIONS)
                    .expect("検証対象のクライアントを設定できません")
                    .with_no_client_auth();
                let client = tokio_rustls::TlsConnector::from(Arc::new(config));
                let name = server_name_from_host(host).expect("検証対象の名前を設定できません");
                let (client_io, server_io) = tokio::io::duplex(16 * 1024);
                let (client_result, server_result) =
                    tokio::join!(client.connect(name, client_io), server.accept(server_io));
                assert_eq!(
                    client_result.is_ok(),
                    expected,
                    "{mode:?} / {version:?} / {host} の検証結果が異なります: {:?}",
                    client_result.err()
                );
                if expected {
                    assert!(
                        server_result.is_ok(),
                        "サーバー側で TLS の確立に失敗しました: {:?}",
                        server_result.err()
                    );
                }
            }
        }
    }

    /// DER の TLV を 1 つ読み、指定したタグであることを確かめて (中身, 残り) を返す。
    ///
    /// 試験で生成した鍵の構造だけを読むため、長さは 2 バイトまでの形式に限る。
    fn der_tlv(input: &[u8], tag: u8) -> (&[u8], &[u8]) {
        assert_eq!(input[0], tag, "DER のタグが想定と異なります");
        let (length, header) = match input[1] {
            n if n < 0x80 => (usize::from(n), 2),
            0x81 => (usize::from(input[2]), 3),
            0x82 => ((usize::from(input[2]) << 8) | usize::from(input[3]), 4),
            other => panic!("想定していない DER の長さ形式です: {other:#04x}"),
        };
        (&input[header..header + length], &input[header + length..])
    }

    /// PKCS#8 の PrivateKeyInfo から privateKey の中身を取り出す。
    ///
    /// RFC 5958 §2 の PrivateKeyInfo は version、privateKeyAlgorithm、privateKey の順に並ぶ。
    /// RSA 鍵では privateKey の中身が RFC 8017 付録 A.1.2 の RSAPrivateKey (PKCS#1) になる。
    fn pkcs8_private_key(der: &[u8]) -> &[u8] {
        let (body, _) = der_tlv(der, 0x30);
        let (_, rest) = der_tlv(body, 0x02);
        let (_, rest) = der_tlv(rest, 0x30);
        let (private_key, _) = der_tlv(rest, 0x04);
        private_key
    }

    /// DER を PEM に変換する。
    fn pem(label: &str, der: &[u8]) -> Vec<u8> {
        use base64ct::Encoding;
        let body = base64ct::Base64::encode_string(der);
        let mut out = format!("-----BEGIN {label}-----\n");
        for line in body.as_bytes().chunks(64) {
            out.push_str(std::str::from_utf8(line).expect("base64 の出力が UTF-8 ではありません"));
            out.push('\n');
        }
        out.push_str(&format!("-----END {label}-----\n"));
        out.into_bytes()
    }

    #[tokio::test]
    async fn test_client_key_formats() {
        use aws_lc_rs::encoding::AsDer;

        // クライアント証明書を必須にしたサーバーと実際にハンドシェイクし、
        // 読み込んだ鍵で CertificateVerify の署名が通ることまで確かめる。
        let mut ca_params = rcgen::CertificateParams::default();
        ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        ca_params
            .key_usages
            .push(rcgen::KeyUsagePurpose::KeyCertSign);
        let ca_key = rcgen::KeyPair::generate().expect("検証用 CA の鍵を生成できません");
        let ca = ca_params
            .self_signed(&ca_key)
            .expect("検証用 CA を作成できません");
        let issuer = rcgen::Issuer::new(ca_params, ca_key);
        let server_key = rcgen::KeyPair::generate().expect("検証用サーバーの鍵を生成できません");
        let server_cert = rcgen::CertificateParams::new(vec!["db.example.invalid".to_owned()])
            .expect("検証用サーバー名を設定できません")
            .signed_by(&server_key, &issuer)
            .expect("検証用サーバー証明書を署名できません");
        let mut roots = RootCertStore::empty();
        roots
            .add(ca.der().clone())
            .expect("検証用 CA を登録できません");

        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let client_verifier = rustls::server::WebPkiClientVerifier::builder_with_provider(
            Arc::new(roots.clone()),
            provider.clone(),
        )
        .build()
        .expect("クライアント証明書の検証を設定できません");
        let server = rustls::ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .expect("TLS バージョンを設定できません")
            .with_client_cert_verifier(client_verifier)
            .with_single_cert(
                vec![server_cert.der().clone()],
                PrivatePkcs8KeyDer::from(server_key.serialize_der()).into(),
            )
            .expect("サーバー証明書と鍵を設定できません");
        let server = tokio_rustls::TlsAcceptor::from(Arc::new(server));

        let ec_key = rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256)
            .expect("EC のクライアント鍵を生成できません");
        let rsa_key = rcgen::KeyPair::generate_for(&rcgen::PKCS_RSA_SHA256)
            .expect("RSA のクライアント鍵を生成できません");
        let client_params =
            rcgen::CertificateParams::new(vec!["client.example.invalid".to_owned()])
                .expect("クライアント名を設定できません");
        let ec_cert = client_params
            .clone()
            .signed_by(&ec_key, &issuer)
            .expect("EC のクライアント証明書を署名できません");
        let rsa_cert = client_params
            .signed_by(&rsa_key, &issuer)
            .expect("RSA のクライアント証明書を署名できません");

        let ec_pkcs8 = ec_key.serialize_der();
        // RFC 5915 §3 の ECPrivateKey のうち、曲線の指定 (parameters) を含む SEC1 の鍵を書き出す。
        let ec_sec1 = aws_lc_rs::signature::EcdsaKeyPair::from_pkcs8(
            &aws_lc_rs::signature::ECDSA_P256_SHA256_ASN1_SIGNING,
            &ec_pkcs8,
        )
        .expect("EC 鍵を読み込めません")
        .private_key()
        .as_der()
        .expect("SEC1 形式の EC 鍵を書き出せません")
        .as_ref()
        .to_vec();
        // RFC 5915 §3 の ECPrivateKey は version、privateKey、parameters [0] の順に並ぶ。
        let (body, _) = der_tlv(&ec_sec1, 0x30);
        let (_, rest) = der_tlv(body, 0x02);
        let (_, rest) = der_tlv(rest, 0x04);
        assert_eq!(rest[0], 0xa0, "SEC1 の鍵に曲線の指定が含まれていません");
        let rsa_pkcs8 = rsa_key.serialize_der();
        let rsa_pkcs1 = pkcs8_private_key(&rsa_pkcs8).to_vec();

        // 証明書の後ろに鍵を置いたファイルでも、証明書を読み飛ばして鍵を見つける。
        let mut cert_then_key = pem("CERTIFICATE", ec_cert.der());
        cert_then_key.extend_from_slice(&pem("EC PRIVATE KEY", &ec_sec1));

        for (label, data, cert, expected) in [
            (
                "PEM の PKCS#8 (EC)",
                pem("PRIVATE KEY", &ec_pkcs8),
                &ec_cert,
                "pkcs8",
            ),
            (
                "PEM の SEC1",
                pem("EC PRIVATE KEY", &ec_sec1),
                &ec_cert,
                "sec1",
            ),
            ("証明書の後ろの SEC1", cert_then_key, &ec_cert, "sec1"),
            (
                "PEM の PKCS#8 (RSA)",
                pem("PRIVATE KEY", &rsa_pkcs8),
                &rsa_cert,
                "pkcs8",
            ),
            (
                "PEM の PKCS#1",
                pem("RSA PRIVATE KEY", &rsa_pkcs1),
                &rsa_cert,
                "pkcs1",
            ),
            ("DER の SEC1", ec_sec1.clone(), &ec_cert, "sec1"),
            ("DER の PKCS#1", rsa_pkcs1.clone(), &rsa_cert, "pkcs1"),
        ] {
            let key = client_private_key(&data)
                .unwrap_or_else(|error| panic!("{label} の鍵を読み込めません: {error}"));
            let kind = match &key {
                PrivateKeyDer::Pkcs1(_) => "pkcs1",
                PrivateKeyDer::Sec1(_) => "sec1",
                PrivateKeyDer::Pkcs8(_) => "pkcs8",
                _ => "other",
            };
            assert_eq!(kind, expected, "{label} の鍵の形式が異なります");

            let config = configure_verifier(
                SslMode::VerifyFull,
                Some(roots.clone()),
                rustls::DEFAULT_VERSIONS,
            )
            .expect("検証対象のクライアントを設定できません")
            .with_client_auth_cert(vec![cert.der().clone()], key)
            .unwrap_or_else(|error| {
                panic!("{label} の鍵をクライアント認証に設定できません: {error}")
            });
            let client = tokio_rustls::TlsConnector::from(Arc::new(config));
            let name = server_name_from_host("db.example.invalid")
                .expect("検証対象の名前を設定できません");
            let (client_io, server_io) = tokio::io::duplex(16 * 1024);
            let (client_result, server_result) =
                tokio::join!(client.connect(name, client_io), server.accept(server_io));
            assert!(
                client_result.is_ok(),
                "{label} の鍵で TLS を確立できません: {:?}",
                client_result.err()
            );
            let server_stream = server_result.unwrap_or_else(|error| {
                panic!("{label} の鍵でサーバーが TLS を確立できません: {error}")
            });
            assert!(
                server_stream.get_ref().1.peer_certificates().is_some(),
                "{label} の鍵でクライアント証明書が届いていません"
            );
        }
    }

    #[test]
    fn test_client_key_without_usable_key() {
        // 暗号化された鍵と鍵を含まないファイルは、読めない理由が分かるエラーにする。
        let expected =
            "No unencrypted PKCS#8, PKCS#1 RSA or SEC1 EC private key found in client key file";
        for (label, data) in [
            (
                "暗号化された鍵",
                pem("ENCRYPTED PRIVATE KEY", &[0x30, 0x00]),
            ),
            ("証明書だけのファイル", pem("CERTIFICATE", &[0x30, 0x00])),
            ("空のファイル", Vec::new()),
        ] {
            let error =
                client_private_key(&data).expect_err("使える鍵がないのに読み込みに成功しました");
            assert_eq!(error.message(), expected, "{label} のエラーが異なります");
        }
    }

    /// 試験で書き出したファイル。破棄するときに削除する。
    struct TemporaryFile(std::path::PathBuf);

    impl TemporaryFile {
        /// 一時ディレクトリに重ならない名前を決める。ファイルは作らない。
        fn reserve(label: &str) -> Self {
            // 試験は同じプロセスの中で並行して動く。時刻は分解能の範囲で重なり、同じ名前の
            // ファイルを別の試験が上書き・削除するため、プロセス内の通し番号で区別する。
            static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
            let serial = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            Self(std::env::temp_dir().join(format!(
                "postgres-rs-{label}-{}-{serial}.pem",
                std::process::id()
            )))
        }

        /// 一時ディレクトリに重ならない名前でファイルを書き出す。
        fn write(label: &str, contents: &[u8]) -> Self {
            let file = Self::reserve(label);
            std::fs::write(&file.0, contents).expect("一時ファイルを書き出せません");
            file
        }
    }

    impl Drop for TemporaryFile {
        fn drop(&mut self) {
            // 削除できなくても試験の結果には影響しないため、エラーは無視する。
            let _ = std::fs::remove_file(&self.0);
        }
    }

    #[tokio::test]
    async fn test_protocol_versions_and_sni() {
        // 接続設定から build_tls_config で作った設定で実際にハンドシェイクし、
        // 交渉した TLS のバージョンとサーバーに届いた SNI を確かめる。
        let mut ca_params = rcgen::CertificateParams::default();
        ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        ca_params
            .key_usages
            .push(rcgen::KeyUsagePurpose::KeyCertSign);
        let ca_key = rcgen::KeyPair::generate().expect("検証用 CA の鍵を生成できません");
        let ca = ca_params
            .self_signed(&ca_key)
            .expect("検証用 CA を作成できません");
        let issuer = rcgen::Issuer::new(ca_params, ca_key);
        let server_key = rcgen::KeyPair::generate().expect("検証用サーバーの鍵を生成できません");
        let server_cert = rcgen::CertificateParams::new(vec!["db.example.invalid".to_owned()])
            .expect("検証用サーバー名を設定できません")
            .signed_by(&server_key, &issuer)
            .expect("検証用サーバー証明書を署名できません");
        let ca_file = TemporaryFile::write("ca", &pem("CERTIFICATE", ca.der()));
        let server_for = |versions: &[&'static rustls::SupportedProtocolVersion]| {
            let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
            let config = rustls::ServerConfig::builder_with_provider(provider)
                .with_protocol_versions(versions)
                .expect("検証対象の TLS バージョンを設定できません")
                .with_no_client_auth()
                .with_single_cert(
                    vec![server_cert.der().clone()],
                    PrivatePkcs8KeyDer::from(server_key.serialize_der()).into(),
                )
                .expect("サーバー証明書と鍵を設定できません");
            tokio_rustls::TlsAcceptor::from(Arc::new(config))
        };
        let both = server_for(rustls::DEFAULT_VERSIONS);
        let tls12_only = server_for(&[&rustls::version::TLS12]);

        for (server, min, max, sni, expected_version, expected_sni) in [
            (
                &both,
                TlsVersion::Tls12,
                None,
                true,
                Some(rustls::ProtocolVersion::TLSv1_3),
                Some("db.example.invalid"),
            ),
            (
                &both,
                TlsVersion::Tls12,
                Some(TlsVersion::Tls12),
                true,
                Some(rustls::ProtocolVersion::TLSv1_2),
                Some("db.example.invalid"),
            ),
            (
                &both,
                TlsVersion::Tls13,
                None,
                false,
                Some(rustls::ProtocolVersion::TLSv1_3),
                None,
            ),
            // TLS 1.2 だけのサーバーに TLS 1.3 以上を求めると確立しない。
            (&tls12_only, TlsVersion::Tls13, None, true, None, None),
        ] {
            let options = ConnectOptions {
                host: "db.example.invalid".to_owned(),
                ssl_mode: SslMode::VerifyFull,
                ssl_ca: Some(ca_file.0.to_string_lossy().into_owned()),
                ssl_min_protocol_version: min,
                ssl_max_protocol_version: max,
                ssl_sni: sni,
                ..ConnectOptions::default()
            };
            let config = build_tls_config(&options)
                .await
                .expect("TLS の設定を作れません");
            let client = tokio_rustls::TlsConnector::from(Arc::new(config));
            let name =
                server_name_from_host(&options.host).expect("検証対象の名前を設定できません");
            let (client_io, server_io) = tokio::io::duplex(16 * 1024);
            let (client_result, server_result) =
                tokio::join!(client.connect(name, client_io), server.accept(server_io));
            let label = format!("{min:?}..{max:?} / sni={sni}");
            let Some(expected_version) = expected_version else {
                assert!(
                    client_result.is_err(),
                    "{label} で範囲外の TLS バージョンのまま確立しました"
                );
                continue;
            };
            let client_stream = client_result
                .unwrap_or_else(|error| panic!("{label} で TLS を確立できません: {error}"));
            let server_stream = server_result.unwrap_or_else(|error| {
                panic!("{label} でサーバーが TLS を確立できません: {error}")
            });
            assert_eq!(
                client_stream.get_ref().1.protocol_version(),
                Some(expected_version),
                "{label} で交渉した TLS バージョンが異なります"
            );
            assert_eq!(
                server_stream.get_ref().1.server_name(),
                expected_sni,
                "{label} でサーバーに届いた SNI が異なります"
            );
        }
    }

    /// ALPN で "postgresql" を申し出て、別のプロトコルだけを話すサーバーとは確立しないことを確認する。
    #[tokio::test]
    async fn test_alpn_protocol_is_offered() {
        let mut ca_params = rcgen::CertificateParams::default();
        ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        ca_params
            .key_usages
            .push(rcgen::KeyUsagePurpose::KeyCertSign);
        let ca_key = rcgen::KeyPair::generate().expect("検証用 CA の鍵を生成できません");
        let ca = ca_params
            .self_signed(&ca_key)
            .expect("検証用 CA を作成できません");
        let issuer = rcgen::Issuer::new(ca_params, ca_key);
        let server_key = rcgen::KeyPair::generate().expect("検証用サーバーの鍵を生成できません");
        let server_cert = rcgen::CertificateParams::new(vec!["db.example.invalid".to_owned()])
            .expect("検証用サーバー名を設定できません")
            .signed_by(&server_key, &issuer)
            .expect("検証用サーバー証明書を署名できません");
        let ca_file = TemporaryFile::write("ca", &pem("CERTIFICATE", ca.der()));
        let server_for = |protocols: &[&[u8]]| {
            let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
            let mut config = rustls::ServerConfig::builder_with_provider(provider)
                .with_protocol_versions(rustls::DEFAULT_VERSIONS)
                .expect("検証対象の TLS バージョンを設定できません")
                .with_no_client_auth()
                .with_single_cert(
                    vec![server_cert.der().clone()],
                    PrivatePkcs8KeyDer::from(server_key.serialize_der()).into(),
                )
                .expect("サーバー証明書と鍵を設定できません");
            config.alpn_protocols = protocols.iter().map(|name| name.to_vec()).collect();
            tokio_rustls::TlsAcceptor::from(Arc::new(config))
        };
        let options = ConnectOptions {
            host: "db.example.invalid".to_owned(),
            ssl_mode: SslMode::VerifyFull,
            ssl_ca: Some(ca_file.0.to_string_lossy().into_owned()),
            ..ConnectOptions::default()
        };
        let config = Arc::new(
            build_tls_config(&options)
                .await
                .expect("TLS の設定を作れません"),
        );

        for (label, protocols, expected) in [
            // PostgreSQL 17 以降のサーバーは "postgresql" を選ぶ。
            (
                "postgresql を話すサーバー",
                vec![b"postgresql".as_slice()],
                Some(Some(b"postgresql".as_slice())),
            ),
            // ALPN を知らない古いサーバーは拡張を無視する。SSLRequest の後なので確立してよい。
            ("ALPN を知らないサーバー", Vec::new(), Some(None)),
            // 別のプロトコルだけを話すサーバーとは、プロトコルの取り違えを避けるため確立しない。
            ("HTTP/2 だけを話すサーバー", vec![b"h2".as_slice()], None),
        ] {
            let server = server_for(&protocols);
            let client = tokio_rustls::TlsConnector::from(Arc::clone(&config));
            let name =
                server_name_from_host(&options.host).expect("検証対象の名前を設定できません");
            let (client_io, server_io) = tokio::io::duplex(16 * 1024);
            let (client_result, server_result) =
                tokio::join!(client.connect(name, client_io), server.accept(server_io));
            let Some(expected_protocol) = expected else {
                assert!(
                    server_result.is_err(),
                    "{label} が、申し出と一致しないままハンドシェイクを受け入れました"
                );
                continue;
            };
            let client_stream = client_result
                .unwrap_or_else(|error| panic!("{label} と TLS を確立できません: {error}"));
            assert!(
                server_result.is_ok(),
                "{label} が TLS の確立に失敗しました: {:?}",
                server_result.err()
            );
            assert_eq!(
                client_stream.get_ref().1.alpn_protocol(),
                expected_protocol,
                "{label} と交渉した ALPN が異なります"
            );
        }
    }

    /// 秘密鍵のファイルを、libpq と同じ種別と権限の規則で検査することを確認する。
    #[tokio::test]
    async fn test_client_key_permissions_are_checked() {
        use std::os::unix::fs::PermissionsExt;

        let key = TemporaryFile::write("tls-key", b"key");
        let path_text = key
            .0
            .to_str()
            .expect("一時ファイルのパスが UTF-8 ではありません");
        // group と other が読める鍵は拒否する。
        std::fs::set_permissions(&key.0, std::fs::Permissions::from_mode(0o644))
            .expect("一時ファイルの権限を設定できません");
        assert!(
            read_private_key_file(path_text).await.is_err(),
            "group と other が読める鍵を受理しました"
        );
        // 所有者が root でない鍵は、group が読めるだけでも拒否する。
        std::fs::set_permissions(&key.0, std::fs::Permissions::from_mode(0o640))
            .expect("一時ファイルの権限を設定できません");
        assert!(
            read_private_key_file(path_text).await.is_err(),
            "所有者が root でないのに group が読める鍵を受理しました"
        );
        // 所有者だけが読める鍵は受理し、内容を返す。
        std::fs::set_permissions(&key.0, std::fs::Permissions::from_mode(0o600))
            .expect("一時ファイルの権限を設定できません");
        assert_eq!(
            read_private_key_file(path_text)
                .await
                .expect("所有者だけが読める鍵を拒否しました"),
            b"key",
            "読み込んだ鍵の内容が一致しません"
        );

        // シンボリックリンクはたどり、リンク先のファイルを検査する。
        // Secret をシンボリックリンクで配置する環境 (Kubernetes など) で使えるようにするため。
        let link = TemporaryFile::reserve("tls-key-link");
        std::os::unix::fs::symlink(&key.0, &link.0).expect("シンボリックリンクを作成できません");
        let link_text = link
            .0
            .to_str()
            .expect("一時ファイルのパスが UTF-8 ではありません");
        assert_eq!(
            read_private_key_file(link_text)
                .await
                .expect("シンボリックリンク先の鍵を拒否しました"),
            b"key",
            "シンボリックリンク経由で読み込んだ鍵の内容が一致しません"
        );

        // ディレクトリなど、通常ファイル以外は拒否する。
        let directory = std::env::temp_dir();
        let directory_text = directory
            .to_str()
            .expect("一時ディレクトリのパスが UTF-8 ではありません");
        assert!(
            read_private_key_file(directory_text).await.is_err(),
            "通常ファイルでないものを鍵として受理しました"
        );

        // FIFO は開く前に拒否する。読み取りで開くと、書き手が現れるまで止まるため。
        let fifo = TemporaryFile::reserve("tls-key-fifo");
        let status = std::process::Command::new("mkfifo")
            .arg(&fifo.0)
            .status()
            .expect("mkfifo を実行できません");
        assert!(status.success(), "FIFO を作成できません");
        let fifo_text = fifo
            .0
            .to_str()
            .expect("一時ファイルのパスが UTF-8 ではありません");
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            read_private_key_file(fifo_text),
        )
        .await;
        assert!(
            matches!(result, Ok(Err(_))),
            "FIFO の鍵を開く前に拒否しませんでした"
        );
    }
}
