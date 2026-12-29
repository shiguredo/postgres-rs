// Copyright 2026, Shiguredo Inc.
// SPDX-License-Identifier: Apache-2.0

//! target_session_attrs の統合テスト。
//!
//! 実際の PostgreSQL に接続し、セッション属性の検証と、複数アドレスへ
//! フォールバックする場合の明示指定を確認する。

// このテストバイナリでは一部のヘルパーだけを使うため、
// 残りのヘルパーが未使用になることを想定する。
#[expect(dead_code)]
#[path = "helpers/helpers.rs"]
mod helpers;

use shiguredo_tokio_postgres::connection::{
    ConnectOptions, Connection, SslMode, TargetSessionAttrs,
};
use shiguredo_tokio_postgres::converters::Value;
use shiguredo_tokio_postgres::error::Error;

/// 名前解決で複数のアドレスにならないよう、127.0.0.1 を直接指定した設定を返す。
///
/// コンテナのホストが localhost の場合、sslmode=disable では IPv4 と IPv6 の
/// 2 つの候補になる。単一アドレスの検証だけを確認するテストでは、IPv4 の
/// ループバックアドレスを明示して候補を 1 つにする。
fn single_address_options(options: &ConnectOptions) -> ConnectOptions {
    let host = match options.host.as_str() {
        "localhost" => "127.0.0.1".to_string(),
        host => host.to_string(),
    };
    ConnectOptions {
        host,
        ..options.clone()
    }
}

/// プライマリに対する属性検証と prefer-standby の 2 回流を確認する。
#[tokio::test]
async fn test_target_session_attrs_on_primary() {
    helpers::init_tracing();
    let (options, _node) = helpers::build_postgres_options().await;
    let single = single_address_options(&options);

    // 属性を指定しなければ、単一アドレスでは従来どおり接続できる。
    let mut conn = Connection::connect(ConnectOptions {
        target_session_attrs: None,
        ..single.clone()
    })
    .await
    .expect("属性未指定で単一アドレスに接続できません");
    conn.close().await.expect("接続のクローズに失敗しました");

    for attrs in [
        TargetSessionAttrs::Any,
        TargetSessionAttrs::ReadWrite,
        TargetSessionAttrs::Primary,
        TargetSessionAttrs::PreferStandby,
    ] {
        let mut conn = Connection::connect(ConnectOptions {
            target_session_attrs: Some(attrs),
            ..single.clone()
        })
        .await
        .unwrap_or_else(|error| {
            panic!("target_session_attrs={attrs:?} でプライマリに接続できません: {error}")
        });
        conn.close().await.expect("接続のクローズに失敗しました");
    }

    for attrs in [TargetSessionAttrs::ReadOnly, TargetSessionAttrs::Standby] {
        let Err(error) = Connection::connect(ConnectOptions {
            target_session_attrs: Some(attrs),
            ..single.clone()
        })
        .await
        else {
            panic!("target_session_attrs={attrs:?} でプライマリへの接続が成功しました");
        };
        let expected = match attrs {
            TargetSessionAttrs::ReadOnly => "target_session_attrs=read-only",
            TargetSessionAttrs::Standby => "target_session_attrs=standby",
            _ => panic!("検証対象外の属性です"),
        };
        assert!(
            error.message().contains(expected),
            "属性不一致のエラーに要求した属性が含まれていません: {error}"
        );
    }
}

/// 読み取り専用のロールでは read-only が成功し、read-write が失敗することを確認する。
#[tokio::test]
async fn test_target_session_attrs_read_only_role() {
    helpers::init_tracing();
    let (options, _node) = helpers::build_postgres_options().await;
    let single = single_address_options(&options);
    let mut admin = helpers::connect(&single).await;
    let role = format!("target_session_attrs_reader_{}", std::process::id());

    admin
        .query(&format!("DROP ROLE IF EXISTS {role}"), false)
        .await
        .expect("既存のテスト用ロールを削除できませんでした");
    admin
        .query(
            &format!("CREATE ROLE {role} LOGIN PASSWORD 'password'"),
            false,
        )
        .await
        .expect("テスト用ロールを作成できませんでした");
    admin
        .query(
            &format!("ALTER ROLE {role} SET default_transaction_read_only = on"),
            false,
        )
        .await
        .expect("テスト用ロールを読み取り専用に設定できませんでした");

    let role_options = ConnectOptions {
        user: role.clone(),
        password: b"password".to_vec(),
        ..single
    };
    let mut conn = Connection::connect(ConnectOptions {
        target_session_attrs: Some(TargetSessionAttrs::ReadOnly),
        ..role_options.clone()
    })
    .await
    .expect("読み取り専用のロールで read-only の検証に失敗しました");
    // ロールの設定が実際に読み取り専用セッションを作っていることを確認する。
    conn.query("SHOW transaction_read_only", false)
        .await
        .expect("transaction_read_only を取得できませんでした");
    assert_eq!(
        conn.result()
            .expect("transaction_read_only の結果がありません")
            .rows[0][0],
        Value::Text("on".to_string()),
        "テスト用ロールのセッションが読み取り専用ではありません"
    );
    conn.close().await.expect("接続のクローズに失敗しました");

    let Err(error) = Connection::connect(ConnectOptions {
        target_session_attrs: Some(TargetSessionAttrs::ReadWrite),
        ..role_options
    })
    .await
    else {
        panic!("読み取り専用のロールで read-write の接続が成功しました");
    };
    assert!(
        error.message().contains("target_session_attrs=read-write"),
        "属性不一致のエラーに要求した属性が含まれていません: {error}"
    );

    admin
        .query(&format!("DROP ROLE {role}"), false)
        .await
        .expect("テスト用ロールを削除できませんでした");
}

/// 名前解決で複数のアドレスになる場合は、target_session_attrs を明示しないと
/// 接続を拒否し、any を明示すればフォールバックできることを確認する。
#[tokio::test]
async fn test_target_session_attrs_required_for_multiple_addresses() {
    helpers::init_tracing();
    let (options, _node) = helpers::build_postgres_options().await;
    let mut multiple = ConnectOptions {
        host: "localhost".to_string(),
        ssl_mode: SslMode::Disabled,
        target_session_attrs: None,
        ..options.clone()
    };

    // sslmode=disable の localhost は、IPv4 と IPv6 の 2 つの候補になる。
    let Err(error) = Connection::connect(multiple.clone()).await else {
        panic!("複数アドレスで target_session_attrs 未指定の接続が成功しました");
    };
    assert!(
        matches!(error, Error::InterfaceError { .. }),
        "属性未指定のエラーが InterfaceError ではありません: {error:?}"
    );
    assert!(
        error.message().contains("target_session_attrs"),
        "属性未指定の案内にキー名が含まれていません: {error}"
    );

    if options.host.starts_with('/') {
        // Unix ドメインソケットの外部サーバーでは、TCP の localhost を使う接続を
        // 確認できない。未指定の拒否だけを確認して終える。
        return;
    }

    // any を明示した場合は、属性を検証せずに接続できる最初の候補を使う。
    multiple.target_session_attrs = Some(TargetSessionAttrs::Any);
    let mut conn = Connection::connect(multiple)
        .await
        .expect("any を明示した複数アドレスの接続に失敗しました");
    conn.close().await.expect("接続のクローズに失敗しました");
}
