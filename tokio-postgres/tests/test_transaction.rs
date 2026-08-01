// Copyright 2026, Shiguredo Inc.
// SPDX-License-Identifier: Apache-2.0

//! transaction モジュールの統合テスト。
//!
//! コンテナ上の PostgreSQL に対して、終了を確認できなかったトランザクションの
//! 後始末を検証する。

// このテストバイナリでは一部のヘルパーだけを使うため、
// 残りのヘルパーが未使用になることを想定する。
#[expect(dead_code)]
#[path = "helpers/helpers.rs"]
mod helpers;

use shiguredo_tokio_postgres::constants::transaction_status;
use shiguredo_tokio_postgres::converters::Value;

/// commit も rollback も呼ばずに破棄したトランザクションが、次の文の前に
/// ロールバックされることを確認する。
///
/// 破棄したトランザクションを開いたまま次の文を実行すると、その文は捨てた
/// トランザクションの中で実行され、後のロールバックで黙って失われる。
#[tokio::test]
async fn test_dropped_transaction_is_rolled_back_before_next_statement() {
    helpers::init_tracing();
    let (options, _node) = helpers::build_postgres_options().await;
    let mut conn = helpers::connect(&options).await;
    let mut observer = helpers::connect(&options).await;

    conn.query("CREATE TABLE tx_drop_items (id int4 PRIMARY KEY)", false)
        .await
        .expect("テーブルの作成に失敗しました");

    {
        let mut tx = conn
            .begin()
            .await
            .expect("トランザクションの開始に失敗しました");
        tx.execute("INSERT INTO tx_drop_items VALUES ($1)", &[Value::Int4(1)])
            .await
            .expect("トランザクション内の INSERT に失敗しました");
        // commit も rollback も呼ばずに破棄する。
    }
    // Drop では通信できないため、破棄した直後はサーバー側のトランザクションが
    // 開いたままである。
    assert_eq!(
        conn.transaction_status(),
        transaction_status::IN_TRANSACTION,
        "破棄した直後のトランザクション状態が一致しません"
    );

    // 次の文は、破棄したトランザクションをロールバックした後に実行される。
    conn.execute(
        "INSERT INTO tx_drop_items VALUES ($1)",
        &[Value::Int4(2)],
        false,
    )
    .await
    .expect("破棄の後の INSERT に失敗しました");
    assert_eq!(
        conn.transaction_status(),
        transaction_status::IDLE,
        "破棄の後の文がトランザクションの中で実行されました"
    );

    // 別の接続からは、破棄したトランザクションの行は見えず、後の文の行だけが見える。
    let rows = observer
        .query_all("SELECT id FROM tx_drop_items ORDER BY id", &[])
        .await
        .expect("行の取得に失敗しました");
    let ids: Vec<i32> = rows
        .iter()
        .map(|row| row.get::<i32>(0).expect("id を取得できません"))
        .collect();
    assert_eq!(
        ids,
        vec![2],
        "破棄したトランザクションの行が残ったか、後の文の行が失われました"
    );
}

/// コミットに失敗してサーバーがロールバックした後、手動で開始したトランザクションが
/// `begin()` に巻き込まれないことを確認する。
///
/// コミットの失敗でトランザクションは既に閉じている。その記録を持ち越すと、
/// 後から手動で開始したトランザクションが `begin()` で黙ってロールバックされる。
#[tokio::test]
async fn test_begin_rejects_manual_transaction_after_failed_commit() {
    helpers::init_tracing();
    let (options, _node) = helpers::build_postgres_options().await;
    let mut conn = helpers::connect(&options).await;
    let mut observer = helpers::connect(&options).await;

    conn.query("CREATE TABLE tx_commit_items (id int4 PRIMARY KEY)", false)
        .await
        .expect("テーブルの作成に失敗しました");

    // 文のエラーで失敗状態になったトランザクションをコミットすると、サーバーは
    // 代わりにロールバックする。
    let mut tx = conn
        .begin()
        .await
        .expect("トランザクションの開始に失敗しました");
    tx.query("SELECT 1/0", false)
        .await
        .expect_err("0 での除算が成功しました");
    tx.commit()
        .await
        .expect_err("失敗したトランザクションのコミットが成功しました");
    assert_eq!(
        conn.transaction_status(),
        transaction_status::IDLE,
        "コミットの失敗後のトランザクション状態が一致しません"
    );

    // 手動でトランザクションを開始して行を入れる。
    conn.query("BEGIN", false)
        .await
        .expect("手動の BEGIN に失敗しました");
    conn.execute(
        "INSERT INTO tx_commit_items VALUES ($1)",
        &[Value::Int4(1)],
        false,
    )
    .await
    .expect("手動トランザクション内の INSERT に失敗しました");

    // トランザクションの中なので、begin() はエラーになり、何も取り消さない。
    let result = conn.begin().await.map(|_| ());
    result.expect_err("トランザクションの中で begin() が成功しました");
    assert_eq!(
        conn.transaction_status(),
        transaction_status::IN_TRANSACTION,
        "begin() の失敗で手動のトランザクションが終了しました"
    );

    conn.query("COMMIT", false)
        .await
        .expect("手動の COMMIT に失敗しました");
    let row = observer
        .query_one("SELECT COUNT(*) FROM tx_commit_items", &[])
        .await
        .expect("件数の取得に失敗しました");
    assert_eq!(
        row.get::<i64>(0).expect("件数を取得できません"),
        1,
        "手動のトランザクションの行が失われました"
    );
}
