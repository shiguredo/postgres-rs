// Copyright 2026, Shiguredo Inc.
// SPDX-License-Identifier: Apache-2.0

//! 要求を送る前の検査と、読み込みを終えていない応答の回収を検証する。
//!
//! Sans I/O の接続は、送信キューに入れたメッセージを入出力層がそのまま送る。
//! このため、送ってはならない状態の要求は送信キューに入れる前に拒否し、
//! 前の要求の応答が残っている場合は、次の要求の応答と混ざらないように回収する。

use super::*;
use shiguredo_postgres::connection::result::QueryResult;

/// NoData メッセージを組み立てる。
fn no_data() -> Vec<u8> {
    build_message(backend::NO_DATA, &[])
}

/// 列のないテキスト形式の CopyOutResponse を組み立てる。
fn copy_out_response() -> Vec<u8> {
    build_message(backend::COPY_OUT_RESPONSE, &[0, 0, 0])
}

/// 1 行 1 列の SELECT の応答を組み立てる。
fn select_one_response(value: &[u8]) -> Vec<u8> {
    [
        row_description(&[("?column?", oid::INT4)]),
        data_row(&[Some(value)]),
        command_complete("SELECT 1"),
        ready_for_query(transaction_status::IDLE),
    ]
    .concat()
}

/// 読み込みが完了した結果から、先頭行の先頭列を取り出す。
fn first_value(result: &QueryResult) -> &Value {
    &result.rows[0][0]
}

/// すべての要求が同じエラーで拒否され、送信キューに何も入らないことを確認する。
fn assert_requests_rejected(conn: &mut Connection, expected: &str, context: &str) {
    let statements = [("SELECT 1".to_string(), vec![])];
    let results = [
        ("send_query", conn.send_query("SELECT 1")),
        (
            "send_execute",
            conn.send_execute("SELECT $1", &[Value::Int4(1)]),
        ),
        (
            "send_execute_typed",
            conn.send_execute_typed("SELECT $1", &[oid::INT4], &[Value::Int4(1)]),
        ),
        ("send_prepare", conn.send_prepare("SELECT 1")),
        (
            "send_prepare_typed",
            conn.send_prepare_typed("SELECT $1", &[oid::INT4]),
        ),
        ("send_deallocate", conn.send_deallocate("stmt_1")),
        ("send_batch", conn.send_batch(&statements)),
        ("send_copy_in", conn.send_copy_in("COPY t FROM STDIN")),
        ("send_copy_out", conn.send_copy_out("COPY t TO STDOUT")),
    ];
    for (name, result) in results {
        let message = match &result {
            Err(Error::InterfaceError { message }) => Some(message.as_str()),
            _ => None,
        };
        assert_eq!(
            message,
            Some(expected),
            "{context}: {name} が想定したエラーで拒否されませんでした: {result:?}"
        );
    }
    assert!(
        conn.pop_send_queue().is_none(),
        "{context}: 拒否した要求が送信キューに残っています"
    );
}

/// 起動が完了していない接続は、要求を送信キューに入れない。
#[test]
fn test_requests_are_rejected_before_startup_completes() {
    let expected = "Connection startup has not completed";

    // 認証を始める前。この時点で受理すると、StartupMessage より先に SQL が送られる。
    let mut conn = Connection::connect(options()).expect("接続を作成できません");
    assert_requests_rejected(&mut conn, expected, "認証の開始前");

    // SSLRequest を送り、TLS の確立を待っている間。この時点で受理すると、
    // 暗号化を要求した接続で SQL が平文のまま送られる。
    let mut conn = Connection::connect(ConnectOptions {
        ssl_mode: SslMode::VerifyFull,
        ..options()
    })
    .expect("接続を作成できません");
    assert_eq!(
        conn.request_authentication_start()
            .expect("認証を開始できませんでした"),
        AuthState::Send
    );
    conn.pop_send_queue().expect("SSLRequest がありません");
    assert_requests_rejected(&mut conn, expected, "TLS の確立前");

    // StartupMessage を送り、認証要求を待っている間。
    let mut conn = start_plain_authentication();
    assert_requests_rejected(&mut conn, expected, "認証要求の待機中");

    // AuthenticationOk を受け取っても、ReadyForQuery までは起動が完了していない。
    conn.feed_bytes(&authentication_ok())
        .expect("認証応答を供給できませんでした");
    assert_eq!(
        conn.request_authentication_continue()
            .expect("認証応答を処理できませんでした"),
        AuthState::NeedRead
    );
    assert_requests_rejected(&mut conn, expected, "ReadyForQuery の待機中");

    // 起動が完了すれば送信できる。
    conn.feed_bytes(&ready_for_query(transaction_status::IDLE))
        .expect("同期応答を供給できませんでした");
    assert_eq!(
        conn.request_authentication_continue()
            .expect("同期応答を処理できませんでした"),
        AuthState::Success
    );
    conn.send_query("SELECT 1")
        .expect("起動の完了後にクエリを送信できません");
    assert_eq!(pop_client_message(&mut conn).0, frontend::QUERY);
}

/// 準備済みの文の実行は、起動が完了していない接続でも文の所有者より先に拒否する。
#[test]
fn test_prepared_execution_is_rejected_before_startup_completes() {
    // 文を準備した接続。
    let mut owner = connect_authenticated();
    owner
        .send_prepare("SELECT 1")
        .expect("準備の要求を送信できません");
    while owner.pop_send_queue().is_some() {}
    owner
        .feed_bytes(
            &[
                parse_complete(),
                parameter_description(&[]),
                no_data(),
                ready_for_query(transaction_status::IDLE),
            ]
            .concat(),
        )
        .expect("準備の応答を供給できません");
    let statement = owner
        .read_prepare_result()
        .expect("準備の結果を読み込めません");

    let mut conn = Connection::connect(options()).expect("接続を作成できません");
    let result = conn.send_execute_prepared(&statement, &[]);
    assert!(
        matches!(
            &result,
            Err(Error::InterfaceError { message })
                if message == "Connection startup has not completed"
        ),
        "起動前の実行が想定したエラーで拒否されませんでした: {result:?}"
    );
    assert!(conn.pop_send_queue().is_none());
}

/// 不正な入力が混じったバッチは先頭の文も送信しない。
#[test]
fn test_invalid_batch_does_not_enqueue_messages() {
    let mut conn = connect_authenticated();
    let commands = [
        ("SELECT 1".into(), vec![]),
        ("SELECT $1::text".into(), vec![Value::Text("a\0b".into())]),
    ];
    conn.send_batch(&commands)
        .expect_err("NUL を含むテキストパラメーターを受理しました");
    assert!(
        conn.pop_send_queue().is_none(),
        "先行する文の一部が残っています"
    );
    assert!(!conn.is_busy(), "送信していないバッチの応答を待っています");
}

/// 型 OID の数が引数の数と一致しない実行を拒否することを検証する。
#[test]
fn test_execute_typed_rejects_mismatched_types() {
    let mut conn = connect_authenticated();
    let error = conn
        .send_execute_typed("SELECT $1", &[oid::INT4], &[])
        .expect_err("型 OID の数が引数と一致しない実行が成功しました");
    assert_eq!(
        error.message(),
        "Parameter type count mismatch: expected 0, got 1",
        "エラーメッセージが一致しません"
    );
    assert!(
        conn.pop_send_queue().is_none(),
        "拒否した実行のメッセージが送信キューに残っています"
    );
}

/// 行を読み終えていないアンバッファードの結果は取り出せない。
#[test]
fn test_take_result_keeps_unbuffered_result_until_synchronized() {
    let mut conn = connect_authenticated();
    // 行がまだ届いていないアンバッファードクエリ。RowDescription までで戻る。
    conn.feed_bytes(&row_description(&[("?column?", oid::INT4)]))
        .expect("行記述を供給できません");
    run_query(&mut conn, "SELECT 1", true).expect("アンバッファードクエリを開始できません");
    assert_eq!(pop_client_message(&mut conn).0, frontend::QUERY);

    // ここで結果を取り出せると、接続は応答が残っていることを忘れる。次の要求が
    // 残りの CommandComplete と ReadyForQuery を自分の応答として読み、以後の応答が
    // 1 つずつずれる。
    assert!(
        conn.take_result().is_none(),
        "読み取り中の結果を取り出せました"
    );
    assert!(conn.is_busy(), "読み取り中の結果を見失いました");
    assert!(conn.result().is_some(), "読み取り中の結果が消えました");

    // 残りの応答と次のクエリの応答が届く。次のクエリは自分の応答を読む。
    conn.feed_bytes(
        &[
            command_complete("SELECT 0"),
            ready_for_query(transaction_status::IDLE),
            select_one_response(b"7"),
        ]
        .concat(),
    )
    .expect("残りの応答を供給できません");
    assert_eq!(
        run_query(&mut conn, "SELECT 7", false).expect("次のクエリを実行できません"),
        1,
        "前のクエリの応答を次のクエリの結果として読みました"
    );
    let result = conn
        .take_result()
        .expect("読み込みが完了した結果を取り出せません");
    assert_eq!(first_value(&result), &Value::Int4(7));
    assert!(conn.result().is_none(), "取り出した結果が残っています");
}

/// サーバーエラーで中断した結果は、ReadyForQuery を読むまで取り出せない。
#[test]
fn test_take_result_keeps_failed_result_until_synchronized() {
    let mut conn = connect_authenticated();
    conn.feed_bytes(&error_response("42P01", "relation \"foo\" does not exist"))
        .expect("エラー応答を供給できません");
    assert!(matches!(
        run_query(&mut conn, "SELECT * FROM foo", false),
        Err(error) if error.code() == Some("42P01")
    ));
    assert_eq!(pop_client_message(&mut conn).0, frontend::QUERY);

    // エラーの後には ReadyForQuery が届く。結果を取り出せると、その ReadyForQuery を
    // 次の要求が自分の完了として読んでしまう。
    assert!(
        conn.take_result().is_none(),
        "同期していない結果を取り出せました"
    );

    conn.feed_bytes(
        &[
            ready_for_query(transaction_status::IDLE),
            select_one_response(b"2"),
        ]
        .concat(),
    )
    .expect("残りの応答を供給できません");
    assert_eq!(
        run_query(&mut conn, "SELECT 2", false).expect("次のクエリを実行できません"),
        1,
        "前のクエリの ReadyForQuery を次のクエリの完了として読みました"
    );
    let result = conn
        .take_result()
        .expect("読み込みが完了した結果を取り出せません");
    assert_eq!(first_value(&result), &Value::Int4(2));
}

/// 準備の応答を待っている間は、次の要求が準備の応答を消費しない。
#[test]
fn test_pending_prepare_response_is_not_consumed_by_next_request() {
    let mut conn = connect_authenticated();
    conn.send_prepare_typed("SELECT $1", &[oid::INT4])
        .expect("準備の要求を送信できません");
    while conn.pop_send_queue().is_some() {}

    // 応答の途中までしか届いていない。
    conn.feed_bytes(&parse_complete())
        .expect("準備の応答を供給できません");
    assert!(matches!(
        conn.read_prepare_result(),
        Err(Error::NeedMoreData)
    ));

    // 残りの応答が届いた後で、読み込む前に別の要求を送ろうとする。
    // 読み残しの回収が準備の応答を捨てると、read_prepare_result は二度と完了しない。
    conn.feed_bytes(
        &[
            parameter_description(&[oid::INT4]),
            row_description(&[("?column?", oid::INT4)]),
            ready_for_query(transaction_status::IDLE),
        ]
        .concat(),
    )
    .expect("準備の応答を供給できません");
    assert_requests_rejected(
        &mut conn,
        "Prepared statement preparation is pending",
        "準備の応答の待機中",
    );
    assert!(conn.is_busy());

    // 準備の応答はそのまま残っている。
    let statement = conn
        .read_prepare_result()
        .expect("準備の結果を読み込めません");
    assert_eq!(statement.parameter_oids(), &[oid::INT4]);
    assert_eq!(statement.fields().len(), 1);
    assert!(!conn.is_busy());
    conn.send_query("SELECT 1")
        .expect("準備の完了後にクエリを送信できません");
}

/// 読み込みを中断した結果の残りは、行を復号せずに読み飛ばす。
#[test]
fn test_abandoned_rows_are_skipped_without_decoding() {
    let mut conn = connect_authenticated();
    // 行記述だけが届いた状態で読み込みが中断する。
    conn.feed_bytes(&row_description(&[("name", oid::TEXT)]))
        .expect("行記述を供給できません");
    assert!(matches!(
        run_query(&mut conn, "SELECT name FROM t", false),
        Err(Error::NeedMoreData)
    ));
    assert_eq!(pop_client_message(&mut conn).0, frontend::QUERY);

    // 利用者が読まない行に、UTF-8 として不正な値と、列数の合わない行が混じっている。
    // 捨てる行を復号すると、その失敗で回収が止まり、次の要求を送れなくなる。
    conn.feed_bytes(
        &[
            data_row(&[Some(&[0xff, 0xfe])]),
            data_row(&[Some(b"a"), Some(b"b")]),
            command_complete("SELECT 2"),
            ready_for_query(transaction_status::IDLE),
            select_one_response(b"3"),
        ]
        .concat(),
    )
    .expect("残りの応答を供給できません");
    assert_eq!(
        run_query(&mut conn, "SELECT 3", false).expect("次のクエリを実行できません"),
        1
    );
    let result = conn
        .take_result()
        .expect("読み込みが完了した結果を取り出せません");
    assert_eq!(first_value(&result), &Value::Int4(3));
}

/// 最初のメッセージより前で読み込みを中断した拡張クエリの応答を読み飛ばす。
#[test]
fn test_abandoned_extended_query_is_skipped_from_the_first_message() {
    for unbuffered in [false, true] {
        let mut conn = connect_authenticated();
        // 応答が何も届いていない状態で読み込みが中断する。
        conn.send_execute("UPDATE t SET x = $1", &[Value::Int4(1)])
            .expect("要求を送信できません");
        while conn.pop_send_queue().is_some() {}
        assert!(matches!(
            conn.read_query_result(unbuffered),
            Err(Error::NeedMoreData)
        ));

        // ParseComplete、BindComplete、NoData は、行を返さない文の応答の先頭に届く。
        // 回収がこれらを受け付けないと、1 回の呼び出しで 1 つずつ消費しながら
        // 失敗を繰り返す。
        conn.feed_bytes(
            &[
                parse_complete(),
                bind_complete(),
                no_data(),
                command_complete("UPDATE 1"),
                ready_for_query(transaction_status::IDLE),
                select_one_response(b"4"),
            ]
            .concat(),
        )
        .expect("残りの応答を供給できません");
        assert_eq!(
            run_query(&mut conn, "SELECT 4", false).expect("次のクエリを実行できません"),
            1,
            "unbuffered = {unbuffered}"
        );
        let result = conn
            .take_result()
            .expect("読み込みが完了した結果を取り出せません");
        assert_eq!(first_value(&result), &Value::Int4(4));
    }
}

/// 結果として読めない COPY OUT の応答が残っていても、次の要求の前に読み飛ばす。
#[test]
fn test_abandoned_copy_out_response_is_skipped() {
    let mut conn = connect_authenticated();
    // 単純クエリで COPY TO STDOUT を実行すると、行の代わりに COPY の応答が届く。
    // 結果としては読めないため、読み込みはプロトコルエラーになる。
    conn.feed_bytes(&copy_out_response())
        .expect("COPY の開始応答を供給できません");
    assert!(matches!(
        run_query(&mut conn, "COPY t TO STDOUT", false),
        Err(Error::InternalError(_))
    ));
    assert_eq!(pop_client_message(&mut conn).0, frontend::QUERY);
    assert!(conn.is_open(), "読めない応答で接続を閉じました");

    // 残りの COPY の応答は受信だけで読み飛ばせる。
    conn.feed_bytes(
        &[
            build_message(backend::COPY_DATA, b"1\n"),
            build_message(backend::COPY_DONE, &[]),
            command_complete("COPY 1"),
            ready_for_query(transaction_status::IDLE),
            select_one_response(b"5"),
        ]
        .concat(),
    )
    .expect("残りの応答を供給できません");
    assert_eq!(
        run_query(&mut conn, "SELECT 5", false).expect("次のクエリを実行できません"),
        1
    );
    let result = conn
        .take_result()
        .expect("読み込みが完了した結果を取り出せません");
    assert_eq!(first_value(&result), &Value::Int4(5));
}

/// 回収の途中で入力が足りなくなっても、要求を送らずに再開できる。
#[test]
fn test_skipping_resumes_after_more_data_arrives() {
    let mut conn = connect_authenticated();
    conn.feed_bytes(&row_description(&[("?column?", oid::INT4)]))
        .expect("行記述を供給できません");
    assert!(matches!(
        run_query(&mut conn, "SELECT 1", false),
        Err(Error::NeedMoreData)
    ));
    assert_eq!(pop_client_message(&mut conn).0, frontend::QUERY);

    // 回収が終わるまでは、次の要求を送信キューに入れない。
    for frame in [data_row(&[Some(b"1")]), command_complete("SELECT 1")] {
        conn.feed_bytes(&frame).expect("残りの応答を供給できません");
        assert!(matches!(
            conn.send_query("SELECT 2"),
            Err(Error::NeedMoreData)
        ));
        assert!(
            conn.pop_send_queue().is_none(),
            "回収が終わる前に要求を送信キューに入れました"
        );
    }
    conn.feed_bytes(&ready_for_query(transaction_status::IDLE))
        .expect("同期応答を供給できません");
    conn.send_query("SELECT 2")
        .expect("回収の完了後にクエリを送信できません");
    assert_eq!(pop_client_message(&mut conn).0, frontend::QUERY);
    assert!(conn.pop_send_queue().is_none(), "クエリを 2 回送信しました");
}

/// 起動時に報告されるパラメーターも、保持する数に上限がある。
#[test]
fn test_startup_parameter_statuses_are_bounded() {
    let mut conn = start_plain_authentication();
    conn.feed_bytes(&authentication_ok())
        .expect("認証応答を供給できませんでした");
    assert_eq!(
        conn.request_authentication_continue()
            .expect("認証応答を処理できませんでした"),
        AuthState::NeedRead
    );

    // サーバーは任意の名前のパラメーターを報告できる。名前を変えながら報告を続ける
    // サーバーに対して、保持する数を制限する。
    let reported = 1000;
    for index in 0..reported {
        conn.feed_bytes(&parameter_status(&format!("name_{index}"), "value"))
            .expect("パラメーターの報告を供給できませんでした");
        assert_eq!(
            conn.request_authentication_continue()
                .expect("パラメーターの報告を処理できませんでした"),
            AuthState::NeedRead
        );
    }
    let kept = conn.server_parameters().len();
    assert!(
        kept < reported,
        "報告されたパラメーターをすべて保持しました: {kept}"
    );
    // 先に報告された名前を保持し、上限を超えた名前を捨てる。
    assert!(conn.server_parameters().contains_key("name_0"));
    assert!(
        !conn
            .server_parameters()
            .contains_key(&format!("name_{}", reported - 1))
    );

    // 上限に達した後も、保持している名前の更新は反映する。
    conn.feed_bytes(&parameter_status("name_0", "updated"))
        .expect("パラメーターの報告を供給できませんでした");
    assert_eq!(
        conn.request_authentication_continue()
            .expect("パラメーターの報告を処理できませんでした"),
        AuthState::NeedRead
    );
    assert_eq!(
        conn.server_parameters().get("name_0").map(String::as_str),
        Some("updated")
    );
    assert_eq!(conn.server_parameters().len(), kept);

    // 上限に達していても起動は完了する。
    conn.feed_bytes(&ready_for_query(transaction_status::IDLE))
        .expect("同期応答を供給できませんでした");
    assert_eq!(
        conn.request_authentication_continue()
            .expect("同期応答を処理できませんでした"),
        AuthState::Success
    );
}
