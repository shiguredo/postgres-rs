// Copyright 2026, Shiguredo Inc.
// SPDX-License-Identifier: Apache-2.0

//! pool モジュールの統合テスト。
//!
//! コンテナ上の PostgreSQL に対して、接続の破棄・クローズ・寿命・
//! トランザクションの後始末・タイムアウトを検証する。

#![expect(clippy::panic, reason = "テストの前提が崩れた場合はテストを失敗させる")]

// このテストバイナリでは一部のヘルパーだけを使うため、
// 残りのヘルパーが未使用になることを想定する。
#[expect(dead_code)]
#[path = "helpers/helpers.rs"]
mod helpers;

use shiguredo_tokio_postgres::batch::Batch;
use shiguredo_tokio_postgres::connection::{ConnectOptions, Connection};
use shiguredo_tokio_postgres::constants::transaction_status;
use shiguredo_tokio_postgres::converters::Value;
use shiguredo_tokio_postgres::cursor::Cursor;
use shiguredo_tokio_postgres::pool::{PoolConfig, RecyclingMethod};
use std::time::Duration;

/// 破棄した接続の枠が解放されることを確認する。
#[tokio::test]
async fn test_discard_releases_capacity() {
    helpers::init_tracing();
    let (options, _node) = helpers::build_postgres_options().await;
    let config = PoolConfig {
        max_size: 1,
        min_idle: 0,
        acquire_timeout: Duration::from_secs(5),
        ..Default::default()
    };
    let pool = helpers::start_pool(&options, config).await;

    let pooled = pool.acquire().await.expect("接続の取得に失敗しました");
    pooled.discard();

    // 破棄後も同じ枠で取得できること。
    let mut pooled = pool
        .acquire()
        .await
        .expect("破棄後の接続の取得に失敗しました");
    {
        let mut cursor = Cursor::new(pooled.connection_mut());
        cursor
            .query("SELECT 1")
            .await
            .expect("SELECT の実行に失敗しました");
        let rows = cursor.fetch_all().expect("結果取得に失敗しました");
        assert_eq!(rows[0][0], Value::Int4(1), "結果が一致しません");
    }
    drop(pooled);
    let stat = pool.stat().await.expect("統計の取得に失敗しました");
    assert_eq!(
        stat.discarded.explicit, 1,
        "明示的な破棄の集計が一致しません"
    );
    assert_eq!(stat.closed_total, 1, "破棄された接続が重複計上されました");
    pool.close().await.expect("プールの停止に失敗しました");
}

/// 利用者が接続を閉じた場合も枠が解放されることを確認する。
#[tokio::test]
async fn test_closed_connection_releases_capacity() {
    helpers::init_tracing();
    let (options, _node) = helpers::build_postgres_options().await;
    let config = PoolConfig {
        max_size: 1,
        min_idle: 0,
        acquire_timeout: Duration::from_secs(5),
        ..Default::default()
    };
    let pool = helpers::start_pool(&options, config).await;

    let mut pooled = pool.acquire().await.expect("接続の取得に失敗しました");
    pooled
        .connection_mut()
        .close()
        .await
        .expect("接続のクローズに失敗しました");
    drop(pooled);

    // 閉じた接続は再利用されず、新しい接続が取得できること。
    let pooled = pool
        .acquire()
        .await
        .expect("クローズ後の接続の取得に失敗しました");
    assert!(pooled.connection().is_open(), "接続が開いていません");
    drop(pooled);
    let stat = pool.stat().await.expect("統計の取得に失敗しました");
    assert_eq!(
        stat.discarded.already_closed, 1,
        "閉じていた接続の集計が一致しません"
    );
    assert_eq!(stat.closed_total, 1, "破棄された接続が重複計上されました");
    pool.close().await.expect("プールの停止に失敗しました");
}

/// 取得待ちがタイムアウトし、その後に枠が回復することを確認する。
#[tokio::test]
async fn test_acquire_timeout() {
    helpers::init_tracing();
    let (options, _node) = helpers::build_postgres_options().await;
    let config = PoolConfig {
        max_size: 1,
        min_idle: 0,
        acquire_timeout: Duration::from_secs(10),
        ..Default::default()
    };
    let pool = helpers::start_pool(&options, config).await;

    let held = pool.acquire().await.expect("接続の取得に失敗しました");
    let result = pool.acquire_with_timeout(Duration::from_millis(500)).await;
    assert!(result.is_err(), "取得がタイムアウトしませんでした");

    let stat = pool.stat().await.expect("統計の取得に失敗しました");
    assert_eq!(
        stat.acquire_timeout_total, 1,
        "取得タイムアウト数が一致しません"
    );
    assert!(
        stat.acquire_duration_total > Duration::ZERO,
        "取得時間の合計が記録されていません"
    );
    assert_eq!(stat.waiting, 0, "タイムアウト済みの取得試行が残っています");
    assert_eq!(stat.capacity_wait_total, 1, "枠待ちの回数が一致しません");
    assert!(
        stat.capacity_wait_duration_total > Duration::ZERO,
        "タイムアウトした試行の枠待ち時間が記録されていません"
    );

    drop(held);

    // タイムアウトした要求が枠を占有したままにならないこと。
    let pooled = pool
        .acquire()
        .await
        .expect("タイムアウト後の接続の取得に失敗しました");
    drop(pooled);

    let stat = pool.stat().await.expect("統計の取得に失敗しました");
    assert!(
        stat.acquired_total >= 2,
        "貸出数の合計が統計に反映されていません"
    );
    assert!(
        stat.created_total >= 1,
        "確立した接続数が統計に反映されていません"
    );
    pool.close().await.expect("プールの停止に失敗しました");
}

/// 最大生存時間を超えた接続が再利用されないことを確認する。
#[tokio::test]
async fn test_max_lifetime_replaces_connection() {
    helpers::init_tracing();
    let (options, _node) = helpers::build_postgres_options().await;
    let config = PoolConfig {
        max_size: 1,
        min_idle: 0,
        max_lifetime: Duration::from_millis(300),
        max_idle_time: Duration::from_secs(60),
        acquire_timeout: Duration::from_secs(10),
        ..Default::default()
    };
    let pool = helpers::start_pool(&options, config).await;

    let started = tokio::time::Instant::now();
    let mut first_pid = None;
    let mut replaced = false;
    while started.elapsed() < Duration::from_secs(3) {
        let pooled = pool.acquire().await.expect("接続の取得に失敗しました");
        let pid = pooled.connection().backend_process_id();
        match first_pid {
            None => first_pid = Some(pid),
            Some(first) if pid != first => {
                replaced = true;
                break;
            }
            _ => {}
        }
        drop(pooled);
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    assert!(replaced, "最大生存時間を超えた接続が再利用されました");
    let stat = pool.stat().await.expect("統計の取得に失敗しました");
    assert_eq!(
        stat.discarded.lifetime_expired, 1,
        "寿命切れで破棄した接続の集計が一致しません"
    );
    pool.close().await.expect("プールの停止に失敗しました");
}

/// トランザクションが残った接続がロールバックされてから再利用されることを確認する。
#[tokio::test]
async fn test_open_transaction_is_rolled_back_on_release() {
    helpers::init_tracing();
    let (options, _node) = helpers::build_postgres_options().await;
    let config = PoolConfig {
        max_size: 1,
        min_idle: 0,
        acquire_timeout: Duration::from_secs(10),
        ..Default::default()
    };
    let pool = helpers::start_pool(&options, config).await;

    let mut pooled = pool.acquire().await.expect("接続の取得に失敗しました");
    let backend_pid = pooled.connection().backend_process_id();
    {
        let mut cursor = Cursor::new(pooled.connection_mut());
        cursor
            .query("BEGIN")
            .await
            .expect("BEGIN の実行に失敗しました");
    }
    drop(pooled);

    let pooled = pool
        .acquire()
        .await
        .expect("ロールバック後の接続の取得に失敗しました");
    assert_eq!(
        pooled.connection().transaction_status(),
        transaction_status::IDLE,
        "トランザクションが残ったまま接続が再利用されました"
    );
    assert_eq!(
        pooled.connection().backend_process_id(),
        backend_pid,
        "ロールバック後に同じ接続が再利用されませんでした"
    );
    drop(pooled);
    pool.close().await.expect("プールの停止に失敗しました");
}

/// プールを閉じた後に接続を取得できないことを確認する。
#[tokio::test]
async fn test_acquire_after_close_fails() {
    helpers::init_tracing();
    let (options, _node) = helpers::build_postgres_options().await;
    let config = PoolConfig {
        max_size: 1,
        min_idle: 0,
        ..Default::default()
    };
    let pool = helpers::start_pool(&options, config).await;

    pool.close().await.expect("プールの停止に失敗しました");
    let result = pool.acquire().await;
    assert!(result.is_err(), "閉じたプールから接続を取得できました");
}

/// 途中まで読み取ったアンバッファードクエリの接続が再利用されないことを確認する。
#[tokio::test]
async fn test_unbuffered_query_is_not_reused() {
    helpers::init_tracing();
    let (options, _node) = helpers::build_postgres_options().await;
    let config = PoolConfig {
        max_size: 1,
        min_idle: 0,
        acquire_timeout: Duration::from_secs(10),
        ..Default::default()
    };
    let pool = helpers::start_pool(&options, config).await;

    let mut pooled = pool.acquire().await.expect("接続の取得に失敗しました");
    pooled
        .connection_mut()
        .query("SELECT 1", true)
        .await
        .expect("アンバッファードクエリの実行に失敗しました");
    // 結果を読み切らずに返却する。
    drop(pooled);

    // 途中状態の接続は破棄され、新しい接続でクエリを実行できること。
    let mut pooled = pool.acquire().await.expect("再接続の取得に失敗しました");
    {
        let mut cursor = Cursor::new(pooled.connection_mut());
        cursor
            .query("SELECT 2")
            .await
            .expect("SELECT の実行に失敗しました");
        let rows = cursor.fetch_all().expect("結果取得に失敗しました");
        assert_eq!(rows[0][0], Value::Int4(2), "結果が一致しません");
    }
    drop(pooled);
    let stat = pool.stat().await.expect("統計の取得に失敗しました");
    assert_eq!(
        stat.discarded.unsynchronized, 1,
        "プロトコルの同期を確認できない接続の集計が一致しません"
    );
    assert_eq!(stat.closed_total, 1, "破棄された接続が重複計上されました");
    pool.close().await.expect("プールの停止に失敗しました");
}

/// プリペアに失敗した接続が破棄されず、再利用されることを確認する。
#[tokio::test]
async fn test_failed_prepare_keeps_connection_reusable() {
    helpers::init_tracing();
    let (options, _node) = helpers::build_postgres_options().await;
    let config = PoolConfig {
        max_size: 1,
        min_idle: 0,
        acquire_timeout: Duration::from_secs(10),
        ..Default::default()
    };
    let pool = helpers::start_pool(&options, config).await;

    let mut pooled = pool.acquire().await.expect("接続の取得に失敗しました");
    let pid = pooled.connection().backend_process_id();
    let result = pooled.connection_mut().prepare("SELECT FROM").await;
    assert!(result.is_err(), "不正な SQL の prepare が成功しました");
    assert!(
        !pooled.connection().is_busy(),
        "prepare 失敗後に接続が busy と判定されました"
    );
    drop(pooled);

    // 同じ接続が再利用されること。
    let mut pooled = pool
        .acquire()
        .await
        .expect("prepare 失敗後の接続の取得に失敗しました");
    assert_eq!(
        pooled.connection().backend_process_id(),
        pid,
        "prepare 失敗後に接続が張り直されました"
    );
    {
        let mut cursor = Cursor::new(pooled.connection_mut());
        cursor
            .query("SELECT 1")
            .await
            .expect("SELECT の実行に失敗しました");
        let rows = cursor.fetch_all().expect("結果取得に失敗しました");
        assert_eq!(rows[0][0], Value::Int4(1), "結果が一致しません");
    }
    drop(pooled);
    pool.close().await.expect("プールの停止に失敗しました");
}

/// 空きがない場合に try_acquire が None を返すことを確認する。
#[tokio::test]
async fn test_try_acquire_returns_none_when_full() {
    helpers::init_tracing();
    let (options, _node) = helpers::build_postgres_options().await;
    let config = PoolConfig {
        max_size: 1,
        min_idle: 0,
        acquire_timeout: Duration::from_secs(10),
        // 既定の Clean は返却後に後始末 (DISCARD ALL) を非同期で進めるため、返却直後に
        // 接続がアイドルに戻っているとは限らない。返却直後の状態を決定的に確かめるため、
        // 後始末をしない Fast を使う。
        recycling: RecyclingMethod::Fast,
        ..Default::default()
    };
    let pool = helpers::start_pool(&options, config).await;

    assert!(
        pool.try_acquire()
            .await
            .expect("即時取得に失敗しました")
            .is_none(),
        "接続がないのに即時取得できました"
    );

    let lease = pool.acquire().await.expect("接続の取得に失敗しました");
    assert!(
        pool.try_acquire()
            .await
            .expect("即時取得に失敗しました")
            .is_none(),
        "貸出中の接続があるのに即時取得できました"
    );
    drop(lease);

    let lease = pool
        .try_acquire()
        .await
        .expect("即時取得に失敗しました")
        .expect("空きがあるのに即時取得できませんでした");
    drop(lease);
    pool.close().await.expect("プールの停止に失敗しました");
}

/// 高速経路の直後に返却が入った場合、マネージャ経由の即時取得でも接続を返す。
///
/// `on_release` を設定して高速返却を無効にし、返却要求をマネージャのキューへ
/// 積む。同じタスクで直後に `try_acquire` を呼ぶと、高速経路ではまだアイドルが
/// 見えないため、マネージャが返却処理の後に即時取得を処理する。
#[tokio::test]
async fn test_try_acquire_uses_manager_after_queued_release() {
    use std::sync::Arc;

    let (options, _node) = helpers::build_postgres_options().await;
    let pool = helpers::start_pool(
        &options,
        PoolConfig {
            max_size: 1,
            min_idle: 0,
            on_release: Some(Arc::new(|_conn: &Connection| {})),
            // 既定の Clean は返却後に後始末 (DISCARD ALL) を非同期で進めるため、マネージャが
            // 返却を処理した時点では接続がアイドルに戻っていない。マネージャ経由の返却の
            // 直後に即時取得できることを確かめるため、後始末をしない Fast を使う。
            recycling: RecyclingMethod::Fast,
            ..Default::default()
        },
    )
    .await;
    let held = pool.acquire().await.expect("接続の取得に失敗しました");

    let lease = tokio::spawn({
        let pool = pool.clone();
        async move {
            drop(held);
            pool.try_acquire().await
        }
    })
    .await
    .expect("即時取得タスクが失敗しました")
    .expect("即時取得に失敗しました")
    .expect("返却処理後の即時取得が接続を返しませんでした");
    assert!(lease.connection().is_open(), "接続が開いていません");
    drop(lease);

    let stat = pool.stat().await.expect("統計の取得に失敗しました");
    assert_eq!(
        stat.acquired_total, 2,
        "マネージャ経由の即時取得が貸出数に計上されていません"
    );
    pool.close().await.expect("プールの停止に失敗しました");
}

/// close_with_timeout が貸出中の接続の返却を待つことを確認する。
#[tokio::test]
async fn test_close_with_timeout_waits_for_leased_connection() {
    helpers::init_tracing();
    let (options, _node) = helpers::build_postgres_options().await;
    let config = PoolConfig {
        max_size: 1,
        min_idle: 0,
        acquire_timeout: Duration::from_secs(10),
        ..Default::default()
    };
    let pool = helpers::start_pool(&options, config).await;

    let lease = pool.acquire().await.expect("接続の取得に失敗しました");
    let result = pool.close_with_timeout(Duration::from_millis(100)).await;
    assert!(result.is_err(), "貸出中の接続があるのに停止できました");

    drop(lease);
    pool.close_with_timeout(Duration::from_secs(5))
        .await
        .expect("接続の返却後の停止に失敗しました");
}

/// 貸出・返却・破棄の競合とプール停止が会計を壊さないことを確認する。
///
/// 前半は複数タスクで取得・返却・破棄を繰り返し、静止後に貸出中の接続数が
/// 0 へ戻ることを確認する。後半は貸出の反復と並行して別タスクから停止し、
/// 停止が完了することを確認する。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_close_with_timeout_under_concurrent_lease_churn() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use tokio::sync::Barrier;

    helpers::init_tracing();
    let (options, _node) = helpers::build_postgres_options().await;
    let max_size = 4;
    let pool = helpers::start_pool(
        &options,
        PoolConfig {
            max_size,
            min_idle: 0,
            acquire_timeout: Duration::from_secs(10),
            ..Default::default()
        },
    )
    .await;

    // 前半: 複数タスクから取得・返却・破棄を繰り返す。会計の検証は停止の前に
    // 行う。停止はマネージャタスクを終了させ、その後の Pool::stat は応答先を
    // 失うため、会計を観測できる最後の静止点で active と total を確認する。
    let mut workers = Vec::new();
    for index in 0..4usize {
        let pool = pool.clone();
        workers.push(tokio::spawn(async move {
            for iteration in 0..16usize {
                let lease = pool.acquire().await.expect("接続の取得に失敗しました");
                // 破棄と返却を混在させ、両方の減算経路を通す。
                if (index + iteration).is_multiple_of(3) {
                    lease.discard();
                } else {
                    drop(lease);
                }
            }
        }));
    }
    for worker in workers {
        worker.await.expect("取得・返却タスクが失敗しました");
    }

    let stat = pool.stat().await.expect("統計の取得に失敗しました");
    assert_eq!(
        stat.active, 0,
        "貸出・返却・破棄の反復後に貸出中の接続数が残っています"
    );
    assert!(stat.total <= max_size, "接続数が最大接続数を超えています");

    // 後半: 全ワーカーが最初の貸出を保持した状態で停止を始める。ループ入口だけの
    // 同期では、停止が先に立つとワーカーが 1 回も取得せずに終了し得るため、
    // 最初の貸出の取得を 2 つ目のバリアで通知する。
    let start = Arc::new(Barrier::new(5));
    let leases_ready = Arc::new(Barrier::new(5));
    let closer_spawned = Arc::new(Barrier::new(5));
    let close_started = Arc::new(AtomicBool::new(false));
    let mut workers = Vec::new();
    for index in 0..4usize {
        let pool = pool.clone();
        let start = Arc::clone(&start);
        let leases_ready = Arc::clone(&leases_ready);
        let closer_spawned = Arc::clone(&closer_spawned);
        let close_started = Arc::clone(&close_started);
        workers.push(tokio::spawn(async move {
            start.wait().await;
            // 停止前の最初の貸出は必ず成功する。失敗すると「貸出を保持したまま
            // 停止する」という前提が崩れるため、停止後と区別せずに panic させる。
            let mut lease = pool
                .acquire()
                .await
                .expect("停止前の接続の取得に失敗しました");
            // 全ワーカーが貸出を保持したことを main へ知らせる。
            leases_ready.wait().await;
            // closer を spawn するまで最初の貸出を保持する。
            closer_spawned.wait().await;

            let mut iteration = 0usize;
            loop {
                if (index + iteration).is_multiple_of(2) {
                    lease.discard();
                } else {
                    drop(lease);
                }
                iteration += 1;
                match pool.acquire().await {
                    Ok(next) => lease = next,
                    // 停止が始まった後の取得失敗だけを反復の終了として扱う。
                    Err(_) if close_started.load(Ordering::Acquire) => break,
                    Err(error) => panic!("停止前の接続の取得に失敗しました: {error}"),
                }
            }
        }));
    }
    // ワーカーが panic した場合にバリア待ちで停止し続けないよう、待ち時間を区切る。
    tokio::time::timeout(Duration::from_secs(10), start.wait())
        .await
        .expect("ワーカーの開始を待てませんでした");
    tokio::time::timeout(Duration::from_secs(10), leases_ready.wait())
        .await
        .expect("全ワーカーの貸出を待てませんでした");

    let closer = tokio::spawn({
        let pool = pool.clone();
        let close_started = Arc::clone(&close_started);
        async move {
            // 停止を開始したことをワーカーへ知らせてから close を呼ぶ。
            close_started.store(true, Ordering::Release);
            pool.close_with_timeout(Duration::from_secs(10)).await
        }
    });
    // closer を spawn したことをワーカーへ知らせ、貸出の解放を許す。
    tokio::time::timeout(Duration::from_secs(10), closer_spawned.wait())
        .await
        .expect("停止タスクの起動を待てませんでした");
    closer
        .await
        .expect("停止タスクが失敗しました")
        .expect("プールの停止に失敗しました");

    for worker in workers {
        worker
            .await
            .expect("停止中の取得・返却タスクが失敗しました");
    }
}

/// min_size を維持し、確立した接続数が統計に反映されることを確認する。
#[tokio::test]
async fn test_min_size_is_maintained() {
    helpers::init_tracing();
    let (options, _node) = helpers::build_postgres_options().await;
    let config = PoolConfig {
        max_size: 3,
        min_idle: 0,
        min_size: 2,
        ..Default::default()
    };
    let pool = helpers::start_pool(&options, config).await;

    let mut created = 0;
    for _ in 0..50 {
        let stat = pool.stat().await.expect("統計の取得に失敗しました");
        // total は確立中の接続も含むため、確立が完了するまで待つ。
        created = stat.created_total;
        if created >= 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(created >= 2, "min_size まで接続が確立されませんでした");
    pool.close().await.expect("プールの停止に失敗しました");
}

/// 起動時に確立した接続が統計に反映されることを確認する。
#[tokio::test]
async fn test_startup_connections_are_counted() {
    helpers::init_tracing();
    let (options, _node) = helpers::build_postgres_options().await;
    let config = PoolConfig {
        max_size: 2,
        min_idle: 1,
        ..Default::default()
    };
    let pool = helpers::start_pool(&options, config).await;

    let stat = pool.stat().await.expect("統計の取得に失敗しました");
    assert_eq!(stat.idle, 1, "起動時のアイドル接続数が一致しません");
    assert!(
        stat.created_total >= 1,
        "起動時の接続数が統計に反映されていません"
    );
    pool.close().await.expect("プールの停止に失敗しました");
}

/// リセット後に貸出中の接続が破棄され、新しい接続が使われることを確認する。
#[tokio::test]
async fn test_reset_replaces_leased_connections() {
    helpers::init_tracing();
    let (options, _node) = helpers::build_postgres_options().await;
    let config = PoolConfig {
        max_size: 1,
        min_idle: 0,
        acquire_timeout: Duration::from_secs(10),
        ..Default::default()
    };
    let pool = helpers::start_pool(&options, config).await;

    let mut pooled = pool.acquire().await.expect("接続の取得に失敗しました");
    let old_pid = pooled.connection().backend_process_id();
    pool.reset().await.expect("リセットに失敗しました");

    // 貸出中の接続はリセット直後も使い続けられる。
    assert!(
        pooled.connection().is_open(),
        "貸出中の接続がリセットで閉じられました"
    );
    {
        let mut cursor = Cursor::new(pooled.connection_mut());
        cursor
            .query("SELECT 1")
            .await
            .expect("SELECT の実行に失敗しました");
        let rows = cursor.fetch_all().expect("結果取得に失敗しました");
        assert_eq!(rows[0][0], Value::Int4(1), "結果が一致しません");
    }
    drop(pooled);

    // 返却時に破棄され、新しい接続でクエリを実行できること。
    let mut pooled = pool
        .acquire()
        .await
        .expect("リセット後の接続の取得に失敗しました");
    assert_ne!(
        pooled.connection().backend_process_id(),
        old_pid,
        "リセット後も同じ接続が使われました"
    );
    {
        let mut cursor = Cursor::new(pooled.connection_mut());
        cursor
            .query("SELECT 2")
            .await
            .expect("SELECT の実行に失敗しました");
        let rows = cursor.fetch_all().expect("結果取得に失敗しました");
        assert_eq!(rows[0][0], Value::Int4(2), "結果が一致しません");
    }
    drop(pooled);
    let stat = pool.stat().await.expect("統計の取得に失敗しました");
    assert_eq!(
        stat.discarded.reset, 1,
        "リセットで破棄した接続の集計が一致しません"
    );
    pool.close().await.expect("プールの停止に失敗しました");
}

/// 接続ライフサイクルのフックが呼ばれることを確認する。
#[tokio::test]
async fn test_lifecycle_hooks_are_called() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    helpers::init_tracing();
    let (options, _node) = helpers::build_postgres_options().await;

    let before_connect = Arc::new(AtomicUsize::new(0));
    let after_connect = Arc::new(AtomicUsize::new(0));
    let after_release = Arc::new(AtomicUsize::new(0));
    let before_close = Arc::new(AtomicUsize::new(0));
    let on_acquire = Arc::new(AtomicUsize::new(0));
    let on_release = Arc::new(AtomicUsize::new(0));

    let config = PoolConfig {
        max_size: 1,
        min_idle: 0,
        before_connect: Some({
            let counter = before_connect.clone();
            Arc::new(move |_options: &mut ConnectOptions| {
                counter.fetch_add(1, Ordering::SeqCst);
            })
        }),
        before_close: Some({
            let counter = before_close.clone();
            Arc::new(move |_conn: &mut Connection| {
                counter.fetch_add(1, Ordering::SeqCst);
            })
        }),
        on_release: Some({
            let counter = on_release.clone();
            Arc::new(move |_conn: &Connection| {
                counter.fetch_add(1, Ordering::SeqCst);
            })
        }),
        ..Default::default()
    }
    .with_after_connect({
        let counter = after_connect.clone();
        move |_conn| {
            let counter = counter.clone();
            Box::pin(async move {
                counter.fetch_add(1, Ordering::SeqCst);
                Ok(())
            })
        }
    })
    .with_after_release({
        let counter = after_release.clone();
        move |_conn| {
            let counter = counter.clone();
            Box::pin(async move {
                counter.fetch_add(1, Ordering::SeqCst);
                Ok(())
            })
        }
    })
    .with_on_acquire({
        let counter = on_acquire.clone();
        move |_conn| {
            let counter = counter.clone();
            Box::pin(async move {
                counter.fetch_add(1, Ordering::SeqCst);
                Ok(())
            })
        }
    });

    let pool = helpers::start_pool(&options, config).await;
    let lease = pool.acquire().await.expect("接続の取得に失敗しました");
    drop(lease);
    // 返却は非同期に処理されるため、フックが呼ばれるまで待つ。
    for _ in 0..500 {
        if before_connect.load(Ordering::SeqCst) >= 1
            && after_connect.load(Ordering::SeqCst) >= 1
            && on_acquire.load(Ordering::SeqCst) >= 1
            && on_release.load(Ordering::SeqCst) >= 1
            && after_release.load(Ordering::SeqCst) >= 1
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    pool.close().await.expect("プールの停止に失敗しました");

    assert!(
        before_connect.load(Ordering::SeqCst) >= 1,
        "before_connect が呼ばれませんでした"
    );
    assert!(
        after_connect.load(Ordering::SeqCst) >= 1,
        "after_connect が呼ばれませんでした"
    );
    assert!(
        on_acquire.load(Ordering::SeqCst) >= 1,
        "on_acquire が呼ばれませんでした"
    );
    assert!(
        on_release.load(Ordering::SeqCst) >= 1,
        "on_release が呼ばれませんでした"
    );
    assert!(
        after_release.load(Ordering::SeqCst) >= 1,
        "after_release が呼ばれませんでした"
    );
    assert!(
        before_close.load(Ordering::SeqCst) >= 1,
        "before_close が呼ばれませんでした"
    );
}

/// 枠を待った試行だけを数え、取得キャンセルと通常の引き渡しの両方を集計する。
#[tokio::test]
async fn test_capacity_wait_counts_only_queued_acquisitions() {
    use std::future::{Future, poll_fn};
    use std::task::Poll;

    let (options, _node) = helpers::build_postgres_options().await;
    let pool = helpers::start_pool(
        &options,
        PoolConfig {
            max_size: 1,
            min_idle: 0,
            ..Default::default()
        },
    )
    .await;
    let held = pool.acquire().await.expect("接続の取得に失敗しました");
    let stat = pool.stat().await.expect("統計の取得に失敗しました");
    assert_eq!(
        stat.capacity_wait_total, 0,
        "空き枠があった取得が枠待ちに数えられました"
    );
    assert_eq!(
        stat.capacity_wait_duration_total,
        Duration::ZERO,
        "接続確立の時間が枠待ちに加算されました"
    );

    // 即時取得は枠がない場合にも待機しない。
    assert!(
        pool.try_acquire()
            .await
            .expect("即時取得に失敗しました")
            .is_none()
    );

    let mut canceled = Box::pin(pool.acquire());
    let mut waiting = Box::pin(pool.acquire());
    // Future を同じタスクから poll し、統計要求より前に取得要求を送る。
    poll_fn(|cx| {
        assert!(
            canceled.as_mut().poll(cx).is_pending(),
            "枠がないのに接続を取得できました"
        );
        assert!(
            waiting.as_mut().poll(cx).is_pending(),
            "枠がないのに接続を取得できました"
        );
        Poll::Ready(())
    })
    .await;
    let stat = pool.stat().await.expect("統計の取得に失敗しました");
    assert_eq!(stat.waiting, 2, "待機中の取得試行数が一致しません");
    assert_eq!(stat.capacity_wait_total, 2, "枠待ちの回数が一致しません");
    assert_eq!(
        stat.capacity_wait_duration_total,
        Duration::ZERO,
        "終了していない試行の枠待ち時間が加算されました"
    );

    drop(canceled);
    let stat = pool.stat().await.expect("統計の取得に失敗しました");
    assert_eq!(stat.waiting, 1, "キャンセル済みの取得試行が残っています");
    assert!(
        stat.capacity_wait_duration_total > Duration::ZERO,
        "キャンセルした試行の枠待ち時間が記録されていません"
    );

    drop(held);
    let next = waiting.await.expect("空き枠を確保できませんでした");
    let finished = pool.stat().await.expect("統計の取得に失敗しました");
    assert_eq!(finished.waiting, 0, "取得済みの試行がキューに残っています");
    assert_eq!(
        finished.capacity_wait_total, 2,
        "枠待ちの回数が重複計上されました"
    );
    assert_eq!(
        finished.acquire_timeout_total, 0,
        "取得キャンセルがタイムアウトに数えられました"
    );
    assert!(
        finished.capacity_wait_duration_total > stat.capacity_wait_duration_total,
        "待機を経て成功した試行が集計されませんでした"
    );
    drop(next);
    pool.close().await.expect("プールの停止に失敗しました");
}

/// 貸出中の接続が待機者へ直接受け渡されることを確認する。
///
/// 貸出中の接続を drop した後、マネージャタスクを poll せずに待機者の
/// Future を poll する。Direct Handoff が成立していなければ、待機者の
/// Future は Pending のままになる。
#[tokio::test]
async fn test_release_hands_connection_directly_to_waiter() {
    use std::future::{Future, poll_fn};
    use std::task::Poll;

    let (options, _node) = helpers::build_postgres_options().await;
    let pool = helpers::start_pool(
        &options,
        PoolConfig {
            max_size: 1,
            min_idle: 0,
            acquire_timeout: Duration::from_secs(10),
            // Direct Handoff は Fast の返却経路だけで動く。
            recycling: RecyclingMethod::Fast,
            ..Default::default()
        },
    )
    .await;

    let held = pool.acquire().await.expect("接続の取得に失敗しました");
    let mut waiting = Box::pin(pool.acquire());
    // 待機者の Future を 1 回 poll し、取得要求をマネージャへ送る。
    poll_fn(|cx| {
        assert!(
            waiting.as_mut().poll(cx).is_pending(),
            "枠がないのに接続を取得できました"
        );
        Poll::Ready(())
    })
    .await;
    // 統計を待つことで、マネージャが取得要求を待機キューへ入れたことを確定させる。
    let stat = pool.stat().await.expect("統計の取得に失敗しました");
    assert_eq!(stat.waiting, 1, "待機中の取得試行数が一致しません");
    assert_eq!(stat.active, 1, "貸出中の接続数が一致しません");

    // 貸出中の接続を drop すると、マネージャを介さずに待機者へ移転される。
    drop(held);
    // ここから待機者の Future を poll するまで他のタスクを進めない。
    // マネージャを poll しなければ、Direct Handoff が成立しない限り Pending のままになる。
    let lease = poll_fn(|cx| match waiting.as_mut().poll(cx) {
        Poll::Ready(result) => Poll::Ready(result),
        Poll::Pending => panic!("貸出中の接続が待機者へ直接受け渡されませんでした"),
    })
    .await
    .expect("待機していた接続の取得に失敗しました");

    let stat = pool.stat().await.expect("統計の取得に失敗しました");
    assert_eq!(
        stat.active, 1,
        "Direct Handoff の前後で貸出中の接続数が変わりました"
    );
    assert_eq!(stat.waiting, 0, "待機中の取得試行が残っています");
    assert_eq!(
        stat.capacity_wait_total, 1,
        "待機者の枠待ちの回数が記録されていません"
    );
    assert!(
        stat.capacity_wait_duration_total > Duration::ZERO,
        "待機者の枠待ち時間が記録されていません"
    );

    // Direct Handoff の直後も高速経路が再び使えること。
    // マネージャを poll しないため、高速取得と高速返却が使えなければ Pending になる。
    drop(lease);
    let mut fast = Box::pin(pool.try_acquire());
    let fast_lease = poll_fn(|cx| match fast.as_mut().poll(cx) {
        Poll::Ready(result) => Poll::Ready(result),
        Poll::Pending => panic!("Direct Handoff の後に高速取得を使えませんでした"),
    })
    .await
    .expect("即時取得に失敗しました")
    .expect("高速経路で接続を取得できませんでした");
    drop(fast_lease);

    pool.close_with_timeout(Duration::from_secs(5))
        .await
        .expect("プールの停止に失敗しました");
}

/// Direct Handoff で移転した接続の返却を close_with_timeout が待つことを確認する。
#[tokio::test]
async fn test_close_with_timeout_waits_for_direct_handoff_lease() {
    use std::future::{Future, poll_fn};
    use std::task::Poll;

    let (options, _node) = helpers::build_postgres_options().await;
    let pool = helpers::start_pool(
        &options,
        PoolConfig {
            max_size: 1,
            min_idle: 0,
            acquire_timeout: Duration::from_secs(10),
            // Direct Handoff は Fast の返却経路だけで動く。
            recycling: RecyclingMethod::Fast,
            ..Default::default()
        },
    )
    .await;

    let held = pool.acquire().await.expect("接続の取得に失敗しました");
    let mut waiting = Box::pin(pool.acquire());
    poll_fn(|cx| {
        assert!(
            waiting.as_mut().poll(cx).is_pending(),
            "枠がないのに接続を取得できました"
        );
        Poll::Ready(())
    })
    .await;
    let stat = pool.stat().await.expect("統計の取得に失敗しました");
    assert_eq!(stat.waiting, 1, "待機中の取得試行数が一致しません");

    // 待機者へ直接移転した接続を、返却せずに保持する。
    drop(held);
    let lease = poll_fn(|cx| match waiting.as_mut().poll(cx) {
        Poll::Ready(result) => Poll::Ready(result),
        Poll::Pending => panic!("貸出中の接続が待機者へ直接受け渡されませんでした"),
    })
    .await
    .expect("待機していた接続の取得に失敗しました");

    let mut closing = Box::pin(pool.close_with_timeout(Duration::from_secs(5)));
    // 1 回目の poll で停止要求をマネージャへ送る。
    poll_fn(|cx| {
        assert!(
            closing.as_mut().poll(cx).is_pending(),
            "移転した接続が残っているのに停止が完了しました"
        );
        Poll::Ready(())
    })
    .await;
    // マネージャに停止要求を処理させ、停止が貸出数の 0 を待つ状態にする。
    let _ = pool.stat().await;
    poll_fn(|cx| {
        assert!(
            closing.as_mut().poll(cx).is_pending(),
            "移転した接続が残っているのに停止が完了しました"
        );
        Poll::Ready(())
    })
    .await;

    // 移転した接続を返却すると停止が完了する。
    drop(lease);
    closing
        .await
        .expect("移転した接続の返却後の停止に失敗しました");
}

/// Direct Handoff で移転した接続が停止中に返却されても、物理的に閉じられることを確認する。
#[tokio::test]
async fn test_close_with_timeout_closes_handoff_lease_released_during_shutdown() {
    use std::future::{Future, poll_fn};
    use std::task::Poll;

    helpers::init_tracing();
    let (options, _node) = helpers::build_postgres_options().await;
    let pool = helpers::start_pool(
        &options,
        PoolConfig {
            max_size: 1,
            min_idle: 0,
            acquire_timeout: Duration::from_secs(10),
            // Direct Handoff は Fast の返却経路だけで動く。
            recycling: RecyclingMethod::Fast,
            ..Default::default()
        },
    )
    .await;

    let held = pool.acquire().await.expect("接続の取得に失敗しました");
    let mut waiting = Box::pin(pool.acquire());
    poll_fn(|cx| {
        assert!(
            waiting.as_mut().poll(cx).is_pending(),
            "枠がないのに接続を取得できました"
        );
        Poll::Ready(())
    })
    .await;
    let stat = pool.stat().await.expect("統計の取得に失敗しました");
    assert_eq!(stat.waiting, 1, "待機中の取得試行数が一致しません");

    // 待機者へ直接移転した接続を、停止中に返却する。
    drop(held);
    let lease = poll_fn(|cx| match waiting.as_mut().poll(cx) {
        Poll::Ready(result) => Poll::Ready(result),
        Poll::Pending => panic!("貸出中の接続が待機者へ直接受け渡されませんでした"),
    })
    .await
    .expect("待機していた接続の取得に失敗しました");
    let pid = lease.backend_process_id();

    let mut closing = Box::pin(pool.close_with_timeout(Duration::from_secs(5)));
    // 1 回目の poll で停止要求をマネージャへ送る。
    poll_fn(|cx| {
        assert!(
            closing.as_mut().poll(cx).is_pending(),
            "移転した接続が残っているのに停止が完了しました"
        );
        Poll::Ready(())
    })
    .await;
    // マネージャに停止要求を処理させる。停止後の問い合わせは応答先を失うため、
    // 問い合わせ自体の結果は問わない。
    let _ = pool.stat().await;
    // 2 回目の poll で停止要求への応答を受け取り、貸出の返却待ちに入る。
    poll_fn(|cx| {
        assert!(
            closing.as_mut().poll(cx).is_pending(),
            "移転した接続が残っているのに停止が完了しました"
        );
        Poll::Ready(())
    })
    .await;

    // 停止中に返却すると、close_with_timeout が完了する。
    drop(lease);
    closing
        .await
        .expect("停止中の接続の返却後の停止に失敗しました");

    // 返却した接続のバックエンドが物理的に閉じられていることを確認する。
    let mut observer = helpers::connect(&options).await;
    helpers::wait_for_backend_exit(&mut observer, pid, Duration::from_secs(5)).await;
}

/// 待機者がキャンセルされても、返却された接続が失われないことを確認する。
#[tokio::test]
async fn test_canceled_waiter_does_not_lose_released_connection() {
    use std::future::{Future, poll_fn};
    use std::task::Poll;

    let (options, _node) = helpers::build_postgres_options().await;
    let pool = helpers::start_pool(
        &options,
        PoolConfig {
            max_size: 1,
            min_idle: 0,
            acquire_timeout: Duration::from_secs(10),
            ..Default::default()
        },
    )
    .await;

    let held = pool.acquire().await.expect("接続の取得に失敗しました");
    let mut waiting = Box::pin(pool.acquire());
    poll_fn(|cx| {
        assert!(
            waiting.as_mut().poll(cx).is_pending(),
            "枠がないのに接続を取得できました"
        );
        Poll::Ready(())
    })
    .await;
    let stat = pool.stat().await.expect("統計の取得に失敗しました");
    assert_eq!(stat.waiting, 1, "待機中の取得試行数が一致しません");

    // 待機者をキャンセルしてから接続を返却する。既定の Clean ではマネージャが後始末の後に
    // 待機者へ渡す。その取り出し時にキャンセル済みの待機者は読み飛ばされ、接続はアイドルへ戻る。
    drop(waiting);
    drop(held);

    let stat = pool.stat().await.expect("統計の取得に失敗しました");
    assert_eq!(
        stat.waiting, 0,
        "キャンセル済みの取得試行が待機キューに残っています"
    );
    assert_eq!(stat.active, 0, "貸出中の接続数が解放されていません");
    assert_eq!(stat.total, 1, "返却された接続が失われました");
    assert!(
        stat.total <= stat.max_size,
        "接続数が最大接続数を超えています"
    );
    assert_eq!(
        stat.capacity_wait_total, 1,
        "キャンセルされた待機者の枠待ちの回数が記録されていません"
    );
    assert!(
        stat.capacity_wait_duration_total > Duration::ZERO,
        "キャンセルされた待機者の枠待ち時間が記録されていません"
    );

    // 接続が失われていないことを、再取得と停止で確認する。
    let pooled = pool
        .acquire()
        .await
        .expect("キャンセル後の接続の取得に失敗しました");
    assert!(pooled.connection().is_open(), "接続が開いていません");
    drop(pooled);
    // close_with_timeout が完了するためには、貸出数の会計が 0 に戻っている必要がある。
    pool.close_with_timeout(Duration::from_secs(5))
        .await
        .expect("プールの停止に失敗しました");
}

/// 待機者へは待機した順に接続が貸し出されることを確認する。
///
/// このテストは通常の引き渡し順を確認するものであり、待機者を取り出してから
/// 再キューイングするまでの競合ウィンドウの回帰試験ではない。そのウィンドウは
/// `#[tokio::test]` の既定の current_thread では決定的に再現できないため、
/// `pool` モジュールの単体テストで検証する。
#[tokio::test]
async fn test_waiters_acquire_connections_in_fifo_order() {
    use std::future::{Future, poll_fn};
    use std::task::Poll;

    let (options, _node) = helpers::build_postgres_options().await;
    let pool = helpers::start_pool(
        &options,
        PoolConfig {
            max_size: 1,
            min_idle: 0,
            acquire_timeout: Duration::from_secs(10),
            ..Default::default()
        },
    )
    .await;

    // 唯一の接続を保持したまま、2 人の待機者を作る。
    let held = pool.acquire().await.expect("接続の取得に失敗しました");
    let mut first = Box::pin(pool.acquire());
    let mut second = Box::pin(pool.acquire());
    // 同じタスクから先に first を poll し、待機キューへ先に入れる。
    poll_fn(|cx| {
        assert!(
            first.as_mut().poll(cx).is_pending(),
            "枠がないのに先の取得が完了しました"
        );
        assert!(
            second.as_mut().poll(cx).is_pending(),
            "枠がないのに後の取得が完了しました"
        );
        Poll::Ready(())
    })
    .await;
    let stat = pool.stat().await.expect("統計の取得に失敗しました");
    assert_eq!(stat.waiting, 2, "待機中の取得試行数が一致しません");

    // 接続を返却すると、先に待機した取得だけが接続を受け取る。
    drop(held);
    let first_lease = tokio::time::timeout(Duration::from_secs(5), first.as_mut())
        .await
        .expect("先に待機した取得が接続を受け取れませんでした")
        .expect("先に待機した取得が失敗しました");
    poll_fn(|cx| {
        assert!(
            second.as_mut().poll(cx).is_pending(),
            "先の取得が接続を保持しているのに、後の取得が接続を受け取りました"
        );
        Poll::Ready(())
    })
    .await;

    // 先の取得が接続を返すと、後に待機した取得が続けて受け取る。
    drop(first_lease);
    let second_lease = tokio::time::timeout(Duration::from_secs(5), second.as_mut())
        .await
        .expect("後に待機した取得が接続を受け取れませんでした")
        .expect("後に待機した取得が失敗しました");
    drop(second_lease);
    pool.close().await.expect("プールの停止に失敗しました");
}

mod reuse_safety {
    use super::*;
    use shiguredo_tokio_postgres::pool::Pool;
    use std::sync::Arc;

    /// アイドルに戻してから時間切れになった接続を即時取得でも貸し出さない。
    #[tokio::test]
    async fn test_try_acquire_evicts_idle_expired_connection() {
        let (options, _node) = helpers::build_postgres_options().await;
        let pool = helpers::start_pool(
            &options,
            PoolConfig {
                max_size: 1,
                min_idle: 0,
                max_idle_time: Duration::ZERO,
                // 既定の Clean は返却後に後始末 (DISCARD ALL) を非同期で進めるため、返却直後は
                // 接続がまだアイドルキューにない。アイドル期限による破棄を確かめるため、
                // 後始末をせずにアイドルへ戻す Fast を使う。
                recycling: RecyclingMethod::Fast,
                ..Default::default()
            },
        )
        .await;
        let pooled = pool.acquire().await.expect("接続の取得に失敗しました");
        drop(pooled);

        // アイドル時間が 0 なので、返却後にアイドルキューからは貸し出せない。
        assert!(
            pool.try_acquire()
                .await
                .expect("即時取得に失敗しました")
                .is_none(),
            "アイドル時間切れの接続が再利用されました"
        );
        let stat = pool.stat().await.expect("統計の取得に失敗しました");
        assert_eq!(
            stat.discarded.idle_expired, 1,
            "アイドル時間切れで破棄した接続の集計が一致しません"
        );
        pool.close().await.expect("プールの停止に失敗しました");
    }

    /// アイドル中にサーバー側で閉じられた接続を、ping の失敗で破棄する。
    ///
    /// `ping_timeout` が 0 の場合はタイムアウトを設定せずに ping する経路を通す。
    /// ping に失敗した接続は利用者へ渡っていないため、返却を通知する `on_release` は
    /// 呼ばれない。
    #[tokio::test]
    async fn test_ping_failure_discards_idle_connection() {
        use shiguredo_tokio_postgres::connection::Connection;
        use std::sync::atomic::{AtomicUsize, Ordering};

        let (options, _node) = helpers::build_postgres_options().await;
        let released = Arc::new(AtomicUsize::new(0));
        let pool = helpers::start_pool(
            &options,
            PoolConfig {
                max_size: 1,
                min_idle: 0,
                ping_timeout: Duration::ZERO,
                health_check_interval: Duration::from_secs(60),
                on_release: Some(Arc::new({
                    let released = Arc::clone(&released);
                    move |_conn: &Connection| {
                        released.fetch_add(1, Ordering::SeqCst);
                    }
                })),
                ..Default::default()
            },
        )
        .await;

        let lease = pool.acquire().await.expect("接続の取得に失敗しました");
        let pid = lease.backend_process_id();
        drop(lease);
        // 統計の要求は返却の要求より後に処理されるため、返却の処理が済んだことを確認できる。
        pool.stat().await.expect("統計の取得に失敗しました");
        assert_eq!(
            released.load(Ordering::SeqCst),
            1,
            "返却の通知回数が一致しません"
        );

        // 生存確認が走るアイドル時間まで待ち、サーバー側で接続を閉じる。
        tokio::time::sleep(Duration::from_millis(1200)).await;
        let mut admin = helpers::connect(&options).await;
        admin
            .query_one(
                "SELECT pg_terminate_backend($1)",
                &[Value::Int4(pid as i32)],
            )
            .await
            .expect("バックエンドの終了に失敗しました");

        let replacement = pool
            .acquire()
            .await
            .expect("ping 失敗後の再接続に失敗しました");
        assert_ne!(
            replacement.backend_process_id(),
            pid,
            "ping に失敗した接続が再利用されました"
        );
        // ping に失敗した接続の破棄は、取得の完了より前にマネージャへ依頼されている。
        let stat = pool.stat().await.expect("統計の取得に失敗しました");
        assert_eq!(
            stat.discarded.ping_failed, 1,
            "ping 失敗の破棄が計上されていません"
        );
        assert_eq!(
            released.load(Ordering::SeqCst),
            1,
            "利用者へ渡していない接続の破棄で返却が通知されました"
        );
        drop(replacement);

        pool.stat().await.expect("統計の取得に失敗しました");
        assert_eq!(
            released.load(Ordering::SeqCst),
            2,
            "返却の通知回数が一致しません"
        );
        pool.close().await.expect("プールの停止に失敗しました");
    }

    /// 長く貸し出した接続を待機者へ返却しても、idle 期限切れにしない。
    ///
    /// 接続はいったんアイドルへ戻してから再度借り、`max_idle_time` より長く
    /// 貸出中に保持する。返却時に待機者がいても、貸出中の経過時間を
    /// アイドル時間として扱わず、同じ接続をそのまま渡すことを確認する。
    /// on_release を設定して Direct Handoff ではなくマネージャ経由の返却にし、
    /// `PoolManager::offer` の検査経路を通す。
    #[tokio::test]
    async fn test_returned_connection_is_not_idle_expired_for_waiter() {
        use shiguredo_tokio_postgres::connection::Connection;

        let (options, _node) = helpers::build_postgres_options().await;
        let max_idle_time = Duration::from_millis(100);
        let pool = helpers::start_pool(
            &options,
            PoolConfig {
                max_size: 1,
                min_idle: 0,
                max_idle_time,
                acquire_timeout: Duration::from_secs(10),
                health_check_interval: Duration::from_secs(60),
                on_release: Some(Arc::new(|_conn: &Connection| {})),
                ..Default::default()
            },
        )
        .await;

        // いったんアイドルへ戻し、同じ接続を再度借りる。
        let first = pool.acquire().await.expect("接続の取得に失敗しました");
        let pid = first.connection().backend_process_id();
        drop(first);
        let held = pool.acquire().await.expect("接続の再取得に失敗しました");
        assert_eq!(
            held.connection().backend_process_id(),
            pid,
            "同じ接続を再取得できませんでした"
        );

        // 貸出中に idle 期限を超える時間を経過させる。
        tokio::time::sleep(max_idle_time + Duration::from_millis(200)).await;
        let mut waiting = tokio::spawn({
            let pool = pool.clone();
            async move { pool.acquire().await }
        });
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            let stat = pool.stat().await.expect("統計の取得に失敗しました");
            if stat.waiting == 1 {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "待機者が取得要求をキューへ入れませんでした"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        // 貸出中の接続を返却すると、待機者へそのまま渡る。
        drop(held);
        let lease = tokio::time::timeout(Duration::from_secs(5), &mut waiting)
            .await
            .expect("待機者が接続を受け取れませんでした")
            .expect("待機タスクが失敗しました")
            .expect("待機していた接続の取得に失敗しました");
        assert_eq!(
            lease.connection().backend_process_id(),
            pid,
            "返却直後の健全な接続が idle 期限切れとして破棄されました"
        );
        let stat = pool.stat().await.expect("統計の取得に失敗しました");
        assert_eq!(
            stat.discarded.idle_expired, 0,
            "返却直後の健全な接続が idle 期限切れに計上されました"
        );

        drop(lease);
        pool.close().await.expect("プールの停止に失敗しました");
    }

    /// 確立後フックが閉じた接続でプールの準備や貸出を成功扱いにしない。
    #[tokio::test]
    async fn test_after_connect_cannot_lend_closed_connection() {
        let (options, _node) = helpers::build_postgres_options().await;
        let mut config = PoolConfig {
            max_size: 1,
            min_idle: 1,
            ..Default::default()
        }
        .with_after_connect(|conn| {
            Box::pin(async move {
                conn.force_close();
                Ok(())
            })
        });
        // 接続できないことによる失敗と区別するため、フックが閉じた接続を
        // 拒んだことを示すエラーかどうかまで確かめる。
        let error = Pool::start(options.clone(), config.clone())
            .await
            .err()
            .expect("閉じた接続で初期化に成功しました");
        assert_eq!(
            error.message(),
            "New pooled connection is not usable (AlreadyClosed)",
            "閉じた接続を拒んだエラーが返りませんでした"
        );

        config.min_idle = 0;
        let pool = helpers::start_pool(&options, config).await;
        let error = pool
            .acquire()
            .await
            .err()
            .expect("確立後フックが閉じた接続を取得できました");
        assert_eq!(
            error.message(),
            "New pooled connection is not usable (AlreadyClosed)",
            "閉じた接続を拒んだエラーが返りませんでした"
        );
        let stat = pool.stat().await.expect("統計の取得に失敗しました");
        assert_eq!(stat.created_total, 1, "確立した接続の集計が一致しません");
        assert_eq!(
            stat.acquired_total, 0,
            "貸し出していない接続が計上されました"
        );
        assert_eq!(
            stat.discarded.already_closed, 1,
            "閉じていた接続の集計が一致しません"
        );
        pool.close().await.expect("プールの停止に失敗しました");
    }

    /// 確立後フックがトランザクションを残した接続を、起動時に拒否する。
    ///
    /// `Pool::start` の起動時検査が接続を閉じる経路も通す。
    #[tokio::test]
    async fn test_after_connect_transaction_is_rejected_during_startup() {
        let (options, _node) = helpers::build_postgres_options().await;
        let config = PoolConfig {
            max_size: 1,
            min_idle: 1,
            ..Default::default()
        }
        .with_after_connect(|conn| {
            Box::pin(async move {
                conn.execute("BEGIN", &[], false).await?;
                Ok(())
            })
        });

        let error = Pool::start(options, config)
            .await
            .err()
            .expect("トランザクション中の接続で初期化に成功しました");
        assert_eq!(
            error.message(),
            "New pooled connection is not usable (TransactionNotIdle)",
            "トランザクション中の接続を拒んだエラーが返りませんでした"
        );
    }

    /// ロールバック後の返却フックが接続を閉じても、閉じた接続は貸し出さない。
    #[tokio::test]
    async fn test_after_release_cannot_reuse_closed_connection_after_rollback() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let (options, _node) = helpers::build_postgres_options().await;
        let count = Arc::new(AtomicUsize::new(0));
        let pool = helpers::start_pool(
            &options,
            PoolConfig {
                max_size: 1,
                min_idle: 0,
                ..Default::default()
            }
            .with_after_release({
                let count = count.clone();
                move |conn| {
                    let count = count.clone();
                    Box::pin(async move {
                        assert_eq!(
                            conn.transaction_status(),
                            transaction_status::IDLE,
                            "ロールバック前に返却フックが呼ばれました"
                        );
                        if count.fetch_add(1, Ordering::Relaxed) == 0 {
                            conn.force_close();
                        }
                        Ok(())
                    })
                }
            }),
        )
        .await;
        let mut pooled = pool.acquire().await.expect("接続の取得に失敗しました");
        pooled
            .connection_mut()
            .query("BEGIN", false)
            .await
            .expect("BEGIN の実行に失敗しました");
        let original_pid = pooled.connection().backend_process_id();
        drop(pooled);

        let pooled = pool.acquire().await.expect("接続の再取得に失敗しました");
        assert_ne!(
            pooled.connection().backend_process_id(),
            original_pid,
            "返却フックが閉じた接続が再利用されました"
        );
        drop(pooled);

        // 2 回目の返却フックは接続を閉じない。フックは非同期に走るため、
        // 呼び出しが終わるまで待ってから集計を確認する。
        for _ in 0..500 {
            if count.load(Ordering::Relaxed) >= 2 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let stat = pool.stat().await.expect("統計の取得に失敗しました");
        assert_eq!(
            count.load(Ordering::Relaxed),
            2,
            "返却フックの呼び出し回数が一致しません"
        );
        assert_eq!(
            stat.discarded.already_closed, 1,
            "閉じていた接続の集計が一致しません"
        );
        assert_eq!(
            stat.discarded.rejected_by_hook, 0,
            "フックが拒んだ接続の集計が一致しません"
        );
        assert_eq!(
            stat.closed_total + stat.closing as u64,
            1,
            "破棄された接続が重複計上されました"
        );
        pool.close().await.expect("プールの停止に失敗しました");
    }

    /// 応答待ちの Future がキャンセルされると、IDLE が残っていても接続を再利用しない。
    #[tokio::test]
    async fn test_canceled_query_is_not_reused() {
        let (options, _node) = helpers::build_postgres_options().await;
        let pool = helpers::start_pool(
            &options,
            PoolConfig {
                max_size: 1,
                min_idle: 0,
                ..Default::default()
            },
        )
        .await;
        let mut pooled = pool.acquire().await.expect("接続の取得に失敗しました");
        let original_pid = pooled.connection().backend_process_id();
        let result = tokio::time::timeout(
            Duration::from_millis(100),
            pooled.connection_mut().query("SELECT pg_sleep(30)", false),
        )
        .await;
        assert!(
            result.is_err(),
            "実行中のクエリがタイムアウトしませんでした"
        );
        drop(pooled);

        let pooled = pool.acquire().await.expect("接続の再取得に失敗しました");
        assert_ne!(
            pooled.connection().backend_process_id(),
            original_pid,
            "実行を中断した接続が再利用されました"
        );
        let stat = pool.stat().await.expect("統計の取得に失敗しました");
        assert_eq!(
            stat.discarded.unsynchronized, 1,
            "プロトコルの同期を確認できない接続の集計が一致しません"
        );
        drop(pooled);
        pool.close().await.expect("プールの停止に失敗しました");
    }
}

mod async_hooks {
    use super::*;
    use shiguredo_tokio_postgres::error::Error;
    use shiguredo_tokio_postgres::pool::Pool;

    /// 確立後フックで初期化 SQL を実行できることを確認する。
    #[tokio::test]
    async fn test_after_connect_runs_initialization_sql() {
        let (options, _node) = helpers::build_postgres_options().await;
        let config = PoolConfig {
            max_size: 1,
            min_idle: 0,
            ..Default::default()
        }
        .with_after_connect(|conn| {
            Box::pin(async move {
                conn.execute("SET application_name = 'pool-init'", &[], false)
                    .await?;
                Ok(())
            })
        });
        let pool = helpers::start_pool(&options, config).await;

        // Deref 経由でプールの接続を直接使う。
        let mut pooled = pool.acquire().await.expect("接続の取得に失敗しました");
        let row = pooled
            .query_one("SHOW application_name", &[])
            .await
            .expect("設定値の取得に失敗しました");
        assert_eq!(
            row.get::<String>(0)
                .expect("application_name を取得できません"),
            "pool-init",
            "after_connect の設定が反映されていません"
        );
        drop(pooled);
        pool.close().await.expect("プールの停止に失敗しました");
    }

    /// 停止中に貸出中の接続を返却しても、返却・クローズのフックが動く。
    ///
    /// close が closed を立てた後に接続を drop する経路でも、通常の返却と
    /// 同じ on_release と before_close の契約を守る。
    #[tokio::test]
    async fn test_close_notifies_hooks_for_lease_dropped_during_shutdown() {
        use std::future::{Future, poll_fn};
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::task::Poll;

        let (options, _node) = helpers::build_postgres_options().await;
        let on_release_count = Arc::new(AtomicUsize::new(0));
        let before_close_count = Arc::new(AtomicUsize::new(0));
        let config = PoolConfig {
            max_size: 1,
            min_idle: 0,
            ..Default::default()
        };
        let config = PoolConfig {
            on_release: Some(Arc::new({
                let count = Arc::clone(&on_release_count);
                move |_conn: &Connection| {
                    count.fetch_add(1, Ordering::SeqCst);
                }
            })),
            before_close: Some(Arc::new({
                let count = Arc::clone(&before_close_count);
                move |_conn: &mut Connection| {
                    count.fetch_add(1, Ordering::SeqCst);
                }
            })),
            ..config
        };
        let pool = helpers::start_pool(&options, config).await;
        let lease = pool.acquire().await.expect("接続の取得に失敗しました");

        let mut closing = Box::pin(pool.close_with_timeout(Duration::from_secs(5)));
        // 1 回目の poll で closed を立て、停止要求をマネージャへ送る。
        poll_fn(|cx| {
            assert!(
                closing.as_mut().poll(cx).is_pending(),
                "貸出中の接続があるのに停止が完了しました"
            );
            Poll::Ready(())
        })
        .await;

        // 停止中に返却する。貸出数の解放は close_with_timeout の待ちを
        // 妨げないが、フックは通常の返却と同じく呼ばれる必要がある。
        drop(lease);
        closing
            .await
            .expect("停止中の接続返却後の停止に失敗しました");

        assert_eq!(
            on_release_count.load(Ordering::SeqCst),
            1,
            "停止中の返却で on_release が呼ばれませんでした"
        );
        assert_eq!(
            before_close_count.load(Ordering::SeqCst),
            1,
            "停止中の返却で before_close が呼ばれませんでした"
        );
    }

    /// 同時に呼ばれた close が、進行中の停止処理の完了まで待つことを確認する。
    ///
    /// before_close を意図的に遅らせ、その間に 2 回目の close を呼ぶ。
    /// 既に closed が立っていることだけを理由に 2 回目が成功すると、
    /// 停止処理が終わる前に呼び出し側がプールを閉じたと誤認する。
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_concurrent_close_waits_for_shutdown_completion() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, Ordering};

        let (options, _node) = helpers::build_postgres_options().await;
        let hook_started = Arc::new(AtomicBool::new(false));
        let config = PoolConfig {
            max_size: 1,
            min_idle: 0,
            before_close: Some(Arc::new({
                let hook_started = Arc::clone(&hook_started);
                move |_conn: &mut Connection| {
                    hook_started.store(true, Ordering::SeqCst);
                    std::thread::sleep(Duration::from_millis(500));
                }
            })),
            ..Default::default()
        };
        let pool = helpers::start_pool(&options, config).await;

        // 停止時に before_close を通るよう、アイドル接続を 1 本用意する。
        drop(pool.acquire().await.expect("接続の取得に失敗しました"));
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            let stat = pool.stat().await.expect("統計の取得に失敗しました");
            if stat.idle == 1 {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "アイドル接続が用意されませんでした"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        let first = tokio::spawn({
            let pool = pool.clone();
            async move { pool.close().await }
        });
        while !hook_started.load(Ordering::SeqCst) {
            assert!(
                tokio::time::Instant::now() < deadline,
                "before_close が開始されませんでした"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        let second = tokio::time::timeout(Duration::from_millis(100), pool.close()).await;
        assert!(
            second.is_err(),
            "停止処理が完了する前に 2 回目の close が成功しました"
        );

        first
            .await
            .expect("停止タスクが失敗しました")
            .expect("1 回目の停止に失敗しました");
        pool.close()
            .await
            .expect("停止完了後の close が失敗しました");
    }

    /// 停止で後始末タスクを中断しても、before_close が呼ばれることを確認する。
    #[tokio::test]
    async fn test_close_calls_before_close_for_aborted_cleanup() {
        use std::future::pending;
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::sync::Semaphore;

        let (options, _node) = helpers::build_postgres_options().await;
        let started = Arc::new(Semaphore::new(0));
        let before_close_count = Arc::new(AtomicUsize::new(0));
        let config = PoolConfig {
            max_size: 1,
            min_idle: 0,
            before_close: Some(Arc::new({
                let count = Arc::clone(&before_close_count);
                move |_conn: &mut Connection| {
                    count.fetch_add(1, Ordering::SeqCst);
                }
            })),
            ..Default::default()
        }
        .with_after_release({
            let started = Arc::clone(&started);
            move |_conn| {
                let started = Arc::clone(&started);
                Box::pin(async move {
                    started.add_permits(1);
                    pending::<()>().await;
                    Ok(())
                })
            }
        });
        let pool = helpers::start_pool(&options, config).await;

        drop(pool.acquire().await.expect("接続の取得に失敗しました"));
        let permit = tokio::time::timeout(Duration::from_secs(5), started.acquire())
            .await
            .expect("after_release が実行されませんでした")
            .expect("after_release の開始通知を受け取れませんでした");
        drop(permit);

        pool.close().await.expect("プールの停止に失敗しました");
        assert_eq!(
            before_close_count.load(Ordering::SeqCst),
            1,
            "後始末タスクの中断で before_close が呼ばれませんでした"
        );
    }

    /// 停止で接続確立タスクを中断しても、before_close が呼ばれることを確認する。
    #[tokio::test]
    async fn test_close_calls_before_close_for_aborted_connector() {
        use std::future::pending;
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::sync::Semaphore;

        let (options, _node) = helpers::build_postgres_options().await;
        let started = Arc::new(Semaphore::new(0));
        let before_close_count = Arc::new(AtomicUsize::new(0));
        let config = PoolConfig {
            max_size: 1,
            min_idle: 0,
            before_close: Some(Arc::new({
                let count = Arc::clone(&before_close_count);
                move |_conn: &mut Connection| {
                    count.fetch_add(1, Ordering::SeqCst);
                }
            })),
            ..Default::default()
        }
        .with_after_connect({
            let started = Arc::clone(&started);
            move |_conn| {
                let started = Arc::clone(&started);
                Box::pin(async move {
                    started.add_permits(1);
                    pending::<()>().await;
                    Ok(())
                })
            }
        });
        let pool = helpers::start_pool(&options, config).await;

        let acquiring = tokio::spawn({
            let pool = pool.clone();
            async move { pool.acquire().await }
        });
        let permit = tokio::time::timeout(Duration::from_secs(5), started.acquire())
            .await
            .expect("after_connect が実行されませんでした")
            .expect("after_connect の開始通知を受け取れませんでした");
        drop(permit);

        pool.close().await.expect("プールの停止に失敗しました");
        let result = acquiring.await.expect("取得タスクが失敗しました");
        assert!(result.is_err(), "停止後も接続の取得が成功しました");
        assert_eq!(
            before_close_count.load(Ordering::SeqCst),
            1,
            "接続確立タスクの中断で before_close が呼ばれませんでした"
        );
    }

    /// 確立後フックのエラーで接続の確立が失敗することを確認する。
    #[tokio::test]
    async fn test_after_connect_error_rejects_the_connection() {
        let (options, _node) = helpers::build_postgres_options().await;
        let config = PoolConfig {
            max_size: 1,
            min_idle: 1,
            ..Default::default()
        }
        .with_after_connect(|_conn| {
            Box::pin(async { Err(Error::interface("initialization failed")) })
        });

        // 接続できないことによる失敗と区別するため、フックのエラーが
        // そのまま返ることまで確かめる。
        let error = Pool::start(options, config)
            .await
            .err()
            .expect("確立後フックのエラーでプールの起動が失敗しませんでした");
        assert_eq!(
            error.message(),
            "initialization failed",
            "確立後フックのエラーが返りませんでした"
        );
    }

    /// 貸出フックが拒否した接続を貸し出さないことを確認する。
    #[tokio::test]
    async fn test_on_acquire_can_reject_a_connection() {
        let (options, _node) = helpers::build_postgres_options().await;
        let config = PoolConfig {
            max_size: 1,
            min_idle: 0,
            acquire_timeout: Duration::from_secs(10),
            ..Default::default()
        }
        .with_on_acquire(|_conn| Box::pin(async { Err(Error::interface("rejected")) }));
        let pool = helpers::start_pool(&options, config).await;

        let error = pool
            .acquire()
            .await
            .err()
            .expect("拒否した接続が貸し出されました");
        assert_eq!(
            error.message(),
            "rejected",
            "貸出フックのエラーが返りませんでした"
        );
        let stat = pool.stat().await.expect("統計の取得に失敗しました");
        assert!(
            stat.discarded.rejected_by_hook >= 1,
            "貸出フックで破棄した接続の集計が一致しません"
        );
        pool.close().await.expect("プールの停止に失敗しました");
    }

    /// on_acquire の実行中に取得 Future が破棄された接続を再利用しない。
    ///
    /// フックが SET を実行した後に停止した状態で取得をキャンセルする。
    /// フックを呼ぶ前に破棄予定を立てていない実装では、接続が健全なまま
    /// アイドルへ戻り、次の取得で同じバックエンドが再利用される。
    #[tokio::test]
    async fn test_canceled_on_acquire_discards_the_connection() {
        use std::future::pending;
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
        use tokio::sync::Semaphore;

        let (options, _node) = helpers::build_postgres_options().await;
        let started = Arc::new(Semaphore::new(0));
        let observed_pid = Arc::new(AtomicU32::new(0));
        let first_invocation = Arc::new(AtomicBool::new(true));
        let config = PoolConfig {
            max_size: 1,
            min_idle: 0,
            acquire_timeout: Duration::from_secs(10),
            ..Default::default()
        }
        .with_on_acquire({
            let started = Arc::clone(&started);
            let observed_pid = Arc::clone(&observed_pid);
            let first_invocation = Arc::clone(&first_invocation);
            move |conn| {
                let started = Arc::clone(&started);
                let observed_pid = Arc::clone(&observed_pid);
                let first_invocation = Arc::clone(&first_invocation);
                Box::pin(async move {
                    conn.execute("SET application_name = 'interrupted-hook'", &[], false)
                        .await?;
                    // 最初の取得だけフックを停止させ、キャンセル後の取得は
                    // 通常どおり完了させる。フック自体が毎回停止すると、
                    // 再接続の検証ができない。
                    if first_invocation.swap(false, Ordering::SeqCst) {
                        observed_pid.store(conn.backend_process_id(), Ordering::SeqCst);
                        started.add_permits(1);
                        pending::<()>().await;
                    }
                    Ok(())
                })
            }
        });
        let pool = helpers::start_pool(&options, config).await;

        let acquiring = tokio::spawn({
            let pool = pool.clone();
            async move { pool.acquire().await }
        });
        let permit = tokio::time::timeout(Duration::from_secs(5), started.acquire())
            .await
            .expect("on_acquire が実行されませんでした")
            .expect("on_acquire の開始通知を受け取れませんでした");
        drop(permit);

        // フックが SET を実行した状態で取得をキャンセルする。
        acquiring.abort();
        let _ = acquiring.await;

        let lease = pool
            .acquire()
            .await
            .expect("キャンセル後の接続の取得に失敗しました");
        assert_ne!(
            lease.connection().backend_process_id(),
            observed_pid.load(Ordering::SeqCst),
            "on_acquire を中断した接続が再利用されました"
        );
        drop(lease);

        let stat = pool.stat().await.expect("統計の取得に失敗しました");
        assert_eq!(
            stat.discarded.rejected_by_hook, 1,
            "on_acquire を中断した接続の破棄が計上されていません"
        );
        pool.close().await.expect("プールの停止に失敗しました");
    }
}

mod recycling {
    use super::*;
    use shiguredo_tokio_postgres::pool::ConnectionHook;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// Clean がセッション状態を破棄することを確認する。
    #[tokio::test]
    async fn test_clean_recycling_discards_session_state() {
        let (options, _node) = helpers::build_postgres_options().await;
        let config = PoolConfig {
            max_size: 1,
            min_idle: 0,
            recycling: RecyclingMethod::Clean,
            ..Default::default()
        };
        let pool = helpers::start_pool(&options, config).await;

        {
            let mut pooled = pool.acquire().await.expect("接続の取得に失敗しました");
            pooled
                .execute("SET myapp.tenant = 'leaked'", &[], false)
                .await
                .expect("SET の実行に失敗しました");
            let row = pooled
                .query_one("SELECT current_setting('myapp.tenant', true)", &[])
                .await
                .expect("設定値の取得に失敗しました");
            assert_eq!(
                row.get_opt::<String>(0)
                    .expect("設定値を取得できません")
                    .as_deref(),
                Some("leaked"),
                "貸出中の設定値が一致しません"
            );
        }

        // max_size が 1 なので、後始末中の接続がアイドルに戻るまで待つ。
        let mut pooled = pool.acquire().await.expect("接続の再取得に失敗しました");
        let row = pooled
            .query_one("SELECT current_setting('myapp.tenant', true)", &[])
            .await
            .expect("設定値の取得に失敗しました");
        assert_ne!(
            row.get_opt::<String>(0)
                .expect("設定値を取得できません")
                .as_deref(),
            Some("leaked"),
            "DISCARD ALL の後にセッション設定が残っています"
        );
        drop(pooled);
        pool.close().await.expect("プールの停止に失敗しました");
    }

    /// 前の利用者が受け取った結果、NOTICE、非同期通知が、次の利用者に渡らないことを確認する。
    ///
    /// `DISCARD ALL` が消すのはサーバー側の状態だけで、クライアント側に読み込み済みの
    /// データは残る。同じ接続を借り直し、前の貸出で受け取ったデータが見えないことを確かめる。
    /// `Fast` は `LISTEN` の登録を次の利用者に持ち越すため、通知だけは残る。
    #[tokio::test]
    async fn test_release_discards_data_received_by_previous_lease() {
        let (options, _node) = helpers::build_postgres_options().await;
        for (recycling, keeps_notifications) in [
            (RecyclingMethod::Clean, false),
            (RecyclingMethod::Fast, true),
        ] {
            let config = PoolConfig {
                max_size: 1,
                min_idle: 0,
                ..Default::default()
            }
            .with_recycling(recycling.clone());
            let pool = helpers::start_pool(&options, config).await;

            let mut first = pool.acquire().await.expect("接続の取得に失敗しました");
            let pid = first.backend_process_id();
            // 自分自身への通知、NOTICE、結果行を受け取った状態で返却する。
            first
                .query("LISTEN lease_channel", false)
                .await
                .expect("LISTEN に失敗しました");
            first
                .query("NOTIFY lease_channel, 'payload of the first lease'", false)
                .await
                .expect("NOTIFY に失敗しました");
            first
                .query(
                    "DO $$ BEGIN RAISE NOTICE 'notice of the first lease'; END $$",
                    false,
                )
                .await
                .expect("NOTICE の発生に失敗しました");
            first
                .query("SELECT 'row of the first lease'", false)
                .await
                .expect("SELECT に失敗しました");
            assert!(
                first.result().is_some(),
                "返却前の接続に結果がなく、確認の前提が成り立ちません"
            );
            drop(first);

            let mut second = pool.acquire().await.expect("接続の再取得に失敗しました");
            // 別の接続では、前の貸出のデータが見えないのは当然である。
            assert_eq!(
                second.backend_process_id(),
                pid,
                "{recycling:?}: 接続が作り直されました"
            );
            assert!(
                second.result().is_none(),
                "{recycling:?}: 前の利用者の結果が残っています"
            );
            assert!(
                second.pop_notice().is_none(),
                "{recycling:?}: 前の利用者の NOTICE が残っています"
            );
            let payloads: Vec<String> = second
                .drain_notifications()
                .into_iter()
                .map(|notification| notification.payload)
                .collect();
            if keeps_notifications {
                assert_eq!(
                    payloads,
                    ["payload of the first lease"],
                    "{recycling:?}: 持ち越すはずの通知がありません"
                );
            } else {
                assert!(
                    payloads.is_empty(),
                    "{recycling:?}: 前の利用者の通知が残っています: {payloads:?}"
                );
            }
            drop(second);
            pool.close().await.expect("プールの停止に失敗しました");
        }
    }

    /// 破棄したトランザクションを持つ接続の返却で、ROLLBACK を 1 回だけ送ることを確認する。
    ///
    /// 2 回送ると、2 回目にサーバーは「トランザクションがない」警告 (SQLSTATE 25P01) を返す。
    /// Custom の後始末フックはロールバックの後に呼ばれるため、フックが受け取る NOTICE に
    /// この警告がないことで、余分な ROLLBACK を送っていないことを確かめる。
    /// 後始末に失敗すると接続は作り直されるため、借り直した接続が同じバックエンドで、
    /// フックがちょうど 1 回呼ばれたことも確かめる。
    #[tokio::test]
    async fn test_abandoned_transaction_is_rolled_back_once_on_release() {
        let (options, _node) = helpers::build_postgres_options().await;
        let notices = Arc::new(std::sync::Mutex::new(Vec::new()));
        let calls = Arc::new(AtomicUsize::new(0));
        let hook: ConnectionHook = Arc::new({
            let notices = notices.clone();
            let calls = calls.clone();
            move |conn| {
                let notices = notices.clone();
                let calls = calls.clone();
                Box::pin(async move {
                    calls.fetch_add(1, Ordering::Relaxed);
                    while let Some(notice) = conn.pop_notice() {
                        notices
                            .lock()
                            .expect("NOTICE の記録を取得できません")
                            .push(notice.code);
                    }
                    Ok(())
                })
            }
        });
        let config = PoolConfig {
            max_size: 1,
            min_idle: 0,
            ..Default::default()
        }
        .with_recycling(RecyclingMethod::Custom(hook));
        let pool = helpers::start_pool(&options, config).await;

        // トランザクションを終えずに破棄してから返却する。
        let pid = {
            let mut pooled = pool.acquire().await.expect("接続の取得に失敗しました");
            let pid = pooled.connection().backend_process_id();
            let transaction = pooled
                .connection_mut()
                .begin()
                .await
                .expect("トランザクションを開始できません");
            drop(transaction);
            pid
        };

        // 後始末を終えた同じ接続を借り直すと、トランザクションの外にある。
        let pooled = pool.acquire().await.expect("接続の再取得に失敗しました");
        assert_eq!(
            pooled.connection().backend_process_id(),
            pid,
            "後始末に失敗して接続が作り直されました"
        );
        assert_eq!(
            pooled.connection().transaction_status(),
            transaction_status::IDLE,
            "破棄したトランザクションがロールバックされていません"
        );
        assert_eq!(
            calls.load(Ordering::Relaxed),
            1,
            "返却時の後始末フックがちょうど 1 回呼ばれていません"
        );
        let notices = notices
            .lock()
            .expect("NOTICE の記録を取得できません")
            .clone();
        assert!(
            !notices.iter().any(|code| code == "25P01"),
            "返却時に余分な ROLLBACK を送りました: {notices:?}"
        );
        drop(pooled);
        pool.close().await.expect("プールの停止に失敗しました");
    }

    /// 後始末が期限切れになった接続は、キャンセル要求を送ってから閉じることを確認する。
    ///
    /// 要求の途中の接続をキャンセル要求なしで閉じると、サーバーは処理を続けたまま
    /// 接続の枠を持ち続け、プールの上限を超えるバックエンドが残る。後始末のフックで
    /// 30 秒の pg_sleep を実行し、後始末の期限 (5 秒) の後にバックエンドがすぐ終わることを
    /// 確かめる。
    #[tokio::test]
    async fn test_timed_out_cleanup_cancels_the_running_query() {
        let (options, _node) = helpers::build_postgres_options().await;
        let hook: ConnectionHook = Arc::new(|conn| {
            Box::pin(async move {
                conn.query("SELECT pg_sleep(30)", false).await?;
                Ok(())
            })
        });
        let config = PoolConfig {
            max_size: 1,
            min_idle: 0,
            ..Default::default()
        }
        .with_recycling(RecyclingMethod::Custom(hook));
        let pool = helpers::start_pool(&options, config).await;

        let pooled = pool.acquire().await.expect("接続の取得に失敗しました");
        let pid = pooled.connection().backend_process_id();
        drop(pooled);

        // 後始末の期限は 5 秒。キャンセル要求が届けば、その直後にバックエンドが終わる。
        // 届かなければ pg_sleep の 30 秒が終わるまで残る。
        let mut observer = helpers::connect(&options).await;
        helpers::wait_for_backend_exit(&mut observer, pid, Duration::from_secs(15)).await;
        pool.close().await.expect("プールの停止に失敗しました");
    }

    /// Custom の後始末フックが返却時に実行されることを確認する。
    #[tokio::test]
    async fn test_custom_recycling_runs_the_hook() {
        let (options, _node) = helpers::build_postgres_options().await;
        let count = Arc::new(AtomicUsize::new(0));
        let hook: ConnectionHook = Arc::new({
            let count = count.clone();
            move |conn| {
                let count = count.clone();
                Box::pin(async move {
                    count.fetch_add(1, Ordering::Relaxed);
                    conn.execute("SET myapp.recycled = 'yes'", &[], false)
                        .await?;
                    Ok(())
                })
            }
        });
        let config = PoolConfig {
            max_size: 1,
            min_idle: 0,
            ..Default::default()
        }
        .with_recycling(RecyclingMethod::Custom(hook));
        let pool = helpers::start_pool(&options, config).await;

        drop(pool.acquire().await.expect("接続の取得に失敗しました"));
        let mut pooled = pool.acquire().await.expect("接続の再取得に失敗しました");
        let row = pooled
            .query_one("SELECT current_setting('myapp.recycled', true)", &[])
            .await
            .expect("設定値の取得に失敗しました");
        assert_eq!(
            row.get_opt::<String>(0)
                .expect("設定値を取得できません")
                .as_deref(),
            Some("yes"),
            "Custom の後始末が実行されていません"
        );
        assert!(
            count.load(Ordering::Relaxed) >= 1,
            "Custom の後始末フックが呼ばれていません"
        );
        drop(pooled);
        pool.close().await.expect("プールの停止に失敗しました");
    }

    /// Custom の後始末の後に、貸出中に自動準備した文がサーバーに残らないことを確認する。
    ///
    /// 文キャッシュだけを消してサーバー側の文を解放しないと、名前を知る者のいない文が
    /// 接続の寿命まで積み上がる。同じ接続を 3 回借り、毎回の貸出の開始時点で
    /// サーバー上の準備済み文が 0 件であることを確かめる。
    #[tokio::test]
    async fn test_custom_recycling_releases_prepared_statements() {
        // 件数を数える問い合わせ自身も自動準備されるため、自身を除いて数える。
        const OTHER_STATEMENTS: &str = "SELECT COUNT(*) FROM pg_prepared_statements \
             WHERE statement NOT LIKE '%pg_prepared_statements%'";

        let (options, _node) = helpers::build_postgres_options().await;
        // 文を解放しないフック。フックの内容にかかわらず、文はプールが解放する。
        let hook: ConnectionHook = Arc::new(|conn| {
            Box::pin(async move {
                conn.execute(
                    "SELECT set_config('myapp.recycled', 'yes', false)",
                    &[],
                    false,
                )
                .await?;
                Ok(())
            })
        });
        let config = PoolConfig {
            max_size: 1,
            min_idle: 0,
            ..Default::default()
        }
        .with_recycling(RecyclingMethod::Custom(hook));
        let pool = helpers::start_pool(&options, config).await;

        let mut first_pid = None;
        for round in 0..3 {
            let mut pooled = pool.acquire().await.expect("接続の取得に失敗しました");
            // 同じ接続を使い回していなければ、文が残らないことの確認にならない。
            let pid = pooled.backend_process_id();
            assert_eq!(*first_pid.get_or_insert(pid), pid, "接続が作り直されました");
            let before = pooled
                .query_one(OTHER_STATEMENTS, &[])
                .await
                .expect("準備済み文の件数を取得できませんでした")
                .get::<i64>(0)
                .expect("件数を読み取れませんでした");
            assert_eq!(before, 0, "{round} 回目の貸出の開始時に文が残っています");

            // 貸出ごとに別の SQL を実行し、新しい文を自動準備させる。
            for index in 0..5 {
                let sql = format!("SELECT $1::int4 + {}", round * 10 + index);
                pooled
                    .query_one(&sql, &[Value::Int4(1)])
                    .await
                    .expect("問い合わせに失敗しました");
            }
            let during = pooled
                .query_one(OTHER_STATEMENTS, &[])
                .await
                .expect("準備済み文の件数を取得できませんでした")
                .get::<i64>(0)
                .expect("件数を読み取れませんでした");
            assert_eq!(during, 5, "貸出中の文が自動準備されていません");
            drop(pooled);
        }

        let stat = pool.stat().await.expect("統計の取得に失敗しました");
        assert_eq!(
            stat.discarded.recycle_failed, 0,
            "後始末に失敗した接続があります"
        );
        pool.close().await.expect("プールの停止に失敗しました");
    }

    /// Custom の後始末が失敗した接続を破棄し、統計へ計上する。
    #[tokio::test]
    async fn test_custom_recycling_error_discards_connection() {
        use shiguredo_tokio_postgres::error::Error;

        let (options, _node) = helpers::build_postgres_options().await;
        let hook: ConnectionHook =
            Arc::new(|_conn| Box::pin(async { Err(Error::interface("recycle failed in test")) }));
        let config = PoolConfig {
            max_size: 1,
            min_idle: 0,
            ..Default::default()
        }
        .with_recycling(RecyclingMethod::Custom(hook));
        let pool = helpers::start_pool(&options, config).await;

        let first = pool.acquire().await.expect("接続の取得に失敗しました");
        let first_pid = first.backend_process_id();
        drop(first);

        let second = pool
            .acquire()
            .await
            .expect("後始末失敗後の接続の取得に失敗しました");
        assert_ne!(
            second.backend_process_id(),
            first_pid,
            "後始末に失敗した接続が再利用されました"
        );
        drop(second);

        let stat = pool.stat().await.expect("統計の取得に失敗しました");
        assert_eq!(
            stat.discarded.recycle_failed, 1,
            "後始末失敗の破棄が計上されていません"
        );
        pool.close().await.expect("プールの停止に失敗しました");
    }

    /// 接続生成の差し替えが使われることを確認する。
    #[tokio::test]
    async fn test_connector_is_used_to_establish_connections() {
        let (options, _node) = helpers::build_postgres_options().await;
        let count = Arc::new(AtomicUsize::new(0));
        let config = PoolConfig {
            max_size: 1,
            min_idle: 0,
            ..Default::default()
        }
        .with_connector({
            let count = count.clone();
            move |options: ConnectOptions| {
                count.fetch_add(1, Ordering::Relaxed);
                Connection::connect(options)
            }
        });
        let pool = helpers::start_pool(&options, config).await;

        let pooled = pool.acquire().await.expect("接続の取得に失敗しました");
        assert!(
            count.load(Ordering::Relaxed) >= 1,
            "差し替えた接続生成処理が呼ばれていません"
        );
        drop(pooled);
        pool.close().await.expect("プールの停止に失敗しました");
    }

    /// 返却された接続のソケットが close_with_timeout の完了までに閉じることを確認する。
    #[tokio::test]
    async fn test_close_with_timeout_closes_returned_connections() {
        use std::future::{Future, poll_fn};
        use std::task::Poll;

        let (options, _node) = helpers::build_postgres_options().await;
        let pool = helpers::start_pool(
            &options,
            PoolConfig {
                max_size: 1,
                min_idle: 0,
                ..Default::default()
            },
        )
        .await;
        let pooled = pool.acquire().await.expect("接続の取得に失敗しました");
        let pid = pooled.backend_process_id();

        // 停止が貸出の返却を待っている間に返却するため、停止の Future を同じタスクから進める。
        let mut closing = Box::pin(pool.close_with_timeout(Duration::from_secs(5)));
        // 1 回目の poll で停止要求をマネージャへ送る。
        poll_fn(|cx| {
            assert!(
                closing.as_mut().poll(cx).is_pending(),
                "貸出中なのに停止が完了しました"
            );
            Poll::Ready(())
        })
        .await;
        // マネージャは要求を順に処理するため、停止要求の後に送った問い合わせが戻った時点で
        // 停止要求への応答は送られている。マネージャは停止後に終了するため、
        // 問い合わせ自体の結果は問わない。
        let _ = pool.stat().await;
        // 2 回目の poll で停止要求への応答を受け取り、貸出の返却待ちに入る。
        poll_fn(|cx| {
            assert!(
                closing.as_mut().poll(cx).is_pending(),
                "貸出中なのに停止が完了しました"
            );
            Poll::Ready(())
        })
        .await;
        drop(pooled);
        closing.await.expect("プールの停止に失敗しました");

        // 返却した接続のバックエンドが物理的に閉じられていることを確認する。
        let mut observer = helpers::connect(&options).await;
        helpers::wait_for_backend_exit(&mut observer, pid, Duration::from_secs(5)).await;
    }
}

/// アイドル接続の取得が LIFO で行われることを確認する。
///
/// 返却した順にアイドルキューへ並ぶのは、返却が同期的に完了する Fast だけである。
/// 既定の Clean は返却ごとに後始末のタスクを挟むため、キューへ戻る順序が後始末の
/// 完了順になり、返却順とは一致しない。
#[tokio::test]
async fn test_idle_connections_are_reused_in_lifo_order() {
    let (options, _node) = helpers::build_postgres_options().await;
    let pool = helpers::start_pool(
        &options,
        PoolConfig {
            max_size: 2,
            min_idle: 0,
            recycling: RecyclingMethod::Fast,
            ..Default::default()
        },
    )
    .await;

    let first = pool.acquire().await.expect("接続の取得に失敗しました");
    let second = pool.acquire().await.expect("接続の取得に失敗しました");
    let first_id = first.backend_process_id();
    let second_id = second.backend_process_id();
    assert_ne!(
        first_id, second_id,
        "別々に取得した接続が同じバックエンドでした"
    );

    // 古い接続、新しい接続の順にアイドルへ戻す。
    drop(first);
    drop(second);

    // LIFO では直近に返却した接続から再利用する。
    let newest = pool.acquire().await.expect("接続の取得に失敗しました");
    assert_eq!(
        newest.backend_process_id(),
        second_id,
        "直近に返却した接続が再利用されませんでした"
    );
    // 1 本目は保持したまま 2 本目を取り出す。返却すると同じ接続が
    // 末尾へ戻り、次の取得でも同じ接続が返ってしまうためである。
    let oldest = pool.acquire().await.expect("接続の取得に失敗しました");
    assert_eq!(
        oldest.backend_process_id(),
        first_id,
        "古い接続が再利用されませんでした"
    );
    drop(newest);
    drop(oldest);
    pool.close().await.expect("プールの停止に失敗しました");
}

/// 使われないアイドル接続が LIFO により期限切れで縮退することを確認する。
///
/// 返却した接続を次の取得がそのまま受け取れるのは、返却が同期的に完了する Fast だけ
/// である。既定の Clean では、返却した接続が後始末を終える前に次の取得が来ると
/// もう一方の接続を貸し出すため、2 本が交互に使われて縮退しない。
#[tokio::test]
async fn test_lifo_shrinks_unused_idle_connections() {
    let (options, _node) = helpers::build_postgres_options().await;
    let pool = helpers::start_pool(
        &options,
        PoolConfig {
            max_size: 2,
            min_idle: 1,
            max_idle_time: Duration::from_millis(50),
            health_check_interval: Duration::from_millis(25),
            recycling: RecyclingMethod::Fast,
            ..Default::default()
        },
    )
    .await;

    let first = pool.acquire().await.expect("接続の取得に失敗しました");
    let second = pool.acquire().await.expect("接続の取得に失敗しました");
    drop(first);
    drop(second);

    // 片方だけを繰り返し使う。LIFO なので同じ接続が再利用され、
    // もう一方はアイドルのまま期限切れになる。FIFO では 2 本が交互に
    // 使われてどちらも期限切れにならないため、破棄の発生で判別できる。
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    let mut shrunk = false;
    for _ in 0..40 {
        let lease = pool.acquire().await.expect("接続の取得に失敗しました");
        tokio::time::sleep(Duration::from_millis(10)).await;
        let stat = pool.stat().await.expect("統計の取得に失敗しました");
        if stat.discarded.idle_expired >= 1 && stat.idle == 1 {
            shrunk = true;
            drop(lease);
            break;
        }
        drop(lease);
        assert!(
            std::time::Instant::now() < deadline,
            "使われないアイドル接続が縮退しませんでした"
        );
    }
    assert!(shrunk, "使われないアイドル接続が縮退しませんでした");
    pool.close().await.expect("プールの停止に失敗しました");
}

mod fast_acquire_path {
    use super::*;
    use shiguredo_tokio_postgres::pool::{Pool, PooledConnection};
    use std::future::{Future, poll_fn};
    use std::task::Poll;
    use tokio::time::Instant;

    /// 末尾に寿命切れの接続が残る状態まで進めたプールと、2 本のバックエンド ID を返す。
    ///
    /// 1 本目を作成して 400ms 待ってから 2 本目を作成し、1 本目の作成から
    /// 2.45 秒の時点で 2 本目、1 本目の順に返却する。返却時点では 2 本とも
    /// 寿命内で、LIFO の末尾 (最後に返却した 1 本目) は 3.05 秒の時点で寿命切れになる。
    ///
    /// 返却順がそのままアイドルキューの順序になるよう、設定には Fast を指定すること。
    async fn prepare_lifetime_expired_tail(
        options: &ConnectOptions,
        config: PoolConfig,
    ) -> (Pool, u32, u32) {
        let pool = helpers::start_pool(options, config).await;
        let first = pool.acquire().await.expect("1 本目の取得に失敗しました");
        let first_pid = first.backend_process_id();
        // 1 本目の作成時刻は取得の復帰より前なので、ここを起点にすると
        // 1 本目の年齢は経過時間以上になる。
        let started = Instant::now();
        // 2 本目の作成を 1 本目から 400ms 遅らせる。
        tokio::time::sleep_until(started + Duration::from_millis(400)).await;
        let second = pool.acquire().await.expect("2 本目の取得に失敗しました");
        let second_pid = second.backend_process_id();
        assert_ne!(
            first_pid, second_pid,
            "別々に取得した接続が同じバックエンドでした"
        );
        // 返却時点でどちらも寿命内になるよう、1 本目の作成から 2.45 秒まで待つ。
        tokio::time::sleep_until(started + Duration::from_millis(2450)).await;
        // LIFO の末尾に寿命切れの 1 本目を残すため、2 本目を先に返す。
        drop(second);
        drop(first);
        // 1 本目の作成から 3.05 秒の時点にする。1 本目は寿命切れ、2 本目は寿命内である。
        tokio::time::sleep_until(started + Duration::from_millis(3050)).await;
        (pool, first_pid, second_pid)
    }

    /// マネージャタスクを poll せずに、取得を 1 回の poll で完了させる。
    ///
    /// 通常経路の `request_connection` による応答待ちが入ると `Pending` になるため、
    /// 同じタスクから 1 回 poll するだけで同期的に完了したことを判別できる。
    async fn acquire_in_one_poll(pool: &Pool) -> PooledConnection {
        let mut acquiring = Box::pin(pool.acquire());
        poll_fn(|cx| match acquiring.as_mut().poll(cx) {
            Poll::Ready(result) => Poll::Ready(result),
            Poll::Pending => panic!("同期的に完了するはずの取得が Pending になりました"),
        })
        .await
        .expect("同期経路の取得に失敗しました")
    }

    /// 末尾の寿命切れの接続を捨てて、次の健全な接続を同期的に返すことを確認する。
    #[tokio::test]
    async fn test_expired_tail_is_skipped_synchronously() {
        let (options, _node) = helpers::build_postgres_options().await;
        let (pool, first_pid, second_pid) = prepare_lifetime_expired_tail(
            &options,
            PoolConfig {
                max_size: 2,
                min_idle: 0,
                max_lifetime: Duration::from_secs(3),
                health_check_interval: Duration::from_secs(10),
                // 返却順をアイドルキューの順序にし、取得を同期経路で完了させる。
                recycling: RecyclingMethod::Fast,
                ..Default::default()
            },
        )
        .await;

        let lease = acquire_in_one_poll(&pool).await;
        assert_eq!(
            lease.backend_process_id(),
            second_pid,
            "寿命切れの接続を飛ばして健全な接続を貸し出していません"
        );
        assert_ne!(
            lease.backend_process_id(),
            first_pid,
            "寿命切れの接続が貸し出されました"
        );
        drop(lease);

        // 破棄依頼は取得要求より前に送っているため、統計では処理済みになっている。
        let stat = pool.stat().await.expect("統計の取得に失敗しました");
        assert_eq!(
            stat.discarded.lifetime_expired, 1,
            "寿命切れで破棄した接続の集計が一致しません"
        );
        pool.close().await.expect("プールの停止に失敗しました");
    }

    /// 同期経路を無効にしても、通常経路のループが寿命切れの接続を捨てて次を返すことを確認する。
    #[tokio::test]
    async fn test_fast_acquire_loop_discards_expired_connection() {
        let (options, _node) = helpers::build_postgres_options().await;
        let (pool, first_pid, second_pid) = prepare_lifetime_expired_tail(
            &options,
            PoolConfig {
                max_size: 2,
                min_idle: 0,
                max_lifetime: Duration::from_secs(3),
                health_check_interval: Duration::from_secs(10),
                // 返却順をアイドルキューの順序にする。
                recycling: RecyclingMethod::Fast,
                ..Default::default()
            }
            // 何もしない貸出フックを設定し、同期経路を使わせない。
            .with_on_acquire(|_conn| Box::pin(async { Ok(()) })),
        )
        .await;

        let lease = acquire_in_one_poll(&pool).await;
        assert_eq!(
            lease.backend_process_id(),
            second_pid,
            "ループが寿命切れの接続を飛ばして健全な接続を貸し出していません"
        );
        assert_ne!(
            lease.backend_process_id(),
            first_pid,
            "寿命切れの接続が貸し出されました"
        );
        drop(lease);

        let stat = pool.stat().await.expect("統計の取得に失敗しました");
        assert_eq!(
            stat.discarded.lifetime_expired, 1,
            "寿命切れで破棄した接続の集計が一致しません"
        );
        pool.close().await.expect("プールの停止に失敗しました");
    }

    /// タイムアウト 0 では待機せず、同期的に完了できる取得だけが成功することを確認する。
    ///
    /// 返却の直後にアイドル接続があることを前提にするため、返却が同期的に完了する
    /// Fast を使う。既定の Clean では、返却した接続が後始末を終えるまでアイドルに
    /// 戻らない。
    #[tokio::test]
    async fn test_zero_timeout_only_completes_synchronously() {
        let (options, _node) = helpers::build_postgres_options().await;
        let pool = helpers::start_pool(
            &options,
            PoolConfig {
                max_size: 1,
                min_idle: 0,
                recycling: RecyclingMethod::Fast,
                ..Default::default()
            },
        )
        .await;

        // 接続がない状態では、接続の確立を待たずにタイムアウトする。
        let result = pool.acquire_with_timeout(Duration::ZERO).await;
        assert!(
            result.is_err(),
            "接続がないのにタイムアウト 0 の取得が成功しました"
        );

        // アイドル接続がある状態では、タイムアウト 0 でも同期的に取得できる。
        let lease = pool.acquire().await.expect("接続の取得に失敗しました");
        drop(lease);
        let lease = pool
            .acquire_with_timeout(Duration::ZERO)
            .await
            .expect("アイドル接続があるのにタイムアウト 0 の取得に失敗しました");
        drop(lease);
        pool.close().await.expect("プールの停止に失敗しました");
    }

    /// 高速経路の取得でも貸出数と取得時間の合計が加算されることを確認する。
    ///
    /// 返却の直後にアイドル接続があることを前提にするため、返却が同期的に完了する
    /// Fast を使う。
    #[tokio::test]
    async fn test_fast_acquire_records_stats() {
        let (options, _node) = helpers::build_postgres_options().await;
        let pool = helpers::start_pool(
            &options,
            PoolConfig {
                max_size: 1,
                min_idle: 0,
                recycling: RecyclingMethod::Fast,
                ..Default::default()
            },
        )
        .await;

        // 最初の取得は接続を確立するため、マネージャを介する。
        let lease = pool.acquire().await.expect("接続の取得に失敗しました");
        drop(lease);
        let before = pool.stat().await.expect("統計の取得に失敗しました");
        assert_eq!(before.acquired_total, 1, "貸出数の合計が一致しません");
        assert!(
            before.acquire_duration_total > Duration::ZERO,
            "取得時間の合計が記録されていません"
        );

        // アイドル接続があるため、マネージャを poll しなくても高速経路で完了する。
        let lease = acquire_in_one_poll(&pool).await;
        let after = pool.stat().await.expect("統計の取得に失敗しました");
        assert_eq!(
            after.acquired_total, 2,
            "高速経路の貸出が貸出数の合計に加算されていません"
        );
        assert!(
            after.acquire_duration_total >= before.acquire_duration_total,
            "高速経路の取得時間が合計から減りました"
        );
        drop(lease);
        pool.close().await.expect("プールの停止に失敗しました");
    }
}

/// 破棄対象がない点検の前後で、アイドル接続の順序が変わらないことを確認する。
///
/// 返却順をアイドルキューの順序にするため、返却が同期的に完了する Fast を使う。
#[tokio::test]
async fn test_evict_idle_keeps_healthy_connections_in_order() {
    let (options, _node) = helpers::build_postgres_options().await;
    let pool = helpers::start_pool(
        &options,
        PoolConfig {
            max_size: 3,
            min_idle: 0,
            max_idle_time: Duration::from_secs(60),
            max_lifetime: Duration::from_secs(60),
            health_check_interval: Duration::from_millis(50),
            recycling: RecyclingMethod::Fast,
            ..Default::default()
        },
    )
    .await;

    // 3 本を同時に保持してから、作成順に返却する。
    let first = pool.acquire().await.expect("接続の取得に失敗しました");
    let second = pool.acquire().await.expect("接続の取得に失敗しました");
    let third = pool.acquire().await.expect("接続の取得に失敗しました");
    let first_id = first.backend_process_id();
    let second_id = second.backend_process_id();
    let third_id = third.backend_process_id();
    drop(first);
    drop(second);
    drop(third);

    // 点検を複数回またいでも順序は変わらない。
    tokio::time::sleep(Duration::from_millis(200)).await;

    let newest = pool.acquire().await.expect("接続の取得に失敗しました");
    assert_eq!(
        newest.backend_process_id(),
        third_id,
        "末尾の接続が先に貸し出されませんでした"
    );
    let middle = pool.acquire().await.expect("接続の取得に失敗しました");
    assert_eq!(
        middle.backend_process_id(),
        second_id,
        "中央の接続の順序が変わりました"
    );
    let oldest = pool.acquire().await.expect("接続の取得に失敗しました");
    assert_eq!(
        oldest.backend_process_id(),
        first_id,
        "先頭の接続の順序が変わりました"
    );
    drop(newest);
    drop(middle);
    drop(oldest);
    pool.close().await.expect("プールの停止に失敗しました");
}

/// 寿命切れのアイドル接続を点検で破棄しても、残りの順序が保たれることを確認する。
///
/// 返却順をアイドルキューの順序にするため、返却が同期的に完了する Fast を使う。
#[tokio::test]
async fn test_evict_idle_removes_expired_connection_and_keeps_order() {
    let (options, _node) = helpers::build_postgres_options().await;
    let pool = helpers::start_pool(
        &options,
        PoolConfig {
            max_size: 3,
            min_idle: 0,
            max_idle_time: Duration::from_secs(60),
            max_lifetime: Duration::from_secs(3),
            health_check_interval: Duration::from_millis(50),
            recycling: RecyclingMethod::Fast,
            ..Default::default()
        },
    )
    .await;

    // 400ms 間隔で 3 本を作成し、保持したままにする。1 本目の作成は取得の
    // 復帰より前なので、取得後の時刻を基準にすると 1 本目の年齢は経過時間以上になる。
    let first = pool.acquire().await.expect("接続の取得に失敗しました");
    let started = tokio::time::Instant::now();
    tokio::time::sleep_until(started + Duration::from_millis(400)).await;
    let second = pool.acquire().await.expect("接続の取得に失敗しました");
    tokio::time::sleep_until(started + Duration::from_millis(800)).await;
    let third = pool.acquire().await.expect("接続の取得に失敗しました");
    let first_id = first.backend_process_id();
    let second_id = second.backend_process_id();
    let third_id = third.backend_process_id();
    assert_ne!(
        first_id, second_id,
        "別々に取得した接続が同じバックエンドでした"
    );

    // 3 本目、1 本目、2 本目の順に返却する。返却順 (idle_since) では末尾が
    // 最も新しく先頭が最も古い。寿命切れになる 1 本目を末尾以外の位置に
    // 置き、削除後の詰め直しを検証できるようにする。
    drop(third);
    drop(first);
    drop(second);

    // 1 本目だけが寿命切れになる時刻まで待つ。
    tokio::time::sleep_until(started + Duration::from_millis(3050)).await;
    let deadline = std::time::Instant::now() + Duration::from_millis(250);
    loop {
        let stat = pool.stat().await.expect("統計の取得に失敗しました");
        if stat.discarded.lifetime_expired >= 1 {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "寿命切れのアイドル接続が点検で破棄されませんでした"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // 寿命切れの 1 本目は消え、2 本目、3 本目の順で貸し出される。
    let middle = pool.acquire().await.expect("接続の取得に失敗しました");
    assert_eq!(
        middle.backend_process_id(),
        second_id,
        "寿命切れの破棄後の順序が変わりました"
    );
    let newest = pool.acquire().await.expect("接続の取得に失敗しました");
    assert_eq!(
        newest.backend_process_id(),
        third_id,
        "残った接続の順序が変わりました"
    );
    drop(middle);
    drop(newest);
    pool.close().await.expect("プールの停止に失敗しました");
}

/// `after_connect` が `connect_timeout` を超えたらプールの起動を失敗させる。
#[tokio::test]
async fn test_after_connect_timeout_fails_startup() {
    helpers::init_tracing();
    let (mut options, _node) = helpers::build_postgres_options().await;
    options.connect_timeout = Duration::from_secs(1);
    let config = PoolConfig {
        max_size: 1,
        min_idle: 1,
        ..Default::default()
    }
    .with_after_connect(|_conn| {
        Box::pin(async {
            tokio::time::sleep(Duration::from_secs(5)).await;
            Ok(())
        })
    });
    let started = std::time::Instant::now();
    let result = shiguredo_tokio_postgres::pool::Pool::start(options, config).await;
    assert!(result.is_err(), "after_connect の超過を検出しませんでした");
    assert!(
        started.elapsed() < Duration::from_secs(4),
        "after_connect のタイムアウトが効いていません"
    );
}

/// 起動時に `min_idle` 本を確立し、破棄で減った分を補充することを確認する。
///
/// サーバーのバックエンド数ではなくプールの統計で確かめる。サーバーには補助プロセスの
/// 行が常にあるため、バックエンド数ではプールの接続数を判別できない。
#[tokio::test]
async fn test_min_idle_is_replenished_after_discard() {
    helpers::init_tracing();
    let (options, _node) = helpers::build_postgres_options().await;
    let config = PoolConfig {
        max_size: 4,
        min_idle: 2,
        acquire_timeout: Duration::from_secs(30),
        // 補充は破棄の完了を契機に行われる。定期点検による補充と区別するため、
        // 点検の間隔をテストの所要時間より長くする。
        health_check_interval: Duration::from_secs(600),
        ..Default::default()
    };
    let pool = helpers::start_pool(&options, config).await;

    // 起動が完了した時点で、min_idle 本がアイドルになっている。
    let stat = pool.stat().await.expect("統計の取得に失敗しました");
    assert_eq!(stat.idle, 2, "起動時に min_idle 本が確立されていません");
    assert_eq!(stat.created_total, 2, "確立した接続の集計が一致しません");

    // 2 本を貸し出したまま破棄し、アイドル接続をなくす。
    let first = pool.acquire().await.expect("接続の取得に失敗しました");
    let second = pool.acquire().await.expect("接続の取得に失敗しました");
    first.discard();
    second.discard();

    // 補充は別タスクで接続を確立するため、完了を期限付きで待つ。
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        let stat = pool.stat().await.expect("統計の取得に失敗しました");
        if stat.idle == 2 {
            assert_eq!(
                stat.discarded.explicit, 2,
                "明示的な破棄の集計が一致しません"
            );
            assert_eq!(stat.created_total, 4, "破棄した本数だけ補充されていません");
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "min_idle まで補充されませんでした"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    pool.close().await.expect("プールの停止に失敗しました");
}

/// 応答待ちのまま返却・破棄された接続の処理が、サーバー側に残らないことを確認する。
///
/// キャンセルを要求せずにソケットを閉じると、サーバー側の処理は最後まで続く。
/// プールは枠を解放して新しい接続を作るため、プールの外に `max_size` を超える
/// バックエンドが残る。返却 (貸出の破棄) と明示的な破棄の両方を確かめる。
#[tokio::test]
async fn test_abandoned_request_is_canceled_on_release() {
    helpers::init_tracing();
    let (options, _node) = helpers::build_postgres_options().await;
    let pool = helpers::start_pool(
        &options,
        PoolConfig {
            max_size: 1,
            min_idle: 0,
            ..Default::default()
        },
    )
    .await;
    let mut observer = helpers::connect(&options).await;
    let sql = "SELECT pg_sleep(30)";

    for explicit_discard in [false, true] {
        let mut lease = pool.acquire().await.expect("接続の取得に失敗しました");
        let pid = lease.backend_process_id();

        // 実行中の Future を破棄する。接続は応答待ちのまま残る。
        let abandoned =
            tokio::time::timeout(Duration::from_millis(500), lease.query(sql, false)).await;
        assert!(abandoned.is_err(), "30 秒かかるクエリが完了しました");
        assert!(
            helpers::backend_is_running(&mut observer, pid, sql).await,
            "破棄したクエリがサーバーで実行中になっていません"
        );

        if explicit_discard {
            lease.discard();
        } else {
            drop(lease);
        }

        // キャンセルしなければ、バックエンドは pg_sleep が終わる 30 秒後まで残る。
        helpers::wait_for_backend_exit(&mut observer, pid, Duration::from_secs(10)).await;
    }

    // 破棄が完了すると枠が空き、新しい接続を取得できる。
    let lease = pool
        .acquire()
        .await
        .expect("破棄後の接続の取得に失敗しました");
    drop(lease);
    let stat = pool.stat().await.expect("統計の取得に失敗しました");
    assert_eq!(
        stat.discarded.unsynchronized, 1,
        "応答待ちのまま返却した接続の集計が一致しません"
    );
    assert_eq!(
        stat.discarded.explicit, 1,
        "明示的に破棄した接続の集計が一致しません"
    );
    pool.close().await.expect("プールの停止に失敗しました");
}

/// 0 秒の取得が、健全なアイドル接続を破棄しないことを確認する。
#[tokio::test]
async fn test_zero_timeout_does_not_discard_idle_connection() {
    helpers::init_tracing();
    let (options, _node) = helpers::build_postgres_options().await;
    let config = PoolConfig {
        max_size: 1,
        min_idle: 1,
        acquire_timeout: Duration::from_secs(5),
        ..Default::default()
    };
    let pool = helpers::start_pool(&options, config).await;
    // 生存確認の対象になるまでアイドルにする。
    tokio::time::sleep(Duration::from_millis(1200)).await;
    let result = pool.acquire_with_timeout(Duration::ZERO).await;
    assert!(result.is_err(), "0 秒の取得が待機しました");
    let stat = pool.stat().await.expect("統計の取得に失敗しました");
    assert_eq!(
        stat.discarded.ping_failed, 0,
        "健全なアイドル接続を破棄しました"
    );
    assert_eq!(stat.idle, 1, "アイドル接続が失われました");
    pool.close().await.expect("プールの停止に失敗しました");
}

mod convenience {
    use super::*;

    /// プールのクエリ系メソッドが結果を返し、接続を返却することを確認する。
    ///
    /// 成功する取得・サーバーエラーになる取得・行数検査で失敗する取得を混在させ、
    /// いずれも接続が破棄されずに同じ接続で次の操作を行えることを統計で検証する。
    #[tokio::test]
    async fn test_pool_query_methods() {
        helpers::init_tracing();
        let (options, _node) = helpers::build_postgres_options().await;
        let pool = helpers::start_pool(
            &options,
            PoolConfig {
                max_size: 1,
                min_idle: 0,
                acquire_timeout: Duration::from_secs(10),
                // 返却直後に接続がアイドルへ戻ることを決定的に確かめるため、
                // 後始末をしない Fast を使う。
                recycling: RecyclingMethod::Fast,
                ..Default::default()
            },
        )
        .await;

        pool.ping().await.expect("ping に失敗しました");

        // 同じ接続で使い続けられる一時テーブルを準備する。
        let mut create = Batch::new();
        create.append(
            "CREATE TEMP TABLE pool_query_items (
                id SERIAL PRIMARY KEY,
                name TEXT NOT NULL,
                quantity INTEGER NOT NULL
            )",
            &[],
        );
        let results = pool
            .batch_execute(create)
            .await
            .expect("一時テーブルの作成に失敗しました");
        assert_eq!(results.len(), 1, "結果の数が一致しません");
        assert!(results[0].is_ok(), "一時テーブルの作成に失敗しました");

        // execute は影響行数を返す。
        let inserted = pool
            .execute(
                "INSERT INTO pool_query_items (name, quantity) VALUES ($1, $2)",
                &[Value::Text("apple".to_string()), Value::Int4(5)],
            )
            .await
            .expect("INSERT の実行に失敗しました");
        assert_eq!(inserted, 1, "INSERT の影響行数が一致しません");
        let inserted = pool
            .execute(
                "INSERT INTO pool_query_items (name, quantity) VALUES ($1, $2)",
                &[Value::Text("banana".to_string()), Value::Int4(3)],
            )
            .await
            .expect("INSERT の実行に失敗しました");
        assert_eq!(inserted, 1, "INSERT の影響行数が一致しません");

        // サーバーエラーになっても接続は再利用でき、次の操作を続けられる。
        let error = pool
            .execute(
                "INSERT INTO pool_missing_table (value) VALUES ($1)",
                &[Value::Int4(1)],
            )
            .await;
        assert!(
            error.is_err(),
            "存在しないテーブルへの INSERT が成功しました"
        );

        // query_all はすべての行を返す。
        let rows = pool
            .query_all(
                "SELECT name, quantity FROM pool_query_items ORDER BY id",
                &[],
            )
            .await
            .expect("query_all に失敗しました");
        assert_eq!(rows.len(), 2, "query_all の行数が一致しません");
        assert_eq!(
            rows[0].get::<String>(0).expect("name を取得できません"),
            "apple",
            "1 行目の name が一致しません"
        );
        assert_eq!(
            rows[0].get::<i32>(1).expect("quantity を取得できません"),
            5,
            "1 行目の quantity が一致しません"
        );
        assert_eq!(
            rows[1].get::<String>(0).expect("name を取得できません"),
            "banana",
            "2 行目の name が一致しません"
        );

        // query_one はちょうど 1 行のときだけ成功する。
        let row = pool
            .query_one(
                "SELECT name, quantity FROM pool_query_items WHERE name = $1",
                &[Value::Text("apple".to_string())],
            )
            .await
            .expect("query_one に失敗しました");
        assert_eq!(
            row.get::<String>(0).expect("name を取得できません"),
            "apple",
            "query_one の name が一致しません"
        );
        assert_eq!(
            row.get::<i32>(1).expect("quantity を取得できません"),
            5,
            "query_one の quantity が一致しません"
        );
        let error = pool
            .query_one(
                "SELECT id FROM pool_query_items WHERE name = $1",
                &[Value::Text("missing".to_string())],
            )
            .await;
        assert!(error.is_err(), "0 行の query_one が成功しました");
        let error = pool.query_one("SELECT id FROM pool_query_items", &[]).await;
        assert!(error.is_err(), "2 行の query_one が成功しました");

        // query_opt は 0 行なら None、1 行なら Some を返し、2 行以上はエラーにする。
        let row = pool
            .query_opt(
                "SELECT id FROM pool_query_items WHERE name = $1",
                &[Value::Text("missing".to_string())],
            )
            .await
            .expect("query_opt に失敗しました");
        assert!(row.is_none(), "0 行の query_opt が Some を返しました");
        let row = pool
            .query_opt(
                "SELECT name FROM pool_query_items WHERE name = $1",
                &[Value::Text("banana".to_string())],
            )
            .await
            .expect("query_opt に失敗しました")
            .expect("1 行の query_opt が None を返しました");
        assert_eq!(
            row.get::<String>(0).expect("name を取得できません"),
            "banana",
            "query_opt の name が一致しません"
        );
        let error = pool.query_opt("SELECT id FROM pool_query_items", &[]).await;
        assert!(error.is_err(), "2 行の query_opt が成功しました");

        // エラーが続いた後も同じ接続で疎通できる。
        pool.ping().await.expect("エラー後の ping に失敗しました");

        let stat = pool.stat().await.expect("統計の取得に失敗しました");
        assert_eq!(stat.active, 0, "貸出中の接続が残っています");
        assert_eq!(stat.idle, 1, "返却された接続がアイドルにありません");
        assert_eq!(stat.total, 1, "接続数が一致しません");
        assert_eq!(
            stat.created_total, 1,
            "クエリのエラーで接続が破棄されました"
        );
        assert_eq!(stat.closed_total, 0, "接続が破棄されました");
        assert_eq!(
            stat.acquired_total, 13,
            "メソッドごとの貸出数が統計に反映されていません"
        );
        pool.close().await.expect("プールの停止に失敗しました");
    }

    /// プールのバッチ・COPY メソッドが結果を返し、接続を返却することを確認する。
    ///
    /// バッチの途中エラーと不正な COPY データのエラーでも、接続が同期済みなら
    /// 破棄されずに再利用されることを統計で検証する。
    #[tokio::test]
    async fn test_pool_batch_and_copy_methods() {
        helpers::init_tracing();
        let (options, _node) = helpers::build_postgres_options().await;
        let pool = helpers::start_pool(
            &options,
            PoolConfig {
                max_size: 1,
                min_idle: 0,
                acquire_timeout: Duration::from_secs(10),
                // 返却直後に接続がアイドルへ戻ることを決定的に確かめるため、
                // 後始末をしない Fast を使う。
                recycling: RecyclingMethod::Fast,
                ..Default::default()
            },
        )
        .await;

        // batch_execute で一時テーブルを作り、複数ステートメントの結果を取得する。
        let mut batch = Batch::new();
        batch.append(
            "CREATE TEMP TABLE pool_copy_items (id INTEGER NOT NULL, name TEXT NOT NULL)",
            &[],
        );
        batch.append(
            "INSERT INTO pool_copy_items (id, name) VALUES ($1, $2)",
            &[Value::Int4(1), Value::Text("one".to_string())],
        );
        batch.append(
            "INSERT INTO pool_copy_items (id, name) VALUES ($1, $2)",
            &[Value::Int4(2), Value::Text("two".to_string())],
        );
        let results = pool
            .batch_execute(batch)
            .await
            .expect("バッチの実行に失敗しました");
        assert_eq!(results.len(), 3, "バッチの結果数が一致しません");
        assert!(results[0].is_ok(), "一時テーブルの作成に失敗しました");
        assert_eq!(
            *results[1].as_ref().expect("2 件目の結果"),
            1,
            "2 件目の影響行数が一致しません"
        );
        assert_eq!(
            *results[2].as_ref().expect("3 件目の結果"),
            1,
            "3 件目の影響行数が一致しません"
        );

        // copy_in は取り込んだ行数を返す。
        let copied = pool
            .copy_in(
                "COPY pool_copy_items (id, name) FROM STDIN",
                b"3\tthree\n4\tfour\n",
            )
            .await
            .expect("copy_in に失敗しました");
        assert_eq!(copied, 2, "copy_in の行数が一致しません");

        // copy_out は全データを返す。行順を確定させるため ORDER BY を使う。
        let data = pool
            .copy_out("COPY (SELECT id, name FROM pool_copy_items ORDER BY id) TO STDOUT")
            .await
            .expect("copy_out に失敗しました");
        assert_eq!(
            String::from_utf8(data).expect("COPY のデータが UTF-8 ではありません"),
            "1\tone\n2\ttwo\n3\tthree\n4\tfour\n",
            "copy_out のデータが一致しません"
        );

        // バッチの途中でエラーになった場合、変更は取り消され、接続は再利用できる。
        let mut batch = Batch::new();
        batch.append(
            "INSERT INTO pool_copy_items (id, name) VALUES ($1, $2)",
            &[Value::Int4(5), Value::Text("five".to_string())],
        );
        batch.append("INSERT INTO pool_missing_table (value) VALUES (1)", &[]);
        batch.append(
            "INSERT INTO pool_copy_items (id, name) VALUES ($1, $2)",
            &[Value::Int4(6), Value::Text("six".to_string())],
        );
        let results = pool
            .batch_execute(batch)
            .await
            .expect("バッチの実行に失敗しました");
        assert_eq!(results.len(), 3, "バッチの結果数が一致しません");
        assert_eq!(
            *results[0].as_ref().expect("1 件目の結果"),
            1,
            "1 件目の影響行数が一致しません"
        );
        assert!(
            matches!(&results[1], Err(error) if error.code() == Some("42P01")),
            "2 件目がテーブル不存在のエラーではありません"
        );
        assert!(results[2].is_err(), "エラー後の 3 件目が成功しました");
        let row = pool
            .query_one("SELECT COUNT(*) FROM pool_copy_items", &[])
            .await
            .expect("件数の取得に失敗しました");
        assert_eq!(
            row.get::<i64>(0).expect("件数を取得できません"),
            4,
            "エラーになったバッチの変更が取り消されていません"
        );

        // 不正なデータの copy_in はエラーになるが、接続は同期されて再利用できる。
        let error = pool
            .copy_in(
                "COPY pool_copy_items (id, name) FROM STDIN",
                b"not-an-integer\tfive\n",
            )
            .await;
        assert!(error.is_err(), "不正なデータの copy_in が成功しました");
        let row = pool
            .query_one("SELECT COUNT(*) FROM pool_copy_items", &[])
            .await
            .expect("件数の取得に失敗しました");
        assert_eq!(
            row.get::<i64>(0).expect("件数を取得できません"),
            4,
            "失敗した copy_in の行が取り込まれています"
        );

        let stat = pool.stat().await.expect("統計の取得に失敗しました");
        assert_eq!(stat.active, 0, "貸出中の接続が残っています");
        assert_eq!(stat.idle, 1, "返却された接続がアイドルにありません");
        assert_eq!(stat.total, 1, "接続数が一致しません");
        assert_eq!(
            stat.created_total, 1,
            "バッチや COPY のエラーで接続が破棄されました"
        );
        assert_eq!(stat.closed_total, 0, "接続が破棄されました");
        assert_eq!(
            stat.acquired_total, 7,
            "メソッドごとの貸出数が統計に反映されていません"
        );
        pool.close().await.expect("プールの停止に失敗しました");
    }

    /// ping に失敗した接続が再利用されず破棄されることを確認する。
    ///
    /// 唯一の接続を保持したまま ping を待機させ、保持中の接続のバックエンドを
    /// 終了させてから返却する。待機中の ping は取得経路の生存確認を通らずに
    /// その接続を受け取るため、ping 失敗時の破棄を確実に確かめられる。
    #[tokio::test]
    async fn test_pool_ping_failure_discards_connection() {
        helpers::init_tracing();
        let (options, _node) = helpers::build_postgres_options().await;
        let pool = helpers::start_pool(
            &options,
            PoolConfig {
                max_size: 1,
                min_idle: 0,
                acquire_timeout: Duration::from_secs(10),
                // 待機者への直接引き渡しを使い、アイドル時間による生存確認を避ける。
                recycling: RecyclingMethod::Fast,
                ..Default::default()
            },
        )
        .await;

        let held = pool.acquire().await.expect("接続の取得に失敗しました");
        let pid = held.backend_process_id();

        // ping が取得待ちになるように、唯一の接続を保持したまま ping を起動する。
        let ping = tokio::spawn({
            let pool = pool.clone();
            async move { pool.ping().await }
        });
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            let stat = pool.stat().await.expect("統計の取得に失敗しました");
            if stat.waiting == 1 {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "ping の取得要求が待機しませんでした"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        // 保持中の接続のバックエンドを終了させる。返却すると待機中の ping へ渡る。
        let mut observer = helpers::connect(&options).await;
        observer
            .query_one(
                "SELECT pg_terminate_backend($1)",
                &[Value::Int4(pid as i32)],
            )
            .await
            .expect("バックエンドの終了に失敗しました");
        helpers::wait_for_backend_exit(&mut observer, pid, Duration::from_secs(5)).await;
        drop(held);

        let result = ping.await.expect("ping タスクが失敗しました");
        assert!(result.is_err(), "終了した接続に対する ping が成功しました");

        // ping に失敗した接続は破棄され、新しい接続で次の ping が成功する。
        pool.ping()
            .await
            .expect("ping 失敗後の新しい接続での ping に失敗しました");
        let stat = pool.stat().await.expect("統計の取得に失敗しました");
        assert_eq!(
            stat.discarded.ping_failed, 1,
            "ping 失敗の破棄が計上されていません"
        );
        assert_eq!(stat.closed_total, 1, "破棄された接続が重複計上されました");
        assert_eq!(
            stat.created_total, 2,
            "ping 失敗後に新しい接続が確立されていません"
        );
        assert_eq!(stat.active, 0, "貸出中の接続が残っています");
        assert_eq!(stat.idle, 1, "新しい接続が返却されていません");
        pool.close().await.expect("プールの停止に失敗しました");
    }

    /// 中断された操作の接続が再利用されず、壊れた接続を返却しないことを確認する。
    ///
    /// 実行中のクエリをタスクごと中断すると、接続は応答待ちのまま Drop される。
    /// プロトコル状態を確認できない接続として破棄され、次のクエリは新しい接続で
    /// 成功することを統計で検証する。
    #[tokio::test]
    async fn test_pool_canceled_operation_discards_connection() {
        helpers::init_tracing();
        let (options, _node) = helpers::build_postgres_options().await;
        let pool = helpers::start_pool(
            &options,
            PoolConfig {
                max_size: 1,
                min_idle: 0,
                acquire_timeout: Duration::from_secs(10),
                // 返却直後に接続がアイドルへ戻ることを決定的に確かめるため、
                // 後始末をしない Fast を使う。
                recycling: RecyclingMethod::Fast,
                ..Default::default()
            },
        )
        .await;

        // 実行中のクエリを観測できるよう、先に接続を 1 本確立して ID を控える。
        let lease = pool.acquire().await.expect("接続の取得に失敗しました");
        let pid = lease.backend_process_id();
        drop(lease);

        let sql = "SELECT pg_sleep(30)";
        let task = tokio::spawn({
            let pool = pool.clone();
            async move { pool.query_all(sql, &[]).await }
        });
        // クエリがサーバーで実行されるまで待ってから中断する。
        let mut observer = helpers::connect(&options).await;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            if helpers::backend_is_running(&mut observer, pid, sql).await {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "クエリの開始を確認できませんでした"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        task.abort();
        let join_error = task
            .await
            .expect_err("中断したクエリのタスクが正常終了しました");
        assert!(
            join_error.is_cancelled(),
            "中断したクエリのタスクがキャンセルではありません"
        );

        // 中断した接続は破棄され、次のクエリは新しい接続で成功する。
        let rows = pool
            .query_all("SELECT 2::int4", &[])
            .await
            .expect("中断後のクエリに失敗しました");
        assert_eq!(rows.len(), 1, "中断後のクエリの行数が一致しません");
        assert_eq!(
            rows[0].get::<i32>(0).expect("値を取得できません"),
            2,
            "中断後のクエリの値が一致しません"
        );

        let stat = pool.stat().await.expect("統計の取得に失敗しました");
        assert_eq!(
            stat.discarded.unsynchronized, 1,
            "中断した接続の破棄が計上されていません"
        );
        assert_eq!(stat.closed_total, 1, "破棄された接続が重複計上されました");
        assert_eq!(
            stat.created_total, 2,
            "中断後に新しい接続が確立されていません"
        );
        assert_eq!(stat.active, 0, "貸出中の接続が残っています");
        assert_eq!(stat.idle, 1, "返却された接続がアイドルにありません");
        pool.close().await.expect("プールの停止に失敗しました");
    }
}

mod stability {
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::sync::Semaphore;

    /// 複数タスクがプールのクエリ API を同時に使っても、取得と返却の会計が崩れず、
    /// サーバーエラーの後も接続を再利用して処理を続けられることを確認する。
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_concurrent_pool_queries_keep_accounting_consistent() {
        helpers::init_tracing();
        let (options, _node) = helpers::build_postgres_options().await;
        let max_size = 4;
        let pool = helpers::start_pool(
            &options,
            PoolConfig {
                max_size,
                min_idle: 0,
                acquire_timeout: Duration::from_secs(10),
                // 飽和時に Direct Handoff と高速取得の両方を通す。
                recycling: RecyclingMethod::Fast,
                ..Default::default()
            },
        )
        .await;

        let mut workers = Vec::new();
        for worker in 0..8usize {
            let pool = pool.clone();
            workers.push(tokio::spawn(async move {
                for iteration in 0..20usize {
                    let value = i32::try_from(worker * 20 + iteration)
                        .expect("クエリに渡す値が int4 の範囲に収まりません");
                    let rows = pool
                        .query_all("SELECT $1::int4", &[Value::Int4(value)])
                        .await
                        .expect("同時実行したクエリの実行に失敗しました");
                    assert_eq!(rows.len(), 1, "クエリの行数が一致しません");
                    assert_eq!(
                        rows[0].get::<i32>(0).expect("値を取得できません"),
                        value,
                        "クエリの結果が一致しません"
                    );

                    // サーバーエラーになるクエリを混ぜ、失敗後も接続を再利用できることを確かめる。
                    if (worker + iteration).is_multiple_of(5) {
                        let result = pool.query_all("SELECT 1 / 0", &[]).await;
                        assert!(result.is_err(), "ゼロ除算のクエリが成功しました");
                    }
                }
            }));
        }
        for worker in workers {
            tokio::time::timeout(Duration::from_secs(30), worker)
                .await
                .expect("プールを共有するクエリタスクが完了しませんでした")
                .expect("プールを共有するクエリタスクが失敗しました");
        }

        // 返却と後始末が終わるまで待ち、静止状態の会計を検査する。
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        loop {
            let stat = pool.stat().await.expect("統計の取得に失敗しました");
            if stat.active == 0 && stat.cleaning == 0 && stat.closing == 0 {
                assert_eq!(stat.waiting, 0, "未処理の待機者が残っています");
                assert!(stat.total <= max_size, "接続数が最大接続数を超えています");
                assert_eq!(
                    stat.idle, stat.total,
                    "静止状態でアイドルでない接続があります"
                );
                assert!(stat.idle >= 1, "再利用できるアイドル接続がありません");
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "プールが静止状態になりませんでした"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        // 負荷の後も利用者が新しい操作を実行できる。
        let row = pool
            .query_one("SELECT 42::int4", &[])
            .await
            .expect("負荷後のクエリの実行に失敗しました");
        assert_eq!(
            row.get::<i32>(0).expect("値を取得できません"),
            42,
            "負荷後のクエリの結果が一致しません"
        );
        pool.close_with_timeout(Duration::from_secs(10))
            .await
            .expect("負荷後のプールの停止に失敗しました");
    }

    /// 停止時に待機中の取得要求がすべてエラーで解放され、貸出中の接続が返却されると
    /// close_with_timeout が完了することを確認する。
    #[tokio::test]
    async fn test_close_unblocks_waiting_acquires() {
        helpers::init_tracing();
        let (options, _node) = helpers::build_postgres_options().await;
        let pool = helpers::start_pool(
            &options,
            PoolConfig {
                max_size: 1,
                min_idle: 0,
                acquire_timeout: Duration::from_secs(10),
                ..Default::default()
            },
        )
        .await;

        let held = pool.acquire().await.expect("接続の取得に失敗しました");
        let mut waiters = Vec::new();
        for _ in 0..8 {
            let pool = pool.clone();
            waiters.push(tokio::spawn(async move { pool.acquire().await }));
        }
        // すべての取得要求が待機キューに入るまで待つ。
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        loop {
            let stat = pool.stat().await.expect("統計の取得に失敗しました");
            if stat.waiting == 8 {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "取得要求が待機状態になりませんでした"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        // 貸出中の接続を保持したまま停止し、待機者へ停止を通知させる。
        tokio::time::timeout(Duration::from_secs(5), pool.close())
            .await
            .expect("停止が完了しませんでした")
            .expect("プールの停止に失敗しました");
        for waiter in waiters {
            let result = tokio::time::timeout(Duration::from_secs(5), waiter)
                .await
                .expect("停止後の待機タスクが完了しませんでした")
                .expect("待機中の取得タスクが失敗しました");
            assert!(result.is_err(), "停止後も待機中の取得が成功しました");
        }

        // 貸出中の接続を返却すると、すべての接続が閉じて停止が完了する。
        drop(held);
        pool.close_with_timeout(Duration::from_secs(5))
            .await
            .expect("貸出中の接続の返却後の停止に失敗しました");
    }

    /// 停止中に実行中のクエリを破棄しても、キャンセル要求が送られ、
    /// バックエンドが残らないことを確認する。
    #[tokio::test]
    async fn test_close_cancels_abandoned_query_during_shutdown() {
        helpers::init_tracing();
        let (options, _node) = helpers::build_postgres_options().await;
        let pool = helpers::start_pool(
            &options,
            PoolConfig {
                max_size: 1,
                min_idle: 0,
                acquire_timeout: Duration::from_secs(10),
                recycling: RecyclingMethod::Fast,
                ..Default::default()
            },
        )
        .await;

        let lease = pool.acquire().await.expect("接続の取得に失敗しました");
        let pid = lease.backend_process_id();
        let sql = "SELECT pg_sleep(30)";
        let query = tokio::spawn(async move {
            let mut lease = lease;
            lease.query(sql, false).await
        });

        // クエリがサーバーで実際に始まるまで待つ。
        let mut observer = helpers::connect(&options).await;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            if helpers::backend_is_running(&mut observer, pid, sql).await {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "クエリの開始を確認できませんでした"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        // 貸出中の接続がクエリを実行している状態で停止する。
        tokio::time::timeout(Duration::from_secs(5), pool.close())
            .await
            .expect("停止が完了しませんでした")
            .expect("プールの停止に失敗しました");

        // 停止後にクエリのタスクを中断し、貸出中の接続を破棄する。
        query.abort();
        let join_error = query
            .await
            .expect_err("中断したクエリのタスクが正常終了しました");
        assert!(
            join_error.is_cancelled(),
            "中断したクエリのタスクがキャンセルではありません"
        );
        tokio::time::timeout(
            Duration::from_secs(5),
            pool.close_with_timeout(Duration::from_secs(1)),
        )
        .await
        .expect("貸出中の接続の返却待ちが完了しませんでした")
        .expect("貸出中の接続の返却後の停止に失敗しました");

        // サーバー側のクエリがキャンセルされ、バックエンドが終了する。
        helpers::wait_for_backend_exit(&mut observer, pid, Duration::from_secs(5)).await;
    }

    /// 停止時に後始末タスクが中断されても、実行中のクエリがキャンセルされ、
    /// before_close が呼ばれることを確認する。
    #[tokio::test]
    async fn test_close_cancels_cleanup_query_during_shutdown() {
        helpers::init_tracing();
        let (options, _node) = helpers::build_postgres_options().await;
        let started = Arc::new(Semaphore::new(0));
        let before_close_count = Arc::new(AtomicUsize::new(0));
        let hook_started = Arc::clone(&started);
        let recycling = RecyclingMethod::Custom(Arc::new(move |conn| {
            let hook_started = Arc::clone(&hook_started);
            Box::pin(async move {
                // 後始末フックが開始したことをテストへ知らせる。
                hook_started.add_permits(1);
                conn.query("SELECT pg_sleep(30)", false).await?;
                Ok(())
            })
        }));
        let close_count = Arc::clone(&before_close_count);
        let pool = helpers::start_pool(
            &options,
            PoolConfig {
                max_size: 1,
                min_idle: 0,
                acquire_timeout: Duration::from_secs(10),
                before_close: Some(Arc::new(move |_conn: &mut Connection| {
                    close_count.fetch_add(1, Ordering::SeqCst);
                })),
                recycling,
                ..Default::default()
            },
        )
        .await;

        let lease = pool.acquire().await.expect("接続の取得に失敗しました");
        let pid = lease.backend_process_id();
        // 返却すると Custom の後始末フックが別タスクで開始する。
        drop(lease);
        let permit = tokio::time::timeout(Duration::from_secs(5), started.acquire())
            .await
            .expect("後始末フックの開始を待てませんでした")
            .expect("後始末フックの開始通知を受け取れませんでした");
        drop(permit);

        // 後始末フックがクエリを実行していることを確認する。
        let mut observer = helpers::connect(&options).await;
        let sql = "SELECT pg_sleep(30)";
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            if helpers::backend_is_running(&mut observer, pid, sql).await {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "後始末フックのクエリ開始を確認できませんでした"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        // 後始末タスクを中断し、実行中のクエリをキャンセルさせる。
        tokio::time::timeout(Duration::from_secs(5), pool.close())
            .await
            .expect("停止が完了しませんでした")
            .expect("プールの停止に失敗しました");
        helpers::wait_for_backend_exit(&mut observer, pid, Duration::from_secs(5)).await;
        assert_eq!(
            before_close_count.load(Ordering::SeqCst),
            1,
            "後始末タスクの中断時に before_close が呼ばれませんでした"
        );
    }

    /// 返却後の後始末タスクが一度も poll されないまま停止しても、
    /// before_close が呼ばれることを確認する。
    #[tokio::test]
    async fn test_before_close_is_called_when_cleanup_is_aborted_before_poll() {
        helpers::init_tracing();
        let (options, _node) = helpers::build_postgres_options().await;
        let calls = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&calls);
        let pool = helpers::start_pool(
            &options,
            PoolConfig {
                max_size: 1,
                min_idle: 0,
                // 返却時に後始末タスクを起動する既定の Clean を使う。
                before_close: Some(Arc::new(move |_conn: &mut Connection| {
                    counter.fetch_add(1, Ordering::SeqCst);
                })),
                ..Default::default()
            },
        )
        .await;

        let lease = pool.acquire().await.expect("接続の取得に失敗しました");
        // 返却要求と停止要求を同じタスクから続けて送り、後始末タスクが poll される前に
        // マネージャが停止する機会を作る。
        drop(lease);
        pool.close().await.expect("プールの停止に失敗しました");

        assert_eq!(
            calls.load(Ordering::SeqCst),
            1,
            "後始末タスクが poll されないまま中断されたときに before_close が呼ばれませんでした"
        );
    }

    /// マネージャのチャネルに滞留している取得要求を、後の高速取得が追い越さないことを
    /// 確認する。
    #[tokio::test]
    async fn test_fast_path_does_not_overtake_pending_acquire_request() {
        use std::future::{Future, poll_fn};
        use std::task::Poll;

        helpers::init_tracing();
        let (options, _node) = helpers::build_postgres_options().await;
        let pool = helpers::start_pool(
            &options,
            PoolConfig {
                max_size: 1,
                min_idle: 0,
                acquire_timeout: Duration::from_secs(10),
                // 高速返却と Direct Handoff を使う経路で順序を確かめる。
                recycling: RecyclingMethod::Fast,
                ..Default::default()
            },
        )
        .await;

        let held = pool.acquire().await.expect("接続の取得に失敗しました");
        // 先着の取得要求を、マネージャが処理する前にチャネルへ積む。
        let mut earlier = Box::pin(pool.acquire());
        poll_fn(|cx| {
            assert!(
                earlier.as_mut().poll(cx).is_pending(),
                "枠がないのに接続を取得できました"
            );
            Poll::Ready(())
        })
        .await;

        // 先着要求が未処理の間に接続を返却し、後続の取得要求を同じタスクで poll する。
        // マネージャを poll せずに進めるため、先着要求は待機者キューに入っていない。
        drop(held);
        let mut later = Box::pin(pool.acquire());
        poll_fn(|cx| {
            assert!(
                later.as_mut().poll(cx).is_pending(),
                "チャネルに滞留中の取得要求を追い越して接続を取得しました"
            );
            Poll::Ready(())
        })
        .await;

        // マネージャが要求を処理した後は、先着の取得要求から順に完了する。
        let lease = tokio::time::timeout(Duration::from_secs(5), earlier)
            .await
            .expect("先着の取得が完了しませんでした")
            .expect("先着の取得に失敗しました");
        drop(lease);
        let lease = tokio::time::timeout(Duration::from_secs(5), later)
            .await
            .expect("後続の取得が完了しませんでした")
            .expect("後続の取得に失敗しました");
        drop(lease);

        // 後続が try_acquire の場合も、チャネルに滞留している取得要求を追い越さない。
        let held = pool.acquire().await.expect("接続の取得に失敗しました");
        let mut earlier = Box::pin(pool.acquire());
        poll_fn(|cx| {
            assert!(
                earlier.as_mut().poll(cx).is_pending(),
                "枠がないのに接続を取得できました"
            );
            Poll::Ready(())
        })
        .await;
        drop(held);
        let mut later_try = Box::pin(pool.try_acquire());
        poll_fn(|cx| {
            assert!(
                later_try.as_mut().poll(cx).is_pending(),
                "チャネルに滞留中の取得要求を try_acquire が追い越しました"
            );
            Poll::Ready(())
        })
        .await;
        let lease = tokio::time::timeout(Duration::from_secs(5), earlier)
            .await
            .expect("先着の取得が完了しませんでした")
            .expect("先着の取得に失敗しました");
        // 先着の取得が接続を保持している間に、後続の try_acquire の結果を確定させる。
        let result = tokio::time::timeout(Duration::from_secs(5), later_try)
            .await
            .expect("後続の try_acquire が完了しませんでした")
            .expect("後続の try_acquire が失敗しました");
        assert!(
            result.is_none(),
            "先着の取得があるのに try_acquire が接続を取得しました"
        );
        drop(lease);

        pool.close_with_timeout(Duration::from_secs(5))
            .await
            .expect("プールの停止に失敗しました");
    }
}
