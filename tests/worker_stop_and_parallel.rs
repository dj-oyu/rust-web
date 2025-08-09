use std::time::{Duration, Instant};
use uuid::Uuid;
use std::path::PathBuf;

use rust_web::db::{init_pool, init_pool_with_max};
use rust_web::events::CheckEvent;
use rust_web::routes::AppState;
use rust_web::worker::{self, WorkerConfig};
use tokio::sync::broadcast;

#[tokio::test]
async fn worker_stops_gracefully_and_no_more_checks() {
    let pool = init_pool_with_max("sqlite::memory:", 1).await.unwrap();
    sqlx::migrate!("./migrations").run(&pool).await.unwrap();
    let (tx, mut rx) = broadcast::channel::<CheckEvent>(16);
    let state = AppState { db: pool.clone(), tx: tx.clone() };

    sqlx::query("INSERT INTO monitors (name, url, interval_sec) VALUES ('w', 'https://example.com', 1)")
        .execute(&pool)
        .await
        .unwrap();

    let cfg = WorkerConfig { tick: Duration::from_millis(50), concurrency_limit: 2, per_check_delay: None, http_timeout: Duration::from_millis(200), http_client: None };
    let handle = worker::start_with_config(state.clone(), cfg);

    // Wait one event then stop
    let _ = tokio::time::timeout(Duration::from_secs(2), rx.recv()).await.unwrap().unwrap();
    handle.stop();
    // Capture current count
    let before: (i64,) = sqlx::query_as("SELECT COUNT(*) FROM checks").fetch_one(&pool).await.unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    let after: (i64,) = sqlx::query_as("SELECT COUNT(*) FROM checks").fetch_one(&pool).await.unwrap();
    assert_eq!(before.0, after.0);
}

#[tokio::test]
async fn run_once_parallel_is_faster_than_serial() {
    // Prepare a DB with 4 monitors
    let pool = init_pool_with_max("sqlite::memory:", 1).await.unwrap();
    sqlx::migrate!("./migrations").run(&pool).await.unwrap();
    let (tx, _rx) = broadcast::channel::<CheckEvent>(16);
    let state = AppState { db: pool.clone(), tx: tx.clone() };
    for i in 0..4 {
        sqlx::query("INSERT INTO monitors (name, url, interval_sec) VALUES (?, 'https://example.com', 3600)")
            .bind(format!("m{i}"))
            .execute(&pool)
            .await
            .unwrap();
    }

    // Serial (limit=1) with 100ms per-check delay -> ~400ms
    let cfg_serial = WorkerConfig { tick: Duration::from_secs(1), concurrency_limit: 1, per_check_delay: Some(Duration::from_millis(100)), http_timeout: Duration::from_secs(5), http_client: None };
    let t0 = Instant::now();
    worker::run_once_for_test(&state, &cfg_serial).await.unwrap();
    let serial_ms = t0.elapsed().as_millis() as u64;

    // Fresh DB for parallel measurement
    let pool2 = init_pool_with_max("sqlite::memory:", 1).await.unwrap();
    sqlx::migrate!("./migrations").run(&pool2).await.unwrap();
    let (tx2, _rx2) = broadcast::channel::<CheckEvent>(16);
    let state2 = AppState { db: pool2.clone(), tx: tx2.clone() };
    for i in 0..4 {
        sqlx::query("INSERT INTO monitors (name, url, interval_sec) VALUES (?, 'https://example.com', 3600)")
            .bind(format!("m{i}"))
            .execute(&pool2)
            .await
            .unwrap();
    }
    let cfg_par = WorkerConfig { tick: Duration::from_secs(1), concurrency_limit: 4, per_check_delay: Some(Duration::from_millis(100)), http_timeout: Duration::from_secs(5), http_client: None };
    let t1 = Instant::now();
    worker::run_once_for_test(&state2, &cfg_par).await.unwrap();
    let par_ms = t1.elapsed().as_millis() as u64;

    assert!(serial_ms >= 350, "serial took {}ms", serial_ms);
    assert!(par_ms < serial_ms.saturating_sub(100), "parallel {}ms not significantly faster than serial {}ms", par_ms, serial_ms);
}
