use std::time::Duration;
use uuid::Uuid;

use rust_web::db::init_pool;
use rust_web::events::CheckEvent;
use rust_web::routes::AppState;
use rust_web::worker::{self, WorkerConfig};
use tokio::sync::broadcast;

#[tokio::test]
async fn worker_inserts_check_and_emits_event() {
    // Setup state
    let db_url = "sqlite::memory:"; // single-connection pool for consistent view
    let pool = rust_web::db::init_pool_with_max(db_url, 1).await.unwrap();
    sqlx::migrate!("./migrations").run(&pool).await.unwrap();
    let (tx, mut rx) = broadcast::channel::<CheckEvent>(16);
    let state = AppState { db: pool.clone(), tx: tx.clone() };

    // Insert a monitor due every 1 second
    sqlx::query("INSERT INTO monitors (name, url, interval_sec) VALUES ('w', 'https://example.com', 1)")
        .execute(&pool)
        .await
        .unwrap();

    // Start worker with short tick and small HTTP timeout for fast failure
    let cfg = WorkerConfig { tick: Duration::from_millis(20), concurrency_limit: 2, per_check_delay: None, http_timeout: Duration::from_millis(100), http_client: None };
    let handle = worker::start_with_config(state.clone(), cfg);

    // Expect an event within a reasonable timeout
    let evt = tokio::time::timeout(Duration::from_secs(5), rx.recv())
        .await
        .expect("event within timeout")
        .unwrap();
    assert!(evt.monitor_id > 0);

    // Verify a check row exists
    let count: (i64,) = sqlx::query_as("SELECT COUNT(*) FROM checks")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert!(count.0 >= 1);

    // Stop worker
    handle.abort();
}
