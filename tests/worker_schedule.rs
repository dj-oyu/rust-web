use std::time::Duration;

use rust_web::db::init_pool_with_max;
use rust_web::events::CheckEvent;
use rust_web::routes::AppState;
use rust_web::worker::{self, WorkerConfig};
use tokio::sync::broadcast;

#[tokio::test]
async fn due_schedule_respected_on_consecutive_runs() {
    let pool = init_pool_with_max("sqlite::memory:", 1).await.unwrap();
    sqlx::migrate!("./migrations").run(&pool).await.unwrap();
    let (tx, _rx) = broadcast::channel::<CheckEvent>(16);
    let state = AppState { db: pool.clone(), tx };

    // interval very large -> should run once, then skip second run
    sqlx::query("INSERT INTO monitors (name, url, interval_sec) VALUES ('s', 'http://127.0.0.1:1', 3600)")
        .execute(&pool).await.unwrap();

    let cfg = WorkerConfig { tick: Duration::from_secs(1), concurrency_limit: 4, per_check_delay: None, http_timeout: Duration::from_millis(100), http_client: None };

    worker::run_once_for_test(&state, &cfg).await.unwrap();
    let c1: (i64,) = sqlx::query_as("SELECT COUNT(*) FROM checks").fetch_one(&pool).await.unwrap();
    assert_eq!(c1.0, 1);

    worker::run_once_for_test(&state, &cfg).await.unwrap();
    let c2: (i64,) = sqlx::query_as("SELECT COUNT(*) FROM checks").fetch_one(&pool).await.unwrap();
    assert_eq!(c2.0, 1, "second run should not insert when not due");
}

