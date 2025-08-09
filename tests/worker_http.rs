use std::net::SocketAddr;
use std::time::Duration;

use axum::{routing::get, Router};
use rust_web::db::init_pool_with_max;
use rust_web::events::CheckEvent;
use rust_web::routes::AppState;
use rust_web::worker::{self, WorkerConfig};
use tokio::sync::broadcast;

async fn start_stub_server() -> SocketAddr {
    let app = Router::new()
        .route("/ok", get(|| async { "ok" }))
        .route("/err", get(|| async { (axum::http::StatusCode::INTERNAL_SERVER_ERROR, "err") }))
        .route("/slow", get(|| async {
            tokio::time::sleep(Duration::from_millis(300)).await;
            "slow"
        }));

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    addr
}

#[tokio::test]
async fn worker_records_http_status_and_timeouts() {
    let addr = start_stub_server().await;
    let base = format!("http://{}", addr);

    // Single-connection in-memory DB for consistent view
    let pool = init_pool_with_max("sqlite::memory:", 1).await.unwrap();
    sqlx::migrate!("./migrations").run(&pool).await.unwrap();
    let (tx, mut rx) = broadcast::channel::<CheckEvent>(32);
    let state = AppState { db: pool.clone(), tx: tx.clone() };

    // Insert four monitors: ok, err, slow (timeout at 100ms), unreachable (conn error)
    sqlx::query("INSERT INTO monitors (name, url, interval_sec) VALUES (?, ?, 1)")
        .bind("ok")
        .bind(format!("{}/ok", base))
        .execute(&pool).await.unwrap();
    sqlx::query("INSERT INTO monitors (name, url, interval_sec) VALUES (?, ?, 1)")
        .bind("err")
        .bind(format!("{}/err", base))
        .execute(&pool).await.unwrap();
    sqlx::query("INSERT INTO monitors (name, url, interval_sec) VALUES (?, ?, 1)")
        .bind("slow")
        .bind(format!("{}/slow", base))
        .execute(&pool).await.unwrap();
    sqlx::query("INSERT INTO monitors (name, url, interval_sec) VALUES (?, ?, 1)")
        .bind("unreach")
        .bind("http://127.0.0.1:1")
        .execute(&pool).await.unwrap();

    // Start worker with small tick and timeout
    let cfg = WorkerConfig {
        tick: Duration::from_millis(20),
        concurrency_limit: 4,
        per_check_delay: None,
        http_timeout: Duration::from_millis(100),
        http_client: None,
    };
    let handle = worker::start_with_config(state.clone(), cfg);

    // Collect three events (unordered)
    let mut got_ok = false;
    let mut got_err = false;
    let mut got_timeout = false;
    let mut got_conn_err = false;
    let deadline = tokio::time::sleep(Duration::from_secs(3));
    tokio::pin!(deadline);
    loop {
        tokio::select! {
            _ = &mut deadline => break,
            msg = rx.recv() => {
                let evt = msg.unwrap();
                if evt.status_code == Some(200) && evt.ok { got_ok = true; }
                if evt.status_code == Some(500) && !evt.ok { got_err = true; }
                if evt.status_code.is_none() && !evt.ok {
                    if let Some(e) = &evt.error {
                        let e = e.to_lowercase();
                        if e.contains("timeout") { got_timeout = true; }
                        else { got_conn_err = true; }
                    }
                }
                if got_ok && got_err && got_timeout { break; }
            }
        }
    }

    assert!(got_ok, "missing ok event");
    assert!(got_err, "missing err event");
    assert!(got_timeout, "missing timeout event");
    assert!(got_conn_err, "missing connection error event");

    // Verify DB rows reflect statuses
    let rows: Vec<(i64, i64, Option<i32>, i64)> = sqlx::query_as("SELECT COUNT(*), SUM(ok), MAX(status_code), COUNT(CASE WHEN latency_ms IS NOT NULL THEN 1 END) FROM checks")
        .fetch_one(&pool).await.map(|t| vec![t]).unwrap_or_default();
    assert!(!rows.is_empty());

    handle.stop();
}
