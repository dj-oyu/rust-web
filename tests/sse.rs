use axum::{body, body::Body, http::Request};
use tower::util::ServiceExt;
use serde_json::Value;

use rust_web::routes::{app, AppState};
use rust_web::db::init_pool;
use rust_web::events::CheckEvent;
use tokio::sync::broadcast;

async fn test_app() -> (axum::Router, broadcast::Sender<CheckEvent>) {
    let pool = init_pool("sqlite::memory:?cache=shared").await.expect("db");
    sqlx::migrate!("./migrations").run(&pool).await.expect("migrations");
    let (tx, _rx) = broadcast::channel::<CheckEvent>(64);
    let state = AppState { db: pool, tx: tx.clone() };
    (app(state), tx)
}

#[tokio::test]
async fn sse_event_contains_valid_json() {
    let (router, tx) = test_app().await;
    let fut = router.clone().oneshot(
        Request::builder().method("GET").uri("/events/test-once").body(Body::empty()).unwrap()
    );
    // Push event slightly later to ensure subscriber is ready
    let txc = tx.clone();
    tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        let _ = txc.send(CheckEvent { monitor_id: 42, ok: true, latency_ms: Some(5), status_code: Some(200), error: None });
    });
    let res = fut.await.unwrap();
    assert_eq!(res.status(), axum::http::StatusCode::OK);
    let bytes = body::to_bytes(res.into_body(), 1024 * 1024).await.unwrap();
    let text = String::from_utf8_lossy(&bytes);
    // Find the data: line
    let data_line = text.lines().find(|l| l.starts_with("data:")).expect("data line");
    let json_str = data_line.trim_start_matches("data:").trim();
    let v: Value = serde_json::from_str(json_str).expect("json in data");
    assert_eq!(v["monitor_id"], 42);
    assert_eq!(v["ok"], true);
    assert_eq!(v["status_code"], 200);
}

#[tokio::test]
async fn sse_fanout_delivers_to_multiple_subscribers() {
    let (router, tx) = test_app().await;
    let fut1 = router.clone().oneshot(Request::builder().method("GET").uri("/events/test-once").body(Body::empty()).unwrap());
    let fut2 = router.clone().oneshot(Request::builder().method("GET").uri("/events/test-once").body(Body::empty()).unwrap());
    // Send one event for both subscribers after a tiny delay
    let txc = tx.clone();
    tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        let _ = txc.send(CheckEvent { monitor_id: 7, ok: false, latency_ms: None, status_code: Some(500), error: Some("x".into()) });
    });
    let (res1, res2) = tokio::join!(fut1, fut2);
    let res1 = res1.unwrap();
    let res2 = res2.unwrap();
    assert_eq!(res1.status(), axum::http::StatusCode::OK);
    assert_eq!(res2.status(), axum::http::StatusCode::OK);
    let b1 = body::to_bytes(res1.into_body(), 1024 * 1024).await.unwrap();
    let b2 = body::to_bytes(res2.into_body(), 1024 * 1024).await.unwrap();
    let t1 = String::from_utf8_lossy(&b1);
    let t2 = String::from_utf8_lossy(&b2);
    assert!(t1.contains("data:"));
    assert!(t2.contains("data:"));
}

#[tokio::test]
async fn sse_headers_are_correct() {
    let (router, _tx) = test_app().await;
    let req = Request::builder()
        .method("GET")
        .uri("/events")
        .body(Body::empty())
        .unwrap();
    let res = router.clone().oneshot(req).await.unwrap();
    assert_eq!(res.status(), axum::http::StatusCode::OK);
    let ctype = res.headers().get("content-type").unwrap().to_str().unwrap();
    assert!(ctype.starts_with("text/event-stream"));
}
