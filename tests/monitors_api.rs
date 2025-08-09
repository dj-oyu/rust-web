use axum::{body, body::Body, http::{Request, StatusCode}};
use tower::util::ServiceExt; // for `oneshot`

use rust_web::routes::{app, AppState};
use rust_web::db::init_pool;
use tokio::sync::broadcast;
use rust_web::events::CheckEvent;

async fn test_app() -> (axum::Router, broadcast::Sender<CheckEvent>) {
    // In-memory SQLite with shared cache for pooled connections
    let db_url = "sqlite::memory:?cache=shared";
    let pool = init_pool(db_url).await.expect("db pool");
    // Run migrations
    sqlx::migrate!("./migrations").run(&pool).await.expect("migrations");

    let (tx, _rx) = broadcast::channel::<CheckEvent>(64);
    let state = AppState { db: pool, tx: tx.clone() };
    (app(state), tx)
}

#[tokio::test]
async fn create_monitor_returns_201_and_location() {
    let (router, _tx) = test_app().await;

    let payload = serde_json::json!({
        "name": "Example",
        "url": "https://example.com",
        "interval_sec": 60
    });

    let request = Request::builder()
        .method("POST")
        .uri("/monitors")
        .header("content-type", "application/json")
        .body(Body::from(serde_json::to_vec(&payload).unwrap()))
        .unwrap();

    let response = router.clone().oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::CREATED);

    let loc = response.headers().get("location").and_then(|v| v.to_str().ok()).unwrap_or("");
    assert!(loc.starts_with("/monitors/"));
}

#[tokio::test]
async fn create_monitor_validates_input() {
    let (router, _tx) = test_app().await;

    // Invalid URL
    let bad = serde_json::json!({
        "name": "bad",
        "url": "notaurl",
        "interval_sec": 1
    });
    let req = Request::builder()
        .method("POST")
        .uri("/monitors")
        .header("content-type", "application/json")
        .body(Body::from(serde_json::to_vec(&bad).unwrap()))
        .unwrap();
    let res = router.clone().oneshot(req).await.unwrap();
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn get_monitors_empty_returns_empty_array() {
    let (router, _tx) = test_app().await;
    let req = Request::builder()
        .method("GET")
        .uri("/monitors")
        .body(Body::empty())
        .unwrap();
    let res = router.clone().oneshot(req).await.unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    let bytes = body::to_bytes(res.into_body(), 1024 * 1024).await.unwrap();
    let v: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(v, serde_json::json!([]));
}

#[tokio::test]
async fn get_monitor_by_id_not_found() {
    let (router, _tx) = test_app().await;
    let req = Request::builder()
        .method("GET")
        .uri("/monitors/99999")
        .body(Body::empty())
        .unwrap();
    let res = router.clone().oneshot(req).await.unwrap();
    assert_eq!(res.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn json_content_type_on_success_and_error() {
    let (router, _tx) = test_app().await;
    // Success list
    let res = router.clone().oneshot(
        Request::builder().method("GET").uri("/monitors").body(Body::empty()).unwrap()
    ).await.unwrap();
    let ctype = res.headers().get("content-type").unwrap().to_str().unwrap();
    assert!(ctype.starts_with("application/json"));

    // Error: GET nonexistent id
    let res = router.clone().oneshot(
        Request::builder().method("GET").uri("/monitors/999999").body(Body::empty()).unwrap()
    ).await.unwrap();
    assert_eq!(res.status(), StatusCode::NOT_FOUND);
    let ctype = res.headers().get("content-type").unwrap().to_str().unwrap();
    assert!(ctype.starts_with("application/json"));
}

#[tokio::test]
async fn post_then_get_by_id_matches_fields() {
    let (router, _tx) = test_app().await;
    let payload = serde_json::json!({
        "name": "cmp",
        "url": "https://example.com/path",
        "interval_sec": 42
    });
    let res = router.clone().oneshot(
        Request::builder().method("POST").uri("/monitors").header("content-type","application/json").body(Body::from(serde_json::to_vec(&payload).unwrap())).unwrap()
    ).await.unwrap();
    assert_eq!(res.status(), StatusCode::CREATED);
    let id: i64 = res.headers().get("location").unwrap().to_str().unwrap().rsplit('/').next().unwrap().parse().unwrap();

    let res = router.clone().oneshot(
        Request::builder().method("GET").uri(format!("/monitors/{id}")).body(Body::empty()).unwrap()
    ).await.unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    let body = body::to_bytes(res.into_body(), 1024 * 1024).await.unwrap();
    let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(v["id"], id);
    assert_eq!(v["name"], "cmp");
    assert_eq!(v["url"], "https://example.com/path");
    assert_eq!(v["interval_sec"], 42);
}

#[tokio::test]
async fn delete_twice_second_is_404() {
    let (router, _tx) = test_app().await;
    // create
    let payload = serde_json::json!({
        "name": "del2",
        "url": "https://example.com",
        "interval_sec": 60
    });
    let res = router.clone().oneshot(
        Request::builder().method("POST").uri("/monitors").header("content-type","application/json").body(Body::from(serde_json::to_vec(&payload).unwrap())).unwrap()
    ).await.unwrap();
    assert_eq!(res.status(), StatusCode::CREATED);
    let id: i64 = res.headers().get("location").unwrap().to_str().unwrap().rsplit('/').next().unwrap().parse().unwrap();

    // first delete
    let res = router.clone().oneshot(
        Request::builder().method("DELETE").uri(format!("/monitors/{id}")).body(Body::empty()).unwrap()
    ).await.unwrap();
    assert_eq!(res.status(), StatusCode::NO_CONTENT);

    // second delete
    let res = router.clone().oneshot(
        Request::builder().method("DELETE").uri(format!("/monitors/{id}")).body(Body::empty()).unwrap()
    ).await.unwrap();
    assert_eq!(res.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn error_body_has_shape() {
    let (router, _tx) = test_app().await;
    let bad = serde_json::json!({
        "name": "",
        "url": "ftp://bad",
        "interval_sec": 1
    });
    let res = router.clone().oneshot(
        Request::builder().method("POST").uri("/monitors").header("content-type","application/json").body(Body::from(serde_json::to_vec(&bad).unwrap())).unwrap()
    ).await.unwrap();
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);
    let body = body::to_bytes(res.into_body(), 1024 * 1024).await.unwrap();
    let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert!(v.get("error").is_some());
    assert!(v.get("message").is_some());
}

#[tokio::test]
async fn put_nonexistent_returns_404() {
    let (router, _tx) = test_app().await;
    let payload = serde_json::json!({
        "name": "updated",
        "url": "https://example.org",
        "interval_sec": 30
    });
    let req = Request::builder()
        .method("PUT")
        .uri("/monitors/99999")
        .header("content-type", "application/json")
        .body(Body::from(serde_json::to_vec(&payload).unwrap()))
        .unwrap();
    let res = router.clone().oneshot(req).await.unwrap();
    assert_eq!(res.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn put_updates_fields_and_persists() {
    let (router, _tx) = test_app().await;

    // First create one
    let create = serde_json::json!({
        "name": "orig",
        "url": "https://example.com",
        "interval_sec": 60
    });
    let req = Request::builder()
        .method("POST")
        .uri("/monitors")
        .header("content-type", "application/json")
        .body(Body::from(serde_json::to_vec(&create).unwrap()))
        .unwrap();
    let res = router.clone().oneshot(req).await.unwrap();
    assert_eq!(res.status(), StatusCode::CREATED);
    let id: i64 = {
        let loc = res.headers().get("location").unwrap().to_str().unwrap();
        loc.rsplit('/').next().unwrap().parse().unwrap()
    };

    // Update
    let update = serde_json::json!({
        "name": "new-name",
        "url": "https://example.org/path",
        "interval_sec": 15
    });
    let req = Request::builder()
        .method("PUT")
        .uri(format!("/monitors/{id}"))
        .header("content-type", "application/json")
        .body(Body::from(serde_json::to_vec(&update).unwrap()))
        .unwrap();
    let res = router.clone().oneshot(req).await.unwrap();
    assert_eq!(res.status(), StatusCode::OK);

    // Verify via GET
    let req = Request::builder()
        .method("GET")
        .uri(format!("/monitors/{id}"))
        .body(Body::empty())
        .unwrap();
    let res = router.clone().oneshot(req).await.unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    let bytes = body::to_bytes(res.into_body(), 1024 * 1024).await.unwrap();
    let v: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(v["name"], "new-name");
    assert_eq!(v["url"], "https://example.org/path");
    assert_eq!(v["interval_sec"], 15);
}

#[tokio::test]
async fn put_validates_input() {
    let (router, _tx) = test_app().await;
    // create first
    let create = serde_json::json!({
        "name": "n",
        "url": "https://example.com",
        "interval_sec": 60
    });
    let res = router.clone().oneshot(
        Request::builder().method("POST").uri("/monitors").header("content-type","application/json").body(Body::from(serde_json::to_vec(&create).unwrap())).unwrap()
    ).await.unwrap();
    assert_eq!(res.status(), StatusCode::CREATED);
    let id: i64 = res.headers().get("location").unwrap().to_str().unwrap().rsplit('/').next().unwrap().parse().unwrap();

    // invalid url
    let bad = serde_json::json!({
        "name": "n",
        "url": "notaurl",
        "interval_sec": 60
    });
    let res = router.clone().oneshot(
        Request::builder().method("PUT").uri(format!("/monitors/{id}")).header("content-type","application/json").body(Body::from(serde_json::to_vec(&bad).unwrap())).unwrap()
    ).await.unwrap();
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn delete_nonexistent_returns_404() {
    let (router, _tx) = test_app().await;
    let req = Request::builder()
        .method("DELETE")
        .uri("/monitors/99999")
        .body(Body::empty())
        .unwrap();
    let res = router.clone().oneshot(req).await.unwrap();
    assert_eq!(res.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn delete_existing_returns_204_and_subsequent_get_is_404() {
    let (router, _tx) = test_app().await;
    // create
    let payload = serde_json::json!({
        "name": "del",
        "url": "https://example.com",
        "interval_sec": 60
    });
    let res = router.clone().oneshot(
        Request::builder().method("POST").uri("/monitors").header("content-type","application/json").body(Body::from(serde_json::to_vec(&payload).unwrap())).unwrap()
    ).await.unwrap();
    assert_eq!(res.status(), StatusCode::CREATED);
    let id: i64 = res.headers().get("location").unwrap().to_str().unwrap().rsplit('/').next().unwrap().parse().unwrap();

    // delete
    let res = router.clone().oneshot(
        Request::builder().method("DELETE").uri(format!("/monitors/{id}")).body(Body::empty()).unwrap()
    ).await.unwrap();
    assert_eq!(res.status(), StatusCode::NO_CONTENT);

    // verify
    let res = router.clone().oneshot(
        Request::builder().method("GET").uri(format!("/monitors/{id}")).body(Body::empty()).unwrap()
    ).await.unwrap();
    assert_eq!(res.status(), StatusCode::NOT_FOUND);
}

// --- Protocol-level tests for POST /monitors ---

#[tokio::test]
async fn post_without_content_type_is_415() {
    let (router, _tx) = test_app().await;
    let payload = b"{\"name\":\"n\",\"url\":\"https://e.com\",\"interval_sec\":60}";
    let req = Request::builder()
        .method("POST")
        .uri("/monitors")
        // intentionally no content-type
        .body(Body::from(payload.to_vec()))
        .unwrap();
    let res = router.clone().oneshot(req).await.unwrap();
    assert_eq!(res.status(), StatusCode::UNSUPPORTED_MEDIA_TYPE);
}

#[tokio::test]
async fn post_malformed_json_is_400() {
    let (router, _tx) = test_app().await;
    let req = Request::builder()
        .method("POST")
        .uri("/monitors")
        .header("content-type", "application/json")
        .body(Body::from(b"{\"name\":\"x\",\"url\":\"https://e.com\",\"interval_sec\":60".to_vec())) // missing closing }
        .unwrap();
    let res = router.clone().oneshot(req).await.unwrap();
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn post_interval_type_mismatch_is_422() {
    let (router, _tx) = test_app().await;
    let payload = serde_json::json!({
        "name": "n",
        "url": "https://example.com",
        "interval_sec": "60"
    });
    let req = Request::builder()
        .method("POST")
        .uri("/monitors")
        .header("content-type", "application/json")
        .body(Body::from(serde_json::to_vec(&payload).unwrap()))
        .unwrap();
    let res = router.clone().oneshot(req).await.unwrap();
    assert_eq!(res.status(), StatusCode::UNPROCESSABLE_ENTITY);
}

#[tokio::test]
async fn get_monitors_returns_created_item() {
    let (router, _tx) = test_app().await;
    // Create one
    let payload = serde_json::json!({
        "name": "listed",
        "url": "https://example.com",
        "interval_sec": 60
    });
    let res = router.clone().oneshot(
        Request::builder().method("POST").uri("/monitors").header("content-type","application/json").body(Body::from(serde_json::to_vec(&payload).unwrap())).unwrap()
    ).await.unwrap();
    assert_eq!(res.status(), StatusCode::CREATED);
    let id: i64 = res.headers().get("location").unwrap().to_str().unwrap().rsplit('/').next().unwrap().parse().unwrap();

    // List
    let res = router.clone().oneshot(
        Request::builder().method("GET").uri("/monitors").body(Body::empty()).unwrap()
    ).await.unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    let bytes = body::to_bytes(res.into_body(), 1024 * 1024).await.unwrap();
    let v: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert!(v.is_array());
    assert_eq!(v.as_array().unwrap().len(), 1);
    assert_eq!(v[0]["id"], id);
    assert_eq!(v[0]["name"], "listed");
}
// --- Boundary tests for POST /monitors ---

#[tokio::test]
async fn post_interval_below_min_is_400() {
    let (router, _tx) = test_app().await;
    let payload = serde_json::json!({
        "name": "n",
        "url": "https://example.com",
        "interval_sec": 4
    });
    let req = Request::builder()
        .method("POST")
        .uri("/monitors")
        .header("content-type", "application/json")
        .body(Body::from(serde_json::to_vec(&payload).unwrap()))
        .unwrap();
    let res = router.clone().oneshot(req).await.unwrap();
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn post_interval_min_is_accepted() {
    let (router, _tx) = test_app().await;
    let payload = serde_json::json!({
        "name": "n",
        "url": "https://example.com",
        "interval_sec": 5
    });
    let req = Request::builder()
        .method("POST")
        .uri("/monitors")
        .header("content-type", "application/json")
        .body(Body::from(serde_json::to_vec(&payload).unwrap()))
        .unwrap();
    let res = router.clone().oneshot(req).await.unwrap();
    assert_eq!(res.status(), StatusCode::CREATED);
}

#[tokio::test]
async fn post_interval_max_is_accepted() {
    let (router, _tx) = test_app().await;
    let payload = serde_json::json!({
        "name": "n",
        "url": "https://example.com",
        "interval_sec": 86400
    });
    let req = Request::builder()
        .method("POST")
        .uri("/monitors")
        .header("content-type", "application/json")
        .body(Body::from(serde_json::to_vec(&payload).unwrap()))
        .unwrap();
    let res = router.clone().oneshot(req).await.unwrap();
    assert_eq!(res.status(), StatusCode::CREATED);
}

#[tokio::test]
async fn post_interval_above_max_is_400() {
    let (router, _tx) = test_app().await;
    let payload = serde_json::json!({
        "name": "n",
        "url": "https://example.com",
        "interval_sec": 86401
    });
    let req = Request::builder()
        .method("POST")
        .uri("/monitors")
        .header("content-type", "application/json")
        .body(Body::from(serde_json::to_vec(&payload).unwrap()))
        .unwrap();
    let res = router.clone().oneshot(req).await.unwrap();
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn post_empty_name_is_400() {
    let (router, _tx) = test_app().await;
    let payload = serde_json::json!({
        "name": "   ",
        "url": "https://example.com",
        "interval_sec": 60
    });
    let req = Request::builder()
        .method("POST")
        .uri("/monitors")
        .header("content-type", "application/json")
        .body(Body::from(serde_json::to_vec(&payload).unwrap()))
        .unwrap();
    let res = router.clone().oneshot(req).await.unwrap();
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn post_non_http_scheme_is_400() {
    let (router, _tx) = test_app().await;
    let payload = serde_json::json!({
        "name": "ok",
        "url": "ftp://example.com",
        "interval_sec": 60
    });
    let req = Request::builder()
        .method("POST")
        .uri("/monitors")
        .header("content-type", "application/json")
        .body(Body::from(serde_json::to_vec(&payload).unwrap()))
        .unwrap();
    let res = router.clone().oneshot(req).await.unwrap();
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);
}
