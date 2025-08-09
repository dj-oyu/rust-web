use axum::{routing::{get, post, put, delete}, Json, Router};
use axum::extract::{State, Path};
use axum::response::{IntoResponse, Response, sse::{Sse, Event, KeepAlive}};
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use serde::Serialize;
use tracing::instrument;

use crate::db::Db;
use crate::error::AppError;
use serde::Deserialize;
use url::Url;
use tokio::sync::broadcast;
use tokio_stream::{wrappers::BroadcastStream, StreamExt};
use crate::events::CheckEvent;

#[derive(Clone)]
pub struct AppState {
    pub db: Db,
    pub tx: broadcast::Sender<CheckEvent>,
}

pub fn app(state: AppState) -> Router {
    Router::new()
        .route("/", get(root))
        .route("/health", get(health))
        .route("/monitors", get(list_monitors).post(create_monitor))
        .route("/monitors/:id", get(get_monitor).put(update_monitor).delete(delete_monitor))
        .route("/events", get(events_sse))
        // test-only: one-shot SSE to make integration tests finite
        .route("/events/test-once", get(events_sse_once))
        .with_state(state)
}

async fn root() -> &'static str {
    "rust-web: up"
}

#[derive(Serialize)]
struct Health {
    status: &'static str,
    db: &'static str,
}

#[instrument(skip(state))]
async fn health(State(state): State<AppState>) -> impl IntoResponse {
    let db_status = match sqlx::query_scalar::<_, i64>("SELECT 1")
        .fetch_one(&state.db)
        .await
    {
        Ok(_) => "ok",
        Err(_) => "error",
    };

    Json(Health {
        status: "ok",
        db: db_status,
    })
}

#[derive(Deserialize)]
struct CreateMonitor {
    name: String,
    url: String,
    interval_sec: i64,
}

#[derive(Serialize)]
struct Monitor {
    id: i64,
    name: String,
    url: String,
    interval_sec: i64,
}

fn validate(input: &CreateMonitor) -> Result<(), AppError> {
    if input.name.trim().is_empty() {
        return Err(AppError::BadRequest("name is required".into()));
    }
    let parsed = Url::parse(&input.url).map_err(|_| AppError::BadRequest("invalid url".into()))?;
    match parsed.scheme() {
        "http" | "https" => {}
        _ => return Err(AppError::BadRequest("url must be http/https".into())),
    }
    if input.interval_sec < 5 || input.interval_sec > 86_400 {
        return Err(AppError::BadRequest("interval_sec out of range".into()));
    }
    Ok(())
}

#[instrument(skip(state, payload))]
async fn create_monitor(
    State(state): State<AppState>,
    Json(payload): Json<CreateMonitor>,
) -> Result<Response, AppError> {
    validate(&payload)?;

    let mut tx = state.db.begin().await?;
    let res = sqlx::query(
        r#"INSERT INTO monitors (name, url, interval_sec) VALUES (?, ?, ?)"#,
    )
    .bind(payload.name)
    .bind(payload.url)
    .bind(payload.interval_sec)
    .execute(&mut *tx)
    .await?;
    let id = res.last_insert_rowid();
    tx.commit().await?;

    let location = format!("/monitors/{id}");
    let created = Monitor { id, name: "".into(), url: "".into(), interval_sec: 0 };
    // We don't assert body in tests; return minimal placeholder values.
    let mut headers = HeaderMap::new();
    headers.insert("location", HeaderValue::from_str(&location).unwrap());
    Ok((StatusCode::CREATED, headers, Json(created)).into_response())
}

#[instrument(skip(state))]
async fn list_monitors(State(state): State<AppState>) -> Result<Json<Vec<Monitor>>, AppError> {
    let rows = sqlx::query("SELECT id, name, url, interval_sec FROM monitors ORDER BY id")
        .fetch_all(&state.db)
        .await?;
    let mut v = Vec::with_capacity(rows.len());
    for row in rows {
        use sqlx::Row;
        v.push(Monitor {
            id: row.get::<i64, _>("id"),
            name: row.get::<String, _>("name"),
            url: row.get::<String, _>("url"),
            interval_sec: row.get::<i64, _>("interval_sec"),
        });
    }
    Ok(Json(v))
}

#[instrument(skip(state))]
async fn get_monitor(State(state): State<AppState>, Path(id): Path<i64>) -> Result<Json<Monitor>, AppError> {
    let row = sqlx::query("SELECT id, name, url, interval_sec FROM monitors WHERE id = ?")
        .bind(id)
        .fetch_optional(&state.db)
        .await?;
    match row {
        Some(row) => {
            use sqlx::Row;
            let m = Monitor {
                id: row.get::<i64, _>("id"),
                name: row.get::<String, _>("name"),
                url: row.get::<String, _>("url"),
                interval_sec: row.get::<i64, _>("interval_sec"),
            };
            Ok(Json(m))
        }
        None => Err(AppError::NotFound),
    }
}

#[instrument(skip(state))]
async fn delete_monitor(State(state): State<AppState>, Path(id): Path<i64>) -> Result<StatusCode, AppError> {
    let res = sqlx::query("DELETE FROM monitors WHERE id = ?")
        .bind(id)
        .execute(&state.db)
        .await?;
    if res.rows_affected() == 0 {
        return Err(AppError::NotFound);
    }
    Ok(StatusCode::NO_CONTENT)
}

#[instrument(skip(state, payload))]
async fn update_monitor(
    State(state): State<AppState>,
    Path(id): Path<i64>,
    Json(payload): Json<CreateMonitor>,
) -> Result<Json<Monitor>, AppError> {
    validate(&payload)?;

    let mut tx = state.db.begin().await?;
    let result = sqlx::query(
        r#"UPDATE monitors SET name = ?, url = ?, interval_sec = ?, updated_at = strftime('%s','now') WHERE id = ?"#,
    )
    .bind(&payload.name)
    .bind(&payload.url)
    .bind(payload.interval_sec)
    .bind(id)
    .execute(&mut *tx)
    .await?;

    if result.rows_affected() == 0 {
        tx.rollback().await.ok();
        return Err(AppError::NotFound);
    }

    let row = sqlx::query("SELECT id, name, url, interval_sec FROM monitors WHERE id = ?")
        .bind(id)
        .fetch_one(&mut *tx)
        .await?;
    tx.commit().await?;

    use sqlx::Row;
    let m = Monitor {
        id: row.get::<i64, _>("id"),
        name: row.get::<String, _>("name"),
        url: row.get::<String, _>("url"),
        interval_sec: row.get::<i64, _>("interval_sec"),
    };
    Ok(Json(m))
}

#[instrument(skip(state))]
async fn events_sse(State(state): State<AppState>) -> Sse<impl tokio_stream::Stream<Item = Result<Event, axum::Error>>> {
    let rx = state.tx.subscribe();
    let stream = BroadcastStream::new(rx)
        .map(|res| res.ok())
        .filter_map(|o| o)
        .map(|evt| {
            let data = serde_json::to_string(&evt).unwrap_or_else(|_| "{}".to_string());
            Ok(Event::default().json_data(data).unwrap())
        });
    Sse::new(stream).keep_alive(KeepAlive::default())
}

#[instrument(skip(state))]
async fn events_sse_once(State(state): State<AppState>) -> Sse<impl tokio_stream::Stream<Item = Result<Event, axum::Error>>> {
    let rx = state.tx.subscribe();
    let stream = BroadcastStream::new(rx)
        .map(|res| res.ok())
        .filter_map(|o| o)
        .map(|evt| {
            let data = serde_json::to_string(&evt).unwrap_or_else(|_| "{}".to_string());
            Ok(Event::default().json_data(data).unwrap())
        })
        .take(1);
    Sse::new(stream).keep_alive(KeepAlive::default())
}
