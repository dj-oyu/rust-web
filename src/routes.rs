use axum::{routing::get, Json, Router};
use axum::extract::State;
use axum::response::IntoResponse;
use serde::Serialize;
use tracing::instrument;

use crate::db::Db;

#[derive(Clone)]
pub struct AppState {
    pub db: Db,
}

pub fn app(state: AppState) -> Router {
    Router::new()
        .route("/", get(root))
        .route("/health", get(health))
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

