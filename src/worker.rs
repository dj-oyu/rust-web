use std::time::{Duration, Instant};

use crate::routes::AppState;
use crate::events::CheckEvent;
use tokio::task::JoinHandle;
use tracing::{info, instrument, warn};

pub fn start(state: AppState, tick: Duration) -> JoinHandle<()> {
    tokio::spawn(run(state, tick))
}

#[instrument(skip(state))]
async fn run(state: AppState, tick: Duration) {
    let mut interval = tokio::time::interval(tick);
    loop {
        interval.tick().await;
        if let Err(e) = tick_once(&state).await {
            warn!(error = %e, "worker tick error");
        }
    }
}

#[instrument(skip(state))]
async fn tick_once(state: &AppState) -> anyhow::Result<()> {
    // Select due monitors: no last check or now - last_ts >= interval
    let rows = sqlx::query(
        r#"
        SELECT m.id, m.url, m.interval_sec
        FROM monitors m
        LEFT JOIN (
            SELECT monitor_id, MAX(ts) AS last_ts
            FROM checks
            GROUP BY monitor_id
        ) c ON c.monitor_id = m.id
        WHERE c.last_ts IS NULL OR (strftime('%s','now') - c.last_ts) >= m.interval_sec
        "#,
    )
    .fetch_all(&state.db)
    .await?;

    for row in rows {
        use sqlx::Row;
        let id: i64 = row.get("id");
        let url: String = row.get("url");
        let _interval: i64 = row.get("interval_sec");

        let started = Instant::now();
        // Dummy implementation: don't actually perform HTTP yet.
        let ok = true;
        let status_code: Option<i32> = Some(200);
        let latency_ms = Some(started.elapsed().as_millis() as i64);
        let error: Option<String> = None;

        sqlx::query(
            "INSERT INTO checks (monitor_id, status_code, ok, latency_ms, error) VALUES (?, ?, ?, ?, ?)",
        )
        .bind(id)
        .bind(status_code)
        .bind(if ok { 1 } else { 0 })
        .bind(latency_ms)
        .bind(error.clone())
        .execute(&state.db)
        .await?;

        let _ = state.tx.send(CheckEvent {
            monitor_id: id,
            ok,
            latency_ms,
            status_code,
            error,
        });

        info!(monitor_id = id, url = %url, "dummy check recorded");
    }

    Ok(())
}

