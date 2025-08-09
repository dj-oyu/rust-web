use std::time::{Duration, Instant};

use crate::routes::AppState;
use crate::events::CheckEvent;
use futures::stream::{FuturesUnordered, StreamExt};
use std::sync::Arc;
use tokio::sync::{Semaphore, watch};
use tokio::task::JoinHandle;
use tracing::{info, instrument, warn};

#[derive(Clone, Debug)]
pub struct WorkerConfig {
    pub tick: Duration,
    pub concurrency_limit: usize,
    pub per_check_delay: Option<Duration>,
    // HTTP
    pub http_timeout: Duration,
    pub http_client: Option<reqwest::Client>,
}

impl WorkerConfig {
    pub fn simple(tick: Duration) -> Self {
        Self { tick, concurrency_limit: 4, per_check_delay: None, http_timeout: Duration::from_secs(5), http_client: None }
    }
}

pub struct Handle {
    join: JoinHandle<()>,
    stop_tx: watch::Sender<bool>,
}

impl Handle {
    pub async fn join(self) {
        let _ = self.join.await;
    }
    pub fn stop(&self) {
        let _ = self.stop_tx.send(true);
    }
    pub fn clone_stop_tx(&self) -> watch::Sender<bool> {
        self.stop_tx.clone()
    }
    pub fn abort(self) {
        self.join.abort();
    }
}

pub fn start(state: AppState, tick: Duration) -> JoinHandle<()> {
    let cfg = WorkerConfig::simple(tick);
    tokio::spawn(run(state, cfg, None))
}

pub fn start_with_config(state: AppState, cfg: WorkerConfig) -> Handle {
    let (tx, rx) = watch::channel(false);
    let join = tokio::spawn(run(state, cfg, Some(rx)));
    Handle { join, stop_tx: tx }
}

#[instrument(skip(state))]
async fn run(state: AppState, cfg: WorkerConfig, mut stop_rx: Option<watch::Receiver<bool>>) {
    // Run one cycle immediately to avoid initial delay
    if let Err(e) = tick_once(&state, &cfg).await {
        warn!(error = %e, "worker initial tick error");
    }
    let mut interval = tokio::time::interval(cfg.tick);
    loop {
        tokio::select! {
            _ = interval.tick() => {},
            _ = async {
                if let Some(rx) = &mut stop_rx { let _ = rx.changed().await; }
            } => { break; }
        }
        if let Err(e) = tick_once(&state, &cfg).await {
            warn!(error = %e, "worker tick error");
        }
    }
}

#[instrument(skip(state))]
async fn tick_once(state: &AppState, cfg: &WorkerConfig) -> anyhow::Result<()> {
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

    let sem = Arc::new(Semaphore::new(cfg.concurrency_limit.max(1)));
    let mut tasks = FuturesUnordered::new();
    for row in rows {
        use sqlx::Row;
        let id: i64 = row.get("id");
        let url: String = row.get("url");
        let state = state.clone();
        let sem = sem.clone();
        let delay = cfg.per_check_delay;
        let http_timeout = cfg.http_timeout;
        let client = cfg.http_client.clone().unwrap_or_else(|| reqwest::Client::builder().build().unwrap());
        tasks.push(async move {
            let _permit = sem.acquire().await.unwrap();
            let started = Instant::now();
            if let Some(d) = delay { tokio::time::sleep(d).await; }
            // Perform real HTTP GET with timeout
            let mut ok = false;
            let mut status_code: Option<i32> = None;
            let mut error: Option<String> = None;
            let resp = tokio::time::timeout(http_timeout, client.get(&url).send()).await;
            match resp {
                Err(_) => {
                    ok = false; error = Some("timeout".to_string());
                }
                Ok(Err(e)) => { ok = false; error = Some(e.to_string()); }
                Ok(Ok(r)) => {
                    status_code = Some(r.status().as_u16() as i32);
                    ok = r.status().is_success();
                }
            }
            let latency_ms = Some(started.elapsed().as_millis() as i64);

            if let Err(e) = sqlx::query(
                "INSERT INTO checks (monitor_id, status_code, ok, latency_ms, error) VALUES (?, ?, ?, ?, ?)",
            )
            .bind(id)
            .bind(status_code)
            .bind(if ok { 1 } else { 0 })
            .bind(latency_ms)
            .bind(error.clone())
            .execute(&state.db)
            .await {
                warn!(error = %e, monitor_id = id, "insert check failed");
                return;
            }

            let _ = state.tx.send(CheckEvent { monitor_id: id, ok, latency_ms, status_code, error });
            info!(monitor_id = id, url = %url, "dummy check recorded");
        });
    }
    while tasks.next().await.is_some() {}

    Ok(())
}

// Test helper: expose one-shot run for measuring behavior
pub async fn run_once_for_test(state: &AppState, cfg: &WorkerConfig) -> anyhow::Result<()> {
    tick_once(state, cfg).await
}
