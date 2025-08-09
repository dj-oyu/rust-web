use rust_web::db::{init_pool, run_migrations};
use rust_web::routes::{self, app};
use rust_web::events::CheckEvent;
use rust_web::worker::{self, WorkerConfig};
use tokio::sync::broadcast;
use std::time::Duration;
use std::net::SocketAddr;
use tokio::signal;
use tracing::{error, info};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    init_tracing();

    let database_url = std::env::var("DATABASE_URL")
        .unwrap_or_else(|_| "sqlite://data/app.db".to_string());

    // Init DB and run migrations
    let pool = init_pool(&database_url).await?;
    if let Err(e) = run_migrations(&pool).await {
        error!(error = %e, "DB migrations failed");
        return Err(e);
    }

    let (tx, _rx) = broadcast::channel::<CheckEvent>(256);
    let state = routes::AppState { db: pool.clone(), tx: tx.clone() };

    // Start background worker with a simple config
    let worker_cfg = WorkerConfig::simple(Duration::from_secs(1));
    let worker_handle = worker::start_with_config(state.clone(), worker_cfg);
    let stop_tx = worker_handle.clone_stop_tx();

    let app = app(state);

    // Bind and serve with graceful shutdown
    let addr: SocketAddr = std::env::var("RUST_WEB_ADDR")
        .unwrap_or_else(|_| "127.0.0.1:3000".to_string())
        .parse()
        .expect("invalid RUST_WEB_ADDR, expected HOST:PORT");
    let listener = tokio::net::TcpListener::bind(addr).await?;
    let actual_addr = listener.local_addr()?;
    info!(addr = %actual_addr, "server listening");

    axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            shutdown_signal().await;
            let _ = stop_tx.send(true);
        })
        .await?;

    // Ensure worker finishes before exiting
    worker_handle.join().await;

    Ok(())
}

fn init_tracing() {
    use tracing_subscriber::{fmt, EnvFilter};
    let filter = EnvFilter::try_from_default_env()
        .or_else(|_| EnvFilter::try_new("info,sqlx=warn,axum=info"))
        .unwrap();
    fmt().with_env_filter(filter).init();
}

async fn shutdown_signal() {
    // Wait for CTRL+C
    let ctrl_c = async {
        signal::ctrl_c().await.expect("failed to install CTRL+C handler");
    };

    #[cfg(unix)]
    let terminate = async {
        use tokio::signal::unix::{signal, SignalKind};
        let mut sigterm = signal(SignalKind::terminate()).expect("failed to install SIGTERM handler");
        sigterm.recv().await;
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {}
        _ = terminate => {}
    }
    info!("signal received, starting graceful shutdown");
}
