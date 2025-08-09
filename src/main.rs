use rust_web::db::{init_pool, run_migrations};
use rust_web::routes::{self, app};
use rust_web::events::CheckEvent;
use tokio::sync::broadcast;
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
    let app = app(state);

    // Bind and serve with graceful shutdown
    let addr: SocketAddr = "127.0.0.1:3000".parse().unwrap();
    let listener = tokio::net::TcpListener::bind(addr).await?;
    info!(%addr, "server listening");

    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await?;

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
