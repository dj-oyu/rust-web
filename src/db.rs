use anyhow::Result;
use sqlx::sqlite::SqlitePoolOptions;
use sqlx::{Pool, Sqlite};
use std::time::Duration;
use tracing::info;

pub type Db = Pool<Sqlite>;

pub async fn init_pool(database_url: &str) -> Result<Db> {
    // Ensure parent folder exists for file-based SQLite URLs like sqlite://data/app.db
    if let Some(path) = database_url.strip_prefix("sqlite://") {
        if let Some((dir, _file)) = path.rsplit_once('/') {
            if !dir.is_empty() {
                let _ = std::fs::create_dir_all(dir);
            }
        }
    }

    let pool = SqlitePoolOptions::new()
        .max_connections(10)
        .min_connections(1)
        .acquire_timeout(Duration::from_secs(5))
        .idle_timeout(Duration::from_secs(30))
        .connect(database_url)
        .await?;

    info!("db pool ready");
    Ok(pool)
}

pub async fn init_pool_with_max(database_url: &str, max: u32) -> Result<Db> {
    if let Some(path) = database_url.strip_prefix("sqlite://") {
        if let Some((dir, _file)) = path.rsplit_once('/') {
            if !dir.is_empty() {
                let _ = std::fs::create_dir_all(dir);
            }
        }
    }
    let pool = SqlitePoolOptions::new()
        .max_connections(max)
        .min_connections(1.min(max))
        .acquire_timeout(Duration::from_secs(5))
        .idle_timeout(Duration::from_secs(30))
        .connect(database_url)
        .await?;
    info!("db pool ready (max={})", max);
    Ok(pool)
}

pub async fn run_migrations(pool: &Db) -> Result<()> {
    // Looks for ./migrations folder at runtime
    sqlx::migrate!("./migrations").run(pool).await?;
    Ok(())
}
