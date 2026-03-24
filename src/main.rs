mod cache;
mod config;
mod db;
mod indexer;
mod global_ratelimiter;
mod rpc_server;

use anyhow::Result;
use axum::Router;
use axum::routing::post;
use reqwest::Client;
use tracing::info;

use cache::Cache;
use config::Config;
use db::Db;
use global_ratelimiter::GlobalRateLimiter;
use rpc_server::handler::{AppState, handle};

#[tokio::main]
async fn main() -> Result<()> {
    // Load .env file if present (silently ignored if missing).
    dotenvy::dotenv().ok();

    // Initialise structured logging.  Set RUST_LOG=debug for verbose output.
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "rise_indexer=info".into()),
        )
        .init();

    let cfg = Config::from_env();
    info!(
        rpc_url = %cfg.rpc_url,
        ws_url = %cfg.ws_url,
        server_addr = %cfg.server_addr,
        db_path = %cfg.db_path,
        backfill_concurrency = cfg.backfill_concurrency,
        "configuration loaded"
    );

    // Open the database (creates the file and schema if needed).
    let db = Db::open(&cfg.db_path)?;
    info!("database opened at {}", cfg.db_path);

    // Connect to Redis (in-memory cache layer in front of SQLite).
    let cache = Cache::new(&cfg.redis_url).await?;
    info!("redis cache connected at {}", cfg.redis_url);

    // Global rate limiter: set max requests per second.
    let limiter = GlobalRateLimiter::new(30); // Set your max req/sec here
    info!(max_rps = 10, "global rate limiter initialised");

    // One reqwest client is shared across all tasks (connection pooling).
    let client = Client::new();

    // ── Spawn background tasks ───────────────────────────────────────────────

    // 1. Real-time shred listener: connects to the WebSocket and indexes every
    //    new transaction as it is confirmed.
    tokio::spawn(indexer::shred_listener::run(
        db.clone(),
        client.clone(),
        cfg.ws_url.clone(),
        cfg.rpc_url.clone(),
        limiter.clone(),
    ));

    // 2. Best-effort historical backfiller: walks all blocks from tip to 0 and
    //    indexes any transactions that aren't already in the database.
    tokio::spawn(indexer::backfiller::run(
        db.clone(),
        client.clone(),
        cfg.rpc_url.clone(),
        limiter.clone(),
    ));

    // ── Start the JSON-RPC HTTP server ───────────────────────────────────────

    let state = AppState {
        db,
        cache,
        client,
        rpc_url: cfg.rpc_url,
        limiter,
    };

    let app = Router::new()
        .route("/", post(handle))
        .with_state(state);

    let listener = tokio::net::TcpListener::bind(&cfg.server_addr).await?;
    info!("JSON-RPC server listening on http://{}", cfg.server_addr);

    axum::serve(listener, app).await?;

    Ok(())
}
