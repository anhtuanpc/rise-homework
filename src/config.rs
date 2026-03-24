/// Runtime configuration read from environment variables (or a `.env` file).
///
/// All fields default to sane values so that `cargo run` works out of the box
/// against the public RISE Testnet without any additional setup.
#[derive(Debug, Clone)]
pub struct Config {
    /// HTTP JSON-RPC endpoint of the upstream RISE node.
    pub rpc_url: String,
    /// WebSocket endpoint used for shred subscriptions.
    pub ws_url: String,
    /// Address the local RPC server listens on.
    pub server_addr: String,
    /// Path to the SQLite database file.  Use `:memory:` for ephemeral storage.
    pub db_path: String,
    /// Redis connection URL for the in-memory cache layer.
    pub redis_url: String,
    /// Maximum number of concurrent requests the backfiller issues at once.
    pub backfill_concurrency: usize,
}

impl Config {
    /// Load configuration from environment variables.
    ///
    /// Call `dotenvy::dotenv().ok()` before this to also pick up `.env` files.
    pub fn from_env() -> Self {
        Self {
            rpc_url: env_or("RISE_RPC_URL", "https://testnet.riselabs.xyz"),
            ws_url: env_or("RISE_WS_URL", "wss://testnet.riselabs.xyz/ws"),
            server_addr: env_or("SERVER_ADDR", "0.0.0.0:8545"),
            db_path: env_or("DB_PATH", "rise_index.db"),
            redis_url: env_or("REDIS_URL", "redis://127.0.0.1:6379"),
            backfill_concurrency: env_or("BACKFILL_CONCURRENCY", "3")
                .parse()
                .expect("BACKFILL_CONCURRENCY must be a positive integer"),
        }
    }
}

fn env_or(key: &str, default: &str) -> String {
    std::env::var(key).unwrap_or_else(|_| default.to_owned())
}
