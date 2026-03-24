use anyhow::Result;
use redis::{AsyncCommands, Client, aio::ConnectionManager};
use serde_json::Value;
use tracing::warn;

/// Redis TTL for cached entries (24 h). Transactions are immutable once
/// confirmed, so a long TTL is safe and keeps memory usage bounded.
const TTL_SECS: u64 = 86_400;

/// Async Redis cache handle — cheaply cloneable (backed by a connection manager
/// that multiplexes over a single persistent connection).
#[derive(Clone)]
pub struct Cache {
    conn: ConnectionManager,
}

impl Cache {
    /// Connect to Redis at `url` (e.g. `redis://127.0.0.1:6379`).
    pub async fn new(url: &str) -> Result<Self> {
        let client = Client::open(url)?;
        let conn = ConnectionManager::new(client).await?;
        Ok(Self { conn })
    }

    /// Return a cached `eth_getTransactionByHash` result, or `None` on miss /
    /// Redis error.
    pub async fn get_transaction(&self, hash: &str) -> Option<Value> {
        self.get(&format!("tx:{hash}")).await
    }

    /// Cache an `eth_getTransactionByHash` result. Errors are logged and
    /// swallowed so a Redis failure never breaks the request path.
    pub async fn set_transaction(&self, hash: &str, data: &Value) {
        self.set(&format!("tx:{hash}"), data).await;
    }

    /// Return a cached `eth_getTransactionReceipt` result, or `None` on miss /
    /// Redis error.
    pub async fn get_receipt(&self, hash: &str) -> Option<Value> {
        self.get(&format!("rc:{hash}")).await
    }

    /// Cache an `eth_getTransactionReceipt` result.
    pub async fn set_receipt(&self, hash: &str, data: &Value) {
        self.set(&format!("rc:{hash}"), data).await;
    }

    // ── Internal helpers ─────────────────────────────────────────────────────

    async fn get(&self, key: &str) -> Option<Value> {
        let mut conn = self.conn.clone();
        match conn.get::<_, Option<String>>(key).await {
            Ok(Some(s)) => serde_json::from_str(&s).ok(),
            Ok(None) => None,
            Err(e) => {
                warn!(key, "redis GET error: {e}");
                None
            }
        }
    }

    async fn set(&self, key: &str, value: &Value) {
        let Ok(json) = serde_json::to_string(value) else {
            return;
        };
        let mut conn = self.conn.clone();
        if let Err(e) = conn.set_ex::<_, _, ()>(key, json, TTL_SECS).await {
            warn!(key, "redis SET error: {e}");
        }
    }
}
