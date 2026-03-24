use axum::{
    Json,
    body::Bytes,
    extract::State,
    http::StatusCode,
    response::IntoResponse,
};
use reqwest::Client;
use serde_json::{Value, json};
use tracing::{debug, info, warn};

use crate::cache::Cache;
use crate::db::Db;
use crate::global_ratelimiter::GlobalRateLimiter;
use crate::rpc_server::proxy::{fetch_and_store_tx, upstream_call};

/// Shared state injected into every handler by axum.
#[derive(Clone)]
pub struct AppState {
    pub db: Db,
    pub cache: Cache,
    pub client: Client,
    pub rpc_url: String,
    pub limiter: GlobalRateLimiter,
}

/// Single `POST /` endpoint that handles every Ethereum JSON-RPC request.
///
/// Accepts any body with valid JSON — `Content-Type` is not enforced so that
/// plain `curl -d '{...}'` calls work without extra flags.
///
/// - `eth_getTransactionByHash` and `eth_getTransactionReceipt` are served
///   from the local SQLite cache.  On a cache miss the method is fetched from
///   the upstream node and stored before responding.
/// - All other methods are forwarded directly to the upstream node.
pub async fn handle(
    State(state): State<AppState>,
    body: Bytes,
) -> impl IntoResponse {
    let body: Value = match serde_json::from_slice(&body) {
        Ok(v) => v,
        Err(e) => {
            let error_resp = json!({
                "jsonrpc": "2.0",
                "id": null,
                "error": { "code": -32700, "message": format!("parse error: {e}") }
            });
            return (StatusCode::OK, Json(error_resp)).into_response();
        }
    };
    let method = body["method"].as_str().unwrap_or("").to_owned();
    let id = body["id"].clone();

    debug!(method, "incoming JSON-RPC request");

    let result = match method.as_str() {
        "eth_getTransactionByHash" => {
            handle_get_transaction(&state, &body, &id).await
        }
        "eth_getTransactionReceipt" => {
            handle_get_receipt(&state, &body, &id).await
        }
        _ => {
            // Forward everything else transparently.
            forward_to_upstream(&state, &body).await
        }
    };

    match result {
        Ok(response) => (StatusCode::OK, Json(response)).into_response(),
        Err(e) => {
            warn!("handler error for method={method}: {e:#}");
            let error_resp = json!({
                "jsonrpc": "2.0",
                "id": id,
                "error": { "code": -32603, "message": format!("{e:#}") }
            });
            (StatusCode::OK, Json(error_resp)).into_response()
        }
    }
}

// ─── Method-specific handlers ────────────────────────────────────────────────

async fn handle_get_transaction(
    state: &AppState,
    body: &Value,
    id: &Value,
) -> anyhow::Result<Value> {
    let hash = extract_first_param(body)?;

    // 1. Redis hit — fastest path.
    if let Some(cached) = state.cache.get_transaction(&hash).await {
        debug!(hash, "redis hit: eth_getTransactionByHash");
        return Ok(rpc_ok(id, cached));
    }

    // 2. SQLite hit — re-populate Redis and return.
    if let Some(stored) = state.db.get_transaction(&hash) {
        debug!(hash, "sqlite hit: eth_getTransactionByHash");
        state.cache.set_transaction(&hash, &stored).await;
        return Ok(rpc_ok(id, stored));
    }

    // 3. Full miss — fetch from upstream, persist in SQLite, then cache.
    info!(hash, "cache miss: fetching eth_getTransactionByHash from upstream");
    state.limiter.acquire().await;
    fetch_and_store_tx(&state.db, &state.client, &state.rpc_url, &hash).await?;

    let result = state.db.get_transaction(&hash).unwrap_or(Value::Null);
    if !result.is_null() {
        state.cache.set_transaction(&hash, &result).await;
    }
    Ok(rpc_ok(id, result))
}

async fn handle_get_receipt(
    state: &AppState,
    body: &Value,
    id: &Value,
) -> anyhow::Result<Value> {
    let hash = extract_first_param(body)?;

    // 1. Redis hit — fastest path.
    if let Some(cached) = state.cache.get_receipt(&hash).await {
        debug!(hash, "redis hit: eth_getTransactionReceipt");
        return Ok(rpc_ok(id, cached));
    }

    // 2. SQLite hit — re-populate Redis and return.
    if let Some(stored) = state.db.get_receipt(&hash) {
        debug!(hash, "sqlite hit: eth_getTransactionReceipt");
        state.cache.set_receipt(&hash, &stored).await;
        return Ok(rpc_ok(id, stored));
    }

    // 3. Full miss — fetch from upstream, persist in SQLite, then cache.
    info!(hash, "cache miss: fetching eth_getTransactionReceipt from upstream");
    state.limiter.acquire().await;
    fetch_and_store_tx(&state.db, &state.client, &state.rpc_url, &hash).await?;

    let result = state.db.get_receipt(&hash).unwrap_or(Value::Null);
    if !result.is_null() {
        state.cache.set_receipt(&hash, &result).await;
    }
    Ok(rpc_ok(id, result))
}
use tokio::time::{sleep, Duration};

/// Forward external (user) requests to upstream with retry on rate limit (429) errors.
async fn forward_to_upstream(state: &AppState, body: &Value) -> anyhow::Result<Value> {
    info!(method = body["method"].as_str().unwrap_or("?"), "proxying to upstream");
    let mut attempt = 0;
    let max_retries = 5;
    let mut delay = Duration::from_secs(2);
    loop {
        state.limiter.acquire().await;
        let result = upstream_call(&state.client, &state.rpc_url, body).await;
        match &result {
            Err(e) if e.to_string().contains("429") && attempt < max_retries => {
                warn!(attempt, "rate limited (429), retrying after {}s", delay.as_secs());
                sleep(delay).await;
                attempt += 1;
                delay *= 2;
                continue;
            }
            _ => return result,
        }
    }
}

// ─── Helpers ─────────────────────────────────────────────────────────────────

/// Build a successful JSON-RPC 2.0 response envelope.
fn rpc_ok(id: &Value, result: Value) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "result": result,
    })
}

/// Extract the first element of the `params` array as a string (the tx hash).
fn extract_first_param(body: &Value) -> anyhow::Result<String> {
    body["params"]
        .as_array()
        .and_then(|a| a.first())
        .and_then(Value::as_str)
        .map(|s| s.to_owned())
        .ok_or_else(|| anyhow::anyhow!("missing or invalid first param"))
}
