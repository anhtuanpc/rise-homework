use anyhow::{Context, Result, bail};
use reqwest::Client;
use serde_json::{Value, json};
use tracing::{debug, warn};

use crate::db::Db;

// ─── JSON-RPC helpers ────────────────────────────────────────────────────────

/// Fire a raw JSON-RPC request body at `url` and return the full response body.
///
/// All callers must acquire a permit from the global rate limiter before calling this function.
pub async fn upstream_call(
    client: &Client,
    url: &str,
    body: &Value,
) -> Result<Value> {
    let resp = client
        .post(url)
        .json(body)
        .send()
        .await
        .context("upstream HTTP request failed")?;

    let status = resp.status();
    let text = resp.text().await.context("reading upstream response body")?;

    if !status.is_success() {
        bail!("upstream HTTP {status}: {}", text.trim());
    }
    if text.is_empty() {
        bail!("upstream returned empty body (HTTP {status})");
    }

    let value: Value = serde_json::from_str(&text).context("parsing upstream JSON")?;
    Ok(value)
}

/// Build a minimal JSON-RPC 2.0 request object.
fn rpc_request(method: &str, params: Value, id: u64) -> Value {
    json!({
        "jsonrpc": "2.0",
        "method": method,
        "params": params,
        "id": id,
    })
}

/// Extract the `result` field from a JSON-RPC response, failing if the
/// response contains a top-level `error` object.
fn extract_result(resp: Value) -> Result<Value> {
    if let Some(err) = resp.get("error") {
        bail!("JSON-RPC error: {err}");
    }
    Ok(resp["result"].clone())
}

// ─── Shared fetch-and-store helper ───────────────────────────────────────────

/// Fetch the full transaction **and** its receipt from the upstream node and
/// persist both in the local database.
///
/// This is intentionally idempotent: if both rows already exist the function
/// returns immediately without making any network calls.
pub async fn fetch_and_store_tx(
    db: &Db,
    client: &Client,
    url: &str,
    hash: &str,
) -> Result<()> {
    if db.has_both(hash) {
        debug!(hash, "already indexed, skipping");
        return Ok(());
    }

    // Fetch transaction and receipt concurrently.
    let tx_req = rpc_request("eth_getTransactionByHash", json!([hash]), 1);
    let rc_req = rpc_request("eth_getTransactionReceipt", json!([hash]), 2);

    let (tx_resp, rc_resp) = tokio::try_join!(
        upstream_call(client, url, &tx_req),
        upstream_call(client, url, &rc_req),
    )?;

    let tx_result = extract_result(tx_resp)?;
    let rc_result = extract_result(rc_resp)?;

    // Store only non-null results (a tx that the node doesn't know yet returns null).
    if !tx_result.is_null() {
        db.insert_transaction(hash, &tx_result)
            .context("inserting transaction")?;
    } else {
        warn!(hash, "upstream returned null for eth_getTransactionByHash");
    }

    if !rc_result.is_null() {
        db.insert_receipt(hash, &rc_result)
            .context("inserting receipt")?;
    } else {
        warn!(hash, "upstream returned null for eth_getTransactionReceipt");
    }

    debug!(hash, "indexed transaction + receipt");
    Ok(())
}
