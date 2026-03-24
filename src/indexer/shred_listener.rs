use anyhow::Result;
use futures_util::{SinkExt, StreamExt};
use reqwest::Client;
use serde_json::{Value, json};
use tokio::time::{Duration, sleep};
use tokio_tungstenite::{connect_async, tungstenite::Message};
use tracing::{debug, error, info, warn};

use crate::db::Db;
use crate::global_ratelimiter::GlobalRateLimiter;
use crate::rpc_server::proxy::fetch_and_store_tx;

/// Subscribe to RISE shreds over WebSocket and eagerly index every transaction.
///
/// The loop reconnects automatically on any error so the indexer keeps running
/// even when the upstream WebSocket drops.
pub async fn run(db: Db, client: Client, ws_url: String, rpc_url: String, limiter: GlobalRateLimiter) {
    loop {
        if let Err(e) = connect_and_stream(&db, &client, &ws_url, &rpc_url, &limiter).await {
            error!("shred listener error: {e:#}");
        }
        info!("shred listener reconnecting in 2 s");
        sleep(Duration::from_secs(2)).await;
    }
}

async fn connect_and_stream(
    db: &Db,
    client: &Client,
    ws_url: &str,
    rpc_url: &str,
    limiter: &GlobalRateLimiter,
) -> Result<()> {
    info!("shred listener connecting to {ws_url}");
    let (mut ws, _) = connect_async(ws_url).await?;
    info!("shred listener connected");

    // Subscribe to shreds.
    let subscribe_msg = json!({
        "jsonrpc": "2.0",
        "method": "eth_subscribe",
        "params": ["shreds"],
        "id": 1,
    });
    ws.send(Message::Text(subscribe_msg.to_string().into()))
        .await?;

    // Consume the subscription confirmation.
    if let Some(Ok(Message::Text(msg))) = ws.next().await {
        let parsed: Value = serde_json::from_str(&msg)?;
        if let Some(sub_id) = parsed["result"].as_str() {
            info!("shred subscription id: {sub_id}");
        }
    }

    // Main event loop.
    while let Some(message) = ws.next().await {
        let text = match message? {
            Message::Text(t) => t,
            Message::Ping(d) => {
                ws.send(Message::Pong(d)).await?;
                continue;
            }
            Message::Close(_) => {
                warn!("shred WebSocket closed by server");
                break;
            }
            _ => continue,
        };

        let notification: Value = match serde_json::from_str(&text) {
            Ok(v) => v,
            Err(e) => {
                warn!("failed to parse shred notification: {e}");
                continue;
            }
        };

        handle_notification(db, client, rpc_url, &notification, limiter).await;
    }

    Ok(())
}

async fn handle_notification(
    db: &Db,
    client: &Client,
    rpc_url: &str,
    notification: &Value,
    limiter: &GlobalRateLimiter,
) {
    // Expected shape: notification.params.result.transactions[].transaction.hash
    let Some(transactions) = notification
        .pointer("/params/result/transactions")
        .and_then(Value::as_array)
    else {
        debug!("no transactions array in shred notification");
        return;
    };

    let block_number = notification
        .pointer("/params/result/blockNumber")
        .and_then(Value::as_u64)
        .unwrap_or(0);

    let shred_idx = notification
        .pointer("/params/result/shredIdx")
        .and_then(Value::as_u64)
        .unwrap_or(0);

    info!(
        block = block_number,
        shred = shred_idx,
        txs = transactions.len(),
        "received shred"
    );

    for tx_entry in transactions {
        let Some(hash) = tx_entry
            .pointer("/transaction/hash")
            .and_then(Value::as_str)
        else {
            warn!("shred transaction entry missing hash field");
            continue;
        };

        limiter.acquire().await;
        if let Err(e) = fetch_and_store_tx(db, client, rpc_url, hash).await {
            warn!(hash, "fetch_and_store_tx failed: {e:#}");
        }
    }
}
