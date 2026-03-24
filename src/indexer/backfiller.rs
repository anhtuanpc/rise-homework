use anyhow::{Context, Result};
use reqwest::Client;
use serde_json::json;
use tracing::{error, info, warn};

use crate::db::Db;
use crate::global_ratelimiter::GlobalRateLimiter;
use crate::rpc_server::proxy::{fetch_and_store_tx, upstream_call};

/// Best-effort historical backfiller.
///
/// Walks from the latest block down to block 0, fetching every transaction
/// and receipt into the local database.  Errors are logged and skipped so
/// they never interrupt the real-time shred indexer.
pub async fn run(db: Db, client: Client, rpc_url: String, limiter: GlobalRateLimiter) {
    if let Err(e) = backfill(&db, &client, &rpc_url, &limiter).await {
        error!("backfiller exited with error: {e:#}");
    }
}

async fn backfill(
    db: &Db,
    client: &Client,
    rpc_url: &str,
    limiter: &GlobalRateLimiter,
) -> Result<()> {
    let latest = fetch_latest_block_number(client, rpc_url, limiter).await.context("fetching latest block number")?;

    info!(latest_block = latest, "backfiller starting");
    for block_num in (0..=latest).rev() {
        if let Err(e) = process_block(db, client, rpc_url, block_num, limiter).await {
            warn!(block = block_num, "backfiller block error: {e:#}");
        }
    }
    info!("backfiller finished all blocks processed");
    Ok(())
}

async fn process_block(
    db: &Db,
    client: &Client,
    rpc_url: &str,
    block_num: u64,
    limiter: &GlobalRateLimiter,
) -> Result<()> {
    let hex_block = format!("0x{block_num:x}");
    let req = json!({
        "jsonrpc": "2.0",
        "method": "eth_getBlockByNumber",
        "params": [hex_block, true],
        "id": 1,
    });

    limiter.acquire().await;
    let resp = upstream_call(client, rpc_url, &req).await.context("eth_getBlockByNumber")?;

    let block = &resp["result"];
    if block.is_null() {
        return Ok(()); // block not yet available — skip
    }

    let transactions = match block["transactions"].as_array() {
        Some(txs) => txs.clone(),
        None => return Ok(()),
    };

    if transactions.is_empty() {
        return Ok(());
    }

    info!(block = block_num, txs = transactions.len(), "backfilling block");

    for tx in &transactions {
        let hash = match tx["hash"].as_str() {
            Some(h) => h,
            None => {
                warn!(block = block_num, "transaction missing hash field");
                continue;
            }
        };

        limiter.acquire().await;
        if let Err(e) = fetch_and_store_tx(db, client, rpc_url, hash).await {
            warn!(block = block_num, hash, "fetch_and_store_tx error: {e:#}");
        }
    }

    Ok(())
}

async fn fetch_latest_block_number(
    client: &Client,
    rpc_url: &str,
    limiter: &GlobalRateLimiter,
) -> Result<u64> {
    let req = json!({
        "jsonrpc": "2.0",
        "method": "eth_blockNumber",
        "params": [],
        "id": 1,
    });
    limiter.acquire().await;
    let resp = upstream_call(client, rpc_url, &req).await?;
    let hex = resp["result"]
        .as_str()
        .context("eth_blockNumber result is not a string")?;
    let num = u64::from_str_radix(hex.trim_start_matches("0x"), 16)
        .context("parsing block number hex")?;
    Ok(num)
}
