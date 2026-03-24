use std::sync::{Arc, Mutex};

use anyhow::Result;
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::Value;

/// Shared, thread-safe SQLite database handle.
///
/// We store raw JSON-RPC `result` blobs so the on-wire format always matches
/// what the upstream node returns — no typed mapping required.
///
/// Schema
/// ------
/// ```sql
/// CREATE TABLE IF NOT EXISTS transactions (hash TEXT PRIMARY KEY, data TEXT NOT NULL);
/// CREATE TABLE IF NOT EXISTS receipts     (hash TEXT PRIMARY KEY, data TEXT NOT NULL);
/// ```
#[derive(Clone)]
pub struct Db(Arc<Mutex<Connection>>);

impl Db {
    /// Open (or create) the SQLite database at `path` and apply the schema.
    pub fn open(path: &str) -> Result<Self> {
        let conn = Connection::open(path)?;

        conn.execute_batch(
            "PRAGMA journal_mode=WAL;
             CREATE TABLE IF NOT EXISTS transactions (
                 hash TEXT PRIMARY KEY,
                 data TEXT NOT NULL
             );
             CREATE TABLE IF NOT EXISTS receipts (
                 hash TEXT PRIMARY KEY,
                 data TEXT NOT NULL
             );",
        )?;

        Ok(Self(Arc::new(Mutex::new(conn))))
    }

    /// Return the cached `eth_getTransactionByHash` result, or `None` on a miss.
    pub fn get_transaction(&self, hash: &str) -> Option<Value> {
        let conn = self.0.lock().expect("db lock poisoned");
        conn.query_row(
            "SELECT data FROM transactions WHERE hash = ?1",
            params![hash],
            |row| row.get::<_, String>(0),
        )
        .optional()
        .ok()
        .flatten()
        .and_then(|s| serde_json::from_str(&s).ok())
    }

    /// Return the cached `eth_getTransactionReceipt` result, or `None` on a miss.
    pub fn get_receipt(&self, hash: &str) -> Option<Value> {
        let conn = self.0.lock().expect("db lock poisoned");
        conn.query_row(
            "SELECT data FROM receipts WHERE hash = ?1",
            params![hash],
            |row| row.get::<_, String>(0),
        )
        .optional()
        .ok()
        .flatten()
        .and_then(|s| serde_json::from_str(&s).ok())
    }

    /// Upsert a transaction; silently ignores duplicate hashes.
    pub fn insert_transaction(&self, hash: &str, data: &Value) -> Result<()> {
        let json = serde_json::to_string(data)?;
        let conn = self.0.lock().expect("db lock poisoned");
        conn.execute(
            "INSERT OR IGNORE INTO transactions (hash, data) VALUES (?1, ?2)",
            params![hash, json],
        )?;
        Ok(())
    }

    /// Upsert a receipt; silently ignores duplicate hashes.
    pub fn insert_receipt(&self, hash: &str, data: &Value) -> Result<()> {
        let json = serde_json::to_string(data)?;
        let conn = self.0.lock().expect("db lock poisoned");
        conn.execute(
            "INSERT OR IGNORE INTO receipts (hash, data) VALUES (?1, ?2)",
            params![hash, json],
        )?;
        Ok(())
    }

    /// Return `true` if *both* the transaction and its receipt are already stored.
    pub fn has_both(&self, hash: &str) -> bool {
        self.get_transaction(hash).is_some() && self.get_receipt(hash).is_some()
    }
}
