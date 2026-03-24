# rise-indexer

A Rust service that indexes RISE Testnet transactions in real-time and serves an Ethereum JSON-RPC proxy backed by a three-tier storage stack: **Redis → SQLite → upstream node**.

## Architecture

```
                        ┌───────────────────────────────────────────────────────┐
                        │                rise-indexer (single binary)           │
                        │                                                       │
  wss://testnet ────────► shred_listener  ──┐                                   │
  riselabs.xyz/ws       │  (tokio task)     │  fetch_and_store_tx()             │
                        │                   ├──► SQLite  +  Redis               │
  https://testnet ──────► backfiller        │    (persist)   (cache)            │
  riselabs.xyz          │  (tokio task)   ──┘                                   │
        ▲               │                                                       │
        │               │  axum HTTP server  POST /                             │
  3. upstream           │  ┌─────────────────────────────────────────────────┐  │
     fallback           │  │  eth_getTransactionByHash                       │  │
                        │  │  eth_getTransactionReceipt                      │  │
  clients ──────────────►  │    1. Redis hit  ──────────────────► return     │  │
  (curl / ethers.js)    │  │    2. SQLite hit ──► re-cache ──────► return    │  │
                        │  │    3. Fetch upstream ──► SQLite + Redis ► return│  │
                        │  │                                                 │  │
                        │  │  all other methods ──► upstream proxy           │  │
                        │  └─────────────────────────────────────────────────┘  │
                        └──────────────────────────────────────────────────────-┘
```

### Request lookup flow

```
Incoming request
      │
      ▼
  Redis cache ──── HIT ──────────────────────────────► return
      │ MISS
      ▼
  SQLite (SSD) ─── HIT ──► write-back to Redis ──────► return
      │ MISS
      ▼
  RISE upstream ──────────► store in SQLite + Redis ──► return
```

### Components

| Component      | File                            | Description                                              |
| -------------- | ------------------------------- | -------------------------------------------------------- |
| Config         | `src/config.rs`                 | Reads env vars with sensible defaults                    |
| Cache          | `src/cache.rs`                  | Redis wrapper (TTL-based in-memory cache)                |
| Database       | `src/db.rs`                     | SQLite wrapper — persistent SSD-backed storage           |
| Proxy helper   | `src/rpc_server/proxy.rs`       | `upstream_call` + shared `fetch_and_store_tx`            |
| Shred listener | `src/indexer/shred_listener.rs` | WS `eth_subscribe shreds` → eager fetch + store          |
| Backfiller     | `src/indexer/backfiller.rs`     | Historical block walk (best-effort, bounded concurrency) |
| RPC handler    | `src/rpc_server/handler.rs`     | Redis → SQLite → upstream routing                        |
| Entry point    | `src/main.rs`                   | Wires all tasks, shares `Arc<Db>` + `Cache`              |

### Key design decisions

- **Three-tier storage** — Redis serves sub-millisecond reads for hot data; SQLite persists everything to disk; the upstream node is the last resort.
- **Write-back caching** — on a SQLite hit the result is written back to Redis so subsequent requests never reach disk.
- **Raw JSON blob storage** — the `result` field is stored as-is; the on-wire format always matches the upstream node exactly.
- **Eager enrichment from shreds** — shred notifications are partial. On every new hash the full tx + receipt are fetched and stored in both SQLite and Redis immediately.
- **Single binary, shared state** — all tasks share one `Arc<Mutex<Connection>>`, one `ConnectionManager` (Redis), and one `reqwest::Client`. No IPC, no microservices.
- **Best-effort backfiller** — errors are logged and skipped; the backfiller never blocks the real-time path.

---

## Quick start

### Option A — Docker Compose (recommended)

Runs **Redis**, the **indexer**, and a **SQLite web viewer** with a single command.

```bash
# 1. Clone / enter the repo
cd rise-indexer

# 2. Start all services (builds the Rust binary on first run — takes ~2 min)
docker compose up --build

# Start in detached (background) mode
docker compose up --build -d

# View live logs
docker compose logs -f

# Stop all services
docker compose down

# Stop and wipe all persisted volumes (Redis + SQLite data)
docker compose down -v
```

| Service      | URL                   | Description                         |
| ------------ | --------------------- | ----------------------------------- |
| `indexer`    | http://localhost:8545 | JSON-RPC proxy + indexer            |
| `redis`      | localhost:6379        | In-memory cache (internal)          |
| `sqlite-web` | http://localhost:8080 | Browser UI to inspect the SQLite DB |

### Option B — Local (cargo)

```bash
# Prerequisites: Rust 1.85+, a running Redis instance
redis-server &          # or: docker run -p 6379:6379 redis:7-alpine

cargo run --release
```

The server starts on `http://0.0.0.0:8545` by default.

---

## Testing

```bash
# Forward to upstream (proxy path)
curl -s -X POST http://localhost:8545 \
  -H 'Content-Type: application/json' \
  -d '{"jsonrpc":"2.0","method":"eth_blockNumber","id":1}' | jq

# Replace with a real tx hash from the testnet
TX=0xYOUR_TX_HASH_HERE

# First call: miss on Redis + SQLite → fetched from upstream, stored, returned
curl -s -X POST http://localhost:8545 \
  -H 'Content-Type: application/json' \
  -d "{\"jsonrpc\":\"2.0\",\"method\":\"eth_getTransactionByHash\",\"params\":[\"$TX\"],\"id\":1}" | jq

# Second call: Redis hit (sub-millisecond)
curl -s -X POST http://localhost:8545 \
  -H 'Content-Type: application/json' \
  -d "{\"jsonrpc\":\"2.0\",\"method\":\"eth_getTransactionReceipt\",\"params\":[\"$TX\"],\"id\":1}" | jq
```

---

## Inspect the SQLite database

```bash
# Via the sqlite-web UI (Docker Compose only)
open http://localhost:8080

# Via Docker (no local sqlite3 required)
docker run --rm -it \
  -v $(pwd):/data \
  keinos/sqlite3 sqlite3 /data/rise_index.db \
  ".headers on" ".mode column" "SELECT * FROM transactions LIMIT 10;"
```

---

## Configuration

All settings are read from environment variables or a `.env` file in the working directory.

| Variable               | Default                         | Description                                               |
| ---------------------- | ------------------------------- | --------------------------------------------------------- |
| `RISE_RPC_URL`         | `https://testnet.riselabs.xyz`  | Upstream HTTP JSON-RPC endpoint                           |
| `RISE_WS_URL`          | `wss://testnet.riselabs.xyz/ws` | Upstream WebSocket endpoint for shred subscriptions       |
| `SERVER_ADDR`          | `0.0.0.0:8545`                  | Address the local server listens on                       |
| `DB_PATH`              | `rise_index.db`                 | SQLite database file path (use `:memory:` for ephemeral)  |
| `REDIS_URL`            | `redis://127.0.0.1:6379`        | Redis connection URL                                      |
| `BACKFILL_CONCURRENCY` | `3`                             | Max concurrent block requests during backfill             |
| `RUST_LOG`             | `rise_indexer=info`             | Log filter (e.g. `rise_indexer=debug` for verbose output) |

---

## Out of scope (PoC limitations)

- Reorg handling
- Testing & benchmarking
- Monitoring / metrics
- Authentication or rate limiting on the local server
- Database schema migrations
