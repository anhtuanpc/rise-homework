# ─── Build stage ─────────────────────────────────────────────────────────────
FROM rust:slim-bookworm AS builder

RUN apt-get update && apt-get install -y \
    pkg-config \
    libssl-dev \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# Cache dependency compilation separately from application code.
# 1. Copy only the manifest files and build a stub binary.
COPY Cargo.toml Cargo.lock ./
RUN mkdir -p src && echo "fn main() {}" > src/main.rs
RUN cargo build --release --locked
# Remove the stub artifacts so the real build is not skipped.
RUN rm -f target/release/rise-indexer target/release/deps/rise_indexer*

# 2. Copy application source and do the final build.
COPY src ./src
RUN cargo build --release --locked

# ─── Runtime stage ───────────────────────────────────────────────────────────
FROM debian:bookworm-slim

RUN apt-get update && apt-get install -y \
    ca-certificates \
    libssl3 \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY --from=builder /app/target/release/rise-indexer /app/rise-indexer

# SQLite database is stored on a mounted volume at /data.
VOLUME ["/data"]
EXPOSE 8545

CMD ["/app/rise-indexer"]
