# Rust KV Store

A high-performance in-memory key-value store with a REST HTTP API, TTL expiry, and file persistence — built with Rust + Tokio + Axum.

## Features

- **In-memory storage** with `RwLock<HashMap>` — concurrent reads, exclusive writes
- **TTL expiry** — set keys that auto-delete after N seconds
- **Background reaper** — async task sweeps expired keys every 5 seconds
- **File persistence** — `GET /snapshot` dumps the store to `snapshot.json`, auto-loaded on startup
- **CORS enabled** — usable from any frontend
- **Structured logging** via tracing

## Quick Start

```bash
git clone https://github.com/zakmafia/rust-kv-store
cd rust-kv-store
cargo run --release
# Server starts on :8082
```

## API

### Set a key
```bash
# Permanent
curl -X PUT http://localhost:8082/keys/username \
  -H "Content-Type: application/json" \
  -d '{"value":"zakmafia"}'

# With 60-second TTL
curl -X PUT http://localhost:8082/keys/session:abc \
  -H "Content-Type: application/json" \
  -d '{"value":{"user_id":42,"role":"admin"},"ttl":60}'
```

### Get a key
```bash
curl http://localhost:8082/keys/username
# → {"key":"username","value":"zakmafia","ttl_remaining":null}
```

### Delete a key
```bash
curl -X DELETE http://localhost:8082/keys/username
```

### List all keys (optional prefix filter)
```bash
curl "http://localhost:8082/keys?prefix=session:"
```

### Memory statistics
```bash
curl http://localhost:8082/stats
# → {"total_keys":42,"keys_with_ttl":7,"memory_estimate_bytes":8192}
```

### Snapshot (persist to disk)
```bash
curl http://localhost:8082/snapshot
```

## Tech Stack

- **Language**: Rust 1.70+
- **Async Runtime**: Tokio
- **HTTP Framework**: Axum 0.7
- **Concurrency**: tokio::sync::RwLock
- **Serialization**: serde + serde_json
- **CORS**: tower-http
