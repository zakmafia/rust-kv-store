use axum::{
    extract::{Path, Query, State},
    http::StatusCode,
    response::Json,
    routing::get,
    Router,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    collections::HashMap,
    fs,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::RwLock;
use tower_http::cors::CorsLayer;
use tracing::info;

// ── Store ──────────────────────────────────────────────────────────────────

#[derive(Clone)]
struct Entry {
    value: Value,
    expires_at: Option<Instant>,
}

impl Entry {
    fn is_expired(&self) -> bool {
        self.expires_at.map_or(false, |t| Instant::now() > t)
    }
}

type Store = Arc<RwLock<HashMap<String, Entry>>>;

// ── Request/Response types ─────────────────────────────────────────────────

#[derive(Deserialize)]
struct SetBody {
    value: Value,
    /// Optional TTL in seconds
    ttl: Option<u64>,
}

#[derive(Serialize)]
struct GetResponse {
    key: String,
    value: Value,
    ttl_remaining: Option<f64>,
}

#[derive(Deserialize)]
struct ListQuery {
    prefix: Option<String>,
}

#[derive(Serialize)]
struct StatsResponse {
    total_keys: usize,
    keys_with_ttl: usize,
    memory_estimate_bytes: usize,
}

// ── Handlers ───────────────────────────────────────────────────────────────

async fn health() -> Json<Value> {
    Json(json!({ "status": "ok", "service": "kvstore" }))
}

async fn get_key(
    Path(key): Path<String>,
    State(store): State<Store>,
) -> Result<Json<GetResponse>, (StatusCode, Json<Value>)> {
    let store = store.read().await;
    match store.get(&key) {
        Some(entry) if !entry.is_expired() => {
            let ttl_remaining = entry.expires_at.map(|t| {
                t.duration_since(Instant::now()).as_secs_f64().max(0.0)
            });
            Ok(Json(GetResponse {
                key,
                value: entry.value.clone(),
                ttl_remaining,
            }))
        }
        _ => Err((
            StatusCode::NOT_FOUND,
            Json(json!({ "error": "key not found or expired" })),
        )),
    }
}

async fn set_key(
    Path(key): Path<String>,
    State(store): State<Store>,
    Json(body): Json<SetBody>,
) -> (StatusCode, Json<Value>) {
    let expires_at = body.ttl.map(|secs| Instant::now() + Duration::from_secs(secs));
    let mut store = store.write().await;
    let is_new = !store.contains_key(&key);
    store.insert(key.clone(), Entry { value: body.value, expires_at });
    let status = if is_new { StatusCode::CREATED } else { StatusCode::OK };
    let ttl_msg = body.ttl.map(|t| format!("expires in {}s", t)).unwrap_or_else(|| "no TTL".into());
    (status, Json(json!({ "key": key, "set": true, "ttl": ttl_msg })))
}

async fn delete_key(
    Path(key): Path<String>,
    State(store): State<Store>,
) -> (StatusCode, Json<Value>) {
    let mut store = store.write().await;
    if store.remove(&key).is_some() {
        (StatusCode::OK, Json(json!({ "key": key, "deleted": true })))
    } else {
        (StatusCode::NOT_FOUND, Json(json!({ "error": "key not found" })))
    }
}

async fn list_keys(
    Query(query): Query<ListQuery>,
    State(store): State<Store>,
) -> Json<Value> {
    let store = store.read().await;
    let prefix = query.prefix.as_deref().unwrap_or("");
    let keys: Vec<&String> = store
        .iter()
        .filter(|(k, v)| k.starts_with(prefix) && !v.is_expired())
        .map(|(k, _)| k)
        .collect();
    Json(json!({ "keys": keys, "count": keys.len() }))
}

async fn get_stats(State(store): State<Store>) -> Json<StatsResponse> {
    let store = store.read().await;
    let active: Vec<_> = store.values().filter(|v| !v.is_expired()).collect();
    let keys_with_ttl = active.iter().filter(|e| e.expires_at.is_some()).count();
    // Rough memory estimate: each entry ≈ serialized JSON length + overhead
    let memory_estimate_bytes = active
        .iter()
        .map(|e| e.value.to_string().len() + 64)
        .sum();
    Json(StatsResponse {
        total_keys: active.len(),
        keys_with_ttl,
        memory_estimate_bytes,
    })
}

/// Persist store to JSON file
async fn snapshot(State(store): State<Store>) -> (StatusCode, Json<Value>) {
    let store = store.read().await;
    let dump: HashMap<&String, &Value> = store
        .iter()
        .filter(|(_, v)| !v.is_expired())
        .map(|(k, v)| (k, &v.value))
        .collect();
    match serde_json::to_string_pretty(&dump) {
        Ok(json) => {
            fs::write("snapshot.json", &json).ok();
            (StatusCode::OK, Json(json!({ "saved": dump.len(), "file": "snapshot.json" })))
        }
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": e.to_string() }))),
    }
}

// ── TTL reaper ─────────────────────────────────────────────────────────────

async fn reaper(store: Store) {
    let mut interval = tokio::time::interval(Duration::from_secs(5));
    loop {
        interval.tick().await;
        let mut s = store.write().await;
        let before = s.len();
        s.retain(|_, v| !v.is_expired());
        let removed = before - s.len();
        if removed > 0 {
            info!("TTL reaper removed {} expired keys", removed);
        }
    }
}

// ── Main ───────────────────────────────────────────────────────────────────

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt::init();

    let store: Store = Arc::new(RwLock::new(HashMap::new()));

    // Load snapshot if exists
    if let Ok(data) = fs::read_to_string("snapshot.json") {
        if let Ok(map) = serde_json::from_str::<HashMap<String, Value>>(&data) {
            let mut s = store.write().await;
            for (k, v) in map {
                s.insert(k, Entry { value: v, expires_at: None });
            }
            info!("Loaded {} keys from snapshot.json", s.len());
        }
    }

    // Spawn TTL reaper
    tokio::spawn(reaper(store.clone()));

    let app = Router::new()
        .route("/health",            get(health))
        .route("/stats",             get(get_stats))
        .route("/keys",              get(list_keys))
        .route("/keys/:key",         get(get_key).put(set_key).delete(delete_key))
        .route("/snapshot",          get(snapshot))
        .with_state(store)
        .layer(CorsLayer::permissive());

    let port = std::env::var("PORT").unwrap_or_else(|_| "8082".into());
    let addr = format!("0.0.0.0:{}", port);
    info!("🗄️  KV Store running on {}", addr);
    info!("   GET    /keys              → list keys (optional ?prefix=)");
    info!("   PUT    /keys/:key         → set key {{\"value\":..., \"ttl\":N}}");
    info!("   GET    /keys/:key         → get key");
    info!("   DELETE /keys/:key         → delete key");
    info!("   GET    /stats             → memory & key statistics");
    info!("   GET    /snapshot          → persist to snapshot.json");
    info!("   GET    /health            → health check");

    let listener = tokio::net::TcpListener::bind(&addr).await.unwrap();
    axum::serve(listener, app).await.unwrap();
}
