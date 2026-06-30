use aml_engine::CoreEngine; // Links to your lib.rs
use axum::{routing::post, extract::State, Json, Router};
use std::sync::Arc;
use tokio::sync::Mutex;
use tower_http::cors::CorsLayer;
use serde::Deserialize;

struct DaemonState {
    engine: CoreEngine,
}

#[derive(Deserialize)]
struct SqlPayload {
    stmt: String,
}

#[derive(Deserialize)]
struct SyncPayload {
    bytes: Vec<u8>,
}

async fn handle_sql_endpoint(
    State(state): State<Arc<Mutex<DaemonState>>>,
    Json(payload): Json<SqlPayload>,
) -> Json<serde_json::Value> {
    let guard = state.lock().await;
    match guard.engine.execute_sql(&payload.stmt) {
        Ok(_) => Json(serde_json::json!({
            "status": "success",
            "hash": guard.engine.generate_deterministic_hash()
        })),
        Err(err) => Json(serde_json::json!({ "status": "error", "message": err })),
    }
}

async fn handle_sync_endpoint(
    State(state): State<Arc<Mutex<DaemonState>>>,
    Json(payload): Json<SyncPayload>,
) -> Json<serde_json::Value> {
    let guard = state.lock().await;
    if !payload.bytes.is_empty() {
        guard.engine.doc.import(&payload.bytes).unwrap();
    }
    Json(serde_json::json!({
        "status": "synchronized",
        "hash": guard.engine.generate_deterministic_hash()
    }))
}

#[tokio::main]
async fn main() {
    println!("Starting AML Co-Investigator CRDT Engine...");
    
    let state = Arc::new(Mutex::new(DaemonState {
        engine: CoreEngine::new(),
    }));

    state.lock().await.engine.execute_sql("CREATE TABLE cases;").unwrap();

    let app = Router::new()
        .route("/sql", post(handle_sql_endpoint))
        .route("/sync", post(handle_sync_endpoint))
        .layer(CorsLayer::permissive())
        .with_state(state);

    let address = "127.0.0.1:8080";
    let listener = tokio::net::TcpListener::bind(address).await.unwrap();
    println!("Daemon actively listening on http://{}", address);
    
    axum::serve(listener, app).await.unwrap();
}