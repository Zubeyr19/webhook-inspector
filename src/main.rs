mod state;
mod handlers;

use std::net::SocketAddr;
use std::sync::Arc;

use axum::routing::{any, get, post};
use axum::Router;
use tower_http::cors::CorsLayer;

use crate::state::AppState;

/// Default number of requests kept per inbox before the oldest is evicted.
const DEFAULT_CAPACITY: usize = 100;

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "webhook_inspector=info,tower_http=info".into()),
        )
        .init();

    let capacity = std::env::var("INBOX_CAPACITY")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .filter(|n| *n > 0)
        .unwrap_or(DEFAULT_CAPACITY);

    let state = Arc::new(AppState::new(capacity));

    let app = build_router(state);

    let port: u16 = std::env::var("PORT")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(8080);
    let addr = SocketAddr::from(([0, 0, 0, 0], port));

    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .expect("failed to bind address");
    tracing::info!("Webhook Inspector listening on http://{addr}");

    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await
        .expect("server error");
}

/// Builds the application router. Kept separate so it can be exercised in tests.
pub fn build_router(state: Arc<AppState>) -> Router {
    Router::new()
        .route("/", get(handlers::index))
        .route("/healthz", get(handlers::healthz))
        .route(
            "/api/inboxes",
            post(handlers::create_inbox).get(handlers::list_inboxes),
        )
        .route("/api/inboxes/:token/requests", get(handlers::list_requests))
        .route(
            "/api/inboxes/:token/requests/:id",
            get(handlers::get_request),
        )
        .route(
            "/api/inboxes/:token/requests/:id/replay",
            post(handlers::replay),
        )
        .route("/api/inboxes/:token/ws", get(handlers::ws_upgrade))
        .route("/hook/:token", any(handlers::capture))
        .layer(CorsLayer::permissive())
        .with_state(state)
}

async fn shutdown_signal() {
    let _ = tokio::signal::ctrl_c().await;
    tracing::info!("shutdown signal received");
}
