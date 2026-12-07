use std::net::SocketAddr;

use axum::routing::get;
use axum::Router;

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "webhook_inspector=info,tower_http=info".into()),
        )
        .init();

    let app = Router::new().route("/healthz", get(healthz));

    let port: u16 = std::env::var("PORT")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(8080);
    let addr = SocketAddr::from(([0, 0, 0, 0], port));

    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .expect("failed to bind address");
    tracing::info!("Webhook Inspector listening on http://{addr}");

    axum::serve(listener, app).await.expect("server error");
}

/// Simple liveness probe.
async fn healthz() -> &'static str {
    "ok"
}
