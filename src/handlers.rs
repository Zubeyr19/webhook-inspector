use std::sync::Arc;

use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{Path, Request, State};
use axum::http::StatusCode;
use axum::response::{Html, IntoResponse, Response};
use axum::Json;
use serde::{Deserialize, Serialize};
use serde_json::json;
use tokio::sync::broadcast;

use crate::state::{AppState, CapturedRequest};

/// Maximum captured body size (1 MiB). Larger bodies are truncated at this bound.
const MAX_BODY_BYTES: usize = 1024 * 1024;

type SharedState = State<Arc<AppState>>;

/// Serves the embedded single-page UI.
pub async fn index() -> Html<&'static str> {
    Html(include_str!("../static/index.html"))
}

/// Simple liveness probe.
pub async fn healthz() -> &'static str {
    "ok"
}

/// Creates a new inbox and returns its token plus the hook URL path.
pub async fn create_inbox(State(state): SharedState) -> impl IntoResponse {
    let token = state.create_inbox();
    (
        StatusCode::CREATED,
        Json(json!({
            "token": token,
            "hook_path": format!("/hook/{token}"),
            "capacity": state.capacity(),
        })),
    )
}

/// Lists every known inbox.
pub async fn list_inboxes(State(state): SharedState) -> impl IntoResponse {
    Json(state.list_inboxes())
}

/// Lists captured requests for an inbox, newest first.
pub async fn list_requests(State(state): SharedState, Path(token): Path<String>) -> Response {
    match state.list_requests(&token) {
        Some(reqs) => Json(reqs).into_response(),
        None => not_found("inbox not found"),
    }
}

/// Returns a single captured request.
pub async fn get_request(
    State(state): SharedState,
    Path((token, id)): Path<(String, String)>,
) -> Response {
    match state.get_request(&token, &id) {
        Some(req) => Json(req).into_response(),
        None => not_found("request not found"),
    }
}

/// Captures any HTTP request sent to `/hook/{token}`.
pub async fn capture(
    State(state): SharedState,
    Path(token): Path<String>,
    req: Request,
) -> Response {
    let (parts, body) = req.into_parts();

    let method = parts.method.to_string();
    let path = parts.uri.path().to_string();
    let query = parts.uri.query().unwrap_or("").to_string();
    let headers: Vec<(String, String)> = parts
        .headers
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_str().unwrap_or("").to_string()))
        .collect();

    let bytes = axum::body::to_bytes(body, MAX_BODY_BYTES)
        .await
        .unwrap_or_default();
    let body_str = String::from_utf8_lossy(&bytes).to_string();

    let captured = CapturedRequest::new(method, path, query, headers, body_str);
    let id = captured.id.clone();

    if state.record(&token, captured) {
        (StatusCode::OK, Json(json!({ "ok": true, "id": id }))).into_response()
    } else {
        not_found("inbox not found")
    }
}

#[derive(Deserialize)]
pub struct ReplayBody {
    pub target_url: String,
}

#[derive(Debug, Serialize)]
pub struct ReplayResult {
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub body: String,
}

/// Replays a captured request against a user-supplied target URL.
pub async fn replay(
    State(state): SharedState,
    Path((token, id)): Path<(String, String)>,
    Json(payload): Json<ReplayBody>,
) -> Response {
    let Some(req) = state.get_request(&token, &id) else {
        return not_found("request not found");
    };

    let client = match reqwest::Client::builder().build() {
        Ok(c) => c,
        Err(e) => return error(StatusCode::INTERNAL_SERVER_ERROR, &e.to_string()),
    };

    match do_replay(&client, &payload.target_url, &req).await {
        Ok(result) => Json(result).into_response(),
        Err(e) => error(StatusCode::BAD_GATEWAY, &e),
    }
}

/// Core replay logic: re-sends a captured request to `target_url` and returns
/// the target's response. Kept standalone so it can be tested directly.
pub async fn do_replay(
    client: &reqwest::Client,
    target_url: &str,
    req: &CapturedRequest,
) -> Result<ReplayResult, String> {
    let method = reqwest::Method::from_bytes(req.method.as_bytes())
        .map_err(|e| format!("invalid method: {e}"))?;

    let mut builder = client.request(method, target_url);
    for (k, v) in &req.headers {
        // Skip headers that must be recomputed for the new connection.
        match k.to_lowercase().as_str() {
            "host" | "content-length" | "connection" | "accept-encoding" => continue,
            _ => builder = builder.header(k, v),
        }
    }
    if !req.body.is_empty() {
        builder = builder.body(req.body.clone());
    }

    let resp = builder
        .send()
        .await
        .map_err(|e| format!("request failed: {e}"))?;

    let status = resp.status().as_u16();
    let headers = resp
        .headers()
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_str().unwrap_or("").to_string()))
        .collect();
    let body = resp
        .text()
        .await
        .map_err(|e| format!("failed to read response body: {e}"))?;

    Ok(ReplayResult {
        status,
        headers,
        body,
    })
}

/// Upgrades the connection to a WebSocket that streams new captures live.
pub async fn ws_upgrade(
    State(state): SharedState,
    Path(token): Path<String>,
    ws: WebSocketUpgrade,
) -> Response {
    match state.subscriber(&token) {
        Some(rx) => ws.on_upgrade(move |socket| handle_socket(socket, rx)),
        None => not_found("inbox not found"),
    }
}

async fn handle_socket(mut socket: WebSocket, mut rx: broadcast::Receiver<CapturedRequest>) {
    loop {
        tokio::select! {
            incoming = socket.recv() => {
                // Any error or a close frame from the client ends the stream.
                match incoming {
                    Some(Ok(Message::Close(_))) | None => break,
                    Some(Err(_)) => break,
                    _ => {}
                }
            }
            event = rx.recv() => {
                match event {
                    Ok(req) => {
                        if let Ok(text) = serde_json::to_string(&req) {
                            if socket.send(Message::Text(text)).await.is_err() {
                                break;
                            }
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }
        }
    }
}

fn not_found(message: &str) -> Response {
    error(StatusCode::NOT_FOUND, message)
}

fn error(status: StatusCode, message: &str) -> Response {
    (status, Json(json!({ "error": message }))).into_response()
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::routing::any;
    use axum::Router;
    use std::net::SocketAddr;

    /// Spins up a tiny local HTTP server that echoes request details back as
    /// JSON, returning its base URL. Used as the replay target.
    async fn spawn_echo_server() -> (SocketAddr, tokio::task::JoinHandle<()>) {
        async fn echo(req: Request) -> Response {
            let (parts, body) = req.into_parts();
            let method = parts.method.to_string();
            let custom = parts
                .headers
                .get("x-custom")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("")
                .to_string();
            let bytes = axum::body::to_bytes(body, 1024 * 1024).await.unwrap();
            let body_str = String::from_utf8_lossy(&bytes).to_string();
            (
                StatusCode::CREATED,
                Json(json!({ "method": method, "custom": custom, "body": body_str })),
            )
                .into_response()
        }

        let app = Router::new().route("/target", any(echo));
        let listener = tokio::net::TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], 0)))
            .await
            .unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        (addr, handle)
    }

    #[tokio::test]
    async fn replay_forwards_method_headers_and_body() {
        let (addr, _handle) = spawn_echo_server().await;
        let target = format!("http://{addr}/target");

        let captured = CapturedRequest::new(
            "PUT".into(),
            "/hook/x".into(),
            String::new(),
            vec![
                ("x-custom".into(), "hello-world".into()),
                ("host".into(), "should-be-dropped".into()),
            ],
            "payload-body".into(),
        );

        let client = reqwest::Client::new();
        let result = do_replay(&client, &target, &captured).await.unwrap();

        assert_eq!(result.status, 201);
        let parsed: serde_json::Value = serde_json::from_str(&result.body).unwrap();
        assert_eq!(parsed["method"], "PUT");
        assert_eq!(parsed["custom"], "hello-world");
        assert_eq!(parsed["body"], "payload-body");
    }

    #[tokio::test]
    async fn replay_reports_unreachable_target() {
        let captured = CapturedRequest::new(
            "GET".into(),
            "/hook/x".into(),
            String::new(),
            vec![],
            String::new(),
        );
        let client = reqwest::Client::new();
        // Port 1 is not listening; the call must fail gracefully.
        let err = do_replay(&client, "http://127.0.0.1:1/target", &captured)
            .await
            .unwrap_err();
        assert!(err.contains("request failed"));
    }
}
