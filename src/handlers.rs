use std::sync::Arc;

use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{Path, Request, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde_json::json;
use tokio::sync::broadcast;

use crate::state::{AppState, CapturedRequest};

/// Maximum captured body size (1 MiB). Larger bodies are truncated at this bound.
const MAX_BODY_BYTES: usize = 1024 * 1024;

type SharedState = State<Arc<AppState>>;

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
