use std::collections::{HashMap, VecDeque};
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

use serde::Serialize;
use tokio::sync::broadcast;

/// A single HTTP request captured on an inbox.
#[derive(Clone, Debug, Serialize)]
pub struct CapturedRequest {
    pub id: String,
    pub method: String,
    pub path: String,
    pub query: String,
    pub headers: Vec<(String, String)>,
    pub body: String,
    /// Milliseconds since the Unix epoch.
    pub received_at_ms: u128,
}

impl CapturedRequest {
    pub fn new(
        method: String,
        path: String,
        query: String,
        headers: Vec<(String, String)>,
        body: String,
    ) -> Self {
        Self {
            id: uuid::Uuid::new_v4().to_string(),
            method,
            path,
            query,
            headers,
            body,
            received_at_ms: now_ms(),
        }
    }
}

fn now_ms() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis())
        .unwrap_or(0)
}

/// One inbox: a capped ring buffer of captured requests plus a broadcast
/// channel used to push new captures to connected WebSocket clients.
pub struct Inbox {
    pub requests: VecDeque<CapturedRequest>,
    pub tx: broadcast::Sender<CapturedRequest>,
    pub created_at_ms: u128,
}

impl Inbox {
    fn new() -> Self {
        let (tx, _rx) = broadcast::channel(64);
        Self {
            requests: VecDeque::new(),
            tx,
            created_at_ms: now_ms(),
        }
    }
}

/// Lightweight summary of an inbox for listing in the UI.
#[derive(Serialize)]
pub struct InboxSummary {
    pub token: String,
    pub count: usize,
    pub created_at_ms: u128,
}

/// Shared application state.
pub struct AppState {
    inboxes: Mutex<HashMap<String, Inbox>>,
    /// Maximum number of requests retained per inbox.
    capacity: usize,
}

impl AppState {
    pub fn new(capacity: usize) -> Self {
        Self {
            inboxes: Mutex::new(HashMap::new()),
            capacity,
        }
    }

    pub fn capacity(&self) -> usize {
        self.capacity
    }

    /// Creates a new inbox and returns its token.
    pub fn create_inbox(&self) -> String {
        let token = uuid::Uuid::new_v4().simple().to_string();
        let mut inboxes = self.inboxes.lock().unwrap();
        inboxes.insert(token.clone(), Inbox::new());
        token
    }

    pub fn inbox_exists(&self, token: &str) -> bool {
        self.inboxes.lock().unwrap().contains_key(token)
    }

    /// Returns a clone of the broadcast sender for an inbox, if it exists.
    pub fn subscriber(&self, token: &str) -> Option<broadcast::Receiver<CapturedRequest>> {
        self.inboxes
            .lock()
            .unwrap()
            .get(token)
            .map(|inbox| inbox.tx.subscribe())
    }

    /// Records a captured request on an inbox, evicting the oldest entry when
    /// the ring buffer is full, and broadcasts it to any live subscribers.
    ///
    /// Returns `false` if the inbox does not exist.
    pub fn record(&self, token: &str, req: CapturedRequest) -> bool {
        let mut inboxes = self.inboxes.lock().unwrap();
        let Some(inbox) = inboxes.get_mut(token) else {
            return false;
        };

        while inbox.requests.len() >= self.capacity {
            inbox.requests.pop_front();
        }
        inbox.requests.push_back(req.clone());

        // Ignore send errors: they only mean no clients are currently listening.
        let _ = inbox.tx.send(req);
        true
    }

    /// Returns all captured requests for an inbox, newest first.
    pub fn list_requests(&self, token: &str) -> Option<Vec<CapturedRequest>> {
        self.inboxes.lock().unwrap().get(token).map(|inbox| {
            inbox.requests.iter().rev().cloned().collect::<Vec<_>>()
        })
    }

    /// Returns a single captured request by id.
    pub fn get_request(&self, token: &str, id: &str) -> Option<CapturedRequest> {
        self.inboxes
            .lock()
            .unwrap()
            .get(token)
            .and_then(|inbox| inbox.requests.iter().find(|r| r.id == id).cloned())
    }

    /// Returns a summary of every inbox, newest first.
    pub fn list_inboxes(&self) -> Vec<InboxSummary> {
        let inboxes = self.inboxes.lock().unwrap();
        let mut out: Vec<InboxSummary> = inboxes
            .iter()
            .map(|(token, inbox)| InboxSummary {
                token: token.clone(),
                count: inbox.requests.len(),
                created_at_ms: inbox.created_at_ms,
            })
            .collect();
        out.sort_by(|a, b| b.created_at_ms.cmp(&a.created_at_ms));
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample(body: &str) -> CapturedRequest {
        CapturedRequest::new(
            "POST".into(),
            "/hook/x".into(),
            String::new(),
            vec![("content-type".into(), "application/json".into())],
            body.into(),
        )
    }

    #[test]
    fn create_inbox_returns_unique_tokens() {
        let state = AppState::new(10);
        let a = state.create_inbox();
        let b = state.create_inbox();
        assert_ne!(a, b);
        assert!(state.inbox_exists(&a));
        assert!(state.inbox_exists(&b));
        assert!(!state.inbox_exists("does-not-exist"));
    }

    #[test]
    fn record_rejects_unknown_inbox() {
        let state = AppState::new(10);
        assert!(!state.record("missing", sample("x")));
    }

    #[test]
    fn capture_and_list_newest_first() {
        let state = AppState::new(10);
        let token = state.create_inbox();
        state.record(&token, sample("first"));
        state.record(&token, sample("second"));

        let list = state.list_requests(&token).expect("inbox exists");
        assert_eq!(list.len(), 2);
        assert_eq!(list[0].body, "second");
        assert_eq!(list[1].body, "first");
    }

    #[test]
    fn ring_buffer_evicts_oldest_over_capacity() {
        let state = AppState::new(3);
        let token = state.create_inbox();
        for i in 0..5 {
            state.record(&token, sample(&format!("req-{i}")));
        }

        let list = state.list_requests(&token).expect("inbox exists");
        // Capacity is 3, so only the three most recent survive.
        assert_eq!(list.len(), 3);
        // Newest first: req-4, req-3, req-2. req-0 and req-1 were evicted.
        assert_eq!(list[0].body, "req-4");
        assert_eq!(list[1].body, "req-3");
        assert_eq!(list[2].body, "req-2");
    }

    #[test]
    fn get_request_by_id() {
        let state = AppState::new(10);
        let token = state.create_inbox();
        let req = sample("hello");
        let id = req.id.clone();
        state.record(&token, req);

        let fetched = state.get_request(&token, &id).expect("request exists");
        assert_eq!(fetched.body, "hello");
        assert!(state.get_request(&token, "nope").is_none());
    }
}
