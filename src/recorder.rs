/*
 * Copyright (c) 2026 Vidai UK.
 * Author: n@gu
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

//! Opt-in recorder of what the server received (issue #10).
//!
//! Backs [`crate::MockServer::requests`] and the loopback-only `GET /seen`
//! endpoint. Off by default: when disabled, nothing is buffered and the
//! request path is untouched.
//!
//! Plain HTTP requests are recorded once each. A WebSocket connection is not
//! recorded at the handshake; every message the client sends on it is
//! recorded instead, tagged with the connection id.
//!
//! The buffer is a ring: once `capacity` entries are held, the oldest is
//! dropped. Bodies longer than `max_body_bytes` are cut and marked
//! `truncated`. Credentials in headers and query strings are redacted.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use serde_json::{Map, Value};

/// Entries kept before the oldest is dropped.
pub const DEFAULT_CAPACITY: usize = 1000;
/// Bytes of each body kept; the rest is dropped and the entry marked truncated.
pub const DEFAULT_MAX_BODY_BYTES: usize = 1024 * 1024;

const REDACTED: &str = "[redacted]";

/// Header names whose values are never stored.
const SENSITIVE_HEADERS: &[&str] = &[
    "authorization",
    "proxy-authorization",
    "x-api-key",
    "api-key",
    "x-goog-api-key",
    "cookie",
    "set-cookie",
    "x-amz-security-token",
];

/// Query parameters whose values are never stored (Gemini puts its key in `?key=`).
const SENSITIVE_QUERY_PARAMS: &[&str] = &["key", "api_key", "api-key", "access_token", "token"];

/// How a recorded entry reached the server.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum RequestKind {
    /// A plain HTTP request.
    Http,
    /// One message sent by the client on a WebSocket connection.
    WebSocket,
}

impl RequestKind {
    fn as_str(self) -> &'static str {
        match self {
            RequestKind::Http => "http",
            RequestKind::WebSocket => "websocket",
        }
    }
}

/// One request (or WebSocket message) the server received.
///
/// `#[non_exhaustive]`: fields may be added in a future release, so build
/// assertions on the fields you need rather than destructuring.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct RecordedRequest {
    /// Arrival order, starting at 1 and never reused, even after a clear.
    pub seq: u64,
    pub kind: RequestKind,
    /// WebSocket connection id; the same for every message on one connection.
    /// `None` for HTTP requests.
    pub socket: Option<String>,
    /// HTTP method; for WebSocket messages, the handshake's (`GET`).
    pub method: String,
    /// Request path; for WebSocket messages, the handshake's path.
    pub path: String,
    /// Query string without the `?`, with credential values redacted.
    pub query: Option<String>,
    /// Lower-cased header names and values, credentials redacted. For
    /// WebSocket messages, the handshake's headers.
    pub headers: Vec<(String, String)>,
    /// Raw body (or message), at most the recorder's per-body limit.
    pub body: Vec<u8>,
    /// The body parsed as JSON; `Value::Null` when it is empty, not JSON, or truncated.
    pub json: Value,
    /// `true` when `body` was cut to the per-body limit.
    pub truncated: bool,
}

impl RecordedRequest {
    /// The header's value, if present (names are matched case-insensitively).
    pub fn header(&self, name: &str) -> Option<&str> {
        let name = name.to_ascii_lowercase();
        self.headers
            .iter()
            .find(|(k, _)| *k == name)
            .map(|(_, v)| v.as_str())
    }

    /// JSON form served by `GET /seen`. `message` holds the parsed JSON body
    /// (or WebSocket message); `body` is only present when that is not JSON.
    pub(crate) fn to_json(&self) -> Value {
        let mut obj = Map::new();
        obj.insert("seq".into(), Value::from(self.seq));
        obj.insert("kind".into(), Value::from(self.kind.as_str()));
        obj.insert(
            "socket".into(),
            self.socket
                .clone()
                .map(Value::String)
                .unwrap_or(Value::Null),
        );
        obj.insert("method".into(), Value::from(self.method.clone()));
        obj.insert("path".into(), Value::from(self.path.clone()));
        obj.insert(
            "query".into(),
            self.query.clone().map(Value::String).unwrap_or(Value::Null),
        );
        let mut headers = Map::new();
        for (k, v) in &self.headers {
            match headers.get_mut(k) {
                Some(Value::String(existing)) => {
                    existing.push_str(", ");
                    existing.push_str(v);
                }
                _ => {
                    headers.insert(k.clone(), Value::from(v.clone()));
                }
            }
        }
        obj.insert("headers".into(), Value::Object(headers));
        obj.insert("message".into(), self.json.clone());
        if self.json.is_null() && !self.body.is_empty() {
            obj.insert(
                "body".into(),
                Value::from(String::from_utf8_lossy(&self.body).into_owned()),
            );
        }
        obj.insert("truncated".into(), Value::from(self.truncated));
        Value::Object(obj)
    }
}

/// Handshake details shared by every message recorded on one WebSocket connection.
#[derive(Debug, Clone)]
pub(crate) struct WsOrigin {
    pub socket: String,
    pub method: String,
    pub path: String,
    pub query: Option<String>,
    pub headers: Arc<Vec<(String, String)>>,
}

struct Inner {
    entries: Mutex<Buffer>,
    capacity: usize,
    max_body_bytes: usize,
}

struct Buffer {
    entries: VecDeque<RecordedRequest>,
    next_seq: u64,
}

/// Cheap to clone; a disabled recorder holds nothing and records nothing.
#[derive(Clone, Default)]
pub(crate) struct Recorder {
    inner: Option<Arc<Inner>>,
}

impl std::fmt::Debug for Recorder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Recorder")
            .field("enabled", &self.is_enabled())
            .finish()
    }
}

impl Recorder {
    pub(crate) fn disabled() -> Self {
        Self { inner: None }
    }

    pub(crate) fn new(capacity: usize, max_body_bytes: usize) -> Self {
        Self {
            inner: Some(Arc::new(Inner {
                entries: Mutex::new(Buffer {
                    entries: VecDeque::new(),
                    next_seq: 1,
                }),
                capacity: capacity.max(1),
                max_body_bytes,
            })),
        }
    }

    pub(crate) fn enabled_default() -> Self {
        Self::new(DEFAULT_CAPACITY, DEFAULT_MAX_BODY_BYTES)
    }

    pub(crate) fn is_enabled(&self) -> bool {
        self.inner.is_some()
    }

    pub(crate) fn record_http(
        &self,
        method: &str,
        path: &str,
        query: Option<&str>,
        headers: &axum::http::HeaderMap,
        body: &[u8],
    ) {
        let Some(inner) = &self.inner else {
            return;
        };
        let (body, json, truncated) = capture_body(body, inner.max_body_bytes);
        inner.push(RecordedRequest {
            seq: 0,
            kind: RequestKind::Http,
            socket: None,
            method: method.to_string(),
            path: path.to_string(),
            query: query.map(redact_query),
            headers: redact_headers(headers),
            body,
            json,
            truncated,
        });
    }

    /// Handshake details to tag this connection's messages with, or `None`
    /// when recording is off (so nothing is copied).
    pub(crate) fn ws_origin(
        &self,
        method: &str,
        path: &str,
        query: Option<&str>,
        headers: &axum::http::HeaderMap,
    ) -> Option<WsOrigin> {
        self.inner.as_ref()?;
        Some(WsOrigin {
            socket: uuid::Uuid::new_v4().simple().to_string()[..12].to_string(),
            method: method.to_string(),
            path: path.to_string(),
            query: query.map(redact_query),
            headers: Arc::new(redact_headers(headers)),
        })
    }

    pub(crate) fn record_ws(&self, origin: &WsOrigin, message: &[u8]) {
        let Some(inner) = &self.inner else {
            return;
        };
        let (body, json, truncated) = capture_body(message, inner.max_body_bytes);
        inner.push(RecordedRequest {
            seq: 0,
            kind: RequestKind::WebSocket,
            socket: Some(origin.socket.clone()),
            method: origin.method.clone(),
            path: origin.path.clone(),
            query: origin.query.clone(),
            headers: origin.headers.as_ref().clone(),
            body,
            json,
            truncated,
        });
    }

    pub(crate) fn snapshot(&self) -> Vec<RecordedRequest> {
        match &self.inner {
            Some(inner) => inner.lock().entries.iter().cloned().collect(),
            None => Vec::new(),
        }
    }

    /// Return everything recorded and empty the buffer, atomically, so no
    /// entry arriving in between is lost.
    pub(crate) fn take(&self) -> Vec<RecordedRequest> {
        match &self.inner {
            Some(inner) => inner.lock().entries.drain(..).collect(),
            None => Vec::new(),
        }
    }

    pub(crate) fn clear(&self) {
        if let Some(inner) = &self.inner {
            inner.lock().entries.clear();
        }
    }
}

impl Inner {
    fn lock(&self) -> std::sync::MutexGuard<'_, Buffer> {
        self.entries.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn push(&self, mut entry: RecordedRequest) {
        let mut buf = self.lock();
        entry.seq = buf.next_seq;
        buf.next_seq += 1;
        while buf.entries.len() >= self.capacity {
            buf.entries.pop_front();
        }
        buf.entries.push_back(entry);
    }
}

fn capture_body(body: &[u8], max: usize) -> (Vec<u8>, Value, bool) {
    if body.len() > max {
        return (body[..max].to_vec(), Value::Null, true);
    }
    let json = if body.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(body).unwrap_or(Value::Null)
    };
    (body.to_vec(), json, false)
}

fn redact_headers(headers: &axum::http::HeaderMap) -> Vec<(String, String)> {
    headers
        .iter()
        .map(|(name, value)| {
            let name = name.as_str().to_ascii_lowercase();
            let value = if SENSITIVE_HEADERS.contains(&name.as_str()) {
                REDACTED.to_string()
            } else {
                String::from_utf8_lossy(value.as_bytes()).into_owned()
            };
            (name, value)
        })
        .collect()
}

fn redact_query(query: &str) -> String {
    query
        .split('&')
        .map(|pair| match pair.split_once('=') {
            Some((k, _)) if SENSITIVE_QUERY_PARAMS.contains(&k.to_ascii_lowercase().as_str()) => {
                format!("{k}={REDACTED}")
            }
            _ => pair.to_string(),
        })
        .collect::<Vec<_>>()
        .join("&")
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::{HeaderMap, HeaderValue};

    fn headers() -> HeaderMap {
        let mut h = HeaderMap::new();
        h.insert("authorization", HeaderValue::from_static("Bearer sk-live"));
        h.insert("x-api-key", HeaderValue::from_static("sk-ant"));
        h.insert("content-type", HeaderValue::from_static("application/json"));
        h
    }

    #[test]
    fn disabled_recorder_records_nothing() {
        let r = Recorder::disabled();
        r.record_http("POST", "/v1/x", None, &HeaderMap::new(), b"{}");
        assert!(r.snapshot().is_empty());
        assert!(r.ws_origin("GET", "/", None, &HeaderMap::new()).is_none());
    }

    #[test]
    fn redacts_credentials_in_headers_and_query() {
        let r = Recorder::enabled_default();
        r.record_http(
            "POST",
            "/v1beta/models/x",
            Some("key=AIza123&alt=sse"),
            &headers(),
            br#"{"model":"gpt-4o"}"#,
        );
        let e = &r.snapshot()[0];
        assert_eq!(e.header("Authorization"), Some(REDACTED));
        assert_eq!(e.header("x-api-key"), Some(REDACTED));
        assert_eq!(e.header("content-type"), Some("application/json"));
        assert_eq!(e.query.as_deref(), Some("key=[redacted]&alt=sse"));
        assert_eq!(e.json["model"], "gpt-4o");
        assert!(!e.truncated);
        let dumped = e.to_json().to_string();
        assert!(!dumped.contains("sk-live") && !dumped.contains("AIza123"));
    }

    #[test]
    fn ring_buffer_drops_oldest_and_keeps_seq_increasing() {
        let r = Recorder::new(3, 1024);
        for i in 0..5 {
            r.record_http("POST", &format!("/{i}"), None, &HeaderMap::new(), b"");
        }
        let all = r.snapshot();
        assert_eq!(
            all.iter().map(|e| e.path.as_str()).collect::<Vec<_>>(),
            ["/2", "/3", "/4"]
        );
        assert_eq!(all.iter().map(|e| e.seq).collect::<Vec<_>>(), [3, 4, 5]);
        assert_eq!(r.take().len(), 3);
        assert!(r.snapshot().is_empty());
        r.record_http("POST", "/5", None, &HeaderMap::new(), b"");
        assert_eq!(r.snapshot()[0].seq, 6, "seq is not reused after a clear");
    }

    #[test]
    fn oversized_body_is_truncated_and_not_parsed() {
        let r = Recorder::new(10, 8);
        r.record_http("POST", "/", None, &HeaderMap::new(), br#"{"model":"long"}"#);
        let e = &r.snapshot()[0];
        assert!(e.truncated);
        assert_eq!(e.body.len(), 8);
        assert!(e.json.is_null());
    }

    #[test]
    fn websocket_messages_carry_socket_and_handshake() {
        let r = Recorder::enabled_default();
        let origin = r
            .ws_origin("GET", "/v1/responses", None, &headers())
            .unwrap();
        r.record_ws(&origin, br#"{"type":"response.create","model":"a"}"#);
        r.record_ws(&origin, b"not json");
        let all = r.snapshot();
        assert_eq!(all.len(), 2);
        assert_eq!(all[0].kind, RequestKind::WebSocket);
        assert_eq!(all[0].socket, all[1].socket);
        assert_eq!(all[0].socket.as_deref().map(str::len), Some(12));
        assert_eq!(all[0].header("authorization"), Some(REDACTED));
        let j = all[0].to_json();
        assert_eq!(j["message"]["type"], "response.create");
        assert_eq!(j["kind"], "websocket");
        let j = all[1].to_json();
        assert!(j["message"].is_null());
        assert_eq!(j["body"], "not json");
    }
}
