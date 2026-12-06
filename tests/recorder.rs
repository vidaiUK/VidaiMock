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
 *
 * Request recording (issue #10): `MockServerBuilder::record_requests`,
 * `MockServer::requests`, and the opt-in loopback `GET /seen` endpoint.
 */

use futures::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio_tungstenite::{connect_async, tungstenite::Message};
use vidaimock::{MockServer, RequestKind};

async fn post_chat(server: &MockServer, model: &str) {
    let resp = reqwest::Client::new()
        .post(format!("{}/v1/chat/completions", server.base_url()))
        .header("authorization", "Bearer sk-secret-123")
        .json(&json!({"model": model, "messages": [{"role": "user", "content": "hi"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
}

async fn get_json(url: &str) -> (u16, Value) {
    let resp = reqwest::get(url).await.unwrap();
    let status = resp.status().as_u16();
    let body = resp.text().await.unwrap();
    (status, serde_json::from_str(&body).unwrap_or(Value::Null))
}

/// Send one `response.create` and wait for its terminal event.
async fn ws_turn(
    ws: &mut tokio_tungstenite::WebSocketStream<
        tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
    >,
    model: &str,
) {
    ws.send(Message::Text(
        json!({"type": "response.create", "model": model, "input": "hello"})
            .to_string()
            .into(),
    ))
    .await
    .unwrap();
    while let Some(Ok(msg)) = ws.next().await {
        if let Message::Text(t) = msg {
            if t.contains("response.completed") {
                return;
            }
        }
    }
    panic!("socket ended before the turn completed");
}

#[tokio::test]
async fn recording_is_off_by_default() {
    let server = MockServer::builder().start().await.unwrap();
    post_chat(&server, "gpt-4o").await;
    assert!(server.requests().is_empty());
    let resp = reqwest::get(format!("{}/seen", server.base_url()))
        .await
        .unwrap();
    assert_ne!(resp.status(), 200, "/seen is not served unless enabled");
}

#[tokio::test]
async fn records_http_requests_with_credentials_redacted() {
    let server = MockServer::builder()
        .record_requests(true)
        .start()
        .await
        .unwrap();
    reqwest::get(format!("{}/health", server.base_url()))
        .await
        .unwrap();
    post_chat(&server, "gpt-4o").await;
    post_chat(&server, "claude-x").await;

    let requests = server.requests();
    assert_eq!(requests.len(), 2, "/health is not recorded");
    let first = &requests[0];
    assert_eq!(first.kind, RequestKind::Http);
    assert_eq!(first.method, "POST");
    assert_eq!(first.path, "/v1/chat/completions");
    assert_eq!(first.json["model"], "gpt-4o");
    assert_eq!(first.header("Authorization"), Some("[redacted]"));
    assert!(first.socket.is_none());
    assert!(!first.truncated);
    assert!(requests[1].seq > first.seq);

    let taken = server.take_requests();
    assert_eq!(taken.len(), 2);
    assert!(server.requests().is_empty());

    post_chat(&server, "gpt-4o").await;
    server.clear_requests();
    assert!(server.requests().is_empty());
}

#[tokio::test]
async fn records_each_websocket_message_with_its_connection_id() {
    let server = MockServer::builder()
        .record_requests(true)
        .start()
        .await
        .unwrap();
    let url = format!("ws://{}/v1/responses", server.addr());
    let (mut a, _) = connect_async(&url).await.unwrap();
    let (mut b, _) = connect_async(&url).await.unwrap();
    ws_turn(&mut a, "gpt-a").await;
    ws_turn(&mut b, "gpt-b").await;
    ws_turn(&mut a, "gpt-a2").await;

    let requests = server.requests();
    assert_eq!(
        requests.len(),
        3,
        "handshakes are not recorded, messages are"
    );
    assert!(requests.iter().all(|r| r.kind == RequestKind::WebSocket));
    assert!(requests
        .iter()
        .all(|r| r.path == "/v1/responses" && r.method == "GET"));
    let models: Vec<&str> = requests
        .iter()
        .map(|r| r.json["model"].as_str().unwrap())
        .collect();
    assert_eq!(models, ["gpt-a", "gpt-b", "gpt-a2"]);
    assert_eq!(requests[0].socket, requests[2].socket);
    assert_ne!(requests[0].socket, requests[1].socket);
}

#[tokio::test]
async fn request_streaming_still_works_and_body_limits_hold_while_recording() {
    let server = MockServer::builder()
        .record_requests(true)
        .max_body_mb(1)
        .start()
        .await
        .unwrap();
    let big = "x".repeat(2 * 1024 * 1024);
    let resp = reqwest::Client::new()
        .post(format!("{}/v1/chat/completions", server.base_url()))
        .header("content-type", "application/json")
        .body(format!(r#"{{"model":"gpt-4o","pad":"{big}"}}"#))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 413);
    assert!(
        server.requests().is_empty(),
        "a rejected body is not recorded"
    );
}

#[tokio::test]
async fn seen_endpoint_serves_clears_and_filters_the_record() {
    let server = MockServer::builder()
        .seen_endpoint(true)
        .start()
        .await
        .unwrap();
    let base = server.base_url();
    post_chat(&server, "gpt-4o").await;
    let (mut ws, _) = connect_async(format!("ws://{}/v1/responses", server.addr()))
        .await
        .unwrap();
    ws_turn(&mut ws, "fragmented").await;

    let (status, seen) = get_json(&format!("{base}/seen")).await;
    assert_eq!(status, 200);
    let seen = seen.as_array().unwrap();
    assert_eq!(seen.len(), 2, "/seen itself is not recorded: {seen:?}");
    assert_eq!(seen[0]["kind"], "http");
    assert_eq!(seen[0]["message"]["model"], "gpt-4o");
    assert_eq!(seen[0]["headers"]["authorization"], "[redacted]");
    assert!(seen[0]["socket"].is_null());
    // Same shape as the fake provider's /seen: `socket` and `message`.
    assert_eq!(seen[1]["kind"], "websocket");
    assert_eq!(seen[1]["message"]["type"], "response.create");
    assert_eq!(seen[1]["message"]["input"], "hello");
    assert!(seen[1]["socket"].as_str().is_some_and(|s| !s.is_empty()));

    let (_, ws_only) = get_json(&format!("{base}/seen?kind=websocket")).await;
    assert_eq!(ws_only.as_array().unwrap().len(), 1);

    let (_, cleared) = get_json(&format!("{base}/seen?clear=1")).await;
    assert_eq!(cleared.as_array().unwrap().len(), 2, "returns, then clears");
    let (_, after) = get_json(&format!("{base}/seen")).await;
    assert_eq!(after, json!([]));
    assert!(server.requests().is_empty(), "one record behind both views");
}

#[tokio::test]
async fn record_requests_alone_does_not_serve_seen() {
    let server = MockServer::builder()
        .record_requests(true)
        .start()
        .await
        .unwrap();
    let resp = reqwest::get(format!("{}/seen", server.base_url()))
        .await
        .unwrap();
    assert_ne!(resp.status(), 200);
}
