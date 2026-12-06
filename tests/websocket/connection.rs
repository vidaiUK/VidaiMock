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
 * `websocket.connection` failure modes (refuse, bad accept, close after N
 * turns) and the `:vidai-ping` / `:vidai-close` / `:vidai-cut` /
 * `:vidai-hang` scenario directives, over WebSocket and plain HTTP.
 */

use futures::StreamExt;
use serde_json::{json, Value};
use tokio_tungstenite::{
    connect_async,
    tungstenite::{protocol::frame::coding::CloseCode, Error as WsError, Message},
};
use vidaimock::MockServer;

use crate::common::{send_json, start_server, ServerOpts, WsClient, TEST_TIMEOUT};

const FIXTURE: &str = "ws_connection_modes";

async fn server() -> MockServer {
    start_server(ServerOpts {
        fixture: Some(FIXTURE),
        ..Default::default()
    })
    .await
}

async fn connect(server: &MockServer, path_and_query: &str) -> Result<WsClient, WsError> {
    connect_async(format!("ws://{}{}", server.addr(), path_and_query))
        .await
        .map(|(ws, _)| ws)
}

fn create(model: &str) -> Value {
    json!({"type": "response.create", "model": model, "input": "hi"})
}

/// Every frame up to the end of the connection or `TEST_TIMEOUT`, as short labels:
/// event types for text frames, `ping`, `close:<code>:<reason>`, `error`, `end`.
async fn frames_until_end(ws: &mut WsClient) -> Vec<String> {
    let mut out = Vec::new();
    let _ = tokio::time::timeout(TEST_TIMEOUT, async {
        loop {
            match ws.next().await {
                Some(Ok(Message::Text(t))) => {
                    let v: Value = serde_json::from_str(t.as_str()).unwrap();
                    out.push(v["type"].as_str().unwrap_or_default().to_string());
                }
                Some(Ok(Message::Ping(_))) => out.push("ping".into()),
                Some(Ok(Message::Close(frame))) => {
                    out.push(match frame {
                        Some(f) => format!("close:{}:{}", u16::from(f.code), f.reason),
                        None => "close".into(),
                    });
                }
                Some(Ok(_)) => {}
                Some(Err(_)) => {
                    out.push("error".into());
                    return;
                }
                None => {
                    out.push("end".into());
                    return;
                }
            }
        }
    })
    .await;
    out
}

/// Frames of one turn: stops after a terminal event; `None` if the socket ends first.
async fn turn_types(ws: &mut WsClient) -> Vec<String> {
    let mut out = Vec::new();
    tokio::time::timeout(TEST_TIMEOUT, async {
        while let Some(Ok(msg)) = ws.next().await {
            if let Message::Text(t) = msg {
                let v: Value = serde_json::from_str(t.as_str()).unwrap();
                let ty = v["type"].as_str().unwrap_or_default().to_string();
                let done = ty == "response.completed" || ty == "error";
                out.push(ty);
                if done {
                    break;
                }
            }
        }
    })
    .await
    .expect("turn timed out");
    out
}

#[tokio::test]
async fn refuse_status_rejects_the_upgrade_with_that_status() {
    let server = server().await;
    match connect(&server, "/refuse/v1/responses").await {
        Err(WsError::Http(resp)) => assert_eq!(resp.status().as_u16(), 429),
        other => panic!("expected an HTTP refusal, got {other:?}"),
    }
    // Templated per socket: the status comes from the query here.
    match connect(&server, "/refuse/v1/responses?status=503").await {
        Err(WsError::Http(resp)) => assert_eq!(resp.status().as_u16(), 503),
        other => panic!("expected an HTTP refusal, got {other:?}"),
    }
    // Other providers are unaffected.
    assert!(connect(&server, "/close/v1/responses").await.is_ok());
}

#[tokio::test]
async fn bad_accept_value_fails_the_client_handshake() {
    let server = server().await;
    let err = connect(&server, "/badaccept/v1/responses")
        .await
        .expect_err("a wrong Sec-WebSocket-Accept must fail the handshake");
    assert!(
        matches!(err, WsError::Protocol(_)),
        "expected a protocol error, got {err:?}"
    );
}

#[tokio::test]
async fn close_after_turns_closes_once_turn_n_finishes() {
    let server = server().await;
    let mut ws = connect(&server, "/close/v1/responses?after=2")
        .await
        .unwrap();

    send_json(&mut ws, &create("gpt-4o")).await;
    assert_eq!(
        turn_types(&mut ws).await.last().unwrap(),
        "response.completed"
    );

    send_json(&mut ws, &create("gpt-4o")).await;
    let frames = frames_until_end(&mut ws).await;
    let completed = frames
        .iter()
        .position(|f| f == "response.completed")
        .expect("turn 2 completes before the close");
    assert_eq!(frames[completed + 1], "close:4000:turn limit", "{frames:?}");
}

#[tokio::test]
async fn close_after_turns_next_turn_closes_mid_turn_after_first_delta() {
    let server = server().await;
    let mut ws = connect(&server, "/close/v1/responses?after=1&timing=next_turn")
        .await
        .unwrap();

    send_json(&mut ws, &create("gpt-4o")).await;
    assert_eq!(
        turn_types(&mut ws).await.last().unwrap(),
        "response.completed",
        "turn N itself completes"
    );

    send_json(&mut ws, &create("gpt-4o")).await;
    let frames = frames_until_end(&mut ws).await;
    let first_delta = frames
        .iter()
        .position(|f| f == "response.output_text.delta")
        .expect("turn N+1 starts streaming");
    assert_eq!(
        frames[first_delta + 1],
        "close:4000:turn limit",
        "{frames:?}"
    );
    assert!(!frames.contains(&"response.completed".to_string()));
}

#[tokio::test]
async fn scenario_ping_directive_sends_a_ping_between_events() {
    let server = server().await;
    let mut ws = connect(&server, "/dir/v1/responses").await.unwrap();
    send_json(&mut ws, &create("ping")).await;
    let mut frames = Vec::new();
    tokio::time::timeout(TEST_TIMEOUT, async {
        while let Some(Ok(msg)) = ws.next().await {
            match msg {
                Message::Ping(_) => frames.push("ping".to_string()),
                Message::Text(t) => {
                    let v: Value = serde_json::from_str(t.as_str()).unwrap();
                    let ty = v["type"].as_str().unwrap().to_string();
                    let done = ty == "response.completed";
                    frames.push(ty);
                    if done {
                        break;
                    }
                }
                _ => {}
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(
        frames,
        [
            "response.created",
            "ping",
            "response.output_text.delta",
            "response.output_text.delta",
            "response.completed"
        ]
    );
}

#[tokio::test]
async fn scenario_close_directive_sends_the_scripted_close_code() {
    let server = server().await;
    let mut ws = connect(&server, "/dir/v1/responses").await.unwrap();
    send_json(&mut ws, &create("close")).await;
    let frames = frames_until_end(&mut ws).await;
    assert_eq!(
        &frames[..3],
        [
            "response.created",
            "response.output_text.delta",
            "close:4001:scripted close"
        ]
    );
}

#[tokio::test]
async fn scenario_cut_directive_drops_the_socket_without_a_close_frame() {
    let server = server().await;
    let mut ws = connect(&server, "/dir/v1/responses").await.unwrap();
    send_json(&mut ws, &create("cut")).await;
    let frames = frames_until_end(&mut ws).await;
    assert_eq!(
        &frames[..2],
        ["response.created", "response.output_text.delta"]
    );
    assert!(
        matches!(frames[2].as_str(), "error" | "end"),
        "expected an abrupt end, got {frames:?}"
    );
    assert!(!frames.iter().any(|f| f.starts_with("close")));
}

#[tokio::test]
async fn scenario_hang_directive_stops_the_turn_but_keeps_the_socket_usable() {
    let server = server().await;
    let mut ws = connect(&server, "/dir/v1/responses").await.unwrap();
    send_json(&mut ws, &create("hang")).await;

    let mut got = Vec::new();
    let _ = tokio::time::timeout(std::time::Duration::from_millis(400), async {
        while let Some(Ok(Message::Text(t))) = ws.next().await {
            let v: Value = serde_json::from_str(t.as_str()).unwrap();
            got.push(v["type"].as_str().unwrap().to_string());
        }
    })
    .await;
    assert_eq!(got, ["response.created", "response.output_text.delta"]);

    // The hung turn does not block the next one.
    send_json(&mut ws, &create("gpt-4o")).await;
    assert_eq!(
        turn_types(&mut ws).await.last().unwrap(),
        "response.completed"
    );
}

async fn http_scenario(server: &MockServer, id: &str) -> reqwest::Response {
    reqwest::Client::new()
        .post(format!("{}/dir/v1/responses", server.base_url()))
        .header("x-vidai-scenario", id)
        .json(&json!({"model": "gpt-4o", "input": "hi", "stream": true}))
        .send()
        .await
        .unwrap()
}

#[tokio::test]
async fn http_scenarios_honour_close_and_cut_and_skip_ping() {
    let server = server().await;

    let body = http_scenario(&server, "ping").await.text().await.unwrap();
    assert!(body.contains("response.completed"));
    assert!(
        !body.contains(":vidai-"),
        "directives are never sent: {body}"
    );

    let body = http_scenario(&server, "close").await.text().await.unwrap();
    assert!(body.contains("\"delta\":\"Hel\""));
    assert!(
        !body.contains("\"delta\":\"lo\"") && !body.contains("response.completed"),
        "the stream ends at :vidai-close: {body}"
    );

    let resp = http_scenario(&server, "cut").await;
    assert_eq!(resp.status(), 200);
    assert!(
        resp.text().await.is_err(),
        ":vidai-cut aborts the body mid-stream"
    );
}

#[tokio::test]
async fn http_hang_directive_keeps_the_stream_open() {
    let server = server().await;
    let mut resp = http_scenario(&server, "hang").await;
    let mut seen = String::new();
    let outcome = tokio::time::timeout(std::time::Duration::from_millis(400), async {
        while let Some(chunk) = resp.chunk().await.unwrap() {
            seen.push_str(&String::from_utf8_lossy(&chunk));
        }
    })
    .await;
    assert!(outcome.is_err(), "the stream must still be open");
    assert!(seen.contains("\"delta\":\"Hel\"") && !seen.contains("response.completed"));
}

#[test]
fn close_code_type_round_trips() {
    // Guard for the u16 <-> CloseCode conversion the transport relies on.
    assert_eq!(u16::from(CloseCode::from(4000)), 4000);
}
