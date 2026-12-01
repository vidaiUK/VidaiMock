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
 * Integration tests for OpenAI Responses API WebSocket mode (`GET /v1/responses`).
 */

use std::time::{Duration, Instant};

use futures::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio::net::TcpStream;
use tokio_tungstenite::{
    connect_async,
    tungstenite::{client::IntoClientRequest, http::StatusCode, Error as WsError, Message},
    MaybeTlsStream, WebSocketStream,
};
use vidaimock::MockServer;

type WsClient = WebSocketStream<MaybeTlsStream<TcpStream>>;

async fn connect_ws(server: &MockServer, extra_headers: &[(&str, &str)]) -> WsClient {
    let url = format!("ws://{}/v1/responses", server.addr());
    let mut req = url.into_client_request().unwrap();
    for (k, v) in extra_headers {
        req.headers_mut().insert(
            k.parse::<tokio_tungstenite::tungstenite::http::HeaderName>()
                .unwrap(),
            v.parse().unwrap(),
        );
    }
    let (ws, resp) = connect_async(req)
        .await
        .expect("WebSocket handshake should succeed");
    assert_eq!(resp.status(), StatusCode::SWITCHING_PROTOCOLS);
    ws
}

async fn send_json(ws: &mut WsClient, payload: &Value) {
    ws.send(Message::Text(payload.to_string().into()))
        .await
        .expect("sending WebSocket text frame should succeed");
}

async fn read_turn_events(ws: &mut WsClient) -> Vec<Value> {
    let mut events = Vec::new();
    while let Some(frame) = ws.next().await {
        let msg = frame.expect("WebSocket frame should be valid");
        match msg {
            Message::Text(txt) => {
                let v: Value = serde_json::from_str(txt.as_str())
                    .unwrap_or_else(|e| panic!("WS frame is not JSON ({e}): {txt}"));
                let kind = v["type"].as_str().unwrap_or_default().to_string();
                events.push(v);
                if kind == "response.completed" || kind == "error" {
                    break;
                }
            }
            Message::Ping(_) | Message::Pong(_) => continue,
            other => panic!("unexpected WebSocket frame: {other:?}"),
        }
    }
    events
}

#[tokio::test]
async fn ws_upgrade_accepts_openai_beta_headers() {
    let server = MockServer::builder()
        .bind("127.0.0.1:0")
        .start()
        .await
        .unwrap();

    for beta in [
        "responses_websockets=2026-02-06",
        "responses_websockets=2099-12-31",
    ] {
        let mut ws = connect_ws(&server, &[("OpenAI-Beta", beta)]).await;
        ws.close(None).await.unwrap();
    }

    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn ws_single_turn_text_streaming_lifecycle() {
    let server = MockServer::builder()
        .bind("127.0.0.1:0")
        .start()
        .await
        .unwrap();
    let mut ws = connect_ws(
        &server,
        &[("OpenAI-Beta", "responses_websockets=2026-02-06")],
    )
    .await;

    send_json(
        &mut ws,
        &json!({
            "type": "response.create",
            "model": "gpt-4o-mini",
            "input": "Say hello"
        }),
    )
    .await;

    let events = read_turn_events(&mut ws).await;
    let types: Vec<&str> = events.iter().filter_map(|e| e["type"].as_str()).collect();

    assert_eq!(types[0], "response.created");
    assert_eq!(types[1], "response.in_progress");
    assert_eq!(types[2], "response.output_item.added");
    assert_eq!(types[3], "response.content_part.added");
    assert!(
        types.contains(&"response.output_text.delta"),
        "expected text deltas, got {types:?}"
    );
    let tail = &types[types.len() - 4..];
    assert_eq!(
        tail,
        [
            "response.output_text.done",
            "response.content_part.done",
            "response.output_item.done",
            "response.completed"
        ]
    );

    let seqs: Vec<u64> = events
        .iter()
        .filter_map(|e| e["sequence_number"].as_u64())
        .collect();
    assert_eq!(seqs, (0..events.len() as u64).collect::<Vec<_>>());

    let created_id = events[0]["response"]["id"].as_str().unwrap();
    let completed = events.last().unwrap();
    let completed_id = completed["response"]["id"].as_str().unwrap();
    assert!(created_id.starts_with("resp_"));
    assert_eq!(created_id, completed_id);
    assert_eq!(completed["response"]["model"], "gpt-4o-mini");

    let streamed: String = events
        .iter()
        .filter(|e| e["type"] == "response.output_text.delta")
        .filter_map(|e| e["delta"].as_str())
        .collect();
    assert_eq!(
        completed["response"]["output"][0]["content"][0]["text"],
        streamed.as_str()
    );

    ws.close(None).await.unwrap();
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn ws_multi_turn_continuation_with_previous_response_id() {
    let server = MockServer::builder()
        .bind("127.0.0.1:0")
        .start()
        .await
        .unwrap();
    let mut ws = connect_ws(&server, &[]).await;

    send_json(
        &mut ws,
        &json!({
            "type": "response.create",
            "model": "gpt-4.1",
            "instructions": "Be concise.",
            "input": "Hello"
        }),
    )
    .await;
    let turn1 = read_turn_events(&mut ws).await;
    let resp1_id = turn1.last().unwrap()["response"]["id"]
        .as_str()
        .unwrap()
        .to_string();

    // Omit `model` on Turn 2; it should inherit `gpt-4.1` from Turn 1.
    send_json(
        &mut ws,
        &json!({
            "type": "response.create",
            "previous_response_id": resp1_id,
            "input": [{"type": "message", "role": "user", "content": "Follow up"}]
        }),
    )
    .await;
    let turn2 = read_turn_events(&mut ws).await;
    let completed2 = turn2.last().unwrap();
    assert_eq!(completed2["type"], "response.completed");
    assert_eq!(completed2["response"]["model"], "gpt-4.1");
    assert_eq!(completed2["response"]["previous_response_id"], resp1_id);
    assert_ne!(completed2["response"]["id"], resp1_id);

    ws.close(None).await.unwrap();
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn ws_agentic_tool_call_loop_terminates_on_function_call_output() {
    let server = MockServer::builder()
        .bind("127.0.0.1:0")
        .start()
        .await
        .unwrap();
    let mut ws = connect_ws(&server, &[]).await;

    // Turn 1: tools declared, no tool result -> emits function_call
    send_json(
        &mut ws,
        &json!({
            "type": "response.create",
            "model": "gpt-4o",
            "input": "What is the weather in Paris?",
            "tools": [{
                "type": "function",
                "name": "get_weather",
                "parameters": {"type": "object", "properties": {"city": {"type": "string"}}}
            }]
        }),
    )
    .await;
    let turn1 = read_turn_events(&mut ws).await;
    let types1: Vec<&str> = turn1.iter().filter_map(|e| e["type"].as_str()).collect();
    assert_eq!(
        types1,
        [
            "response.created",
            "response.in_progress",
            "response.output_item.added",
            "response.function_call_arguments.delta",
            "response.function_call_arguments.done",
            "response.output_item.done",
            "response.completed",
        ]
    );

    let completed1 = turn1.last().unwrap();
    let resp1_id = completed1["response"]["id"].as_str().unwrap().to_string();
    let call_id = completed1["response"]["output"][0]["call_id"]
        .as_str()
        .unwrap()
        .to_string();
    assert_eq!(completed1["response"]["output"][0]["type"], "function_call");
    assert_eq!(completed1["response"]["output"][0]["name"], "get_weather");

    // Turn 2: incremental input with function_call_output + previous_response_id -> text synthesis
    send_json(
        &mut ws,
        &json!({
            "type": "response.create",
            "previous_response_id": resp1_id,
            "input": [{
                "type": "function_call_output",
                "call_id": call_id,
                "output": "18C sunny"
            }]
        }),
    )
    .await;
    let turn2 = read_turn_events(&mut ws).await;
    let types2: Vec<&str> = turn2.iter().filter_map(|e| e["type"].as_str()).collect();
    assert!(
        types2.contains(&"response.output_text.delta"),
        "expected text deltas on Turn 2, got {types2:?}"
    );
    assert!(
        !types2.contains(&"response.function_call_arguments.delta"),
        "loop must terminate rather than emit another tool call: {types2:?}"
    );

    let completed2 = turn2.last().unwrap();
    assert_eq!(completed2["type"], "response.completed");
    assert_eq!(completed2["response"]["previous_response_id"], resp1_id);
    assert_eq!(completed2["response"]["output"][0]["type"], "message");
    let text = completed2["response"]["output"][0]["content"][0]["text"]
        .as_str()
        .unwrap();
    assert!(text.contains("Based on the tool results"), "got: {text}");

    ws.close(None).await.unwrap();
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn ws_warmup_turn_caches_state_without_output_and_chains_followup() {
    let server = MockServer::builder()
        .bind("127.0.0.1:0")
        .start()
        .await
        .unwrap();
    let mut ws = connect_ws(&server, &[]).await;

    send_json(
        &mut ws,
        &json!({
            "type": "response.create",
            "model": "gpt-4o",
            "instructions": "Use tools when helpful.",
            "tools": [{"type": "function", "name": "read_file", "parameters": {"type": "object"}}],
            "input": [],
            "generate": false,
            "store": false
        }),
    )
    .await;

    let warmup = read_turn_events(&mut ws).await;
    let warmup_types: Vec<&str> = warmup.iter().filter_map(|e| e["type"].as_str()).collect();
    assert_eq!(
        warmup_types,
        [
            "response.created",
            "response.in_progress",
            "response.completed"
        ]
    );
    let warmup_completed = warmup.last().unwrap();
    assert_eq!(warmup_completed["response"]["output"], json!([]));
    let warmup_id = warmup_completed["response"]["id"]
        .as_str()
        .unwrap()
        .to_string();

    // Follow-up turn referencing the warmup id should inherit model and tools.
    send_json(
        &mut ws,
        &json!({
            "type": "response.create",
            "previous_response_id": warmup_id,
            "input": "Inspect Cargo.toml"
        }),
    )
    .await;
    let followup = read_turn_events(&mut ws).await;
    let completed = followup.last().unwrap();
    assert_eq!(completed["type"], "response.completed");
    assert_eq!(completed["response"]["model"], "gpt-4o");
    assert_eq!(completed["response"]["previous_response_id"], warmup_id);
    assert_eq!(completed["response"]["output"][0]["type"], "function_call");
    assert_eq!(completed["response"]["output"][0]["name"], "read_file");

    ws.close(None).await.unwrap();
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn ws_error_handling_malformed_unknown_and_preupgrade_status() {
    let server = MockServer::builder()
        .bind("127.0.0.1:0")
        .start()
        .await
        .unwrap();

    // Pre-upgrade X-Mock-Status rejects handshake with HTTP status + OpenAI JSON envelope.
    for (status_str, expected) in [
        ("401", StatusCode::UNAUTHORIZED),
        ("429", StatusCode::TOO_MANY_REQUESTS),
        ("503", StatusCode::SERVICE_UNAVAILABLE),
    ] {
        let mut req = format!("ws://{}/v1/responses", server.addr())
            .into_client_request()
            .unwrap();
        req.headers_mut()
            .insert("X-Mock-Status", status_str.parse().unwrap());
        let err = connect_async(req)
            .await
            .expect_err("upgrade with X-Mock-Status >= 400 must fail");
        match err {
            WsError::Http(resp) => {
                assert_eq!(resp.status(), expected);
                let body = resp.into_body().unwrap_or_default();
                let parsed: Value = serde_json::from_slice(&body).expect("OpenAI JSON error");
                assert!(parsed["error"].is_object(), "got {parsed}");
            }
            other => panic!("expected WsError::Http, got {other:?}"),
        }
    }

    // Connected socket: malformed JSON, unknown event type, and unknown previous_response_id
    // return structured `error` frames without dropping the connection.
    let mut ws = connect_ws(&server, &[]).await;

    ws.send(Message::Text("{bad json".into())).await.unwrap();
    let err1 = read_turn_events(&mut ws).await;
    assert_eq!(err1.len(), 1);
    assert_eq!(err1[0]["type"], "error");
    assert_eq!(err1[0]["error"]["code"], "invalid_json");

    send_json(&mut ws, &json!({"type": "response.unknown"})).await;
    let err2 = read_turn_events(&mut ws).await;
    assert_eq!(err2.len(), 1);
    assert_eq!(err2[0]["type"], "error");
    assert_eq!(err2[0]["error"]["code"], "unknown_event_type");

    send_json(
        &mut ws,
        &json!({
            "type": "response.create",
            "previous_response_id": "resp_does_not_exist",
            "input": "hi"
        }),
    )
    .await;
    let err3 = read_turn_events(&mut ws).await;
    assert_eq!(err3.len(), 1);
    assert_eq!(err3[0]["type"], "error");
    assert_eq!(err3[0]["error"]["code"], "previous_response_not_found");

    // Socket must still work after errors, and handle Ping/Pong cleanly.
    ws.send(Message::Ping(b"hb".to_vec().into())).await.unwrap();
    let mut got_pong = false;
    while let Some(Ok(frame)) = ws.next().await {
        if let Message::Pong(data) = frame {
            assert_eq!(data.as_ref(), b"hb");
            got_pong = true;
            break;
        }
    }
    assert!(got_pong, "server should reply to Ping with Pong");

    send_json(
        &mut ws,
        &json!({"type": "response.create", "model": "gpt-4o-mini", "input": "Still alive?"}),
    )
    .await;
    let ok_turn = read_turn_events(&mut ws).await;
    assert_eq!(ok_turn.last().unwrap()["type"], "response.completed");

    ws.close(None).await.unwrap();
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn ws_sessions_are_isolated_across_concurrent_connections() {
    let server = MockServer::builder()
        .bind("127.0.0.1:0")
        .start()
        .await
        .unwrap();
    let mut ws_a = connect_ws(&server, &[]).await;
    let mut ws_b = connect_ws(&server, &[]).await;

    send_json(
        &mut ws_a,
        &json!({"type": "response.create", "model": "gpt-4o", "input": "Session A"}),
    )
    .await;
    let turn_a = read_turn_events(&mut ws_a).await;
    let resp_a_id = turn_a.last().unwrap()["response"]["id"]
        .as_str()
        .unwrap()
        .to_string();

    // Connection B must NOT see Connection A's response_id.
    send_json(
        &mut ws_b,
        &json!({
            "type": "response.create",
            "previous_response_id": resp_a_id,
            "input": "Hijack attempt"
        }),
    )
    .await;
    let err_b = read_turn_events(&mut ws_b).await;
    assert_eq!(err_b[0]["type"], "error");
    assert_eq!(err_b[0]["error"]["code"], "previous_response_not_found");

    // Connection A continues to use its own response_id without issue.
    send_json(
        &mut ws_a,
        &json!({
            "type": "response.create",
            "previous_response_id": resp_a_id,
            "input": "Continue A"
        }),
    )
    .await;
    let turn_a2 = read_turn_events(&mut ws_a).await;
    assert_eq!(turn_a2.last().unwrap()["type"], "response.completed");
    assert_eq!(
        turn_a2.last().unwrap()["response"]["previous_response_id"],
        resp_a_id
    );

    ws_a.close(None).await.unwrap();
    ws_b.close(None).await.unwrap();
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn ws_respects_trickle_latency_and_http_post_non_regression() {
    let server = MockServer::builder()
        .bind("127.0.0.1:0")
        .start()
        .await
        .unwrap();

    // Verify chunk trickle delay applies across WebSocket frames.
    let mut ws = connect_ws(&server, &[("X-Vidai-Chaos-Trickle", "25")]).await;
    let start = Instant::now();
    send_json(
        &mut ws,
        &json!({"type": "response.create", "model": "gpt-4o-mini", "input": "Latency test"}),
    )
    .await;
    let events = read_turn_events(&mut ws).await;
    let elapsed = start.elapsed();
    assert!(events.len() >= 10);
    assert!(
        elapsed >= Duration::from_millis(150),
        "expected trickle pacing across frames, elapsed={elapsed:?}"
    );
    ws.close(None).await.unwrap();

    // Non-regression: POST /v1/responses (JSON and SSE) still works identically.
    let client = reqwest::Client::new();
    let http_json: Value = client
        .post(format!("{}/v1/responses", server.base_url()))
        .json(&json!({"model": "gpt-4o-mini", "input": "Hello"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(http_json["object"], "response");
    assert_eq!(http_json["status"], "completed");

    let sse = client
        .post(format!("{}/v1/responses", server.base_url()))
        .json(&json!({"model": "gpt-4o-mini", "input": "Hello", "stream": true}))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(sse.contains("event: response.created"));
    assert!(sse.contains("event: response.completed"));

    server.shutdown().await.unwrap();
}
