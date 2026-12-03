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
    tungstenite::{
        client::IntoClientRequest, error::ProtocolError, http::StatusCode, Error as WsError,
        Message,
    },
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
    tokio::time::timeout(Duration::from_secs(10), async {
        let mut events = Vec::new();
        while let Some(frame) = ws.next().await {
            let msg = frame.expect("WebSocket frame should be valid");
            match msg {
                Message::Text(txt) => {
                    let v: Value = serde_json::from_str(txt.as_str())
                        .unwrap_or_else(|e| panic!("WS frame is not JSON ({e}): {txt}"));
                    let kind = v["type"].as_str().unwrap_or_default().to_string();
                    events.push(v);
                    if matches!(
                        kind.as_str(),
                        "response.completed" | "response.failed" | "error"
                    ) {
                        break;
                    }
                }
                Message::Ping(_) | Message::Pong(_) => continue,
                other => panic!("unexpected WebSocket frame: {other:?}"),
            }
        }
        events
    })
    .await
    .expect("timed out waiting for WebSocket turn events")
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

    // Explicit `model` on Turn 2 (`gpt-4.1`); `instructions` is omitted and must not carry over.
    send_json(
        &mut ws,
        &json!({
            "type": "response.create",
            "model": "gpt-4.1",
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
    let warmup_input_tokens = warmup_completed["response"]["usage"]["input_tokens"]
        .as_u64()
        .expect("warmup usage.input_tokens must be present");
    assert!(
        warmup_input_tokens > 0,
        "warmup response must compute non-zero input_tokens, got {warmup_completed}"
    );
    let warmup_id = warmup_completed["response"]["id"]
        .as_str()
        .unwrap()
        .to_string();

    // Follow-up turn referencing the warmup id explicitly passes `model` and `tools`
    // (per OpenAI Responses API docs, neither inherits across `previous_response_id`).
    send_json(
        &mut ws,
        &json!({
            "type": "response.create",
            "model": "gpt-4o",
            "previous_response_id": warmup_id,
            "tools": [{"type": "function", "name": "read_file", "parameters": {"type": "object"}}],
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

    // Connected socket: malformed JSON and unknown previous_response_id
    // return structured `error` frames without dropping the connection;
    // unknown client event types are ignored without emitting error frames.
    let mut ws = connect_ws(&server, &[]).await;

    ws.send(Message::Text("{bad json".into())).await.unwrap();
    let err1 = read_turn_events(&mut ws).await;
    assert_eq!(err1.len(), 1);
    assert_eq!(err1[0]["type"], "error");
    assert_eq!(err1[0]["error"]["code"], "invalid_json");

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

#[tokio::test]
async fn ws_handshake_rejections_plain_get_malformed_query_and_no_permessage_deflate() {
    let server = MockServer::builder()
        .bind("127.0.0.1:0")
        .start()
        .await
        .unwrap();
    let client = reqwest::Client::new();

    // Plain HTTP GET /v1/responses without WS upgrade headers -> 405 Method Not Allowed.
    let plain_get = client
        .get(format!("{}/v1/responses", server.base_url()))
        .send()
        .await
        .unwrap();
    assert_eq!(plain_get.status(), StatusCode::METHOD_NOT_ALLOWED);

    // Malformed query string / invalid request-target -> 400 Bad Request (not 405).
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut raw_tcp = tokio::net::TcpStream::connect(server.addr()).await.unwrap();
    raw_tcp
        .write_all(b"GET /v1/responses?bad=hello world HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .await
        .unwrap();
    let mut raw_resp = String::new();
    raw_tcp.read_to_string(&mut raw_resp).await.unwrap();
    assert!(
        raw_resp.starts_with("HTTP/1.1 400 "),
        "malformed query string must return 400 Bad Request, got: {raw_resp}"
    );

    // Longer path must not match ^/v1/responses$ (HTTP GET or WebSocket upgrade).
    let longer_path = client
        .get(format!("{}/v1/responses/extra/nested", server.base_url()))
        .send()
        .await
        .unwrap();
    assert_eq!(longer_path.status(), StatusCode::NOT_FOUND);
    let longer_ws = connect_async(format!("ws://{}/v1/responses/extra", server.addr())).await;
    assert!(
        longer_ws.is_err(),
        "/v1/responses/extra must not upgrade to WebSocket"
    );

    // Invalid WS handshake: missing Sec-WebSocket-Key -> 400 Bad Request.
    let bad_ws_missing_key = client
        .get(format!("{}/v1/responses", server.base_url()))
        .header("Upgrade", "websocket")
        .header("Connection", "Upgrade")
        .header("Sec-WebSocket-Version", "13")
        .send()
        .await
        .unwrap();
    assert_eq!(bad_ws_missing_key.status(), StatusCode::BAD_REQUEST);

    // Unsupported Sec-WebSocket-Version -> 426 Upgrade Required with Sec-WebSocket-Version: 13.
    let bad_ws_version = client
        .get(format!("{}/v1/responses", server.base_url()))
        .header("Upgrade", "websocket")
        .header("Connection", "Upgrade")
        .header("Sec-WebSocket-Version", "12")
        .header("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")
        .send()
        .await
        .unwrap();
    assert_eq!(bad_ws_version.status(), StatusCode::UPGRADE_REQUIRED);
    assert_eq!(
        bad_ws_version
            .headers()
            .get("sec-websocket-version")
            .unwrap()
            .to_str()
            .unwrap(),
        "13"
    );

    // Offering permessage-deflate must never yield Sec-WebSocket-Extensions on 101.
    let mut req = format!("ws://{}/v1/responses", server.addr())
        .into_client_request()
        .unwrap();
    req.headers_mut().insert(
        "Sec-WebSocket-Extensions",
        "permessage-deflate; client_max_window_bits"
            .parse()
            .unwrap(),
    );
    let (mut ws, resp) = connect_async(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::SWITCHING_PROTOCOLS);
    assert!(
        resp.headers().get("sec-websocket-extensions").is_none(),
        "server must not accept permessage-deflate"
    );

    ws.close(None).await.unwrap();
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn ws_respects_max_body_mb_message_limit() {
    let server = MockServer::builder()
        .bind("127.0.0.1:0")
        .max_body_mb(1)
        .start()
        .await
        .unwrap();
    let mut ws = connect_ws(&server, &[]).await;

    // 2 MiB message exceeds max_body_mb(1); tungstenite rejects with Capacity error and closes.
    let oversized = "x".repeat(2 * 1024 * 1024);
    let _ = ws.send(Message::Text(oversized.into())).await;
    let next = tokio::time::timeout(Duration::from_secs(2), ws.next())
        .await
        .expect("oversized message rejection should not hang");
    match &next {
        None => {}
        Some(Ok(Message::Close(frame))) => {
            if let Some(cf) = frame {
                assert_eq!(
                    cf.code,
                    tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode::Size,
                    "expected 1009 Size close frame, got {cf:?}"
                );
            }
        }
        Some(Err(
            WsError::Capacity(_)
            | WsError::ConnectionClosed
            | WsError::Io(_)
            | WsError::Protocol(_),
        )) => {}
        other => panic!("unexpected result on oversized WebSocket message: {other:?}"),
    }
    wait_until_zero_connections(&server).await;

    // Server remains healthy for normal connections after rejecting an oversized message.
    let mut ws_ok = connect_ws(&server, &[]).await;
    send_json(
        &mut ws_ok,
        &json!({"type": "response.create", "model": "gpt-4o-mini", "input": "Still healthy"}),
    )
    .await;
    let ok_turn = read_turn_events(&mut ws_ok).await;
    assert_eq!(ok_turn.last().unwrap()["type"], "response.completed");
    ws_ok.close(None).await.unwrap();

    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn ws_graceful_shutdown_closes_open_connections_promptly() {
    let server = MockServer::builder()
        .bind("127.0.0.1:0")
        .start()
        .await
        .unwrap();
    let mut ws = connect_ws(&server, &[]).await;

    // Trigger graceful shutdown while a WebSocket connection is still open.
    tokio::time::timeout(Duration::from_secs(2), server.shutdown())
        .await
        .expect("server.shutdown() must not hang with open WebSocket connections")
        .unwrap();

    // Client should observe Close or EOF promptly.
    let next = tokio::time::timeout(Duration::from_secs(2), ws.next())
        .await
        .expect("open WebSocket client should observe shutdown promptly");
    assert!(
        matches!(next, None | Some(Ok(Message::Close(_))) | Some(Err(_))),
        "expected close/EOF after server shutdown, got {next:?}"
    );

    // Also verify graceful shutdown aborts an actively streaming slow turn promptly.
    let active_server = MockServer::builder()
        .bind("127.0.0.1:0")
        .start()
        .await
        .unwrap();
    let mut ws_active = connect_ws(&active_server, &[("X-Vidai-Chaos-Trickle", "500")]).await;
    send_json(
        &mut ws_active,
        &json!({"type": "response.create", "model": "gpt-4o-mini", "input": "Slow mid-shutdown"}),
    )
    .await;
    let opening = ws_active.next().await.unwrap().unwrap();
    assert!(matches!(opening, Message::Text(_)));

    let shutdown_t0 = Instant::now();
    tokio::time::timeout(Duration::from_secs(1), active_server.shutdown())
        .await
        .expect("server.shutdown() must abort active streaming turns promptly")
        .unwrap();
    assert!(
        shutdown_t0.elapsed() < Duration::from_secs(1),
        "shutdown took too long: {:?}",
        shutdown_t0.elapsed()
    );
}

fn write_temp_file(dir: &std::path::Path, rel: &str, content: &str) {
    let p = dir.join(rel);
    std::fs::create_dir_all(p.parent().unwrap()).unwrap();
    std::fs::write(p, content).unwrap();
}

#[tokio::test]
async fn ws_processes_ping_immediately_during_slow_stream() {
    let server = MockServer::builder()
        .bind("127.0.0.1:0")
        .start()
        .await
        .unwrap();
    let mut ws = connect_ws(&server, &[("X-Vidai-Chaos-Trickle", "120")]).await;

    send_json(
        &mut ws,
        &json!({"type": "response.create", "model": "gpt-4o-mini", "input": "Slow turn"}),
    )
    .await;

    // Wait for the opening frame, then immediately send Ping while deltas are still pacing.
    let first = ws.next().await.unwrap().unwrap();
    assert!(matches!(first, Message::Text(_)));

    let ping_sent = Instant::now();
    ws.send(Message::Ping(b"live-ping".to_vec().into()))
        .await
        .unwrap();

    let mut saw_pong = false;
    let mut saw_completed = false;
    while let Some(frame) = ws.next().await {
        match frame.unwrap() {
            Message::Pong(data) => {
                assert_eq!(data.as_ref(), b"live-ping");
                let pong_elapsed = ping_sent.elapsed();
                assert!(
                    pong_elapsed < Duration::from_millis(250),
                    "Pong was blocked behind slow chunk pacing: {pong_elapsed:?}"
                );
                saw_pong = true;
            }
            Message::Text(txt) => {
                let v: Value = serde_json::from_str(txt.as_str()).unwrap();
                if v["type"] == "response.completed" {
                    saw_completed = true;
                    break;
                }
            }
            other => panic!("unexpected frame: {other:?}"),
        }
    }
    assert!(saw_pong, "must receive Pong during slow stream");
    assert!(saw_completed, "stream must still complete cleanly");

    ws.close(None).await.unwrap();
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn ws_close_aborts_slow_active_turn_immediately() {
    let server = MockServer::builder()
        .bind("127.0.0.1:0")
        .start()
        .await
        .unwrap();
    let mut ws = connect_ws(&server, &[("X-Vidai-Chaos-Trickle", "600")]).await;

    send_json(
        &mut ws,
        &json!({"type": "response.create", "model": "gpt-4o-mini", "input": "Abort me"}),
    )
    .await;

    // Wait for the first frame so the slow turn is actively streaming, then close.
    let first = ws.next().await.unwrap().unwrap();
    assert!(matches!(first, Message::Text(_)));

    let start = Instant::now();
    ws.close(None).await.unwrap();
    tokio::time::timeout(Duration::from_millis(500), server.shutdown())
        .await
        .expect("closing socket must abort active slow turn immediately")
        .unwrap();
    assert!(
        start.elapsed() < Duration::from_millis(500),
        "close + shutdown waited on trickle: {:?}",
        start.elapsed()
    );
}

#[tokio::test]
async fn ws_response_cancel_aborts_active_turn_and_queues_fifo() {
    let server = MockServer::builder()
        .bind("127.0.0.1:0")
        .start()
        .await
        .unwrap();

    // 1. response.cancel aborts active streaming turn immediately without response.completed.
    let mut ws = connect_ws(&server, &[("X-Vidai-Chaos-Trickle", "150")]).await;
    send_json(
        &mut ws,
        &json!({"type": "response.create", "model": "gpt-4o-mini", "input": "Cancel this"}),
    )
    .await;
    let first = ws.next().await.unwrap().unwrap();
    let first_json: Value = serde_json::from_str(first.into_text().unwrap().as_str()).unwrap();
    let resp_id = first_json["response"]["id"].as_str().unwrap().to_string();

    send_json(
        &mut ws,
        &json!({"type": "response.cancel", "response_id": resp_id}),
    )
    .await;

    // Follow immediately with a new response.create; it must complete cleanly without
    // receiving Turn 1's response.completed first.
    send_json(
        &mut ws,
        &json!({"type": "response.create", "model": "gpt-4.1", "input": "After cancel"}),
    )
    .await;

    let mut events = Vec::new();
    while let Some(frame) = tokio::time::timeout(Duration::from_secs(3), ws.next())
        .await
        .expect("turn after cancel should arrive promptly")
    {
        if let Message::Text(txt) = frame.unwrap() {
            let v: Value = serde_json::from_str(txt.as_str()).unwrap();
            let done = v["type"] == "response.completed";
            events.push(v);
            if done {
                break;
            }
        }
    }
    let completed = events.last().unwrap();
    assert_eq!(completed["type"], "response.completed");
    assert_eq!(completed["response"]["model"], "gpt-4.1");
    assert_ne!(completed["response"]["id"], resp_id);
    ws.close(None).await.unwrap();

    // 2. Concurrent response.create messages arriving mid-turn execute sequentially in FIFO order.
    let mut ws_fifo = connect_ws(&server, &[("X-Vidai-Chaos-Trickle", "25")]).await;
    for model in ["model-one", "model-two", "model-three"] {
        send_json(
            &mut ws_fifo,
            &json!({"type": "response.create", "model": model, "input": "FIFO check"}),
        )
        .await;
    }

    let mut finished_models = Vec::new();
    for _ in 0..3 {
        let turn = read_turn_events(&mut ws_fifo).await;
        assert_eq!(turn.first().unwrap()["type"], "response.created");
        assert_eq!(turn.last().unwrap()["type"], "response.completed");
        let created_model = turn.first().unwrap()["response"]["model"]
            .as_str()
            .unwrap()
            .to_string();
        let completed_model = turn.last().unwrap()["response"]["model"]
            .as_str()
            .unwrap()
            .to_string();
        assert_eq!(created_model, completed_model);
        finished_models.push(completed_model);
    }
    assert_eq!(
        finished_models,
        vec!["model-one", "model-two", "model-three"]
    );
    ws_fifo.close(None).await.unwrap();

    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn ws_supports_scenarios_warmup_template_and_custom_model_token_mapping() {
    let dir = std::env::temp_dir().join(format!("vidaimock-ws-scn-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);

    write_temp_file(
        &dir,
        "providers/openai_responses.yaml",
        r#"name: "openai-responses"
matcher: "^/v1/responses$"
response_template: "openai/responses.json.j2"
error_template: "openai/error.json.j2"
request_mapping:
  model: "{{ json.model | default(value='gpt-4o-mini') }}-2026"
  input_tokens: "{% if json.input == 'custom-tokens' %}321{% endif %}"
scenarios:
  dir: "openai_responses"
  key: "{% if json.model is starting_with('scn-') %}{{ json.model | replace(from='scn-', to='') }}{% endif %}"
websocket:
  enabled: true
  protocol: "openai-responses"
  warmup_template: "custom/ws_warmup.j2"
stream:
  enabled: true
  frame_format: raw
  lifecycle:
    on_start:
      template_path: "openai/responses_stream/start.j2"
    on_chunk:
      template_path: "openai/responses_stream/delta.j2"
    on_stop:
      template_path: "openai/responses_stream/stop.j2"
"#,
    );

    write_temp_file(
        &dir,
        "templates/custom/ws_warmup.j2",
        r#"{% import "usage/macros.j2" as u -%}
{%- set chars = json.input | default(value=[]) | json_encode() | length -%}
{%- if json.instructions %}{% set n = json.instructions | json_encode() | length %}{% set chars = chars + n %}{% endif -%}
{%- set est = (chars / 4) | round(method="ceil") | int -%}
{%- if est < 1 %}{% set est = 1 %}{% endif -%}
event: response.created
data: {"type":"response.created","sequence_number":0,"response":{"id":"resp_{{ uuid }}","object":"response","created_at":{{ timestamp() }},"status":"in_progress","model":"{{ model }}","output":[],"usage":null}}

event: response.in_progress
data: {"type":"response.in_progress","sequence_number":1,"response":{"id":"resp_{{ uuid }}","object":"response","created_at":{{ timestamp() }},"status":"in_progress","model":"{{ model }}","output":[],"usage":null}}

event: response.completed
data: {"type":"response.completed","sequence_number":2,"response":{"id":"resp_{{ uuid }}","object":"response","created_at":{{ timestamp() }},"status":"completed","model":"{{ model }}","output":[],"usage":{{ u::responses(o=usage_override, input=est, output=0) }}}}
"#,
    );

    write_temp_file(
        &dir,
        "scenarios/openai_responses/echo.sse.j2",
        r#"event: response.created
data: {"type":"response.created","sequence_number":0,"response":{"id":"resp_scn_1","object":"response","status":"in_progress","model":"{{ model }}"}}

:vidai-delay 80
event: response.completed
data: {"type":"response.completed","sequence_number":1,"response":{"id":"resp_scn_1","object":"response","status":"completed","model":"{{ model }}","output":[{"id":"msg_1","type":"message","role":"assistant","status":"completed","content":[{"type":"output_text","text":"echo:{{ json.input }}"}]}],"usage":{"input_tokens":77,"output_tokens":3,"total_tokens":80}}}
"#,
    );

    write_temp_file(&dir, "scenarios/openai_responses/fail429.status", "429");
    write_temp_file(
        &dir,
        "scenarios/openai_responses/fail429.body",
        r#"{"error":{"message":"Scenario rate limit","type":"rate_limit_exceeded","code":"rate_limit_exceeded"}}"#,
    );

    let server = MockServer::builder()
        .bind("127.0.0.1:0")
        .config_dir(&dir)
        .start()
        .await
        .unwrap();
    let mut ws = connect_ws(&server, &[]).await;

    // 1. Custom websocket.warmup_template renders dated model and non-zero input tokens.
    send_json(
        &mut ws,
        &json!({
            "type": "response.create",
            "model": "gpt-4o",
            "instructions": "Warmup instructions text",
            "input": [],
            "generate": false
        }),
    )
    .await;
    let warmup = read_turn_events(&mut ws).await;
    let warmup_done = warmup.last().unwrap();
    assert_eq!(warmup_done["type"], "response.completed");
    assert_eq!(warmup_done["response"]["model"], "gpt-4o-2026");
    assert!(
        warmup_done["response"]["usage"]["input_tokens"]
            .as_u64()
            .unwrap()
            > 0
    );

    // 2. Normal turn sets dated model name and per-turn input_tokens from request_mapping.
    send_json(
        &mut ws,
        &json!({
            "type": "response.create",
            "model": "gpt-4.1",
            "input": "custom-tokens"
        }),
    )
    .await;
    let mapped_turn = read_turn_events(&mut ws).await;
    let mapped_done = mapped_turn.last().unwrap();
    assert_eq!(mapped_done["response"]["model"], "gpt-4.1-2026");
    assert_eq!(mapped_done["response"]["usage"]["input_tokens"], 321);

    // 3. Model-selected scenario .sse.j2 with :vidai-delay and template context.
    let t0 = Instant::now();
    send_json(
        &mut ws,
        &json!({
            "type": "response.create",
            "model": "scn-echo",
            "input": "hello-scn"
        }),
    )
    .await;
    let scn_turn = read_turn_events(&mut ws).await;
    assert!(
        t0.elapsed() >= Duration::from_millis(70),
        "scenario :vidai-delay must apply to WebSocket frames, elapsed={:?}",
        t0.elapsed()
    );
    assert_eq!(scn_turn.len(), 2);
    assert_eq!(scn_turn[1]["response"]["model"], "scn-echo-2026");
    assert_eq!(
        scn_turn[1]["response"]["output"][0]["content"][0]["text"],
        "echo:hello-scn"
    );

    // 4. Model-selected error scenario (.status + .body) emits structured WS error event.
    send_json(
        &mut ws,
        &json!({
            "type": "response.create",
            "model": "scn-fail429",
            "input": "trigger error"
        }),
    )
    .await;
    let err_turn = read_turn_events(&mut ws).await;
    assert_eq!(err_turn.len(), 1);
    assert_eq!(err_turn[0]["type"], "error");
    assert_eq!(err_turn[0]["status"], 429);
    assert_eq!(err_turn[0]["error"]["code"], "rate_limit_exceeded");

    ws.close(None).await.unwrap();
    server.shutdown().await.unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn ws_bounded_turn_retention_preserves_first_user_text_and_parses_all_input_shapes() {
    let dir = std::env::temp_dir().join(format!("vidaimock-ws-bounds-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);

    write_temp_file(
        &dir,
        "providers/openai_responses.yaml",
        r#"name: "openai-responses"
matcher: "^/v1/responses$"
response_template: "openai/responses.json.j2"
error_template: "openai/error.json.j2"
scenarios:
  dir: "openai_responses"
  key: "{% if json.model == 'scn-recall' %}recall{% elif json.model == 'scn-fast' %}fast{% endif %}"
websocket:
  enabled: true
  protocol: "openai-responses"
  warmup_template: "openai/responses_stream/warmup.j2"
stream:
  enabled: true
  frame_format: raw
  lifecycle:
    on_start:
      template_path: "openai/responses_stream/start.j2"
    on_chunk:
      template_path: "openai/responses_stream/delta.j2"
    on_stop:
      template_path: "openai/responses_stream/stop.j2"
"#,
    );

    write_temp_file(
        &dir,
        "scenarios/openai_responses/fast.sse.j2",
        r#"event: response.completed
data: {"type":"response.completed","sequence_number":0,"response":{"id":"resp_{{ uuid }}","object":"response","status":"completed","model":"scn-fast","output":[{"id":"msg_{{ uuid }}","type":"message","role":"assistant","status":"completed","content":[{"type":"output_text","text":"ok"}]}]}}
"#,
    );

    write_temp_file(
        &dir,
        "scenarios/openai_responses/recall.sse.j2",
        r#"event: response.completed
data: {"type":"response.completed","sequence_number":0,"response":{"id":"resp_{{ uuid }}","object":"response","status":"completed","model":"scn-recall","output":[{"id":"msg_{{ uuid }}","type":"message","role":"assistant","status":"completed","content":[{"type":"output_text","text":{{ first_user_text | default(value="") | json_encode() }}}]}]}}
"#,
    );

    let server = MockServer::builder()
        .bind("127.0.0.1:0")
        .config_dir(&dir)
        .start()
        .await
        .unwrap();
    let mut ws = connect_ws(&server, &[]).await;

    // Turn 1 uses list-of-message-objects with list-of-content-parts (`input_text`).
    send_json(
        &mut ws,
        &json!({
            "type": "response.create",
            "model": "scn-fast",
            "input": [{
                "type": "message",
                "role": "user",
                "content": [{"type": "input_text", "text": "anchor-first-user-turn"}]
            }]
        }),
    )
    .await;
    let first_turn = read_turn_events(&mut ws).await;
    let mut prev_id = first_turn.last().unwrap()["response"]["id"]
        .as_str()
        .unwrap()
        .to_string();
    let first_id = prev_id.clone();

    // Chain 70 more turns (exceeding MAX_STORED_TURNS = 64) alternating plain string and
    // `{role: "user", content: "..."}` object shapes.
    for i in 0..70 {
        let input = if i % 2 == 0 {
            json!(format!("plain string turn {i}"))
        } else {
            json!([{"role": "user", "content": format!("msg string turn {i}")}])
        };
        send_json(
            &mut ws,
            &json!({
                "type": "response.create",
                "model": "scn-fast",
                "previous_response_id": prev_id,
                "input": input
            }),
        )
        .await;
        let turn = read_turn_events(&mut ws).await;
        assert_eq!(turn.last().unwrap()["type"], "response.completed");
        prev_id = turn.last().unwrap()["response"]["id"]
            .as_str()
            .unwrap()
            .to_string();
    }

    // Oldest turn_id must have been evicted once session exceeded retention cap.
    send_json(
        &mut ws,
        &json!({
            "type": "response.create",
            "model": "scn-fast",
            "previous_response_id": first_id,
            "input": "try evicted"
        }),
    )
    .await;
    let evicted_err = read_turn_events(&mut ws).await;
    assert_eq!(evicted_err[0]["type"], "error");
    assert_eq!(
        evicted_err[0]["error"]["code"],
        "previous_response_not_found"
    );

    // Recent turn_id still chains AND `first_user_text` is preserved across eviction.
    send_json(
        &mut ws,
        &json!({
            "type": "response.create",
            "model": "scn-recall",
            "previous_response_id": prev_id,
            "input": "recall"
        }),
    )
    .await;
    let recall_turn = read_turn_events(&mut ws).await;
    assert_eq!(recall_turn.last().unwrap()["type"], "response.completed");
    assert_eq!(
        recall_turn.last().unwrap()["response"]["output"][0]["content"][0]["text"],
        "anchor-first-user-turn"
    );

    // Also verify all 3 input shapes stream through the default bundled responses templates
    // (including message items without an explicit `"type"` field).
    for input in [
        json!("plain string input"),
        json!([{"role": "user", "content": "message object plain string"}]),
        json!([{"type": "message", "role": "user", "content": [{"type": "input_text", "text": "part text"}]}]),
    ] {
        send_json(
            &mut ws,
            &json!({
                "type": "response.create",
                "model": "gpt-4o-mini",
                "input": input
            }),
        )
        .await;
        let default_turn = read_turn_events(&mut ws).await;
        assert_eq!(default_turn.last().unwrap()["type"], "response.completed");
    }

    ws.close(None).await.unwrap();
    server.shutdown().await.unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn ws_ignores_unknown_messages_and_cancels_cleanly_between_turns() {
    let server = MockServer::builder()
        .bind("127.0.0.1:0")
        .start()
        .await
        .unwrap();
    let mut ws = connect_ws(&server, &[("X-Vidai-Chaos-Trickle", "150")]).await;

    // Unknown client message types + between-turn response.cancel emit zero error frames.
    send_json(&mut ws, &json!({"type": "response.unknown", "extra": 123})).await;
    send_json(&mut ws, &json!({"type": "client.keepalive"})).await;
    send_json(&mut ws, &json!({"type": "response.cancel"})).await;
    send_json(
        &mut ws,
        &json!({"type": "response.cancel", "response_id": "resp_nonexistent"}),
    )
    .await;

    // Next normal turn begins directly with response.created (no prior error frames queued).
    send_json(
        &mut ws,
        &json!({"type": "response.create", "model": "gpt-4o-mini", "input": "After unknown/idle cancel"}),
    )
    .await;
    let first_event = read_turn_events(&mut ws).await;
    assert!(
        first_event.iter().all(|e| e["type"] != "error"),
        "unknown messages / idle cancel must not emit error events: {first_event:?}"
    );
    assert_eq!(first_event[0]["type"], "response.created");
    assert_eq!(first_event.last().unwrap()["type"], "response.completed");

    // Mid-turn response.cancel cancels the active stream without poisoning the socket.
    send_json(
        &mut ws,
        &json!({"type": "response.create", "model": "gpt-4o-mini", "input": "Cancel mid stream"}),
    )
    .await;
    let opening = ws.next().await.unwrap().unwrap();
    let opening_v: Value = serde_json::from_str(opening.into_text().unwrap().as_str()).unwrap();
    assert_eq!(opening_v["type"], "response.created");
    send_json(&mut ws, &json!({"type": "response.cancel"})).await;

    // Following turn succeeds cleanly.
    send_json(
        &mut ws,
        &json!({"type": "response.create", "model": "gpt-4.1", "input": "Followup"}),
    )
    .await;
    let next_turn = read_turn_events(&mut ws).await;
    assert_eq!(next_turn.last().unwrap()["type"], "response.completed");
    assert_eq!(next_turn.last().unwrap()["response"]["model"], "gpt-4.1");

    ws.close(None).await.unwrap();
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn ws_previous_response_id_does_not_inherit_instructions() {
    let dir = std::env::temp_dir().join(format!("vidaimock-ws-noinstr-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);

    write_temp_file(
        &dir,
        "providers/openai_responses.yaml",
        r#"name: "openai-responses"
matcher: "^/v1/responses$"
response_template: "openai/responses.json.j2"
error_template: "openai/error.json.j2"
request_mapping:
  model: "{{ json.model | default(value='gpt-4o-mini') }}"
scenarios:
  dir: "openai_responses"
  key: "{% if json.model == 'inspect-ctx' %}inspect{% endif %}"
websocket:
  enabled: true
  protocol: "openai-responses"
  warmup_template: "openai/responses_stream/warmup.j2"
stream:
  enabled: true
  frame_format: raw
  lifecycle:
    on_start:
      template_path: "openai/responses_stream/start.j2"
    on_chunk:
      template_path: "openai/responses_stream/delta.j2"
    on_stop:
      template_path: "openai/responses_stream/stop.j2"
"#,
    );

    write_temp_file(
        &dir,
        "scenarios/openai_responses/inspect.sse.j2",
        r#"event: response.completed
data: {"type":"response.completed","sequence_number":0,"response":{"id":"resp_{{ uuid }}","object":"response","status":"completed","model":"{{ model }}","instructions":{% if json.instructions %}{{ json.instructions | json_encode() }}{% else %}null{% endif %},"output":[{"id":"msg_{{ uuid }}","type":"message","role":"assistant","status":"completed","content":[{"type":"output_text","text":"inspected"}]}]}}
"#,
    );

    let server = MockServer::builder()
        .bind("127.0.0.1:0")
        .config_dir(&dir)
        .start()
        .await
        .unwrap();
    let mut ws = connect_ws(&server, &[]).await;

    // Turn 1 supplies `instructions`.
    send_json(
        &mut ws,
        &json!({
            "type": "response.create",
            "model": "inspect-ctx",
            "instructions": "Secret Turn 1 instructions",
            "input": "Turn 1"
        }),
    )
    .await;
    let t1 = read_turn_events(&mut ws).await;
    assert_eq!(
        t1.last().unwrap()["response"]["instructions"],
        "Secret Turn 1 instructions"
    );
    let resp1_id = t1.last().unwrap()["response"]["id"]
        .as_str()
        .unwrap()
        .to_string();

    // Turn 2 omits `instructions` while chaining `previous_response_id`: must be null.
    send_json(
        &mut ws,
        &json!({
            "type": "response.create",
            "model": "inspect-ctx",
            "previous_response_id": resp1_id,
            "input": "Turn 2"
        }),
    )
    .await;
    let t2 = read_turn_events(&mut ws).await;
    assert_eq!(
        t2.last().unwrap()["response"]["instructions"],
        Value::Null,
        "instructions must NOT inherit across previous_response_id"
    );

    ws.close(None).await.unwrap();
    server.shutdown().await.unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn ws_previous_response_id_does_not_inherit_tools() {
    let server = MockServer::builder()
        .bind("127.0.0.1:0")
        .start()
        .await
        .unwrap();
    let mut ws = connect_ws(&server, &[]).await;

    // Turn 1 supplies `tools` -> emits `function_call`.
    send_json(
        &mut ws,
        &json!({
            "type": "response.create",
            "model": "gpt-4o",
            "tools": [{"type": "function", "name": "read_file", "parameters": {"type": "object"}}],
            "input": "Turn 1 with tool"
        }),
    )
    .await;
    let t1 = read_turn_events(&mut ws).await;
    let t1_done = t1.last().unwrap();
    assert_eq!(t1_done["response"]["output"][0]["type"], "function_call");
    let resp1_id = t1_done["response"]["id"].as_str().unwrap().to_string();

    // Turn 2 omits `tools` while chaining `previous_response_id`: must emit plain text message.
    send_json(
        &mut ws,
        &json!({
            "type": "response.create",
            "model": "gpt-4o",
            "previous_response_id": resp1_id,
            "input": "Turn 2 without tools"
        }),
    )
    .await;
    let t2 = read_turn_events(&mut ws).await;
    let t2_done = t2.last().unwrap();
    assert_eq!(t2_done["type"], "response.completed");
    assert_eq!(
        t2_done["response"]["output"][0]["type"], "message",
        "tools must NOT inherit across previous_response_id"
    );

    ws.close(None).await.unwrap();
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn ws_previous_response_id_does_not_inherit_model() {
    let server = MockServer::builder()
        .bind("127.0.0.1:0")
        .start()
        .await
        .unwrap();
    let mut ws = connect_ws(&server, &[]).await;

    // Turn 1 specifies `gpt-4.1`.
    send_json(
        &mut ws,
        &json!({
            "type": "response.create",
            "model": "gpt-4.1",
            "input": "Turn 1"
        }),
    )
    .await;
    let t1 = read_turn_events(&mut ws).await;
    let t1_done = t1.last().unwrap();
    assert_eq!(t1_done["response"]["model"], "gpt-4.1");
    let resp1_id = t1_done["response"]["id"].as_str().unwrap().to_string();

    // Turn 2 omits `model` while chaining `previous_response_id`: falls back to provider default.
    send_json(
        &mut ws,
        &json!({
            "type": "response.create",
            "previous_response_id": resp1_id,
            "input": "Turn 2 without model"
        }),
    )
    .await;
    let t2 = read_turn_events(&mut ws).await;
    assert_eq!(
        t2.last().unwrap()["response"]["model"],
        "gpt-4o-mini",
        "omitted model on Turn 2 must fall back to provider default rather than inheriting Turn 1"
    );

    // Turn 3 supplies its own explicit `model`.
    send_json(
        &mut ws,
        &json!({
            "type": "response.create",
            "model": "gpt-4o",
            "previous_response_id": resp1_id,
            "input": "Turn 3 with explicit model"
        }),
    )
    .await;
    let t3 = read_turn_events(&mut ws).await;
    assert_eq!(t3.last().unwrap()["response"]["model"], "gpt-4o");

    ws.close(None).await.unwrap();
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn ws_nested_response_payload_streams_and_warms_up() {
    let server = MockServer::builder()
        .bind("127.0.0.1:0")
        .start()
        .await
        .unwrap();
    let mut ws = connect_ws(&server, &[]).await;

    // 1. Nested `response: { ... }` warm-up (`generate: false`, `store: false`).
    send_json(
        &mut ws,
        &json!({
            "type": "response.create",
            "response": {
                "model": "gpt-4.1",
                "instructions": "Nested system prompt",
                "input": [],
                "generate": false,
                "store": false
            }
        }),
    )
    .await;
    let warmup = read_turn_events(&mut ws).await;
    let warmup_done = warmup.last().unwrap();
    assert_eq!(warmup_done["type"], "response.completed");
    assert_eq!(warmup_done["response"]["model"], "gpt-4.1");
    assert_eq!(warmup_done["response"]["output"], json!([]));
    assert!(
        warmup_done["response"]["usage"]["input_tokens"]
            .as_u64()
            .unwrap()
            > 0
    );
    let warmup_id = warmup_done["response"]["id"].as_str().unwrap().to_string();

    // 2. Nested `response: { ... }` overrides top-level fallback fields and streams tool call.
    send_json(
        &mut ws,
        &json!({
            "type": "response.create",
            "model": "top-level-fallback-should-lose",
            "instructions": "top-level instructions retained when nested is null",
            "response": {
                "model": "gpt-4o",
                "instructions": null,
                "previous_response_id": warmup_id,
                "input": [{
                    "type": "message",
                    "role": "user",
                    "content": [{"type": "input_text", "text": "Inspect repo"}]
                }],
                "tools": [{"type": "function", "name": "grep_repo", "parameters": {"type": "object"}}]
            }
        }),
    )
    .await;
    let turn2 = read_turn_events(&mut ws).await;
    let done2 = turn2.last().unwrap();
    assert_eq!(done2["type"], "response.completed");
    assert_eq!(done2["response"]["model"], "gpt-4o");
    assert_eq!(done2["response"]["previous_response_id"], warmup_id);
    assert_eq!(done2["response"]["output"][0]["type"], "function_call");
    assert_eq!(done2["response"]["output"][0]["name"], "grep_repo");

    ws.close(None).await.unwrap();
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn ws_high_concurrency_and_zero_task_leaks() {
    let server = MockServer::builder()
        .bind("127.0.0.1:0")
        .start()
        .await
        .unwrap();

    // 1. 50 concurrent WebSocket sockets executing 3 turns each.
    let mut handles = Vec::with_capacity(50);
    for worker_idx in 0..50usize {
        let addr = server.addr();
        handles.push(tokio::spawn(async move {
            let mut req = format!("ws://{addr}/v1/responses")
                .into_client_request()
                .unwrap();
            req.headers_mut()
                .insert("X-Vidai-Chaos-Trickle", "1".parse().unwrap());
            let (mut ws, resp) = connect_async(req).await.unwrap();
            assert_eq!(resp.status(), StatusCode::SWITCHING_PROTOCOLS);

            let mut prev_id: Option<String> = None;
            for turn_idx in 0..3usize {
                let mut payload = json!({
                    "type": "response.create",
                    "model": "gpt-4o-mini",
                    "input": format!("worker-{worker_idx}-turn-{turn_idx}")
                });
                if let Some(id) = &prev_id {
                    payload["previous_response_id"] = Value::String(id.clone());
                }
                send_json(&mut ws, &payload).await;
                let events = read_turn_events(&mut ws).await;
                let done = events.last().unwrap();
                assert_eq!(done["type"], "response.completed");
                prev_id = Some(done["response"]["id"].as_str().unwrap().to_string());
            }
            ws.close(None).await.unwrap();
        }));
    }

    for h in handles {
        h.await.expect("concurrent worker task must not panic");
    }

    async fn wait_until_zero(srv: &MockServer) -> bool {
        for _ in 0..100 {
            if srv.active_ws_connections() == 0 {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        false
    }
    assert!(
        wait_until_zero(&server).await,
        "expected 0 leaked tasks after 50 concurrent clients, got {}",
        server.active_ws_connections()
    );

    // 2. 30 rapid connect/disconnect cycles (mix of clean Close and abrupt drop) leave 0 leaked tasks.
    for i in 0..30usize {
        let mut ws = connect_ws(&server, &[("X-Vidai-Chaos-Trickle", "1")]).await;
        send_json(
            &mut ws,
            &json!({"type": "response.create", "model": "gpt-4o-mini", "input": format!("cycle-{i}")}),
        )
        .await;
        if i % 2 == 0 {
            let _ = read_turn_events(&mut ws).await;
            ws.close(None).await.unwrap();
        } else {
            let _ = ws.next().await;
            drop(ws);
        }
    }

    assert!(
        wait_until_zero(&server).await,
        "expected 0 leaked tasks after connect/disconnect cycles, got {}",
        server.active_ws_connections()
    );

    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn ws_client_compatibility_deflate_rejected_and_fragmented_frames_reassembled() {
    use tokio_tungstenite::tungstenite::protocol::frame::{
        coding::{Data, OpCode},
        Frame,
    };

    let server = MockServer::builder()
        .bind("127.0.0.1:0")
        .start()
        .await
        .unwrap();

    // 1. Client offering permessage-deflate gets 101 without Sec-WebSocket-Extensions and
    //    completes a full turn cleanly.
    let mut req = format!("ws://{}/v1/responses", server.addr())
        .into_client_request()
        .unwrap();
    req.headers_mut().insert(
        "Sec-WebSocket-Extensions",
        "permessage-deflate; client_max_window_bits"
            .parse()
            .unwrap(),
    );
    let (mut ws_deflate, resp) = connect_async(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::SWITCHING_PROTOCOLS);
    assert!(resp.headers().get("sec-websocket-extensions").is_none());

    send_json(
        &mut ws_deflate,
        &json!({"type": "response.create", "model": "gpt-4o-mini", "input": "No deflate turn"}),
    )
    .await;
    let deflate_turn = read_turn_events(&mut ws_deflate).await;
    assert_eq!(deflate_turn.last().unwrap()["type"], "response.completed");
    ws_deflate.close(None).await.unwrap();

    // 2. Fragmented WebSocket client message split across continuation frames is reassembled.
    let mut ws_frag = connect_ws(&server, &[]).await;
    let full = json!({
        "type": "response.create",
        "model": "gpt-4o-mini",
        "input": "Reassembled across three WebSocket frames"
    })
    .to_string();
    let bytes = full.as_bytes();
    let split1 = bytes.len() / 3;
    let split2 = (bytes.len() * 2) / 3;

    ws_frag
        .send(Message::Frame(Frame::message(
            bytes[..split1].to_vec(),
            OpCode::Data(Data::Text),
            false,
        )))
        .await
        .unwrap();
    ws_frag
        .send(Message::Frame(Frame::message(
            bytes[split1..split2].to_vec(),
            OpCode::Data(Data::Continue),
            false,
        )))
        .await
        .unwrap();
    ws_frag
        .send(Message::Frame(Frame::message(
            bytes[split2..].to_vec(),
            OpCode::Data(Data::Continue),
            true,
        )))
        .await
        .unwrap();

    let frag_turn = read_turn_events(&mut ws_frag).await;
    assert_eq!(frag_turn.last().unwrap()["type"], "response.completed");
    assert_eq!(
        frag_turn.last().unwrap()["response"]["model"],
        "gpt-4o-mini"
    );

    ws_frag.close(None).await.unwrap();
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn ws_missing_warmup_template_returns_structured_error() {
    let dir = std::env::temp_dir().join(format!("vidaimock-ws-nowarm-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    write_temp_file(
        &dir,
        "providers/ws.yaml",
        r#"name: "ws-no-warmup"
matcher: "^/v1/responses$"
response_body: '{"output":[{"type":"message","content":[{"type":"output_text","text":"ok"}]}]}'
websocket:
  enabled: true
  protocol: "openai-responses"
"#,
    );

    let server = MockServer::builder()
        .bind("127.0.0.1:0")
        .config_dir(&dir)
        .isolated(true)
        .start()
        .await
        .unwrap();
    let mut ws = connect_ws(&server, &[]).await;

    send_json(
        &mut ws,
        &json!({
            "type": "response.create",
            "model": "gpt-4o",
            "input": [],
            "generate": false
        }),
    )
    .await;
    let err = read_turn_events(&mut ws).await;
    assert_eq!(err[0]["type"], "error");
    assert_eq!(err[0]["error"]["code"], "warmup_not_configured");

    ws.close(None).await.unwrap();
    server.shutdown().await.unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn ws_bundled_model_selected_scenarios_default_fail_error_echo_recall() {
    let server = MockServer::builder()
        .bind("127.0.0.1:0")
        .start()
        .await
        .unwrap();
    let mut ws = connect_ws(&server, &[]).await;

    // 1. First user turn establishes `first_user_text` (multi-byte UTF-8 + åäö) using `default` scenario.
    let anchor = "Hi 🚀世界! åäö anchor";
    send_json(
        &mut ws,
        &json!({
            "type": "response.create",
            "model": "default",
            "input": [{
                "role": "user",
                "content": [{"type": "input_text", "text": anchor}]
            }]
        }),
    )
    .await;
    let def_turn = read_turn_events(&mut ws).await;
    assert_eq!(def_turn.first().unwrap()["type"], "response.created");
    assert!(def_turn
        .iter()
        .any(|e| e["type"] == "response.output_text.delta"));
    assert_eq!(def_turn.last().unwrap()["type"], "response.completed");
    assert_eq!(def_turn.last().unwrap()["response"]["model"], "default");
    assert!(def_turn.last().unwrap()["response"]["usage"]["input_tokens"].is_number());
    assert!(def_turn.last().unwrap()["response"]["usage"]["output_tokens"].is_number());

    // 2. `error` scenario emits a standalone 429 `rate_limit_exceeded` event with zero `response.created`,
    //    and a subsequent `default` turn on the same socket succeeds normally.
    send_json(
        &mut ws,
        &json!({
            "type": "response.create",
            "model": "error",
            "input": "trigger rate limit"
        }),
    )
    .await;
    let err_turn = read_turn_events(&mut ws).await;
    assert_eq!(err_turn.len(), 1);
    assert!(!err_turn.iter().any(|e| e["type"] == "response.created"));
    assert_eq!(err_turn[0]["type"], "error");
    assert_eq!(err_turn[0]["status"], 429);
    assert_eq!(err_turn[0]["error"]["code"], "rate_limit_exceeded");

    send_json(
        &mut ws,
        &json!({
            "type": "response.create",
            "model": "default",
            "input": "recover after error"
        }),
    )
    .await;
    let after_err = read_turn_events(&mut ws).await;
    assert_eq!(after_err.last().unwrap()["type"], "response.completed");

    // 3. `fail` scenario streams opening + text deltas, finishes with `response.failed` + usage,
    //    and a subsequent `default` turn on the same socket completes normally.
    send_json(
        &mut ws,
        &json!({
            "type": "response.create",
            "model": "fail",
            "input": "trigger failure"
        }),
    )
    .await;
    let fail_turn = read_turn_events(&mut ws).await;
    let fail_types: Vec<&str> = fail_turn
        .iter()
        .filter_map(|e| e["type"].as_str())
        .collect();
    assert_eq!(fail_types[0], "response.created");
    assert!(fail_types.contains(&"response.output_text.delta"));
    assert_eq!(*fail_types.last().unwrap(), "response.failed");
    let fail_resp = fail_turn.last().unwrap();
    assert_eq!(fail_resp["response"]["status"], "failed");
    assert_eq!(fail_resp["response"]["error"]["code"], "server_error");
    assert!(fail_resp["response"]["usage"]["input_tokens"].is_number());
    assert!(fail_resp["response"]["usage"]["output_tokens"].is_number());

    send_json(
        &mut ws,
        &json!({
            "type": "response.create",
            "model": "default",
            "input": "recover after fail"
        }),
    )
    .await;
    let after_fail = read_turn_events(&mut ws).await;
    assert_eq!(after_fail.last().unwrap()["type"], "response.completed");

    // 4. `echo` scenario streams the LAST user text in 3-scalar UTF-8-safe deltas across all 3 input shapes,
    //    covering emoji, CJK, and Nordic letters (`åäö`).
    let echo_utf8 = "A🚀世B界✨!";
    for input in [
        json!(echo_utf8),
        json!([{"role": "user", "content": echo_utf8}]),
        json!([
            {"role": "user", "content": "older turn text"},
            {"role": "assistant", "content": "ignored"},
            {"type": "message", "role": "user", "content": [{"type": "input_text", "text": echo_utf8}]}
        ]),
    ] {
        send_json(
            &mut ws,
            &json!({
                "type": "response.create",
                "model": "echo",
                "input": input
            }),
        )
        .await;
        let echo_turn = read_turn_events(&mut ws).await;
        let deltas: Vec<&str> = echo_turn
            .iter()
            .filter(|e| e["type"] == "response.output_text.delta")
            .filter_map(|e| e["delta"].as_str())
            .collect();
        assert_eq!(deltas, vec!["A🚀世", "B界✨", "!"]);
        for d in &deltas {
            assert!(d.chars().count() <= 3);
        }
        let done = echo_turn.last().unwrap();
        assert_eq!(done["type"], "response.completed");
        assert_eq!(
            done["response"]["output"][0]["content"][0]["text"],
            echo_utf8
        );
    }

    let nordic = "Hej 🚀 åäö 世界!";
    send_json(
        &mut ws,
        &json!({
            "type": "response.create",
            "model": "echo",
            "input": nordic
        }),
    )
    .await;
    let nordic_turn = read_turn_events(&mut ws).await;
    let nordic_deltas: Vec<&str> = nordic_turn
        .iter()
        .filter(|e| e["type"] == "response.output_text.delta")
        .filter_map(|e| e["delta"].as_str())
        .collect();
    assert_eq!(nordic_deltas, vec!["Hej", " 🚀 ", "åäö", " 世界", "!"]);
    assert_eq!(
        nordic_turn.last().unwrap()["response"]["output"][0]["content"][0]["text"],
        nordic
    );

    // 5. `recall` scenario streams Turn 1's FIRST user text across subsequent turns in 3-char deltas.
    for noise in ["second turn noise", "third turn noise"] {
        send_json(
            &mut ws,
            &json!({
                "type": "response.create",
                "model": "recall",
                "input": noise
            }),
        )
        .await;
        let recall_turn = read_turn_events(&mut ws).await;
        let recall_deltas: Vec<&str> = recall_turn
            .iter()
            .filter(|e| e["type"] == "response.output_text.delta")
            .filter_map(|e| e["delta"].as_str())
            .collect();
        assert!(!recall_deltas.is_empty());
        for d in &recall_deltas {
            assert!(d.chars().count() <= 3);
        }
        assert_eq!(recall_deltas.concat(), anchor);
        assert_eq!(
            recall_turn.last().unwrap()["response"]["output"][0]["content"][0]["text"],
            anchor
        );
    }

    ws.close(None).await.unwrap();
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn ws_bundled_slow_scenario_paces_deltas_by_500ms_and_allows_config_override() {
    // 1. Bundled `slow` scenario emits response.created promptly, then ~500ms per delta.
    let server = MockServer::builder()
        .bind("127.0.0.1:0")
        .start()
        .await
        .unwrap();
    let mut ws = connect_ws(&server, &[]).await;

    let t_start = Instant::now();
    send_json(
        &mut ws,
        &json!({"type": "response.create", "model": "slow", "input": "Take your time"}),
    )
    .await;

    let mut delta_times = Vec::new();
    let mut created_at = None;
    loop {
        let frame = tokio::time::timeout(Duration::from_secs(3), ws.next())
            .await
            .expect("slow scenario frame timed out")
            .unwrap()
            .unwrap();
        if let Message::Text(txt) = frame {
            let v: Value = serde_json::from_str(txt.as_str()).unwrap();
            match v["type"].as_str() {
                Some("response.created") => created_at = Some(t_start.elapsed()),
                Some("response.output_text.delta") => {
                    delta_times.push(t_start.elapsed());
                    if delta_times.len() == 2 {
                        break;
                    }
                }
                _ => {}
            }
        }
    }
    assert!(
        created_at.unwrap() < Duration::from_millis(250),
        "response.created must emit immediately, got {:?}",
        created_at
    );
    let gap = delta_times[1] - delta_times[0];
    assert!(
        gap >= Duration::from_millis(400) && gap <= Duration::from_millis(1500),
        "expected ~500ms delay between slow deltas, got {gap:?}"
    );

    ws.close(None).await.unwrap();
    server.shutdown().await.unwrap();

    // 2. `--config-dir` override sets dated model name (`<model>-2026`) and per-turn input tokens
    //    declaratively inside YAML `scenarios.definitions`.
    let dir = std::env::temp_dir().join(format!("vidaimock-ws-yaml-meta-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    write_temp_file(
        &dir,
        "providers/openai_responses.yaml",
        r#"name: "openai-responses"
matcher: "^/v1/responses$"
response_template: "openai/responses.json.j2"
error_template: "openai/error.json.j2"
request_mapping:
  model: "{{ json.model | default(value='gpt-4o-mini') }}"
scenarios:
  key: "{{ json.model | default(value='') }}"
  fallback_to_provider: true
  definitions:
    default:
      response_model: "{{ model }}-2026"
      input_tokens: "142"
      output_tokens: "19"
websocket:
  enabled: true
  protocol: "openai-responses"
  warmup_template: "openai/responses_stream/warmup.j2"
stream:
  enabled: true
  frame_format: raw
  lifecycle:
    on_start:
      template_path: "openai/responses_stream/start.j2"
    on_chunk:
      template_path: "openai/responses_stream/delta.j2"
    on_stop:
      template_path: "openai/responses_stream/stop.j2"
"#,
    );

    let custom_server = MockServer::builder()
        .bind("127.0.0.1:0")
        .config_dir(&dir)
        .start()
        .await
        .unwrap();
    let mut ws2 = connect_ws(&custom_server, &[]).await;
    send_json(
        &mut ws2,
        &json!({"type": "response.create", "model": "default", "input": "meta test"}),
    )
    .await;
    let turn = read_turn_events(&mut ws2).await;
    assert_eq!(turn[0]["response"]["model"], "default-2026");
    assert_eq!(turn.last().unwrap()["response"]["model"], "default-2026");
    assert_eq!(
        turn.last().unwrap()["response"]["usage"]["input_tokens"],
        142
    );
    assert_eq!(
        turn.last().unwrap()["response"]["usage"]["output_tokens"],
        19
    );

    ws2.close(None).await.unwrap();
    custom_server.shutdown().await.unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn ws_scenario_hang_emits_initial_frames_answers_pings_and_allows_preemption() {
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
            "model": "hang",
            "input": "wait forever"
        }),
    )
    .await;

    // Receive response.created + 1 delta, then confirm stream stops without response.completed.
    let mut seen_created = false;
    let mut delta_count = 0usize;
    let deadline = Instant::now() + Duration::from_millis(350);
    while let Ok(Some(Ok(frame))) = tokio::time::timeout_at(deadline.into(), ws.next()).await {
        if let Message::Text(txt) = frame {
            let v: Value = serde_json::from_str(txt.as_str()).unwrap();
            match v["type"].as_str() {
                Some("response.created") => seen_created = true,
                Some("response.output_text.delta") => delta_count += 1,
                Some("response.completed") => {
                    panic!("hang scenario must never emit response.completed")
                }
                _ => {}
            }
        }
    }
    assert!(seen_created, "hang must emit response.created");
    assert_eq!(delta_count, 1, "hang must stop after 1 delta");

    // Socket read loop remains responsive to Ping while hung.
    ws.send(Message::Ping(b"alive".to_vec().into()))
        .await
        .unwrap();
    let pong = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            match ws.next().await {
                Some(Ok(Message::Pong(data))) => break data,
                Some(Ok(_)) => continue,
                other => panic!("unexpected frame waiting for pong: {other:?}"),
            }
        }
    })
    .await
    .expect("Ping must receive Pong while turn is hung");
    assert_eq!(pong.as_ref(), b"alive");

    // Preempt the hung turn with a new response.create (`default`) on the same socket.
    let preempt_start = Instant::now();
    send_json(
        &mut ws,
        &json!({
            "type": "response.create",
            "model": "default",
            "input": "preempt"
        }),
    )
    .await;
    let preempt_events = read_turn_events(&mut ws).await;
    assert!(
        preempt_start.elapsed() < Duration::from_secs(2),
        "preemption turn must complete promptly without queueing"
    );
    assert_eq!(
        preempt_events.last().unwrap()["type"],
        "response.completed",
        "subsequent response.create must preempt hung turn and complete"
    );

    ws.close(None).await.unwrap();
    wait_until_zero_connections(&server).await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn ws_scenario_drop_abrupt_tcp_close_without_close_frame() {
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
            "model": "drop",
            "input": "drop me"
        }),
    )
    .await;

    let mut seen_created = false;
    let mut delta_count = 0usize;
    let mut saw_close_frame = false;
    let mut saw_completed = false;
    let mut ended = false;
    let deadline = Instant::now() + Duration::from_secs(3);
    while let Ok(item) = tokio::time::timeout_at(deadline.into(), ws.next()).await {
        match item {
            Some(Ok(Message::Text(txt))) => {
                let v: Value = serde_json::from_str(txt.as_str()).unwrap();
                match v["type"].as_str() {
                    Some("response.created") => seen_created = true,
                    Some("response.output_text.delta") => delta_count += 1,
                    Some("response.completed") => saw_completed = true,
                    _ => {}
                }
            }
            Some(Ok(Message::Close(_))) => {
                saw_close_frame = true;
                break;
            }
            Some(Err(WsError::Protocol(ProtocolError::ResetWithoutClosingHandshake)))
            | Some(Err(WsError::Io(_)))
            | None => {
                ended = true;
                break;
            }
            Some(Err(other)) => panic!("unexpected WebSocket error on drop: {other:?}"),
            Some(Ok(_)) => {}
        }
    }

    assert!(
        seen_created,
        "drop must emit response.created before closing"
    );
    assert_eq!(delta_count, 1, "drop must emit 1 delta before closing");
    assert!(!saw_completed, "drop must not emit response.completed");
    assert!(
        !saw_close_frame,
        "drop must close TCP without sending WebSocket Close frame"
    );
    assert!(ended, "TCP connection must terminate");

    wait_until_zero_connections(&server).await;

    // Server remains healthy for subsequent connections.
    let mut ws2 = connect_ws(&server, &[]).await;
    send_json(
        &mut ws2,
        &json!({"type": "response.create", "model": "gpt-4o-mini", "input": "after drop"}),
    )
    .await;
    let turn2 = read_turn_events(&mut ws2).await;
    assert_eq!(turn2.last().unwrap()["type"], "response.completed");
    ws2.close(None).await.unwrap();
    server.shutdown().await.unwrap();
}

#[derive(Debug)]
struct RawWsFrame {
    fin: bool,
    opcode: u8,
    payload: Vec<u8>,
}

async fn read_raw_server_frame(stream: &mut TcpStream) -> std::io::Result<RawWsFrame> {
    use tokio::io::AsyncReadExt;

    let mut hdr = [0u8; 2];
    stream.read_exact(&mut hdr).await?;
    let fin = (hdr[0] & 0x80) != 0;
    let opcode = hdr[0] & 0x0F;
    let masked = (hdr[1] & 0x80) != 0;
    assert!(!masked, "server-to-client RFC 6455 frames must be unmasked");

    let len = match hdr[1] & 0x7F {
        n @ 0..=125 => n as usize,
        126 => {
            let mut ext = [0u8; 2];
            stream.read_exact(&mut ext).await?;
            u16::from_be_bytes(ext) as usize
        }
        127 => {
            let mut ext = [0u8; 8];
            stream.read_exact(&mut ext).await?;
            u64::from_be_bytes(ext) as usize
        }
        _ => unreachable!(),
    };
    let mut payload = vec![0u8; len];
    stream.read_exact(&mut payload).await?;
    Ok(RawWsFrame {
        fin,
        opcode,
        payload,
    })
}

async fn write_masked_client_frame(stream: &mut TcpStream, opcode: u8, fin: bool, payload: &[u8]) {
    use tokio::io::AsyncWriteExt;

    let mask = [0x12u8, 0x34, 0x56, 0x78];
    let mut out = Vec::with_capacity(payload.len() + 14);
    out.push(if fin { 0x80 | opcode } else { opcode });
    if payload.len() <= 125 {
        out.push(0x80 | (payload.len() as u8));
    } else if payload.len() <= u16::MAX as usize {
        out.push(0x80 | 126);
        out.extend_from_slice(&(payload.len() as u16).to_be_bytes());
    } else {
        out.push(0x80 | 127);
        out.extend_from_slice(&(payload.len() as u64).to_be_bytes());
    }
    out.extend_from_slice(&mask);
    for (i, &b) in payload.iter().enumerate() {
        out.push(b ^ mask[i % 4]);
    }
    stream.write_all(&out).await.unwrap();
}

#[tokio::test]
async fn ws_scenario_fragmented_wire_frames_and_client_reassembly() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let server = MockServer::builder()
        .bind("127.0.0.1:0")
        .start()
        .await
        .unwrap();

    // 1. Standard client reassembles the fragmented response.completed transparently.
    let mut ws = connect_ws(&server, &[]).await;
    send_json(
        &mut ws,
        &json!({
            "type": "response.create",
            "model": "fragmented",
            "input": "frag reassembly"
        }),
    )
    .await;
    let events = read_turn_events(&mut ws).await;
    assert_eq!(events.last().unwrap()["type"], "response.completed");
    assert_eq!(events.last().unwrap()["response"]["status"], "completed");
    ws.close(None).await.unwrap();

    // 2. Wire-level frame inspection over raw TCP proves Text(fin=false), Ping, Continue(fin=false), Continue(fin=true).
    let mut tcp = TcpStream::connect(server.addr()).await.unwrap();
    let req = format!(
        "GET /v1/responses HTTP/1.1\r\nHost: {}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n",
        server.addr()
    );
    tcp.write_all(req.as_bytes()).await.unwrap();

    let mut hdr_buf = Vec::new();
    let mut byte = [0u8; 1];
    while !hdr_buf.ends_with(b"\r\n\r\n") {
        tcp.read_exact(&mut byte).await.unwrap();
        hdr_buf.push(byte[0]);
    }
    let hdr_str = String::from_utf8_lossy(&hdr_buf);
    assert!(hdr_str.starts_with("HTTP/1.1 101 "), "got: {hdr_str}");

    let create = json!({
        "type": "response.create",
        "model": "fragmented",
        "input": "raw frames"
    })
    .to_string();
    write_masked_client_frame(&mut tcp, 0x1, true, create.as_bytes()).await;

    let mut raw_frames = Vec::new();
    let mut saw_completed_final_cont = false;
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        let frame = tokio::time::timeout(Duration::from_secs(2), read_raw_server_frame(&mut tcp))
            .await
            .unwrap()
            .unwrap();
        let is_final_cont = frame.fin && frame.opcode == 0x0;
        raw_frames.push(frame);
        if is_final_cont {
            saw_completed_final_cont = true;
            break;
        }
    }
    assert!(
        saw_completed_final_cont,
        "must receive Continue(fin=true) frame"
    );

    // Locate the fragmented sequence at the tail:
    // Text(fin=false), Ping(fin=true), Continue(fin=false), Continue(fin=true)
    let start_idx = raw_frames
        .iter()
        .position(|f| !f.fin && f.opcode == 0x1)
        .expect("must contain initial Text(fin=false) fragment frame");
    let frag_seq = &raw_frames[start_idx..];
    assert_eq!(
        frag_seq.len(),
        4,
        "expected 3 data fragments + 1 interleaved Ping, got {frag_seq:?}"
    );
    assert!(!frag_seq[0].fin && frag_seq[0].opcode == 0x1);
    assert!(frag_seq[1].fin && frag_seq[1].opcode == 0x9); // interleaved Ping control frame
    assert!(!frag_seq[2].fin && frag_seq[2].opcode == 0x0);
    assert!(frag_seq[3].fin && frag_seq[3].opcode == 0x0);

    let mut combined = Vec::new();
    combined.extend_from_slice(&frag_seq[0].payload);
    combined.extend_from_slice(&frag_seq[2].payload);
    combined.extend_from_slice(&frag_seq[3].payload);
    let completed: Value = serde_json::from_slice(&combined).unwrap();
    assert_eq!(completed["type"], "response.completed");

    write_masked_client_frame(&mut tcp, 0x8, true, &[]).await;
    wait_until_zero_connections(&server).await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn ws_scenario_split_writes_completes_turn_and_restores_normal_writes() {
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
            "model": "split",
            "input": "one byte writes"
        }),
    )
    .await;
    let split_events = read_turn_events(&mut ws).await;
    assert_eq!(split_events.first().unwrap()["type"], "response.created");
    assert_eq!(split_events.last().unwrap()["type"], "response.completed");

    // Verify normal write mode is restored for subsequent turn on same socket.
    send_json(
        &mut ws,
        &json!({
            "type": "response.create",
            "model": "gpt-4o-mini",
            "input": "normal write turn"
        }),
    )
    .await;
    let next_events = read_turn_events(&mut ws).await;
    assert_eq!(next_events.last().unwrap()["type"], "response.completed");

    ws.close(None).await.unwrap();
    wait_until_zero_connections(&server).await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn ws_handshake_failures_and_zero_leak_accounting() {
    let server = MockServer::builder()
        .bind("127.0.0.1:0")
        .start()
        .await
        .unwrap();
    let client = reqwest::Client::new();

    // 1. Pre-upgrade HTTP status injections via X-Mock-Status (including 429 & 503 Retry-After).
    for status in [401u16, 403, 429, 500, 503] {
        let mut req = format!("ws://{}/v1/responses", server.addr())
            .into_client_request()
            .unwrap();
        req.headers_mut()
            .insert("X-Mock-Status", status.to_string().parse().unwrap());
        let err = connect_async(req)
            .await
            .expect_err("error status must reject upgrade before 101");
        match err {
            WsError::Http(resp) => {
                assert_eq!(resp.status().as_u16(), status);
                if status == 429 || status == 503 {
                    assert_eq!(
                        resp.headers()
                            .get("retry-after")
                            .expect("Retry-After header required on 429/503")
                            .to_str()
                            .unwrap(),
                        "2"
                    );
                }
                let body_bytes = resp.body().as_ref().expect("HTTP error body must exist");
                let body: Value = serde_json::from_slice(body_bytes).unwrap();
                assert!(
                    body["error"]["message"].is_string(),
                    "pre-upgrade error body must match OpenAI JSON error schema: {body}"
                );
            }
            other => panic!("expected Http error for X-Mock-Status {status}, got {other:?}"),
        }
        assert_eq!(
            server.active_ws_connections(),
            0,
            "rejected upgrade (status {status}) must leave active connections at 0"
        );
    }

    // 2. Pre-upgrade scenario error via X-Vidai-Scenario: error -> 429 + Retry-After + OpenAI JSON body.
    let mut scen_req = format!("ws://{}/v1/responses", server.addr())
        .into_client_request()
        .unwrap();
    scen_req
        .headers_mut()
        .insert("X-Vidai-Scenario", "error".parse().unwrap());
    match connect_async(scen_req).await {
        Err(WsError::Http(resp)) => {
            assert_eq!(resp.status(), StatusCode::TOO_MANY_REQUESTS);
            assert_eq!(resp.headers().get("retry-after").unwrap(), "2");
            let body: Value = serde_json::from_slice(resp.body().as_ref().unwrap()).unwrap();
            assert_eq!(body["error"]["code"], "rate_limit_exceeded");
        }
        other => panic!("expected Http 429 for X-Vidai-Scenario: error, got {other:?}"),
    }
    assert_eq!(server.active_ws_connections(), 0);

    // 3. Unsupported Sec-WebSocket-Version -> 426 Upgrade Required + Sec-WebSocket-Version: 13.
    let v_resp = client
        .get(format!("{}/v1/responses", server.base_url()))
        .header("Upgrade", "websocket")
        .header("Connection", "Upgrade")
        .header("Sec-WebSocket-Version", "8")
        .header("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")
        .send()
        .await
        .unwrap();
    assert_eq!(v_resp.status(), StatusCode::UPGRADE_REQUIRED);
    assert_eq!(v_resp.headers().get("sec-websocket-version").unwrap(), "13");
    assert_eq!(server.active_ws_connections(), 0);

    // 4. Missing or invalid Sec-WebSocket-Key and malformed Upgrade/Connection -> 400 Bad Request.
    let missing_key_resp = client
        .get(format!("{}/v1/responses", server.base_url()))
        .header("Upgrade", "websocket")
        .header("Connection", "Upgrade")
        .header("Sec-WebSocket-Version", "13")
        .send()
        .await
        .unwrap();
    assert_eq!(missing_key_resp.status(), StatusCode::BAD_REQUEST);
    assert_eq!(server.active_ws_connections(), 0);

    for (hdr, val) in [
        ("Sec-WebSocket-Key", "not-16-bytes"),
        ("Upgrade", "h2c"),
        ("Connection", "close"),
    ] {
        let mut req = client.get(format!("{}/v1/responses", server.base_url()));
        req = req
            .header("Upgrade", if hdr == "Upgrade" { val } else { "websocket" })
            .header(
                "Connection",
                if hdr == "Connection" { val } else { "Upgrade" },
            )
            .header("Sec-WebSocket-Version", "13")
            .header(
                "Sec-WebSocket-Key",
                if hdr == "Sec-WebSocket-Key" {
                    val
                } else {
                    "dGhlIHNhbXBsZSBub25jZQ=="
                },
            );
        let resp = req.send().await.unwrap();
        assert_eq!(
            resp.status(),
            StatusCode::BAD_REQUEST,
            "header {hdr}={val} must yield 400"
        );
        assert_eq!(server.active_ws_connections(), 0);
    }

    // 5. Plain HTTP GET /v1/responses -> 405 Method Not Allowed, 0 active connections.
    let plain_get = client
        .get(format!("{}/v1/responses", server.base_url()))
        .send()
        .await
        .unwrap();
    assert_eq!(plain_get.status(), StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(server.active_ws_connections(), 0);

    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn ws_listener_enables_tcp_nodelay_and_queue_overflow_bounds_memory() {
    // 1. Accepted socket helper configures TCP_NODELAY = true.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let connect_fut = tokio::net::TcpStream::connect(addr);
    let accept_fut = listener.accept();
    let (client_res, accept_res) = tokio::join!(connect_fut, accept_fut);
    let _client_stream = client_res.unwrap();
    let (mut accepted_stream, _) = accept_res.unwrap();
    vidaimock::server::configure_accepted_socket(&mut accepted_stream);
    assert!(accepted_stream.nodelay().unwrap());

    // 2. Overflowing the per-socket in-flight queue emits `turn_queue_full` instead of growing unboundedly.
    let server = MockServer::builder()
        .bind("127.0.0.1:0")
        .start()
        .await
        .unwrap();
    let mut ws = connect_ws(&server, &[("X-Vidai-Chaos-Trickle", "150")]).await;

    // 1 active turn + 32 queued + 1 overflow (34 total).
    for i in 0..34usize {
        send_json(
            &mut ws,
            &json!({
                "type": "response.create",
                "model": "gpt-4o-mini",
                "input": format!("queued-{i}")
            }),
        )
        .await;
    }

    let mut saw_queue_full = false;
    let deadline = Instant::now() + Duration::from_secs(3);
    while Instant::now() < deadline {
        if let Ok(Some(Ok(Message::Text(txt)))) =
            tokio::time::timeout(Duration::from_millis(500), ws.next()).await
        {
            let v: Value = serde_json::from_str(txt.as_str()).unwrap();
            if v["type"] == "error" && v["error"]["code"] == "turn_queue_full" {
                saw_queue_full = true;
                break;
            }
        }
    }
    assert!(
        saw_queue_full,
        "exceeding MAX_PENDING_CREATES must emit `turn_queue_full` error event"
    );

    ws.close(None).await.unwrap();
    wait_until_zero_connections(&server).await;
    server.shutdown().await.unwrap();
}

async fn wait_until_zero_connections(server: &MockServer) {
    tokio::time::timeout(Duration::from_secs(3), async {
        while server.active_ws_connections() > 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("active_ws_connections() did not return to 0 cleanly");
}
