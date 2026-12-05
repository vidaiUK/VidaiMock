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

use std::time::Duration;

use futures::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio_tungstenite::{
    connect_async,
    tungstenite::{client::IntoClientRequest, http::StatusCode, Message},
};

use crate::common::{
    connect_ws, open_raw_ws, read_turn_events, send_json, start_server,
    wait_until_zero_connections, write_masked_client_frame, ServerOpts, TEST_TIMEOUT,
};

#[tokio::test]
async fn ws_sessions_are_isolated_across_concurrent_connections() {
    let server = start_server(ServerOpts::default()).await;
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
    wait_until_zero_connections(&server).await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn ws_store_true_response_chains_across_sockets() {
    let server = start_server(ServerOpts::default()).await;

    // Socket 1 creates stored normal + stored warmup responses plus an unstored response.
    let mut ws1 = connect_ws(&server, &[]).await;
    send_json(
        &mut ws1,
        &json!({
            "type": "response.create",
            "model": "gpt-4o",
            "store": true,
            "input": "Stored across sockets"
        }),
    )
    .await;
    let t1 = read_turn_events(&mut ws1).await;
    let stored_id = t1.last().unwrap()["response"]["id"]
        .as_str()
        .unwrap()
        .to_string();

    send_json(
        &mut ws1,
        &json!({
            "type": "response.create",
            "model": "gpt-4o",
            "store": true,
            "generate": false,
            "input": "Warmup stored across sockets"
        }),
    )
    .await;
    let t2 = read_turn_events(&mut ws1).await;
    let stored_warmup_id = t2.last().unwrap()["response"]["id"]
        .as_str()
        .unwrap()
        .to_string();

    send_json(
        &mut ws1,
        &json!({
            "type": "response.create",
            "model": "gpt-4o",
            "store": false,
            "input": "Ephemeral connection-only"
        }),
    )
    .await;
    let t3 = read_turn_events(&mut ws1).await;
    let ephemeral_id = t3.last().unwrap()["response"]["id"]
        .as_str()
        .unwrap()
        .to_string();

    ws1.close(None).await.unwrap();
    wait_until_zero_connections(&server).await;

    // Socket 2 chains to both store:true IDs from Socket 1, while store:false stays isolated.
    let mut ws2 = connect_ws(&server, &[]).await;
    send_json(
        &mut ws2,
        &json!({
            "type": "response.create",
            "model": "gpt-4.1",
            "previous_response_id": stored_id,
            "input": "Follow up on stored response"
        }),
    )
    .await;
    let chain1 = read_turn_events(&mut ws2).await;
    assert_eq!(chain1.last().unwrap()["type"], "response.completed");
    assert_eq!(
        chain1.last().unwrap()["response"]["previous_response_id"],
        stored_id
    );

    send_json(
        &mut ws2,
        &json!({
            "type": "response.create",
            "model": "gpt-4.1",
            "previous_response_id": stored_warmup_id,
            "input": "Follow up on stored warmup"
        }),
    )
    .await;
    let chain2 = read_turn_events(&mut ws2).await;
    assert_eq!(chain2.last().unwrap()["type"], "response.completed");
    assert_eq!(
        chain2.last().unwrap()["response"]["previous_response_id"],
        stored_warmup_id
    );

    send_json(
        &mut ws2,
        &json!({
            "type": "response.create",
            "model": "gpt-4.1",
            "previous_response_id": ephemeral_id,
            "input": "Should fail"
        }),
    )
    .await;
    let err_ephemeral = read_turn_events(&mut ws2).await;
    assert_eq!(err_ephemeral[0]["type"], "error");
    assert_eq!(
        err_ephemeral[0]["error"]["code"],
        "previous_response_not_found"
    );

    ws2.close(None).await.unwrap();
    wait_until_zero_connections(&server).await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn ws_processes_ping_immediately_during_slow_stream() {
    let server = start_server(ServerOpts::default()).await;
    // Slow enough trickle (~4s+ full turn) so Pong arrives cleanly before `response.completed`,
    // avoiding flaky upper-bound millisecond latency assertions on CI.
    let mut ws = connect_ws(&server, &[("X-Vidai-Chaos-Trickle", "350")]).await;

    send_json(
        &mut ws,
        &json!({"type": "response.create", "model": "gpt-4o-mini", "input": "Slow turn"}),
    )
    .await;

    // Wait for the opening frame, then immediately send Ping while deltas are still pacing.
    let first = tokio::time::timeout(TEST_TIMEOUT, ws.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(matches!(first, Message::Text(_)));

    ws.send(Message::Ping(b"live-ping".to_vec().into()))
        .await
        .unwrap();

    let (saw_pong, saw_completed) = tokio::time::timeout(TEST_TIMEOUT, async {
        let mut saw_pong = false;
        let mut saw_completed = false;
        while let Some(frame) = ws.next().await {
            match frame.unwrap() {
                Message::Pong(data) => {
                    assert_eq!(data.as_ref(), b"live-ping");
                    assert!(
                        !saw_completed,
                        "Pong must be processed mid-stream before response.completed"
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
        (saw_pong, saw_completed)
    })
    .await
    .expect("timed out waiting for Pong + slow stream completion");

    assert!(saw_pong, "must receive Pong during slow stream");
    assert!(saw_completed, "stream must still complete cleanly");

    ws.close(None).await.unwrap();
    wait_until_zero_connections(&server).await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn ws_close_aborts_slow_active_turn_immediately() {
    let server = start_server(ServerOpts::default()).await;
    let mut ws = connect_ws(&server, &[("X-Vidai-Chaos-Trickle", "1500")]).await;

    send_json(
        &mut ws,
        &json!({"type": "response.create", "model": "gpt-4o-mini", "input": "Abort me"}),
    )
    .await;

    // Wait for the first frame so the slow turn is actively streaming, then close.
    let first = tokio::time::timeout(TEST_TIMEOUT, ws.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(matches!(first, Message::Text(_)));

    ws.close(None).await.unwrap();
    wait_until_zero_connections(&server).await;
    tokio::time::timeout(TEST_TIMEOUT, server.shutdown())
        .await
        .expect("closing socket must abort active slow turn without deadlock")
        .unwrap();
}

#[tokio::test]
async fn ws_graceful_shutdown_closes_open_connections_promptly() {
    let server = start_server(ServerOpts::default()).await;
    let mut ws = connect_ws(&server, &[]).await;

    // Trigger graceful shutdown while a WebSocket connection is still open.
    tokio::time::timeout(TEST_TIMEOUT, server.shutdown())
        .await
        .expect("server.shutdown() must not hang with open WebSocket connections")
        .unwrap();

    // Client should observe Close or EOF cleanly.
    let next = tokio::time::timeout(TEST_TIMEOUT, ws.next())
        .await
        .expect("open WebSocket client should observe shutdown");
    assert!(
        matches!(next, None | Some(Ok(Message::Close(_))) | Some(Err(_))),
        "expected close/EOF after server shutdown, got {next:?}"
    );

    // Also verify graceful shutdown aborts an actively streaming slow turn without draining all deltas.
    let active_server = start_server(ServerOpts::default()).await;
    let mut ws_active = connect_ws(&active_server, &[("X-Vidai-Chaos-Trickle", "1500")]).await;
    send_json(
        &mut ws_active,
        &json!({"type": "response.create", "model": "gpt-4o-mini", "input": "Slow mid-shutdown"}),
    )
    .await;
    let opening = tokio::time::timeout(TEST_TIMEOUT, ws_active.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(matches!(opening, Message::Text(_)));

    tokio::time::timeout(TEST_TIMEOUT, active_server.shutdown())
        .await
        .expect("server.shutdown() must abort active streaming turns without deadlock")
        .unwrap();
}

#[tokio::test]
async fn ws_shutdown_with_stalled_client_completes_promptly_and_aborts_cleanly() {
    let server = start_server(ServerOpts::default()).await;

    // Open a raw TCP WebSocket client, trigger a large stream (`X-Vidai-Output-Tokens: 100000`),
    // and stop reading completely so server writes backpressure/stall.
    let mut tcp = open_raw_ws(server.addr(), &[("X-Vidai-Output-Tokens", "100000")]).await;

    let create = json!({
        "type": "response.create",
        "model": "gpt-4o-mini",
        "input": "saturate socket buffers"
    })
    .to_string();
    write_masked_client_frame(&mut tcp, 0x1, true, create.as_bytes()).await;

    // Let the server enter the active send loop without reading from `tcp`.
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert_eq!(server.active_ws_connections(), 1);

    tokio::time::timeout(TEST_TIMEOUT, server.shutdown())
        .await
        .expect("server.shutdown() must not hang on a stalled reader")
        .unwrap();
}

#[tokio::test]
async fn ws_response_cancel_aborts_active_turn_and_queues_fifo() {
    let server = start_server(ServerOpts::default()).await;

    // 1. response.cancel aborts active streaming turn immediately and skips response.completed.
    let mut ws = connect_ws(&server, &[("X-Vidai-Chaos-Trickle", "150")]).await;
    send_json(
        &mut ws,
        &json!({"type": "response.create", "model": "gpt-4o-mini", "input": "Cancel this"}),
    )
    .await;
    let first = tokio::time::timeout(TEST_TIMEOUT, ws.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let first_json: Value = serde_json::from_str(first.into_text().unwrap().as_str()).unwrap();
    let resp_id = first_json["response"]["id"].as_str().unwrap().to_string();

    send_json(
        &mut ws,
        &json!({"type": "response.cancel", "response_id": resp_id}),
    )
    .await;

    let cancelled = read_turn_events(&mut ws).await;
    assert_eq!(cancelled.last().unwrap()["type"], "response.incomplete");

    // Follow with a new response.create; it completes cleanly on the same socket.
    send_json(
        &mut ws,
        &json!({"type": "response.create", "model": "gpt-4.1", "input": "After cancel"}),
    )
    .await;

    let events = read_turn_events(&mut ws).await;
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

    wait_until_zero_connections(&server).await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn ws_high_concurrency_and_zero_task_leaks() {
    let server = start_server(ServerOpts::default()).await;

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
    wait_until_zero_connections(&server).await;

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
            let _ = tokio::time::timeout(TEST_TIMEOUT, ws.next()).await;
            drop(ws);
        }
    }

    wait_until_zero_connections(&server).await;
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
    let server = start_server(ServerOpts::default()).await;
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

    let saw_queue_full = tokio::time::timeout(TEST_TIMEOUT, async {
        while let Some(Ok(msg)) = ws.next().await {
            if let Message::Text(txt) = msg {
                let v: Value = serde_json::from_str(txt.as_str()).unwrap();
                if v["type"] == "error" && v["error"]["code"] == "turn_queue_full" {
                    return true;
                }
            }
        }
        false
    })
    .await
    .expect("timed out waiting for `turn_queue_full` error event");
    assert!(
        saw_queue_full,
        "exceeding MAX_PENDING_CREATES must emit `turn_queue_full` error event"
    );

    ws.close(None).await.unwrap();
    wait_until_zero_connections(&server).await;
    server.shutdown().await.unwrap();
}
