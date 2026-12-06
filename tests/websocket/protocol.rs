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

use futures::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio::io::AsyncWriteExt;
use tokio_tungstenite::tungstenite::{
    protocol::frame::{
        coding::{CloseCode, Data, OpCode},
        Frame,
    },
    Error as WsError, Message,
};

use crate::common::{
    connect_ws, open_raw_ws, read_raw_server_frame, read_turn_events, send_json, start_server,
    wait_until_zero_connections, write_masked_client_frame, ServerOpts, TEST_TIMEOUT,
};

#[tokio::test]
async fn ws_single_turn_text_streaming_lifecycle() {
    let server = start_server(ServerOpts::default()).await;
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
    wait_until_zero_connections(&server).await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn ws_multi_turn_continuation_with_previous_response_id() {
    let server = start_server(ServerOpts::default()).await;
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
    wait_until_zero_connections(&server).await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn ws_agentic_tool_call_loop_terminates_on_function_call_output() {
    let server = start_server(ServerOpts::default()).await;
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
    wait_until_zero_connections(&server).await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn ws_warmup_turn_caches_state_without_output_and_chains_followup() {
    let server = start_server(ServerOpts::default()).await;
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

    // Follow-up turn referencing the warmup id explicitly passes `model` and `tools`.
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
    wait_until_zero_connections(&server).await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn ws_missing_warmup_template_returns_structured_error() {
    let server = start_server(ServerOpts {
        fixture: Some("ws_no_warmup_template"),
        isolated: true,
        ..Default::default()
    })
    .await;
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
    wait_until_zero_connections(&server).await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn ws_error_frames_and_client_fragmented_input_reassembly() {
    let server = start_server(ServerOpts::default()).await;
    let mut ws = connect_ws(&server, &[]).await;

    // 1. Malformed JSON and unknown previous_response_id return structured `error` frames.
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
    let err2 = read_turn_events(&mut ws).await;
    assert_eq!(err2.len(), 1);
    assert_eq!(err2[0]["type"], "error");
    assert_eq!(err2[0]["error"]["code"], "previous_response_not_found");

    // Socket remains healthy across Ping/Pong and subsequent turns.
    ws.send(Message::Ping(b"hb".to_vec().into())).await.unwrap();
    let got_pong = tokio::time::timeout(TEST_TIMEOUT, async {
        while let Some(Ok(frame)) = ws.next().await {
            if let Message::Pong(data) = frame {
                assert_eq!(data.as_ref(), b"hb");
                return true;
            }
        }
        false
    })
    .await
    .unwrap();
    assert!(got_pong, "server should reply to Ping with Pong");

    // 2. Fragmented WebSocket client message split across continuation frames is reassembled.
    let full = json!({
        "type": "response.create",
        "model": "gpt-4o-mini",
        "input": "Reassembled across three WebSocket frames"
    })
    .to_string();
    let bytes = full.as_bytes();
    let split1 = bytes.len() / 3;
    let split2 = (bytes.len() * 2) / 3;

    ws.send(Message::Frame(Frame::message(
        bytes[..split1].to_vec(),
        OpCode::Data(Data::Text),
        false,
    )))
    .await
    .unwrap();
    ws.send(Message::Frame(Frame::message(
        bytes[split1..split2].to_vec(),
        OpCode::Data(Data::Continue),
        false,
    )))
    .await
    .unwrap();
    ws.send(Message::Frame(Frame::message(
        bytes[split2..].to_vec(),
        OpCode::Data(Data::Continue),
        true,
    )))
    .await
    .unwrap();

    let frag_turn = read_turn_events(&mut ws).await;
    assert_eq!(frag_turn.last().unwrap()["type"], "response.completed");
    assert_eq!(
        frag_turn.last().unwrap()["response"]["model"],
        "gpt-4o-mini"
    );

    ws.close(None).await.unwrap();
    wait_until_zero_connections(&server).await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn ws_bounded_turn_retention_preserves_first_user_text_and_parses_all_input_shapes() {
    let server = start_server(ServerOpts {
        fixture: Some("ws_bounded_turns"),
        ..Default::default()
    })
    .await;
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

    // Verify all 3 input shapes stream through default bundled responses templates.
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
    wait_until_zero_connections(&server).await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn ws_ignores_unknown_messages_and_cancels_cleanly_between_turns() {
    let server = start_server(ServerOpts::default()).await;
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
    let opening = tokio::time::timeout(TEST_TIMEOUT, ws.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let opening_v: Value = serde_json::from_str(opening.into_text().unwrap().as_str()).unwrap();
    assert_eq!(opening_v["type"], "response.created");
    send_json(&mut ws, &json!({"type": "response.cancel"})).await;
    let cancelled = read_turn_events(&mut ws).await;
    assert_eq!(cancelled.last().unwrap()["type"], "response.incomplete");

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
    wait_until_zero_connections(&server).await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn ws_cancel_emits_rendered_cancel_template_and_preserves_socket() {
    let server = start_server(ServerOpts::default()).await;
    let mut ws = connect_ws(&server, &[("X-Vidai-Chaos-Trickle", "200")]).await;

    // Start Turn 1, wait for response.created, then send response.cancel.
    send_json(
        &mut ws,
        &json!({
            "type": "response.create",
            "model": "gpt-4.1",
            "input": "Cancel me mid stream"
        }),
    )
    .await;
    let first = tokio::time::timeout(TEST_TIMEOUT, ws.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let first_v: Value = serde_json::from_str(first.into_text().unwrap().as_str()).unwrap();
    assert_eq!(first_v["type"], "response.created");
    let resp_id = first_v["response"]["id"].as_str().unwrap().to_string();

    send_json(
        &mut ws,
        &json!({"type": "response.cancel", "response_id": resp_id}),
    )
    .await;

    // Terminal event rendered via `websocket.cancel_template` unblocks read_turn_events cleanly.
    let cancel_tail = read_turn_events(&mut ws).await;
    let terminal = cancel_tail.last().unwrap();
    assert_eq!(terminal["type"], "response.incomplete");
    assert_eq!(terminal["response"]["id"], resp_id);
    assert_eq!(terminal["response"]["model"], "gpt-4.1");
    assert_eq!(terminal["response"]["status"], "cancelled");
    assert_eq!(
        terminal["response"]["incomplete_details"]["reason"],
        "client_cancel"
    );
    let cancel_usage = &terminal["response"]["usage"];
    let in_tok = cancel_usage["input_tokens"]
        .as_u64()
        .expect("cancel event usage.input_tokens required");
    let out_tok = cancel_usage["output_tokens"]
        .as_u64()
        .expect("cancel event usage.output_tokens required");
    assert!(in_tok > 0);
    assert_eq!(cancel_usage["total_tokens"], in_tok + out_tok);
    assert!(cancel_usage["input_tokens_details"]["cached_tokens"].is_u64());
    assert!(cancel_usage["output_tokens_details"]["reasoning_tokens"].is_u64());
    assert!(
        cancel_tail
            .iter()
            .all(|e| e["type"] != "response.completed"),
        "cancelled turn must not emit response.completed"
    );

    // Between-turn response.cancel stays a safe no-op with no extra frames.
    send_json(&mut ws, &json!({"type": "response.cancel"})).await;

    // Follow-up turn starts cleanly with response.created and finishes with response.completed.
    send_json(
        &mut ws,
        &json!({
            "type": "response.create",
            "model": "gpt-4o",
            "input": "After cancel turn"
        }),
    )
    .await;
    let followup = read_turn_events(&mut ws).await;
    assert_eq!(followup[0]["type"], "response.created");
    assert_eq!(followup.last().unwrap()["type"], "response.completed");
    assert_eq!(followup.last().unwrap()["response"]["model"], "gpt-4o");

    ws.close(None).await.unwrap();
    wait_until_zero_connections(&server).await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn ws_previous_response_id_does_not_inherit_instructions() {
    let server = start_server(ServerOpts {
        fixture: Some("ws_no_inherit_instructions"),
        ..Default::default()
    })
    .await;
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
    wait_until_zero_connections(&server).await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn ws_previous_response_id_does_not_inherit_tools() {
    let server = start_server(ServerOpts::default()).await;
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
    wait_until_zero_connections(&server).await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn ws_previous_response_id_does_not_inherit_model() {
    let server = start_server(ServerOpts::default()).await;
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
    wait_until_zero_connections(&server).await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn ws_nested_response_payload_streams_and_warms_up() {
    let server = start_server(ServerOpts::default()).await;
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
    wait_until_zero_connections(&server).await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn ws_respects_max_body_mb_message_limit() {
    let server = start_server(ServerOpts {
        max_body_mb: Some(1),
        ..Default::default()
    })
    .await;
    let mut ws = connect_ws(&server, &[]).await;

    // 2 MiB message exceeds max_body_mb(1); tungstenite rejects with Capacity error and closes.
    let oversized = "x".repeat(2 * 1024 * 1024);
    let _ = ws.send(Message::Text(oversized.into())).await;
    let next = tokio::time::timeout(TEST_TIMEOUT, ws.next())
        .await
        .expect("oversized message rejection should not hang");
    match &next {
        None => {}
        Some(Ok(Message::Close(frame))) => {
            if let Some(cf) = frame {
                assert_eq!(
                    cf.code,
                    CloseCode::Size,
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
    wait_until_zero_connections(&server).await;

    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn ws_max_body_mb_zero_does_not_panic_and_streams_cleanly() {
    let server = start_server(ServerOpts {
        max_body_mb: Some(0),
        ..Default::default()
    })
    .await;

    let mut ws = connect_ws(&server, &[]).await;
    send_json(
        &mut ws,
        &json!({"type": "response.create", "model": "gpt-4o-mini", "input": "max_body_mb 0"}),
    )
    .await;
    let events = read_turn_events(&mut ws).await;
    assert_eq!(events.first().unwrap()["type"], "response.created");
    assert_eq!(events.last().unwrap()["type"], "response.completed");

    ws.close(None).await.unwrap();
    wait_until_zero_connections(&server).await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn ws_close_codes_1009_1007_and_1002() {
    let server = start_server(ServerOpts {
        max_body_mb: Some(1),
        ..Default::default()
    })
    .await;

    // 1. Oversized message -> Close(1009 Size)
    let mut ws_big = connect_ws(&server, &[]).await;
    let oversized = "x".repeat(2 * 1024 * 1024);
    let _ = ws_big.send(Message::Text(oversized.into())).await;
    let close_msg = tokio::time::timeout(TEST_TIMEOUT, async {
        loop {
            match ws_big.next().await {
                Some(Ok(Message::Close(cf))) => break cf,
                Some(Ok(_)) => continue,
                other => panic!("expected Close(1009) frame for oversized msg, got {other:?}"),
            }
        }
    })
    .await
    .expect("timed out waiting for Close(1009)");
    assert_eq!(
        u16::from(close_msg.expect("CloseFrame expected").code),
        1009
    );
    drop(ws_big);
    wait_until_zero_connections(&server).await;

    // 2. Invalid UTF-8 in Text frame -> Close(1007 Invalid)
    let mut tcp_utf8 = open_raw_ws(server.addr(), &[]).await;
    write_masked_client_frame(&mut tcp_utf8, 0x1, true, &[0xFF, 0xFE, 0xFD]).await;
    let close_1007 = tokio::time::timeout(TEST_TIMEOUT, read_raw_server_frame(&mut tcp_utf8))
        .await
        .expect("timed out waiting for Close(1007)")
        .expect("expected Close frame on invalid UTF-8");
    assert_eq!(close_1007.opcode, 0x8);
    assert_eq!(
        u16::from_be_bytes([close_1007.payload[0], close_1007.payload[1]]),
        1007
    );
    drop(tcp_utf8);
    wait_until_zero_connections(&server).await;

    // 3. Protocol error (unmasked frame from client, violating RFC 6455 §5.1) -> Close(1002 Protocol)
    let mut tcp_proto = open_raw_ws(server.addr(), &[]).await;
    tcp_proto
        .write_all(&[0x81, 0x02, b'h', b'i'])
        .await
        .unwrap();
    let close_1002 = tokio::time::timeout(TEST_TIMEOUT, read_raw_server_frame(&mut tcp_proto))
        .await
        .expect("timed out waiting for Close(1002)")
        .expect("expected Close frame on protocol violation");
    assert_eq!(close_1002.opcode, 0x8);
    assert_eq!(
        u16::from_be_bytes([close_1002.payload[0], close_1002.payload[1]]),
        1002
    );
    drop(tcp_proto);
    wait_until_zero_connections(&server).await;

    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn ws_failed_or_error_chained_turn_evicts_parent_id() {
    let server = start_server(ServerOpts::default()).await;
    let mut ws = connect_ws(&server, &[]).await;

    // 1. Response.failed evicts parent response_id (even when created with store: true).
    send_json(
        &mut ws,
        &json!({
            "type": "response.create",
            "model": "gpt-4o-mini",
            "store": true,
            "input": "Parent A"
        }),
    )
    .await;
    let parent_a_turn = read_turn_events(&mut ws).await;
    let parent_a_id = parent_a_turn.last().unwrap()["response"]["id"]
        .as_str()
        .unwrap()
        .to_string();

    send_json(
        &mut ws,
        &json!({
            "type": "response.create",
            "model": "fail",
            "previous_response_id": parent_a_id,
            "input": "Child fails"
        }),
    )
    .await;
    let fail_turn = read_turn_events(&mut ws).await;
    assert_eq!(fail_turn.last().unwrap()["type"], "response.failed");

    send_json(
        &mut ws,
        &json!({
            "type": "response.create",
            "model": "gpt-4o-mini",
            "previous_response_id": parent_a_id,
            "input": "Retry against evicted parent A"
        }),
    )
    .await;
    let err_a = read_turn_events(&mut ws).await;
    assert_eq!(err_a[0]["type"], "error");
    assert_eq!(err_a[0]["error"]["code"], "previous_response_not_found");

    // 2. Standalone error event (`model: "error"`) also evicts parent response_id.
    send_json(
        &mut ws,
        &json!({
            "type": "response.create",
            "model": "gpt-4o-mini",
            "input": "Parent B"
        }),
    )
    .await;
    let parent_b_turn = read_turn_events(&mut ws).await;
    let parent_b_id = parent_b_turn.last().unwrap()["response"]["id"]
        .as_str()
        .unwrap()
        .to_string();

    send_json(
        &mut ws,
        &json!({
            "type": "response.create",
            "model": "error",
            "previous_response_id": parent_b_id,
            "input": "Child hits error"
        }),
    )
    .await;
    let error_turn = read_turn_events(&mut ws).await;
    assert_eq!(error_turn[0]["type"], "error");
    assert_eq!(error_turn[0]["error"]["code"], "rate_limit_exceeded");

    send_json(
        &mut ws,
        &json!({
            "type": "response.create",
            "model": "gpt-4o-mini",
            "previous_response_id": parent_b_id,
            "input": "Retry against evicted parent B"
        }),
    )
    .await;
    let err_b = read_turn_events(&mut ws).await;
    assert_eq!(err_b[0]["type"], "error");
    assert_eq!(err_b[0]["error"]["code"], "previous_response_not_found");

    ws.close(None).await.unwrap();
    wait_until_zero_connections(&server).await;
    server.shutdown().await.unwrap();
}
