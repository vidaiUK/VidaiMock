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

use std::time::{Duration, Instant};

use futures::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio::io::AsyncReadExt;
use tokio_tungstenite::tungstenite::{error::ProtocolError, Error as WsError, Message};

use crate::common::{
    connect_ws, open_raw_ws, read_raw_server_frame, read_turn_events, send_json, start_server,
    try_decode_raw_server_frame, wait_until_zero_connections, write_masked_client_frame,
    ServerOpts, TEST_TIMEOUT,
};

#[tokio::test]
async fn ws_bundled_model_selected_scenarios_default_fail_error_echo_recall() {
    let server = start_server(ServerOpts::default()).await;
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
    wait_until_zero_connections(&server).await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn ws_bundled_slow_scenario_paces_deltas_by_500ms_and_allows_config_override() {
    // 1. Bundled `slow` scenario emits response.created before deltas, then delays >= 400ms between deltas
    //    (without flaky upper-bound latency assertions on noisy CI runners).
    let server = start_server(ServerOpts::default()).await;
    let mut ws = connect_ws(&server, &[]).await;

    let t_start = Instant::now();
    send_json(
        &mut ws,
        &json!({"type": "response.create", "model": "slow", "input": "Take your time"}),
    )
    .await;

    let mut delta_times = Vec::new();
    let mut saw_created = false;
    tokio::time::timeout(TEST_TIMEOUT, async {
        loop {
            let frame = ws.next().await.unwrap().unwrap();
            if let Message::Text(txt) = frame {
                let v: Value = serde_json::from_str(txt.as_str()).unwrap();
                match v["type"].as_str() {
                    Some("response.created") => saw_created = true,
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
    })
    .await
    .expect("timed out waiting for slow scenario deltas");
    assert!(saw_created, "slow scenario must emit response.created");
    let gap = delta_times[1] - delta_times[0];
    assert!(
        gap >= Duration::from_millis(400),
        "expected >= 400ms lower-bound delay between slow deltas, got {gap:?}"
    );

    ws.close(None).await.unwrap();
    wait_until_zero_connections(&server).await;
    server.shutdown().await.unwrap();

    // 2. Fixture config-dir override sets dated model name and per-turn tokens inside `scenarios.definitions`.
    let custom_server = start_server(ServerOpts {
        fixture: Some("ws_yaml_metadata_override"),
        ..Default::default()
    })
    .await;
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
    wait_until_zero_connections(&custom_server).await;
    custom_server.shutdown().await.unwrap();
}

#[tokio::test]
async fn ws_scenario_hang_emits_initial_frames_answers_pings_and_allows_preemption() {
    let server = start_server(ServerOpts::default()).await;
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

    // Receive opening frames through the 1st delta under a generous anti-deadlock timeout,
    // then confirm the socket stays idle without emitting `response.completed`.
    let (mut seen_created, mut delta_count) = (false, 0usize);
    tokio::time::timeout(TEST_TIMEOUT, async {
        while delta_count < 1 {
            let frame = ws
                .next()
                .await
                .expect("stream must stay open during hang")
                .expect("frame must decode cleanly");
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
    })
    .await
    .expect("timed out waiting for hang scenario initial frames");
    assert!(seen_created, "hang must emit response.created");
    assert_eq!(delta_count, 1, "hang must stop after 1 delta");

    let idle = tokio::time::timeout(Duration::from_millis(250), ws.next()).await;
    assert!(
        idle.is_err(),
        "hang scenario must remain silent after 1 delta, got {idle:?}"
    );

    // Socket read loop remains responsive to Ping while hung.
    ws.send(Message::Ping(b"alive".to_vec().into()))
        .await
        .unwrap();
    let pong = tokio::time::timeout(TEST_TIMEOUT, async {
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
    let server = start_server(ServerOpts::default()).await;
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
    tokio::time::timeout(TEST_TIMEOUT, async {
        while let Some(item) = ws.next().await {
            match item {
                Ok(Message::Text(txt)) => {
                    let v: Value = serde_json::from_str(txt.as_str()).unwrap();
                    match v["type"].as_str() {
                        Some("response.created") => seen_created = true,
                        Some("response.output_text.delta") => delta_count += 1,
                        Some("response.completed") => saw_completed = true,
                        _ => {}
                    }
                }
                Ok(Message::Close(_)) => {
                    saw_close_frame = true;
                    break;
                }
                Err(WsError::Protocol(ProtocolError::ResetWithoutClosingHandshake))
                | Err(WsError::Io(_)) => {
                    ended = true;
                    break;
                }
                Err(other) => panic!("unexpected WebSocket error on drop: {other:?}"),
                Ok(_) => {}
            }
        }
        if !saw_close_frame && !ended {
            ended = true;
        }
    })
    .await
    .expect("timed out waiting for drop scenario TCP reset");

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
    wait_until_zero_connections(&server).await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn ws_scenario_fragmented_wire_frames_and_client_reassembly() {
    let server = start_server(ServerOpts::default()).await;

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
    let mut tcp = open_raw_ws(server.addr(), &[]).await;
    let create = json!({
        "type": "response.create",
        "model": "fragmented",
        "input": "raw frames"
    })
    .to_string();
    write_masked_client_frame(&mut tcp, 0x1, true, create.as_bytes()).await;

    let raw_frames = tokio::time::timeout(TEST_TIMEOUT, async {
        let mut frames = Vec::new();
        loop {
            let frame = read_raw_server_frame(&mut tcp).await.unwrap();
            let is_final_cont = frame.fin && frame.opcode == 0x0;
            frames.push(frame);
            if is_final_cont {
                break;
            }
        }
        frames
    })
    .await
    .expect("must receive Continue(fin=true) frame");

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
    drop(tcp);
    wait_until_zero_connections(&server).await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn ws_scenario_split_writes_delivers_wire_frames_and_restores_normal_writes() {
    let server = start_server(ServerOpts::default()).await;

    // 1. Standard tokio-tungstenite client completes a `split` turn and restores normal writes.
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

    // 2. Raw TCP wire verification: read incremental TCP chunks from a `split` turn with a
    //    64 KiB read buffer (so small reads cannot come from client buffer truncation) and
    //    verify sub-frame / partial-frame wire delivery as well as full RFC 6455 reassembly.
    let mut tcp = open_raw_ws(server.addr(), &[("X-Vidai-Output-Tokens", "300")]).await;
    let create = json!({
        "type": "response.create",
        "model": "split",
        "input": "raw split wire verification"
    })
    .to_string();
    write_masked_client_frame(&mut tcp, 0x1, true, create.as_bytes()).await;

    let (events, read_sizes, partial_frame_reads, min_frame_wire_len) =
        tokio::time::timeout(TEST_TIMEOUT, async {
            let mut wire_buf = Vec::new();
            let mut events = Vec::new();
            let mut read_sizes = Vec::new();
            let mut partial_frame_reads = 0usize;
            let mut min_frame_wire_len = usize::MAX;
            let mut chunk = vec![0u8; 65536];
            loop {
                let n = tcp.read(&mut chunk).await.unwrap();
                assert!(n > 0, "unexpected EOF before response.completed");
                read_sizes.push(n);
                wire_buf.extend_from_slice(&chunk[..n]);

                let mut done = false;
                while let Some((frame, consumed)) = try_decode_raw_server_frame(&wire_buf) {
                    min_frame_wire_len = min_frame_wire_len.min(consumed);
                    wire_buf.drain(..consumed);
                    assert!(frame.fin && frame.opcode == 0x1);
                    let v: Value = serde_json::from_slice(&frame.payload).unwrap();
                    let is_completed = v["type"] == "response.completed";
                    events.push(v);
                    if is_completed {
                        done = true;
                        break;
                    }
                }
                if !done && !wire_buf.is_empty() {
                    partial_frame_reads += 1;
                }
                if done {
                    break;
                }
            }
            (events, read_sizes, partial_frame_reads, min_frame_wire_len)
        })
        .await
        .expect("timed out reading raw split wire stream");

    assert_eq!(events.first().unwrap()["type"], "response.created");
    assert_eq!(events.last().unwrap()["type"], "response.completed");
    assert!(
        read_sizes.len() > 1,
        "expected incremental multi-read delivery across split turn, got {read_sizes:?}"
    );
    assert!(
        partial_frame_reads > 0 || read_sizes.iter().any(|&sz| sz < min_frame_wire_len),
        "expected sub-frame / mid-frame TCP delivery under 1-byte split writes; \
         partial_frame_reads={partial_frame_reads}, min_frame_wire_len={min_frame_wire_len}, \
         read_sizes={read_sizes:?}"
    );

    write_masked_client_frame(&mut tcp, 0x8, true, &[]).await;
    drop(tcp);
    wait_until_zero_connections(&server).await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn ws_respects_trickle_latency() {
    let server = start_server(ServerOpts::default()).await;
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
        "expected trickle pacing lower bound across frames, elapsed={elapsed:?}"
    );

    ws.close(None).await.unwrap();
    wait_until_zero_connections(&server).await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn ws_supports_scenarios_warmup_template_and_custom_model_token_mapping() {
    let server = start_server(ServerOpts {
        fixture: Some("ws_custom_warmup_and_scenarios"),
        ..Default::default()
    })
    .await;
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

    // 3. Model-selected scenario .sse.j2 with :vidai-delay lower bound and fresh resp_ IDs on replay.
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
    let rec_id_1_start = scn_turn[0]["response"]["id"].as_str().unwrap();
    let rec_id_1_end = scn_turn[1]["response"]["id"].as_str().unwrap();
    assert!(rec_id_1_start.starts_with("resp_"));
    assert_ne!(rec_id_1_start, "resp_scn_1");
    assert_eq!(rec_id_1_start, rec_id_1_end);

    send_json(
        &mut ws,
        &json!({
            "type": "response.create",
            "model": "scn-echo",
            "input": "hello-scn-2"
        }),
    )
    .await;
    let scn_turn_2 = read_turn_events(&mut ws).await;
    assert_eq!(scn_turn_2.len(), 2);
    let rec_id_2_start = scn_turn_2[0]["response"]["id"].as_str().unwrap();
    let rec_id_2_end = scn_turn_2[1]["response"]["id"].as_str().unwrap();
    assert!(rec_id_2_start.starts_with("resp_"));
    assert_ne!(rec_id_2_start, "resp_scn_1");
    assert_eq!(rec_id_2_start, rec_id_2_end);
    assert_ne!(
        rec_id_1_end, rec_id_2_end,
        "replaying recorded scenario must mint a fresh resp_ ID per turn"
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
    wait_until_zero_connections(&server).await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn ws_turn_counter_is_one_based_and_isolated_per_socket() {
    let server = start_server(ServerOpts {
        fixture: Some("ws_turn_counter"),
        ..Default::default()
    })
    .await;

    // Socket 1 runs 3 turns -> ws_turn = 1, 2, 3 -> input_tokens = 11, 12, 13.
    let mut ws1 = connect_ws(&server, &[]).await;
    for expected_turn in 1usize..=3 {
        send_json(
            &mut ws1,
            &json!({"type": "response.create", "model": "default", "input": format!("turn {expected_turn}")}),
        )
        .await;
        let turn = read_turn_events(&mut ws1).await;
        let done = turn.last().unwrap();
        assert_eq!(done["type"], "response.completed");
        assert_eq!(done["response"]["model"], format!("turn-{expected_turn}"));
        assert_eq!(
            done["response"]["usage"]["input_tokens"],
            10 + expected_turn as u64
        );
    }

    // Independent Socket 2 starts fresh at ws_turn = 1 -> input_tokens = 11.
    let mut ws2 = connect_ws(&server, &[]).await;
    send_json(
        &mut ws2,
        &json!({"type": "response.create", "model": "default", "input": "fresh socket"}),
    )
    .await;
    let turn2 = read_turn_events(&mut ws2).await;
    assert_eq!(turn2.last().unwrap()["response"]["model"], "turn-1");
    assert_eq!(
        turn2.last().unwrap()["response"]["usage"]["input_tokens"],
        11
    );

    ws1.close(None).await.unwrap();
    ws2.close(None).await.unwrap();
    wait_until_zero_connections(&server).await;
    server.shutdown().await.unwrap();
}
