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
 * VidaiMock: WebSocket transport and OpenAI Responses API WebSocket mode.
 */

use std::collections::HashMap;
use std::sync::Arc;

use axum::{
    extract::{
        ws::{Message, WebSocket, WebSocketUpgrade},
        FromRequestParts,
    },
    http::{request::Parts, HeaderMap, HeaderName, Method, StatusCode},
    response::{IntoResponse, Response},
};
use rand::Rng;
use serde_json::Value;
use tokio::time::{sleep, Duration};

use crate::handlers::{
    apply_latency, apply_request_mapping, apply_response_headers, chunk_response_content,
    headers_to_map, path_segments_of, render_error_response, render_inline, render_path,
    render_provider_body, request_model, resolve_status_code, roll_chaos, AppState, ChaosOutcome,
};
use crate::provider::{ProviderConfig, StreamEvent};
use crate::replacer::Replacer;

const WARMUP_TEMPLATE: &str = "openai/responses_stream/warmup.j2";

/// Returns `true` when the request targets a WebSocket-enabled provider and
/// either requests an HTTP upgrade or uses `GET`/`CONNECT`.
pub(crate) fn should_handle_websocket(
    provider: &ProviderConfig,
    method: &Method,
    headers: &HeaderMap,
) -> bool {
    let enabled = provider.websocket.as_ref().is_some_and(|w| w.enabled);
    if !enabled {
        return false;
    }
    is_upgrade_request(headers) || *method == Method::GET || *method == Method::CONNECT
}

fn is_upgrade_request(headers: &HeaderMap) -> bool {
    headers
        .get(axum::http::header::UPGRADE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.eq_ignore_ascii_case("websocket"))
}

/// Validates pre-upgrade overrides (`X-Mock-Status`, `?chaos_status=`, chaos)
/// and upgrades the connection when status < 400.
pub(crate) async fn handle_upgrade(
    state: Arc<AppState>,
    provider: ProviderConfig,
    mut parts: Parts,
    path: &str,
    query_params: HashMap<String, String>,
) -> Response {
    if let Some(beta) = parts
        .headers
        .get("openai-beta")
        .and_then(|v| v.to_str().ok())
    {
        tracing::debug!(provider = %provider.name, openai_beta = %beta, "WebSocket OpenAI-Beta header");
    }

    let header_map = headers_to_map(&parts.headers);
    let path_segments = path_segments_of(path);
    let empty_json = serde_json::json!({});
    let mut ctx = Replacer::build_context(
        Some(&empty_json),
        &header_map,
        &query_params,
        &path_segments,
        &provider.name,
    );
    ctx.insert("method", parts.method.as_str());

    apply_latency(&state.config, &parts.headers).await;

    let chaos = roll_chaos(&state.config, &parts.headers);
    if let ChaosOutcome::Malformed = chaos {
        let mut resp = Response::new(axum::body::Body::from(
            "This is not valid JSON { missing_brace",
        ));
        *resp.status_mut() = StatusCode::OK;
        return resp;
    }

    let (status, _) = resolve_status_code(
        chaos,
        &parts.headers,
        &query_params,
        provider.status_code.as_deref(),
        &ctx,
        &state,
    );
    if status.is_client_error() || status.is_server_error() {
        return render_error_response(&state, &provider, status, &mut ctx);
    }

    let ws = match WebSocketUpgrade::from_request_parts(&mut parts, &()).await {
        Ok(ws) => ws,
        Err(rejection) => return rejection.into_response(),
    };

    let upgrade_headers = parts.headers;
    let provider_for_headers = provider.clone();
    let state_for_ws = state.clone();
    let mut resp = ws.on_upgrade(move |socket| {
        run_socket(
            socket,
            state_for_ws,
            provider,
            upgrade_headers,
            query_params,
            path_segments,
        )
    });

    // Apply provider headers except hop-by-hop WebSocket handshake headers.
    ctx.insert("status_code", &StatusCode::SWITCHING_PROTOCOLS.as_u16());
    apply_non_hop_headers(resp.headers_mut(), &provider_for_headers, &ctx, &state);
    resp
}

fn apply_non_hop_headers(
    target: &mut HeaderMap,
    provider: &ProviderConfig,
    ctx: &tera::Context,
    state: &AppState,
) {
    let mut rendered = HeaderMap::new();
    apply_response_headers(&mut rendered, provider, &state.registry, ctx);
    for (name, value) in rendered.iter() {
        if is_ws_handshake_header(name) {
            continue;
        }
        target.insert(name.clone(), value.clone());
    }
}

fn is_ws_handshake_header(name: &HeaderName) -> bool {
    let s = name.as_str();
    s.eq_ignore_ascii_case("connection")
        || s.eq_ignore_ascii_case("upgrade")
        || s.starts_with("sec-websocket-")
}

/// Connection-scoped state mapping prior `response_id` values to their context.
#[derive(Debug, Default)]
struct WsSessionState {
    turns: HashMap<String, StoredTurn>,
}

#[derive(Debug, Clone)]
struct StoredTurn {
    model: String,
    instructions: Option<Value>,
    tools: Option<Value>,
    history: Vec<Value>,
}

async fn run_socket(
    mut socket: WebSocket,
    state: Arc<AppState>,
    provider: ProviderConfig,
    upgrade_headers: HeaderMap,
    query_params: HashMap<String, String>,
    path_segments: Vec<String>,
) {
    let protocol = provider
        .websocket
        .as_ref()
        .and_then(|w| w.protocol.as_deref())
        .unwrap_or("openai-responses")
        .to_string();
    let header_map = headers_to_map(&upgrade_headers);
    let mut session = WsSessionState::default();

    while let Some(msg) = socket.recv().await {
        let msg = match msg {
            Ok(m) => m,
            Err(e) => {
                tracing::debug!(provider = %provider.name, error = %e, "WebSocket receive error");
                break;
            }
        };

        match msg {
            Message::Text(text) => {
                let payload: Value = match serde_json::from_str(text.as_str()) {
                    Ok(v) => v,
                    Err(e) => {
                        if send_ws_error(
                            &mut socket,
                            "invalid_json",
                            &format!("Malformed JSON frame: {e}"),
                            None,
                        )
                        .await
                        .is_err()
                        {
                            break;
                        }
                        continue;
                    }
                };

                let Some(event_type) = payload.get("type").and_then(Value::as_str) else {
                    if send_ws_error(
                        &mut socket,
                        "missing_event_type",
                        "Event object must include a string 'type' field.",
                        Some("type"),
                    )
                    .await
                    .is_err()
                    {
                        break;
                    }
                    continue;
                };

                let keep_going = match (protocol.as_str(), event_type) {
                    ("openai-responses", "response.create") => {
                        handle_response_create(
                            &mut socket,
                            &mut session,
                            &state,
                            &provider,
                            &payload,
                            &upgrade_headers,
                            &header_map,
                            &query_params,
                            &path_segments,
                        )
                        .await
                    }
                    (_, other) => send_ws_error(
                        &mut socket,
                        "unknown_event_type",
                        &format!("Unsupported event type '{other}'."),
                        Some("type"),
                    )
                    .await
                    .is_ok(),
                };

                if !keep_going {
                    break;
                }
            }
            Message::Binary(_) => {
                if send_ws_error(
                    &mut socket,
                    "unsupported_frame_type",
                    "Binary frames are not supported; send JSON text frames.",
                    None,
                )
                .await
                .is_err()
                {
                    break;
                }
            }
            Message::Ping(payload) => {
                if socket.send(Message::Pong(payload)).await.is_err() {
                    break;
                }
            }
            Message::Pong(_) => {}
            Message::Close(frame) => {
                let _ = socket.send(Message::Close(frame)).await;
                break;
            }
        }
    }
    // `session` drops here, releasing all connection-scoped turn state.
}

#[allow(clippy::too_many_arguments)]
async fn handle_response_create(
    socket: &mut WebSocket,
    session: &mut WsSessionState,
    state: &AppState,
    provider: &ProviderConfig,
    payload: &Value,
    upgrade_headers: &HeaderMap,
    header_map: &HashMap<String, String>,
    query_params: &HashMap<String, String>,
    path_segments: &[String],
) -> bool {
    let prev_turn = match resolve_previous_turn(socket, session, payload).await {
        Ok(t) => t,
        Err(keep_open) => return keep_open,
    };

    let effective_req = build_effective_request(payload, prev_turn.as_ref());
    let path_str = format!("/{}", path_segments.join("/"));
    let model = request_model(&effective_req, &path_str, "gpt-4o-mini");

    let mut ctx = Replacer::build_context(
        Some(&effective_req),
        header_map,
        query_params,
        path_segments,
        &model,
    );
    apply_request_mapping(provider, &state.registry, &mut ctx);

    apply_latency(&state.config, upgrade_headers).await;

    let generate = payload
        .get("generate")
        .and_then(Value::as_bool)
        .unwrap_or(true);

    let frames = if !generate {
        render_warmup_frames(state, &ctx, &effective_req, &model)
    } else {
        render_turn_frames(state, provider, &mut ctx)
    };

    let trickle_ms = resolve_ws_trickle_ms(state, upgrade_headers);
    let disconnect_pct = resolve_ws_disconnect_pct(state, upgrade_headers);

    let mut completed_response: Option<Value> = None;
    for (idx, frame_json) in frames.iter().enumerate() {
        if disconnect_pct > 0.0 && rand::rng().random_bool(disconnect_pct / 100.0) {
            return false;
        }
        if idx > 0 && trickle_ms > 0 {
            sleep(Duration::from_millis(trickle_ms)).await;
        }
        if socket
            .send(Message::Text(frame_json.clone().into()))
            .await
            .is_err()
        {
            return false;
        }
        if let Ok(parsed) = serde_json::from_str::<Value>(frame_json) {
            if parsed.get("type").and_then(Value::as_str) == Some("response.completed") {
                completed_response = parsed.get("response").cloned();
            }
        }
    }

    if let Some(resp_obj) = completed_response {
        store_completed_turn(
            session,
            prev_turn.as_ref(),
            &effective_req,
            &model,
            &resp_obj,
        );
    }

    true
}

async fn resolve_previous_turn(
    socket: &mut WebSocket,
    session: &WsSessionState,
    payload: &Value,
) -> Result<Option<StoredTurn>, bool> {
    let Some(prev_val) = payload.get("previous_response_id").filter(|v| !v.is_null()) else {
        return Ok(None);
    };
    let Some(prev_id) = prev_val.as_str().filter(|s| !s.is_empty()) else {
        let ok = send_ws_error(
            socket,
            "invalid_previous_response_id",
            "'previous_response_id' must be a non-empty string.",
            Some("previous_response_id"),
        )
        .await
        .is_ok();
        return Err(ok);
    };
    match session.turns.get(prev_id) {
        Some(turn) => Ok(Some(turn.clone())),
        None => {
            let ok = send_ws_error(
                socket,
                "previous_response_not_found",
                &format!("Previous response with id '{prev_id}' not found."),
                Some("previous_response_id"),
            )
            .await
            .is_ok();
            Err(ok)
        }
    }
}

fn build_effective_request(payload: &Value, prev: Option<&StoredTurn>) -> Value {
    let mut req = payload.clone();
    let Some(map) = req.as_object_mut() else {
        return req;
    };
    if let Some(prev) = prev {
        let missing_model = map
            .get("model")
            .and_then(Value::as_str)
            .map_or(true, str::is_empty);
        if missing_model {
            map.insert("model".to_string(), Value::String(prev.model.clone()));
        }
        if map.get("instructions").map_or(true, Value::is_null) {
            if let Some(instr) = &prev.instructions {
                map.insert("instructions".to_string(), instr.clone());
            }
        }
        if map.get("tools").map_or(true, Value::is_null) {
            if let Some(tools) = &prev.tools {
                map.insert("tools".to_string(), tools.clone());
            }
        }
    }
    req
}

fn render_warmup_frames(
    state: &AppState,
    ctx: &tera::Context,
    effective_req: &Value,
    model: &str,
) -> Vec<String> {
    if state.registry.tera.templates.contains_key(WARMUP_TEMPLATE) {
        let rendered = render_path(&state.registry, WARMUP_TEMPLATE, ctx);
        let frames = extract_sse_json_frames(&rendered);
        if !frames.is_empty() {
            return frames;
        }
    }

    // Fallback when warmup.j2 is absent (e.g., --isolated custom config dir).
    let uuid = ctx.get("uuid").and_then(Value::as_str).unwrap_or("warmup");
    let ts = ctx.get("timestamp").and_then(Value::as_i64).unwrap_or(0);
    let prev_id = effective_req
        .get("previous_response_id")
        .cloned()
        .unwrap_or(Value::Null);
    let resp_id = format!("resp_{uuid}");
    let created = serde_json::json!({
        "type": "response.created",
        "sequence_number": 0,
        "response": {
            "id": resp_id,
            "object": "response",
            "created_at": ts,
            "status": "in_progress",
            "model": model,
            "previous_response_id": prev_id,
            "output": [],
            "usage": null
        }
    });
    let in_progress = serde_json::json!({
        "type": "response.in_progress",
        "sequence_number": 1,
        "response": created["response"]
    });
    let completed = serde_json::json!({
        "type": "response.completed",
        "sequence_number": 2,
        "response": {
            "id": resp_id,
            "object": "response",
            "created_at": ts,
            "status": "completed",
            "model": model,
            "previous_response_id": prev_id,
            "output": [],
            "usage": {
                "input_tokens": 0,
                "input_tokens_details": {"cached_tokens": 0},
                "output_tokens": 0,
                "output_tokens_details": {"reasoning_tokens": 0},
                "total_tokens": 0
            }
        }
    });
    vec![
        created.to_string(),
        in_progress.to_string(),
        completed.to_string(),
    ]
}

fn render_turn_frames(
    state: &AppState,
    provider: &ProviderConfig,
    ctx: &mut tera::Context,
) -> Vec<String> {
    let full_response = render_provider_body(provider, &state.registry, ctx);
    let chunks = chunk_response_content(&full_response);

    ctx.insert("chunk_count", &chunks.len());
    let stream_text: String = chunks.iter().filter_map(|c| c.as_str()).collect();
    ctx.insert("stream_text", &stream_text);

    let lifecycle = provider.stream.as_ref().and_then(|s| s.lifecycle.as_ref());
    let stream_fmt = provider.stream.as_ref().and_then(|s| s.format.as_deref());

    let mut frames = Vec::new();
    if let Some(on_start) = lifecycle.and_then(|lc| lc.on_start.as_ref()) {
        let rendered = render_stream_event(state, on_start, ctx);
        frames.extend(extract_sse_json_frames(&rendered));
    }

    for (idx, chunk) in chunks.iter().enumerate() {
        ctx.insert("chunk", chunk);
        ctx.insert("chunk_index", &idx);

        let rendered = if let Some(on_chunk) = lifecycle.and_then(|lc| lc.on_chunk.as_ref()) {
            render_stream_event(state, on_chunk, ctx)
        } else if let Some(fmt) = stream_fmt {
            state
                .registry
                .render_str(fmt, ctx)
                .unwrap_or_else(|_| chunk.to_string())
        } else {
            chunk.to_string()
        };
        frames.extend(extract_sse_json_frames(&rendered));
    }

    if let Some(on_stop) = lifecycle.and_then(|lc| lc.on_stop.as_ref()) {
        let rendered = render_stream_event(state, on_stop, ctx);
        frames.extend(extract_sse_json_frames(&rendered));
    }

    frames
}

fn render_stream_event(state: &AppState, event: &StreamEvent, ctx: &tera::Context) -> String {
    if let Some(tmpl) = &event.template_body {
        render_inline(&state.registry, tmpl, ctx)
    } else if let Some(path) = &event.template_path {
        render_path(&state.registry, path, ctx)
    } else {
        String::new()
    }
}

/// Converts rendered SSE blocks (`event: ...\ndata: {...}\n\n`) or bare JSON
/// payloads into individual JSON frame strings, skipping `[DONE]` sentinels.
pub(crate) fn extract_sse_json_frames(rendered: &str) -> Vec<String> {
    let trimmed = rendered.trim();
    if trimmed.is_empty() {
        return Vec::new();
    }

    // Check whether the template emitted SSE `data:` lines.
    if trimmed.lines().any(|l| l.trim_start().starts_with("data:")) {
        let mut frames = Vec::new();
        for line in trimmed.lines() {
            let line = line.trim();
            if let Some(data) = line.strip_prefix("data:") {
                let payload = data.trim();
                if !payload.is_empty() && payload != "[DONE]" {
                    frames.push(payload.to_string());
                }
            }
        }
        return frames;
    }

    vec![trimmed.to_string()]
}

fn store_completed_turn(
    session: &mut WsSessionState,
    prev: Option<&StoredTurn>,
    effective_req: &Value,
    model: &str,
    resp_obj: &Value,
) {
    let Some(resp_id) = resp_obj.get("id").and_then(Value::as_str) else {
        return;
    };
    let mut history = prev.map(|p| p.history.clone()).unwrap_or_default();
    if let Some(input) = effective_req.get("input") {
        match input {
            Value::Array(items) => history.extend(items.iter().cloned()),
            Value::String(text) if !text.is_empty() => history.push(serde_json::json!({
                "type": "message",
                "role": "user",
                "content": text,
            })),
            _ => {}
        }
    }
    if let Some(output) = resp_obj.get("output").and_then(Value::as_array) {
        history.extend(output.iter().cloned());
    }

    session.turns.insert(
        resp_id.to_string(),
        StoredTurn {
            model: model.to_string(),
            instructions: effective_req
                .get("instructions")
                .filter(|v| !v.is_null())
                .cloned(),
            tools: effective_req.get("tools").filter(|v| !v.is_null()).cloned(),
            history,
        },
    );
}

fn resolve_ws_trickle_ms(state: &AppState, headers: &HeaderMap) -> u64 {
    if let Some(ms) = headers
        .get("x-vidai-chaos-trickle")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<u64>().ok())
    {
        return ms;
    }
    if state.config.chaos.trickle_ms > 0 {
        return state.config.chaos.trickle_ms;
    }
    if state.config.latency.mode == "realistic" {
        20
    } else {
        0
    }
}

fn resolve_ws_disconnect_pct(state: &AppState, headers: &HeaderMap) -> f64 {
    headers
        .get("x-vidai-chaos-disconnect")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<f64>().ok())
        .unwrap_or(state.config.chaos.disconnect_pct)
        .clamp(0.0, 100.0)
}

async fn send_ws_error(
    socket: &mut WebSocket,
    code: &str,
    message: &str,
    param: Option<&str>,
) -> Result<(), axum::Error> {
    let err = serde_json::json!({
        "type": "error",
        "status": 400,
        "error": {
            "type": "invalid_request_error",
            "code": code,
            "message": message,
            "param": param,
        }
    });
    socket.send(Message::Text(err.to_string().into())).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extracts_multiple_sse_events_into_json_frames() {
        let raw = "\
event: response.created
data: {\"type\":\"response.created\",\"sequence_number\":0}

event: response.in_progress
data: {\"type\":\"response.in_progress\",\"sequence_number\":1}

data: [DONE]
";
        let frames = extract_sse_json_frames(raw);
        assert_eq!(frames.len(), 2);
        assert!(frames[0].contains("\"response.created\""));
        assert!(frames[1].contains("\"response.in_progress\""));
    }

    #[test]
    fn effective_request_inherits_previous_turn_context() {
        let prev = StoredTurn {
            model: "gpt-4o".to_string(),
            instructions: Some(Value::String("Be brief.".to_string())),
            tools: Some(serde_json::json!([{"type": "function", "name": "shell"}])),
            history: vec![],
        };
        let req = serde_json::json!({
            "type": "response.create",
            "previous_response_id": "resp_1",
            "input": [{"type": "function_call_output", "call_id": "c1", "output": "ok"}]
        });
        let merged = build_effective_request(&req, Some(&prev));
        assert_eq!(merged["model"], "gpt-4o");
        assert_eq!(merged["instructions"], "Be brief.");
        assert_eq!(merged["tools"][0]["name"], "shell");
    }
}
