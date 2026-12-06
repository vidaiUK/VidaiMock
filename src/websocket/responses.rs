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
 * VidaiMock: OpenAI Responses API WebSocket protocol implementation.
 */

use std::borrow::Cow;
use std::collections::VecDeque;
use std::pin::Pin;
use std::sync::Arc;

use axum::http::StatusCode;
use futures::{future::BoxFuture, stream, Stream, StreamExt};
use serde::Deserialize;
use serde_json::Value;
use tokio::time::sleep;
use uuid::Uuid;

use super::protocol::{
    ClosePlan, CloseSpec, WsAction, WsContext, WsInbound, WsOutbound, WsProtocol,
};
use crate::handlers::{
    apply_latency, apply_request_mapping, prepare_provider_stream, render_error_parts, render_path,
    render_provider_body, request_model, resolve_status_code, roll_chaos, AppState, BoundedIdSet,
    ChaosOutcome, RawTick, SharedResponseStore, StreamPlan,
};
use crate::scenario::{Directive, ScenarioPlan};

/// Maximum number of completed `response_id` values retained per WebSocket connection.
pub(crate) const MAX_STORED_TURNS: usize = 64;

/// Maximum byte length retained for `first_user_text` per WebSocket connection.
pub(crate) const MAX_FIRST_USER_TEXT_BYTES: usize = 4096;

/// Maximum queued `response.create` turns buffered while an active turn is streaming.
pub(crate) const MAX_PENDING_CREATES: usize = 32;

/// Maximum queued immediate control/error frames per WebSocket connection.
pub(crate) const MAX_IMMEDIATE_OUTBOUND: usize = 64;

type TurnStream = Pin<Box<dyn Stream<Item = TurnItem> + Send>>;

#[derive(Debug, Clone)]
enum TurnItem {
    Text(String),
    FragmentedText {
        payload: String,
        fragments: usize,
    },
    SetWriteChunkLimit(Option<usize>),
    /// Stop emitting frames without completing or closing the socket.
    Hang,
    /// Send a ping frame and carry on.
    Ping,
    Close(Option<CloseSpec>),
    DropAbrupt,
}

struct ActiveTurn {
    response_id: Option<String>,
    completed_response_id: Option<String>,
    failed: bool,
    deltas_emitted: usize,
    persist_shared: bool,
    model: String,
    ws_turn: usize,
    previous_response_id: Option<String>,
    stream: TurnStream,
}

#[derive(Debug, Clone)]
struct HungTurn {
    response_id: Option<String>,
    deltas_emitted: usize,
    model: String,
    ws_turn: usize,
    previous_response_id: Option<String>,
}

#[derive(Default)]
enum ActiveTurnState {
    #[default]
    Idle,
    Streaming(Box<ActiveTurn>),
    /// The previous turn intentionally stopped emitting frames without completing or closing;
    /// the socket remains readable and subsequent `response.create` turns start immediately
    /// instead of queueing behind it forever.
    Hung(HungTurn),
}

/// OpenAI Responses WebSocket protocol (`response.create`, `response.cancel`,
/// `previous_response_id`, `generate: false` warmup, and tool-loop termination).
#[derive(Default)]
pub(crate) struct OpenAiResponsesProtocol {
    session: WsSessionState,
    turn_state: ActiveTurnState,
    pending_creates: VecDeque<Value>,
    immediate_outbound: VecDeque<WsOutbound>,
    write_limit_active: bool,
}

/// Connection-scoped state tracking bounded valid `response_id` values,
/// lazily tracked connection-evicted shared parent IDs (from failed chained turns),
/// 1-based turn count, and `first_user_text`.
#[derive(Debug)]
struct WsSessionState {
    turns: BoundedIdSet,
    evicted: Option<BoundedIdSet>,
    first_user_text: Option<String>,
    turn_count: usize,
}

impl Default for WsSessionState {
    fn default() -> Self {
        Self {
            turns: BoundedIdSet::with_capacity(MAX_STORED_TURNS),
            evicted: None,
            first_user_text: None,
            turn_count: 0,
        }
    }
}

impl WsSessionState {
    fn next_turn_number(&mut self) -> usize {
        self.turn_count = self.turn_count.saturating_add(1);
        self.turn_count
    }

    fn is_available(&self, shared: &SharedResponseStore, resp_id: &str) -> bool {
        if self.evicted.as_ref().is_some_and(|e| e.contains(resp_id)) {
            return false;
        }
        self.turns.contains(resp_id) || shared.contains(resp_id)
    }

    fn record_turn(&mut self, resp_id: &str) {
        if let Some(evicted) = &mut self.evicted {
            evicted.remove(resp_id);
        }
        self.turns.insert(resp_id);
    }

    fn evict_turn(&mut self, shared: &SharedResponseStore, resp_id: &str) {
        self.turns.remove(resp_id);
        if shared.contains(resp_id) {
            self.evicted
                .get_or_insert_with(|| BoundedIdSet::with_capacity(MAX_STORED_TURNS))
                .insert(resp_id);
        }
    }

    fn maybe_record_first_user_text(&mut self, effective_req: &Value) {
        if self.first_user_text.is_some() {
            return;
        }
        if let Some(input) = effective_req.get("input") {
            if let Some(text) = crate::replacer::extract_first_user_text(input) {
                self.first_user_text = Some(truncate_utf8(&text, MAX_FIRST_USER_TEXT_BYTES));
            }
        }
    }
}

impl WsProtocol for OpenAiResponsesProtocol {
    fn on_open<'a>(&'a mut self, _ctx: &'a WsContext) -> BoxFuture<'a, Vec<WsOutbound>> {
        Box::pin(async { Vec::new() })
    }

    fn on_message<'a>(&'a mut self, msg: WsInbound, ctx: &'a WsContext) -> BoxFuture<'a, WsAction> {
        Box::pin(async move {
            match msg {
                WsInbound::Binary(bytes) => {
                    self.push_immediate_outbound(WsOutbound::Text(ws_error_json(
                        "unsupported_frame_type",
                        &format!(
                            "Binary frames ({} bytes) are not supported; send JSON text frames.",
                            bytes.len()
                        ),
                        None,
                    )))
                }
                WsInbound::Text(text) => self.handle_text_message(&text, ctx),
            }
        })
    }

    fn next_outbound<'a>(&'a mut self, ctx: &'a WsContext) -> BoxFuture<'a, Option<WsOutbound>> {
        Box::pin(async move {
            loop {
                if let Some(msg) = self.immediate_outbound.pop_front() {
                    return Some(msg);
                }

                match &mut self.turn_state {
                    ActiveTurnState::Idle | ActiveTurnState::Hung(_) => {
                        if let Some(next_payload) = self.pending_creates.pop_front() {
                            self.start_turn(next_payload, ctx);
                            continue;
                        }
                        std::future::pending::<()>().await;
                        unreachable!();
                    }
                    ActiveTurnState::Streaming(turn) => match turn.stream.next().await {
                        Some(TurnItem::Text(text)) => {
                            if let Some(parent_id) = observe_turn_frame(turn, &text) {
                                self.session
                                    .evict_turn(&ctx.state.shared_responses, &parent_id);
                            }
                            return Some(WsOutbound::Text(text));
                        }
                        Some(TurnItem::FragmentedText { payload, fragments }) => {
                            if let Some(parent_id) = observe_turn_frame(turn, &payload) {
                                self.session
                                    .evict_turn(&ctx.state.shared_responses, &parent_id);
                            }
                            return Some(WsOutbound::FragmentedText { payload, fragments });
                        }
                        Some(TurnItem::SetWriteChunkLimit(limit)) => {
                            self.write_limit_active = limit.is_some();
                            return Some(WsOutbound::SetWriteChunkLimit(limit));
                        }
                        Some(TurnItem::Hang) => {
                            let hung = if let ActiveTurnState::Streaming(active) =
                                std::mem::replace(&mut self.turn_state, ActiveTurnState::Idle)
                            {
                                HungTurn {
                                    response_id: active.response_id,
                                    deltas_emitted: active.deltas_emitted,
                                    model: active.model,
                                    ws_turn: active.ws_turn,
                                    previous_response_id: active.previous_response_id,
                                }
                            } else {
                                unreachable!()
                            };
                            self.turn_state = ActiveTurnState::Hung(hung);
                            if self.write_limit_active {
                                self.write_limit_active = false;
                                return Some(WsOutbound::SetWriteChunkLimit(None));
                            }
                            continue;
                        }
                        Some(TurnItem::Ping) => return Some(WsOutbound::Ping),
                        Some(TurnItem::Close(spec)) => {
                            self.turn_state = ActiveTurnState::Idle;
                            self.pending_creates.clear();
                            self.write_limit_active = false;
                            return Some(WsOutbound::Close(spec));
                        }
                        Some(TurnItem::DropAbrupt) => {
                            self.turn_state = ActiveTurnState::Idle;
                            self.pending_creates.clear();
                            self.write_limit_active = false;
                            return Some(WsOutbound::DropAbrupt);
                        }
                        None => {
                            if let ActiveTurnState::Streaming(finished) =
                                std::mem::replace(&mut self.turn_state, ActiveTurnState::Idle)
                            {
                                if !finished.failed {
                                    if let Some(resp_id) = finished.completed_response_id {
                                        self.session.record_turn(&resp_id);
                                        if finished.persist_shared {
                                            ctx.state.shared_responses.record(&resp_id);
                                        }
                                    }
                                }
                            }
                            if self.write_limit_active {
                                self.write_limit_active = false;
                                return Some(WsOutbound::SetWriteChunkLimit(None));
                            }
                            continue;
                        }
                    },
                }
            }
        })
    }

    fn on_cancel<'a>(&'a mut self, ctx: &'a WsContext) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            tracing::debug!(provider = %ctx.provider.name, "Aborting WebSocket turns on close/shutdown");
            self.turn_state = ActiveTurnState::Idle;
            self.pending_creates.clear();
            self.immediate_outbound.clear();
            self.write_limit_active = false;
        })
    }
}

impl OpenAiResponsesProtocol {
    fn push_immediate_outbound(&mut self, item: WsOutbound) -> WsAction {
        if !matches!(item, WsOutbound::SetWriteChunkLimit(_))
            && self.immediate_outbound.len() >= MAX_IMMEDIATE_OUTBOUND
        {
            return WsAction::Close;
        }
        self.immediate_outbound.push_back(item);
        WsAction::Continue
    }

    fn handle_text_message(&mut self, text: &str, ctx: &WsContext) -> WsAction {
        let payload: Value = match serde_json::from_str(text) {
            Ok(v) => v,
            Err(e) => {
                return self.push_immediate_outbound(WsOutbound::Text(ws_error_json(
                    "invalid_json",
                    &format!("Malformed JSON frame: {e}"),
                    None,
                )));
            }
        };

        let Some(event_type) = payload.get("type").and_then(Value::as_str) else {
            return self.push_immediate_outbound(WsOutbound::Text(ws_error_json(
                "missing_event_type",
                "Event object must include a string 'type' field.",
                Some("type"),
            )));
        };

        match event_type {
            "response.create" => match self.turn_state {
                ActiveTurnState::Streaming(_) => {
                    if self.pending_creates.len() >= MAX_PENDING_CREATES {
                        return self.push_immediate_outbound(WsOutbound::Text(ws_error_json(
                            "turn_queue_full",
                            &format!(
                                "Maximum queued response.create limit ({MAX_PENDING_CREATES}) reached."
                            ),
                            None,
                        )));
                    }
                    self.pending_creates.push_back(payload);
                    WsAction::Continue
                }
                ActiveTurnState::Idle | ActiveTurnState::Hung(_) => self.start_turn(payload, ctx),
            },
            "response.cancel" => {
                let target_id = payload.get("response_id").and_then(Value::as_str);
                let should_cancel = match &self.turn_state {
                    ActiveTurnState::Streaming(active) => {
                        target_id.is_none()
                            || active.response_id.is_none()
                            || active.response_id.as_deref() == target_id
                    }
                    ActiveTurnState::Hung(hung) => {
                        target_id.is_none()
                            || hung.response_id.is_none()
                            || hung.response_id.as_deref() == target_id
                    }
                    ActiveTurnState::Idle => false,
                };
                if should_cancel {
                    let prev_state = std::mem::replace(&mut self.turn_state, ActiveTurnState::Idle);
                    if self.write_limit_active {
                        self.write_limit_active = false;
                        if self.push_immediate_outbound(WsOutbound::SetWriteChunkLimit(None))
                            == WsAction::Close
                        {
                            return WsAction::Close;
                        }
                    }
                    let cancelled = match prev_state {
                        ActiveTurnState::Streaming(active) => Some((
                            active.response_id,
                            active.deltas_emitted,
                            active.model,
                            active.ws_turn,
                            active.previous_response_id,
                        )),
                        ActiveTurnState::Hung(hung) => Some((
                            hung.response_id,
                            hung.deltas_emitted,
                            hung.model,
                            hung.ws_turn,
                            hung.previous_response_id,
                        )),
                        ActiveTurnState::Idle => None,
                    };
                    if let Some((resp_id, deltas_emitted, model, ws_turn, prev_id)) = cancelled {
                        for item in build_cancel_outbound(
                            ctx,
                            resp_id.as_deref(),
                            deltas_emitted,
                            &model,
                            ws_turn,
                            prev_id.as_deref(),
                        ) {
                            if self.push_immediate_outbound(item) == WsAction::Close {
                                return WsAction::Close;
                            }
                        }
                    }
                }
                WsAction::Continue
            }
            other => {
                tracing::debug!(
                    provider = %ctx.provider.name,
                    event_type = %other,
                    "Ignoring unsupported WebSocket client event type"
                );
                WsAction::Continue
            }
        }
    }

    fn start_turn(&mut self, payload: Value, ctx: &WsContext) -> WsAction {
        let effective_req = normalize_create_payload(&payload);
        if let Err(err_json) = validate_previous_response_id(
            &self.session,
            &ctx.state.shared_responses,
            &effective_req,
        ) {
            return self.push_immediate_outbound(WsOutbound::Text(err_json));
        }

        self.session.maybe_record_first_user_text(&effective_req);
        let ws_turn = self.session.next_turn_number();
        let persist_shared = effective_req
            .get("store")
            .and_then(Value::as_bool)
            .unwrap_or(false);

        let path_str = format!("/{}", ctx.path_segments.join("/"));
        let model = request_model(&effective_req, &path_str, &ctx.provider.name);
        let previous_response_id = effective_req
            .get("previous_response_id")
            .and_then(Value::as_str)
            .map(str::to_string);

        let mut tera_ctx = crate::replacer::Replacer::build_context(
            Some(&effective_req),
            &ctx.header_map,
            &ctx.query_params,
            &ctx.path_segments,
            &model,
        );
        tera_ctx.insert("method", "GET");
        tera_ctx.insert("ws_turn", &ws_turn);
        if let Some(first_user) = &self.session.first_user_text {
            tera_ctx.insert("first_user_text", first_user);
        }

        let generate = effective_req
            .get("generate")
            .and_then(Value::as_bool)
            .unwrap_or(true);

        let turn_stream = if !generate {
            build_warmup_turn_stream(ctx, tera_ctx)
        } else {
            build_generate_turn_stream(ctx, tera_ctx, previous_response_id.as_deref())
        };
        let turn_stream = apply_close_plan(turn_stream, ctx.close_plan.as_ref(), ws_turn);

        self.turn_state = ActiveTurnState::Streaming(Box::new(ActiveTurn {
            response_id: None,
            completed_response_id: None,
            failed: false,
            deltas_emitted: 0,
            persist_shared,
            model,
            ws_turn,
            previous_response_id,
            stream: turn_stream,
        }));
        WsAction::Continue
    }
}

fn build_cancel_outbound(
    ctx: &WsContext,
    response_id: Option<&str>,
    emitted_deltas: usize,
    model: &str,
    ws_turn: usize,
    previous_response_id: Option<&str>,
) -> Vec<WsOutbound> {
    let Some(tpl_path) = ctx
        .provider
        .websocket
        .as_ref()
        .and_then(|w| w.cancel_template.as_deref())
        .map(str::trim)
        .filter(|p| !p.is_empty())
    else {
        return Vec::new();
    };

    if !ctx.state.registry.tera.templates.contains_key(tpl_path) {
        return vec![WsOutbound::Text(ws_error_json(
            "cancel_template_not_found",
            &format!("Configured websocket.cancel_template '{tpl_path}' was not found."),
            Some("cancel_template"),
        ))];
    }

    let cancel_json = serde_json::json!({ "model": model });
    let mut tera_ctx = crate::replacer::Replacer::build_context(
        Some(&cancel_json),
        &ctx.header_map,
        &ctx.query_params,
        &ctx.path_segments,
        model,
    );
    tera_ctx.insert("method", "GET");
    tera_ctx.insert("ws_turn", &ws_turn);
    tera_ctx.insert("emitted_deltas", &emitted_deltas);
    if let Some(id) = response_id {
        tera_ctx.insert("response_id", id);
    }
    if let Some(prev_id) = previous_response_id {
        tera_ctx.insert("previous_response_id", prev_id);
    }
    apply_request_mapping(&ctx.provider, &ctx.state.registry, &mut tera_ctx);

    let rendered = render_path(&ctx.state.registry, tpl_path, &tera_ctx);
    extract_sse_json_frames(&rendered)
        .into_iter()
        .map(WsOutbound::Text)
        .collect()
}

#[derive(Deserialize)]
struct BorrowedFrameHeader<'a> {
    #[serde(rename = "type", borrow, default)]
    event_type: Option<Cow<'a, str>>,
    #[serde(borrow, default)]
    response: Option<BorrowedResponseId<'a>>,
}

#[derive(Deserialize)]
struct BorrowedResponseId<'a> {
    #[serde(borrow, default)]
    id: Option<Cow<'a, str>>,
}

/// Inspect an emitted turn frame, tracking `response_id`, `deltas_emitted`, and completion.
/// Uses borrowed deserialization so intermediate frames avoid allocating a JSON `Value` tree.
/// When the frame represents a terminal failure (`response.failed` or `error`), moves and returns
/// any chained `previous_response_id` so the caller can evict it from the connection cache.
fn observe_turn_frame(turn: &mut ActiveTurn, text: &str) -> Option<String> {
    let Ok(parsed) = serde_json::from_str::<BorrowedFrameHeader<'_>>(text) else {
        return None;
    };
    match parsed.event_type.as_deref() {
        Some("response.created") => {
            if let Some(id) = parsed.response.and_then(|r| r.id) {
                turn.response_id = Some(id.into_owned());
            }
            None
        }
        Some("response.output_text.delta" | "response.function_call_arguments.delta") => {
            turn.deltas_emitted = turn.deltas_emitted.saturating_add(1);
            None
        }
        Some("response.completed") => {
            if !turn.failed {
                if let Some(id) = parsed.response.and_then(|r| r.id) {
                    turn.completed_response_id = Some(id.into_owned());
                }
            }
            None
        }
        Some("response.failed" | "error") => {
            turn.failed = true;
            turn.completed_response_id = None;
            turn.previous_response_id.take()
        }
        _ => None,
    }
}

fn build_warmup_turn_stream(ctx: &WsContext, mut tera_ctx: tera::Context) -> TurnStream {
    apply_request_mapping(&ctx.provider, &ctx.state.registry, &mut tera_ctx);

    let chaos = roll_chaos(&ctx.state.config, &ctx.upgrade_headers);
    if let ChaosOutcome::Malformed = chaos {
        return single_frame_stream(
            Arc::clone(&ctx.state),
            ctx.upgrade_headers.clone(),
            "This is not valid JSON { missing_brace".to_string(),
        );
    }

    let (status, _) = resolve_status_code(
        chaos,
        &ctx.upgrade_headers,
        &ctx.query_params,
        ctx.provider.status_code.as_deref(),
        &tera_ctx,
        &ctx.state,
    );
    if status.is_client_error() || status.is_server_error() {
        let (_, body) = render_error_parts(&ctx.state, &ctx.provider, status, &mut tera_ctx);
        return single_frame_stream(
            Arc::clone(&ctx.state),
            ctx.upgrade_headers.clone(),
            normalize_ws_error_frame(status, &body),
        );
    }

    let Some(tpl_path) = ctx
        .provider
        .websocket
        .as_ref()
        .and_then(|w| w.warmup_template.as_deref())
        .map(str::trim)
        .filter(|p| !p.is_empty())
    else {
        return immediate_error_stream(ws_error_json(
            "warmup_not_configured",
            "Provider does not configure websocket.warmup_template.",
            Some("generate"),
        ));
    };

    if !ctx.state.registry.tera.templates.contains_key(tpl_path) {
        return immediate_error_stream(ws_error_json(
            "warmup_template_not_found",
            &format!("Configured websocket.warmup_template '{tpl_path}' was not found."),
            Some("generate"),
        ));
    }

    let rendered = render_path(&ctx.state.registry, tpl_path, &tera_ctx);
    let frames = extract_sse_json_frames(&rendered);
    if frames.is_empty() {
        return immediate_error_stream(ws_error_json(
            "warmup_render_failed",
            &format!("Configured websocket.warmup_template '{tpl_path}' produced no events."),
            Some("generate"),
        ));
    }

    let state = Arc::clone(&ctx.state);
    let headers = ctx.upgrade_headers.clone();
    let items: Vec<TurnItem> = frames.into_iter().map(TurnItem::Text).collect();
    Box::pin(
        stream::once(async move {
            apply_latency(&state.config, &headers).await;
            stream::iter(items)
        })
        .flatten(),
    )
}

/// `websocket.connection.close_after_turns`: close once turn N has finished,
/// or (`next_turn`) during turn N+1, right after its first delta.
fn apply_close_plan(stream: TurnStream, plan: Option<&ClosePlan>, ws_turn: usize) -> TurnStream {
    let Some(plan) = plan else {
        return stream;
    };
    let close = TurnItem::Close(Some(plan.close.clone()));
    if !plan.during_next_turn && ws_turn == plan.after_turns {
        return Box::pin(stream.chain(stream::once(async move { close })));
    }
    if plan.during_next_turn && ws_turn == plan.after_turns + 1 {
        // Pass items through up to and including the first delta, then close.
        let cut = stream::unfold((stream, Some(close)), |(mut inner, mut close)| async move {
            let close_item = close.take()?;
            match inner.next().await {
                Some(TurnItem::Text(text)) if frame_is_delta(&text) => {
                    Some((vec![TurnItem::Text(text), close_item], (inner, None)))
                }
                Some(item) => Some((vec![item], (inner, Some(close_item)))),
                None => Some((vec![close_item], (inner, None))),
            }
        })
        .flat_map(stream::iter);
        return Box::pin(cut);
    }
    stream
}

fn frame_is_delta(frame: &str) -> bool {
    serde_json::from_str::<BorrowedFrameHeader<'_>>(frame)
        .ok()
        .and_then(|hdr| hdr.event_type)
        .is_some_and(|t| t.ends_with(".delta"))
}

/// A scenario event's `:vidai-ping` / `:vidai-close` / `:vidai-cut` /
/// `:vidai-hang` directives, as turn items sent after its frames.
fn directive_items(actions: &[Directive]) -> Vec<TurnItem> {
    actions
        .iter()
        .map(|a| match a {
            Directive::Ping => TurnItem::Ping,
            Directive::Close { code, reason } => TurnItem::Close(Some(CloseSpec {
                code: *code,
                reason: reason.clone(),
            })),
            Directive::Cut => TurnItem::DropAbrupt,
            Directive::Hang => TurnItem::Hang,
        })
        .collect()
}

fn build_generate_turn_stream(
    ctx: &WsContext,
    mut tera_ctx: tera::Context,
    previous_response_id: Option<&str>,
) -> TurnStream {
    let chaos = roll_chaos(&ctx.state.config, &ctx.upgrade_headers);
    let plan = if let Some(stream_config) = &ctx.provider.stream {
        prepare_provider_stream(
            &ctx.state,
            &ctx.provider,
            stream_config,
            chaos,
            &ctx.upgrade_headers,
            &ctx.query_params,
            tera_ctx,
        )
    } else {
        apply_request_mapping(&ctx.provider, &ctx.state.registry, &mut tera_ctx);
        let body = render_provider_body(&ctx.provider, &ctx.state.registry, &tera_ctx);
        let items: Vec<TurnItem> = extract_sse_json_frames(&body)
            .into_iter()
            .map(TurnItem::Text)
            .collect();
        let state = Arc::clone(&ctx.state);
        let headers = ctx.upgrade_headers.clone();
        return Box::pin(
            stream::once(async move {
                apply_latency(&state.config, &headers).await;
                stream::iter(items)
            })
            .flatten(),
        );
    };

    let state = Arc::clone(&ctx.state);
    let headers = ctx.upgrade_headers.clone();

    match plan {
        StreamPlan::Malformed => single_frame_stream(
            state,
            headers,
            "This is not valid JSON { missing_brace".to_string(),
        ),
        StreamPlan::Error { status, body, .. } => {
            single_frame_stream(state, headers, normalize_ws_error_frame(status, &body))
        }
        StreamPlan::Scenario(ScenarioPlan::Body { status, body, .. }) => {
            if status.is_client_error() || status.is_server_error() {
                single_frame_stream(state, headers, normalize_ws_error_frame(status, &body))
            } else {
                let ids = PlaybackIds {
                    fresh: Arc::from(format!("resp_{}", Uuid::new_v4())),
                    previous: previous_response_id.map(Arc::from),
                };
                let items: Vec<TurnItem> = extract_sse_json_frames(&body)
                    .into_iter()
                    .map(|f| TurnItem::Text(rewrite_recorded_response_id(f, &ids)))
                    .collect();
                Box::pin(
                    stream::once(async move {
                        apply_latency(&state.config, &headers).await;
                        stream::iter(items)
                    })
                    .flatten(),
                )
            }
        }
        StreamPlan::Scenario(ScenarioPlan::Stream {
            events,
            default_gap,
            ..
        }) => {
            let ids = PlaybackIds {
                fresh: Arc::from(format!("resp_{}", Uuid::new_v4())),
                previous: previous_response_id.map(Arc::from),
            };
            let ev_stream = stream::unfold(events.into_iter().enumerate(), move |mut iter| {
                let ids = ids.clone();
                async move {
                    let (idx, ev) = iter.next()?;
                    if let Some(delay) = ev.delay.or(if idx > 0 { default_gap } else { None }) {
                        sleep(delay).await;
                    }
                    let mut items: Vec<TurnItem> = extract_sse_json_frames(&ev.text)
                        .into_iter()
                        .map(|f| TurnItem::Text(rewrite_recorded_response_id(f, &ids)))
                        .collect();
                    items.extend(directive_items(&ev.actions));
                    Some((stream::iter(items), iter))
                }
            })
            .flatten();
            Box::pin(
                stream::once(async move {
                    apply_latency(&state.config, &headers).await;
                    ev_stream
                })
                .flatten(),
            )
        }
        StreamPlan::Provider(provider_plan) => {
            let state_ticks = Arc::clone(&state);
            let split_writes = provider_plan.split_writes;
            let fragment_event = provider_plan.fragment_event.clone();
            let fragment_count = provider_plan.fragment_count.max(1);
            let ticks = provider_plan
                .into_raw_ticks(state_ticks)
                .flat_map(move |tick| {
                    let items: Vec<TurnItem> = match tick {
                        RawTick::Disconnect => vec![TurnItem::Close(None)],
                        RawTick::Hang => vec![TurnItem::Hang],
                        RawTick::DropAbrupt => vec![TurnItem::DropAbrupt],
                        RawTick::Empty => Vec::new(),
                        RawTick::Data { raw, .. } => extract_sse_json_frames(&raw)
                            .into_iter()
                            .map(|frame| {
                                let should_fragment =
                                    fragment_event.as_deref().is_some_and(|target| {
                                        fragment_count > 1
                                            && frame_matches_event_type(&frame, target)
                                    });
                                if should_fragment {
                                    TurnItem::FragmentedText {
                                        payload: frame,
                                        fragments: fragment_count,
                                    }
                                } else {
                                    TurnItem::Text(frame)
                                }
                            })
                            .collect(),
                    };
                    stream::iter(items)
                });
            let body_stream: TurnStream = if split_writes {
                Box::pin(
                    stream::once(async { TurnItem::SetWriteChunkLimit(Some(1)) })
                        .chain(ticks)
                        .chain(stream::once(async { TurnItem::SetWriteChunkLimit(None) })),
                )
            } else {
                Box::pin(ticks)
            };
            Box::pin(
                stream::once(async move {
                    apply_latency(&state.config, &headers).await;
                    body_stream
                })
                .flatten(),
            )
        }
    }
}

/// Ids applied to every event of one recorded-playback turn.
#[derive(Clone)]
struct PlaybackIds {
    /// Fresh `resp_` id replacing the recorded one.
    fresh: Arc<str>,
    /// The request's `previous_response_id`, replacing the recorded one.
    previous: Option<Arc<str>>,
}

/// Give recorded WebSocket scenario playback a fresh `resp_` ID applied consistently
/// across all events in that turn, and report this request's `previous_response_id`
/// (or `null`) wherever the recording carries that field. Item IDs are untouched.
/// Returns `frame` unchanged without JSON parsing when `"resp_"` and
/// `previous_response_id` do not appear in it.
fn rewrite_recorded_response_id(frame: String, ids: &PlaybackIds) -> String {
    let fresh_resp_id: &str = &ids.fresh;
    if !frame.contains("resp_") && !frame.contains("previous_response_id") {
        return frame;
    }
    let Ok(mut val) = serde_json::from_str::<Value>(&frame) else {
        return frame;
    };
    let Some(obj) = val.as_object_mut() else {
        return frame;
    };
    let mut changed = false;
    if let Some(resp_obj) = obj.get_mut("response").and_then(Value::as_object_mut) {
        if let Some(Value::String(id)) = resp_obj.get_mut("id") {
            if id.starts_with("resp_") {
                id.clear();
                id.push_str(fresh_resp_id);
                changed = true;
            }
        }
        if let Some(prev) = resp_obj.get_mut("previous_response_id") {
            let wanted = ids
                .previous
                .as_deref()
                .map_or(Value::Null, |p| Value::String(p.to_string()));
            if *prev != wanted {
                *prev = wanted;
                changed = true;
            }
        }
    }
    for key in ["response_id", "id"] {
        if let Some(Value::String(id)) = obj.get_mut(key) {
            if id.starts_with("resp_") {
                id.clear();
                id.push_str(fresh_resp_id);
                changed = true;
            }
        }
    }
    if changed {
        val.to_string()
    } else {
        frame
    }
}

fn frame_matches_event_type(frame: &str, target: &str) -> bool {
    serde_json::from_str::<BorrowedFrameHeader<'_>>(frame)
        .ok()
        .and_then(|hdr| hdr.event_type)
        .is_some_and(|t| t == target)
}

fn single_frame_stream(
    state: Arc<AppState>,
    headers: axum::http::HeaderMap,
    frame: String,
) -> TurnStream {
    Box::pin(stream::once(async move {
        apply_latency(&state.config, &headers).await;
        TurnItem::Text(frame)
    }))
}

fn immediate_error_stream(err_json: String) -> TurnStream {
    Box::pin(stream::once(async move { TurnItem::Text(err_json) }))
}

fn validate_previous_response_id(
    session: &WsSessionState,
    shared: &SharedResponseStore,
    effective_req: &Value,
) -> Result<(), String> {
    let Some(prev_val) = effective_req
        .get("previous_response_id")
        .filter(|v| !v.is_null())
    else {
        return Ok(());
    };
    let Some(prev_id) = prev_val.as_str().filter(|s| !s.is_empty()) else {
        return Err(ws_error_json(
            "invalid_previous_response_id",
            "'previous_response_id' must be a non-empty string.",
            Some("previous_response_id"),
        ));
    };
    if session.is_available(shared, prev_id) {
        Ok(())
    } else {
        Err(ws_error_json(
            "previous_response_not_found",
            &format!("Previous response with id '{prev_id}' not found."),
            Some("previous_response_id"),
        ))
    }
}

/// Normalize a `response.create` payload by lifting fields nested under `response: { ... }`
/// onto the top level, falling back to existing top-level fields when omitted or null.
///
/// Per OpenAI's official Responses API docs (`previous_response_id`), neither `instructions`,
/// `tools`, nor `model` are inherited from prior turns—only prior response lineage is tracked
/// server-side, so omitted fields are intentionally not copied from previous turns.
fn normalize_create_payload(payload: &Value) -> Value {
    let mut normalized = payload.clone();
    let Some(nested) = payload.get("response").and_then(Value::as_object).cloned() else {
        return normalized;
    };
    let Some(root) = normalized.as_object_mut() else {
        return normalized;
    };
    root.remove("response");
    for (k, v) in nested {
        if !v.is_null() {
            root.insert(k, v);
        }
    }
    normalized
}

/// Extract UTF-8-safe truncated prefix up to `max_bytes`.
fn truncate_utf8(s: &str, max_bytes: usize) -> String {
    if s.len() <= max_bytes {
        return s.to_string();
    }
    let mut end = max_bytes;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    s[..end].to_string()
}

/// Converts rendered SSE blocks (`event: ...\ndata: {...}\n\n`) or bare JSON
/// payloads into individual JSON frame strings, skipping `[DONE]` sentinels.
pub(crate) fn extract_sse_json_frames(rendered: &str) -> Vec<String> {
    let trimmed = rendered.trim();
    if trimmed.is_empty() {
        return Vec::new();
    }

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

fn ws_error_json(code: &str, message: &str, param: Option<&str>) -> String {
    serde_json::json!({
        "type": "error",
        "status": 400,
        "error": {
            "type": "invalid_request_error",
            "code": code,
            "message": message,
            "param": param,
        }
    })
    .to_string()
}

fn normalize_ws_error_frame(status: StatusCode, body: &str) -> String {
    if let Ok(mut v) = serde_json::from_str::<Value>(body.trim()) {
        if v.get("type").and_then(Value::as_str) == Some("error") {
            if let Some(obj) = v.as_object_mut() {
                obj.entry("status")
                    .or_insert_with(|| Value::from(status.as_u16()));
            }
            return v.to_string();
        }
        if let Some(err_obj) = v.get("error").cloned() {
            return serde_json::json!({
                "type": "error",
                "status": status.as_u16(),
                "error": err_obj,
            })
            .to_string();
        }
    }

    serde_json::json!({
        "type": "error",
        "status": status.as_u16(),
        "error": {
            "type": if status.is_server_error() { "server_error" } else { "invalid_request_error" },
            "code": Value::Null,
            "message": body.trim(),
            "param": Value::Null,
        }
    })
    .to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::HeaderMap;
    use std::collections::HashMap;
    use tokio::time::{timeout, Duration};

    use crate::config::AppConfig;
    use crate::provider::{ProviderConfig, ProviderRegistry};
    use crate::websocket::WsShutdown;

    fn test_ws_context() -> WsContext {
        let mut provider = ProviderConfig {
            name: "openai-responses".to_string(),
            matcher: "^/v1/responses$".to_string(),
            request_mapping: HashMap::new(),
            response_template: None,
            response_body: None,
            stream: None,
            status_code: None,
            error_template: None,
            priority: 0,
            response_headers: std::collections::BTreeMap::new(),
            methods: None,
            body_encoding: None,
            scenarios: None,
            websocket: None,
        };
        provider.response_body = Some(
            r#"{"output":[{"type":"message","content":[{"type":"output_text","text":"next"}]}]}"#
                .to_string(),
        );
        let state = Arc::new(AppState {
            config: Arc::new(AppConfig::for_embedded(std::path::Path::new("."), false).unwrap()),
            registry: Arc::new(ProviderRegistry::new()),
            ws_shutdown: WsShutdown::new(),
            shared_responses: Default::default(),
            recorder: Default::default(),
        });
        WsContext {
            state,
            provider,
            upgrade_headers: HeaderMap::new(),
            header_map: HashMap::new(),
            query_params: HashMap::new(),
            path_segments: vec!["v1".to_string(), "responses".to_string()],
            ws_origin: None,
            close_plan: None,
        }
    }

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
    fn session_state_evicts_oldest_turns_and_caps_first_user_text() {
        let mut session = WsSessionState::default();
        let long_msg = "€".repeat(2000); // 6000 UTF-8 bytes > MAX_FIRST_USER_TEXT_BYTES
        session.maybe_record_first_user_text(&serde_json::json!({
            "input": [{"role": "user", "content": [{"type": "input_text", "text": long_msg}]}]
        }));
        session.maybe_record_first_user_text(&serde_json::json!({"input": "second message"}));

        let saved = session.first_user_text.as_deref().unwrap();
        assert!(saved.len() <= MAX_FIRST_USER_TEXT_BYTES);
        assert!(saved.starts_with("€€€"));

        for i in 0..(MAX_STORED_TURNS + 20) {
            session.record_turn(&format!("resp_{i}"));
        }
        assert_eq!(session.turns.len(), MAX_STORED_TURNS);
        assert!(!session.turns.contains("resp_0"));
        assert!(!session.turns.contains("resp_19"));
        assert!(session.turns.contains("resp_20"));
        assert!(session
            .turns
            .contains(&format!("resp_{}", MAX_STORED_TURNS + 19)));
    }

    #[test]
    fn extract_user_text_handles_all_valid_input_shapes() {
        use crate::replacer::{extract_first_user_text, extract_last_user_text};

        assert_eq!(
            extract_first_user_text(&serde_json::json!("hello plain")),
            Some("hello plain".to_string())
        );
        let multi = serde_json::json!([
            {"role": "system", "content": "ignore me"},
            {"role": "user", "content": "first user msg"},
            {"role": "assistant", "content": "assistant ack"},
            {"type": "message", "role": "user", "content": [
                {"type": "input_image", "image_url": "https://example.com/a.png"},
                {"type": "input_text", "text": "part one"},
                {"type": "input_text", "text": "part two"}
            ]}
        ]);
        assert_eq!(
            extract_first_user_text(&multi),
            Some("first user msg".to_string())
        );
        assert_eq!(
            extract_last_user_text(&multi),
            Some("part one\npart two".to_string())
        );
        assert_eq!(extract_first_user_text(&serde_json::json!([])), None);
    }

    #[test]
    fn normalize_create_payload_prefers_nested_response_with_top_level_fallback() {
        let req = serde_json::json!({
            "type": "response.create",
            "model": "gpt-4o-mini",
            "instructions": "top instructions",
            "store": true,
            "response": {
                "model": "gpt-4.1",
                "input": "nested input",
                "instructions": null,
                "generate": false,
                "previous_response_id": "resp_1"
            }
        });
        let norm = normalize_create_payload(&req);
        assert_eq!(norm["model"], "gpt-4.1");
        assert_eq!(norm["input"], "nested input");
        assert_eq!(norm["instructions"], "top instructions");
        assert_eq!(norm["generate"], false);
        assert_eq!(norm["store"], true);
        assert_eq!(norm["previous_response_id"], "resp_1");
        assert!(norm.get("response").is_none());
    }

    #[test]
    fn normalize_ws_error_frame_wraps_openai_error_payload() {
        let wrapped = normalize_ws_error_frame(
            StatusCode::TOO_MANY_REQUESTS,
            r#"{"error":{"message":"Rate limit","type":"rate_limit_exceeded","code":"rate_limit_exceeded"}}"#,
        );
        let parsed: Value = serde_json::from_str(&wrapped).unwrap();
        assert_eq!(parsed["type"], "error");
        assert_eq!(parsed["status"], 429);
        assert_eq!(parsed["error"]["code"], "rate_limit_exceeded");
    }

    #[tokio::test]
    async fn unknown_client_event_and_idle_cancel_emit_no_error() {
        let ctx = test_ws_context();
        let mut proto = OpenAiResponsesProtocol::default();
        proto
            .on_message(
                WsInbound::Text(r#"{"type":"client.heartbeat","foo":1}"#.to_string()),
                &ctx,
            )
            .await;
        proto
            .on_message(
                WsInbound::Text(r#"{"type":"response.cancel"}"#.to_string()),
                &ctx,
            )
            .await;
        assert!(proto.immediate_outbound.is_empty());
    }

    #[tokio::test]
    async fn hung_turn_state_unblocks_subsequent_response_create() {
        let ctx = test_ws_context();
        let mut proto = OpenAiResponsesProtocol {
            turn_state: ActiveTurnState::Streaming(Box::new(ActiveTurn {
                response_id: Some("resp_hang".to_string()),
                completed_response_id: None,
                failed: false,
                deltas_emitted: 0,
                persist_shared: false,
                model: "hang".to_string(),
                ws_turn: 1,
                previous_response_id: None,
                stream: Box::pin(stream::iter(vec![
                    TurnItem::Text(
                        r#"{"type":"response.created","response":{"id":"resp_hang"}}"#.to_string(),
                    ),
                    TurnItem::Hang,
                ])),
            })),
            ..Default::default()
        };

        // First outbound frame emits, then TurnItem::Hang transitions to Hung and stays idle.
        let first = proto.next_outbound(&ctx).await.unwrap();
        assert!(matches!(first, WsOutbound::Text(ref t) if t.contains("response.created")));

        let timed_out = timeout(Duration::from_millis(20), proto.next_outbound(&ctx)).await;
        assert!(
            timed_out.is_err(),
            "hung turn must remain idle and non-closing"
        );
        assert!(matches!(proto.turn_state, ActiveTurnState::Hung(_)));

        // A later response.create executes immediately instead of queueing behind Hung.
        proto
            .on_message(
                WsInbound::Text(
                    serde_json::json!({"type": "response.create", "input": "recover"}).to_string(),
                ),
                &ctx,
            )
            .await;
        assert!(proto.pending_creates.is_empty());
        assert!(matches!(proto.turn_state, ActiveTurnState::Streaming(_)));

        let recovered = timeout(Duration::from_millis(100), proto.next_outbound(&ctx))
            .await
            .expect("new turn after Hang must start immediately")
            .unwrap();
        assert!(matches!(recovered, WsOutbound::Text(ref t) if t.contains("next")));
    }

    #[tokio::test]
    async fn pending_creates_and_immediate_outbound_are_bounded() {
        let ctx = test_ws_context();
        let mut proto = OpenAiResponsesProtocol {
            turn_state: ActiveTurnState::Streaming(Box::new(ActiveTurn {
                response_id: Some("resp_busy".to_string()),
                completed_response_id: None,
                failed: false,
                deltas_emitted: 0,
                persist_shared: false,
                model: "gpt-4o-mini".to_string(),
                ws_turn: 1,
                previous_response_id: None,
                stream: Box::pin(stream::pending()),
            })),
            ..Default::default()
        };

        for i in 0..MAX_PENDING_CREATES {
            let act = proto
                .on_message(
                    WsInbound::Text(
                        serde_json::json!({"type": "response.create", "input": format!("q-{i}")})
                            .to_string(),
                    ),
                    &ctx,
                )
                .await;
            assert_eq!(act, WsAction::Continue);
        }
        assert_eq!(proto.pending_creates.len(), MAX_PENDING_CREATES);

        // Next create exceeds MAX_PENDING_CREATES and emits `turn_queue_full` instead of growing.
        let act = proto
            .on_message(
                WsInbound::Text(
                    serde_json::json!({"type": "response.create", "input": "overflow"}).to_string(),
                ),
                &ctx,
            )
            .await;
        assert_eq!(act, WsAction::Continue);
        assert_eq!(proto.pending_creates.len(), MAX_PENDING_CREATES);
        assert_eq!(proto.immediate_outbound.len(), 1);
        match proto.immediate_outbound.pop_front().unwrap() {
            WsOutbound::Text(txt) => assert!(txt.contains("turn_queue_full")),
            other => panic!("expected turn_queue_full error, got {other:?}"),
        }

        // Flooding immediate_outbound beyond MAX_IMMEDIATE_OUTBOUND triggers WsAction::Close.
        for _ in 0..MAX_IMMEDIATE_OUTBOUND {
            let a = proto
                .on_message(WsInbound::Text("{bad".to_string()), &ctx)
                .await;
            assert_eq!(a, WsAction::Continue);
        }
        assert_eq!(proto.immediate_outbound.len(), MAX_IMMEDIATE_OUTBOUND);
        let overflow_action = proto
            .on_message(WsInbound::Text("{bad".to_string()), &ctx)
            .await;
        assert_eq!(overflow_action, WsAction::Close);
    }

    #[tokio::test]
    async fn observe_turn_frame_records_completed_id_without_full_value_clone() {
        let ctx = test_ws_context();
        let mut proto = OpenAiResponsesProtocol {
            turn_state: ActiveTurnState::Streaming(Box::new(ActiveTurn {
                response_id: None,
                completed_response_id: None,
                failed: false,
                deltas_emitted: 0,
                persist_shared: false,
                model: "gpt-4o-mini".to_string(),
                ws_turn: 1,
                previous_response_id: None,
                stream: Box::pin(stream::iter(vec![TurnItem::Text(
                    r#"{"type":"response.completed","response":{"id":"resp_done_1","output":[{"text":"big"}]}}"#
                        .to_string(),
                )])),
            })),
            ..Default::default()
        };

        let frame = proto.next_outbound(&ctx).await.unwrap();
        assert!(matches!(frame, WsOutbound::Text(ref t) if t.contains("resp_done_1")));

        // Exhaust stream so turn completion records `resp_done_1` in WsSessionState.
        let _ = timeout(Duration::from_millis(20), proto.next_outbound(&ctx)).await;
        assert!(proto
            .session
            .is_available(&ctx.state.shared_responses, "resp_done_1"));
    }

    #[tokio::test]
    async fn split_scenario_emits_write_chunk_limit_around_turn_frames() {
        let mut ctx = test_ws_context();
        let mut bundled = ProviderRegistry::new();
        bundled
            .load_from_dir_with_options(std::path::Path::new("__embedded_only__"), false)
            .expect("embedded providers load");
        ctx.provider = crate::websocket::effective_ws_provider(
            bundled
                .find_ws_provider("/v1/responses")
                .expect("bundled openai-responses WS provider exists"),
        );
        ctx.state = Arc::new(AppState {
            config: Arc::clone(&ctx.state.config),
            registry: Arc::new(bundled),
            ws_shutdown: WsShutdown::new(),
            shared_responses: Default::default(),
            recorder: Default::default(),
        });

        let mut proto = OpenAiResponsesProtocol::default();
        let act = proto
            .on_message(
                WsInbound::Text(
                    serde_json::json!({
                        "type": "response.create",
                        "model": "split",
                        "input": "split wiring check"
                    })
                    .to_string(),
                ),
                &ctx,
            )
            .await;
        assert_eq!(act, WsAction::Continue);

        let mut items = Vec::new();
        loop {
            let item = timeout(Duration::from_secs(5), proto.next_outbound(&ctx))
                .await
                .expect("split turn outbound timed out")
                .expect("split turn must stay open");
            let is_reset = matches!(item, WsOutbound::SetWriteChunkLimit(None));
            items.push(item);
            if is_reset {
                break;
            }
        }

        assert!(
            matches!(items.first(), Some(WsOutbound::SetWriteChunkLimit(Some(1)))),
            "first outbound item for split scenario must enable 1-byte writes: {items:?}"
        );
        assert!(
            matches!(items.last(), Some(WsOutbound::SetWriteChunkLimit(None))),
            "final outbound item for split scenario must restore normal writes: {items:?}"
        );
        let texts: Vec<&str> = items
            .iter()
            .filter_map(|i| match i {
                WsOutbound::Text(t) => Some(t.as_str()),
                _ => None,
            })
            .collect();
        assert!(texts
            .first()
            .is_some_and(|t| t.contains("response.created")));
        assert!(texts
            .last()
            .is_some_and(|t| t.contains("response.completed")));
    }

    fn ids(previous: Option<&str>) -> PlaybackIds {
        PlaybackIds {
            fresh: Arc::from("resp_fresh_9"),
            previous: previous.map(Arc::from),
        }
    }

    #[test]
    fn rewrite_recorded_response_id_updates_events_and_reports_request_parent() {
        let recorded_created = r#"{"type":"response.created","response":{"id":"resp_recorded_1","previous_response_id":"resp_parent_0"}}"#;
        let created = rewrite_recorded_response_id(
            recorded_created.to_string(),
            &ids(Some("resp_live_parent")),
        );
        let c_val: Value = serde_json::from_str(&created).unwrap();
        assert_eq!(c_val["response"]["id"], "resp_fresh_9");
        assert_eq!(
            c_val["response"]["previous_response_id"],
            "resp_live_parent"
        );

        // An unchained turn reports null, not the recording's parent.
        let unchained = rewrite_recorded_response_id(recorded_created.to_string(), &ids(None));
        let u_val: Value = serde_json::from_str(&unchained).unwrap();
        assert!(u_val["response"]["previous_response_id"].is_null());

        let delta = rewrite_recorded_response_id(
            r#"{"type":"response.output_text.delta","item_id":"msg_rec_1","response_id":"resp_recorded_1","delta":"hi"}"#.to_string(),
            &ids(None),
        );
        let d_val: Value = serde_json::from_str(&delta).unwrap();
        assert_eq!(d_val["item_id"], "msg_rec_1");
        assert_eq!(d_val["response_id"], "resp_fresh_9");

        let plain_delta = r#"{"type":"response.output_text.delta","delta":"hello"}"#;
        assert_eq!(
            rewrite_recorded_response_id(plain_delta.to_string(), &ids(Some("resp_x"))),
            plain_delta
        );

        let completed = rewrite_recorded_response_id(
            r#"{"type":"response.completed","response":{"id":"resp_recorded_1","status":"completed"}}"#.to_string(),
            &ids(None),
        );
        let f_val: Value = serde_json::from_str(&completed).unwrap();
        assert_eq!(f_val["response"]["id"], "resp_fresh_9");
        assert!(
            f_val["response"].get("previous_response_id").is_none(),
            "a field the recording lacks is not added"
        );
    }

    #[tokio::test]
    async fn failed_chained_turn_evicts_parent_from_connection_cache() {
        let ctx = test_ws_context();
        ctx.state.shared_responses.record("resp_parent_shared");

        let mut proto = OpenAiResponsesProtocol::default();
        proto.session.record_turn("resp_parent_local");

        // Chained turn emitting response.failed evicts parent (even when also stored globally).
        proto.turn_state = ActiveTurnState::Streaming(Box::new(ActiveTurn {
            response_id: Some("resp_child_fail".to_string()),
            completed_response_id: None,
            failed: false,
            deltas_emitted: 0,
            persist_shared: false,
            model: "fail".to_string(),
            ws_turn: 2,
            previous_response_id: Some("resp_parent_shared".to_string()),
            stream: Box::pin(stream::iter(vec![TurnItem::Text(
                r#"{"type":"response.failed","response":{"id":"resp_child_fail","status":"failed"}}"#
                    .to_string(),
            )])),
        }));
        let out = proto.next_outbound(&ctx).await.unwrap();
        assert!(matches!(out, WsOutbound::Text(ref t) if t.contains("response.failed")));
        assert!(!proto
            .session
            .is_available(&ctx.state.shared_responses, "resp_parent_shared"));
        // Another fresh connection still sees the store:true parent.
        assert!(WsSessionState::default()
            .is_available(&ctx.state.shared_responses, "resp_parent_shared"));

        // Chained turn emitting `error` evicts local parent too.
        proto.turn_state = ActiveTurnState::Streaming(Box::new(ActiveTurn {
            response_id: None,
            completed_response_id: None,
            failed: false,
            deltas_emitted: 0,
            persist_shared: false,
            model: "error".to_string(),
            ws_turn: 3,
            previous_response_id: Some("resp_parent_local".to_string()),
            stream: Box::pin(stream::iter(vec![TurnItem::Text(
                r#"{"type":"error","status":429,"error":{"code":"rate_limit_exceeded"}}"#
                    .to_string(),
            )])),
        }));
        let err = proto.next_outbound(&ctx).await.unwrap();
        assert!(matches!(err, WsOutbound::Text(ref t) if t.contains("rate_limit_exceeded")));
        assert!(!proto
            .session
            .is_available(&ctx.state.shared_responses, "resp_parent_local"));
    }
}
