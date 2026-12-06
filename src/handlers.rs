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
 * VidaiMock: High-performance LLM API Mock Server.
 */

use crate::replacer::Replacer;
use axum::{
    body::Bytes,
    extract::{FromRequest, FromRequestParts, Json, OriginalUri, Query, Request},
    http::{HeaderMap, HeaderValue, StatusCode},
    response::{IntoResponse, Response},
    Extension,
};
use futures::stream::{self};
use rand::Rng;
use serde_json::Value;
use std::collections::{HashMap, HashSet, VecDeque};
use std::convert::Infallible;
use std::sync::Arc;
use tokio::time::{sleep, Duration};

use crate::config::AppConfig;
use crate::provider::{ProviderConfig, ProviderRegistry};
// use crate::formats::load_response; // Function removed/unused

/// Maximum number of `store: true` response IDs retained globally across WebSocket connections.
pub(crate) const MAX_SHARED_RESPONSES: usize = 1024;

/// Bounded FIFO set of string identifiers that shares a single immutable `Arc<str>`
/// heap allocation between its lookup set and eviction queue, dropping evicted
/// entries immediately.
#[derive(Debug)]
pub(crate) struct BoundedIdSet {
    ids: HashSet<Arc<str>>,
    order: VecDeque<Arc<str>>,
    capacity: usize,
}

impl BoundedIdSet {
    pub(crate) fn with_capacity(capacity: usize) -> Self {
        Self {
            ids: HashSet::new(),
            order: VecDeque::new(),
            capacity: capacity.max(1),
        }
    }

    pub(crate) fn contains(&self, id: &str) -> bool {
        self.ids.contains(id)
    }

    pub(crate) fn insert(&mut self, id: &str) {
        if self.ids.contains(id) {
            return;
        }
        while self.order.len() >= self.capacity {
            if let Some(oldest) = self.order.pop_front() {
                self.ids.remove(oldest.as_ref());
            }
        }
        let shared: Arc<str> = Arc::from(id);
        self.ids.insert(Arc::clone(&shared));
        self.order.push_back(shared);
    }

    pub(crate) fn remove(&mut self, id: &str) -> bool {
        if self.ids.remove(id) {
            self.order.retain(|item| item.as_ref() != id);
            true
        } else {
            false
        }
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.ids.len()
    }
}

/// Server-scoped bounded cache of WebSocket `store: true` response IDs allowing
/// cross-socket `previous_response_id` continuation without unbounded growth.
#[derive(Clone, Debug)]
pub struct SharedResponseStore {
    inner: Arc<std::sync::Mutex<BoundedIdSet>>,
}

impl Default for SharedResponseStore {
    fn default() -> Self {
        Self {
            inner: Arc::new(std::sync::Mutex::new(BoundedIdSet::with_capacity(
                MAX_SHARED_RESPONSES,
            ))),
        }
    }
}

impl SharedResponseStore {
    pub fn record(&self, id: &str) {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(id);
    }

    pub fn contains(&self, id: &str) -> bool {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains(id)
    }
}

#[derive(Clone)]
pub struct AppState {
    pub config: Arc<AppConfig>,
    pub registry: Arc<crate::provider::ProviderRegistry>,
    pub ws_shutdown: crate::websocket::WsShutdown,
    pub shared_responses: SharedResponseStore,
    /// Opt-in record of received requests and WebSocket messages (`GET /seen`).
    pub(crate) recorder: crate::recorder::Recorder,
}

/// Apply configured latency delay for realistic simulation mode
pub(crate) async fn apply_latency(config: &AppConfig, headers: &HeaderMap) {
    let mut base = config.latency.base_ms;
    let mut jitter_pct = config.latency.jitter_pct;

    // Header Overrides
    if let Some(val) = headers.get("x-vidai-latency") {
        if let Ok(ms) = val.to_str().unwrap_or_default().parse::<u64>() {
            base = ms;
        }
    }
    if let Some(val) = headers.get("x-vidai-jitter") {
        if let Ok(pct) = val.to_str().unwrap_or_default().parse::<f64>() {
            jitter_pct = pct;
        }
    }

    if base > 0 {
        let mut final_delay = base;
        if jitter_pct > 0.0 {
            let variance = (base as f64 * jitter_pct) as u64;
            // Use rng for simple jitter
            let jitter = rand::rng().random_range(0..=(variance * 2)) as i64 - variance as i64;
            final_delay = (base as i64 + jitter).max(0) as u64;
        }
        sleep(Duration::from_millis(final_delay)).await;
    }
}

/// Result of rolling for chaos: either force a status override (so downstream
/// rendering picks the error_template), emit a deliberately malformed body,
/// or pass through.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum ChaosOutcome {
    None,
    /// Force this status code; downstream will render provider error_template.
    ForceStatus(u16),
    /// Emit a malformed (non-JSON) body with HTTP 200.
    Malformed,
}

/// Rolls the configured chaos dice and tells the caller what to do.
/// Returns ChaosOutcome::None when no chaos fires.
pub(crate) fn roll_chaos(config: &AppConfig, headers: &HeaderMap) -> ChaosOutcome {
    let mut drop_pct = config.chaos.drop_pct;
    let mut malformed_pct = config.chaos.malformed_pct;

    if let Some(val) = headers.get("x-vidai-chaos-drop") {
        if let Ok(val) = val.to_str().unwrap_or_default().parse::<f64>() {
            drop_pct = val.clamp(0.0, 100.0);
        }
    }
    if let Some(val) = headers.get("x-vidai-chaos-malformed") {
        if let Ok(val) = val.to_str().unwrap_or_default().parse::<f64>() {
            malformed_pct = val.clamp(0.0, 100.0);
        }
    }

    drop_pct = drop_pct.clamp(0.0, 100.0);
    malformed_pct = malformed_pct.clamp(0.0, 100.0);

    let mut rng = rand::rng();

    if drop_pct > 0.0 && rng.random_bool(drop_pct / 100.0) {
        return ChaosOutcome::ForceStatus(500);
    }
    if malformed_pct > 0.0 && rng.random_bool(malformed_pct / 100.0) {
        return ChaosOutcome::Malformed;
    }

    ChaosOutcome::None
}

/// Indicates how the response status was resolved.
/// `ChaosOverride` means a failure was explicitly injected and the response body
/// should be rendered from the provider's `error_template` if available.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum StatusSource {
    /// Default 200 or provider-configured non-error status.
    Default,
    /// Status injected by X-Mock-Status header, ?chaos_status query, or
    /// X-Vidai-Chaos-Drop — consumers should render the error template.
    ChaosOverride,
}

/// Resolves the HTTP status code for a response.
/// Priority (first match wins):
///   1. Dice-roll chaos trigger (X-Vidai-Chaos-Drop etc.)
///   2. X-Mock-Status header (client-controlled)
///   3. ?chaos_status query param (server-controlled via URL)
///   4. Provider status_code config (static or Tera-rendered)
///   5. Default 200
///
/// Returns `(status, source)` so callers can distinguish default vs override.
pub(crate) fn resolve_status_code(
    chaos: ChaosOutcome,
    headers: &HeaderMap,
    query_params: &HashMap<String, String>,
    status_code: Option<&str>,
    context: &tera::Context,
    state: &Arc<AppState>,
) -> (StatusCode, StatusSource) {
    // 1. Chaos dice roll (X-Vidai-Chaos-Drop). Highest precedence so
    // randomized failure-injection always wins over deterministic config.
    if let ChaosOutcome::ForceStatus(code) = chaos {
        if let Ok(status) = StatusCode::from_u16(code) {
            return (status, StatusSource::ChaosOverride);
        }
    }

    // 2. Header override — client-controlled.
    if let Some(val) = headers.get("x-mock-status") {
        if let Ok(code) = val.to_str().unwrap_or_default().parse::<u16>() {
            if let Ok(status) = StatusCode::from_u16(code) {
                return (status, StatusSource::ChaosOverride);
            }
        }
    }

    // 3. Query-param override — server-controlled via URL registered in a
    // routing layer's provider-config. Lets one URL be "broken" and another
    // "healthy" without per-request header forwarding.
    if let Some(val) = query_params.get("chaos_status") {
        if let Ok(code) = val.parse::<u16>() {
            if let Ok(status) = StatusCode::from_u16(code) {
                return (status, StatusSource::ChaosOverride);
            }
        }
    }

    // 4. Provider-configured status_code (static or Tera-rendered).
    // A value containing either `{{` (expression) or `{%` (statement) is
    // rendered as Tera; otherwise treated as a literal string.
    match status_code {
        None => (StatusCode::OK, StatusSource::Default),
        Some(raw) => {
            let code_str = if raw.contains("{{") || raw.contains("{%") {
                state.registry.render_str(raw, context).unwrap_or_default()
            } else {
                raw.to_string()
            };
            let status = code_str
                .trim()
                .parse::<u16>()
                .ok()
                .and_then(|code| StatusCode::from_u16(code).ok())
                .unwrap_or(StatusCode::OK);
            (status, StatusSource::Default)
        }
    }
}

pub async fn health_check() -> impl IntoResponse {
    (StatusCode::OK, Json(serde_json::json!({"status": "ok"})))
}

pub async fn status_handler(Extension(state): Extension<Arc<AppState>>) -> Json<AppConfig> {
    Json(state.config.as_ref().clone())
}

pub async fn mock_handler(Extension(state): Extension<Arc<AppState>>, req: Request) -> Response {
    let (mut parts, body) = req.into_parts();
    let uri = OriginalUri::from_request_parts(&mut parts, &())
        .await
        .map(|u| u.0)
        .unwrap_or_else(|_| parts.uri.clone());
    let query_params =
        match Query::<HashMap<String, String>>::from_request_parts(&mut parts, &()).await {
            Ok(q) => q.0,
            Err(rejection) => return rejection.into_response(),
        };
    let path = uri.path().to_string();
    let method = parts.method.clone();
    let headers = parts.headers.clone();

    if let Some(ws_provider) = state.registry.find_ws_provider(&path) {
        if crate::websocket::is_ws_upgrade_request(&method, &headers) {
            return crate::websocket::handle_upgrade(
                state.clone(),
                crate::websocket::effective_ws_provider(ws_provider),
                parts,
                &path,
                query_params,
            )
            .await;
        }
        if state
            .registry
            .find_provider_for(&path, method.as_str())
            .is_none()
        {
            return (
                StatusCode::METHOD_NOT_ALLOWED,
                [(axum::http::header::ALLOW, "POST")],
                "Method Not Allowed",
            )
                .into_response();
        }
    }

    let body = match Bytes::from_request(Request::from_parts(parts, body), &()).await {
        Ok(b) => b,
        Err(rejection) => return rejection.into_response(),
    };

    // Any method, any body: JSON, multipart (audio uploads, image edits) or
    // none at all (GET/DELETE on id-addressed resources).
    let request_json = parse_request_body(&headers, body).await;

    // Apply latency simulation (with header override support)
    apply_latency(&state.config, &headers).await;

    // Roll chaos dice. Result becomes an injected status_code override that
    // flows through the normal rendering pipeline, so the body gets the
    // provider's error_template (OpenAI-shape, Anthropic-shape, etc.) instead
    // of a plain-text 500 that no SDK can parse.
    let chaos = roll_chaos(&state.config, &headers);
    if let ChaosOutcome::Malformed = chaos {
        let mut resp = Response::new(axum::body::Body::from(
            "This is not valid JSON { missing_brace",
        ));
        *resp.status_mut() = StatusCode::OK;
        return resp.into_response();
    }

    // Check for streaming request
    let is_streaming_path = path.contains(":streamGenerateContent")
        || path.contains("/converse-stream")
        || path.contains("/invoke-with-response-stream")
        || path.ends_with("/stream");

    if is_streaming_path
        || request_json
            .get("stream")
            .and_then(|v| v.as_bool())
            .unwrap_or(false)
    {
        return streaming_handler(
            Extension(state),
            OriginalUri(uri),
            headers,
            Query(query_params),
            Json(request_json),
        )
        .await
        .into_response();
    }

    // 1. Try to find a matching provider in the registry
    if let Some(provider) = state.registry.find_provider_for(&path, method.as_str()) {
        let header_map = headers_to_map(&headers);
        let path_segments = path_segments_of(&path);

        // Build context
        let mut context = Replacer::build_context(
            Some(&request_json),
            &header_map,
            &query_params,
            &path_segments,
            &request_model(&request_json, &path, &provider.name),
        );

        context.insert("method", method.as_str());

        // Process request_mapping: Extract variables using Tera (e.g. prompt extraction)
        apply_request_mapping(provider, &state.registry, &mut context);

        match crate::scenario::resolve_match(provider, &state.registry, &headers, &context) {
            Some(crate::scenario::ScenarioMatch::File(id)) => {
                return crate::scenario::respond(
                    &state,
                    provider,
                    &mut context,
                    &id,
                    false,
                    &headers,
                )
                .await;
            }
            Some(crate::scenario::ScenarioMatch::Definition(id, def)) => {
                crate::scenario::apply_definition_overrides(
                    &id,
                    &def,
                    &state.registry,
                    &mut context,
                );
                if def.outcome.as_deref() == Some("error") {
                    let (status, err_body) =
                        crate::scenario::render_definition_error(&def, &state.registry, &context);
                    context.insert("status_code", &status.as_u16());
                    let mut response = Response::new(axum::body::Body::from(err_body));
                    *response.status_mut() = status;
                    response.headers_mut().insert(
                        axum::http::header::CONTENT_TYPE,
                        HeaderValue::from_static("application/json"),
                    );
                    apply_response_headers(
                        response.headers_mut(),
                        provider,
                        &state.registry,
                        &context,
                    );
                    return response.into_response();
                }
            }
            None => {}
        }

        // Resolve status first so we know whether to render error_template or response_template.
        let (status, source) = resolve_status_code(
            chaos,
            &headers,
            &query_params,
            provider.status_code.as_deref(),
            &context,
            &state,
        );

        // Insert status into context so error templates can self-describe
        // (e.g. `{"error": {"code": {{ status_code }}}}`).
        context.insert("status_code", &status.as_u16());

        // When a chaos override triggers an error, render the provider's error_template
        // if configured; otherwise fall through to the normal response_template so
        // behaviour is unchanged for providers that haven't opted into error shapes.
        // Route to error_template whenever status is >= 400, regardless of
        // whether the trigger was a chaos override or the provider's own
        // status_code expression (e.g. VM-007: Anthropic evaluates
        // `status_code: "{% if json.max_tokens... %}400{% else %}200{% endif %}"`).
        // This lets providers emit correctly-shaped error envelopes for
        // their own validation rules and chaos injection through the same
        // template pipeline.
        let is_error_status = status.is_client_error() || status.is_server_error();
        let _ = source; // kept for future behaviour splits; currently unused
        let error_template = if is_error_status {
            provider.error_template.as_deref()
        } else {
            None
        };

        let chosen_template_path = error_template.or(provider.response_template.as_deref());
        let rendered = if let Some(template_path) = chosen_template_path {
            match state.registry.tera.render(template_path, &context) {
                Ok(s) => s,
                Err(e) => {
                    tracing::error!("Template render failed: {}", e);
                    return (
                        StatusCode::INTERNAL_SERVER_ERROR,
                        format!("Template Error: {}", e),
                    )
                        .into_response();
                }
            }
        } else if let Some(body) = &provider.response_body {
            // Use registry.render_str for ad-hoc strings to ensure filters are available
            match state.registry.render_str(body, &context) {
                Ok(s) => s,
                Err(e) => {
                    return (
                        StatusCode::INTERNAL_SERVER_ERROR,
                        format!("Template Error: {}", e),
                    )
                        .into_response()
                }
            }
        } else {
            return (StatusCode::NOT_FOUND, "No response template defined").into_response();
        };

        let body = match provider.body_encoding.as_deref() {
            // Binary responses (audio, video): the template renders base64.
            Some("base64") => {
                use base64::prelude::*;
                let compact: String = rendered.split_whitespace().collect();
                match BASE64_STANDARD.decode(compact.as_bytes()) {
                    Ok(bytes) => axum::body::Body::from(bytes),
                    Err(e) => {
                        tracing::warn!(
                            "Provider '{}': body is not valid base64: {}",
                            provider.name,
                            e
                        );
                        axum::body::Body::from(rendered)
                    }
                }
            }
            _ => axum::body::Body::from(rendered),
        };
        let mut response = Response::new(body);
        *response.status_mut() = status;
        response.headers_mut().insert(
            axum::http::header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        );
        apply_response_headers(response.headers_mut(), provider, &state.registry, &context);
        return response.into_response();
    }

    // No matching provider found. Give the user a useful hint based on
    // runtime state: in isolated mode the most likely cause is "the user
    // forgot to put a provider in their config-dir"; in default mode it's
    // usually "this path isn't a known endpoint".
    let hint = if state.config.isolated {
        " (isolated mode — only providers from --config-dir are loaded; check /status)"
    } else {
        " (no bundled or disk provider matches; check /status for the loaded set)"
    };
    (
        StatusCode::NOT_FOUND,
        format!("No provider matched this request route.{}", hint),
    )
        .into_response()
}

pub async fn models_handler(
    Extension(state): Extension<Arc<AppState>>,
    OriginalUri(_uri): OriginalUri,
    headers: HeaderMap,
) -> impl IntoResponse {
    apply_latency(&state.config, &headers).await;

    let mut model_list = Vec::new();

    // Add models from loaded providers
    for provider in &state.registry.providers {
        model_list.push(serde_json::json!({
            "id": provider.name,
            "object": "model",
            "created": 1700000000,
            "owned_by": "vidai"
        }));
    }

    // Note: if the registry is empty (only possible in --isolated mode with
    // a config-dir that has no providers), we return an empty list rather
    // than a canned `gpt-4` entry — a hard-coded fake would mislead users
    // who deliberately locked the surface down.

    let response_json = serde_json::json!({
        "object": "list",
        "data": model_list
    });

    Response::builder()
        .header(axum::http::header::CONTENT_TYPE, "application/json")
        .body(axum::body::Body::from(
            serde_json::to_string(&response_json).unwrap(),
        ))
        .unwrap()
}

/// Transport-neutral plan for a provider stream (before SSE / AWS / WebSocket framing).
pub(crate) enum StreamPlan {
    Scenario(crate::scenario::ScenarioPlan),
    Provider(Box<ProviderStreamPlan>),
    Error {
        status: StatusCode,
        headers: HeaderMap,
        body: String,
    },
    Malformed,
}

/// One paced tick yielded by [`ProviderStreamPlan::into_raw_ticks`].
pub(crate) enum RawTick {
    Data {
        raw: String,
        event_name: Option<String>,
    },
    Empty,
    Disconnect,
    Hang,
    DropAbrupt,
}

/// Prepared non-scenario provider stream over lifecycle ticks (`on_start`, `chunks`, `on_stop`).
pub(crate) struct ProviderStreamPlan {
    pub status: StatusCode,
    pub headers: HeaderMap,
    pub chunks: Vec<Value>,
    pub context: tera::Context,
    pub lifecycle: Option<crate::provider::StreamLifecycle>,
    pub stream_fmt: Option<String>,
    pub encoding: String,
    pub aws_mode: crate::aws_event_stream::AwsPayload,
    pub is_raw_frame: bool,
    pub trickle_ms: u64,
    pub delta_delay_ms: Option<u64>,
    pub disconnect_pct: f64,
    pub stop_after_deltas: Option<usize>,
    pub turn_action: Option<String>,
    pub split_writes: bool,
    pub fragment_event: Option<String>,
    pub fragment_count: usize,
}

impl ProviderStreamPlan {
    /// Emit lifecycle events (`on_start`, chunk events, `on_stop`) on the configured trickle cadence.
    pub(crate) fn into_raw_ticks(
        self,
        state: Arc<AppState>,
    ) -> impl futures::Stream<Item = RawTick> + Send {
        let state_tuple = (
            0usize,
            self.chunks,
            self.context,
            self.lifecycle,
            state,
            self.trickle_ms,
            self.delta_delay_ms,
            self.disconnect_pct,
            self.stream_fmt,
            self.encoding,
            self.stop_after_deltas,
            self.turn_action,
        );
        stream::unfold(
            state_tuple,
            move |(
                idx,
                chunks,
                mut ctx,
                lifecycle,
                state,
                trickle_ms,
                delta_delay_ms,
                disconnect_pct,
                stream_fmt,
                encoding,
                stop_after_deltas,
                turn_action,
            )| async move {
                if disconnect_pct > 0.0 && rand::rng().random_bool(disconnect_pct / 100.0) {
                    return Some((
                        RawTick::Disconnect,
                        (
                            chunks.len() + 2,
                            chunks,
                            ctx,
                            lifecycle,
                            state,
                            trickle_ms,
                            delta_delay_ms,
                            disconnect_pct,
                            stream_fmt,
                            encoding,
                            stop_after_deltas,
                            turn_action,
                        ),
                    ));
                }
                // + 1 is necessary here in order to return DONE
                if idx > chunks.len() + 1 {
                    return None;
                }

                // Trigger configured fault action once `stop_after_deltas` deltas have emitted
                // (or at the stop tick if chunks were exhausted sooner).
                let hit_delta_cap = stop_after_deltas.is_some_and(|cap| idx > cap);
                if hit_delta_cap || idx > chunks.len() {
                    match turn_action.as_deref() {
                        Some("hang") => {
                            return Some((
                                RawTick::Hang,
                                (
                                    chunks.len() + 2,
                                    chunks,
                                    ctx,
                                    lifecycle,
                                    state,
                                    trickle_ms,
                                    delta_delay_ms,
                                    disconnect_pct,
                                    stream_fmt,
                                    encoding,
                                    stop_after_deltas,
                                    turn_action,
                                ),
                            ));
                        }
                        Some("drop") => {
                            return Some((
                                RawTick::DropAbrupt,
                                (
                                    chunks.len() + 2,
                                    chunks,
                                    ctx,
                                    lifecycle,
                                    state,
                                    trickle_ms,
                                    delta_delay_ms,
                                    disconnect_pct,
                                    stream_fmt,
                                    encoding,
                                    stop_after_deltas,
                                    turn_action,
                                ),
                            ));
                        }
                        _ => {}
                    }
                }

                let (raw_data, event_name) = render_lifecycle_tick(
                    idx,
                    &chunks,
                    &mut ctx,
                    lifecycle.as_ref(),
                    stream_fmt.as_deref(),
                    &encoding,
                    &state,
                );

                let delay_ms = match delta_delay_ms {
                    Some(_) if idx == 0 => 0,
                    Some(ms) if idx <= chunks.len() => ms,
                    _ => trickle_ms,
                };
                if delay_ms > 0 {
                    sleep(Duration::from_millis(delay_ms)).await;
                }

                let tick = match raw_data.filter(|d| !d.trim().is_empty()) {
                    Some(raw) => RawTick::Data { raw, event_name },
                    None => RawTick::Empty,
                };
                Some((
                    tick,
                    (
                        idx + 1,
                        chunks,
                        ctx,
                        lifecycle,
                        state,
                        trickle_ms,
                        delta_delay_ms,
                        disconnect_pct,
                        stream_fmt,
                        encoding,
                        stop_after_deltas,
                        turn_action,
                    ),
                ))
            },
        )
    }
}

fn render_lifecycle_tick(
    idx: usize,
    chunks: &[Value],
    ctx: &mut tera::Context,
    lifecycle: Option<&crate::provider::StreamLifecycle>,
    stream_fmt: Option<&str>,
    encoding: &str,
    state: &AppState,
) -> (Option<String>, Option<String>) {
    if idx == 0 {
        let ev = lifecycle.and_then(|lc| lc.on_start.as_ref());
        return (
            ev.and_then(|e| render_stream_event(state, e, ctx)),
            ev.and_then(|e| e.event_name.clone()),
        );
    }
    if idx <= chunks.len() {
        let chunk_index = idx - 1;
        let chunk = &chunks[chunk_index];
        ctx.insert("chunk", chunk);
        ctx.insert("chunk_index", &chunk_index);

        if let Some(ev) = lifecycle.and_then(|lc| lc.on_chunk.as_ref()) {
            let rendered = render_stream_event(state, ev, ctx).unwrap_or_else(|| chunk.to_string());
            return (Some(rendered), ev.event_name.clone());
        }
        let rendered = match stream_fmt {
            Some(fmt) => state
                .registry
                .render_str(fmt, ctx)
                .unwrap_or_else(|_| chunk.to_string()),
            None => chunk.to_string(),
        };
        return (Some(rendered), None);
    }

    if let Some(lc) = lifecycle {
        let ev = lc.on_stop.as_ref();
        return (
            ev.and_then(|e| render_stream_event(state, e, ctx)),
            ev.and_then(|e| e.event_name.clone()),
        );
    }
    let done = (encoding != "aws-event-stream").then(|| "[DONE]".to_string());
    (done, None)
}

fn render_stream_event(
    state: &AppState,
    event: &crate::provider::StreamEvent,
    ctx: &tera::Context,
) -> Option<String> {
    if let Some(tmpl) = &event.template_body {
        Some(render_inline(&state.registry, tmpl, ctx))
    } else {
        event
            .template_path
            .as_deref()
            .map(|path| render_path(&state.registry, path, ctx))
    }
}

/// Resolve scenario, status/chaos, body chunking, and pacing into a shared [`StreamPlan`].
pub(crate) fn prepare_provider_stream(
    state: &Arc<AppState>,
    provider: &ProviderConfig,
    stream_config: &crate::provider::ProviderStreamConfig,
    chaos: ChaosOutcome,
    headers: &HeaderMap,
    query_params: &HashMap<String, String>,
    mut base_context: tera::Context,
) -> StreamPlan {
    if let ChaosOutcome::Malformed = chaos {
        return StreamPlan::Malformed;
    }

    apply_request_mapping(provider, &state.registry, &mut base_context);

    let scenario_def =
        match crate::scenario::resolve_match(provider, &state.registry, headers, &base_context) {
            Some(crate::scenario::ScenarioMatch::File(id)) => {
                return StreamPlan::Scenario(crate::scenario::prepare(
                    state,
                    provider,
                    &mut base_context,
                    &id,
                    true,
                    headers,
                ));
            }
            Some(crate::scenario::ScenarioMatch::Definition(id, def)) => {
                crate::scenario::apply_definition_overrides(
                    &id,
                    &def,
                    &state.registry,
                    &mut base_context,
                );
                if def.outcome.as_deref() == Some("error") {
                    let (err_status, err_body) = crate::scenario::render_definition_error(
                        &def,
                        &state.registry,
                        &base_context,
                    );
                    base_context.insert("status_code", &err_status.as_u16());
                    let mut err_headers = HeaderMap::new();
                    apply_response_headers(
                        &mut err_headers,
                        provider,
                        &state.registry,
                        &base_context,
                    );
                    return StreamPlan::Error {
                        status: err_status,
                        headers: err_headers,
                        body: err_body,
                    };
                }
                Some(def)
            }
            None => None,
        };

    let (stream_status, _) = resolve_status_code(
        chaos,
        headers,
        query_params,
        provider.status_code.as_deref(),
        &base_context,
        state,
    );
    if stream_status.is_client_error() || stream_status.is_server_error() {
        let (extra_headers, body) =
            render_error_parts(state, provider, stream_status, &mut base_context);
        return StreamPlan::Error {
            status: stream_status,
            headers: extra_headers,
            body,
        };
    }

    let chunks = resolve_stream_chunks(
        provider,
        &state.registry,
        &base_context,
        scenario_def.as_deref(),
    );
    base_context.insert("chunk_count", &chunks.len());
    let stream_text: String = chunks.iter().filter_map(|c| c.as_str()).collect();
    base_context.insert("stream_text", &stream_text);
    base_context.insert("status_code", &stream_status.as_u16());

    let mut extra_headers = HeaderMap::new();
    apply_response_headers(&mut extra_headers, provider, &state.registry, &base_context);

    let mut trickle_ms = headers
        .get("x-vidai-chaos-trickle")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(state.config.chaos.trickle_ms);
    if trickle_ms == 0 {
        trickle_ms = 20;
    }
    let delta_delay_ms = scenario_def.as_ref().and_then(|d| d.delta_delay_ms);
    let stop_after_deltas = scenario_def.as_ref().and_then(|d| d.stop_after_deltas);
    let turn_action = scenario_def.as_ref().and_then(|d| d.turn_action.clone());
    let split_writes = scenario_def.as_ref().is_some_and(|d| d.split_writes);
    let fragment_event = scenario_def.as_ref().and_then(|d| d.fragment_event.clone());
    let fragment_count = scenario_def
        .as_ref()
        .and_then(|d| d.fragment_count)
        .unwrap_or(3)
        .max(2);
    let disconnect_pct = headers
        .get("x-vidai-chaos-disconnect")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<f64>().ok())
        .unwrap_or(state.config.chaos.disconnect_pct)
        .clamp(0.0, 100.0);

    StreamPlan::Provider(Box::new(ProviderStreamPlan {
        status: stream_status,
        headers: extra_headers,
        chunks,
        context: base_context,
        lifecycle: stream_config.lifecycle.clone(),
        stream_fmt: stream_config.format.clone(),
        encoding: stream_config.encoding.clone().unwrap_or_default(),
        aws_mode: crate::aws_event_stream::AwsPayload::from_config(
            stream_config.aws_payload.as_deref(),
        ),
        is_raw_frame: stream_config.frame_format.as_deref() == Some("raw"),
        trickle_ms,
        delta_delay_ms,
        disconnect_pct,
        stop_after_deltas,
        turn_action,
        split_writes,
        fragment_event,
        fragment_count,
    }))
}

fn encode_http_tick(
    tick: RawTick,
    encoding: &str,
    aws_mode: crate::aws_event_stream::AwsPayload,
    is_raw_frame: bool,
) -> Option<axum::body::Bytes> {
    match tick {
        RawTick::Disconnect | RawTick::Hang | RawTick::DropAbrupt => None,
        RawTick::Empty => Some(axum::body::Bytes::new()),
        RawTick::Data { raw, event_name } => {
            if encoding == "aws-event-stream" {
                let bytes = crate::aws_event_stream::AwsEventStreamEncoder::encode_template_output(
                    &raw, aws_mode,
                );
                return Some(axum::body::Bytes::from(bytes));
            }
            if is_raw_frame {
                let mut buf = Vec::new();
                let mut prev_blank = false;
                for line in raw.lines() {
                    let trimmed = line.trim();
                    if trimmed.is_empty() {
                        if !prev_blank {
                            buf.extend_from_slice(b"\n");
                            prev_blank = true;
                        }
                    } else {
                        buf.extend_from_slice(trimmed.as_bytes());
                        buf.extend_from_slice(b"\n");
                        prev_blank = false;
                    }
                }
                if !prev_blank {
                    buf.extend_from_slice(b"\n");
                }
                return Some(axum::body::Bytes::from(buf));
            }
            let minified = minify_json(raw);
            let mut buf = Vec::new();
            if let Some(name) = event_name {
                buf.extend_from_slice(format!("event: {}\n", name).as_bytes());
            }
            for line in minified.lines().map(str::trim).filter(|l| !l.is_empty()) {
                buf.extend_from_slice(format!("data: {}\n", line).as_bytes());
            }
            buf.extend_from_slice(b"\n");
            Some(axum::body::Bytes::from(buf))
        }
    }
}

pub async fn streaming_handler(
    Extension(state): Extension<Arc<AppState>>,
    OriginalUri(uri): OriginalUri,
    headers: HeaderMap,
    Query(query_params): Query<HashMap<String, String>>,
    Json(request_json): Json<Value>,
) -> Response {
    let path = uri.path();
    let stream_chaos = roll_chaos(&state.config, &headers);
    if let ChaosOutcome::Malformed = stream_chaos {
        let mut resp = Response::new(axum::body::Body::from(
            "This is not valid JSON { missing_brace",
        ));
        *resp.status_mut() = StatusCode::OK;
        return resp;
    }

    if let Some(provider_ref) = state.registry.find_provider(path) {
        let provider = provider_ref.clone();
        if let Some(stream_config) = provider.stream.clone() {
            let header_map = headers_to_map(&headers);
            let path_segments = path_segments_of(path);
            let base_context = Replacer::build_context(
                Some(&request_json),
                &header_map,
                &query_params,
                &path_segments,
                &request_model(&request_json, path, &provider.name),
            );

            match prepare_provider_stream(
                &state,
                &provider,
                &stream_config,
                stream_chaos,
                &headers,
                &query_params,
                base_context,
            ) {
                StreamPlan::Malformed => {
                    let mut resp = Response::new(axum::body::Body::from(
                        "This is not valid JSON { missing_brace",
                    ));
                    *resp.status_mut() = StatusCode::OK;
                    return resp;
                }
                StreamPlan::Error {
                    status,
                    headers: extra_headers,
                    body,
                } => {
                    let mut resp = Response::new(axum::body::Body::from(body));
                    *resp.status_mut() = status;
                    resp.headers_mut().insert(
                        axum::http::header::CONTENT_TYPE,
                        HeaderValue::from_static("application/json"),
                    );
                    resp.headers_mut().extend(extra_headers);
                    return resp;
                }
                StreamPlan::Scenario(plan) => {
                    return crate::scenario::into_http_response(plan);
                }
                StreamPlan::Provider(plan) => {
                    use futures::StreamExt;

                    let stream_status = plan.status;
                    let extra_headers = plan.headers.clone();
                    let encoding = plan.encoding.clone();
                    let aws_mode = plan.aws_mode;
                    let is_raw_frame = plan.is_raw_frame;
                    let ticks = plan.into_raw_ticks(state.clone());
                    let stream = ticks
                        .take_while(|tick| {
                            futures::future::ready(!matches!(
                                tick,
                                RawTick::Disconnect | RawTick::Hang | RawTick::DropAbrupt
                            ))
                        })
                        .filter_map(move |tick| {
                            let item = encode_http_tick(tick, &encoding, aws_mode, is_raw_frame)
                                .map(Ok::<_, Infallible>);
                            futures::future::ready(item)
                        });

                    let body = axum::body::Body::from_stream(stream);
                    let mut response = Response::new(body);
                    *response.status_mut() = stream_status;

                    if provider.stream.as_ref().unwrap().encoding.as_deref()
                        == Some("aws-event-stream")
                    {
                        response.headers_mut().insert(
                            axum::http::header::CONTENT_TYPE,
                            HeaderValue::from_static("application/vnd.amazon.eventstream"),
                        );
                    } else {
                        response.headers_mut().insert(
                            axum::http::header::CONTENT_TYPE,
                            HeaderValue::from_static("text/event-stream"),
                        );
                        response.headers_mut().insert(
                            axum::http::header::CACHE_CONTROL,
                            HeaderValue::from_static("no-cache"),
                        );
                        response.headers_mut().insert(
                            axum::http::header::CONNECTION,
                            HeaderValue::from_static("keep-alive"),
                        );
                    }
                    response.headers_mut().extend(extra_headers);
                    return response;
                }
            }
        }
    }

    // No provider or stream config found
    (
        StatusCode::NOT_FOUND,
        "No streaming configuration found for this provider.",
    )
        .into_response()
}

/// Convert an HTTP `HeaderMap` into a string map for Tera context binding.
pub(crate) fn headers_to_map(headers: &HeaderMap) -> HashMap<String, String> {
    let mut header_map = HashMap::new();
    for (k, v) in headers.iter() {
        header_map.insert(k.to_string(), v.to_str().unwrap_or_default().to_string());
    }
    header_map
}

/// Split a URI path into non-empty segments for Tera context binding.
pub(crate) fn path_segments_of(path: &str) -> Vec<String> {
    path.split('/')
        .filter(|s| !s.is_empty())
        .map(|s| s.to_string())
        .collect()
}

/// Evaluate `provider.request_mapping` expressions and insert them into `context`.
pub(crate) fn apply_request_mapping(
    provider: &ProviderConfig,
    registry: &ProviderRegistry,
    context: &mut tera::Context,
) {
    for (key, expr) in &provider.request_mapping {
        match registry.render_str(expr, context) {
            Ok(val) => context.insert(key, &val),
            Err(e) => {
                tracing::warn!("Failed to evaluate mapping '{}': {}", key, e);
            }
        }
    }
}

/// Render a provider's configured `response_template` or inline `response_body`.
pub(crate) fn render_provider_body(
    provider: &ProviderConfig,
    registry: &ProviderRegistry,
    context: &tera::Context,
) -> String {
    if let Some(template_path) = &provider.response_template {
        render_path(registry, template_path, context)
    } else if let Some(body) = &provider.response_body {
        render_inline(registry, body, context)
    } else {
        String::new()
    }
}

/// Split text into fixed-width Unicode scalar value chunks (never splits mid-UTF-8 codepoint).
pub(crate) fn chunk_text_by_chars(text: &str, width: usize) -> Vec<serde_json::Value> {
    if text.is_empty() {
        return Vec::new();
    }
    let width = width.max(1);
    let chars: Vec<char> = text.chars().collect();
    chars
        .chunks(width)
        .map(|chunk| serde_json::Value::String(chunk.iter().collect()))
        .collect()
}

fn resolve_stream_chunks(
    provider: &ProviderConfig,
    registry: &ProviderRegistry,
    ctx: &tera::Context,
    scenario_def: Option<&crate::provider::ScenarioDefinition>,
) -> Vec<serde_json::Value> {
    let chunk_chars = scenario_def.and_then(|d| d.chunk_chars);
    if let Some(source) = scenario_def.and_then(|d| d.text_source.as_deref()) {
        let text = match source {
            "last_user" => ctx
                .get("last_user_text")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string(),
            "first_user" => ctx
                .get("first_user_text")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string(),
            "static" => scenario_def
                .and_then(|d| d.text.as_deref())
                .map(|t| render_inline(registry, t, ctx))
                .unwrap_or_default(),
            _ => String::new(),
        };
        return match chunk_chars {
            Some(width) => chunk_text_by_chars(&text, width),
            None => text
                .split_whitespace()
                .map(|w| serde_json::Value::String(format!("{w} ")))
                .collect(),
        };
    }

    let full_response = render_provider_body(provider, registry, ctx);
    let (content_val, has_tool_calls) = extract_content_value(&full_response);
    if has_tool_calls {
        vec![content_val]
    } else if let Some(s) = content_val.as_str() {
        match chunk_chars {
            Some(width) => chunk_text_by_chars(s, width),
            None => s
                .split_whitespace()
                .map(|w| serde_json::Value::String(format!("{w} ")))
                .collect(),
        }
    } else {
        vec![content_val]
    }
}

/// Render error body and response headers using the provider's `error_template`.
pub(crate) fn render_error_parts(
    state: &Arc<AppState>,
    provider: &ProviderConfig,
    status: StatusCode,
    context: &mut tera::Context,
) -> (HeaderMap, String) {
    context.insert("status_code", &status.as_u16());
    let chosen_template = provider
        .error_template
        .as_deref()
        .or(provider.response_template.as_deref());
    let body = if let Some(tpl) = chosen_template {
        render_path(&state.registry, tpl, context)
    } else if let Some(b) = &provider.response_body {
        render_inline(&state.registry, b, context)
    } else {
        String::new()
    };
    let mut headers = HeaderMap::new();
    apply_response_headers(&mut headers, provider, &state.registry, context);
    (headers, body)
}

/// Render a non-streaming JSON error response using the provider's `error_template`.
pub(crate) fn render_error_response(
    state: &Arc<AppState>,
    provider: &ProviderConfig,
    status: StatusCode,
    context: &mut tera::Context,
) -> Response {
    let (headers, body) = render_error_parts(state, provider, status, context);
    let mut resp = Response::new(axum::body::Body::from(body));
    *resp.status_mut() = status;
    resp.headers_mut().insert(
        axum::http::header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    resp.headers_mut().extend(headers);
    resp
}

/// The model a response should report: the request's `model` field, else the
/// model in the URL (Gemini/Vertex `.../models/{model}:action`, Bedrock
/// `/model/{id}/...`), else `fallback` (the provider name).
pub(crate) fn request_model(request_json: &Value, path: &str, fallback: &str) -> String {
    if let Some(m) = request_json
        .get("model")
        .and_then(Value::as_str)
        .filter(|m| !m.is_empty())
    {
        return m.to_string();
    }
    let segments: Vec<&str> = path.split('/').filter(|s| !s.is_empty()).collect();
    for (i, seg) in segments.iter().enumerate() {
        if (*seg == "models" || *seg == "model") && i + 1 < segments.len() {
            let id = segments[i + 1].split(':').next().unwrap_or_default();
            if !id.is_empty() {
                return id.to_string();
            }
        }
    }
    fallback.to_string()
}

/// Parse a request body into the template's `json` value.
///
/// - JSON -> as is
/// - multipart/form-data -> an object of its fields; file parts become
///   `{"filename", "content_type", "size"}`
/// - empty or anything else -> `{}`
async fn parse_request_body(headers: &HeaderMap, body: axum::body::Bytes) -> Value {
    let content_type = headers
        .get(axum::http::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default();
    if let Ok(boundary) = multer::parse_boundary(content_type) {
        let stream = futures::stream::once(async move { Ok::<_, std::io::Error>(body) });
        let mut form = multer::Multipart::new(stream, boundary);
        let mut fields = serde_json::Map::new();
        while let Ok(Some(field)) = form.next_field().await {
            let name = field.name().unwrap_or_default().to_string();
            let file = field.file_name().map(str::to_string);
            let part_type = field.content_type().map(|m| m.to_string());
            let data = field.bytes().await.unwrap_or_default();
            let value = match file {
                Some(filename) => serde_json::json!({
                    "filename": filename, "content_type": part_type, "size": data.len()
                }),
                None => Value::String(String::from_utf8_lossy(&data).into_owned()),
            };
            fields.insert(name, value);
        }
        return Value::Object(fields);
    }
    if body.iter().all(u8::is_ascii_whitespace) {
        return Value::Object(Default::default());
    }
    serde_json::from_slice(&body).unwrap_or_else(|e| {
        tracing::debug!(
            "Request body is not JSON ({}); templates see an empty `json`",
            e
        );
        Value::Object(Default::default())
    })
}

/// Add the provider's `response_headers`, rendered against `ctx`.
/// Empty values are skipped; invalid names or values are logged and skipped.
pub(crate) fn apply_response_headers(
    target: &mut axum::http::HeaderMap,
    provider: &crate::provider::ProviderConfig,
    registry: &crate::provider::ProviderRegistry,
    ctx: &tera::Context,
) {
    for (name, tmpl) in &provider.response_headers {
        let value = render_inline(registry, tmpl, ctx);
        let value = value.trim();
        if value.is_empty() {
            continue;
        }
        match (
            axum::http::HeaderName::from_bytes(name.as_bytes()),
            HeaderValue::from_str(value),
        ) {
            (Ok(n), Ok(v)) => {
                target.insert(n, v);
            }
            _ => tracing::warn!(
                "Provider '{}': invalid response header {}: {:?}",
                provider.name,
                name,
                value
            ),
        }
    }
}

/// Render a registered template; a failure is logged and renders as empty.
pub(crate) fn render_path(
    registry: &crate::provider::ProviderRegistry,
    path: &str,
    ctx: &tera::Context,
) -> String {
    registry.tera.render(path, ctx).unwrap_or_else(|e| {
        tracing::warn!(
            "Template '{}' failed to render: {}",
            path,
            render_error_chain(&e)
        );
        String::new()
    })
}

/// Render an inline template string; a failure is logged and renders as empty.
pub(crate) fn render_inline(
    registry: &crate::provider::ProviderRegistry,
    tmpl: &str,
    ctx: &tera::Context,
) -> String {
    registry.render_str(tmpl, ctx).unwrap_or_else(|e| {
        let preview: String = tmpl.chars().take(60).collect();
        tracing::warn!(
            "Inline template '{}…' failed to render: {}",
            preview,
            render_error_chain(&e)
        );
        String::new()
    })
}

/// Tera hides the useful cause (e.g. "Variable `x` not found") in the source chain.
fn render_error_chain(e: &tera::Error) -> String {
    let mut msg = e.to_string();
    let mut src = std::error::Error::source(e);
    while let Some(cause) = src {
        msg.push_str(": ");
        msg.push_str(&cause.to_string());
        src = cause.source();
    }
    msg
}

fn minify_json(s: String) -> String {
    let trimmed = s.trim();
    if (trimmed.starts_with('{') && trimmed.ends_with('}'))
        || (trimmed.starts_with('[') && trimmed.ends_with(']'))
    {
        if let Ok(json) = serde_json::from_str::<serde_json::Value>(trimmed) {
            return serde_json::to_string(&json).unwrap_or(s);
        }
    }
    s
}

fn extract_content_value(json_str: &str) -> (serde_json::Value, bool) {
    // Try to parse as JSON
    if let Ok(json) = serde_json::from_str::<serde_json::Value>(json_str) {
        tracing::debug!("Extracting content from JSON: {:?}", json);
        // OpenAI format: choices[0].message.content or tool_calls
        if let Some(choices) = json.get("choices").and_then(|c| c.as_array()) {
            if let Some(first_choice) = choices.first() {
                // Legacy /v1/completions: choices[0].text
                if let Some(text) = first_choice.get("text").filter(|t| t.is_string()) {
                    return (text.clone(), false);
                }
                if let Some(message) = first_choice.get("message") {
                    // Check for tool_calls first
                    if let Some(tool_calls) = message.get("tool_calls") {
                        return (tool_calls.clone(), true);
                    }
                    if let Some(content) = message.get("content") {
                        return (content.clone(), false);
                    }
                }
            }
        }

        // OpenAI Responses API: output[].type=="message" -> content[0].text
        if let Some(output_arr) = json.get("output").and_then(|o| o.as_array()) {
            for item in output_arr {
                if item.get("type").and_then(|t| t.as_str()) == Some("function_call") {
                    return (serde_json::json!([item]), true);
                }
                if item.get("type").and_then(|t| t.as_str()) == Some("message") {
                    if let Some(content_arr) = item.get("content").and_then(|c| c.as_array()) {
                        if let Some(first_block) = content_arr.first() {
                            if let Some(text) = first_block.get("text") {
                                return (text.clone(), false);
                            }
                        }
                    }
                }
            }
        }
        // Bedrock Converse: output.message.content[0].text
        if let Some(output) = json.get("output") {
            if let Some(message) = output.get("message") {
                if let Some(content_arr) = message.get("content").and_then(|c| c.as_array()) {
                    if let Some(first_block) = content_arr.first() {
                        if let Some(text) = first_block.get("text") {
                            return (text.clone(), false);
                        }
                    }
                }
            }
        }
        // Anthropic format: content[0].text OR content[0].type == "tool_use".
        // A tool_use-first content block is the Anthropic analogue of OpenAI
        // tool_calls — emit as a single structured chunk so the streaming
        // template can render it as a typed content_block_start/delta rather
        // than word-chunking the entire JSON body as text.
        if let Some(content) = json.get("content").and_then(|c| c.as_array()) {
            if let Some(first_block) = content.first() {
                if first_block.get("type").and_then(|t| t.as_str()) == Some("tool_use") {
                    return (first_block.clone(), true);
                }
                if let Some(text) = first_block.get("text") {
                    return (text.clone(), false);
                }
            }
        }
        // Gemini/Vertex format: candidates[0].content.parts[0] is either
        // `{text: ...}` (text response) or `{functionCall: ...}` (tool call).
        // functionCall goes down the same "single structured chunk" path as
        // OpenAI tool_calls / Anthropic tool_use so streaming doesn't try to
        // word-chunk the JSON body.
        if let Some(candidates) = json.get("candidates").and_then(|c| c.as_array()) {
            if let Some(first_candidate) = candidates.first() {
                if let Some(content) = first_candidate.get("content") {
                    if let Some(parts) = content.get("parts").and_then(|p| p.as_array()) {
                        if let Some(first_part) = parts.first() {
                            if first_part.get("functionCall").is_some() {
                                return (first_part.clone(), true);
                            }
                            if let Some(text) = first_part.get("text") {
                                return (text.clone(), false);
                            }
                        }
                    }
                }
            }
        }
    }
    // Fallback: raw string
    (serde_json::Value::String(json_str.to_string()), false)
}

pub async fn echo_handler(
    Extension(state): Extension<Arc<AppState>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    // Apply latency simulation (consistent with mock_handler)
    apply_latency(&state.config, &headers).await;

    let mut response = Response::new(axum::body::Body::from(body));
    response.headers_mut().insert(
        axum::http::header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    response
}

#[cfg(test)]
mod tests {
    use super::chunk_text_by_chars;

    #[test]
    fn chunk_text_by_chars_never_splits_multibyte_codepoints() {
        let chunks = chunk_text_by_chars("ab🚀世界!é", 3);
        let strs: Vec<&str> = chunks.iter().map(|v| v.as_str().unwrap()).collect();
        assert_eq!(strs, vec!["ab🚀", "世界!", "é"]);
        assert_eq!(strs.concat(), "ab🚀世界!é");
        assert!(chunk_text_by_chars("", 3).is_empty());
    }
}
