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
 * Scenario playback: replay a scripted response picked per request.
 *
 * A provider opts in with `scenarios: { dir, key }`. The scenario id comes from
 * the `X-Vidai-Scenario` header, or from rendering `key` (e.g. the model name).
 * Files live in `<config-dir>/scenarios/<dir>/` and are Tera templates:
 *
 *   <id>.sse     full stream, sent event by event (blank-line separated)
 *   <id>.body    non-streaming body (also `.json`)
 *   <id>.status  optional status code
 *
 * Each stream event is its own network write. SSE comment directives,
 * stripped before sending, control timing, read boundaries and faults:
 *
 *   :vidai-delay <ms>             wait this long before sending the event
 *   :vidai-split                  end the current write here, mid-event
 *   :vidai-ping                   WebSocket: send a ping frame (HTTP: ignored)
 *   :vidai-close [code] [reason]  WebSocket: send a close frame (default 1000)
 *                                 and end the connection; HTTP: end the stream
 *   :vidai-cut                    drop the connection with no close or end
 *   :vidai-hang                   stop sending; keep the connection open
 *
 * Ping, close, cut and hang act after the event they appear in has been
 * sent; put one in its own blank-line-separated block to place it between
 * events (a `:vidai-delay` in that block waits before acting).
 */

use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::Response;
use std::time::Duration;

use crate::handlers::{apply_response_headers, render_inline, render_path, AppState};
use crate::provider::{ProviderConfig, ProviderRegistry, ScenarioDefinition};

pub(crate) const HEADER: &str = "x-vidai-scenario";

/// Template names that may hold each part of a scenario, in lookup order.
const STREAM_EXT: &[&str] = &["sse", "sse.j2"];
const BODY_EXT: &[&str] = &["body", "body.j2", "json", "json.j2"];
const STATUS_EXT: &[&str] = &["status", "status.j2"];

/// Matched scenario target for the current request.
pub(crate) enum ScenarioMatch {
    File(String),
    Definition(String, Box<ScenarioDefinition>),
}

/// Resolve the scenario match for this request, if any.
///
/// Precedence for non-empty ids (from `X-Vidai-Scenario` header, else `scenarios.key`):
/// 1. File-based script under `scenarios/<dir>/<id>.*` (lets disk `--config-dir` scripts override YAML presets).
/// 2. Declarative YAML `scenarios.definitions.<id>`.
/// 3. If `fallback_to_provider` is true and the id came from `scenarios.key`, return `None` so normal
///    provider rendering runs. Otherwise return `Some(ScenarioMatch::File(id))` so missing scenarios
///    fail loudly as before.
pub(crate) fn resolve_match(
    provider: &ProviderConfig,
    registry: &ProviderRegistry,
    headers: &HeaderMap,
    ctx: &tera::Context,
) -> Option<ScenarioMatch> {
    let cfg = provider.scenarios.as_ref()?;
    let (id, from_header) = if let Some(id) = headers.get(HEADER).and_then(|v| v.to_str().ok()) {
        let trimmed = id.trim();
        if !trimmed.is_empty() {
            (trimmed.to_string(), true)
        } else {
            (String::new(), false)
        }
    } else {
        (String::new(), false)
    };

    let id = if !id.is_empty() {
        id
    } else {
        let key = cfg.key.as_deref()?;
        let rendered = render_inline(registry, key, ctx);
        let trimmed = rendered.trim();
        if trimmed.is_empty() {
            return None;
        }
        trimmed.to_string()
    };

    if find(registry, &cfg.dir, &id, STREAM_EXT).is_some()
        || find(registry, &cfg.dir, &id, BODY_EXT).is_some()
    {
        return Some(ScenarioMatch::File(id));
    }

    if let Some(def) = cfg.definitions.get(&id) {
        return Some(ScenarioMatch::Definition(id, Box::new(def.clone())));
    }

    if !from_header && cfg.fallback_to_provider {
        None
    } else {
        Some(ScenarioMatch::File(id))
    }
}

/// Render metadata and failure/error context fields from a declarative [`ScenarioDefinition`].
pub(crate) fn apply_definition_overrides(
    id: &str,
    def: &ScenarioDefinition,
    registry: &ProviderRegistry,
    ctx: &mut tera::Context,
) {
    ctx.insert("scenario", id);
    if let Some(model_tmpl) = &def.response_model {
        let rendered = render_inline(registry, model_tmpl, ctx);
        let trimmed = rendered.trim();
        if !trimmed.is_empty() {
            ctx.insert("model", trimmed);
        }
    }
    if let Some(in_tmpl) = &def.input_tokens {
        let rendered = render_inline(registry, in_tmpl, ctx);
        let trimmed = rendered.trim();
        if !trimmed.is_empty() {
            ctx.insert("input_tokens", trimmed);
        }
    }
    if let Some(out_tmpl) = &def.output_tokens {
        let rendered = render_inline(registry, out_tmpl, ctx);
        if let Ok(n) = rendered.trim().parse::<u64>() {
            ctx.insert("output_tokens", &n);
            let mut usage = ctx
                .get("usage_override")
                .and_then(|v| v.as_object())
                .cloned()
                .unwrap_or_default();
            usage.insert("output".to_string(), serde_json::Value::from(n));
            ctx.insert("usage_override", &usage);
        }
    }
    if def.outcome.as_deref() == Some("failed") {
        ctx.insert("stream_outcome", "failed");
        let code = def
            .error
            .as_ref()
            .and_then(|e| e.code.as_deref())
            .map(|c| render_inline(registry, c, ctx))
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| "server_error".to_string());
        let message = def
            .error
            .as_ref()
            .and_then(|e| e.message.as_deref())
            .map(|m| render_inline(registry, m, ctx))
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| "Simulated mock stream failure.".to_string());
        ctx.insert(
            "stream_error",
            &serde_json::json!({
                "code": code.trim(),
                "message": message.trim(),
            }),
        );
    }
}

/// Build `(status, json_body)` for a scenario with `outcome: "error"`.
pub(crate) fn render_definition_error(
    def: &ScenarioDefinition,
    registry: &ProviderRegistry,
    ctx: &tera::Context,
) -> (StatusCode, String) {
    let err_cfg = def.error.as_ref();
    let raw_status = err_cfg.and_then(|e| e.status).unwrap_or(500);
    let status = StatusCode::from_u16(raw_status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    let err_type = err_cfg
        .and_then(|e| e.error_type.as_deref())
        .map(|s| render_inline(registry, s, ctx))
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| {
            if status == StatusCode::TOO_MANY_REQUESTS {
                "rate_limit_exceeded".to_string()
            } else if status.is_server_error() {
                "server_error".to_string()
            } else {
                "invalid_request_error".to_string()
            }
        });
    let code = err_cfg
        .and_then(|e| e.code.as_deref())
        .map(|s| render_inline(registry, s, ctx))
        .filter(|s| !s.trim().is_empty());
    let message = err_cfg
        .and_then(|e| e.message.as_deref())
        .map(|s| render_inline(registry, s, ctx))
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| format!("Mock error response (HTTP {}).", status.as_u16()));
    let param = err_cfg.and_then(|e| e.param.as_deref());

    let body = serde_json::json!({
        "error": {
            "message": message.trim(),
            "type": err_type.trim(),
            "param": param,
            "code": code.as_deref().map(str::trim),
        }
    });
    (status, body.to_string())
}

fn find(registry: &ProviderRegistry, dir: &str, id: &str, exts: &[&str]) -> Option<String> {
    exts.iter()
        .map(|ext| format!("scenarios/{dir}/{id}.{ext}"))
        .find(|name| registry.tera.templates.contains_key(name))
}

/// One blank-line-separated scenario stream event with its parsed directives.
#[derive(Debug, Clone)]
pub(crate) struct ScenarioEvent {
    pub delay: Option<Duration>,
    /// Raw event lines with all `:vidai-*` directives stripped, used by
    /// non-SSE transports (such as WebSocket) to extract JSON payloads.
    pub text: String,
    /// Pre-split SSE wire writes honoring `:vidai-split`. Empty for a block
    /// that holds only directives.
    pub writes: Vec<Write>,
    /// Connection actions to take after this event has been sent.
    pub actions: Vec<Directive>,
}

/// A connection-level action scripted with a `:vidai-*` directive.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Directive {
    Ping,
    Close { code: u16, reason: String },
    Cut,
    Hang,
}

impl Directive {
    fn parse(line: &str) -> Option<Self> {
        let line = line.trim();
        if line == ":vidai-ping" {
            return Some(Directive::Ping);
        }
        if line == ":vidai-cut" {
            return Some(Directive::Cut);
        }
        if line == ":vidai-hang" {
            return Some(Directive::Hang);
        }
        let rest = line.strip_prefix(":vidai-close")?;
        if !(rest.is_empty() || rest.starts_with(char::is_whitespace)) {
            return None;
        }
        let rest = rest.trim();
        let (code, reason) = match rest.split_once(char::is_whitespace) {
            Some((c, r)) => (c, r.trim()),
            None => (rest, ""),
        };
        let code = if code.is_empty() {
            1000
        } else {
            code.parse().unwrap_or(1000)
        };
        Some(Directive::Close {
            code,
            reason: reason.to_string(),
        })
    }
}

fn is_directive_line(line: &str) -> bool {
    let t = line.trim();
    t.starts_with(":vidai-delay") || t == ":vidai-split" || Directive::parse(t).is_some()
}

/// Transport-neutral result of resolving and rendering a scenario.
pub(crate) enum ScenarioPlan {
    Body {
        status: StatusCode,
        headers: HeaderMap,
        body: String,
    },
    Stream {
        status: StatusCode,
        headers: HeaderMap,
        events: Vec<ScenarioEvent>,
        default_gap: Option<Duration>,
        aws: bool,
        aws_payload: Option<String>,
    },
}

/// Resolve and render scenario `id` into a transport-neutral [`ScenarioPlan`].
pub(crate) fn prepare(
    state: &AppState,
    provider: &ProviderConfig,
    ctx: &mut tera::Context,
    id: &str,
    streaming: bool,
    headers: &HeaderMap,
) -> ScenarioPlan {
    let registry = &state.registry;
    let dir = provider
        .scenarios
        .as_ref()
        .map(|c| c.dir.as_str())
        .unwrap_or_default();
    let stream_tpl = find(registry, dir, id, STREAM_EXT);
    let body_tpl = find(registry, dir, id, BODY_EXT);

    if stream_tpl.is_none() && body_tpl.is_none() {
        // A mis-wired test should fail loudly, not get a default answer.
        let msg = format!(
            "Unknown scenario '{id}' for provider '{}' (looked in scenarios/{dir}/)",
            provider.name
        );
        tracing::warn!("{msg}");
        let body =
            serde_json::json!({"error": {"message": msg, "type": "vidaimock_scenario_not_found"}});
        return ScenarioPlan::Body {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            headers: HeaderMap::new(),
            body: body.to_string(),
        };
    }

    let status = find(registry, dir, id, STATUS_EXT)
        .map(|t| render_path(registry, &t, ctx))
        .and_then(|s| s.trim().parse::<u16>().ok())
        .and_then(|c| StatusCode::from_u16(c).ok())
        .unwrap_or(StatusCode::OK);
    ctx.insert("status_code", &status.as_u16());
    ctx.insert("scenario", id);

    let mut resp_headers = HeaderMap::new();
    apply_response_headers(&mut resp_headers, provider, registry, ctx);

    let is_error = status.is_client_error() || status.is_server_error();
    match (streaming && !is_error, &stream_tpl, &body_tpl) {
        (true, Some(tpl), _) => {
            let script = render_path(registry, tpl, ctx);
            let trickle = headers
                .get("x-vidai-chaos-trickle")
                .and_then(|v| v.to_str().ok())
                .and_then(|v| v.parse::<u64>().ok())
                .unwrap_or(state.config.chaos.trickle_ms);
            ScenarioPlan::Stream {
                status,
                headers: resp_headers,
                events: parse_events(&script),
                default_gap: (trickle > 0).then(|| Duration::from_millis(trickle)),
                aws: provider.stream.as_ref().and_then(|s| s.encoding.as_deref())
                    == Some("aws-event-stream"),
                aws_payload: provider.stream.as_ref().and_then(|s| s.aws_payload.clone()),
            }
        }
        (_, _, Some(tpl)) => ScenarioPlan::Body {
            status,
            headers: resp_headers,
            body: render_path(registry, tpl, ctx),
        },
        // Error status with only a stream file: send it as a plain body.
        (_, Some(tpl), None) => ScenarioPlan::Body {
            status,
            headers: resp_headers,
            body: render_path(registry, tpl, ctx),
        },
        (_, None, None) => unreachable!(),
    }
}

/// Answer the HTTP request from scenario `id`.
pub(crate) async fn respond(
    state: &AppState,
    provider: &ProviderConfig,
    ctx: &mut tera::Context,
    id: &str,
    streaming: bool,
    headers: &HeaderMap,
) -> Response {
    into_http_response(prepare(state, provider, ctx, id, streaming, headers))
}

pub(crate) fn into_http_response(plan: ScenarioPlan) -> Response {
    match plan {
        ScenarioPlan::Body {
            status,
            headers,
            body,
        } => {
            let mut resp = json_response(status, body);
            *resp.status_mut() = status;
            resp.headers_mut().extend(headers);
            resp
        }
        ScenarioPlan::Stream {
            status,
            headers,
            events,
            default_gap,
            aws,
            aws_payload,
        } => {
            let mut resp = http_stream_response(events, default_gap, aws, aws_payload.as_deref());
            *resp.status_mut() = status;
            resp.headers_mut().extend(headers);
            resp
        }
    }
}

fn json_response(status: StatusCode, body: String) -> Response {
    let mut resp = Response::new(axum::body::Body::from(body));
    *resp.status_mut() = status;
    resp.headers_mut().insert(
        axum::http::header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    resp
}

/// One network write: bytes to send, after waiting `delay`.
#[derive(Debug, PartialEq, Clone)]
pub(crate) struct Write {
    pub delay: Option<Duration>,
    pub bytes: Vec<u8>,
}

/// Parse a rendered SSE scenario script into structured events (for WebSocket/SSE).
pub(crate) fn parse_events(script: &str) -> Vec<ScenarioEvent> {
    split_events(script)
        .into_iter()
        .map(|event| {
            let writes = sse_writes(&event);
            let delay = event
                .lines()
                .find_map(|l| l.trim().strip_prefix(":vidai-delay"))
                .and_then(|ms| ms.trim().parse::<u64>().ok())
                .map(Duration::from_millis);
            let text = event
                .lines()
                .map(str::trim)
                .filter(|line| !line.is_empty() && !is_directive_line(line))
                .collect::<Vec<_>>()
                .join("\n");
            let actions = event.lines().filter_map(Directive::parse).collect();
            ScenarioEvent {
                delay,
                text,
                writes,
                actions,
            }
        })
        .collect()
}

/// Split a rendered SSE script into writes: one per event, plus extra breaks
/// at `:vidai-split`. `:vidai-delay` lines set the wait before their event.
pub(crate) fn sse_writes(script: &str) -> Vec<Write> {
    let mut writes = Vec::new();
    for event in split_events(script) {
        let mut delay = None;
        let mut current = String::new();
        let mut wrote = false;
        for line in event.lines() {
            let trimmed = line.trim();
            if let Some(ms) = trimmed.strip_prefix(":vidai-delay") {
                delay = ms.trim().parse::<u64>().ok().map(Duration::from_millis);
            } else if trimmed == ":vidai-split" {
                if !current.is_empty() {
                    writes.push(Write {
                        delay: delay.take(),
                        bytes: std::mem::take(&mut current).into_bytes(),
                    });
                    wrote = true;
                }
            } else if Directive::parse(trimmed).is_some() {
                // Acted on by the transport after the event; never sent as text.
            } else {
                current.push_str(trimmed);
                current.push('\n');
            }
        }
        if current.is_empty() && !wrote {
            continue; // a block holding only directives sends nothing
        }
        current.push('\n'); // terminate the event
        writes.push(Write {
            delay,
            bytes: current.into_bytes(),
        });
    }
    writes
}

/// One step of an HTTP scenario stream.
enum HttpStep {
    Write(Write),
    Sleep(Duration),
    End,
    Cut,
    Hang,
}

/// Blank-line separated events, ignoring empty ones.
fn split_events(script: &str) -> Vec<String> {
    let mut events = Vec::new();
    let mut current = String::new();
    for line in script.lines() {
        if line.trim().is_empty() {
            if !current.trim().is_empty() {
                events.push(std::mem::take(&mut current));
            }
            current.clear();
        } else {
            current.push_str(line);
            current.push('\n');
        }
    }
    if !current.trim().is_empty() {
        events.push(current);
    }
    events
}

fn http_stream_response(
    events: Vec<ScenarioEvent>,
    default_gap: Option<Duration>,
    aws: bool,
    aws_payload: Option<&str>,
) -> Response {
    let mode = aws.then(|| crate::aws_event_stream::AwsPayload::from_config(aws_payload));
    let mut steps: Vec<HttpStep> = Vec::new();
    for ev in events {
        let writes: Vec<Write> = match mode {
            Some(mode) if !ev.text.is_empty() => vec![Write {
                delay: ev.delay,
                bytes: crate::aws_event_stream::AwsEventStreamEncoder::encode_template_output(
                    &ev.text, mode,
                ),
            }],
            Some(_) => Vec::new(),
            None => ev.writes,
        };
        if writes.is_empty() {
            if let Some(d) = ev.delay {
                steps.push(HttpStep::Sleep(d));
            }
        }
        steps.extend(writes.into_iter().map(HttpStep::Write));
        for action in ev.actions {
            match action {
                Directive::Ping => {} // no HTTP equivalent
                Directive::Close { .. } => steps.push(HttpStep::End),
                Directive::Cut => steps.push(HttpStep::Cut),
                Directive::Hang => steps.push(HttpStep::Hang),
            }
        }
    }

    let stream = futures::stream::unfold(
        (steps.into_iter(), 0usize),
        move |(mut it, written)| async move {
            loop {
                match it.next()? {
                    HttpStep::Write(w) => {
                        if let Some(d) = w.delay.or(if written > 0 { default_gap } else { None }) {
                            tokio::time::sleep(d).await;
                        }
                        return Some((
                            Ok::<_, std::io::Error>(axum::body::Bytes::from(w.bytes)),
                            (it, written + 1),
                        ));
                    }
                    HttpStep::Sleep(d) => tokio::time::sleep(d).await,
                    HttpStep::End => return None,
                    HttpStep::Hang => std::future::pending::<()>().await,
                    HttpStep::Cut => {
                        // An error mid-body makes hyper abort the connection
                        // without the final chunk: the client sees a cut.
                        let cut = std::io::Error::new(
                            std::io::ErrorKind::ConnectionAborted,
                            "scenario :vidai-cut",
                        );
                        return Some((Err(cut), (Vec::new().into_iter(), written)));
                    }
                }
            }
        },
    );
    let mut resp = Response::new(axum::body::Body::from_stream(stream));
    let ct = if aws {
        "application/vnd.amazon.eventstream"
    } else {
        "text/event-stream"
    };
    resp.headers_mut().insert(
        axum::http::header::CONTENT_TYPE,
        HeaderValue::from_static(ct),
    );
    resp.headers_mut().insert(
        axum::http::header::CACHE_CONTROL,
        HeaderValue::from_static("no-cache"),
    );
    resp
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn one_write_per_event_with_delay_and_split() {
        let script = "event: a\ndata: {\"x\":1}\n\n:vidai-delay 250\nevent: b\ndata: {\"y\":\n:vidai-split\ndata: 2}\n\n\n";
        let w = sse_writes(script);
        assert_eq!(w.len(), 3);
        assert_eq!(
            w[0],
            Write {
                delay: None,
                bytes: b"event: a\ndata: {\"x\":1}\n\n".to_vec()
            }
        );
        assert_eq!(
            w[1],
            Write {
                delay: Some(Duration::from_millis(250)),
                bytes: b"event: b\ndata: {\"y\":\n".to_vec()
            }
        );
        assert_eq!(
            w[2],
            Write {
                delay: None,
                bytes: b"data: 2}\n\n".to_vec()
            }
        );
    }
}
