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
 * VidaiMock: WebSocket RFC 6455 transport, SocketStream, and shutdown tracking.
 */

use std::collections::HashMap;
use std::io;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll};

use axum::{
    body::Body,
    http::{header, request::Parts, HeaderMap, HeaderName, HeaderValue, Method, StatusCode},
    response::{IntoResponse, Response},
};
use base64::prelude::*;
use futures::{SinkExt, StreamExt};
use hyper::upgrade::{OnUpgrade, Upgraded};
use hyper_util::rt::TokioIo;
use sha1::{Digest, Sha1};
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::sync::{watch, Notify};
use tokio::time::{timeout, Duration};
use tokio_tungstenite::{
    tungstenite::protocol::{
        frame::{
            coding::{Data, OpCode},
            Frame,
        },
        Message, Role, WebSocketConfig,
    },
    WebSocketStream,
};

use super::create_protocol;
use super::protocol::{WsAction, WsContext, WsInbound, WsOutbound};
use crate::handlers::{
    apply_latency, apply_request_mapping, apply_response_headers, headers_to_map, path_segments_of,
    render_error_response, resolve_status_code, roll_chaos, AppState, ChaosOutcome,
};
use crate::provider::ProviderConfig;
use crate::replacer::Replacer;
use crate::scenario::{
    apply_definition_overrides, prepare as prepare_scenario, render_definition_error,
    resolve_match, ScenarioMatch, ScenarioPlan,
};

const WS_ACCEPT_GUID: &str = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";

/// Coordinates prompt cancellation and draining of active WebSocket tasks
/// during server graceful shutdown.
#[derive(Clone, Debug)]
pub struct WsShutdown {
    tx: watch::Sender<bool>,
    rx: watch::Receiver<bool>,
    active: Arc<AtomicUsize>,
    notify: Arc<Notify>,
}

impl Default for WsShutdown {
    fn default() -> Self {
        Self::new()
    }
}

impl WsShutdown {
    pub fn new() -> Self {
        let (tx, rx) = watch::channel(false);
        Self {
            tx,
            rx,
            active: Arc::new(AtomicUsize::new(0)),
            notify: Arc::new(Notify::new()),
        }
    }

    /// Signal all open WebSocket connections to cancel and close cleanly.
    pub fn trigger(&self) {
        let _ = self.tx.send(true);
    }

    /// Wait for active WebSocket tasks to close after shutdown is triggered.
    pub async fn wait_closed(&self) {
        let _ = timeout(Duration::from_secs(5), async {
            while self.active.load(Ordering::Acquire) > 0 {
                self.notify.notified().await;
            }
        })
        .await;
    }

    /// Number of currently live WebSocket connection tasks.
    pub fn active_count(&self) -> usize {
        self.active.load(Ordering::Acquire)
    }

    fn subscribe(&self) -> watch::Receiver<bool> {
        self.rx.clone()
    }

    fn register(&self) -> ActiveWsGuard {
        self.active.fetch_add(1, Ordering::AcqRel);
        ActiveWsGuard {
            active: Arc::clone(&self.active),
            notify: Arc::clone(&self.notify),
        }
    }
}

struct ActiveWsGuard {
    active: Arc<AtomicUsize>,
    notify: Arc<Notify>,
}

impl Drop for ActiveWsGuard {
    fn drop(&mut self) {
        if self.active.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.notify.notify_waiters();
        }
    }
}

/// Composable `AsyncRead + AsyncWrite` wrapper around the upgraded Hyper stream.
///
/// Retains configurable write-chunking hooks for transport-level fault modes
/// (`split`, `fragmented`, `drop`) while wrapping `TokioIo<Upgraded>` (or any
/// `AsyncRead + AsyncWrite + Unpin` stream in tests) for `tokio_tungstenite`.
pub struct SocketStream<S = TokioIo<Upgraded>> {
    inner: S,
    write_chunk_limit: Option<usize>,
}

impl<S> SocketStream<S> {
    pub fn new(inner: S) -> Self {
        Self {
            inner,
            write_chunk_limit: None,
        }
    }

    /// Cap each underlying write to at most `limit` bytes (for byte-split tests).
    pub fn set_write_chunk_limit(&mut self, limit: Option<usize>) {
        self.write_chunk_limit = limit.filter(|&n| n > 0);
    }

    #[allow(dead_code)]
    pub fn write_chunk_limit(&self) -> Option<usize> {
        self.write_chunk_limit
    }

    #[allow(dead_code)]
    pub fn get_ref(&self) -> &S {
        &self.inner
    }

    #[allow(dead_code)]
    pub fn get_mut(&mut self) -> &mut S {
        &mut self.inner
    }

    #[allow(dead_code)]
    pub fn into_inner(self) -> S {
        self.inner
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for SocketStream<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for SocketStream<S> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let slice = match self.write_chunk_limit {
            Some(limit) if buf.len() > limit => &buf[..limit],
            _ => buf,
        };
        Pin::new(&mut self.inner).poll_write(cx, slice)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

/// Returns `true` when the request includes any WebSocket handshake header
/// (`Upgrade`, `Sec-WebSocket-Key`, or `Sec-WebSocket-Version`), distinguishing
/// upgrade attempts from plain HTTP requests.
pub(crate) fn has_ws_upgrade_headers(headers: &HeaderMap) -> bool {
    headers.contains_key(header::UPGRADE)
        || headers.contains_key(header::SEC_WEBSOCKET_KEY)
        || headers.contains_key(header::SEC_WEBSOCKET_VERSION)
}

/// Performs pre-upgrade overrides (`X-Mock-Status`, `?chaos_status=`, chaos),
/// validates RFC 6455 handshake headers, and upgrades the Hyper connection.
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
    apply_request_mapping(&provider, &state.registry, &mut ctx);

    apply_latency(&state.config, &parts.headers).await;

    let chaos = roll_chaos(&state.config, &parts.headers);
    if let ChaosOutcome::Malformed = chaos {
        let mut resp = Response::new(Body::from("This is not valid JSON { missing_brace"));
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

    if let Some(resp) = maybe_preupgrade_scenario_error(&state, &provider, &parts.headers, &mut ctx)
    {
        return resp;
    }

    let key = match validate_handshake(&parts.method, &parts.headers) {
        Ok(k) => k,
        Err(resp) => return *resp,
    };

    let Some(on_upgrade) = parts.extensions.remove::<OnUpgrade>() else {
        return (
            StatusCode::UPGRADE_REQUIRED,
            "Connection does not support HTTP upgrade",
        )
            .into_response();
    };

    let protocol_name = provider
        .websocket
        .as_ref()
        .and_then(|w| w.protocol.as_deref())
        .unwrap_or_default()
        .to_string();
    let Some(protocol) = create_protocol(&protocol_name) else {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Unsupported WebSocket protocol '{protocol_name}'"),
        )
            .into_response();
    };

    let accept = compute_accept_key(&key);
    let mut resp = Response::new(Body::empty());
    *resp.status_mut() = StatusCode::SWITCHING_PROTOCOLS;
    resp.headers_mut()
        .insert(header::UPGRADE, HeaderValue::from_static("websocket"));
    resp.headers_mut()
        .insert(header::CONNECTION, HeaderValue::from_static("Upgrade"));
    match HeaderValue::from_str(&accept) {
        Ok(val) => {
            resp.headers_mut().insert(header::SEC_WEBSOCKET_ACCEPT, val);
        }
        Err(_) => {
            return (StatusCode::BAD_REQUEST, "Invalid Sec-WebSocket-Key").into_response();
        }
    }
    // Intentionally omit `Sec-WebSocket-Extensions` so `permessage-deflate` is never accepted.

    ctx.insert("status_code", &StatusCode::SWITCHING_PROTOCOLS.as_u16());
    apply_non_hop_headers(resp.headers_mut(), &provider, &ctx, &state);

    let ws_ctx = WsContext {
        state: Arc::clone(&state),
        provider,
        upgrade_headers: parts.headers,
        header_map,
        query_params,
        path_segments,
    };
    let max_bytes =
        usize::try_from(state.config.max_body_mb.saturating_mul(1024 * 1024)).unwrap_or(usize::MAX);
    let max_write_bytes = max_bytes.max(128 * 1024);
    let ws_config = WebSocketConfig::default()
        .max_message_size(Some(max_bytes))
        .max_frame_size(Some(max_bytes))
        .max_write_buffer_size(max_write_bytes);
    let shutdown = state.ws_shutdown.clone();
    let mut shutdown_rx = shutdown.subscribe();

    tokio::spawn(async move {
        let _guard = shutdown.register();
        let upgraded = tokio::select! {
            res = on_upgrade => match res {
                Ok(u) => u,
                Err(e) => {
                    tracing::debug!(error = %e, "WebSocket HTTP upgrade failed");
                    return;
                }
            },
            changed = shutdown_rx.changed() => {
                if changed.is_ok() && *shutdown_rx.borrow() {
                    return;
                }
                return;
            }
        };
        let stream = SocketStream::new(TokioIo::new(upgraded));
        let ws = WebSocketStream::from_raw_socket(stream, Role::Server, Some(ws_config)).await;
        run_transport(ws, protocol, ws_ctx, shutdown_rx).await;
    });

    resp
}

fn validate_handshake(method: &Method, headers: &HeaderMap) -> Result<String, Box<Response>> {
    if *method != Method::GET {
        return Err(Box::new(
            (
                StatusCode::METHOD_NOT_ALLOWED,
                "WebSocket upgrade requires GET",
            )
                .into_response(),
        ));
    }

    let has_ws_upgrade = headers
        .get(header::UPGRADE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| {
            v.split(',')
                .any(|tok| tok.trim().eq_ignore_ascii_case("websocket"))
        });
    if !has_ws_upgrade {
        return Err(Box::new(
            (StatusCode::BAD_REQUEST, "Missing or invalid Upgrade header").into_response(),
        ));
    }

    let has_conn_upgrade = headers
        .get(header::CONNECTION)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| {
            v.split(',')
                .any(|tok| tok.trim().eq_ignore_ascii_case("upgrade"))
        });
    if !has_conn_upgrade {
        return Err(Box::new(
            (
                StatusCode::BAD_REQUEST,
                "Missing or invalid Connection header",
            )
                .into_response(),
        ));
    }

    let version = headers
        .get(header::SEC_WEBSOCKET_VERSION)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .ok_or_else(|| {
            Box::new((StatusCode::BAD_REQUEST, "Missing Sec-WebSocket-Version").into_response())
        })?;
    if version != "13" {
        return Err(Box::new(
            (
                StatusCode::UPGRADE_REQUIRED,
                [(header::SEC_WEBSOCKET_VERSION, "13")],
                "Unsupported Sec-WebSocket-Version",
            )
                .into_response(),
        ));
    }

    let key = headers
        .get(header::SEC_WEBSOCKET_KEY)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|k| {
            BASE64_STANDARD
                .decode(k.as_bytes())
                .is_ok_and(|raw| raw.len() == 16)
        })
        .ok_or_else(|| {
            Box::new(
                (
                    StatusCode::BAD_REQUEST,
                    "Missing or invalid Sec-WebSocket-Key",
                )
                    .into_response(),
            )
        })?;

    Ok(key.to_string())
}

pub(crate) fn compute_accept_key(key: &str) -> String {
    let mut hasher = Sha1::new();
    hasher.update(key.as_bytes());
    hasher.update(WS_ACCEPT_GUID.as_bytes());
    BASE64_STANDARD.encode(hasher.finalize())
}

async fn run_transport(
    mut ws: WebSocketStream<SocketStream>,
    mut protocol: Box<dyn super::protocol::WsProtocol>,
    ctx: WsContext,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    for item in protocol.on_open(&ctx).await {
        match send_outbound(&mut ws, item, &ctx).await {
            SendOutcome::Continue => {}
            SendOutcome::Break => return,
            SendOutcome::DropAbrupt => {
                drop_abrupt(ws).await;
                return;
            }
        }
    }

    loop {
        if *shutdown_rx.borrow() {
            protocol.on_cancel(&ctx).await;
            ws.get_mut().set_write_chunk_limit(None);
            let _ = ws.close(None).await;
            break;
        }

        tokio::select! {
            changed = shutdown_rx.changed() => {
                if changed.is_ok() && *shutdown_rx.borrow() {
                    protocol.on_cancel(&ctx).await;
                    ws.get_mut().set_write_chunk_limit(None);
                    let _ = ws.close(None).await;
                    break;
                }
            }
            outbound = protocol.next_outbound(&ctx) => {
                match outbound {
                    Some(item) => {
                        match send_outbound(&mut ws, item, &ctx).await {
                            SendOutcome::Continue => {}
                            SendOutcome::Break => break,
                            SendOutcome::DropAbrupt => {
                                protocol.on_cancel(&ctx).await;
                                drop_abrupt(ws).await;
                                break;
                            }
                        }
                    }
                    None => {
                        ws.get_mut().set_write_chunk_limit(None);
                        let _ = ws.close(None).await;
                        break;
                    }
                }
            }
            frame = ws.next() => {
                match frame {
                    Some(Ok(Message::Text(text))) => {
                        match protocol.on_message(WsInbound::Text(text.to_string()), &ctx).await {
                            WsAction::Continue => {}
                            WsAction::Close => {
                                protocol.on_cancel(&ctx).await;
                                ws.get_mut().set_write_chunk_limit(None);
                                let _ = ws.close(None).await;
                                break;
                            }
                            WsAction::DropAbrupt => {
                                protocol.on_cancel(&ctx).await;
                                drop_abrupt(ws).await;
                                break;
                            }
                        }
                    }
                    Some(Ok(Message::Binary(bytes))) => {
                        match protocol.on_message(WsInbound::Binary(bytes.to_vec()), &ctx).await {
                            WsAction::Continue => {}
                            WsAction::Close => {
                                protocol.on_cancel(&ctx).await;
                                ws.get_mut().set_write_chunk_limit(None);
                                let _ = ws.close(None).await;
                                break;
                            }
                            WsAction::DropAbrupt => {
                                protocol.on_cancel(&ctx).await;
                                drop_abrupt(ws).await;
                                break;
                            }
                        }
                    }
                    Some(Ok(Message::Ping(_))) => {
                        // tokio-tungstenite queues Pong automatically; flush immediately so
                        // heartbeats are not stalled behind turn chunk delays.
                        if let Err(e) = ws.flush().await {
                            tracing::debug!(provider = %ctx.provider.name, error = %e, "WebSocket pong flush error");
                            protocol.on_cancel(&ctx).await;
                            break;
                        }
                    }
                    Some(Ok(Message::Pong(_) | Message::Frame(_))) => {}
                    Some(Ok(Message::Close(_))) => {
                        protocol.on_cancel(&ctx).await;
                        // tokio-tungstenite queues the Close reply automatically; flush and exit.
                        ws.get_mut().set_write_chunk_limit(None);
                        let _ = ws.flush().await;
                        break;
                    }
                    Some(Err(e)) => {
                        protocol.on_cancel(&ctx).await;
                        tracing::debug!(provider = %ctx.provider.name, error = %e, "WebSocket receive error");
                        break;
                    }
                    None => {
                        protocol.on_cancel(&ctx).await;
                        break;
                    }
                }
            }
        }
    }
}

enum SendOutcome {
    Continue,
    Break,
    DropAbrupt,
}

async fn drop_abrupt(ws: WebSocketStream<SocketStream>) {
    let mut io = ws.into_inner();
    io.set_write_chunk_limit(None);
    let _ = io.shutdown().await;
    drop(io);
}

fn maybe_preupgrade_scenario_error(
    state: &Arc<AppState>,
    provider: &ProviderConfig,
    headers: &HeaderMap,
    ctx: &mut tera::Context,
) -> Option<Response> {
    let matched = resolve_match(provider, &state.registry, headers, ctx)?;
    match matched {
        ScenarioMatch::File(id) => {
            match prepare_scenario(state, provider, ctx, &id, true, headers) {
                ScenarioPlan::Body {
                    status,
                    headers: resp_headers,
                    body,
                } if status.is_client_error() || status.is_server_error() => {
                    let mut resp = Response::new(Body::from(body));
                    *resp.status_mut() = status;
                    *resp.headers_mut() = resp_headers;
                    Some(resp)
                }
                ScenarioPlan::Stream {
                    status,
                    headers: resp_headers,
                    ..
                } if status.is_client_error() || status.is_server_error() => {
                    let mut resp = Response::new(Body::empty());
                    *resp.status_mut() = status;
                    *resp.headers_mut() = resp_headers;
                    Some(resp)
                }
                _ => None,
            }
        }
        ScenarioMatch::Definition(id, def) => {
            apply_definition_overrides(&id, &def, &state.registry, ctx);
            if def.outcome.as_deref() == Some("error") {
                let (status, body) = render_definition_error(&def, &state.registry, ctx);
                if status.is_client_error() || status.is_server_error() {
                    ctx.insert("status_code", &status.as_u16());
                    let mut resp = Response::new(Body::from(body));
                    *resp.status_mut() = status;
                    resp.headers_mut().insert(
                        header::CONTENT_TYPE,
                        HeaderValue::from_static("application/json"),
                    );
                    apply_response_headers(resp.headers_mut(), provider, &state.registry, ctx);
                    return Some(resp);
                }
            }
            None
        }
    }
}

async fn send_outbound(
    ws: &mut WebSocketStream<SocketStream>,
    item: WsOutbound,
    ctx: &WsContext,
) -> SendOutcome {
    match item {
        WsOutbound::Text(text) => {
            if let Err(e) = ws.send(Message::Text(text.into())).await {
                tracing::debug!(provider = %ctx.provider.name, error = %e, "WebSocket send error");
                return SendOutcome::Break;
            }
            SendOutcome::Continue
        }
        WsOutbound::FragmentedText { payload, fragments } => {
            send_fragmented_text(ws, &payload, fragments, ctx).await
        }
        WsOutbound::Binary(bytes) => {
            if let Err(e) = ws.send(Message::Binary(bytes.into())).await {
                tracing::debug!(provider = %ctx.provider.name, error = %e, "WebSocket send error");
                return SendOutcome::Break;
            }
            SendOutcome::Continue
        }
        WsOutbound::SetWriteChunkLimit(limit) => {
            ws.get_mut().set_write_chunk_limit(limit);
            SendOutcome::Continue
        }
        WsOutbound::Close => {
            ws.get_mut().set_write_chunk_limit(None);
            let _ = ws.close(None).await;
            SendOutcome::Break
        }
        WsOutbound::DropAbrupt => SendOutcome::DropAbrupt,
    }
}

async fn send_fragmented_text(
    ws: &mut WebSocketStream<SocketStream>,
    payload: &str,
    fragments: usize,
    ctx: &WsContext,
) -> SendOutcome {
    let parts = split_str_into_fragments(payload, fragments);
    if parts.len() <= 1 {
        if let Err(e) = ws.send(Message::Text(payload.to_string().into())).await {
            tracing::debug!(provider = %ctx.provider.name, error = %e, "WebSocket send error");
            return SendOutcome::Break;
        }
        return SendOutcome::Continue;
    }

    for (idx, part) in parts.iter().enumerate() {
        let is_first = idx == 0;
        let is_last = idx + 1 == parts.len();
        let opcode = if is_first {
            OpCode::Data(Data::Text)
        } else {
            OpCode::Data(Data::Continue)
        };
        let frame = Frame::message(part.as_bytes().to_vec(), opcode, is_last);
        if let Err(e) = ws.send(Message::Frame(frame)).await {
            tracing::debug!(
                provider = %ctx.provider.name,
                error = %e,
                fragment = idx,
                "WebSocket fragmented frame send error"
            );
            return SendOutcome::Break;
        }
        // RFC 6455 §5.4 explicitly permits interleaving control frames (Ping) between data fragments.
        if is_first {
            if let Err(e) = ws.send(Message::Ping(Vec::new().into())).await {
                tracing::debug!(provider = %ctx.provider.name, error = %e, "WebSocket interleaved ping error");
                return SendOutcome::Break;
            }
        }
    }
    SendOutcome::Continue
}

fn split_str_into_fragments(s: &str, requested_fragments: usize) -> Vec<&str> {
    let target = requested_fragments.max(1);
    if target == 1 || s.len() <= 1 {
        return vec![s];
    }
    let char_count = s.chars().count();
    let count = target.min(char_count);
    if count <= 1 {
        return vec![s];
    }
    let mut indices: Vec<usize> = s.char_indices().map(|(i, _)| i).collect();
    indices.push(s.len());
    let mut result = Vec::with_capacity(count);
    let mut prev_char = 0usize;
    for i in 1..=count {
        let next_char = (i * char_count) / count;
        if next_char > prev_char {
            result.push(&s[indices[prev_char]..indices[next_char]]);
            prev_char = next_char;
        }
    }
    result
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rfc6455_accept_key_matches_standard_vector() {
        // RFC 6455 §1.3 / §4.2.2 example vector
        let accept = compute_accept_key("dGhlIHNhbXBsZSBub25jZQ==");
        assert_eq!(accept, "s3pPLMBiTxaQ9kYGzzhZRbK+xOo=");
    }

    #[test]
    fn handshake_validation_rejects_missing_and_invalid_headers() {
        let mut h = HeaderMap::new();
        assert_eq!(
            validate_handshake(&Method::POST, &h).unwrap_err().status(),
            StatusCode::METHOD_NOT_ALLOWED
        );

        assert_eq!(
            validate_handshake(&Method::GET, &h).unwrap_err().status(),
            StatusCode::BAD_REQUEST
        );

        h.insert(header::UPGRADE, HeaderValue::from_static("websocket"));
        h.insert(
            header::CONNECTION,
            HeaderValue::from_static("keep-alive, Upgrade"),
        );
        // Missing Sec-WebSocket-Version -> 400 Bad Request
        assert_eq!(
            validate_handshake(&Method::GET, &h).unwrap_err().status(),
            StatusCode::BAD_REQUEST
        );

        // Unsupported Sec-WebSocket-Version -> 426 Upgrade Required with Sec-WebSocket-Version: 13
        h.insert(
            header::SEC_WEBSOCKET_VERSION,
            HeaderValue::from_static("12"),
        );
        h.insert(
            header::SEC_WEBSOCKET_KEY,
            HeaderValue::from_static("dGhlIHNhbXBsZSBub25jZQ=="),
        );
        let err = validate_handshake(&Method::GET, &h).unwrap_err();
        assert_eq!(err.status(), StatusCode::UPGRADE_REQUIRED);
        assert_eq!(
            err.headers().get(header::SEC_WEBSOCKET_VERSION).unwrap(),
            "13"
        );

        // Missing or invalid Sec-WebSocket-Key -> 400 Bad Request
        h.insert(
            header::SEC_WEBSOCKET_VERSION,
            HeaderValue::from_static("13"),
        );
        h.insert(header::SEC_WEBSOCKET_KEY, HeaderValue::from_static("short"));
        assert_eq!(
            validate_handshake(&Method::GET, &h).unwrap_err().status(),
            StatusCode::BAD_REQUEST
        );

        h.insert(
            header::SEC_WEBSOCKET_KEY,
            HeaderValue::from_static("dGhlIHNhbXBsZSBub25jZQ=="),
        );
        assert_eq!(
            validate_handshake(&Method::GET, &h).unwrap(),
            "dGhlIHNhbXBsZSBub25jZQ=="
        );
    }

    #[test]
    fn split_fragments_preserves_utf8_boundaries_and_reassembles() {
        let ascii = split_str_into_fragments("abcdef", 3);
        assert_eq!(ascii, vec!["ab", "cd", "ef"]);
        assert_eq!(ascii.concat(), "abcdef");

        let utf8 = "héllo🌍world";
        let parts = split_str_into_fragments(utf8, 3);
        assert_eq!(parts.len(), 3);
        assert_eq!(parts.concat(), utf8);
    }

    #[tokio::test]
    async fn socket_stream_caps_write_size_when_limit_enabled() {
        use tokio::io::{duplex, AsyncReadExt, AsyncWriteExt};

        struct RecordingWriter {
            writes: Vec<Vec<u8>>,
        }

        impl AsyncRead for RecordingWriter {
            fn poll_read(
                self: Pin<&mut Self>,
                _cx: &mut Context<'_>,
                _buf: &mut ReadBuf<'_>,
            ) -> Poll<io::Result<()>> {
                Poll::Ready(Ok(()))
            }
        }

        impl AsyncWrite for RecordingWriter {
            fn poll_write(
                mut self: Pin<&mut Self>,
                _cx: &mut Context<'_>,
                buf: &[u8],
            ) -> Poll<io::Result<usize>> {
                self.writes.push(buf.to_vec());
                Poll::Ready(Ok(buf.len()))
            }

            fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
                Poll::Ready(Ok(()))
            }

            fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
                Poll::Ready(Ok(()))
            }
        }

        let mut recorded = SocketStream::new(RecordingWriter { writes: Vec::new() });
        recorded.set_write_chunk_limit(Some(1));
        recorded.write_all(b"hello").await.unwrap();
        assert_eq!(
            recorded.get_ref().writes,
            vec![
                b"h".to_vec(),
                b"e".to_vec(),
                b"l".to_vec(),
                b"l".to_vec(),
                b"o".to_vec()
            ]
        );
        recorded.set_write_chunk_limit(None);
        recorded.write_all(b"!").await.unwrap();
        assert_eq!(recorded.get_ref().writes.last().unwrap(), b"!");

        let (mut client, server) = duplex(128);
        let mut sock = SocketStream::new(server);
        sock.set_write_chunk_limit(Some(1));
        sock.write_all(b"hello").await.unwrap();
        drop(sock);

        let mut received = Vec::new();
        client.read_to_end(&mut received).await.unwrap();
        assert_eq!(&received, b"hello");
    }
}
