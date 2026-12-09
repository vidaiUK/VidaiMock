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
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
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
use tokio::task::AbortHandle;
use tokio::time::{timeout, Duration};
use tokio_tungstenite::{
    tungstenite::{
        error::Error as WsError,
        protocol::{
            frame::{
                coding::{CloseCode, Data, OpCode},
                Frame,
            },
            CloseFrame, Message, Role, WebSocketConfig,
        },
    },
    WebSocketStream,
};

use super::create_protocol;
use super::protocol::{WsAction, WsContext, WsInbound, WsOutbound};
use crate::handlers::{
    apply_latency, apply_request_mapping, apply_response_headers, headers_to_map, path_segments_of,
    render_error_response, render_inline, resolve_status_code, roll_chaos, AppState, ChaosOutcome,
};
use crate::provider::ProviderConfig;
use crate::replacer::Replacer;
use crate::scenario::{
    apply_definition_overrides, prepare as prepare_scenario, render_definition_error,
    resolve_match, ScenarioMatch, ScenarioPlan,
};

const WS_ACCEPT_GUID: &str = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";

/// Bound on individual WebSocket send / flush operations so stalled readers cannot wedge tasks.
pub(crate) const WS_IO_TIMEOUT: Duration = Duration::from_secs(2);

/// Bound on sending a closing handshake frame before giving up on the TCP stream.
pub(crate) const WS_CLOSE_TIMEOUT: Duration = Duration::from_millis(250);

/// Graceful shutdown wait window before any surviving WebSocket tasks are aborted.
pub(crate) const WS_SHUTDOWN_GRACE_TIMEOUT: Duration = Duration::from_secs(2);

/// Coordinates prompt cancellation, draining, and deadline abort of active
/// WebSocket tasks during server graceful shutdown.
#[derive(Clone, Debug)]
pub struct WsShutdown {
    tx: watch::Sender<bool>,
    rx: watch::Receiver<bool>,
    active: Arc<AtomicUsize>,
    notify: Arc<Notify>,
    next_task_id: Arc<AtomicU64>,
    tasks: Arc<Mutex<HashMap<u64, Option<AbortHandle>>>>,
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
            next_task_id: Arc::new(AtomicU64::new(1)),
            tasks: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    /// Signal all open WebSocket connections to cancel and close cleanly.
    pub fn trigger(&self) {
        let _ = self.tx.send(true);
    }

    /// Wait for active WebSocket tasks to exit cleanly up to [`WS_SHUTDOWN_GRACE_TIMEOUT`],
    /// then abort any still-lingering tasks so none outlive `MockServer::shutdown()`.
    pub async fn wait_closed(&self) {
        if timeout(WS_SHUTDOWN_GRACE_TIMEOUT, self.wait_all_exited())
            .await
            .is_err()
        {
            self.abort_all();
            let _ = timeout(Duration::from_millis(500), self.wait_all_exited()).await;
        }
    }

    async fn wait_all_exited(&self) {
        loop {
            // Enable the Notify waiter *before* checking `active` so a concurrent
            // decrement between the load and `.await` cannot lose the wakeup.
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.active.load(Ordering::Acquire) == 0 {
                return;
            }
            notified.await;
        }
    }

    fn abort_all(&self) {
        let handles: Vec<AbortHandle> = {
            let guard = self.tasks.lock().unwrap_or_else(|e| e.into_inner());
            guard.values().flatten().cloned().collect()
        };
        for handle in handles {
            handle.abort();
        }
    }

    /// Number of currently live WebSocket connection tasks.
    pub fn active_count(&self) -> usize {
        self.active.load(Ordering::Acquire)
    }

    fn subscribe(&self) -> watch::Receiver<bool> {
        self.rx.clone()
    }

    fn register(&self) -> (u64, ActiveWsGuard) {
        let task_id = self.next_task_id.fetch_add(1, Ordering::Relaxed);
        {
            let mut map = self.tasks.lock().unwrap_or_else(|e| e.into_inner());
            map.insert(task_id, None);
        }
        self.active.fetch_add(1, Ordering::AcqRel);
        (
            task_id,
            ActiveWsGuard {
                task_id,
                active: Arc::clone(&self.active),
                notify: Arc::clone(&self.notify),
                tasks: Arc::clone(&self.tasks),
            },
        )
    }

    fn attach_abort(&self, task_id: u64, handle: AbortHandle) {
        let mut map = self.tasks.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(slot) = map.get_mut(&task_id) {
            *slot = Some(handle);
        }
    }
}

struct ActiveWsGuard {
    task_id: u64,
    active: Arc<AtomicUsize>,
    notify: Arc<Notify>,
    tasks: Arc<Mutex<HashMap<u64, Option<AbortHandle>>>>,
}

impl Drop for ActiveWsGuard {
    fn drop(&mut self) {
        {
            let mut map = self.tasks.lock().unwrap_or_else(|e| e.into_inner());
            map.remove(&self.task_id);
        }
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

/// Returns `true` only when the request is an HTTP `GET` explicitly asking
/// for `Upgrade: websocket`. Non-`GET` methods, non-`websocket` upgrades (such as
/// `Upgrade: h2c`), and stray `Sec-WebSocket-*` headers stay on normal HTTP routing.
pub(crate) fn is_ws_upgrade_request(method: &Method, headers: &HeaderMap) -> bool {
    *method == Method::GET
        && headers
            .get(header::UPGRADE)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| {
                v.split(',')
                    .any(|tok| tok.trim().eq_ignore_ascii_case("websocket"))
            })
}

/// Returns a WebSocket-scoped view of `provider` where `websocket.scenarios` (if set)
/// overrides `scenarios`, keeping HTTP and WebSocket scenario routing isolated.
pub(crate) fn effective_ws_provider(provider: &ProviderConfig) -> ProviderConfig {
    let mut scoped = provider.clone();
    if let Some(ws_scenarios) = provider
        .websocket
        .as_ref()
        .and_then(|w| w.scenarios.clone())
    {
        scoped.scenarios = Some(ws_scenarios);
    }
    scoped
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
        return ensure_ws_426_version_header(render_error_response(
            &state, &provider, status, &mut ctx,
        ));
    }

    if let Some(resp) = maybe_preupgrade_scenario_error(&state, &provider, &parts.headers, &mut ctx)
    {
        return ensure_ws_426_version_header(resp);
    }

    let connection = ConnectionBehaviour::render(&state, &provider, &ctx);
    if let Some(status) = connection.refuse_status {
        ctx.insert("status_code", &status.as_u16());
        return ensure_ws_426_version_header(render_error_response(
            &state, &provider, status, &mut ctx,
        ));
    }

    let key = match validate_handshake(&parts.method, &parts.headers) {
        Ok(k) => k,
        Err(resp) => return ensure_ws_426_version_header(*resp),
    };

    let Some(on_upgrade) = parts.extensions.remove::<OnUpgrade>() else {
        return ensure_ws_426_version_header(
            (
                StatusCode::UPGRADE_REQUIRED,
                "Connection does not support HTTP upgrade",
            )
                .into_response(),
        );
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

    let accept = if connection.bad_accept {
        // Valid base64 of the right length, but not the RFC 6455 value: a
        // conforming client must fail the handshake.
        compute_accept_key(&format!("{key}-vidaimock-bad-accept"))
    } else {
        compute_accept_key(&key)
    };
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

    let ws_origin = state.recorder.ws_origin(
        parts.method.as_str(),
        &crate::server::received_path(&parts.extensions, path),
        parts.uri.query(),
        &parts.headers,
    );
    let ws_ctx = WsContext {
        state: Arc::clone(&state),
        provider,
        upgrade_headers: parts.headers,
        header_map,
        query_params,
        path_segments,
        ws_origin,
        close_plan: connection.close_plan,
    };
    let ws_config = build_websocket_config(state.config.max_body_mb);
    let shutdown = state.ws_shutdown.clone();
    let mut shutdown_rx = shutdown.subscribe();
    let (task_id, guard) = shutdown.register();

    let handle = tokio::spawn(async move {
        let _guard = guard;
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
    shutdown.attach_abort(task_id, handle.abort_handle());

    resp
}

/// `websocket.connection`, rendered once for this upgrade.
#[derive(Debug, Default)]
struct ConnectionBehaviour {
    refuse_status: Option<StatusCode>,
    bad_accept: bool,
    close_plan: Option<super::protocol::ClosePlan>,
}

impl ConnectionBehaviour {
    fn render(state: &AppState, provider: &ProviderConfig, ctx: &tera::Context) -> Self {
        let Some(conn) = provider
            .websocket
            .as_ref()
            .and_then(|w| w.connection.as_ref())
        else {
            return Self::default();
        };
        let render = |tpl: &Option<String>| -> String {
            tpl.as_deref()
                .map(|t| render_inline(&state.registry, t, ctx).trim().to_string())
                .unwrap_or_default()
        };
        let refuse_status = render(&conn.refuse_status)
            .parse::<u16>()
            .ok()
            .and_then(|c| StatusCode::from_u16(c).ok())
            .filter(|s| s.is_client_error() || s.is_server_error());
        let bad_accept = matches!(
            render(&conn.bad_accept).to_ascii_lowercase().as_str(),
            "true" | "1" | "yes"
        );
        let close_plan = render(&conn.close_after_turns)
            .parse::<usize>()
            .ok()
            .filter(|n| *n > 0)
            .map(|after_turns| super::protocol::ClosePlan {
                after_turns,
                during_next_turn: render(&conn.close_timing).eq_ignore_ascii_case("next_turn"),
                close: super::protocol::CloseSpec {
                    code: render(&conn.close_code).parse().unwrap_or(1000),
                    reason: render(&conn.close_reason),
                },
            });
        Self {
            refuse_status,
            bad_accept,
            close_plan,
        }
    }
}

fn ensure_ws_426_version_header(mut resp: Response) -> Response {
    if resp.status() == StatusCode::UPGRADE_REQUIRED
        && !resp.headers().contains_key(header::SEC_WEBSOCKET_VERSION)
    {
        resp.headers_mut().insert(
            header::SEC_WEBSOCKET_VERSION,
            HeaderValue::from_static("13"),
        );
    }
    resp
}

pub(crate) fn build_websocket_config(max_body_mb: u64) -> WebSocketConfig {
    let defaults = WebSocketConfig::default();
    let limit_opt = (max_body_mb > 0)
        .then(|| usize::try_from(max_body_mb.saturating_mul(1024 * 1024)).unwrap_or(usize::MAX));
    let min_write_max = defaults.write_buffer_size.saturating_add(1);
    let max_write_bytes = limit_opt.map_or(usize::MAX, |limit| limit.max(min_write_max));
    defaults
        .max_message_size(limit_opt)
        .max_frame_size(limit_opt)
        .max_write_buffer_size(max_write_bytes)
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
        match send_outbound(&mut ws, item, &ctx, &mut shutdown_rx).await {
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
            let _ = timeout(WS_CLOSE_TIMEOUT, ws.close(None)).await;
            break;
        }

        tokio::select! {
            changed = shutdown_rx.changed() => {
                if changed.is_ok() && *shutdown_rx.borrow() {
                    protocol.on_cancel(&ctx).await;
                    ws.get_mut().set_write_chunk_limit(None);
                    let _ = timeout(WS_CLOSE_TIMEOUT, ws.close(None)).await;
                    break;
                }
            }
            outbound = protocol.next_outbound(&ctx) => {
                match outbound {
                    Some(item) => {
                        match send_outbound(&mut ws, item, &ctx, &mut shutdown_rx).await {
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
                        let _ = ws_close_bounded(&mut ws, None, &mut shutdown_rx).await;
                        break;
                    }
                }
            }
            frame = ws.next() => {
                match frame {
                    Some(Ok(Message::Text(text))) => {
                        if let Some(origin) = &ctx.ws_origin {
                            ctx.state.recorder.record_ws(origin, text.as_bytes());
                        }
                        match protocol.on_message(WsInbound::Text(text.to_string()), &ctx).await {
                            WsAction::Continue => {}
                            WsAction::Close => {
                                protocol.on_cancel(&ctx).await;
                                ws.get_mut().set_write_chunk_limit(None);
                                let _ = ws_close_bounded(&mut ws, None, &mut shutdown_rx).await;
                                break;
                            }
                        }
                    }
                    Some(Ok(Message::Binary(bytes))) => {
                        if let Some(origin) = &ctx.ws_origin {
                            ctx.state.recorder.record_ws(origin, &bytes);
                        }
                        match protocol.on_message(WsInbound::Binary(bytes.to_vec()), &ctx).await {
                            WsAction::Continue => {}
                            WsAction::Close => {
                                protocol.on_cancel(&ctx).await;
                                ws.get_mut().set_write_chunk_limit(None);
                                let _ = ws_close_bounded(&mut ws, None, &mut shutdown_rx).await;
                                break;
                            }
                        }
                    }
                    Some(Ok(Message::Ping(_))) => {
                        // tokio-tungstenite queues Pong automatically; flush immediately so
                        // heartbeats are not stalled behind turn chunk delays.
                        if ws_flush_bounded(&mut ws, &mut shutdown_rx).await.is_err() {
                            tracing::debug!(provider = %ctx.provider.name, "WebSocket pong flush stopped");
                            protocol.on_cancel(&ctx).await;
                            break;
                        }
                    }
                    Some(Ok(Message::Pong(_) | Message::Frame(_))) => {}
                    Some(Ok(Message::Close(_))) => {
                        protocol.on_cancel(&ctx).await;
                        // tokio-tungstenite queues the Close reply automatically; flush and exit.
                        ws.get_mut().set_write_chunk_limit(None);
                        let _ = ws_flush_bounded(&mut ws, &mut shutdown_rx).await;
                        break;
                    }
                    Some(Err(e)) => {
                        protocol.on_cancel(&ctx).await;
                        ws.get_mut().set_write_chunk_limit(None);
                        if let Some((code, reason)) = close_code_for_read_error(&e) {
                            let cf = CloseFrame {
                                code,
                                reason: reason.into(),
                            };
                            if matches!(
                                ws_close_bounded(&mut ws, Some(cf), &mut shutdown_rx).await,
                                Err(CloseErr::AlreadyClosed)
                            ) {
                                let _ = timeout(
                                    WS_CLOSE_TIMEOUT,
                                    write_raw_close_frame(ws.get_mut(), code, reason),
                                )
                                .await;
                            }
                        }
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

enum CloseErr {
    AlreadyClosed,
    IoOrTimeout,
}

fn close_code_for_read_error(err: &WsError) -> Option<(CloseCode, &'static str)> {
    match err {
        WsError::Capacity(_) => Some((CloseCode::Size, "Message exceeds maximum allowed size")),
        WsError::Utf8(_) => Some((CloseCode::Invalid, "Invalid UTF-8 in text frame")),
        WsError::Protocol(_) => Some((CloseCode::Protocol, "WebSocket protocol error")),
        _ => None,
    }
}

async fn write_raw_close_frame(
    stream: &mut SocketStream,
    code: CloseCode,
    reason: &str,
) -> io::Result<()> {
    let reason_bytes = reason.as_bytes();
    let payload_len = 2 + reason_bytes.len().min(123);
    let mut frame = Vec::with_capacity(2 + payload_len);
    frame.push(0x88); // FIN + Close opcode
    frame.push(payload_len as u8);
    frame.extend_from_slice(&u16::from(code).to_be_bytes());
    frame.extend_from_slice(&reason_bytes[..payload_len - 2]);
    stream.write_all(&frame).await?;
    stream.flush().await
}

async fn ws_send_bounded<S: AsyncRead + AsyncWrite + Unpin>(
    ws: &mut WebSocketStream<SocketStream<S>>,
    msg: Message,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<(), &'static str> {
    if *shutdown_rx.borrow() {
        return Err("shutdown");
    }
    tokio::select! {
        res = timeout(WS_IO_TIMEOUT, ws.send(msg)) => match res {
            Ok(Ok(())) => Ok(()),
            Ok(Err(_)) => Err("send error"),
            Err(_) => Err("send timeout"),
        },
        changed = shutdown_rx.changed() => {
            let _ = changed;
            Err("shutdown")
        }
    }
}

async fn ws_flush_bounded<S: AsyncRead + AsyncWrite + Unpin>(
    ws: &mut WebSocketStream<SocketStream<S>>,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<(), &'static str> {
    if *shutdown_rx.borrow() {
        return Err("shutdown");
    }
    tokio::select! {
        res = timeout(WS_IO_TIMEOUT, ws.flush()) => match res {
            Ok(Ok(())) => Ok(()),
            Ok(Err(_)) => Err("flush error"),
            Err(_) => Err("flush timeout"),
        },
        changed = shutdown_rx.changed() => {
            let _ = changed;
            Err("shutdown")
        }
    }
}

async fn ws_close_bounded<S: AsyncRead + AsyncWrite + Unpin>(
    ws: &mut WebSocketStream<SocketStream<S>>,
    frame: Option<CloseFrame>,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<(), CloseErr> {
    if *shutdown_rx.borrow() {
        return Err(CloseErr::IoOrTimeout);
    }
    tokio::select! {
        res = timeout(WS_CLOSE_TIMEOUT, ws.close(frame)) => match res {
            Ok(Ok(())) => Ok(()),
            Ok(Err(WsError::ConnectionClosed | WsError::AlreadyClosed)) => {
                Err(CloseErr::AlreadyClosed)
            }
            Ok(Err(_)) | Err(_) => Err(CloseErr::IoOrTimeout),
        },
        changed = shutdown_rx.changed() => {
            let _ = changed;
            Err(CloseErr::IoOrTimeout)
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

async fn send_outbound<S: AsyncRead + AsyncWrite + Unpin>(
    ws: &mut WebSocketStream<SocketStream<S>>,
    item: WsOutbound,
    ctx: &WsContext,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> SendOutcome {
    match item {
        WsOutbound::Text(text) => {
            if let Err(reason) = ws_send_bounded(ws, Message::Text(text.into()), shutdown_rx).await
            {
                tracing::debug!(provider = %ctx.provider.name, reason, "WebSocket send stopped");
                return SendOutcome::Break;
            }
            SendOutcome::Continue
        }
        WsOutbound::FragmentedText { payload, fragments } => {
            send_fragmented_text(ws, &payload, fragments, ctx, shutdown_rx).await
        }
        WsOutbound::SetWriteChunkLimit(limit) => {
            ws.get_mut().set_write_chunk_limit(limit);
            SendOutcome::Continue
        }
        WsOutbound::Ping => {
            if let Err(reason) =
                ws_send_bounded(ws, Message::Ping(Vec::new().into()), shutdown_rx).await
            {
                tracing::debug!(provider = %ctx.provider.name, reason, "WebSocket ping stopped");
                return SendOutcome::Break;
            }
            SendOutcome::Continue
        }
        WsOutbound::Close(spec) => {
            ws.get_mut().set_write_chunk_limit(None);
            let frame = spec.map(|s| CloseFrame {
                code: CloseCode::from(s.code),
                reason: s.reason.into(),
            });
            let _ = ws_close_bounded(ws, frame, shutdown_rx).await;
            SendOutcome::Break
        }
        WsOutbound::DropAbrupt => SendOutcome::DropAbrupt,
    }
}

async fn send_fragmented_text<S: AsyncRead + AsyncWrite + Unpin>(
    ws: &mut WebSocketStream<SocketStream<S>>,
    payload: &str,
    fragments: usize,
    ctx: &WsContext,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> SendOutcome {
    let parts = split_str_into_fragments(payload, fragments);
    if parts.len() <= 1 {
        if let Err(reason) =
            ws_send_bounded(ws, Message::Text(payload.to_string().into()), shutdown_rx).await
        {
            tracing::debug!(provider = %ctx.provider.name, reason, "WebSocket send stopped");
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
        if let Err(reason) = ws_send_bounded(ws, Message::Frame(frame), shutdown_rx).await {
            tracing::debug!(
                provider = %ctx.provider.name,
                reason,
                fragment = idx,
                "WebSocket fragmented frame send stopped"
            );
            return SendOutcome::Break;
        }
        // RFC 6455 §5.4 explicitly permits interleaving control frames (Ping) between data fragments.
        if is_first {
            if let Err(reason) =
                ws_send_bounded(ws, Message::Ping(Vec::new().into()), shutdown_rx).await
            {
                tracing::debug!(
                    provider = %ctx.provider.name,
                    reason,
                    "WebSocket interleaved ping stopped"
                );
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
    fn upgrade_detection_requires_get_and_websocket_upgrade_token() {
        let mut h = HeaderMap::new();
        assert!(!is_ws_upgrade_request(&Method::GET, &h));

        h.insert(header::UPGRADE, HeaderValue::from_static("websocket"));
        assert!(is_ws_upgrade_request(&Method::GET, &h));
        assert!(!is_ws_upgrade_request(&Method::POST, &h));

        h.insert(header::UPGRADE, HeaderValue::from_static("h2c"));
        h.insert(
            header::SEC_WEBSOCKET_VERSION,
            HeaderValue::from_static("13"),
        );
        h.insert(
            header::SEC_WEBSOCKET_KEY,
            HeaderValue::from_static("dGhlIHNhbXBsZSBub25jZQ=="),
        );
        assert!(!is_ws_upgrade_request(&Method::GET, &h));
        assert!(!is_ws_upgrade_request(&Method::POST, &h));

        h.remove(header::UPGRADE);
        assert!(!is_ws_upgrade_request(&Method::GET, &h));
        assert!(!is_ws_upgrade_request(&Method::POST, &h));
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
        use std::sync::Mutex;
        use tokio::io::{duplex, AsyncReadExt, AsyncWriteExt};

        struct RecordingWriter {
            writes: Arc<Mutex<Vec<Vec<u8>>>>,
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
                self: Pin<&mut Self>,
                _cx: &mut Context<'_>,
                buf: &[u8],
            ) -> Poll<io::Result<usize>> {
                self.writes.lock().unwrap().push(buf.to_vec());
                Poll::Ready(Ok(buf.len()))
            }

            fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
                Poll::Ready(Ok(()))
            }

            fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
                Poll::Ready(Ok(()))
            }
        }

        let writes = Arc::new(Mutex::new(Vec::new()));
        let mut recorded = SocketStream::new(RecordingWriter {
            writes: Arc::clone(&writes),
        });
        recorded.set_write_chunk_limit(Some(1));
        recorded.write_all(b"hello").await.unwrap();
        {
            let guard = writes.lock().unwrap();
            assert_eq!(
                *guard,
                vec![
                    b"h".to_vec(),
                    b"e".to_vec(),
                    b"l".to_vec(),
                    b"l".to_vec(),
                    b"o".to_vec()
                ]
            );
            assert!(guard.iter().all(|w| w.len() == 1));
        }

        writes.lock().unwrap().clear();
        recorded.set_write_chunk_limit(None);
        recorded.write_all(b"world").await.unwrap();
        assert_eq!(*writes.lock().unwrap(), vec![b"world".to_vec()]);

        // Also drive a real tokio-tungstenite WebSocketStream over SocketStream(RecordingWriter)
        // to prove WebSocket frame bytes are emitted strictly <= 1 byte per poll_write when enabled.
        let frame_writes = Arc::new(Mutex::new(Vec::new()));
        let stream = SocketStream::new(RecordingWriter {
            writes: Arc::clone(&frame_writes),
        });
        let mut ws = WebSocketStream::from_raw_socket(stream, Role::Server, None).await;
        ws.get_mut().set_write_chunk_limit(Some(1));
        ws.send(Message::Text("split-frame-payload".into()))
            .await
            .unwrap();
        {
            let guard = frame_writes.lock().unwrap();
            assert!(
                guard.len() > "split-frame-payload".len(),
                "expected WebSocket frame header + payload emitted byte-by-byte, got {} writes",
                guard.len()
            );
            assert!(
                guard.iter().all(|w| w.len() == 1),
                "every poll_write in split mode must emit at most 1 byte: {guard:?}"
            );
        }

        frame_writes.lock().unwrap().clear();
        ws.get_mut().set_write_chunk_limit(None);
        ws.send(Message::Text("normal-frame-payload".into()))
            .await
            .unwrap();
        {
            let guard = frame_writes.lock().unwrap();
            assert!(
                guard.iter().any(|w| w.len() > 1),
                "disabling split mode must restore multi-byte writes: {guard:?}"
            );
        }

        let (mut client, server) = duplex(128);
        let mut sock = SocketStream::new(server);
        sock.set_write_chunk_limit(Some(1));
        sock.write_all(b"hello").await.unwrap();
        drop(sock);

        let mut received = Vec::new();
        client.read_to_end(&mut received).await.unwrap();
        assert_eq!(&received, b"hello");
    }

    #[test]
    fn websocket_config_handles_zero_and_nonzero_max_body_mb() {
        let unlimited = build_websocket_config(0);
        assert_eq!(unlimited.max_message_size, None);
        assert_eq!(unlimited.max_frame_size, None);
        assert!(unlimited.max_write_buffer_size > unlimited.write_buffer_size);

        let one_mb = build_websocket_config(1);
        assert_eq!(one_mb.max_message_size, Some(1024 * 1024));
        assert_eq!(one_mb.max_frame_size, Some(1024 * 1024));
        assert!(one_mb.max_write_buffer_size > one_mb.write_buffer_size);
    }

    #[test]
    fn close_codes_match_rfc6455_read_errors() {
        use tokio_tungstenite::tungstenite::error::{CapacityError, ProtocolError};

        assert_eq!(
            close_code_for_read_error(&WsError::Capacity(CapacityError::MessageTooLong {
                size: 200,
                max_size: 100
            }))
            .map(|(c, _)| u16::from(c)),
            Some(1009)
        );
        assert_eq!(
            close_code_for_read_error(&WsError::Utf8("bad utf8".into())).map(|(c, _)| u16::from(c)),
            Some(1007)
        );
        assert_eq!(
            close_code_for_read_error(&WsError::Protocol(ProtocolError::UnmaskedFrameFromClient))
                .map(|(c, _)| u16::from(c)),
            Some(1002)
        );
    }

    #[tokio::test]
    async fn ws_shutdown_wait_closed_handles_concurrent_drop_without_lost_wakeup() {
        for _ in 0..25 {
            let shutdown = WsShutdown::new();
            let (_id, guard) = shutdown.register();
            let waiter = tokio::spawn({
                let s = shutdown.clone();
                async move { s.wait_closed().await }
            });
            tokio::task::yield_now().await;
            drop(guard);
            timeout(Duration::from_millis(500), waiter)
                .await
                .expect("wait_closed must never hang on concurrent drop")
                .unwrap();
        }
    }

    #[tokio::test]
    async fn send_outbound_toggles_one_byte_split_writes_and_restores_normal_writes() {
        use std::collections::BTreeMap;
        use std::sync::Mutex;

        use crate::config::AppConfig;
        use crate::handlers::AppState;
        use crate::provider::{ProviderConfig, ProviderRegistry};

        struct RecordingStream {
            writes: Arc<Mutex<Vec<Vec<u8>>>>,
        }

        impl AsyncRead for RecordingStream {
            fn poll_read(
                self: Pin<&mut Self>,
                _cx: &mut Context<'_>,
                _buf: &mut ReadBuf<'_>,
            ) -> Poll<io::Result<()>> {
                Poll::Ready(Ok(()))
            }
        }

        impl AsyncWrite for RecordingStream {
            fn poll_write(
                self: Pin<&mut Self>,
                _cx: &mut Context<'_>,
                buf: &[u8],
            ) -> Poll<io::Result<usize>> {
                self.writes.lock().unwrap().push(buf.to_vec());
                Poll::Ready(Ok(buf.len()))
            }

            fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
                Poll::Ready(Ok(()))
            }

            fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
                Poll::Ready(Ok(()))
            }
        }

        let writes = Arc::new(Mutex::new(Vec::new()));
        let stream = SocketStream::new(RecordingStream {
            writes: Arc::clone(&writes),
        });
        let mut ws = WebSocketStream::from_raw_socket(stream, Role::Server, None).await;

        let provider = ProviderConfig {
            name: "openai-responses".to_string(),
            matcher: "^/v1/responses$".to_string(),
            request_mapping: HashMap::new(),
            response_template: None,
            response_body: None,
            stream: None,
            status_code: None,
            error_template: None,
            priority: 0,
            response_headers: BTreeMap::new(),
            methods: None,
            body_encoding: None,
            scenarios: None,
            websocket: None,
        };
        let state = Arc::new(AppState {
            config: Arc::new(AppConfig::for_embedded(std::path::Path::new("."), false).unwrap()),
            registry: Arc::new(ProviderRegistry::new()),
            ws_shutdown: WsShutdown::new(),
            shared_responses: Default::default(),
            recorder: Default::default(),
        });
        let ctx = WsContext {
            state,
            provider,
            upgrade_headers: HeaderMap::new(),
            header_map: HashMap::new(),
            query_params: HashMap::new(),
            path_segments: vec!["v1".to_string(), "responses".to_string()],
            ws_origin: None,
            close_plan: None,
        };
        let (_tx, mut shutdown_rx) = watch::channel(false);

        assert!(matches!(
            send_outbound(
                &mut ws,
                WsOutbound::SetWriteChunkLimit(Some(1)),
                &ctx,
                &mut shutdown_rx
            )
            .await,
            SendOutcome::Continue
        ));
        assert!(matches!(
            send_outbound(
                &mut ws,
                WsOutbound::Text("split-outbound-payload".to_string()),
                &ctx,
                &mut shutdown_rx
            )
            .await,
            SendOutcome::Continue
        ));
        {
            let guard = writes.lock().unwrap();
            assert!(
                guard.len() > "split-outbound-payload".len(),
                "expected byte-by-byte frame + payload writes, got {} writes",
                guard.len()
            );
            assert!(
                guard.iter().all(|w| w.len() == 1),
                "every poll_write while split mode is enabled must be 1 byte: {guard:?}"
            );
        }

        writes.lock().unwrap().clear();
        assert!(matches!(
            send_outbound(
                &mut ws,
                WsOutbound::SetWriteChunkLimit(None),
                &ctx,
                &mut shutdown_rx
            )
            .await,
            SendOutcome::Continue
        ));
        assert!(matches!(
            send_outbound(
                &mut ws,
                WsOutbound::Text("normal-outbound-payload".to_string()),
                &ctx,
                &mut shutdown_rx
            )
            .await,
            SendOutcome::Continue
        ));
        {
            let guard = writes.lock().unwrap();
            assert!(
                guard.iter().any(|w| w.len() > 1),
                "disabling split mode via WsOutbound::SetWriteChunkLimit(None) must restore multi-byte writes: {guard:?}"
            );
        }
    }
}
