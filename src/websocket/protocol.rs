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
 * VidaiMock: WebSocket protocol abstraction decoupling transport from wire semantics.
 */

use std::collections::HashMap;
use std::sync::Arc;

use axum::http::HeaderMap;
use futures::future::BoxFuture;

use crate::handlers::AppState;
use crate::provider::ProviderConfig;

/// Inbound application message delivered by the transport layer.
#[derive(Debug, Clone)]
pub(crate) enum WsInbound {
    Text(String),
    Binary(Vec<u8>),
}

/// Asynchronous outbound frame or socket action emitted by a protocol driver.
#[derive(Debug, Clone)]
pub(crate) enum WsOutbound {
    Text(String),
    FragmentedText {
        payload: String,
        fragments: usize,
    },
    SetWriteChunkLimit(Option<usize>),
    /// Send a ping frame.
    Ping,
    /// Close the socket, with this code and reason when given.
    Close(Option<CloseSpec>),
    DropAbrupt,
}

/// Close code and reason for a server-initiated close.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CloseSpec {
    pub code: u16,
    pub reason: String,
}

/// `websocket.connection` close-after-N, rendered for one socket.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ClosePlan {
    /// Close after this many turns (always > 0).
    pub after_turns: usize,
    /// `false`: once turn N finishes; `true`: during turn N+1, after its first delta.
    pub during_next_turn: bool,
    pub close: CloseSpec,
}

/// Immediate control action returned by synchronous protocol hooks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WsAction {
    Continue,
    Close,
}

/// Immutable per-connection HTTP upgrade context passed to protocol hooks.
pub(crate) struct WsContext {
    pub state: Arc<AppState>,
    pub provider: ProviderConfig,
    pub upgrade_headers: HeaderMap,
    pub header_map: HashMap<String, String>,
    pub query_params: HashMap<String, String>,
    pub path_segments: Vec<String>,
    /// Handshake details for recording this connection's messages; `None`
    /// when recording is off.
    pub ws_origin: Option<crate::recorder::WsOrigin>,
    /// Close-after-N for this socket, if configured.
    pub close_plan: Option<ClosePlan>,
}

/// Lifecycle interface implemented by each WebSocket sub-protocol (e.g. OpenAI Responses).
///
/// Transport reads frames concurrently with [`WsProtocol::next_outbound`] inside a
/// `tokio::select!` loop, so `on_message` must update turn/queue state immediately
/// without awaiting chunk pacing.
pub(crate) trait WsProtocol: Send {
    fn on_open<'a>(&'a mut self, ctx: &'a WsContext) -> BoxFuture<'a, Vec<WsOutbound>>;

    fn on_message<'a>(&'a mut self, msg: WsInbound, ctx: &'a WsContext) -> BoxFuture<'a, WsAction>;

    /// Await the next outbound message from active/queued turns. Must be cancel-safe
    /// across `tokio::select!` iterations and stay pending when idle.
    fn next_outbound<'a>(&'a mut self, ctx: &'a WsContext) -> BoxFuture<'a, Option<WsOutbound>>;

    fn on_cancel<'a>(&'a mut self, ctx: &'a WsContext) -> BoxFuture<'a, ()>;
}
