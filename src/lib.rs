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

//! VidaiMock as an embeddable mock server.
//!
//! Runs the same server, providers and templates as the `vidaimock` binary,
//! inside your test process — so integration tests do not have to download a
//! binary, pick a free port, spawn a process, poll for health, and tear it
//! down again.
//!
//! ```no_run
//! use vidaimock::MockServer;
//!
//! # async fn example() -> Result<(), Box<dyn std::error::Error>> {
//! let server = MockServer::builder()
//!     .bind("127.0.0.1:0")   // ephemeral port
//!     .start()
//!     .await?;
//!
//! // Point the system under test at this URL.
//! let base_url = server.base_url();
//!
//! server.shutdown().await?;
//! # Ok(())
//! # }
//! ```
//!
//! # Parallel tests
//!
//! Instances share no global state, so any number can run concurrently. Bind
//! to port `0` and read the real address back with [`MockServer::addr`].
//!
//! # Logging and metrics
//!
//! The library deliberately does **not** install a tracing subscriber or a
//! Prometheus recorder — both are process-global and would conflict with the
//! host application's own setup. Install your own subscriber if you want the
//! server's logs.

use std::net::SocketAddr;
use std::path::PathBuf;

use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

mod aws_event_stream;
mod handlers;
mod recorder;
mod replacer;
mod scenario;
mod websocket;

// Reachable from the binary via `internal`, hidden from docs and excluded
// from the public API contract. See the `internal` module below.
pub use recorder::{RecordedRequest, RequestKind};

#[doc(hidden)]
pub mod config;
#[doc(hidden)]
pub mod provider;
#[doc(hidden)]
pub mod server;

/// Internals shared with the `vidaimock` binary.
///
/// **Not part of the public API.** Nothing here is covered by semver — it may
/// change or disappear in any release. It exists only because the binary and
/// the library are the same crate, and the binary needs `AppConfig::load()`
/// and `start_server()` to drive the CLI. Library users want [`MockServer`].
#[doc(hidden)]
pub mod internal {
    pub use crate::config;
    pub use crate::provider;
    pub use crate::server;
}

/// Errors returned when starting or stopping an embedded server.
///
/// `#[non_exhaustive]`: new variants may be added in a future release without
/// a breaking change, so `match` on this must include a catch-all arm.
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// The bind address could not be parsed or resolved.
    InvalidAddress {
        addr: String,
        source: std::io::Error,
    },
    /// The address could not be bound — most often the port is already in use.
    Bind {
        addr: String,
        source: std::io::Error,
    },
    /// Configuration could not be assembled.
    Config(String),
    /// The server task failed or panicked.
    Runtime(String),
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Error::InvalidAddress { addr, source } => {
                write!(f, "invalid bind address '{}': {}", addr, source)
            }
            Error::Bind { addr, source } => {
                write!(
                    f,
                    "failed to bind {}: {} (is the port already in use?)",
                    addr, source
                )
            }
            Error::Config(msg) => write!(f, "configuration error: {}", msg),
            Error::Runtime(msg) => write!(f, "server runtime error: {}", msg),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::InvalidAddress { source, .. } | Error::Bind { source, .. } => Some(source),
            _ => None,
        }
    }
}

/// Builds a [`MockServer`].
///
/// Fields are private so that new options can be added without breaking
/// callers. Obtain one with [`MockServer::builder`].
pub struct MockServerBuilder {
    bind: String,
    config_dir: PathBuf,
    isolated: bool,
    latency_ms: Option<u64>,
    mode: Option<String>,
    max_body_mb: Option<u64>,
    record_requests: bool,
    seen_endpoint: bool,
    strip_path_prefix: Option<String>,
}

impl MockServerBuilder {
    fn new() -> Self {
        Self {
            bind: "127.0.0.1:0".to_string(),
            config_dir: PathBuf::from("config"),
            isolated: false,
            latency_ms: None,
            mode: None,
            max_body_mb: None,
            record_requests: false,
            seen_endpoint: false,
            strip_path_prefix: None,
        }
    }

    /// Address to bind, e.g. `"127.0.0.1:0"` for an ephemeral port.
    ///
    /// Defaults to `127.0.0.1:0`. Prefer port `0` in tests so parallel runs
    /// never collide.
    pub fn bind(mut self, addr: impl Into<String>) -> Self {
        self.bind = addr.into();
        self
    }

    /// Directory holding provider and template overrides.
    ///
    /// Defaults to `config`. Files found here take precedence over the
    /// providers and templates embedded in the crate. A missing directory is
    /// not an error — the embedded defaults are used.
    pub fn config_dir(mut self, dir: impl Into<PathBuf>) -> Self {
        self.config_dir = dir.into();
        self
    }

    /// Disable the embedded provider/template defaults, using only
    /// [`config_dir`](Self::config_dir). Mirrors `--isolated` on the CLI.
    pub fn isolated(mut self, isolated: bool) -> Self {
        self.isolated = isolated;
        self
    }

    /// Artificial delay applied to every response, in milliseconds.
    /// Mirrors `--latency` on the CLI. Defaults to `0` (no delay).
    ///
    /// Useful for mimicking provider latency, and for driving a client past
    /// its own timeout to check that its failure handling works:
    ///
    /// ```no_run
    /// # use vidaimock::MockServer;
    /// # async fn f() -> Result<(), Box<dyn std::error::Error>> {
    /// let server = MockServer::builder()
    ///     .latency_ms(2500)      // longer than the client's timeout
    ///     .start()
    ///     .await?;
    /// # Ok(()) }
    /// ```
    ///
    /// Individual requests can override this with the `X-Vidai-Latency`
    /// header, without restarting the server.
    pub fn latency_ms(mut self, ms: u64) -> Self {
        self.latency_ms = Some(ms);
        self
    }

    /// Operation mode: `"benchmark"` (default, no artificial delay),
    /// `"realistic"`, or `"debug"`. Mirrors `--mode` on the CLI.
    pub fn mode(mut self, mode: impl Into<String>) -> Self {
        self.mode = Some(mode.into());
        self
    }

    /// Regex for a leading path prefix to ignore when routing: with
    /// `"/d/[^/]+"`, `/d/a/v1/messages` is served as `/v1/messages`, and the
    /// recorded request keeps the full path. Mirrors `--strip-path-prefix` on
    /// the CLI. Unset by default; an invalid regex fails [`start`](Self::start).
    pub fn strip_path_prefix(mut self, pattern: impl Into<String>) -> Self {
        self.strip_path_prefix = Some(pattern.into());
        self
    }

    /// Largest request body accepted, in MiB; larger bodies get 413.
    /// Mirrors `--max-body-mb` on the CLI. Defaults to 32.
    pub fn max_body_mb(mut self, mb: u64) -> Self {
        self.max_body_mb = Some(mb);
        self
    }

    /// Record every request (and every WebSocket message) the server receives,
    /// for [`MockServer::requests`]. Off by default.
    ///
    /// Use it to check what a system under test actually sent upstream —
    /// model routing, injected headers, fallback order — which a response
    /// assertion cannot show:
    ///
    /// ```no_run
    /// # use vidaimock::MockServer;
    /// # async fn f() -> Result<(), Box<dyn std::error::Error>> {
    /// let server = MockServer::builder().record_requests(true).start().await?;
    /// // ... exercise the system under test ...
    /// let requests = server.requests();
    /// assert_eq!(requests[0].path, "/v1/chat/completions");
    /// assert_eq!(requests[0].json["model"], "gpt-4o");
    /// # Ok(()) }
    /// ```
    ///
    /// The record holds the latest 1,000 entries and the first 1 MiB of each
    /// body (longer ones are marked [`truncated`](RecordedRequest::truncated)).
    /// Credential headers (`authorization`, `x-api-key`, ...) and key-like
    /// query parameters are stored as `[redacted]`. Requests to `/health`,
    /// `/status`, `/metrics` and `/seen` are not recorded.
    ///
    /// While recording, request bodies are read in full before handling, so
    /// request streaming is lost; response streaming is unaffected.
    pub fn record_requests(mut self, record: bool) -> Self {
        self.record_requests = record;
        self
    }

    /// Also serve the record over HTTP at `GET /seen` (implies
    /// [`record_requests`](Self::record_requests)). Mirrors `--seen` on the
    /// CLI; useful when the test driving the server is not Rust.
    ///
    /// Answers loopback clients only (others get 404). `?clear=1` empties the
    /// record after returning it; `?kind=http` or `?kind=websocket` filters.
    pub fn seen_endpoint(mut self, enabled: bool) -> Self {
        self.seen_endpoint = enabled;
        self
    }

    /// Bind the listener and start serving.
    ///
    /// Returns as soon as the socket is bound, so the server is ready for
    /// requests the moment this resolves — no health polling required.
    pub async fn start(self) -> Result<MockServer, Error> {
        let listener = TcpListener::bind(&self.bind).await.map_err(|e| {
            // Distinguish "you typed it wrong" from "the port is taken";
            // they need different fixes.
            match e.kind() {
                std::io::ErrorKind::InvalidInput | std::io::ErrorKind::AddrNotAvailable => {
                    Error::InvalidAddress {
                        addr: self.bind.clone(),
                        source: e,
                    }
                }
                _ => Error::Bind {
                    addr: self.bind.clone(),
                    source: e,
                },
            }
        })?;

        let addr = listener.local_addr().map_err(|e| Error::Bind {
            addr: self.bind.clone(),
            source: e,
        })?;

        let mut config = config::AppConfig::for_embedded(&self.config_dir, self.isolated)
            .map_err(|e| Error::Config(e.to_string()))?;
        // Report the real port on /status, matching CLI behaviour.
        config.port = addr.port();
        config.host = addr.ip().to_string();

        // Builder overrides win over file/env config, mirroring how the CLI's
        // --latency and --mode flags are applied last.
        if let Some(ms) = self.latency_ms {
            config.latency.base_ms = ms;
        }
        if let Some(mode) = &self.mode {
            config.latency.mode = mode.clone();
        }
        if let Some(mb) = self.max_body_mb {
            config.max_body_mb = mb;
        }
        if self.seen_endpoint {
            config.seen = true;
        }
        if let Some(prefix) = &self.strip_path_prefix {
            config::compile_path_prefix(prefix)
                .map_err(|e| Error::Config(format!("invalid strip_path_prefix: {e}")))?;
            config.strip_path_prefix = Some(prefix.clone());
        }
        let recorder = if self.record_requests || config.seen {
            recorder::Recorder::enabled_default()
        } else {
            recorder::Recorder::disabled()
        };

        let registry = provider::init_registry_with_options(&self.config_dir, self.isolated);

        let ws_shutdown = websocket::WsShutdown::new();

        // `None` for metrics: install_recorder() is process-global and errors
        // on a second call, which would break parallel instances.
        let app = server::create_app_with_recorder(
            config,
            None,
            registry,
            ws_shutdown.clone(),
            recorder.clone(),
        )
        .await;

        use axum::serve::ListenerExt;
        let listener = listener.tap_io(server::configure_accepted_socket);

        let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
        let ws_shutdown_for_task = ws_shutdown.clone();
        let handle = tokio::spawn(async move {
            let trigger = ws_shutdown_for_task.clone();
            let _ = axum::serve(
                listener,
                app.into_make_service_with_connect_info::<SocketAddr>(),
            )
            .with_graceful_shutdown(async move {
                let _ = shutdown_rx.await;
                trigger.trigger();
            })
            .await;
            ws_shutdown_for_task.wait_closed().await;
        });

        Ok(MockServer {
            addr,
            shutdown: Some(shutdown_tx),
            ws_shutdown,
            recorder,
            handle: Some(handle),
        })
    }
}

/// A running in-process VidaiMock server.
///
/// Dropping this stops the server on a best-effort basis; prefer
/// [`shutdown`](Self::shutdown) when you want to await termination.
///
/// Fields are private so that new state can be added without breaking
/// callers.
pub struct MockServer {
    addr: SocketAddr,
    shutdown: Option<oneshot::Sender<()>>,
    ws_shutdown: websocket::WsShutdown,
    recorder: recorder::Recorder,
    handle: Option<JoinHandle<()>>,
}

impl MockServer {
    /// Start configuring a server.
    pub fn builder() -> MockServerBuilder {
        MockServerBuilder::new()
    }

    /// The address actually bound. With port `0` this is the ephemeral port
    /// the OS chose.
    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    /// Base URL for the running server, e.g. `http://127.0.0.1:54321`.
    ///
    /// Append the provider path your client expects — `/v1` for OpenAI-style
    /// clients, the bare URL for Anthropic.
    pub fn base_url(&self) -> String {
        format!("http://{}", self.addr)
    }

    /// Current count of active WebSocket connection tasks on this server.
    pub fn active_ws_connections(&self) -> usize {
        self.ws_shutdown.active_count()
    }

    /// Everything recorded so far, oldest first. Empty unless the server was
    /// built with [`record_requests`](MockServerBuilder::record_requests) or
    /// [`seen_endpoint`](MockServerBuilder::seen_endpoint).
    pub fn requests(&self) -> Vec<RecordedRequest> {
        self.recorder.snapshot()
    }

    /// Like [`requests`](Self::requests), but also empties the record in the
    /// same step, so nothing arriving in between is lost.
    pub fn take_requests(&self) -> Vec<RecordedRequest> {
        self.recorder.take()
    }

    /// Empty the record, e.g. between the setup and the action under test.
    pub fn clear_requests(&self) {
        self.recorder.clear();
    }

    /// Stop the server and wait for it to finish.
    ///
    /// Prefer this over dropping when the test needs the port released before
    /// it continues.
    pub async fn shutdown(mut self) -> Result<(), Error> {
        self.ws_shutdown.trigger();
        if let Some(tx) = self.shutdown.take() {
            let _ = tx.send(());
        }
        if let Some(handle) = self.handle.take() {
            handle.await.map_err(|e| Error::Runtime(e.to_string()))?;
        }
        Ok(())
    }
}

impl Drop for MockServer {
    fn drop(&mut self) {
        // Best-effort: signal shutdown and abort the task. We cannot await in
        // Drop, so callers who need to observe termination use shutdown().
        self.ws_shutdown.trigger();
        if let Some(tx) = self.shutdown.take() {
            let _ = tx.send(());
        }
        if let Some(handle) = self.handle.take() {
            handle.abort();
        }
    }
}

impl std::fmt::Debug for MockServer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MockServer")
            .field("addr", &self.addr)
            .finish()
    }
}
