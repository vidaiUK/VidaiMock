# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]
### Added
- `--strip-path-prefix <regex>` (`VIDAIMOCK_STRIP_PATH_PREFIX`, TOML
  `strip_path_prefix`; library: `MockServerBuilder::strip_path_prefix`).
  A leading path prefix that matches it, ending at a `/`, is ignored when
  routing, so `/d/a/v1/messages` is served as `/v1/messages`. The recorder
  and `/seen` keep the full path. This lets one mock stand in for several
  deployments behind a gateway and tell them apart. Unset by default; an
  invalid regex is a startup error.

## [0.5.0] - 2026-12-06
### Added
- Request recording (#10). Library: `MockServerBuilder::record_requests(true)`,
  then `MockServer::requests()`, `take_requests()` and `clear_requests()`,
  returning `RecordedRequest` (`seq`, `kind`, `socket`, `method`, `path`,
  `query`, `headers`, `body`, `json`, `truncated`). Binary: `--seen`
  (`VIDAIMOCK_SEEN`, TOML `seen`) serves the same record at `GET /seen`
  (`?clear=1`, `?kind=http|websocket`), to loopback clients only; library:
  `seen_endpoint(true)`. Off by default. WebSocket connections are recorded
  one entry per client message with a connection id. Keeps the latest 1,000
  entries and 1 MiB per body; credential headers and key-like query values
  are stored as `[redacted]`; `/health`, `/status`, `/metrics` and `/seen`
  are not recorded. While recording, request bodies are buffered, so request
  streaming is lost.
- `websocket.connection` in provider YAML: `refuse_status`, `bad_accept`,
  and `close_after_turns` with `close_timing` (`after_turn` or `next_turn`),
  `close_code` and `close_reason`. Templates rendered once per socket from the
  handshake's headers, path and query.
- Scenario directives `:vidai-ping`, `:vidai-close [code] [reason]`,
  `:vidai-cut` and `:vidai-hang`. Over WebSocket they send a ping, a close
  frame, drop the socket, or stop the turn; over HTTP, close ends the stream,
  cut aborts it mid-body, hang keeps it open, and ping is ignored.
- OpenAI Responses API WebSocket mode (`GET /v1/responses`) built on `tokio-tungstenite` over Hyper upgrades with path-based multi-provider WebSocket routing, RFC 6455 handshake validation, `permessage-deflate` rejection, `TCP_NODELAY`, `max_body_mb` frame/message limits (including unlimited `max_body_mb: 0`), RFC 6455 close codes (`1009`/`1007`/`1002`), bounded send/flush/close I/O, and graceful shutdown task tracking (`WsShutdown`, `MockServer::active_ws_connections`).
- Provider schema fields `websocket.warmup_template` (`openai/responses_stream/warmup.j2`) and `websocket.cancel_template` (`openai/responses_stream/cancel.j2`) in `config/providers/openai_responses.yaml`, computed warm-up (`generate: false`) input token estimation, and 1-based per-socket `ws_turn` template/scenario variable.
- Declarative YAML WebSocket scenario definitions (`websocket.scenarios.definitions` and `fallback_to_provider`) supporting `response_model`, `input_tokens`/`output_tokens` overrides, standalone `error` events, terminal `response.failed` outcomes (`stop.j2`), `delta_delay_ms` pacing, `last_user`/`first_user`/`static` text sources, UTF-8-safe fixed-width `chunk_chars` splitting, and transport fault primitives (`stop_after_deltas`, `turn_action: "hang" | "drop"`, `fragment_event` / `fragment_count`, and `split_writes`)—wiring all 10 scenarios (`default`, `fail`, `error`, `slow`, `echo`, `recall`, `hang`, `drop`, `fragmented`, `split`) in `config/providers/openai_responses.yaml`.
- Pre-upgrade HTTP status/scenario rejection (`X-Mock-Status`, `?chaos_status=`, `X-Vidai-Scenario: error`) with OpenAI error JSON and `Retry-After: 2` on `429`/`503` (`response_headers`), plus RFC 6455 handshake validation returning `426 Upgrade Required` (`Sec-WebSocket-Version: 13`) on unsupported versions or forced `426`, `400 Bad Request` on missing/invalid handshake headers, and `405 Method Not Allowed` on plain `GET /v1/responses` with zero leaked tasks.
- Concurrent WebSocket read/stream loop via `tokio::select!` with immediate `Ping`/`Close`/`response.cancel` handling (emitting `usage` via `cancel.j2`), preemptible `ActiveTurnState::Hung` state, FIFO `response.create` queueing, nested `response: { ... }` payload normalization, bounded per-socket `response_id` retention (`MAX_STORED_TURNS`), bounded cross-socket persistence for `store: true` (`SharedResponseStore`), parent ID eviction on failed/error chained turns, fresh `resp_` IDs on recorded scenario playback, `first_user_text` capture across all valid `input` shapes, and shared scenario/streaming execution via `scenario::prepare` and `handlers::prepare_provider_stream`.
- Wire-level, unit, and integration tests covering all 10 WebSocket scenarios, `SocketStream` 1-byte write chunking, RFC 6455 multi-fragment frames with interleaved `Ping`, handshake/close-code handling, concurrency/shutdown cleanup (`tests/websocket.rs` across `handshake`, `scenarios`, `concurrency`, `protocol` with `tests/fixtures/`), and plain HTTP `/v1/responses` non-regression (`tests/routes.rs`), alongside scenario/handshake documentation in `README.md` and `mkdocs/docs/providers/openai.md`.

### Changed
- Recorded scenario playback on a WebSocket reports the request's own
  `previous_response_id` (or `null`) instead of the one in the recording.
- HTTP-visible updates to `/v1/responses` (`config/providers/openai_responses.yaml` and OpenAI Responses templates):
  - Added `error_template: "openai/error.json.j2"` so HTTP error responses return OpenAI JSON error envelopes.
  - Added `response_headers` emitting `x-request-id` (`req_...`) on responses and conditional `Retry-After: 2` on `429`/`503` responses (and inserted `status_code` into Tera context before rendering `response_headers` on non-streaming scenario errors).
  - Echoed `previous_response_id` in `openai/responses.json.j2`, `openai/responses_stream/start.j2`, and `stop.j2` when supplied on the request.
- `openai/responses.json.j2`, `openai/responses_stream/start.j2`, `stop.j2`, and `warmup.j2` read `model` and `input_tokens` from context so `request_mapping` and scenarios can customize dated model names and per-turn token usage.
- Unknown WebSocket client message types are ignored (logged at debug) rather than emitting `error` frames, and `previous_response_id` chaining no longer carries over `instructions`, `tools`, or `model`.

## [0.4.0] - 2026-10-27
### Changed
- Responses report the model the client asked for (body `model`, or the
  model in the URL for Gemini, Vertex and Bedrock). Before, OpenAI and
  Anthropic reported the provider name (`"openai"`, `"anthropic"`) and
  Gemini always `gemini-2.5-flash`, which broke gateway cost lookup and
  alias tests. Azure without a model reports `gpt-4o-2024-08-06`.
- Requests with an empty or non-JSON body now reach providers (templates see
  `json` as `{}`) instead of being rejected; multipart bodies are parsed.
- Default request body limit is 32 MiB (was a fixed 2 MiB).
- Library: `ProviderConfig` and `ProviderStreamConfig` have new public fields
  (`response_headers`, `methods`, `body_encoding`, `scenarios`,
  `aws_payload`); code that builds them with struct literals must set them.

### Removed
- `tests/dynamic_variables_verification.py`, which tested template features
  that no longer exist.

### Added
- Stream templates get `chunk_index` (zero-based), `chunk_count` and
  `stream_text` (#11).
- `response_headers` in provider config (templated, conditional). Bundled
  OpenAI and Anthropic send request ids, rate-limit headers and `retry-after`
  on 429/503.
- Routes: Anthropic `/v1/messages/count_tokens`; legacy `/v1/completions`
  (streaming too); `GET`/`DELETE /v1/responses/{id}` and `/input_items`;
  `/v1/audio/speech`, `/transcriptions`, `/translations`; `/v1/videos`
  create/list/get/delete/content; Mistral `/v1/ocr`; `/v1/images/edits` and
  `/variations`.
- Provider `methods` (default POST), `body_encoding: base64` for binary
  bodies, multipart request bodies, and `method` in the template context.
- Scenario playback: `scenarios: {dir, key}` replays scripted `.sse` /
  `.body` / `.status` files per request (`X-Vidai-Scenario` or a key such as
  the model name), one network write per event, with `:vidai-delay` and
  `:vidai-split` directives.
- `X-Vidai-Usage` sets exact usage numbers (input, output, cached,
  cache_write, reasoning) in each provider's own usage shape.
- `X-Vidai-Output-Tokens: n|max` scales output length and reported tokens.
- `max_body_mb` (TOML, `VIDAIMOCK_MAX_BODY_MB`, `--max-body-mb`, builder);
  default 32 MiB, was a fixed 2 MiB.
- `stream.aws_payload` (`bytes`|`json`) for Bedrock event streams.

### Fixed
- Responses stream `sequence_number` is contiguous (was 4 for every delta and
  skipped 3 for tool calls); `output_text.done` and the closing events carry
  the streamed text, not a placeholder.
- Stream text is JSON-escaped in every bundled template; quotes or
  backslashes no longer break frames (stock OpenAI JSON-mode streams were
  invalid). Azure/Mistral prompt echo is escaped too.
- OpenAI streams keep one id per stream and report the requested model.
- Azure streams send a `finish_reason` chunk; Vertex streams like Gemini
  (no `[DONE]`); Bedrock `/invoke` returns the Anthropic Messages body;
  `invoke-with-response-stream` carries the Anthropic events (was empty
  `bytes`); `converse-stream` sends real Converse events.
- Inline templates (`template_body`, `response_body`, …) can use helpers such
  as `uuid()` and `has_tool_result`, and are parsed once at load.
- Template render failures and invalid provider YAML are logged instead of
  silently producing empty output or a missing provider.
- SSE mode: multi-line payloads get one `data:` line per line; a template that
  renders nothing sends no frame.
- Requests without `messages` (e.g. Bedrock Titan-style `{"prompt": …}`, or
  an empty body) get a normal response instead of a template error.

## [0.3.1] - 2026-08-04
### Added
- `MockServerBuilder::latency_ms()` and `::mode()` — the library equivalents
  of `--latency` and `--mode`. Without them a Rust consumer could start the
  server in-process but not slow it down, so the CLI's soak/fault-injection
  pattern had no library equivalent:

  ```rust
  let server = MockServer::builder()
      .mode("realistic")
      .latency_ms(2500)   // past the client's timeout
      .start()
      .await?;
  ```

  Builder settings are applied after file and environment config, mirroring
  how the CLI applies its flags last.
- `tests/gateway_soak_contract.rs` — pins the behaviour long-running gateway
  soak tests depend on: sustained concurrent load with no errors, `/health`
  staying live under load, latency actually being applied (both configured
  and via `X-Vidai-Latency`), all three soak endpoints staying correct, SSE
  framing holding across repeated streams, and the server staying correct
  after sustained traffic.

### Notes
- Purely additive. No existing behaviour changes: latency still defaults to
  off, and the CLI is untouched.
- The contract tests are modelled on a real deployment — NVIDIA NeMo
  Switchyard uses VidaiMock as the hermetic backend for its release soak
  rehearsal ([Switchyard#176](https://github.com/NVIDIA-NeMo/Switchyard/pull/176)).

## [0.3.0] - 2026-08-03
### Added
- **Rust library target** — embed the mock server directly in Rust
  integration tests instead of orchestrating an external process
  ([#9](https://github.com/vidaiUK/VidaiMock/issues/9)):

  ```rust
  let server = vidaimock::MockServer::builder()
      .bind("127.0.0.1:0")
      .start()
      .await?;
  ```

  Same providers, templates and behaviour as the binary. `start()`
  returns once the socket is bound, so no health polling is needed.
  Instances share no global state, so parallel tests are safe. See the
  [Rust Library recipe](https://vidai.uk/docs/mock/recipes/rust-library/).
- Published to [crates.io](https://crates.io/crates/vidaimock) — the
  library is consumed as a normal `[dev-dependencies]` entry.
- 10 integration tests covering ephemeral ports, parallel instances,
  shutdown, drop cleanup, isolated mode and typed error variants.

### Changed
- `start_server()` now returns `Err` on a bind failure instead of calling
  `std::process::exit(1)`. A library must never terminate its host
  process. CLI output and exit code are unchanged — verified
  byte-identical against v0.2.11.
- README and installation docs present Docker, binary, source and library
  as peer options ordered by effort, rather than leading Docker-first.
- Copyright year updated to 2026.

### Notes
- Process-global initialisation (Prometheus recorder, tracing subscriber,
  allocator) stays in the binary. The library installs none of them, so it
  will not fight with a host application's own setup.
- The public API is deliberately small. Everything else sits behind a
  `#[doc(hidden)]` `internal` module that is explicitly **not** covered by
  semver.

## [0.2.11] - 2026-08-02
### Added
- Tool calling for the OpenAI-compatible providers — `azure-openai`,
  `mistral`, `openai-compatible`, `groq` and `openrouter` previously
  ignored `tools` entirely and echoed the request back. They now return a
  proper `tool_calls` response and terminate the agentic loop with a text
  synthesis once a tool result is in the history.
- VM-013 test suite covering all five providers in both modes.

### Fixed
- The shared OpenAI-compatible streaming chunk template emitted a tool
  call as the literal text `[[object]]` instead of a `tool_calls` delta —
  the same defect fixed for `/v1/responses` in 0.2.10.

### Notes
- Each provider keeps its own response envelope: Groq's timing fields and
  system fingerprint, OpenRouter's `provider` and `total_cost`.
- `groq` and `openrouter` declare no `stream:` block and remain
  non-streaming only.

## [0.2.10] - 2026-08-02
### Fixed
- **Streaming `/v1/responses` never returned a tool call**
  ([#8](https://github.com/vidaiUK/VidaiMock/issues/8)). A request
  carrying `tools` with `"stream": true` fell back to generic filler text
  while the identical non-streaming request correctly returned a
  `function_call`. The streaming templates had no tool branch, so the
  detected tool call was stringified as `[[object]]`.
- **Agentic tool loops never terminated** on `/v1/responses`. Branching
  was on the presence of `tools` alone, so replaying a tool result
  produced another tool call indefinitely — in both streaming and
  non-streaming modes.
- **Unstable stream ids.** Templates called `uuid()` per interpolation, so
  `resp_`/`msg_` ids differed across events within a single stream. Real
  OpenAI keeps them stable.

### Added
- VM-012 test suite for the Responses API across both modes and both
  turns of a tool loop.
- `tests/test_tool_calling_matrix.py` — a provider × mode × turn parity
  matrix asserting that any provider supporting tool calls does so in
  **both** streaming and non-streaming modes.

## [0.2.9] - 2026-05-24
### Added
- **Docker Compose setup** at [`docker/`](docker/) — `curl -O … && docker
  compose up` flow with optional `./overrides` mount for editing
  providers/templates, and `VIDAIMOCK_ISOLATED=true` env var to lock
  the surface down. See [docker/README.md](docker/README.md) and
  [Docker Compose recipe](https://vidai.uk/docs/mock/recipes/docker-compose/).
- `workflow_dispatch` on `.github/workflows/docker.yml` lets us push
  Docker-only RC images without re-running the entire Release pipeline
  (sources binaries from a previously published tarball).

### Changed
- README + mkdocs lead with Docker Compose as the recommended Docker
  path; bare `docker run` kept as the throwaway evaluator one-liner.
- No Rust code changes in this release — binary is byte-identical to
  v0.2.8. Docker image at `:0.2.9` and `:latest` cosign-signed against
  the same Vidai release key.

## [0.2.8] - 2026-05-24
### Added
- `--isolated` flag (also `VIDAIMOCK_ISOLATED` env / `isolated = true`
  in TOML) — skip embedded providers + templates and serve only what
  `--config-dir` declares. For production CI rigs and security audits.
  Closes issue #6.
- Signed multi-arch Docker image at `ghcr.io/vidaiuk/vidaimock` with
  cosign — `linux/amd64` + `linux/arm64`. Closes issue #5.
- Release tarballs (all 5 platforms) now ship with `.bundle` sidecar
  cosign signatures for the binary AND the tarball. Verifiable against
  the Vidai release key at `https://vidai.uk/.well-known/cosign.pub`.
- 404 response in isolated mode includes a mode-aware hint pointing
  users at `/status` for diagnostics.

### Changed
- `models_handler` no longer returns a misleading `gpt-4` fallback when
  no providers are loaded — returns an empty list instead.

## [Unreleased]
### Added
- Vertex AI provider with support for Google Cloud endpoint patterns.
- Robust Google Gemini AI Studio vs Vertex AI matching logic.
- Comprehensive documentation restructure (10+ new guides).
- Enhanced `extract_content_from_str` for better Gemini/Vertex streaming support.
- **Provider Priority**: New `priority` field in YAML configs for deterministic matching when patterns overlap.
- **Stable Context Variables**: `{{ uuid }}` and `{{ timestamp }}` (Number) are now stable across the entire request.

### Fixed
- Route conflict between Gemini POST and Anthropic GET paths.
- Tera template syntax for `random_int` (requires named arguments).
- Regression in template context variables (`uuid`, `timestamp`).

## [0.1.0] - 2025-12-15

### Added
- Initial release of VidaiMock
- Multi-provider support: OpenAI, Anthropic, Gemini, OpenRouter formats
- High-performance async server using Axum and Tokio
- `mimalloc` allocator for improved performance
- Latency simulation modes: `benchmark` (zero-latency) and `realistic` (configurable delay + jitter)
- Custom preset support via JSON files in `presets/` directory
- Custom response file override via `--response-file` flag
- Configurable endpoints via CLI or TOML config file
- Prometheus metrics endpoint (`/metrics`)
- Health check endpoint (`/health`)
- Status endpoint (`/status`)
- Echo handler for debugging
- Path traversal protection (security hardened)
- Fuzz testing with proptest
- Configurable bind address via `--host` flag
- Graceful shutdown on SIGTERM/SIGINT
- Structured JSON logging via tracing

### Security
- Path traversal protection tested and verified
- No `unsafe` code blocks
- Configurable network binding (localhost vs all interfaces)

### Documentation
- README with quick start guide
- USER_GUIDE with detailed configuration
- TUNING guide for performance optimization
- SECURITY.md for vulnerability reporting
- CONTRIBUTING.md for contributors
