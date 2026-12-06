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
 * Integration tests for OpenAI Responses API WebSocket mode (`GET /v1/responses`),
 * organized by focus area: handshake, scenarios, concurrency, and protocol.
 */

#[path = "websocket/common.rs"]
mod common;
#[path = "websocket/concurrency.rs"]
mod concurrency;
#[path = "websocket/connection.rs"]
mod connection;
#[path = "websocket/handshake.rs"]
mod handshake;
#[path = "websocket/protocol.rs"]
mod protocol;
#[path = "websocket/scenarios.rs"]
mod scenarios;
