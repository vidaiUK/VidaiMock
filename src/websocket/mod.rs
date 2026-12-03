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
 * VidaiMock: WebSocket transport, protocol abstraction, and routing facade.
 */

mod protocol;
mod responses;
mod transport;

#[allow(unused_imports)]
pub(crate) use protocol::{WsAction, WsContext, WsInbound, WsOutbound, WsProtocol};
#[allow(unused_imports)]
pub(crate) use transport::{handle_upgrade, has_ws_upgrade_headers, SocketStream, WsShutdown};

/// Supported `websocket.protocol` values in provider YAML configs.
pub(crate) const SUPPORTED_PROTOCOLS: &[&str] = &["openai-responses"];

pub(crate) fn is_supported_protocol(name: &str) -> bool {
    SUPPORTED_PROTOCOLS.contains(&name)
}

pub(crate) fn create_protocol(name: &str) -> Option<Box<dyn WsProtocol>> {
    match name {
        "openai-responses" => Some(Box::new(responses::OpenAiResponsesProtocol::default())),
        _ => None,
    }
}
