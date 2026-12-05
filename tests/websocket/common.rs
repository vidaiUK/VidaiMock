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

use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

use futures::{SinkExt, StreamExt};
use serde_json::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_tungstenite::{
    connect_async,
    tungstenite::{client::IntoClientRequest, http::StatusCode, Message},
    MaybeTlsStream, WebSocketStream,
};
use vidaimock::MockServer;

pub type WsClient = WebSocketStream<MaybeTlsStream<TcpStream>>;

/// Generous anti-deadlock ceiling for async operations in WebSocket tests so
/// slow or noisy CI runners do not flake while deadlocks still fail promptly.
pub const TEST_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Default)]
pub struct ServerOpts<'a> {
    pub fixture: Option<&'a str>,
    pub isolated: bool,
    pub max_body_mb: Option<u64>,
}

pub fn fixture_dir(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures")
        .join(name)
}

/// Shared server-start helper across all WebSocket integration test modules.
pub async fn start_server(opts: ServerOpts<'_>) -> MockServer {
    let mut builder = MockServer::builder().bind("127.0.0.1:0");
    if let Some(fixture) = opts.fixture {
        builder = builder.config_dir(fixture_dir(fixture));
    }
    if opts.isolated {
        builder = builder.isolated(true);
    }
    if let Some(mb) = opts.max_body_mb {
        builder = builder.max_body_mb(mb);
    }
    builder.start().await.unwrap()
}

pub async fn connect_ws(server: &MockServer, extra_headers: &[(&str, &str)]) -> WsClient {
    let url = format!("ws://{}/v1/responses", server.addr());
    let mut req = url.into_client_request().unwrap();
    for (k, v) in extra_headers {
        req.headers_mut().insert(
            k.parse::<tokio_tungstenite::tungstenite::http::HeaderName>()
                .unwrap(),
            v.parse().unwrap(),
        );
    }
    let (ws, resp) = connect_async(req)
        .await
        .expect("WebSocket handshake should succeed");
    assert_eq!(resp.status(), StatusCode::SWITCHING_PROTOCOLS);
    ws
}

pub async fn open_raw_ws(addr: SocketAddr, extra_headers: &[(&str, &str)]) -> TcpStream {
    let mut tcp = TcpStream::connect(addr).await.unwrap();
    let mut req = format!(
        "GET /v1/responses HTTP/1.1\r\n\
         Host: {addr}\r\n\
         Upgrade: websocket\r\n\
         Connection: Upgrade\r\n\
         Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
         Sec-WebSocket-Version: 13\r\n"
    );
    for (k, v) in extra_headers {
        req.push_str(&format!("{k}: {v}\r\n"));
    }
    req.push_str("\r\n");
    tcp.write_all(req.as_bytes()).await.unwrap();

    let mut hdr_buf = Vec::new();
    let mut byte = [0u8; 1];
    tokio::time::timeout(TEST_TIMEOUT, async {
        while !hdr_buf.ends_with(b"\r\n\r\n") {
            tcp.read_exact(&mut byte).await.unwrap();
            hdr_buf.push(byte[0]);
        }
    })
    .await
    .expect("timed out reading raw WebSocket 101 response");
    let hdr_str = String::from_utf8_lossy(&hdr_buf);
    assert!(hdr_str.starts_with("HTTP/1.1 101 "), "got: {hdr_str}");
    tcp
}

pub async fn send_json(ws: &mut WsClient, payload: &Value) {
    ws.send(Message::Text(payload.to_string().into()))
        .await
        .expect("sending WebSocket text frame should succeed");
}

pub async fn read_turn_events(ws: &mut WsClient) -> Vec<Value> {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let mut events = Vec::new();
        while let Some(frame) = ws.next().await {
            let msg = frame.expect("WebSocket frame should be valid");
            match msg {
                Message::Text(txt) => {
                    let v: Value = serde_json::from_str(txt.as_str())
                        .unwrap_or_else(|e| panic!("WS frame is not JSON ({e}): {txt}"));
                    let kind = v["type"].as_str().unwrap_or_default().to_string();
                    events.push(v);
                    if matches!(
                        kind.as_str(),
                        "response.completed"
                            | "response.failed"
                            | "response.incomplete"
                            | "response.cancelled"
                            | "error"
                    ) {
                        break;
                    }
                }
                Message::Ping(_) | Message::Pong(_) => continue,
                other => panic!("unexpected WebSocket frame: {other:?}"),
            }
        }
        events
    })
    .await
    .expect("timed out waiting for WebSocket turn events")
}

#[derive(Debug)]
pub struct RawWsFrame {
    pub fin: bool,
    pub opcode: u8,
    pub payload: Vec<u8>,
}

/// Try decoding one unmasked server-to-client RFC 6455 frame from `buf`,
/// returning `(frame, consumed_bytes)` if enough bytes have arrived.
pub fn try_decode_raw_server_frame(buf: &[u8]) -> Option<(RawWsFrame, usize)> {
    if buf.len() < 2 {
        return None;
    }
    let fin = (buf[0] & 0x80) != 0;
    let opcode = buf[0] & 0x0F;
    let masked = (buf[1] & 0x80) != 0;
    assert!(!masked, "server-to-client RFC 6455 frames must be unmasked");

    let (len, hdr_len) = match buf[1] & 0x7F {
        n @ 0..=125 => (n as usize, 2),
        126 => {
            if buf.len() < 4 {
                return None;
            }
            (u16::from_be_bytes([buf[2], buf[3]]) as usize, 4)
        }
        127 => {
            if buf.len() < 10 {
                return None;
            }
            (
                u64::from_be_bytes(buf[2..10].try_into().unwrap()) as usize,
                10,
            )
        }
        _ => unreachable!(),
    };
    if buf.len() < hdr_len + len {
        return None;
    }
    Some((
        RawWsFrame {
            fin,
            opcode,
            payload: buf[hdr_len..hdr_len + len].to_vec(),
        },
        hdr_len + len,
    ))
}

pub async fn read_raw_server_frame(stream: &mut TcpStream) -> std::io::Result<RawWsFrame> {
    let mut hdr = [0u8; 2];
    stream.read_exact(&mut hdr).await?;
    let fin = (hdr[0] & 0x80) != 0;
    let opcode = hdr[0] & 0x0F;
    let masked = (hdr[1] & 0x80) != 0;
    assert!(!masked, "server-to-client RFC 6455 frames must be unmasked");

    let len = match hdr[1] & 0x7F {
        n @ 0..=125 => n as usize,
        126 => {
            let mut ext = [0u8; 2];
            stream.read_exact(&mut ext).await?;
            u16::from_be_bytes(ext) as usize
        }
        127 => {
            let mut ext = [0u8; 8];
            stream.read_exact(&mut ext).await?;
            u64::from_be_bytes(ext) as usize
        }
        _ => unreachable!(),
    };
    let mut payload = vec![0u8; len];
    stream.read_exact(&mut payload).await?;
    Ok(RawWsFrame {
        fin,
        opcode,
        payload,
    })
}

pub async fn write_masked_client_frame(
    stream: &mut TcpStream,
    opcode: u8,
    fin: bool,
    payload: &[u8],
) {
    let mask = [0x12u8, 0x34, 0x56, 0x78];
    let mut out = Vec::with_capacity(payload.len() + 14);
    out.push(if fin { 0x80 | opcode } else { opcode });
    if payload.len() <= 125 {
        out.push(0x80 | (payload.len() as u8));
    } else if payload.len() <= u16::MAX as usize {
        out.push(0x80 | 126);
        out.extend_from_slice(&(payload.len() as u16).to_be_bytes());
    } else {
        out.push(0x80 | 127);
        out.extend_from_slice(&(payload.len() as u64).to_be_bytes());
    }
    out.extend_from_slice(&mask);
    for (i, &b) in payload.iter().enumerate() {
        out.push(b ^ mask[i % 4]);
    }
    stream.write_all(&out).await.unwrap();
}

pub async fn wait_until_zero_connections(server: &MockServer) {
    tokio::time::timeout(TEST_TIMEOUT, async {
        while server.active_ws_connections() > 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("active_ws_connections() did not return to 0 cleanly");
}
