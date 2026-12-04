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

use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_tungstenite::{
    connect_async,
    tungstenite::{client::IntoClientRequest, http::StatusCode, Error as WsError},
};

use crate::common::{
    connect_ws, read_turn_events, send_json, start_server, wait_until_zero_connections, ServerOpts,
    TEST_TIMEOUT,
};

#[tokio::test]
async fn ws_upgrade_accepts_openai_beta_headers() {
    let server = start_server(ServerOpts::default()).await;

    for beta in [
        "responses_websockets=2026-02-06",
        "responses_websockets=2099-12-31",
    ] {
        let mut ws = connect_ws(&server, &[("OpenAI-Beta", beta)]).await;
        ws.close(None).await.unwrap();
    }

    wait_until_zero_connections(&server).await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn ws_handshake_rejections_and_rfc6455_validation() {
    let server = start_server(ServerOpts::default()).await;
    let client = reqwest::Client::new();
    let url = format!("{}/v1/responses", server.base_url());

    // 1. Canonical 405 Method Not Allowed checks: unsupported HTTP methods,
    //    plain non-upgrade GET, and non-websocket Upgrade: h2c on GET.
    for method in [
        reqwest::Method::PUT,
        reqwest::Method::DELETE,
        reqwest::Method::PATCH,
        reqwest::Method::GET,
    ] {
        let resp = client.request(method.clone(), &url).send().await.unwrap();
        assert_eq!(
            resp.status(),
            StatusCode::METHOD_NOT_ALLOWED,
            "{method} /v1/responses must return 405"
        );
        assert_eq!(server.active_ws_connections(), 0);
    }

    let get_h2c = client
        .get(&url)
        .header("Upgrade", "h2c")
        .header("Connection", "Upgrade")
        .header("Sec-WebSocket-Version", "13")
        .header("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")
        .send()
        .await
        .unwrap();
    assert_eq!(get_h2c.status(), StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(server.active_ws_connections(), 0);

    // POST /v1/responses with Upgrade: h2c or stray Sec-WebSocket-* headers remains normal HTTP 200.
    let post_h2c = client
        .post(&url)
        .header("Upgrade", "h2c")
        .header("Connection", "Upgrade")
        .json(&json!({"model": "gpt-4o-mini", "input": "h2c post"}))
        .send()
        .await
        .unwrap();
    assert_eq!(post_h2c.status(), StatusCode::OK);

    let post_stray_ws = client
        .post(&url)
        .header("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")
        .header("Sec-WebSocket-Version", "13")
        .json(&json!({"model": "gpt-4o-mini", "input": "stray ws headers"}))
        .send()
        .await
        .unwrap();
    assert_eq!(post_stray_ws.status(), StatusCode::OK);

    // 2. Canonical 400 Bad Request checks: malformed request target and invalid WS handshake headers.
    let mut raw_tcp = TcpStream::connect(server.addr()).await.unwrap();
    raw_tcp
        .write_all(
            b"GET /v1/responses?bad=hello world HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        )
        .await
        .unwrap();
    let mut raw_resp = String::new();
    tokio::time::timeout(TEST_TIMEOUT, raw_tcp.read_to_string(&mut raw_resp))
        .await
        .unwrap()
        .unwrap();
    assert!(
        raw_resp.starts_with("HTTP/1.1 400 "),
        "malformed query string must return 400 Bad Request, got: {raw_resp}"
    );
    assert_eq!(server.active_ws_connections(), 0);

    let missing_key_resp = client
        .get(&url)
        .header("Upgrade", "websocket")
        .header("Connection", "Upgrade")
        .header("Sec-WebSocket-Version", "13")
        .send()
        .await
        .unwrap();
    assert_eq!(missing_key_resp.status(), StatusCode::BAD_REQUEST);
    assert_eq!(server.active_ws_connections(), 0);

    for (hdr, val) in [
        ("Sec-WebSocket-Key", "not-16-bytes"),
        ("Connection", "close"),
    ] {
        let resp = client
            .get(&url)
            .header("Upgrade", "websocket")
            .header(
                "Connection",
                if hdr == "Connection" { val } else { "Upgrade" },
            )
            .header("Sec-WebSocket-Version", "13")
            .header(
                "Sec-WebSocket-Key",
                if hdr == "Sec-WebSocket-Key" {
                    val
                } else {
                    "dGhlIHNhbXBsZSBub25jZQ=="
                },
            )
            .send()
            .await
            .unwrap();
        assert_eq!(
            resp.status(),
            StatusCode::BAD_REQUEST,
            "header {hdr}={val} must yield 400"
        );
        assert_eq!(server.active_ws_connections(), 0);
    }

    // 3. Canonical 426 Upgrade Required checks: always include `Sec-WebSocket-Version: 13`.
    for bad_ver in ["8", "12"] {
        let resp = client
            .get(&url)
            .header("Upgrade", "websocket")
            .header("Connection", "Upgrade")
            .header("Sec-WebSocket-Version", bad_ver)
            .header("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::UPGRADE_REQUIRED);
        assert_eq!(resp.headers().get("sec-websocket-version").unwrap(), "13");
        assert_eq!(server.active_ws_connections(), 0);
    }

    let forced_426 = client
        .get(&url)
        .header("Upgrade", "websocket")
        .header("Connection", "Upgrade")
        .header("Sec-WebSocket-Version", "13")
        .header("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")
        .header("X-Mock-Status", "426")
        .send()
        .await
        .unwrap();
    assert_eq!(forced_426.status(), StatusCode::UPGRADE_REQUIRED);
    assert_eq!(
        forced_426
            .headers()
            .get("sec-websocket-version")
            .expect("426 pre-upgrade must include Sec-WebSocket-Version: 13"),
        "13"
    );
    assert_eq!(server.active_ws_connections(), 0);

    // 4. WebSocket exact matcher (`^/v1/responses$`) rejects subpaths cleanly.
    let err_extra = connect_async(format!("ws://{}/v1/responses/extra", server.addr()))
        .await
        .expect_err("WS upgrade to /v1/responses/extra must be rejected");
    match err_extra {
        WsError::Http(resp) => assert_ne!(resp.status(), StatusCode::SWITCHING_PROTOCOLS),
        other => panic!("expected non-101 Http response on /v1/responses/extra, got {other:?}"),
    }

    let err_nested = connect_async(format!("ws://{}/v1/responses/extra/nested", server.addr()))
        .await
        .expect_err("WS upgrade to /v1/responses/extra/nested must be rejected");
    match err_nested {
        WsError::Http(resp) => assert_eq!(resp.status(), StatusCode::NOT_FOUND),
        other => panic!("expected 404 on /v1/responses/extra/nested, got {other:?}"),
    }
    assert_eq!(server.active_ws_connections(), 0);

    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn ws_permessage_deflate_rejected_and_turn_completes() {
    let server = start_server(ServerOpts::default()).await;

    // Canonical check: offering `permessage-deflate` must never return `Sec-WebSocket-Extensions`
    // on `101 Switching Protocols`, and normal text turns succeed cleanly.
    let mut req = format!("ws://{}/v1/responses", server.addr())
        .into_client_request()
        .unwrap();
    req.headers_mut().insert(
        "Sec-WebSocket-Extensions",
        "permessage-deflate; client_max_window_bits"
            .parse()
            .unwrap(),
    );
    let (mut ws, resp) = connect_async(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::SWITCHING_PROTOCOLS);
    assert!(
        resp.headers().get("sec-websocket-extensions").is_none(),
        "server must not negotiate permessage-deflate"
    );

    send_json(
        &mut ws,
        &json!({"type": "response.create", "model": "gpt-4o-mini", "input": "No deflate turn"}),
    )
    .await;
    let turn = read_turn_events(&mut ws).await;
    assert_eq!(turn.last().unwrap()["type"], "response.completed");

    ws.close(None).await.unwrap();
    wait_until_zero_connections(&server).await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn ws_preupgrade_status_and_scenario_error_responses() {
    let server = start_server(ServerOpts::default()).await;

    // Pre-upgrade HTTP status injections via X-Mock-Status (including 429 & 503 Retry-After).
    for status in [401u16, 403, 429, 500, 503] {
        let mut req = format!("ws://{}/v1/responses", server.addr())
            .into_client_request()
            .unwrap();
        req.headers_mut()
            .insert("X-Mock-Status", status.to_string().parse().unwrap());
        let err = connect_async(req)
            .await
            .expect_err("error status must reject upgrade before 101");
        match err {
            WsError::Http(resp) => {
                assert_eq!(resp.status().as_u16(), status);
                if status == 429 || status == 503 {
                    assert_eq!(
                        resp.headers()
                            .get("retry-after")
                            .expect("Retry-After header required on 429/503")
                            .to_str()
                            .unwrap(),
                        "2"
                    );
                }
                let body_bytes = resp.body().as_ref().expect("HTTP error body must exist");
                let body: Value = serde_json::from_slice(body_bytes).unwrap();
                assert!(
                    body["error"]["message"].is_string(),
                    "pre-upgrade error body must match OpenAI JSON error schema: {body}"
                );
            }
            other => panic!("expected Http error for X-Mock-Status {status}, got {other:?}"),
        }
        assert_eq!(
            server.active_ws_connections(),
            0,
            "rejected upgrade (status {status}) must leave active connections at 0"
        );
    }

    // Pre-upgrade scenario error via X-Vidai-Scenario: error -> 429 + Retry-After + OpenAI JSON body.
    let mut scen_req = format!("ws://{}/v1/responses", server.addr())
        .into_client_request()
        .unwrap();
    scen_req
        .headers_mut()
        .insert("X-Vidai-Scenario", "error".parse().unwrap());
    match connect_async(scen_req).await {
        Err(WsError::Http(resp)) => {
            assert_eq!(resp.status(), StatusCode::TOO_MANY_REQUESTS);
            assert_eq!(resp.headers().get("retry-after").unwrap(), "2");
            let body: Value = serde_json::from_slice(resp.body().as_ref().unwrap()).unwrap();
            assert_eq!(body["error"]["code"], "rate_limit_exceeded");
        }
        other => panic!("expected Http 429 for X-Vidai-Scenario: error, got {other:?}"),
    }
    assert_eq!(server.active_ws_connections(), 0);

    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn ws_resilient_config_dir_skips_invalid_ws_provider_and_serves_valid_routes() {
    let server = start_server(ServerOpts {
        fixture: Some("ws_resilient_invalid_provider"),
        isolated: true,
        ..Default::default()
    })
    .await;
    let client = reqwest::Client::new();

    // Invalid WebSocket provider was skipped and never registered.
    let bad_http = client
        .post(format!("{}/v1/bad-ws", server.base_url()))
        .json(&json!({"input": "x"}))
        .send()
        .await
        .unwrap();
    assert_eq!(bad_http.status(), StatusCode::NOT_FOUND);
    assert!(
        connect_async(format!("ws://{}/v1/bad-ws", server.addr()))
            .await
            .is_err(),
        "invalid ws provider must not accept upgrades"
    );

    // Remaining valid provider and compiled templates loaded and serve 200 OK.
    let good_resp = client
        .post(format!("{}/v1/good", server.base_url()))
        .json(&json!({"model": "ok-model"}))
        .send()
        .await
        .unwrap();
    assert_eq!(good_resp.status(), StatusCode::OK);
    let body: Value = good_resp.json().await.unwrap();
    assert_eq!(body["status"], "ok");
    assert_eq!(body["model"], "ok-model");

    server.shutdown().await.unwrap();
}
