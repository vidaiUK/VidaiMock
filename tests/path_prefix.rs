/*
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
 * `strip_path_prefix`: one mock serves several base URLs (one per gateway
 * deployment), and the recorder shows which one each request used.
 */

use futures::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio_tungstenite::{connect_async, tungstenite::Message};
use vidaimock::MockServer;

const PREFIX: &str = "/d/[^/]+";

async fn server(prefix: Option<&str>) -> MockServer {
    let mut b = MockServer::builder()
        .bind("127.0.0.1:0")
        .record_requests(true);
    if let Some(p) = prefix {
        b = b.strip_path_prefix(p);
    }
    b.start().await.unwrap()
}

async fn post(s: &MockServer, path: &str, body: Value) -> (u16, String) {
    let r = reqwest::Client::new()
        .post(format!("{}{}", s.base_url(), path))
        .json(&body)
        .send()
        .await
        .unwrap();
    (r.status().as_u16(), r.text().await.unwrap())
}

fn anthropic_body() -> Value {
    json!({"model": "claude-sonnet-4-5", "max_tokens": 16, "messages": [{"role": "user", "content": "hi"}]})
}

#[tokio::test]
async fn prefixed_paths_404_by_default() {
    let s = server(None).await;
    let (status, _) = post(&s, "/d/a/v1/messages", anthropic_body()).await;
    assert_eq!(status, 404);
}

#[tokio::test]
async fn prefix_is_stripped_for_routing_and_kept_in_the_record() {
    let s = server(Some(PREFIX)).await;

    let (status, body) = post(&s, "/d/a/v1/messages", anthropic_body()).await;
    assert_eq!(status, 200, "{body}");
    let v: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(v["type"], "message");

    // Path parameters after the prefix still work (Bedrock takes the model from the path).
    let (status, body) = post(
        &s,
        "/d/b/model/anthropic.claude-3-haiku/invoke?x=1",
        json!({"anthropic_version": "bedrock-2023-05-31", "max_tokens": 16, "messages": [{"role": "user", "content": "hi"}]}),
    )
    .await;
    assert_eq!(status, 200, "{body}");

    // Unprefixed paths are unchanged.
    let (status, _) = post(&s, "/v1/messages", anthropic_body()).await;
    assert_eq!(status, 200);

    // A match must end at a segment boundary: `/d` alone is not a prefix.
    let (status, _) = post(&s, "/dx/a/v1/messages", anthropic_body()).await;
    assert_eq!(status, 404);

    let seen: Vec<(String, Option<String>)> = s
        .requests()
        .into_iter()
        .map(|r| (r.path, r.query))
        .collect();
    assert_eq!(
        seen,
        vec![
            ("/d/a/v1/messages".to_string(), None),
            (
                "/d/b/model/anthropic.claude-3-haiku/invoke".to_string(),
                Some("x=1".to_string())
            ),
            ("/v1/messages".to_string(), None),
            ("/dx/a/v1/messages".to_string(), None),
        ]
    );
}

#[tokio::test]
async fn prefixed_streaming_and_websocket() {
    let s = server(Some(PREFIX)).await;

    let mut body = anthropic_body();
    body["stream"] = json!(true);
    let (status, wire) = post(&s, "/d/a/v1/messages", body).await;
    assert_eq!(status, 200);
    assert!(wire.contains("message_stop"), "{wire}");

    let (mut ws, _) = connect_async(format!("ws://{}/d/c/v1/responses", s.addr()))
        .await
        .unwrap();
    ws.send(Message::Text(
        json!({"type": "response.create", "model": "gpt-4o-mini", "input": "hello"})
            .to_string()
            .into(),
    ))
    .await
    .unwrap();
    while let Some(Ok(msg)) = ws.next().await {
        if let Message::Text(t) = msg {
            if t.contains("response.completed") {
                break;
            }
        }
    }
    let paths: Vec<String> = s.requests().into_iter().map(|r| r.path).collect();
    assert_eq!(paths, vec!["/d/a/v1/messages", "/d/c/v1/responses"]);
}

#[tokio::test]
async fn invalid_prefix_fails_start() {
    let Err(err) = MockServer::builder()
        .bind("127.0.0.1:0")
        .strip_path_prefix("/d/(")
        .start()
        .await
    else {
        panic!("invalid regex must fail");
    };
    assert!(err.to_string().contains("strip_path_prefix"), "{err}");
}
