---
title: WebSocket Mode
---

# WebSocket Mode (OpenAI Responses API)

OpenAI's Responses API can run over a WebSocket: the client opens one socket to
`wss://api.openai.com/v1/responses` and sends a `response.create` message per
turn instead of a POST per turn. Codex and Copilot use it, and gateways have to
proxy it. VidaiMock speaks the same protocol on `GET /v1/responses`, so you can
test those clients and gateways without a real provider, including the ways a
socket fails.

Available since **v0.5.0**. Plain HTTP `POST /v1/responses` behaves exactly as
before; nothing on this page changes it.

## Quick start

Connect to `ws://localhost:8100/v1/responses` and send one JSON text frame per
turn:

```bash
printf '%s\n' '{"type":"response.create","model":"gpt-4o","input":"Say hello"}' \
  | websocat ws://localhost:8100/v1/responses
```

Each Responses API event comes back as its own JSON text frame:
`response.created`, `response.in_progress`, `response.output_item.added`, ...,
`response.output_text.delta` (one per chunk), ..., `response.completed` with
`usage`. The socket stays open for the next turn.

From Python with the `websockets` package:

```python
import json
from websockets.sync.client import connect

with connect("ws://localhost:8100/v1/responses") as ws:
    ws.send(json.dumps({"type": "response.create", "model": "gpt-4o", "input": "hi"}))
    while True:
        event = json.loads(ws.recv())
        if event["type"] in ("response.completed", "response.failed", "error"):
            break
    first_id = event["response"]["id"]

    # Continue the conversation on the same socket.
    ws.send(json.dumps({"type": "response.create", "model": "gpt-4o",
                        "input": "and again", "previous_response_id": first_id}))
```

The handshake accepts OpenAI's headers (`Authorization`,
`OpenAI-Beta: responses_websockets=...`) and ignores the key, like every mock
route. `permessage-deflate` is never negotiated, so frames are always
uncompressed, as with OpenAI.

## What a socket supports

| Client sends | VidaiMock does |
|---|---|
| `response.create` | Runs one turn and streams its events. Flat (`{"type": "response.create", "model": ...}`) and nested (`{"type": "response.create", "response": {...}}`) forms both work. |
| `response.create` while a turn is streaming | Queues it (first in, first out; up to 32) and starts it when the current turn ends. |
| `"previous_response_id": "resp_..."` | Chains onto an earlier turn. See [Chaining](#chaining). |
| `"generate": false` | Warm-up: answers with `response.created`, `response.in_progress` and a `response.completed` carrying input tokens and no output, as Codex expects. |
| `response.cancel` | Stops the streaming turn and sends `response.incomplete` with `status: "cancelled"`, `incomplete_details.reason: "client_cancel"` and usage for what was sent. |
| Ping | Answers with a pong straight away, even mid-turn. |
| Close | Echoes the close and ends the socket. |
| Invalid JSON or a binary frame | Sends an `error` event; the socket stays open. |
| Any other `type` | Ignored. |

Errors use OpenAI's event shape and leave the socket open, as OpenAI does:

```json
{"type": "error", "status": 400,
 "error": {"type": "invalid_request_error", "code": "previous_response_not_found",
           "message": "...", "param": "previous_response_id"}}
```

Each socket counts its turns from 1. Templates and scenario definitions see the
count as `ws_turn`, so token counts or model names can differ per turn.

## Chaining

`previous_response_id` follows OpenAI's rules:

- A turn with `store: false` (Codex and Copilot's default) can be chained to
  only on the socket that made it. On another socket the reply is
  `previous_response_not_found`.
- A turn with `store: true` can be chained to from any socket, including after
  the original socket closes. The server keeps the latest 1,024 such ids.
- If a chained turn fails (`response.failed` or an `error` event), its parent
  is evicted from that socket: chaining to it again on that socket returns
  `previous_response_not_found`.
- Each socket remembers its latest 64 turns.
- A chained turn does not inherit the earlier turn's `model`, `instructions`
  or `tools`; send them again, as OpenAI requires.

## Test scenarios

The bundled `openai_responses.yaml` picks a scenario from the turn's `model`.
These names only apply on the socket: a POST with `"model": "fail"` still gets
a normal answer.

| `model` | Behaviour |
|---|---|
| any other name | A normal turn, completed with usage. |
| `fail` | Streams deltas, then ends with `response.failed` (`server_error`) and usage. |
| `error` | Sends only an `error` event (429, `rate_limit_exceeded`). |
| `slow` | Sends `response.created` straight away, then deltas about 500 ms apart. |
| `echo` | Streams the latest user text back in 3-character deltas. |
| `recall` | Streams the first user text this socket received, on any later turn. |
| `hang` | Sends `response.created` and one delta, then nothing; a later `response.create` still starts. |
| `drop` | Sends `response.created` and one delta, then drops the TCP connection with no close frame. |
| `fragmented` | Sends `response.completed` as 3 WebSocket fragments with a ping between them. |
| `split` | Writes every frame one byte at a time. |

To add your own, write definitions under `websocket.scenarios.definitions` in
a provider file in your `--config-dir`:

```yaml
websocket:
  scenarios:
    dir: "openai_responses"
    key: "{{ json.model | default(value='') }}"
    fallback_to_provider: true      # unknown names get a normal turn
    definitions:
      gpt-a:
        response_model: "gpt-a-2026"
        input_tokens: "{{ 10 + ws_turn }}"
        output_tokens: "5"
      tired:
        stop_after_deltas: 2
        turn_action: "drop"         # or "hang"
      greet:
        text_source: "static"       # or "last_user" / "first_user"
        text: "Hello there"
        chunk_chars: 4
        delta_delay_ms: 100
```

Other fields: `outcome: "failed" | "error"` with an `error` block,
`fragment_event` and `fragment_count`, and `split_writes`. A scenario file
with the same name in `scenarios/<dir>/` takes precedence over a definition.

### Replaying recorded turns

A captured stream saved as `scenarios/<dir>/<name>.sse` is replayed event by
event when a turn names it. Each replayed turn gets a fresh `resp_` id, applied
to every event of the turn, and reports the request's own
`previous_response_id`. Recorded turns can be chained to like any other.

Scenario files can also script socket faults between events:

```text
event: response.output_text.delta
data: {"type":"response.output_text.delta","delta":"Hel"}

:vidai-ping

:vidai-delay 200
:vidai-close 4001 too busy
```

| Directive | Effect |
|---|---|
| `:vidai-delay <ms>` | Wait before sending the event. |
| `:vidai-ping` | Send a ping frame. |
| `:vidai-close [code] [reason]` | Send a close frame (default 1000) and end the socket. |
| `:vidai-cut` | Drop the connection with no close frame. |
| `:vidai-hang` | Stop the turn; the socket stays open for the next one. |

See [Scenario playback](streaming.md#scenario-playback) for the file format.

## Handshake and connection failures

**Per request, from the client:** the same overrides as HTTP refuse the upgrade
before `101`, with OpenAI's JSON error body:

```bash
curl -i http://localhost:8100/v1/responses \
  -H "Upgrade: websocket" -H "Connection: Upgrade" \
  -H "Sec-WebSocket-Version: 13" -H "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==" \
  -H "X-Mock-Status: 429"
# HTTP/1.1 429, Retry-After: 2, {"error": {...}}
```

`?chaos_status=503` in the URL does the same. A wrong `Sec-WebSocket-Version`
gets `426` with `Sec-WebSocket-Version: 13`; missing handshake headers get
`400`; a plain `GET` without an upgrade gets `405`.

**Per provider, from config:** a gateway usually doesn't pass its clients'
headers on to the provider, so failure modes can also be set in the provider's
`websocket.connection` block. Give each failure mode its own provider and path,
and point the system under test at that path:

```yaml
# <config-dir>/providers/ws_close_after_two.yaml
name: "ws-close-after-two"
matcher: "^/close/v1/responses"
response_template: "openai/responses.json.j2"
error_template: "openai/error.json.j2"
websocket:
  enabled: true
  matcher: "^/close/v1/responses$"
  protocol: "openai-responses"
  connection:
    close_after_turns: "2"
    close_timing: "after_turn"
    close_code: "4000"
    close_reason: "turn limit"
stream:
  enabled: true
  frame_format: raw
  lifecycle:
    on_start: { template_path: "openai/responses_stream/start.j2" }
    on_chunk: { template_path: "openai/responses_stream/delta.j2" }
    on_stop: { template_path: "openai/responses_stream/stop.j2" }
```

| `connection` field | Effect |
|---|---|
| `refuse_status: "429"` | Refuse the upgrade with this status and the provider's error body. |
| `bad_accept: "true"` | Answer `101` with a wrong `Sec-WebSocket-Accept`; clients must abort the handshake. |
| `close_after_turns: "N"` | Close the socket after N `response.create` turns (warm-ups count). |
| `close_timing` | `after_turn` (default): once turn N finishes. `next_turn`: let turn N+1 start, then close after its first delta. |
| `close_code`, `close_reason` | Close code (default 1000) and reason to send. |

Every value is a template rendered once per socket with the handshake's
`headers`, `path` and `query`, so one provider can vary per socket, e.g.
`close_after_turns: "{{ query.after | default(value='2') }}"`.

## Limits and close codes

- Messages and frames are limited by `--max-body-mb` (default 32 MiB; `0`
  means no limit on the socket). A larger message gets close code **1009**.
- Invalid UTF-8 in a text frame gets close code **1007**; a protocol violation
  gets **1002**.
- On shutdown, open sockets are closed and their tasks stopped within about
  two seconds; `MockServer::active_ws_connections()` reports how many are
  open.

## Seeing what the client sent

Run with `--seen` and every message a client sends is listed at `GET /seen`
(loopback clients only), each tagged with its connection id:

```bash
vidaimock --seen
curl -s 'localhost:8100/seen?kind=websocket'
```

```json
[{"seq": 1, "kind": "websocket", "socket": "8ca7bc4331d6",
  "method": "GET", "path": "/v1/responses", "query": null,
  "headers": {"authorization": "[redacted]", "...": "..."},
  "message": {"type": "response.create", "model": "gpt-4o", "input": "hi"},
  "truncated": false}]
```

`?clear=1` returns the list and empties it, so a test can clear, act, and then
check that a turn the system under test should have blocked never arrived. In
Rust, use `record_requests(true)` and `server.requests()`; see the
[Rust library recipe](recipes/rust-library.md#recording-requests).

## Adding WebSocket support to another provider

Any provider file can accept upgrades with a `websocket:` block. `protocol` is
required; `openai-responses` is the only protocol so far. `matcher` limits
upgrades to particular paths (by default the provider's own `matcher`), and
`warmup_template` and `cancel_template` name the templates for warm-up and
cancelled turns. Normal turns use the provider's `stream.lifecycle` templates,
exactly as streaming over HTTP does.
