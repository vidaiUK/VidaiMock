---
title: OpenAI
---

# OpenAI

VidaiMock implements the OpenAI surface area that real applications actually
exercise — chat completions, the newer Responses API, embeddings, image
generation, and moderations — with wire-shape fidelity validated byte-level
against captured production responses.

## Chat completions — `POST /v1/chat/completions`

The bundled `openai/chat.json.j2` template branches on the request:

- **`tools` present** → `tool_calls` response, `finish_reason: "tool_calls"`,
  echoing the caller's declared tool name with `{}` arguments.
- **`tools` + a prior tool result in history** → plain-text synthesis with
  `finish_reason: "stop"` (see [Agentic testing](../agentic-testing.md)).
- **`response_format` present** → structured JSON-string content.
- **o-series model** (`o1`/`o3`/`o4…`) → `completion_tokens_details.reasoning_tokens`.
- **default** → assistant text.

```bash
curl http://localhost:8100/v1/chat/completions \
  -H "Content-Type: application/json" \
  -d '{"model": "gpt-4", "messages": [{"role": "user", "content": "Hi"}]}'
```

### Streaming

`"stream": true` produces real token-by-token SSE. The terminal sequence
matches real OpenAI exactly: a final empty-delta chunk carrying
`finish_reason: "stop"`, then (when `stream_options.include_usage` is set)
a usage-only chunk, then `data: [DONE]`. Every event is blank-line
terminated per the SSE spec, so strict SDK parsers iterate it cleanly.

```bash
curl -N http://localhost:8100/v1/chat/completions \
  -H "Content-Type: application/json" \
  -d '{"model": "gpt-4o", "stream": true,
       "stream_options": {"include_usage": true},
       "messages": [{"role": "user", "content": "Hi"}]}'
```

See [Streaming](../streaming.md) for the full framing contract.

## Responses API — `POST /v1/responses` & WebSocket `GET /v1/responses`

OpenAI's newer unified surface. Non-streaming returns the typed `output[]`
envelope; streaming emits the typed event lifecycle
(`response.created`, `response.output_text.delta`,
`response.completed`, …) rather than plain `data:` chunks.

```bash
# non-streaming
curl http://localhost:8100/v1/responses -H "Content-Type: application/json" \
  -d '{"model": "gpt-4o-mini", "input": "Say hello", "max_output_tokens": 50}'

# streaming — typed SSE events
curl -N http://localhost:8100/v1/responses -H "Content-Type: application/json" \
  -d '{"model": "gpt-4o-mini", "input": "Say hello", "stream": true}'
```

### WebSocket mode (`ws://.../v1/responses`)

The full guide, with examples, is in [WebSocket Mode](../websocket.md). In short:

`GET /v1/responses` also accepts WebSocket upgrades (including `OpenAI-Beta: responses_websockets=...` headers used by Codex and OpenAI SDKs):

- Send `{"type": "response.create", ...}` text frames and receive each Responses API lifecycle event as an individual JSON text frame.
- **Multi-turn continuation:** pass `previous_response_id` on subsequent frames on the same socket to validate prior response lineage (without inheriting prior `model`, `instructions`, or `tools`) and terminate tool loops when `function_call_output` items arrive.
- **Warmup / prewarm:** send `response.create` with `"generate": false, "input": [], "store": false` to cache a `response_id` and compute prompt tokens without emitting assistant text or tool calls.
- **10 `model`-selected scenarios (`config/providers/openai_responses.yaml`):** `default`, `fail`, `error`, `slow`, `echo`, `recall`, `hang`, `drop`, `fragmented`, and `split`.
- **Error & handshake testing:** invalid JSON, binary frames, or unknown `previous_response_id` values emit structured `{"type": "error", ...}` WebSocket frames (unknown client event types are ignored). Pre-upgrade `X-Mock-Status` / `?chaos_status=` / `X-Vidai-Scenario: error` requests reject before `101` with OpenAI JSON error bodies (and `Retry-After: 2` on `429`/`503`); unsupported `Sec-WebSocket-Version` returns `426` (`Sec-WebSocket-Version: 13`), invalid/missing handshake headers return `400`, and plain `GET /v1/responses` returns `405`.
- **Connection failure modes (`websocket.connection`):** `refuse_status`, `bad_accept`, and `close_after_turns` with `close_timing` (`after_turn` or `next_turn`), `close_code` and `close_reason`. Each is a template rendered once per socket from the handshake's `headers`, `path` and `query`, so a separate provider on its own path can carry each failure mode.
- **Scripted faults in scenario files:** `:vidai-ping`, `:vidai-close [code] [reason]`, `:vidai-cut` and `:vidai-hang`, alongside `:vidai-delay` and `:vidai-split`. See [Scenario playback](../streaming.md#scenario-playback).
- **Recorded playback:** each replayed turn gets a fresh `resp_` id and reports the request's own `previous_response_id`.
- **Seeing what arrived:** with `--seen`, every client message is listed at `GET /seen` with its connection id.

## Embeddings — `POST /v1/embeddings`

```bash
curl http://localhost:8100/v1/embeddings -H "Content-Type: application/json" \
  -d '{"model": "text-embedding-3-small", "input": "Hello"}'
```

Returns the standard `data[].embedding` shape with float vectors.

## Images — `POST /v1/images/generations`, `/edits`, `/variations`

```bash
curl http://localhost:8100/v1/images/generations -H "Content-Type: application/json" \
  -d '{"model": "dall-e-2", "prompt": "a red circle", "n": 1}'
```

Returns `n` images. `gpt-image-*` models get `b64_json` and a token `usage`
block; `dall-e-*` get `url` (or `b64_json` when asked) and no usage. `/edits`
and `/variations` take the usual multipart upload.

## Audio — `POST /v1/audio/speech`, `/transcriptions`, `/translations`

`/speech` returns a short silent clip (`mp3` by default; `wav` and `pcm` are
valid files too) with the matching content type. `/transcriptions` and
`/translations` take a multipart upload and honour `response_format`
(`json`, `text`, `verbose_json`, `srt`, `vtt`). Usage follows the model:
`whisper-1` reports duration, `gpt-4o-*-transcribe` reports tokens.

```bash
curl http://localhost:8100/v1/audio/transcriptions -F model=whisper-1 -F file=@clip.wav
```

## Videos — `/v1/videos`

`POST` creates a `queued` job; `GET /v1/videos/{id}` returns it `completed`;
`GET /v1/videos` lists; `DELETE` deletes; `GET /v1/videos/{id}/content`
returns MP4 bytes.

## Legacy completions — `POST /v1/completions`

`text_completion` responses, streaming and non-streaming (with
`stream_options.include_usage`).

## Stored responses — `GET`/`DELETE /v1/responses/{id}`

Returns the stored response object (the id is taken from the path), the
deletion object, or `GET /v1/responses/{id}/input_items` as a list.

## Moderations — `POST /v1/moderations`

```bash
curl http://localhost:8100/v1/moderations -H "Content-Type: application/json" \
  -d '{"model": "omni-moderation-latest", "input": "Hello"}'
```

## Error envelopes

Any chaos/override that yields a 4xx/5xx renders the OpenAI-shaped
`{"error": {"message", "type", "param", "code"}}` envelope, with `type`
selected per status (`invalid_request_error`, `rate_limit_exceeded`,
`server_error`, …). See [Chaos & error injection](../chaos-and-errors.md).
