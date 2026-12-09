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
 * VidaiMock: High-performance LLM API Mock Server.
 */

use chrono::{SecondsFormat, Utc};
use serde_json::Value;
use std::collections::HashMap;
use tera::Context;
use uuid::Uuid;

pub struct Replacer;

impl Replacer {
    /// Builds a Tera Context from the request data
    pub fn build_context(
        request_json: Option<&Value>,
        headers: &HashMap<String, String>,
        query_params: &HashMap<String, String>,
        path_segments: &[String],
        model: &str,
    ) -> Context {
        let mut context = Context::new();

        // 1. Standard Variables
        context.insert("timestamp", &Utc::now().timestamp());
        context.insert(
            "iso_timestamp",
            &Utc::now().to_rfc3339_opts(SecondsFormat::Secs, true),
        );
        context.insert("uuid", &Uuid::new_v4().to_string());
        context.insert(
            "request_id",
            &format!("req_{}", &Uuid::new_v4().to_string()[..8]),
        );
        context.insert("model", model);

        // 2. Request Data
        if let Some(json) = request_json {
            context.insert("json", json);
            if let Some(input) = json.get("input") {
                if let Some(last) = extract_last_user_text(input) {
                    context.insert("last_user_text", &last);
                }
            }
        }
        context.insert("headers", headers);
        context.insert("query", query_params);
        let mut usage = usage_override(headers);
        if let Some(n) = requested_output_tokens(headers, request_json) {
            // Scaled output: N words of filler text, and N reported output tokens.
            context.insert("generated_text", &filler_text(n));
            context.insert("output_tokens", &n);
            usage.entry("output".to_string()).or_insert(Value::from(n));
        }
        context.insert("usage_override", &usage);
        context.insert("path_segments", path_segments);

        // 3. Helper Functions (via register_function if we had mutable access to terra,
        // but for Context we just add data. Complex logic should be in filters/functions registered on Tera instance)

        context
    }
}

/// Parse `X-Vidai-Usage: input=120,output=30,cached=100,reasoning=12,cache_write=0`
/// (or the same as a JSON object, `{"input":120,"output":30}`) into an object
/// templates read as `usage_override`. No header gives an empty object.
/// Unknown keys and values that are not whole numbers are skipped with a
/// warning, so a typo does not pass silently for the default usage.
pub fn usage_override(headers: &HashMap<String, String>) -> serde_json::Map<String, Value> {
    const KEYS: &[&str] = &["input", "output", "cached", "cache_write", "reasoning"];
    let mut out = serde_json::Map::new();
    let Some(raw) = headers.get("x-vidai-usage") else {
        return out;
    };
    let pairs: Vec<(String, Option<u64>)> = if raw.trim_start().starts_with('{') {
        match serde_json::from_str::<serde_json::Map<String, Value>>(raw) {
            Ok(obj) => obj
                .into_iter()
                .map(|(k, v)| {
                    let n = v
                        .as_u64()
                        .or_else(|| v.as_str().and_then(|s| s.trim().parse().ok()));
                    (k, n)
                })
                .collect(),
            Err(e) => {
                tracing::warn!("Ignoring X-Vidai-Usage {:?}: not a JSON object: {}", raw, e);
                return out;
            }
        }
    } else {
        raw.split(',')
            .filter(|p| !p.trim().is_empty())
            .map(|pair| match pair.split_once('=') {
                Some((k, v)) => (k.to_string(), v.trim().parse::<u64>().ok()),
                None => (pair.to_string(), None),
            })
            .collect()
    };
    for (k, n) in pairs {
        let key = k.trim().to_ascii_lowercase();
        match (KEYS.contains(&key.as_str()), n) {
            (true, Some(n)) => {
                out.insert(key, Value::from(n));
            }
            _ => tracing::warn!(
                "Ignoring X-Vidai-Usage entry {:?}: expected one of {} with a whole number",
                k.trim(),
                KEYS.join(", ")
            ),
        }
    }
    out
}

/// Upper bound for `X-Vidai-Output-Tokens`, so one request cannot ask for
/// gigabytes of text.
const MAX_OUTPUT_TOKENS: u64 = 100_000;

/// `X-Vidai-Output-Tokens: N` (or `max`, meaning the request's own limit:
/// max_tokens, max_completion_tokens, max_output_tokens or Gemini's
/// generationConfig.maxOutputTokens). None when the header is absent.
pub fn requested_output_tokens(
    headers: &HashMap<String, String>,
    request_json: Option<&Value>,
) -> Option<u64> {
    let raw = headers
        .get("x-vidai-output-tokens")?
        .trim()
        .to_ascii_lowercase();
    let n = if raw == "max" {
        let j = request_json?;
        ["max_tokens", "max_completion_tokens", "max_output_tokens"]
            .iter()
            .find_map(|k| j.get(*k).and_then(Value::as_u64))
            .or_else(|| {
                j.pointer("/generationConfig/maxOutputTokens")
                    .and_then(Value::as_u64)
            })?
    } else {
        raw.parse::<u64>().ok()?
    };
    Some(n.clamp(1, MAX_OUTPUT_TOKENS))
}

/// `n` words of plain, JSON-safe filler text ending with a full stop.
pub fn filler_text(n: u64) -> String {
    const WORDS: &[&str] = &[
        "the",
        "mock",
        "model",
        "streams",
        "this",
        "text",
        "so",
        "clients",
        "see",
        "a",
        "realistic",
        "number",
        "of",
        "tokens",
        "for",
        "load",
        "and",
        "billing",
        "tests",
        "today",
    ];
    let mut out = String::with_capacity(n as usize * 7);
    for i in 0..n as usize {
        if i > 0 {
            out.push(' ');
        }
        out.push_str(WORDS[i % WORDS.len()]);
    }
    out.push('.');
    out
}

fn extract_item_user_text(item: &Value) -> Option<String> {
    let item_type = item.get("type").and_then(Value::as_str);
    let role = item.get("role").and_then(Value::as_str);
    if role == Some("user") {
        let content = item.get("content")?;
        return match content {
            Value::String(s) if !s.trim().is_empty() => Some(s.clone()),
            Value::Array(parts) => {
                let collected: Vec<&str> = parts
                    .iter()
                    .filter_map(|p| {
                        let pt = p.get("type").and_then(Value::as_str);
                        if matches!(pt, None | Some("input_text") | Some("text")) {
                            p.get("text")
                                .and_then(Value::as_str)
                                .filter(|t| !t.trim().is_empty())
                        } else {
                            None
                        }
                    })
                    .collect();
                if collected.is_empty() {
                    None
                } else {
                    Some(collected.join("\n"))
                }
            }
            _ => None,
        };
    }
    if item_type == Some("input_text") {
        return item
            .get("text")
            .and_then(Value::as_str)
            .filter(|t| !t.trim().is_empty())
            .map(str::to_string);
    }
    None
}

/// Extract the first user-authored text entry across all valid OpenAI Responses `input` shapes
/// without allocating intermediate vectors for remaining turns.
pub(crate) fn extract_first_user_text(input: &Value) -> Option<String> {
    match input {
        Value::String(s) if !s.trim().is_empty() => Some(s.clone()),
        Value::Array(items) => items.iter().find_map(extract_item_user_text),
        _ => None,
    }
}

/// Extract the latest user-authored text entry across all valid OpenAI Responses `input` shapes
/// without allocating intermediate vectors for earlier turns.
pub(crate) fn extract_last_user_text(input: &Value) -> Option<String> {
    match input {
        Value::String(s) if !s.trim().is_empty() => Some(s.clone()),
        Value::Array(items) => items.iter().rev().find_map(extract_item_user_text),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn usage(raw: &str) -> serde_json::Map<String, Value> {
        let headers = HashMap::from([("x-vidai-usage".to_string(), raw.to_string())]);
        usage_override(&headers)
    }

    #[test]
    fn usage_header_key_value_form() {
        let u = usage("input=100, output=20,cached=30,CACHE_WRITE=40,reasoning=5");
        assert_eq!(
            Value::Object(u),
            serde_json::json!({"input": 100, "output": 20, "cached": 30, "cache_write": 40, "reasoning": 5})
        );
    }

    #[test]
    fn usage_header_json_form() {
        let u = usage(r#"{"input":100,"output":20,"cached":30,"cache_write":"40"}"#);
        assert_eq!(
            Value::Object(u),
            serde_json::json!({"input": 100, "output": 20, "cached": 30, "cache_write": 40})
        );
    }

    #[test]
    fn usage_header_skips_bad_entries_and_keeps_good_ones() {
        let u = usage("input=100,output=abc,bogus=3,cached");
        assert_eq!(Value::Object(u), serde_json::json!({"input": 100}));
        let u = usage(r#"{"input":-1,"output":2.5,"cached":7,"x":1}"#);
        assert_eq!(Value::Object(u), serde_json::json!({"cached": 7}));
        assert!(usage("{not json").is_empty());
        assert!(usage("").is_empty());
    }
}
