//! A provider adapter for HTTP APIs with API-key auth, in the two common
//! wire styles: a "messages" API and an OpenAI-compatible "chat completions"
//! API. The only vendor-flavoured detail is the version header of the
//! `messages` style (name fixed, value configurable); the classification of
//! failures and stop reasons is `domain::error_class`.

use std::fmt;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use serde_json::{Value, json};

use crate::application::ports::{
    AttemptCall, Provider, ProviderFailure, ProviderResult, ProviderSuccess,
};
use crate::domain::error_class::{
    ApiStyle, ErrorClass, HttpFailure, classify_http, classify_stop_reason,
};
use crate::domain::request::Usage;

/// Largest response body read; a bigger one is a misbehaving server.
pub const MAX_BODY_BYTES: usize = 4 * 1024 * 1024;

/// Default value of the `messages` style version header.
pub const DEFAULT_MESSAGES_VERSION: &str = "2023-06-01";

/// The header that carries the API version in the `messages` style. It is a
/// detail of that wire style (the style is modelled on one vendor's public
/// API); the `chat` style sends no version header.
const MESSAGES_VERSION_HEADER: &str = "anthropic-version";

#[derive(Clone)]
pub struct HttpProviderConfig {
    /// Scheme and host, no trailing path: `https://api.example.com`.
    pub base_url: String,
    pub style: ApiStyle,
    pub api_key: String,
    /// Value of the version header of the `messages` style (ignored by the
    /// `chat` style). Empty means [`DEFAULT_MESSAGES_VERSION`].
    pub api_version: String,
}

impl fmt::Debug for HttpProviderConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HttpProviderConfig")
            .field("base_url", &self.base_url)
            .field("style", &self.style)
            .field("api_key", &"<redacted>")
            .field("api_version", &self.api_version)
            .finish()
    }
}

pub struct HttpProvider {
    client: reqwest::Client,
    config: HttpProviderConfig,
    max_body_bytes: usize,
}

impl HttpProvider {
    pub fn new(config: HttpProviderConfig) -> Result<HttpProvider, String> {
        if config.api_key.trim().is_empty() {
            return Err("the provider API key is empty".into());
        }
        let client = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(5))
            .build()
            .map_err(|e| e.to_string())?;
        Ok(HttpProvider {
            client,
            config,
            max_body_bytes: MAX_BODY_BYTES,
        })
    }

    /// Lowers the response body cap (the default is [`MAX_BODY_BYTES`]).
    #[must_use]
    pub fn with_max_body_bytes(mut self, max: usize) -> HttpProvider {
        self.max_body_bytes = max;
        self
    }

    fn version(&self) -> &str {
        match self.config.api_version.trim() {
            "" => DEFAULT_MESSAGES_VERSION,
            version => version,
        }
    }

    fn url(&self) -> String {
        let base = self.config.base_url.trim_end_matches('/');
        match self.config.style {
            ApiStyle::Messages => format!("{base}/v1/messages"),
            ApiStyle::ChatCompletions => format!("{base}/v1/chat/completions"),
        }
    }
}

/// The JSON body of one attempt.
pub fn request_body(style: ApiStyle, call: &AttemptCall) -> Value {
    match style {
        ApiStyle::Messages => messages_body(call),
        ApiStyle::ChatCompletions => chat_body(call),
    }
}

fn schema_instruction(call: &AttemptCall) -> Option<String> {
    call.input.has_schema().then(|| {
        format!(
            "Reply with a single JSON document and nothing else. It must validate against \
             this JSON schema: {}",
            call.input.response_schema_json
        )
    })
}

fn messages_body(call: &AttemptCall) -> Value {
    let cache = if call.step.cache_ttl == "1h" {
        json!({"type": "ephemeral", "ttl": "1h"})
    } else {
        json!({"type": "ephemeral"})
    };
    let mut content: Vec<Value> = call
        .input
        .images
        .iter()
        .map(|image| json!({"type": "image", "source": {"type": "url", "url": image.url}}))
        .collect();
    for part in &call.input.parts {
        let mut block = json!({"type": "text", "text": part.text});
        if part.cacheable {
            block["cache_control"] = cache.clone();
        }
        content.push(block);
    }
    let mut system = call.input.system.clone();
    if let Some(instruction) = schema_instruction(call) {
        system = format!("{system}\n\n{instruction}");
    }
    let mut body = json!({
        "model": call.step.model,
        "max_tokens": call.max_tokens,
        "messages": [{"role": "user", "content": content}],
    });
    if !system.trim().is_empty() {
        body["system"] = json!(system);
    }
    body
}

fn chat_body(call: &AttemptCall) -> Value {
    let mut messages = Vec::new();
    if !call.input.system.trim().is_empty() {
        messages.push(json!({"role": "system", "content": call.input.system}));
    }
    let mut content: Vec<Value> = call
        .input
        .parts
        .iter()
        .map(|part| json!({"type": "text", "text": part.text}))
        .collect();
    for image in &call.input.images {
        content.push(json!({"type": "image_url", "image_url": {"url": image.url}}));
    }
    messages.push(json!({"role": "user", "content": content}));
    let mut body = json!({
        "model": call.step.model,
        "max_tokens": call.max_tokens,
        "messages": messages,
    });
    if call.input.has_schema()
        && let Ok(schema) = serde_json::from_str::<Value>(&call.input.response_schema_json)
    {
        body["response_format"] = json!({
            "type": "json_schema",
            "json_schema": {"name": "answer", "schema": schema},
        });
    }
    body
}

fn count(value: &Value, path: &[&str]) -> u64 {
    path.iter()
        .try_fold(value, |v, key| v.get(key))
        .and_then(Value::as_u64)
        .unwrap_or(0)
}

/// Parses a 2xx body. `Err` is an answer without text.
pub fn parse_success(
    style: ApiStyle,
    body: &Value,
    fallback_model: &str,
) -> Result<ProviderSuccess, ErrorClass> {
    let (text, stop_reason, usage) = match style {
        ApiStyle::Messages => {
            let text: String = body["content"]
                .as_array()
                .map(|blocks| {
                    blocks
                        .iter()
                        .filter(|b| b["type"] == "text")
                        .filter_map(|b| b["text"].as_str())
                        .collect::<Vec<_>>()
                        .join("")
                })
                .unwrap_or_default();
            let usage = Usage {
                reported: body.get("usage").is_some(),
                input_tokens: count(body, &["usage", "input_tokens"]),
                cache_read_tokens: count(body, &["usage", "cache_read_input_tokens"]),
                cache_write_tokens: count(body, &["usage", "cache_creation_input_tokens"]),
                output_tokens: count(body, &["usage", "output_tokens"]),
                reasoning_tokens: 0,
            };
            (text, body["stop_reason"].as_str().map(str::to_owned), usage)
        }
        ApiStyle::ChatCompletions => {
            let choice = &body["choices"][0];
            let text = choice["message"]["content"]
                .as_str()
                .unwrap_or_default()
                .to_owned();
            let cached = count(body, &["usage", "prompt_tokens_details", "cached_tokens"]);
            let usage = Usage {
                reported: body.get("usage").is_some(),
                // The API counts cached tokens inside the prompt tokens.
                input_tokens: count(body, &["usage", "prompt_tokens"]).saturating_sub(cached),
                cache_read_tokens: cached,
                cache_write_tokens: 0,
                output_tokens: count(body, &["usage", "completion_tokens"]),
                reasoning_tokens: count(
                    body,
                    &["usage", "completion_tokens_details", "reasoning_tokens"],
                ),
            };
            (
                text,
                choice["finish_reason"].as_str().map(str::to_owned),
                usage,
            )
        }
    };
    if text.trim().is_empty() {
        return Err(ErrorClass::EmptyReply);
    }
    let stop_class = stop_reason
        .as_deref()
        .and_then(|reason| classify_stop_reason(style, reason));
    Ok(ProviderSuccess {
        answer_text: text,
        usage,
        served_model: body["model"].as_str().unwrap_or(fallback_model).to_owned(),
        latency_ms: 0,
        cost_micro_usd: None,
        stop_reason,
        stop_class,
    })
}

fn error_type(body: &Value) -> Option<String> {
    let error = &body["error"];
    error["type"]
        .as_str()
        .or_else(|| error["code"].as_str())
        .map(str::to_owned)
}

fn transport_failure(error: &reqwest::Error) -> ProviderFailure {
    if error.is_timeout() {
        ProviderFailure::lost(ErrorClass::Timeout)
    } else if error.is_connect() {
        // Nothing was sent: no cost, no ledger row.
        ProviderFailure::not_called(ErrorClass::Network)
    } else {
        ProviderFailure::lost(ErrorClass::Network)
    }
}

/// Reads the body, giving up as soon as it is known to exceed `cap`: at once
/// when `Content-Length` says so, otherwise when the running total passes
/// it. `Ok(None)` means too large; the rest of the body is never read.
async fn read_capped(
    mut response: reqwest::Response,
    cap: usize,
) -> Result<Option<Vec<u8>>, reqwest::Error> {
    if response
        .content_length()
        .is_some_and(|len| len > cap as u64)
    {
        return Ok(None);
    }
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await? {
        if body.len() + chunk.len() > cap {
            return Ok(None);
        }
        body.extend_from_slice(&chunk);
    }
    Ok(Some(body))
}

#[async_trait]
impl Provider for HttpProvider {
    async fn complete(&self, call: &AttemptCall) -> ProviderResult {
        let style = self.config.style;
        let mut request = self
            .client
            .post(self.url())
            .timeout(Duration::from_millis(call.timeout_ms.max(1)))
            .json(&request_body(style, call));
        request = match style {
            ApiStyle::Messages => request
                .header("x-api-key", &self.config.api_key)
                .header(MESSAGES_VERSION_HEADER, self.version()),
            ApiStyle::ChatCompletions => request.bearer_auth(&self.config.api_key),
        };
        let started = Instant::now();
        let response = request.send().await.map_err(|e| transport_failure(&e))?;
        let status = response.status();
        let retry_after = response.headers().contains_key("retry-after");
        let retry_after_ms = response
            .headers()
            .get("retry-after")
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.parse::<u64>().ok())
            .map_or(0, |secs| secs.saturating_mul(1000));
        let bytes = read_capped(response, self.max_body_bytes)
            .await
            .map_err(|e| transport_failure(&e))?;
        let body: Value = match &bytes {
            Some(bytes) => serde_json::from_slice(bytes).unwrap_or(Value::Null),
            // An oversize error body is still classified by its status.
            None if !status.is_success() => Value::Null,
            None => return Err(ProviderFailure::answered(ErrorClass::InvalidOutput, 0)),
        };
        if !status.is_success() {
            let class = classify_http(HttpFailure {
                style,
                status: status.as_u16(),
                error_type: error_type(&body).as_deref(),
                retry_after,
            });
            return Err(ProviderFailure::answered(class, retry_after_ms));
        }
        let mut success = parse_success(style, &body, &call.step.model)
            .map_err(|class| ProviderFailure::answered(class, 0))?;
        success.latency_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
        Ok(success)
    }
}

#[cfg(test)]
#[path = "http_tests.rs"]
mod tests;
