//! A provider adapter for HTTP APIs with API-key auth, in the two common
//! wire styles: a "messages" API and an OpenAI-compatible "chat completions"
//! API. Nothing vendor specific beyond the request shape lives here; the
//! classification of failures and stop reasons is `domain::error_class`.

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
const MAX_BODY_BYTES: usize = 4 * 1024 * 1024;

#[derive(Clone)]
pub struct HttpProviderConfig {
    /// Scheme and host, no trailing path: `https://api.example.com`.
    pub base_url: String,
    pub style: ApiStyle,
    pub api_key: String,
}

impl fmt::Debug for HttpProviderConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HttpProviderConfig")
            .field("base_url", &self.base_url)
            .field("style", &self.style)
            .field("api_key", &"<redacted>")
            .finish()
    }
}

pub struct HttpProvider {
    client: reqwest::Client,
    config: HttpProviderConfig,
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
        Ok(HttpProvider { client, config })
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
                .header("anthropic-version", "2023-06-01"),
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
        let bytes = response.bytes().await.map_err(|e| transport_failure(&e))?;
        if bytes.len() > MAX_BODY_BYTES {
            return Err(ProviderFailure::answered(ErrorClass::InvalidOutput, 0));
        }
        let body: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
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
mod tests {
    use std::sync::Arc;

    use uuid::Uuid;

    use super::*;
    use crate::domain::request::{AiInput, Mode, PromptPart, RequestMeta};
    use crate::domain::rules::tests::step;

    fn call(schema: &str) -> AttemptCall {
        AttemptCall {
            request_id: Uuid::nil(),
            attempt: 1,
            operation: "summarize".into(),
            channel: "default".into(),
            step: step(1, crate::domain::route::Route::Primary, true),
            max_tokens: 100,
            timeout_ms: 1000,
            fallback_reason: None,
            queue_ms: 0,
            meta: Arc::new(RequestMeta {
                request_id: Uuid::nil(),
                operation: "summarize".into(),
                mode: Mode::Sync,
                priority_hint: None,
                channel_hint: String::new(),
                tenant_id: None,
                actor_id: None,
                subject_ids: Vec::new(),
                plan_code: String::new(),
                daily_subject_limit_override: None,
                deadline_ms: 0,
                sticky_key: None,
                trace_parent: String::new(),
                prompt_version: String::new(),
                caller_ref: String::new(),
            }),
            input: Arc::new(AiInput {
                system: "Be brief.".into(),
                parts: vec![
                    PromptPart {
                        text: "stable prefix".into(),
                        cacheable: true,
                    },
                    PromptPart {
                        text: "question".into(),
                        cacheable: false,
                    },
                ],
                response_schema_json: schema.into(),
                ..AiInput::default()
            }),
        }
    }

    #[test]
    fn the_messages_body_marks_cacheable_parts() {
        let body = request_body(ApiStyle::Messages, &call(""));
        let content = &body["messages"][0]["content"];
        assert_eq!(content[0]["cache_control"]["type"], "ephemeral");
        assert!(content[1].get("cache_control").is_none());
        assert_eq!(body["system"], "Be brief.");
    }

    #[test]
    fn a_schema_becomes_a_system_instruction_or_a_response_format() {
        let schema = r#"{"type":"object"}"#;
        let messages = request_body(ApiStyle::Messages, &call(schema));
        assert!(messages["system"].as_str().unwrap().contains("JSON schema"));
        let chat = request_body(ApiStyle::ChatCompletions, &call(schema));
        assert_eq!(chat["response_format"]["type"], "json_schema");
    }

    #[test]
    fn messages_usage_and_stop_reason_are_read() {
        let body = json!({
            "model": "m-served",
            "content": [{"type": "text", "text": "hi"}, {"type": "text", "text": " there"}],
            "stop_reason": "end_turn",
            "usage": {"input_tokens": 10, "output_tokens": 3, "cache_read_input_tokens": 7,
                      "cache_creation_input_tokens": 2},
        });
        let ok = parse_success(ApiStyle::Messages, &body, "m").unwrap();
        assert_eq!(ok.answer_text, "hi there");
        assert_eq!(ok.served_model, "m-served");
        assert_eq!(ok.usage.cache_read_tokens, 7);
        assert_eq!(ok.usage.cache_write_tokens, 2);
        assert_eq!(ok.stop_class, None);
    }

    #[test]
    fn chat_cached_tokens_are_split_out_of_the_prompt_tokens() {
        let body = json!({
            "choices": [{"message": {"content": "ok"}, "finish_reason": "length"}],
            "usage": {"prompt_tokens": 100, "completion_tokens": 5,
                      "prompt_tokens_details": {"cached_tokens": 60}},
        });
        let ok = parse_success(ApiStyle::ChatCompletions, &body, "m").unwrap();
        assert_eq!(ok.usage.input_tokens, 40);
        assert_eq!(ok.usage.cache_read_tokens, 60);
        // A truncated answer is paid for but not usable.
        assert_eq!(ok.stop_class, Some(ErrorClass::InvalidOutput));
    }

    #[test]
    fn an_answer_without_text_is_an_empty_reply() {
        let body = json!({"content": [], "stop_reason": "end_turn"});
        assert_eq!(
            parse_success(ApiStyle::Messages, &body, "m").unwrap_err(),
            ErrorClass::EmptyReply
        );
    }

    #[test]
    fn the_debug_output_hides_the_key() {
        let config = HttpProviderConfig {
            base_url: "http://x".into(),
            style: ApiStyle::Messages,
            api_key: "secret-key".into(),
        };
        assert!(!format!("{config:?}").contains("secret-key"));
    }
}
