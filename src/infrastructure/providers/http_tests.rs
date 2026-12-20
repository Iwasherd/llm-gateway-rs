//! Unit tests of the HTTP adapter and the stub-server tests of its transport
//! behaviour (rate limits, server errors, timeouts, oversize bodies).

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
        api_version: String::new(),
    };
    assert!(!format!("{config:?}").contains("secret-key"));
}

// Stub-server tests: a real TCP listener that speaks just enough HTTP/1.1.

mod stub {
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};

    /// What the stub does with a request.
    #[derive(Clone)]
    pub enum Reply {
        /// Writes these bytes and closes.
        Raw(Vec<u8>),
        /// Reads the request and never answers.
        Silent,
        /// Sends response headers (`head`, ending in a blank line) and then
        /// `chunk` over and over until the client goes away.
        Endless { head: Vec<u8>, chunk: Vec<u8> },
    }

    pub struct Stub {
        pub base_url: String,
        /// The head (request line and headers) of every request, lowercased.
        pub heads: Arc<Mutex<Vec<String>>>,
    }

    pub fn response(status: &str, headers: &[&str], body: &str) -> Vec<u8> {
        let mut out = format!("HTTP/1.1 {status}\r\ncontent-length: {}\r\n", body.len());
        for header in headers {
            out.push_str(header);
            out.push_str("\r\n");
        }
        out.push_str("connection: close\r\n\r\n");
        out.push_str(body);
        out.into_bytes()
    }

    pub async fn start(reply: Reply) -> Stub {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base_url = format!("http://{}", listener.local_addr().unwrap());
        let heads = Arc::new(Mutex::new(Vec::new()));
        let seen = heads.clone();
        tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    return;
                };
                let (reply, seen) = (reply.clone(), seen.clone());
                tokio::spawn(async move { serve(stream, reply, seen).await });
            }
        });
        Stub { base_url, heads }
    }

    async fn read_request(stream: &mut TcpStream) -> Option<String> {
        let mut data = Vec::new();
        let mut buf = [0u8; 4096];
        let end = loop {
            if let Some(at) = data.windows(4).position(|w| w == b"\r\n\r\n") {
                break at + 4;
            }
            let n = stream.read(&mut buf).await.ok()?;
            if n == 0 {
                return None;
            }
            data.extend_from_slice(&buf[..n]);
        };
        let head = String::from_utf8_lossy(&data[..end]).to_ascii_lowercase();
        let length = head
            .lines()
            .find_map(|l| l.strip_prefix("content-length:"))
            .and_then(|v| v.trim().parse::<usize>().ok())
            .unwrap_or(0);
        while data.len() < end + length {
            let n = stream.read(&mut buf).await.ok()?;
            if n == 0 {
                return None;
            }
            data.extend_from_slice(&buf[..n]);
        }
        Some(head)
    }

    async fn serve(mut stream: TcpStream, reply: Reply, seen: Arc<Mutex<Vec<String>>>) {
        let Some(head) = read_request(&mut stream).await else {
            return;
        };
        seen.lock().unwrap().push(head);
        match reply {
            Reply::Raw(bytes) => {
                let _ = stream.write_all(&bytes).await;
                let _ = stream.shutdown().await;
            }
            Reply::Silent => tokio::time::sleep(Duration::from_secs(30)).await,
            Reply::Endless { head, chunk } => {
                if stream.write_all(&head).await.is_err() {
                    return;
                }
                while stream.write_all(&chunk).await.is_ok() {
                    tokio::task::yield_now().await;
                }
            }
        }
    }
}

use stub::{Reply, response};

fn provider(base_url: &str, style: ApiStyle, api_version: &str) -> HttpProvider {
    HttpProvider::new(HttpProviderConfig {
        base_url: base_url.into(),
        style,
        api_key: "test-key".into(),
        api_version: api_version.into(),
    })
    .unwrap()
}

const OK_MESSAGES: &str = r#"{"model":"m","content":[{"type":"text","text":"hello"}],"stop_reason":"end_turn","usage":{"input_tokens":3,"output_tokens":1}}"#;

#[tokio::test]
async fn a_success_is_parsed_and_the_version_header_is_configurable() {
    let stub = stub::start(Reply::Raw(response("200 OK", &[], OK_MESSAGES))).await;
    let ok = provider(&stub.base_url, ApiStyle::Messages, "")
        .complete(&call(""))
        .await
        .unwrap();
    assert_eq!(ok.answer_text, "hello");
    let head = stub.heads.lock().unwrap()[0].clone();
    assert!(head.starts_with("post /v1/messages "));
    assert!(head.contains("x-api-key: test-key"));
    assert!(head.contains("anthropic-version: 2023-06-01"));

    let stub = stub::start(Reply::Raw(response("200 OK", &[], OK_MESSAGES))).await;
    provider(&stub.base_url, ApiStyle::Messages, "2024-01-01")
        .complete(&call(""))
        .await
        .unwrap();
    let head = stub.heads.lock().unwrap()[0].clone();
    assert!(head.contains("anthropic-version: 2024-01-01"));
}

#[tokio::test]
async fn the_chat_style_sends_a_bearer_token_and_no_version_header() {
    let body = r#"{"choices":[{"message":{"content":"hi"},"finish_reason":"stop"}],"usage":{"prompt_tokens":2,"completion_tokens":1}}"#;
    let stub = stub::start(Reply::Raw(response("200 OK", &[], body))).await;
    provider(&stub.base_url, ApiStyle::ChatCompletions, "2024-01-01")
        .complete(&call(""))
        .await
        .unwrap();
    let head = stub.heads.lock().unwrap()[0].clone();
    assert!(head.starts_with("post /v1/chat/completions "));
    assert!(head.contains("authorization: bearer test-key"));
    assert!(!head.contains("anthropic-version"));
}

#[tokio::test]
async fn a_429_is_a_rate_limit_that_carries_the_retry_after() {
    let reply = response(
        "429 Too Many Requests",
        &["retry-after: 7"],
        r#"{"error":{"type":"rate_limit_error"}}"#,
    );
    let stub = stub::start(Reply::Raw(reply)).await;
    let failure = provider(&stub.base_url, ApiStyle::Messages, "")
        .complete(&call(""))
        .await
        .unwrap_err();
    assert_eq!(failure.class, ErrorClass::RateLimited);
    assert_eq!(failure.retry_after_ms, 7000);
    assert!(failure.answered && failure.provider_called);
}

#[tokio::test]
async fn a_5xx_is_a_server_error_and_a_529_is_overload() {
    let stub = stub::start(Reply::Raw(response(
        "500 Internal Server Error",
        &[],
        "oops",
    )))
    .await;
    let failure = provider(&stub.base_url, ApiStyle::ChatCompletions, "")
        .complete(&call(""))
        .await
        .unwrap_err();
    assert_eq!(failure.class, ErrorClass::Http5xx);
    assert!(failure.answered);

    let stub = stub::start(Reply::Raw(response("529 Overloaded", &[], "{}"))).await;
    let failure = provider(&stub.base_url, ApiStyle::Messages, "")
        .complete(&call(""))
        .await
        .unwrap_err();
    assert_eq!(failure.class, ErrorClass::Overloaded);
}

#[tokio::test]
async fn a_silent_server_ends_in_a_timeout_with_an_unknown_outcome() {
    let stub = stub::start(Reply::Silent).await;
    let mut slow = call("");
    slow.timeout_ms = 300;
    let started = Instant::now();
    let failure = provider(&stub.base_url, ApiStyle::Messages, "")
        .complete(&slow)
        .await
        .unwrap_err();
    assert_eq!(failure.class, ErrorClass::Timeout);
    assert!(!failure.answered, "the outcome of a timeout is unknown");
    assert!(failure.provider_called);
    assert!(started.elapsed() < Duration::from_secs(5));
}

#[tokio::test]
async fn a_refused_connection_is_not_a_call() {
    let free = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", free.local_addr().unwrap());
    drop(free);
    let failure = provider(&url, ApiStyle::Messages, "")
        .complete(&call(""))
        .await
        .unwrap_err();
    assert_eq!(failure.class, ErrorClass::Network);
    assert!(!failure.provider_called);
}

#[tokio::test]
async fn a_declared_oversize_body_is_refused_before_it_is_read() {
    // The server promises a huge body and then stalls: only the header can
    // decide, so the call must end long before its timeout.
    let head = b"HTTP/1.1 200 OK\r\ncontent-length: 1000000000\r\n\r\n".to_vec();
    let stub = stub::start(Reply::Endless {
        head,
        chunk: Vec::new(),
    })
    .await;
    let started = Instant::now();
    let failure = provider(&stub.base_url, ApiStyle::Messages, "")
        .complete(&call(""))
        .await
        .unwrap_err();
    assert_eq!(failure.class, ErrorClass::InvalidOutput);
    assert!(started.elapsed() < Duration::from_millis(900));
}

#[tokio::test]
async fn an_undeclared_oversize_body_is_cut_off_while_it_is_read() {
    // A chunked body that never ends, no Content-Length: only a running
    // total can stop it. The 1 s attempt timeout would turn it into a
    // Timeout (and a buffered read would run out of memory first).
    let head = b"HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\n".to_vec();
    let mut chunk = format!("{:x}\r\n", 16 * 1024).into_bytes();
    chunk.extend(std::iter::repeat_n(b'a', 16 * 1024));
    chunk.extend_from_slice(b"\r\n");
    let stub = stub::start(Reply::Endless { head, chunk }).await;
    let started = Instant::now();
    let failure = provider(&stub.base_url, ApiStyle::Messages, "")
        .with_max_body_bytes(64 * 1024)
        .complete(&call(""))
        .await
        .unwrap_err();
    assert_eq!(failure.class, ErrorClass::InvalidOutput);
    assert!(started.elapsed() < Duration::from_millis(900));
}

#[tokio::test]
async fn a_body_at_the_cap_is_accepted_and_an_oversize_error_keeps_its_status() {
    let padded = format!("{OK_MESSAGES}{}", " ".repeat(100));
    let cap = padded.len();
    let stub = stub::start(Reply::Raw(response("200 OK", &[], &padded))).await;
    let ok = provider(&stub.base_url, ApiStyle::Messages, "")
        .with_max_body_bytes(cap)
        .complete(&call(""))
        .await
        .unwrap();
    assert_eq!(ok.answer_text, "hello");
    let too_small = provider(&stub.base_url, ApiStyle::Messages, "").with_max_body_bytes(cap - 1);
    assert_eq!(
        too_small.complete(&call("")).await.unwrap_err().class,
        ErrorClass::InvalidOutput
    );

    // A 503 with a body over the cap is still a 5xx, not "invalid output".
    let big = "x".repeat(cap + 1);
    let stub = stub::start(Reply::Raw(response("503 Service Unavailable", &[], &big))).await;
    let failure = provider(&stub.base_url, ApiStyle::Messages, "")
        .with_max_body_bytes(cap)
        .complete(&call(""))
        .await
        .unwrap_err();
    assert_eq!(failure.class, ErrorClass::Http5xx);
}
