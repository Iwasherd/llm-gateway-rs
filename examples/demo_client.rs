//! A walk through the gateway API against a running demo instance.
//!
//!     GATEWAY_URL=http://127.0.0.1:50051 GATEWAY_TOKEN=<token> \
//!         cargo run --example demo_client
//!
//! It shows a sync run, an idempotent replay, an idempotency conflict, and an
//! async submit that is collected with `Get`.

use llm_gateway::interface::grpc::pb::llm_gateway_client::LlmGatewayClient;
use llm_gateway::interface::grpc::pb::{
    AiInput, GetRequest, Mode, PromptPart, RequestMeta, RunRequest, SubmitRequest,
};
use tonic::metadata::MetadataValue;
use tonic::transport::Channel;
use tonic::{Code, Request};
use uuid::Uuid;

fn input(text: &str) -> AiInput {
    AiInput {
        system: "Answer briefly.".into(),
        parts: vec![PromptPart {
            text: text.into(),
            cacheable: false,
        }],
        ..Default::default()
    }
}

fn meta(operation: &str, request_id: Uuid, mode: Mode) -> RequestMeta {
    RequestMeta {
        request_id: request_id.to_string(),
        operation: operation.into(),
        mode: mode as i32,
        tenant_id: Uuid::nil().to_string(),
        deadline_ms: 20_000,
        ..Default::default()
    }
}

fn authed<T>(message: T, token: &str) -> Request<T> {
    let mut request = Request::new(message);
    let value: MetadataValue<_> = format!("Bearer {token}").parse().expect("ascii token");
    request.metadata_mut().insert("authorization", value);
    request
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let url = std::env::var("GATEWAY_URL").unwrap_or_else(|_| "http://127.0.0.1:50051".into());
    let token = std::env::var("GATEWAY_TOKEN")?;
    let channel = Channel::from_shared(url)?.connect().await?;
    let mut client = LlmGatewayClient::new(channel);

    let id = Uuid::new_v4();
    let first = client
        .run(authed(
            RunRequest {
                meta: Some(meta("summarize", id, Mode::Sync)),
                input: Some(input("Summarize this text.")),
            },
            &token,
        ))
        .await?
        .into_inner();
    println!(
        "run: status={} route={} model={} replayed={} answer={:?}",
        first.status, first.route, first.model, first.replayed, first.answer_text
    );

    let replay = client
        .run(authed(
            RunRequest {
                meta: Some(meta("summarize", id, Mode::Sync)),
                input: Some(input("Summarize this text.")),
            },
            &token,
        ))
        .await?
        .into_inner();
    println!("same request_id again: replayed={}", replay.replayed);

    let conflict = client
        .run(authed(
            RunRequest {
                meta: Some(meta("summarize", id, Mode::Sync)),
                input: Some(input("A different text.")),
            },
            &token,
        ))
        .await
        .expect_err("a different input under the same request_id is refused");
    assert_eq!(conflict.code(), Code::AlreadyExists);
    println!("same request_id, other input: {:?}", conflict.code());

    let queued = Uuid::new_v4();
    let submitted = client
        .submit(authed(
            SubmitRequest {
                meta: Some(meta("classify", queued, Mode::Async)),
                input: Some(input("Label this ticket.")),
            },
            &token,
        ))
        .await?
        .into_inner();
    println!("submit: status={}", submitted.status);
    let done = client
        .get(authed(
            GetRequest {
                request_id: queued.to_string(),
                wait_ms: 10_000,
            },
            &token,
        ))
        .await?
        .into_inner();
    let result = done.result.unwrap_or_default();
    println!(
        "get: status={} route={} answer={:?}",
        done.status, result.route, result.answer_text
    );
    Ok(())
}
