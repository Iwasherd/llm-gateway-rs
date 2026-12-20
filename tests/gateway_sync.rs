//! Sync Run end to end: a bearer-authenticated caller -> gateway -> mock
//! provider -> Postgres (requests, attempts, results, ledger), plus
//! idempotency and the per-RPC caller policy.

mod support;

use llm_gateway::domain::error_class::ErrorClass;
use llm_gateway::infrastructure::providers::Reply;
use llm_gateway::interface::grpc::pb;
use support::{ADMIN_TOKEN, Harness, OTHER_TOKEN, meta, text_input};
use tonic::Code;
use uuid::Uuid;

const OP: &str = "summarize";

#[tokio::test]
async fn a_sync_run_is_answered_on_the_first_route_and_ledgered() {
    let Some(h) = Harness::start().await else {
        return;
    };
    h.route(OP, &["primary", "secondary"]).await;
    let mut client = h.app().await;
    let request = meta(OP, 20_000);
    let id = request.request_id.clone();
    let response = client
        .run_text(request.clone(), "Hello there")
        .await
        .unwrap();
    assert_eq!(response.status, pb::Status::Completed as i32);
    assert!(response.answer_text.starts_with("[demo-large]"));
    assert_eq!(response.route, pb::Route::Primary as i32);
    assert_eq!(response.model, "demo-large");
    assert!(!response.replayed);
    assert_eq!(response.attempts.len(), 1);
    assert!(response.attempts[0].ok);
    assert_eq!(response.attempts[0].fallback_reason, "");
    assert_eq!(h.primary.calls(), 1);
    assert_eq!(h.secondary.calls(), 0);

    let state = h
        .scalar_text(&format!("SELECT state FROM ai.requests WHERE id = '{id}'"))
        .await;
    assert_eq!(state, "completed");
    let outcome = h
        .scalar_text(&format!(
            "SELECT outcome FROM ai.request_attempts WHERE request_id = '{id}' AND attempt = 1"
        ))
        .await;
    assert_eq!(outcome, "ok");

    // One ledger row, billed from usage; its cost is rolled up in the same
    // statement and the reservation is gone.
    let cost = h
        .scalar_i64(&format!(
            "SELECT cost_micro_usd FROM ai.usage_events WHERE request_id = '{id}'"
        ))
        .await;
    assert!(cost > 0);
    assert_eq!(
        h.scalar_text(&format!(
            "SELECT cost_basis FROM ai.usage_events WHERE request_id = '{id}'"
        ))
        .await,
        "billed"
    );
    assert_eq!(
        h.scalar_i64(
            "SELECT spent_micro_usd FROM ai.spend_totals \
             WHERE scope_kind = 'global' AND provider = 'primary'"
        )
        .await,
        cost
    );
    assert_eq!(
        h.scalar_i64("SELECT count(*) FROM ai.spend_reservations")
            .await,
        0
    );

    // Same id, same input: the stored result, no second provider call.
    let replay = client
        .run_text(request.clone(), "Hello there")
        .await
        .unwrap();
    assert!(replay.replayed);
    assert_eq!(replay.answer_text, response.answer_text);
    assert_eq!(h.primary.calls(), 1);

    // Same id, different input: ALREADY_EXISTS.
    let conflict = client
        .run_text(request, "Something else")
        .await
        .unwrap_err();
    assert_eq!(conflict.code(), Code::AlreadyExists);

    // Get by id returns the same result.
    let got = client
        .get(pb::GetRequest {
            request_id: id,
            wait_ms: 0,
        })
        .await
        .unwrap();
    assert_eq!(got.status, pb::Status::Completed as i32);
    assert_eq!(got.result.unwrap().answer_text, response.answer_text);
}

#[tokio::test]
async fn the_hash_ignores_transport_fields_but_not_the_prompt() {
    let Some(h) = Harness::start().await else {
        return;
    };
    h.route(OP, &["primary"]).await;
    let mut client = h.app().await;
    let request = meta(OP, 20_000);
    client
        .run_text(request.clone(), "Same prompt")
        .await
        .unwrap();

    // A different deadline and trace parent are not a different request.
    let mut retried = request.clone();
    retried.deadline_ms = 30_000;
    retried.trace_parent = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01".into();
    let replay = client.run_text(retried, "Same prompt").await.unwrap();
    assert!(replay.replayed);
    assert_eq!(h.primary.calls(), 1);
}

#[tokio::test]
async fn a_failing_primary_falls_back_to_the_secondary() {
    let Some(h) = Harness::start().await else {
        return;
    };
    h.route(OP, &["primary", "secondary"]).await;
    h.primary.push(Reply::Fail {
        class: ErrorClass::Http5xx,
        retry_after_ms: 0,
    });
    h.secondary.push(Reply::Answer("from the secondary".into()));
    let mut client = h.app().await;
    let response = client.run_text(meta(OP, 20_000), "Hello").await.unwrap();
    assert_eq!(
        response.status,
        pb::Status::Completed as i32,
        "{response:?}"
    );
    assert_eq!(response.answer_text, "from the secondary");
    assert_eq!(response.route, pb::Route::Secondary as i32);
    assert_eq!(response.attempts.len(), 2);
    assert_eq!(response.attempts[0].error, pb::ErrorClass::Http5xx as i32);
    assert_eq!(response.attempts[1].fallback_reason, "outage");
    assert_eq!(h.primary.calls(), 1);
    assert_eq!(h.secondary.calls(), 1);
}

#[tokio::test]
async fn a_refusal_ends_the_request_without_a_fallback() {
    let Some(h) = Harness::start().await else {
        return;
    };
    h.route(OP, &["primary", "secondary"]).await;
    h.primary.push(Reply::Fail {
        class: ErrorClass::Refusal,
        retry_after_ms: 0,
    });
    let mut client = h.app().await;
    let response = client.run_text(meta(OP, 20_000), "Hello").await.unwrap();
    assert_eq!(response.status, pb::Status::Refused as i32);
    assert_eq!(response.error, pb::ErrorClass::Refusal as i32);
    assert!(!response.error_message.is_empty());
    assert_eq!(h.secondary.calls(), 0);
}

#[tokio::test]
async fn a_truncated_answer_is_billed_and_falls_back() {
    let Some(h) = Harness::start().await else {
        return;
    };
    h.route(OP, &["primary", "secondary"]).await;
    h.primary.push(Reply::Full {
        text: "cut off".into(),
        usage: llm_gateway::domain::request::Usage {
            reported: true,
            input_tokens: 100,
            output_tokens: 100,
            ..Default::default()
        },
        cost_micro_usd: None,
        stop_reason: Some("max_tokens".into()),
        stop_class: Some(ErrorClass::InvalidOutput),
    });
    let mut client = h.app().await;
    let request = meta(OP, 20_000);
    let id = request.request_id.clone();
    let response = client.run_text(request, "Hello").await.unwrap();
    assert_eq!(
        response.status,
        pb::Status::Completed as i32,
        "{response:?}"
    );
    assert_eq!(response.route, pb::Route::Secondary as i32);
    assert_eq!(response.attempts[1].fallback_reason, "invalid_output");
    // The unusable answer was paid for, so it has its row.
    let rows = h
        .scalar_i64(&format!(
            "SELECT count(*) FROM ai.usage_events WHERE request_id = '{id}' \
             AND route = 'primary' AND outcome = 'error' AND cost_micro_usd > 0"
        ))
        .await;
    assert_eq!(rows, 1);
}

#[tokio::test]
async fn callers_are_checked_per_rpc() {
    let Some(h) = Harness::start().await else {
        return;
    };
    h.route(OP, &["primary"]).await;
    let subject = Uuid::new_v4().to_string();

    let mut stranger = h.client("not-a-known-token-0123456789").await;
    let refused = stranger
        .run_text(meta(OP, 20_000), "Hello")
        .await
        .unwrap_err();
    assert_eq!(refused.code(), Code::Unauthenticated);

    // No token at all.
    let channel = tonic::transport::Endpoint::from_shared(format!("http://{}", h.grpc))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut bare = pb::llm_gateway_client::LlmGatewayClient::new(channel);
    let refused = bare
        .get(pb::GetRequest {
            request_id: Uuid::new_v4().to_string(),
            wait_ms: 0,
        })
        .await
        .unwrap_err();
    assert_eq!(refused.code(), Code::Unauthenticated);

    // An ordinary caller may not cancel by subject; an admin may.
    let mut app = h.app().await;
    let refused = app
        .cancel_subject(pb::CancelSubjectRequest {
            subject_id: subject.clone(),
            reason: "erasure".into(),
        })
        .await
        .unwrap_err();
    assert_eq!(refused.code(), Code::PermissionDenied);
    let mut ops = h.client(ADMIN_TOKEN).await;
    let done = ops
        .cancel_subject(pb::CancelSubjectRequest {
            subject_id: subject,
            reason: "erasure".into(),
        })
        .await
        .unwrap();
    assert_eq!(done.cancelled, 0);
    assert_eq!(h.primary.calls(), 0);
}

#[tokio::test]
async fn admission_errors_map_to_status_codes() {
    let Some(h) = Harness::start().await else {
        return;
    };
    h.route(OP, &["primary"]).await;
    let mut client = h.app().await;

    let error = client
        .run_text(meta("no_such_operation", 20_000), "Hello")
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::FailedPrecondition, "{error:?}");

    let mut bad = meta(OP, 20_000);
    bad.request_id = "not-a-uuid".into();
    let error = client.run_text(bad, "Hello").await.unwrap_err();
    assert_eq!(error.code(), Code::InvalidArgument);

    let error = client
        .get(pb::GetRequest {
            request_id: Uuid::new_v4().to_string(),
            wait_ms: 0,
        })
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::NotFound);

    let error = client
        .run(pb::RunRequest {
            meta: Some(meta(OP, 20_000)),
            input: Some(pb::AiInput {
                response_schema_json: "{not json".into(),
                ..text_input("Hello")
            }),
        })
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::InvalidArgument, "{error:?}");
}

/// FAILED_PRECONDITION means nothing was inserted and nothing ran.
#[tokio::test]
async fn failed_precondition_leaves_no_request_row() {
    let Some(h) = Harness::start().await else {
        return;
    };
    // No route of the operation is enabled.
    h.route(OP, &[]).await;
    let mut client = h.app().await;
    let request = meta(OP, 20_000);
    let id = request.request_id.clone();
    let error = client.run_text(request.clone(), "Hello").await.unwrap_err();
    assert_eq!(error.code(), Code::FailedPrecondition);
    let mut async_meta = request.clone();
    async_meta.request_id = Uuid::new_v4().to_string();
    let error = client
        .submit(pb::SubmitRequest {
            meta: Some(async_meta.clone()),
            input: Some(text_input("Hello")),
        })
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::FailedPrecondition);
    for request_id in [&id, &async_meta.request_id] {
        let rows = h
            .scalar_i64(&format!(
                "SELECT count(*) FROM ai.requests WHERE id = '{request_id}'"
            ))
            .await;
        assert_eq!(rows, 0);
    }
    assert_eq!(h.scalar_i64("SELECT count(*) FROM ai.jobs").await, 0);

    // Once accepted, a retry is never FAILED_PRECONDITION, even after the
    // route was switched off: it replays the stored result.
    h.route(OP, &["primary"]).await;
    client.run_text(request.clone(), "Hello").await.unwrap();
    h.route(OP, &[]).await;
    let replay = client.run_text(request, "Hello").await.unwrap();
    assert!(replay.replayed);
    assert_eq!(h.primary.calls(), 1);
}

#[tokio::test]
async fn another_caller_cannot_read_or_cancel_a_request() {
    let Some(h) = Harness::start().await else {
        return;
    };
    h.route(OP, &["primary"]).await;
    let mut app = h.app().await;
    let request = meta(OP, 20_000);
    let id = request.request_id.clone();
    app.run_text(request, "Hello").await.unwrap();

    // The request is invisible to a different caller: NOT_FOUND, not
    // PERMISSION_DENIED (its existence is not disclosed).
    let mut other = h.client(OTHER_TOKEN).await;
    let error = other
        .get(pb::GetRequest {
            request_id: id.clone(),
            wait_ms: 0,
        })
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::NotFound);
    let error = other
        .cancel(pb::CancelRequest {
            request_id: id.clone(),
            reason: "x".into(),
        })
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::NotFound);

    // An admin caller sees every request.
    let mut ops = h.client(ADMIN_TOKEN).await;
    let got = ops
        .get(pb::GetRequest {
            request_id: id,
            wait_ms: 0,
        })
        .await
        .unwrap();
    assert_eq!(got.status, pb::Status::Completed as i32);
}
