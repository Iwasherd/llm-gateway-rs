//! Refusals that never reached a provider release their reservation at
//! once, a holder that lost its lease never starts another paid call, and a
//! stored ok attempt is never paid for again.

mod support;

use std::time::Duration;

use chrono::Utc;
use llm_gateway::application::ports::{NewAttempt, RequestStore};
use llm_gateway::domain::error_class::ErrorClass;
use llm_gateway::domain::route::Route;
use llm_gateway::infrastructure::providers::Reply;
use llm_gateway::interface::grpc::pb;
use support::{Harness, fast_workers, meta, settings, text_input};
use uuid::Uuid;

const OP: &str = "summarize";

#[tokio::test]
async fn a_refusal_before_the_provider_call_releases_the_reservation_at_once() {
    let Some(h) = Harness::start().await else {
        return;
    };
    h.route(OP, &["primary"]).await;
    h.primary.push(Reply::Refuse(ErrorClass::InvalidRequest));
    let response = h
        .app()
        .await
        .run_text(meta(OP, 20_000), "Hello")
        .await
        .unwrap();
    assert_eq!(response.status, pb::Status::Failed as i32, "{response:?}");
    // Nothing was spent: no reservation keeps counting, no ledger row is
    // written and the reconciler has nothing to estimate.
    assert_eq!(
        h.scalar_i64("SELECT count(*) FROM ai.spend_reservations")
            .await,
        0
    );
    assert_eq!(
        h.scalar_i64("SELECT count(*) FROM ai.usage_events").await,
        0
    );
    let written = h
        .gateway
        .reconcile(Utc::now() + chrono::Duration::minutes(10))
        .await
        .unwrap();
    assert_eq!(written, 0);
}

#[tokio::test]
async fn start_attempt_needs_the_live_lease_of_its_owner() {
    let Some(h) = Harness::start().await else {
        return;
    };
    h.route(OP, &["primary"]).await;
    let request = meta(OP, 20_000);
    let id: Uuid = request.request_id.parse().unwrap();
    h.app().await.run_text(request, "Hello").await.unwrap();
    let attempt = |n: u32| NewAttempt {
        request_id: id,
        attempt: n,
        route: Route::Secondary,
        model: "demo-medium".into(),
        fallback_reason: None,
    };
    let lease = |owner: &str, offset: &str| {
        format!(
            "UPDATE ai.requests SET state = 'running', lease_owner = '{owner}', \
             lease_until = now() + interval '{offset}' WHERE id = '{id}'"
        )
    };

    h.sql(&lease("holder-a", "1 minute")).await;
    assert!(
        !h.store
            .start_attempt(&attempt(2), "holder-b")
            .await
            .unwrap()
    );
    h.sql(&lease("holder-a", "-1 second")).await;
    assert!(
        !h.store
            .start_attempt(&attempt(2), "holder-a")
            .await
            .unwrap()
    );
    h.sql(&lease("holder-a", "1 minute")).await;
    assert!(
        h.store
            .start_attempt(&attempt(2), "holder-a")
            .await
            .unwrap()
    );
    let attempts = h
        .scalar_i64(&format!(
            "SELECT count(*) FROM ai.request_attempts WHERE request_id = '{id}'"
        ))
        .await;
    assert_eq!(attempts, 2, "only the fenced-in start wrote a row");
}

#[tokio::test]
async fn a_holder_whose_lease_was_taken_never_calls_the_next_route() {
    // A long TTL: the renewer does not notice the takeover before the chain
    // moves on, so only the fenced attempt start stops it.
    let Some(h) = Harness::start_with(settings(Duration::from_secs(30))).await else {
        return;
    };
    h.route(OP, &["primary", "secondary"]).await;
    h.primary.push_after(
        Duration::from_millis(1_500),
        Reply::Fail {
            class: ErrorClass::Http5xx,
            retry_after_ms: 0,
        },
    );
    let request = meta(OP, 20_000);
    let id: Uuid = request.request_id.parse().unwrap();
    let call = {
        let mut client = h.app().await;
        tokio::spawn(async move { client.run_text(request, "Hello").await })
    };
    tokio::time::sleep(Duration::from_millis(500)).await;
    // Another holder takes the request over while the first call is slow.
    h.sql(&format!(
        "UPDATE ai.requests SET lease_owner = 'other-holder', \
         lease_until = now() + interval '1 hour' WHERE id = '{id}'"
    ))
    .await;
    let status = call.await.unwrap().unwrap_err();
    assert_eq!(status.code(), tonic::Code::Unavailable, "{status:?}");
    assert_eq!(h.secondary.calls(), 0, "the next route was never called");
    assert_eq!(
        h.scalar_i64(&format!(
            "SELECT count(*) FROM ai.request_attempts WHERE request_id = '{id}'"
        ))
        .await,
        1
    );
    assert_eq!(
        h.scalar_i64("SELECT count(*) FROM ai.spend_reservations WHERE provider = 'secondary'")
            .await,
        0,
        "the fenced attempt's reservation was given back"
    );
}

#[tokio::test]
async fn a_redelivered_job_with_an_ok_attempt_is_not_paid_again() {
    let Some(h) = Harness::start().await else {
        return;
    };
    h.route(OP, &["primary", "secondary"]).await;
    let request = meta(OP, 30_000);
    let id: Uuid = request.request_id.parse().unwrap();
    h.app()
        .await
        .submit(pb::SubmitRequest {
            meta: Some(request),
            input: Some(text_input("Hello")),
        })
        .await
        .unwrap();
    // An earlier delivery got a paid answer but failed to store the result.
    h.sql(&format!(
        "INSERT INTO ai.request_attempts (request_id, attempt, route, provider, model, \
           finished_at, outcome) VALUES ('{id}', 1, 'primary', 'primary', 'demo-large', \
           now(), 'ok'); \
         UPDATE ai.requests SET attempts = 1 WHERE id = '{id}';"
    ))
    .await;
    let (stop, workers) = h.start_workers(h.gateway.clone(), fast_workers());
    let got = h
        .app()
        .await
        .get(pb::GetRequest {
            request_id: id.to_string(),
            wait_ms: 20_000,
        })
        .await
        .unwrap();
    stop.send_replace(true);
    workers.await.unwrap();
    assert_eq!(got.status, pb::Status::Failed as i32);
    assert_eq!(got.result.unwrap().error, pb::ErrorClass::Internal as i32);
    assert_eq!(
        h.primary.calls() + h.secondary.calls(),
        0,
        "no second paid call"
    );
    assert_eq!(
        h.scalar_i64("SELECT count(*) FROM ai.spend_reservations")
            .await,
        0
    );
}
