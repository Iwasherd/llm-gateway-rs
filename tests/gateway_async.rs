//! Async Submit end to end: gateway -> `ai.jobs` -> worker -> mock provider
//! -> stored result; expiry of a job nobody reached; redelivery after a
//! worker crash; the poison cap.

mod support;

use std::time::Duration;

use chrono::Utc;
use llm_gateway::application::ports::JobQueue;
use llm_gateway::domain::rules::Priority;
use llm_gateway::infrastructure::postgres::queue::WorkerLimits;
use llm_gateway::infrastructure::providers::Reply;
use llm_gateway::interface::grpc::pb;
use support::{Harness, eventually, fast_workers, meta, settings, text_input};
use uuid::Uuid;

const OP: &str = "summarize";

async fn submit(h: &Harness, meta: &pb::RequestMeta, text: &str) -> pb::SubmitResponse {
    h.app()
        .await
        .submit(pb::SubmitRequest {
            meta: Some(meta.clone()),
            input: Some(text_input(text)),
        })
        .await
        .unwrap()
}

async fn status_of(h: &Harness, id: &str) -> i32 {
    h.app()
        .await
        .get(pb::GetRequest {
            request_id: id.to_owned(),
            wait_ms: 0,
        })
        .await
        .unwrap()
        .status
}

#[tokio::test]
async fn a_submitted_job_is_executed_by_a_worker_and_its_result_is_stored() {
    let Some(h) = Harness::start().await else {
        return;
    };
    h.route(OP, &["primary"]).await;
    let (stop, workers) = h.start_workers(h.gateway.clone(), fast_workers());

    let request = meta(OP, 30_000);
    let id = request.request_id.clone();
    let accepted = submit(&h, &request, "Hello").await;
    assert_eq!(accepted.status, pb::Status::Queued as i32);
    assert!(!accepted.replayed);

    // Get long-polls until the result is committed.
    let got = h
        .app()
        .await
        .get(pb::GetRequest {
            request_id: id.clone(),
            wait_ms: 10_000,
        })
        .await
        .unwrap();
    assert_eq!(got.status, pb::Status::Completed as i32);
    let stored = got.result.unwrap();
    assert!(stored.answer_text.starts_with("[demo-large]"));
    assert_eq!(stored.route, pb::Route::Primary as i32);
    assert_eq!(h.scalar_i64("SELECT count(*) FROM ai.jobs").await, 0);

    // A retried Submit with the same id and input is a replay; a different
    // input under the same id is refused.
    let again = submit(&h, &request, "Hello").await;
    assert!(again.replayed);
    assert_eq!(again.status, pb::Status::Completed as i32);
    let conflict = h
        .app()
        .await
        .submit(pb::SubmitRequest {
            meta: Some(request),
            input: Some(text_input("Hola")),
        })
        .await
        .unwrap_err();
    assert_eq!(conflict.code(), tonic::Code::AlreadyExists);
    assert_eq!(h.primary.calls(), 1);

    stop.send_replace(true);
    workers.await.unwrap();
}

#[tokio::test]
async fn the_request_row_and_its_job_are_stored_together() {
    let Some(h) = Harness::start().await else {
        return;
    };
    h.route(OP, &["primary"]).await;
    // No workers: the job stays queued.
    let request = meta(OP, 30_000);
    let id = request.request_id.clone();
    submit(&h, &request, "Hello").await;
    assert_eq!(
        h.scalar_i64(&format!(
            "SELECT count(*) FROM ai.jobs WHERE request_id = '{id}' AND priority = 'standard'"
        ))
        .await,
        1
    );
    assert_eq!(
        status_of(&h, &id).await,
        pb::Status::Queued as i32,
        "queued, not running"
    );
    let depth = h.store.depth().await.unwrap();
    assert!(depth.contains(&(Priority::Standard, 1)));

    // Deleting the request takes its job with it.
    h.sql(&format!("DELETE FROM ai.requests WHERE id = '{id}'"))
        .await;
    assert_eq!(h.scalar_i64("SELECT count(*) FROM ai.jobs").await, 0);
}

#[tokio::test]
async fn a_job_that_expired_in_the_queue_fails_as_a_timeout() {
    let Some(h) = Harness::start().await else {
        return;
    };
    h.route(OP, &["primary"]).await;
    // No workers yet: the job waits past its deadline.
    let request = meta(OP, 1_000);
    let id = request.request_id.clone();
    submit(&h, &request, "Hello").await;
    tokio::time::sleep(Duration::from_millis(1_500)).await;

    let (stop, workers) = h.start_workers(h.gateway.clone(), fast_workers());
    let got = h
        .app()
        .await
        .get(pb::GetRequest {
            request_id: id,
            wait_ms: 10_000,
        })
        .await
        .unwrap();
    assert_eq!(got.status, pb::Status::Failed as i32);
    assert_eq!(got.result.unwrap().error, pb::ErrorClass::Timeout as i32);
    assert_eq!(h.primary.calls(), 0);
    assert_eq!(h.scalar_i64("SELECT count(*) FROM ai.jobs").await, 0);
    stop.send_replace(true);
    workers.await.unwrap();
}

#[tokio::test]
async fn a_job_is_redelivered_after_a_worker_crash_and_the_lost_attempt_is_ledgered() {
    let Some(h) = Harness::start_with(settings(Duration::from_secs(2))).await else {
        return;
    };
    // The chain continues on the next route after a lost attempt: the
    // gateway never calls the same paid route twice for one request.
    h.route(OP, &["primary", "secondary"]).await;
    h.primary.push(Reply::Hang);
    h.secondary.push(Reply::Answer("second try".into()));

    let request = meta(OP, 30_000);
    let id: Uuid = request.request_id.parse().unwrap();
    submit(&h, &request, "Hello").await;

    // "Worker 1" claims the job and dies mid-attempt without acking.
    let job = h
        .store
        .claim(Priority::Standard, Duration::from_secs(3))
        .await
        .unwrap()
        .expect("the job is queued");
    assert_eq!(job.deliveries, 1);
    let message = job.body.unwrap();
    let hash = llm_gateway::proto::canonical::domain_input_hash(&message.meta, &message.input);
    let crashed = {
        let gateway = h.gateway.clone();
        tokio::spawn(async move {
            gateway
                .handle_job(message.meta, message.input, hash, false)
                .await
        })
    };
    assert!(
        eventually(Duration::from_secs(5), || async { h.primary.calls() == 1 }).await,
        "worker 1 started the attempt"
    );
    crashed.abort();

    // Worker 2 gets the job once its visibility timeout passed, waits out
    // the lease and continues on the next route.
    let (stop, workers) = h.start_workers(h.gateway.clone(), fast_workers());
    let got = h
        .app()
        .await
        .get(pb::GetRequest {
            request_id: id.to_string(),
            wait_ms: 25_000,
        })
        .await
        .unwrap();
    assert_eq!(got.status, pb::Status::Completed as i32);
    assert_eq!(got.result.unwrap().answer_text, "second try");
    assert_eq!(h.primary.calls(), 1);
    assert_eq!(h.secondary.calls(), 1);
    let outcomes: Vec<(i16, String)> = sqlx::query_as(
        "SELECT attempt, outcome FROM ai.request_attempts WHERE request_id = $1 ORDER BY attempt",
    )
    .bind(id)
    .fetch_all(&h.admin)
    .await
    .unwrap();
    assert_eq!(outcomes, vec![(1, "lost".to_owned()), (2, "ok".to_owned())]);

    // The lost attempt may have been billed: until the reconciler writes its
    // estimated row, its reservation keeps counting. After the deadline it
    // writes that row once, and the reservation is settled.
    assert_eq!(
        h.scalar_i64("SELECT count(*) FROM ai.spend_reservations")
            .await,
        1
    );
    for _ in 0..2 {
        h.gateway
            .reconcile(Utc::now() + chrono::Duration::minutes(10))
            .await
            .unwrap();
    }
    let rows: Vec<(i16, String, String, String)> = sqlx::query_as(
        "SELECT attempt, outcome, cost_basis, route FROM ai.usage_events \
         WHERE request_id = $1 ORDER BY attempt",
    )
    .bind(id)
    .fetch_all(&h.admin)
    .await
    .unwrap();
    assert_eq!(rows.len(), 2, "{rows:?}");
    assert_eq!(
        rows[0],
        (1, "lost".into(), "estimated".into(), "primary".into())
    );
    assert_eq!(
        (rows[1].0, rows[1].1.as_str(), rows[1].2.as_str()),
        (2, "ok", "billed")
    );
    assert_eq!(
        h.scalar_i64("SELECT count(*) FROM ai.spend_reservations")
            .await,
        0,
        "the held reservation is settled"
    );
    stop.send_replace(true);
    workers.await.unwrap();
}

#[tokio::test]
async fn a_job_that_fails_on_every_delivery_is_dropped_at_the_cap() {
    let Some(h) = Harness::start().await else {
        return;
    };
    h.route(OP, &["primary"]).await;
    let request = meta(OP, 60_000);
    let id = request.request_id.clone();
    submit(&h, &request, "Hello").await;
    // Every lease write fails: processing the job errors out each time.
    support::faults::fail_writes(&h, "poison", ("ai.requests", "UPDATE"), "true", None, None).await;
    let limits = WorkerLimits {
        max_deliveries: 2,
        retry_backoff: Duration::from_millis(50),
        ..fast_workers()
    };
    let (stop, workers) = h.start_workers(h.gateway.clone(), limits);
    assert!(
        eventually(Duration::from_secs(15), || async {
            h.scalar_i64("SELECT count(*) FROM ai.jobs").await == 0
        })
        .await,
        "the job was dropped"
    );
    assert_eq!(h.primary.calls(), 0);
    support::faults::clear_failures(&h).await;
    // The request stays open; the recovery sweep expires it after its deadline.
    assert_eq!(status_of(&h, &id).await, pb::Status::Queued as i32);
    let report = h
        .gateway
        .sweep_once(Utc::now() + chrono::Duration::minutes(5))
        .await
        .unwrap();
    assert_eq!(report.expired, 1);
    assert_eq!(status_of(&h, &id).await, pb::Status::Failed as i32);
    stop.send_replace(true);
    workers.await.unwrap();
}
