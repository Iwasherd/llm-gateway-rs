//! Lease takeover, caller hang-ups and shutdown: what happens to a run when
//! its holder or its caller goes away.

mod support;

use std::time::Duration;

use llm_gateway::application::Settings;
use llm_gateway::application::ports::RequestStore;
use llm_gateway::infrastructure::providers::Reply;
use llm_gateway::interface::grpc::pb;
use support::faults::{clear_failures, fail_writes, slow_writes};
use support::{Harness, meta, settings};
use uuid::Uuid;

const OP: &str = "summarize";

async fn run(h: &Harness, request: pb::RequestMeta) -> Result<pb::RunResponse, tonic::Status> {
    h.app().await.run_text(request, "Hello").await
}

/// A caller that hangs up after `after` (it drops the call; no grpc-timeout
/// header, so the request keeps its own deadline).
async fn hang_up_after(h: &Harness, request: pb::RequestMeta, after: Duration) {
    let call = run(h, request);
    assert!(
        tokio::time::timeout(after, call).await.is_err(),
        "the call ended before the hang-up"
    );
}

async fn spawn_run(
    h: &Harness,
    request: &pb::RequestMeta,
) -> tokio::task::JoinHandle<Result<pb::RunResponse, tonic::Status>> {
    let mut client = h.app().await;
    let request = request.clone();
    tokio::spawn(async move { client.run_text(request, "Hello").await })
}

async fn start_with(settings: Settings) -> Option<Harness> {
    let h = Harness::start_with(settings).await?;
    clear_failures(&h).await;
    Some(h)
}

#[tokio::test]
async fn a_takeover_waits_while_the_holder_may_still_store_a_paid_answer() {
    let Some(h) = start_with(settings(Duration::from_secs(3))).await else {
        return;
    };
    h.route(OP, &["primary", "secondary"]).await;
    // The holder's ok mark, its result write and its lease renewals fail (a
    // database it cannot reach); a joiner's reads and takes go through.
    fail_writes(
        &h,
        "okmark",
        ("ai.request_attempts", "UPDATE"),
        "NEW.outcome = 'ok'",
        None,
        None,
    )
    .await;
    fail_writes(
        &h,
        "result",
        ("ai.request_results", "INSERT"),
        "true",
        None,
        None,
    )
    .await;
    let renew = Some("%RETURNING cancel_requested%");
    fail_writes(&h, "renew", ("ai.requests", "UPDATE"), "true", renew, None).await;
    let request = meta(OP, 20_000);
    let id = request.request_id.clone();
    let holder = spawn_run(&h, &request).await;

    // Past the 3 s TTL: the lease ran out by the database clock.
    tokio::time::sleep(Duration::from_millis(3_500)).await;
    let expired = h
        .scalar_i64(&format!(
            "SELECT count(*) FROM ai.requests WHERE id = '{id}' AND lease_until < now()"
        ))
        .await;
    assert_eq!(expired, 1, "the lease expired");
    let joiner = spawn_run(&h, &request).await;
    tokio::time::sleep(Duration::from_millis(1_000)).await;
    // The joiner polled for a second but did not take over: the attempt is
    // unfinished, so the takeover waits a TTL past the expiry.
    assert_eq!(h.secondary.calls(), 0, "the next route was not called");
    let open = h
        .scalar_i64(&format!(
            "SELECT count(*) FROM ai.request_attempts WHERE request_id = '{id}' \
             AND finished_at IS NULL"
        ))
        .await;
    assert_eq!(open, 1, "the attempt was not marked lost");

    // The database is back: the holder's next retry stores the answer.
    clear_failures(&h).await;
    let first = holder.await.unwrap().unwrap();
    assert_eq!(first.status, pb::Status::Completed as i32, "{first:?}");
    let second = joiner.await.unwrap().unwrap();
    assert_eq!(second.status, pb::Status::Completed as i32, "{second:?}");
    assert_eq!(second.answer_text, first.answer_text);
    assert_eq!(h.primary.calls(), 1, "the answer was paid for once");
}

#[tokio::test]
async fn take_lease_waits_a_ttl_past_expiry_only_with_an_open_or_ok_attempt() {
    let Some(h) = start_with(settings(Duration::from_secs(3))).await else {
        return;
    };
    h.route(OP, &["primary"]).await;
    let request = meta(OP, 20_000);
    let id: Uuid = request.request_id.parse().unwrap();
    run(&h, request).await.unwrap();
    let ttl = Duration::from_secs(3);
    let expired = |ago: &str| {
        format!(
            "UPDATE ai.requests SET state = 'running', lease_owner = 'holder', \
             lease_until = now() - interval '{ago}' WHERE id = '{id}'"
        )
    };
    // A closed `ok` attempt on an open request is an answer not yet stored:
    // not before a TTL past the expiry either.
    h.sql(&expired("1 second")).await;
    let taken = h.store.take_lease(id, "joiner-a", ttl).await.unwrap();
    assert!(taken.is_none(), "an ok attempt keeps the grace");
    // A closed failed attempt: an expired lease is taken at once.
    h.sql(&format!(
        "UPDATE ai.request_attempts SET outcome = 'error' WHERE request_id = '{id}'"
    ))
    .await;
    let taken = h.store.take_lease(id, "joiner-a", ttl).await.unwrap();
    assert!(taken.is_some());
    // An open attempt: not before a TTL past the expiry.
    h.sql(&format!(
        "UPDATE ai.request_attempts SET finished_at = NULL, outcome = NULL \
         WHERE request_id = '{id}'"
    ))
    .await;
    h.sql(&expired("1 second")).await;
    let taken = h.store.take_lease(id, "joiner-b", ttl).await.unwrap();
    assert!(taken.is_none());
    h.sql(&expired("4 seconds")).await;
    let taken = h.store.take_lease(id, "joiner-b", ttl).await.unwrap();
    assert!(taken.is_some());
}

#[tokio::test]
async fn a_caller_that_hangs_up_before_the_first_call_stops_the_run() {
    let Some(h) = start_with(settings(Duration::from_secs(3))).await else {
        return;
    };
    h.route(OP, &["primary"]).await;
    // The preflight reservation takes 1.5 s; the caller gives up at 0.5 s.
    slow_writes(&h, "reserve", ("ai.spend_reservations", "INSERT"), 1.5).await;
    let request = meta(OP, 20_000);
    let id = request.request_id.clone();
    hang_up_after(&h, request.clone(), Duration::from_millis(500)).await;
    tokio::time::sleep(Duration::from_millis(2_000)).await;
    clear_failures(&h).await;
    assert_eq!(h.primary.calls(), 0, "no provider call");
    let open = h
        .scalar_i64(&format!(
            "SELECT count(*) FROM ai.requests WHERE id = '{id}' AND state = 'running' \
             AND lease_owner IS NULL"
        ))
        .await;
    assert_eq!(open, 1, "open, lease released");
    assert_eq!(
        h.scalar_i64("SELECT count(*) FROM ai.spend_reservations")
            .await,
        0,
        "the reservation was given back"
    );
    // A retry with the same id continues it.
    let retry = run(&h, request).await.unwrap();
    assert_eq!(retry.status, pb::Status::Completed as i32, "{retry:?}");
    assert_eq!(h.primary.calls(), 1);
}

#[tokio::test]
async fn a_full_replica_refuses_sync_runs_without_a_row() {
    let Some(h) = start_with(Settings {
        max_detached_runs: 1,
        ..settings(Duration::from_secs(3))
    })
    .await
    else {
        return;
    };
    h.route(OP, &["primary"]).await;
    h.primary
        .push_after(Duration::from_millis(1_500), Reply::Answer("slow".into()));
    let busy = spawn_run(&h, &meta(OP, 20_000)).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    let request = meta(OP, 20_000);
    let id = request.request_id.clone();
    let refused = run(&h, request.clone()).await.unwrap_err();
    assert_eq!(refused.code(), tonic::Code::Unavailable, "{refused:?}");
    let rows = h
        .scalar_i64(&format!(
            "SELECT count(*) FROM ai.requests WHERE id = '{id}'"
        ))
        .await;
    assert_eq!(rows, 0, "nothing was admitted");
    let done = busy.await.unwrap().unwrap();
    assert_eq!(done.status, pb::Status::Completed as i32);
    let retry = run(&h, request).await.unwrap();
    assert_eq!(retry.status, pb::Status::Completed as i32);
}

#[tokio::test]
async fn shutdown_drains_runs_whose_caller_left_after_the_call_started() {
    let Some(h) = start_with(settings(Duration::from_secs(3))).await else {
        return;
    };
    h.route(OP, &["primary"]).await;
    h.primary
        .push_after(Duration::from_millis(1_500), Reply::Answer("slow".into()));
    let request = meta(OP, 20_000);
    hang_up_after(&h, request.clone(), Duration::from_millis(500)).await;
    // The paid call is in flight: the run goes on without its caller.
    assert!(!h.gateway.drain_detached(Duration::from_millis(100)).await);
    assert!(h.gateway.drain_detached(Duration::from_secs(10)).await);
    let replay = run(&h, request).await.unwrap();
    assert_eq!(replay.status, pb::Status::Completed as i32, "{replay:?}");
    assert!(replay.replayed);
    assert_eq!(h.primary.calls(), 1);
}
