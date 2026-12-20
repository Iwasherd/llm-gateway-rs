//! A paid answer survives failing bookkeeping writes, leases are stamped by
//! the database clock and lost-marking is fenced as a whole.

mod support;

use std::time::Duration;

use chrono::Utc;
use llm_gateway::application::ports::{CounterStore, Fence, RequestStore};
use llm_gateway::interface::grpc::pb;
use support::faults::{bookkeeping_failures, clear_failures, fail_writes, matched};
use support::{Harness, meta, subject_meta};
use uuid::Uuid;

const OP: &str = "summarize";

async fn run(h: &Harness, request: pb::RunRequest) -> Result<pb::RunResponse, tonic::Status> {
    h.app().await.run(request).await
}

fn request(meta: pb::RequestMeta) -> pb::RunRequest {
    pb::RunRequest {
        meta: Some(meta),
        input: Some(support::text_input("Hello")),
    }
}

async fn start() -> Option<Harness> {
    let h = Harness::start().await?;
    clear_failures(&h).await;
    Some(h)
}

async fn attempt_outcome(h: &Harness, id: &str) -> String {
    h.scalar_text(&format!(
        "SELECT outcome FROM ai.request_attempts WHERE request_id = '{id}' AND attempt = 1"
    ))
    .await
}

#[tokio::test]
async fn a_paid_answer_survives_failing_counter_sticky_and_reservation_writes() {
    let Some(h) = start().await else {
        return;
    };
    h.route("chat_reply", &["primary"]).await;
    fail_writes(
        &h,
        "counter",
        ("ai.daily_counter_claims", "UPDATE"),
        "NEW.state = 'used'",
        None,
        None,
    )
    .await;
    fail_writes(
        &h,
        "sticky",
        ("ai.sticky_routes", "INSERT OR UPDATE"),
        "true",
        None,
        None,
    )
    .await;
    fail_writes(
        &h,
        "release",
        ("ai.spend_reservations", "DELETE"),
        "true",
        None,
        None,
    )
    .await;
    let mut meta = subject_meta("chat_reply", Uuid::new_v4(), 20_000);
    meta.sticky = Some(pb::Stickiness {
        sticky_key: "turn-1".into(),
    });
    let id = meta.request_id.clone();
    let response = run(&h, request(meta)).await;
    clear_failures(&h).await;
    let response = response.unwrap();
    assert_eq!(
        response.status,
        pb::Status::Completed as i32,
        "{response:?}"
    );
    assert_eq!(h.primary.calls(), 1);
    assert_eq!(attempt_outcome(&h, &id).await, "ok");
    for write in ["counter", "sticky", "reservation"] {
        assert_eq!(bookkeeping_failures(&h, write), 1, "{write}");
    }
    // The missed release leaves the reservation, which is also counted in
    // the ledger: the budget reads the attempt once, and the sweep drops it.
    assert_eq!(
        h.scalar_i64("SELECT count(*) FROM ai.spend_reservations")
            .await,
        1
    );
    let report = h.gateway.sweep_once(Utc::now()).await.unwrap();
    assert_eq!(report.reservations_dropped, 1);
}

#[tokio::test]
async fn transient_failures_of_the_ok_mark_and_the_result_are_retried() {
    let Some(h) = start().await else {
        return;
    };
    h.route(OP, &["primary", "secondary"]).await;
    fail_writes(
        &h,
        "okmark",
        ("ai.request_attempts", "UPDATE"),
        "NEW.outcome = 'ok'",
        None,
        Some(2),
    )
    .await;
    fail_writes(
        &h,
        "result",
        ("ai.request_results", "INSERT"),
        "true",
        None,
        Some(2),
    )
    .await;
    let meta = meta(OP, 20_000);
    let id = meta.request_id.clone();
    let response = run(&h, request(meta.clone())).await;
    // Two failures and the success of each write.
    assert_eq!(
        (matched(&h, "okmark").await, matched(&h, "result").await),
        (3, 3)
    );
    clear_failures(&h).await;
    let response = response.unwrap();
    assert_eq!(
        response.status,
        pb::Status::Completed as i32,
        "{response:?}"
    );
    assert_eq!(attempt_outcome(&h, &id).await, "ok");
    assert_eq!(bookkeeping_failures(&h, "finish_attempt"), 0);
    assert_eq!(bookkeeping_failures(&h, "finish"), 0);
    let replay = run(&h, request(meta)).await.unwrap();
    assert_eq!(replay.status, pb::Status::Completed as i32);
    assert_eq!(replay.answer_text, response.answer_text);
    assert_eq!(h.primary.calls(), 1);
    assert_eq!(h.secondary.calls(), 0);
}

#[tokio::test]
async fn an_ok_mark_that_keeps_failing_is_closed_by_the_result_write() {
    let Some(h) = start().await else {
        return;
    };
    h.route(OP, &["primary", "secondary"]).await;
    // Only `finish_attempt`'s statement fails; the result transaction's own
    // close of the attempt goes through.
    let only = Some("%error_class = $4%");
    fail_writes(
        &h,
        "okmark",
        ("ai.request_attempts", "UPDATE"),
        "NEW.outcome = 'ok'",
        only,
        None,
    )
    .await;
    // The result write itself lands only on its third try.
    fail_writes(
        &h,
        "result",
        ("ai.request_results", "INSERT"),
        "true",
        None,
        Some(2),
    )
    .await;
    let meta = meta(OP, 20_000);
    let id = meta.request_id.clone();
    let response = run(&h, request(meta.clone())).await;
    clear_failures(&h).await;
    let response = response.unwrap();
    assert_eq!(
        response.status,
        pb::Status::Completed as i32,
        "{response:?}"
    );
    assert_eq!(bookkeeping_failures(&h, "finish_attempt"), 1);
    assert_eq!(attempt_outcome(&h, &id).await, "ok");
    // Closed at the provider call's latency, not at the late result write.
    let latency_ms = h
        .scalar_i64(&format!(
            "SELECT (EXTRACT(EPOCH FROM finished_at - started_at) * 1000)::bigint \
             FROM ai.request_attempts WHERE request_id = '{id}' AND attempt = 1"
        ))
        .await;
    assert!(latency_ms < 300, "{latency_ms} ms");
    let replay = run(&h, request(meta)).await.unwrap();
    assert_eq!(replay.status, pb::Status::Completed as i32);
    assert_eq!(h.primary.calls(), 1, "no second paid call");
}

#[tokio::test]
async fn a_held_answer_keeps_its_lease_until_the_result_can_be_stored() {
    let Some(h) = start().await else {
        return;
    };
    h.route(OP, &["primary", "secondary"]).await;
    fail_writes(
        &h,
        "result",
        ("ai.request_results", "INSERT"),
        "true",
        None,
        None,
    )
    .await;
    let meta = meta(OP, 20_000);
    let id = meta.request_id.clone();
    let first = {
        let mut client = h.app().await;
        let body = request(meta.clone());
        tokio::spawn(async move { client.run(body).await })
    };
    // Past the quick retries and past the 3 s lease TTL: the holder keeps
    // renewing, so a duplicate Run cannot take the request over and pay the
    // next route.
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert_eq!(bookkeeping_failures(&h, "finish"), 1);
    let live = h
        .scalar_i64(&format!(
            "SELECT count(*) FROM ai.requests WHERE id = '{id}' AND state = 'running' \
             AND lease_until > now()"
        ))
        .await;
    assert_eq!(live, 1, "the holder still holds a live lease");
    assert!(
        h.store
            .take_lease(id.parse().unwrap(), "intruder", Duration::from_secs(3))
            .await
            .unwrap()
            .is_none()
    );
    // The database accepts the result again: the held answer is stored.
    clear_failures(&h).await;
    let response = first.await.unwrap().unwrap();
    assert_eq!(
        response.status,
        pb::Status::Completed as i32,
        "{response:?}"
    );
    let replay = run(&h, request(meta)).await.unwrap();
    assert_eq!(replay.status, pb::Status::Completed as i32);
    assert_eq!(h.primary.calls(), 1);
    assert_eq!(h.secondary.calls(), 0);
}

#[tokio::test]
async fn leases_are_stamped_by_the_database_clock() {
    let Some(h) = start().await else {
        return;
    };
    h.route(OP, &["primary"]).await;
    let meta = meta(OP, 20_000);
    let id: Uuid = meta.request_id.parse().unwrap();
    run(&h, request(meta)).await.unwrap();
    h.sql(&format!(
        "UPDATE ai.requests SET state = 'running', lease_owner = NULL, lease_until = NULL \
         WHERE id = '{id}'"
    ))
    .await;
    let left_sql = format!(
        "SELECT (EXTRACT(EPOCH FROM lease_until - now()) * 1000)::bigint \
         FROM ai.requests WHERE id = '{id}'"
    );
    let left = || h.scalar_i64(&left_sql);
    let ttl = Duration::from_secs(40);
    assert!(
        h.store
            .take_lease(id, "holder", ttl)
            .await
            .unwrap()
            .is_some()
    );
    let ms = left().await;
    assert!((39_000..=40_000).contains(&ms), "{ms}");
    let renewal = h
        .store
        .renew_lease(id, "holder", Duration::from_secs(90))
        .await
        .unwrap();
    assert!(renewal.held);
    let ms = left().await;
    assert!((89_000..=90_000).contains(&ms), "{ms}");
    // Another owner cannot take a live lease.
    assert!(
        h.store
            .take_lease(id, "other", ttl)
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn lost_marking_without_the_lease_leaves_a_live_holder_alone() {
    let Some(h) = start().await else {
        return;
    };
    h.route(OP, &["primary"]).await;
    let meta = meta(OP, 20_000);
    let id: Uuid = meta.request_id.parse().unwrap();
    run(&h, request(meta)).await.unwrap();
    let lease = |offset: &str| {
        format!(
            "UPDATE ai.requests SET state = 'running', lease_owner = 'holder', \
             lease_until = now() + interval '{offset}' WHERE id = '{id}'"
        )
    };
    h.sql(&lease("1 minute")).await;
    let today = Utc::now().date_naive();
    assert!(
        h.store
            .claim(id, "test_counter", Uuid::new_v4(), today, 5)
            .await
            .unwrap()
    );
    let claim_sql = format!(
        "SELECT count(*) FROM ai.daily_counter_claims \
         WHERE request_id = '{id}' AND state = 'held'"
    );
    let claim = || h.scalar_i64(&claim_sql);
    let lost = h.store.mark_unfinished_lost(id, Fence::Free).await.unwrap();
    assert!(lost.is_empty());
    assert_eq!(claim().await, 1, "the live holder keeps its claim");
    h.sql(&lease("-1 second")).await;
    h.store.mark_unfinished_lost(id, Fence::Free).await.unwrap();
    assert_eq!(claim().await, 0, "released once the lease ran out");
}
