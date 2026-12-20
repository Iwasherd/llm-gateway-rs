//! The Postgres job queue on its own: lanes, visibility, delivery counting,
//! expiry and concurrent claims.

mod support;

use std::collections::HashSet;
use std::time::Duration;

use llm_gateway::application::ports::JobQueue;
use llm_gateway::domain::rules::Priority;
use llm_gateway::infrastructure::postgres::queue::WorkerLimits;
use llm_gateway::interface::grpc::pb;
use support::{Harness, eventually, fast_workers, meta, text_input};
use uuid::Uuid;

async fn submit(h: &Harness, operation: &str, deadline_ms: u32) -> Uuid {
    let request = meta(operation, deadline_ms);
    let id = request.request_id.parse().unwrap();
    h.app()
        .await
        .submit(pb::SubmitRequest {
            meta: Some(request),
            input: Some(text_input("Hello")),
        })
        .await
        .unwrap();
    id
}

#[tokio::test]
async fn a_claimed_job_is_invisible_until_released_or_its_visibility_ends() {
    let Some(h) = Harness::start().await else {
        return;
    };
    h.route("summarize", &["primary"]).await;
    let id = submit(&h, "summarize", 60_000).await;

    let job = h
        .store
        .claim(Priority::Standard, Duration::from_secs(30))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(job.request_id, id);
    assert_eq!(job.deliveries, 1);
    let body = job.body.unwrap();
    assert_eq!(body.priority, Priority::Standard);
    assert_eq!(body.meta.operation, "summarize");
    assert!(
        h.store
            .claim(Priority::Standard, Duration::from_secs(30))
            .await
            .unwrap()
            .is_none()
    );

    // A release without counting takes the delivery back.
    h.store.release(id, Duration::ZERO, false).await.unwrap();
    let again = h
        .store
        .claim(Priority::Standard, Duration::from_millis(200))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(again.deliveries, 1);

    // A crashed worker never releases: the visibility timeout does.
    tokio::time::sleep(Duration::from_millis(400)).await;
    let third = h
        .store
        .claim(Priority::Standard, Duration::from_secs(30))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(third.deliveries, 2);

    // A counted release keeps the count and delays the next claim.
    h.store
        .release(id, Duration::from_secs(60), true)
        .await
        .unwrap();
    assert!(
        h.store
            .claim(Priority::Standard, Duration::from_secs(30))
            .await
            .unwrap()
            .is_none()
    );
    h.store.ack(id).await.unwrap();
    assert_eq!(h.scalar_i64("SELECT count(*) FROM ai.jobs").await, 0);
}

#[tokio::test]
async fn lanes_are_separate_and_depth_is_reported_per_lane() {
    let Some(h) = Harness::start().await else {
        return;
    };
    h.route("summarize", &["primary"]).await;
    h.route("chat_reply", &["primary"]).await;
    let standard = submit(&h, "summarize", 60_000).await;
    let interactive = submit(&h, "chat_reply", 60_000).await;

    let depth = h.store.depth().await.unwrap();
    assert!(depth.contains(&(Priority::Interactive, 1)));
    assert!(depth.contains(&(Priority::Standard, 1)));
    assert!(depth.contains(&(Priority::Background, 0)));

    let job = h
        .store
        .claim(Priority::Interactive, Duration::from_secs(30))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(job.request_id, interactive);
    assert!(
        h.store
            .claim(Priority::Interactive, Duration::from_secs(30))
            .await
            .unwrap()
            .is_none()
    );
    let job = h
        .store
        .claim(Priority::Standard, Duration::from_secs(30))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(job.request_id, standard);
}

#[tokio::test]
async fn concurrent_claims_never_take_the_same_job() {
    let Some(h) = Harness::start().await else {
        return;
    };
    h.route("summarize", &["primary"]).await;
    let mut expected = HashSet::new();
    for _ in 0..8 {
        expected.insert(submit(&h, "summarize", 60_000).await);
    }
    let mut claims = Vec::new();
    for _ in 0..16 {
        let store = h.store.clone();
        claims.push(tokio::spawn(async move {
            store
                .claim(Priority::Standard, Duration::from_secs(30))
                .await
                .unwrap()
        }));
    }
    let mut taken = Vec::new();
    for claim in claims {
        if let Some(job) = claim.await.unwrap() {
            taken.push(job.request_id);
        }
    }
    assert_eq!(taken.len(), 8);
    assert_eq!(taken.iter().copied().collect::<HashSet<_>>(), expected);
}

#[tokio::test]
async fn expired_jobs_are_not_claimed_but_taken_for_failing() {
    let Some(h) = Harness::start().await else {
        return;
    };
    h.route("summarize", &["primary"]).await;
    let id = submit(&h, "summarize", 1_000).await;
    tokio::time::sleep(Duration::from_millis(1_300)).await;
    assert!(
        h.store
            .claim(Priority::Standard, Duration::from_secs(30))
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(h.store.take_expired(10).await.unwrap(), vec![id]);
    assert!(h.store.take_expired(10).await.unwrap().is_empty());
}

/// Workers with a short visibility timeout, to exercise the heartbeat.
fn heartbeat_workers(visibility: Duration) -> WorkerLimits {
    WorkerLimits {
        visibility,
        ..fast_workers()
    }
}

#[tokio::test]
async fn shutdown_waits_for_a_job_that_is_still_running() {
    let Some(h) = Harness::start().await else {
        return;
    };
    h.route("summarize", &["primary"]).await;
    h.primary.set_delay(Duration::from_millis(1_200));
    let id = submit(&h, "summarize", 60_000).await;
    let (stop, workers) = h.start_workers(h.gateway.clone(), fast_workers());
    assert!(
        eventually(Duration::from_secs(10), || async { h.primary.calls() == 1 }).await,
        "a worker started the call"
    );

    // SIGTERM while the provider call is in flight.
    stop.send_replace(true);
    tokio::time::timeout(Duration::from_secs(20), workers)
        .await
        .expect("the workers stop within the drain budget")
        .unwrap();

    // The drain returned only after the job was finished and acked.
    let stored = h
        .scalar_i64(&format!(
            "SELECT count(*) FROM ai.request_results WHERE request_id = '{id}'"
        ))
        .await;
    assert_eq!(stored, 1, "the answer was stored before shutdown completed");
    assert_eq!(h.scalar_i64("SELECT count(*) FROM ai.jobs").await, 0);
    assert_eq!(h.primary.calls(), 1, "nothing was called twice");
}

#[tokio::test]
async fn a_full_lane_does_not_claim_after_shutdown() {
    let Some(h) = Harness::start().await else {
        return;
    };
    h.route("summarize", &["primary"]).await;
    h.primary.set_delay(Duration::from_millis(800));
    let mut limits = fast_workers();
    limits.prefetch.insert(Priority::Standard, 1);
    submit(&h, "summarize", 60_000).await;
    let second = submit(&h, "summarize", 60_000).await;
    let (stop, workers) = h.start_workers(h.gateway.clone(), limits);
    assert!(eventually(Duration::from_secs(10), || async { h.primary.calls() == 1 }).await);
    stop.send_replace(true);
    tokio::time::timeout(Duration::from_secs(20), workers)
        .await
        .unwrap()
        .unwrap();
    // The one slot was busy at shutdown: the second job stays queued.
    assert_eq!(h.primary.calls(), 1);
    let queued = h
        .scalar_i64(&format!(
            "SELECT count(*) FROM ai.jobs WHERE request_id = '{second}'"
        ))
        .await;
    assert_eq!(queued, 1);
}

#[tokio::test]
async fn a_job_that_outlives_its_visibility_timeout_is_not_delivered_again() {
    let Some(h) = Harness::start().await else {
        return;
    };
    h.route("summarize", &["primary"]).await;
    h.primary.set_delay(Duration::from_millis(3_000));
    let id = submit(&h, "summarize", 60_000).await;
    let (stop, workers) =
        h.start_workers(h.gateway.clone(), heartbeat_workers(Duration::from_secs(1)));
    assert!(eventually(Duration::from_secs(10), || async { h.primary.calls() == 1 }).await);

    // Three visibility timeouts later the job is still running and still
    // hidden: the heartbeat extended it.
    tokio::time::sleep(Duration::from_millis(2_500)).await;
    assert!(
        h.store
            .claim(Priority::Standard, Duration::from_secs(30))
            .await
            .unwrap()
            .is_none(),
        "a running job stays invisible"
    );
    let deliveries = h
        .scalar_i64(&format!(
            "SELECT deliveries::bigint FROM ai.jobs WHERE request_id = '{id}'"
        ))
        .await;
    assert_eq!(deliveries, 1);

    stop.send_replace(true);
    tokio::time::timeout(Duration::from_secs(20), workers)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(h.primary.calls(), 1);
    assert_eq!(h.scalar_i64("SELECT count(*) FROM ai.jobs").await, 0);
}

#[tokio::test]
async fn a_late_extend_never_hides_a_job_that_is_visible_again() {
    let Some(h) = Harness::start().await else {
        return;
    };
    h.route("summarize", &["primary"]).await;
    let id = submit(&h, "summarize", 60_000).await;
    h.store
        .claim(Priority::Standard, Duration::from_secs(30))
        .await
        .unwrap()
        .unwrap();
    // Released: visible at once. A heartbeat that arrives afterwards must not
    // push it away again.
    h.store.release(id, Duration::ZERO, false).await.unwrap();
    h.store.extend(id, Duration::from_secs(60)).await.unwrap();
    assert!(
        h.store
            .claim(Priority::Standard, Duration::from_secs(30))
            .await
            .unwrap()
            .is_some()
    );
    // A claimed job is extended.
    h.store.extend(id, Duration::from_secs(60)).await.unwrap();
    let hidden_for: f64 = sqlx::query_scalar(
        "SELECT extract(epoch FROM visible_at - now())::float8 FROM ai.jobs WHERE request_id = $1",
    )
    .bind(id)
    .fetch_one(&h.admin)
    .await
    .unwrap();
    assert!(
        hidden_for > 50.0,
        "extended to about a minute: {hidden_for}"
    );
}
