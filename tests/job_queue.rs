//! The Postgres job queue on its own: lanes, visibility, delivery counting,
//! expiry and concurrent claims.

mod support;

use std::collections::HashSet;
use std::time::Duration;

use llm_gateway::application::ports::JobQueue;
use llm_gateway::domain::rules::Priority;
use llm_gateway::interface::grpc::pb;
use support::{Harness, meta, text_input};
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
