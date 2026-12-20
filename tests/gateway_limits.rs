//! Budgets, daily counters and provider circuits against the real schema.

mod support;

use std::sync::Arc;

use chrono::{Duration, Timelike, Utc};
use llm_gateway::application::ports::{BudgetDecision, BudgetStore, CounterStore, Reservation};
use llm_gateway::domain::error_class::ErrorClass;
use llm_gateway::domain::route::BudgetProvider;
use llm_gateway::infrastructure::providers::Reply;
use llm_gateway::interface::grpc::pb;
use support::{Harness, meta, subject_meta};
use uuid::Uuid;

const OP: &str = "summarize";

#[tokio::test]
async fn parallel_reservations_never_pass_the_cap() {
    let Some(h) = Harness::start().await else {
        return;
    };
    let estimate: u64 = 1_000;
    // The channel `pipeline` has no budget row of its own: it falls in the
    // shared remainder scope `other`.
    h.sql(
        "UPDATE ai.budgets SET cap_micro_usd = 10500 \
         WHERE provider = 'primary' AND scope_kind = 'remainder' AND scope_key = 'other'",
    )
    .await;
    let store = Arc::new(h.store.clone());
    let mut tasks = Vec::new();
    for _ in 0..50 {
        let store = store.clone();
        tasks.push(tokio::spawn(async move {
            let reservation = Reservation {
                request_id: Uuid::new_v4(),
                attempt: 1,
                provider: BudgetProvider::Primary,
                operation: "classify".into(),
                channel: "pipeline".into(),
                est_micro_usd: estimate,
                expires_at: Utc::now() + Duration::minutes(5),
            };
            store.reserve(&reservation, Utc::now()).await.unwrap()
        }));
    }
    let mut reserved = 0;
    for task in tasks {
        match task.await.unwrap() {
            BudgetDecision::Reserved => reserved += 1,
            BudgetDecision::Denied { scope_key, .. } => assert_eq!(scope_key, "other"),
        }
    }
    assert_eq!(reserved, 10, "10 estimates fit under a cap of 10.5");
    assert_eq!(
        h.scalar_i64("SELECT COALESCE(sum(est_micro_usd), 0)::bigint FROM ai.spend_reservations")
            .await,
        10_000
    );
}

#[tokio::test]
async fn a_channel_budget_and_the_global_budget_both_apply() {
    let Some(h) = Harness::start().await else {
        return;
    };
    let store = h.store.clone();
    let reserve = |channel: &'static str, micro: u64| {
        let store = store.clone();
        async move {
            store
                .reserve(
                    &Reservation {
                        request_id: Uuid::new_v4(),
                        attempt: 1,
                        provider: BudgetProvider::Primary,
                        operation: "summarize".into(),
                        channel: channel.into(),
                        est_micro_usd: micro,
                        expires_at: Utc::now() + Duration::minutes(5),
                    },
                    Utc::now(),
                )
                .await
                .unwrap()
        }
    };
    // The channel cap (30 USD) is below the global cap (50 USD).
    let denied = reserve("assistant", 30_000_001).await;
    assert!(matches!(
        denied,
        BudgetDecision::Denied { ref scope_kind, ref scope_key }
            if scope_kind == "channel" && scope_key == "assistant"
    ));
    assert!(matches!(
        reserve("assistant", 30_000_000).await,
        BudgetDecision::Reserved
    ));
    // The remainder holds 10 USD, but the global scope has only 20 USD left.
    assert!(matches!(
        reserve("pipeline", 9_000_000).await,
        BudgetDecision::Reserved
    ));
    let denied = reserve("pipeline", 11_000_000).await;
    assert!(matches!(denied, BudgetDecision::Denied { .. }));
    // Nothing is reserved by a denied call.
    assert_eq!(
        h.scalar_i64("SELECT count(*) FROM ai.spend_reservations")
            .await,
        2
    );
}

#[tokio::test]
async fn daily_counter_grants_exactly_the_limit_under_parallel_claims() {
    let Some(h) = Harness::start().await else {
        return;
    };
    let store = Arc::new(h.store.clone());
    let subject = Uuid::new_v4();
    let day = Utc::now().date_naive();
    let key = "chat_reply:primary";
    let ids: Vec<Uuid> = (0..50).map(|_| Uuid::new_v4()).collect();
    let mut tasks = Vec::new();
    for id in ids.clone() {
        let store = store.clone();
        tasks.push(tokio::spawn(async move {
            store.claim(id, key, subject, day, 30).await.unwrap()
        }));
    }
    let mut granted = Vec::new();
    for (task, id) in tasks.into_iter().zip(ids) {
        if task.await.unwrap() {
            granted.push(id);
        }
    }
    assert_eq!(granted.len(), 30);
    // A retry of a request that holds a claim does not count twice.
    assert!(
        store
            .claim(granted[0], key, subject, day, 30)
            .await
            .unwrap()
    );
    let used: i32 = sqlx::query_scalar(
        "SELECT used FROM ai.daily_counters WHERE counter_key = $1 AND subject_id = $2",
    )
    .bind(key)
    .bind(subject)
    .fetch_one(&h.admin)
    .await
    .unwrap();
    assert_eq!(used, 30);

    // A released claim gives its slot back, exactly once.
    store.settle(granted[0], false).await.unwrap();
    store.settle(granted[0], false).await.unwrap();
    let used: i32 = sqlx::query_scalar(
        "SELECT used FROM ai.daily_counters WHERE counter_key = $1 AND subject_id = $2",
    )
    .bind(key)
    .bind(subject)
    .fetch_one(&h.admin)
    .await
    .unwrap();
    assert_eq!(used, 29);
}

#[tokio::test]
async fn the_daily_limit_holds_through_full_runs_and_a_plan_can_override_it() {
    let Some(h) = Harness::start().await else {
        return;
    };
    // chat_reply: 20 answers a day on the primary route. Lower it to 2.
    h.sql("UPDATE ai.operation_rules SET daily_subject_limit = 2 WHERE operation = 'chat_reply'")
        .await;
    h.route("chat_reply", &["primary", "secondary"]).await;
    let subject = Uuid::new_v4();
    let mut client = h.app().await;
    for _ in 0..2 {
        let response = client
            .run_text(subject_meta("chat_reply", subject, 20_000), "Hi")
            .await
            .unwrap();
        assert_eq!(response.route, pb::Route::Primary as i32);
    }
    // The third answer comes from the secondary route, with the reason.
    let third = client
        .run_text(subject_meta("chat_reply", subject, 20_000), "Hi")
        .await
        .unwrap();
    assert_eq!(third.route, pb::Route::Secondary as i32);
    assert_eq!(third.attempts[0].fallback_reason, "daily_limit");
    assert_eq!(
        h.scalar_text("SELECT reason FROM ai.request_skips ORDER BY at DESC LIMIT 1")
            .await,
        "daily_limit"
    );
    // Another subject has its own counter.
    let other = client
        .run_text(subject_meta("chat_reply", Uuid::new_v4(), 20_000), "Hi")
        .await
        .unwrap();
    assert_eq!(other.route, pb::Route::Primary as i32);

    // A plan raises the limit for the same subject.
    let mut plan = subject_meta("chat_reply", subject, 20_000);
    plan.plan = Some(pb::Plan {
        code: "pro".into(),
        limits: Some(pb::QuotaLimits {
            daily_subject_limit: Some(10),
        }),
    });
    let raised = client.run_text(plan, "Hi").await.unwrap();
    assert_eq!(raised.route, pb::Route::Primary as i32);
}

#[tokio::test]
async fn a_failed_attempt_gives_its_daily_slot_back() {
    let Some(h) = Harness::start().await else {
        return;
    };
    h.sql("UPDATE ai.operation_rules SET daily_subject_limit = 1 WHERE operation = 'chat_reply'")
        .await;
    h.route("chat_reply", &["primary"]).await;
    let subject = Uuid::new_v4();
    let mut client = h.app().await;
    h.primary.push(Reply::Fail {
        class: ErrorClass::Http5xx,
        retry_after_ms: 0,
    });
    let failed = client
        .run_text(subject_meta("chat_reply", subject, 20_000), "Hi")
        .await
        .unwrap();
    assert_eq!(failed.status, pb::Status::Failed as i32);
    // The slot was released: the next request is not over the limit.
    let next = client
        .run_text(subject_meta("chat_reply", subject, 20_000), "Hi")
        .await
        .unwrap();
    assert_eq!(next.status, pb::Status::Completed as i32);
    assert_eq!(next.route, pb::Route::Primary as i32);
}

async fn run_once(h: &Harness) -> pb::RunResponse {
    h.app()
        .await
        .run_text(meta(OP, 20_000), "Hello")
        .await
        .unwrap()
}

async fn health(h: &Harness, target: &str) -> (String, Option<chrono::DateTime<Utc>>) {
    sqlx::query_as("SELECT state, open_until FROM ai.provider_health WHERE target = $1")
        .bind(target)
        .fetch_one(&h.admin)
        .await
        .unwrap()
}

#[tokio::test]
async fn secondary_credit_exhaustion_opens_the_circuit_until_the_next_utc_day() {
    let Some(h) = Harness::start().await else {
        return;
    };
    h.route(OP, &["secondary"]).await;
    h.secondary.push(Reply::Fail {
        class: ErrorClass::CreditExhausted,
        retry_after_ms: 0,
    });
    let first = run_once(&h).await;
    assert_eq!(first.status, pb::Status::Failed as i32);
    assert_eq!(first.error, pb::ErrorClass::CreditExhausted as i32);
    let (state, open_until) = health(&h, "secondary").await;
    assert_eq!(state, "open");
    let open_until = open_until.unwrap();
    let tomorrow = (Utc::now() + Duration::days(1)).date_naive();
    assert_eq!(open_until.date_naive(), tomorrow);
    assert_eq!((open_until.hour(), open_until.minute()), (0, 0));

    // The next request skips the route without calling it.
    let second = run_once(&h).await;
    assert_eq!(second.status, pb::Status::Failed as i32);
    assert!(second.attempts.is_empty());
    assert_eq!(h.secondary.calls(), 1);
    assert_eq!(
        h.scalar_text("SELECT reason FROM ai.request_skips LIMIT 1")
            .await,
        "outage"
    );
}

#[tokio::test]
async fn primary_credit_exhaustion_opens_for_an_hour_then_one_probe_closes_it() {
    let Some(h) = Harness::start().await else {
        return;
    };
    h.route(OP, &["primary"]).await;
    h.primary.push(Reply::Fail {
        class: ErrorClass::CreditExhausted,
        retry_after_ms: 0,
    });
    run_once(&h).await;
    let (state, open_until) = health(&h, "primary").await;
    assert_eq!(state, "open");
    let left = open_until.unwrap() - Utc::now();
    assert!(
        left > Duration::minutes(59) && left <= Duration::minutes(60),
        "{left}"
    );

    // The hour passes: the next request is the half-open probe and closes it.
    h.sql("UPDATE ai.provider_health SET open_until = now() - interval '1 second' WHERE target = 'primary'")
        .await;
    let probe = run_once(&h).await;
    assert_eq!(probe.status, pb::Status::Completed as i32);
    let (state, _) = health(&h, "primary").await;
    assert_eq!(state, "closed");
    assert_eq!(h.primary.calls(), 2);
}

#[tokio::test]
async fn three_failures_in_a_minute_open_the_circuit_and_traffic_moves_on() {
    let Some(h) = Harness::start().await else {
        return;
    };
    h.route(OP, &["primary", "secondary"]).await;
    h.primary.set_default(Reply::Fail {
        class: ErrorClass::Http5xx,
        retry_after_ms: 0,
    });
    for _ in 0..3 {
        let response = run_once(&h).await;
        assert_eq!(response.route, pb::Route::Secondary as i32);
    }
    assert_eq!(health(&h, "primary").await.0, "open");
    let calls = h.primary.calls();
    // A fourth request does not even try the primary route.
    let response = run_once(&h).await;
    assert_eq!(response.route, pb::Route::Secondary as i32);
    assert_eq!(response.attempts.len(), 1);
    assert_eq!(h.primary.calls(), calls);
}
