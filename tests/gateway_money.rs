//! Spend that must never go missing: ledger rows, answered attempts whose
//! row could not be written, lost attempts, and the reconciler.

mod support;

use chrono::Utc;
use llm_gateway::application::ports::BudgetStore;
use llm_gateway::domain::error_class::ErrorClass;
use llm_gateway::domain::request::Usage;
use llm_gateway::infrastructure::providers::Reply;
use llm_gateway::interface::grpc::pb;
use support::faults::{bookkeeping_failures, clear_failures, fail_writes};
use support::{Harness, meta};

const OP: &str = "summarize";

async fn run(h: &Harness, request: pb::RequestMeta) -> pb::RunResponse {
    h.app().await.run_text(request, "Hello").await.unwrap()
}

/// Reserved micro-USD of a provider's global scope, as the budget reads it.
async fn reserved(h: &Harness, provider: &str, at: chrono::DateTime<Utc>) -> i64 {
    h.store
        .gauges(at)
        .await
        .unwrap()
        .into_iter()
        .find(|g| g.provider == provider && g.usage.scope_kind == "global")
        .map(|g| g.usage.reserved_micro_usd)
        .unwrap()
}

async fn spent(h: &Harness, provider: &str) -> i64 {
    h.scalar_i64(&format!(
        "SELECT COALESCE(sum(spent_micro_usd), 0)::bigint FROM ai.spend_totals \
         WHERE provider = '{provider}' AND scope_kind = 'global'"
    ))
    .await
}

async fn ledger_rows(h: &Harness, id: &str, basis: &str) -> Vec<(i16, String, i64)> {
    sqlx::query_as(
        "SELECT attempt, outcome, COALESCE(cost_micro_usd, 0) FROM ai.usage_events \
         WHERE request_id = $1::uuid AND cost_basis = $2 ORDER BY attempt",
    )
    .bind(id)
    .bind(basis)
    .fetch_all(&h.admin)
    .await
    .unwrap()
}

#[tokio::test]
async fn an_answered_attempt_without_its_ledger_row_keeps_counting_until_reconciled() {
    let Some(h) = Harness::start().await else {
        return;
    };
    h.route(OP, &["primary"]).await;
    // The ledger insert fails on every try: the answer is paid for, its row
    // cannot be written.
    fail_writes(
        &h,
        "ledger",
        ("ai.usage_events", "INSERT"),
        "true",
        None,
        None,
    )
    .await;
    let request = meta(OP, 20_000);
    let id = request.request_id.clone();
    let response = run(&h, request).await;
    clear_failures(&h).await;
    assert_eq!(
        response.status,
        pb::Status::Completed as i32,
        "{response:?}"
    );
    assert_eq!(bookkeeping_failures(&h, "ledger"), 1);

    // The reservation still counts, so the budget cannot be overspent
    // meanwhile; nothing is in `spend_totals` yet.
    let held = reserved(&h, "primary", Utc::now()).await;
    assert!(held > 0);
    assert_eq!(spent(&h, "primary").await, 0);

    // Past deadline + grace the reconciler writes the row once and releases
    // the reservation: the money moves from "reserved" to "spent".
    for _ in 0..2 {
        h.gateway
            .reconcile(Utc::now() + chrono::Duration::minutes(10))
            .await
            .unwrap();
    }
    assert_eq!(
        ledger_rows(&h, &id, "estimated").await,
        vec![(1, "ok".to_owned(), held)]
    );
    assert_eq!(spent(&h, "primary").await, held);
    assert_eq!(reserved(&h, "primary", Utc::now()).await, 0);
    assert_eq!(
        h.scalar_i64("SELECT count(*) FROM ai.spend_reservations")
            .await,
        0
    );
}

#[tokio::test]
async fn a_cost_the_provider_reported_is_billed_as_reported() {
    let Some(h) = Harness::start().await else {
        return;
    };
    h.route(OP, &["primary"]).await;
    h.primary.push(Reply::Full {
        text: "answer".into(),
        usage: Usage {
            reported: true,
            input_tokens: 10,
            output_tokens: 10,
            ..Usage::default()
        },
        cost_micro_usd: Some(777),
        stop_reason: Some("end_turn".into()),
        stop_class: None,
    });
    let request = meta(OP, 20_000);
    let id = request.request_id.clone();
    run(&h, request).await;
    assert_eq!(
        ledger_rows(&h, &id, "billed").await,
        vec![(1, "ok".to_owned(), 777)]
    );
    assert_eq!(spent(&h, "primary").await, 777);
}

#[tokio::test]
async fn the_local_route_is_free_and_spends_nothing() {
    let Some(h) = Harness::start().await else {
        return;
    };
    h.route(OP, &["local"]).await;
    let request = meta(OP, 20_000);
    let id = request.request_id.clone();
    let response = run(&h, request).await;
    assert_eq!(response.route, pb::Route::Local as i32);
    assert_eq!(
        h.scalar_text(&format!(
            "SELECT cost_basis FROM ai.usage_events WHERE request_id = '{id}'"
        ))
        .await,
        "free"
    );
    assert_eq!(
        h.scalar_i64("SELECT count(*) FROM ai.spend_totals").await,
        0
    );
    assert_eq!(
        h.scalar_i64("SELECT count(*) FROM ai.spend_reservations")
            .await,
        0
    );
}

#[tokio::test]
async fn a_lost_attempt_holds_its_estimate_until_the_reconciler_writes_a_row() {
    let Some(h) = Harness::start().await else {
        return;
    };
    h.route(OP, &["primary", "secondary"]).await;
    // The primary call dies mid-flight: it may have been billed.
    h.primary.push(Reply::Lose(ErrorClass::Network));
    let request = meta(OP, 20_000);
    let id = request.request_id.clone();
    let response = run(&h, request).await;
    assert_eq!(response.route, pb::Route::Secondary as i32);
    let held = reserved(&h, "primary", Utc::now()).await;
    assert!(held > 0, "the lost attempt's estimate still counts");
    assert!(ledger_rows(&h, &id, "estimated").await.is_empty());

    // Even long after its reservation would have expired.
    let later = Utc::now() + chrono::Duration::minutes(10);
    assert_eq!(reserved(&h, "primary", later).await, held);
    assert_eq!(h.gateway.reconcile(later).await.unwrap(), 1);
    assert_eq!(
        ledger_rows(&h, &id, "estimated").await,
        vec![(1, "lost".to_owned(), held)]
    );
    assert_eq!(reserved(&h, "primary", later).await, 0);
    assert_eq!(spent(&h, "primary").await, held);
    // The secondary attempt was billed by the gateway itself.
    assert_eq!(ledger_rows(&h, &id, "billed").await.len(), 1);
}

#[tokio::test]
async fn a_failing_reconcile_keeps_the_spend_in_the_budget_until_it_lands() {
    let Some(h) = Harness::start().await else {
        return;
    };
    h.route(OP, &["primary"]).await;
    fail_writes(
        &h,
        "ledger",
        ("ai.usage_events", "INSERT"),
        "true",
        None,
        None,
    )
    .await;
    let request = meta(OP, 20_000);
    let id = request.request_id.clone();
    assert_eq!(run(&h, request).await.status, pb::Status::Completed as i32);
    clear_failures(&h).await;

    // Every estimated insert fails. Two hours later the reservation has long
    // expired; retention must keep it and the budget must still count it.
    fail_writes(
        &h,
        "estimated",
        ("ai.usage_events", "INSERT"),
        "NEW.cost_basis = 'estimated'",
        None,
        None,
    )
    .await;
    let later = Utc::now() + chrono::Duration::hours(2);
    let first = h.gateway.sweep_once(later).await;
    clear_failures(&h).await;
    assert_eq!(first.unwrap().estimated_rows, 0);
    assert_eq!(
        h.scalar_i64("SELECT count(*) FROM ai.spend_reservations")
            .await,
        1,
        "retention kept the held reservation"
    );
    let held = reserved(&h, "primary", later).await;
    assert!(held > 0);
    assert!(
        h.metrics
            .encode()
            .contains("llm_gateway_reconcile_failures_total{stage=\"attempt\"} 1"),
        "{}",
        h.metrics.encode()
    );

    // The next sweep succeeds: the spend moves to the ledger.
    let second = h.gateway.sweep_once(later).await.unwrap();
    assert_eq!(second.estimated_rows, 1);
    assert_eq!(
        ledger_rows(&h, &id, "estimated").await,
        vec![(1, "ok".to_owned(), held)]
    );
    assert_eq!(reserved(&h, "primary", later).await, 0);
    assert_eq!(
        h.scalar_i64("SELECT count(*) FROM ai.spend_reservations")
            .await,
        0
    );
}

#[tokio::test]
async fn the_reconciler_pages_past_attempts_that_keep_failing() {
    let Some(h) = Harness::start().await else {
        return;
    };
    h.route(OP, &["primary"]).await;
    // Four answered attempts whose ledger rows could not be written.
    fail_writes(
        &h,
        "ledger",
        ("ai.usage_events", "INSERT"),
        "true",
        None,
        None,
    )
    .await;
    let mut ids = Vec::new();
    for _ in 0..4 {
        let request = meta(OP, 20_000);
        ids.push(request.request_id.clone());
        run(&h, request).await;
    }
    clear_failures(&h).await;
    // The three oldest can never be written.
    let blocked = ids[..3]
        .iter()
        .map(|id| format!("'{id}'"))
        .collect::<Vec<_>>()
        .join(", ");
    fail_writes(
        &h,
        "estimated",
        ("ai.usage_events", "INSERT"),
        &format!("NEW.cost_basis = 'estimated' AND NEW.request_id IN ({blocked})"),
        None,
        None,
    )
    .await;
    let later = Utc::now() + chrono::Duration::minutes(10);
    // One page of two fails entirely (the old head-of-line block) ...
    let one_page = h.gateway.reconcile_pages(later, 2, 1).await;
    // ... the next pages still reach the newest attempt.
    let written = h.gateway.reconcile_pages(later, 2, 10).await;
    clear_failures(&h).await;
    assert_eq!(one_page.unwrap(), 0);
    assert_eq!(written.unwrap(), 1);
    assert_eq!(ledger_rows(&h, &ids[3], "estimated").await.len(), 1);
    // The blocked ones are retried on the next sweep.
    assert_eq!(h.gateway.reconcile(later).await.unwrap(), 3);
}

#[tokio::test]
async fn spend_is_attributed_to_the_tenant_in_the_daily_view() {
    let Some(h) = Harness::start().await else {
        return;
    };
    h.route(OP, &["primary"]).await;
    let tenant_a = uuid::Uuid::new_v4();
    let tenant_b = uuid::Uuid::new_v4();
    for (tenant, times) in [(tenant_a, 2), (tenant_b, 1)] {
        for _ in 0..times {
            let mut request = meta(OP, 20_000);
            request.tenant_id = tenant.to_string();
            run(&h, request).await;
        }
    }
    let calls_a = h
        .scalar_i64(&format!(
            "SELECT calls FROM ai.tenant_spend_daily WHERE tenant_id = '{tenant_a}'"
        ))
        .await;
    let calls_b = h
        .scalar_i64(&format!(
            "SELECT calls FROM ai.tenant_spend_daily WHERE tenant_id = '{tenant_b}'"
        ))
        .await;
    assert_eq!((calls_a, calls_b), (2, 1));
}
