//! Prometheus metrics. Labels never carry user ids,
//! request ids, prompts or answers.

use std::sync::atomic::AtomicU64;

use prometheus_client::encoding::EncodeLabelSet;
use prometheus_client::metrics::counter::Counter;
use prometheus_client::metrics::family::Family;
use prometheus_client::metrics::gauge::Gauge;
use prometheus_client::metrics::histogram::Histogram;
use prometheus_client::registry::Registry;

use crate::application::ports::BudgetGauge;
use crate::application::telemetry::{AttemptEvent, Telemetry};
use crate::domain::circuit::CircuitState;
use crate::domain::request::{Mode, Outcome, error_class_db_name};
use crate::domain::route::{FallbackReason, Route, SkipReason};
use crate::domain::rules::Priority;

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct RequestLabels {
    operation: String,
    channel: String,
    mode: String,
    outcome: String,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct DurationLabels {
    operation: String,
    channel: String,
    final_route: String,
    mode: String,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct AttemptLabels {
    operation: String,
    channel: String,
    route: String,
    model: String,
    outcome: String,
    error_class: String,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct AttemptDurationLabels {
    route: String,
    model: String,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct FallbackLabels {
    operation: String,
    channel: String,
    from_route: String,
    to_route: String,
    reason: String,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct SkipLabels {
    operation: String,
    route: String,
    reason: String,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct QueueLabels {
    priority: String,
    operation: String,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct RouteLabels {
    route: String,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct LaneLabels {
    priority: String,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct StageLabels {
    stage: String,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct WriteLabels {
    write: String,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct CounterKeyLabels {
    counter_key: String,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct TargetLabels {
    target: String,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct BudgetLabels {
    provider: String,
    scope_kind: String,
    scope_key: String,
}

type FloatGauge = Gauge<f64, AtomicU64>;
type Histograms<L> = Family<L, Histogram, fn() -> Histogram>;

fn histograms<L: Clone + std::hash::Hash + Eq>() -> Histograms<L> {
    Family::new_with_constructor(seconds_histogram as fn() -> Histogram)
}

fn seconds_histogram() -> Histogram {
    // 0.1 s .. ~300 s.
    Histogram::new([
        0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 20.0, 30.0, 60.0, 120.0, 300.0,
    ])
}

/// The Prometheus registry plus the families the use cases update.
pub struct Metrics {
    registry: Registry,
    requests: Family<RequestLabels, Counter>,
    request_duration: Histograms<DurationLabels>,
    attempts: Family<AttemptLabels, Counter>,
    attempt_duration: Histograms<AttemptDurationLabels>,
    fallbacks: Family<FallbackLabels, Counter>,
    skips: Family<SkipLabels, Counter>,
    queue_wait: Histograms<QueueLabels>,
    inflight: Family<RouteLabels, Gauge>,
    daily_limit_hits: Family<CounterKeyLabels, Counter>,
    circuit_state: Family<TargetLabels, Gauge>,
    circuit_transitions: Family<TargetLabels, Counter>,
    budget_ratio: Family<BudgetLabels, FloatGauge>,
    budget_spent: Family<BudgetLabels, FloatGauge>,
    budget_cap: Family<BudgetLabels, FloatGauge>,
    queue_depth: Family<LaneLabels, Gauge>,
    estimated_rows: Family<RouteLabels, Counter>,
    reconcile_failures: Family<StageLabels, Counter>,
    bookkeeping_failures: Family<WriteLabels, Counter>,
}

impl Default for Metrics {
    fn default() -> Self {
        Metrics::new()
    }
}

impl Metrics {
    pub fn new() -> Metrics {
        let mut metrics = Metrics {
            requests: Family::default(),
            request_duration: histograms(),
            attempts: Family::default(),
            attempt_duration: histograms(),
            fallbacks: Family::default(),
            skips: Family::default(),
            queue_wait: histograms(),
            inflight: Family::default(),
            daily_limit_hits: Family::default(),
            circuit_state: Family::default(),
            circuit_transitions: Family::default(),
            budget_ratio: Family::default(),
            budget_spent: Family::default(),
            budget_cap: Family::default(),
            queue_depth: Family::default(),
            estimated_rows: Family::default(),
            reconcile_failures: Family::default(),
            bookkeeping_failures: Family::default(),
            registry: Registry::default(),
        };
        let r = &mut metrics.registry;
        r.register(
            "llm_gateway_requests",
            "Finished requests",
            metrics.requests.clone(),
        );
        r.register(
            "llm_gateway_request_duration_seconds",
            "Request duration from admission to the final state",
            metrics.request_duration.clone(),
        );
        r.register(
            "llm_gateway_attempts",
            "Finished attempts",
            metrics.attempts.clone(),
        );
        r.register(
            "llm_gateway_attempt_duration_seconds",
            "Attempt duration",
            metrics.attempt_duration.clone(),
        );
        r.register(
            "llm_gateway_fallbacks",
            "Fallbacks between routes",
            metrics.fallbacks.clone(),
        );
        r.register(
            "llm_gateway_route_skips",
            "Routes skipped in preflight",
            metrics.skips.clone(),
        );
        r.register(
            "llm_gateway_queue_wait_seconds",
            "Time an async job waited in the queue",
            metrics.queue_wait.clone(),
        );
        r.register(
            "llm_gateway_inflight",
            "Attempts in flight",
            metrics.inflight.clone(),
        );
        r.register(
            "llm_gateway_daily_limit_hits",
            "Daily counter refusals",
            metrics.daily_limit_hits.clone(),
        );
        r.register(
            "llm_gateway_circuit_state",
            "Circuit state (0 closed, 1 half open, 2 open)",
            metrics.circuit_state.clone(),
        );
        r.register(
            "llm_gateway_circuit_transitions",
            "Circuit state changes",
            metrics.circuit_transitions.clone(),
        );
        r.register(
            "llm_gateway_budget_used_ratio",
            "Spent plus reserved over the cap",
            metrics.budget_ratio.clone(),
        );
        r.register(
            "llm_gateway_budget_spent_usd",
            "Spent in the current period",
            metrics.budget_spent.clone(),
        );
        r.register(
            "llm_gateway_budget_cap_usd",
            "Budget cap",
            metrics.budget_cap.clone(),
        );
        r.register(
            "llm_gateway_queue_depth",
            "Async jobs waiting in the queue, by lane",
            metrics.queue_depth.clone(),
        );
        r.register(
            "llm_gateway_ledger_estimated_rows",
            "Estimated ledger rows for lost attempts",
            metrics.estimated_rows.clone(),
        );
        r.register(
            "llm_gateway_reconcile_failures",
            "Failed reconcile steps (unbilled spend waits for an estimated ledger row)",
            metrics.reconcile_failures.clone(),
        );
        r.register(
            "llm_gateway_bookkeeping_failures",
            "Bookkeeping writes that failed after their retries (the request went on)",
            metrics.bookkeeping_failures.clone(),
        );
        metrics
    }

    /// Text exposition format.
    pub fn encode(&self) -> String {
        let mut out = String::new();
        if prometheus_client::encoding::text::encode(&mut out, &self.registry).is_err() {
            out.clear();
        }
        out
    }
}

const MICRO: f64 = 1_000_000.0;

impl Telemetry for Metrics {
    fn request_finished(
        &self,
        operation: &str,
        channel: &str,
        mode: Mode,
        outcome: Outcome,
        final_route: Option<Route>,
        seconds: f64,
    ) {
        self.requests
            .get_or_create(&RequestLabels {
                operation: operation.into(),
                channel: channel.into(),
                mode: mode.db_name().into(),
                outcome: outcome.db_name().into(),
            })
            .inc();
        self.request_duration
            .get_or_create(&DurationLabels {
                operation: operation.into(),
                channel: channel.into(),
                final_route: final_route.map_or("none", Route::db_name).into(),
                mode: mode.db_name().into(),
            })
            .observe(seconds);
    }

    fn attempt_finished(&self, event: &AttemptEvent<'_>) {
        self.attempts
            .get_or_create(&AttemptLabels {
                operation: event.operation.into(),
                channel: event.channel.into(),
                route: event.route.db_name().into(),
                model: event.model.into(),
                outcome: if event.error.is_none() { "ok" } else { "error" }.into(),
                error_class: event
                    .error
                    .map_or_else(|| "none".to_owned(), error_class_db_name),
            })
            .inc();
        self.attempt_duration
            .get_or_create(&AttemptDurationLabels {
                route: event.route.db_name().into(),
                model: event.model.into(),
            })
            .observe(event.seconds);
    }

    fn fallback(
        &self,
        operation: &str,
        channel: &str,
        from: Route,
        to: Route,
        reason: FallbackReason,
    ) {
        self.fallbacks
            .get_or_create(&FallbackLabels {
                operation: operation.into(),
                channel: channel.into(),
                from_route: from.db_name().into(),
                to_route: to.db_name().into(),
                reason: reason.db_name().into(),
            })
            .inc();
    }

    fn route_skipped(&self, operation: &str, route: Route, reason: SkipReason) {
        self.skips
            .get_or_create(&SkipLabels {
                operation: operation.into(),
                route: route.db_name().into(),
                reason: reason.db_name().into(),
            })
            .inc();
    }

    fn queue_wait(&self, priority: Priority, operation: &str, seconds: f64) {
        self.queue_wait
            .get_or_create(&QueueLabels {
                priority: priority.db_name().into(),
                operation: operation.into(),
            })
            .observe(seconds);
    }

    fn inflight(&self, route: Route, delta: i64) {
        self.inflight
            .get_or_create(&RouteLabels {
                route: route.db_name().into(),
            })
            .inc_by(delta);
    }

    fn daily_limit_hit(&self, counter_key: &str) {
        self.daily_limit_hits
            .get_or_create(&CounterKeyLabels {
                counter_key: counter_key.into(),
            })
            .inc();
    }

    fn circuit_transition(&self, target: &str, _from: CircuitState, to: CircuitState) {
        let labels = TargetLabels {
            target: target.into(),
        };
        self.circuit_transitions.get_or_create(&labels).inc();
        self.circuit_state.get_or_create(&labels).set(to.gauge());
    }

    fn circuit_state(&self, target: &str, state: CircuitState) {
        self.circuit_state
            .get_or_create(&TargetLabels {
                target: target.into(),
            })
            .set(state.gauge());
    }

    fn budget(&self, gauge: &BudgetGauge) {
        let labels = BudgetLabels {
            provider: gauge.provider.clone(),
            scope_kind: gauge.usage.scope_kind.clone(),
            scope_key: gauge.usage.scope_key.clone(),
        };
        self.budget_ratio
            .get_or_create(&labels)
            .set(gauge.usage.used_ratio());
        self.budget_spent
            .get_or_create(&labels)
            .set(gauge.usage.spent_micro_usd as f64 / MICRO);
        self.budget_cap
            .get_or_create(&labels)
            .set(gauge.usage.cap_micro_usd as f64 / MICRO);
    }

    fn queue_depth(&self, priority: Priority, count: i64) {
        self.queue_depth
            .get_or_create(&LaneLabels {
                priority: priority.db_name().into(),
            })
            .set(count);
    }

    fn estimated_ledger_row(&self, route: Route) {
        self.estimated_rows
            .get_or_create(&RouteLabels {
                route: route.db_name().into(),
            })
            .inc();
    }

    fn reconcile_failed(&self, stage: &'static str) {
        self.reconcile_failures
            .get_or_create(&StageLabels {
                stage: stage.into(),
            })
            .inc();
    }

    fn bookkeeping_failed(&self, write: &'static str) {
        self.bookkeeping_failures
            .get_or_create(&WriteLabels {
                write: write.into(),
            })
            .inc();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exposes_the_metric_names_without_ids() {
        let metrics = Metrics::new();
        metrics.request_finished(
            "summarize",
            "assistant",
            Mode::Sync,
            Outcome::Completed,
            Some(Route::Primary),
            1.5,
        );
        metrics.route_skipped("summarize", Route::Secondary, SkipReason::Outage);
        metrics.queue_depth(Priority::Standard, 3);
        metrics.reconcile_failed("attempt");
        metrics.bookkeeping_failed("sticky");
        let text = metrics.encode();
        assert!(text.contains("llm_gateway_requests_total{operation=\"summarize\""));
        assert!(text.contains("llm_gateway_request_duration_seconds_bucket"));
        assert!(text.contains("llm_gateway_route_skips_total"));
        assert!(text.contains("llm_gateway_queue_depth{priority=\"standard\"} 3"));
        assert!(text.contains("llm_gateway_reconcile_failures_total{stage=\"attempt\"} 1"));
        assert!(text.contains("llm_gateway_bookkeeping_failures_total{write=\"sticky\"} 1"));
    }
}
