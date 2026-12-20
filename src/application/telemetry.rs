//! What the use cases report to metrics. The Prometheus adapter is `infrastructure::metrics`; tests use the no-op default.

use crate::domain::circuit::CircuitState;
use crate::domain::error_class::ErrorClass;
use crate::domain::request::{Mode, Outcome};
use crate::domain::route::{FallbackReason, Route, SkipReason};
use crate::domain::rules::Priority;

use super::ports::BudgetGauge;

/// Labels of one finished attempt.
pub struct AttemptEvent<'a> {
    pub operation: &'a str,
    pub channel: &'a str,
    pub route: Route,
    pub model: &'a str,
    pub error: Option<ErrorClass>,
    pub seconds: f64,
}

pub trait Telemetry: Send + Sync {
    fn request_finished(
        &self,
        _operation: &str,
        _channel: &str,
        _mode: Mode,
        _outcome: Outcome,
        _final_route: Option<Route>,
        _seconds: f64,
    ) {
    }
    fn attempt_finished(&self, _event: &AttemptEvent<'_>) {}
    fn fallback(
        &self,
        _operation: &str,
        _channel: &str,
        _from: Route,
        _to: Route,
        _reason: FallbackReason,
    ) {
    }
    fn route_skipped(&self, _operation: &str, _route: Route, _reason: SkipReason) {}
    fn queue_wait(&self, _priority: Priority, _operation: &str, _seconds: f64) {}
    fn inflight(&self, _route: Route, _delta: i64) {}
    fn daily_limit_hit(&self, _counter_key: &str) {}
    fn circuit_transition(&self, _target: &str, _from: CircuitState, _to: CircuitState) {}
    fn circuit_state(&self, _target: &str, _state: CircuitState) {}
    fn budget(&self, _gauge: &BudgetGauge) {}
    fn queue_depth(&self, _priority: Priority, _count: i64) {}
    fn estimated_ledger_row(&self, _route: Route) {}
    /// A reconcile step failed (`stage` is `list` or `attempt`): unbilled
    /// spend is waiting. Alert on any increase.
    fn reconcile_failed(&self, _stage: &'static str) {}
    /// A bookkeeping write failed after its retries (`write` names it:
    /// `finish_attempt`, `finish`, `ledger`, `reservation`, `counter`,
    /// `health`, `sticky`). The request went on.
    fn bookkeeping_failed(&self, _write: &'static str) {}
}

/// Reports nothing.
pub struct NoTelemetry;

impl Telemetry for NoTelemetry {}
