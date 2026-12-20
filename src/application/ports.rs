//! Ports: what the use cases need from storage, the providers and the job
//! queue. Adapters live in `infrastructure`; fakes in the tests.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration as StdDuration;

use async_trait::async_trait;
use chrono::{DateTime, NaiveDate, Utc};
use thiserror::Error;
use uuid::Uuid;

pub use super::provider_port::{
    AttemptCall, Provider, ProviderFailure, ProviderResult, ProviderSuccess, Providers,
};
use crate::domain::budget::{Price, ScopeUsage};
use crate::domain::circuit::CircuitState;
use crate::domain::error_class::ErrorClass;
use crate::domain::request::{
    AiInput, FailureCause, FinalResult, Mode, Outcome, RequestMeta, RequestState, Usage,
};
use crate::domain::route::{BudgetProvider, FallbackReason, Route, SkipReason};
use crate::domain::rules::{OperationRule, Priority};

#[derive(Debug, Error)]
pub enum PortError {
    #[error("storage error: {0}")]
    Storage(String),
    /// The database could not be reached at all (connect, pool, TLS): a
    /// transient outage, never the fault of one message.
    #[error("storage unreachable: {0}")]
    Unreachable(String),
}

pub type PortResult<T> = Result<T, PortError>;

/// Rules, steps and prices, reloaded when `ai.config_version` moves.
#[derive(Clone, Debug, Default)]
pub struct ConfigSnapshot {
    pub version: i64,
    pub rules: HashMap<String, Arc<OperationRule>>,
    /// Current price per `(provider, model)`.
    pub prices: HashMap<(String, String), Price>,
}

impl ConfigSnapshot {
    pub fn rule(&self, operation: &str) -> Option<Arc<OperationRule>> {
        self.rules.get(operation).cloned()
    }

    /// The model's price, or the most expensive model of the provider when
    /// the model has none (a conservative reservation, never a free one).
    pub fn price_for(&self, provider: &str, model: &str) -> Option<Price> {
        if let Some(price) = self.prices.get(&(provider.to_owned(), model.to_owned())) {
            return Some(price.clone());
        }
        self.prices
            .iter()
            .filter(|((p, _), _)| p == provider)
            .map(|(_, price)| price)
            .max_by(|a, b| (a.input + a.output).total_cmp(&(b.input + b.output)))
            .cloned()
    }
}

#[async_trait]
pub trait ConfigSource: Send + Sync {
    async fn version(&self) -> PortResult<i64>;
    async fn load(&self) -> PortResult<ConfigSnapshot>;
}

#[derive(Clone, Debug)]
pub struct NewRequest {
    pub caller: String,
    pub mode: Mode,
    pub channel: String,
    pub priority: Priority,
    pub state: RequestState,
    pub input_hash: String,
    pub meta: RequestMeta,
    pub deadline_at: DateTime<Utc>,
    pub lease_owner: Option<String>,
    /// The lease runs this long from the database's `now()` (never from the
    /// gateway's clock, which may be skewed against it).
    pub lease_ttl: Option<StdDuration>,
    /// An async request is stored together with its job, in one transaction:
    /// a request is never queued without a job, nor a job without a request.
    pub job: Option<JobMessage>,
}

/// Who may write a request's terminal state or mark its attempts lost.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fence<'a> {
    /// The caller holds the lease under this owner (a lost lease writes
    /// nothing).
    Owner(&'a str),
    /// The caller holds no lease: only while nobody holds a live one.
    Free,
}

#[derive(Clone, Debug)]
pub struct RequestRow {
    pub id: Uuid,
    /// Name of the caller that created the request.
    pub caller: String,
    pub mode: Mode,
    pub operation: String,
    pub channel: String,
    pub priority: Priority,
    pub state: RequestState,
    pub input_hash: String,
    pub meta: RequestMeta,
    pub deadline_at: DateTime<Utc>,
    pub admitted_at: DateTime<Utc>,
    pub lease_owner: Option<String>,
    pub lease_until: Option<DateTime<Utc>>,
    pub attempts: u32,
    pub cancel_requested: bool,
}

#[derive(Clone, Debug)]
pub struct NewAttempt {
    pub request_id: Uuid,
    pub attempt: u32,
    pub route: Route,
    pub model: String,
    pub fallback_reason: Option<FallbackReason>,
}

#[derive(Clone, Debug)]
pub enum AttemptEnd {
    /// Valid answer. `latency_ms` is the provider call alone: the attempt
    /// is closed at `started_at + latency` (never after `now()`), so retried
    /// marks do not stretch it.
    Ok { latency_ms: u64 },
    /// The provider answered with a failure.
    Error { class: ErrorClass },
    /// No answer: the outcome and its spend are unknown (reconciler).
    Lost { class: ErrorClass },
}

/// The attempt that produced a completed result. `finish` closes it as
/// `ok` with its latency when its own mark failed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Answered {
    pub attempt: u32,
    pub latency_ms: u64,
}

impl Answered {
    pub fn end(&self) -> AttemptEnd {
        AttemptEnd::Ok {
            latency_ms: self.latency_ms,
        }
    }
}

#[derive(Clone, Debug)]
pub struct AttemptRow {
    pub attempt: u32,
    pub route: Route,
    pub provider: String,
    pub model: String,
    pub outcome: Option<String>,
    pub error_class: Option<ErrorClass>,
    pub fallback_reason: Option<String>,
    pub latency_ms: u64,
}

#[derive(Clone, Debug)]
pub struct StoredResult {
    pub outcome: Outcome,
    pub answer_json: Option<String>,
    pub answer_text: Option<String>,
    pub route: Option<Route>,
    pub provider: Option<String>,
    pub model: Option<String>,
    pub usage: Option<Usage>,
    pub failure: Option<FailureCause>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LeaseRenewal {
    pub held: bool,
    pub cancel_requested: bool,
}

#[async_trait]
pub trait RequestStore: Send + Sync {
    /// Inserts the request; `None` when the id already exists.
    async fn insert(&self, request: &NewRequest) -> PortResult<Option<RequestRow>>;
    async fn get(&self, id: Uuid) -> PortResult<Option<RequestRow>>;
    /// Takes the lease of an open request (free, expired or already ours) and
    /// sets it running. Expiry and `lease_until` are the database's `now()`
    /// (+ `ttl`), so a skewed gateway clock cannot fence its own starts. An
    /// expired lease with an unfinished attempt is taken only `ttl` after it
    /// ran out: its holder may hold a paid answer it is still storing.
    async fn take_lease(
        &self,
        id: Uuid,
        owner: &str,
        ttl: StdDuration,
    ) -> PortResult<Option<RequestRow>>;
    /// Extends a lease `owner` still holds to the database's `now() + ttl`.
    async fn renew_lease(
        &self,
        id: Uuid,
        owner: &str,
        ttl: StdDuration,
    ) -> PortResult<LeaseRenewal>;
    async fn release_lease(&self, id: Uuid, owner: &str) -> PortResult<()>;
    /// Records a started attempt, fenced by the lease: only while `owner`
    /// holds a live lease (`lease_until` in the future) on an open request.
    /// `false` when the lease is lost or expired: nothing was written and
    /// the provider must not be called.
    async fn start_attempt(&self, attempt: &NewAttempt, owner: &str) -> PortResult<bool>;
    async fn finish_attempt(&self, id: Uuid, attempt: u32, end: &AttemptEnd) -> PortResult<()>;
    async fn record_skip(
        &self,
        id: Uuid,
        position: i16,
        route: Route,
        reason: SkipReason,
    ) -> PortResult<()>;
    async fn attempts(&self, id: Uuid) -> PortResult<Vec<AttemptRow>>;
    /// Unfinished attempts of an abandoned execution become `lost`.
    async fn mark_unfinished_lost(&self, id: Uuid, fence: Fence<'_>) -> PortResult<Vec<u32>>;
    /// Writes the result and the terminal state in one transaction; `false`
    /// when the request was already terminal or `fence` does not hold. A
    /// completed result also closes the attempt that answered as `ok` (when
    /// its own `finish_attempt` write failed): `answered`, else the request's
    /// last open attempt.
    async fn finish(
        &self,
        id: Uuid,
        result: &FinalResult,
        answered: Option<&Answered>,
        fence: Fence<'_>,
    ) -> PortResult<bool>;
    async fn result(&self, id: Uuid) -> PortResult<Option<StoredResult>>;
    /// Sets `cancel_requested` on an open request; returns its state.
    async fn request_cancel(&self, id: Uuid) -> PortResult<Option<RequestState>>;
    async fn open_for_subject(&self, subject: Uuid) -> PortResult<Vec<Uuid>>;
}

#[derive(Clone, Debug)]
pub struct Reservation {
    pub request_id: Uuid,
    pub attempt: u32,
    pub provider: BudgetProvider,
    pub operation: String,
    pub channel: String,
    pub est_micro_usd: u64,
    pub expires_at: DateTime<Utc>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BudgetDecision {
    Reserved,
    Denied {
        scope_kind: String,
        scope_key: String,
    },
}

#[derive(Clone, Debug)]
pub struct BudgetGauge {
    pub provider: String,
    pub usage: ScopeUsage,
}

#[async_trait]
pub trait BudgetStore: Send + Sync {
    async fn reserve(
        &self,
        reservation: &Reservation,
        now: DateTime<Utc>,
    ) -> PortResult<BudgetDecision>;
    async fn release(&self, request_id: Uuid, attempt: u32) -> PortResult<()>;
    /// Keeps the reservation counting until the reconciler settles it.
    /// `cost`, when the provider reported one, replaces the estimate (it is
    /// what the reconciler writes if no ledger row shows up).
    async fn hold_for_reconcile(
        &self,
        request_id: Uuid,
        attempt: u32,
        until: DateTime<Utc>,
        cost: Option<u64>,
    ) -> PortResult<()>;
    async fn gauges(&self, now: DateTime<Utc>) -> PortResult<Vec<BudgetGauge>>;
}

#[async_trait]
pub trait CounterStore: Send + Sync {
    /// Claims one slot of `(key, subject, day)` for the request; a retry of
    /// the same request id finds its live claim and does not count twice.
    async fn claim(
        &self,
        request_id: Uuid,
        key: &str,
        subject: Uuid,
        day: NaiveDate,
        limit: u32,
    ) -> PortResult<bool>;
    /// `used` turns a held claim into a used one; otherwise it is released
    /// and the slot returns.
    async fn settle(&self, request_id: Uuid, used: bool) -> PortResult<()>;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HealthAdmission {
    NotConfigured,
    Blocked,
    Pass,
    Probe,
}

pub type Transition = (CircuitState, CircuitState);

#[async_trait]
pub trait HealthStore: Send + Sync {
    async fn admit(
        &self,
        target: &str,
        token: Uuid,
        probe_ttl_ms: u64,
        now: DateTime<Utc>,
    ) -> PortResult<HealthAdmission>;
    async fn record_success(&self, target: &str, token: Uuid) -> PortResult<Option<Transition>>;
    async fn record_failure(
        &self,
        target: &str,
        class: ErrorClass,
        retry_after_ms: u64,
        token: Uuid,
        now: DateTime<Utc>,
    ) -> PortResult<Option<Transition>>;
    /// Frees a probe this call took but did not use.
    async fn release_probe(&self, target: &str, token: Uuid) -> PortResult<()>;
    async fn states(&self) -> PortResult<Vec<(String, CircuitState)>>;
}

#[async_trait]
pub trait StickyStore: Send + Sync {
    async fn get(&self, key: &str, now: DateTime<Utc>) -> PortResult<Option<Route>>;
    async fn put(&self, key: &str, route: Route, until: DateTime<Utc>) -> PortResult<()>;
}

/// One async job, as the caller sent it.
#[derive(Clone, Debug)]
pub struct JobMessage {
    pub meta: RequestMeta,
    pub input: AiInput,
    pub priority: Priority,
}

/// A job a worker took from the queue. It stays invisible to other workers
/// for the visibility timeout; `ack` removes it, `release` gives it back.
#[derive(Clone, Debug)]
pub struct ClaimedJob {
    pub request_id: Uuid,
    /// How many times a worker has taken this job, this one included.
    pub deliveries: u32,
    pub deadline_at: DateTime<Utc>,
    /// The decoded body, or the reason it could not be decoded.
    pub body: Result<JobMessage, String>,
}

#[async_trait]
pub trait JobQueue: Send + Sync {
    /// Takes the oldest runnable job of `priority`; `None` when there is
    /// none. The job is invisible to other workers for `visibility`.
    async fn claim(
        &self,
        priority: Priority,
        visibility: StdDuration,
    ) -> PortResult<Option<ClaimedJob>>;
    /// Keeps a job that is still being worked on invisible for another
    /// `visibility`. A job that is already visible again (released, or its
    /// visibility ran out) is left alone, so a late heartbeat can never hide
    /// a job another worker should take.
    async fn extend(&self, request_id: Uuid, visibility: StdDuration) -> PortResult<()>;
    /// The job is done (or dropped): removes it.
    async fn ack(&self, request_id: Uuid) -> PortResult<()>;
    /// Makes the job visible again after `delay`. `counted == false` takes
    /// back the delivery this claim counted (an outage or a deferral is no
    /// reason to treat the job as poison).
    async fn release(&self, request_id: Uuid, delay: StdDuration, counted: bool) -> PortResult<()>;
    /// Removes the jobs whose request deadline passed while they waited and
    /// returns their request ids (the caller fails those requests).
    async fn take_expired(&self, limit: i64) -> PortResult<Vec<Uuid>>;
    /// Queued jobs per priority, for the depth gauge.
    async fn depth(&self) -> PortResult<Vec<(Priority, i64)>>;
}

/// What a finished attempt cost: one row of the usage ledger.
#[derive(Clone, Debug)]
pub struct UsageRecord {
    pub request_id: Uuid,
    pub attempt: u32,
    pub operation: String,
    pub channel: String,
    pub route: Route,
    pub provider: String,
    pub model: String,
    pub tenant_id: Option<Uuid>,
    pub subject_id: Option<Uuid>,
    pub fallback_reason: Option<FallbackReason>,
    pub outcome: &'static str,
    pub error_class: Option<ErrorClass>,
    pub usage: Usage,
    /// `None` for a free route and for an unpriced call.
    pub cost_micro_usd: Option<u64>,
    /// `billed`, `estimated` or `free`.
    pub cost_basis: &'static str,
    pub pricing_version: Option<String>,
    pub stop_reason: Option<String>,
    pub latency_ms: u64,
    pub queue_ms: u64,
    pub prompt_version: String,
}

#[async_trait]
pub trait LedgerStore: Send + Sync {
    /// Appends the attempt's row; `false` when it already exists
    /// (idempotent: `(request_id, attempt)` is unique). A paid row adds its
    /// cost to `ai.spend_totals` in the same statement (trigger).
    async fn record_usage(&self, record: &UsageRecord) -> PortResult<bool>;
}

/// An attempt whose spend nobody recorded.
#[derive(Clone, Debug)]
pub struct UnledgeredAttempt {
    pub request_id: Uuid,
    pub attempt: u32,
    pub finished_at: DateTime<Utc>,
    pub route: Route,
    pub model: String,
    pub fallback_reason: Option<String>,
    pub operation: String,
    pub channel: String,
    pub tenant_id: Option<Uuid>,
    pub subject_id: Option<Uuid>,
    pub duration_ms: u64,
    /// The reservation still held for the attempt: the provider's reported
    /// cost when there was one, else the preflight estimate.
    pub reserved_micro_usd: Option<u64>,
    /// `lost`, or `ok` / `error` for a paid attempt whose ledger row could
    /// not be written.
    pub attempt_outcome: String,
}

/// Where a page of `unledgered_attempts` ends.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReconcileCursor {
    pub finished_at: DateTime<Utc>,
    pub request_id: Uuid,
    pub attempt: u32,
}

impl ReconcileCursor {
    pub fn after(attempt: &UnledgeredAttempt) -> ReconcileCursor {
        ReconcileCursor {
            finished_at: attempt.finished_at,
            request_id: attempt.request_id,
            attempt: attempt.attempt,
        }
    }
}

/// The gateway's estimated ledger row for an attempt that left none.
#[derive(Clone, Debug)]
pub struct EstimatedLedgerRow {
    pub attempt: UnledgeredAttempt,
    pub cost_micro_usd: Option<u64>,
    pub pricing_version: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RetentionReport {
    pub answers_purged: u64,
    pub requests_deleted: u64,
    pub housekeeping_rows: u64,
}

#[async_trait]
pub trait SweepStore: Send + Sync {
    /// Open requests past `deadline_at + grace` whose lease is free.
    async fn expired_open(&self, now: DateTime<Utc>, limit: i64) -> PortResult<Vec<RequestRow>>;
    /// Running requests whose holder vanished (lease expired) before the
    /// deadline: their unfinished attempts are lost.
    async fn abandoned_running(&self, now: DateTime<Utc>, limit: i64) -> PortResult<Vec<Uuid>>;
    /// One page in `(finished_at, request_id, attempt)` order, after
    /// `after` (the last row of the previous page).
    async fn unledgered_attempts(
        &self,
        finished_before: DateTime<Utc>,
        after: Option<&ReconcileCursor>,
        limit: i64,
    ) -> PortResult<Vec<UnledgeredAttempt>>;
    async fn insert_estimated_row(&self, row: &EstimatedLedgerRow) -> PortResult<bool>;
    async fn retention(&self, now: DateTime<Utc>) -> PortResult<RetentionReport>;
    /// Drops reservations whose attempt already has its ledger row (the
    /// spend now counts in `ai.spend_totals`).
    async fn drop_ledgered_reservations(&self) -> PortResult<u64>;
}
