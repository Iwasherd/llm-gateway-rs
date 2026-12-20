//! Execution of one request over its route steps, shared by the sync Run and
//! the async workers.

use std::sync::Arc;
use std::time::Instant;

use chrono::{DateTime, Duration, Utc};
use tokio::sync::watch;
use uuid::Uuid;

use crate::domain::error_class::ErrorClass;
use crate::domain::fallback::{Next, after_failure, memory_from};
use crate::domain::output::validate_answer;
use crate::domain::request::{
    AiInput, AttemptSummary, FailureCause, FinalResult, Mode, Outcome, RequestMeta,
};
use crate::domain::route::{FallbackReason, Route, SkipReason};
use crate::domain::rules::{
    Candidate, OperationRule, RouteStep, attempt_timeout_ms, order_candidates,
};

use super::detached::CallerPresence;
use super::gateway::Gateway;
use super::lease::LeaseClock;
use super::ledger::UsageOutcome;
use super::ports::{
    Answered, AttemptCall, AttemptEnd, NewAttempt, PortResult, ProviderFailure, ProviderSuccess,
};
use super::preflight::{Grant, Preflight, Settlement, max_tokens, remaining_ms};
use super::telemetry::AttemptEvent;

/// One request ready to run.
#[derive(Clone, Debug)]
pub struct Execution {
    pub request_id: Uuid,
    pub mode: Mode,
    pub meta: Arc<RequestMeta>,
    pub input: Arc<AiInput>,
    pub rule: Arc<OperationRule>,
    pub deadline_at: DateTime<Utc>,
    pub queue_ms: u64,
    pub lease_owner: String,
    /// Local monotonic time just before the database round trip that set
    /// the lease: the lease surely runs `lease_ttl` from here, whatever the
    /// gateway's wall clock says (the database stamps `lease_until`).
    pub lease_from: Instant,
    /// A sync Run's caller: once it hung up, no first provider call starts.
    /// `None` for async jobs.
    pub caller: Option<Arc<CallerPresence>>,
}

#[derive(Clone, Debug)]
pub struct ExecutionReport {
    pub result: FinalResult,
    pub attempts: Vec<AttemptSummary>,
    /// The attempt behind a completed result.
    pub answered: Option<Answered>,
}

/// What `execute` ended with.
pub(crate) enum Executed {
    Report(ExecutionReport),
    /// The lease ran out (or another holder took it) before the next
    /// provider call: nothing more is called or written here.
    LeaseLost,
    /// The sync caller hung up before the first provider call: nothing was
    /// called; the request stays open for a retry with the same id.
    CallerLeft,
}

/// How one attempt ended for the chain.
enum Step {
    End(FinalResult),
    Next,
    LeaseLost,
    CallerLeft,
}

pub(super) struct ChainState {
    attempt: u32,
    memory: crate::domain::fallback::ChainMemory,
    first_reason: Option<FallbackReason>,
    pub(super) last_class: Option<ErrorClass>,
    last_route: Option<Route>,
    summaries: Vec<AttemptSummary>,
    answered: Option<Answered>,
    /// Routes never tried again: the earlier runs' attempts and this run's.
    tried: Vec<Route>,
    /// Skips already recorded in this run (`note_skip`).
    skipped: Vec<(Route, SkipReason)>,
}

impl Gateway {
    /// Runs the remaining steps of the request. Earlier attempts (a
    /// redelivered job, a takeover after a crash) are continued, never
    /// repeated on the same route.
    pub(crate) async fn execute(
        &self,
        exec: &Execution,
        lease: &LeaseClock,
        cancel: &mut watch::Receiver<bool>,
    ) -> PortResult<Executed> {
        let prior = self.ports.requests.attempts(exec.request_id).await?;
        if prior.iter().any(|a| a.outcome.as_deref() == Some("ok")) {
            // An earlier run got a valid (possibly paid) answer but failed to
            // store it. The answer is gone (it is never kept outside the
            // result row); calling the next route would pay again.
            tracing::warn!(
                request_id = %exec.request_id,
                "an earlier attempt answered but its result was not stored; not calling again"
            );
            return Ok(Executed::Report(ExecutionReport {
                result: FinalResult::failed(FailureCause::Class(ErrorClass::Internal)),
                attempts: Vec::new(),
                answered: None,
            }));
        }
        let mut chain = ChainState {
            attempt: prior.iter().map(|a| a.attempt).max().unwrap_or(0),
            memory: memory_from(prior.iter().filter_map(|a| a.error_class)),
            first_reason: prior.first().map(|a| {
                a.error_class
                    .map(FallbackReason::from_failure)
                    .unwrap_or(FallbackReason::Outage)
            }),
            last_class: prior.last().and_then(|a| a.error_class),
            last_route: prior.last().map(|a| a.route),
            summaries: Vec::new(),
            answered: None,
            tried: prior.iter().map(|a| a.route).collect(),
            skipped: Vec::new(),
        };

        let sticky = match exec.meta.sticky_key.as_deref() {
            Some(key) => self.ports.sticky.get(key, Utc::now()).await?,
            None => None,
        };
        let first_route = exec.rule.first_route();
        for candidate in order_candidates(&exec.rule, sticky, &chain.tried) {
            if *cancel.borrow() {
                return Ok(chain.take_finish(FinalResult::cancelled()));
            }
            if !lease.live() {
                return Ok(Executed::LeaseLost);
            }
            let route = candidate.step.route;
            let next_attempt = chain.attempt + 1;
            let grant = match self
                .preflight(exec, &candidate.step, next_attempt, Utc::now())
                .await?
            {
                Preflight::Skip(reason) => {
                    chain.first_reason.get_or_insert(reason.as_fallback());
                    self.note_skip(exec, &candidate.step, reason, &mut chain.skipped)
                        .await?;
                    continue;
                }
                Preflight::Go(grant) => grant,
            };
            chain.attempt = next_attempt;
            let fallback_reason = if Some(route) == first_route {
                None
            } else if candidate.moved_by_sticky {
                Some(FallbackReason::Sticky)
            } else {
                Some(chain.first_reason.unwrap_or(FallbackReason::Outage))
            };
            if let (Some(from), Some(reason)) = (chain.last_route, fallback_reason)
                && from != route
            {
                self.ports.telemetry.fallback(
                    &exec.rule.operation,
                    &exec.rule.channel,
                    from,
                    route,
                    reason,
                );
            }
            let step = self
                .run_attempt(
                    exec,
                    &candidate,
                    &grant,
                    fallback_reason,
                    &mut chain,
                    cancel,
                )
                .await?;
            match step {
                Step::End(result) => return Ok(chain.take_finish(result)),
                Step::Next => chain.tried.push(route),
                Step::LeaseLost => return Ok(Executed::LeaseLost),
                Step::CallerLeft => return Ok(Executed::CallerLeft),
            }
        }
        // Out of candidates: what the last failure was, or that none could run.
        let cause = chain
            .last_class
            .map(FailureCause::Class)
            .unwrap_or(FailureCause::AllRoutesUnavailable);
        Ok(chain.take_finish(FinalResult::failed(cause)))
    }

    /// Records a skipped step once per request and route (the first reason
    /// wins), so neither the skip table nor the skip and daily-limit metrics
    /// grow on every rerun of a redelivered job.
    async fn note_skip(
        &self,
        exec: &Execution,
        step: &RouteStep,
        reason: SkipReason,
        skipped: &mut Vec<(Route, SkipReason)>,
    ) -> PortResult<()> {
        let route = step.route;
        if skipped.contains(&(route, reason)) {
            return Ok(());
        }
        skipped.push((route, reason));
        self.ports
            .requests
            .record_skip(exec.request_id, step.position, route, reason)
            .await?;
        self.ports
            .telemetry
            .route_skipped(&exec.rule.operation, route, reason);
        if reason == SkipReason::DailyLimit {
            self.ports
                .telemetry
                .daily_limit_hit(&exec.rule.daily_counter_key(route));
        }
        Ok(())
    }

    /// One attempt: it ends the request, moves on, or stops on a lost lease.
    async fn run_attempt(
        &self,
        exec: &Execution,
        candidate: &Candidate,
        grant: &Grant,
        fallback_reason: Option<FallbackReason>,
        chain: &mut ChainState,
        cancel: &mut watch::Receiver<bool>,
    ) -> PortResult<Step> {
        let step = &candidate.step;
        let route = step.route;
        let attempt = chain.attempt;
        let new = NewAttempt {
            request_id: exec.request_id,
            attempt,
            route,
            model: step.model.clone(),
            fallback_reason,
        };
        if exec
            .caller
            .as_ref()
            .is_some_and(|caller| !caller.start_call())
        {
            self.undo_grant(exec, route, attempt, grant).await;
            tracing::info!(
                request_id = %exec.request_id,
                "the caller hung up before the first provider call; stopping"
            );
            return Ok(Step::CallerLeft);
        }
        match self
            .ports
            .requests
            .start_attempt(&new, &exec.lease_owner)
            .await
        {
            Ok(true) => {}
            Ok(false) => {
                // Fenced: another holder may be running the request.
                self.undo_grant(exec, route, attempt, grant).await;
                tracing::warn!(
                    request_id = %exec.request_id,
                    attempt,
                    "lease lost before the provider call; stopping"
                );
                return Ok(Step::LeaseLost);
            }
            Err(error) => {
                self.undo_grant(exec, route, attempt, grant).await;
                return Err(error);
            }
        }
        let remaining = remaining_ms(exec.deadline_at, Utc::now());
        let call = AttemptCall {
            request_id: exec.request_id,
            attempt,
            operation: exec.rule.operation.clone(),
            channel: exec.rule.channel.clone(),
            step: step.clone(),
            max_tokens: max_tokens(step, exec.input.max_output_tokens),
            timeout_ms: attempt_timeout_ms(step, remaining),
            fallback_reason,
            queue_ms: exec.queue_ms,
            meta: exec.meta.clone(),
            input: exec.input.clone(),
        };
        let started = Instant::now();
        self.ports.telemetry.inflight(route, 1);
        let provided = self.call_provider(&call, cancel).await;
        self.ports.telemetry.inflight(route, -1);
        let elapsed = started.elapsed();
        let seconds = elapsed.as_secs_f64();
        let latency_ms = u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX);

        // A CANCELLED nobody asked for here is a broken call: the outcome is
        // unknown and the chain moves on.
        let provided = match provided {
            Err(failure) if failure.class == ErrorClass::Cancelled && !*cancel.borrow() => {
                Err(ProviderFailure {
                    class: ErrorClass::Network,
                    answered: false,
                    ..failure
                })
            }
            other => other,
        };
        // The usage row is written first, from what the provider said, so a
        // paid answer that fails validation is still billed.
        let ledgered = match &provided {
            Ok(success) => {
                let outcome = match rejection(&exec.input.response_schema_json, success) {
                    Some(class) => UsageOutcome::Rejected(success, class),
                    None => UsageOutcome::Answered(success),
                };
                self.record_usage(exec, &call, outcome, latency_ms).await
            }
            Err(failure) => {
                self.record_usage(exec, &call, UsageOutcome::Failed(failure), latency_ms)
                    .await
            }
        };
        let outcome = match provided {
            Ok(success) => match rejection(&exec.input.response_schema_json, &success) {
                None => Ok(success),
                Some(class) => Err(ProviderFailure {
                    cost_micro_usd: success.cost_micro_usd,
                    ..ProviderFailure::answered(class, 0)
                }),
            },
            Err(failure) => Err(failure),
        };
        self.ports.telemetry.attempt_finished(&AttemptEvent {
            operation: &exec.rule.operation,
            channel: &exec.rule.channel,
            route,
            model: &step.model,
            error: outcome.as_ref().err().map(|f| f.class),
            seconds,
        });
        chain.last_route = Some(route);

        match outcome {
            Ok(success) => {
                // A paid answer is in hand: no bookkeeping write may drop it.
                // The ok mark is retried; if it still fails, the result write
                // (`finish`) closes the attempt as ok in its transaction.
                let answered = Answered {
                    attempt,
                    latency_ms,
                };
                let end = answered.end();
                let _ = self
                    .retry_write("finish_attempt", exec.deadline_at, || {
                        self.ports
                            .requests
                            .finish_attempt(exec.request_id, attempt, &end)
                    })
                    .await;
                chain.answered = Some(answered);
                self.settle_attempt(
                    exec,
                    route,
                    attempt,
                    grant,
                    Settlement::Success {
                        cost: success.cost_micro_usd,
                    },
                    ledgered,
                )
                .await;
                if let Some(key) = exec.meta.sticky_key.as_deref() {
                    let ttl = Duration::from_std(self.settings.sticky_ttl)
                        .unwrap_or(Duration::minutes(10));
                    let put = self.ports.sticky.put(key, route, Utc::now() + ttl).await;
                    self.best_effort("sticky", put);
                }
                chain
                    .summaries
                    .push(summary(&call, Some(&success), None, latency_ms));
                Ok(Step::End(completed(exec, step, success)))
            }
            Err(failure) => {
                let end = if failure.answered {
                    AttemptEnd::Error {
                        class: failure.class,
                    }
                } else {
                    AttemptEnd::Lost {
                        class: failure.class,
                    }
                };
                // Retried too; if it still fails the run stops with the error
                // and the open attempt is marked lost by the next holder.
                self.retry_write("finish_attempt", exec.deadline_at, || {
                    self.ports
                        .requests
                        .finish_attempt(exec.request_id, attempt, &end)
                })
                .await?;
                self.settle_attempt(
                    exec,
                    route,
                    attempt,
                    grant,
                    Settlement::Failure(&failure),
                    ledgered,
                )
                .await;
                chain
                    .summaries
                    .push(summary(&call, None, Some(&failure), latency_ms));
                chain.last_class = Some(failure.class);
                tracing::info!(
                    request_id = %exec.request_id,
                    attempt,
                    route = %route,
                    error_class = %failure.class,
                    answered = failure.answered,
                    "attempt failed"
                );
                if failure.class == ErrorClass::Cancelled && *cancel.borrow() {
                    return Ok(Step::End(FinalResult::cancelled()));
                }
                match after_failure(
                    failure.class,
                    exec.rule.fallback_on_invalid_output,
                    &mut chain.memory,
                ) {
                    Next::Stop => Ok(Step::End(FinalResult::failed(FailureCause::Class(
                        failure.class,
                    )))),
                    Next::TryNextStep => {
                        chain
                            .first_reason
                            .get_or_insert(FallbackReason::from_failure(failure.class));
                        Ok(Step::Next)
                    }
                }
            }
        }
    }
}

fn completed(exec: &Execution, step: &RouteStep, success: ProviderSuccess) -> FinalResult {
    let route = step.route;
    let model = if success.served_model.is_empty() {
        step.model.clone()
    } else {
        success.served_model
    };
    FinalResult {
        outcome: Outcome::Completed,
        answer_is_json: exec.input.has_schema(),
        answer_text: Some(success.answer_text),
        route: Some(route),
        provider: Some(route.db_name().to_owned()),
        model: Some(model),
        usage: Some(success.usage),
        failure: None,
    }
}

fn summary(
    call: &AttemptCall,
    success: Option<&ProviderSuccess>,
    failure: Option<&ProviderFailure>,
    latency_ms: u64,
) -> AttemptSummary {
    let route = call.step.route;
    AttemptSummary {
        attempt: call.attempt,
        route,
        provider: route.db_name().to_owned(),
        model: success
            .map(|s| s.served_model.clone())
            .filter(|m| !m.is_empty())
            .unwrap_or_else(|| call.step.model.clone()),
        latency_ms,
        ok: success.is_some(),
        error: failure.map(|f| f.class),
        fallback_reason: call.fallback_reason.map(|r| r.db_name().to_owned()),
    }
}

impl ChainState {
    pub(super) fn take_finish(&mut self, result: FinalResult) -> Executed {
        Executed::Report(ExecutionReport {
            // Only a completed result has an answering attempt.
            answered: self
                .answered
                .take()
                .filter(|_| result.outcome == Outcome::Completed),
            result,
            attempts: std::mem::take(&mut self.summaries),
        })
    }
}

/// Why a paid answer is not usable: the provider's own stop reason (a
/// truncated or refused answer), then the output validation.
fn rejection(schema_json: &str, success: &ProviderSuccess) -> Option<ErrorClass> {
    success
        .stop_class
        .or_else(|| validate_answer(schema_json, &success.answer_text).err())
}
