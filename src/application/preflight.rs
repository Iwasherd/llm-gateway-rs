//! Preflight of one route step (first match wins: deadline, images, circuit,
//! budget, daily quota) and the settlement of what the preflight reserved.

use chrono::{DateTime, Duration, Utc};
use uuid::Uuid;

use crate::domain::budget::{estimate_micro_usd, fallback_price};
use crate::domain::route::{Route, SkipReason};
use crate::domain::rules::{RouteStep, attempt_timeout_ms, has_time_for};

use super::executor::Execution;
use super::gateway::Gateway;
use super::ports::{BudgetDecision, HealthAdmission, PortResult, ProviderFailure, Reservation};
use super::sweep::LEDGER_GRACE_SECS;

/// What a passed preflight holds until the attempt ends.
#[derive(Debug)]
pub(crate) struct Grant {
    /// Health token of this attempt (closes a half-open circuit it probed).
    pub token: Uuid,
    pub reserved: bool,
    pub counted: bool,
    /// The attempt holds the half-open probe of its circuit.
    pub probe: bool,
}

pub(crate) enum Preflight {
    Go(Grant),
    Skip(SkipReason),
}

/// The output tokens an attempt may use: the step cap, lowered by the
/// caller's hint.
pub(crate) fn max_tokens(step: &RouteStep, hint: u32) -> u32 {
    if hint > 0 {
        step.max_tokens.min(hint)
    } else {
        step.max_tokens
    }
}

impl Gateway {
    pub(crate) async fn preflight(
        &self,
        exec: &Execution,
        step: &RouteStep,
        attempt: u32,
        now: DateTime<Utc>,
    ) -> PortResult<Preflight> {
        let remaining = remaining_ms(exec.deadline_at, now);
        if !has_time_for(step, remaining) {
            return Ok(Preflight::Skip(SkipReason::Deadline));
        }
        if !exec.input.images.is_empty() && !step.allow_images {
            return Ok(Preflight::Skip(SkipReason::ImagesUnsupported));
        }

        let route = step.route;
        let token = Uuid::new_v4();
        let probe_ttl = attempt_timeout_ms(step, remaining) + 5_000;
        let health = self
            .ports
            .health
            .admit(route.health_target(), token, probe_ttl, now)
            .await?;
        match health {
            HealthAdmission::NotConfigured | HealthAdmission::Blocked => {
                return Ok(Preflight::Skip(SkipReason::Outage));
            }
            _ => {}
        }
        let mut grant = Grant {
            token,
            reserved: false,
            counted: false,
            probe: health == HealthAdmission::Probe,
        };

        let skip = self.reserve(exec, step, attempt, now, &mut grant).await;
        let skip = match skip {
            Ok(skip) => skip,
            Err(error) => {
                self.undo_grant(exec, route, attempt, &grant).await;
                return Err(error);
            }
        };
        if let Some(reason) = skip {
            self.undo_grant(exec, route, attempt, &grant).await;
            return Ok(Preflight::Skip(reason));
        }
        Ok(Preflight::Go(grant))
    }

    /// Budget and daily counter, in this order: a quota slot is claimed only
    /// for an attempt the budget let through.
    async fn reserve(
        &self,
        exec: &Execution,
        step: &RouteStep,
        attempt: u32,
        now: DateTime<Utc>,
        grant: &mut Grant,
    ) -> PortResult<Option<SkipReason>> {
        let route = step.route;
        if let Some(provider) = route.budget_provider() {
            let config = self.config();
            let price = config
                .price_for(route.price_provider(), &step.model)
                .unwrap_or_else(fallback_price);
            let estimate = estimate_micro_usd(
                &price,
                exec.input.estimated_input_tokens(),
                max_tokens(step, exec.input.max_output_tokens),
            );
            let reservation = Reservation {
                request_id: exec.request_id,
                attempt,
                provider,
                operation: exec.rule.operation.clone(),
                channel: exec.rule.channel.clone(),
                est_micro_usd: estimate,
                // Past the reconciler's start (deadline + 60 s) by a full hold,
                // so a crashed holder's attempt keeps counting until settled.
                expires_at: exec.deadline_at
                    + Duration::seconds(LEDGER_GRACE_SECS)
                    + self.reconcile_hold(),
            };
            match self.ports.budgets.reserve(&reservation, now).await? {
                BudgetDecision::Reserved => grant.reserved = true,
                BudgetDecision::Denied {
                    scope_kind,
                    scope_key,
                } => {
                    tracing::info!(
                        request_id = %exec.request_id,
                        route = %route,
                        scope_kind,
                        scope_key,
                        estimate,
                        "budget has no room for the attempt"
                    );
                    return Ok(Some(SkipReason::Budget));
                }
            }
        }

        if let Some(limit) = exec
            .rule
            .daily_limit_for(route, exec.meta.daily_subject_limit_override)
        {
            // The counter belongs to the request's primary subject (the
            // first of the sorted `subject_ids`); a request about several
            // subjects spends one reply of the first one only.
            let key = exec.rule.daily_counter_key(route);
            let claimed = match exec.meta.first_subject() {
                Some(subject) => {
                    self.ports
                        .counters
                        .claim(exec.request_id, &key, subject, now.date_naive(), limit)
                        .await?
                }
                None => false,
            };
            if !claimed {
                // Counted once per run, route and reason (`note_skip`).
                return Ok(Some(SkipReason::DailyLimit));
            }
            grant.counted = true;
        }

        Ok(None)
    }

    /// Gives back what a preflight took for an attempt that never called
    /// the provider (skipped, or its start was refused). Best effort: a
    /// leftover reservation of an attempt that never started expires, a
    /// leftover claim is released by retention.
    pub(crate) async fn undo_grant(
        &self,
        exec: &Execution,
        route: Route,
        attempt: u32,
        grant: &Grant,
    ) {
        if grant.reserved
            && let Err(error) = self.ports.budgets.release(exec.request_id, attempt).await
        {
            tracing::warn!(%error, "releasing a reservation failed");
        }
        if grant.counted
            && let Err(error) = self.ports.counters.settle(exec.request_id, false).await
        {
            tracing::warn!(%error, "releasing a daily counter claim failed");
        }
        if grant.probe
            && let Err(error) = self
                .ports
                .health
                .release_probe(route.health_target(), grant.token)
                .await
        {
            tracing::warn!(%error, "releasing a circuit probe failed");
        }
    }

    /// Settles a finished attempt: spend, counter and circuit. Best effort
    /// (`bookkeeping`): a failed write is logged and counted, never fails
    /// the request. A missed release keeps counting the estimate until the
    /// reservation expires (or the sweep drops it, its ledger row being
    /// there); a missed counter settle leaves the claim held until retention;
    /// a missed circuit update loses one data point.
    ///
    /// `ledgered` says the attempt's usage row was written: its cost now
    /// counts in `ai.spend_totals`, so the reservation is released at once.
    /// Without a row a called attempt keeps its reservation (at the provider's
    /// reported cost when there is one) until the reconciler writes an
    /// estimated row.
    pub(crate) async fn settle_attempt(
        &self,
        exec: &Execution,
        route: Route,
        attempt: u32,
        grant: &Grant,
        outcome: Settlement<'_>,
        ledgered: bool,
    ) {
        let now = Utc::now();
        let target = route.health_target();
        if grant.reserved {
            let (called, cost) = match outcome {
                Settlement::Success { cost } => (true, cost),
                Settlement::Failure(failure) => (failure.provider_called, failure.cost_micro_usd),
            };
            let written = if called && !ledgered {
                let until = exec.deadline_at.max(now)
                    + Duration::seconds(LEDGER_GRACE_SECS)
                    + self.reconcile_hold();
                self.ports
                    .budgets
                    .hold_for_reconcile(exec.request_id, attempt, until, cost)
                    .await
            } else {
                self.ports.budgets.release(exec.request_id, attempt).await
            };
            self.best_effort("reservation", written);
        }
        let success = matches!(outcome, Settlement::Success { .. });
        if grant.counted {
            let settled = self.ports.counters.settle(exec.request_id, success).await;
            self.best_effort("counter", settled);
        }
        let transition = match outcome {
            Settlement::Success { .. } => {
                self.ports.health.record_success(target, grant.token).await
            }
            // Refused before any provider call (a request refusal, no
            // provider bound): it says nothing about the provider's health,
            // so it counts no circuit failure; a probe it held is freed for
            // the next call.
            Settlement::Failure(failure) if !failure.provider_called => {
                if grant.probe {
                    self.ports
                        .health
                        .release_probe(target, grant.token)
                        .await
                        .map(|()| None)
                } else {
                    Ok(None)
                }
            }
            Settlement::Failure(failure) => {
                self.ports
                    .health
                    .record_failure(
                        target,
                        failure.class,
                        failure.retry_after_ms,
                        grant.token,
                        now,
                    )
                    .await
            }
        };
        if let Some(Some((from, to))) = self.best_effort("health", transition) {
            self.ports.telemetry.circuit_transition(target, from, to);
        }
    }

    pub(crate) fn reconcile_hold(&self) -> Duration {
        Duration::from_std(self.settings.reconcile_hold).unwrap_or(Duration::minutes(15))
    }
}

/// How an attempt ended, for its settlement.
#[derive(Clone, Copy)]
pub(crate) enum Settlement<'a> {
    Success { cost: Option<u64> },
    Failure(&'a ProviderFailure),
}

pub(crate) fn remaining_ms(deadline_at: DateTime<Utc>, now: DateTime<Utc>) -> u64 {
    (deadline_at - now).num_milliseconds().max(0) as u64
}
