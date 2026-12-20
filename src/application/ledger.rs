//! The usage ledger of an attempt: one row per attempt that may have cost
//! something, written right after the provider answered. The row's cost is
//! what feeds `ai.spend_totals` (a database trigger), so the budget sees the
//! real spend, not only reservations.
//!
//! An attempt with no answer (`lost`) writes nothing here: nobody knows what
//! it cost, so its reservation keeps counting until the reconciler writes an
//! estimated row (`sweep`).

use crate::domain::budget::{actual_cost_micro_usd, estimate_micro_usd, fallback_price};
use crate::domain::error_class::ErrorClass;

use super::executor::Execution;
use super::gateway::Gateway;
use super::ports::{AttemptCall, ProviderFailure, ProviderSuccess, UsageRecord};

/// What the provider returned for an attempt, as the ledger sees it.
pub(crate) enum UsageOutcome<'a> {
    /// A usable answer.
    Answered(&'a ProviderSuccess),
    /// An answer that was paid for but failed validation.
    Rejected(&'a ProviderSuccess, ErrorClass),
    /// The provider reported a failure.
    Failed(&'a ProviderFailure),
}

impl Gateway {
    /// Writes the attempt's ledger row; `true` when it is there (written now
    /// or earlier), `false` when there is none (a lost attempt, or the write
    /// failed after its retries).
    pub(crate) async fn record_usage(
        &self,
        exec: &Execution,
        call: &AttemptCall,
        outcome: UsageOutcome<'_>,
        latency_ms: u64,
    ) -> bool {
        let Some(record) = self.usage_record(exec, call, outcome, latency_ms) else {
            return false;
        };
        let written = self
            .retry_write("ledger", exec.deadline_at, || {
                self.ports.ledger.record_usage(&record)
            })
            .await;
        written.is_ok()
    }

    fn usage_record(
        &self,
        exec: &Execution,
        call: &AttemptCall,
        outcome: UsageOutcome<'_>,
        latency_ms: u64,
    ) -> Option<UsageRecord> {
        let step = &call.step;
        let route = step.route;
        let (success, error_class, failure_cost) = match outcome {
            UsageOutcome::Answered(success) => (Some(success), None, None),
            UsageOutcome::Rejected(success, class) => (Some(success), Some(class), None),
            UsageOutcome::Failed(failure) if !failure.answered || !failure.provider_called => {
                return None;
            }
            UsageOutcome::Failed(failure) => (None, Some(failure.class), failure.cost_micro_usd),
        };
        let model = success
            .map(|s| s.served_model.as_str())
            .filter(|m| !m.is_empty())
            .unwrap_or(&step.model)
            .to_owned();
        let usage = success.map(|s| s.usage.clone()).unwrap_or_default();
        let config = self.config();
        let (cost, basis, pricing_version) = if route.budget_provider().is_none() {
            (None, "free", None)
        } else {
            let price = config.price_for(route.price_provider(), &model);
            let reported = success
                .and_then(|s| s.cost_micro_usd)
                .or(failure_cost)
                .map(|cost| (cost, "billed"));
            let priced = || {
                let price = price.as_ref()?;
                actual_cost_micro_usd(price, &usage, step.cache_ttl == "1h")
                    .map(|cost| (cost, "billed"))
            };
            let estimated = || {
                let price = price.clone().unwrap_or_else(fallback_price);
                (
                    estimate_micro_usd(
                        &price,
                        exec.input.estimated_input_tokens(),
                        call.max_tokens,
                    ),
                    "estimated",
                )
            };
            let version = price.as_ref().map(|p| p.pricing_version.clone());
            match (success.is_some(), reported.or_else(priced)) {
                (_, Some((cost, basis))) => (Some(cost), basis, version),
                // A usable answer without usage or price: never free.
                (true, None) => {
                    let (cost, basis) = estimated();
                    (Some(cost), basis, version)
                }
                // An error the provider did not bill.
                (false, None) => (None, "free", None),
            }
        };
        Some(UsageRecord {
            request_id: call.request_id,
            attempt: call.attempt,
            operation: call.operation.clone(),
            channel: call.channel.clone(),
            route,
            provider: route.db_name().to_owned(),
            model,
            tenant_id: exec.meta.tenant_id,
            subject_id: exec.meta.first_subject(),
            fallback_reason: call.fallback_reason,
            outcome: if error_class.is_some() { "error" } else { "ok" },
            error_class,
            usage,
            cost_micro_usd: cost,
            cost_basis: basis,
            pricing_version,
            stop_reason: success.and_then(|s| s.stop_reason.clone()),
            latency_ms,
            queue_ms: call.queue_ms,
            prompt_version: exec.meta.prompt_version.clone(),
        })
    }
}
