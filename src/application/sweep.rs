//! The recovery sweep, the reconciler of lost attempts and retention. Every
//! step is idempotent, so any number of replicas may run it.

use chrono::{DateTime, Duration, Utc};

use crate::domain::budget::{estimate_micro_usd, fallback_price};

use super::gateway::Gateway;
use super::ports::{EstimatedLedgerRow, Fence, PortResult, ReconcileCursor, UnledgeredAttempt};

/// An attempt without a ledger row this long after it ended gets an
/// estimated row.
pub const LEDGER_GRACE_SECS: i64 = 60;
const BATCH: i64 = 200;
/// Pages of unledgered attempts one sweep walks (`BATCH` rows each).
const RECONCILE_PAGES: usize = 10;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SweepReport {
    pub expired: u64,
    pub abandoned: u64,
    pub estimated_rows: u64,
    /// Reservations whose ledger row is there.
    pub reservations_dropped: u64,
    pub answers_purged: u64,
    pub requests_deleted: u64,
}

impl Gateway {
    pub async fn sweep_once(&self, now: DateTime<Utc>) -> PortResult<SweepReport> {
        let mut report = SweepReport::default();

        // One bad row is logged and skipped, never stops the batch.
        for row in self.ports.sweep.expired_open(now, BATCH).await? {
            match self
                .complete_row(&row, &Gateway::timeout_result(), Fence::Free)
                .await
            {
                Ok(true) => report.expired += 1,
                Ok(false) => {}
                Err(error) => {
                    tracing::warn!(request_id = %row.id, %error, "expiring a request failed")
                }
            }
        }

        for id in self.ports.sweep.abandoned_running(now, BATCH).await? {
            match self
                .ports
                .requests
                .mark_unfinished_lost(id, Fence::Free)
                .await
            {
                Ok(lost) => report.abandoned += lost.len() as u64,
                Err(error) => {
                    tracing::warn!(request_id = %id, %error, "marking lost attempts failed")
                }
            }
        }

        report.estimated_rows = self.reconcile(now).await?;
        report.reservations_dropped = self.ports.sweep.drop_ledgered_reservations().await?;

        let retention = self.ports.sweep.retention(now).await?;
        report.answers_purged = retention.answers_purged;
        report.requests_deleted = retention.requests_deleted;

        tracing::info!(
            expired = report.expired,
            abandoned = report.abandoned,
            estimated_rows = report.estimated_rows,
            reservations_dropped = report.reservations_dropped,
            answers_purged = report.answers_purged,
            requests_deleted = report.requests_deleted,
            "sweep done"
        );
        Ok(report)
    }

    /// Writes an estimated ledger row for every attempt nobody recorded: lost
    /// attempts, and paid attempts that ended (ok or error) whose ledger row
    /// could not be written (their reservation is still held). So the budget
    /// never under-reads.
    pub async fn reconcile(&self, now: DateTime<Utc>) -> PortResult<u64> {
        self.reconcile_pages(now, BATCH, RECONCILE_PAGES).await
    }

    /// Walks up to `pages` keyset pages of `batch` rows, so attempts whose
    /// estimated row keeps failing (they stay in the result) never block the
    /// newer ones behind them; each sweep starts again from the oldest.
    pub async fn reconcile_pages(
        &self,
        now: DateTime<Utc>,
        batch: i64,
        pages: usize,
    ) -> PortResult<u64> {
        let finished_before = now - Duration::seconds(LEDGER_GRACE_SECS);
        let mut written = 0;
        let mut cursor: Option<ReconcileCursor> = None;
        for _ in 0..pages {
            let attempts = match self
                .ports
                .sweep
                .unledgered_attempts(finished_before, cursor.as_ref(), batch)
                .await
            {
                Ok(attempts) => attempts,
                Err(error) => {
                    self.ports.telemetry.reconcile_failed("list");
                    return Err(error);
                }
            };
            let full = attempts.len() as i64 >= batch;
            cursor = attempts.last().map(ReconcileCursor::after);
            for attempt in attempts {
                let id = attempt.request_id;
                match self.reconcile_one(attempt).await {
                    Ok(true) => written += 1,
                    Ok(false) => {}
                    Err(error) => {
                        // The reservation stays (retention keeps it, the
                        // budget keeps counting it) and the next sweep
                        // retries.
                        self.ports.telemetry.reconcile_failed("attempt");
                        tracing::warn!(request_id = %id, %error, "reconciling an attempt failed")
                    }
                }
            }
            if !full {
                return Ok(written);
            }
        }
        tracing::warn!(
            pages,
            batch,
            "reconcile stopped at its page limit; the rest waits for the next sweep"
        );
        Ok(written)
    }

    async fn reconcile_one(&self, attempt: UnledgeredAttempt) -> PortResult<bool> {
        let config = self.config();
        let route = attempt.route;
        let price = config
            .price_for(route.price_provider(), &attempt.model)
            .unwrap_or_else(fallback_price);
        let cost = match (route.budget_provider(), attempt.reserved_micro_usd) {
            (None, _) => None,
            // The provider's reported cost, else the preflight estimate.
            (Some(_), Some(reserved)) => Some(reserved),
            // The reservation is gone: estimate again with the step cap.
            (Some(_), None) => {
                let max_tokens = config
                    .rule(&attempt.operation)
                    .and_then(|rule| {
                        rule.steps
                            .iter()
                            .find(|s| s.route == route)
                            .map(|s| s.max_tokens)
                    })
                    .unwrap_or(16_000);
                Some(estimate_micro_usd(&price, 0, max_tokens))
            }
        };
        let row = EstimatedLedgerRow {
            pricing_version: cost.map(|_| price.pricing_version),
            cost_micro_usd: cost,
            attempt,
        };
        let inserted = self.ports.sweep.insert_estimated_row(&row).await?;
        if inserted {
            self.ports.telemetry.estimated_ledger_row(route);
        }
        self.ports
            .budgets
            .release(row.attempt.request_id, row.attempt.attempt)
            .await?;
        Ok(inserted)
    }

    /// Budget and circuit gauges (every minute).
    pub async fn refresh_gauges(&self, now: DateTime<Utc>) -> PortResult<()> {
        for gauge in self.ports.budgets.gauges(now).await? {
            self.ports.telemetry.budget(&gauge);
        }
        for (target, state) in self.ports.health.states().await? {
            self.ports.telemetry.circuit_state(&target, state);
        }
        Ok(())
    }
}
