//! Queries of the sweep: expired and abandoned requests, attempts without a
//! usage row (lost ones, and paid ones whose reservation is still held
//! because the row could not be written), retention.

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use sqlx::{AssertSqlSafe, Row};
use uuid::Uuid;

use crate::application::ports::{
    EstimatedLedgerRow, PortResult, ReconcileCursor, RequestRow, RetentionReport, SweepStore,
    UnledgeredAttempt,
};

use super::{PgStore, REQUEST_COLUMNS, request_row, route_of, storage};

/// Holders get this long past the deadline to write their own result, and
/// past an expired lease (by the database clock too) before their open
/// attempts are marked lost: a holder may hold a paid answer it is still
/// storing. Not below the lease TTL (30 s), like `take_lease`'s grace.
const DEADLINE_GRACE: &str = "30 seconds";

#[async_trait]
impl SweepStore for PgStore {
    async fn expired_open(&self, now: DateTime<Utc>, limit: i64) -> PortResult<Vec<RequestRow>> {
        let sql = format!(
            "SELECT {REQUEST_COLUMNS} FROM ai.requests \
             WHERE state IN ('queued', 'running') \
               AND deadline_at < $1 - interval '{DEADLINE_GRACE}' \
               AND (lease_until IS NULL OR lease_until < $1) \
             ORDER BY deadline_at LIMIT $2"
        );
        let rows = sqlx::query(AssertSqlSafe(sql))
            .bind(now)
            .bind(limit)
            .fetch_all(&self.pool)
            .await
            .map_err(storage)?;
        rows.iter().map(request_row).collect()
    }

    async fn abandoned_running(&self, now: DateTime<Utc>, limit: i64) -> PortResult<Vec<Uuid>> {
        let sql = format!(
            "SELECT DISTINCT r.id FROM ai.requests r \
             JOIN ai.request_attempts a ON a.request_id = r.id AND a.finished_at IS NULL \
             WHERE r.state = 'running' \
               AND (r.lease_until IS NULL \
                 OR r.lease_until < LEAST($1, now()) - interval '{DEADLINE_GRACE}') \
             LIMIT $2"
        );
        sqlx::query_scalar(AssertSqlSafe(sql))
            .bind(now)
            .bind(limit)
            .fetch_all(&self.pool)
            .await
            .map_err(storage)
    }

    async fn unledgered_attempts(
        &self,
        finished_before: DateTime<Utc>,
        after: Option<&ReconcileCursor>,
        limit: i64,
    ) -> PortResult<Vec<UnledgeredAttempt>> {
        // The unique index on the usage table answers the NOT EXISTS. An
        // attempt that still holds a reservation is found at any age: retention
        // keeps that reservation, so a reconcile that keeps failing is
        // retried every sweep instead of dropping out of the budget. Keyset
        // pages: rows that keep failing never hide the ones behind them.
        let sql = "SELECT a.request_id, a.attempt, a.finished_at, a.route, a.model, \
               a.fallback_reason, \
               r.operation, r.channel, r.meta->>'tenant_id' AS tenant, \
               r.subject_ids[1] AS subject, \
               (EXTRACT(EPOCH FROM (a.finished_at - a.started_at)) * 1000)::bigint AS duration_ms, \
               res.est_micro_usd, a.outcome \
             FROM ai.request_attempts a JOIN ai.requests r ON r.id = a.request_id \
             LEFT JOIN ai.spend_reservations res \
               ON res.request_id = a.request_id AND res.attempt = a.attempt \
             WHERE ((a.outcome IN ('ok', 'error', 'lost') AND res.request_id IS NOT NULL) \
                    OR (a.outcome = 'lost' AND a.started_at > $1 - interval '3 days')) \
               AND a.finished_at < $1 AND r.deadline_at < $1 \
               AND ($3::timestamptz IS NULL \
                    OR (a.finished_at, a.request_id, a.attempt) > ($3, $4, $5)) \
               AND NOT EXISTS (SELECT 1 FROM ai.usage_events e WHERE e.request_id = a.request_id \
                   AND e.attempt = a.attempt) \
             ORDER BY a.finished_at, a.request_id, a.attempt LIMIT $2";
        let rows = sqlx::query(sql)
            .bind(finished_before)
            .bind(limit)
            .bind(after.map(|c| c.finished_at))
            .bind(after.map(|c| c.request_id))
            .bind(after.map(|c| c.attempt as i16))
            .fetch_all(&self.pool)
            .await
            .map_err(storage)?;
        rows.iter()
            .map(|row| {
                let route: String = row.try_get("route").map_err(storage)?;
                let tenant: Option<String> = row.try_get("tenant").map_err(storage)?;
                Ok(UnledgeredAttempt {
                    request_id: row.try_get("request_id").map_err(storage)?,
                    attempt: row.try_get::<i16, _>("attempt").map_err(storage)?.max(1) as u32,
                    finished_at: row.try_get("finished_at").map_err(storage)?,
                    route: route_of(&route)?,
                    model: row.try_get("model").map_err(storage)?,
                    fallback_reason: row.try_get("fallback_reason").map_err(storage)?,
                    operation: row.try_get("operation").map_err(storage)?,
                    channel: row.try_get("channel").map_err(storage)?,
                    tenant_id: tenant.as_deref().and_then(|t| t.parse().ok()),
                    subject_id: row.try_get("subject").map_err(storage)?,
                    duration_ms: row
                        .try_get::<i64, _>("duration_ms")
                        .map_err(storage)?
                        .max(0) as u64,
                    reserved_micro_usd: row
                        .try_get::<Option<i64>, _>("est_micro_usd")
                        .map_err(storage)?
                        .map(|v| v.max(0) as u64),
                    attempt_outcome: row.try_get("outcome").map_err(storage)?,
                })
            })
            .collect()
    }

    async fn drop_ledgered_reservations(&self) -> PortResult<u64> {
        Ok(sqlx::query(
            "DELETE FROM ai.spend_reservations r WHERE EXISTS (SELECT 1 FROM ai.usage_events e \
               WHERE e.request_id = r.request_id AND e.attempt = r.attempt)",
        )
        .execute(&self.pool)
        .await
        .map_err(storage)?
        .rows_affected())
    }

    async fn insert_estimated_row(&self, row: &EstimatedLedgerRow) -> PortResult<bool> {
        let attempt = &row.attempt;
        let route = attempt.route;
        let result = sqlx::query(
            "INSERT INTO ai.usage_events (request_id, attempt, operation, channel, route, \
               provider, model, tenant_id, subject_id, fallback_reason, outcome, error_class, \
               usage_reported, cost_micro_usd, cost_basis, pricing_version, latency_ms) \
             VALUES ($1, $2, $3, $4, $5, $5, $6, $7, $8, $9, $10, $11, false, $12, $13, $14, $15) \
             ON CONFLICT (request_id, attempt) DO NOTHING",
        )
        .bind(attempt.request_id)
        .bind(attempt.attempt as i16)
        .bind(&attempt.operation)
        .bind(&attempt.channel)
        .bind(route.db_name())
        .bind(&attempt.model)
        .bind(attempt.tenant_id)
        .bind(attempt.subject_id)
        .bind(attempt.fallback_reason.as_deref())
        .bind(usage_outcome(&attempt.attempt_outcome))
        .bind(usage_failure_reason(&attempt.attempt_outcome))
        .bind(
            row.cost_micro_usd
                .map(|c| i64::try_from(c).unwrap_or(i64::MAX)),
        )
        .bind(if row.cost_micro_usd.is_some() {
            "estimated"
        } else {
            "free"
        })
        .bind(row.pricing_version.as_deref())
        .bind(i32::try_from(attempt.duration_ms).unwrap_or(i32::MAX))
        .execute(&self.pool)
        .await
        .map_err(storage)?;
        Ok(result.rows_affected() == 1)
    }

    async fn retention(&self, now: DateTime<Utc>) -> PortResult<RetentionReport> {
        let purged = sqlx::query(
            "UPDATE ai.request_results res SET answer = NULL, answer_text = NULL, purged_at = $1 \
             FROM ai.requests r WHERE r.id = res.request_id AND res.purged_at IS NULL AND ( \
               (r.mode = 'async' AND res.completed_at < $1 - interval '48 hours') OR \
               (r.mode = 'sync' AND res.completed_at < $1 - interval '1 hour'))",
        )
        .bind(now)
        .execute(&self.pool)
        .await
        .map_err(storage)?
        .rows_affected();
        let deleted = sqlx::query(
            "DELETE FROM ai.requests WHERE id IN ( \
               SELECT id FROM ai.requests WHERE admitted_at < $1 - interval '30 days' \
                 AND state IN ('completed', 'failed', 'cancelled') LIMIT 5000)",
        )
        .bind(now)
        .execute(&self.pool)
        .await
        .map_err(storage)?
        .rows_affected();
        let mut housekeeping = 0;
        for sql in [
            "DELETE FROM ai.sticky_routes WHERE expires_at < $1",
            // Only reservations of attempts that never started. A started
            // attempt's reservation stays until its ledger row lands
            // (`drop_ledgered_reservations`) or the reconciler writes the
            // estimated row and releases it: its spend must not leave the
            // budget unbilled.
            "DELETE FROM ai.spend_reservations s WHERE s.expires_at < $1 - interval '1 hour' \
             AND NOT EXISTS (SELECT 1 FROM ai.request_attempts a \
               WHERE a.request_id = s.request_id AND a.attempt = s.attempt)",
            "DELETE FROM ai.daily_counters WHERE day < ($1 AT TIME ZONE 'UTC')::date - 40",
        ] {
            housekeeping += sqlx::query(sql)
                .bind(now)
                .execute(&self.pool)
                .await
                .map_err(storage)?
                .rows_affected();
        }
        Ok(RetentionReport {
            answers_purged: purged,
            requests_deleted: deleted,
            housekeeping_rows: housekeeping,
        })
    }
}

/// The usage outcome of an estimated row: an `ok` attempt stays `ok`, a lost
/// one is `lost`, the rest are errors.
fn usage_outcome(attempt_outcome: &str) -> &'static str {
    match attempt_outcome {
        "ok" => "ok",
        "lost" => "lost",
        _ => "error",
    }
}

/// Estimated rows carry no provider error class; `internal` marks them.
fn usage_failure_reason(attempt_outcome: &str) -> Option<&'static str> {
    (attempt_outcome != "ok").then_some("internal")
}
