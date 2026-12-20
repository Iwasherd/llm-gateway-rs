//! Spend reservations (`ai.spend_reservations` against `ai.budgets` and
//! `ai.spend_totals`) and per-subject daily counters (`ai.daily_counters`,
//! `ai.daily_counter_claims`).
//!
//! Reservations of one provider are serialized by a transaction-scoped
//! advisory lock, so concurrent reservations never pass a cap: the only
//! overshoot left is a real cost above its estimate.

use async_trait::async_trait;
use chrono::{DateTime, NaiveDate, Utc};
use sqlx::{Postgres, Row, Transaction};
use uuid::Uuid;

use crate::application::ports::{
    BudgetDecision, BudgetGauge, BudgetStore, CounterStore, PortResult, Reservation,
};
use crate::domain::budget::{Period, ScopeUsage, blocking_scope, period_start};

use super::{PgStore, storage};

/// Advisory lock key space of the budget reservations (`hashtext` of this
/// prefix and the provider).
const LOCK_PREFIX: &str = "llm-gateway.budget:";

/// Budget rows that apply to `(provider, channel)`: the global row and the
/// channel row, or the remainder row when the channel has none.
const SCOPES_SQL: &str = "SELECT b.scope_kind, b.scope_key, b.period, b.cap_micro_usd \
    FROM ai.budgets b, (SELECT ai.budget_scope_key($1, $2) AS key) s \
    WHERE b.provider = $1 AND (b.scope_kind = 'global' OR \
      (b.scope_key = s.key AND b.scope_kind = CASE WHEN s.key = 'other' THEN 'remainder' ELSE 'channel' END))";

#[allow(clippy::too_many_arguments)]
async fn scope_usage(
    tx: &mut Transaction<'_, Postgres>,
    provider: &str,
    kind: &str,
    key: &str,
    since: NaiveDate,
    cap: i64,
    now: DateTime<Utc>,
) -> PortResult<ScopeUsage> {
    // Reservations first, then the spend. A ledger row that commits in
    // between (the usage insert and its `spend_totals` trigger are one
    // transaction) then counts twice for this one read, which only errs on
    // the safe side; the other order could miss it in both reads.
    //
    // A reservation whose attempt already has its ledger row counts through
    // `ai.spend_totals`; counting it here too would read the spend twice. A
    // started attempt without a ledger row keeps counting after its
    // reservation expired: its spend is unknown until the reconciler writes
    // the estimated row (retention keeps such reservations).
    //
    // Reservations are deliberately not filtered by period: one held across
    // a rollover keeps counting against the new period until its usage row
    // or its estimated row exists. That over-counts for a short while and
    // never lets spend escape a cap (the safe side for money); the spend
    // side below is what resets with the period.
    let reserved: i64 = sqlx::query_scalar(
        "SELECT COALESCE(sum(est_micro_usd), 0)::bigint FROM ai.spend_reservations r \
         WHERE r.provider = $1 \
           AND ($2 = 'global' OR ai.budget_scope_key(r.provider, r.channel) = $3) \
           AND (r.expires_at > $4 OR EXISTS (SELECT 1 FROM ai.request_attempts a \
               WHERE a.request_id = r.request_id AND a.attempt = r.attempt)) \
           AND NOT EXISTS (SELECT 1 FROM ai.usage_events e WHERE e.request_id = r.request_id \
               AND e.attempt = r.attempt)",
    )
    .bind(provider)
    .bind(kind)
    .bind(key)
    .bind(now)
    .fetch_one(&mut **tx)
    .await
    .map_err(storage)?;
    let spent: i64 = sqlx::query_scalar(
        "SELECT COALESCE(sum(spent_micro_usd), 0)::bigint FROM ai.spend_totals \
         WHERE provider = $1 AND scope_kind = $2 AND scope_key = $3 AND period_start >= $4",
    )
    .bind(provider)
    .bind(kind)
    .bind(key)
    .bind(since)
    .fetch_one(&mut **tx)
    .await
    .map_err(storage)?;
    Ok(ScopeUsage {
        scope_kind: kind.to_owned(),
        scope_key: key.to_owned(),
        cap_micro_usd: cap,
        spent_micro_usd: spent,
        reserved_micro_usd: reserved,
    })
}

async fn scopes(
    tx: &mut Transaction<'_, Postgres>,
    provider: &str,
    channel: &str,
    now: DateTime<Utc>,
) -> PortResult<Vec<ScopeUsage>> {
    let rows = sqlx::query(SCOPES_SQL)
        .bind(provider)
        .bind(channel)
        .fetch_all(&mut **tx)
        .await
        .map_err(storage)?;
    let mut usages = Vec::with_capacity(rows.len());
    for row in rows {
        let kind: String = row.try_get("scope_kind").map_err(storage)?;
        let key: String = row.try_get("scope_key").map_err(storage)?;
        let period: String = row.try_get("period").map_err(storage)?;
        let cap: i64 = row.try_get("cap_micro_usd").map_err(storage)?;
        let since = period_start(Period::from_db_name(&period).unwrap_or(Period::Month), now);
        usages.push(scope_usage(tx, provider, &kind, &key, since, cap, now).await?);
    }
    Ok(usages)
}

#[async_trait]
impl BudgetStore for PgStore {
    async fn reserve(
        &self,
        reservation: &Reservation,
        now: DateTime<Utc>,
    ) -> PortResult<BudgetDecision> {
        let provider = reservation.provider.db_name();
        let mut tx = self.pool.begin().await.map_err(storage)?;
        sqlx::query("SELECT pg_advisory_xact_lock(hashtext($1))")
            .bind(format!("{LOCK_PREFIX}{provider}"))
            .execute(&mut *tx)
            .await
            .map_err(storage)?;
        let usages = scopes(&mut tx, provider, &reservation.channel, now).await?;
        if let Some(blocking) = blocking_scope(&usages, reservation.est_micro_usd) {
            let decision = BudgetDecision::Denied {
                scope_kind: blocking.scope_kind.clone(),
                scope_key: blocking.scope_key.clone(),
            };
            tx.rollback().await.map_err(storage)?;
            return Ok(decision);
        }
        sqlx::query(
            "INSERT INTO ai.spend_reservations (request_id, attempt, provider, period_start, \
             operation, channel, est_micro_usd, expires_at) VALUES ($1, $2, $3, $4, $5, $6, $7, $8) \
             ON CONFLICT (request_id, attempt) DO NOTHING",
        )
        .bind(reservation.request_id)
        .bind(reservation.attempt as i16)
        .bind(provider)
        .bind(now.date_naive())
        .bind(&reservation.operation)
        .bind(&reservation.channel)
        .bind(i64::try_from(reservation.est_micro_usd).unwrap_or(i64::MAX))
        .bind(reservation.expires_at)
        .execute(&mut *tx)
        .await
        .map_err(storage)?;
        tx.commit().await.map_err(storage)?;
        Ok(BudgetDecision::Reserved)
    }

    async fn release(&self, request_id: Uuid, attempt: u32) -> PortResult<()> {
        sqlx::query("DELETE FROM ai.spend_reservations WHERE request_id = $1 AND attempt = $2")
            .bind(request_id)
            .bind(attempt as i16)
            .execute(&self.pool)
            .await
            .map_err(storage)?;
        Ok(())
    }

    async fn hold_for_reconcile(
        &self,
        request_id: Uuid,
        attempt: u32,
        until: DateTime<Utc>,
        cost: Option<u64>,
    ) -> PortResult<()> {
        sqlx::query(
            "UPDATE ai.spend_reservations SET expires_at = GREATEST(expires_at, $3), \
             est_micro_usd = COALESCE($4, est_micro_usd) \
             WHERE request_id = $1 AND attempt = $2",
        )
        .bind(request_id)
        .bind(attempt as i16)
        .bind(until)
        .bind(cost.map(|c| i64::try_from(c).unwrap_or(i64::MAX)))
        .execute(&self.pool)
        .await
        .map_err(storage)?;
        Ok(())
    }

    async fn gauges(&self, now: DateTime<Utc>) -> PortResult<Vec<BudgetGauge>> {
        let mut tx = self.pool.begin().await.map_err(storage)?;
        let rows = sqlx::query(
            "SELECT provider, scope_kind, scope_key, period, cap_micro_usd FROM ai.budgets",
        )
        .fetch_all(&mut *tx)
        .await
        .map_err(storage)?;
        let mut gauges = Vec::with_capacity(rows.len());
        for row in rows {
            let provider: String = row.try_get("provider").map_err(storage)?;
            let kind: String = row.try_get("scope_kind").map_err(storage)?;
            let key: String = row.try_get("scope_key").map_err(storage)?;
            let period: String = row.try_get("period").map_err(storage)?;
            let cap: i64 = row.try_get("cap_micro_usd").map_err(storage)?;
            let since = period_start(Period::from_db_name(&period).unwrap_or(Period::Month), now);
            let usage = scope_usage(&mut tx, &provider, &kind, &key, since, cap, now).await?;
            gauges.push(BudgetGauge { provider, usage });
        }
        tx.commit().await.map_err(storage)?;
        Ok(gauges)
    }
}

/// Releases the request's held counter claim and gives its slot back.
pub(super) async fn release_claim(
    tx: &mut Transaction<'_, Postgres>,
    request_id: Uuid,
) -> PortResult<()> {
    sqlx::query(
        "WITH released AS ( \
           UPDATE ai.daily_counter_claims SET state = 'released', updated_at = now() \
           WHERE request_id = $1 AND state = 'held' \
           RETURNING counter_key, subject_id, day) \
         UPDATE ai.daily_counters c SET used = c.used - 1 FROM released r \
         WHERE c.counter_key = r.counter_key AND c.subject_id = r.subject_id \
           AND c.day = r.day AND c.used > 0",
    )
    .bind(request_id)
    .execute(&mut **tx)
    .await
    .map_err(storage)?;
    Ok(())
}

#[async_trait]
impl CounterStore for PgStore {
    async fn claim(
        &self,
        request_id: Uuid,
        key: &str,
        subject: Uuid,
        day: NaiveDate,
        limit: u32,
    ) -> PortResult<bool> {
        let mut tx = self.pool.begin().await.map_err(storage)?;
        let existing: Option<String> = sqlx::query_scalar(
            "SELECT state FROM ai.daily_counter_claims WHERE request_id = $1 FOR UPDATE",
        )
        .bind(request_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(storage)?;
        if matches!(existing.as_deref(), Some("held") | Some("used")) {
            tx.rollback().await.map_err(storage)?;
            return Ok(true);
        }
        sqlx::query(
            "INSERT INTO ai.daily_counters (counter_key, subject_id, day, used) \
             VALUES ($1, $2, $3, 0) ON CONFLICT DO NOTHING",
        )
        .bind(key)
        .bind(subject)
        .bind(day)
        .execute(&mut *tx)
        .await
        .map_err(storage)?;
        // Atomic: under READ COMMITTED a concurrent UPDATE re-checks
        // `used < limit` on the row version it waited for.
        let took = sqlx::query(
            "UPDATE ai.daily_counters SET used = used + 1 \
             WHERE counter_key = $1 AND subject_id = $2 AND day = $3 AND used < $4",
        )
        .bind(key)
        .bind(subject)
        .bind(day)
        .bind(i32::try_from(limit).unwrap_or(i32::MAX))
        .execute(&mut *tx)
        .await
        .map_err(storage)?;
        if took.rows_affected() == 0 {
            tx.rollback().await.map_err(storage)?;
            return Ok(false);
        }
        sqlx::query(
            "INSERT INTO ai.daily_counter_claims (request_id, counter_key, subject_id, day, state) \
             VALUES ($1, $2, $3, $4, 'held') \
             ON CONFLICT (request_id) DO UPDATE SET counter_key = EXCLUDED.counter_key, \
               subject_id = EXCLUDED.subject_id, day = EXCLUDED.day, \
               state = 'held', updated_at = now()",
        )
        .bind(request_id)
        .bind(key)
        .bind(subject)
        .bind(day)
        .execute(&mut *tx)
        .await
        .map_err(storage)?;
        tx.commit().await.map_err(storage)?;
        Ok(true)
    }

    async fn settle(&self, request_id: Uuid, used: bool) -> PortResult<()> {
        if used {
            sqlx::query(
                "UPDATE ai.daily_counter_claims SET state = 'used', updated_at = now() \
                 WHERE request_id = $1 AND state = 'held'",
            )
            .bind(request_id)
            .execute(&self.pool)
            .await
            .map_err(storage)?;
            return Ok(());
        }
        let mut tx = self.pool.begin().await.map_err(storage)?;
        release_claim(&mut tx, request_id).await?;
        tx.commit().await.map_err(storage)
    }
}
