//! `ai.requests`, `ai.request_attempts`, `ai.request_skips`,
//! `ai.request_results`, and the job row of an async request.

use std::time::Duration as StdDuration;

use async_trait::async_trait;
use serde_json::Value;
use sqlx::AssertSqlSafe;
use sqlx::{Row, types::Json};
use uuid::Uuid;

use crate::application::ports::{
    Answered, AttemptEnd, AttemptRow, Fence, LeaseRenewal, NewAttempt, NewRequest, PortResult,
    RequestRow, RequestStore, StoredResult,
};
use crate::domain::request::{
    FailureCause, FinalResult, Outcome, RequestState, Usage, error_class_db_name,
};
use crate::domain::route::{Route, SkipReason};

use super::{PgStore, REQUEST_COLUMNS, bad, request_row, route_of, storage};

#[async_trait]
impl RequestStore for PgStore {
    async fn insert(&self, request: &NewRequest) -> PortResult<Option<RequestRow>> {
        let meta = &request.meta;
        let sql = format!(
            "INSERT INTO ai.requests (id, caller, mode, operation, channel, priority, state, \
             input_hash, meta, subject_ids, sticky_key, deadline_at, lease_owner, lease_until) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, \
               now() + $14::bigint * interval '1 millisecond') \
             ON CONFLICT (id) DO NOTHING RETURNING {REQUEST_COLUMNS}"
        );
        // The job is stored in the same transaction: either both exist or
        // neither does.
        let mut tx = self.pool.begin().await.map_err(storage)?;
        let row = sqlx::query(AssertSqlSafe(sql))
            .bind(meta.request_id)
            .bind(&request.caller)
            .bind(request.mode.db_name())
            .bind(&meta.operation)
            .bind(&request.channel)
            .bind(request.priority.db_name())
            .bind(request.state.db_name())
            .bind(&request.input_hash)
            .bind(Json(meta))
            .bind(&meta.subject_ids)
            .bind(meta.sticky_key.as_deref())
            .bind(request.deadline_at)
            .bind(request.lease_owner.as_deref())
            .bind(request.lease_ttl.map(millis))
            .fetch_optional(&mut *tx)
            .await
            .map_err(storage)?;
        let Some(row) = row else {
            tx.rollback().await.map_err(storage)?;
            return Ok(None);
        };
        if let Some(job) = &request.job {
            super::queue::enqueue(&mut tx, job, request.deadline_at).await?;
        }
        tx.commit().await.map_err(storage)?;
        request_row(&row).map(Some)
    }

    async fn get(&self, id: Uuid) -> PortResult<Option<RequestRow>> {
        let sql = format!("SELECT {REQUEST_COLUMNS} FROM ai.requests WHERE id = $1");
        let row = sqlx::query(AssertSqlSafe(sql))
            .bind(id)
            .fetch_optional(&self.pool)
            .await
            .map_err(storage)?;
        row.as_ref().map(request_row).transpose()
    }

    async fn take_lease(
        &self,
        id: Uuid,
        owner: &str,
        ttl: StdDuration,
    ) -> PortResult<Option<RequestRow>> {
        let sql = format!(
            "UPDATE ai.requests SET state = 'running', lease_owner = $2, \
             lease_until = now() + $3::bigint * interval '1 millisecond', \
             version = version + 1 \
             WHERE id = $1 AND state IN ('queued', 'running') \
               AND (lease_until IS NULL OR lease_owner = $2 OR lease_until < now() - CASE \
                 WHEN EXISTS (SELECT 1 FROM ai.request_attempts a \
                   WHERE a.request_id = $1 \
                     AND (a.finished_at IS NULL OR a.outcome = 'ok')) \
                 THEN $3::bigint * interval '1 millisecond' ELSE interval '0' END) \
             RETURNING {REQUEST_COLUMNS}"
        );
        let row = sqlx::query(AssertSqlSafe(sql))
            .bind(id)
            .bind(owner)
            .bind(millis(ttl))
            .fetch_optional(&self.pool)
            .await
            .map_err(storage)?;
        row.as_ref().map(request_row).transpose()
    }

    async fn renew_lease(
        &self,
        id: Uuid,
        owner: &str,
        ttl: StdDuration,
    ) -> PortResult<LeaseRenewal> {
        let cancel: Option<bool> = sqlx::query_scalar(
            "UPDATE ai.requests SET lease_until = now() + $3::bigint * interval '1 millisecond' \
             WHERE id = $1 AND lease_owner = $2 AND state IN ('queued', 'running') \
             RETURNING cancel_requested",
        )
        .bind(id)
        .bind(owner)
        .bind(millis(ttl))
        .fetch_optional(&self.pool)
        .await
        .map_err(storage)?;
        Ok(LeaseRenewal {
            held: cancel.is_some(),
            cancel_requested: cancel.unwrap_or(false),
        })
    }

    async fn release_lease(&self, id: Uuid, owner: &str) -> PortResult<()> {
        sqlx::query(
            "UPDATE ai.requests SET lease_owner = NULL, lease_until = NULL \
             WHERE id = $1 AND lease_owner = $2 AND state IN ('queued', 'running')",
        )
        .bind(id)
        .bind(owner)
        .execute(&self.pool)
        .await
        .map_err(storage)?;
        Ok(())
    }

    async fn start_attempt(&self, attempt: &NewAttempt, owner: &str) -> PortResult<bool> {
        // The row lock orders this against a takeover (`take_lease`), so a
        // holder whose lease expired never starts a paid call next to the
        // new holder's.
        let started: Option<Uuid> = sqlx::query_scalar(
            "WITH lease AS ( \
               SELECT id FROM ai.requests \
               WHERE id = $1 AND lease_owner = $7 AND lease_until > now() \
                 AND state IN ('queued', 'running') \
               FOR UPDATE), \
             started AS ( \
               INSERT INTO ai.request_attempts (request_id, attempt, route, provider, model, fallback_reason) \
               SELECT $1, $2, $3, $4, $5, $6 FROM lease RETURNING request_id, attempt) \
             UPDATE ai.requests r SET attempts = GREATEST(r.attempts, started.attempt) \
             FROM started WHERE r.id = started.request_id RETURNING r.id",
        )
        .bind(attempt.request_id)
        .bind(attempt.attempt as i16)
        .bind(attempt.route.db_name())
        .bind(attempt.route.db_name())
        .bind(&attempt.model)
        .bind(attempt.fallback_reason.map(|r| r.db_name()))
        .bind(owner)
        .fetch_optional(&self.pool)
        .await
        .map_err(storage)?;
        Ok(started.is_some())
    }

    async fn finish_attempt(&self, id: Uuid, attempt: u32, end: &AttemptEnd) -> PortResult<()> {
        let (outcome, class, latency) = match end {
            AttemptEnd::Ok { latency_ms } => ("ok", None, Some(millis_i64(*latency_ms))),
            AttemptEnd::Error { class } => ("error", Some(error_class_db_name(*class)), None),
            AttemptEnd::Lost { class } => ("lost", Some(error_class_db_name(*class)), None),
        };
        sqlx::query(
            "UPDATE ai.request_attempts SET outcome = $3, error_class = $4, \
             finished_at = CASE WHEN $5::bigint IS NULL \
               THEN now() ELSE LEAST(now(), started_at + $5::bigint * interval '1 millisecond') END \
             WHERE request_id = $1 AND attempt = $2 AND finished_at IS NULL",
        )
        .bind(id)
        .bind(attempt as i16)
        .bind(outcome)
        .bind(class)
        .bind(latency)
        .execute(&self.pool)
        .await
        .map_err(storage)?;
        Ok(())
    }

    async fn record_skip(
        &self,
        id: Uuid,
        position: i16,
        route: Route,
        reason: SkipReason,
    ) -> PortResult<()> {
        sqlx::query(
            "INSERT INTO ai.request_skips (request_id, position, route, reason) \
             VALUES ($1, $2, $3, $4) ON CONFLICT (request_id, route) DO NOTHING",
        )
        .bind(id)
        .bind(position)
        .bind(route.db_name())
        .bind(reason.db_name())
        .execute(&self.pool)
        .await
        .map_err(storage)?;
        Ok(())
    }

    async fn attempts(&self, id: Uuid) -> PortResult<Vec<AttemptRow>> {
        let rows = sqlx::query(
            "SELECT attempt, route, provider, model, outcome, error_class, fallback_reason, \
             (EXTRACT(EPOCH FROM (COALESCE(finished_at, now()) - started_at)) * 1000)::bigint AS latency_ms \
             FROM ai.request_attempts WHERE request_id = $1 ORDER BY attempt",
        )
        .bind(id)
        .fetch_all(&self.pool)
        .await
        .map_err(storage)?;
        rows.iter()
            .map(|row| {
                let route: String = row.try_get("route").map_err(storage)?;
                let class: Option<String> = row.try_get("error_class").map_err(storage)?;
                Ok(AttemptRow {
                    attempt: row.try_get::<i16, _>("attempt").map_err(storage)?.max(0) as u32,
                    route: route_of(&route)?,
                    provider: row.try_get("provider").map_err(storage)?,
                    model: row.try_get("model").map_err(storage)?,
                    outcome: row.try_get("outcome").map_err(storage)?,
                    error_class: class.as_deref().and_then(|c| {
                        match FailureCause::from_db_name(c) {
                            Some(FailureCause::Class(class)) => Some(class),
                            _ => None,
                        }
                    }),
                    fallback_reason: row.try_get("fallback_reason").map_err(storage)?,
                    latency_ms: row.try_get::<i64, _>("latency_ms").map_err(storage)?.max(0) as u64,
                })
            })
            .collect()
    }

    async fn mark_unfinished_lost(&self, id: Uuid, fence: Fence<'_>) -> PortResult<Vec<u32>> {
        let mut tx = self.pool.begin().await.map_err(storage)?;
        // The fence covers every write below, the claim release included: a
        // caller without the lease never touches a live holder's request.
        let sql = format!(
            "SELECT 1 FROM ai.requests r WHERE r.id = $1 AND {} FOR UPDATE",
            fence_condition("r", fence)
        );
        let held: Option<i32> = sqlx::query_scalar(AssertSqlSafe(sql))
            .bind(id)
            .bind(fence_owner(fence))
            .fetch_optional(&mut *tx)
            .await
            .map_err(storage)?;
        if held.is_none() {
            tx.rollback().await.map_err(storage)?;
            return Ok(Vec::new());
        }
        let lost: Vec<i16> = sqlx::query_scalar(
            "UPDATE ai.request_attempts SET finished_at = now(), outcome = 'lost' \
             WHERE request_id = $1 AND finished_at IS NULL RETURNING attempt",
        )
        .bind(id)
        .fetch_all(&mut *tx)
        .await
        .map_err(storage)?;
        if !lost.is_empty() {
            // The spend of a lost attempt is unknown: its reservation keeps
            // counting until the reconciler (which starts at deadline + 60 s)
            // writes the estimated row.
            sqlx::query(
                "UPDATE ai.spend_reservations s \
                 SET expires_at = GREATEST(s.expires_at, \
                   GREATEST(now(), r.deadline_at) + interval '16 minutes') \
                 FROM ai.requests r \
                 WHERE r.id = s.request_id AND s.request_id = $1 AND s.attempt = ANY($2)",
            )
            .bind(id)
            .bind(&lost)
            .execute(&mut *tx)
            .await
            .map_err(storage)?;
        }
        super::budget::release_claim(&mut tx, id).await?;
        tx.commit().await.map_err(storage)?;
        Ok(lost.into_iter().map(|a| a.max(0) as u32).collect())
    }

    async fn finish(
        &self,
        id: Uuid,
        result: &FinalResult,
        answered: Option<&Answered>,
        fence: Fence<'_>,
    ) -> PortResult<bool> {
        let mut tx = self.pool.begin().await.map_err(storage)?;
        let sql = format!(
            "UPDATE ai.requests SET state = $3, lease_owner = NULL, lease_until = NULL, \
             version = version + 1 WHERE id = $1 AND state IN ('queued', 'running') AND {}",
            fence_condition("ai.requests", fence)
        );
        let updated = sqlx::query(AssertSqlSafe(sql))
            .bind(id)
            .bind(fence_owner(fence))
            .bind(result.outcome.final_state().db_name())
            .execute(&mut *tx)
            .await
            .map_err(storage)?;
        if updated.rows_affected() == 0 {
            tx.rollback().await.map_err(storage)?;
            return Ok(false);
        }
        if result.outcome == Outcome::Completed {
            // The attempt that answered, when its own `finish_attempt` write
            // failed: closed with the result (and its account and latency),
            // so a later run never takes the request over and pays for it
            // again. Without `answered`, the last open attempt: under a held
            // lease that is the holder's (a takeover marked any earlier
            // holder's attempts lost).
            sqlx::query(
                "UPDATE ai.request_attempts SET outcome = 'ok', \
                 finished_at = CASE WHEN $3::bigint IS NULL \
                   THEN now() ELSE LEAST(now(), started_at + $3::bigint * interval '1 millisecond') END \
                 WHERE request_id = $1 AND finished_at IS NULL \
                   AND attempt = COALESCE($2::smallint, \
                     (SELECT max(attempt) FROM ai.request_attempts WHERE request_id = $1))",
            )
            .bind(id)
            .bind(answered.map(|a| a.attempt as i16))
            .bind(answered.map(|a| millis_i64(a.latency_ms)))
            .execute(&mut *tx)
            .await
            .map_err(storage)?;
        }
        let (answer, answer_text) = match (&result.answer_text, result.answer_is_json) {
            (Some(text), true) => (serde_json::from_str::<Value>(text).ok(), None),
            (Some(text), false) => (None, Some(text.as_str())),
            (None, _) => (None, None),
        };
        sqlx::query(
            "INSERT INTO ai.request_results (request_id, outcome, answer, answer_text, route, \
             provider, model, usage, error_class, error_message) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10) ON CONFLICT (request_id) DO NOTHING",
        )
        .bind(id)
        .bind(result.outcome.db_name())
        .bind(answer.map(Json))
        .bind(answer_text)
        .bind(result.route.map(|r| r.db_name()))
        .bind(result.provider.as_deref())
        .bind(result.model.as_deref())
        .bind(result.usage.as_ref().map(Json))
        .bind(result.failure.map(|f| f.db_name()))
        .bind(result.failure.map(|f| f.message()))
        .execute(&mut *tx)
        .await
        .map_err(storage)?;
        // Delivered only if the transaction commits: listeners (other
        // replicas, long-polling callers) wake up exactly when the result is
        // readable.
        sqlx::query("SELECT pg_notify('ai_result', $1)")
            .bind(id.to_string())
            .execute(&mut *tx)
            .await
            .map_err(storage)?;
        tx.commit().await.map_err(storage)?;
        Ok(true)
    }

    async fn result(&self, id: Uuid) -> PortResult<Option<StoredResult>> {
        let row = sqlx::query(
            "SELECT outcome, answer::text AS answer, answer_text, route, provider, model, usage, \
             error_class, purged_at IS NOT NULL AS purged \
             FROM ai.request_results WHERE request_id = $1",
        )
        .bind(id)
        .fetch_optional(&self.pool)
        .await
        .map_err(storage)?;
        let Some(row) = row else {
            return Ok(None);
        };
        let outcome: String = row.try_get("outcome").map_err(storage)?;
        let route: Option<String> = row.try_get("route").map_err(storage)?;
        let class: Option<String> = row.try_get("error_class").map_err(storage)?;
        let usage: Option<Json<Usage>> = row.try_get("usage").map_err(storage)?;
        let outcome = Outcome::from_db_name(&outcome).ok_or_else(|| bad("outcome", &outcome))?;
        let purged: bool = row.try_get("purged").map_err(storage)?;
        if purged && outcome == Outcome::Completed {
            // The answer is gone: a replay must not look like an empty
            // success.
            return Ok(Some(StoredResult {
                outcome: Outcome::Failed,
                answer_json: None,
                answer_text: None,
                route: route.as_deref().map(route_of).transpose()?,
                provider: row.try_get("provider").map_err(storage)?,
                model: row.try_get("model").map_err(storage)?,
                usage: None,
                failure: Some(FailureCause::ResultPurged),
            }));
        }
        Ok(Some(StoredResult {
            outcome,
            answer_json: row.try_get("answer").map_err(storage)?,
            answer_text: row.try_get("answer_text").map_err(storage)?,
            route: route.as_deref().map(route_of).transpose()?,
            provider: row.try_get("provider").map_err(storage)?,
            model: row.try_get("model").map_err(storage)?,
            usage: usage.map(|Json(u)| u),
            failure: class.as_deref().and_then(FailureCause::from_db_name),
        }))
    }

    async fn request_cancel(&self, id: Uuid) -> PortResult<Option<RequestState>> {
        let state: Option<String> = sqlx::query_scalar(
            "WITH flagged AS ( \
               UPDATE ai.requests SET cancel_requested = true, version = version + 1 \
               WHERE id = $1 AND state IN ('queued', 'running') RETURNING state) \
             SELECT state FROM flagged UNION ALL \
             SELECT state FROM ai.requests WHERE id = $1 AND NOT EXISTS (SELECT 1 FROM flagged)",
        )
        .bind(id)
        .fetch_optional(&self.pool)
        .await
        .map_err(storage)?;
        state
            .map(|s| RequestState::from_db_name(&s).ok_or_else(|| bad("state", &s)))
            .transpose()
    }

    async fn open_for_subject(&self, subject: Uuid) -> PortResult<Vec<Uuid>> {
        sqlx::query_scalar(
            "SELECT id FROM ai.requests \
             WHERE state IN ('queued', 'running') AND subject_ids @> ARRAY[$1]::uuid[]",
        )
        .bind(subject)
        .fetch_all(&self.pool)
        .await
        .map_err(storage)
    }
}

/// The lease condition of a fenced write on the requests table aliased
/// `table`; the owner, when there is one, is bound as `$2`.
fn fence_condition(table: &str, fence: Fence<'_>) -> String {
    match fence {
        Fence::Owner(_) => format!("{table}.lease_owner = $2"),
        Fence::Free => {
            format!(
                "($2::text IS NULL AND ({table}.lease_until IS NULL OR {table}.lease_until < now()))"
            )
        }
    }
}

fn millis(duration: StdDuration) -> i64 {
    i64::try_from(duration.as_millis()).unwrap_or(i64::MAX)
}

/// A latency in ms as bound; capped so the interval arithmetic never
/// overflows.
fn millis_i64(ms: u64) -> i64 {
    i64::try_from(ms)
        .unwrap_or(i64::MAX)
        .min(i64::from(i32::MAX))
}

fn fence_owner<'a>(fence: Fence<'a>) -> Option<&'a str> {
    match fence {
        Fence::Owner(owner) => Some(owner),
        Fence::Free => None,
    }
}
