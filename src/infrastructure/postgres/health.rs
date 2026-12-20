//! Provider circuits (`ai.provider_health`) and route stickiness
//! (`ai.sticky_routes`).
//!
//! A closed circuit is read without a lock (the hot path); state changes run
//! as `SELECT ... FOR UPDATE`, a pure transition from `domain::circuit`, and
//! one `UPDATE`.

use async_trait::async_trait;
use chrono::{DateTime, Duration, Utc};
use sqlx::AssertSqlSafe;
use sqlx::postgres::PgRow;
use sqlx::{Postgres, Row, Transaction};
use uuid::Uuid;

use crate::application::ports::{
    HealthAdmission, HealthStore, PortResult, StickyStore, Transition,
};
use crate::domain::circuit::{self, Admission, CircuitState, Health};
use crate::domain::error_class::ErrorClass;
use crate::domain::route::Route;

use super::{PgStore, bad, route_of, storage};

const HEALTH_COLUMNS: &str = "configured, state, failures, window_started_at, open_until, \
    probe_token, probe_until, last_error_class";

fn health_of(row: &PgRow) -> PortResult<(bool, Health)> {
    let state: String = row.try_get("state").map_err(storage)?;
    Ok((
        row.try_get("configured").map_err(storage)?,
        Health {
            state: CircuitState::from_db_name(&state).ok_or_else(|| bad("state", &state))?,
            failures: row.try_get::<i16, _>("failures").map_err(storage)?.max(0) as u32,
            window_started_at: row.try_get("window_started_at").map_err(storage)?,
            open_until: row.try_get("open_until").map_err(storage)?,
            probe_token: row.try_get("probe_token").map_err(storage)?,
            probe_until: row.try_get("probe_until").map_err(storage)?,
            last_error_class: row.try_get("last_error_class").map_err(storage)?,
        },
    ))
}

impl PgStore {
    /// Marks exactly `routes` as having a provider bound: a route not listed
    /// is skipped as an outage until some instance binds it. Called once at
    /// start-up by the composition root.
    pub async fn mark_configured(&self, routes: &[Route]) -> PortResult<()> {
        let names: Vec<&str> = routes.iter().map(|route| route.health_target()).collect();
        sqlx::query(
            "UPDATE ai.provider_health SET configured = (target = ANY($1)), changed_at = now() \
             WHERE configured IS DISTINCT FROM (target = ANY($1))",
        )
        .bind(&names)
        .execute(&self.pool)
        .await
        .map_err(storage)?;
        Ok(())
    }

    async fn read_health(&self, target: &str) -> PortResult<Option<(bool, Health)>> {
        let sql = format!("SELECT {HEALTH_COLUMNS} FROM ai.provider_health WHERE target = $1");
        let row = sqlx::query(AssertSqlSafe(sql))
            .bind(target)
            .fetch_optional(&self.pool)
            .await
            .map_err(storage)?;
        row.as_ref().map(health_of).transpose()
    }

    async fn lock_health(
        tx: &mut Transaction<'_, Postgres>,
        target: &str,
    ) -> PortResult<Option<Health>> {
        let sql =
            format!("SELECT {HEALTH_COLUMNS} FROM ai.provider_health WHERE target = $1 FOR UPDATE");
        let row = sqlx::query(AssertSqlSafe(sql))
            .bind(target)
            .fetch_optional(&mut **tx)
            .await
            .map_err(storage)?;
        Ok(row.as_ref().map(health_of).transpose()?.map(|(_, h)| h))
    }

    async fn write_health(
        tx: &mut Transaction<'_, Postgres>,
        target: &str,
        health: &Health,
    ) -> PortResult<()> {
        sqlx::query(
            "UPDATE ai.provider_health SET state = $2, failures = $3, window_started_at = $4, \
             open_until = $5, probe_token = $6, probe_until = $7, last_error_class = $8, \
             changed_at = now(), version = version + 1 WHERE target = $1",
        )
        .bind(target)
        .bind(health.state.db_name())
        .bind(health.failures.min(i16::MAX as u32) as i16)
        .bind(health.window_started_at)
        .bind(health.open_until)
        .bind(health.probe_token)
        .bind(health.probe_until)
        .bind(health.last_error_class.as_deref())
        .execute(&mut **tx)
        .await
        .map_err(storage)?;
        Ok(())
    }

    /// Applies `change` under the row lock; returns the state transition.
    async fn change_health(
        &self,
        target: &str,
        change: impl FnOnce(&Health) -> Option<Health> + Send,
    ) -> PortResult<Option<Transition>> {
        let mut tx = self.pool.begin().await.map_err(storage)?;
        let Some(current) = PgStore::lock_health(&mut tx, target).await? else {
            tx.rollback().await.map_err(storage)?;
            return Ok(None);
        };
        let Some(next) = change(&current) else {
            tx.rollback().await.map_err(storage)?;
            return Ok(None);
        };
        PgStore::write_health(&mut tx, target, &next).await?;
        tx.commit().await.map_err(storage)?;
        Ok((current.state != next.state).then_some((current.state, next.state)))
    }
}

#[async_trait]
impl HealthStore for PgStore {
    async fn admit(
        &self,
        target: &str,
        token: Uuid,
        probe_ttl_ms: u64,
        now: DateTime<Utc>,
    ) -> PortResult<HealthAdmission> {
        let Some((configured, health)) = self.read_health(target).await? else {
            return Ok(HealthAdmission::NotConfigured);
        };
        if !configured {
            return Ok(HealthAdmission::NotConfigured);
        }
        if health.state == CircuitState::Closed {
            return Ok(HealthAdmission::Pass);
        }
        let ttl = Duration::milliseconds(probe_ttl_ms.min(3_600_000) as i64);
        let mut tx = self.pool.begin().await.map_err(storage)?;
        let Some(current) = PgStore::lock_health(&mut tx, target).await? else {
            tx.rollback().await.map_err(storage)?;
            return Ok(HealthAdmission::Pass);
        };
        let admission = match circuit::admit(&current, now, token, ttl) {
            Admission::Pass => HealthAdmission::Pass,
            Admission::Blocked => HealthAdmission::Blocked,
            Admission::Probe(next) => {
                PgStore::write_health(&mut tx, target, &next).await?;
                HealthAdmission::Probe
            }
        };
        tx.commit().await.map_err(storage)?;
        Ok(admission)
    }

    async fn record_success(&self, target: &str, token: Uuid) -> PortResult<Option<Transition>> {
        match self.read_health(target).await? {
            Some((_, health)) if health.state == CircuitState::HalfOpen => {
                self.change_health(target, |h| circuit::on_success(h, token))
                    .await
            }
            _ => Ok(None),
        }
    }

    async fn record_failure(
        &self,
        target: &str,
        class: ErrorClass,
        retry_after_ms: u64,
        token: Uuid,
        now: DateTime<Utc>,
    ) -> PortResult<Option<Transition>> {
        if class.circuit_effect() == crate::domain::error_class::CircuitEffect::None {
            // Only a held probe changes: skip the lock otherwise.
            match self.read_health(target).await? {
                Some((_, h))
                    if h.state == CircuitState::HalfOpen && h.probe_token == Some(token) => {}
                _ => return Ok(None),
            }
        }
        self.change_health(target, |h| {
            circuit::on_failure(h, target, class, retry_after_ms, token, now)
        })
        .await
    }

    async fn release_probe(&self, target: &str, token: Uuid) -> PortResult<()> {
        self.change_health(target, |h| {
            (h.state == CircuitState::HalfOpen && h.probe_token == Some(token)).then(|| Health {
                probe_token: None,
                probe_until: None,
                ..h.clone()
            })
        })
        .await?;
        Ok(())
    }

    async fn states(&self) -> PortResult<Vec<(String, CircuitState)>> {
        let rows = sqlx::query("SELECT target, state FROM ai.provider_health")
            .fetch_all(&self.pool)
            .await
            .map_err(storage)?;
        rows.iter()
            .map(|row| {
                let state: String = row.try_get("state").map_err(storage)?;
                Ok((
                    row.try_get("target").map_err(storage)?,
                    CircuitState::from_db_name(&state).ok_or_else(|| bad("state", &state))?,
                ))
            })
            .collect()
    }
}

#[async_trait]
impl StickyStore for PgStore {
    async fn get(&self, key: &str, now: DateTime<Utc>) -> PortResult<Option<Route>> {
        let route: Option<String> = sqlx::query_scalar(
            "SELECT route FROM ai.sticky_routes WHERE sticky_key = $1 AND expires_at > $2",
        )
        .bind(key)
        .bind(now)
        .fetch_optional(&self.pool)
        .await
        .map_err(storage)?;
        route.as_deref().map(route_of).transpose()
    }

    async fn put(&self, key: &str, route: Route, until: DateTime<Utc>) -> PortResult<()> {
        sqlx::query(
            "INSERT INTO ai.sticky_routes (sticky_key, route, provider, expires_at) \
             VALUES ($1, $2, $3, $4) ON CONFLICT (sticky_key) DO UPDATE \
             SET route = EXCLUDED.route, provider = EXCLUDED.provider, expires_at = EXCLUDED.expires_at",
        )
        .bind(key)
        .bind(route.db_name())
        .bind(route.db_name())
        .bind(until)
        .execute(&self.pool)
        .await
        .map_err(storage)?;
        Ok(())
    }
}
