//! Postgres adapters over the schema `ai` (`migrations/`). Runtime-checked
//! queries: building the crate needs no database.

mod budget;
mod config;
mod health;
mod ledger;
pub mod queue;
mod requests;
mod sweep;

use std::str::FromStr;
use std::time::Duration;

use sqlx::postgres::{PgConnectOptions, PgPool, PgPoolOptions, PgRow};
use sqlx::{Row, types::Json};

use crate::application::ports::{PortError, PortResult, RequestRow};
use crate::domain::request::{Mode, RequestMeta, RequestState};
use crate::domain::route::Route;
use crate::domain::rules::Priority;

/// One pool shared by every store.
#[derive(Clone)]
pub struct PgStore {
    pool: PgPool,
}

pub(crate) fn storage(error: sqlx::Error) -> PortError {
    match error {
        sqlx::Error::Io(_)
        | sqlx::Error::Tls(_)
        | sqlx::Error::PoolTimedOut
        | sqlx::Error::PoolClosed
        | sqlx::Error::WorkerCrashed => PortError::Unreachable(error.to_string()),
        _ => PortError::Storage(error.to_string()),
    }
}

/// Server-side bound of one statement: a lock wait or a runaway query fails
/// instead of holding a pooled connection.
pub const STATEMENT_TIMEOUT: &str = "10s";

/// Session settings of every pooled connection: `statement_timeout`, and
/// server-side TCP keepalives so Postgres drops (and frees the role's
/// connection slot of) a session whose client vanished. sqlx exposes no
/// client-side socket options; the client bound is the gateway's per-write
/// timeout (`application::bookkeeping`).
pub fn session_options(options: PgConnectOptions) -> PgConnectOptions {
    options.options([
        ("statement_timeout", STATEMENT_TIMEOUT),
        ("tcp_keepalives_idle", "30"),
        ("tcp_keepalives_interval", "10"),
        ("tcp_keepalives_count", "3"),
    ])
}

fn pool_options(max_connections: u32) -> PgPoolOptions {
    PgPoolOptions::new()
        .max_connections(max_connections)
        .min_connections(0)
        .acquire_timeout(Duration::from_secs(5))
        .idle_timeout(Duration::from_secs(300))
}

impl PgStore {
    pub async fn connect(url: &str, max_connections: u32) -> Result<PgStore, PortError> {
        let options = sqlx::postgres::PgConnectOptions::from_str(url).map_err(storage)?;
        let pool = pool_options(max_connections)
            .connect_with(session_options(options))
            .await
            .map_err(storage)?;
        Ok(PgStore::from_pool(pool))
    }

    /// Opens connections on first use.
    pub fn connect_lazy(options: PgConnectOptions, max_connections: u32) -> PgStore {
        PgStore::from_pool(
            pool_options(max_connections).connect_lazy_with(session_options(options)),
        )
    }

    pub fn from_pool(pool: PgPool) -> PgStore {
        PgStore { pool }
    }

    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    /// Applies the embedded migrations (`migrations/*.sql`, in order).
    pub async fn migrate(&self) -> Result<(), sqlx::migrate::MigrateError> {
        sqlx::migrate!("./migrations").run(&self.pool).await
    }

    /// Applies `seed/demo.sql`: three demo operations with made-up budgets
    /// and prices. Idempotent.
    pub async fn apply_demo_seed(&self) -> Result<(), sqlx::Error> {
        sqlx::raw_sql(include_str!("../../../seed/demo.sql"))
            .execute(&self.pool)
            .await
            .map(|_| ())
    }

    pub async fn ping(&self) -> PortResult<()> {
        sqlx::query("SELECT 1")
            .execute(&self.pool)
            .await
            .map(|_| ())
            .map_err(storage)
    }
}

pub(crate) const REQUEST_COLUMNS: &str = "id, caller, mode, operation, channel, priority, state, \
    input_hash, meta, deadline_at, admitted_at, lease_owner, lease_until, attempts, cancel_requested";

pub(crate) fn request_row(row: &PgRow) -> PortResult<RequestRow> {
    let text = |name: &str| row.try_get::<String, _>(name).map_err(storage);
    let mode = text("mode")?;
    let priority = text("priority")?;
    let state = text("state")?;
    let Json(meta): Json<RequestMeta> = row.try_get("meta").map_err(storage)?;
    Ok(RequestRow {
        id: row.try_get("id").map_err(storage)?,
        caller: text("caller")?,
        mode: Mode::from_db_name(&mode).ok_or_else(|| bad("mode", &mode))?,
        operation: text("operation")?,
        channel: text("channel")?,
        priority: Priority::from_db_name(&priority).ok_or_else(|| bad("priority", &priority))?,
        state: RequestState::from_db_name(&state).ok_or_else(|| bad("state", &state))?,
        input_hash: text("input_hash")?,
        meta,
        deadline_at: row.try_get("deadline_at").map_err(storage)?,
        admitted_at: row.try_get("admitted_at").map_err(storage)?,
        lease_owner: row.try_get("lease_owner").map_err(storage)?,
        lease_until: row.try_get("lease_until").map_err(storage)?,
        attempts: row.try_get::<i16, _>("attempts").map_err(storage)?.max(0) as u32,
        cancel_requested: row.try_get("cancel_requested").map_err(storage)?,
    })
}

pub(crate) fn bad(column: &str, value: &str) -> PortError {
    PortError::Storage(format!("unexpected {column} value {value}"))
}

pub(crate) fn route_of(name: &str) -> PortResult<Route> {
    Route::from_db_name(name).ok_or_else(|| bad("route", name))
}
