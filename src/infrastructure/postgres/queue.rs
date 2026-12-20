//! The async job queue: a table (`ai.jobs`) claimed with
//! `FOR UPDATE SKIP LOCKED`.
//!
//! Why a table and not a broker: the job is inserted in the same transaction
//! as its request row, so a `Submit` can never leave a request without a job
//! or a job without a request, and there is no second system to run. The
//! price is polling (a lane that is idle wakes up every `poll_interval`) and
//! the throughput ceiling of one Postgres.
//!
//! A claim does not delete the row. It pushes `visible_at` forward by the
//! visibility timeout and counts a delivery; a worker that dies simply stops
//! extending anything and the job becomes visible again. `ack` deletes the
//! row. The delivery counter lives in the row, so the poison cap survives a
//! restart and is shared by all replicas.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use prost::Message;
use sqlx::{Postgres, Row, Transaction};
use tokio::sync::{Semaphore, watch};
use uuid::Uuid;

use crate::application::asynchronous::Disposition;
use crate::application::gateway::Gateway;
use crate::application::ports::{ClaimedJob, JobMessage, JobQueue, PortResult};
use crate::domain::request::Mode;
use crate::domain::rules::Priority;
use crate::proto::canonical::domain_input_hash;
use crate::proto::convert::{input_from_proto, input_to_proto, meta_from_proto, meta_to_proto};
use crate::proto::pb;

use super::{PgStore, bad, storage};

/// Stores the job in the caller's transaction (the one that inserts the
/// request row).
pub async fn enqueue(
    tx: &mut Transaction<'_, Postgres>,
    job: &JobMessage,
    deadline_at: DateTime<Utc>,
) -> PortResult<()> {
    let body = pb::AsyncJob {
        meta: Some(meta_to_proto(&job.meta)),
        input: Some(input_to_proto(&job.input)),
    }
    .encode_to_vec();
    sqlx::query(
        "INSERT INTO ai.jobs (request_id, priority, body, deadline_at) \
         VALUES ($1, $2, $3, $4) ON CONFLICT (request_id) DO NOTHING",
    )
    .bind(job.meta.request_id)
    .bind(job.priority.db_name())
    .bind(body)
    .bind(deadline_at)
    .execute(&mut **tx)
    .await
    .map_err(storage)?;
    Ok(())
}

fn decode(body: &[u8], priority: Priority) -> Result<JobMessage, String> {
    let job = pb::AsyncJob::decode(body).map_err(|e| e.to_string())?;
    let meta = job.meta.ok_or("job without meta")?;
    let meta = meta_from_proto(&meta, Mode::Async)?;
    let input = input_from_proto(&job.input.unwrap_or_default());
    Ok(JobMessage {
        meta,
        input,
        priority,
    })
}

#[async_trait]
impl JobQueue for PgStore {
    async fn claim(
        &self,
        priority: Priority,
        visibility: Duration,
    ) -> PortResult<Option<ClaimedJob>> {
        let row = sqlx::query(
            "UPDATE ai.jobs SET visible_at = now() + make_interval(secs => $2), \
                    deliveries = deliveries + 1 \
             WHERE request_id = ( \
                 SELECT request_id FROM ai.jobs \
                 WHERE priority = $1 AND visible_at <= now() AND deadline_at > now() \
                 ORDER BY visible_at, enqueued_at \
                 LIMIT 1 FOR UPDATE SKIP LOCKED) \
             RETURNING request_id, deliveries, deadline_at, body",
        )
        .bind(priority.db_name())
        .bind(visibility.as_secs_f64())
        .fetch_optional(&self.pool)
        .await
        .map_err(storage)?;
        let Some(row) = row else {
            return Ok(None);
        };
        let body: Vec<u8> = row.try_get("body").map_err(storage)?;
        Ok(Some(ClaimedJob {
            request_id: row.try_get("request_id").map_err(storage)?,
            deliveries: row.try_get::<i32, _>("deliveries").map_err(storage)?.max(0) as u32,
            deadline_at: row.try_get("deadline_at").map_err(storage)?,
            body: decode(&body, priority),
        }))
    }

    async fn ack(&self, request_id: Uuid) -> PortResult<()> {
        sqlx::query("DELETE FROM ai.jobs WHERE request_id = $1")
            .bind(request_id)
            .execute(&self.pool)
            .await
            .map_err(storage)?;
        Ok(())
    }

    async fn release(&self, request_id: Uuid, delay: Duration, counted: bool) -> PortResult<()> {
        sqlx::query(
            "UPDATE ai.jobs SET visible_at = now() + make_interval(secs => $2), \
                    deliveries = GREATEST(deliveries - $3, 0) \
             WHERE request_id = $1",
        )
        .bind(request_id)
        .bind(delay.as_secs_f64())
        .bind(i32::from(!counted))
        .execute(&self.pool)
        .await
        .map_err(storage)?;
        Ok(())
    }

    async fn take_expired(&self, limit: i64) -> PortResult<Vec<Uuid>> {
        let rows = sqlx::query(
            "DELETE FROM ai.jobs WHERE request_id IN ( \
                 SELECT request_id FROM ai.jobs \
                 WHERE deadline_at <= now() AND visible_at <= now() \
                 ORDER BY deadline_at LIMIT $1 FOR UPDATE SKIP LOCKED) \
             RETURNING request_id",
        )
        .bind(limit)
        .fetch_all(&self.pool)
        .await
        .map_err(storage)?;
        rows.iter()
            .map(|r| r.try_get("request_id").map_err(storage))
            .collect()
    }

    async fn depth(&self) -> PortResult<Vec<(Priority, i64)>> {
        let rows = sqlx::query("SELECT priority, count(*) AS n FROM ai.jobs GROUP BY priority")
            .fetch_all(&self.pool)
            .await
            .map_err(storage)?;
        let mut depth: HashMap<Priority, i64> = Priority::ALL.into_iter().map(|p| (p, 0)).collect();
        for row in &rows {
            let name: String = row.try_get("priority").map_err(storage)?;
            let priority = Priority::from_db_name(&name).ok_or_else(|| bad("priority", &name))?;
            depth.insert(priority, row.try_get("n").map_err(storage)?);
        }
        Ok(Priority::ALL.into_iter().map(|p| (p, depth[&p])).collect())
    }
}

/// How the workers pull from the queue.
#[derive(Clone, Debug)]
pub struct WorkerLimits {
    /// In-flight jobs per lane and replica.
    pub prefetch: HashMap<Priority, usize>,
    /// How long a claimed job stays invisible to other workers. A job that
    /// runs longer is claimed again; the request lease fences the duplicate.
    pub visibility: Duration,
    /// Sleep of an empty lane.
    pub poll_interval: Duration,
    /// Claims of one job before it is dropped as poison (the recovery sweep
    /// then expires its request).
    pub max_deliveries: u32,
    /// Delay before a failed job is tried again; doubles with every delivery
    /// (capped at 32 times this).
    pub retry_backoff: Duration,
    /// Expired jobs failed per sweep of the expiry loop.
    pub expired_batch: i64,
}

impl Default for WorkerLimits {
    fn default() -> Self {
        WorkerLimits {
            prefetch: HashMap::from([
                (Priority::Interactive, 8),
                (Priority::Standard, 8),
                (Priority::Background, 4),
                (Priority::Bulk, 2),
            ]),
            visibility: Duration::from_secs(90),
            poll_interval: Duration::from_millis(250),
            max_deliveries: 5,
            retry_backoff: Duration::from_secs(1),
            expired_batch: 50,
        }
    }
}

/// Serves every lane until `shutdown` flips; in-flight jobs finish first.
pub async fn run_workers(
    queue: Arc<dyn JobQueue>,
    gateway: Gateway,
    limits: WorkerLimits,
    shutdown: watch::Receiver<bool>,
) {
    let limits = Arc::new(limits);
    let inflight = Arc::new(Semaphore::new(Semaphore::MAX_PERMITS));
    let mut lanes = tokio::task::JoinSet::new();
    for priority in Priority::ALL {
        lanes.spawn(lane(
            queue.clone(),
            gateway.clone(),
            limits.clone(),
            priority,
            inflight.clone(),
            shutdown.clone(),
        ));
    }
    lanes.spawn(expiry_loop(
        queue.clone(),
        gateway.clone(),
        limits.clone(),
        shutdown.clone(),
    ));
    while lanes.join_next().await.is_some() {}
    // Jobs still running are bounded by their deadlines.
    let _ = inflight.acquire_many(Semaphore::MAX_PERMITS as u32).await;
}

async fn pause(duration: Duration, shutdown: &mut watch::Receiver<bool>) {
    tokio::select! {
        _ = tokio::time::sleep(duration) => {}
        _ = shutdown.changed() => {}
    }
}

async fn lane(
    queue: Arc<dyn JobQueue>,
    gateway: Gateway,
    limits: Arc<WorkerLimits>,
    priority: Priority,
    inflight: Arc<Semaphore>,
    mut shutdown: watch::Receiver<bool>,
) {
    let slots = Arc::new(Semaphore::new(
        limits.prefetch.get(&priority).copied().unwrap_or(2).max(1),
    ));
    let mut backoff = limits.poll_interval;
    while !*shutdown.borrow() {
        // A slot first: an idle slot is what makes a claim worthwhile.
        let Ok(slot) = slots.clone().acquire_owned().await else {
            return;
        };
        match queue.claim(priority, limits.visibility).await {
            Ok(Some(job)) => {
                backoff = limits.poll_interval;
                let Ok(running) = inflight.clone().acquire_owned().await else {
                    return;
                };
                let (queue, gateway) = (queue.clone(), gateway.clone());
                let limits = limits.clone();
                tokio::spawn(async move {
                    handle(queue.as_ref(), &gateway, job, &limits).await;
                    drop((slot, running));
                });
            }
            Ok(None) => {
                drop(slot);
                pause(limits.poll_interval, &mut shutdown).await;
            }
            Err(error) => {
                drop(slot);
                tracing::warn!(%error, lane = priority.db_name(), "job claim failed");
                pause(backoff, &mut shutdown).await;
                backoff = (backoff * 2).min(Duration::from_secs(15));
            }
        }
    }
}

async fn handle(queue: &dyn JobQueue, gateway: &Gateway, job: ClaimedJob, limits: &WorkerLimits) {
    let cap = limits.max_deliveries;
    let disposition = match job.body {
        Err(reason) => {
            tracing::warn!(request_id = %job.request_id, reason, "undecodable job dropped");
            Disposition::Ack
        }
        Ok(message) => {
            let hash = domain_input_hash(&message.meta, &message.input);
            // Every claim after the first is a redelivery.
            gateway
                .handle_job(message.meta, message.input, hash, job.deliveries > 1)
                .await
        }
    };
    let result = match disposition {
        Disposition::Ack => queue.ack(job.request_id).await,
        Disposition::Requeue if job.deliveries >= cap => {
            tracing::error!(
                request_id = %job.request_id,
                deliveries = job.deliveries,
                "job failed on every delivery; dropped (the sweep expires its request)"
            );
            queue.ack(job.request_id).await
        }
        Disposition::Requeue => {
            let delay = limits.retry_backoff * (1u32 << job.deliveries.min(5));
            queue.release(job.request_id, delay, true).await
        }
        Disposition::Backoff => {
            queue
                .release(job.request_id, Duration::from_secs(5), false)
                .await
        }
        Disposition::Defer(delay) => queue.release(job.request_id, delay, false).await,
    };
    if let Err(error) = result {
        // The visibility timeout gives the job back on its own.
        tracing::warn!(%error, request_id = %job.request_id, "job settle failed");
    }
}

/// Fails the requests whose jobs expired before a worker reached them.
async fn expiry_loop(
    queue: Arc<dyn JobQueue>,
    gateway: Gateway,
    limits: Arc<WorkerLimits>,
    mut shutdown: watch::Receiver<bool>,
) {
    while !*shutdown.borrow() {
        match queue.take_expired(limits.expired_batch).await {
            Ok(ids) if !ids.is_empty() => {
                for id in ids {
                    let _ = gateway.handle_expired(id).await;
                }
                continue;
            }
            Ok(_) => {}
            Err(error) => tracing::warn!(%error, "expired job sweep failed"),
        }
        pause(Duration::from_secs(1), &mut shutdown).await;
    }
}
