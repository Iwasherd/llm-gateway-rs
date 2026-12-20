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
//! visibility timeout and counts a delivery. While a worker runs the job it
//! heartbeats (`extend`, every third of the timeout), so a job that runs far
//! longer than the timeout is not delivered a second time; a worker that dies
//! stops heartbeating and the job becomes visible again after at most one
//! timeout. `ack` deletes the row. The delivery counter lives in the row, so the poison cap survives a
//! restart and is shared by all replicas.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use prost::Message;
use sqlx::{Postgres, Row, Transaction};
use tokio::sync::{Semaphore, watch};
use tokio::task::JoinSet;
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

    async fn extend(&self, request_id: Uuid, visibility: Duration) -> PortResult<()> {
        sqlx::query(
            "UPDATE ai.jobs SET visible_at = now() + make_interval(secs => $2) \
             WHERE request_id = $1 AND visible_at > now()",
        )
        .bind(request_id)
        .bind(visibility.as_secs_f64())
        .execute(&self.pool)
        .await
        .map_err(storage)?;
        Ok(())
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
    /// How long a claimed job stays invisible to other workers without a
    /// heartbeat: the time a crashed worker's job waits before it is taken
    /// again. A running job heartbeats, so its length does not matter.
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
    /// How long shutdown waits for running jobs before it gives up on them
    /// (their messages become visible again after the visibility timeout).
    pub drain_budget: Duration,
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
            drain_budget: Duration::from_secs(620),
        }
    }
}

/// Serves every lane until `shutdown` flips. Each lane then stops claiming
/// and waits for the jobs it started, at most `limits.drain_budget`.
pub async fn run_workers(
    queue: Arc<dyn JobQueue>,
    gateway: Gateway,
    limits: WorkerLimits,
    shutdown: watch::Receiver<bool>,
) {
    let limits = Arc::new(limits);
    let mut lanes = JoinSet::new();
    for priority in Priority::ALL {
        lanes.spawn(lane(
            queue.clone(),
            gateway.clone(),
            limits.clone(),
            priority,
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
}

async fn pause(duration: Duration, shutdown: &mut watch::Receiver<bool>) {
    tokio::select! {
        _ = tokio::time::sleep(duration) => {}
        _ = shutdown.changed() => {}
    }
}

/// Waits for every task of `jobs`, at most `budget`; returns how many were
/// still running when the budget ended.
async fn drain(jobs: &mut JoinSet<()>, budget: Duration) -> usize {
    let waited = tokio::time::timeout(budget, async {
        while let Some(joined) = jobs.join_next().await {
            if let Err(error) = joined {
                tracing::error!(%error, "job task failed");
            }
        }
    })
    .await;
    match waited {
        Ok(()) => 0,
        Err(_) => jobs.len(),
    }
}

async fn lane(
    queue: Arc<dyn JobQueue>,
    gateway: Gateway,
    limits: Arc<WorkerLimits>,
    priority: Priority,
    mut shutdown: watch::Receiver<bool>,
) {
    let slots = Arc::new(Semaphore::new(
        limits.prefetch.get(&priority).copied().unwrap_or(2).max(1),
    ));
    // Every job of this lane runs on a task tracked here, so shutdown can
    // wait for exactly the jobs that are running.
    let mut jobs: JoinSet<()> = JoinSet::new();
    let mut backoff = limits.poll_interval;
    'serve: while !*shutdown.borrow() {
        while jobs.try_join_next().is_some() {}
        // A slot first: an idle slot is what makes a claim worthwhile. A
        // full lane must still notice shutdown, and must not claim after it.
        let slot = tokio::select! {
            slot = slots.clone().acquire_owned() => match slot {
                Ok(slot) => slot,
                Err(_) => break 'serve,
            },
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    break 'serve;
                }
                continue 'serve;
            }
        };
        if *shutdown.borrow() {
            break;
        }
        match queue.claim(priority, limits.visibility).await {
            Ok(Some(job)) => {
                backoff = limits.poll_interval;
                let (queue, gateway) = (queue.clone(), gateway.clone());
                let limits = limits.clone();
                jobs.spawn(async move {
                    handle(queue, &gateway, job, &limits).await;
                    drop(slot);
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
    let left = drain(&mut jobs, limits.drain_budget).await;
    if left > 0 {
        tracing::warn!(
            left,
            lane = priority.db_name(),
            "jobs still running at the end of the drain budget"
        );
    }
}

/// Keeps `request_id` invisible while its job runs: every third of the
/// visibility timeout, until the request deadline.
async fn heartbeat(
    queue: Arc<dyn JobQueue>,
    request_id: Uuid,
    visibility: Duration,
    deadline_at: DateTime<Utc>,
) {
    let every = (visibility / 3).max(Duration::from_millis(100));
    loop {
        tokio::time::sleep(every).await;
        if Utc::now() >= deadline_at {
            return;
        }
        if let Err(error) = queue.extend(request_id, visibility).await {
            tracing::warn!(%error, %request_id, "job heartbeat failed");
        }
    }
}

async fn handle(
    queue: Arc<dyn JobQueue>,
    gateway: &Gateway,
    job: ClaimedJob,
    limits: &WorkerLimits,
) {
    let cap = limits.max_deliveries;
    let beat = tokio::spawn(heartbeat(
        queue.clone(),
        job.request_id,
        limits.visibility,
        job.deadline_at,
    ));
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
    // No heartbeat may land after the settle below.
    beat.abort();
    let _ = beat.await;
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

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    use super::*;

    #[tokio::test]
    async fn drain_waits_for_a_running_task() {
        let done = Arc::new(AtomicBool::new(false));
        let flag = done.clone();
        let mut jobs = JoinSet::new();
        jobs.spawn(async move {
            tokio::time::sleep(Duration::from_millis(200)).await;
            flag.store(true, Ordering::SeqCst);
        });
        assert_eq!(drain(&mut jobs, Duration::from_secs(5)).await, 0);
        assert!(done.load(Ordering::SeqCst), "drain returned too early");
    }

    #[tokio::test]
    async fn drain_gives_up_at_its_budget_and_counts_what_is_left() {
        let mut jobs = JoinSet::new();
        jobs.spawn(async { tokio::time::sleep(Duration::from_secs(30)).await });
        jobs.spawn(async {});
        let started = std::time::Instant::now();
        assert_eq!(drain(&mut jobs, Duration::from_millis(100)).await, 1);
        assert!(started.elapsed() < Duration::from_secs(5));
    }
}
