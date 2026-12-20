//! Bookkeeping writes around a finished attempt. The writes that hold a
//! paid answer (`finish_attempt`, the result) are retried in-process while
//! the answer is still in memory; the rest (circuit, daily counter, sticky
//! route, reservation hold) are best effort: a miss is logged and counted,
//! never fails the request, and never lets spend leave the budget (an
//! unsettled reservation keeps counting until the reconciler writes its
//! ledger row). Every try of a retried write is bounded by `write_limit`, so
//! a hung or black-holed connection cannot stall the request past its
//! deadline (and the process past its shutdown grace).

use std::future::Future;
use std::time::Duration;

use chrono::{DateTime, Utc};

use super::gateway::Gateway;
use super::ports::{PortError, PortResult};

/// Pauses before the second, third and fourth try of a retried write
/// (1.3 s in all, inside the 1.5 s bookkeeping share of the deadline).
pub(crate) const WRITE_BACKOFF: [Duration; 3] = [
    Duration::from_millis(100),
    Duration::from_millis(300),
    Duration::from_millis(900),
];

/// Pause between tries of `retry_until`: the cadence at which a duplicate
/// Run polls the request (`run::WAIT_POLL`), so a holder whose database
/// comes back stores its answer before a takeover could win.
pub(crate) const HOLD_RETRY: Duration = Duration::from_millis(250);

/// Upper bound of one try of a retried write.
pub(crate) const WRITE_TIMEOUT: Duration = Duration::from_secs(5);
/// Lower bound of one try: a write at (or past) the deadline still gets a
/// real chance to store a paid answer.
pub(crate) const WRITE_TIMEOUT_FLOOR: Duration = Duration::from_secs(1);

/// The bound of one try that starts at `now`: `WRITE_TIMEOUT`, or what is
/// left until `until`, never below `WRITE_TIMEOUT_FLOOR`.
pub(crate) fn write_limit(until: DateTime<Utc>, now: DateTime<Utc>) -> Duration {
    let left = (until - now).to_std().unwrap_or(Duration::ZERO);
    left.clamp(WRITE_TIMEOUT_FLOOR, WRITE_TIMEOUT)
}

/// `op` bounded by `write_limit(until, now)`; a timeout is an outage.
async fn bounded<T, Fut>(until: DateTime<Utc>, write: &'static str, op: Fut) -> PortResult<T>
where
    Fut: Future<Output = PortResult<T>>,
{
    let limit = write_limit(until, Utc::now());
    tokio::time::timeout(limit, op).await.unwrap_or_else(|_| {
        Err(PortError::Unreachable(format!(
            "{write} timed out after {} ms",
            limit.as_millis()
        )))
    })
}

impl Gateway {
    /// Runs `op` until it succeeds, pausing `WRITE_BACKOFF` between tries;
    /// each try is bounded by `write_limit(until, now)`. The last error is
    /// returned and counted as a bookkeeping failure.
    pub(crate) async fn retry_write<T, F, Fut>(
        &self,
        write: &'static str,
        until: DateTime<Utc>,
        mut op: F,
    ) -> PortResult<T>
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = PortResult<T>>,
    {
        let outcome = retry_with(&WRITE_BACKOFF, write, || bounded(until, write, op())).await;
        if outcome.is_err() {
            self.ports.telemetry.bookkeeping_failed(write);
        }
        outcome
    }

    /// Tries `op` every `HOLD_RETRY` until it succeeds or `until` passes;
    /// the last error is returned. For a paid answer whose result write
    /// failed all its quick retries (the caller keeps renewing its lease).
    pub(crate) async fn retry_until<T, F, Fut>(
        &self,
        until: DateTime<Utc>,
        mut op: F,
    ) -> PortResult<T>
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = PortResult<T>>,
    {
        loop {
            tokio::time::sleep(HOLD_RETRY).await;
            let outcome = bounded(until, "held result", op()).await;
            match outcome {
                Ok(value) => {
                    tracing::info!("held answer stored after a retry");
                    return Ok(value);
                }
                Err(error) if Utc::now() >= until => {
                    tracing::error!(%error, "held answer could not be stored before the deadline");
                    return Err(error);
                }
                Err(error) => tracing::warn!(%error, "storing a held answer failed; retrying"),
            }
        }
    }

    /// Logs and counts a failed best-effort write; the request goes on.
    pub(crate) fn best_effort<T>(&self, write: &'static str, outcome: PortResult<T>) -> Option<T> {
        match outcome {
            Ok(value) => Some(value),
            Err(error) => {
                self.ports.telemetry.bookkeeping_failed(write);
                tracing::warn!(write, %error, "bookkeeping write failed; going on without it");
                None
            }
        }
    }
}

/// `op` once, then once more after each pause, until it succeeds.
pub(crate) async fn retry_with<T, F, Fut>(
    pauses: &[Duration],
    write: &'static str,
    mut op: F,
) -> PortResult<T>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = PortResult<T>>,
{
    let mut pauses = pauses.iter();
    loop {
        match op().await {
            Ok(value) => return Ok(value),
            Err(error) => match pauses.next() {
                Some(pause) => {
                    tracing::warn!(write, %error, "bookkeeping write failed; retrying");
                    tokio::time::sleep(*pause).await;
                }
                None => {
                    tracing::error!(write, %error, "bookkeeping write failed after its retries");
                    return Err(error);
                }
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU32, Ordering};

    use super::*;
    use crate::application::ports::PortError;

    const PAUSES: [Duration; 3] = [Duration::from_millis(1); 3];

    async fn failing_first(failures: u32) -> (PortResult<u32>, u32) {
        let tries = AtomicU32::new(0);
        let outcome = retry_with(&PAUSES, "test", || {
            let n = tries.fetch_add(1, Ordering::SeqCst) + 1;
            async move {
                if n <= failures {
                    Err(PortError::Storage(format!("try {n}")))
                } else {
                    Ok(n)
                }
            }
        })
        .await;
        (outcome, tries.load(Ordering::SeqCst))
    }

    #[tokio::test]
    async fn a_write_that_recovers_within_the_retries_succeeds() {
        let (outcome, tries) = failing_first(3).await;
        assert_eq!(outcome.unwrap(), 4);
        assert_eq!(tries, 4);
    }

    #[tokio::test]
    async fn a_write_that_keeps_failing_stops_after_four_tries() {
        let (outcome, tries) = failing_first(10).await;
        assert!(matches!(outcome, Err(PortError::Storage(m)) if m == "try 4"));
        assert_eq!(tries, 4);
    }

    #[test]
    fn one_try_is_bounded_by_the_deadline_within_one_to_five_seconds() {
        let now = Utc::now();
        let secs = |n| chrono::Duration::seconds(n);
        assert_eq!(write_limit(now + secs(60), now), WRITE_TIMEOUT);
        assert_eq!(write_limit(now + secs(3), now), Duration::from_secs(3));
        assert_eq!(write_limit(now, now), WRITE_TIMEOUT_FLOOR);
        assert_eq!(write_limit(now - secs(10), now), WRITE_TIMEOUT_FLOOR);
    }

    #[tokio::test]
    async fn a_hung_write_times_out_instead_of_hanging() {
        // At the deadline: bounded by the 1 s floor.
        let until = Utc::now();
        let outcome: PortResult<()> = bounded(until, "test", std::future::pending()).await;
        assert!(matches!(outcome, Err(PortError::Unreachable(m)) if m.contains("timed out")));
    }

    #[tokio::test]
    async fn a_write_that_succeeds_at_once_is_not_repeated() {
        let (outcome, tries) = failing_first(0).await;
        assert_eq!(outcome.unwrap(), 1);
        assert_eq!(tries, 1);
    }
}
