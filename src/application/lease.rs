//! The lease as the holder sees it: a monotonic local clock of how long the
//! database lease surely lasts, and the renewer's abort guard.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration as StdDuration, Instant};

/// The local view of the lease, on the monotonic clock: live until `ttl`
/// after the last confirmed take or renewal was *sent* (the database stamps
/// `now() + ttl` later than that, so this never outlives the real lease,
/// whatever skew the wall clocks have). The executor calls no provider once
/// it ran out (the database fence on `start_attempt` is the authority; this
/// stops the chain early).
#[derive(Clone)]
pub(crate) struct LeaseClock {
    base: Instant,
    /// Milliseconds after `base` the lease is surely live until.
    until_ms: Arc<AtomicU64>,
}

impl LeaseClock {
    pub(crate) fn new(sent: Instant, ttl: StdDuration) -> LeaseClock {
        LeaseClock {
            base: sent,
            until_ms: Arc::new(AtomicU64::new(millis(ttl))),
        }
    }

    pub(crate) fn extend(&self, sent: Instant, ttl: StdDuration) {
        let until = millis(sent.saturating_duration_since(self.base) + ttl);
        self.until_ms.fetch_max(until, Ordering::SeqCst);
    }

    pub(crate) fn live(&self) -> bool {
        self.live_at(Instant::now())
    }

    fn live_at(&self, at: Instant) -> bool {
        millis(at.saturating_duration_since(self.base)) < self.until_ms.load(Ordering::SeqCst)
    }
}

fn millis(duration: StdDuration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

/// Stops the lease renewer when the drive ends, also when its future is
/// dropped early (a panic, or runtime shutdown): the lease then expires and
/// the request is taken over by a retry, a redelivery or the sweep instead
/// of staying held forever. A sync caller that hangs up does not drop the
/// drive: it runs on its own task (`detached`).
pub(crate) struct AbortOnDrop(pub(crate) tokio::task::JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const TTL: StdDuration = StdDuration::from_secs(10);

    fn secs(n: u64) -> StdDuration {
        StdDuration::from_secs(n)
    }

    #[test]
    fn the_lease_clock_runs_out_and_only_moves_forward() {
        let start = Instant::now();
        let clock = LeaseClock::new(start, TTL);
        assert!(clock.live_at(start));
        assert!(clock.live_at(start + secs(9)));
        assert!(!clock.live_at(start + secs(10)));
        // A renewal sent 10 s in keeps it live until 20 s.
        clock.extend(start + secs(10), TTL);
        assert!(clock.live_at(start + secs(15)));
        assert!(!clock.live_at(start + secs(20)));
        // A late, older confirmation never shortens it.
        clock.extend(start + secs(1), TTL);
        assert!(clock.live_at(start + secs(15)));
    }

    #[test]
    fn the_lease_clock_ignores_the_wall_clock() {
        // Only monotonic instants go in: a gateway wall clock that is behind
        // (or ahead of) the database cannot make the local view outlive or
        // undercut the database's `now() + ttl`.
        let sent = Instant::now();
        let clock = LeaseClock::new(sent, TTL);
        assert!(clock.live());
        assert!(!clock.live_at(sent + TTL));
    }
}
