//! Sync Runs drive their request on a task of their own: a caller that hangs
//! up (or whose gRPC deadline passes) while a paid answer is being stored
//! does not drop the answer, and a retry with the same id replays it. The
//! tasks are capped per replica (`Settings::max_detached_runs`) and awaited
//! on shutdown (`drain_detached`). A caller that hangs up before the first
//! provider call stops the run without any call.

use std::sync::Arc;
use std::sync::atomic::{AtomicU8, Ordering};
use std::time::Duration;

use chrono::{DateTime, Utc};
use tokio::sync::OwnedSemaphorePermit;

use super::executor::Execution;
use super::gateway::{Gateway, UseCaseError};
use super::ports::{PortError, PortResult};
use super::run::Driven;

const WAITING: u8 = 0;
const CALLING: u8 = 1;
const LEFT: u8 = 2;

/// Whether a sync caller still waits for its Run, as far as the first
/// provider call is concerned: whichever comes first (the call starting, or
/// the caller leaving) wins, atomically.
#[derive(Debug)]
pub struct CallerPresence {
    state: AtomicU8,
}

impl CallerPresence {
    pub fn new() -> Arc<CallerPresence> {
        Arc::new(CallerPresence {
            state: AtomicU8::new(WAITING),
        })
    }

    /// Right before a provider call: `false` when the caller left before
    /// any call started (then no call may start). Once a call started, a
    /// later hang-up no longer stops the chain.
    pub fn start_call(&self) -> bool {
        match self
            .state
            .compare_exchange(WAITING, CALLING, Ordering::SeqCst, Ordering::SeqCst)
        {
            Ok(_) => true,
            Err(state) => state == CALLING,
        }
    }

    /// The caller hung up before any provider call started.
    pub fn left(&self) -> bool {
        self.state.load(Ordering::SeqCst) == LEFT
    }

    fn leave(&self) {
        let _ = self
            .state
            .compare_exchange(WAITING, LEFT, Ordering::SeqCst, Ordering::SeqCst);
    }
}

/// Marks the caller gone when the Run's handler future is dropped (or ends).
struct LeaveOnDrop(Option<Arc<CallerPresence>>);

impl Drop for LeaveOnDrop {
    fn drop(&mut self) {
        if let Some(presence) = &self.0 {
            presence.leave();
        }
    }
}

impl Gateway {
    /// One slot of the per-replica cap of sync Runs; refused (UNAVAILABLE,
    /// retry with the same request id, possibly on the other replica) when
    /// the replica is full.
    pub(crate) fn detached_permit(&self) -> Result<OwnedSemaphorePermit, UseCaseError> {
        self.detached_runs().try_acquire_owned().map_err(|_| {
            tracing::warn!(
                limit = self.settings.max_detached_runs,
                "sync run refused: the replica is at its limit"
            );
            UseCaseError::Unavailable(
                "this gateway replica runs its maximum of sync requests; retry with the same \
                 request id"
                    .into(),
            )
        })
    }

    /// `drive` on its own task, holding `permit` until it ends.
    pub(crate) async fn drive_detached(
        &self,
        exec: Execution,
        started: DateTime<Utc>,
        permit: OwnedSemaphorePermit,
    ) -> PortResult<Driven> {
        let _left = LeaveOnDrop(exec.caller.clone());
        let gateway = self.clone();
        tokio::spawn(async move {
            let _permit = permit;
            gateway.drive(&exec, started).await
        })
        .await
        .unwrap_or_else(|error| Err(PortError::Storage(format!("run task failed: {error}"))))
    }

    /// Waits until every detached run ended, at most `within`; `false` when
    /// some were still running. Call after the gRPC server stopped taking
    /// requests.
    pub async fn drain_detached(&self, within: Duration) -> bool {
        let all = self.settings.max_detached_runs.max(1);
        match tokio::time::timeout(within, self.detached_runs().acquire_many_owned(all)).await {
            Ok(Ok(_all)) => true,
            Ok(Err(_)) => true,
            Err(_) => false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_caller_that_left_first_blocks_every_call() {
        let presence = CallerPresence::new();
        assert!(!presence.left());
        drop(LeaveOnDrop(Some(presence.clone())));
        assert!(presence.left());
        assert!(!presence.start_call());
        assert!(!presence.start_call());
    }

    #[test]
    fn a_call_that_started_first_is_not_stopped_by_a_hang_up() {
        let presence = CallerPresence::new();
        assert!(presence.start_call());
        drop(LeaveOnDrop(Some(presence.clone())));
        assert!(
            !presence.left(),
            "a hang-up after the first call is not a leave"
        );
        assert!(
            presence.start_call(),
            "the chain goes on after the first call"
        );
    }
}
