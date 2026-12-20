//! Sync `Run` and the lease-holding driver the async worker shares.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration as StdDuration, Instant};

use chrono::Utc;
use tokio::sync::OwnedSemaphorePermit;
use uuid::Uuid;

use crate::domain::error_class::ErrorClass;
use crate::domain::request::{
    AttemptSummary, FailureCause, FinalResult, Mode, Outcome, RequestState,
};

use super::admission::{Admission, Submission};
use super::detached::CallerPresence;
use super::executor::{Executed, Execution, ExecutionReport};
use super::gateway::{Gateway, UseCaseError};
use super::lease::{AbortOnDrop, LeaseClock};
use super::ports::{Answered, Fence, NewRequest, PortResult, RequestRow, StoredResult};

/// What `Run` answers.
#[derive(Clone, Debug)]
pub struct RunOutcome {
    pub result: StoredResult,
    pub attempts: Vec<AttemptSummary>,
    pub replayed: bool,
}

/// How often a waiting duplicate call re-reads the request row (a holder
/// retries a held answer at the same cadence, `bookkeeping::HOLD_RETRY`).
pub(crate) const WAIT_POLL: StdDuration = StdDuration::from_millis(250);

impl Gateway {
    pub async fn run(&self, submission: Submission) -> Result<RunOutcome, UseCaseError> {
        let now = Utc::now();
        let admitted = match self.admit_or_existing(&submission, Mode::Sync, now).await? {
            Admission::New(admitted) => admitted,
            Admission::Existing(row) if row.state.is_terminal() => {
                return self.replay(row.id).await;
            }
            Admission::Existing(_) => {
                // Still running: the caller polls Get.
                return Err(UseCaseError::Unavailable(
                    "the request is still running; call Get with the same request id".into(),
                ));
            }
        };
        // Before the insert: a full replica refuses without leaving a row.
        let permit = self.detached_permit()?;
        let owner = self.new_lease_owner();
        let new = NewRequest {
            caller: submission.caller.clone(),
            mode: Mode::Sync,
            channel: admitted.rule.channel.clone(),
            priority: admitted.rule.priority,
            state: RequestState::Running,
            input_hash: submission.input_hash.clone(),
            meta: submission.meta.clone(),
            deadline_at: admitted.deadline_at,
            lease_owner: Some(owner.clone()),
            lease_ttl: Some(self.settings.lease_ttl),
            job: None,
        };
        let exec = Execution {
            request_id: submission.meta.request_id,
            mode: Mode::Sync,
            meta: Arc::new(submission.meta.clone()),
            input: Arc::new(submission.input.clone()),
            rule: admitted.rule.clone(),
            deadline_at: admitted.deadline_at,
            queue_ms: 0,
            lease_owner: owner,
            lease_from: Instant::now(),
            caller: Some(CallerPresence::new()),
        };
        let id = exec.request_id;
        if self.ports.requests.insert(&new).await?.is_some() {
            let driven = self.drive_detached(exec, Utc::now(), permit).await?;
            return self.sync_outcome(id, driven).await;
        }
        self.join_existing(exec, &submission, permit).await
    }

    /// A request id that already exists: replay, take over, or wait. A
    /// takeover of a holder with an unfinished attempt waits a lease TTL
    /// past its expiry (`take_lease`): that holder may still be storing a
    /// paid answer, and it retries at this loop's cadence.
    async fn join_existing(
        &self,
        mut exec: Execution,
        submission: &Submission,
        permit: OwnedSemaphorePermit,
    ) -> Result<RunOutcome, UseCaseError> {
        let wait_until = exec.deadline_at;
        let mut completed = self.signals().subscribe_completed();
        loop {
            let row = self
                .ports
                .requests
                .get(exec.request_id)
                .await?
                .ok_or(UseCaseError::NotFound)?;
            if !self.visible_to(&submission.caller, &row) {
                return Err(UseCaseError::NotFound);
            }
            if row.input_hash != submission.input_hash {
                return Err(UseCaseError::Conflict);
            }
            if row.state.is_terminal() {
                return self.replay(exec.request_id).await;
            }
            let now = Utc::now();
            // A sync holder that vanished: take over and continue its chain.
            // Whether its lease ran out is the database's call (its clock).
            if row.mode == Mode::Sync {
                exec.deadline_at = row.deadline_at;
                exec.lease_from = Instant::now();
                if self
                    .ports
                    .requests
                    .take_lease(exec.request_id, &exec.lease_owner, self.settings.lease_ttl)
                    .await?
                    .is_some()
                {
                    self.ports
                        .requests
                        .mark_unfinished_lost(exec.request_id, Fence::Owner(&exec.lease_owner))
                        .await?;
                    let id = exec.request_id;
                    let driven = self.drive_detached(exec, now, permit).await?;
                    return self.sync_outcome(id, driven).await;
                }
            }
            if now >= wait_until {
                return Err(UseCaseError::Unavailable(
                    "the request is still running; call Get with the same request id".into(),
                ));
            }
            let id = exec.request_id;
            let _ = tokio::time::timeout(WAIT_POLL, async {
                while let Ok(done) = completed.recv().await {
                    if done == id {
                        return;
                    }
                }
            })
            .await;
        }
    }

    pub(crate) async fn replay(&self, id: Uuid) -> Result<RunOutcome, UseCaseError> {
        let result = self
            .ports
            .requests
            .result(id)
            .await?
            .ok_or(UseCaseError::NotFound)?;
        let attempts = self
            .ports
            .requests
            .attempts(id)
            .await?
            .into_iter()
            .map(|a| AttemptSummary {
                attempt: a.attempt,
                route: a.route,
                provider: a.provider,
                model: a.model,
                latency_ms: a.latency_ms,
                ok: a.outcome.as_deref() == Some("ok"),
                error: a.error_class,
                fallback_reason: a.fallback_reason,
            })
            .collect();
        Ok(RunOutcome {
            result,
            attempts,
            replayed: true,
        })
    }

    /// Holds the lease (renewing it, listening for cancels), executes, and
    /// writes the result. The caller must already hold the lease. A lease
    /// lost on the way (another holder took over) ends the drive without any
    /// write. A lease that ran out because renewals kept failing stops the
    /// chain before its next provider call; an attempt already in flight
    /// finishes, and its result is written only while `lease_owner` is still
    /// this holder (`Fence::Owner` checks the owner, not `lease_until`: an
    /// expired lease nobody took over still writes). The renewer keeps
    /// running until the result is written.
    pub(crate) async fn drive(
        &self,
        exec: &Execution,
        started: chrono::DateTime<Utc>,
    ) -> PortResult<Driven> {
        let registration = self.signals().register_cancel(exec.request_id);
        let mut cancel_rx = registration.receiver();
        let lease_lost = Arc::new(AtomicBool::new(false));
        let ttl = self.settings.lease_ttl;
        let lease = LeaseClock::new(exec.lease_from, ttl);
        let renewer = {
            let gateway = self.clone();
            let id = exec.request_id;
            let owner = exec.lease_owner.clone();
            let cancel_tx = registration.sender();
            let lease_lost = lease_lost.clone();
            let lease = lease.clone();
            let period = (self.settings.lease_ttl / 3).max(StdDuration::from_millis(100));
            AbortOnDrop(tokio::spawn(async move {
                loop {
                    tokio::time::sleep(period).await;
                    // Before the round trip: the database's `now() + ttl`
                    // is no earlier than this instant + ttl.
                    let sent = Instant::now();
                    // Bounded: a hung pool must not hide a lease running out.
                    let renewal = tokio::time::timeout(
                        period,
                        gateway.ports.requests.renew_lease(id, &owner, ttl),
                    )
                    .await;
                    match renewal {
                        Ok(Ok(renewal)) if renewal.held && !renewal.cancel_requested => {
                            lease.extend(sent, ttl);
                        }
                        Ok(Ok(renewal)) => {
                            if !renewal.held {
                                lease_lost.store(true, Ordering::SeqCst);
                            }
                            let _ = cancel_tx.send(true);
                            return;
                        }
                        Ok(Err(error)) => tracing::warn!(%error, "lease renewal failed"),
                        Err(_) => tracing::warn!("lease renewal timed out"),
                    }
                    // Keeps trying: a renewal that lands while nobody took
                    // over makes the lease live again.
                    if !lease.live() {
                        tracing::warn!(request_id = %id, "lease ran out while renewals failed");
                    }
                }
            }))
        };
        let executed = self.execute(exec, &lease, &mut cancel_rx).await;
        if lease_lost.load(Ordering::SeqCst) {
            tracing::warn!(request_id = %exec.request_id, "lease lost; leaving the request to its new holder");
            return Ok(Driven::LeaseLost);
        }
        let report = match executed {
            Ok(Executed::Report(report)) => report,
            Ok(stopped @ (Executed::LeaseLost | Executed::CallerLeft)) => {
                // Nothing more was called. Free the lease if it is still
                // ours, so a retry or a redelivery continues the chain.
                let _ = self
                    .ports
                    .requests
                    .release_lease(exec.request_id, &exec.lease_owner)
                    .await;
                if matches!(stopped, Executed::LeaseLost) {
                    tracing::warn!(request_id = %exec.request_id, "lease ran out before a provider call; stopped");
                }
                return Ok(Driven::LeaseExpired);
            }
            Err(error) => {
                // Leave the attempts to the reconciler and the request to a
                // retry (sync) or a redelivery (async).
                let _ = self
                    .ports
                    .requests
                    .release_lease(exec.request_id, &exec.lease_owner)
                    .await;
                return Err(error);
            }
        };
        // Retried while the answer is held; the renewer still runs, so a
        // retry outlasting the TTL does not invite a takeover.
        let completion = &Completion {
            id: exec.request_id,
            mode: exec.mode,
            operation: &exec.rule.operation,
            channel: &exec.rule.channel,
            started,
        };
        // Tries started: a try that errored or timed out (its future dropped
        // mid-COMMIT) may have committed, so any try after the first that
        // finds the request no longer ours means the stored result decides.
        let tries_started = AtomicUsize::new(0);
        let (tries, result, answered) = (&tries_started, &report.result, report.answered.as_ref());
        let fence = Fence::Owner(&exec.lease_owner);
        let write = move || async move {
            tries.fetch_add(1, Ordering::SeqCst);
            self.complete(completion, result, answered, fence).await
        };
        let mut written = self.retry_write("finish", exec.deadline_at, write).await;
        if written.is_err() && report.result.outcome == Outcome::Completed {
            // A paid answer that still cannot be stored: keep the lease and
            // keep trying (every `HOLD_RETRY`, the cadence of a joiner's
            // poll) until the deadline. The renewals may fail too, and the
            // lease may run out by the database clock; a takeover still
            // waits a TTL past that (this attempt is unfinished), and a
            // database that is back lets this retry land first. So the
            // answer is not paid for twice unless this process stays cut
            // off from the database for a whole TTL while others reach it.
            written = self.retry_until(exec.deadline_at, write).await;
        }
        drop(renewer);
        drop(registration);
        match written? {
            true => Ok(Driven::Done(report)),
            // An earlier try may have committed with its reply lost: the
            // stored result decides, not a lost lease.
            false if tries_started.load(Ordering::SeqCst) > 1 => Ok(Driven::Stored),
            false => Ok(Driven::LeaseLost),
        }
    }

    /// Writes a final result once and wakes local waiters. A `Get` that waits
    /// re-reads the request row every `GET_POLL` (and wakes at once for a
    /// request finished on this replica); nothing is pushed across replicas.
    pub(crate) async fn complete(
        &self,
        target: &Completion<'_>,
        result: &FinalResult,
        answered: Option<&Answered>,
        fence: Fence<'_>,
    ) -> PortResult<bool> {
        let written = self
            .ports
            .requests
            .finish(target.id, result, answered, fence)
            .await?;
        if written {
            let seconds = (Utc::now() - target.started).num_milliseconds().max(0) as f64 / 1000.0;
            self.ports.telemetry.request_finished(
                target.operation,
                target.channel,
                target.mode,
                result.outcome,
                result.route,
                seconds,
            );
        }
        self.signals().completed(target.id);
        Ok(written)
    }

    /// Finishes an open request without running it (deadline, cancel).
    pub(crate) async fn complete_row(
        &self,
        row: &RequestRow,
        result: &FinalResult,
        fence: Fence<'_>,
    ) -> PortResult<bool> {
        self.ports
            .requests
            .mark_unfinished_lost(row.id, fence)
            .await?;
        self.complete(
            &Completion {
                id: row.id,
                mode: row.mode,
                operation: &row.operation,
                channel: &row.channel,
                started: row.admitted_at,
            },
            result,
            None,
            fence,
        )
        .await
    }

    pub(crate) fn timeout_result() -> FinalResult {
        FinalResult::failed(FailureCause::Class(ErrorClass::Timeout))
    }
}

/// The request a final result belongs to.
pub(crate) struct Completion<'a> {
    pub id: Uuid,
    pub mode: Mode,
    pub operation: &'a str,
    pub channel: &'a str,
    pub started: chrono::DateTime<Utc>,
}

/// How a drive ended.
pub(crate) enum Driven {
    Done(ExecutionReport),
    /// Another holder took the lease: nothing was written.
    LeaseLost,
    /// The lease ran out (renewals failed) or the start of the next attempt
    /// was fenced: nothing more was called or written; run it again.
    LeaseExpired,
    /// The result write reported "already finished" after an earlier try
    /// failed: that try may have committed. The stored result is the answer.
    Stored,
}

impl Gateway {
    async fn sync_outcome(&self, id: Uuid, driven: Driven) -> Result<RunOutcome, UseCaseError> {
        let moved = || {
            UseCaseError::Unavailable(
                "the request moved to another holder; call Get with the same request id".into(),
            )
        };
        match driven {
            Driven::Done(report) => Ok(fresh(report)),
            Driven::Stored => match self.ports.requests.result(id).await? {
                Some(_) => self.replay(id).await,
                None => Err(moved()),
            },
            Driven::LeaseLost => Err(moved()),
            Driven::LeaseExpired => Err(UseCaseError::Unavailable(
                "the request stopped before its next provider call; a retried Run with the same \
                 request id continues it, otherwise the deadline sweep fails it"
                    .into(),
            )),
        }
    }
}

fn fresh(report: ExecutionReport) -> RunOutcome {
    let result = &report.result;
    RunOutcome {
        result: StoredResult {
            outcome: result.outcome,
            answer_json: result.answer_text.clone().filter(|_| result.answer_is_json),
            answer_text: result
                .answer_text
                .clone()
                .filter(|_| !result.answer_is_json),
            route: result.route,
            provider: result.provider.clone(),
            model: result.model.clone(),
            usage: result.usage.clone(),
            failure: result.failure,
        },
        attempts: report.attempts,
        replayed: false,
    }
}
