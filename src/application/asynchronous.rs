//! Async `Submit` and the job workers. The queue adapter claims a job and
//! calls these use cases; the returned disposition tells it to ack or release.

use std::sync::Arc;
use std::time::{Duration as StdDuration, Instant};

use chrono::Utc;
use uuid::Uuid;

use crate::domain::request::{AiInput, FinalResult, Mode, RequestMeta, RequestState};

use super::admission::{Admission, Submission};
use super::executor::Execution;
use super::gateway::{Gateway, UseCaseError};
use super::ports::{Fence, JobMessage, NewRequest, PortError, RequestRow};
use super::query::Status;
use super::run::Driven;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SubmitOutcome {
    pub status: Status,
    pub replayed: bool,
}

/// What the queue adapter does with a claimed job.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Disposition {
    Ack,
    /// Processing failed: release the job and try again (the delivery counts
    /// towards the adapter's poison-message cap).
    Requeue,
    /// The database was unreachable: release without counting (an outage
    /// must not drop every job as poison).
    Backoff,
    /// Release after the delay without counting it as a failure (a lease
    /// that ran out mid-chain: the next delivery continues the chain).
    Defer(StdDuration),
}

/// An unreachable dependency is an outage (release, not counted); any other
/// failure counts towards the poison cap.
fn retry_disposition(error: &PortError) -> Disposition {
    match error {
        PortError::Unreachable(_) => Disposition::Backoff,
        PortError::Storage(_) => Disposition::Requeue,
    }
}

/// How long a worker waits between checks while another holder's lease is
/// still live.
const LEASE_WAIT: StdDuration = StdDuration::from_millis(500);

impl Gateway {
    pub async fn submit(&self, submission: Submission) -> Result<SubmitOutcome, UseCaseError> {
        let now = Utc::now();
        let admitted = match self
            .admit_or_existing(&submission, Mode::Async, now)
            .await?
        {
            Admission::New(admitted) => admitted,
            Admission::Existing(row) => return self.submit_replay(&row).await,
        };
        // The request and its job are stored in one transaction: a request
        // is never queued without a job, nor a job without a request.
        let new = NewRequest {
            caller: submission.caller.clone(),
            mode: Mode::Async,
            channel: admitted.rule.channel.clone(),
            priority: admitted.rule.priority,
            state: RequestState::Queued,
            input_hash: submission.input_hash.clone(),
            meta: submission.meta.clone(),
            deadline_at: admitted.deadline_at,
            lease_owner: None,
            lease_ttl: None,
            job: Some(JobMessage {
                meta: submission.meta.clone(),
                input: submission.input.clone(),
                priority: admitted.rule.priority,
            }),
        };
        let id = submission.meta.request_id;
        if self.ports.requests.insert(&new).await?.is_none() {
            // Lost a race with the same id (or a retry): answer from the row.
            let row = self
                .ports
                .requests
                .get(id)
                .await?
                .ok_or(UseCaseError::NotFound)?;
            if !self.visible_to(&submission.caller, &row) {
                return Err(UseCaseError::NotFound);
            }
            if row.input_hash != submission.input_hash {
                return Err(UseCaseError::Conflict);
            }
            return self.submit_replay(&row).await;
        }
        Ok(SubmitOutcome {
            status: Status::Queued,
            replayed: false,
        })
    }

    /// A Submit of an id that already exists: its status, nothing more. The
    /// job was stored with the request, so there is nothing to publish again.
    async fn submit_replay(&self, row: &RequestRow) -> Result<SubmitOutcome, UseCaseError> {
        Ok(SubmitOutcome {
            status: self.status_of(row).await?,
            replayed: true,
        })
    }

    /// One claimed job. `input_hash` is the adapter's hash of the decoded
    /// body; a body that does not match the admitted row is dropped.
    pub async fn handle_job(
        &self,
        meta: RequestMeta,
        input: AiInput,
        input_hash: String,
        redelivered: bool,
    ) -> Disposition {
        match self
            .process_job(meta, input, &input_hash, redelivered)
            .await
        {
            Ok(None) => Disposition::Ack,
            Ok(Some(delay)) => Disposition::Defer(delay),
            Err(error) => {
                tracing::warn!(%error, "job processing failed; requeueing");
                tokio::time::sleep(StdDuration::from_secs(1)).await;
                retry_disposition(&error)
            }
        }
    }

    /// `Some(delay)` when the job should be released and run again later.
    async fn process_job(
        &self,
        meta: RequestMeta,
        input: AiInput,
        input_hash: &str,
        redelivered: bool,
    ) -> Result<Option<StdDuration>, PortError> {
        let id = meta.request_id;
        let owner = self.new_lease_owner();
        let (row, lease_from) = loop {
            let Some(row) = self.ports.requests.get(id).await? else {
                tracing::warn!(request_id = %id, "job for an unknown request dropped");
                return Ok(None);
            };
            if row.input_hash != input_hash {
                // Not the body that was admitted (a forged or corrupted
                // message): never run it.
                tracing::warn!(request_id = %id, "job body does not match the admitted request; dropped");
                return Ok(None);
            }
            if row.state.is_terminal() {
                return Ok(None);
            }
            let now = Utc::now();
            // Without the lease: these writes only land while nobody holds
            // a live one.
            if row.cancel_requested {
                self.complete_row(&row, &FinalResult::cancelled(), Fence::Free)
                    .await?;
                return Ok(None);
            }
            if now >= row.deadline_at {
                self.complete_row(&row, &Gateway::timeout_result(), Fence::Free)
                    .await?;
                return Ok(None);
            }
            let sent = Instant::now();
            if let Some(taken) = self
                .ports
                .requests
                .take_lease(id, &owner, self.settings.lease_ttl)
                .await?
            {
                break (taken, sent);
            }
            // Another worker still holds a live lease (a duplicate delivery).
            tokio::time::sleep(LEASE_WAIT).await;
        };
        let fence = Fence::Owner(&owner);
        let lost = self.ports.requests.mark_unfinished_lost(id, fence).await?;
        if redelivered || !lost.is_empty() {
            tracing::info!(request_id = %id, lost = lost.len(), "continuing a redelivered job");
        }
        let Some(rule) = self.config().rule(&row.operation) else {
            let result =
                FinalResult::failed(crate::domain::request::FailureCause::AllRoutesUnavailable);
            self.complete_row(&row, &result, fence).await?;
            return Ok(None);
        };
        let now = Utc::now();
        let queue_ms = (now - row.admitted_at).num_milliseconds().max(0) as u64;
        self.ports
            .telemetry
            .queue_wait(row.priority, &row.operation, queue_ms as f64 / 1000.0);
        let exec = Execution {
            request_id: id,
            mode: Mode::Async,
            meta: Arc::new(meta),
            input: Arc::new(input),
            rule,
            deadline_at: row.deadline_at,
            queue_ms,
            lease_owner: owner.clone(),
            lease_from,
            caller: None,
        };
        match self.drive(&exec, row.admitted_at).await? {
            // `Stored`: the result row exists (an ambiguous commit).
            Driven::Done(_) | Driven::LeaseLost | Driven::Stored => Ok(None),
            // Released: the next delivery takes the lease over and continues
            // the chain (or finds the request finished by its new holder).
            Driven::LeaseExpired => Ok(Some(LEASE_WAIT)),
        }
    }

    /// A job whose deadline passed while it waited in the queue: the request
    /// fails with a timeout. `Fence::Free` lets the write land only while no
    /// live lease exists by the database's clock; a live holder finishes it.
    pub async fn handle_expired(&self, request_id: Uuid) -> Disposition {
        let outcome = async {
            if let Some(row) = self.ports.requests.get(request_id).await?
                && !row.state.is_terminal()
            {
                self.complete_row(&row, &Gateway::timeout_result(), Fence::Free)
                    .await?;
            }
            Ok::<(), PortError>(())
        }
        .await;
        match outcome {
            Ok(()) => Disposition::Ack,
            Err(error) => {
                tracing::warn!(%error, "expired job handling failed; releasing");
                tokio::time::sleep(StdDuration::from_secs(1)).await;
                retry_disposition(&error)
            }
        }
    }
}
