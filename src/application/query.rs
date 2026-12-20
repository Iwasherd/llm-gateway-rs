//! `Get`, `Cancel` and `CancelSubject`.

use std::time::Duration as StdDuration;

use uuid::Uuid;

use crate::domain::request::{FinalResult, Outcome, RequestState};

use super::gateway::{Gateway, UseCaseError};
use super::ports::{Fence, PortResult, RequestRow};
use super::run::RunOutcome;

/// `llmgw.v1.Status` without UNSPECIFIED.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Status {
    Queued,
    Running,
    Completed,
    Failed,
    Cancelled,
    Refused,
}

impl Status {
    pub fn of_outcome(outcome: Outcome) -> Status {
        match outcome {
            Outcome::Completed => Status::Completed,
            Outcome::Failed => Status::Failed,
            Outcome::Cancelled => Status::Cancelled,
            Outcome::Refused => Status::Refused,
        }
    }

    pub fn is_terminal(self) -> bool {
        !matches!(self, Status::Queued | Status::Running)
    }
}

/// Long-poll cap of `Get` (gateway.proto).
pub const MAX_GET_WAIT: StdDuration = StdDuration::from_secs(30);
/// Fallback re-read while waiting (completion on another replica).
const GET_POLL: StdDuration = StdDuration::from_secs(1);

#[derive(Clone, Debug)]
pub struct GetOutcome {
    pub status: Status,
    pub result: Option<RunOutcome>,
}

impl Gateway {
    /// Whether `caller` may see or cancel `row`: the shared callers see every
    /// request, any other caller only its own. Others get NOT_FOUND, as if
    /// the id did not exist, so ids cannot be probed across callers.
    pub(crate) fn visible_to(&self, caller: &str, row: &RequestRow) -> bool {
        self.settings
            .shared_callers
            .iter()
            .any(|name| name == caller)
            || row.caller == caller
    }

    async fn visible_row(&self, caller: &str, id: Uuid) -> Result<RequestRow, UseCaseError> {
        match self.ports.requests.get(id).await? {
            Some(row) if self.visible_to(caller, &row) => Ok(row),
            _ => Err(UseCaseError::NotFound),
        }
    }

    pub(crate) async fn status_of(&self, row: &RequestRow) -> PortResult<Status> {
        Ok(match row.state {
            RequestState::Queued => Status::Queued,
            RequestState::Running => Status::Running,
            _ => match self.ports.requests.result(row.id).await? {
                Some(result) => Status::of_outcome(result.outcome),
                None => match row.state {
                    RequestState::Cancelled => Status::Cancelled,
                    RequestState::Completed => Status::Completed,
                    _ => Status::Failed,
                },
            },
        })
    }

    pub async fn get(
        &self,
        caller: &str,
        id: Uuid,
        wait: StdDuration,
    ) -> Result<GetOutcome, UseCaseError> {
        let until = tokio::time::Instant::now() + wait.min(MAX_GET_WAIT);
        let mut completed = self.signals().subscribe_completed();
        loop {
            let row = self.visible_row(caller, id).await?;
            if row.state.is_terminal() {
                let outcome = self.replay(id).await?;
                return Ok(GetOutcome {
                    status: Status::of_outcome(outcome.result.outcome),
                    result: Some(RunOutcome {
                        replayed: false,
                        ..outcome
                    }),
                });
            }
            let now = tokio::time::Instant::now();
            if now >= until {
                return Ok(GetOutcome {
                    status: self.status_of(&row).await?,
                    result: None,
                });
            }
            let step = (until - now).min(GET_POLL);
            let _ = tokio::time::timeout(step, async {
                while let Ok(done) = completed.recv().await {
                    if done == id {
                        return;
                    }
                }
            })
            .await;
        }
    }

    /// Cancels an open request. A queued one ends at once; a running one is
    /// stopped by its holder (at once on this replica, within a lease
    /// renewal period on another).
    pub async fn cancel(&self, caller: &str, id: Uuid) -> Result<Status, UseCaseError> {
        self.visible_row(caller, id).await?;
        self.cancel_any(id).await
    }

    async fn cancel_any(&self, id: Uuid) -> Result<Status, UseCaseError> {
        let state = self
            .ports
            .requests
            .request_cancel(id)
            .await?
            .ok_or(UseCaseError::NotFound)?;
        let row = self
            .ports
            .requests
            .get(id)
            .await?
            .ok_or(UseCaseError::NotFound)?;
        // Fenced in the database (no live lease, by its clock): a request
        // with a live holder is left to that holder, told at once when it
        // runs on this replica.
        let written = matches!(state, RequestState::Queued | RequestState::Running)
            && self
                .complete_row(&row, &FinalResult::cancelled(), Fence::Free)
                .await?;
        if !written && state == RequestState::Running {
            self.signals().cancel_local(id);
        }
        let row = self
            .ports
            .requests
            .get(id)
            .await?
            .ok_or(UseCaseError::NotFound)?;
        Ok(self.status_of(&row).await?)
    }

    /// Cancels every open request about a subject (for example when the
    /// subject asks for its data to be deleted). Returns how many ended.
    pub async fn cancel_subject(&self, subject: Uuid) -> Result<u32, UseCaseError> {
        let open = self.ports.requests.open_for_subject(subject).await?;
        let mut cancelled = 0u32;
        for id in open {
            match self.cancel_any(id).await {
                Ok(_) => cancelled += 1,
                Err(UseCaseError::NotFound) => {}
                Err(error) => return Err(error),
            }
        }
        Ok(cancelled)
    }
}
