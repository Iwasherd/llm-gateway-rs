//! Admission shared by Run and Submit: validation, rule lookup, deadline.

use std::sync::Arc;

use chrono::{DateTime, Duration, Utc};

use crate::domain::admission::{AdmissionError, check_images, check_schema, check_subjects};
use crate::domain::request::{AiInput, Mode, RequestMeta};
use crate::domain::rules::OperationRule;

use super::gateway::{Gateway, UseCaseError};
use super::ports::RequestRow;

/// A request the caller sent, already mapped from the transport.
#[derive(Clone, Debug)]
pub struct Submission {
    pub caller: String,
    pub meta: RequestMeta,
    pub input: AiInput,
    /// `sha256:<hex>` of the canonical request (computed by the interface).
    pub input_hash: String,
    /// The transport deadline of a sync call, when shorter than the rule's.
    pub transport_timeout_ms: Option<u64>,
}

/// A request that passed admission.
#[derive(Clone, Debug)]
pub struct Admitted {
    pub rule: Arc<OperationRule>,
    pub deadline_ms: u32,
    pub deadline_at: DateTime<Utc>,
}

/// Admission outcome when the request id may already exist.
pub(crate) enum Admission {
    New(Admitted),
    /// Refused by the current rules, but this id was accepted earlier with
    /// the same input: answer from that row (replay or status), never
    /// FAILED_PRECONDITION, since the request may already have run.
    Existing(Box<RequestRow>),
}

impl Gateway {
    /// `admit`, except that a FAILED_PRECONDITION refusal of an id that
    /// already exists becomes that row (or ALREADY_EXISTS on another input).
    /// So FAILED_PRECONDITION always means "nothing was inserted or ran".
    pub(crate) async fn admit_or_existing(
        &self,
        submission: &Submission,
        mode: Mode,
        now: DateTime<Utc>,
    ) -> Result<Admission, UseCaseError> {
        match self.admit(submission, mode, now) {
            Ok(admitted) => Ok(Admission::New(admitted)),
            Err(AdmissionError::Precondition(message)) => {
                match self.ports.requests.get(submission.meta.request_id).await? {
                    // FAILED_PRECONDITION: nothing was inserted or ran.
                    None => Err(UseCaseError::Admission(AdmissionError::Precondition(
                        message,
                    ))),
                    Some(row) if !self.visible_to(&submission.caller, &row) => {
                        Err(UseCaseError::NotFound)
                    }
                    Some(row) if row.input_hash != submission.input_hash => {
                        Err(UseCaseError::Conflict)
                    }
                    Some(row) => Ok(Admission::Existing(Box::new(row))),
                }
            }
            Err(error) => Err(error.into()),
        }
    }

    pub(crate) fn admit(
        &self,
        submission: &Submission,
        mode: Mode,
        now: DateTime<Utc>,
    ) -> Result<Admitted, AdmissionError> {
        let meta = &submission.meta;
        if meta.mode != mode {
            return Err(AdmissionError::Invalid(format!(
                "meta.mode must be {} for this call",
                mode.db_name()
            )));
        }
        // FAILED_PRECONDITION is returned only from here, before the
        // `ai.requests` insert and any provider call (see
        // `AdmissionError::Precondition`).
        let rule = self.config().rule(&meta.operation).ok_or_else(|| {
            AdmissionError::Precondition(format!("unknown operation {}", meta.operation))
        })?;
        check_subjects(&meta.subject_ids)?;
        check_schema(&submission.input)?;
        let transport = match mode {
            Mode::Sync => submission.transport_timeout_ms,
            Mode::Async => None,
        };
        let deadline_ms = rule.deadline_ms(meta.deadline_ms, transport);
        let deadline_at = now + Duration::milliseconds(i64::from(deadline_ms));
        check_images(
            &submission.input,
            deadline_at.timestamp_millis().max(0) as u64,
            &self.settings.image_hosts,
        )?;
        if rule.enabled_steps().next().is_none() {
            // Admission only (before any insert).
            return Err(AdmissionError::Precondition(format!(
                "operation {} has no enabled route step",
                rule.operation
            )));
        }
        Ok(Admitted {
            rule,
            deadline_ms,
            deadline_at,
        })
    }
}
