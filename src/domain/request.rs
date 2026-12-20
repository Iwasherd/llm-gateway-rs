//! The request a caller sends (domain twin of `RequestMeta` and `AiInput`),
//! its states and its outcome.

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::error_class::ErrorClass;
use super::route::Route;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Mode {
    Sync,
    Async,
}

impl Mode {
    pub fn db_name(self) -> &'static str {
        match self {
            Mode::Sync => "sync",
            Mode::Async => "async",
        }
    }

    pub fn from_db_name(name: &str) -> Option<Mode> {
        match name {
            "sync" => Some(Mode::Sync),
            "async" => Some(Mode::Async),
            _ => None,
        }
    }
}

/// `RequestMeta` after validation. Stored as `ai.requests.meta` (no prompt
/// text in it). Every id is optional context; the gateway only interprets
/// `subject_ids` (quota subjects) and records `tenant_id` in the usage ledger.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RequestMeta {
    pub request_id: Uuid,
    pub operation: String,
    pub mode: Mode,
    /// The caller's priority hint; the rule's priority is authoritative.
    pub priority_hint: Option<String>,
    /// The caller's channel hint; the rule's channel is authoritative.
    pub channel_hint: String,
    /// Who pays.
    pub tenant_id: Option<Uuid>,
    pub actor_id: Option<Uuid>,
    /// Quota subjects; sorted and unique.
    pub subject_ids: Vec<Uuid>,
    pub plan_code: String,
    /// The plan's override of the rule's daily per-subject limit.
    pub daily_subject_limit_override: Option<u32>,
    pub deadline_ms: u32,
    pub sticky_key: Option<String>,
    pub trace_parent: String,
    pub prompt_version: String,
    pub caller_ref: String,
}

impl RequestMeta {
    /// The quota and the ledger have one subject column: the first subject.
    pub fn first_subject(&self) -> Option<Uuid> {
        self.subject_ids.first().copied()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PromptPart {
    pub text: String,
    pub cacheable: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ImageRef {
    pub url: String,
    pub sha256: String,
    pub size_bytes: u32,
    pub content_type: String,
    pub expires_unix_ms: u64,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AiInput {
    pub system: String,
    pub parts: Vec<PromptPart>,
    pub response_schema_json: String,
    pub images: Vec<ImageRef>,
    pub reasoning_effort: String,
    pub max_output_tokens: u32,
}

impl AiInput {
    /// Characters of the prompt text, for the reservation estimate.
    pub fn prompt_chars(&self) -> u64 {
        let parts: usize = self.parts.iter().map(|p| p.text.chars().count()).sum();
        (self.system.chars().count() + parts) as u64
    }

    /// Estimated input tokens of the prompt text (Latin and other scripts
    /// counted separately, see `budget::estimate_input_tokens`).
    pub fn estimated_input_tokens(&self) -> u64 {
        let mut latin = 0u64;
        let mut other = 0u64;
        let texts =
            std::iter::once(self.system.as_str()).chain(self.parts.iter().map(|p| p.text.as_str()));
        for ch in texts.flat_map(str::chars) {
            if ch.is_ascii() || ('\u{00C0}'..='\u{024F}').contains(&ch) {
                latin += 1;
            } else {
                other += 1;
            }
        }
        super::budget::estimate_input_tokens(latin, other)
    }

    pub fn has_schema(&self) -> bool {
        !self.response_schema_json.trim().is_empty()
    }
}

/// Token usage reported by a provider.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Usage {
    pub reported: bool,
    pub input_tokens: u64,
    pub cache_read_tokens: u64,
    pub cache_write_tokens: u64,
    pub output_tokens: u64,
    pub reasoning_tokens: u64,
}

/// `ai.requests.state`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RequestState {
    Queued,
    Running,
    Completed,
    Failed,
    Cancelled,
}

impl RequestState {
    pub fn db_name(self) -> &'static str {
        match self {
            RequestState::Queued => "queued",
            RequestState::Running => "running",
            RequestState::Completed => "completed",
            RequestState::Failed => "failed",
            RequestState::Cancelled => "cancelled",
        }
    }

    pub fn from_db_name(name: &str) -> Option<RequestState> {
        match name {
            "queued" => Some(RequestState::Queued),
            "running" => Some(RequestState::Running),
            "completed" => Some(RequestState::Completed),
            "failed" => Some(RequestState::Failed),
            "cancelled" => Some(RequestState::Cancelled),
            _ => None,
        }
    }

    pub fn is_terminal(self) -> bool {
        matches!(
            self,
            RequestState::Completed | RequestState::Failed | RequestState::Cancelled
        )
    }
}

/// `ai.request_results.outcome`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
    Completed,
    Failed,
    Cancelled,
    Refused,
}

impl Outcome {
    pub fn db_name(self) -> &'static str {
        match self {
            Outcome::Completed => "completed",
            Outcome::Failed => "failed",
            Outcome::Cancelled => "cancelled",
            Outcome::Refused => "refused",
        }
    }

    pub fn from_db_name(name: &str) -> Option<Outcome> {
        match name {
            "completed" => Some(Outcome::Completed),
            "failed" => Some(Outcome::Failed),
            "cancelled" => Some(Outcome::Cancelled),
            "refused" => Some(Outcome::Refused),
            _ => None,
        }
    }

    /// The terminal request state of this outcome (a refusal is a failed
    /// request whose result says why).
    pub fn final_state(self) -> RequestState {
        match self {
            Outcome::Completed => RequestState::Completed,
            Outcome::Cancelled => RequestState::Cancelled,
            Outcome::Failed | Outcome::Refused => RequestState::Failed,
        }
    }
}

/// Why a failed request failed: a provider class, or no route could run.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FailureCause {
    Class(ErrorClass),
    AllRoutesUnavailable,
    /// Replay of a completed request whose answer retention already purged
    /// (never stored; produced when reading the result back).
    ResultPurged,
}

impl FailureCause {
    /// `ai.request_results.error_class`.
    pub fn db_name(self) -> String {
        match self {
            FailureCause::Class(class) => class
                .proto_name()
                .trim_start_matches("ERROR_CLASS_")
                .to_ascii_lowercase(),
            FailureCause::AllRoutesUnavailable => "all_routes_unavailable".to_owned(),
            FailureCause::ResultPurged => "result_purged".to_owned(),
        }
    }

    pub fn from_db_name(name: &str) -> Option<FailureCause> {
        if name == "all_routes_unavailable" {
            return Some(FailureCause::AllRoutesUnavailable);
        }
        if name == "result_purged" {
            return Some(FailureCause::ResultPurged);
        }
        let proto = format!("ERROR_CLASS_{}", name.to_ascii_uppercase());
        ErrorClass::from_proto_name(&proto).map(FailureCause::Class)
    }

    /// Fixed operator text for `RunResponse.error_message`; never model
    /// output.
    pub fn message(self) -> &'static str {
        match self {
            FailureCause::AllRoutesUnavailable => "No route could serve the request.",
            FailureCause::ResultPurged => {
                "The stored answer was purged by retention; send a new request."
            }
            FailureCause::Class(class) => match class {
                ErrorClass::Timeout => "The request ran out of time.",
                ErrorClass::Refusal => "The model refused to answer.",
                ErrorClass::Cancelled => "The request was cancelled.",
                ErrorClass::InvalidOutput | ErrorClass::EmptyReply => {
                    "The model answer did not match the expected format."
                }
                ErrorClass::InvalidRequest => "The provider rejected the request as invalid.",
                _ => "The provider failed to answer.",
            },
        }
    }
}

/// The class name stored on attempts (`ai.request_attempts.error_class`).
pub fn error_class_db_name(class: ErrorClass) -> String {
    FailureCause::Class(class).db_name()
}

/// The final result of a request, as stored in `ai.request_results`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FinalResult {
    pub outcome: Outcome,
    /// The answer as returned (JSON text when the input had a schema).
    pub answer_text: Option<String>,
    pub answer_is_json: bool,
    pub route: Option<Route>,
    pub provider: Option<String>,
    pub model: Option<String>,
    pub usage: Option<Usage>,
    pub failure: Option<FailureCause>,
}

impl FinalResult {
    pub fn failed(cause: FailureCause) -> FinalResult {
        let outcome = match cause {
            FailureCause::Class(ErrorClass::Refusal) => Outcome::Refused,
            FailureCause::Class(ErrorClass::Cancelled) => Outcome::Cancelled,
            _ => Outcome::Failed,
        };
        FinalResult {
            outcome,
            answer_text: None,
            answer_is_json: false,
            route: None,
            provider: None,
            model: None,
            usage: None,
            failure: Some(cause),
        }
    }

    pub fn cancelled() -> FinalResult {
        FinalResult::failed(FailureCause::Class(ErrorClass::Cancelled))
    }
}

/// What one attempt reported, for `RunResponse.attempts`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AttemptSummary {
    pub attempt: u32,
    pub route: Route,
    pub provider: String,
    pub model: String,
    pub latency_ms: u64,
    pub ok: bool,
    pub error: Option<ErrorClass>,
    pub fallback_reason: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn failure_cause_names_match_the_schema_vocabulary() {
        assert_eq!(
            FailureCause::Class(ErrorClass::Http5xx).db_name(),
            "http_5xx"
        );
        assert_eq!(
            FailureCause::Class(ErrorClass::ProviderRejected).db_name(),
            "provider_rejected"
        );
        for class in ErrorClass::ALL {
            let name = FailureCause::Class(class).db_name();
            assert_eq!(
                FailureCause::from_db_name(&name),
                Some(FailureCause::Class(class))
            );
        }
        assert_eq!(
            FailureCause::from_db_name("all_routes_unavailable"),
            Some(FailureCause::AllRoutesUnavailable)
        );
    }

    #[test]
    fn refusal_and_cancel_have_their_own_outcomes() {
        assert_eq!(
            FinalResult::failed(FailureCause::Class(ErrorClass::Refusal)).outcome,
            Outcome::Refused
        );
        assert_eq!(FinalResult::cancelled().outcome, Outcome::Cancelled);
        assert_eq!(Outcome::Refused.final_state(), RequestState::Failed);
    }

    #[test]
    fn prompt_chars_count_characters_not_bytes() {
        let input = AiInput {
            system: "é".into(),
            parts: vec![PromptPart {
                text: "ab".into(),
                cacheable: false,
            }],
            ..AiInput::default()
        };
        assert_eq!(input.prompt_chars(), 3);
    }
}
