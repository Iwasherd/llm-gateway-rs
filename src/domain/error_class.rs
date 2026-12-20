//! Error classes of one provider attempt and what each one means for routing.
//!
//! The shared vocabulary of provider failures: how a provider answer is
//! classified, and what each class means for the circuit breaker and for the
//! fallback chain. The provider adapters classify; the gateway decides. The
//! vectors in `proto/fixtures/error-classes.json` pin every mapping below.
//!
//! Pure: no I/O, no framework types. The proto enum `llmgw.v1.ErrorClass` is
//! mapped in `proto::convert`.

use std::fmt;

/// Domain twin of `llmgw.v1.ErrorClass` (without `UNSPECIFIED`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ErrorClass {
    Timeout,
    Http5xx,
    Overloaded,
    RateLimited,
    Auth,
    CreditExhausted,
    Network,
    InvalidOutput,
    EmptyReply,
    ModelMismatch,
    Refusal,
    InvalidRequest,
    Cancelled,
    Internal,
    /// A 4xx the request itself cannot explain (404 model not found, an
    /// unknown status): the provider rejected a request another route may
    /// accept, so it falls back and pages.
    ProviderRejected,
}

impl ErrorClass {
    pub const ALL: [ErrorClass; 15] = [
        ErrorClass::Timeout,
        ErrorClass::Http5xx,
        ErrorClass::Overloaded,
        ErrorClass::RateLimited,
        ErrorClass::Auth,
        ErrorClass::CreditExhausted,
        ErrorClass::Network,
        ErrorClass::InvalidOutput,
        ErrorClass::EmptyReply,
        ErrorClass::ModelMismatch,
        ErrorClass::Refusal,
        ErrorClass::InvalidRequest,
        ErrorClass::Cancelled,
        ErrorClass::Internal,
        ErrorClass::ProviderRejected,
    ];

    /// The proto enum value name, as used in the fixtures and in logs.
    pub fn proto_name(self) -> &'static str {
        match self {
            ErrorClass::Timeout => "ERROR_CLASS_TIMEOUT",
            ErrorClass::Http5xx => "ERROR_CLASS_HTTP_5XX",
            ErrorClass::Overloaded => "ERROR_CLASS_OVERLOADED",
            ErrorClass::RateLimited => "ERROR_CLASS_RATE_LIMITED",
            ErrorClass::Auth => "ERROR_CLASS_AUTH",
            ErrorClass::CreditExhausted => "ERROR_CLASS_CREDIT_EXHAUSTED",
            ErrorClass::Network => "ERROR_CLASS_NETWORK",
            ErrorClass::InvalidOutput => "ERROR_CLASS_INVALID_OUTPUT",
            ErrorClass::EmptyReply => "ERROR_CLASS_EMPTY_REPLY",
            ErrorClass::ModelMismatch => "ERROR_CLASS_MODEL_MISMATCH",
            ErrorClass::Refusal => "ERROR_CLASS_REFUSAL",
            ErrorClass::InvalidRequest => "ERROR_CLASS_INVALID_REQUEST",
            ErrorClass::Cancelled => "ERROR_CLASS_CANCELLED",
            ErrorClass::Internal => "ERROR_CLASS_INTERNAL",
            ErrorClass::ProviderRejected => "ERROR_CLASS_PROVIDER_REJECTED",
        }
    }

    pub fn from_proto_name(name: &str) -> Option<ErrorClass> {
        ErrorClass::ALL
            .into_iter()
            .find(|class| class.proto_name() == name)
    }

    /// What the class does to the target's circuit Model quality problems
    /// (invalid output, empty reply, refusal) are not availability problems.
    pub fn circuit_effect(self) -> CircuitEffect {
        match self {
            ErrorClass::Timeout
            | ErrorClass::Http5xx
            | ErrorClass::Overloaded
            | ErrorClass::RateLimited
            | ErrorClass::Network
            | ErrorClass::Auth
            | ErrorClass::ProviderRejected => CircuitEffect::CountFailure,
            ErrorClass::CreditExhausted => CircuitEffect::OpenNow,
            _ => CircuitEffect::None,
        }
    }

    /// Whether the next route step may be tried after this class. A refused
    /// or cancelled request would fail the same way everywhere.
    pub fn fallback(self) -> FallbackRule {
        match self {
            ErrorClass::Refusal | ErrorClass::Cancelled => FallbackRule::Stop,
            // Once, and only when the rule allows it.
            ErrorClass::InvalidOutput => FallbackRule::OnceIfRuleAllows,
            // A request one adapter built wrongly may still succeed on
            // another route, but not forever: once.
            ErrorClass::InvalidRequest => FallbackRule::Once,
            _ => FallbackRule::NextStep,
        }
    }

    /// Classes that page at once: the key, the balance or the served model is
    /// wrong, or a provider rejects requests it should accept.
    pub fn pages(self) -> bool {
        matches!(
            self,
            ErrorClass::Auth
                | ErrorClass::CreditExhausted
                | ErrorClass::ModelMismatch
                | ErrorClass::ProviderRejected
        )
    }
}

impl fmt::Display for ErrorClass {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.proto_name())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CircuitEffect {
    /// Counts toward "3 failures in 60 s opens the circuit for 5 min".
    CountFailure,
    /// Opens the circuit at once.
    OpenNow,
    /// Leaves the circuit alone (releases a held half-open probe).
    None,
}

impl CircuitEffect {
    pub fn fixture_name(self) -> &'static str {
        match self {
            CircuitEffect::CountFailure => "count_failure",
            CircuitEffect::OpenNow => "open_now",
            CircuitEffect::None => "none",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FallbackRule {
    NextStep,
    /// Falls back at most once per request for this class.
    Once,
    /// Falls back at most once per request, and only if the rule's
    /// `fallback_on_invalid_output` is true.
    OnceIfRuleAllows,
    Stop,
}

impl FallbackRule {
    pub fn fixture_name(self) -> &'static str {
        match self {
            FallbackRule::NextStep => "next_step",
            FallbackRule::Once => "once",
            FallbackRule::OnceIfRuleAllows => "once_if_rule_allows",
            FallbackRule::Stop => "stop",
        }
    }
}

/// How long a circuit stays open after `CREDIT_EXHAUSTED` (`OpenNow`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CreditExhaustedOpen {
    /// A daily consumption cap: nothing succeeds before it resets.
    UntilNextUtcDay,
    /// Open for this many seconds, then one half-open probe (prepaid credits
    /// may be topped up at any time).
    ForSecondsThenProbe(u32),
}

impl CreditExhaustedOpen {
    pub fn fixture_name(self) -> &'static str {
        match self {
            CreditExhaustedOpen::UntilNextUtcDay => "until_next_utc_day",
            CreditExhaustedOpen::ForSecondsThenProbe(_) => "for_seconds_then_half_open_probe",
        }
    }

    pub fn seconds(self) -> Option<u32> {
        match self {
            CreditExhaustedOpen::UntilNextUtcDay => None,
            CreditExhaustedOpen::ForSecondsThenProbe(seconds) => Some(seconds),
        }
    }
}

/// The demo policy per circuit target: the primary API is prepaid (probe
/// hourly, credits may be topped up), the secondary one has a daily cap.
pub fn credit_exhausted_open(target: &str) -> CreditExhaustedOpen {
    match target {
        "secondary" => CreditExhaustedOpen::UntilNextUtcDay,
        _ => CreditExhaustedOpen::ForSecondsThenProbe(3600),
    }
}

/// The shape of an HTTP API: how its errors and stop reasons read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ApiStyle {
    /// A messages API with typed errors (`error.type`) and `stop_reason`.
    Messages,
    /// An OpenAI-compatible chat completions API: errors are mostly
    /// status-based and the answer ends with a `finish_reason`.
    ChatCompletions,
}

impl ApiStyle {
    pub fn from_fixture_name(name: &str) -> Option<ApiStyle> {
        match name {
            "messages" => Some(ApiStyle::Messages),
            "chat_completions" => Some(ApiStyle::ChatCompletions),
            _ => None,
        }
    }
}

/// A non-2xx HTTP answer, reduced to what classification may read: the
/// status, `error.type` and whether a `retry-after` header was present. Error
/// bodies are never logged or passed further.
#[derive(Clone, Copy, Debug)]
pub struct HttpFailure<'a> {
    pub style: ApiStyle,
    pub status: u16,
    pub error_type: Option<&'a str>,
    pub retry_after: bool,
}

pub fn classify_http(failure: HttpFailure<'_>) -> ErrorClass {
    match failure.style {
        ApiStyle::Messages => classify_messages(failure),
        ApiStyle::ChatCompletions => classify_chat_completions(failure),
    }
}

fn classify_messages(failure: HttpFailure<'_>) -> ErrorClass {
    // `error.type` first: a billing error means the prepaid credits are gone
    // whatever the status says.
    match failure.error_type {
        Some("billing_error") => return ErrorClass::CreditExhausted,
        Some("overloaded_error") => return ErrorClass::Overloaded,
        Some("rate_limit_error") => return ErrorClass::RateLimited,
        Some("timeout_error") => return ErrorClass::Timeout,
        Some("authentication_error") | Some("permission_error") => return ErrorClass::Auth,
        // Only a 400 that says our request is malformed is ours to fix.
        Some("invalid_request_error") if failure.status == 400 => {
            return ErrorClass::InvalidRequest;
        }
        Some("api_error") => return ErrorClass::Http5xx,
        _ => {}
    }
    match failure.status {
        401 | 403 => ErrorClass::Auth,
        402 => ErrorClass::CreditExhausted,
        408 | 504 => ErrorClass::Timeout,
        413 => ErrorClass::InvalidRequest,
        429 => ErrorClass::RateLimited,
        529 => ErrorClass::Overloaded,
        500..=599 => ErrorClass::Http5xx,
        // 404 (not_found_error) and any other 4xx.
        _ => ErrorClass::ProviderRejected,
    }
}

fn classify_chat_completions(failure: HttpFailure<'_>) -> ErrorClass {
    match failure.status {
        // 429 is a rate limit, unless the account's quota is gone: then no
        // call succeeds until somebody pays or the cap resets.
        429 if failure.error_type == Some("insufficient_quota") => ErrorClass::CreditExhausted,
        429 => ErrorClass::RateLimited,
        401 | 403 => ErrorClass::Auth,
        402 => ErrorClass::CreditExhausted,
        408 | 504 => ErrorClass::Timeout,
        413 => ErrorClass::InvalidRequest,
        500..=599 => ErrorClass::Http5xx,
        _ => ErrorClass::ProviderRejected,
    }
}

/// A call that never produced an HTTP answer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TransportFailure {
    Timeout,
    Network,
    /// The gateway dropped the call (deadline of the request or a cancel).
    Cancelled,
}

impl TransportFailure {
    pub fn from_fixture_name(name: &str) -> Option<TransportFailure> {
        match name {
            "timeout" => Some(TransportFailure::Timeout),
            "network" => Some(TransportFailure::Network),
            "cancelled" => Some(TransportFailure::Cancelled),
            _ => None,
        }
    }
}

pub fn classify_transport(failure: TransportFailure) -> ErrorClass {
    match failure {
        TransportFailure::Timeout => ErrorClass::Timeout,
        TransportFailure::Network => ErrorClass::Network,
        TransportFailure::Cancelled => ErrorClass::Cancelled,
    }
}

/// A 2xx answer's stop reason (`stop_reason` of a messages API,
/// `finish_reason` of chat completions). `None` means the answer is usable.
pub fn classify_stop_reason(style: ApiStyle, stop_reason: &str) -> Option<ErrorClass> {
    match (style, stop_reason) {
        (ApiStyle::Messages, "end_turn" | "stop_sequence") => None,
        (ApiStyle::Messages, "refusal") => Some(ErrorClass::Refusal),
        (ApiStyle::ChatCompletions, "stop") => None,
        (ApiStyle::ChatCompletions, "content_filter") => Some(ErrorClass::Refusal),
        // max_tokens / length (truncated) and anything unknown.
        _ => Some(ErrorClass::InvalidOutput),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn proto_names_round_trip() {
        for class in ErrorClass::ALL {
            assert_eq!(ErrorClass::from_proto_name(class.proto_name()), Some(class));
        }
        assert_eq!(ErrorClass::from_proto_name("ERROR_CLASS_UNSPECIFIED"), None);
    }

    #[test]
    fn billing_error_wins_over_status() {
        let failure = HttpFailure {
            style: ApiStyle::Messages,
            status: 400,
            error_type: Some("billing_error"),
            retry_after: false,
        };
        assert_eq!(classify_http(failure), ErrorClass::CreditExhausted);
    }

    #[test]
    fn only_availability_classes_touch_the_circuit() {
        assert_eq!(
            ErrorClass::InvalidOutput.circuit_effect(),
            CircuitEffect::None
        );
        assert_eq!(ErrorClass::Refusal.circuit_effect(), CircuitEffect::None);
        assert_eq!(
            ErrorClass::CreditExhausted.circuit_effect(),
            CircuitEffect::OpenNow
        );
        assert_eq!(
            ErrorClass::Overloaded.circuit_effect(),
            CircuitEffect::CountFailure
        );
    }

    #[test]
    fn only_a_400_invalid_request_or_a_413_is_our_fault() {
        let messages = |status, error_type| {
            classify_http(HttpFailure {
                style: ApiStyle::Messages,
                status,
                error_type,
                retry_after: false,
            })
        };
        assert_eq!(
            messages(400, Some("invalid_request_error")),
            ErrorClass::InvalidRequest
        );
        assert_eq!(
            messages(422, Some("invalid_request_error")),
            ErrorClass::ProviderRejected
        );
        assert_eq!(
            messages(404, Some("not_found_error")),
            ErrorClass::ProviderRejected
        );
        assert_eq!(messages(413, None), ErrorClass::InvalidRequest);
        assert_eq!(ErrorClass::InvalidRequest.fallback(), FallbackRule::Once);
        assert!(ErrorClass::ProviderRejected.pages());
    }

    #[test]
    fn credit_exhaustion_opens_per_provider() {
        assert_eq!(
            credit_exhausted_open("secondary"),
            CreditExhaustedOpen::UntilNextUtcDay
        );
        assert_eq!(credit_exhausted_open("primary").seconds(), Some(3600));
    }
}
