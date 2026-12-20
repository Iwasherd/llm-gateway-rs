//! The `LlmGateway` gRPC service: caller identity (bearer tokens, a
//! per-RPC allowlist), proto mapping and status codes. Every decision lives
//! in the use cases.

use std::time::Duration;

use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use tonic::{Request, Response, Status};
use uuid::Uuid;

use super::canonical::domain_input_hash;
use super::pb;
use super::pb::llm_gateway_server::LlmGateway;
use crate::application::ports::StoredResult;
use crate::application::{Gateway, RunOutcome, Submission, UseCaseError};
use crate::domain::admission::AdmissionError;
use crate::domain::request::{AttemptSummary, FailureCause, Mode, Outcome};
use crate::proto::convert::{
    error_class_to_proto, input_from_proto, meta_from_proto, route_to_proto, usage_to_proto,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Rpc {
    Run,
    Submit,
    Get,
    Cancel,
    CancelSubject,
}

/// One configured caller. The token is kept as its SHA-256 digest, so the
/// process never holds a comparison against the raw secret and the compare
/// below runs over fixed-size values.
#[derive(Clone)]
pub struct Caller {
    pub name: String,
    token_digest: [u8; 32],
    /// May call `CancelSubject` (a bulk operation across callers).
    pub admin: bool,
}

impl Caller {
    pub fn new(name: &str, token: &str, admin: bool) -> Caller {
        Caller {
            name: name.to_owned(),
            token_digest: Sha256::digest(token.as_bytes()).into(),
            admin,
        }
    }
}

impl std::fmt::Debug for Caller {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Caller")
            .field("name", &self.name)
            .field("admin", &self.admin)
            .finish_non_exhaustive()
    }
}

/// Who may call what. Every method needs a known bearer token;
/// `CancelSubject` also needs an admin caller.
#[derive(Clone, Debug, Default)]
pub struct CallerPolicy {
    callers: Vec<Caller>,
}

impl CallerPolicy {
    pub fn new(callers: Vec<Caller>) -> CallerPolicy {
        CallerPolicy { callers }
    }

    /// The caller a bearer token belongs to. Every entry is compared (no
    /// early exit), so the time taken does not reveal which one matched.
    pub fn authenticate(&self, token: &str) -> Option<&Caller> {
        let digest: [u8; 32] = Sha256::digest(token.as_bytes()).into();
        let mut found = None;
        for caller in &self.callers {
            if bool::from(caller.token_digest.ct_eq(&digest)) {
                found = Some(caller);
            }
        }
        found
    }

    pub fn allows(&self, rpc: Rpc, caller: &Caller) -> bool {
        match rpc {
            Rpc::CancelSubject => caller.admin,
            Rpc::Run | Rpc::Submit | Rpc::Get | Rpc::Cancel => true,
        }
    }
}

pub struct GatewayService {
    gateway: Gateway,
    policy: CallerPolicy,
}

impl GatewayService {
    pub fn new(gateway: Gateway, policy: CallerPolicy) -> GatewayService {
        GatewayService { gateway, policy }
    }

    /// Requests above 8 MiB are refused before decoding (images travel as
    /// URLs, so real requests are far smaller).
    pub fn into_server(self) -> pb::llm_gateway_server::LlmGatewayServer<GatewayService> {
        pb::llm_gateway_server::LlmGatewayServer::new(self)
            .max_decoding_message_size(MAX_REQUEST_BYTES)
            .max_encoding_message_size(MAX_REQUEST_BYTES)
    }

    fn caller<T>(&self, request: &Request<T>, rpc: Rpc) -> Result<String, Status> {
        let token = request
            .metadata()
            .get("authorization")
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.strip_prefix("Bearer "))
            .ok_or_else(|| Status::unauthenticated("a bearer token is required"))?;
        let caller = self
            .policy
            .authenticate(token)
            .ok_or_else(|| Status::unauthenticated("unknown token"))?;
        if !self.policy.allows(rpc, caller) {
            tracing::warn!(caller = %caller.name, rpc = ?rpc, "caller refused");
            return Err(Status::permission_denied(
                "this caller may not use this method",
            ));
        }
        Ok(caller.name.clone())
    }

    fn submission(
        &self,
        caller: String,
        meta: Option<pb::RequestMeta>,
        input: Option<pb::AiInput>,
        mode: Mode,
        transport_timeout_ms: Option<u64>,
    ) -> Result<Submission, Status> {
        let meta = meta.ok_or_else(|| Status::invalid_argument("meta is required"))?;
        let input = input_from_proto(&input.unwrap_or_default());
        let meta = meta_from_proto(&meta, mode).map_err(Status::invalid_argument)?;
        // The hash of the normalized request: the job worker recomputes it
        // from the decoded job body and must get the same value.
        let input_hash = domain_input_hash(&meta, &input);
        Ok(Submission {
            caller,
            meta,
            input,
            input_hash,
            transport_timeout_ms,
        })
    }
}

/// `grpc-timeout` header (`<digits><unit>`, units H M S m u n) in ms.
pub fn grpc_timeout_ms(value: &str) -> Option<u64> {
    let (digits, unit) = value.split_at(value.len().checked_sub(1)?);
    let amount: u64 = digits.parse().ok()?;
    let ms = match unit {
        "H" => amount.checked_mul(3_600_000)?,
        "M" => amount.checked_mul(60_000)?,
        "S" => amount.checked_mul(1_000)?,
        "m" => amount,
        "u" => amount / 1_000,
        "n" => amount / 1_000_000,
        _ => return None,
    };
    Some(ms)
}

fn transport_timeout<T>(request: &Request<T>) -> Option<u64> {
    request
        .metadata()
        .get("grpc-timeout")
        .and_then(|value| value.to_str().ok())
        .and_then(grpc_timeout_ms)
}

pub const MAX_REQUEST_BYTES: usize = 8 * 1024 * 1024;

fn status_of(error: UseCaseError) -> Status {
    match error {
        UseCaseError::Admission(AdmissionError::Invalid(message)) => {
            Status::invalid_argument(message)
        }
        UseCaseError::Admission(AdmissionError::Precondition(message)) => {
            Status::failed_precondition(message)
        }
        UseCaseError::Conflict => {
            Status::already_exists("request_id was already used with a different input")
        }
        UseCaseError::NotFound => Status::not_found("unknown request_id"),
        UseCaseError::Unavailable(message) => Status::unavailable(message),
        UseCaseError::Port(error) => {
            tracing::error!(%error, "dependency failed");
            Status::unavailable(
                "a gateway dependency is unavailable; retry with the same request_id",
            )
        }
    }
}

fn request_id(raw: &str) -> Result<Uuid, Status> {
    Uuid::parse_str(raw).map_err(|_| Status::invalid_argument("request_id must be a UUID"))
}

pub fn proto_status(status: crate::application::Status) -> pb::Status {
    use crate::application::Status as S;
    match status {
        S::Queued => pb::Status::Queued,
        S::Running => pb::Status::Running,
        S::Completed => pb::Status::Completed,
        S::Failed => pb::Status::Failed,
        S::Cancelled => pb::Status::Cancelled,
        S::Refused => pb::Status::Refused,
    }
}

fn outcome_status(outcome: Outcome) -> pb::Status {
    proto_status(crate::application::Status::of_outcome(outcome))
}

fn attempt_info(attempt: &AttemptSummary) -> pb::AttemptInfo {
    pb::AttemptInfo {
        attempt: attempt.attempt,
        route: route_to_proto(attempt.route) as i32,
        provider: attempt.provider.clone(),
        model: attempt.model.clone(),
        latency_ms: attempt.latency_ms,
        ok: attempt.ok,
        error: attempt
            .error
            .map_or(pb::ErrorClass::Unspecified, error_class_to_proto) as i32,
        fallback_reason: attempt.fallback_reason.clone().unwrap_or_default(),
    }
}

fn failure_class(failure: Option<FailureCause>) -> pb::ErrorClass {
    match failure {
        Some(FailureCause::Class(class)) => error_class_to_proto(class),
        // all_routes_unavailable has no proto class; the message names it.
        _ => pb::ErrorClass::Unspecified,
    }
}

pub fn run_response(outcome: &RunOutcome) -> pb::RunResponse {
    let result: &StoredResult = &outcome.result;
    pb::RunResponse {
        status: outcome_status(result.outcome) as i32,
        answer_json: result.answer_json.clone().unwrap_or_default(),
        answer_text: result.answer_text.clone().unwrap_or_default(),
        route: result.route.map_or(pb::Route::Unspecified, route_to_proto) as i32,
        provider: result.provider.clone().unwrap_or_default(),
        model: result.model.clone().unwrap_or_default(),
        usage: result.usage.as_ref().map(usage_to_proto),
        attempts: outcome.attempts.iter().map(attempt_info).collect(),
        error: failure_class(result.failure) as i32,
        error_message: result
            .failure
            .map(|failure| failure.message().to_owned())
            .unwrap_or_default(),
        replayed: outcome.replayed,
    }
}

#[tonic::async_trait]
impl LlmGateway for GatewayService {
    async fn run(
        &self,
        request: Request<pb::RunRequest>,
    ) -> Result<Response<pb::RunResponse>, Status> {
        let caller = self.caller(&request, Rpc::Run)?;
        let timeout = transport_timeout(&request);
        let body = request.into_inner();
        let submission = self.submission(caller, body.meta, body.input, Mode::Sync, timeout)?;
        let outcome = self.gateway.run(submission).await.map_err(status_of)?;
        Ok(Response::new(run_response(&outcome)))
    }

    async fn submit(
        &self,
        request: Request<pb::SubmitRequest>,
    ) -> Result<Response<pb::SubmitResponse>, Status> {
        let caller = self.caller(&request, Rpc::Submit)?;
        let body = request.into_inner();
        let submission = self.submission(caller, body.meta, body.input, Mode::Async, None)?;
        let outcome = self.gateway.submit(submission).await.map_err(status_of)?;
        Ok(Response::new(pb::SubmitResponse {
            status: proto_status(outcome.status) as i32,
            replayed: outcome.replayed,
        }))
    }

    async fn get(
        &self,
        request: Request<pb::GetRequest>,
    ) -> Result<Response<pb::GetResponse>, Status> {
        let caller = self.caller(&request, Rpc::Get)?;
        let body = request.into_inner();
        let id = request_id(&body.request_id)?;
        let wait = Duration::from_millis(u64::from(body.wait_ms));
        let outcome = self
            .gateway
            .get(&caller, id, wait)
            .await
            .map_err(status_of)?;
        Ok(Response::new(pb::GetResponse {
            status: proto_status(outcome.status) as i32,
            result: outcome.result.as_ref().map(run_response),
        }))
    }

    async fn cancel(
        &self,
        request: Request<pb::CancelRequest>,
    ) -> Result<Response<pb::CancelResponse>, Status> {
        let caller = self.caller(&request, Rpc::Cancel)?;
        let id = request_id(&request.get_ref().request_id)?;
        let status = self.gateway.cancel(&caller, id).await.map_err(status_of)?;
        Ok(Response::new(pb::CancelResponse {
            status: proto_status(status) as i32,
        }))
    }

    async fn cancel_subject(
        &self,
        request: Request<pb::CancelSubjectRequest>,
    ) -> Result<Response<pb::CancelSubjectResponse>, Status> {
        self.caller(&request, Rpc::CancelSubject)?;
        let subject = Uuid::parse_str(&request.get_ref().subject_id)
            .map_err(|_| Status::invalid_argument("subject_id must be a UUID"))?;
        let cancelled = self
            .gateway
            .cancel_subject(subject)
            .await
            .map_err(status_of)?;
        Ok(Response::new(pb::CancelSubjectResponse { cancelled }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn policy() -> CallerPolicy {
        CallerPolicy::new(vec![
            Caller::new("app", "app-token", false),
            Caller::new("ops", "ops-token", true),
        ])
    }

    #[test]
    fn tokens_map_to_callers() {
        let policy = policy();
        assert_eq!(policy.authenticate("app-token").unwrap().name, "app");
        assert_eq!(policy.authenticate("ops-token").unwrap().name, "ops");
        assert!(policy.authenticate("other").is_none());
        assert!(policy.authenticate("").is_none());
    }

    #[test]
    fn cancel_subject_is_for_admin_callers_only() {
        let policy = policy();
        let app = policy.authenticate("app-token").unwrap();
        let ops = policy.authenticate("ops-token").unwrap();
        assert!(!policy.allows(Rpc::CancelSubject, app));
        assert!(policy.allows(Rpc::CancelSubject, ops));
        for rpc in [Rpc::Run, Rpc::Submit, Rpc::Get, Rpc::Cancel] {
            assert!(policy.allows(rpc, app));
        }
    }

    #[test]
    fn the_debug_output_hides_the_token_digest() {
        let printed = format!("{:?}", policy());
        assert!(!printed.contains("token_digest"));
    }

    #[test]
    fn grpc_timeout_units() {
        assert_eq!(grpc_timeout_ms("5S"), Some(5_000));
        assert_eq!(grpc_timeout_ms("1500m"), Some(1_500));
        assert_eq!(grpc_timeout_ms("2M"), Some(120_000));
        assert_eq!(grpc_timeout_ms("7000000u"), Some(7_000));
        assert_eq!(grpc_timeout_ms("x"), None);
        assert_eq!(grpc_timeout_ms(""), None);
    }

    #[test]
    fn all_routes_unavailable_has_no_class_but_a_message() {
        let outcome = RunOutcome {
            result: StoredResult {
                outcome: Outcome::Failed,
                answer_json: None,
                answer_text: None,
                route: None,
                provider: None,
                model: None,
                usage: None,
                failure: Some(FailureCause::AllRoutesUnavailable),
            },
            attempts: Vec::new(),
            replayed: false,
        };
        let response = run_response(&outcome);
        assert_eq!(response.status, pb::Status::Failed as i32);
        assert_eq!(response.error, pb::ErrorClass::Unspecified as i32);
        assert!(!response.error_message.is_empty());
    }
}
