//! Proto to domain and back. Validation of transport shapes (UUIDs, enum
//! values, lengths) happens here; business admission is in the domain.

use uuid::Uuid;

use super::pb;
use crate::domain::error_class::ErrorClass;
use crate::domain::request::{AiInput, ImageRef, Mode, PromptPart, RequestMeta, Usage};
use crate::domain::route::Route;

const MAX_TEXT_FIELD: usize = 500;

fn uuid_field(name: &str, value: &str) -> Result<Option<Uuid>, String> {
    if value.is_empty() {
        return Ok(None);
    }
    Uuid::parse_str(value)
        .map(Some)
        .map_err(|_| format!("{name} must be a UUID"))
}

fn bounded(name: &str, value: &str, max: usize) -> Result<(), String> {
    if value.chars().count() > max {
        Err(format!("{name} is longer than {max} characters"))
    } else {
        Ok(())
    }
}

fn valid_operation(operation: &str) -> bool {
    (1..=100).contains(&operation.len())
        && operation
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
}

/// `RequestMeta` to the domain. `rpc_mode` fills an unspecified mode.
pub fn meta_from_proto(meta: &pb::RequestMeta, rpc_mode: Mode) -> Result<RequestMeta, String> {
    let request_id = uuid_field("request_id", &meta.request_id)?
        .ok_or_else(|| "request_id is required".to_owned())?;
    if !valid_operation(&meta.operation) {
        return Err("operation must match ^[a-z0-9_]{1,100}$".into());
    }
    let mode = match pb::Mode::try_from(meta.mode) {
        Ok(pb::Mode::Unspecified) => rpc_mode,
        Ok(pb::Mode::Sync) => Mode::Sync,
        Ok(pb::Mode::Async) => Mode::Async,
        Err(_) => return Err("unknown mode".into()),
    };
    let priority_hint = match pb::Priority::try_from(meta.priority) {
        Ok(pb::Priority::Unspecified) => None,
        Ok(priority) => Some(
            priority
                .as_str_name()
                .trim_start_matches("PRIORITY_")
                .to_ascii_lowercase(),
        ),
        Err(_) => return Err("unknown priority".into()),
    };
    let mut subjects = Vec::with_capacity(meta.subject_ids.len());
    for subject in &meta.subject_ids {
        subjects.push(
            uuid_field("subject_ids", subject)?
                .ok_or_else(|| "subject_ids may not contain an empty id".to_owned())?,
        );
    }
    let sticky = meta.sticky.clone().unwrap_or_default();
    bounded("sticky.sticky_key", &sticky.sticky_key, 200)?;
    bounded("caller_ref", &meta.caller_ref, MAX_TEXT_FIELD)?;
    bounded("trace_parent", &meta.trace_parent, 200)?;
    bounded("prompt_version", &meta.prompt_version, 200)?;
    bounded("channel", &meta.channel, 40)?;
    let plan = meta.plan.clone().unwrap_or_default();
    bounded("plan.code", &plan.code, 40)?;
    Ok(RequestMeta {
        request_id,
        operation: meta.operation.clone(),
        mode,
        priority_hint,
        channel_hint: meta.channel.clone(),
        tenant_id: uuid_field("tenant_id", &meta.tenant_id)?,
        actor_id: uuid_field("actor_id", &meta.actor_id)?,
        subject_ids: subjects,
        plan_code: plan.code,
        daily_subject_limit_override: plan.limits.and_then(|l| l.daily_subject_limit),
        deadline_ms: meta.deadline_ms,
        sticky_key: Some(sticky.sticky_key).filter(|k| !k.is_empty()),
        trace_parent: meta.trace_parent.clone(),
        prompt_version: meta.prompt_version.clone(),
        caller_ref: meta.caller_ref.clone(),
    })
}

pub fn meta_to_proto(meta: &RequestMeta) -> pb::RequestMeta {
    let priority = meta
        .priority_hint
        .as_deref()
        .and_then(|name| {
            pb::Priority::from_str_name(&format!("PRIORITY_{}", name.to_ascii_uppercase()))
        })
        .unwrap_or(pb::Priority::Unspecified);
    pb::RequestMeta {
        request_id: meta.request_id.to_string(),
        operation: meta.operation.clone(),
        mode: match meta.mode {
            Mode::Sync => pb::Mode::Sync,
            Mode::Async => pb::Mode::Async,
        } as i32,
        priority: priority as i32,
        channel: meta.channel_hint.clone(),
        tenant_id: meta.tenant_id.map(|u| u.to_string()).unwrap_or_default(),
        actor_id: meta.actor_id.map(|u| u.to_string()).unwrap_or_default(),
        subject_ids: meta.subject_ids.iter().map(Uuid::to_string).collect(),
        plan: Some(pb::Plan {
            code: meta.plan_code.clone(),
            limits: Some(pb::QuotaLimits {
                daily_subject_limit: meta.daily_subject_limit_override,
            }),
        }),
        deadline_ms: meta.deadline_ms,
        sticky: Some(pb::Stickiness {
            sticky_key: meta.sticky_key.clone().unwrap_or_default(),
        }),
        trace_parent: meta.trace_parent.clone(),
        prompt_version: meta.prompt_version.clone(),
        caller_ref: meta.caller_ref.clone(),
    }
}

pub fn input_from_proto(input: &pb::AiInput) -> AiInput {
    AiInput {
        system: input.system.clone(),
        parts: input
            .parts
            .iter()
            .map(|p| PromptPart {
                text: p.text.clone(),
                cacheable: p.cacheable,
            })
            .collect(),
        response_schema_json: input.response_schema_json.clone(),
        images: input
            .images
            .iter()
            .map(|i| ImageRef {
                url: i.url.clone(),
                sha256: i.sha256.clone(),
                size_bytes: i.size_bytes,
                content_type: i.content_type.clone(),
                expires_unix_ms: i.expires_unix_ms,
            })
            .collect(),
        reasoning_effort: input.reasoning_effort.clone(),
        max_output_tokens: input.max_output_tokens,
    }
}

pub fn input_to_proto(input: &AiInput) -> pb::AiInput {
    pb::AiInput {
        system: input.system.clone(),
        parts: input
            .parts
            .iter()
            .map(|p| pb::PromptPart {
                text: p.text.clone(),
                cacheable: p.cacheable,
            })
            .collect(),
        response_schema_json: input.response_schema_json.clone(),
        images: input
            .images
            .iter()
            .map(|i| pb::ImageRef {
                url: i.url.clone(),
                sha256: i.sha256.clone(),
                size_bytes: i.size_bytes,
                content_type: i.content_type.clone(),
                expires_unix_ms: i.expires_unix_ms,
            })
            .collect(),
        reasoning_effort: input.reasoning_effort.clone(),
        max_output_tokens: input.max_output_tokens,
    }
}

pub fn usage_from_proto(usage: Option<&pb::Usage>) -> Usage {
    usage
        .map(|u| Usage {
            reported: u.reported,
            input_tokens: u.input_tokens,
            cache_read_tokens: u.cache_read_tokens,
            cache_write_tokens: u.cache_write_tokens,
            output_tokens: u.output_tokens,
            reasoning_tokens: u.reasoning_tokens,
        })
        .unwrap_or_default()
}

pub fn usage_to_proto(usage: &Usage) -> pb::Usage {
    pb::Usage {
        reported: usage.reported,
        input_tokens: usage.input_tokens,
        cache_read_tokens: usage.cache_read_tokens,
        cache_write_tokens: usage.cache_write_tokens,
        output_tokens: usage.output_tokens,
        reasoning_tokens: usage.reasoning_tokens,
    }
}

pub fn route_to_proto(route: Route) -> pb::Route {
    match route {
        Route::Primary => pb::Route::Primary,
        Route::Secondary => pb::Route::Secondary,
        Route::Local => pb::Route::Local,
    }
}

/// Proto enum to domain class. `UNSPECIFIED` (and any value this build does
/// not know) is `None`: the caller answers INVALID_ARGUMENT.
pub fn error_class_from_proto(value: i32) -> Option<ErrorClass> {
    let class = pb::ErrorClass::try_from(value).ok()?;
    ErrorClass::from_proto_name(class.as_str_name())
}

pub fn error_class_to_proto(class: ErrorClass) -> pb::ErrorClass {
    pb::ErrorClass::from_str_name(class.proto_name()).unwrap_or(pb::ErrorClass::Unspecified)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn proto_meta() -> pb::RequestMeta {
        pb::RequestMeta {
            request_id: "3f2a1b0c-9d8e-4f7a-8b6c-5d4e3f2a1b0c".into(),
            operation: "chat_reply".into(),
            mode: pb::Mode::Async as i32,
            priority: pb::Priority::Standard as i32,
            channel: "chat".into(),
            tenant_id: "5a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d".into(),
            actor_id: String::new(),
            subject_ids: vec!["0b6f7c1e-3c2a-4d7e-9b1a-2f4e5d6c7a01".into()],
            plan: Some(pb::Plan {
                code: "pro".into(),
                limits: Some(pb::QuotaLimits {
                    daily_subject_limit: Some(0),
                }),
            }),
            deadline_ms: 30_000,
            sticky: Some(pb::Stickiness {
                sticky_key: "turn-1".into(),
            }),
            trace_parent: "00-abc-def-01".into(),
            prompt_version: "v1".into(),
            caller_ref: "ref".into(),
        }
    }

    #[test]
    fn meta_round_trips() {
        let domain = meta_from_proto(&proto_meta(), Mode::Sync).unwrap();
        assert_eq!(domain.mode, Mode::Async);
        assert_eq!(domain.priority_hint.as_deref(), Some("standard"));
        assert_eq!(domain.daily_subject_limit_override, Some(0));
        let back = meta_from_proto(&meta_to_proto(&domain), Mode::Sync).unwrap();
        assert_eq!(back, domain);
    }

    /// The worker recomputes the input hash from the job body (built with
    /// `meta_to_proto`/`input_to_proto`); it must equal the hash of the
    /// canonical message the caller sent, which is what `ai.requests` holds.
    #[test]
    fn the_job_body_keeps_the_input_hash() {
        use crate::proto::canonical::{domain_input_hash, request_input_hash};
        let meta = proto_meta();
        let input = pb::AiInput {
            system: "sys".into(),
            parts: vec![
                pb::PromptPart {
                    text: "a".into(),
                    cacheable: true,
                },
                pb::PromptPart {
                    text: "b".into(),
                    cacheable: false,
                },
            ],
            response_schema_json: r#"{"type":"object"}"#.into(),
            images: vec![pb::ImageRef {
                url: "https://cdn.example.com/x.jpg".into(),
                sha256: "a".repeat(64),
                size_bytes: 10,
                content_type: "image/jpeg".into(),
                expires_unix_ms: 1,
            }],
            reasoning_effort: "low".into(),
            max_output_tokens: 900,
        };
        let sent = request_input_hash(&meta, &input);
        let domain_meta = meta_from_proto(&meta, Mode::Async).unwrap();
        let domain_input = input_from_proto(&input);
        assert_eq!(domain_input_hash(&domain_meta, &domain_input), sent);
        let job_meta = meta_to_proto(&domain_meta);
        let job_input = input_to_proto(&domain_input);
        let decoded = meta_from_proto(&job_meta, Mode::Async).unwrap();
        assert_eq!(
            domain_input_hash(&decoded, &input_from_proto(&job_input)),
            sent
        );
        // Any change of a hashed field is detected.
        let mut tampered = domain_input.clone();
        tampered.system.push('!');
        assert_ne!(domain_input_hash(&domain_meta, &tampered), sent);
    }

    #[test]
    fn malformed_meta_is_refused() {
        let mut meta = proto_meta();
        meta.request_id = "nope".into();
        assert!(meta_from_proto(&meta, Mode::Sync).is_err());
        let mut meta = proto_meta();
        meta.subject_ids = vec!["x".into()];
        assert!(meta_from_proto(&meta, Mode::Sync).is_err());
        let mut meta = proto_meta();
        meta.operation = "Bad-Op".into();
        assert!(meta_from_proto(&meta, Mode::Sync).is_err());
        let mut meta = proto_meta();
        meta.mode = 9;
        assert!(meta_from_proto(&meta, Mode::Sync).is_err());
    }

    #[test]
    fn every_domain_class_has_a_proto_value() {
        for class in ErrorClass::ALL {
            let proto = error_class_to_proto(class);
            assert_ne!(proto, pb::ErrorClass::Unspecified, "{class}");
            assert_eq!(error_class_from_proto(proto as i32), Some(class));
        }
        assert_eq!(error_class_from_proto(0), None);
        assert_eq!(error_class_from_proto(999), None);
    }
}
