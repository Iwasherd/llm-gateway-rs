//! Proto messages to the canonical value the input hash is computed from
//! (the hash itself is `domain::input_hash`).
//!
//! Rules, pinned by `proto/fixtures/input-hash.json` (whose vectors are
//! produced by an independent Python implementation, `scripts/fixtures/`):
//! - the hashed object is `{"input": AiInput, "meta": RequestMeta}`;
//! - left out of `meta`: `request_id`, `trace_parent`, `deadline_ms` and
//!   `plan` (a retry after a plan change asks the same question; the quota is
//!   re-evaluated on every admission anyway);
//! - an image is hashed by `sha256`, `size_bytes` and `content_type` only: its
//!   signed `url` and `expires_unix_ms` change on every signing;
//! - keys are proto field names (snake_case), enums are their numbers;
//! - a field equal to its proto3 default (empty string, 0, false, empty
//!   repeated field) is left out; an `optional` scalar is kept whenever it is
//!   present, even when it is 0;
//! - a sub-message whose canonical object is empty is left out, so an unset
//!   message and a message with only defaults hash the same;
//! - repeated fields keep their order; repeated messages are always written as
//!   objects (possibly `{}`) so positions are preserved.
//!
//! `FIELD_RULES` lists every field of every message the hash walks; a test
//! compares it with the compiled proto descriptor, so a new proto field fails
//! the build until it is classified here.

use serde_json::{Map, Value};

use super::pb::{AiInput, ImageRef, PromptPart, RequestMeta, Stickiness};
use crate::domain::input_hash::{canonical_json, input_hash};

/// Whether a proto field takes part in the input hash.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Hashing {
    Hashed,
    Excluded,
}

/// `(message, field, hashing)` for every field of the messages the hash walks.
pub const FIELD_RULES: &[(&str, &str, Hashing)] = &[
    ("RequestMeta", "request_id", Hashing::Excluded),
    ("RequestMeta", "operation", Hashing::Hashed),
    ("RequestMeta", "mode", Hashing::Hashed),
    ("RequestMeta", "priority", Hashing::Hashed),
    ("RequestMeta", "channel", Hashing::Hashed),
    ("RequestMeta", "tenant_id", Hashing::Hashed),
    ("RequestMeta", "actor_id", Hashing::Hashed),
    ("RequestMeta", "subject_ids", Hashing::Hashed),
    ("RequestMeta", "plan", Hashing::Excluded),
    ("RequestMeta", "deadline_ms", Hashing::Excluded),
    ("RequestMeta", "sticky", Hashing::Hashed),
    ("RequestMeta", "trace_parent", Hashing::Excluded),
    ("RequestMeta", "prompt_version", Hashing::Hashed),
    ("RequestMeta", "caller_ref", Hashing::Hashed),
    ("Stickiness", "sticky_key", Hashing::Hashed),
    ("AiInput", "system", Hashing::Hashed),
    ("AiInput", "parts", Hashing::Hashed),
    ("AiInput", "response_schema_json", Hashing::Hashed),
    ("AiInput", "images", Hashing::Hashed),
    ("AiInput", "reasoning_effort", Hashing::Hashed),
    ("AiInput", "max_output_tokens", Hashing::Hashed),
    ("PromptPart", "text", Hashing::Hashed),
    ("PromptPart", "cacheable", Hashing::Hashed),
    ("ImageRef", "url", Hashing::Excluded),
    ("ImageRef", "sha256", Hashing::Hashed),
    ("ImageRef", "size_bytes", Hashing::Hashed),
    ("ImageRef", "content_type", Hashing::Hashed),
    ("ImageRef", "expires_unix_ms", Hashing::Excluded),
];

/// The canonical value of one request.
pub fn canonical_request(meta: &RequestMeta, input: &AiInput) -> Value {
    let mut root = Map::new();
    put_message(&mut root, "input", ai_input(input));
    put_message(&mut root, "meta", request_meta(meta));
    Value::Object(root)
}

/// Input hash of a request already mapped to the domain: the hash of its
/// normalized proto (`meta_to_proto`, `input_to_proto`). The gRPC service
/// stores this one and the queue worker recomputes it from the job body, so
/// both sides always agree; for a canonical caller message (explicit mode,
/// lowercase UUIDs) it equals the hash of the message as sent.
pub fn domain_input_hash(
    meta: &crate::domain::request::RequestMeta,
    input: &crate::domain::request::AiInput,
) -> String {
    request_input_hash(
        &super::convert::meta_to_proto(meta),
        &super::convert::input_to_proto(input),
    )
}

/// `sha256:<hex>` input hash of one request.
pub fn request_input_hash(meta: &RequestMeta, input: &AiInput) -> String {
    input_hash(&canonical_json(&canonical_request(meta, input)))
}

fn request_meta(meta: &RequestMeta) -> Map<String, Value> {
    let mut out = Map::new();
    // request_id, trace_parent, deadline_ms and plan are deliberately not
    // hashed (see the module rules).
    put_str(&mut out, "operation", &meta.operation);
    put_int(&mut out, "mode", i64::from(meta.mode));
    put_int(&mut out, "priority", i64::from(meta.priority));
    put_str(&mut out, "channel", &meta.channel);
    put_str(&mut out, "tenant_id", &meta.tenant_id);
    put_str(&mut out, "actor_id", &meta.actor_id);
    put_strings(&mut out, "subject_ids", &meta.subject_ids);
    if let Some(sticky) = &meta.sticky {
        put_message(&mut out, "sticky", stickiness(sticky));
    }
    put_str(&mut out, "prompt_version", &meta.prompt_version);
    put_str(&mut out, "caller_ref", &meta.caller_ref);
    out
}

fn stickiness(sticky: &Stickiness) -> Map<String, Value> {
    let mut out = Map::new();
    put_str(&mut out, "sticky_key", &sticky.sticky_key);
    out
}

fn ai_input(input: &AiInput) -> Map<String, Value> {
    let mut out = Map::new();
    put_str(&mut out, "system", &input.system);
    if !input.parts.is_empty() {
        let parts = input
            .parts
            .iter()
            .map(|part| Value::Object(prompt_part(part)))
            .collect();
        out.insert("parts".to_owned(), Value::Array(parts));
    }
    put_str(
        &mut out,
        "response_schema_json",
        &input.response_schema_json,
    );
    if !input.images.is_empty() {
        let images = input
            .images
            .iter()
            .map(|image| Value::Object(image_ref(image)))
            .collect();
        out.insert("images".to_owned(), Value::Array(images));
    }
    put_str(&mut out, "reasoning_effort", &input.reasoning_effort);
    put_int(
        &mut out,
        "max_output_tokens",
        i64::from(input.max_output_tokens),
    );
    out
}

fn prompt_part(part: &PromptPart) -> Map<String, Value> {
    let mut out = Map::new();
    put_str(&mut out, "text", &part.text);
    put_bool(&mut out, "cacheable", part.cacheable);
    out
}

fn image_ref(image: &ImageRef) -> Map<String, Value> {
    let mut out = Map::new();
    // url and expires_unix_ms are deliberately not hashed.
    put_str(&mut out, "sha256", &image.sha256);
    put_int(&mut out, "size_bytes", i64::from(image.size_bytes));
    put_str(&mut out, "content_type", &image.content_type);
    out
}

fn put_str(out: &mut Map<String, Value>, key: &str, value: &str) {
    if !value.is_empty() {
        out.insert(key.to_owned(), Value::from(value));
    }
}

fn put_strings(out: &mut Map<String, Value>, key: &str, values: &[String]) {
    if !values.is_empty() {
        out.insert(
            key.to_owned(),
            Value::Array(
                values
                    .iter()
                    .map(|value| Value::from(value.as_str()))
                    .collect(),
            ),
        );
    }
}

fn put_int(out: &mut Map<String, Value>, key: &str, value: i64) {
    if value != 0 {
        out.insert(key.to_owned(), Value::from(value));
    }
}

fn put_bool(out: &mut Map<String, Value>, key: &str, value: bool) {
    if value {
        out.insert(key.to_owned(), Value::Bool(true));
    }
}

fn put_message(out: &mut Map<String, Value>, key: &str, value: Map<String, Value>) {
    if !value.is_empty() {
        out.insert(key.to_owned(), Value::Object(value));
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use prost::Message;
    use prost_types::FileDescriptorSet;

    use super::*;
    use crate::proto::pb::{Plan, QuotaLimits};

    const DESCRIPTOR: &[u8] = include_bytes!(concat!(env!("OUT_DIR"), "/llmgw_v1.bin"));

    #[test]
    fn field_rules_cover_every_proto_field_of_the_hashed_messages() {
        let set = FileDescriptorSet::decode(DESCRIPTOR).expect("descriptor set");
        let messages: BTreeSet<&str> = FIELD_RULES.iter().map(|(message, _, _)| *message).collect();
        for message in messages {
            let descriptor = set
                .file
                .iter()
                .flat_map(|file| file.message_type.iter())
                .find(|candidate| candidate.name() == message)
                .unwrap_or_else(|| panic!("{message} is not in the protos"));
            let in_proto: BTreeSet<&str> =
                descriptor.field.iter().map(|field| field.name()).collect();
            let listed: BTreeSet<&str> = FIELD_RULES
                .iter()
                .filter(|(owner, _, _)| *owner == message)
                .map(|(_, field, _)| *field)
                .collect();
            assert_eq!(
                in_proto, listed,
                "{message}: classify every proto field in FIELD_RULES"
            );
        }
    }

    #[test]
    fn excluded_meta_fields_do_not_change_the_hash() {
        let input = AiInput {
            system: "s".to_owned(),
            ..AiInput::default()
        };
        let first = RequestMeta {
            request_id: "a".to_owned(),
            operation: "op".to_owned(),
            deadline_ms: 1,
            trace_parent: "t1".to_owned(),
            ..RequestMeta::default()
        };
        let second = RequestMeta {
            request_id: "b".to_owned(),
            deadline_ms: 2,
            trace_parent: "t2".to_owned(),
            plan: Some(Plan {
                code: "pro".to_owned(),
                limits: Some(QuotaLimits {
                    daily_subject_limit: Some(0),
                }),
            }),
            ..first.clone()
        };
        assert_eq!(
            request_input_hash(&first, &input),
            request_input_hash(&second, &input)
        );
    }

    #[test]
    fn a_re_signed_image_is_the_same_image() {
        let image = ImageRef {
            url: "https://cdn.example.test/a?sig=1".to_owned(),
            sha256: "a".repeat(64),
            size_bytes: 10,
            content_type: "image/jpeg".to_owned(),
            expires_unix_ms: 1,
        };
        let first = AiInput {
            images: vec![image.clone()],
            ..AiInput::default()
        };
        let second = AiInput {
            images: vec![ImageRef {
                url: "https://cdn.example.test/a?sig=2".to_owned(),
                expires_unix_ms: 2,
                ..image.clone()
            }],
            ..AiInput::default()
        };
        let other_bytes = AiInput {
            images: vec![ImageRef {
                sha256: "b".repeat(64),
                ..image
            }],
            ..AiInput::default()
        };
        let meta = RequestMeta::default();
        assert_eq!(
            request_input_hash(&meta, &first),
            request_input_hash(&meta, &second)
        );
        assert_ne!(
            request_input_hash(&meta, &first),
            request_input_hash(&meta, &other_bytes)
        );
    }

    #[test]
    fn an_empty_message_equals_an_unset_one() {
        let input = AiInput {
            parts: vec![PromptPart::default()],
            ..AiInput::default()
        };
        let unset = RequestMeta::default();
        let empty = RequestMeta {
            sticky: Some(Stickiness::default()),
            ..RequestMeta::default()
        };
        assert_eq!(
            request_input_hash(&unset, &input),
            request_input_hash(&empty, &input)
        );
    }
}
