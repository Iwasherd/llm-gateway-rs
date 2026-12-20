//! Canonical JSON and the input hash.
//!
//! The input hash proves that a retry with the same `request_id` asks the same
//! question. It is `sha256:` + lowercase hex of the SHA-256 of the canonical
//! JSON text of `{"input": <AiInput>, "meta": <RequestMeta minus request_id,
//! trace_parent, deadline_ms, plan>}`.
//!
//! The canonical text is language independent, so a client in any language can
//! compute the same hash: object keys sorted by code point, no whitespace,
//! strings escaped exactly as `JSON.stringify` does. Which fields appear is
//! decided when a proto message is turned into a canonical value
//! (`proto::canonical`): default values are omitted, so adding a field later
//! never changes an old hash. Vectors: `proto/fixtures/input-hash.json`.
//!
//! Pure: no I/O.

use serde_json::Value;
use sha2::{Digest, Sha256};

/// Canonical JSON text of a value. Only integers are expected as numbers
/// (the hashed messages have no floating point fields).
pub fn canonical_json(value: &Value) -> String {
    let mut out = String::new();
    write_value(value, &mut out);
    out
}

/// `sha256:<64 lowercase hex>` of a canonical JSON text.
pub fn input_hash(canonical: &str) -> String {
    let digest = Sha256::digest(canonical.as_bytes());
    let mut out = String::with_capacity(7 + 64);
    out.push_str("sha256:");
    for byte in digest {
        out.push(HEX[(byte >> 4) as usize] as char);
        out.push(HEX[(byte & 0x0f) as usize] as char);
    }
    out
}

const HEX: &[u8; 16] = b"0123456789abcdef";

fn write_value(value: &Value, out: &mut String) {
    match value {
        Value::Null => out.push_str("null"),
        Value::Bool(true) => out.push_str("true"),
        Value::Bool(false) => out.push_str("false"),
        Value::Number(number) => out.push_str(&number.to_string()),
        Value::String(text) => write_string(text, out),
        Value::Array(items) => {
            out.push('[');
            for (index, item) in items.iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                write_value(item, out);
            }
            out.push(']');
        }
        Value::Object(map) => {
            // Sorted explicitly: serde_json keeps insertion order when another
            // crate enables its `preserve_order` feature. Keys are ASCII field
            // names, so byte order equals the UTF-16 order JavaScript sorts by.
            let mut entries: Vec<(&String, &Value)> = map.iter().collect();
            entries.sort_by(|left, right| left.0.cmp(right.0));
            out.push('{');
            for (index, (key, item)) in entries.into_iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                write_string(key, out);
                out.push(':');
                write_value(item, out);
            }
            out.push('}');
        }
    }
}

/// `JSON.stringify` string escaping: `"` and `\`, the short forms for
/// backspace, form feed, newline, carriage return and tab, `\u00xx` (lowercase
/// hex) for the other control characters below U+0020. Everything else,
/// including non-ASCII, U+007F, U+2028 and U+2029, is written as is.
fn write_string(text: &str, out: &mut String) {
    out.push('"');
    for ch in text.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\u{08}' => out.push_str("\\b"),
            '\u{0c}' => out.push_str("\\f"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            control if (control as u32) < 0x20 => {
                let code = control as u32;
                out.push_str("\\u00");
                out.push(HEX[(code >> 4) as usize] as char);
                out.push(HEX[(code & 0x0f) as usize] as char);
            }
            other => out.push(other),
        }
    }
    out.push('"');
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn keys_are_sorted_and_nested() {
        let value = json!({"b": 1, "a": {"d": [true, null], "c": "x"}});
        assert_eq!(
            canonical_json(&value),
            r#"{"a":{"c":"x","d":[true,null]},"b":1}"#
        );
    }

    #[test]
    fn strings_escape_like_json_stringify() {
        let value = json!("q\"b\\\u{01}\u{1f}\n\t\u{7f}\u{2028}é");
        assert_eq!(
            canonical_json(&value),
            "\"q\\\"b\\\\\\u0001\\u001f\\n\\t\u{7f}\u{2028}é\""
        );
    }

    #[test]
    fn hash_has_the_stored_shape() {
        let hash = input_hash("{}");
        assert_eq!(
            hash,
            "sha256:44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a"
        );
    }
}
