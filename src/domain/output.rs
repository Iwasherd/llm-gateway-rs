//! Answer validation against the request's response schema.

use serde_json::Value;

use super::error_class::ErrorClass;

/// Whether a response schema compiles (checked at admission).
pub fn schema_compiles(schema_json: &str) -> bool {
    serde_json::from_str::<Value>(schema_json)
        .ok()
        .is_some_and(|schema| jsonschema::validator_for(&schema).is_ok())
}

/// `Ok` when the answer is usable: a non-empty text, and with a schema, JSON
/// that validates against it.
pub fn validate_answer(schema_json: &str, answer: &str) -> Result<(), ErrorClass> {
    if answer.trim().is_empty() {
        return Err(ErrorClass::EmptyReply);
    }
    if schema_json.trim().is_empty() {
        return Ok(());
    }
    let schema: Value =
        serde_json::from_str(schema_json).map_err(|_| ErrorClass::InvalidRequest)?;
    let validator = jsonschema::validator_for(&schema).map_err(|_| ErrorClass::InvalidRequest)?;
    let instance: Value = serde_json::from_str(answer).map_err(|_| ErrorClass::InvalidOutput)?;
    if validator.is_valid(&instance) {
        Ok(())
    } else {
        Err(ErrorClass::InvalidOutput)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SCHEMA: &str = r#"{"type":"object","required":["title"],"properties":{"title":{"type":"string"}},"additionalProperties":false}"#;

    #[test]
    fn valid_json_passes() {
        assert_eq!(validate_answer(SCHEMA, r#"{"title":"x"}"#), Ok(()));
    }

    #[test]
    fn schema_violations_and_non_json_are_invalid_output() {
        assert_eq!(
            validate_answer(SCHEMA, r#"{"title":1}"#),
            Err(ErrorClass::InvalidOutput)
        );
        assert_eq!(
            validate_answer(SCHEMA, "not json"),
            Err(ErrorClass::InvalidOutput)
        );
    }

    #[test]
    fn empty_answers_are_empty_replies() {
        assert_eq!(validate_answer("", "  "), Err(ErrorClass::EmptyReply));
        assert_eq!(validate_answer("", "plain text"), Ok(()));
    }

    #[test]
    fn broken_schemas_do_not_compile() {
        assert!(schema_compiles(SCHEMA));
        assert!(!schema_compiles(r#"{"type":"nonsense"}"#));
        assert!(!schema_compiles("{"));
    }
}
