//! Admission checks that depend only on the request and its rule. The caller
//! check is in the interface; idempotency is in the application.

use uuid::Uuid;

use super::request::AiInput;

pub const MAX_IMAGES: usize = 5;
pub const MAX_IMAGE_BYTES: u32 = 10 * 1024 * 1024;
pub const IMAGE_CONTENT_TYPES: [&str; 4] = ["image/jpeg", "image/png", "image/webp", "image/gif"];

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AdmissionError {
    /// Malformed metadata or input: gRPC INVALID_ARGUMENT.
    Invalid(String),
    /// Well formed, but this operation may not run like this (unknown
    /// operation, no enabled route step): gRPC FAILED_PRECONDITION.
    ///
    /// Contract with callers: FAILED_PRECONDITION means "nothing was inserted
    /// and nothing ran", so a caller may safely take another path. It is
    /// produced only by admission, before the `ai.requests` insert and before
    /// any provider call; every later refusal uses another status.
    Precondition(String),
}

/// Subjects must arrive sorted and unique (the input hash depends on the
/// order, so the gateway does not reorder them).
pub fn check_subjects(subjects: &[Uuid]) -> Result<(), AdmissionError> {
    if subjects.windows(2).all(|pair| pair[0] < pair[1]) {
        Ok(())
    } else {
        Err(AdmissionError::Invalid(
            "subject_ids must be sorted and unique".into(),
        ))
    }
}

/// Image URLs must be `https://<host>/...` with the host in `allowed_hosts`,
/// no user info and no explicit port, so the gateway never forwards a URL a
/// provider would fetch from an arbitrary host (SSRF).
pub fn check_image_url(url: &str, allowed_hosts: &[String]) -> Result<(), AdmissionError> {
    let invalid =
        || AdmissionError::Invalid("image url must be https on an allowlisted media host".into());
    let rest = url.strip_prefix("https://").ok_or_else(invalid)?;
    let authority_end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    let host = &rest[..authority_end];
    if host.is_empty() || host.contains(['@', ':', '\\']) {
        return Err(invalid());
    }
    let host = host.to_ascii_lowercase();
    if !allowed_hosts
        .iter()
        .any(|allowed| allowed.eq_ignore_ascii_case(&host))
    {
        return Err(invalid());
    }
    Ok(())
}

/// Images: at most 5, at most 10 MiB each, a known content type, a sha256,
/// and a signed URL on an allowlisted host that stays valid past the
/// deadline.
pub fn check_images(
    input: &AiInput,
    deadline_unix_ms: u64,
    allowed_hosts: &[String],
) -> Result<(), AdmissionError> {
    if input.images.len() > MAX_IMAGES {
        return Err(AdmissionError::Invalid(format!(
            "at most {MAX_IMAGES} images are allowed"
        )));
    }
    for image in &input.images {
        if image.size_bytes == 0 || image.size_bytes > MAX_IMAGE_BYTES {
            return Err(AdmissionError::Invalid(
                "image size must be between 1 byte and 10 MiB".into(),
            ));
        }
        if !IMAGE_CONTENT_TYPES.contains(&image.content_type.as_str()) {
            return Err(AdmissionError::Invalid(
                "image content type must be jpeg, png, webp or gif".into(),
            ));
        }
        let hex_ok = image.sha256.len() == 64
            && image
                .sha256
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b));
        if !hex_ok {
            return Err(AdmissionError::Invalid(
                "image sha256 must be 64 lowercase hex characters".into(),
            ));
        }
        if image.url.is_empty() {
            return Err(AdmissionError::Invalid("image url is required".into()));
        }
        check_image_url(&image.url, allowed_hosts)?;
        if image.expires_unix_ms <= deadline_unix_ms {
            return Err(AdmissionError::Invalid(
                "image url expires before the request deadline".into(),
            ));
        }
    }
    Ok(())
}

/// A schema, when given, must be a JSON object that compiles.
pub fn check_schema(input: &AiInput) -> Result<(), AdmissionError> {
    if !input.has_schema() {
        return Ok(());
    }
    let is_object = matches!(
        serde_json::from_str::<serde_json::Value>(&input.response_schema_json),
        Ok(serde_json::Value::Object(_))
    );
    if is_object && super::output::schema_compiles(&input.response_schema_json) {
        Ok(())
    } else {
        Err(AdmissionError::Invalid(
            "response_schema_json must be a valid JSON schema object".into(),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::request::ImageRef;

    fn uuid(n: u8) -> Uuid {
        Uuid::from_bytes([n; 16])
    }

    #[test]
    fn subjects_must_be_sorted_and_unique() {
        assert!(check_subjects(&[]).is_ok());
        assert!(check_subjects(&[uuid(1), uuid(2)]).is_ok());
        assert!(check_subjects(&[uuid(2), uuid(1)]).is_err());
        assert!(check_subjects(&[uuid(1), uuid(1)]).is_err());
    }

    fn image() -> ImageRef {
        ImageRef {
            url: "https://cdn.example.com/x".into(),
            sha256: "a".repeat(64),
            size_bytes: 1000,
            content_type: "image/jpeg".into(),
            expires_unix_ms: 2_000,
        }
    }

    #[test]
    fn images_are_bounded_and_outlive_the_deadline() {
        let mut input = AiInput {
            images: vec![image()],
            ..AiInput::default()
        };
        let hosts = vec!["cdn.example.com".to_owned()];
        assert!(check_images(&input, 1_000, &hosts).is_ok());
        assert!(check_images(&input, 2_000, &hosts).is_err());
        input.images[0].content_type = "image/tiff".into();
        assert!(check_images(&input, 1_000, &hosts).is_err());
        input.images = vec![image(); 6];
        assert!(check_images(&input, 1_000, &hosts).is_err());
        let mut big = image();
        big.size_bytes = MAX_IMAGE_BYTES + 1;
        input.images = vec![big];
        assert!(check_images(&input, 1_000, &hosts).is_err());
    }

    #[test]
    fn image_urls_must_be_https_on_an_allowlisted_host() {
        let hosts = vec!["cdn.example.com".to_owned()];
        let ok = |url: &str| check_image_url(url, &hosts).is_ok();
        assert!(ok("https://cdn.example.com/a/b.jpg?sig=1"));
        assert!(ok("https://CDN.example.com/a"));
        assert!(!ok("http://cdn.example.com/a"));
        assert!(!ok("https://evil.example/a"));
        assert!(!ok("https://cdn.example.com.evil.example/a"));
        assert!(!ok("https://cdn.example.com@evil.example/a"));
        assert!(!ok("https://cdn.example.com:8443/a"));
        assert!(!ok("https://169.254.169.254/latest"));
        assert!(!ok("file:///etc/passwd"));
        assert!(!check_image_url("https://cdn.example.com/a", &[]).is_ok());
    }

    #[test]
    fn schema_must_be_an_object() {
        let mut input = AiInput::default();
        assert!(check_schema(&input).is_ok());
        input.response_schema_json = "{\"type\":\"object\"}".into();
        assert!(check_schema(&input).is_ok());
        input.response_schema_json = "[1]".into();
        assert!(check_schema(&input).is_err());
    }
}
