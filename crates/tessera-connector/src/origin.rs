//! Who caused a failure (spec: "Customer-origin outages are reported separately, with the provider's error, so the
//! customer can see whether their storage or Tessera caused a failure"; Phase 3 week 35).

/// The source of a failure with a stable error code.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorSource {
    /// The customer's storage (or local agent, or OAuth grant) failed or refused.
    CustomerStorage,
    /// The customer's input: the file itself, or a configuration Tessera refused.
    Input,
    /// Tessera.
    Tessera,
}

impl ErrorSource {
    pub fn as_str(self) -> &'static str {
        match self {
            ErrorSource::CustomerStorage => "customer_storage",
            ErrorSource::Input => "input",
            ErrorSource::Tessera => "tessera",
        }
    }
}

/// Classify a stable problem/error code (`connection.permission_denied`,
/// `storage.error`, `media.decode_failed`, `job.failed`...).
pub fn error_source(code: &str) -> ErrorSource {
    match code {
        // Tessera's own budget and Tessera calling what the provider lacks.
        "connection.quota_exhausted" | "connection.unsupported" => ErrorSource::Tessera,
        "connection.invalid" | "connection.streaming_required" => ErrorSource::Input,
        "asset.source_not_found" | "streaming.source_copy_missing" => ErrorSource::CustomerStorage,
        c if ["storage.", "agent.", "origin.", "oauth.", "connection."].iter().any(|p| c.starts_with(p)) => ErrorSource::CustomerStorage,
        c if c.starts_with("media.") || c.starts_with("source.") => ErrorSource::Input,
        _ => ErrorSource::Tessera,
    }
}

/// Whether the code means the customer's storage is failing (an outage), as
/// opposed to one missing or changed object.
pub fn is_outage(code: &str) -> bool {
    error_source(code) == ErrorSource::CustomerStorage
        && !matches!(code, "storage.not_found" | "storage.condition_failed" | "asset.source_not_found" | "streaming.source_copy_missing")
}

/// A provider's error message as shown to the customer: URL query strings (which
/// can carry signatures) removed, at most 500 characters.
pub fn redact_message(msg: &str) -> String {
    let mut out = String::with_capacity(msg.len().min(512));
    let mut in_query = false;
    for c in msg.chars() {
        if c == '?' {
            in_query = true;
            out.push_str("?…");
            continue;
        }
        if in_query && (c.is_whitespace() || c == '"' || c == ',' || c == ')') {
            in_query = false;
        }
        if !in_query {
            out.push(c);
        }
    }
    if out.chars().count() > 500 {
        out = out.chars().take(499).collect::<String>() + "…";
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sources() {
        assert_eq!(error_source("connection.permission_denied"), ErrorSource::CustomerStorage);
        assert_eq!(error_source("storage.download_locked"), ErrorSource::CustomerStorage);
        assert_eq!(error_source("agent.offline"), ErrorSource::CustomerStorage);
        assert_eq!(error_source("connection.quota_exhausted"), ErrorSource::Tessera);
        assert_eq!(error_source("media.decode_failed"), ErrorSource::Input);
        assert_eq!(error_source("job.failed"), ErrorSource::Tessera);
        assert_eq!(error_source("shield.unavailable"), ErrorSource::Tessera);
        assert!(is_outage("storage.error") && is_outage("connection.invalid_grant"));
        assert!(!is_outage("storage.not_found") && !is_outage("job.failed"));
        let m = redact_message("PermissionDenied at read, context: { uri: https://b.s3.amazonaws.com/x?X-Amz-Signature=abc&y=1 } => AccessDenied");
        assert!(!m.contains("Signature") && m.contains("AccessDenied") && m.contains("https://b.s3.amazonaws.com/x?…"), "{m}");
        assert_eq!(redact_message(&"x".repeat(900)).chars().count(), 500);
    }
}
