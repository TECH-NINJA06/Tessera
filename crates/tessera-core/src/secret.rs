//! Secret values that must never reach a log line.

use serde::Deserialize;
use zeroize::Zeroize;

/// A string that prints as `[redacted]` and is wiped from memory on drop. It can be
/// deserialized (request bodies carry credentials in) but not serialized, so it
/// cannot leak into a response or a JSON log by accident.
#[derive(Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(transparent)]
pub struct SecretString(String);

impl SecretString {
    pub fn new(s: impl Into<String>) -> Self {
        SecretString(s.into())
    }

    /// The value. Call sites are the only places a secret is used: keep them few.
    pub fn expose(&self) -> &str {
        &self.0
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl std::fmt::Debug for SecretString {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("[redacted]")
    }
}

impl Drop for SecretString {
    fn drop(&mut self) {
        self.0.zeroize();
    }
}

/// Replace every occurrence of each secret in `text` with `[redacted]`. Used on
/// provider error messages before they are stored or returned: an S3 error body,
/// for example, echoes the access key id.
pub fn redact(text: &str, secrets: &[&str]) -> String {
    let mut out = text.to_string();
    for s in secrets {
        if s.len() >= 4 {
            out = out.replace(s, "[redacted]");
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn debug_never_prints_the_value() {
        let s = SecretString::new("hunter2-very-secret");
        assert_eq!(format!("{s:?}"), "[redacted]");
        assert_eq!(s.expose(), "hunter2-very-secret");
    }

    #[test]
    fn redact_replaces_every_occurrence() {
        let t = redact("key AKIA1234 denied; AKIA1234 again", &["AKIA1234", "ab"]);
        assert_eq!(t, "key [redacted] denied; [redacted] again");
    }
}
