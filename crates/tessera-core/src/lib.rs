//! Tessera domain types (spec: "Asset model and commit protocol", entities D0).

pub mod features;
pub mod ids;
pub mod model;
pub mod region;
pub mod secret;
pub mod vault;

pub use model::{
    ConnectionState, JobKind, JobState, PlaybackPolicy, Provider, RevisionState, StoragePolicy,
    Tier,
};
pub use secret::SecretString;

/// One invalid input field, for 422 responses (RFC 9457 "invalid-params").
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct FieldError {
    pub field: String,
    pub message: String,
}

impl FieldError {
    pub fn new(field: impl Into<String>, message: impl Into<String>) -> Self {
        FieldError {
            field: field.into(),
            message: message.into(),
        }
    }
}
