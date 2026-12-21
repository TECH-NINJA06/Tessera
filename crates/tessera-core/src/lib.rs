//! Tessera domain types (spec: "Asset model and commit protocol", entities D0).
//!
//! - [`ids`]: entity ids (UUIDv7, so ids sort by creation time) and random tokens.
//! - [`model`]: the states and enums stored in D0, with their allowed transitions.
//! - [`vault`]: envelope encryption of connection credentials with a per-tenant
//!   data key (spec: "Security, tenancy and compliance" -> "Credentials").
//! - [`region`]: regions, bucket-region placement and tenant region pinning.
//! - [`secret`]: a string wrapper whose `Debug` never prints the value.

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
