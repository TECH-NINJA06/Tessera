//! Tessera domain types (spec: "Asset model and commit protocol", entities D0).
//!
//! - [`ids`]: entity ids (UUIDv7, so ids sort by creation time) and random tokens.
//! - [`model`]: the states and enums stored in D0, with their allowed transitions.
//! - [`vault`]: envelope encryption of connection credentials with a per-tenant
//!   data key (spec: "Security, tenancy and compliance" -> "Credentials").
//! - [`secret`]: a string wrapper whose `Debug` never prints the value.

pub mod ids;
pub mod model;
pub mod secret;
pub mod vault;

pub use model::{
    ConnectionState, JobKind, JobState, PlaybackPolicy, Provider, RevisionState, StoragePolicy,
    Tier,
};
pub use secret::SecretString;
