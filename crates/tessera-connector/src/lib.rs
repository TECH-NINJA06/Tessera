//! Tessera's connector layer: the thin layer above Apache OpenDAL that video
//! workloads need and OpenDAL does not provide (spec: "Storage connectors").
//!
//! - [`capability`]: per-connection capability descriptor, declared vs verified.
//! - [`quota`]: token-bucket budgets; every call spends before it runs.
//! - [`verify`]: commit verifier (size + checksum per written object).
//! - [`commit`]: the revision commit protocol (tessera.json written last).
//! - [`connection`]: the budgeted, counted I/O surface everything else uses.
//! - [`drive`]: Google Drive sources by file id (Picker, `drive.file`).
//! - [`agent`]: Tier C sources through the local agent and a relay (resumable).
//!
//! Change feeds are not implemented yet (Phase 1+).

pub mod agent;
pub mod capability;
pub mod commit;
pub mod config;
pub mod connection;
pub mod d3;
pub mod drive;
pub mod provider;
pub mod quota;
pub mod verify;

pub use capability::{Cap, CapabilityDescriptor, Verified, VersionTokenStrength};
pub use config::{ConnectionConfig, ConnectionsFile, Tier};
pub use connection::{Connection, ConnectorError, IoStatsSnapshot};
pub use verify::{ObjectRecord, verify_object};

pub use opendal;

/// Log directives every Tessera binary appends to its filter, whatever `RUST_LOG`
/// says. OpenDAL's request signer (reqsign) prints its credential provider,
/// including static access keys, at DEBUG; found by the log-scan test.
pub const QUIET_SECRET_LOGGERS: &str =
    "reqsign=warn,reqsign_core=warn,reqsign_aws_v4=warn,reqsign_google=warn,reqsign_azure_storage=warn";

/// The log filter for a binary: the operator's (or `default`), then the pinned
/// directives above, which win for those targets.
pub fn log_filter(default: &str) -> String {
    let user = std::env::var("RUST_LOG").unwrap_or_else(|_| default.to_string());
    format!("{user},{QUIET_SECRET_LOGGERS}")
}
