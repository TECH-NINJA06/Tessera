//! Tessera's connector layer: the thin layer above Apache OpenDAL that video
//! workloads need and OpenDAL does not provide (spec: "Storage connectors").
//!
//! - [`capability`]: per-connection capability descriptor, declared vs verified.
//! - [`quota`]: token-bucket budgets; every call spends before it runs.
//! - [`verify`]: commit verifier (size + checksum per written object).
//! - [`commit`]: the revision commit protocol (tessera.json written last).
//! - [`connection`]: the budgeted, counted I/O surface everything else uses.
//!
//! Change feeds are not implemented yet (Phase 1+).

pub mod capability;
pub mod commit;
pub mod config;
pub mod connection;
pub mod provider;
pub mod quota;
pub mod verify;

pub use capability::{Cap, CapabilityDescriptor, Verified, VersionTokenStrength};
pub use config::{ConnectionConfig, ConnectionsFile, Tier};
pub use connection::{Connection, ConnectorError, IoStatsSnapshot};
pub use verify::{ObjectRecord, verify_object};

pub use opendal;
