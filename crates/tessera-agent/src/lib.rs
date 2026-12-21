//! Tessera's local agent (Tier C; spec: "Local agent (Tier C): a single binary on the
//! customer's machine that opens an outbound tunnel to the nearest relay; no inbound
//! ports").
//!
//! - [`proto`]: the versioned agent-relay protocol (shared with `tessera-relay`).
//! - [`roots`]: exported folders and path confinement.
//! - [`tls`]: how the agent trusts the relay (pinned certificate, CA, web PKI).
//! - [`agent`]: the tunnel: dial, authenticate, serve stat/list/read and write-back
//!   (write/delete), reconnect.
//! - [`config`]: the agent's TOML file.

pub mod agent;
pub mod config;
pub mod proto;
pub mod roots;
pub mod tls;

pub use agent::{Agent, AgentOptions, SocketRecord};
pub use roots::{RootConfig, Roots};
