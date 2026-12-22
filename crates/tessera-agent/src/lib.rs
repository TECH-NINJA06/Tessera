//! Tessera's local agent (Tier C; spec: "Local agent (Tier C): a single binary on the customer's machine that opens
//! an outbound tunnel to the nearest relay; no inbound ports").

pub mod agent;
pub mod config;
pub mod proto;
pub mod roots;
pub mod tls;

pub use agent::{Agent, AgentOptions, SocketRecord};
pub use roots::{RootConfig, Roots};
