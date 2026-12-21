//! Tessera regional shield (spec: "Delivery plane -> Regional shield"; Phase 2 weeks
//! 15-17). Phase 0 E5 proved the core; this is the production service:
//!
//! - [`ring`]: cluster membership and request ownership (rendezvous hashing over
//!   object and 16 MiB range group); failover to the next-ranked node.
//! - [`cache`]: slice cache, RAM over a disk (NVMe) tier; keys include the tenant.
//! - [`shield`]: single-flight slice fetches, prefetch of the next two segments,
//!   per-origin budget (token bucket), serve-stale for manifests, circuit breaker.
//! - [`origin`]: HTTP origins and tenants' own storage through the connector.
//! - [`node`]: auth, routing, forwarding, stats and Prometheus metrics.
//! - [`region`]: region pinning; a node refuses tenants not allowed in its region
//!   (Phase 3 week 30). Requests are spans of the playback session's trace.
//!
//! OQ-5 (Phase 0 gate): the shield fronts Tier B/C assets and quota-limited origins;
//! Tier A direct-origin assets use the CDN's managed tiered cache.

pub mod budget;
pub mod cache;
pub mod node;
pub mod origin;
pub mod qoe;
pub mod region;
pub mod ring;
pub mod shield;

pub use node::{Node, NodeRequest, NodeResponse};
pub use origin::{ConnectorOrigin, FetchError, HttpOrigin, Origin};
pub use region::RegionGate;
pub use ring::{Peer, Ring};
pub use shield::{CacheStatus, Shield, ShieldConfig, ShieldStats, split_segment_number};
