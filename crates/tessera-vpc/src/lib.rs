//! Customer-VPC workers (Phase 4). Design review:
//!
//! **Goal.** A tenant in VPC mode processes assets with zero media bytes and zero storage credentials leaving its
//! account. Behind the `vpc_workers` feature flag (the enterprise plan's gate; no billing here).
//!
//! **Shape.** The customer runs the same `tessera-worker` image in its own AWS or GCP account (Terraform module and
//! Helm chart under `deploy/`), started with `--vpc`. It holds no Tessera database URL, no master key and no Temporal
//! address. It dials one outbound connection: an mTLS gRPC stream (`JobChannel.Open`, tonic over rustls, TLS 1.3)
//! to the gateway in Tessera's control plane. No inbound port exists in the customer's account.
//!
//! **Identity.** Each pool (a tenant's group of VPC workers) gets client certificates from Tessera's VPC CA, whose key
//! is sealed in D0 under the master key. The gateway verifies the chain, then maps the certificate's SHA-256 to its
//! pool and tenant (`tessera_vpc_cert_lookup`), refusing revoked pools and revoked or expired certificates, at the
//! handshake and again every few seconds on open streams. Rotation issues a second certificate alongside the first;
//! the old one is revoked once workers have rolled.
//!
//! **What crosses.** Tessera sends job descriptors: ids, the source path, the output prefix, the ladder spec, and the
//! D0 rows the step reads (revision, asset, probe metadata, the connection's non-secret options). The worker returns
//! progress, probe metadata, commit results (generation, checksum, rendition ids) and usage. Media never crosses: the
//! worker reads the source and writes segments, manifests and the commit record in the customer's bucket directly.
//!
//! **Credentials.** A VPC tenant's connections are `credentials_location: "customer"`: D0 stores no credentials (a
//! CHECK constraint enforces it) and names the pool. The worker opens them with credentials local to the account (an
//! instance role or workload identity, or a mounted secret per connection id). Tessera's verifier never opens them:
//! verification is a job the worker runs (the conformance kit, in the customer's account), and every control-plane
//! path that would open storage refuses with `connection.customer_held`.
//!
//! **Temporal.** Chosen: a gateway activity, not a separate dispatcher. The job graph stays one Temporal workflow per
//! revision with the same steps, retries and timeouts. Each step does its D0 bookkeeping in the control plane as
//! today; only its media part is forwarded over the stream to a connected worker of the pool, and the activity
//! applies the result. A VPC tenant's workflows run on the `<queue>-vpc` task queue, polled by the control-plane
//! processes that host the gateway. A dropped stream fails the step as retryable, so Temporal retries it on the next
//! worker; no worker connected pauses it (as an offline agent does) instead of failing it. A separate dispatcher would
//! have duplicated durability Temporal already gives, and exposing Temporal itself to customer accounts would hand
//! them a multi-tenant control surface.
//!
//! **Metering.** Each job's usage (worker seconds, source bytes read, bytes written) is recorded as `vpc.*` usage
//! events next to the usual encode minutes. Pricing comes with billing, last.

pub mod client;
pub mod gateway;
pub mod pki;
pub mod tap;
pub mod tls;

#[allow(clippy::all, missing_docs)]
pub mod proto {
    tonic::include_proto!("tessera.vpc.v1");
}

pub use gateway::{DispatchError, Gateway, Outcome};
pub use tap::Tap;

/// Job kinds the channel carries.
pub mod kind {
    pub const PROBE: &str = "probe";
    pub const FAST_START: &str = "fast_start";
    pub const LADDER: &str = "ladder";
    pub const VERIFY: &str = "verify";
}

/// How a failed step comes back (`StepFailure.kind`).
pub mod failure {
    pub const RETRY: &str = "retry";
    pub const FATAL: &str = "fatal";
    pub const PAUSED: &str = "paused";
}
