//! A storage connection: an OpenDAL operator plus Tessera's capability descriptor,
//! quota budgets and I/O accounting. All media I/O in Tessera goes through here.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use bytes::Bytes;
use opendal::options::{ReadOptions, StatOptions, WriteOptions};

use opendal::{BytesRange, ErrorKind, Metadata, Operator};
use serde::Serialize;

use crate::capability::CapabilityDescriptor;
use crate::config::{ConnectionConfig, Tier};
use crate::quota::{BudgetSet, QuotaConfig, QuotaExhausted, Spend};

/// Stable connector errors. The `type_code` values map to RFC 9457 problem types
/// in the public API (e.g. `connection.quota_exhausted`).
#[derive(Debug, thiserror::Error)]
pub enum ConnectorError {
    #[error(transparent)]
    QuotaExhausted(#[from] QuotaExhausted),
    #[error("provider throttled the request: {0}")]
    Throttled(opendal::Error),
    #[error("not found: {0}")]
    NotFound(opendal::Error),
    #[error("permission denied: {0}")]
    PermissionDenied(opendal::Error),
    #[error("precondition failed (object exists or changed): {0}")]
    ConditionFailed(opendal::Error),
    #[error("unsupported by this provider: {0}")]
    Unsupported(opendal::Error),
    /// Drive's per-file download lockout (403 `downloadQuotaExceeded`): a hard stop
    /// for that file for 24 h, never retried sooner (spec: "Google Drive policy").
    #[error("downloads of this file are locked by the provider for up to 24 h: {0}")]
    DownloadLocked(opendal::Error),
    /// Tier C: the local agent is offline and did not come back within the wait.
    /// Not a failure: the job pauses and resumes when the agent returns (EC-S10).
    #[error("the local agent is offline: {0}")]
    AgentOffline(opendal::Error),
    #[error("storage error: {0}")]
    Storage(opendal::Error),
}

impl ConnectorError {
    pub fn type_code(&self) -> &'static str {
        match self {
            ConnectorError::QuotaExhausted(_) => "connection.quota_exhausted",
            ConnectorError::Throttled(_) => "connection.throttled",
            ConnectorError::NotFound(_) => "storage.not_found",
            ConnectorError::PermissionDenied(_) => "connection.permission_denied",
            ConnectorError::ConditionFailed(_) => "storage.condition_failed",
            ConnectorError::Unsupported(_) => "connection.unsupported",
            ConnectorError::DownloadLocked(_) => "storage.download_locked",
            ConnectorError::AgentOffline(_) => "agent.offline",
            ConnectorError::Storage(_) => "storage.error",
        }
    }

    /// Whether the customer's storage caused this error (spec: "Customer-origin outages are reported separately, with
    /// the provider's error, so the customer can see whether their storage or Tessera caused a failure").
    pub fn is_customer_origin(&self) -> bool {
        !matches!(
            self,
            ConnectorError::QuotaExhausted(_) | ConnectorError::Unsupported(_) | ConnectorError::NotFound(_) | ConnectorError::ConditionFailed(_)
        )
    }

    /// The `result` label of `tessera_connector_requests_total`.
    pub fn result_class(&self) -> &'static str {
        match self {
            ConnectorError::NotFound(_) => "not_found",
            ConnectorError::ConditionFailed(_) => "conflict",
            ConnectorError::Throttled(_) => "throttled",
            ConnectorError::QuotaExhausted(_) | ConnectorError::Unsupported(_) => "tessera_error",
            _ => "origin_error",
        }
    }

    pub fn opendal(&self) -> Option<&opendal::Error> {
        match self {
            ConnectorError::QuotaExhausted(_) => None,
            ConnectorError::Throttled(e)
            | ConnectorError::NotFound(e)
            | ConnectorError::PermissionDenied(e)
            | ConnectorError::ConditionFailed(e)
            | ConnectorError::Unsupported(e)
            | ConnectorError::DownloadLocked(e)
            | ConnectorError::AgentOffline(e)
            | ConnectorError::Storage(e) => Some(e),
        }
    }
}

/// Is this error the provider telling us to slow down? 429 maps to RateLimited; Google returns rate limits as 403
/// with a reason string, which OpenDAL surfaces as PermissionDenied, so the message is checked too.
fn is_throttle(e: &opendal::Error) -> bool {
    if e.kind() == ErrorKind::RateLimited {
        return true;
    }
    if e.kind() == ErrorKind::PermissionDenied {
        let msg = e.to_string();
        return [
            "rateLimitExceeded",
            "userRateLimitExceeded",
            "SlowDown",
        ]
        .iter()
        .any(|needle| msg.contains(needle))
            || msg.contains("quotaExceeded") && !msg.contains(crate::drive::DOWNLOAD_LOCKED);
    }
    false
}

fn classify(e: opendal::Error) -> ConnectorError {
    if e.to_string().contains(crate::agent::AGENT_OFFLINE) {
        return ConnectorError::AgentOffline(e);
    }
    if e.kind() == ErrorKind::PermissionDenied && e.to_string().contains(crate::drive::DOWNLOAD_LOCKED) {
        return ConnectorError::DownloadLocked(e);
    }
    if is_throttle(&e) {
        return ConnectorError::Throttled(e);
    }
    // A provider that declares a feature but answers 501 Not Implemented (B2's S3
    // API with If-Match writes) does not support it: callers fall back.
    let msg = e.to_string();
    if msg.contains("status: 501") || msg.contains("NotImplemented") {
        return ConnectorError::Unsupported(e);
    }
    match e.kind() {
        ErrorKind::NotFound => ConnectorError::NotFound(e),
        ErrorKind::PermissionDenied => ConnectorError::PermissionDenied(e),
        ErrorKind::AlreadyExists | ErrorKind::ConditionNotMatch => {
            ConnectorError::ConditionFailed(e)
        }
        ErrorKind::Unsupported => ConnectorError::Unsupported(e),
        _ => ConnectorError::Storage(e),
    }
}

/// Retry policy for errors a provider marks temporary (5xx, timeouts; B2 answers uploads with 503 "no tomes
/// available" by design and expects a retry) and for throttling.
#[derive(Debug, Clone, Copy)]
pub struct RetryPolicy {
    pub max_attempts: u32,
    pub base_delay: Duration,
    pub max_delay: Duration,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        RetryPolicy {
            max_attempts: 3,
            base_delay: Duration::from_millis(200),
            max_delay: Duration::from_secs(5),
        }
    }
}

impl RetryPolicy {
    fn delay(&self, attempt: u32) -> Duration {
        let exp = self.base_delay.saturating_mul(1 << (attempt - 1).min(16));
        let capped = exp.min(self.max_delay);
        // Full jitter on the upper half: [capped/2, capped].
        let half = capped / 2;
        half + half.mul_f64(rand::random::<f64>())
    }
}

fn is_retryable(e: &opendal::Error) -> bool {
    e.is_temporary() || is_throttle(e)
}

#[derive(Debug, Default)]
pub struct IoStats {
    pub reads: AtomicU64,
    pub read_bytes: AtomicU64,
    pub writes: AtomicU64,
    pub write_bytes: AtomicU64,
    pub stats: AtomicU64,
    pub throttled: AtomicU64,
    pub errors: AtomicU64,
    pub retries: AtomicU64,
}

#[derive(Debug, Clone, Copy, Serialize, Default)]
pub struct IoStatsSnapshot {
    pub reads: u64,
    pub read_bytes: u64,
    pub writes: u64,
    pub write_bytes: u64,
    pub stats: u64,
    pub throttled: u64,
    pub errors: u64,
    pub retries: u64,
}

impl IoStats {
    pub fn snapshot(&self) -> IoStatsSnapshot {
        let l = |a: &AtomicU64| a.load(Ordering::Relaxed);
        IoStatsSnapshot {
            reads: l(&self.reads),
            read_bytes: l(&self.read_bytes),
            writes: l(&self.writes),
            write_bytes: l(&self.write_bytes),
            stats: l(&self.stats),
            throttled: l(&self.throttled),
            errors: l(&self.errors),
            retries: l(&self.retries),
        }
    }
}

pub struct Connection {
    pub name: String,
    pub config: ConnectionConfig,
    op: Operator,
    caps: RwLock<CapabilityDescriptor>,
    budgets: BudgetSet,
    stats: Arc<IoStats>,
    /// How long a call may wait for budget before failing with QuotaExhausted.
    pub max_budget_wait: Duration,
    pub retry: RetryPolicy,
    /// `gdrive`: sources addressed `drive:<file id>` are read through the Drive API.
    drive: Option<Arc<crate::drive::DriveClient>>,
    /// `agent` (Tier C): sources addressed `agent:<root>/<path>` are read through
    /// the relay and the local agent's tunnel.
    agent: Option<Arc<crate::agent::AgentClient>>,
    /// Chaos tests only ([`crate::faults`]).
    faults: Option<Arc<crate::faults::FaultPlan>>,
}

impl std::fmt::Debug for Connection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Connection")
            .field("name", &self.name)
            .field("scheme", &self.config.scheme)
            .finish()
    }
}

impl Connection {
    /// Open a connection. Does no I/O; call the conformance kit to verify capabilities. With
    /// [`crate::egress::guard_storage`] on, HTTP-based services connect to public addresses only.
    pub fn open(name: impl Into<String>, config: ConnectionConfig) -> Result<Self, ConnectorError> {
        let op = Operator::via_iter(&config.scheme, config.options.clone()).map_err(classify)?;
        let op = if crate::egress::storage_guarded() && !matches!(config.scheme.as_str(), "fs" | "memory") { crate::egress::guarded(op) } else { op };
        Ok(Self::from_operator(name, config, op))
    }

    pub fn from_operator(name: impl Into<String>, config: ConnectionConfig, op: Operator) -> Self {
        let tier = config.tier();
        let caps = CapabilityDescriptor::declared(&config.scheme, tier, &op.info().capability());
        let quota = config
            .quota
            .clone()
            .unwrap_or_else(|| QuotaConfig::default_for(&config.scheme));
        Connection {
            name: name.into(),
            faults: crate::faults::for_options(&config.options),
            caps: RwLock::new(caps),
            budgets: BudgetSet::from_config(&quota),
            stats: Arc::new(IoStats::default()),
            max_budget_wait: Duration::from_secs(30),
            retry: RetryPolicy::default(),
            config,
            op,
            drive: None,
            agent: None,
        }
    }

    /// Also spend from shared buckets (per OAuth project, per tenant).
    pub fn with_budgets(mut self, extra: Vec<Arc<crate::quota::QuotaBudget>>) -> Self {
        for b in extra {
            self.budgets = self.budgets.with(b);
        }
        self
    }

    /// Serve `drive:<file id>` paths through this Drive API client.
    pub fn with_drive(mut self, drive: crate::drive::DriveClient) -> Self {
        self.drive = Some(Arc::new(drive));
        self
    }

    pub fn drive(&self) -> Option<&crate::drive::DriveClient> {
        self.drive.as_deref()
    }

    /// Serve `agent:<root>/<path>` sources through the local agent.
    pub fn with_agent(mut self, agent: crate::agent::AgentClient) -> Self {
        self.agent = Some(Arc::new(agent));
        self
    }

    pub fn agent(&self) -> Option<&crate::agent::AgentClient> {
        self.agent.as_deref()
    }

    fn agent_source<'a>(&self, path: &'a str) -> Option<(&crate::agent::AgentClient, &'a str)> {
        Some((self.agent.as_deref()?, crate::agent::source_path(path)?))
    }

    /// Is the source read once into D1, with renditions in the one-file-per-chunk layout? Tier B drives and Tier C
    /// through the agent (see [`tessera_core::model::read_once`]).
    pub fn read_once(&self) -> bool {
        self.tier() == Tier::B || self.agent.is_some()
    }

    /// Tier C: sources come through the agent, but outputs are written to (and read back from) `store`, the customer's streaming bucket. Commits
    /// use `store`'s capabilities; the source's version token strength is kept.
    pub fn with_output_store(&self, store: &Connection) -> Connection {
        let config = ConnectionConfig {
            scheme: store.config.scheme.clone(),
            tier: Some(self.tier()),
            options: store.config.options.clone(),
            quota: None,
            outside_probe: None,
        };
        let mut c = Connection::from_operator(self.name.clone(), config, store.op.clone());
        let mut caps = store.capabilities();
        caps.version_token = self.capabilities().version_token;
        c.set_capabilities(caps);
        c.agent = self.agent.clone();
        c.max_budget_wait = self.max_budget_wait;
        c
    }

    /// The Drive client and file id when `path` is a Drive source.
    fn drive_source<'a>(&self, path: &'a str) -> Option<(&crate::drive::DriveClient, &'a str)> {
        Some((self.drive.as_deref()?, crate::drive::file_id(path)?))
    }

    /// An in-memory connection, for tests and local experiments.
    pub fn memory(name: &str) -> Self {
        let config = ConnectionConfig {
            scheme: "memory".into(),
            tier: Some(Tier::A),
            options: Default::default(),
            quota: None,
            outside_probe: None,
        };
        Self::open(name, config).expect("memory service is always available")
    }

    pub fn tier(&self) -> Tier {
        self.config.tier()
    }

    pub fn scheme(&self) -> &str {
        &self.config.scheme
    }

    /// Raw operator, for the conformance kit only. Production paths use the methods
    /// below so that every call is budgeted and counted.
    pub fn operator(&self) -> &Operator {
        &self.op
    }

    pub fn capabilities(&self) -> CapabilityDescriptor {
        self.caps.read().unwrap().clone()
    }

    pub fn set_capabilities(&self, caps: CapabilityDescriptor) {
        *self.caps.write().unwrap() = caps;
    }

    pub fn budgets(&self) -> &BudgetSet {
        &self.budgets
    }

    pub fn io_stats(&self) -> IoStatsSnapshot {
        self.stats.snapshot()
    }

    async fn spend(&self, spend: Spend) -> Result<(), ConnectorError> {
        self.budgets
            .spend(&spend, self.max_budget_wait)
            .await
            .map_err(ConnectorError::from)
    }

    /// Record the outcome of a provider call against the budgets and counters.
    fn settle<T>(&self, r: opendal::Result<T>) -> Result<T, ConnectorError> {
        match r {
            Ok(v) => {
                self.budgets.on_success();
                Ok(v)
            }
            Err(e) => {
                let err = classify(e);
                match err {
                    ConnectorError::Throttled(_) => {
                        self.budgets.on_throttled();
                        self.stats.throttled.fetch_add(1, Ordering::Relaxed);
                    }
                    ConnectorError::NotFound(_) | ConnectorError::ConditionFailed(_) => {}
                    _ => {
                        self.stats.errors.fetch_add(1, Ordering::Relaxed);
                    }
                }
                Err(err)
            }
        }
    }

    /// Run one provider call under the budget, retrying per [`RetryPolicy`] when
    /// `idempotent`. Every attempt spends `spend` again.
    #[cfg(test)]
    pub(crate) async fn attempt<T, F, Fut>(&self, spend: Spend, idempotent: bool, call: F) -> Result<T, ConnectorError>
    where
        F: FnMut() -> Fut,
        Fut: std::future::Future<Output = opendal::Result<T>>,
    {
        self.attempt_as("call", spend, idempotent, call).await
    }

    /// [`Self::attempt`], counted and timed as operation `op` (spec: "connector
    /// latency and error rate per provider").
    pub(crate) async fn attempt_as<T, F, Fut>(&self, op: &'static str, spend: Spend, idempotent: bool, call: F) -> Result<T, ConnectorError>
    where
        F: FnMut() -> Fut,
        Fut: std::future::Future<Output = opendal::Result<T>>,
    {
        let started = std::time::Instant::now();
        let r = self.attempt_inner(spend, idempotent, call).await;
        let provider = self.scheme();
        let result = match &r {
            Ok(_) => "ok",
            Err(e) => e.result_class(),
        };
        tessera_metrics::counter(&tessera_metrics::catalog::CONNECTOR_REQUESTS, &[provider, op, result]).inc();
        tessera_metrics::histogram(&tessera_metrics::catalog::CONNECTOR_DURATION, &[provider, op]).observe(started.elapsed().as_secs_f64());
        r
    }

    async fn attempt_inner<T, F, Fut>(
        &self,
        spend: Spend,
        idempotent: bool,
        mut call: F,
    ) -> Result<T, ConnectorError>
    where
        F: FnMut() -> Fut,
        Fut: std::future::Future<Output = opendal::Result<T>>,
    {
        let max = if idempotent {
            self.retry.max_attempts.max(1)
        } else {
            1
        };
        let mut n = 0;
        loop {
            n += 1;
            self.spend(spend).await?;
            let outcome = match &self.faults {
                Some(f) => match f.before().await {
                    Some(injected) => Err(injected),
                    None => call().await,
                },
                None => call().await,
            };
            match outcome {
                Err(e) if n < max && is_retryable(&e) => {
                    self.stats.retries.fetch_add(1, Ordering::Relaxed);
                    if is_throttle(&e) {
                        self.budgets.on_throttled();
                        self.stats.throttled.fetch_add(1, Ordering::Relaxed);
                    }
                    tracing::debug!(attempt = n, error = %e, "retrying temporary provider error");
                    tokio::time::sleep(self.retry.delay(n)).await;
                }
                other => return self.settle(other),
            }
        }
    }

    /// Drive bills `files.get?alt=media` in its cheaper bucket; this is the unit
    /// cost the budget charges per read (spec: "Google Drive policy").
    fn read_quota_units(&self) -> f64 {
        if self.scheme() == "gdrive" { 1.0 } else { 0.0 }
    }

    pub async fn stat(&self, path: &str) -> Result<Metadata, ConnectorError> {
        self.stats.stats.fetch_add(1, Ordering::Relaxed);
        let spend = Spend::request().with_quota_units(self.read_quota_units());
        if let Some((drive, id)) = self.drive_source(path) {
            return self.attempt_as("stat", spend, true, || drive.stat(id)).await;
        }
        if let Some((agent, p)) = self.agent_source(path) {
            return self.attempt_as("stat", spend, true, || agent.stat(p)).await;
        }
        self.attempt_as("stat", spend, true, || {
            self.op.stat_options(path, StatOptions::default())
        })
        .await
    }

    /// Read `len` bytes at `offset`. May return fewer bytes at end of object.
    pub async fn read_range(
        &self,
        path: &str,
        offset: u64,
        len: u64,
    ) -> Result<Bytes, ConnectorError> {
        let spend = Spend::request()
            .with_bytes(len)
            .with_quota_units(self.read_quota_units());
        if let Some((drive, id)) = self.drive_source(path) {
            let bytes = self.attempt_as("read", spend, true, || drive.read_range(id, offset, len)).await?;
            self.stats.reads.fetch_add(1, Ordering::Relaxed);
            self.stats.read_bytes.fetch_add(bytes.len() as u64, Ordering::Relaxed);
            return Ok(bytes);
        }
        if let Some((agent, p)) = self.agent_source(path) {
            let bytes = self.attempt_as("read", spend, true, || agent.read_range(p, offset, len)).await?;
            self.stats.reads.fetch_add(1, Ordering::Relaxed);
            self.stats.read_bytes.fetch_add(bytes.len() as u64, Ordering::Relaxed);
            return Ok(bytes);
        }
        let buf = self
            .attempt_as("read", spend, true, || {
                let opts = ReadOptions {
                    range: BytesRange::new(offset, Some(len)),
                    ..Default::default()
                };
                self.op.read_options(path, opts)
            })
            .await?;
        let bytes = buf.to_bytes();
        self.stats.reads.fetch_add(1, Ordering::Relaxed);
        self.stats
            .read_bytes
            .fetch_add(bytes.len() as u64, Ordering::Relaxed);
        Ok(bytes)
    }

    pub async fn read_all(&self, path: &str) -> Result<Bytes, ConnectorError> {
        if self.drive_source(path).is_some() || self.agent_source(path).is_some() {
            let size = self.stat(path).await?.content_length();
            return self.read_range(path, 0, size).await;
        }
        let spend = Spend::request().with_quota_units(self.read_quota_units());
        let bytes = self
            .attempt_as("read", spend, true, || self.op.read(path))
            .await?
            .to_bytes();
        self.stats.reads.fetch_add(1, Ordering::Relaxed);
        self.stats
            .read_bytes
            .fetch_add(bytes.len() as u64, Ordering::Relaxed);
        Ok(bytes)
    }

    pub async fn write(&self, path: &str, data: Bytes) -> Result<Metadata, ConnectorError> {
        self.write_with(path, data, WriteOptions::default()).await
    }

    /// Create-only write. Fails with `ConditionFailed` if the object exists.
    /// Only meaningful when `capabilities().conditional_write.effective()`.
    pub async fn write_if_not_exists(
        &self,
        path: &str,
        data: Bytes,
    ) -> Result<Metadata, ConnectorError> {
        self.write_with(
            path,
            data,
            WriteOptions {
                if_not_exists: true,
                ..Default::default()
            },
        )
        .await
    }

    pub async fn write_with(
        &self,
        path: &str,
        data: Bytes,
        opts: WriteOptions,
    ) -> Result<Metadata, ConnectorError> {
        self.writable()?;
        let len = data.len() as u64;
        let spend = Spend::request()
            .with_bytes(len)
            .with_quota_units(if self.scheme() == "gdrive" { 1.0 } else { 0.0 });
        // Whole-object overwrites are idempotent; conditional writes and appends are not.
        let idempotent = !opts.if_not_exists
            && opts.if_none_match.is_none()
            && opts.if_match.is_none()
            && opts.if_version_match.is_none()
            && !opts.append;
        let meta = self
            .attempt_as("write", spend, idempotent, || {
                self.op.write_options(path, data.clone(), opts.clone())
            })
            .await?;
        self.stats.writes.fetch_add(1, Ordering::Relaxed);
        self.stats.write_bytes.fetch_add(len, Ordering::Relaxed);
        Ok(meta)
    }

    pub async fn delete(&self, path: &str) -> Result<(), ConnectorError> {
        self.writable()?;
        self.attempt_as("delete", Spend::request(), true, || self.op.delete(path))
            .await
    }

    /// An `agent` connection's outputs go to D3 ([`Connection::with_output_store`]); they reach the customer's folder
    /// by write-back after the commit ([`crate::agent::AgentClient::write_file`]), never through this path.
    fn writable(&self) -> Result<(), ConnectorError> {
        if self.scheme() == "agent" {
            return Err(ConnectorError::Unsupported(opendal::Error::new(
                ErrorKind::Unsupported,
                "agent connections are written by write-back only; outputs go to the streaming bucket first",
            )));
        }
        Ok(())
    }

    pub async fn exists(&self, path: &str) -> Result<bool, ConnectorError> {
        match self.stat(path).await {
            Ok(_) => Ok(true),
            Err(ConnectorError::NotFound(_)) => Ok(false),
            Err(e) => Err(e),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicU32;

    fn fast(c: &mut Connection) {
        c.retry = RetryPolicy {
            max_attempts: 3,
            base_delay: Duration::from_millis(1),
            max_delay: Duration::from_millis(2),
        };
    }

    #[tokio::test]
    async fn temporary_errors_are_retried_then_succeed() {
        let mut c = Connection::memory("t");
        fast(&mut c);
        let calls = AtomicU32::new(0);
        let r: Result<u32, _> = c
            .attempt(Spend::request(), true, || {
                let n = calls.fetch_add(1, Ordering::SeqCst);
                async move {
                    if n < 2 {
                        Err(
                            opendal::Error::new(ErrorKind::Unexpected, "503 no tomes available")
                                .set_temporary(),
                        )
                    } else {
                        Ok(7)
                    }
                }
            })
            .await;
        assert_eq!(r.unwrap(), 7);
        assert_eq!(calls.load(Ordering::SeqCst), 3);
        assert_eq!(c.io_stats().retries, 2);
        assert_eq!(c.io_stats().errors, 0);
    }

    #[tokio::test]
    async fn retries_are_bounded_and_non_idempotent_calls_are_not_retried() {
        let mut c = Connection::memory("t");
        fast(&mut c);
        let temp = || async {
            Err::<(), _>(opendal::Error::new(ErrorKind::Unexpected, "503").set_temporary())
        };
        let calls = AtomicU32::new(0);
        let r = c
            .attempt(Spend::request(), true, || {
                calls.fetch_add(1, Ordering::SeqCst);
                temp()
            })
            .await;
        assert!(matches!(r, Err(ConnectorError::Storage(_))));
        assert_eq!(
            calls.load(Ordering::SeqCst),
            3,
            "max_attempts bounds retries"
        );

        let calls = AtomicU32::new(0);
        let _ = c
            .attempt(Spend::request(), false, || {
                calls.fetch_add(1, Ordering::SeqCst);
                temp()
            })
            .await;
        assert_eq!(
            calls.load(Ordering::SeqCst),
            1,
            "non-idempotent calls run once"
        );

        // Permanent errors are never retried.
        let calls = AtomicU32::new(0);
        let _ = c
            .attempt(Spend::request(), true, || {
                calls.fetch_add(1, Ordering::SeqCst);
                async { Err::<(), _>(opendal::Error::new(ErrorKind::PermissionDenied, "403")) }
            })
            .await;
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn memory_roundtrip_and_ranges() {
        let c = Connection::memory("t");
        c.write("a/b.bin", Bytes::from_static(b"0123456789"))
            .await
            .unwrap();
        assert_eq!(&c.read_range("a/b.bin", 2, 3).await.unwrap()[..], b"234");
        assert_eq!(&c.read_all("a/b.bin").await.unwrap()[..], b"0123456789");
        assert_eq!(c.stat("a/b.bin").await.unwrap().content_length(), 10);
        let s = c.io_stats();
        assert_eq!(s.reads, 2);
        assert_eq!(s.read_bytes, 13);
        assert_eq!(s.writes, 1);
    }

    #[tokio::test]
    async fn not_found_is_classified() {
        let c = Connection::memory("t");
        let err = c.stat("missing").await.unwrap_err();
        assert!(matches!(err, ConnectorError::NotFound(_)), "{err:?}");
        assert_eq!(err.type_code(), "storage.not_found");
        assert!(!c.exists("missing").await.unwrap());
    }

    #[tokio::test]
    async fn agent_connections_write_nothing_until_write_back() {
        let config = ConnectionConfig { scheme: "agent".into(), tier: Some(Tier::C), options: Default::default(), quota: None, outside_probe: None };
        let placeholder = Operator::via_iter("memory", std::iter::empty::<(String, String)>()).unwrap();
        let agent = crate::agent::AgentClient::new("http://127.0.0.1:9", tessera_core::SecretString::new("k"), uuid::Uuid::nil());
        let c = Connection::from_operator("nas", config, placeholder).with_agent(agent);
        assert!(c.read_once());
        assert!(matches!(c.write("x", Bytes::new()).await, Err(ConnectorError::Unsupported(_))));
        assert!(matches!(c.delete("x").await, Err(ConnectorError::Unsupported(_))));
        // Outputs go to the store (D3); sources still to the agent.
        let d3 = Connection::memory("d3");
        let out = c.with_output_store(&d3);
        out.write("d3/t/a/r/index.json", Bytes::from_static(b"{}")).await.unwrap();
        assert_eq!(&d3.read_all("d3/t/a/r/index.json").await.unwrap()[..], b"{}");
        assert!(out.read_once() && out.agent().is_some() && out.tier() == Tier::C);
        assert!(!Connection::memory("m").read_once());
    }

    #[test]
    fn google_403_rate_limit_is_a_throttle() {
        let e = opendal::Error::new(
            ErrorKind::PermissionDenied,
            "403 Forbidden: userRateLimitExceeded",
        );
        assert!(matches!(classify(e), ConnectorError::Throttled(_)));
        let e = opendal::Error::new(
            ErrorKind::PermissionDenied,
            "403 Forbidden: insufficient scope",
        );
        assert!(matches!(classify(e), ConnectorError::PermissionDenied(_)));
        let e = opendal::Error::new(ErrorKind::Unexpected, "PutObject, response: Parts { status: 501, ... } NotImplemented");
        assert!(matches!(classify(e), ConnectorError::Unsupported(_)), "501 means unsupported");
        // A per-file download lockout is not a throttle: it is a 24 h stop.
        let e = opendal::Error::new(ErrorKind::PermissionDenied, "drive: downloadQuotaExceeded");
        assert!(!is_retryable(&e));
        assert!(matches!(classify(e), ConnectorError::DownloadLocked(_)));
    }
}
