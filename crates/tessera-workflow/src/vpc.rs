//! Customer-VPC mode (design: `tessera_vpc`): the control plane forwards a step's media part to the tenant's pool, and
//! the worker in the customer's account runs it with credentials local to that account.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use futures::future::BoxFuture;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tessera_connector::Connection;
use tessera_connector::provider::{self, Credentials, SealedConnection};
use tessera_core::features::Feature;
use tessera_db::assets::AssetRow;
use tessera_db::connections::ConnectionRow;
use tessera_db::revisions::RevisionRow;
use tessera_encode::probe::MediaInfo;
use tessera_vpc::client::{JobHandler, JobReport, UsageReport};
use tessera_vpc::gateway::{self, DispatchError, JobMeta, Outcome};
use tessera_vpc::{failure, kind, proto};
use uuid::Uuid;
use zeroize::Zeroizing;

use crate::media::{FastStartDone, LadderDone};
use crate::steps::{AssetJob, Deps, Loaded, ProbeMedia, StepError, retry};

/// Suffix of the Temporal task queue a VPC tenant's workflows run on.
pub const VPC_QUEUE_SUFFIX: &str = "-vpc";
/// How long a step waits for a pool worker to connect before pausing.
pub const WAIT_FOR_WORKER: Duration = Duration::from_secs(20);
/// A step paused for want of a connected worker runs again after this.
pub const NO_WORKER_PAUSE: Duration = Duration::from_secs(60);

pub fn vpc_queue(task_queue: &str) -> String {
    format!("{task_queue}{VPC_QUEUE_SUFFIX}")
}

/// A connection as a VPC worker sees it: everything but credentials (D0 has none).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConnSpec {
    pub id: Uuid,
    pub tenant_id: Uuid,
    pub provider: String,
    pub tier: String,
    pub root: String,
    pub options: Value,
    pub capabilities: Option<Value>,
}

impl ConnSpec {
    pub fn of(row: &ConnectionRow) -> Self {
        ConnSpec {
            id: row.id,
            tenant_id: row.tenant_id,
            provider: row.provider.clone(),
            tier: row.tier.clone(),
            root: row.root.clone(),
            options: row.options.0.clone(),
            capabilities: row.capabilities.as_ref().map(|c| c.0.clone()),
        }
    }
}

/// Stands in for a customer-held connection in the control plane, which never does I/O through it.
pub fn placeholder(row: &ConnectionRow) -> Result<Connection, String> {
    let tier = match row.tier.as_str() {
        "B" => tessera_connector::Tier::B,
        "C" => tessera_connector::Tier::C,
        _ => tessera_connector::Tier::A,
    };
    let config = tessera_connector::ConnectionConfig { scheme: "memory".into(), tier: Some(tier), options: Default::default(), quota: None, outside_probe: None };
    let op = tessera_connector::opendal::Operator::via_iter("memory", std::iter::empty::<(String, String)>()).map_err(|e| e.to_string())?;
    Ok(Connection::from_operator(format!("customer-held:{}", row.id), config, op))
}

/// Storage credentials that live in the customer's account: a mounted secret per connection id, or the account's own
/// identity (instance role, workload identity).
pub struct LocalCredentials {
    dir: Option<PathBuf>,
    ambient: bool,
    inline: Mutex<HashMap<Uuid, Zeroizing<Vec<u8>>>>,
}

impl std::fmt::Debug for LocalCredentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LocalCredentials").field("dir", &self.dir).field("ambient", &self.ambient).finish_non_exhaustive()
    }
}

impl LocalCredentials {
    pub fn new(dir: Option<PathBuf>, ambient: bool) -> Self {
        LocalCredentials { dir, ambient, inline: Mutex::new(HashMap::new()) }
    }

    /// `TESSERA_VPC_CREDENTIALS_DIR` (files `<connection id>.json`) and `TESSERA_VPC_AMBIENT_CREDENTIALS=1`.
    pub fn from_env() -> Self {
        let dir = std::env::var_os("TESSERA_VPC_CREDENTIALS_DIR").map(PathBuf::from);
        let ambient = std::env::var("TESSERA_VPC_AMBIENT_CREDENTIALS").is_ok_and(|v| v == "1" || v.eq_ignore_ascii_case("true"));
        Self::new(dir, ambient)
    }

    /// Credentials for one connection, as the JSON a connection takes (`access_key_id`, ...).
    pub fn insert(&self, id: Uuid, json: &[u8]) {
        self.inline.lock().unwrap().insert(id, Zeroizing::new(json.to_vec()));
    }

    fn plain(&self, id: Uuid) -> Result<Zeroizing<Vec<u8>>, String> {
        if let Some(v) = self.inline.lock().unwrap().get(&id) {
            return Ok(v.clone());
        }
        if let Some(dir) = &self.dir {
            let p = dir.join(format!("{id}.json"));
            if p.exists() {
                return std::fs::read(&p).map(Zeroizing::new).map_err(|e| format!("{}: {e}", p.display()));
            }
        }
        if self.ambient {
            return Ok(Zeroizing::new(b"{}".to_vec()));
        }
        Err(format!("no credentials for connection {id} in this account (mount {id}.json or allow the account's own identity)"))
    }

    pub fn open(&self, spec: &ConnSpec, with_scope_probe: bool) -> Result<(Connection, Credentials), String> {
        let plain = self.plain(spec.id)?;
        let sealed = SealedConnection {
            id: spec.id,
            tenant_id: spec.tenant_id,
            provider: &spec.provider,
            options: &spec.options,
            credentials: None,
            capabilities: spec.capabilities.as_ref(),
        };
        provider::open_in_account(&sealed, &plain, with_scope_probe, self.ambient).map_err(|e| e.to_string())
    }
}

/// A database handle that never connects: a VPC worker has no D0 (any use fails, and `url` can count attempts).
pub fn detached_db(url: &str) -> anyhow::Result<tessera_db::Db> {
    let pool = tessera_db::sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .acquire_timeout(Duration::from_secs(1))
        .connect_lazy(url)?;
    Ok(tessera_db::Db::from_pool(pool))
}

fn step_timeout(k: &str) -> Duration {
    Duration::from_secs(match k {
        kind::PROBE => 6 * 3600,
        kind::FAST_START => 4 * 3600,
        kind::LADDER => 12 * 3600,
        _ => 600,
    })
}

async fn feature_on(db: &tessera_db::Db, tenant: Uuid) -> Result<bool, StepError> {
    let mut tx = db.tenant_read_tx(tenant).await.map_err(retry)?;
    let on = tessera_db::features::enabled(&mut tx, tenant, Feature::VpcWorkers).await.map_err(retry)?;
    tx.commit().await.map_err(retry)?;
    Ok(on)
}

/// Send one step to the connection's pool; its result, or the step error it maps to.
async fn forward(deps: &Deps, job: &AssetJob, row: &ConnectionRow, k: &str, source_path: &str, ladder: &Value, ctx: Value) -> Result<Vec<u8>, StepError> {
    if !feature_on(&deps.db, job.tenant_id).await? {
        return Err(StepError::Fatal { code: "feature.not_enabled".into(), detail: "vpc_workers is not enabled for this account".into() });
    }
    let pool = row.vpc_pool_id.ok_or_else(|| StepError::Fatal { code: "vpc.no_pool".into(), detail: "the connection names no VPC pool".into() })?;
    let j = proto::Job {
        job_id: String::new(),
        kind: k.into(),
        tenant_id: job.tenant_id.to_string(),
        asset_id: job.asset_id.to_string(),
        revision_id: job.revision_id.to_string(),
        connection_id: row.id.to_string(),
        source_path: source_path.into(),
        output_prefix: format!("{}/{}/{}", row.root, job.asset_id, job.revision_id),
        ladder_spec_json: ladder.to_string(),
        context_json: serde_json::to_vec(&ctx).map_err(retry)?,
    };
    let meta = JobMeta { asset: Some(job.asset_id), revision: Some(job.revision_id) };
    tracing::info!(revision = %job.revision_id, pool = %pool, step = k, "step forwarded to the tenant's VPC pool");
    outcome(gateway::dispatch(pool, j, meta, WAIT_FOR_WORKER, step_timeout(k)).await)
}

fn outcome(r: Result<Outcome, DispatchError>) -> Result<Vec<u8>, StepError> {
    match r {
        Ok(Outcome::Ok(b)) => Ok(b),
        Ok(Outcome::Failed { kind, code, detail, retry_after_s }) => Err(match kind.as_str() {
            failure::FATAL => StepError::Fatal { code, detail },
            failure::PAUSED => StepError::Paused { code, detail, retry_after: Duration::from_secs(retry_after_s.max(1)) },
            _ => StepError::Retryable(format!("{code}: {detail}")),
        }),
        Err(DispatchError::NoWorker(_)) => Err(StepError::Paused {
            code: "vpc.no_worker".into(),
            detail: "no worker of the tenant's VPC pool is connected".into(),
            retry_after: NO_WORKER_PAUSE,
        }),
        Err(e) => Err(StepError::Retryable(e.to_string())),
    }
}

async fn connection_row(deps: &Deps, tenant: Uuid, id: Uuid) -> Result<ConnectionRow, StepError> {
    let mut tx = deps.db.tenant_read_tx(tenant).await.map_err(retry)?;
    let row = tessera_db::connections::get(&mut tx, tenant, id).await.map_err(retry)?;
    tx.commit().await.map_err(retry)?;
    row.ok_or_else(|| StepError::Fatal { code: "connection.not_active".into(), detail: "the asset's connection is gone".into() })
}

/// The probe's media part, on the pool.
pub async fn probe(deps: &Deps, job: &AssetJob, row: &ConnectionRow, asset: &AssetRow) -> Result<ProbeMedia, StepError> {
    let ctx = json!({"connection": ConnSpec::of(row)});
    let b = forward(deps, job, row, kind::PROBE, &asset.source_path, &Value::Null, ctx).await?;
    serde_json::from_slice(&b).map_err(retry)
}

#[derive(Serialize, Deserialize)]
struct StageCtx {
    connection: ConnSpec,
    rev: RevisionRow,
    asset: AssetRow,
    info: MediaInfo,
    rungs: Vec<String>,
}

async fn stage(deps: &Deps, job: &AssetJob, l: &Loaded, info: &MediaInfo, rungs: &[String], k: &str) -> Result<Vec<u8>, StepError> {
    let row = connection_row(deps, job.tenant_id, l.asset.connection_id).await?;
    let ctx = json!({"connection": ConnSpec::of(&row), "rev": l.rev, "asset": l.asset, "info": info, "rungs": rungs});
    forward(deps, job, &row, k, &l.asset.source_path, &l.rev.ladder_spec.0, ctx).await
}

pub async fn fast_start(deps: &Deps, job: &AssetJob, l: &Loaded, info: &MediaInfo, rungs: &[String]) -> Result<FastStartDone, StepError> {
    serde_json::from_slice(&stage(deps, job, l, info, rungs, kind::FAST_START).await?).map_err(retry)
}

pub async fn ladder(deps: &Deps, job: &AssetJob, l: &Loaded, info: &MediaInfo, requested: &[String]) -> Result<LadderDone, StepError> {
    serde_json::from_slice(&stage(deps, job, l, info, requested, kind::LADDER).await?).map_err(retry)
}

/// Verification of a customer-held connection: the conformance kit, run by a pool worker in the customer's account.
/// Returns the kit's report (details already redacted by the worker).
pub async fn verify(db: &tessera_db::Db, row: &ConnectionRow) -> Result<Value, (String, String)> {
    let fail = |c: &str, d: String| (c.to_string(), d);
    match feature_on(db, row.tenant_id).await {
        Ok(true) => {}
        Ok(false) => return Err(fail("feature.not_enabled", "vpc_workers is not enabled for this account".into())),
        Err(e) => return Err(fail("connection.verification_failed", e.to_string())),
    }
    let pool = row.vpc_pool_id.ok_or_else(|| fail("vpc.no_pool", "the connection names no VPC pool".into()))?;
    let j = proto::Job {
        kind: kind::VERIFY.into(),
        tenant_id: row.tenant_id.to_string(),
        connection_id: row.id.to_string(),
        output_prefix: row.root.clone(),
        context_json: serde_json::to_vec(&json!({"connection": ConnSpec::of(row)})).unwrap_or_default(),
        ..Default::default()
    };
    match gateway::dispatch(pool, j, JobMeta::default(), WAIT_FOR_WORKER, step_timeout(kind::VERIFY)).await {
        Ok(Outcome::Ok(b)) => serde_json::from_slice(&b).map_err(|e| fail("connection.verification_failed", e.to_string())),
        Ok(Outcome::Failed { code, detail, .. }) => Err((code, detail)),
        Err(DispatchError::NoWorker(_)) => Err(fail("vpc.no_worker", "no worker of the connection's VPC pool is connected: start one in your account, then verify again".into())),
        Err(e) => Err(fail("connection.verification_failed", e.to_string())),
    }
}

/// The worker side: runs forwarded steps against storage in the customer's account.
pub struct Runner {
    pub deps: Arc<Deps>,
    pub creds: Arc<LocalCredentials>,
}

impl JobHandler for Runner {
    fn run(&self, job: proto::Job) -> BoxFuture<'static, JobReport> {
        let (deps, creds) = (self.deps.clone(), self.creds.clone());
        Box::pin(async move { run_job(&deps, &creds, job).await })
    }
}

fn step_failure(e: StepError) -> proto::StepFailure {
    match e {
        StepError::Fatal { code, detail } => proto::StepFailure { kind: failure::FATAL.into(), code, detail, retry_after_s: 0 },
        StepError::Paused { code, detail, retry_after } => proto::StepFailure { kind: failure::PAUSED.into(), code, detail, retry_after_s: retry_after.as_secs() },
        StepError::Retryable(m) => proto::StepFailure { kind: failure::RETRY.into(), code: "vpc.step_failed".into(), detail: m, retry_after_s: 0 },
    }
}

fn parse_id(s: &str) -> Result<Uuid, StepError> {
    Uuid::parse_str(s).map_err(|_| StepError::Fatal { code: "vpc.bad_job".into(), detail: format!("not an id: {s:?}") })
}

async fn run_job(deps: &Deps, creds: &LocalCredentials, job: proto::Job) -> JobReport {
    let started = Instant::now();
    let mut usage = UsageReport::default();
    let result = run_inner(deps, creds, &job, &mut usage).await;
    usage.worker_seconds = started.elapsed().as_secs_f64();
    if let Err(e) = &result {
        tracing::warn!(job = %job.job_id, kind = %job.kind, error = %e, "vpc job failed");
    }
    JobReport { result: result.map_err(step_failure), usage }
}

async fn run_inner(deps: &Deps, creds: &LocalCredentials, job: &proto::Job, usage: &mut UsageReport) -> Result<Vec<u8>, StepError> {
    let bad = |d: &str| StepError::Fatal { code: "vpc.bad_job".into(), detail: d.into() };
    let ctx: Value = serde_json::from_slice(&job.context_json).map_err(|e| bad(&e.to_string()))?;
    let spec: ConnSpec = serde_json::from_value(ctx["connection"].clone()).map_err(|e| bad(&e.to_string()))?;
    let tenant = parse_id(&job.tenant_id)?;
    if spec.id != parse_id(&job.connection_id)? || spec.tenant_id != tenant {
        return Err(bad("the job's connection does not match its descriptor"));
    }
    let invalid = |e: String| StepError::Fatal { code: "connection.invalid".into(), detail: e };
    if job.kind == kind::VERIFY {
        let (conn, c) = creds.open(&spec, true).map_err(invalid)?;
        let opts = tessera_conformance::KitOptions::connect(format!("{}/_conformance", spec.root));
        let report = tessera_conformance::run_kit(&conn, &opts).await;
        let secrets = c.redaction_list();
        let mut v = serde_json::to_value(&report).map_err(retry)?;
        if let Some(checks) = v["checks"].as_array_mut() {
            for ch in checks {
                if let Some(d) = ch["detail"].as_str() {
                    ch["detail"] = json!(tessera_core::secret::redact(d, &secrets));
                }
            }
        }
        record_io(usage, &conn);
        return serde_json::to_vec(&v).map_err(retry);
    }
    let conn = Arc::new(creds.open(&spec, false).map_err(invalid)?.0);
    let out = match job.kind.as_str() {
        kind::PROBE => {
            let m = crate::steps::probe_media(deps, tenant, parse_id(&job.revision_id)?, &conn, &job.source_path, None).await;
            record_io(usage, &conn);
            serde_json::to_vec(&m?).map_err(retry)?
        }
        kind::FAST_START | kind::LADDER => {
            let c: StageCtx = serde_json::from_value(ctx).map_err(|e| bad(&e.to_string()))?;
            if c.rev.id != parse_id(&job.revision_id)? || c.asset.id != parse_id(&job.asset_id)? || c.asset.connection_id != spec.id {
                return Err(bad("the job's revision does not match its descriptor"));
            }
            let aj = AssetJob { tenant_id: tenant, asset_id: c.asset.id, revision_id: c.rev.id };
            let l = Loaded {
                rev: c.rev,
                asset: c.asset,
                conn: conn.clone(),
                root: spec.root.clone(),
                mirror: None,
                tier: spec.tier.clone(),
                provider: spec.provider.clone(),
                vpc: None,
            };
            let r = match job.kind.as_str() {
                kind::FAST_START => crate::media::fast_start_media(deps, &aj, &l, &c.info, &c.rungs, None).await.and_then(|d| serde_json::to_vec(&d).map_err(retry)),
                _ => crate::media::ladder_media(deps, &l, &c.info, &c.rungs, None, false).await.and_then(|d| serde_json::to_vec(&d).map_err(retry)),
            };
            record_io(usage, &conn);
            r?
        }
        other => return Err(bad(&format!("unknown job kind {other:?}"))),
    };
    Ok(out)
}

fn record_io(usage: &mut UsageReport, conn: &Connection) {
    let io = conn.io_stats();
    usage.source_bytes_read = io.read_bytes;
    usage.bytes_written = io.write_bytes;
}

/// Run a VPC worker until `stop`: connect out, take jobs, report back. `deps.db` must be [`detached_db`].
pub async fn run_worker(cfg: tessera_vpc::client::ClientConfig, deps: Arc<Deps>, creds: Arc<LocalCredentials>, tap: Arc<tessera_vpc::Tap>, stop: tokio::sync::watch::Receiver<bool>) {
    let handler: Arc<dyn JobHandler> = Arc::new(Runner { deps, creds });
    tessera_vpc::client::run(cfg, handler, tap, stop).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn failures_map_to_step_errors() {
        let f = |k: &str| outcome(Ok(Outcome::Failed { kind: k.into(), code: "c".into(), detail: "d".into(), retry_after_s: 5 }));
        assert!(matches!(f(failure::FATAL), Err(StepError::Fatal { .. })));
        assert!(matches!(f(failure::PAUSED), Err(StepError::Paused { retry_after, .. }) if retry_after == Duration::from_secs(5)));
        assert!(matches!(f(failure::RETRY), Err(StepError::Retryable(_))));
        assert!(matches!(outcome(Err(DispatchError::NoWorker(Uuid::nil()))), Err(StepError::Paused { .. })));
        assert!(matches!(outcome(Err(DispatchError::Lost)), Err(StepError::Retryable(_))));
        assert_eq!(vpc_queue("tessera-jobs"), "tessera-jobs-vpc");
        for e in [StepError::Fatal { code: "a".into(), detail: "b".into() }, StepError::Retryable("x".into())] {
            assert!(!step_failure(e).kind.is_empty());
        }
    }

    #[test]
    fn local_credentials_stay_local() {
        let dir = tempfile::tempdir().unwrap();
        let id = Uuid::now_v7();
        let c = LocalCredentials::new(Some(dir.path().into()), false);
        assert!(c.plain(id).is_err());
        std::fs::write(dir.path().join(format!("{id}.json")), br#"{"access_key_id":"AK","secret_access_key":"SK"}"#).unwrap();
        assert!(c.plain(id).is_ok());
        assert!(!format!("{c:?}").contains("SK"));
        assert_eq!(LocalCredentials::new(None, true).plain(id).unwrap().as_slice(), b"{}");
    }
}
