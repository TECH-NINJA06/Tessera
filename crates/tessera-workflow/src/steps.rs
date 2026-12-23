//! The steps of a revision's job graph, as plain async functions.

use std::sync::Arc;
use std::time::Instant;

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tessera_connector::{Connection, ConnectorError};
use tessera_core::{ConnectionState, JobKind, JobState, RevisionState};
use tessera_db::revisions::Transition;
use tessera_db::{Db, assets, connections, jobs, revisions, tenants};
use tessera_encode::probe::{MediaInfo, MediaKind, ProbeCommand, Rejection, analyze, run_ffprobe};
use tessera_rangeproxy::{ProxyConfig, RangeProxy};
use uuid::Uuid;

/// What every step needs. One per worker process.
pub struct Deps {
    pub db: Db,
    /// The master key (control plane) or job-scoped credential grants (remote
    /// workers: [`crate::grants`]).
    pub creds: crate::grants::CredentialSource,
    pub probe: ProbeCommand,
    pub proxy: ProxyConfig,
    /// Recorded on job rows.
    pub worker_id: String,
    pub media: crate::media::MediaConfig,
    /// This worker's region (`TESSERA_REGION`; Phase 3 week 30). `None`: no regions configured; pinned tenants' jobs are refused.
    pub region: Option<String>,
}

/// Tasks (steps, chunks) each worker has started, by worker id: evidence of where
/// jobs ran.
static TASKS: std::sync::Mutex<Option<std::collections::HashMap<String, u64>>> = std::sync::Mutex::new(None);

pub fn tasks_started() -> std::collections::HashMap<String, u64> {
    TASKS.lock().unwrap().clone().unwrap_or_default()
}

/// Run step `name` of job `job` (a revision or a rung job) as a span of the job's
/// trace (spec: "one trace per job"), tagged with this worker's region and id.
pub async fn traced<T>(
    deps: &Deps,
    name: &str,
    job: Uuid,
    tenant: Uuid,
    step: impl std::future::Future<Output = Result<T, StepError>>,
) -> Result<T, StepError> {
    *TASKS.lock().unwrap().get_or_insert_default().entry(deps.worker_id.clone()).or_default() += 1;
    let span = tessera_telemetry::job_span(name, job, tenant, deps.region.as_deref().unwrap_or(""), &deps.worker_id);
    // Held, not entered: a task spawned inside an entered span (a connection pool's,
    // a client's) keeps a reference and would hold the span open.
    let r = step.await;
    span.record("outcome", match &r {
        Ok(_) => "ok",
        Err(StepError::Paused { .. }) => "paused",
        Err(StepError::Retryable(_)) => "retry",
        Err(StepError::Fatal { .. }) => "failed",
    });
    r
}

/// Region pinning (spec: "a tenant can restrict workers, shields and D3 to chosen regions; jobs never leave them"): a
/// worker outside the tenant's allowed regions never works on its media, whatever routed the task here.
pub async fn in_region(deps: &Deps, job: &AssetJob) -> Result<(), StepError> {
    in_region_with(deps, job, true).await
}

async fn in_region_with(deps: &Deps, job: &AssetJob, fail_revision: bool) -> Result<(), StepError> {
    let t = job.tenant_id;
    let mut tx = deps.db.tenant_read_tx(t).await.map_err(retry)?;
    let allowed = tenants::get(&mut tx, t).await.map_err(retry)?.map(|r| r.regions_allowed).unwrap_or_default();
    tx.commit().await.map_err(retry)?;
    let here = deps.region.as_deref().unwrap_or("");
    if tessera_core::region::allows(&allowed, here) {
        return Ok(());
    }
    tracing::error!(tenant = %t, revision = %job.revision_id, region = here, "job outside the tenant's regions refused");
    let detail = format!("worker region {here:?} is not one of the tenant's allowed regions ({})", allowed.join(", "));
    Err(refuse(deps, job, fail_revision, "region.not_allowed", detail).await)
}

/// A fatal error; it also fails the revision unless the caller only reads it (the AI index).
async fn refuse(deps: &Deps, job: &AssetJob, fail_revision: bool, code: &str, detail: String) -> StepError {
    match fail_revision {
        true => fatal(deps, job, code, detail).await,
        false => StepError::Fatal { code: code.into(), detail },
    }
}

/// A second copy of everything a revision writes (Tier B: the customer's streaming
/// bucket).
#[derive(Clone)]
pub struct Mirror {
    pub conn: Arc<Connection>,
    /// `<bucket root>/<asset>/<revision>`
    pub prefix: String,
}

/// A revision with everything a step needs to work on it.
pub struct Loaded {
    pub rev: revisions::RevisionRow,
    pub asset: assets::AssetRow,
    pub conn: Arc<Connection>,
    /// Tessera root prefix of the connection.
    pub root: String,
    /// Tier B: every object written also goes to the streaming bucket.
    pub mirror: Option<Mirror>,
    /// The asset's connection tier and provider, recorded in commit records.
    pub tier: String,
    pub provider: String,
    /// Customer-VPC mode: the pool whose workers hold the credentials; `conn` is then a placeholder never used for I/O.
    pub vpc: Option<Uuid>,
}

impl Loaded {
    /// `<root>/<asset_id>/<revision_id>` (spec: "Folder layout in customer storage").
    pub fn revision_prefix(&self) -> String {
        format!("{}/{}/{}", self.root, self.asset.id, self.rev.id)
    }
}

/// Load the revision, its asset and its (active) connection, opened.
pub async fn load_job(deps: &Deps, job: &AssetJob) -> Result<Loaded, StepError> {
    load(deps, job, true).await
}

/// [`load_job`] for steps that only read a committed revision: a refusal never fails it.
pub async fn load_committed(deps: &Deps, job: &AssetJob) -> Result<Loaded, StepError> {
    load(deps, job, false).await
}

async fn load(deps: &Deps, job: &AssetJob, fail_revision: bool) -> Result<Loaded, StepError> {
    in_region_with(deps, job, fail_revision).await?;
    let t = job.tenant_id;
    let mut tx = deps.db.tenant_tx(t).await.map_err(retry)?;
    let rev = revisions::get(&mut tx, t, job.revision_id)
        .await
        .map_err(retry)?
        .ok_or_else(|| StepError::Fatal {
            code: "revision.not_found".into(),
            detail: "the revision no longer exists".into(),
        })?;
    let Some(asset) = assets::get(&mut tx, t, job.asset_id).await.map_err(retry)? else {
        drop(tx);
        return Err(refuse(deps, job, fail_revision, "asset.not_found", "the asset was deleted".into()).await);
    };
    let conn_row = connections::get(&mut tx, t, asset.connection_id)
        .await
        .map_err(retry)?
        .filter(|c| c.state == ConnectionState::Active.as_str());
    let Some(conn_row) = conn_row else {
        drop(tx);
        return Err(refuse(deps, job, fail_revision, "connection.not_active", "the asset's connection is not active".into()).await);
    };
    if conn_row.customer_held() {
        tx.commit().await.map_err(retry)?;
        let conn = crate::vpc::placeholder(&conn_row).map_err(retry)?;
        let (root, tier, provider, vpc) = (conn_row.root, conn_row.tier, conn_row.provider, conn_row.vpc_pool_id);
        return Ok(Loaded { rev, asset, conn: Arc::new(conn), root, mirror: None, tier, provider, vpc });
    }
    // Drives and agents stream from the customer's own bucket.
    let store = match tessera_core::model::read_once(&conn_row.provider, &conn_row.tier) {
        true => Some(crate::d3::store(&mut tx, &deps.creds, job.revision_id, &conn_row).await.map_err(retry)?),
        false => None,
    };
    let opened = deps.creds.open(&mut tx, job.revision_id, &conn_row).await;
    tx.commit().await.map_err(retry)?;
    let opened = match opened {
        Ok(c) => Ok((c, ())),
        Err(crate::grants::OpenFailure::Retry(e)) => return Err(StepError::Retryable(e)),
        Err(crate::grants::OpenFailure::Refused(e)) => return Err(refuse(deps, job, fail_revision, "grant.refused", e).await),
        Err(crate::grants::OpenFailure::Invalid(e)) => Err(e),
    };
    let store = match store {
        Some(Err(why)) => return Err(refuse(deps, job, fail_revision, "connection.streaming_required", why).await),
        Some(Ok(s)) => Some(s),
        None => None,
    };
    let (tier, provider) = (conn_row.tier.clone(), conn_row.provider.clone());
    match (opened, store) {
        // Tier C through the agent: sources come through the agent and every output goes to the streaming bucket
        // first, so delivery never needs the agent;
        (Ok((c, _)), Some(d3)) if c.agent().is_some() => {
            Ok(Loaded { conn: Arc::new(c.with_output_store(&d3.conn)), root: d3.root, rev, asset, mirror: None, tier, provider, vpc: None })
        }
        (Ok((c, _)), store) => {
            let mirror = store.map(|d3| Mirror { prefix: d3.revision_prefix(asset.id, rev.id), conn: d3.conn });
            Ok(Loaded { rev, asset, conn: Arc::new(c), root: conn_row.root, mirror, tier, provider, vpc: None })
        }
        (Err(e), _) => Err(refuse(deps, job, fail_revision, "connection.invalid", e).await),
    }
}

/// Identifies the revision a workflow works on.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AssetJob {
    pub tenant_id: Uuid,
    pub asset_id: Uuid,
    pub revision_id: Uuid,
}

impl AssetJob {
    /// Workflow id: one workflow per revision.
    pub fn workflow_id(&self) -> String {
        format!("revision-{}", self.revision_id)
    }
}

/// A rung job (materialize or demote) on a committed revision; its D0 job row holds
/// the kind and the rungs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RungJob {
    pub tenant_id: Uuid,
    pub asset_id: Uuid,
    pub revision_id: Uuid,
    pub job_id: Uuid,
    /// Temporal: the task queue chunk encodes fan out on (set by the starter).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub chunk_queue: Option<String>,
}

impl RungJob {
    pub fn asset_job(&self) -> AssetJob {
        AssetJob {
            tenant_id: self.tenant_id,
            asset_id: self.asset_id,
            revision_id: self.revision_id,
        }
    }

    /// One workflow per job row.
    pub fn workflow_id(&self) -> String {
        format!("rungs-{}", self.job_id)
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ProbeOutcome {
    pub accepted: bool,
    pub rejection: Option<Rejection>,
    pub kind: Option<MediaKind>,
    pub duration_s: Option<f64>,
    /// Bytes the range proxy read from the provider (E4: well under the file size).
    pub origin_bytes: u64,
    pub source_bytes: u64,
    /// Temporal, Tier B: the task queue of the worker holding the D1 copy.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worker_queue: Option<String>,
}

#[derive(Debug, thiserror::Error)]
pub enum StepError {
    #[error("{0}")]
    Retryable(String),
    #[error("{code}: {detail}")]
    Fatal { code: String, detail: String },
    /// Not a failure: the provider asked Tessera to wait (quota exhausted, a per-file download lockout).
    #[error("paused for {retry_after:?}: {code}: {detail}")]
    Paused { code: String, detail: String, retry_after: std::time::Duration },
}

/// A pause longer than this in total fails the job instead.
pub const MAX_PAUSE: std::time::Duration = std::time::Duration::from_secs(48 * 3600);

pub fn retry(e: impl std::fmt::Display) -> StepError {
    StepError::Retryable(e.to_string())
}

/// Mark the revision failed with `code` and fail any job still running.
pub async fn fail_revision(
    deps: &Deps,
    job: &AssetJob,
    code: &str,
    detail: &str,
) -> Result<(), StepError> {
    let t = job.tenant_id;
    crate::d1::release(deps, job.revision_id);
    let err = json!({"code": code, "detail": detail});
    let mut tx = deps.db.tenant_tx(t).await.map_err(retry)?;
    match revisions::transition(&mut tx, t, job.revision_id, RevisionState::Failed, Some(&err))
        .await
        .map_err(retry)?
    {
        Transition::Applied => {
            crate::slo::failed("revision");
            tessera_db::webhooks::emit(
                &mut tx,
                t,
                tessera_db::webhooks::ASSET_FAILED,
                json!({"asset_id": job.asset_id, "revision_id": job.revision_id, "error": err}),
            )
            .await
            .map_err(retry)?;
        }
        Transition::AlreadyThere | Transition::NotFound => {}
        // Committed or superseded: a late failure report must not undo it.
        Transition::Refused(_) => {}
    }
    for j in jobs::list_for_revision(&mut tx, t, job.revision_id)
        .await
        .map_err(retry)?
    {
        if j.state == JobState::Running.as_str() {
            jobs::finish(&mut tx, t, j.id, JobState::Failed, None, Some(&err))
                .await
                .map_err(retry)?;
        }
    }
    tx.commit().await.map_err(retry)?;
    record_origin(deps, t, Some(job.asset_id), job.revision_id, code, detail).await;
    Ok(())
}

/// A failure of the customer's storage (spec: "Customer-origin outages are reported separately, with the provider's
/// error"): open or extend the outage of the asset's connection. Best effort.
pub async fn record_origin(deps: &Deps, tenant: Uuid, asset: Option<Uuid>, revision: Uuid, code: &str, detail: &str) {
    if !tessera_connector::origin::is_outage(code) {
        return;
    }
    origin_outage(deps, tenant, asset, revision, Some((code, detail))).await;
}

/// Open or extend (`failure`), or resolve (`None`: the storage answered again), the
/// outage of the connection a revision's asset reads from. Best effort.
async fn origin_outage(deps: &Deps, tenant: Uuid, asset: Option<Uuid>, revision: Uuid, failure: Option<(&str, &str)>) {
    let r = async {
        let mut tx = deps.db.tenant_tx(tenant).await?;
        let asset = match asset {
            Some(a) => Some(a),
            None => revisions::get(&mut tx, tenant, revision).await?.map(|r| r.asset_id),
        };
        let conn = match asset {
            Some(a) => match assets::get(&mut tx, tenant, a).await? {
                Some(a) => connections::get(&mut tx, tenant, a.connection_id).await?,
                None => None,
            },
            None => None,
        };
        match (conn, failure) {
            (Some(c), Some((code, detail))) => {
                let msg = tessera_connector::origin::redact_message(detail);
                tessera_db::status::record_origin_error(&mut tx, tenant, c.id, &c.provider, code, &msg, 1).await?;
            }
            (Some(c), None) => {
                tessera_db::status::resolve_origin(&mut tx, tenant, c.id).await?;
            }
            (None, _) => {}
        }
        tx.commit().await
    }
    .await;
    if let Err(e) = r {
        tracing::debug!(%revision, error = %e, "origin outage not recorded");
    }
}

/// Record (or, with `None` or a non-pause, clear) a revision's pause marker, shown by the API while a job waits for
/// its source (spec EC-S10: "job paused, not failed"). Best effort: the pause itself does not depend on it.
pub async fn note_pause(deps: &Deps, tenant: Uuid, revision: Uuid, e: Option<&StepError>) {
    let marker = match e {
        Some(StepError::Paused { code, detail, retry_after }) => {
            record_origin(deps, tenant, None, revision, code, detail).await;
            Some(json!({"code": code, "detail": detail, "retry_after_s": retry_after.as_secs()}))
        }
        // The source answered again: the customer's storage outage (if any) is over.
        None => {
            origin_outage(deps, tenant, None, revision, None).await;
            None
        }
        _ => None,
    };
    let r = async {
        let mut tx = deps.db.tenant_tx(tenant).await?;
        revisions::set_paused(&mut tx, tenant, revision, marker.as_ref()).await?;
        tx.commit().await
    }
    .await;
    if let Err(e) = r {
        tracing::debug!(%revision, error = %e, "pause marker not recorded");
    }
}

/// Fail the revision with `code`, then return the matching fatal error.
pub async fn fatal(deps: &Deps, job: &AssetJob, code: &str, detail: String) -> StepError {
    if let Err(e) = fail_revision(deps, job, code, &detail).await {
        // The engine's own failure path records it on the next attempt.
        return e;
    }
    StepError::Fatal {
        code: code.into(),
        detail,
    }
}

/// Step 1: probe the source through the range proxy and store its metadata.
pub async fn probe(
    deps: &Deps,
    job: &AssetJob,
    workflow_id: Option<&str>,
) -> Result<ProbeOutcome, StepError> {
    in_region(deps, job).await?;
    let t = job.tenant_id;
    let mut tx = deps.db.tenant_tx(t).await.map_err(retry)?;
    let Some(rev) = revisions::get(&mut tx, t, job.revision_id)
        .await
        .map_err(retry)?
    else {
        return Err(StepError::Fatal {
            code: "revision.not_found".into(),
            detail: "the revision no longer exists".into(),
        });
    };
    let asset = assets::get(&mut tx, t, job.asset_id)
        .await
        .map_err(retry)?;
    match rev.state() {
        Some(RevisionState::Pending | RevisionState::Probing) => {}
        // Replay after success, or after a failure already recorded.
        _ => return Ok(stored_outcome(&rev, asset.as_ref())),
    }
    let Some(asset) = asset else {
        drop(tx);
        return Err(fatal(deps, job, "asset.not_found", "the asset was deleted".into()).await);
    };
    let conn_row = connections::get(&mut tx, t, asset.connection_id)
        .await
        .map_err(retry)?;
    let Some(conn_row) = conn_row.filter(|c| c.state == ConnectionState::Active.as_str()) else {
        drop(tx);
        return Err(fatal(
            deps,
            job,
            "connection.not_active",
            "the asset's connection is not active; verify it and retry".into(),
        )
        .await);
    };
    revisions::transition(&mut tx, t, rev.id, RevisionState::Probing, None)
        .await
        .map_err(retry)?;
    let job_row = jobs::start(&mut tx, t, rev.id, JobKind::Probe, 0, &deps.worker_id, workflow_id)
        .await
        .map_err(retry)?;
    let opened = match conn_row.customer_held() {
        false => Some(deps.creds.open(&mut tx, rev.id, &conn_row).await),
        true => None,
    };
    tx.commit().await.map_err(retry)?;
    let probed = match opened {
        None => crate::vpc::probe(deps, job, &conn_row, &asset).await,
        Some(opened) => {
            let conn = match opened {
                Ok(c) => Arc::new(c),
                Err(crate::grants::OpenFailure::Retry(e)) => return Err(StepError::Retryable(e)),
                Err(crate::grants::OpenFailure::Refused(e)) => return Err(fatal(deps, job, "grant.refused", e).await),
                Err(crate::grants::OpenFailure::Invalid(e)) => return Err(fatal(deps, job, "connection.invalid", e).await),
            };
            probe_media(deps, t, rev.id, &conn, &asset.source_path, workflow_id).await
        }
    };
    let ProbeMedia { source_version, size, analyzed, origin_bytes, requests, elapsed_ms } = match probed {
        Ok(m) => m,
        Err(StepError::Fatal { code, detail }) => return Err(fatal(deps, job, &code, detail).await),
        Err(e) => return Err(e),
    };
    let detail = json!({
        "source_bytes": size,
        "origin_bytes": origin_bytes,
        "proxy_requests": requests,
        "elapsed_ms": elapsed_ms,
    });
    let mut tx = deps.db.tenant_tx(t).await.map_err(retry)?;
    let outcome = match &analyzed {
        Ok(info) => {
            let metadata = serde_json::to_value(info).map_err(retry)?;
            assets::set_probe(&mut tx, t, asset.id, &source_version, &metadata)
                .await
                .map_err(retry)?;
            revisions::set_source_version(&mut tx, t, rev.id, &source_version)
                .await
                .map_err(retry)?;
            crate::hdr::plan(&mut tx, t, rev.id, &rev.ladder_spec.0, info).await.map_err(retry)?;
            jobs::finish(&mut tx, t, job_row.id, JobState::Succeeded, Some(&detail), None)
                .await
                .map_err(retry)?;
            accepted(info, origin_bytes, size)
        }
        Err(rej) => {
            let err = json!({"code": rej.code, "detail": rej.detail});
            assets::set_probe(&mut tx, t, asset.id, &source_version, &json!({"rejection": err}))
                .await
                .map_err(retry)?;
            revisions::transition(&mut tx, t, rev.id, RevisionState::Failed, Some(&err))
                .await
                .map_err(retry)?;
            tessera_db::webhooks::emit(
                &mut tx,
                t,
                tessera_db::webhooks::ASSET_FAILED,
                json!({"asset_id": asset.id, "revision_id": rev.id, "error": err}),
            )
            .await
            .map_err(retry)?;
            jobs::finish(&mut tx, t, job_row.id, JobState::Failed, Some(&detail), Some(&err))
                .await
                .map_err(retry)?;
            ProbeOutcome {
                accepted: false,
                rejection: Some(rej.clone()),
                kind: None,
                duration_s: None,
                origin_bytes,
                source_bytes: size,
                worker_queue: None,
            }
        }
    };
    tx.commit().await.map_err(retry)?;
    tracing::info!(
        tenant = %t,
        revision = %rev.id,
        accepted = outcome.accepted,
        origin_bytes,
        source_bytes = size,
        "probe finished"
    );
    Ok(outcome)
}

/// What probing the source found; runs where the storage is (a customer-VPC worker, for VPC tenants).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProbeMedia {
    pub source_version: Value,
    pub size: u64,
    pub analyzed: Result<MediaInfo, Rejection>,
    pub origin_bytes: u64,
    pub requests: u64,
    pub elapsed_ms: u64,
}

/// The media part of the probe: stat, version token and ffprobe through the range proxy. No D0 writes.
pub async fn probe_media(
    deps: &Deps,
    t: Uuid,
    revision: Uuid,
    conn: &Arc<Connection>,
    source_path: &str,
    workflow_id: Option<&str>,
) -> Result<ProbeMedia, StepError> {
    let started = Instant::now();
    let meta = match conn.stat(source_path).await {
        Ok(m) => m,
        Err(ConnectorError::NotFound(_)) => {
            return Err(StepError::Fatal { code: "asset.source_not_found".into(), detail: format!("no object at {source_path:?}") });
        }
        Err(ConnectorError::PermissionDenied(_)) => {
            return Err(StepError::Fatal {
                code: "connection.permission_denied".into(),
                detail: "the connection's credentials cannot read the source".into(),
            });
        }
        Err(e @ ConnectorError::AgentOffline(_)) => {
            let paused = crate::d1::classify(e);
            note_pause(deps, t, revision, Some(&paused)).await;
            return Err(paused);
        }
        Err(e) => return Err(retry(e)),
    };
    let source_version = source_version(conn, source_path, &meta).await?;
    let size = meta.content_length();

    let (analyzed, origin_bytes, requests) = if size == 0 {
        (
            Err(Rejection {
                code: "media.empty".into(),
                detail: "the source is an empty file".into(),
            }),
            0,
            0,
        )
    } else {
        // Tier B: the one full read happens here, into D1; the probe reads the copy.
        let (src_conn, src_path) = crate::d1::source(deps, t, revision, conn, source_path, workflow_id).await?;
        let proxy = RangeProxy::start(src_conn, &src_path, deps.proxy.clone(), 0)
            .await
            .map_err(retry)?;
        let mut cmd = deps.probe.clone();
        let mut opts = deps.proxy.ffmpeg_input_options();
        opts.extend(cmd.input_options);
        cmd.input_options = opts;
        let ran = run_ffprobe(&cmd, &proxy.url()).await;
        let mut analyzed = match ran.map_err(retry)? {
            Ok(json) => analyze(&json),
            Err(rejection) => Err(rejection),
        };
        if let Ok(info) = analyzed.as_mut() {
            crate::hdr::complete_metadata(&cmd, &proxy.url(), info).await;
        }
        let stats = proxy.stats();
        proxy.shutdown().await;
        (analyzed, stats.origin_bytes, stats.requests)
    };

    Ok(ProbeMedia { source_version, size, analyzed, origin_bytes, requests, elapsed_ms: started.elapsed().as_millis() as u64 })
}

fn accepted(info: &MediaInfo, origin_bytes: u64, size: u64) -> ProbeOutcome {
    ProbeOutcome {
        accepted: true,
        rejection: None,
        kind: Some(info.kind),
        duration_s: Some(info.duration_s),
        origin_bytes,
        source_bytes: size,
        worker_queue: None,
    }
}

/// The outcome of a probe that already ran (a replayed step).
fn stored_outcome(rev: &revisions::RevisionRow, asset: Option<&assets::AssetRow>) -> ProbeOutcome {
    let info = asset
        .and_then(|a| a.metadata.as_ref())
        .and_then(|m| serde_json::from_value::<MediaInfo>(m.0.clone()).ok());
    match info {
        Some(info) => accepted(&info, 0, info.size_bytes.unwrap_or(0)),
        None => ProbeOutcome {
            accepted: false,
            rejection: rev.error.as_ref().map(|e| Rejection {
                code: e.0["code"].as_str().unwrap_or("revision.failed").into(),
                detail: e.0["detail"].as_str().unwrap_or_default().into(),
            }),
            kind: None,
            duration_s: None,
            origin_bytes: 0,
            source_bytes: 0,
            worker_queue: None,
        },
    }
}

/// Version token of the source (spec: "Source change detection"), with its strength from the connection's verified capabilities. Weak tokens
/// (mtime and size only) also get a sample hash for the "checksum probe before reprocessing".
async fn source_version(
    conn: &Connection,
    path: &str,
    meta: &tessera_connector::opendal::Metadata,
) -> Result<Value, StepError> {
    // A provider version id (Drive's headRevisionId) is a strong token whatever the
    // connection declares; it also spares Drive the sample reads.
    let strength = if meta.version().is_some() {
        Some(tessera_connector::VersionTokenStrength::Strong)
    } else {
        conn.capabilities().version_token
    };
    let weak = !matches!(
        strength,
        Some(tessera_connector::VersionTokenStrength::Strong | tessera_connector::VersionTokenStrength::Content)
    );
    let sample = if weak && meta.content_length() > 0 {
        Some(sample_hash(conn, path, meta.content_length()).await.map_err(retry)?)
    } else {
        None
    };
    Ok(json!({
        "etag": meta.etag(),
        "version": meta.version(),
        "last_modified": meta.last_modified().map(|t| t.to_string()),
        "size": meta.content_length(),
        "strength": strength,
        "sample_sha256": sample,
    }))
}

/// SHA-256 over the size and the first and last MiB.
pub async fn sample_hash(conn: &Connection, path: &str, size: u64) -> Result<String, ConnectorError> {
    use sha2::{Digest, Sha256};
    const N: u64 = 1 << 20;
    let mut h = Sha256::new();
    h.update(size.to_le_bytes());
    h.update(conn.read_range(path, 0, N.min(size)).await?);
    if size > N {
        let start = size - N.min(size - N);
        h.update(conn.read_range(path, start, size - start).await?);
    }
    Ok(hex::encode(h.finalize()))
}

/// Has the source changed since `stored` was recorded?
pub async fn source_changed(conn: &Connection, path: &str, stored: &Value) -> Result<bool, StepError> {
    let meta = match conn.stat(path).await {
        Ok(m) => m,
        Err(ConnectorError::NotFound(_)) => {
            return Err(StepError::Fatal {
                code: "asset.source_not_found".into(),
                detail: format!("no object at {path:?}"),
            });
        }
        Err(e) => return Err(retry(e)),
    };
    if stored.is_null() {
        return Ok(true);
    }
    let str_of = |v: &Value, k: &str| v[k].as_str().map(str::to_string);
    // Strongest evidence first: a provider version id, then the ETag.
    if let (Some(a), Some(b)) = (str_of(stored, "version"), meta.version()) {
        return Ok(a != b);
    }
    if stored["size"].as_u64() != Some(meta.content_length()) {
        return Ok(true);
    }
    if let (Some(a), Some(b)) = (str_of(stored, "etag"), meta.etag()) {
        return Ok(a != b);
    }
    let mtime = meta.last_modified().map(|t| t.to_string());
    if str_of(stored, "last_modified") == mtime {
        return Ok(false);
    }
    // Weak token moved: checksum probe before reprocessing.
    let Some(old) = str_of(stored, "sample_sha256") else {
        return Ok(true);
    };
    Ok(sample_hash(conn, path, meta.content_length()).await.map_err(retry)? != old)
}
