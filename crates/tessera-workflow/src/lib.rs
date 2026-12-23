//! Tessera's job graph (spec: "Workflow: job graph probe -> fast-start -> chunk encodes -> package -> commit; retries
//! and timeouts per step").

use std::sync::Arc;
use std::time::Duration;

pub mod d1;
pub mod d3;
pub mod drm;
pub mod grants;
pub mod hdr;
pub mod index;
pub mod media;
pub mod placement;
pub mod recovery;
pub mod slo;
pub mod steps;
#[cfg(feature = "temporal")]
pub mod temporal;
pub mod vpc;
pub mod writeback;

pub use grants::CredentialSource;
pub use media::MediaConfig;
pub use placement::{PlaceError, Placement};
pub use steps::{AssetJob, Deps, ProbeOutcome, RungJob, StepError};

/// How the API starts a revision's job graph.
#[derive(Clone)]
pub enum Orchestrator {
    #[cfg(feature = "temporal")]
    Temporal(temporal::Starter),
    Inline(Arc<Deps>),
    /// Hand jobs to whoever holds the receiver (tests; an external runner).
    Queue(tokio::sync::mpsc::UnboundedSender<AssetJob>),
}

impl Orchestrator {
    /// Start the job graph; returns the workflow id. Unplaced: for deployments
    /// without regions, and tests; jobs of a known asset go through [`Self::start_in`].
    pub async fn start(&self, job: AssetJob) -> anyhow::Result<String> {
        self.start_in(job, &Placement::default()).await
    }

    /// Start the job graph in its placement's region (Phase 3 week 30). An error
    /// that downcasts to [`PlaceError`] means no node here may run it.
    pub async fn start_in(&self, job: AssetJob, p: &Placement) -> anyhow::Result<String> {
        let id = job.workflow_id();
        let _span = tessera_telemetry::job_span("job.start", job.revision_id, job.tenant_id, p.placed_from.as_deref().unwrap_or(""), "api");
        match self {
            #[cfg(feature = "temporal")]
            Orchestrator::Temporal(s) if p.vpc_pool.is_some() => s.start_vpc(&job).await,
            #[cfg(feature = "temporal")]
            Orchestrator::Temporal(s) => s.start_in(&job, p.region.as_deref()).await,
            Orchestrator::Inline(deps) => {
                if p.vpc_pool.is_none() {
                    Self::inline_here(deps, p)?;
                }
                tokio::spawn(run_inline(deps.clone(), job));
                Ok(id)
            }
            Orchestrator::Queue(tx) => {
                tx.send(job).map_err(|_| anyhow::anyhow!("job queue closed"))?;
                Ok(id)
            }
        }
    }

    /// The in-process runner is a worker in this node's region: another region's job
    /// is refused, pinned or not (its renditions belong in that region's D3).
    fn inline_here(deps: &Deps, p: &Placement) -> Result<(), PlaceError> {
        let none = || "none".to_string();
        if !p.allows(deps.region.as_deref()) {
            return Err(PlaceError::NotAllowed { region: deps.region.clone().unwrap_or_else(none), allowed: p.allowed.clone() });
        }
        match (&p.region, &deps.region) {
            (Some(r), here) if here.as_ref() != Some(r) => Err(PlaceError::NoWorker { region: r.clone(), here: here.clone().unwrap_or_else(none) }),
            _ => Ok(()),
        }
    }

    /// Start a rung job (materialize or demote) claimed in D0; returns the workflow id.
    pub async fn start_rungs(&self, job: RungJob) -> anyhow::Result<String> {
        self.start_rungs_in(job, &Placement::default()).await
    }

    /// [`Self::start_rungs`] in the placement's region.
    pub async fn start_rungs_in(&self, job: RungJob, p: &Placement) -> anyhow::Result<String> {
        let _span = tessera_telemetry::job_span("job.start", job.job_id, job.tenant_id, p.placed_from.as_deref().unwrap_or(""), "api");
        match self {
            #[cfg(feature = "temporal")]
            Orchestrator::Temporal(s) => s.start_rungs_in(&job, p.region.as_deref()).await,
            Orchestrator::Inline(deps) => {
                Self::inline_here(deps, p)?;
                let id = job.workflow_id();
                tokio::spawn(run_rungs_inline(deps.clone(), job));
                Ok(id)
            }
            Orchestrator::Queue(_) => anyhow::bail!("the queue orchestrator runs revision graphs only"),
        }
    }
}

/// Restart the job graphs of revisions left in flight by a crash. Temporal resumes its own workflows; starting one
/// that is still running is refused, harmlessly. Each goes back to its placement's region.
pub async fn resume_in_flight(o: &Orchestrator, db: &tessera_db::Db, regions: &tessera_core::region::Regions) -> anyhow::Result<usize> {
    let jobs = recovery::in_flight(db).await?;
    let rung_jobs = recovery::rung_jobs_in_flight(db).await?;
    let n = jobs.len() + rung_jobs.len();
    for job in jobs {
        let started = match placement::place(db, regions, job.tenant_id, job.asset_id).await {
            Ok(p) => o.start_in(job.clone(), &p).await,
            Err(e) => Err(e.into()),
        };
        if let Err(e) = started {
            tracing::debug!(revision = %job.revision_id, error = %e, "not resumed");
        }
    }
    for job in rung_jobs {
        let started = match placement::place(db, regions, job.tenant_id, job.asset_id).await {
            Ok(p) => o.start_rungs_in(job.clone(), &p).await,
            Err(e) => Err(e.into()),
        };
        if let Err(e) = started {
            tracing::debug!(job = %job.job_id, error = %e, "rung job not resumed");
        }
    }
    Ok(n)
}

/// Attempts per step under the in-process runner.
const INLINE_ATTEMPTS: u32 = 3;

/// Run a step with bounded retries; `None` when the revision has failed.
macro_rules! retrying {
    ($deps:expr, $job:expr, $name:literal, $call:expr) => {{
        let mut attempt = 0;
        let mut paused = Duration::ZERO;
        loop {
            attempt += 1;
            match $call.await {
                Ok(v) => break Some(v),
                Err(StepError::Paused { code, detail, retry_after }) if paused + retry_after <= steps::MAX_PAUSE => {
                    tracing::info!(revision = %$job.revision_id, step = $name, %code, %detail, ?retry_after, "step paused");
                    paused += retry_after;
                    attempt -= 1;
                    tokio::time::sleep(retry_after).await;
                }
                Err(StepError::Paused { code, detail, .. }) => {
                    let _ = steps::fail_revision($deps, $job, &code, &format!("paused too long: {detail}")).await;
                    break None;
                }
                Err(StepError::Fatal { code, detail }) => {
                    tracing::warn!(revision = %$job.revision_id, step = $name, %code, %detail, "step failed");
                    break None;
                }
                Err(StepError::Retryable(e)) if attempt >= INLINE_ATTEMPTS => {
                    tracing::warn!(revision = %$job.revision_id, step = $name, error = %e, "step failed; giving up");
                    let _ = steps::fail_revision($deps, $job, "job.failed", &format!("{}: {e}", $name)).await;
                    break None;
                }
                Err(StepError::Retryable(e)) => {
                    tracing::info!(revision = %$job.revision_id, step = $name, error = %e, attempt, "step failed; retrying");
                    tokio::time::sleep(Duration::from_millis(500 * u64::from(attempt))).await;
                }
            }
        }
    }};
}

/// The job graph without an engine: probe -> fast-start -> ladder, same steps and
/// failure handling as the Temporal workflow.
pub async fn run_inline(deps: Arc<Deps>, job: AssetJob) {
    let d: &Deps = &deps;
    let j = &job;
    let (r, t) = (j.revision_id, j.tenant_id);
    let Some(probe) = retrying!(d, j, "probe", steps::traced(d, "step.probe", r, t, steps::probe(d, j, None))) else {
        return;
    };
    if !probe.accepted {
        return;
    }
    if retrying!(d, j, "fast_start", steps::traced(d, "step.fast_start", r, t, media::fast_start(d, j, None))).is_none() {
        return;
    }
    if retrying!(d, j, "ladder", steps::traced(d, "step.encode_ladder", r, t, media::encode_ladder(d, j, None))).is_none() {
        return;
    }
    // The AI index, when the ladder queued it; a failure stays on the library row.
    if let Err(e) = index::run(d, Some(j.asset_id)).await {
        tracing::warn!(revision = %r, error = %e, "AI index not run; the indexer retries");
    }
}

/// A rung job without an engine: bounded retries, then the job row is failed. The
/// revision is never touched by a failure: it keeps playing what it has.
pub async fn run_rungs_inline(deps: Arc<Deps>, job: RungJob) {
    let mut attempt = 0;
    loop {
        attempt += 1;
        match steps::traced(&deps, "step.rung_job", job.job_id, job.tenant_id, media::rung_job(&deps, &job, None, None)).await {
            Ok(_) => return,
            Err(StepError::Paused { retry_after, .. }) if retry_after <= steps::MAX_PAUSE => {
                attempt -= 1;
                tokio::time::sleep(retry_after).await;
            }
            Err(StepError::Paused { code, detail, .. }) => {
                let _ = media::fail_rung_job(&deps, &job, &code, &detail).await;
                return;
            }
            Err(StepError::Fatal { code, detail }) => {
                tracing::warn!(job = %job.job_id, %code, %detail, "rung job failed");
                let _ = media::fail_rung_job(&deps, &job, &code, &detail).await;
                return;
            }
            Err(StepError::Retryable(e)) if attempt >= INLINE_ATTEMPTS => {
                tracing::warn!(job = %job.job_id, error = %e, "rung job failed; giving up");
                let _ = media::fail_rung_job(&deps, &job, "job.failed", &e).await;
                return;
            }
            Err(StepError::Retryable(e)) => {
                tracing::info!(job = %job.job_id, error = %e, attempt, "rung job failed; retrying");
                tokio::time::sleep(Duration::from_millis(500 * u64::from(attempt))).await;
            }
        }
    }
}
