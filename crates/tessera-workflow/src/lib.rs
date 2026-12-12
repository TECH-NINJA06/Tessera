//! Tessera's job graph (spec: "Workflow: job graph probe -> fast-start -> chunk
//! encodes -> package -> commit; retries and timeouts per step").
//!
//! - [`steps`]: the steps as plain, idempotent async functions that record their
//!   own outcome in D0.
//! - `temporal` (feature `temporal`): production engine (OQ-3, decided at the Phase 0 gate): one
//!   workflow per revision, one activity per step.
//! - [`Orchestrator::Inline`]: the same steps in-process with bounded retries, for
//!   tests and for running without a Temporal server. No durability: a restart
//!   loses in-flight jobs.

use std::sync::Arc;
use std::time::Duration;

pub mod d1;
pub mod media;
pub mod recovery;
pub mod steps;
#[cfg(feature = "temporal")]
pub mod temporal;

pub use media::MediaConfig;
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
    /// Start the job graph; returns the workflow id.
    pub async fn start(&self, job: AssetJob) -> anyhow::Result<String> {
        match self {
            #[cfg(feature = "temporal")]
            Orchestrator::Temporal(s) => s.start(&job).await,
            Orchestrator::Inline(deps) => {
                let id = job.workflow_id();
                tokio::spawn(run_inline(deps.clone(), job));
                Ok(id)
            }
            Orchestrator::Queue(tx) => {
                let id = job.workflow_id();
                tx.send(job).map_err(|_| anyhow::anyhow!("job queue closed"))?;
                Ok(id)
            }
        }
    }

    /// Start a rung job (materialize or demote) claimed in D0; returns the workflow id.
    pub async fn start_rungs(&self, job: RungJob) -> anyhow::Result<String> {
        match self {
            #[cfg(feature = "temporal")]
            Orchestrator::Temporal(s) => s.start_rungs(&job).await,
            Orchestrator::Inline(deps) => {
                let id = job.workflow_id();
                tokio::spawn(run_rungs_inline(deps.clone(), job));
                Ok(id)
            }
            Orchestrator::Queue(_) => anyhow::bail!("the queue orchestrator runs revision graphs only"),
        }
    }
}

/// Restart the job graphs of revisions left in flight by a crash. Temporal resumes
/// its own workflows; starting one that is still running is refused, harmlessly.
pub async fn resume_in_flight(o: &Orchestrator, db: &tessera_db::Db) -> anyhow::Result<usize> {
    let jobs = recovery::in_flight(db).await?;
    let rung_jobs = recovery::rung_jobs_in_flight(db).await?;
    let n = jobs.len() + rung_jobs.len();
    for job in jobs {
        if let Err(e) = o.start(job.clone()).await {
            tracing::debug!(revision = %job.revision_id, error = %e, "not resumed");
        }
    }
    for job in rung_jobs {
        if let Err(e) = o.start_rungs(job.clone()).await {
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
    let Some(probe) = retrying!(d, j, "probe", steps::probe(d, j, None)) else {
        return;
    };
    if !probe.accepted {
        return;
    }
    if retrying!(d, j, "fast_start", media::fast_start(d, j, None)).is_none() {
        return;
    }
    let _ = retrying!(d, j, "ladder", media::encode_ladder(d, j, None));
}

/// A rung job without an engine: bounded retries, then the job row is failed. The
/// revision is never touched by a failure: it keeps playing what it has.
pub async fn run_rungs_inline(deps: Arc<Deps>, job: RungJob) {
    let mut attempt = 0;
    loop {
        attempt += 1;
        match media::rung_job(&deps, &job, None, None).await {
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
