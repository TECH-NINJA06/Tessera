//! The job graph on Temporal: one workflow per revision, one activity per step.
//!
//! Workflow code only sequences activities and decides on failure handling; all
//! I/O happens in activities, which call [`crate::steps`].
//!
//! Rung jobs fan out: one activity per 60 s chunk on `<task queue>-chunks`, which
//! every worker polls with as many slots as it runs encodes at once
//! (`chunk_parallelism`), so N workers encode N chunks in parallel (E2: "16 parallel
//! chunks"). A worker that dies loses at most its chunk, which another retries.

use std::sync::Arc;
use std::time::Duration;

use temporalio_client::{
    Client, ClientOptions, Connection, ConnectionOptions, WorkflowStartOptions,
};
use temporalio_macros::{activities, workflow, workflow_methods};
use temporalio_sdk::activities::{ActivityContext, ActivityError};
use temporalio_sdk::runtime::worker_tuner::{FixedSizeSlotSupplier, TunerHolder};
use temporalio_sdk::{
    ActivityOptions, ApplicationFailure, Runtime, Worker, WorkerOptions, WorkflowContext,
    WorkflowResult,
};
use temporalio_client::WorkflowIdReusePolicy;
use temporalio_workflow::RetryPolicy;
use url::Url;

use crate::media::{self, ChunkDone, ChunkTask, EncodePlan, StageOutcome};
use crate::steps::{self, AssetJob, Deps, ProbeOutcome, RungJob, StepError};

/// Default task queue for Tessera workflows and activities.
pub const TASK_QUEUE: &str = "tessera-jobs";

/// Suffix of the task queue chunk encodes run on.
pub const CHUNK_QUEUE_SUFFIX: &str = "-chunks";

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct RungCommitInput {
    pub job: RungJob,
    pub chunks: Option<Vec<ChunkDone>>,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct FailRungInput {
    pub job: RungJob,
    pub code: String,
    pub detail: String,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct FailInput {
    pub job: AssetJob,
    pub code: String,
    pub detail: String,
}

pub struct Activities {
    pub deps: Arc<Deps>,
}

fn to_activity_error(e: StepError) -> ActivityError {
    match e {
        StepError::Retryable(m) => ActivityError::from(anyhow::anyhow!(m)),
        StepError::Fatal { code, detail } => ActivityError::application(
            ApplicationFailure::builder(anyhow::anyhow!(detail))
                .type_name(code)
                .non_retryable(true)
                .build(),
        ),
    }
}

/// Run a step while heartbeating every 10 s, so a worker that dies is noticed
/// within the heartbeat timeout (not the hours-long start-to-close timeout) and the
/// step is retried on another worker.
async fn heartbeating<T>(ctx: &ActivityContext, step: impl std::future::Future<Output = T>) -> T {
    let hb = ctx.clone();
    let task = tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_secs(10));
        loop {
            tick.tick().await;
            if hb.record_heartbeat("alive".to_string()).await.is_err() {
                break;
            }
        }
    });
    let out = step.await;
    task.abort();
    out
}

#[activities]
impl Activities {
    #[activity]
    pub async fn probe(
        self: Arc<Self>,
        ctx: ActivityContext,
        job: AssetJob,
    ) -> Result<ProbeOutcome, ActivityError> {
        heartbeating(&ctx, steps::probe(&self.deps, &job, Some(&job.workflow_id())))
            .await
            .map_err(to_activity_error)
    }

    #[activity]
    pub async fn fast_start(
        self: Arc<Self>,
        ctx: ActivityContext,
        job: AssetJob,
    ) -> Result<StageOutcome, ActivityError> {
        heartbeating(&ctx, media::fast_start(&self.deps, &job, Some(&job.workflow_id())))
            .await
            .map_err(to_activity_error)
    }

    #[activity]
    pub async fn encode_ladder(
        self: Arc<Self>,
        ctx: ActivityContext,
        job: AssetJob,
    ) -> Result<StageOutcome, ActivityError> {
        heartbeating(&ctx, media::encode_ladder(&self.deps, &job, Some(&job.workflow_id())))
            .await
            .map_err(to_activity_error)
    }

    #[activity]
    pub async fn rung_plan(
        self: Arc<Self>,
        ctx: ActivityContext,
        job: RungJob,
    ) -> Result<Option<EncodePlan>, ActivityError> {
        heartbeating(&ctx, media::rung_plan(&self.deps, &job, Some(&job.workflow_id())))
            .await
            .map_err(to_activity_error)
    }

    #[activity]
    pub async fn rung_chunk(
        self: Arc<Self>,
        ctx: ActivityContext,
        task: ChunkTask,
    ) -> Result<ChunkDone, ActivityError> {
        heartbeating(&ctx, media::rung_chunk(&self.deps, &task))
            .await
            .map_err(to_activity_error)
    }

    #[activity]
    pub async fn rung_job(
        self: Arc<Self>,
        ctx: ActivityContext,
        input: RungCommitInput,
    ) -> Result<StageOutcome, ActivityError> {
        let job = input.job;
        heartbeating(&ctx, media::rung_job(&self.deps, &job, Some(&job.workflow_id()), input.chunks))
            .await
            .map_err(to_activity_error)
    }

    #[activity]
    pub async fn fail_rung_job(
        self: Arc<Self>,
        _ctx: ActivityContext,
        input: FailRungInput,
    ) -> Result<(), ActivityError> {
        media::fail_rung_job(&self.deps, &input.job, &input.code, &input.detail)
            .await
            .map_err(to_activity_error)
    }

    #[activity]
    pub async fn fail_revision(
        self: Arc<Self>,
        _ctx: ActivityContext,
        input: FailInput,
    ) -> Result<(), ActivityError> {
        steps::fail_revision(&self.deps, &input.job, &input.code, &input.detail)
            .await
            .map_err(to_activity_error)
    }
}

fn step_options(timeout: Duration) -> ActivityOptions {
    ActivityOptions::with_start_to_close_timeout(timeout)
        .heartbeat_timeout(Duration::from_secs(60))
        .retry_policy(
            RetryPolicy::builder()
                .initial_interval(Duration::from_secs(2))
                .maximum_interval(Duration::from_secs(60))
                .maximum_attempts(5)
                .build(),
        )
        .build()
}

#[workflow]
#[derive(Default)]
pub struct AssetWorkflow;

#[workflow_methods]
impl AssetWorkflow {
    /// probe -> fast-start (generation 1) -> ladder (generation 2). Each activity is
    /// idempotent; a retried or replayed step converges on one result.
    #[run]
    pub async fn run(ctx: &mut WorkflowContext<Self>, job: AssetJob) -> WorkflowResult<String> {
        let probed = ctx
            .execute_activity(Activities::probe, job.clone(), step_options(Duration::from_secs(600)))
            .await;
        let outcome = match probed {
            Ok(o) => o,
            Err(e) => return Self::failed(ctx, job, e).await,
        };
        if !outcome.accepted {
            return Ok(format!(
                "rejected: {}",
                outcome.rejection.map(|r| r.code).unwrap_or_default()
            ));
        }
        // Encodes run up to several times real time: generous start-to-close.
        if let Err(e) = ctx
            .execute_activity(Activities::fast_start, job.clone(), step_options(Duration::from_secs(4 * 3600)))
            .await
        {
            return Self::failed(ctx, job, e).await;
        }
        match ctx
            .execute_activity(Activities::encode_ladder, job.clone(), step_options(Duration::from_secs(12 * 3600)))
            .await
        {
            Ok(o) => Ok(o.state),
            Err(e) => Self::failed(ctx, job, e).await,
        }
    }

    /// Record the failure (fatal step errors already did; this covers retries
    /// running out) and fail the workflow.
    async fn failed(
        ctx: &mut WorkflowContext<Self>,
        job: AssetJob,
        e: temporalio_sdk::ActivityExecutionError,
    ) -> WorkflowResult<String> {
        let _ = ctx
            .execute_activity(
                Activities::fail_revision,
                FailInput {
                    job,
                    code: "job.failed".into(),
                    detail: e.to_string(),
                },
                step_options(Duration::from_secs(60)),
            )
            .await;
        Err(e.into())
    }
}

/// One rung job (materialize or demote) on a committed revision. A failure is
/// recorded on the job row; the revision keeps playing what it has.
#[workflow]
#[derive(Default)]
pub struct RungWorkflow;

#[workflow_methods]
impl RungWorkflow {
    #[run]
    pub async fn run(ctx: &mut WorkflowContext<Self>, job: RungJob) -> WorkflowResult<String> {
        match Self::steps(ctx, &job).await {
            Ok(o) => Ok(format!("generation {}", o.generation)),
            Err(e) => {
                let _ = ctx
                    .execute_activity(
                        Activities::fail_rung_job,
                        FailRungInput { job, code: "job.failed".into(), detail: e.to_string() },
                        step_options(Duration::from_secs(60)),
                    )
                    .await;
                Err(e.into())
            }
        }
    }

    /// plan -> chunks in parallel (any worker) -> commit.
    async fn steps(
        ctx: &mut WorkflowContext<Self>,
        job: &RungJob,
    ) -> Result<StageOutcome, temporalio_sdk::ActivityExecutionError> {
        let plan = ctx
            .execute_activity(Activities::rung_plan, job.clone(), step_options(Duration::from_secs(600)))
            .await?;
        let chunks = match plan {
            None => None,
            Some(plan) => {
                let last_index = plan.chunks.iter().map(|c| c.index).max().unwrap_or(0);
                let mut opts = step_options(Duration::from_secs(3600));
                if let Some(q) = &job.chunk_queue {
                    opts.task_queue = Some(q.clone());
                }
                let encodes = plan.chunks.iter().map(|c| {
                    ctx.execute_activity(
                        Activities::rung_chunk,
                        ChunkTask { job: job.clone(), outputs: plan.outputs.clone(), chunk: *c, last_index },
                        opts.clone(),
                    )
                });
                let done = futures::future::join_all(encodes).await;
                Some(done.into_iter().collect::<Result<Vec<_>, _>>()?)
            }
        };
        ctx.execute_activity(
            Activities::rung_job,
            RungCommitInput { job: job.clone(), chunks },
            step_options(Duration::from_secs(12 * 3600)),
        )
        .await
    }
}

async fn client(target: &Url, namespace: &str, identity: &str) -> anyhow::Result<Client> {
    let connection = Connection::connect(
        ConnectionOptions::new(target.clone())
            .identity(identity.to_string())
            .connect_timeout(Duration::from_secs(10))
            .build(),
    )
    .await?;
    Ok(Client::new(connection, ClientOptions::new(namespace).build())?)
}

/// Run a worker until the process is stopped.
pub async fn run_worker(
    deps: Arc<Deps>,
    target: Url,
    namespace: &str,
    task_queue: &str,
) -> anyhow::Result<()> {
    let runtime = Runtime::from_current_tokio(Default::default())?;
    let client = client(&target, namespace, &deps.worker_id).await?;
    // Chunk encodes: as many at once as this machine runs (each ffmpeg uses every core).
    let slots = deps.media.chunk_parallelism.max(1);
    let chunk_options = WorkerOptions::new(format!("{task_queue}{CHUNK_QUEUE_SUFFIX}"))
        .tuner(
            TunerHolder::builder()
                .workflow_task_slot_supplier(FixedSizeSlotSupplier::new(1))
                .activity_task_slot_supplier(FixedSizeSlotSupplier::new(slots))
                .local_activity_task_slot_supplier(FixedSizeSlotSupplier::new(1))
                .nexus_task_slot_supplier(FixedSizeSlotSupplier::new(1))
                .build(),
        )
        .register_activities(Activities { deps: deps.clone() })
        .build();
    let options = WorkerOptions::new(task_queue)
        .register_workflow::<AssetWorkflow>()?
        .register_workflow::<RungWorkflow>()?
        .register_activities(Activities { deps })
        .build();
    let mut main = Worker::new(&runtime, client.clone(), options)?;
    let mut chunks = Worker::new(&runtime, client, chunk_options)?;
    tokio::try_join!(main.run(), chunks.run())?;
    Ok(())
}

/// Starts workflows (used by the API).
#[derive(Clone)]
pub struct Starter {
    client: Client,
    task_queue: String,
}

impl Starter {
    pub async fn connect(target: Url, namespace: &str, task_queue: &str) -> anyhow::Result<Self> {
        Ok(Starter {
            client: client(&target, namespace, "tessera-api").await?,
            task_queue: task_queue.to_string(),
        })
    }

    pub async fn start(&self, job: &AssetJob) -> anyhow::Result<String> {
        let id = job.workflow_id();
        self.client
            .start_workflow(
                AssetWorkflow::run,
                job.clone(),
                WorkflowStartOptions::new(self.task_queue.clone(), id.clone())
                    .id_reuse_policy(WorkflowIdReusePolicy::RejectDuplicate)
                    .build(),
            )
            .await?;
        Ok(id)
    }

    pub async fn start_rungs(&self, job: &RungJob) -> anyhow::Result<String> {
        let id = job.workflow_id();
        let mut job = job.clone();
        job.chunk_queue = Some(format!("{}{CHUNK_QUEUE_SUFFIX}", self.task_queue));
        self.client
            .start_workflow(
                RungWorkflow::run,
                job,
                WorkflowStartOptions::new(self.task_queue.clone(), id.clone())
                    .id_reuse_policy(WorkflowIdReusePolicy::RejectDuplicate)
                    .build(),
            )
            .await?;
        Ok(id)
    }
}
