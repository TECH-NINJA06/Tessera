//! The job graph on Temporal: one workflow per revision, one activity per step.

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
    /// This worker's own task queue (Tier B steps after the D1 copy run there).
    pub own_queue: Option<String>,
}

/// Marks a paused step in its failure message; the workflow waits and runs it again.
const PAUSE_MARK: &str = "tessera-paused retry_after_s=";

/// How long a failed activity asked to wait, if it paused rather than failed.
fn paused_for(e: &temporalio_sdk::ActivityExecutionError) -> Option<Duration> {
    let s = format!("{e:?}");
    let at = s.find(PAUSE_MARK)? + PAUSE_MARK.len();
    let secs: String = s[at..].chars().take_while(char::is_ascii_digit).collect();
    secs.parse().ok().map(Duration::from_secs)
}

fn to_activity_error(e: StepError) -> ActivityError {
    match e {
        StepError::Paused { code, detail, retry_after } => ActivityError::application(
            ApplicationFailure::builder(anyhow::anyhow!("{PAUSE_MARK}{}; {code}: {detail}", retry_after.as_secs().max(1)))
                .type_name("paused".to_string())
                .non_retryable(true)
                .build(),
        ),
        StepError::Retryable(m) => ActivityError::from(anyhow::anyhow!(m)),
        StepError::Fatal { code, detail } => ActivityError::application(
            ApplicationFailure::builder(anyhow::anyhow!(detail))
                .type_name(code)
                .non_retryable(true)
                .build(),
        ),
    }
}

/// Run a step while heartbeating every 10 s, so a worker that dies is noticed within the heartbeat timeout (not the
/// hours-long start-to-close timeout) and the step is retried on another worker.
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
        let d = &self.deps;
        let mut outcome = heartbeating(&ctx, steps::traced(d, "activity.probe", job.revision_id, job.tenant_id, steps::probe(d, &job, Some(&job.workflow_id()))))
            .await
            .map_err(to_activity_error)?;
        // Tier B: the source now lives in this worker's D1; later steps come here.
        if crate::d1::dir(&self.deps, job.revision_id).join("source.done").exists() {
            outcome.worker_queue = self.own_queue.clone();
        }
        Ok(outcome)
    }

    #[activity]
    pub async fn fast_start(
        self: Arc<Self>,
        ctx: ActivityContext,
        job: AssetJob,
    ) -> Result<StageOutcome, ActivityError> {
        let d = &self.deps;
        heartbeating(&ctx, steps::traced(d, "activity.fast_start", job.revision_id, job.tenant_id, media::fast_start(d, &job, Some(&job.workflow_id()))))
            .await
            .map_err(to_activity_error)
    }

    #[activity]
    pub async fn encode_ladder(
        self: Arc<Self>,
        ctx: ActivityContext,
        job: AssetJob,
    ) -> Result<StageOutcome, ActivityError> {
        let d = &self.deps;
        heartbeating(&ctx, steps::traced(d, "activity.encode_ladder", job.revision_id, job.tenant_id, media::encode_ladder(d, &job, Some(&job.workflow_id()))))
            .await
            .map_err(to_activity_error)
    }

    #[activity]
    pub async fn rung_plan(
        self: Arc<Self>,
        ctx: ActivityContext,
        job: RungJob,
    ) -> Result<Option<EncodePlan>, ActivityError> {
        let d = &self.deps;
        heartbeating(&ctx, steps::traced(d, "activity.rung_plan", job.job_id, job.tenant_id, media::rung_plan(d, &job, Some(&job.workflow_id()))))
            .await
            .map_err(to_activity_error)
    }

    #[activity]
    pub async fn rung_chunk(
        self: Arc<Self>,
        ctx: ActivityContext,
        task: ChunkTask,
    ) -> Result<ChunkDone, ActivityError> {
        let d = &self.deps;
        heartbeating(&ctx, steps::traced(d, "activity.rung_chunk", task.job.job_id, task.job.tenant_id, media::rung_chunk(d, &task)))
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
        let d = &self.deps;
        heartbeating(&ctx, steps::traced(d, "activity.rung_job", job.job_id, job.tenant_id, media::rung_job(d, &job, Some(&job.workflow_id()), input.chunks)))
            .await
            .map_err(to_activity_error)
    }

    #[activity]
    pub async fn fail_rung_job(
        self: Arc<Self>,
        _ctx: ActivityContext,
        input: FailRungInput,
    ) -> Result<(), ActivityError> {
        let (d, j) = (&self.deps, &input.job);
        steps::traced(d, "activity.fail_rung_job", j.job_id, j.tenant_id, media::fail_rung_job(d, j, &input.code, &input.detail))
            .await
            .map_err(to_activity_error)
    }

    #[activity]
    pub async fn fail_revision(
        self: Arc<Self>,
        _ctx: ActivityContext,
        input: FailInput,
    ) -> Result<(), ActivityError> {
        let (d, j) = (&self.deps, &input.job);
        steps::traced(d, "activity.fail_revision", j.revision_id, j.tenant_id, steps::fail_revision(d, j, &input.code, &input.detail))
            .await
            .map_err(to_activity_error)
    }
}

/// Run an activity; a pause (quota exhausted, a download lockout) waits on a durable
/// timer and runs it again, without spending a retry attempt, up to `MAX_PAUSE`.
macro_rules! step {
    ($ctx:expr, $activity:expr, $input:expr, $opts:expr) => {{
        let mut paused = Duration::ZERO;
        loop {
            match $ctx.execute_activity($activity, $input.clone(), $opts.clone()).await {
                Err(e) => match paused_for(&e) {
                    Some(d) if paused + d <= steps::MAX_PAUSE => {
                        paused += d;
                        let _ = $ctx.timer(d).await;
                    }
                    _ => break Err(e),
                },
                ok => break ok,
            }
        }
    }};
}

/// Which worker of this process polls a task queue: (region, worker id). (Several workers of one process on one
/// queue, as in tests, share the region; the id is then one of theirs.)
static POLLED: std::sync::Mutex<Option<std::collections::HashMap<String, (String, String)>>> = std::sync::Mutex::new(None);

/// The workflow's own span in the job's trace, tagged with the region of the worker
/// that took it. Made once: a replay (on this or another worker) makes none.
fn workflow_span(queue: &str, replaying: bool, name: &str, job: uuid::Uuid, tenant: uuid::Uuid) {
    if replaying {
        return;
    }
    let (region, worker) = POLLED.lock().unwrap().as_ref().and_then(|p| p.get(queue)).cloned().unwrap_or_default();
    drop(tessera_telemetry::job_span(name, job, tenant, &region, &worker));
}

/// How long a step waits for the worker that holds the revision's D1 copy before
/// running anywhere (and reading the source again: AM-6 allows one re-read).
const AFFINITY_WAIT: Duration = Duration::from_secs(300);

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
        workflow_span(ctx.task_queue(), ctx.is_replaying(), "workflow.asset", job.revision_id, job.tenant_id);
        // Tier B probes include the one full read of the source (minutes to hours).
        let probed = step!(ctx, Activities::probe, job, step_options(Duration::from_secs(6 * 3600)));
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
        // Encodes run up to several times real time: generous start-to-close. Tier B: on the worker holding the D1
        // copy, falling back to any worker of the job's region (the workflow's own queue: never another region).
        let pinned = |timeout: Duration| {
            let mut o = step_options(timeout);
            if let Some(q) = &outcome.worker_queue {
                o.task_queue = Some(q.clone());
                o.schedule_to_start_timeout = Some(AFFINITY_WAIT);
            }
            o
        };
        let fast = step!(ctx, Activities::fast_start, job, pinned(Duration::from_secs(4 * 3600)));
        let fast = match fast {
            Err(e) if e.as_timeout().is_some() && outcome.worker_queue.is_some() => {
                step!(ctx, Activities::fast_start, job, step_options(Duration::from_secs(4 * 3600)))
            }
            other => other,
        };
        if let Err(e) = fast {
            return Self::failed(ctx, job, e).await;
        }
        let ladder = step!(ctx, Activities::encode_ladder, job, pinned(Duration::from_secs(12 * 3600)));
        let ladder = match ladder {
            Err(e) if e.as_timeout().is_some() && outcome.worker_queue.is_some() => {
                step!(ctx, Activities::encode_ladder, job, step_options(Duration::from_secs(12 * 3600)))
            }
            other => other,
        };
        match ladder {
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
        workflow_span(ctx.task_queue(), ctx.is_replaying(), "workflow.rungs", job.job_id, job.tenant_id);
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
        let plan = step!(ctx, Activities::rung_plan, job, step_options(Duration::from_secs(600)))?;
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
        let input = RungCommitInput { job: job.clone(), chunks };
        step!(ctx, Activities::rung_job, input, step_options(Duration::from_secs(12 * 3600)))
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
    let task_queue = &tessera_core::region::scoped_queue(task_queue, deps.region.as_deref());
    POLLED
        .lock()
        .unwrap()
        .get_or_insert_default()
        .insert(task_queue.clone(), (deps.region.clone().unwrap_or_default(), deps.worker_id.clone()));
    let client = client(&target, namespace, &deps.worker_id).await?;
    let deps_worker_id = deps.worker_id.clone();
    let own_deps = deps.clone();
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
        .register_activities(Activities { deps: deps.clone(), own_queue: Some(format!("{task_queue}-w-{}", deps.worker_id)) })
        .build();
    let options = WorkerOptions::new(task_queue)
        .register_workflow::<AssetWorkflow>()?
        .register_workflow::<RungWorkflow>()?
        .register_activities(Activities { own_queue: Some(format!("{task_queue}-w-{}", deps.worker_id)), deps })
        .build();
    // This worker's own queue: Tier B steps that need its D1 copy.
    let own = format!("{task_queue}-w-{}", deps_worker_id);
    let own_options = WorkerOptions::new(own.clone())
        .tuner(
            TunerHolder::builder()
                .workflow_task_slot_supplier(FixedSizeSlotSupplier::new(1))
                .activity_task_slot_supplier(FixedSizeSlotSupplier::new(4))
                .local_activity_task_slot_supplier(FixedSizeSlotSupplier::new(1))
                .nexus_task_slot_supplier(FixedSizeSlotSupplier::new(1))
                .build(),
        )
        .register_activities(Activities { deps: own_deps, own_queue: Some(own.clone()) })
        .build();
    let mut main = Worker::new(&runtime, client.clone(), options)?;
    let mut chunks = Worker::new(&runtime, client.clone(), chunk_options)?;
    let mut mine = Worker::new(&runtime, client, own_options)?;
    tokio::try_join!(main.run(), chunks.run(), mine.run())?;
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
        self.start_in(job, None).await
    }

    /// Start on `region`'s queues: only that region's workers can take any of it.
    pub async fn start_in(&self, job: &AssetJob, region: Option<&str>) -> anyhow::Result<String> {
        let id = job.workflow_id();
        self.client
            .start_workflow(
                AssetWorkflow::run,
                job.clone(),
                WorkflowStartOptions::new(tessera_core::region::scoped_queue(&self.task_queue, region), id.clone())
                    .id_reuse_policy(WorkflowIdReusePolicy::RejectDuplicate)
                    .build(),
            )
            .await?;
        Ok(id)
    }

    /// A customer-VPC tenant's graph: on the queue the gateway-hosting control-plane processes poll.
    pub async fn start_vpc(&self, job: &AssetJob) -> anyhow::Result<String> {
        let id = job.workflow_id();
        let queue = crate::vpc::vpc_queue(&self.task_queue);
        self.client
            .start_workflow(
                AssetWorkflow::run,
                job.clone(),
                WorkflowStartOptions::new(queue, id.clone()).id_reuse_policy(WorkflowIdReusePolicy::RejectDuplicate).build(),
            )
            .await?;
        Ok(id)
    }

    pub async fn start_rungs(&self, job: &RungJob) -> anyhow::Result<String> {
        self.start_rungs_in(job, None).await
    }

    /// [`Self::start_rungs`] on `region`'s queues, chunk fan-out included.
    pub async fn start_rungs_in(&self, job: &RungJob, region: Option<&str>) -> anyhow::Result<String> {
        let id = job.workflow_id();
        let queue = tessera_core::region::scoped_queue(&self.task_queue, region);
        let mut job = job.clone();
        job.chunk_queue = Some(format!("{queue}{CHUNK_QUEUE_SUFFIX}"));
        self.client
            .start_workflow(
                RungWorkflow::run,
                job,
                WorkflowStartOptions::new(queue, id.clone())
                    .id_reuse_policy(WorkflowIdReusePolicy::RejectDuplicate)
                    .build(),
            )
            .await?;
        Ok(id)
    }
}
