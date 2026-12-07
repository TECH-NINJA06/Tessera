//! The job graph on Temporal: one workflow per revision, one activity per step.
//!
//! Workflow code only sequences activities and decides on failure handling; all
//! I/O happens in activities, which call [`crate::steps`].

use std::sync::Arc;
use std::time::Duration;

use temporalio_client::{
    Client, ClientOptions, Connection, ConnectionOptions, WorkflowStartOptions,
};
use temporalio_macros::{activities, workflow, workflow_methods};
use temporalio_sdk::activities::{ActivityContext, ActivityError};
use temporalio_sdk::{
    ActivityOptions, ApplicationFailure, Runtime, Worker, WorkerOptions, WorkflowContext,
    WorkflowResult,
};
use temporalio_sdk::{RetryPolicy, WorkflowIdReusePolicy};
use url::Url;

use crate::media::{self, StageOutcome};
use crate::steps::{self, AssetJob, Deps, ProbeOutcome, StepError};

/// Task queue for every Tessera workflow and activity.
pub const TASK_QUEUE: &str = "tessera-jobs";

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

#[activities]
impl Activities {
    #[activity]
    pub async fn probe(
        self: Arc<Self>,
        _ctx: ActivityContext,
        job: AssetJob,
    ) -> Result<ProbeOutcome, ActivityError> {
        steps::probe(&self.deps, &job, Some(&job.workflow_id()))
            .await
            .map_err(to_activity_error)
    }

    #[activity]
    pub async fn fast_start(
        self: Arc<Self>,
        _ctx: ActivityContext,
        job: AssetJob,
    ) -> Result<StageOutcome, ActivityError> {
        media::fast_start(&self.deps, &job, Some(&job.workflow_id()))
            .await
            .map_err(to_activity_error)
    }

    #[activity]
    pub async fn encode_ladder(
        self: Arc<Self>,
        _ctx: ActivityContext,
        job: AssetJob,
    ) -> Result<StageOutcome, ActivityError> {
        media::encode_ladder(&self.deps, &job, Some(&job.workflow_id()))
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
pub async fn run_worker(deps: Arc<Deps>, target: Url, namespace: &str) -> anyhow::Result<()> {
    let runtime = Runtime::from_current_tokio(Default::default())?;
    let client = client(&target, namespace, &deps.worker_id).await?;
    let options = WorkerOptions::new(TASK_QUEUE)
        .register_workflow::<AssetWorkflow>()?
        .register_activities(Activities { deps })
        .build();
    Worker::new(&runtime, client, options)?.run().await?;
    Ok(())
}

/// Starts workflows (used by the API).
#[derive(Clone)]
pub struct Starter {
    client: Client,
}

impl Starter {
    pub async fn connect(target: Url, namespace: &str) -> anyhow::Result<Self> {
        Ok(Starter {
            client: client(&target, namespace, "tessera-api").await?,
        })
    }

    pub async fn start(&self, job: &AssetJob) -> anyhow::Result<String> {
        let id = job.workflow_id();
        self.client
            .start_workflow(
                AssetWorkflow::run,
                job.clone(),
                WorkflowStartOptions::new(TASK_QUEUE, id.clone())
                    .id_reuse_policy(WorkflowIdReusePolicy::RejectDuplicate)
                    .build(),
            )
            .await?;
        Ok(id)
    }
}
