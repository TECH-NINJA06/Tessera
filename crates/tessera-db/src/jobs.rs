//! Jobs: one row per step of a revision's job graph (the dashboard's "job timeline
//! per asset"). Ids are deterministic per (revision, kind, index), so a retried
//! step updates its own row and counts the attempt instead of adding a row.

use serde_json::Value;
use sqlx::types::Json;
use sqlx::{FromRow, PgConnection};
use tessera_core::{JobKind, JobState};
use time::OffsetDateTime;
use uuid::Uuid;

#[derive(Debug, Clone, FromRow)]
pub struct JobRow {
    pub id: Uuid,
    pub tenant_id: Uuid,
    pub revision_id: Uuid,
    pub kind: String,
    pub state: String,
    pub attempts: i32,
    pub worker: Option<String>,
    pub workflow_id: Option<String>,
    pub detail: Option<Json<Value>>,
    pub cost: Option<Json<Value>>,
    pub error: Option<Json<Value>>,
    pub created_at: OffsetDateTime,
    pub started_at: Option<OffsetDateTime>,
    pub finished_at: Option<OffsetDateTime>,
}

/// Namespace for job ids (UUIDv5).
const JOB_NAMESPACE: Uuid = Uuid::from_u128(0x7e55_e7a0_0b5c_4a1e_9a6f_0000_0000_0001);

pub fn job_id(revision: Uuid, kind: JobKind, index: u32) -> Uuid {
    Uuid::new_v5(
        &JOB_NAMESPACE,
        format!("{revision}/{}/{index}", kind.as_str()).as_bytes(),
    )
}

/// Mark a step running (first attempt creates the row; retries bump `attempts`).
pub async fn start(
    conn: &mut PgConnection,
    tenant: Uuid,
    revision: Uuid,
    kind: JobKind,
    index: u32,
    worker: &str,
    workflow_id: Option<&str>,
) -> Result<JobRow, sqlx::Error> {
    sqlx::query_as(
        "INSERT INTO jobs (id, tenant_id, revision_id, kind, state, attempts, worker, workflow_id, started_at)
         VALUES ($1, $2, $3, $4, 'running', 1, $5, $6, now())
         ON CONFLICT (id) DO UPDATE
           SET state = 'running', attempts = jobs.attempts + 1, worker = $5,
               workflow_id = coalesce($6, jobs.workflow_id), started_at = now(),
               finished_at = NULL, error = NULL
         RETURNING *",
    )
    .bind(job_id(revision, kind, index))
    .bind(tenant)
    .bind(revision)
    .bind(kind.as_str())
    .bind(worker)
    .bind(workflow_id)
    .fetch_one(conn)
    .await
}

pub async fn finish(
    conn: &mut PgConnection,
    tenant: Uuid,
    id: Uuid,
    state: JobState,
    detail: Option<&Value>,
    error: Option<&Value>,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "UPDATE jobs SET state = $3, detail = coalesce($4, detail), error = $5, finished_at = now()
         WHERE tenant_id = $1 AND id = $2",
    )
    .bind(tenant)
    .bind(id)
    .bind(state.as_str())
    .bind(detail.map(Json))
    .bind(error.map(Json))
    .execute(conn)
    .await
    .map(|_| ())
}

pub async fn list_for_revision(
    conn: &mut PgConnection,
    tenant: Uuid,
    revision: Uuid,
) -> Result<Vec<JobRow>, sqlx::Error> {
    sqlx::query_as(
        "SELECT * FROM jobs WHERE tenant_id = $1 AND revision_id = $2
         ORDER BY created_at, kind",
    )
    .bind(tenant)
    .bind(revision)
    .fetch_all(conn)
    .await
}
