//! Demand-driven rungs (spec: "Storage policies": lazy and archive; "demand
//! counters in D0; materialization jobs; idle-rung demotion").
//!
//! - **Demand events**: the edge records viewer sessions and rung requests on a
//!   revision that still has rungs to build. A revision's events are cleared when a
//!   materialization commits, and pruned past 24 h as new ones arrive.
//! - **Rung jobs** (`materialize`, `demote`) change a committed revision's
//!   `tessera.json` generation. At most one is queued or running per revision (a
//!   unique partial index), so claiming one is the single-flight.
//! - **Rung activity**: when each on-demand rung was built and last played.

use serde_json::{Value, json};
use sqlx::types::Json;
use sqlx::PgConnection;
use tessera_core::{JobKind, JobState};
use uuid::Uuid;

use crate::jobs::JobRow;

pub const SESSION: &str = "session";
pub const RUNG_REQUEST: &str = "rung_request";

pub async fn record(
    conn: &mut PgConnection,
    tenant: Uuid,
    revision: Uuid,
    kind: &str,
    rung: Option<&str>,
) -> Result<(), sqlx::Error> {
    // Serialize record-then-count per revision for the rest of the transaction:
    // without it, sessions arriving together each count only themselves and a
    // threshold of 3 is never seen.
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1::text, 7))")
        .bind(revision.to_string())
        .execute(&mut *conn)
        .await?;
    sqlx::query("INSERT INTO demand_events (tenant_id, revision_id, kind, rung) VALUES ($1, $2, $3, $4)")
        .bind(tenant)
        .bind(revision)
        .bind(kind)
        .bind(rung)
        .execute(&mut *conn)
        .await?;
    // Only the last 24 h count: keep the table that small.
    sqlx::query(
        "DELETE FROM demand_events
         WHERE tenant_id = $1 AND revision_id = $2 AND at < now() - interval '24 hours'",
    )
    .bind(tenant)
    .bind(revision)
    .execute(conn)
    .await
    .map(|_| ())
}

/// Sessions recorded on `revision` in the last 24 hours.
pub async fn sessions_24h(conn: &mut PgConnection, tenant: Uuid, revision: Uuid) -> Result<i64, sqlx::Error> {
    sqlx::query_scalar(
        "SELECT count(*) FROM demand_events
         WHERE tenant_id = $1 AND revision_id = $2 AND kind = 'session' AND at >= now() - interval '24 hours'",
    )
    .bind(tenant)
    .bind(revision)
    .fetch_one(conn)
    .await
}

pub async fn clear(conn: &mut PgConnection, tenant: Uuid, revision: Uuid) -> Result<(), sqlx::Error> {
    sqlx::query("DELETE FROM demand_events WHERE tenant_id = $1 AND revision_id = $2")
        .bind(tenant)
        .bind(revision)
        .execute(conn)
        .await
        .map(|_| ())
}

#[derive(Debug)]
pub enum Claim {
    /// A new job, queued: the caller starts it.
    Claimed(JobRow),
    /// Another rung job is queued or running on this revision.
    Busy(JobRow),
}

/// Claim the revision's rung-job slot for `kind` (materialize or demote) with the
/// rungs to add or remove; `reason` says what triggered it.
pub async fn claim(
    conn: &mut PgConnection,
    tenant: Uuid,
    revision: Uuid,
    kind: JobKind,
    rungs: &[String],
    reason: &str,
) -> Result<Claim, sqlx::Error> {
    debug_assert!(matches!(kind, JobKind::Materialize | JobKind::Demote));
    // A queued job not started within 15 minutes was lost (its starter crashed
    // between claim and start): fail it so this claim can take over.
    sqlx::query(
        "UPDATE jobs SET state = 'failed', finished_at = now(),
             error = '{\"code\": \"job.lost\", \"detail\": \"queued but never started\"}'
         WHERE tenant_id = $1 AND revision_id = $2 AND kind IN ('materialize', 'demote')
           AND state = 'queued' AND created_at < now() - interval '15 minutes'",
    )
    .bind(tenant)
    .bind(revision)
    .execute(&mut *conn)
    .await?;
    let detail = json!({"rungs": rungs, "reason": reason});
    let inserted: Option<JobRow> = sqlx::query_as(
        "INSERT INTO jobs (id, tenant_id, revision_id, kind, state, attempts, detail)
         VALUES ($1, $2, $3, $4, 'queued', 0, $5)
         ON CONFLICT (revision_id) WHERE kind IN ('materialize', 'demote') AND state IN ('queued', 'running')
         DO NOTHING
         RETURNING *",
    )
    .bind(tessera_core::ids::new_id())
    .bind(tenant)
    .bind(revision)
    .bind(kind.as_str())
    .bind(Json(&detail))
    .fetch_optional(&mut *conn)
    .await?;
    if let Some(j) = inserted {
        return Ok(Claim::Claimed(j));
    }
    let busy: JobRow = sqlx::query_as(
        "SELECT * FROM jobs WHERE tenant_id = $1 AND revision_id = $2
           AND kind IN ('materialize', 'demote') AND state IN ('queued', 'running')",
    )
    .bind(tenant)
    .bind(revision)
    .fetch_one(conn)
    .await?;
    Ok(Claim::Busy(busy))
}

pub async fn get_job(conn: &mut PgConnection, tenant: Uuid, id: Uuid) -> Result<Option<JobRow>, sqlx::Error> {
    sqlx::query_as("SELECT * FROM jobs WHERE tenant_id = $1 AND id = $2")
        .bind(tenant)
        .bind(id)
        .fetch_optional(conn)
        .await
}

/// Mark a claimed rung job running (a retry bumps `attempts`). `None` once it has
/// finished: a duplicate delivery has nothing to do.
pub async fn start_job(
    conn: &mut PgConnection,
    tenant: Uuid,
    id: Uuid,
    worker: &str,
    workflow_id: Option<&str>,
) -> Result<Option<JobRow>, sqlx::Error> {
    sqlx::query_as(
        "UPDATE jobs SET state = 'running', attempts = attempts + 1, worker = $3,
                         workflow_id = coalesce($4, workflow_id), started_at = now(), error = NULL
         WHERE tenant_id = $1 AND id = $2 AND state IN ('queued', 'running')
         RETURNING *",
    )
    .bind(tenant)
    .bind(id)
    .bind(worker)
    .bind(workflow_id)
    .fetch_optional(conn)
    .await
}

/// Finish a rung job; the detail is merged into what the claim recorded.
pub async fn finish_job(
    conn: &mut PgConnection,
    tenant: Uuid,
    id: Uuid,
    state: JobState,
    detail: Option<&Value>,
    error: Option<&Value>,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "UPDATE jobs SET state = $3, detail = coalesce(detail, '{}'::jsonb) || coalesce($4, '{}'::jsonb),
                         error = $5, finished_at = now()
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

/// Rungs just built on demand: (re)start their activity record.
pub async fn rungs_materialized(
    conn: &mut PgConnection,
    tenant: Uuid,
    revision: Uuid,
    rungs: &[String],
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO rung_activity (tenant_id, revision_id, rung)
         SELECT $1, $2, unnest($3::text[])
         ON CONFLICT (revision_id, rung) DO UPDATE
           SET materialized_at = now(), last_played_at = NULL, demoted_at = NULL, objects_deleted_at = NULL",
    )
    .bind(tenant)
    .bind(revision)
    .bind(rungs)
    .execute(conn)
    .await
    .map(|_| ())
}

/// A viewer played `rung` (a no-op for rungs built at ingest).
pub async fn played(conn: &mut PgConnection, tenant: Uuid, revision: Uuid, rung: &str) -> Result<(), sqlx::Error> {
    sqlx::query(
        "UPDATE rung_activity SET last_played_at = now()
         WHERE tenant_id = $1 AND revision_id = $2 AND rung = $3",
    )
    .bind(tenant)
    .bind(revision)
    .bind(rung)
    .execute(conn)
    .await
    .map(|_| ())
}

pub async fn rungs_demoted(
    conn: &mut PgConnection,
    tenant: Uuid,
    revision: Uuid,
    rungs: &[String],
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "UPDATE rung_activity SET demoted_at = now()
         WHERE tenant_id = $1 AND revision_id = $2 AND rung = ANY ($3)",
    )
    .bind(tenant)
    .bind(revision)
    .bind(rungs)
    .execute(conn)
    .await
    .map(|_| ())
}

pub async fn objects_deleted(conn: &mut PgConnection, tenant: Uuid, revision: Uuid, rung: &str) -> Result<(), sqlx::Error> {
    sqlx::query(
        "UPDATE rung_activity SET objects_deleted_at = now()
         WHERE tenant_id = $1 AND revision_id = $2 AND rung = $3",
    )
    .bind(tenant)
    .bind(revision)
    .bind(rung)
    .execute(conn)
    .await
    .map(|_| ())
}

/// (tenant, asset, revision, rung) rows from a cross-tenant function.
type RungRows = Vec<(Uuid, Uuid, Uuid, String)>;

/// Idle on-demand rungs past their asset's demotion period, across tenants.
pub async fn demotion_due(conn: &mut PgConnection) -> Result<RungRows, sqlx::Error> {
    sqlx::query_as("SELECT tenant_id, asset_id, revision_id, rung FROM tessera_demotion_due()")
        .fetch_all(conn)
        .await
}

/// Demoted rungs whose objects can be deleted, across tenants.
pub async fn demoted_objects_due(conn: &mut PgConnection) -> Result<RungRows, sqlx::Error> {
    sqlx::query_as("SELECT tenant_id, asset_id, revision_id, rung FROM tessera_demoted_objects_due()")
        .fetch_all(conn)
        .await
}

/// Rung jobs queued or running, across tenants: (tenant, asset, revision, job).
pub async fn rung_jobs_in_flight(conn: &mut PgConnection) -> Result<Vec<(Uuid, Uuid, Uuid, Uuid)>, sqlx::Error> {
    sqlx::query_as("SELECT tenant_id, asset_id, revision_id, job_id FROM tessera_rung_jobs_in_flight()")
        .fetch_all(conn)
        .await
}
