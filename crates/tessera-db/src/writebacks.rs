//! Write-back of Tier C outputs (Phase 3 week 28; spec: "write-back of outputs"):
//! after a revision commits in D3, its files are copied to the customer's folder
//! through the agent, so the customer's storage holds the canonical copy. One row
//! per revision; retried with backoff while the agent is offline.

use serde_json::Value;
use sqlx::types::Json;
use sqlx::{FromRow, PgConnection};
use time::OffsetDateTime;
use uuid::Uuid;

#[derive(Debug, Clone, FromRow)]
pub struct Writeback {
    pub revision_id: Uuid,
    pub tenant_id: Uuid,
    pub asset_id: Uuid,
    pub connection_id: Uuid,
    pub generation: i64,
    pub done_generation: Option<i64>,
    pub state: String,
    pub attempts: i32,
    pub next_attempt_at: OffsetDateTime,
    pub files: i32,
    pub files_skipped: i32,
    pub bytes: i64,
    pub last_error: Option<Json<Value>>,
    pub created_at: OffsetDateTime,
    pub updated_at: OffsetDateTime,
    pub completed_at: Option<OffsetDateTime>,
}

const COLUMNS: &str = "revision_id, tenant_id, asset_id, connection_id, generation, done_generation, state, attempts, next_attempt_at, files, files_skipped, bytes, last_error, created_at, updated_at, completed_at";

/// A claimed write-back: (tenant, revision, asset, connection, generation).
pub type Claim = (Uuid, Uuid, Uuid, Uuid, i64);

/// Queue (or re-queue) the copy of `generation` of a revision.
pub async fn enqueue(conn: &mut PgConnection, tenant: Uuid, asset: Uuid, revision: Uuid, connection: Uuid, generation: i64) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO writebacks (revision_id, tenant_id, asset_id, connection_id, generation) VALUES ($3, $1, $2, $4, $5)
         ON CONFLICT (revision_id) DO UPDATE SET generation = GREATEST(writebacks.generation, $5),
             state = CASE WHEN writebacks.state = 'running' THEN 'running' ELSE 'pending' END,
             attempts = 0, next_attempt_at = now(), updated_at = now()
         WHERE writebacks.tenant_id = $1",
    )
    .bind(tenant)
    .bind(asset)
    .bind(revision)
    .bind(connection)
    .bind(generation)
    .execute(conn)
    .await
    .map(|_| ())
}

/// Claim due write-backs across tenants (only `revision` when given).
pub async fn claim(conn: &mut PgConnection, limit: i32, lease_s: i32, revision: Option<Uuid>) -> Result<Vec<Claim>, sqlx::Error> {
    sqlx::query_as("SELECT tenant_id, revision_id, asset_id, connection_id, generation FROM tessera_writeback_claim($1, $2, $3)")
        .bind(limit)
        .bind(lease_s)
        .bind(revision)
        .fetch_all(conn)
        .await
}

/// Extend a running copy's lease; false when it should stop (the asset was deleted).
pub async fn renew(conn: &mut PgConnection, tenant: Uuid, revision: Uuid, lease_s: i32) -> Result<bool, sqlx::Error> {
    let r = sqlx::query(
        "UPDATE writebacks w SET lease_until = now() + make_interval(secs => $3), updated_at = now()
         FROM assets a
         WHERE w.tenant_id = $1 AND w.revision_id = $2 AND a.id = w.asset_id AND a.deleted_at IS NULL",
    )
    .bind(tenant)
    .bind(revision)
    .bind(lease_s)
    .execute(conn)
    .await?;
    Ok(r.rows_affected() == 1)
}

/// The copy of `generation` is complete; a newer generation queued meanwhile stays pending.
pub async fn done(conn: &mut PgConnection, tenant: Uuid, revision: Uuid, generation: i64, files: i32, skipped: i32, bytes: i64) -> Result<(), sqlx::Error> {
    sqlx::query(
        "UPDATE writebacks SET done_generation = $3, files = $4, files_skipped = $5, bytes = $6, last_error = NULL,
             state = CASE WHEN generation > $3 THEN 'pending' ELSE 'done' END,
             attempts = CASE WHEN generation > $3 THEN 0 ELSE attempts END,
             next_attempt_at = now(), lease_until = NULL, completed_at = now(), updated_at = now()
         WHERE tenant_id = $1 AND revision_id = $2",
    )
    .bind(tenant)
    .bind(revision)
    .bind(generation)
    .bind(files)
    .bind(skipped)
    .bind(bytes)
    .execute(conn)
    .await
    .map(|_| ())
}

/// Not done: try again after `retry_after_s`, or give up (`failed`).
pub async fn retry_later(conn: &mut PgConnection, tenant: Uuid, revision: Uuid, error: &Value, retry_after_s: i64, give_up: bool) -> Result<(), sqlx::Error> {
    sqlx::query(
        "UPDATE writebacks SET state = CASE WHEN $5 THEN 'failed' ELSE 'pending' END, last_error = $3,
             next_attempt_at = now() + make_interval(secs => $4), lease_until = NULL, updated_at = now()
         WHERE tenant_id = $1 AND revision_id = $2",
    )
    .bind(tenant)
    .bind(revision)
    .bind(Json(error))
    .bind(retry_after_s as f64)
    .bind(give_up)
    .execute(conn)
    .await
    .map(|_| ())
}

pub async fn get(conn: &mut PgConnection, tenant: Uuid, revision: Uuid) -> Result<Option<Writeback>, sqlx::Error> {
    sqlx::query_as(sqlx::AssertSqlSafe(format!("SELECT {COLUMNS} FROM writebacks WHERE tenant_id = $1 AND revision_id = $2")))
        .bind(tenant)
        .bind(revision)
        .fetch_optional(conn)
        .await
}

pub async fn list_for_asset(conn: &mut PgConnection, tenant: Uuid, asset: Uuid) -> Result<Vec<Writeback>, sqlx::Error> {
    sqlx::query_as(sqlx::AssertSqlSafe(format!("SELECT {COLUMNS} FROM writebacks WHERE tenant_id = $1 AND asset_id = $2")))
        .bind(tenant)
        .bind(asset)
        .fetch_all(conn)
        .await
}

/// Per connection: (connection, state, count).
pub async fn counts(conn: &mut PgConnection, tenant: Uuid, connections: &[Uuid]) -> Result<Vec<(Uuid, String, i64)>, sqlx::Error> {
    sqlx::query_as(
        "SELECT connection_id, state, count(*) FROM writebacks WHERE tenant_id = $1 AND connection_id = ANY($2)
         GROUP BY connection_id, state",
    )
    .bind(tenant)
    .bind(connections)
    .fetch_all(conn)
    .await
}
