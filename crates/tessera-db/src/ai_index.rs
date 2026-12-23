//! The AI index's tenant library table (`ai_library`) and its indexing queue.

use serde_json::Value;
use sqlx::types::Json;
use sqlx::{FromRow, PgConnection};
use time::OffsetDateTime;
use uuid::Uuid;

#[derive(Debug, Clone, FromRow)]
pub struct LibraryRow {
    pub asset_id: Uuid,
    pub tenant_id: Uuid,
    pub title: String,
    pub duration_s: f64,
    pub wanted_revision_id: Uuid,
    pub revision_id: Option<Uuid>,
    pub state: String,
    pub index_version: i32,
    pub connection_id: Option<Uuid>,
    pub index_dir: Option<String>,
    pub index_sha256: Option<String>,
    pub index_bytes: i64,
    pub segments: i32,
    pub models: Json<Value>,
    pub transcript_source: Option<String>,
    pub indexed_minutes: f64,
    pub attempts: i32,
    pub next_attempt_at: OffsetDateTime,
    pub error: Option<Json<Value>>,
    pub warnings: Json<Value>,
    pub indexed_at: Option<OffsetDateTime>,
    pub created_at: OffsetDateTime,
    pub updated_at: OffsetDateTime,
}

const COLUMNS: &str = "asset_id, tenant_id, title, duration_s, wanted_revision_id, revision_id, state, index_version, connection_id, index_dir, index_sha256, index_bytes, segments, models, transcript_source, indexed_minutes, attempts, next_attempt_at, error, warnings, indexed_at, created_at, updated_at";

/// Queue `revision` of an asset for indexing (a new revision, a backfill, a re-index).
pub async fn enqueue(conn: &mut PgConnection, tenant: Uuid, asset: Uuid, revision: Uuid, title: &str, duration_s: f64) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO ai_library (asset_id, tenant_id, title, duration_s, wanted_revision_id) VALUES ($2, $1, $3, $4, $5)
         ON CONFLICT (asset_id) DO UPDATE SET wanted_revision_id = $5, title = $3, duration_s = $4,
             state = CASE WHEN ai_library.state = 'running' THEN 'running' ELSE 'pending' END,
             attempts = 0, next_attempt_at = now(), error = NULL, updated_at = now()
         WHERE ai_library.tenant_id = $1",
    )
    .bind(tenant)
    .bind(asset)
    .bind(title)
    .bind(duration_s.max(0.0))
    .bind(revision)
    .execute(conn)
    .await
    .map(|_| ())
}

/// Claim due index jobs across tenants: (tenant, asset, revision).
pub async fn claim(conn: &mut PgConnection, limit: i32, lease_s: i32, asset: Option<Uuid>) -> Result<Vec<(Uuid, Uuid, Uuid)>, sqlx::Error> {
    sqlx::query_as("SELECT tenant_id, asset_id, revision_id FROM tessera_ai_index_claim($1, $2, $3)")
        .bind(limit)
        .bind(lease_s)
        .bind(asset)
        .fetch_all(conn)
        .await
}

pub async fn get(conn: &mut PgConnection, tenant: Uuid, asset: Uuid) -> Result<Option<LibraryRow>, sqlx::Error> {
    sqlx::query_as(sqlx::AssertSqlSafe(format!("SELECT {COLUMNS} FROM ai_library WHERE tenant_id = $1 AND asset_id = $2")))
        .bind(tenant)
        .bind(asset)
        .fetch_optional(conn)
        .await
}

/// The tenant's library, by asset id, after `after`.
pub async fn list(conn: &mut PgConnection, tenant: Uuid, after: Option<Uuid>, limit: i64) -> Result<Vec<LibraryRow>, sqlx::Error> {
    sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT {COLUMNS} FROM ai_library l WHERE tenant_id = $1 AND ($2::uuid IS NULL OR asset_id > $2)
           AND EXISTS (SELECT 1 FROM assets a WHERE a.id = l.asset_id AND a.deleted_at IS NULL)
         ORDER BY asset_id LIMIT $3"
    )))
    .bind(tenant)
    .bind(after)
    .bind(limit)
    .fetch_all(conn)
    .await
}

/// Ready rows search reads: live assets, optionally only `assets`, created in `[from, to)`.
pub async fn searchable(
    conn: &mut PgConnection,
    tenant: Uuid,
    assets: Option<&[Uuid]>,
    from: Option<OffsetDateTime>,
    to: Option<OffsetDateTime>,
    limit: i64,
) -> Result<Vec<LibraryRow>, sqlx::Error> {
    sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT {COLUMNS} FROM ai_library l WHERE tenant_id = $1 AND revision_id IS NOT NULL AND index_dir IS NOT NULL
           AND ($2::uuid[] IS NULL OR asset_id = ANY($2))
           AND EXISTS (SELECT 1 FROM assets a WHERE a.id = l.asset_id AND a.deleted_at IS NULL
                         AND ($3::timestamptz IS NULL OR a.created_at >= $3) AND ($4::timestamptz IS NULL OR a.created_at < $4))
         ORDER BY indexed_at DESC NULLS LAST, asset_id LIMIT $5"
    )))
    .bind(tenant)
    .bind(assets)
    .bind(from)
    .bind(to)
    .bind(limit)
    .fetch_all(conn)
    .await
}

/// A finished index: where its files are and what built it.
pub struct Written<'a> {
    pub revision: Uuid,
    pub index_version: i32,
    pub connection: Uuid,
    pub index_dir: &'a str,
    pub sha256: &'a str,
    pub bytes: i64,
    pub segments: i32,
    pub models: &'a Value,
    pub transcript_source: &'a str,
    pub minutes: f64,
    pub warnings: &'a Value,
}

/// Point the row at a new index; stays queued if a newer revision was asked for meanwhile.
pub async fn ready(conn: &mut PgConnection, tenant: Uuid, asset: Uuid, w: &Written<'_>) -> Result<(), sqlx::Error> {
    sqlx::query(
        "UPDATE ai_library SET revision_id = $3, index_version = $4, connection_id = $5, index_dir = $6, index_sha256 = $7,
             index_bytes = $8, segments = $9, models = $10, transcript_source = $11, indexed_minutes = indexed_minutes + $12,
             warnings = $13, error = NULL, lease_until = NULL, indexed_at = now(), updated_at = now(),
             state = CASE WHEN wanted_revision_id = $3 THEN 'ready' ELSE 'pending' END, attempts = 0
         WHERE tenant_id = $1 AND asset_id = $2",
    )
    .bind(tenant)
    .bind(asset)
    .bind(w.revision)
    .bind(w.index_version)
    .bind(w.connection)
    .bind(w.index_dir)
    .bind(w.sha256)
    .bind(w.bytes)
    .bind(w.segments)
    .bind(Json(w.models))
    .bind(w.transcript_source)
    .bind(w.minutes)
    .bind(Json(w.warnings))
    .execute(conn)
    .await
    .map(|_| ())
}

/// Retry in `after_s` seconds, or give up (`failed`) when `give_up`. A ready index stays readable either way.
pub async fn retry_later(conn: &mut PgConnection, tenant: Uuid, asset: Uuid, error: &Value, after_s: i32, give_up: bool) -> Result<(), sqlx::Error> {
    sqlx::query(
        "UPDATE ai_library SET state = CASE WHEN $5 THEN 'failed' ELSE 'pending' END, error = $3, lease_until = NULL,
             next_attempt_at = now() + make_interval(secs => $4), updated_at = now()
         WHERE tenant_id = $1 AND asset_id = $2",
    )
    .bind(tenant)
    .bind(asset)
    .bind(Json(error))
    .bind(after_s)
    .bind(give_up)
    .execute(conn)
    .await
    .map(|_| ())
}

/// Committed assets a backfill should queue: (asset, current revision, source path, duration). Not yet indexed for
/// their current revision, failed, or (`force`) every one, e.g. after a model change.
pub async fn backfill_candidates(
    conn: &mut PgConnection,
    tenant: Uuid,
    assets: Option<&[Uuid]>,
    force: bool,
    limit: i64,
) -> Result<Vec<(Uuid, Uuid, String, f64)>, sqlx::Error> {
    sqlx::query_as(
        "SELECT a.id, r.id, a.source_path, COALESCE((a.metadata->>'duration_s')::float8, 0)
         FROM assets a JOIN revisions r ON r.id = a.current_revision_id
         LEFT JOIN ai_library l ON l.asset_id = a.id
         WHERE a.tenant_id = $1 AND a.deleted_at IS NULL AND r.state = 'committed'
           AND ($2::uuid[] IS NULL OR a.id = ANY($2))
           AND r.ladder_spec->>'ai_index' IS DISTINCT FROM 'false'
           AND ($3 OR l.asset_id IS NULL OR l.wanted_revision_id IS DISTINCT FROM r.id OR l.state = 'failed')
           AND (l.state IS DISTINCT FROM 'running')
         ORDER BY a.id LIMIT $4",
    )
    .bind(tenant)
    .bind(assets)
    .bind(force)
    .bind(limit)
    .fetch_all(conn)
    .await
}
