//! Saved clips (Phase 4): a pinned revision's time window, played through its own playback id.

use sqlx::types::Json;
use sqlx::{FromRow, PgConnection};
use serde_json::Value;
use time::OffsetDateTime;
use uuid::Uuid;

#[derive(Debug, Clone, FromRow)]
pub struct ClipRow {
    pub id: Uuid,
    pub tenant_id: Uuid,
    pub asset_id: Uuid,
    pub revision_id: Uuid,
    pub title: Option<String>,
    pub requested_start_s: f64,
    pub requested_end_s: f64,
    pub start_s: f64,
    pub end_s: f64,
    pub segments: i32,
    pub source: Json<Value>,
    pub created_by: String,
    pub created_at: OffsetDateTime,
    /// Phase 5: the live stream a live clip was cut from.
    pub live_stream_id: Option<Uuid>,
    /// Phase 5: a live clip's trimmed segment table (`tessera_packager::manifest::Index`), served instead of index.json.
    pub segment_index: Option<Json<Value>>,
    /// Retention deleted the pinned revision (reads only).
    #[sqlx(default)]
    pub revision_purged: bool,
}

pub struct NewClip<'a> {
    pub id: Uuid,
    pub tenant_id: Uuid,
    pub asset_id: Uuid,
    pub revision_id: Uuid,
    pub title: Option<&'a str>,
    pub requested: (f64, f64),
    pub snapped: (f64, f64),
    pub segments: i32,
    pub source: &'a Value,
    pub created_by: &'a str,
    pub live_stream_id: Option<Uuid>,
    pub segment_index: Option<&'a Value>,
}

pub async fn insert(conn: &mut PgConnection, c: &NewClip<'_>) -> Result<ClipRow, sqlx::Error> {
    sqlx::query_as(
        "INSERT INTO clips (id, tenant_id, asset_id, revision_id, title, requested_start_s, requested_end_s, start_s, end_s, segments, source, created_by, live_stream_id, segment_index)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14) RETURNING *",
    )
    .bind(c.id)
    .bind(c.tenant_id)
    .bind(c.asset_id)
    .bind(c.revision_id)
    .bind(c.title)
    .bind(c.requested.0)
    .bind(c.requested.1)
    .bind(c.snapped.0)
    .bind(c.snapped.1)
    .bind(c.segments)
    .bind(Json(c.source))
    .bind(c.created_by)
    .bind(c.live_stream_id)
    .bind(c.segment_index.map(Json))
    .fetch_one(conn)
    .await
}

/// A clip whose parent asset is not deleted.
pub async fn get(conn: &mut PgConnection, tenant: Uuid, id: Uuid) -> Result<Option<ClipRow>, sqlx::Error> {
    sqlx::query_as(
        "SELECT c.*, r.purged_at IS NOT NULL AS revision_purged
         FROM clips c JOIN assets a ON a.id = c.asset_id JOIN revisions r ON r.id = c.revision_id
         WHERE c.tenant_id = $1 AND c.id = $2 AND a.deleted_at IS NULL",
    )
    .bind(tenant)
    .bind(id)
    .fetch_optional(conn)
    .await
}

/// Clips by id (creation order), optionally of one asset; deleted assets' clips are gone.
pub async fn list(conn: &mut PgConnection, tenant: Uuid, asset: Option<Uuid>, after: Option<Uuid>, limit: i64) -> Result<Vec<ClipRow>, sqlx::Error> {
    sqlx::query_as(
        "SELECT c.*, r.purged_at IS NOT NULL AS revision_purged
         FROM clips c JOIN assets a ON a.id = c.asset_id JOIN revisions r ON r.id = c.revision_id
         WHERE c.tenant_id = $1 AND a.deleted_at IS NULL AND ($2::uuid IS NULL OR c.asset_id = $2) AND ($3::uuid IS NULL OR c.id > $3)
         ORDER BY c.id LIMIT $4",
    )
    .bind(tenant)
    .bind(asset)
    .bind(after)
    .bind(limit)
    .fetch_all(conn)
    .await
}

/// Phase 5: clips cut from a live stream, by id; deleted recordings' clips are gone.
pub async fn list_live(conn: &mut PgConnection, tenant: Uuid, stream: Uuid, after: Option<Uuid>, limit: i64) -> Result<Vec<ClipRow>, sqlx::Error> {
    sqlx::query_as(
        "SELECT c.*, r.purged_at IS NOT NULL AS revision_purged
         FROM clips c JOIN assets a ON a.id = c.asset_id JOIN revisions r ON r.id = c.revision_id
         WHERE c.tenant_id = $1 AND c.live_stream_id = $2 AND a.deleted_at IS NULL AND ($3::uuid IS NULL OR c.id > $3)
         ORDER BY c.id LIMIT $4",
    )
    .bind(tenant)
    .bind(stream)
    .bind(after)
    .bind(limit)
    .fetch_all(conn)
    .await
}

/// Delete a clip; its playback ids go with it.
pub async fn delete(conn: &mut PgConnection, tenant: Uuid, id: Uuid) -> Result<Option<ClipRow>, sqlx::Error> {
    sqlx::query_as("DELETE FROM clips WHERE tenant_id = $1 AND id = $2 RETURNING *")
        .bind(tenant)
        .bind(id)
        .fetch_optional(conn)
        .await
}

/// The clip's playback ids (one, unless more were added).
pub async fn playback_ids(conn: &mut PgConnection, tenant: Uuid, clip: Uuid) -> Result<Vec<crate::playback::PlaybackIdRow>, sqlx::Error> {
    sqlx::query_as("SELECT * FROM playback_ids WHERE tenant_id = $1 AND clip_id = $2 ORDER BY created_at, id")
        .bind(tenant)
        .bind(clip)
        .fetch_all(conn)
        .await
}

/// Insert a playback id that plays only `clip`.
pub async fn insert_playback_id(
    conn: &mut PgConnection,
    id: &str,
    tenant: Uuid,
    asset: Uuid,
    clip: Uuid,
    policy: &str,
    allowed_origins: &[String],
) -> Result<crate::playback::PlaybackIdRow, sqlx::Error> {
    sqlx::query_as(
        "INSERT INTO playback_ids (id, tenant_id, asset_id, policy, allowed_origins, clip_id)
         VALUES ($1, $2, $3, $4, $5, $6) RETURNING *",
    )
    .bind(id)
    .bind(tenant)
    .bind(asset)
    .bind(policy)
    .bind(allowed_origins)
    .bind(clip)
    .fetch_one(conn)
    .await
}
