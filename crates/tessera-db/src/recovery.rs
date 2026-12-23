//! D0 rebuild from storage (spec P2: "Tessera's database can be rebuilt from the customer's folders"): the writes `tessera_workflow::recovery`
//! needs beyond the ordinary inserts. Everything is idempotent (a rebuild can be re-run).

use serde_json::Value;
use sqlx::PgConnection;
use sqlx::types::Json;
use time::OffsetDateTime;
use uuid::Uuid;

use crate::playback::PlaybackIdRow;

/// Probe metadata and the demotion period of a rebuilt asset.
pub async fn set_asset_details(
    conn: &mut PgConnection,
    tenant: Uuid,
    asset: Uuid,
    metadata: Option<&Value>,
    demote_after_days: Option<i32>,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "UPDATE assets SET metadata = coalesce($3, metadata), demote_after_days = coalesce($4, demote_after_days), updated_at = now()
         WHERE tenant_id = $1 AND id = $2",
    )
    .bind(tenant)
    .bind(asset)
    .bind(metadata.map(Json))
    .bind(demote_after_days)
    .execute(conn)
    .await
    .map(|_| ())
}

/// The revision's source version and creation time, from its commit record.
pub async fn set_revision_origin(
    conn: &mut PgConnection,
    tenant: Uuid,
    revision: Uuid,
    source_version: &Value,
    created_at: Option<OffsetDateTime>,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "UPDATE revisions SET source_version = $3, created_at = coalesce($4, created_at)
         WHERE tenant_id = $1 AND id = $2",
    )
    .bind(tenant)
    .bind(revision)
    .bind(Json(source_version))
    .bind(created_at)
    .execute(conn)
    .await
    .map(|_| ())
}

/// A playback id found in an asset record; existing ids are left alone.
pub async fn insert_playback_id(conn: &mut PgConnection, tenant: Uuid, p: &PlaybackIdRow) -> Result<bool, sqlx::Error> {
    let r = sqlx::query(
        "INSERT INTO playback_ids (id, tenant_id, asset_id, policy, allowed_origins, created_at, disabled_at)
         VALUES ($1, $2, $3, $4, $5, $6, $7) ON CONFLICT (id) DO NOTHING",
    )
    .bind(&p.id)
    .bind(tenant)
    .bind(p.asset_id)
    .bind(&p.policy)
    .bind(&p.allowed_origins)
    .bind(p.created_at)
    .bind(p.disabled_at)
    .execute(conn)
    .await?;
    Ok(r.rows_affected() == 1)
}

/// Every playback id of an asset, disabled ones included.
pub async fn playback_ids(conn: &mut PgConnection, tenant: Uuid, asset: Uuid) -> Result<Vec<PlaybackIdRow>, sqlx::Error> {
    sqlx::query_as("SELECT * FROM playback_ids WHERE tenant_id = $1 AND asset_id = $2 AND clip_id IS NULL ORDER BY created_at, id")
        .bind(tenant)
        .bind(asset)
        .fetch_all(conn)
        .await
}

/// Serialize writers of one asset's storage record until the transaction ends.
pub async fn lock_asset(conn: &mut PgConnection, asset: Uuid) -> Result<(), sqlx::Error> {
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1::text, 34))")
        .bind(asset)
        .execute(conn)
        .await
        .map(|_| ())
}

/// A streaming copy that is not in the bucket (evicted before D0 was lost): the next
/// play copies it back from the customer's drive or agent.
pub async fn mark_copy_absent(conn: &mut PgConnection, tenant: Uuid, asset: Uuid, revision: Uuid) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO d3_revisions (revision_id, tenant_id, asset_id, evicted_at, purged, evictions)
         VALUES ($3, $1, $2, now(), true, 1)
         ON CONFLICT (revision_id) DO UPDATE SET evicted_at = coalesce(d3_revisions.evicted_at, now()), purged = true
         WHERE d3_revisions.tenant_id = $1",
    )
    .bind(tenant)
    .bind(asset)
    .bind(revision)
    .execute(conn)
    .await
    .map(|_| ())
}
