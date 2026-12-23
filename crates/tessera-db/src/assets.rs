//! Assets: one logical video per source file.

use serde_json::Value;
use sqlx::types::Json;
use sqlx::{FromRow, PgConnection};
use time::OffsetDateTime;
use uuid::Uuid;

#[derive(Debug, Clone, FromRow, serde::Serialize, serde::Deserialize)]
pub struct AssetRow {
    pub id: Uuid,
    pub tenant_id: Uuid,
    pub connection_id: Uuid,
    pub source_path: String,
    pub source_version: Option<Json<Value>>,
    pub storage_policy: String,
    pub ladder: Option<Json<Value>>,
    pub metadata: Option<Json<Value>>,
    pub current_revision_id: Option<Uuid>,
    pub created_at: OffsetDateTime,
    pub updated_at: OffsetDateTime,
    pub deleted_at: Option<OffsetDateTime>,
    /// Lazy and archive: demote on-demand rungs idle this many days (NULL: never).
    pub demote_after_days: Option<i32>,
    /// The watch folder that registered this asset, if any.
    pub watch_folder_id: Option<Uuid>,
}

pub struct NewAsset<'a> {
    pub id: Uuid,
    pub tenant_id: Uuid,
    pub connection_id: Uuid,
    pub source_path: &'a str,
    pub storage_policy: &'a str,
    pub ladder: Option<&'a Value>,
}

pub async fn insert(conn: &mut PgConnection, a: &NewAsset<'_>) -> Result<AssetRow, sqlx::Error> {
    sqlx::query_as(
        "INSERT INTO assets (id, tenant_id, connection_id, source_path, storage_policy, ladder)
         VALUES ($1, $2, $3, $4, $5, $6) RETURNING *",
    )
    .bind(a.id)
    .bind(a.tenant_id)
    .bind(a.connection_id)
    .bind(a.source_path)
    .bind(a.storage_policy)
    .bind(a.ladder.map(Json))
    .fetch_one(conn)
    .await
}

pub async fn get(
    conn: &mut PgConnection,
    tenant: Uuid,
    id: Uuid,
) -> Result<Option<AssetRow>, sqlx::Error> {
    sqlx::query_as("SELECT * FROM assets WHERE tenant_id = $1 AND id = $2 AND deleted_at IS NULL")
        .bind(tenant)
        .bind(id)
        .fetch_optional(conn)
        .await
}

pub async fn list(
    conn: &mut PgConnection,
    tenant: Uuid,
    after: Option<Uuid>,
    limit: i64,
) -> Result<Vec<AssetRow>, sqlx::Error> {
    sqlx::query_as(
        "SELECT * FROM assets
         WHERE tenant_id = $1 AND deleted_at IS NULL AND ($2::uuid IS NULL OR id > $2)
         ORDER BY id LIMIT $3",
    )
    .bind(tenant)
    .bind(after)
    .bind(limit)
    .fetch_all(conn)
    .await
}

/// Record what the probe found.
pub async fn set_probe(
    conn: &mut PgConnection,
    tenant: Uuid,
    id: Uuid,
    source_version: &Value,
    metadata: &Value,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "UPDATE assets SET source_version = $3, metadata = $4, updated_at = now()
         WHERE tenant_id = $1 AND id = $2",
    )
    .bind(tenant)
    .bind(id)
    .bind(Json(source_version))
    .bind(Json(metadata))
    .execute(conn)
    .await
    .map(|_| ())
}

pub async fn set_demote_after_days(
    conn: &mut PgConnection,
    tenant: Uuid,
    id: Uuid,
    days: Option<i32>,
) -> Result<(), sqlx::Error> {
    sqlx::query("UPDATE assets SET demote_after_days = $3, updated_at = now() WHERE tenant_id = $1 AND id = $2")
        .bind(tenant)
        .bind(id)
        .bind(days)
        .execute(conn)
        .await
        .map(|_| ())
}

/// Point the asset at a revision (deferred FK: same transaction as the revision).
pub async fn set_current_revision(
    conn: &mut PgConnection,
    tenant: Uuid,
    id: Uuid,
    revision: Uuid,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "UPDATE assets SET current_revision_id = $3, updated_at = now()
         WHERE tenant_id = $1 AND id = $2",
    )
    .bind(tenant)
    .bind(id)
    .bind(revision)
    .execute(conn)
    .await
    .map(|_| ())
}

/// Insert an asset found in storage but missing from D0 (rebuild).
pub async fn insert_recovered(
    conn: &mut PgConnection,
    a: &NewAsset<'_>,
    source_version: &Value,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO assets (id, tenant_id, connection_id, source_path, storage_policy, ladder, source_version)
         VALUES ($1, $2, $3, $4, $5, $6, $7) ON CONFLICT (id) DO NOTHING",
    )
    .bind(a.id)
    .bind(a.tenant_id)
    .bind(a.connection_id)
    .bind(a.source_path)
    .bind(a.storage_policy)
    .bind(a.ladder.map(Json))
    .bind(Json(source_version))
    .execute(conn)
    .await
    .map(|_| ())
}

/// Soft-delete: hidden from the API and the edge at once; rows go later.
pub async fn soft_delete(conn: &mut PgConnection, tenant: Uuid, id: Uuid) -> Result<Option<AssetRow>, sqlx::Error> {
    sqlx::query_as(
        "UPDATE assets SET deleted_at = now(), updated_at = now()
         WHERE tenant_id = $1 AND id = $2 AND deleted_at IS NULL RETURNING *",
    )
    .bind(tenant)
    .bind(id)
    .fetch_optional(conn)
    .await
}

/// Remove the asset's D0 rows (revisions, jobs and playback ids cascade).
pub async fn hard_delete(conn: &mut PgConnection, tenant: Uuid, id: Uuid) -> Result<(), sqlx::Error> {
    sqlx::query("UPDATE assets SET current_revision_id = NULL WHERE tenant_id = $1 AND id = $2")
        .bind(tenant)
        .bind(id)
        .execute(&mut *conn)
        .await?;
    sqlx::query("DELETE FROM assets WHERE tenant_id = $1 AND id = $2")
        .bind(tenant)
        .bind(id)
        .execute(conn)
        .await
        .map(|_| ())
}
