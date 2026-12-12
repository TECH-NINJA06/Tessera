//! Resumable uploads.

use sqlx::{FromRow, PgConnection};
use time::OffsetDateTime;
use uuid::Uuid;

#[derive(Debug, Clone, FromRow)]
pub struct UploadRow {
    pub id: Uuid,
    pub tenant_id: Uuid,
    pub connection_id: Uuid,
    pub path: String,
    pub filename: String,
    pub size: i64,
    pub offset: i64,
    pub state: String,
    pub create_asset: bool,
    pub asset_id: Option<Uuid>,
    pub created_at: OffsetDateTime,
    pub updated_at: OffsetDateTime,
    pub completed_at: Option<OffsetDateTime>,
    pub expires_at: OffsetDateTime,
}

pub struct NewUpload<'a> {
    pub id: Uuid,
    pub tenant_id: Uuid,
    pub connection_id: Uuid,
    pub path: &'a str,
    pub filename: &'a str,
    pub size: i64,
    pub create_asset: bool,
    pub ttl_hours: i32,
}

pub async fn insert(conn: &mut PgConnection, u: &NewUpload<'_>) -> Result<UploadRow, sqlx::Error> {
    sqlx::query_as(
        "INSERT INTO uploads (id, tenant_id, connection_id, path, filename, size, state, create_asset, expires_at)
         VALUES ($1, $2, $3, $4, $5, $6, 'open', $7, now() + make_interval(hours => $8))
         RETURNING *",
    )
    .bind(u.id)
    .bind(u.tenant_id)
    .bind(u.connection_id)
    .bind(u.path)
    .bind(u.filename)
    .bind(u.size)
    .bind(u.create_asset)
    .bind(u.ttl_hours)
    .fetch_one(conn)
    .await
}

pub async fn get(conn: &mut PgConnection, tenant: Uuid, id: Uuid) -> Result<Option<UploadRow>, sqlx::Error> {
    sqlx::query_as("SELECT * FROM uploads WHERE tenant_id = $1 AND id = $2")
        .bind(tenant)
        .bind(id)
        .fetch_optional(conn)
        .await
}

pub async fn set_offset(conn: &mut PgConnection, tenant: Uuid, id: Uuid, offset: i64) -> Result<(), sqlx::Error> {
    sqlx::query("UPDATE uploads SET \"offset\" = $3, updated_at = now() WHERE tenant_id = $1 AND id = $2")
        .bind(tenant)
        .bind(id)
        .bind(offset)
        .execute(conn)
        .await
        .map(|_| ())
}

pub async fn finish(
    conn: &mut PgConnection,
    tenant: Uuid,
    id: Uuid,
    state: &str,
    asset: Option<Uuid>,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "UPDATE uploads SET state = $3, asset_id = coalesce($4, asset_id), updated_at = now(),
                completed_at = CASE WHEN $3 = 'completed' THEN now() ELSE completed_at END
         WHERE tenant_id = $1 AND id = $2",
    )
    .bind(tenant)
    .bind(id)
    .bind(state)
    .bind(asset)
    .execute(conn)
    .await
    .map(|_| ())
}

/// Open uploads past their expiry, across tenants: (tenant, upload).
pub async fn expired(conn: &mut PgConnection) -> Result<Vec<(Uuid, Uuid)>, sqlx::Error> {
    sqlx::query_as("SELECT tenant_id, id FROM tessera_uploads_expired()")
        .fetch_all(conn)
        .await
}

/// Test and operator helper: move an upload's expiry.
pub async fn set_expiry(
    conn: &mut PgConnection,
    tenant: Uuid,
    id: Uuid,
    expires_at: OffsetDateTime,
) -> Result<(), sqlx::Error> {
    sqlx::query("UPDATE uploads SET expires_at = $3 WHERE tenant_id = $1 AND id = $2")
        .bind(tenant)
        .bind(id)
        .bind(expires_at)
        .execute(conn)
        .await
        .map(|_| ())
}
