//! Playback ids and signing keys.

use sqlx::{FromRow, PgConnection};
use time::OffsetDateTime;
use uuid::Uuid;

#[derive(Debug, Clone, FromRow)]
pub struct PlaybackIdRow {
    pub id: String,
    pub tenant_id: Uuid,
    pub asset_id: Uuid,
    pub policy: String,
    pub allowed_origins: Vec<String>,
    pub created_at: OffsetDateTime,
    pub disabled_at: Option<OffsetDateTime>,
    /// Set for a saved clip's playback id: it plays only that clip.
    #[sqlx(default)]
    pub clip_id: Option<Uuid>,
}

pub async fn insert(
    conn: &mut PgConnection,
    id: &str,
    tenant: Uuid,
    asset: Uuid,
    policy: &str,
    allowed_origins: &[String],
) -> Result<PlaybackIdRow, sqlx::Error> {
    sqlx::query_as(
        "INSERT INTO playback_ids (id, tenant_id, asset_id, policy, allowed_origins)
         VALUES ($1, $2, $3, $4, $5) RETURNING *",
    )
    .bind(id)
    .bind(tenant)
    .bind(asset)
    .bind(policy)
    .bind(allowed_origins)
    .fetch_one(conn)
    .await
}

pub async fn get(
    conn: &mut PgConnection,
    tenant: Uuid,
    id: &str,
) -> Result<Option<PlaybackIdRow>, sqlx::Error> {
    sqlx::query_as("SELECT * FROM playback_ids WHERE tenant_id = $1 AND id = $2")
        .bind(tenant)
        .bind(id)
        .fetch_optional(conn)
        .await
}

pub async fn list_for_asset(
    conn: &mut PgConnection,
    tenant: Uuid,
    asset: Uuid,
) -> Result<Vec<PlaybackIdRow>, sqlx::Error> {
    sqlx::query_as(
        "SELECT * FROM playback_ids WHERE tenant_id = $1 AND asset_id = $2 AND disabled_at IS NULL AND clip_id IS NULL
         ORDER BY created_at",
    )
    .bind(tenant)
    .bind(asset)
    .fetch_all(conn)
    .await
}

pub async fn disable(
    conn: &mut PgConnection,
    tenant: Uuid,
    id: &str,
) -> Result<Option<PlaybackIdRow>, sqlx::Error> {
    sqlx::query_as(
        "UPDATE playback_ids SET disabled_at = coalesce(disabled_at, now())
         WHERE tenant_id = $1 AND id = $2 RETURNING *",
    )
    .bind(tenant)
    .bind(id)
    .fetch_optional(conn)
    .await
}

#[derive(Debug, Clone, FromRow)]
pub struct PlaybackLookup {
    pub tenant_id: Uuid,
    pub asset_id: Uuid,
    pub policy: String,
    pub allowed_origins: Vec<String>,
    pub disabled: bool,
    #[sqlx(default)]
    pub clip_id: Option<Uuid>,
}

/// The edge's lookup, before the tenant is known (SECURITY DEFINER function).
pub async fn lookup(conn: &mut PgConnection, id: &str) -> Result<Option<PlaybackLookup>, sqlx::Error> {
    sqlx::query_as("SELECT * FROM tessera_playback_lookup($1)")
        .bind(id)
        .fetch_optional(conn)
        .await
}

#[derive(Debug, Clone, FromRow)]
pub struct SigningKeyRow {
    pub id: String,
    pub tenant_id: Uuid,
    pub public_key: Vec<u8>,
    pub created_at: OffsetDateTime,
    pub revoked_at: Option<OffsetDateTime>,
}

pub async fn insert_signing_key(
    conn: &mut PgConnection,
    id: &str,
    tenant: Uuid,
    public_key: &[u8],
) -> Result<SigningKeyRow, sqlx::Error> {
    sqlx::query_as(
        "INSERT INTO signing_keys (id, tenant_id, public_key) VALUES ($1, $2, $3) RETURNING *",
    )
    .bind(id)
    .bind(tenant)
    .bind(public_key)
    .fetch_one(conn)
    .await
}

pub async fn get_signing_key(
    conn: &mut PgConnection,
    tenant: Uuid,
    id: &str,
) -> Result<Option<SigningKeyRow>, sqlx::Error> {
    sqlx::query_as("SELECT * FROM signing_keys WHERE tenant_id = $1 AND id = $2")
        .bind(tenant)
        .bind(id)
        .fetch_optional(conn)
        .await
}

pub async fn list_signing_keys(
    conn: &mut PgConnection,
    tenant: Uuid,
) -> Result<Vec<SigningKeyRow>, sqlx::Error> {
    sqlx::query_as("SELECT * FROM signing_keys WHERE tenant_id = $1 ORDER BY created_at")
        .bind(tenant)
        .fetch_all(conn)
        .await
}

pub async fn revoke_signing_key(
    conn: &mut PgConnection,
    tenant: Uuid,
    id: &str,
) -> Result<Option<SigningKeyRow>, sqlx::Error> {
    sqlx::query_as(
        "UPDATE signing_keys SET revoked_at = coalesce(revoked_at, now())
         WHERE tenant_id = $1 AND id = $2 RETURNING *",
    )
    .bind(tenant)
    .bind(id)
    .fetch_optional(conn)
    .await
}
