//! Phase 5 DRM content keys (sealed with the tenant's data key; never in the customer's bucket).

use serde_json::Value;
use sqlx::types::Json;
use sqlx::{FromRow, PgConnection};
use uuid::Uuid;

#[derive(Debug, Clone, FromRow)]
pub struct KeyRow {
    pub tenant_id: Uuid,
    pub asset_id: Uuid,
    pub kid: Uuid,
    pub sealed_key: Vec<u8>,
    pub iv: Vec<u8>,
    pub provider: String,
    pub systems: Vec<String>,
    pub signals: Json<Value>,
}

pub struct NewKey<'a> {
    pub tenant_id: Uuid,
    pub asset_id: Uuid,
    pub kid: Uuid,
    pub sealed_key: &'a [u8],
    pub iv: &'a [u8],
    pub provider: &'a str,
    pub systems: &'a [String],
    pub signals: &'a Value,
}

pub async fn insert(conn: &mut PgConnection, k: &NewKey<'_>) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO drm_keys (tenant_id, asset_id, kid, sealed_key, iv, provider, systems, signals) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
    )
    .bind(k.tenant_id)
    .bind(k.asset_id)
    .bind(k.kid)
    .bind(k.sealed_key)
    .bind(k.iv)
    .bind(k.provider)
    .bind(k.systems)
    .bind(Json(k.signals))
    .execute(conn)
    .await
    .map(|_| ())
}

/// The asset's key.
pub async fn get(conn: &mut PgConnection, tenant: Uuid, asset: Uuid) -> Result<Option<KeyRow>, sqlx::Error> {
    sqlx::query_as("SELECT tenant_id, asset_id, kid, sealed_key, iv, provider, systems, signals FROM drm_keys WHERE tenant_id = $1 AND asset_id = $2")
        .bind(tenant)
        .bind(asset)
        .fetch_optional(conn)
        .await
}

/// Data-key rotation: every sealed key of the tenant, locked.
pub async fn sealed(conn: &mut PgConnection, tenant: Uuid) -> Result<Vec<(Uuid, Uuid, Vec<u8>)>, sqlx::Error> {
    sqlx::query_as("SELECT asset_id, kid, sealed_key FROM drm_keys WHERE tenant_id = $1 FOR UPDATE")
        .bind(tenant)
        .fetch_all(conn)
        .await
}

pub async fn set_sealed(conn: &mut PgConnection, tenant: Uuid, asset: Uuid, sealed: &[u8]) -> Result<(), sqlx::Error> {
    sqlx::query("UPDATE drm_keys SET sealed_key = $3 WHERE tenant_id = $1 AND asset_id = $2")
        .bind(tenant)
        .bind(asset)
        .bind(sealed)
        .execute(conn)
        .await
        .map(|_| ())
}
