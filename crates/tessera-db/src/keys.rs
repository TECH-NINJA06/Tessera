//! Key rotation (Phase 3 week 33: "KMS key rotation"): tenants' wrapped data keys
//! and the values sealed with them.

use sqlx::PgConnection;
use uuid::Uuid;

/// Owner connection: every tenant's (id, wrapper id, wrapped DEK).
pub async fn all_wrapped(conn: &mut PgConnection) -> Result<Vec<(Uuid, String, Vec<u8>)>, sqlx::Error> {
    sqlx::query_as("SELECT id, dek_wrapper, wrapped_dek FROM tenants ORDER BY id").fetch_all(conn).await
}

/// Replace a tenant's wrapped DEK. With `expect`, only if it is still that wrapper
/// (a concurrent rewrap or rotation wins).
pub async fn set_wrapped(conn: &mut PgConnection, tenant: Uuid, wrapper: &str, wrapped: &[u8], expect: Option<&str>) -> Result<bool, sqlx::Error> {
    let r = sqlx::query(
        "UPDATE tenants SET dek_wrapper = $2, wrapped_dek = $3 WHERE id = $1 AND ($4::text IS NULL OR dek_wrapper = $4)",
    )
    .bind(tenant)
    .bind(wrapper)
    .bind(wrapped)
    .bind(expect)
    .execute(conn)
    .await?;
    Ok(r.rows_affected() == 1)
}

/// The tenant's wrapped DEK, locked for a rotation: (wrapper id, wrapped).
pub async fn lock_tenant(conn: &mut PgConnection, tenant: Uuid) -> Result<Option<(String, Vec<u8>)>, sqlx::Error> {
    sqlx::query_as("SELECT dek_wrapper, wrapped_dek FROM tenants WHERE id = $1 FOR UPDATE")
        .bind(tenant)
        .fetch_optional(conn)
        .await
}

pub async fn sealed_connections(conn: &mut PgConnection, tenant: Uuid) -> Result<Vec<(Uuid, Vec<u8>)>, sqlx::Error> {
    sqlx::query_as("SELECT id, credentials FROM connections WHERE tenant_id = $1 AND credentials IS NOT NULL FOR UPDATE")
        .bind(tenant)
        .fetch_all(conn)
        .await
}

pub async fn set_connection_credentials(conn: &mut PgConnection, tenant: Uuid, id: Uuid, sealed: &[u8]) -> Result<(), sqlx::Error> {
    sqlx::query("UPDATE connections SET credentials = $3 WHERE tenant_id = $1 AND id = $2")
        .bind(tenant)
        .bind(id)
        .bind(sealed)
        .execute(conn)
        .await
        .map(|_| ())
}

pub async fn sealed_cdn_keys(conn: &mut PgConnection, tenant: Uuid) -> Result<Vec<(String, Vec<u8>)>, sqlx::Error> {
    sqlx::query_as("SELECT kid, sealed_key FROM cdn_keys WHERE tenant_id = $1 FOR UPDATE")
        .bind(tenant)
        .fetch_all(conn)
        .await
}

pub async fn set_cdn_key(conn: &mut PgConnection, tenant: Uuid, kid: &str, sealed: &[u8]) -> Result<(), sqlx::Error> {
    sqlx::query("UPDATE cdn_keys SET sealed_key = $3 WHERE tenant_id = $1 AND kid = $2")
        .bind(tenant)
        .bind(kid)
        .bind(sealed)
        .execute(conn)
        .await
        .map(|_| ())
}
