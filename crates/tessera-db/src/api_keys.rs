//! API keys: a public id (`ak_` + 20 hex) and a secret stored only as SHA-256.
//! The secret is 256 random bits, so a fast hash is enough (no password stretching).

use sqlx::{FromRow, PgConnection};
use time::OffsetDateTime;
use uuid::Uuid;

#[derive(Debug, Clone, FromRow)]
pub struct ApiKeyRow {
    pub id: String,
    pub tenant_id: Uuid,
    pub name: String,
    pub created_at: OffsetDateTime,
    pub last_used_at: Option<OffsetDateTime>,
    pub revoked_at: Option<OffsetDateTime>,
}

const COLUMNS: &str = "id, tenant_id, name, created_at, last_used_at, revoked_at";

pub async fn insert(
    conn: &mut PgConnection,
    id: &str,
    tenant: Uuid,
    name: &str,
    secret_sha256: &[u8],
) -> Result<ApiKeyRow, sqlx::Error> {
    sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "INSERT INTO api_keys (id, tenant_id, name, secret_sha256) VALUES ($1, $2, $3, $4)
         RETURNING {COLUMNS}"
    )))
    .bind(id)
    .bind(tenant)
    .bind(name)
    .bind(secret_sha256)
    .fetch_one(conn)
    .await
}

pub async fn list(
    conn: &mut PgConnection,
    tenant: Uuid,
    after: Option<&str>,
    limit: i64,
) -> Result<Vec<ApiKeyRow>, sqlx::Error> {
    sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT {COLUMNS} FROM api_keys
         WHERE tenant_id = $1 AND ($2::text IS NULL OR id > $2)
         ORDER BY id LIMIT $3"
    )))
    .bind(tenant)
    .bind(after)
    .bind(limit)
    .fetch_all(conn)
    .await
}

/// Revoke a key. Returns the row, or `None` if the tenant has no such key.
pub async fn revoke(
    conn: &mut PgConnection,
    tenant: Uuid,
    id: &str,
) -> Result<Option<ApiKeyRow>, sqlx::Error> {
    sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "UPDATE api_keys SET revoked_at = coalesce(revoked_at, now())
         WHERE tenant_id = $1 AND id = $2 RETURNING {COLUMNS}"
    )))
    .bind(tenant)
    .bind(id)
    .fetch_optional(conn)
    .await
}

/// Record use, at most once a minute per key (no write on every request).
pub async fn touch(conn: &mut PgConnection, tenant: Uuid, id: &str) -> Result<(), sqlx::Error> {
    sqlx::query(
        "UPDATE api_keys SET last_used_at = now()
         WHERE tenant_id = $1 AND id = $2
           AND (last_used_at IS NULL OR last_used_at < now() - interval '1 minute')",
    )
    .bind(tenant)
    .bind(id)
    .execute(conn)
    .await
    .map(|_| ())
}

#[derive(Debug, Clone, FromRow)]
pub struct AuthLookup {
    pub tenant_id: Uuid,
    pub secret_sha256: Vec<u8>,
    pub revoked: bool,
    pub tenant_disabled: bool,
}

/// The one query that runs before the tenant is known (SECURITY DEFINER function).
pub async fn auth_lookup(
    conn: &mut PgConnection,
    key_id: &str,
) -> Result<Option<AuthLookup>, sqlx::Error> {
    sqlx::query_as("SELECT * FROM tessera_auth_lookup($1)")
        .bind(key_id)
        .fetch_optional(conn)
        .await
}
