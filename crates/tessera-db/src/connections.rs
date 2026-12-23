//! Storage connections.

use serde_json::Value;
use sqlx::types::Json;
use sqlx::{FromRow, PgConnection};
use time::OffsetDateTime;
use uuid::Uuid;

#[derive(Debug, Clone, FromRow)]
pub struct ConnectionRow {
    pub id: Uuid,
    pub tenant_id: Uuid,
    pub name: String,
    pub provider: String,
    pub tier: String,
    pub root: String,
    pub options: Json<Value>,
    /// Sealed with the tenant's data key; never leaves the process unsealed.
    pub credentials: Option<Vec<u8>>,
    pub state: String,
    pub verification_id: Option<Uuid>,
    pub capabilities: Option<Json<Value>>,
    pub conformance: Option<Json<Value>>,
    pub last_error: Option<Json<Value>>,
    pub created_at: OffsetDateTime,
    pub updated_at: OffsetDateTime,
    pub verified_at: Option<OffsetDateTime>,
    pub deleted_at: Option<OffsetDateTime>,
    /// OAuth connections: the last token health check (`{"ok": bool, ...}`).
    pub health: Option<Json<Value>>,
    pub health_checked_at: Option<OffsetDateTime>,
    /// Home region (Phase 3 week 30): where its jobs run, its D3 and its shield.
    /// `None`: no regions configured.
    pub region: Option<String>,
    /// Drives and agents: the tenant's own bucket their renditions stream from.
    pub streaming_connection_id: Option<Uuid>,
    /// `customer`: the credentials stay in the customer's account; a VPC pool's workers hold them.
    #[sqlx(default)]
    pub credentials_location: String,
    #[sqlx(default)]
    pub vpc_pool_id: Option<Uuid>,
}

impl ConnectionRow {
    /// Credentials held by the customer's VPC workers, never by Tessera.
    pub fn customer_held(&self) -> bool {
        self.credentials_location == "customer"
    }
}

/// Name a drive's or agent's streaming bucket.
pub async fn set_streaming(conn: &mut PgConnection, tenant: Uuid, id: Uuid, bucket: Uuid) -> Result<Option<ConnectionRow>, sqlx::Error> {
    sqlx::query_as(
        "UPDATE connections SET streaming_connection_id = $3, updated_at = now()
         WHERE tenant_id = $1 AND id = $2 AND deleted_at IS NULL RETURNING *",
    )
    .bind(tenant)
    .bind(id)
    .bind(bucket)
    .fetch_optional(conn)
    .await
}

/// Live connections that stream from bucket `id`.
pub async fn count_streaming_from(conn: &mut PgConnection, tenant: Uuid, id: Uuid) -> Result<i64, sqlx::Error> {
    sqlx::query_scalar("SELECT count(*) FROM connections WHERE tenant_id = $1 AND streaming_connection_id = $2 AND deleted_at IS NULL")
        .bind(tenant)
        .bind(id)
        .fetch_one(conn)
        .await
}

/// Active Drive connections due for their daily token check, across tenants.
pub async fn token_health_due(conn: &mut PgConnection) -> Result<Vec<(Uuid, Uuid)>, sqlx::Error> {
    sqlx::query_as("SELECT tenant_id, id FROM tessera_token_health_due()")
        .fetch_all(conn)
        .await
}

pub async fn set_health(conn: &mut PgConnection, tenant: Uuid, id: Uuid, health: &Value) -> Result<(), sqlx::Error> {
    sqlx::query(
        "UPDATE connections SET health = $3, health_checked_at = now(), updated_at = now()
         WHERE tenant_id = $1 AND id = $2",
    )
    .bind(tenant)
    .bind(id)
    .bind(Json(health))
    .execute(conn)
    .await
    .map(|_| ())
}

pub struct NewConnection<'a> {
    pub id: Uuid,
    pub tenant_id: Uuid,
    pub name: &'a str,
    pub provider: &'a str,
    pub tier: &'a str,
    pub root: &'a str,
    pub options: &'a Value,
    pub credentials: &'a [u8],
    pub verification_id: Uuid,
    pub region: Option<&'a str>,
}

/// Unique index on (tenant, name) among live connections.
pub const NAME_INDEX: &str = "connections_name";

/// Insert a connection in state `verifying`.
pub async fn insert(
    conn: &mut PgConnection,
    c: &NewConnection<'_>,
) -> Result<ConnectionRow, sqlx::Error> {
    sqlx::query_as(
        "INSERT INTO connections
            (id, tenant_id, name, provider, tier, root, options, credentials, state, verification_id, region)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 'verifying', $9, $10)
         RETURNING *",
    )
    .bind(c.id)
    .bind(c.tenant_id)
    .bind(c.name)
    .bind(c.provider)
    .bind(c.tier)
    .bind(c.root)
    .bind(Json(c.options))
    .bind(c.credentials)
    .bind(c.verification_id)
    .bind(c.region)
    .fetch_one(conn)
    .await
}

/// A live (not deleted) connection.
pub async fn get(
    conn: &mut PgConnection,
    tenant: Uuid,
    id: Uuid,
) -> Result<Option<ConnectionRow>, sqlx::Error> {
    sqlx::query_as(
        "SELECT * FROM connections WHERE tenant_id = $1 AND id = $2 AND deleted_at IS NULL",
    )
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
) -> Result<Vec<ConnectionRow>, sqlx::Error> {
    sqlx::query_as(
        "SELECT * FROM connections
         WHERE tenant_id = $1 AND deleted_at IS NULL AND ($2::uuid IS NULL OR id > $2)
         ORDER BY id LIMIT $3",
    )
    .bind(tenant)
    .bind(after)
    .bind(limit)
    .fetch_all(conn)
    .await
}

/// Put a connection back into `verifying` under a new verification run.
pub async fn start_verification(
    conn: &mut PgConnection,
    tenant: Uuid,
    id: Uuid,
    verification_id: Uuid,
) -> Result<Option<ConnectionRow>, sqlx::Error> {
    sqlx::query_as(
        "UPDATE connections SET state = 'verifying', verification_id = $3, updated_at = now()
         WHERE tenant_id = $1 AND id = $2 AND deleted_at IS NULL
         RETURNING *",
    )
    .bind(tenant)
    .bind(id)
    .bind(verification_id)
    .fetch_optional(conn)
    .await
}

pub struct VerificationResult<'a> {
    /// `active` or `failed`.
    pub state: &'a str,
    pub capabilities: Option<&'a Value>,
    pub conformance: Option<&'a Value>,
    pub last_error: Option<&'a Value>,
}

/// Record a verification's result, only if `verification_id` is still the run in
/// charge (a newer verify request supersedes an older run). Returns whether it was.
pub async fn finish_verification(
    conn: &mut PgConnection,
    tenant: Uuid,
    id: Uuid,
    verification_id: Uuid,
    r: &VerificationResult<'_>,
) -> Result<bool, sqlx::Error> {
    let res = sqlx::query(
        "UPDATE connections
         SET state = $4, capabilities = coalesce($5, capabilities), conformance = $6,
             last_error = $7, verified_at = CASE WHEN $4 = 'active' THEN now() ELSE verified_at END,
             updated_at = now()
         WHERE tenant_id = $1 AND id = $2 AND verification_id = $3 AND state = 'verifying'",
    )
    .bind(tenant)
    .bind(id)
    .bind(verification_id)
    .bind(r.state)
    .bind(r.capabilities.map(Json))
    .bind(r.conformance.map(Json))
    .bind(r.last_error.map(Json))
    .execute(conn)
    .await?;
    Ok(res.rows_affected() == 1)
}

/// Live assets that use this connection.
pub async fn count_assets(
    conn: &mut PgConnection,
    tenant: Uuid,
    id: Uuid,
) -> Result<i64, sqlx::Error> {
    sqlx::query_scalar(
        "SELECT count(*) FROM assets
         WHERE tenant_id = $1 AND connection_id = $2 AND deleted_at IS NULL",
    )
    .bind(tenant)
    .bind(id)
    .fetch_one(conn)
    .await
}

/// Soft-delete: the row stays for audit, the sealed credentials are destroyed.
pub async fn soft_delete(
    conn: &mut PgConnection,
    tenant: Uuid,
    id: Uuid,
) -> Result<Option<ConnectionRow>, sqlx::Error> {
    sqlx::query_as(
        "UPDATE connections
         SET state = 'deleted', deleted_at = now(), credentials = NULL, verification_id = NULL,
             updated_at = now()
         WHERE tenant_id = $1 AND id = $2 AND deleted_at IS NULL
         RETURNING *",
    )
    .bind(tenant)
    .bind(id)
    .fetch_optional(conn)
    .await
}

/// Connections left in `verifying` across all tenants (after a restart).
pub async fn to_verify(conn: &mut PgConnection) -> Result<Vec<(Uuid, Uuid)>, sqlx::Error> {
    sqlx::query_as("SELECT tenant_id, id FROM tessera_connections_to_verify()")
        .fetch_all(conn)
        .await
}
