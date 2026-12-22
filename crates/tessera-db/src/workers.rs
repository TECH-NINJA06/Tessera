//! Job workers and their credential grants (Phase 3 week 33: "credential exfiltration attempts from a compromised
//! worker fail").

use sqlx::{FromRow, PgConnection};
use time::OffsetDateTime;
use uuid::Uuid;

#[derive(Debug, Clone, FromRow)]
pub struct WorkerAuth {
    pub id: Uuid,
    pub region: Option<String>,
    pub token_sha256: Vec<u8>,
    pub grant_key_wrapped: Vec<u8>,
    pub key_wrapper: String,
    pub revoked: bool,
}

/// Owner connection.
pub async fn insert(
    conn: &mut PgConnection,
    id: Uuid,
    name: &str,
    region: Option<&str>,
    token_sha256: &[u8],
    grant_key_wrapped: &[u8],
    key_wrapper: &str,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO workers (id, name, region, token_sha256, grant_key_wrapped, key_wrapper)
         VALUES ($1, $2, $3, $4, $5, $6)",
    )
    .bind(id)
    .bind(name)
    .bind(region)
    .bind(token_sha256)
    .bind(grant_key_wrapped)
    .bind(key_wrapper)
    .execute(conn)
    .await
    .map(|_| ())
}

/// Owner connection.
pub async fn revoke(conn: &mut PgConnection, id: Uuid) -> Result<bool, sqlx::Error> {
    let r = sqlx::query("UPDATE workers SET revoked_at = now() WHERE id = $1 AND revoked_at IS NULL")
        .bind(id)
        .execute(conn)
        .await?;
    Ok(r.rows_affected() == 1)
}

/// Owner connection: every worker's wrapped grant key, for master-key rewrapping.
pub async fn all_wrapped(conn: &mut PgConnection) -> Result<Vec<(Uuid, String, Vec<u8>)>, sqlx::Error> {
    sqlx::query_as("SELECT id, key_wrapper, grant_key_wrapped FROM workers ORDER BY id").fetch_all(conn).await
}

/// Owner connection.
pub async fn set_wrapped(conn: &mut PgConnection, id: Uuid, wrapper: &str, wrapped: &[u8]) -> Result<(), sqlx::Error> {
    sqlx::query("UPDATE workers SET key_wrapper = $2, grant_key_wrapped = $3 WHERE id = $1")
        .bind(id)
        .bind(wrapper)
        .bind(wrapped)
        .execute(conn)
        .await
        .map(|_| ())
}

pub async fn lookup(conn: &mut PgConnection, id: Uuid) -> Result<Option<WorkerAuth>, sqlx::Error> {
    sqlx::query_as("SELECT * FROM tessera_worker_lookup($1)").bind(id).fetch_optional(conn).await
}

/// What a grant for a revision may cover, inside the tenant's transaction.
#[derive(Debug, Clone, FromRow)]
pub struct GrantScope {
    pub asset_connection: Uuid,
    pub streaming_connection: Option<Uuid>,
    /// Work in flight: the revision is being built, a rung job or a write-back of it
    /// is running, or it changed within the last hour (retries, after-commit work).
    pub live: bool,
    pub regions_allowed: Vec<String>,
}

pub async fn grant_scope(conn: &mut PgConnection, tenant: Uuid, revision: Uuid) -> Result<Option<GrantScope>, sqlx::Error> {
    sqlx::query_as(
        "SELECT a.connection_id AS asset_connection, c.streaming_connection_id AS streaming_connection,
                (r.state IN ('pending', 'probing', 'fast_start_ready', 'encoding')
                 OR r.updated_at > now() - interval '1 hour'
                 OR EXISTS (SELECT 1 FROM jobs j WHERE j.tenant_id = r.tenant_id AND j.revision_id = r.id
                            AND j.kind IN ('materialize', 'demote') AND j.state IN ('queued', 'running'))
                 OR EXISTS (SELECT 1 FROM writebacks w WHERE w.tenant_id = r.tenant_id AND w.revision_id = r.id
                            AND w.lease_until > now())) AS live,
                t.regions_allowed
         FROM revisions r
         JOIN assets a ON a.id = r.asset_id AND a.tenant_id = r.tenant_id
         JOIN connections c ON c.id = a.connection_id AND c.tenant_id = a.tenant_id
         JOIN tenants t ON t.id = r.tenant_id
         WHERE r.tenant_id = $1 AND r.id = $2",
    )
    .bind(tenant)
    .bind(revision)
    .fetch_optional(conn)
    .await
}

pub async fn record_grant(
    conn: &mut PgConnection,
    id: Uuid,
    tenant: Uuid,
    worker: Uuid,
    revision: Uuid,
    connection: Uuid,
    expires_at: OffsetDateTime,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO credential_grants (id, tenant_id, worker_id, revision_id, connection_id, expires_at)
         VALUES ($1, $2, $3, $4, $5, $6)",
    )
    .bind(id)
    .bind(tenant)
    .bind(worker)
    .bind(revision)
    .bind(connection)
    .bind(expires_at)
    .execute(conn)
    .await
    .map(|_| ())
}

pub async fn grants_issued(conn: &mut PgConnection, tenant: Uuid) -> Result<i64, sqlx::Error> {
    sqlx::query_scalar("SELECT count(*) FROM credential_grants WHERE tenant_id = $1").bind(tenant).fetch_one(conn).await
}
