//! Customer-VPC worker pools, their client certificates and the certificate authority (Phase 4).

use sqlx::{FromRow, PgConnection};
use time::OffsetDateTime;
use uuid::Uuid;

#[derive(Debug, Clone, FromRow)]
pub struct PoolRow {
    pub id: Uuid,
    pub tenant_id: Uuid,
    pub name: String,
    pub region: Option<String>,
    pub created_at: OffsetDateTime,
    pub revoked_at: Option<OffsetDateTime>,
    pub last_seen_at: Option<OffsetDateTime>,
}

#[derive(Debug, Clone, FromRow)]
pub struct CertRow {
    pub id: Uuid,
    pub pool_id: Uuid,
    pub tenant_id: Uuid,
    pub fingerprint: Vec<u8>,
    pub not_after: OffsetDateTime,
    pub created_at: OffsetDateTime,
    pub revoked_at: Option<OffsetDateTime>,
}

/// What the gateway learns from a client certificate's fingerprint.
#[derive(Debug, Clone, FromRow, PartialEq, Eq)]
pub struct CertAuth {
    pub cert_id: Uuid,
    pub pool_id: Uuid,
    pub tenant_id: Uuid,
    pub pool_name: String,
    pub not_after: OffsetDateTime,
    pub cert_revoked: bool,
    pub pool_revoked: bool,
}

impl CertAuth {
    /// Why this certificate may not open a job channel now, if it may not.
    pub fn refusal(&self, now: OffsetDateTime) -> Option<&'static str> {
        if self.pool_revoked {
            Some("vpc.pool_revoked")
        } else if self.cert_revoked {
            Some("vpc.cert_revoked")
        } else if self.not_after <= now {
            Some("vpc.cert_expired")
        } else {
            None
        }
    }
}

/// Owner connection.
pub async fn insert_pool(conn: &mut PgConnection, id: Uuid, tenant: Uuid, name: &str, region: Option<&str>) -> Result<PoolRow, sqlx::Error> {
    sqlx::query_as("INSERT INTO vpc_pools (id, tenant_id, name, region) VALUES ($1, $2, $3, $4) RETURNING *")
        .bind(id)
        .bind(tenant)
        .bind(name)
        .bind(region)
        .fetch_one(conn)
        .await
}

/// Owner connection.
pub async fn insert_cert(conn: &mut PgConnection, id: Uuid, pool: &PoolRow, fingerprint: &[u8], not_after: OffsetDateTime) -> Result<CertRow, sqlx::Error> {
    sqlx::query_as("INSERT INTO vpc_pool_certs (id, pool_id, tenant_id, fingerprint, not_after) VALUES ($1, $2, $3, $4, $5) RETURNING *")
        .bind(id)
        .bind(pool.id)
        .bind(pool.tenant_id)
        .bind(fingerprint)
        .bind(not_after)
        .fetch_one(conn)
        .await
}

/// Owner connection: any tenant's pool.
pub async fn pool_by_id(conn: &mut PgConnection, id: Uuid) -> Result<Option<PoolRow>, sqlx::Error> {
    sqlx::query_as("SELECT * FROM vpc_pools WHERE id = $1").bind(id).fetch_optional(conn).await
}

/// Owner connection: revoke a pool; every certificate of it stops working.
pub async fn revoke_pool(conn: &mut PgConnection, id: Uuid) -> Result<bool, sqlx::Error> {
    let r = sqlx::query("UPDATE vpc_pools SET revoked_at = now() WHERE id = $1 AND revoked_at IS NULL").bind(id).execute(conn).await?;
    Ok(r.rows_affected() == 1)
}

/// Owner connection: revoke one certificate (rotation: the previous one, once workers moved on).
pub async fn revoke_cert(conn: &mut PgConnection, id: Uuid) -> Result<bool, sqlx::Error> {
    let r = sqlx::query("UPDATE vpc_pool_certs SET revoked_at = now() WHERE id = $1 AND revoked_at IS NULL").bind(id).execute(conn).await?;
    Ok(r.rows_affected() == 1)
}

/// Owner connection: revoke a pool's certificates except `keep`.
pub async fn revoke_certs_except(conn: &mut PgConnection, pool: Uuid, keep: Uuid) -> Result<u64, sqlx::Error> {
    let r = sqlx::query("UPDATE vpc_pool_certs SET revoked_at = now() WHERE pool_id = $1 AND id <> $2 AND revoked_at IS NULL")
        .bind(pool)
        .bind(keep)
        .execute(conn)
        .await?;
    Ok(r.rows_affected())
}

/// The gateway's handshake lookup (any connection; SECURITY DEFINER).
pub async fn lookup_cert(conn: &mut PgConnection, fingerprint: &[u8]) -> Result<Option<CertAuth>, sqlx::Error> {
    sqlx::query_as("SELECT * FROM tessera_vpc_cert_lookup($1)").bind(fingerprint).fetch_optional(conn).await
}

/// Tenant transaction.
pub async fn list_pools(conn: &mut PgConnection, tenant: Uuid) -> Result<Vec<PoolRow>, sqlx::Error> {
    sqlx::query_as("SELECT * FROM vpc_pools WHERE tenant_id = $1 ORDER BY created_at, id").bind(tenant).fetch_all(conn).await
}

/// Tenant transaction.
pub async fn get_pool(conn: &mut PgConnection, tenant: Uuid, id: Uuid) -> Result<Option<PoolRow>, sqlx::Error> {
    sqlx::query_as("SELECT * FROM vpc_pools WHERE tenant_id = $1 AND id = $2").bind(tenant).bind(id).fetch_optional(conn).await
}

/// Tenant transaction.
pub async fn list_certs(conn: &mut PgConnection, tenant: Uuid) -> Result<Vec<CertRow>, sqlx::Error> {
    sqlx::query_as("SELECT * FROM vpc_pool_certs WHERE tenant_id = $1 ORDER BY created_at, id").bind(tenant).fetch_all(conn).await
}

/// Tenant transaction: a worker of the pool was connected.
pub async fn touch_pool(conn: &mut PgConnection, tenant: Uuid, id: Uuid) -> Result<(), sqlx::Error> {
    sqlx::query("UPDATE vpc_pools SET last_seen_at = now() WHERE tenant_id = $1 AND id = $2")
        .bind(tenant)
        .bind(id)
        .execute(conn)
        .await
        .map(|_| ())
}

/// Tenant transaction: make a just-inserted connection customer-held (no credentials in D0).
pub async fn set_customer_held(conn: &mut PgConnection, tenant: Uuid, id: Uuid, pool: Uuid) -> Result<Option<crate::connections::ConnectionRow>, sqlx::Error> {
    sqlx::query_as(
        "UPDATE connections SET credentials = NULL, credentials_location = 'customer', vpc_pool_id = $3, updated_at = now()
         WHERE tenant_id = $1 AND id = $2 RETURNING *",
    )
    .bind(tenant)
    .bind(id)
    .bind(pool)
    .fetch_optional(conn)
    .await
}

#[derive(Debug, Clone, FromRow)]
pub struct CaRow {
    pub cert_pem: String,
    pub key_sealed: Vec<u8>,
    pub dek_wrapped: Vec<u8>,
    pub key_wrapper: String,
}

/// Owner connection.
pub async fn get_ca(conn: &mut PgConnection) -> Result<Option<CaRow>, sqlx::Error> {
    sqlx::query_as("SELECT cert_pem, key_sealed, dek_wrapped, key_wrapper FROM vpc_ca WHERE id = 1").fetch_optional(conn).await
}

/// Owner connection: store the CA unless one exists; returns the one in force.
pub async fn put_ca(conn: &mut PgConnection, ca: &CaRow) -> Result<CaRow, sqlx::Error> {
    sqlx::query("INSERT INTO vpc_ca (id, cert_pem, key_sealed, dek_wrapped, key_wrapper) VALUES (1, $1, $2, $3, $4) ON CONFLICT (id) DO NOTHING")
        .bind(&ca.cert_pem)
        .bind(&ca.key_sealed)
        .bind(&ca.dek_wrapped)
        .bind(&ca.key_wrapper)
        .execute(&mut *conn)
        .await?;
    Ok(get_ca(conn).await?.expect("CA row exists"))
}
