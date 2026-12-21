//! Tenants. Created by the admin path (migration owner); the API reads its own row.

use sqlx::{FromRow, PgConnection};
use time::OffsetDateTime;
use uuid::Uuid;

#[derive(Debug, Clone, FromRow)]
pub struct TenantRow {
    pub id: Uuid,
    pub name: String,
    pub plan: String,
    pub regions_allowed: Vec<String>,
    pub residency_pin: Option<String>,
    pub wrapped_dek: Vec<u8>,
    pub dek_wrapper: String,
    pub created_at: OffsetDateTime,
    pub disabled_at: Option<OffsetDateTime>,
    pub superseded_grace_days: i32,
}

pub struct NewTenant<'a> {
    pub id: Uuid,
    pub name: &'a str,
    pub wrapped_dek: &'a [u8],
    pub dek_wrapper: &'a str,
}

/// Insert a tenant. Needs the owner connection: `tessera_app` cannot insert tenants.
pub async fn insert(conn: &mut PgConnection, t: &NewTenant<'_>) -> Result<TenantRow, sqlx::Error> {
    sqlx::query_as(
        "INSERT INTO tenants (id, name, wrapped_dek, dek_wrapper) VALUES ($1, $2, $3, $4)
         RETURNING *",
    )
    .bind(t.id)
    .bind(t.name)
    .bind(t.wrapped_dek)
    .bind(t.dek_wrapper)
    .fetch_one(conn)
    .await
}

pub async fn get(conn: &mut PgConnection, id: Uuid) -> Result<Option<TenantRow>, sqlx::Error> {
    sqlx::query_as("SELECT * FROM tenants WHERE id = $1")
        .bind(id)
        .fetch_optional(conn)
        .await
}

pub async fn set_grace_days(conn: &mut PgConnection, id: Uuid, days: i32) -> Result<(), sqlx::Error> {
    sqlx::query("UPDATE tenants SET superseded_grace_days = $2 WHERE id = $1")
        .bind(id)
        .bind(days)
        .execute(conn)
        .await
        .map(|_| ())
}

/// Region pinning (spec: "a tenant can restrict workers, shields and D3 to chosen
/// regions"): empty allows every region.
pub async fn set_regions_allowed(conn: &mut PgConnection, id: Uuid, regions: &[String]) -> Result<(), sqlx::Error> {
    sqlx::query("UPDATE tenants SET regions_allowed = $2 WHERE id = $1")
        .bind(id)
        .bind(regions)
        .execute(conn)
        .await
        .map(|_| ())
}
