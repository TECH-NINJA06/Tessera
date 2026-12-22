//! Per-tenant feature flags (Phase 4).

use sqlx::PgConnection;
use tessera_core::features::Feature;
use uuid::Uuid;

/// Is `feature` on for `tenant` (off unless an operator turned it on)?
pub async fn enabled(conn: &mut PgConnection, tenant: Uuid, feature: Feature) -> Result<bool, sqlx::Error> {
    let on: Option<bool> = sqlx::query_scalar("SELECT enabled FROM tenant_features WHERE tenant_id = $1 AND feature = $2")
        .bind(tenant)
        .bind(feature.as_str())
        .fetch_optional(conn)
        .await?;
    Ok(on.unwrap_or(false))
}

/// The features turned on for `tenant`.
pub async fn list(conn: &mut PgConnection, tenant: Uuid) -> Result<Vec<String>, sqlx::Error> {
    sqlx::query_scalar("SELECT feature FROM tenant_features WHERE tenant_id = $1 AND enabled ORDER BY feature")
        .bind(tenant)
        .fetch_all(conn)
        .await
}

/// Operators only (the owner role): turn a feature on or off for a tenant.
pub async fn set(conn: &mut PgConnection, tenant: Uuid, feature: Feature, on: bool) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO tenant_features (tenant_id, feature, enabled) VALUES ($1, $2, $3)
         ON CONFLICT (tenant_id, feature) DO UPDATE SET enabled = $3, updated_at = now()",
    )
    .bind(tenant)
    .bind(feature.as_str())
    .bind(on)
    .execute(conn)
    .await
    .map(|_| ())
}
