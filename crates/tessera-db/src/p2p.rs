//! P2P delivery settings per playback id (Phase 4): the opt-in and the swarm epoch.

use sqlx::{FromRow, PgConnection};
use time::OffsetDateTime;
use uuid::Uuid;

#[derive(Debug, Clone, FromRow)]
pub struct P2pSettings {
    pub playback_id: String,
    pub tenant_id: Uuid,
    pub enabled: bool,
    pub epoch: i64,
    pub updated_at: OffsetDateTime,
}

pub async fn get(conn: &mut PgConnection, tenant: Uuid, pid: &str) -> Result<Option<P2pSettings>, sqlx::Error> {
    sqlx::query_as("SELECT * FROM p2p_settings WHERE tenant_id = $1 AND playback_id = $2")
        .bind(tenant)
        .bind(pid)
        .fetch_optional(conn)
        .await
}

pub async fn set_enabled(conn: &mut PgConnection, tenant: Uuid, pid: &str, on: bool) -> Result<P2pSettings, sqlx::Error> {
    sqlx::query_as(
        "INSERT INTO p2p_settings (playback_id, tenant_id, enabled) VALUES ($2, $1, $3)
         ON CONFLICT (playback_id) DO UPDATE SET enabled = $3, updated_at = now() RETURNING *",
    )
    .bind(tenant)
    .bind(pid)
    .bind(on)
    .fetch_one(conn)
    .await
}

/// Start a new epoch: every tracker token of the old one stops working.
pub async fn rotate(conn: &mut PgConnection, tenant: Uuid, pid: &str) -> Result<P2pSettings, sqlx::Error> {
    sqlx::query_as(
        "INSERT INTO p2p_settings (playback_id, tenant_id, epoch) VALUES ($2, $1, 2)
         ON CONFLICT (playback_id) DO UPDATE SET epoch = p2p_settings.epoch + 1, updated_at = now() RETURNING *",
    )
    .bind(tenant)
    .bind(pid)
    .fetch_one(conn)
    .await
}

/// The epoch peers of `pid` may swarm in: `None` unless the tenant feature, the opt-in and the playback id are all on.
pub async fn live_epoch(conn: &mut PgConnection, tenant: Uuid, pid: &str) -> Result<Option<i64>, sqlx::Error> {
    sqlx::query_scalar(
        "SELECT s.epoch FROM p2p_settings s JOIN playback_ids p ON p.id = s.playback_id
         WHERE s.tenant_id = $1 AND s.playback_id = $2 AND s.enabled AND p.disabled_at IS NULL
           AND EXISTS (SELECT 1 FROM tenant_features f WHERE f.tenant_id = $1 AND f.feature = 'p2p' AND f.enabled)",
    )
    .bind(tenant)
    .bind(pid)
    .fetch_optional(conn)
    .await
}
