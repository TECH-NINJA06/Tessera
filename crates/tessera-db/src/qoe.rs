//! Viewer QoE beacons and their per-asset summary.

use serde::Serialize;
use serde_json::Value;
use sqlx::types::Json;
use sqlx::{FromRow, PgConnection};
use time::OffsetDateTime;
use uuid::Uuid;

pub const EVENTS: &[&str] = &["start", "heartbeat", "rebuffer", "bitrate", "error", "end"];

pub async fn insert(
    conn: &mut PgConnection,
    tenant: Uuid,
    asset: Uuid,
    playback_id: &str,
    session_id: &str,
    event: &str,
    data: &Value,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO qoe_beacons (tenant_id, asset_id, playback_id, session_id, event, data)
         VALUES ($1, $2, $3, $4, $5, $6)",
    )
    .bind(tenant)
    .bind(asset)
    .bind(playback_id)
    .bind(session_id)
    .bind(event)
    .bind(Json(data))
    .execute(conn)
    .await
    .map(|_| ())
}

/// QoE of one asset (or all) over a window. Per session, the last reported
/// counters win (beacons carry running totals).
#[derive(Debug, Clone, Serialize, FromRow)]
pub struct Views {
    pub sessions: i64,
    pub avg_startup_ms: Option<f64>,
    pub p95_startup_ms: Option<f64>,
    pub watch_seconds: f64,
    pub rebuffer_seconds: f64,
    pub rebuffer_ratio: Option<f64>,
    pub sessions_with_errors: i64,
}

pub async fn views(
    conn: &mut PgConnection,
    tenant: Uuid,
    asset: Option<Uuid>,
    from: OffsetDateTime,
    to: OffsetDateTime,
) -> Result<Views, sqlx::Error> {
    sqlx::query_as(
        "WITH s AS (
            SELECT session_id,
                   max((data->>'startup_ms')::float8) FILTER (WHERE data ? 'startup_ms') AS startup_ms,
                   max(coalesce((data->>'watch_ms')::float8, 0)) AS watch_ms,
                   max(coalesce((data->>'rebuffer_ms')::float8, 0)) AS rebuffer_ms,
                   bool_or(event = 'error') AS errored
            FROM qoe_beacons
            WHERE tenant_id = $1 AND ($2::uuid IS NULL OR asset_id = $2) AND received_at >= $3 AND received_at < $4
            GROUP BY session_id
         )
         SELECT count(*) AS sessions,
                avg(startup_ms) AS avg_startup_ms,
                percentile_cont(0.95) WITHIN GROUP (ORDER BY startup_ms) AS p95_startup_ms,
                coalesce(sum(watch_ms), 0) / 1000.0 AS watch_seconds,
                coalesce(sum(rebuffer_ms), 0) / 1000.0 AS rebuffer_seconds,
                sum(rebuffer_ms) / nullif(sum(watch_ms) + sum(rebuffer_ms), 0) AS rebuffer_ratio,
                count(*) FILTER (WHERE errored) AS sessions_with_errors
         FROM s",
    )
    .bind(tenant)
    .bind(asset)
    .bind(from)
    .bind(to)
    .fetch_one(conn)
    .await
}
