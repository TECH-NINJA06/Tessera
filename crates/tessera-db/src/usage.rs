//! Usage metering: append-only events, summed per kind.

use serde_json::Value;
use sqlx::types::Json;
use sqlx::{FromRow, PgConnection};
use time::OffsetDateTime;
use uuid::Uuid;

pub const ENCODE_SOURCE_MINUTES: &str = "encode.source_minutes";
pub const ENCODE_RENDITION_MINUTES: &str = "encode.rendition_minutes";
pub const STORAGE_BYTES_WRITTEN: &str = "storage.bytes_written";
pub const DELIVERY_BYTES: &str = "delivery.bytes";
pub const DELIVERY_REQUESTS: &str = "delivery.requests";
pub const UPLOAD_BYTES: &str = "upload.bytes";
/// Bytes and objects deleted from the streaming bucket by idle eviction (opt-in).
pub const D3_BYTES_EVICTED: &str = "streaming.bytes_evicted";
pub const D3_OBJECTS_EVICTED: &str = "streaming.objects_evicted";
/// Bytes copied back into the streaming bucket from the customer's copy (re-materialization).
pub const D3_BYTES_REMATERIALIZED: &str = "streaming.bytes_restored";
/// Tier C outputs copied to the customer's folder through the agent.
pub const WRITEBACK_BYTES: &str = "writeback.bytes";
/// Customer-VPC workers: what a pool's workers report back per job (metering only).
pub const VPC_WORKER_SECONDS: &str = "vpc.worker_seconds";
pub const VPC_JOBS: &str = "vpc.jobs";
pub const VPC_SOURCE_BYTES_READ: &str = "vpc.source_bytes_read";
pub const VPC_BYTES_WRITTEN: &str = "vpc.bytes_written";

#[allow(clippy::too_many_arguments)]
pub async fn record(
    conn: &mut PgConnection,
    tenant: Uuid,
    kind: &str,
    quantity: f64,
    asset: Option<Uuid>,
    revision: Option<Uuid>,
    detail: Option<&Value>,
) -> Result<(), sqlx::Error> {
    if quantity <= 0.0 {
        return Ok(());
    }
    sqlx::query(
        "INSERT INTO usage_events (tenant_id, kind, quantity, asset_id, revision_id, detail)
         VALUES ($1, $2, $3, $4, $5, $6)",
    )
    .bind(tenant)
    .bind(kind)
    .bind(quantity)
    .bind(asset)
    .bind(revision)
    .bind(detail.map(Json))
    .execute(conn)
    .await
    .map(|_| ())
}

#[derive(Debug, Clone, FromRow)]
pub struct UsageLine {
    pub kind: String,
    pub quantity: f64,
    pub events: i64,
}

pub async fn summary(
    conn: &mut PgConnection,
    tenant: Uuid,
    from: OffsetDateTime,
    to: OffsetDateTime,
    asset: Option<Uuid>,
) -> Result<Vec<UsageLine>, sqlx::Error> {
    sqlx::query_as(
        "SELECT kind, sum(quantity) AS quantity, count(*) AS events FROM usage_events
         WHERE tenant_id = $1 AND occurred_at >= $2 AND occurred_at < $3
           AND ($4::uuid IS NULL OR asset_id = $4)
         GROUP BY kind ORDER BY kind",
    )
    .bind(tenant)
    .bind(from)
    .bind(to)
    .bind(asset)
    .fetch_all(conn)
    .await
}
