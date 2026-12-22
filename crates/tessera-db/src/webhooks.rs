//! Webhook outbox, endpoints and deliveries (Phase 2 week 22).

use serde_json::{Value, json};
use sqlx::types::Json;
use sqlx::{FromRow, PgConnection};
use time::OffsetDateTime;
use uuid::Uuid;

/// Event types (spec: "Events").
pub const ASSET_CREATED: &str = "asset.created";
pub const ASSET_FAST_START_READY: &str = "asset.fast_start_ready";
pub const ASSET_READY: &str = "asset.ready";
pub const ASSET_RUNG_ADDED: &str = "asset.rung_added";
pub const ASSET_FAILED: &str = "asset.failed";
pub const ASSET_SOURCE_CHANGED: &str = "asset.source_changed";
pub const CONNECTION_UNHEALTHY: &str = "connection.unhealthy";
pub const UPLOAD_COMPLETED: &str = "upload.completed";
pub const WEBHOOK_TEST: &str = "webhook.test";
/// Account deletion confirmed (week 33): the last event an account's endpoints get.
pub const ACCOUNT_DELETION_STARTED: &str = "account.deletion_started";
pub const EVENT_TYPES: &[&str] = &[
    ACCOUNT_DELETION_STARTED,
    ASSET_CREATED,
    ASSET_FAST_START_READY,
    ASSET_READY,
    ASSET_RUNG_ADDED,
    ASSET_FAILED,
    ASSET_SOURCE_CHANGED,
    CONNECTION_UNHEALTHY,
    UPLOAD_COMPLETED,
    WEBHOOK_TEST,
];

fn new_event_id() -> String {
    format!("msg_{}", tessera_core::ids::random_token(18))
}

fn rfc3339(t: OffsetDateTime) -> String {
    t.format(&time::format_description::well_known::Rfc3339).unwrap_or_default()
}

/// Record an event and queue it for every active endpoint subscribed to `kind`.
/// Payload: `{"type", "timestamp", "data"}` (Standard Webhooks' recommended shape).
pub async fn emit(conn: &mut PgConnection, tenant: Uuid, kind: &str, data: Value) -> Result<String, sqlx::Error> {
    emit_to(conn, tenant, kind, data, None).await
}

/// [`emit`], to one endpoint only (`POST /v1/webhook-endpoints/{id}/test`).
pub async fn emit_to(
    conn: &mut PgConnection,
    tenant: Uuid,
    kind: &str,
    data: Value,
    only: Option<Uuid>,
) -> Result<String, sqlx::Error> {
    let id = new_event_id();
    let payload = json!({"type": kind, "timestamp": rfc3339(OffsetDateTime::now_utc()), "data": data});
    sqlx::query("INSERT INTO webhook_events (id, tenant_id, type, payload) VALUES ($1, $2, $3, $4)")
        .bind(&id)
        .bind(tenant)
        .bind(kind)
        .bind(Json(&payload))
        .execute(&mut *conn)
        .await?;
    sqlx::query(
        "INSERT INTO webhook_deliveries (event_id, endpoint_id, tenant_id, state)
         SELECT $1, e.id, e.tenant_id, 'pending' FROM webhook_endpoints e
         WHERE e.tenant_id = $2 AND e.state = 'active'
           AND ($4::uuid IS NULL OR e.id = $4)
           AND (cardinality(e.event_types) = 0 OR $3 = ANY (e.event_types))",
    )
    .bind(&id)
    .bind(tenant)
    .bind(kind)
    .bind(only)
    .execute(conn)
    .await?;
    Ok(id)
}

#[derive(Debug, Clone, FromRow)]
pub struct EndpointRow {
    pub id: Uuid,
    pub tenant_id: Uuid,
    pub url: String,
    /// Sealed with the tenant's data key.
    pub secret: Vec<u8>,
    pub event_types: Vec<String>,
    pub state: String,
    pub created_at: OffsetDateTime,
    pub deleted_at: Option<OffsetDateTime>,
    /// Rotation (week 33): the secret before the last rotation, sealed, still
    /// signing until `previous_secret_expires_at`.
    pub previous_secret: Option<Vec<u8>>,
    pub previous_secret_expires_at: Option<OffsetDateTime>,
}

/// Rotate an endpoint's secret: the old one keeps signing (second signature) until
/// `overlap_until`.
pub async fn rotate_secret(
    conn: &mut PgConnection,
    tenant: Uuid,
    id: Uuid,
    sealed_new: &[u8],
    sealed_previous: &[u8],
    overlap_until: OffsetDateTime,
) -> Result<Option<EndpointRow>, sqlx::Error> {
    sqlx::query_as(
        "UPDATE webhook_endpoints SET secret = $3, previous_secret = $4, previous_secret_expires_at = $5
         WHERE tenant_id = $1 AND id = $2 AND state = 'active' RETURNING *",
    )
    .bind(tenant)
    .bind(id)
    .bind(sealed_new)
    .bind(sealed_previous)
    .bind(overlap_until)
    .fetch_optional(conn)
    .await
}

/// Every endpoint of a tenant with its sealed secrets (data-key rotation).
pub async fn all_secrets(conn: &mut PgConnection, tenant: Uuid) -> Result<Vec<(Uuid, Vec<u8>, Option<Vec<u8>>)>, sqlx::Error> {
    sqlx::query_as("SELECT id, secret, previous_secret FROM webhook_endpoints WHERE tenant_id = $1 FOR UPDATE")
        .bind(tenant)
        .fetch_all(conn)
        .await
}

pub async fn set_secrets(conn: &mut PgConnection, tenant: Uuid, id: Uuid, secret: &[u8], previous: Option<&[u8]>) -> Result<(), sqlx::Error> {
    sqlx::query("UPDATE webhook_endpoints SET secret = $3, previous_secret = $4 WHERE tenant_id = $1 AND id = $2")
        .bind(tenant)
        .bind(id)
        .bind(secret)
        .bind(previous)
        .execute(conn)
        .await
        .map(|_| ())
}

pub async fn insert_endpoint(
    conn: &mut PgConnection,
    id: Uuid,
    tenant: Uuid,
    url: &str,
    sealed_secret: &[u8],
    event_types: &[String],
) -> Result<EndpointRow, sqlx::Error> {
    sqlx::query_as(
        "INSERT INTO webhook_endpoints (id, tenant_id, url, secret, event_types, state)
         VALUES ($1, $2, $3, $4, $5, 'active') RETURNING *",
    )
    .bind(id)
    .bind(tenant)
    .bind(url)
    .bind(sealed_secret)
    .bind(event_types)
    .fetch_one(conn)
    .await
}

pub async fn get_endpoint(conn: &mut PgConnection, tenant: Uuid, id: Uuid) -> Result<Option<EndpointRow>, sqlx::Error> {
    sqlx::query_as("SELECT * FROM webhook_endpoints WHERE tenant_id = $1 AND id = $2 AND state = 'active'")
        .bind(tenant)
        .bind(id)
        .fetch_optional(conn)
        .await
}

pub async fn list_endpoints(conn: &mut PgConnection, tenant: Uuid) -> Result<Vec<EndpointRow>, sqlx::Error> {
    sqlx::query_as("SELECT * FROM webhook_endpoints WHERE tenant_id = $1 AND state = 'active' ORDER BY id")
        .bind(tenant)
        .fetch_all(conn)
        .await
}

pub async fn delete_endpoint(conn: &mut PgConnection, tenant: Uuid, id: Uuid) -> Result<Option<EndpointRow>, sqlx::Error> {
    sqlx::query_as(
        "UPDATE webhook_endpoints SET state = 'deleted', deleted_at = now()
         WHERE tenant_id = $1 AND id = $2 AND state = 'active' RETURNING *",
    )
    .bind(tenant)
    .bind(id)
    .fetch_optional(&mut *conn)
    .await
}

/// A delivery with what sending it needs.
#[derive(Debug, Clone, FromRow)]
pub struct Delivery {
    pub event_id: String,
    pub endpoint_id: Uuid,
    pub tenant_id: Uuid,
    pub state: String,
    pub attempts: i32,
    pub next_attempt_at: OffsetDateTime,
    pub last_attempt_at: Option<OffsetDateTime>,
    pub last_status: Option<i32>,
    pub last_error: Option<String>,
    pub event_type: String,
    pub payload: Json<Value>,
    pub event_created_at: OffsetDateTime,
}

const DELIVERY_SELECT: &str = "SELECT d.event_id, d.endpoint_id, d.tenant_id, d.state, d.attempts, d.next_attempt_at,
        d.last_attempt_at, d.last_status, d.last_error, e.type AS event_type, e.payload, e.created_at AS event_created_at
     FROM webhook_deliveries d JOIN webhook_events e ON e.id = d.event_id";

pub async fn get_delivery(conn: &mut PgConnection, tenant: Uuid, event: &str, endpoint: Uuid) -> Result<Option<Delivery>, sqlx::Error> {
    sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "{DELIVERY_SELECT} WHERE d.tenant_id = $1 AND d.event_id = $2 AND d.endpoint_id = $3"
    )))
    .bind(tenant)
    .bind(event)
    .bind(endpoint)
    .fetch_optional(conn)
    .await
}

/// Deliveries of a tenant, newest first, optionally in one state (`failed`: the
/// dead-letter view).
pub async fn list_deliveries(conn: &mut PgConnection, tenant: Uuid, state: Option<&str>, limit: i64) -> Result<Vec<Delivery>, sqlx::Error> {
    sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "{DELIVERY_SELECT} WHERE d.tenant_id = $1 AND ($2::text IS NULL OR d.state = $2)
         ORDER BY e.created_at DESC LIMIT $3"
    )))
    .bind(tenant)
    .bind(state)
    .bind(limit)
    .fetch_all(conn)
    .await
}

/// Deliveries due now, across tenants: (tenant, event, endpoint).
pub async fn due(conn: &mut PgConnection) -> Result<Vec<(Uuid, String, Uuid)>, sqlx::Error> {
    sqlx::query_as("SELECT tenant_id, event_id, endpoint_id FROM tessera_webhooks_due()")
        .fetch_all(conn)
        .await
}

/// Record an attempt: delivered, retry at `next`, or give up (`next` = None).
#[allow(clippy::too_many_arguments)]
pub async fn attempted(
    conn: &mut PgConnection,
    tenant: Uuid,
    event: &str,
    endpoint: Uuid,
    delivered: bool,
    status: Option<i32>,
    error: Option<&str>,
    next: Option<OffsetDateTime>,
) -> Result<(), sqlx::Error> {
    let state = if delivered { "succeeded" } else if next.is_some() { "pending" } else { "failed" };
    sqlx::query(
        "UPDATE webhook_deliveries
         SET state = $4, attempts = attempts + 1, last_attempt_at = now(), last_status = $5, last_error = $6,
             next_attempt_at = coalesce($7, next_attempt_at)
         WHERE tenant_id = $1 AND event_id = $2 AND endpoint_id = $3",
    )
    .bind(tenant)
    .bind(event)
    .bind(endpoint)
    .bind(state)
    .bind(status)
    .bind(error)
    .bind(next)
    .execute(conn)
    .await
    .map(|_| ())
}

/// Replay a delivery (dead-lettered or not): pending again, due now. The 72 h
/// window restarts from the replay.
pub async fn replay(conn: &mut PgConnection, tenant: Uuid, event: &str, endpoint: Uuid) -> Result<bool, sqlx::Error> {
    let r = sqlx::query(
        "UPDATE webhook_deliveries SET state = 'pending', next_attempt_at = now(), attempts = 0, last_error = NULL
         WHERE tenant_id = $1 AND event_id = $2 AND endpoint_id = $3",
    )
    .bind(tenant)
    .bind(event)
    .bind(endpoint)
    .execute(&mut *conn)
    .await?;
    if r.rows_affected() == 1 {
        // The retry window counts from the event; a replay starts a new one.
        sqlx::query("UPDATE webhook_events SET created_at = now() WHERE tenant_id = $1 AND id = $2")
            .bind(tenant)
            .bind(event)
            .execute(conn)
            .await?;
    }
    Ok(r.rows_affected() == 1)
}
