//! Account deletion on request (Phase 3 week 33; spec: "deletion on request (D0, D2, D3, Tessera-created folders)"):
//! the two-step request, the receipt that outlives the tenant, and the last step that removes every D0 row.

use serde_json::Value;
use sqlx::types::Json;
use sqlx::{FromRow, PgConnection};
use time::OffsetDateTime;
use uuid::Uuid;

#[derive(Debug, Clone, FromRow)]
pub struct RequestRow {
    pub id: Uuid,
    pub tenant_id: Uuid,
    pub user_id: Uuid,
    pub confirmation_sha256: Vec<u8>,
    pub created_at: OffsetDateTime,
    pub expires_at: OffsetDateTime,
    pub confirmed_at: Option<OffsetDateTime>,
}

pub async fn insert_request(
    conn: &mut PgConnection,
    id: Uuid,
    tenant: Uuid,
    user: Uuid,
    confirmation_sha256: &[u8],
    expires_at: OffsetDateTime,
) -> Result<RequestRow, sqlx::Error> {
    sqlx::query_as(
        "INSERT INTO deletion_requests (id, tenant_id, user_id, confirmation_sha256, expires_at)
         VALUES ($1, $2, $3, $4, $5) RETURNING *",
    )
    .bind(id)
    .bind(tenant)
    .bind(user)
    .bind(confirmation_sha256)
    .bind(expires_at)
    .fetch_one(conn)
    .await
}

pub async fn get_request(conn: &mut PgConnection, tenant: Uuid, id: Uuid) -> Result<Option<RequestRow>, sqlx::Error> {
    sqlx::query_as("SELECT * FROM deletion_requests WHERE tenant_id = $1 AND id = $2 FOR UPDATE")
        .bind(tenant)
        .bind(id)
        .fetch_optional(conn)
        .await
}

pub async fn confirm_request(conn: &mut PgConnection, tenant: Uuid, id: Uuid) -> Result<bool, sqlx::Error> {
    let r = sqlx::query(
        "UPDATE deletion_requests SET confirmed_at = now()
         WHERE tenant_id = $1 AND id = $2 AND confirmed_at IS NULL AND expires_at > now()",
    )
    .bind(tenant)
    .bind(id)
    .execute(conn)
    .await?;
    Ok(r.rows_affected() == 1)
}

#[derive(Debug, Clone, FromRow)]
pub struct ReceiptRow {
    pub tenant_id: Uuid,
    pub token_sha256: Vec<u8>,
    pub state: String,
    pub receipt: Json<Value>,
    pub created_at: OffsetDateTime,
    pub completed_at: Option<OffsetDateTime>,
}

#[allow(clippy::too_many_arguments)]
pub async fn insert_receipt(
    conn: &mut PgConnection,
    id: Uuid,
    tenant: Uuid,
    token_sha256: &[u8],
    delete_storage: bool,
    receipt: &Value,
    notify_email: Option<&str>,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO deletion_receipts (id, tenant_id, token_sha256, state, delete_storage, receipt, notify_email)
         VALUES ($1, $2, $3, 'running', $4, $5, $6)",
    )
    .bind(id)
    .bind(tenant)
    .bind(token_sha256)
    .bind(delete_storage)
    .bind(Json(receipt))
    .bind(notify_email)
    .execute(conn)
    .await
    .map(|_| ())
}

/// Record progress; `done` also sets the final state and the email-ready event.
pub async fn update_receipt(
    conn: &mut PgConnection,
    tenant: Uuid,
    id: Uuid,
    receipt: &Value,
    done: Option<(&str, &Value)>,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "UPDATE deletion_receipts SET receipt = $3,
             state = coalesce($4, state), event = coalesce($5, event),
             completed_at = CASE WHEN $4 IS NULL THEN completed_at ELSE now() END
         WHERE tenant_id = $1 AND id = $2",
    )
    .bind(tenant)
    .bind(id)
    .bind(Json(receipt))
    .bind(done.map(|d| d.0))
    .bind(done.map(|d| Json(d.1.clone())))
    .execute(conn)
    .await
    .map(|_| ())
}

/// By id, past RLS: the caller checks the token.
pub async fn receipt(conn: &mut PgConnection, id: Uuid) -> Result<Option<ReceiptRow>, sqlx::Error> {
    sqlx::query_as("SELECT * FROM tessera_deletion_receipt($1)").bind(id).fetch_optional(conn).await
}

/// The mailer's outbox: (receipt id, email, event) not yet sent.
pub async fn outbox(conn: &mut PgConnection, tenant: Uuid) -> Result<Vec<(Uuid, Option<String>, Option<Json<Value>>)>, sqlx::Error> {
    sqlx::query_as(
        "SELECT id, notify_email, event FROM deletion_receipts
         WHERE tenant_id = $1 AND state = 'completed' AND notified_at IS NULL ORDER BY created_at",
    )
    .bind(tenant)
    .fetch_all(conn)
    .await
}

/// Rows the deletion removes, by kind (for the receipt).
pub async fn counts(conn: &mut PgConnection, tenant: Uuid) -> Result<Vec<(String, i64)>, sqlx::Error> {
    let mut out = vec![];
    for (kind, table) in [
        ("api_keys", "api_keys"),
        ("sessions", "user_sessions"),
        ("users", "users"),
        ("connections", "connections"),
        ("assets", "assets"),
        ("revisions", "revisions"),
        ("playback_ids", "playback_ids"),
        ("signing_keys", "signing_keys"),
        ("webhook_endpoints", "webhook_endpoints"),
        ("webhook_events", "webhook_events"),
        ("uploads", "uploads"),
        ("watch_folders", "watch_folders"),
        ("cdns", "cdns"),
        ("qoe_beacons", "qoe_beacons"),
        ("usage_events", "usage_events"),
    ] {
        let n: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!("SELECT count(*) FROM {table} WHERE tenant_id = $1")))
            .bind(tenant)
            .fetch_one(&mut *conn)
            .await?;
        out.push((kind.to_string(), n));
    }
    Ok(out)
}

/// Delete the tenant row and (cascade) all its D0 rows. Needs a confirmed request.
pub async fn delete_tenant(conn: &mut PgConnection, tenant: Uuid) -> Result<i64, sqlx::Error> {
    sqlx::query_scalar("SELECT tessera_delete_tenant($1)").bind(tenant).fetch_one(conn).await
}

/// A user's password hash (the confirmation step re-checks the password).
pub async fn password_hash(conn: &mut PgConnection, tenant: Uuid, user: Uuid) -> Result<Option<String>, sqlx::Error> {
    sqlx::query_scalar("SELECT password_hash FROM users WHERE tenant_id = $1 AND id = $2")
        .bind(tenant)
        .bind(user)
        .fetch_optional(conn)
        .await
}

/// Every asset id of the tenant, deleted or not (their folders are Tessera's).
pub async fn asset_ids(conn: &mut PgConnection, tenant: Uuid) -> Result<Vec<Uuid>, sqlx::Error> {
    sqlx::query_scalar("SELECT id FROM assets WHERE tenant_id = $1 ORDER BY id").bind(tenant).fetch_all(conn).await
}

/// Connections not deleted.
pub async fn live_connections(conn: &mut PgConnection, tenant: Uuid) -> Result<Vec<crate::connections::ConnectionRow>, sqlx::Error> {
    sqlx::query_as("SELECT * FROM connections WHERE tenant_id = $1 AND state <> 'deleted' ORDER BY id")
        .bind(tenant)
        .fetch_all(conn)
        .await
}
