//! Idempotency keys (spec: "Every mutating call accepts an Idempotency-Key header").
//!
//! The first request with a key claims it (`in_progress`), runs, and stores its
//! response. A retry with the same key and the same request gets the stored
//! response; the same key on a different request is refused. Keys expire after
//! [`TTL_HOURS`]. A claim left `in_progress` for [`STALE_CLAIM_MINUTES`] (the process
//! died mid-request) can be taken over.

use serde_json::Value;
use sqlx::types::Json;
use sqlx::{FromRow, PgConnection};
use uuid::Uuid;

pub const TTL_HOURS: i32 = 24;
pub const STALE_CLAIM_MINUTES: i32 = 10;

#[derive(Debug, Clone, FromRow)]
pub struct StoredResponse {
    pub response_status: i32,
    pub response_headers: Json<Value>,
    pub response_body: Vec<u8>,
}

#[derive(Debug)]
pub enum Claim {
    /// The caller owns the key and must run the request, then `complete` or `release`.
    Proceed,
    /// The same request already completed: replay this.
    Replay(StoredResponse),
    /// The same request is running right now.
    InProgress,
    /// The key was used for a different request.
    Mismatch,
}

#[derive(FromRow)]
struct Existing {
    fingerprint: Vec<u8>,
    state: String,
    stale: bool,
    response_status: Option<i32>,
    response_headers: Option<Json<Value>>,
    response_body: Option<Vec<u8>>,
}

pub async fn claim(
    conn: &mut PgConnection,
    tenant: Uuid,
    key: &str,
    fingerprint: &[u8],
) -> Result<Claim, sqlx::Error> {
    // Expired keys are forgotten.
    sqlx::query(
        "DELETE FROM idempotency_keys
         WHERE tenant_id = $1 AND key = $2 AND created_at < now() - make_interval(hours => $3)",
    )
    .bind(tenant)
    .bind(key)
    .bind(TTL_HOURS)
    .execute(&mut *conn)
    .await?;

    let inserted = sqlx::query(
        "INSERT INTO idempotency_keys (tenant_id, key, fingerprint, state)
         VALUES ($1, $2, $3, 'in_progress') ON CONFLICT DO NOTHING",
    )
    .bind(tenant)
    .bind(key)
    .bind(fingerprint)
    .execute(&mut *conn)
    .await?
    .rows_affected();
    if inserted == 1 {
        return Ok(Claim::Proceed);
    }

    let Some(row): Option<Existing> = sqlx::query_as(
        "SELECT fingerprint, state,
                created_at < now() - make_interval(mins => $3) AS stale,
                response_status, response_headers, response_body
         FROM idempotency_keys WHERE tenant_id = $1 AND key = $2 FOR UPDATE",
    )
    .bind(tenant)
    .bind(key)
    .bind(STALE_CLAIM_MINUTES)
    .fetch_optional(&mut *conn)
    .await?
    else {
        // Released between our insert attempt and this select: the client's retry
        // will claim it.
        return Ok(Claim::InProgress);
    };

    if row.fingerprint != fingerprint {
        return Ok(Claim::Mismatch);
    }
    match row.state.as_str() {
        "completed" => Ok(Claim::Replay(StoredResponse {
            response_status: row.response_status.unwrap_or(500),
            response_headers: row.response_headers.unwrap_or(Json(Value::Null)),
            response_body: row.response_body.unwrap_or_default(),
        })),
        _ if row.stale => {
            sqlx::query(
                "UPDATE idempotency_keys SET created_at = now() WHERE tenant_id = $1 AND key = $2",
            )
            .bind(tenant)
            .bind(key)
            .execute(&mut *conn)
            .await?;
            Ok(Claim::Proceed)
        }
        _ => Ok(Claim::InProgress),
    }
}

/// Store the final response for replay.
pub async fn complete(
    conn: &mut PgConnection,
    tenant: Uuid,
    key: &str,
    status: u16,
    headers: &Value,
    body: &[u8],
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "UPDATE idempotency_keys
         SET state = 'completed', response_status = $3, response_headers = $4, response_body = $5
         WHERE tenant_id = $1 AND key = $2",
    )
    .bind(tenant)
    .bind(key)
    .bind(status as i32)
    .bind(Json(headers))
    .bind(body)
    .execute(conn)
    .await
    .map(|_| ())
}

/// Give the key up (the request failed in a way a retry may fix, e.g. a 5xx).
pub async fn release(conn: &mut PgConnection, tenant: Uuid, key: &str) -> Result<(), sqlx::Error> {
    sqlx::query("DELETE FROM idempotency_keys WHERE tenant_id = $1 AND key = $2")
        .bind(tenant)
        .bind(key)
        .execute(conn)
        .await
        .map(|_| ())
}
