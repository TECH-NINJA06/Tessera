//! Webhooks (Phase 2 week 22; spec: "Signed with the Standard Webhooks scheme (webhook-id, webhook-timestamp,
//! webhook-signature), so customers verify with existing libraries";

use std::time::Duration;

use axum::Json;
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use hmac::{Hmac, Mac};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::Sha256;
use tessera_core::{ids, vault};
use tessera_db::webhooks::{self as hooks, Delivery, EndpointRow};
use time::OffsetDateTime;
use uuid::Uuid;

use crate::auth::AuthContext;
use crate::extract::{ApiJson, path_id};
use crate::problem::{FieldError, Problem};
use crate::state::AppState;
use crate::ts;

/// Deliveries are retried until this long after the event.
pub const RETRY_WINDOW: Duration = Duration::from_secs(72 * 3600);
const SCHEDULE: &[u64] = &[5, 5 * 60, 30 * 60, 2 * 3600, 5 * 3600, 10 * 3600];
const TIMEOUT: Duration = Duration::from_secs(15);

/// Delay before attempt `n + 1` after `n` failed attempts (n >= 1).
pub fn backoff(failed_attempts: u32) -> Duration {
    let i = (failed_attempts.max(1) - 1) as usize;
    Duration::from_secs(SCHEDULE[i.min(SCHEDULE.len() - 1)])
}

/// Standard Webhooks signature header value for one delivery.
pub fn sign(secret: &str, id: &str, timestamp: i64, body: &[u8]) -> Result<String, String> {
    let key = STANDARD
        .decode(secret.strip_prefix("whsec_").unwrap_or(secret))
        .map_err(|_| "malformed webhook secret".to_string())?;
    let mut mac = Hmac::<Sha256>::new_from_slice(&key).map_err(|e| e.to_string())?;
    mac.update(format!("{id}.{timestamp}.").as_bytes());
    mac.update(body);
    Ok(format!("v1,{}", STANDARD.encode(mac.finalize().into_bytes())))
}

fn endpoint_view(e: &EndpointRow) -> Value {
    let previous = e.previous_secret_expires_at.filter(|t| *t > OffsetDateTime::now_utc());
    json!({
        "id": e.id,
        "url": e.url,
        "event_types": e.event_types,
        "state": e.state,
        "created_at": ts(e.created_at),
        "previous_secret_expires_at": previous.map(ts),
    })
}

/// Longest overlap of a secret rotation.
pub const MAX_OVERLAP_S: u64 = 7 * 24 * 3600;

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RotateSecret {
    /// How long the old secret keeps signing (default 24 h, at most 7 days; 0 ends
    /// it at once).
    #[serde(default)]
    pub overlap_s: Option<u64>,
}

/// `POST /v1/webhook-endpoints/{id}/rotate-secret`: a new signing secret, shown once.
pub async fn rotate_secret(
    State(state): State<AppState>,
    auth: AuthContext,
    Path(id): Path<String>,
    body: axum::body::Bytes,
) -> Result<Json<Value>, Problem> {
    let id = path_id(&id, "webhook endpoint")?;
    // The body is optional.
    let req: RotateSecret = if body.is_empty() {
        RotateSecret::default()
    } else {
        serde_json::from_slice(&body)
            .map_err(|e| Problem::new(StatusCode::UNPROCESSABLE_ENTITY, "request.invalid_body", "Invalid request body").detail(e.to_string()))?
    };
    let overlap = req.overlap_s.unwrap_or(24 * 3600);
    if overlap > MAX_OVERLAP_S {
        return Err(Problem::invalid("webhook_endpoint.invalid", vec![FieldError::new("overlap_s", format!("at most {MAX_OVERLAP_S}"))]));
    }
    let tenant = auth.tenant_id;
    let mut tx = state.db.tenant_tx(tenant).await?;
    let ep = hooks::get_endpoint(&mut tx, tenant, id).await?.ok_or_else(|| Problem::not_found("webhook endpoint"))?;
    let secret = format!("whsec_{}", STANDARD.encode(rand_bytes()));
    let dek = state.tenant_dek(&mut tx, tenant).await?;
    let sealed = vault::seal(&dek, &vault::credentials_aad(tenant, id), secret.as_bytes());
    drop(dek);
    let until = OffsetDateTime::now_utc() + Duration::from_secs(overlap);
    let row = hooks::rotate_secret(&mut tx, tenant, id, &sealed, &ep.secret, until)
        .await?
        .ok_or_else(|| Problem::not_found("webhook endpoint"))?;
    tx.commit().await?;
    let mut v = endpoint_view(&row);
    v["secret"] = secret.into();
    Ok(Json(v))
}

fn delivery_view(d: &Delivery) -> Value {
    json!({
        "event_id": d.event_id,
        "endpoint_id": d.endpoint_id,
        "type": d.event_type,
        "state": d.state,
        "attempts": d.attempts,
        "next_attempt_at": (d.state == "pending").then(|| ts(d.next_attempt_at)),
        "last_attempt_at": d.last_attempt_at.map(ts),
        "last_status": d.last_status,
        "last_error": d.last_error,
        "event_created_at": ts(d.event_created_at),
        "payload": d.payload.0,
    })
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateEndpoint {
    pub url: String,
    #[serde(default)]
    pub event_types: Vec<String>,
}

pub async fn create(
    State(state): State<AppState>,
    auth: AuthContext,
    ApiJson(req): ApiJson<CreateEndpoint>,
) -> Result<impl IntoResponse, Problem> {
    let tenant = auth.tenant_id;
    let mut errs = vec![];
    let url = req.url.trim().to_string();
    match url::Url::parse(&url) {
        Ok(u) => {
            let https = u.scheme() == "https" || (state.config.dev_mode && u.scheme() == "http");
            if !https || u.host_str().is_none() || !u.username().is_empty() {
                errs.push(FieldError::new("url", "must be an https URL"));
            } else if !state.config.dev_mode {
                let origin = format!("{}://{}", u.scheme(), u.host_str().unwrap_or_default());
                if let Err(m) = tessera_connector::provider::check_endpoint_resolves(&origin).await {
                    errs.push(FieldError::new("url", m));
                }
            }
        }
        Err(_) => errs.push(FieldError::new("url", "not a valid URL")),
    }
    for t in &req.event_types {
        if !hooks::EVENT_TYPES.contains(&t.as_str()) {
            errs.push(FieldError::new("event_types", format!("unknown event type {t:?}")));
        }
    }
    if !errs.is_empty() {
        return Err(Problem::invalid("webhook_endpoint.invalid", errs));
    }
    let id = ids::new_id();
    let secret = format!("whsec_{}", STANDARD.encode(rand_bytes()));
    let mut tx = state.db.tenant_tx(tenant).await?;
    let dek = state.tenant_dek(&mut tx, tenant).await?;
    let sealed = vault::seal(&dek, &vault::credentials_aad(tenant, id), secret.as_bytes());
    drop(dek);
    let row = hooks::insert_endpoint(&mut tx, id, tenant, &url, &sealed, &req.event_types).await?;
    tx.commit().await?;
    let mut v = endpoint_view(&row);
    // Shown once; Tessera keeps it sealed.
    v["secret"] = secret.into();
    Ok((StatusCode::CREATED, Json(v)))
}

fn rand_bytes() -> [u8; 32] {
    use rand::RngCore;
    let mut b = [0u8; 32];
    rand::rng().fill_bytes(&mut b);
    b
}

pub async fn list(State(state): State<AppState>, auth: AuthContext) -> Result<Json<Value>, Problem> {
    let mut tx = state.db.tenant_read_tx(auth.tenant_id).await?;
    let rows = hooks::list_endpoints(&mut tx, auth.tenant_id).await?;
    tx.commit().await?;
    Ok(Json(json!({"data": rows.iter().map(endpoint_view).collect::<Vec<_>>(), "next_cursor": null})))
}

pub async fn delete(State(state): State<AppState>, auth: AuthContext, Path(id): Path<String>) -> Result<Json<Value>, Problem> {
    let id = path_id(&id, "webhook endpoint")?;
    let mut tx = state.db.tenant_tx(auth.tenant_id).await?;
    let row = hooks::delete_endpoint(&mut tx, auth.tenant_id, id)
        .await?
        .ok_or_else(|| Problem::not_found("webhook endpoint"))?;
    tx.commit().await?;
    Ok(Json(endpoint_view(&row)))
}

/// `POST /v1/webhook-endpoints/{id}/test`: send a `webhook.test` event to it.
pub async fn test(State(state): State<AppState>, auth: AuthContext, Path(id): Path<String>) -> Result<impl IntoResponse, Problem> {
    let id = path_id(&id, "webhook endpoint")?;
    let mut tx = state.db.tenant_tx(auth.tenant_id).await?;
    hooks::get_endpoint(&mut tx, auth.tenant_id, id).await?.ok_or_else(|| Problem::not_found("webhook endpoint"))?;
    let event = hooks::emit_to(&mut tx, auth.tenant_id, hooks::WEBHOOK_TEST, json!({"endpoint_id": id}), Some(id)).await?;
    tx.commit().await?;
    Ok((StatusCode::ACCEPTED, Json(json!({"event_id": event}))))
}

#[derive(Debug, Deserialize)]
pub struct DeliveryQuery {
    pub state: Option<String>,
}

/// `GET /v1/webhook-deliveries?state=failed`: the webhook log and dead-letter view.
pub async fn deliveries(State(state): State<AppState>, auth: AuthContext, Query(q): Query<DeliveryQuery>) -> Result<Json<Value>, Problem> {
    if let Some(s) = &q.state
        && !["pending", "succeeded", "failed"].contains(&s.as_str())
    {
        return Err(Problem::invalid("webhook_delivery.invalid", vec![FieldError::new("state", "pending, succeeded or failed")]));
    }
    let mut tx = state.db.tenant_read_tx(auth.tenant_id).await?;
    let rows = hooks::list_deliveries(&mut tx, auth.tenant_id, q.state.as_deref(), 200).await?;
    tx.commit().await?;
    Ok(Json(json!({"data": rows.iter().map(delivery_view).collect::<Vec<_>>(), "next_cursor": null})))
}

/// `POST /v1/webhook-deliveries/{event_id}/{endpoint_id}/replay`.
pub async fn replay(
    State(state): State<AppState>,
    auth: AuthContext,
    Path((event, endpoint)): Path<(String, String)>,
) -> Result<impl IntoResponse, Problem> {
    let endpoint = path_id(&endpoint, "webhook endpoint")?;
    let mut tx = state.db.tenant_tx(auth.tenant_id).await?;
    if !hooks::replay(&mut tx, auth.tenant_id, &event, endpoint).await? {
        return Err(Problem::not_found("webhook delivery"));
    }
    tx.commit().await?;
    Ok((StatusCode::ACCEPTED, Json(json!({"event_id": event, "endpoint_id": endpoint, "state": "pending"}))))
}

#[derive(Debug, Default, Serialize)]
pub struct DispatchReport {
    pub delivered: usize,
    pub retrying: usize,
    pub dead_lettered: usize,
}

/// Send every delivery that is due.
pub async fn dispatch_once(state: &AppState) -> Result<DispatchReport, Problem> {
    let mut c = state.db.pool().acquire().await?;
    let due = hooks::due(&mut c).await?;
    drop(c);
    // Development mode delivers to local receivers; otherwise public addresses only.
    let builder = if state.config.dev_mode { reqwest::Client::builder() } else { tessera_connector::egress::public_client() };
    let http = builder
        .timeout(TIMEOUT)
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .map_err(|e| Problem::internal(e.to_string()))?;
    let mut report = DispatchReport::default();
    let results = futures::future::join_all(due.into_iter().map(|(tenant, event, endpoint)| {
        let (http, state) = (http.clone(), state.clone());
        async move { deliver(&state, &http, tenant, &event, endpoint).await }
    }))
    .await;
    let attempts = |result: &str| tessera_metrics::counter(&tessera_metrics::catalog::WEBHOOK_ATTEMPTS, &[result]).inc();
    for r in results {
        match r {
            Ok(Outcome::Delivered) => {
                report.delivered += 1;
                attempts("delivered");
            }
            Ok(Outcome::Retry) => {
                report.retrying += 1;
                attempts("retry");
            }
            Ok(Outcome::DeadLetter) => {
                report.dead_lettered += 1;
                attempts("dead_letter");
            }
            Ok(Outcome::Skipped) => {}
            Err(p) => tracing::warn!(error = %p.title, detail = ?p.detail, "webhook delivery bookkeeping failed"),
        }
    }
    Ok(report)
}

enum Outcome {
    Delivered,
    Retry,
    DeadLetter,
    Skipped,
}

async fn deliver(state: &AppState, http: &reqwest::Client, tenant: Uuid, event: &str, endpoint: Uuid) -> Result<Outcome, Problem> {
    let mut tx = state.db.tenant_tx(tenant).await?;
    let Some(d) = hooks::get_delivery(&mut tx, tenant, event, endpoint).await?.filter(|d| d.state == "pending") else {
        return Ok(Outcome::Skipped);
    };
    let ep = hooks::get_endpoint(&mut tx, tenant, endpoint).await?;
    let dek = state.tenant_dek(&mut tx, tenant).await?;
    tx.commit().await?;
    let finish = |delivered: bool, status: Option<i32>, error: Option<String>, next: Option<OffsetDateTime>| async move {
        let mut tx = state.db.tenant_tx(tenant).await?;
        hooks::attempted(&mut tx, tenant, event, endpoint, delivered, status, error.as_deref(), next).await?;
        tx.commit().await?;
        Ok::<_, Problem>(())
    };
    let Some(ep) = ep else {
        finish(false, None, Some("endpoint deleted".into()), None).await?;
        return Ok(Outcome::DeadLetter);
    };
    let aad = vault::credentials_aad(tenant, endpoint);
    let open = |sealed: &[u8]| {
        vault::open(&dek, &aad, sealed)
            .map(|s| tessera_core::SecretString::new(String::from_utf8_lossy(&s).into_owned()))
            .map_err(|_| Problem::internal("webhook secret unreadable"))
    };
    let mut secrets = vec![open(&ep.secret)?];
    // During a rotation's overlap the old secret signs too.
    if let (Some(prev), Some(until)) = (&ep.previous_secret, ep.previous_secret_expires_at)
        && until > OffsetDateTime::now_utc()
    {
        secrets.push(open(prev)?);
    }
    drop(dek);
    let body = serde_json::to_vec(&d.payload.0).expect("payload serializes");
    if d.attempts == 0 {
        // Event to first attempt: Tessera's part of "p99 under 60 s from event"; a
        // customer endpoint that refuses is retried on its own schedule.
        let waited = (OffsetDateTime::now_utc() - d.event_created_at).as_seconds_f64().max(0.0);
        tessera_metrics::histogram(&tessera_metrics::catalog::WEBHOOK_LATENCY, &[]).observe(waited);
    }
    let now = OffsetDateTime::now_utc().unix_timestamp();
    // Literal addresses skip the resolver: check them here (saved URLs were checked
    // already; this is the second line).
    if !state.config.dev_mode && !tessera_connector::egress::literal_ok(&ep.url) {
        let next = Some(OffsetDateTime::now_utc() + backoff(d.attempts as u32 + 1)).filter(|n| *n <= d.event_created_at + RETRY_WINDOW);
        let outcome = if next.is_some() { Outcome::Retry } else { Outcome::DeadLetter };
        finish(false, None, Some("egress refused: not a public address".into()), next).await?;
        return Ok(outcome);
    }
    let signature = secrets
        .iter()
        .map(|s| sign(s.expose(), &d.event_id, now, &body))
        .collect::<Result<Vec<_>, _>>()
        .map_err(Problem::internal)?
        .join(" ");
    let sent = http
        .post(&ep.url)
        .header("content-type", "application/json")
        .header("user-agent", "Tessera-Webhooks/1")
        .header("webhook-id", &d.event_id)
        .header("webhook-timestamp", now.to_string())
        .header("webhook-signature", signature)
        .body(body)
        .send()
        .await;
    let (status, error) = match sent {
        Ok(r) if r.status().is_success() => {
            finish(true, Some(r.status().as_u16() as i32), None, None).await?;
            return Ok(Outcome::Delivered);
        }
        Ok(r) => (Some(r.status().as_u16() as i32), Some(format!("HTTP {}", r.status().as_u16()))),
        Err(e) => (None, Some(e.without_url().to_string())),
    };
    let next = OffsetDateTime::now_utc() + backoff(d.attempts as u32 + 1);
    let deadline = d.event_created_at + RETRY_WINDOW;
    if next > deadline {
        finish(false, status, error, None).await?;
        tracing::warn!(tenant = %tenant, event = %d.event_id, endpoint = %endpoint, "webhook dead-lettered after 72 h");
        Ok(Outcome::DeadLetter)
    } else {
        finish(false, status, error, Some(next)).await?;
        Ok(Outcome::Retry)
    }
}

/// Background loop: deliver due webhooks every `every` (spec: "Webhook delivery p99
/// under 60 s from event").
pub async fn background(state: AppState, every: Duration) {
    loop {
        tokio::time::sleep(every).await;
        if let Err(p) = dispatch_once(&state).await {
            tracing::warn!(error = %p.title, "webhook dispatch failed");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn schedule_and_signature() {
        assert_eq!(backoff(1), Duration::from_secs(5));
        assert_eq!(backoff(2), Duration::from_secs(300));
        assert_eq!(backoff(9), Duration::from_secs(36_000));
        // Standard Webhooks' published test vector.
        let sig = sign(
            "whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw",
            "msg_p5jXN8AQM9LWM0D4loKWxJek",
            1614265330,
            br#"{"test": 2432232314}"#,
        )
        .unwrap();
        assert_eq!(sig, "v1,g0hM9SsE+OTPJTGt/tmIKtSyZlE3uFJELVlNIOLJ1OE=");
    }
}
