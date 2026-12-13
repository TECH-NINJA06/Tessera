//! Plans, free-tier limits and Stripe billing in test mode (Phase 2 week 23; spec:
//! "A free tier covers 1,000 encoded minutes and 100,000 delivered minutes a
//! month"; "Stripe billing in test mode").
//!
//! - `free`: the free tier. Registering a source is refused once the month's encoded
//!   minutes reach 1,000; playback is refused once delivered minutes reach 100,000.
//! - `pro`: Stripe Checkout (`POST /v1/billing/checkout`) starts a subscription;
//!   Stripe's webhook (`POST /stripe/webhook`, signed) switches the plan. Usage is
//!   reported hourly to Stripe meters (`tessera_encoded_minutes`,
//!   `tessera_delivered_minutes`), each report idempotent.
//! - Delivered minutes are delivered bytes at 720p (3 Mbps), the price list's unit.

use std::time::Duration;

use axum::Json;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use hmac::{Hmac, Mac};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::Sha256;
use tessera_db::{accounts, usage};
use time::OffsetDateTime;
use uuid::Uuid;

use crate::auth::AuthContext;
use crate::extract::ApiJson;
use crate::problem::{FieldError, Problem};
use crate::state::AppState;
use crate::ts;

pub const FREE_ENCODED_MINUTES: f64 = 1_000.0;
pub const FREE_DELIVERED_MINUTES: f64 = 100_000.0;
/// Bytes in one delivered minute at the price list's 720p (3 Mbps).
pub const BYTES_PER_DELIVERED_MINUTE: f64 = 3_000_000.0 / 8.0 * 60.0;

/// Stripe settings (test-mode keys during the beta).
#[derive(Debug, Clone)]
pub struct StripeConfig {
    pub secret_key: tessera_core::SecretString,
    pub webhook_secret: tessera_core::SecretString,
    /// The recurring price of the `pro` plan.
    pub price_pro: String,
    pub api_base: String,
    /// Where Checkout returns the customer.
    pub return_url: String,
}

impl StripeConfig {
    pub fn from_env() -> Option<Self> {
        let var = |k: &str| std::env::var(k).ok().filter(|v| !v.is_empty());
        Some(StripeConfig {
            secret_key: tessera_core::SecretString::new(var("TESSERA_STRIPE_SECRET_KEY")?),
            webhook_secret: tessera_core::SecretString::new(var("TESSERA_STRIPE_WEBHOOK_SECRET")?),
            price_pro: var("TESSERA_STRIPE_PRICE_PRO")?,
            api_base: var("TESSERA_STRIPE_API").unwrap_or_else(|| "https://api.stripe.com".into()),
            return_url: var("TESSERA_PUBLIC_URL").map(|u| format!("{}/dashboard", u.trim_end_matches('/'))).unwrap_or_else(|| "http://127.0.0.1:8080/dashboard".into()),
        })
    }
}

fn month_start(now: OffsetDateTime) -> OffsetDateTime {
    now.replace_day(1).unwrap().replace_time(time::Time::MIDNIGHT)
}

/// This month's (encoded minutes, delivered minutes).
pub async fn month_usage(state: &AppState, tenant: Uuid) -> Result<(f64, f64), Problem> {
    let now = OffsetDateTime::now_utc();
    let from = month_start(now);
    let to = now + time::Duration::minutes(1);
    let mut tx = state.db.tenant_read_tx(tenant).await?;
    let encoded = accounts::usage_total(&mut tx, tenant, usage::ENCODE_SOURCE_MINUTES, from, to).await?;
    let delivered = accounts::usage_total(&mut tx, tenant, usage::DELIVERY_BYTES, from, to).await? / BYTES_PER_DELIVERED_MINUTE;
    tx.commit().await?;
    Ok((encoded, delivered))
}

async fn plan(state: &AppState, tenant: Uuid) -> Result<String, Problem> {
    let mut tx = state.db.tenant_read_tx(tenant).await?;
    let b = accounts::billing(&mut tx, tenant).await?;
    tx.commit().await?;
    Ok(b.plan)
}

fn limit(what: &str, used: f64, cap: f64) -> Problem {
    Problem::new(StatusCode::PAYMENT_REQUIRED, "plan.limit_reached", "Free tier limit reached")
        .detail(format!("{used:.0} of {cap:.0} {what} used this month on the free plan; upgrade with POST /v1/billing/checkout"))
}

/// Before registering a source: the free tier's encoded minutes.
pub async fn check_encode(state: &AppState, tenant: Uuid) -> Result<(), Problem> {
    if plan(state, tenant).await? != "free" {
        return Ok(());
    }
    let (encoded, _) = month_usage(state, tenant).await?;
    if encoded >= FREE_ENCODED_MINUTES {
        return Err(limit("encoded minutes", encoded, FREE_ENCODED_MINUTES));
    }
    Ok(())
}

/// Before starting a session at the edge: the free tier's delivered minutes. Cached
/// for a minute per tenant (the edge's hot path).
pub async fn check_delivery(state: &AppState, tenant: Uuid) -> Result<(), Problem> {
    if let Some((at, over)) = state.delivery_gate.lock().unwrap().get(&tenant).copied()
        && at.elapsed() < Duration::from_secs(60)
    {
        return if over { Err(limit("delivered minutes", FREE_DELIVERED_MINUTES, FREE_DELIVERED_MINUTES)) } else { Ok(()) };
    }
    let over = plan(state, tenant).await? == "free" && month_usage(state, tenant).await?.1 >= FREE_DELIVERED_MINUTES;
    state.delivery_gate.lock().unwrap().insert(tenant, (std::time::Instant::now(), over));
    if over {
        return Err(limit("delivered minutes", FREE_DELIVERED_MINUTES, FREE_DELIVERED_MINUTES));
    }
    Ok(())
}

/// `GET /v1/billing`
pub async fn get(State(state): State<AppState>, auth: AuthContext) -> Result<Json<Value>, Problem> {
    let mut tx = state.db.tenant_read_tx(auth.tenant_id).await?;
    let b = accounts::billing(&mut tx, auth.tenant_id).await?;
    tx.commit().await?;
    let (encoded, delivered) = month_usage(&state, auth.tenant_id).await?;
    let free = b.plan == "free";
    Ok(Json(json!({
        "plan": b.plan,
        "month": {"encoded_minutes": encoded, "delivered_minutes": delivered},
        "limits": if free { json!({"encoded_minutes": FREE_ENCODED_MINUTES, "delivered_minutes": FREE_DELIVERED_MINUTES}) } else { Value::Null },
        "stripe": {"customer": b.stripe_customer_id, "subscription": b.stripe_subscription_id, "configured": state.config.stripe.is_some()},
        "usage_reported_through": b.billing_reported_through.map(ts),
    })))
}

fn stripe(state: &AppState) -> Result<&StripeConfig, Problem> {
    state.config.stripe.as_ref().ok_or_else(|| {
        Problem::new(StatusCode::SERVICE_UNAVAILABLE, "billing.not_configured", "Billing unavailable")
            .detail("this Tessera has no Stripe keys (TESSERA_STRIPE_SECRET_KEY, TESSERA_STRIPE_WEBHOOK_SECRET, TESSERA_STRIPE_PRICE_PRO)")
    })
}

async fn stripe_post(cfg: &StripeConfig, path: &str, form: &[(String, String)], idempotency: Option<&str>) -> Result<Value, Problem> {
    let mut req = reqwest::Client::new()
        .post(format!("{}{path}", cfg.api_base.trim_end_matches('/')))
        .basic_auth(cfg.secret_key.expose(), Some(""))
        .timeout(Duration::from_secs(20))
        .form(form);
    if let Some(k) = idempotency {
        req = req.header("Idempotency-Key", k);
    }
    let r = req
        .send()
        .await
        .map_err(|e| Problem::new(StatusCode::BAD_GATEWAY, "billing.stripe_unreachable", "Stripe unreachable").detail(e.without_url().to_string()))?;
    let status = r.status();
    let v: Value = r.json().await.unwrap_or_default();
    if !status.is_success() {
        return Err(Problem::new(StatusCode::BAD_GATEWAY, "billing.stripe_error", "Stripe refused the request")
            .detail(v["error"]["message"].as_str().unwrap_or("unknown error").to_string()));
    }
    Ok(v)
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Checkout {
    pub plan: String,
}

/// `POST /v1/billing/checkout {plan: "pro"}`: a Stripe Checkout page for the plan.
pub async fn checkout(State(state): State<AppState>, auth: AuthContext, ApiJson(req): ApiJson<Checkout>) -> Result<impl IntoResponse, Problem> {
    let cfg = stripe(&state)?;
    if req.plan != "pro" {
        return Err(Problem::invalid("billing.invalid", vec![FieldError::new("plan", "pro")]));
    }
    let mut tx = state.db.tenant_read_tx(auth.tenant_id).await?;
    let b = accounts::billing(&mut tx, auth.tenant_id).await?;
    let email = match auth.user_id {
        Some(u) => accounts::get_user(&mut tx, auth.tenant_id, u).await?.map(|u| u.email),
        None => None,
    };
    tx.commit().await?;
    if b.plan == "pro" {
        return Err(Problem::new(StatusCode::CONFLICT, "billing.already_subscribed", "Already on pro"));
    }
    let mut form = vec![
        ("mode".to_string(), "subscription".to_string()),
        ("line_items[0][price]".into(), cfg.price_pro.clone()),
        ("line_items[0][quantity]".into(), "1".into()),
        ("client_reference_id".into(), auth.tenant_id.to_string()),
        ("metadata[tenant_id]".into(), auth.tenant_id.to_string()),
        ("success_url".into(), format!("{}?billing=success", cfg.return_url)),
        ("cancel_url".into(), format!("{}?billing=cancelled", cfg.return_url)),
    ];
    match (&b.stripe_customer_id, email) {
        (Some(c), _) => form.push(("customer".into(), c.clone())),
        (None, Some(e)) => form.push(("customer_email".into(), e)),
        _ => {}
    }
    let s = stripe_post(cfg, "/v1/checkout/sessions", &form, None).await?;
    Ok((StatusCode::CREATED, Json(json!({"id": s["id"], "url": s["url"]}))))
}

/// Stripe's webhook signature: `Stripe-Signature: t=<unix>,v1=<hex hmac>` over
/// `"<t>.<body>"`, five minutes of tolerance.
pub fn stripe_signature_ok(secret: &str, header: &str, body: &[u8], now: i64) -> bool {
    let mut t = None;
    let mut sigs = vec![];
    for part in header.split(',') {
        match part.split_once('=') {
            Some(("t", v)) => t = v.parse::<i64>().ok(),
            Some(("v1", v)) => sigs.push(v.to_string()),
            _ => {}
        }
    }
    let Some(t) = t else { return false };
    if (now - t).abs() > 300 {
        return false;
    }
    let mut mac = Hmac::<Sha256>::new_from_slice(secret.as_bytes()).expect("any key length");
    mac.update(format!("{t}.").as_bytes());
    mac.update(body);
    let want = hex::encode(mac.finalize().into_bytes());
    sigs.iter().any(|s| s.len() == want.len() && s.bytes().zip(want.bytes()).fold(0u8, |a, (x, y)| a | (x ^ y)) == 0)
}

/// `POST /stripe/webhook`: plan changes from Stripe.
pub async fn stripe_webhook(State(state): State<AppState>, headers: HeaderMap, body: axum::body::Bytes) -> Result<impl IntoResponse, Problem> {
    let cfg = stripe(&state)?;
    let sig = headers.get("stripe-signature").and_then(|v| v.to_str().ok()).unwrap_or_default();
    if !stripe_signature_ok(cfg.webhook_secret.expose(), sig, &body, OffsetDateTime::now_utc().unix_timestamp()) {
        return Err(Problem::new(StatusCode::BAD_REQUEST, "billing.bad_signature", "Bad signature"));
    }
    let ev: Value = serde_json::from_slice(&body).map_err(|_| Problem::new(StatusCode::BAD_REQUEST, "billing.bad_event", "Not JSON"))?;
    let obj = &ev["data"]["object"];
    match ev["type"].as_str().unwrap_or_default() {
        "checkout.session.completed" => {
            let tenant = obj["client_reference_id"]
                .as_str()
                .or_else(|| obj["metadata"]["tenant_id"].as_str())
                .and_then(|t| t.parse::<Uuid>().ok());
            if let Some(tenant) = tenant {
                let mut tx = state.db.tenant_tx(tenant).await?;
                accounts::set_billing(&mut tx, tenant, "pro", obj["customer"].as_str(), obj["subscription"].as_str()).await?;
                tx.commit().await?;
                state.delivery_gate.lock().unwrap().remove(&tenant);
                tracing::info!(tenant = %tenant, "plan: pro (Stripe checkout completed)");
            }
        }
        kind @ ("customer.subscription.deleted" | "customer.subscription.updated") => {
            let ended = kind == "customer.subscription.deleted"
                || matches!(obj["status"].as_str(), Some("canceled" | "unpaid" | "incomplete_expired"));
            if let (true, Some(customer)) = (ended, obj["customer"].as_str()) {
                let mut c = state.db.pool().acquire().await?;
                let tenant = accounts::tenant_by_stripe_customer(&mut c, customer).await?;
                drop(c);
                if let Some(tenant) = tenant {
                    let mut tx = state.db.tenant_tx(tenant).await?;
                    accounts::set_billing(&mut tx, tenant, "free", None, None).await?;
                    tx.commit().await?;
                    tracing::info!(tenant = %tenant, "plan: free (Stripe subscription ended)");
                }
            }
        }
        _ => {}
    }
    Ok(StatusCode::NO_CONTENT)
}

/// Report paid tenants' usage since the last report to Stripe meters.
pub async fn report_usage(state: &AppState) -> Result<usize, Problem> {
    let Some(cfg) = state.config.stripe.clone() else { return Ok(0) };
    let mut c = state.db.pool().acquire().await?;
    let tenants = accounts::billable_tenants(&mut c).await?;
    drop(c);
    let mut reported = 0;
    for tenant in tenants {
        let mut tx = state.db.tenant_read_tx(tenant).await?;
        let b = accounts::billing(&mut tx, tenant).await?;
        let now = OffsetDateTime::now_utc();
        let from = b.billing_reported_through.unwrap_or(now);
        let encoded = accounts::usage_total(&mut tx, tenant, usage::ENCODE_SOURCE_MINUTES, from, now).await?;
        let delivered = accounts::usage_total(&mut tx, tenant, usage::DELIVERY_BYTES, from, now).await? / BYTES_PER_DELIVERED_MINUTE;
        tx.commit().await?;
        let Some(customer) = b.stripe_customer_id else { continue };
        for (meter, value) in [("tessera_encoded_minutes", encoded), ("tessera_delivered_minutes", delivered)] {
            if value <= 0.0 {
                continue;
            }
            let id = format!("{tenant}-{meter}-{}-{}", from.unix_timestamp(), now.unix_timestamp());
            let form = vec![
                ("event_name".to_string(), meter.to_string()),
                ("payload[stripe_customer_id]".into(), customer.clone()),
                ("payload[value]".into(), format!("{:.0}", value.ceil())),
                ("timestamp".into(), now.unix_timestamp().to_string()),
                ("identifier".into(), id.clone()),
            ];
            stripe_post(&cfg, "/v1/billing/meter_events", &form, Some(&id)).await?;
            reported += 1;
        }
        let mut tx = state.db.tenant_tx(tenant).await?;
        accounts::set_reported_through(&mut tx, tenant, now).await?;
        tx.commit().await?;
    }
    Ok(reported)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stripe_signatures() {
        let body = br#"{"id":"evt_1"}"#;
        let mut mac = Hmac::<Sha256>::new_from_slice(b"whsec_test").unwrap();
        mac.update(b"1700000000.");
        mac.update(body);
        let sig = hex::encode(mac.finalize().into_bytes());
        let header = format!("t=1700000000,v1={sig}");
        assert!(stripe_signature_ok("whsec_test", &header, body, 1_700_000_100));
        assert!(!stripe_signature_ok("whsec_test", &header, body, 1_700_000_400), "too old");
        assert!(!stripe_signature_ok("whsec_other", &header, body, 1_700_000_100));
        assert!(!stripe_signature_ok("whsec_test", "t=1700000000", body, 1_700_000_100));
    }
}
