//! `/v1/cdns`: a tenant's CDNs in front of the playback edge, their token keys and health (Phase 3 week 31: "Common
//! Access Token; second CDN; content steering failover";

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::Json;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD as B64;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tessera_core::vault;
use tessera_db::cdns::{self, CdnRow};
use time::OffsetDateTime;
use uuid::Uuid;
use zeroize::Zeroizing;

use crate::auth::AuthContext;
use crate::extract::{ApiJson, path_id};
use crate::problem::{FieldError, Problem};
use crate::state::AppState;
use crate::steering::Candidate;
use crate::ts;

pub const MAX_CDNS: usize = 8;
/// Consecutive failed probes before a CDN is unhealthy (one success restores it).
pub const PROBE_FAILURES: u32 = 2;
/// Player error ratio (error beacons over all beacons, last two minutes) above which
/// a CDN is unhealthy, once it has at least [`MIN_BEACONS`].
pub const MAX_ERROR_RATIO: f64 = 0.5;
pub const MIN_BEACONS: u64 = 10;
const CACHE_TTL: Duration = crate::edge::TARGET_TTL;

/// A CDN with its live keys, as the edge uses it. Keys never leave this struct
/// except as tokens.
pub struct Cdn {
    pub id: Uuid,
    pub name: String,
    /// Without a trailing slash.
    pub base_url: String,
    /// Path of `base_url` (`""` or `/media`): tokens are scoped below it.
    pub base_path: String,
    pub token_type: String,
    pub priority: i32,
    pub weight: i32,
    pub enabled: bool,
    /// Newest (signing) first.
    keys: Vec<(String, Zeroizing<Vec<u8>>)>,
}

impl Cdn {
    pub fn key(&self, kid: &str) -> Option<&[u8]> {
        self.keys.iter().find(|(k, _)| k == kid).map(|(_, v)| v.as_slice())
    }

    /// Every live key, signing key first.
    pub fn keys(&self) -> impl Iterator<Item = &[u8]> {
        self.keys.iter().map(|(_, k)| k.as_slice())
    }

    /// The path prefix a token for `pid` covers on this CDN.
    pub fn prefix(&self, pid: &str) -> String {
        format!("{}/{pid}/", self.base_path)
    }

    /// `&cat=<CAT>` or `&ct=<HMAC token>` for `pid` until `exp` (empty without a key).
    pub fn query_token(&self, pid: &str, now: i64, exp: i64) -> String {
        let Some((kid, key)) = self.keys.first() else { return String::new() };
        if self.token_type == "hmac" {
            return format!("&ct={}", tessera_tokens::cdn_token(key, &self.prefix(pid), exp));
        }
        let claims = tessera_tokens::cat::Claims::delivery(pid, &self.prefix(pid), now, exp);
        format!("&{}={}", tessera_tokens::cat::QUERY, tessera_tokens::cat::issue(&claims, kid, key))
    }
}

/// What the prober and steering clients have seen of one CDN.
#[derive(Debug, Clone, Default, Serialize)]
pub struct Health {
    pub probe_ok: Option<bool>,
    #[serde(skip)]
    pub probed_at: Option<OffsetDateTime>,
    pub latency_ms: Option<u64>,
    pub consecutive_failures: u32,
    pub error: Option<String>,
    /// Player beacons in the last two minutes (ClickHouse).
    pub beacons: Option<u64>,
    pub beacon_errors: Option<u64>,
    /// Last throughput a steering client reported on this pathway (`_HLS_throughput`).
    pub throughput_kbps: Option<f64>,
}

impl Health {
    pub fn healthy(&self) -> bool {
        let errors = match (self.beacons, self.beacon_errors) {
            (Some(n), Some(e)) if n >= MIN_BEACONS => e as f64 / n as f64 > MAX_ERROR_RATIO,
            _ => false,
        };
        self.probe_ok != Some(false) && !errors
    }
}

/// When a tenant's CDNs were read, and the CDNs.
type CachedCdns = (Instant, Arc<Vec<Cdn>>);

/// Per-process CDN state: tenants' CDN sets (cached like playback targets) and health.
#[derive(Default)]
pub struct Registry {
    tenants: Mutex<HashMap<Uuid, CachedCdns>>,
    health: Mutex<HashMap<Uuid, Health>>,
}

impl Registry {
    pub fn invalidate(&self, tenant: Uuid) {
        self.tenants.lock().unwrap().remove(&tenant);
    }

    pub fn health(&self, id: Uuid) -> Health {
        self.health.lock().unwrap().get(&id).cloned().unwrap_or_default()
    }

    fn update(&self, id: Uuid, f: impl FnOnce(&mut Health)) {
        f(self.health.lock().unwrap().entry(id).or_default());
    }

    pub fn record_throughput(&self, id: Uuid, bits_per_s: f64) {
        if bits_per_s.is_finite() && bits_per_s > 0.0 {
            self.update(id, |h| h.throughput_kbps = Some((bits_per_s / 1000.0).round()));
        }
    }
}

/// A tenant's CDNs with their keys (cached for [`CACHE_TTL`]).
pub async fn for_tenant(state: &AppState, tenant: Uuid) -> Result<Arc<Vec<Cdn>>, Problem> {
    if let Some((at, c)) = state.cdns.tenants.lock().unwrap().get(&tenant)
        && at.elapsed() < CACHE_TTL
    {
        return Ok(c.clone());
    }
    let mut tx = state.db.tenant_read_tx(tenant).await?;
    let rows = cdns::list(&mut tx, tenant).await?;
    let mut out = Vec::with_capacity(rows.len());
    if !rows.is_empty() {
        let keys = cdns::live_keys(&mut tx, tenant).await?;
        let dek = state.tenant_dek(&mut tx, tenant).await?;
        for r in rows {
            let mut ks = vec![];
            for k in keys.iter().filter(|k| k.cdn_id == r.id) {
                let key = vault::open(&dek, &key_aad(tenant, &k.kid), &k.sealed_key).map_err(Problem::internal)?;
                ks.push((k.kid.clone(), key));
            }
            let base_path = url::Url::parse(&r.base_url).map(|u| u.path().trim_end_matches('/').to_string()).unwrap_or_default();
            out.push(Cdn {
                id: r.id,
                base_url: r.base_url.trim_end_matches('/').to_string(),
                base_path,
                name: r.name,
                token_type: r.token_type,
                priority: r.priority,
                weight: r.weight,
                enabled: r.enabled,
                keys: ks,
            });
        }
    }
    tx.commit().await?;
    let out = Arc::new(out);
    state.cdns.tenants.lock().unwrap().insert(tenant, (Instant::now(), out.clone()));
    Ok(out)
}

/// Pathway priority for a session (see [`crate::steering::order`]).
pub fn order(state: &AppState, cdns: &[Cdn], current: Option<&str>, session: &str) -> Vec<String> {
    let cands: Vec<Candidate<'_>> = cdns
        .iter()
        .map(|c| Candidate {
            name: &c.name,
            priority: c.priority,
            weight: c.weight,
            enabled: c.enabled,
            healthy: state.cdns.health(c.id).healthy(),
        })
        .collect();
    crate::steering::order(&cands, current, session)
}

pub(crate) fn key_aad(tenant: Uuid, kid: &str) -> Vec<u8> {
    format!("tessera:cdn-key:v1:{tenant}:{kid}").into_bytes()
}

/// Probe every enabled CDN every `every`; with ClickHouse, also read player errors
/// per CDN.
pub async fn health_loop(state: AppState, every: Duration) {
    let http = probe_client(&state, Duration::from_secs(2).min(every * 4));
    loop {
        if let Err(e) = probe_once(&state, &http).await {
            tracing::warn!(error = %e, "CDN health round failed");
        }
        tokio::time::sleep(every).await;
    }
}

/// The prober's client: public addresses only outside development mode, never a redirect.
pub fn probe_client(state: &AppState, timeout: Duration) -> reqwest::Client {
    let builder = if state.config.dev_mode { reqwest::Client::builder() } else { tessera_connector::egress::public_client() };
    builder.timeout(timeout).redirect(reqwest::redirect::Policy::none()).build().expect("http client")
}

/// One probe round over every enabled CDN.
pub async fn probe_once(state: &AppState, http: &reqwest::Client) -> anyhow::Result<()> {
    let mut c = state.db.pool().acquire().await?;
    let targets = cdns::probe_targets(&mut c).await?;
    drop(c);
    let probes = targets.iter().map(|(id, _, base)| async move {
        let started = Instant::now();
        // Literal addresses skip the resolver (saved URLs were checked already).
        if !state.config.dev_mode && !tessera_connector::egress::literal_ok(base) {
            return (*id, Err("connection failed".to_string()), started.elapsed());
        }
        let r = http.get(format!("{}/_health", base.trim_end_matches('/'))).send().await;
        let outcome = match r {
            Ok(r) if r.status().is_success() => Ok(()),
            Ok(r) => Err(format!("HTTP {}", r.status().as_u16())),
            Err(e) if e.is_timeout() => Err("timeout".to_string()),
            Err(_) => Err("connection failed".to_string()),
        };
        (*id, outcome, started.elapsed())
    });
    for (id, outcome, took) in futures::future::join_all(probes).await {
        state.cdns.update(id, |h| {
            h.probed_at = Some(OffsetDateTime::now_utc());
            h.latency_ms = Some(took.as_millis() as u64);
            match outcome {
                Ok(()) => {
                    h.consecutive_failures = 0;
                    h.error = None;
                    h.probe_ok = Some(true);
                }
                Err(e) => {
                    h.consecutive_failures += 1;
                    h.error = Some(e);
                    if h.consecutive_failures >= PROBE_FAILURES {
                        h.probe_ok = Some(false);
                    }
                }
            }
        });
    }
    if let Some(a) = &state.config.analytics {
        let mut tenants: Vec<Uuid> = targets.iter().map(|t| t.1).collect();
        tenants.sort();
        tenants.dedup();
        for tenant in tenants {
            beacon_signal(state, a, tenant).await?;
        }
    }
    Ok(())
}

#[derive(Deserialize)]
struct BeaconCount {
    cdn: String,
    errors: u64,
    beacons: u64,
}

/// Player error beacons per CDN over the last two minutes.
async fn beacon_signal(state: &AppState, a: &tessera_analytics::Analytics, tenant: Uuid) -> anyhow::Result<()> {
    let rows: Vec<BeaconCount> = a
        .ch
        .query(
            "SELECT cdn, toUInt64(countIf(event = 'error')) AS errors, toUInt64(count()) AS beacons
             FROM beacons
             WHERE tenant_id = {tenant:UUID} AND received_at > now64(3) - INTERVAL 120 SECOND AND cdn != ''
             GROUP BY cdn",
            &[("tenant", tenant.to_string())],
        )
        .await?;
    let cdns = for_tenant(state, tenant).await.map_err(|p| anyhow::anyhow!("{}", p.code))?;
    for c in cdns.iter() {
        let r = rows.iter().find(|r| r.cdn == c.name);
        state.cdns.update(c.id, |h| {
            h.beacons = Some(r.map_or(0, |r| r.beacons));
            h.beacon_errors = Some(r.map_or(0, |r| r.errors));
        });
    }
    Ok(())
}

// ---- API ----

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateCdn {
    pub name: String,
    pub base_url: String,
    #[serde(default)]
    pub token_type: Option<String>,
    #[serde(default)]
    pub priority: Option<i32>,
    #[serde(default)]
    pub weight: Option<i32>,
    #[serde(default)]
    pub enabled: Option<bool>,
    /// The customer's own key (base64url); default: generated and shown once.
    #[serde(default)]
    pub key: Option<tessera_core::SecretString>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PatchCdn {
    pub base_url: Option<String>,
    pub priority: Option<i32>,
    pub weight: Option<i32>,
    pub enabled: Option<bool>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RotateKey {
    pub key: Option<tessera_core::SecretString>,
    /// How long the previous keys keep verifying (default one day).
    pub grace_seconds: Option<i64>,
}

fn invalid(field: &str, message: &str) -> Problem {
    Problem::invalid("cdn.invalid", vec![FieldError::new(field, message)])
}

async fn check_base_url(state: &AppState, raw: &str) -> Result<String, Problem> {
    let u = url::Url::parse(raw).map_err(|_| invalid("base_url", "must be an absolute URL"))?;
    let scheme_ok = u.scheme() == "https" || (state.config.dev_mode && u.scheme() == "http");
    if !scheme_ok || u.host_str().is_none() || u.query().is_some() || u.fragment().is_some() || !u.username().is_empty() || u.password().is_some() {
        return Err(invalid("base_url", "must be https://host[/path], without query, fragment or credentials"));
    }
    if !state.config.dev_mode {
        let origin = format!("https://{}", u.host_str().unwrap_or_default());
        let literal_ok = tessera_connector::provider::check_endpoint(&origin, false).is_ok();
        if !literal_ok || tessera_connector::egress::check_url(u.as_str()).await.is_err() {
            return Err(invalid("base_url", "must be a public host"));
        }
    }
    // The parsed form: quotes and spaces are percent-encoded, so it is safe in manifests.
    Ok(u.as_str().trim_end_matches('/').to_string())
}

fn check_ranges(priority: Option<i32>, weight: Option<i32>) -> Result<(), Problem> {
    if priority.is_some_and(|p| !(0..=100).contains(&p)) {
        return Err(invalid("priority", "must be 0-100 (lower is preferred)"));
    }
    if weight.is_some_and(|w| !(0..=1000).contains(&w)) {
        return Err(invalid("weight", "must be 0-1000"));
    }
    Ok(())
}

/// A key from the request (base64url, 16-64 bytes) or a new random one.
fn key_material(given: Option<&tessera_core::SecretString>) -> Result<(Zeroizing<Vec<u8>>, bool), Problem> {
    match given {
        Some(k) => {
            let raw = Zeroizing::new(B64.decode(k.expose().trim_end_matches('=')).map_err(|_| invalid("key", "must be base64url"))?);
            if !(16..=64).contains(&raw.len()) {
                return Err(invalid("key", "must be 16-64 bytes"));
            }
            Ok((raw, false))
        }
        None => {
            let mut raw = Zeroizing::new(vec![0u8; 32]);
            rand::RngCore::fill_bytes(&mut rand::rng(), &mut raw);
            Ok((raw, true))
        }
    }
}

async fn store_key(
    state: &AppState,
    tx: &mut tessera_db::Tx,
    tenant: Uuid,
    cdn: Uuid,
    given: Option<&tessera_core::SecretString>,
    grace: time::Duration,
) -> Result<(String, Option<tessera_core::SecretString>), Problem> {
    let (raw, generated) = key_material(given)?;
    let kid = format!("ck_{}", tessera_core::ids::random_hex(8));
    let dek = state.tenant_dek(tx, tenant).await?;
    let sealed = vault::seal(&dek, &key_aad(tenant, &kid), &raw);
    cdns::add_key(tx, tenant, cdn, &kid, &sealed, OffsetDateTime::now_utc() + grace).await?;
    Ok((kid, generated.then(|| tessera_core::SecretString::new(B64.encode(&*raw)))))
}

async fn view(state: &AppState, tx: &mut tessera_db::Tx, r: &CdnRow) -> Result<Value, Problem> {
    let keys = cdns::live_keys(tx, r.tenant_id).await?;
    let h = state.cdns.health(r.id);
    let health_state = if !r.enabled {
        "disabled"
    } else if h.probe_ok.is_none() && h.beacons.is_none() {
        "unknown"
    } else if h.healthy() {
        "healthy"
    } else {
        "unhealthy"
    };
    let mut health = serde_json::to_value(&h).unwrap_or(Value::Null);
    health["state"] = health_state.into();
    health["checked_at"] = h.probed_at.map(ts).into();
    Ok(json!({
        "id": r.id,
        "name": r.name,
        "base_url": r.base_url,
        "token_type": r.token_type,
        "token_parameter": if r.token_type == "hmac" { "ct" } else { tessera_tokens::cat::QUERY },
        "priority": r.priority,
        "weight": r.weight,
        "enabled": r.enabled,
        "keys": keys.iter().filter(|k| k.cdn_id == r.id).map(|k| json!({"kid": k.kid, "created_at": ts(k.created_at), "retire_at": k.retire_at.map(ts)})).collect::<Vec<_>>(),
        "health": health,
        "created_at": ts(r.created_at),
        "updated_at": ts(r.updated_at),
    }))
}

pub async fn create(
    State(state): State<AppState>,
    auth: AuthContext,
    ApiJson(body): ApiJson<CreateCdn>,
) -> Result<impl IntoResponse, Problem> {
    let name = body.name.trim();
    let name_ok = (1..=32).contains(&name.len())
        && name.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b"._-".contains(&b))
        && name.as_bytes()[0].is_ascii_alphanumeric();
    if !name_ok {
        return Err(invalid("name", "1-32 of a-z, 0-9, '.', '_', '-', starting with a letter or digit (it is the steering pathway id)"));
    }
    let base_url = check_base_url(&state, &body.base_url).await?;
    let token_type = body.token_type.as_deref().unwrap_or("cat");
    if !["cat", "hmac"].contains(&token_type) {
        return Err(invalid("token_type", "cat or hmac"));
    }
    check_ranges(body.priority, body.weight)?;
    let mut tx = state.db.tenant_tx(auth.tenant_id).await?;
    if cdns::list(&mut tx, auth.tenant_id).await?.len() >= MAX_CDNS {
        return Err(Problem::new(StatusCode::CONFLICT, "cdn.limit_reached", "Too many CDNs").detail(format!("at most {MAX_CDNS} per tenant")));
    }
    let new = cdns::NewCdn {
        id: tessera_core::ids::new_id(),
        name,
        base_url: &base_url,
        token_type,
        priority: body.priority.unwrap_or(1),
        weight: body.weight.unwrap_or(100),
        enabled: body.enabled.unwrap_or(true),
    };
    let row = cdns::insert(&mut tx, auth.tenant_id, &new).await.map_err(|e| {
        if tessera_db::is_unique_violation(&e, "cdns_tenant_id_name_key") {
            Problem::new(StatusCode::CONFLICT, "cdn.name_taken", "Name taken").detail("another CDN has this name")
        } else {
            e.into()
        }
    })?;
    let (kid, key) = store_key(&state, &mut tx, auth.tenant_id, row.id, body.key.as_ref(), time::Duration::ZERO).await?;
    let mut v = view(&state, &mut tx, &row).await?;
    tx.commit().await?;
    state.cdns.invalidate(auth.tenant_id);
    v["kid"] = kid.into();
    if let Some(k) = key {
        // Shown once: configure it in the CDN's token validation.
        v["key"] = k.expose().into();
    }
    Ok((StatusCode::CREATED, Json(v)))
}

pub async fn list(State(state): State<AppState>, auth: AuthContext) -> Result<Json<Value>, Problem> {
    let mut tx = state.db.tenant_tx(auth.tenant_id).await?;
    let rows = cdns::list(&mut tx, auth.tenant_id).await?;
    let mut data = vec![];
    for r in &rows {
        data.push(view(&state, &mut tx, r).await?);
    }
    tx.commit().await?;
    Ok(Json(json!({"data": data, "next_cursor": null})))
}

pub async fn get(State(state): State<AppState>, auth: AuthContext, Path(id): Path<String>) -> Result<Json<Value>, Problem> {
    let id = path_id(&id, "CDN")?;
    let mut tx = state.db.tenant_tx(auth.tenant_id).await?;
    let row = cdns::get(&mut tx, auth.tenant_id, id).await?.ok_or_else(|| Problem::not_found("CDN"))?;
    let v = view(&state, &mut tx, &row).await?;
    tx.commit().await?;
    Ok(Json(v))
}

pub async fn patch(
    State(state): State<AppState>,
    auth: AuthContext,
    Path(id): Path<String>,
    ApiJson(body): ApiJson<PatchCdn>,
) -> Result<Json<Value>, Problem> {
    let id = path_id(&id, "CDN")?;
    let base_url = match body.base_url.as_deref() {
        Some(u) => Some(check_base_url(&state, u).await?),
        None => None,
    };
    check_ranges(body.priority, body.weight)?;
    let mut tx = state.db.tenant_tx(auth.tenant_id).await?;
    let row = cdns::update(&mut tx, auth.tenant_id, id, base_url.as_deref(), body.priority, body.weight, body.enabled)
        .await?
        .ok_or_else(|| Problem::not_found("CDN"))?;
    let v = view(&state, &mut tx, &row).await?;
    tx.commit().await?;
    state.cdns.invalidate(auth.tenant_id);
    if body.enabled.is_some() {
        tracing::info!(cdn = %row.name, enabled = row.enabled, "CDN switched");
    }
    Ok(Json(v))
}

pub async fn delete(State(state): State<AppState>, auth: AuthContext, Path(id): Path<String>) -> Result<Json<Value>, Problem> {
    let id = path_id(&id, "CDN")?;
    let mut tx = state.db.tenant_tx(auth.tenant_id).await?;
    let row = cdns::delete(&mut tx, auth.tenant_id, id).await?.ok_or_else(|| Problem::not_found("CDN"))?;
    tx.commit().await?;
    state.cdns.invalidate(auth.tenant_id);
    Ok(Json(json!({"id": row.id, "name": row.name, "deleted": true})))
}

pub async fn rotate_key(
    State(state): State<AppState>,
    auth: AuthContext,
    Path(id): Path<String>,
    body: bytes::Bytes,
) -> Result<Json<Value>, Problem> {
    let id = path_id(&id, "CDN")?;
    // The body is optional.
    let body: RotateKey = if body.iter().all(u8::is_ascii_whitespace) {
        RotateKey::default()
    } else {
        serde_json::from_slice(&body).map_err(|e| {
            Problem::new(StatusCode::UNPROCESSABLE_ENTITY, "request.invalid_body", "Invalid request body").detail(e.to_string())
        })?
    };
    let grace = body.grace_seconds.unwrap_or(86_400);
    if !(0..=30 * 86_400).contains(&grace) {
        return Err(invalid("grace_seconds", "must be 0-2592000"));
    }
    let mut tx = state.db.tenant_tx(auth.tenant_id).await?;
    let row = cdns::get(&mut tx, auth.tenant_id, id).await?.ok_or_else(|| Problem::not_found("CDN"))?;
    let (kid, key) = store_key(&state, &mut tx, auth.tenant_id, id, body.key.as_ref(), time::Duration::seconds(grace)).await?;
    let mut v = view(&state, &mut tx, &row).await?;
    tx.commit().await?;
    state.cdns.invalidate(auth.tenant_id);
    v["kid"] = kid.into();
    if let Some(k) = key {
        v["key"] = k.expose().into();
    }
    Ok(Json(v))
}
