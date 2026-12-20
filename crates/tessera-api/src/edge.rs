//! The playback edge (spec: "Playback: Ed25519 JWS tokens, manifest rewriting with
//! derived segment tokens, CDN configuration as code"; Phase 1 week 11: "Signed
//! playback works; expired token rejected at the edge").
//!
//! In production this sits behind (or runs inside) the CDN; Phase 1 delivers
//! directly from the customer's bucket. Routes:
//!
//! | Path | Auth |
//! |---|---|
//! | `/{playback_id}.m3u8`, `/{playback_id}.mpd` | viewer token `?token=` (signed IDs, `aud` `v`) |
//! | `/{playback_id}/thumbnail.jpg`, `/{playback_id}/storyboard.vtt` | viewer token (`aud` `t`) |
//! | `/{playback_id}/{hls,cmaf,thumbs,dash}/...` | derived token `?t=` from a rewritten playlist |
//!
//! The viewer token is checked once, on the entry manifest. Every URI in the
//! playlists the edge serves carries a derived token pinned to the revision the
//! session started on, valid until the viewer token's expiry plus the asset's
//! duration (a session started just before expiry can finish). Segment objects
//! are immutable and cacheable; rewritten playlists are not.
//!
//! Lazy and archive assets: sessions and rung plays feed the demand counters
//! ([`crate::demand`]) that materialize rungs.

use std::collections::HashMap;
use std::sync::Arc;

use axum::Router;
use axum::body::Body;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use tessera_connector::{Connection, ConnectorError};
use tessera_core::RevisionState;
use tessera_db::{assets, connections, playback, revisions};
use tessera_tokens::{TokenError, check_derived_full, derive, resolve, rewrite_playlist};
use uuid::Uuid;

use crate::problem::Problem;
use crate::state::AppState;

pub fn router(state: AppState) -> Router {
    Router::new()
        .route("/{name}", get(entry_logged))
        .route("/{pid}/beacon", axum::routing::post(beacon).options(beacon_preflight))
        .route("/{pid}/{*path}", get(object_logged))
        .fallback(|| async { Problem::not_found("route") })
        .with_state(state)
}

/// Short-lived cache of resolved playback ids and checked revisions.
#[derive(Default)]
pub struct EdgeCache {
    targets: std::sync::Mutex<HashMap<String, (std::time::Instant, Arc<Target>)>>,
    revisions: std::sync::Mutex<HashMap<(String, Uuid), std::time::Instant>>,
    /// Last time this node recorded a play of (revision, rung).
    pub plays: std::sync::Mutex<HashMap<(Uuid, String), std::time::Instant>>,
    /// QoE beacons per session in the current minute (rate limit).
    beacons: std::sync::Mutex<HashMap<String, (std::time::Instant, u32)>>,
}

impl EdgeCache {
    fn target(&self, pid: &str) -> Option<Arc<Target>> {
        let m = self.targets.lock().unwrap();
        m.get(pid).filter(|(at, _)| at.elapsed() < TARGET_TTL).map(|(_, t)| t.clone())
    }

    fn put_target(&self, pid: &str, t: Arc<Target>) {
        let mut m = self.targets.lock().unwrap();
        if m.len() > 100_000 {
            m.clear();
        }
        m.insert(pid.to_string(), (std::time::Instant::now(), t));
    }

    fn revision_ok(&self, pid: &str, rev: Uuid) -> bool {
        let m = self.revisions.lock().unwrap();
        m.get(&(pid.to_string(), rev)).is_some_and(|at| at.elapsed() < TARGET_TTL)
    }

    fn put_revision(&self, pid: &str, rev: Uuid) {
        let mut m = self.revisions.lock().unwrap();
        if m.len() > 100_000 {
            m.clear();
        }
        m.insert((pid.to_string(), rev), std::time::Instant::now());
    }

    /// Forget everything (a playback id was disabled or an asset deleted).
    pub fn invalidate(&self) {
        self.targets.lock().unwrap().clear();
        self.revisions.lock().unwrap().clear();
    }
}

fn now() -> i64 {
    time::OffsetDateTime::now_utc().unix_timestamp()
}

fn forbidden(e: TokenError) -> Problem {
    Problem::new(StatusCode::FORBIDDEN, e.code(), "Playback not allowed").detail(e.to_string())
}

#[derive(Clone)]
pub struct Target {
    tenant: Uuid,
    asset: Uuid,
    signed: bool,
    origins: Vec<String>,
    current: Option<revisions::RevisionRow>,
    root: String,
    conn: Arc<Connection>,
    duration_s: f64,
    bucket: Option<String>,
    /// Rungs the current revision can still build (lazy and archive).
    pending: Option<Arc<crate::demand::Pending>>,
    /// The tenant's plan (QoE retention).
    plan: String,
}

/// How long a resolved playback id (and a checked revision) is reused. The API
/// invalidates entries at once when it disables an id or deletes an asset; other
/// edge nodes see the change within this window.
pub const TARGET_TTL: std::time::Duration = std::time::Duration::from_secs(5);

async fn target(state: &AppState, pid: &str) -> Result<Arc<Target>, Problem> {
    if pid.len() > 64 || !pid.bytes().all(|b| b.is_ascii_alphanumeric()) {
        return Err(Problem::not_found("playback ID"));
    }
    if let Some(t) = state.edge_cache.target(pid) {
        return Ok(t);
    }
    let t = Arc::new(resolve_target(state, pid).await?);
    state.edge_cache.put_target(pid, t.clone());
    Ok(t)
}

async fn resolve_target(state: &AppState, pid: &str) -> Result<Target, Problem> {
    let mut c = state.db.pool().acquire().await?;
    let found = playback::lookup(&mut c, pid).await?;
    drop(c);
    let Some(p) = found.filter(|p| !p.disabled) else {
        return Err(Problem::not_found("playback ID"));
    };
    let mut tx = state.db.tenant_read_tx(p.tenant_id).await?;
    let asset = assets::get(&mut tx, p.tenant_id, p.asset_id)
        .await?
        .ok_or_else(|| Problem::not_found("playback ID"))?;
    let current = match asset.current_revision_id {
        Some(r) => revisions::get(&mut tx, p.tenant_id, r).await?,
        None => None,
    };
    let plan = tessera_db::tenants::get(&mut tx, p.tenant_id)
        .await?
        .map(|t| t.plan)
        .unwrap_or_else(|| "free".into());
    let conn_row = connections::get(&mut tx, p.tenant_id, asset.connection_id)
        .await?
        .ok_or_else(|| Problem::not_found("playback ID"))?;
    // Tier B (a drive): media is delivered from D3 only; the drive connection is not
    // even opened, so a revoked, offline or emptied drive does not affect playback.
    // Tier C through the agent: D3 holds the only copy until write-back (week 28).
    let d3 = state.config.d3.as_ref().filter(|_| tessera_core::model::read_once(&conn_row.provider, &conn_row.tier));
    let (conn, root) = match d3 {
        Some(d3) => (d3.conn.clone(), tessera_connector::d3::D3::tenant_root(p.tenant_id)),
        None => {
            let conn = match state.cached_connection(p.tenant_id, conn_row.id) {
                Some(c) => c,
                None => {
                    let dek = state.tenant_dek(&mut tx, p.tenant_id).await?;
                    let (c, _) = crate::verify::open_row(&conn_row, &dek, false)?;
                    let c = Arc::new(c);
                    state.cache_connection(p.tenant_id, conn_row.id, c.clone());
                    c
                }
            };
            (conn, conn_row.root.clone())
        }
    };
    tx.commit().await?;
    let duration_s = asset
        .metadata
        .as_ref()
        .and_then(|m| m.0["duration_s"].as_f64())
        .unwrap_or(0.0);
    let pending = current.as_ref().and_then(|r| crate::demand::pending(&asset, r)).map(Arc::new);
    Ok(Target {
        pending,
        plan,
        tenant: p.tenant_id,
        asset: p.asset_id,
        signed: p.policy == "signed",
        origins: p.allowed_origins,
        current,
        bucket: conn_row.options.0.get("bucket").and_then(|b| b.as_str()).map(str::to_string).filter(|_| d3.is_none()),
        root,
        conn,
        duration_s,
    })
}

/// CORS: `*` when the playback id has no origin list; otherwise only listed origins
/// (requests without an Origin header, from native players, pass).
fn cors(t: &Target, headers: &HeaderMap) -> Result<Option<HeaderValue>, Problem> {
    if t.origins.is_empty() {
        return Ok(Some(HeaderValue::from_static("*")));
    }
    match headers.get(header::ORIGIN).and_then(|o| o.to_str().ok()) {
        None => Ok(None),
        Some(o) if t.origins.iter().any(|a| a == o) => Ok(HeaderValue::from_str(o).ok()),
        Some(_) => Err(Problem::new(
            StatusCode::FORBIDDEN,
            "playback.origin_not_allowed",
            "Origin not allowed",
        )),
    }
}

/// Check the viewer token (signed ids) and return the derived-token expiry.
async fn viewer(state: &AppState, t: &Target, pid: &str, token: Option<&String>, aud: &str) -> Result<i64, Problem> {
    let tail = t.duration_s.ceil() as i64 + 60;
    if !t.signed {
        return Ok(now() + 24 * 3600);
    }
    let token = token.ok_or_else(|| {
        Problem::new(StatusCode::FORBIDDEN, "token.missing", "Playback not allowed")
            .detail("this playback ID is signed: pass ?token=<viewer token>")
    })?;
    let kid = tessera_tokens::key_id(token).map_err(forbidden)?;
    let mut tx = state.db.tenant_read_tx(t.tenant).await?;
    let key = playback::get_signing_key(&mut tx, t.tenant, &kid).await?;
    tx.commit().await?;
    let key = key
        .filter(|k| k.revoked_at.is_none())
        .and_then(|k| <[u8; 32]>::try_from(k.public_key.as_slice()).ok())
        .ok_or_else(|| forbidden(TokenError::UnknownKey))?;
    let claims = tessera_tokens::verify(token, &key, pid, aud, now()).map_err(forbidden)?;
    Ok(claims.exp + tail)
}

/// Where a revision's media objects are fetched from, and with which token: the CDN
/// when it fronts this asset's bucket, else this edge.
fn media_base(state: &AppState, t: &Target, pid: &str, rev: Uuid, exp: i64, derived: &str) -> (String, String) {
    match &state.config.cdn {
        Some(cdn) if t.bucket.as_deref() == Some(cdn.bucket.as_str()) => {
            let prefix = format!("{}/{}/{}", t.root, t.asset, rev);
            (
                format!("{}/{prefix}", cdn.base_url.trim_end_matches('/')),
                tessera_tokens::cdn_token(&cdn.key, &format!("{prefix}/"), exp),
            )
        }
        _ => (format!("/{pid}"), derived.to_string()),
    }
}

fn playable(t: &Target) -> Result<Uuid, Problem> {
    match &t.current {
        Some(r) if r.state().is_some_and(RevisionState::is_playable) && r.commit_generation >= 1 => Ok(r.id),
        _ => Err(Problem::new(
            StatusCode::CONFLICT,
            "playback.not_ready",
            "Not ready",
        )
        .detail("the asset has no playable revision yet")),
    }
}

fn content_type(path: &str) -> &'static str {
    match path.rsplit('.').next().unwrap_or("") {
        "m3u8" => "application/vnd.apple.mpegurl",
        "mpd" => "application/dash+xml",
        "m4s" => "video/iso.segment",
        "mp4" => "video/mp4",
        "jpg" => "image/jpeg",
        "vtt" => "text/vtt",
        "json" => "application/json",
        _ => "application/octet-stream",
    }
}

fn respond(body: Vec<u8>, path: &str, immutable: bool, cors: Option<HeaderValue>) -> Response {
    let mut r = Response::new(Body::from(body));
    let h = r.headers_mut();
    h.insert(header::CONTENT_TYPE, HeaderValue::from_static(content_type(path)));
    h.insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
    h.insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static(if immutable {
            "public, max-age=31536000, immutable"
        } else {
            "private, no-store"
        }),
    );
    if let Some(o) = cors {
        h.insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, o);
    }
    r
}

async fn read(t: &Target, revision: Uuid, path: &str) -> Result<Vec<u8>, Problem> {
    let full = format!("{}/{}/{}/{}", t.root, t.asset, revision, path);
    match t.conn.read_all(&full).await {
        Ok(b) => Ok(b.to_vec()),
        Err(ConnectorError::NotFound(_)) => Err(Problem::not_found("object")),
        Err(e) => {
            tracing::warn!(error = %e.type_code(), "edge origin read failed");
            Err(Problem::new(StatusCode::BAD_GATEWAY, e.type_code(), "Origin error"))
        }
    }
}

/// Beacon fields kept (spec: "startup time, rebuffer count and duration, bitrate
/// switches, dropped frames, fatal errors, rung and CDN used"). Counters are running
/// totals for the session.
const BEACON_FIELDS: &[&str] = &[
    "startup_ms", "watch_ms", "rebuffer_count", "rebuffer_ms", "bitrate", "bitrate_switches", "rung",
    "dropped_frames", "error", "cdn", "position_s", "player", "format", "width", "height",
];
const BEACONS_PER_SESSION_MINUTE: u32 = 30;

/// `POST /{playback_id}/beacon`: a QoE beacon from the player. Send it as text
/// (`navigator.sendBeacon`), so browsers need no CORS preflight.
async fn beacon(
    State(state): State<AppState>,
    Path(pid): Path<String>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> Result<Response, Problem> {
    let t = target(&state, &pid).await?;
    let cors = cors(&t, &headers)?;
    let bad = |m: &str| Problem::new(StatusCode::BAD_REQUEST, "beacon.invalid", "Invalid beacon").detail(m.to_string());
    if body.len() > 8192 {
        return Err(bad("larger than 8 KiB"));
    }
    let v: serde_json::Value = serde_json::from_slice(&body).map_err(|_| bad("not JSON"))?;
    let session = v["session_id"].as_str().unwrap_or_default();
    if !(8..=64).contains(&session.len()) || !session.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_') {
        return Err(bad("session_id: 8-64 letters, digits, - or _"));
    }
    let event = v["event"].as_str().unwrap_or_default();
    if !tessera_db::qoe::EVENTS.contains(&event) {
        return Err(bad("event: start, heartbeat, rebuffer, bitrate, error or end"));
    }
    {
        let mut m = state.edge_cache.beacons.lock().unwrap();
        if m.len() > 200_000 {
            m.clear();
        }
        let e = m.entry(session.to_string()).or_insert((std::time::Instant::now(), 0));
        if e.0.elapsed() > std::time::Duration::from_secs(60) {
            *e = (std::time::Instant::now(), 0);
        }
        e.1 += 1;
        if e.1 > BEACONS_PER_SESSION_MINUTE {
            return Err(Problem::new(StatusCode::TOO_MANY_REQUESTS, "beacon.rate_limited", "Too many beacons"));
        }
    }
    if let Some(a) = &state.config.analytics {
        let row = beacon_row(a, &t, &pid, session, event, &v, &headers);
        a.beacons.push(&row);
        return Ok(no_content(cors));
    }
    let data: serde_json::Map<String, serde_json::Value> = BEACON_FIELDS
        .iter()
        .filter_map(|k| {
            let x = v.get(*k)?;
            let ok = x.is_number() || x.as_str().is_some_and(|s| s.len() <= 200);
            ok.then(|| (k.to_string(), x.clone()))
        })
        .collect();
    let mut tx = state.db.tenant_tx(t.tenant).await?;
    tessera_db::qoe::insert(&mut tx, t.tenant, t.asset, &pid, session, event, &serde_json::Value::Object(data)).await?;
    tx.commit().await?;
    Ok(no_content(cors))
}

fn no_content(cors: Option<HeaderValue>) -> Response {
    let mut r = Response::new(Body::empty());
    *r.status_mut() = StatusCode::NO_CONTENT;
    if let Some(o) = cors {
        r.headers_mut().insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, o);
    }
    r
}

fn header_str<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers.get(name).and_then(|v| v.to_str().ok())
}

/// A pseudonymous viewer id (spec: "QoE data keyed by pseudonymous viewer IDs"):
/// whatever the player sends is hashed with the tenant id, so the stored value
/// cannot be joined across tenants or reversed to an email or account id.
fn viewer_id(tenant: Uuid, raw: &str) -> String {
    use sha2::Digest;
    if raw.is_empty() {
        return String::new();
    }
    let h = sha2::Sha256::new().chain_update(tenant.as_bytes()).chain_update(raw.as_bytes()).finalize();
    hex::encode(&h[..16])
}

fn beacon_row(
    a: &tessera_analytics::Analytics,
    t: &Target,
    pid: &str,
    session: &str,
    event: &str,
    v: &serde_json::Value,
    headers: &HeaderMap,
) -> tessera_analytics::BeaconRow {
    let num = |k: &str| v.get(k).and_then(serde_json::Value::as_f64).filter(|n| n.is_finite() && *n >= 0.0);
    let text = |k: &str, max: usize| -> String {
        v.get(k).and_then(serde_json::Value::as_str).map(|s| s.chars().take(max).collect()).unwrap_or_default()
    };
    let client = tessera_analytics::client_info::classify(header_str(headers, "user-agent").unwrap_or_default());
    // `as` from f64 saturates at the target type's bounds.
    tessera_analytics::BeaconRow {
        tenant_id: t.tenant,
        asset_id: t.asset,
        playback_id: pid.to_string(),
        session_id: session.to_string(),
        viewer_id: viewer_id(t.tenant, &text("viewer_id", 128)),
        event: event.to_string(),
        received_at: tessera_analytics::ch_time(time::OffsetDateTime::now_utc()),
        startup_ms: num("startup_ms").map(|n| n as u32),
        watch_ms: num("watch_ms").unwrap_or(0.0) as u64,
        rebuffer_count: num("rebuffer_count").unwrap_or(0.0) as u32,
        rebuffer_ms: num("rebuffer_ms").unwrap_or(0.0) as u64,
        bitrate: num("bitrate").unwrap_or(0.0) as u32,
        bitrate_switches: num("bitrate_switches").unwrap_or(0.0) as u32,
        rung: text("rung", 32),
        dropped_frames: num("dropped_frames").unwrap_or(0.0) as u32,
        error: text("error", 200),
        cdn: text("cdn", 64),
        position_s: num("position_s").unwrap_or(0.0) as f32,
        player: text("player", 64),
        format: text("format", 16),
        width: num("width").unwrap_or(0.0) as u16,
        height: num("height").unwrap_or(0.0) as u16,
        device: client.device.into(),
        os: client.os.into(),
        browser: client.browser.into(),
        country: tessera_analytics::client_info::country_from(|h| header_str(headers, h)).unwrap_or_default(),
        region: a.region.clone(),
        retention_days: tessera_analytics::schema::raw_retention_days(&t.plan),
    }
}

/// Media and manifest requests that carry CMCD (CTA-5004) are logged with their
/// outcome: the per-request session context the spec asks of the shield and CDN.
async fn record_cmcd(
    state: &AppState,
    pid: &str,
    path: &str,
    q: &HashMap<String, String>,
    headers: &HeaderMap,
    (status, bytes): (u16, u64),
    started: std::time::Instant,
) {
    let Some(a) = &state.config.analytics else {
        return;
    };
    let Some(c) = tessera_analytics::cmcd::Cmcd::from_request(q.get("CMCD").map(String::as_str), |h| header_str(headers, h)) else {
        return;
    };
    let Ok(t) = target(state, pid).await else {
        return;
    };
    let client = tessera_analytics::client_info::classify(header_str(headers, "user-agent").unwrap_or_default());
    let row = tessera_analytics::CmcdRow {
        tenant_id: t.tenant,
        asset_id: t.asset,
        playback_id: pid.to_string(),
        received_at: tessera_analytics::ch_time(time::OffsetDateTime::now_utc()),
        source: "edge".into(),
        node: a.node.clone(),
        region: a.region.clone(),
        path: path.chars().take(256).collect(),
        status,
        bytes,
        duration_ms: started.elapsed().as_millis().min(u32::MAX as u128) as u32,
        device: client.device.into(),
        os: client.os.into(),
        browser: client.browser.into(),
        country: tessera_analytics::client_info::country_from(|h| header_str(headers, h)).unwrap_or_default(),
        retention_days: tessera_analytics::schema::cmcd_retention_days(&t.plan),
        ..Default::default()
    }
    .with_cmcd(&c);
    a.cmcd.push(&row);
}

/// Status and body size of a response (computed before any await: a `Response`
/// is not `Sync`).
fn outcome(r: &Result<Response, Problem>) -> (u16, u64) {
    use axum::body::HttpBody;
    match r {
        Ok(resp) => (resp.status().as_u16(), resp.body().size_hint().exact().unwrap_or(0)),
        Err(p) => (p.status.as_u16(), 0),
    }
}

async fn entry_logged(
    State(state): State<AppState>,
    Path(name): Path<String>,
    Query(q): Query<HashMap<String, String>>,
    headers: HeaderMap,
) -> Result<Response, Problem> {
    let started = std::time::Instant::now();
    let r = entry(&state, &name, &q, &headers).await;
    if state.config.analytics.is_some()
        && let Some((pid, _)) = name.rsplit_once('.')
    {
        record_cmcd(&state, pid, &name, &q, &headers, outcome(&r), started).await;
    }
    r
}

async fn object_logged(
    State(state): State<AppState>,
    Path((pid, path)): Path<(String, String)>,
    Query(q): Query<HashMap<String, String>>,
    headers: HeaderMap,
) -> Result<Response, Problem> {
    let started = std::time::Instant::now();
    let r = object(&state, &pid, &path, &q, &headers).await;
    if state.config.analytics.is_some() {
        record_cmcd(&state, &pid, &path, &q, &headers, outcome(&r), started).await;
    }
    r
}

async fn beacon_preflight(State(state): State<AppState>, Path(pid): Path<String>, headers: HeaderMap) -> Result<Response, Problem> {
    let t = target(&state, &pid).await?;
    let cors = cors(&t, &headers)?;
    let mut r = Response::new(Body::empty());
    *r.status_mut() = StatusCode::NO_CONTENT;
    let h = r.headers_mut();
    if let Some(o) = cors {
        h.insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, o);
    }
    h.insert(header::ACCESS_CONTROL_ALLOW_METHODS, HeaderValue::from_static("POST"));
    h.insert(header::ACCESS_CONTROL_ALLOW_HEADERS, HeaderValue::from_static("content-type"));
    Ok(r)
}

/// A `Range` request on a media object: 206 with `Content-Range`, or 416.
async fn read_range(
    state: &AppState,
    t: &Target,
    revision: Uuid,
    path: &str,
    range: &str,
    cors: Option<HeaderValue>,
) -> Result<Response, Problem> {
    let full = format!("{}/{}/{}/{}", t.root, t.asset, revision, path);
    let origin = |e: ConnectorError| match e {
        ConnectorError::NotFound(_) => Problem::not_found("object"),
        e => Problem::new(StatusCode::BAD_GATEWAY, e.type_code(), "Origin error"),
    };
    let size = t.conn.stat(&full).await.map_err(origin)?.content_length();
    let (a, b) = match tessera_rangeproxy::parse_range(range, size) {
        tessera_rangeproxy::RangeSpec::Partial(a, b) => (a, b),
        tessera_rangeproxy::RangeSpec::Full => (0, size.saturating_sub(1)),
        tessera_rangeproxy::RangeSpec::Unsatisfiable => {
            let mut r = Response::new(Body::empty());
            *r.status_mut() = StatusCode::RANGE_NOT_SATISFIABLE;
            if let Ok(v) = HeaderValue::from_str(&format!("bytes */{size}")) {
                r.headers_mut().insert(header::CONTENT_RANGE, v);
            }
            return Ok(r);
        }
    };
    let body = t.conn.read_range(&full, a, b - a + 1).await.map_err(origin)?;
    state.meter_delivery(t.tenant, t.asset, body.len());
    let mut r = respond(body.to_vec(), path, true, cors);
    *r.status_mut() = StatusCode::PARTIAL_CONTENT;
    if let Ok(v) = HeaderValue::from_str(&format!("bytes {a}-{b}/{size}")) {
        r.headers_mut().insert(header::CONTENT_RANGE, v);
    }
    Ok(r)
}

/// Rewrite the relative URIs of a DASH MPD: segment templates
/// (`initialization`/`media` attributes) and `<BaseURL>` elements (captions).
fn rewrite_mpd(text: &str, prefix: &str, token: &str) -> String {
    let mut out = String::with_capacity(text.len() + 512);
    let mut rest = text;
    loop {
        let next = [("initialization=\"", "\""), ("media=\"", "\""), ("sourceURL=\"", "\""), ("<BaseURL>", "</BaseURL>")]
            .iter()
            .filter_map(|(open, close)| rest.find(open).map(|i| (i, open.len(), *close)))
            .min_by_key(|(i, ..)| *i);
        let Some((i, olen, close)) = next else {
            out.push_str(rest);
            return out;
        };
        let v = i + olen;
        let Some(end) = rest[v..].find(close) else {
            out.push_str(rest);
            return out;
        };
        out.push_str(&rest[..v]);
        match resolve("dash", &rest[v..v + end]) {
            Some(p) => out.push_str(&format!("{prefix}/{p}?t={token}")),
            None => out.push_str(&rest[v..v + end]),
        }
        rest = &rest[v + end..];
    }
}

async fn entry(state: &AppState, name: &str, q: &HashMap<String, String>, headers: &HeaderMap) -> Result<Response, Problem> {
    let state = state.clone();
    let (pid, kind) = match name.rsplit_once('.') {
        Some((p, "m3u8")) => (p.to_string(), "hls"),
        Some((p, "mpd")) => (p.to_string(), "dash"),
        _ => return Err(Problem::not_found("route")),
    };
    let t = target(&state, &pid).await?;
    let cors = cors(&t, headers)?;
    let exp = viewer(&state, &t, &pid, q.get("token"), "v").await?;
    crate::billing::check_delivery(&state, t.tenant).await?;
    let rev = playable(&t)?;
    if let Some(p) = t.pending.as_ref().filter(|p| p.revision == rev) {
        crate::demand::on_session(&state, p.clone());
    }
    let token = derive(&state.config.edge_key, &pid, rev, exp);
    let prefix = format!("/{pid}");
    let (path, body) = if kind == "hls" {
        let text = String::from_utf8_lossy(&read(&t, rev, "hls/master.m3u8").await?).into_owned();
        ("master.m3u8", rewrite_playlist(&text, "hls/master.m3u8", &prefix, &token))
    } else {
        let text = String::from_utf8_lossy(&read(&t, rev, "dash/manifest.mpd").await?).into_owned();
        let (base, media_token) = media_base(&state, &t, &pid, rev, exp, &token);
        ("manifest.mpd", rewrite_mpd(&text, &base, &media_token))
    };
    state.meter_delivery(t.tenant, t.asset, body.len());
    Ok(respond(body.into_bytes(), path, false, cors))
}

async fn object(state: &AppState, pid: &str, path: &str, q: &HashMap<String, String>, headers: &HeaderMap) -> Result<Response, Problem> {
    let (state, pid, path) = (state.clone(), pid.to_string(), path.to_string());
    let t = target(&state, &pid).await?;
    let cors = cors(&t, headers)?;
    // Thumbnail entry points take the viewer token directly.
    if path == "thumbnail.jpg" || path == "storyboard.vtt" {
        let exp = viewer(&state, &t, &pid, q.get("token"), "t").await?;
        let rev = playable(&t)?;
        if path == "thumbnail.jpg" {
            let b = read(&t, rev, "thumbs/poster.jpg").await?;
            state.meter_delivery(t.tenant, t.asset, b.len());
            return Ok(respond(b, &path, false, cors));
        }
        let token = derive(&state.config.edge_key, &pid, rev, exp);
        let (base, media_token) = media_base(&state, &t, &pid, rev, exp, &token);
        let vtt = String::from_utf8_lossy(&read(&t, rev, "thumbs/sprite.vtt").await?)
            .replace("sprite_", &format!("{base}/thumbs/sprite_"))
            .replace(".jpg#", &format!(".jpg?t={media_token}#"));
        state.meter_delivery(t.tenant, t.asset, vtt.len());
        return Ok(respond(vtt.into_bytes(), &path, false, cors));
    }
    let derived = q.get("t").ok_or_else(|| forbidden(TokenError::Malformed))?;
    let (rev, exp) = check_derived_full(&state.config.edge_key, &pid, derived, now()).map_err(forbidden)?;
    let allowed = ["hls/", "cmaf/", "thumbs/", "dash/", "captions/"].iter().any(|p| path.starts_with(p));
    if !allowed || resolve("", &path).as_deref() != Some(path.as_str()) {
        return Err(Problem::not_found("object"));
    }
    // The pinned revision must belong to this playback id's asset and be playable.
    if !state.edge_cache.revision_ok(&pid, rev) {
        let mut tx = state.db.tenant_read_tx(t.tenant).await?;
        let r = revisions::get(&mut tx, t.tenant, rev).await?;
        tx.commit().await?;
        let ok = r.is_some_and(|r| {
            r.asset_id == t.asset
                && r.purged_at.is_none()
                && (r.state().is_some_and(RevisionState::is_playable) || r.state == "superseded")
        });
        if !ok {
            return Err(Problem::not_found("object"));
        }
        state.edge_cache.put_revision(&pid, rev);
    }
    if let Some(rung) = crate::demand::rung_of(&path) {
        let pending = t.pending.clone().filter(|p| p.revision == rev);
        crate::demand::on_rung_played(&state, t.tenant, rev, rung, pending);
    }
    // Tier B/C chunk files are byte-range addressed: serve ranges.
    if !path.ends_with(".m3u8")
        && let Some(range) = headers.get(header::RANGE).and_then(|v| v.to_str().ok())
    {
        return read_range(&state, &t, rev, &path, range, cors).await;
    }
    let body = read(&t, rev, &path).await?;
    if path.ends_with(".m3u8") {
        let text = String::from_utf8_lossy(&body).into_owned();
        // Media and subtitle playlists list media objects: CDN or edge.
        let (base, media_token) = media_base(&state, &t, &pid, rev, exp, derived);
        let out = rewrite_playlist(&text, &path, &base, &media_token);
        state.meter_delivery(t.tenant, t.asset, out.len());
        return Ok(respond(out.into_bytes(), &path, false, cors));
    }
    state.meter_delivery(t.tenant, t.asset, body.len());
    Ok(respond(body, &path, true, cors).into_response())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mpd_rewrite() {
        let mpd = r#"<SegmentTemplate timescale="90000" initialization="../cmaf/720p/init.mp4" media="../cmaf/720p/seg_$Number%05d$.m4s" startNumber="1">"#;
        let out = rewrite_mpd(mpd, "/p/X", "TOK");
        assert!(out.contains(r#"initialization="/p/X/cmaf/720p/init.mp4?t=TOK""#), "{out}");
        assert!(out.contains(r#"media="/p/X/cmaf/720p/seg_$Number%05d$.m4s?t=TOK""#), "{out}");
        let list = rewrite_mpd(r#"<Initialization sourceURL="../cmaf/360p/init.mp4"/><SegmentURL media="../cmaf/360p/chunk_00001.mp4" mediaRange="0-99"/>"#, "/p/X", "TOK");
        assert!(list.contains(r#"sourceURL="/p/X/cmaf/360p/init.mp4?t=TOK""#), "{list}");
        assert!(list.contains(r#"media="/p/X/cmaf/360p/chunk_00001.mp4?t=TOK" mediaRange="0-99""#), "{list}");
        let cc = rewrite_mpd("<BaseURL>../captions/cc_fra_3.vtt</BaseURL>", "/p/X", "TOK");
        assert_eq!(cc, "<BaseURL>/p/X/captions/cc_fra_3.vtt?t=TOK</BaseURL>");
    }
}
