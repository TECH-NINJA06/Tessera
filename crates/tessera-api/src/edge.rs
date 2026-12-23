//! The playback edge (spec: "Playback: Ed25519 JWS tokens, manifest rewriting with derived segment tokens, CDN
//! configuration as code"; Phase 1 week 11: "Signed playback works; expired token rejected at the edge").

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
use tessera_tokens::{TokenError, derive, resolve, rewrite_playlist};
use uuid::Uuid;

use crate::problem::Problem;
use crate::state::AppState;

pub(crate) mod clip;
mod device;
mod drm;

// Phase 5: live playback ids.
pub(crate) mod live;
// Phase 5: live clipping (the DVR window as a segment table).
pub(crate) mod live_clip;
mod p2p;

pub fn router(state: AppState) -> Router {
    Router::new()
        .route("/_health", get(|| async { "ok" }))
        .route("/{name}", get(entry_logged).options(device::entry_preflight))
        .route("/{pid}/steering", get(steering))
        .route("/{pid}/p2p", get(p2p::config))
        .route("/{pid}/p2p/{rung}", get(p2p::hashes))
        .route("/{pid}/beacon", axum::routing::post(beacon).options(beacon_preflight))
        .route("/{pid}/drm", get(drm::config))
        .route("/{pid}/drm/fairplay/certificate", get(drm::fairplay_certificate))
        .route("/{pid}/drm/{system}", axum::routing::post(drm::license).options(drm::preflight))
        .route("/{pid}/{*path}", get(object_logged).options(device::object_preflight))
        .fallback(|| async { Problem::not_found("route") })
        .layer(axum::middleware::from_fn(crate::metrics::edge_layer))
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
    /// The connection media is read from, and its provider (origin outages).
    conn_id: Uuid,
    provider: String,
    duration_s: f64,
    bucket: Option<String>,
    /// Rungs the current revision can still build (lazy and archive).
    pending: Option<Arc<crate::demand::Pending>>,
    /// The tenant's plan (QoE retention).
    plan: String,
    /// The connection's home region's shield, and the shield path of `root`
    /// (`/t/<tenant>/<connection>/<root>`).
    shield: Option<(crate::state::ShieldCluster, String)>,
    /// A saved clip's playback id: `current` is the clip's pinned revision.
    clip: Option<Arc<tessera_db::clips::ClipRow>>,
}

/// How long a resolved playback id (and a checked revision) is reused. The API invalidates entries at once when it
/// disables an id or deletes an asset; other edge nodes see the change within this window.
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
    let mut c = state.db.replica_conn().await?;
    let mut found = playback::lookup(&mut c, pid).await?;
    drop(c);
    if found.is_none() && state.db.has_replica() {
        // Created a moment ago: the replica may not have it yet.
        let mut c = state.db.pool().acquire().await?;
        found = playback::lookup(&mut c, pid).await?;
    }
    let Some(p) = found.filter(|p| !p.disabled) else {
        return Err(Problem::not_found("playback ID"));
    };
    let clip = match p.clip_id {
        Some(id) => Some(clip::row(state, p.tenant_id, id).await?),
        None => None,
    };
    let origins = device::with_receivers(&state.config, p.allowed_origins);
    open_target(state, p.tenant_id, p.asset_id, p.policy == "signed", origins, clip).await
}

/// The asset's media location and current revision (a clip's: its pinned revision).
async fn open_target(
    state: &AppState,
    tenant: Uuid,
    asset_id: Uuid,
    signed: bool,
    origins: Vec<String>,
    clip: Option<tessera_db::clips::ClipRow>,
) -> Result<Target, Problem> {
    let mut tx = state.db.replica_read_tx(tenant).await?;
    let asset = assets::get(&mut tx, tenant, asset_id)
        .await?
        .ok_or_else(|| Problem::not_found("playback ID"))?;
    let current = match clip.as_ref().map(|c| c.revision_id).or(asset.current_revision_id) {
        Some(r) => revisions::get(&mut tx, tenant, r).await?,
        None => None,
    };
    let (plan, allowed) = tessera_db::tenants::get(&mut tx, tenant)
        .await?
        .map(|t| (t.plan, t.regions_allowed))
        .unwrap_or_else(|| ("free".into(), vec![]));
    let conn_row = connections::get(&mut tx, tenant, asset.connection_id)
        .await?
        .ok_or_else(|| Problem::not_found("playback ID"))?;
    // Drives and agents: media is delivered from the customer's streaming bucket; the drive is not even opened and
    // the agent not asked, so either may be revoked, offline or emptied without viewers noticing.
    let read_once = tessera_core::model::read_once(&conn_row.provider, &conn_row.tier);
    let store = match conn_row.streaming_connection_id.filter(|_| read_once) {
        Some(id) => Some(connections::get(&mut tx, tenant, id).await?.ok_or_else(|| Problem::not_found("playback ID"))?),
        None => None,
    };
    let from = store.as_ref().unwrap_or(&conn_row);
    let home = state.home_of(from);
    let region = home.as_deref();
    // Pinned since: media homed outside the tenant's regions is not read, with a
    // shield (which refuses too) or without one.
    if !tessera_core::region::allows(&allowed, region.unwrap_or("")) {
        return Err(Problem::new(StatusCode::FORBIDDEN, "region.not_allowed", "Region not allowed")
            .detail("the asset's storage is homed outside the tenant's allowed regions"));
    }
    let conn = state.open_connection(&mut tx, from).await?;
    let root = from.root.clone();
    tx.commit().await?;
    // Evicted after idling (opt-in): copy it back from the drive or the agent first.
    if let (true, Some(r)) = (read_once, current.as_ref().filter(|r| r.purged_at.is_none())) {
        crate::d3::ensure_resident(state, tenant, asset_id, &conn_row, r.id).await?;
    }
    let shield = region
        .and_then(|r| state.config.shields.get(r))
        .map(|c| (c.clone(), format!("/t/{}/{}/{root}", tenant, from.id)));
    let duration_s = asset
        .metadata
        .as_ref()
        .and_then(|m| m.0["duration_s"].as_f64())
        .unwrap_or(0.0);
    // Clips never build rungs: they play only what the revision already has.
    let pending = current.as_ref().filter(|_| clip.is_none()).and_then(|r| crate::demand::pending(&asset, r)).map(Arc::new);
    let duration_s = clip.as_ref().map_or(duration_s, |c| c.end_s - c.start_s);
    Ok(Target {
        pending,
        plan,
        tenant,
        asset: asset_id,
        signed,
        origins,
        current,
        bucket: from.options.0.get("bucket").and_then(|b| b.as_str()).map(str::to_string),
        root,
        conn,
        conn_id: from.id,
        provider: from.provider.clone(),
        duration_s,
        shield,
        clip: clip.map(Arc::new),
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
    // Phase 5: a Tessera-minted device token (`GET /v1/playback-ids/{id}/device-url`) for receivers without headers.
    if tessera_tokens::device::is_device_token(token) {
        return crate::tv::check_device(&state.config, pid, token, now()).map(|(_, exp)| exp + tail).map_err(forbidden);
    }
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
        // Clips stay on the edge, which enforces their segment scope.
        Some(cdn) if t.bucket.as_deref() == Some(cdn.bucket.as_str()) && t.clip.is_none() => {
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
    if t.clip.is_some() {
        return clip::playable(t);
    }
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
        // Cast receivers (Shaka) read these on byte-range media.
        h.insert(header::ACCESS_CONTROL_EXPOSE_HEADERS, HeaderValue::from_static(device::EXPOSE_HEADERS));
    }
    r
}

/// The span of one edge request, in its playback session's sampled trace.
fn edge_span(state: &AppState, t: &Target, session: &str) -> tracing::Span {
    let cx = tessera_telemetry::session_context(session, state.config.playback_trace_sample);
    tessera_telemetry::span("edge.request", cx, t.tenant, None, state.config.regions.local.as_deref().unwrap_or(""), "edge")
}

fn shield_http() -> &'static reqwest::Client {
    static C: std::sync::OnceLock<reqwest::Client> = std::sync::OnceLock::new();
    C.get_or_init(|| {
        reqwest::Client::builder()
            .connect_timeout(std::time::Duration::from_millis(500))
            .timeout(std::time::Duration::from_secs(30))
            .build()
            .expect("http client")
    })
}

/// GET an object through the home region's shield cluster: the node the path hashes to, the next on a connection
/// failure (the cluster routes to the owner).
async fn via_shield(
    state: &AppState,
    (cluster, base): &(crate::state::ShieldCluster, String),
    t: &Target,
    revision: Uuid,
    path: &str,
    range: Option<&str>,
    span: &tracing::Span,
) -> Result<(StatusCode, Option<HeaderValue>, bytes::Bytes), Problem> {
    let object = format!("{base}/{}/{revision}/{path}", t.asset);
    let n = cluster.urls.len();
    let hash = object.bytes().fold(0xcbf2_9ce4_8422_2325u64, |h, b| (h ^ u64::from(b)).wrapping_mul(0x100_0000_01b3));
    let first = (hash % n as u64) as usize;
    let mut last = None;
    for i in 0..n {
        let mut req = shield_http().get(format!("{}{object}", cluster.urls[(first + i) % n]));
        if let Some(k) = &cluster.key {
            req = req.header("x-tessera-shield-key", k);
        }
        if let Some(r) = range {
            req = req.header(header::RANGE, r);
        }
        if let Some(tp) = tessera_telemetry::traceparent(span) {
            req = req.header(tessera_telemetry::TRACEPARENT, tp);
        }
        match req.send().await {
            Ok(resp) => {
                if let Some(c) = resp.headers().get("x-shield").and_then(|v| v.to_str().ok()) {
                    span.record("cache", c);
                }
                let status = resp.status().as_u16();
                // The shield says the customer's storage failed (week 35): report it
                // as theirs, with the provider's error kept for the tenant only.
                if status >= 500 && resp.headers().get("x-shield-cause").is_some_and(|v| v == "customer_origin") {
                    let message = resp.text().await.unwrap_or_default();
                    crate::origin::report(state, t.tenant, t.conn_id, &t.provider, "origin.unavailable", &message).await;
                    return Err(origin_problem("origin.unavailable"));
                }
                if status < 400 {
                    crate::origin::ok(state, t.tenant, t.conn_id).await;
                }
                return match status {
                    200 | 206 | 416 => {
                        let (status, range) = (resp.status(), resp.headers().get(header::CONTENT_RANGE).cloned());
                        match resp.bytes().await {
                            Ok(body) => Ok((status, range, body)),
                            Err(e) => {
                                tracing::warn!(error = %e, "shield node failed mid-response; trying the next");
                                last = Some(e);
                                continue;
                            }
                        }
                    }
                    404 => Err(Problem::not_found("object")),
                    403 => Err(Problem::new(StatusCode::FORBIDDEN, "region.not_allowed", "Region not allowed")
                        .detail("the shield refused: the tenant is not allowed in its region")),
                    503 => Err(Problem::new(StatusCode::SERVICE_UNAVAILABLE, "shield.busy", "Origin budget exhausted")
                        .header(header::RETRY_AFTER, "1")),
                    // A node failing (or going down) answers 5xx: ask the next one.
                    s if s >= 500 && i + 1 < n => {
                        tracing::warn!(status = s, "shield node error; trying the next");
                        continue;
                    }
                    s => Err(Problem::new(StatusCode::BAD_GATEWAY, "shield.error", "Shield error").detail(format!("HTTP {s}"))),
                };
            }
            Err(e) => last = Some(e),
        }
    }
    tracing::warn!(error = ?last, "no shield node of the region answered");
    Err(Problem::new(StatusCode::BAD_GATEWAY, "shield.unavailable", "Shield unavailable"))
}

/// A failure of the customer's storage, as viewers see it: the code and who caused
/// it; the provider's message goes to the tenant only (origin outages).
fn origin_problem(code: impl Into<std::borrow::Cow<'static, str>>) -> Problem {
    Problem::new(StatusCode::BAD_GATEWAY, code, "Origin error").with("source", "customer_storage")
}

/// Report a failed read of the customer's storage and answer with its problem.
/// Tessera's own connector failures (an empty budget) are not the customer's.
async fn origin_failed(state: &AppState, t: &Target, e: ConnectorError) -> Problem {
    if !e.is_customer_origin() {
        return Problem::new(StatusCode::BAD_GATEWAY, e.type_code(), "Origin error");
    }
    crate::origin::report(state, t.tenant, t.conn_id, &t.provider, e.type_code(), &e.to_string()).await;
    origin_problem(e.type_code())
}

async fn read(state: &AppState, t: &Target, revision: Uuid, path: &str, span: &tracing::Span) -> Result<Vec<u8>, Problem> {
    if let Some(s) = &t.shield {
        return via_shield(state, s, t, revision, path, None, span).await.map(|(_, _, b)| b.to_vec());
    }
    let full = format!("{}/{}/{}/{}", t.root, t.asset, revision, path);
    match t.conn.read_all(&full).await {
        Ok(b) => {
            crate::origin::ok(state, t.tenant, t.conn_id).await;
            Ok(b.to_vec())
        }
        Err(ConnectorError::NotFound(_)) => Err(Problem::not_found("object")),
        Err(e) => {
            tracing::warn!(error = %e.type_code(), "edge origin read failed");
            Err(origin_failed(state, t, e).await)
        }
    }
}

/// Beacon fields kept (spec: "startup time, rebuffer count and duration, bitrate switches, dropped frames, fatal
/// errors, rung and CDN used"). Counters are running totals for the session.
const BEACON_FIELDS: &[&str] = &[
    "startup_ms", "watch_ms", "rebuffer_count", "rebuffer_ms", "bitrate", "bitrate_switches", "rung",
    "dropped_frames", "error", "cdn", "position_s", "player", "format", "width", "height", "p2p_bytes", "cdn_bytes", "p2p_rejected",
    // Phase 5: live players report how far behind the encoder they play.
    "live_latency_ms",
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
    let t = match target(&state, &pid).await {
        Err(p) if p.status == StatusCode::NOT_FOUND => live::target(&state, &pid).await?.t.clone(),
        r => r?,
    };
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
    // The player sends `start` once per session, with its startup time (spec: "Video
    // startup time, broadband, CDN warm: p75 under 1.5 s").
    if event == "start"
        && let Some(ms) = v["startup_ms"].as_f64().filter(|ms| (0.0..=600_000.0).contains(ms))
    {
        tessera_metrics::histogram(&tessera_metrics::catalog::VIDEO_STARTUP, &[]).observe(ms / 1000.0);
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

/// A pseudonymous viewer id (spec: "QoE data keyed by pseudonymous viewer IDs"): whatever the player sends is hashed
/// with the tenant id, so the stored value cannot be joined across tenants or reversed to an email or account id.
pub(crate) fn viewer_id(tenant: Uuid, raw: &str) -> String {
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
        p2p_bytes: num("p2p_bytes").unwrap_or(0.0) as u64,
        cdn_bytes: num("cdn_bytes").unwrap_or(0.0) as u64,
        p2p_rejected: num("p2p_rejected").unwrap_or(0.0) as u32,
        live_latency_ms: num("live_latency_ms").unwrap_or(0.0) as u32,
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
    uri: axum::http::Uri,
    headers: HeaderMap,
) -> Result<Response, Problem> {
    let started = std::time::Instant::now();
    let r = object(&state, &pid, &path, &q, uri.query(), &headers).await;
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
    span: &tracing::Span,
) -> Result<Response, Problem> {
    if let Some(s) = &t.shield {
        let (status, content_range, body) = via_shield(state, s, t, revision, path, Some(range), span).await?;
        if status == StatusCode::RANGE_NOT_SATISFIABLE {
            let mut r = Response::new(Body::empty());
            *r.status_mut() = status;
            if let Some(v) = content_range {
                r.headers_mut().insert(header::CONTENT_RANGE, v);
            }
            return Ok(r);
        }
        state.meter_delivery(t.tenant, t.asset, body.len());
        let mut r = respond(body.to_vec(), path, true, cors);
        *r.status_mut() = status;
        if let Some(v) = content_range {
            r.headers_mut().insert(header::CONTENT_RANGE, v);
        }
        return Ok(r);
    }
    let full = format!("{}/{}/{}/{}", t.root, t.asset, revision, path);
    let size = match t.conn.stat(&full).await {
        Ok(m) => m.content_length(),
        Err(ConnectorError::NotFound(_)) => return Err(Problem::not_found("object")),
        Err(e) => return Err(origin_failed(state, t, e).await),
    };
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
    let body = match t.conn.read_range(&full, a, b - a + 1).await {
        Ok(b) => b,
        Err(ConnectorError::NotFound(_)) => return Err(Problem::not_found("object")),
        Err(e) => return Err(origin_failed(state, t, e).await),
    };
    crate::origin::ok(state, t.tenant, t.conn_id).await;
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
pub fn rewrite_mpd(text: &str, prefix: &str, token: &str) -> String {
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
            // No prefix: relative to the MPD-level BaseURLs (content steering).
            Some(p) if prefix.is_empty() => out.push_str(&format!("{p}?t={token}")),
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
    let t = match target(&state, &pid).await {
        Err(p) if p.status == StatusCode::NOT_FOUND => return live::entry(&state, &pid, kind, q, headers).await,
        r => r?,
    };
    let cors = cors(&t, headers)?;
    let exp = viewer(&state, &t, &pid, q.get("token"), "v").await?;
    crate::billing::check_delivery(&state, t.tenant).await?;
    let rev = playable(&t)?;
    if let Some(p) = t.pending.as_ref().filter(|p| p.revision == rev) {
        crate::demand::on_session(&state, p.clone());
    }
    let token = derive(&state.config.edge_key, &pid, rev, exp);
    let span = edge_span(&state, &t, &token);
    let prefix = format!("/{pid}");
    let cdns = crate::cdns::for_tenant(&state, t.tenant).await?;
    let file = if kind == "hls" { "hls/master.m3u8" } else { "dash/manifest.mpd" };
    let text = match &t.clip {
        Some(_) => clip::entry(&state, &t, rev, kind, &span).await?,
        None => String::from_utf8_lossy(&read(&state, &t, rev, file, &span).await?).into_owned(),
    };
    // DRM (DASH): license URLs bound to this session in each ContentProtection.
    let text = match (kind, drm::manifest_license_token(&state, &pid, rev, exp, &text)) {
        ("dash", Some(lt)) => drm::with_license_urls(&text, &drm::public_base(&state, headers), &pid, &lt),
        _ => text,
    };
    let (path, body) = if !cdns.is_empty() {
        (if kind == "hls" { "master.m3u8" } else { "manifest.mpd" }, steered(&state, &cdns, &pid, kind, &text, &token, exp))
    } else if kind == "hls" {
        ("master.m3u8", rewrite_playlist(&text, file, &prefix, &token))
    } else {
        let (base, media_token) = media_base(&state, &t, &pid, rev, exp, &token);
        ("manifest.mpd", rewrite_mpd(&text, &base, &media_token))
    };
    state.meter_delivery(t.tenant, t.asset, body.len());
    Ok(respond(body.into_bytes(), path, false, cors))
}

/// An entry manifest with one pathway (HLS) or service location (DASH) per CDN.
fn steered(state: &AppState, cdns: &[crate::cdns::Cdn], pid: &str, kind: &str, text: &str, token: &str, exp: i64) -> String {
    let order = crate::cdns::order(state, cdns, None, token);
    let default = order.first().map(String::as_str).unwrap_or_default();
    let now = now();
    if kind == "hls" {
        let pathways: Vec<crate::steering::Pathway<'_>> = cdns
            .iter()
            .map(|c| crate::steering::Pathway {
                id: &c.name,
                prefix: format!("{}/{pid}", c.base_url),
                token: format!("{token}&cdn={}{}", c.name, c.query_token(pid, now, exp)),
            })
            .collect();
        return crate::steering::hls_master(text, "hls/master.m3u8", &pathways, &format!("/{pid}/steering?t={token}"), default);
    }
    // One template for every location: it carries each CDN's token (each CDN picks
    // its own by kid).
    let tokens: String = cdns.iter().map(|c| c.query_token(pid, now, exp)).collect();
    let relative = rewrite_mpd(text, "", &format!("{token}{tokens}").replace('&', "&amp;"));
    let locations: Vec<(&str, String)> = cdns.iter().map(|c| (c.name.as_str(), format!("{}/{pid}/", c.base_url))).collect();
    crate::steering::dash_mpd(&relative, &locations, &format!("/{pid}/steering?t={token}&format=dash"), default)
}

/// `GET /{playback_id}/steering?t=<derived>`: the content steering server. Clients add
/// `_HLS_pathway`/`_HLS_throughput` (DASH: `_DASH_pathway`/`_DASH_throughput`);
async fn steering(
    State(state): State<AppState>,
    Path(pid): Path<String>,
    Query(q): Query<HashMap<String, String>>,
    headers: HeaderMap,
) -> Result<Response, Problem> {
    let t = target(&state, &pid).await?;
    let cors = cors(&t, &headers)?;
    let derived = q.get("t").ok_or_else(|| forbidden(TokenError::Malformed))?;
    state.config.check_derived(&pid, derived, now()).map_err(forbidden)?;
    let dash = q.get("format").is_some_and(|f| f == "dash");
    let current = q.get("_HLS_pathway").or_else(|| q.get("_DASH_pathway")).map(|p| p.trim_matches('"'));
    let throughput = q.get("_HLS_throughput").or_else(|| q.get("_DASH_throughput")).and_then(|v| v.parse::<f64>().ok());
    let cdns = crate::cdns::for_tenant(&state, t.tenant).await?;
    if let (Some(cur), Some(bps)) = (current, throughput)
        && let Some(c) = cdns.iter().find(|c| c.name == cur)
    {
        state.cdns.record_throughput(c.id, bps);
    }
    let priority = crate::cdns::order(&state, &cdns, current, derived);
    let reload = format!("/{pid}/steering?t={derived}{}", if dash { "&format=dash" } else { "" });
    let body = crate::steering::manifest(state.config.steering_ttl_s, &priority, &reload, dash).to_string();
    Ok(respond(body.into_bytes(), "steering.json", false, cors))
}

/// CDN tokens presented to the edge must be valid for this CDN-side path: a CAT (any of the request's whose `kid` is
/// one of the tenant's CDN keys) and an HMAC `ct`.
fn check_cdn_tokens(
    cdns: &[crate::cdns::Cdn],
    pid: &str,
    path: &str,
    q: &HashMap<String, String>,
    raw_query: Option<&str>,
    headers: &HeaderMap,
) -> Result<(), Problem> {
    use tessera_tokens::cat;
    let now = now();
    let tokens = cat::from_request(raw_query, header_str(headers, cat::HEADER));
    if !tokens.is_empty() {
        let mut first_err = None;
        let mut known = false;
        for tok in &tokens {
            let Some((cdn, key)) = cat::key_id(tok).ok().and_then(|kid| cdns.iter().find_map(|c| c.key(&kid).map(|k| (c, k)))) else {
                continue;
            };
            known = true;
            let seen = format!("{}/{pid}/{path}", cdn.base_path);
            match cat::validate(tok, key, &cat::Request::path(&seen), now, None) {
                Ok(_) => {
                    first_err = None;
                    break;
                }
                Err(e) => {
                    first_err.get_or_insert(e);
                }
            }
        }
        if !known {
            return Err(forbidden(TokenError::UnknownKey));
        }
        if let Some(e) = first_err {
            return Err(forbidden(e));
        }
    }
    // HMAC tokens carry no key id: `cdn` names the CDN in HLS URLs; a DASH template
    // carries every CDN's token, so there any HMAC CDN may own it.
    let cts: Vec<&str> = raw_query.unwrap_or("").split('&').filter_map(|kv| kv.strip_prefix("ct=")).collect();
    if !cts.is_empty() {
        let named = q.get("cdn");
        let mut result = Err(TokenError::UnknownKey);
        'check: for cdn in cdns.iter().filter(|c| c.token_type == "hmac" && named.is_none_or(|n| *n == c.name)) {
            let seen = format!("{}/{pid}/{path}", cdn.base_path);
            for (key, ct) in cdn.keys().flat_map(|k| cts.iter().map(move |ct| (k, ct))) {
                result = tessera_tokens::check_cdn_token_prefix(key, &cdn.prefix(pid), &seen, ct, now);
                if result.is_ok() {
                    break 'check;
                }
            }
        }
        result.map_err(forbidden)?;
    }
    Ok(())
}

async fn object(
    state: &AppState,
    pid: &str,
    path: &str,
    q: &HashMap<String, String>,
    raw_query: Option<&str>,
    headers: &HeaderMap,
) -> Result<Response, Problem> {
    let (state, pid, path) = (state.clone(), pid.to_string(), path.to_string());
    let t = match target(&state, &pid).await {
        Err(p) if p.status == StatusCode::NOT_FOUND => return live::object(&state, &pid, &path, q, headers).await,
        r => r?,
    };
    let cors = cors(&t, headers)?;
    let span = edge_span(&state, &t, q.get("t").or(q.get("token")).map(String::as_str).unwrap_or(&pid));
    // Thumbnail entry points take the viewer token directly.
    if path == "thumbnail.jpg" || path == "storyboard.vtt" {
        let exp = viewer(&state, &t, &pid, q.get("token"), "t").await?;
        let rev = playable(&t)?;
        if path == "thumbnail.jpg" {
            let b = read(&state, &t, rev, "thumbs/poster.jpg", &span).await?;
            state.meter_delivery(t.tenant, t.asset, b.len());
            return Ok(respond(b, &path, false, cors));
        }
        let token = derive(&state.config.edge_key, &pid, rev, exp);
        let (base, media_token) = media_base(&state, &t, &pid, rev, exp, &token);
        let vtt = clip::window(&t, String::from_utf8_lossy(&read(&state, &t, rev, "thumbs/sprite.vtt", &span).await?).into_owned())
            .replace("sprite_", &format!("{base}/thumbs/sprite_"))
            .replace(".jpg#", &format!(".jpg?t={media_token}#"));
        state.meter_delivery(t.tenant, t.asset, vtt.len());
        return Ok(respond(vtt.into_bytes(), &path, false, cors));
    }
    let derived = q.get("t").ok_or_else(|| forbidden(TokenError::Malformed))?;
    let (rev, exp) = state.config.check_derived(&pid, derived, now()).map_err(forbidden)?;
    let allowed = ["hls/", "cmaf/", "thumbs/", "dash/", "captions/"].iter().any(|p| path.starts_with(p));
    if !allowed || resolve("", &path).as_deref() != Some(path.as_str()) {
        return Err(Problem::not_found("object"));
    }
    let presented = raw_query.is_some_and(|r| r.contains("cat=")) || q.contains_key("ct") || headers.contains_key(tessera_tokens::cat::HEADER);
    let cdns = if presented || q.contains_key("cdn") { Some(crate::cdns::for_tenant(&state, t.tenant).await?) } else { None };
    if presented && let Some(c) = &cdns {
        check_cdn_tokens(c, &pid, &path, q, raw_query, headers)?;
    }
    // The pinned revision must belong to this playback id's asset and be playable.
    if !state.edge_cache.revision_ok(&pid, rev) {
        let mut tx = state.db.tenant_read_tx(t.tenant).await?;
        let r = revisions::get(&mut tx, t.tenant, rev).await?;
        tx.commit().await?;
        let live_clip = t.clip.as_ref().is_some_and(|c| c.segment_index.is_some());
        let ok = r.is_some_and(|r| {
            r.asset_id == t.asset
                && r.purged_at.is_none()
                && (r.state().is_some_and(RevisionState::is_playable) || r.state == "superseded" || (live_clip && r.state == "pending"))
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
    let view = match &t.clip {
        Some(_) => Some(clip::scope(&state, &t, rev, &path, headers, &span).await?),
        None => None,
    };
    // Tier B/C chunk files are byte-range addressed: serve ranges (a clip's captions are cut first).
    if !path.ends_with(".m3u8")
        && !(view.is_some() && path.starts_with("captions/"))
        && let Some(range) = headers.get(header::RANGE).and_then(|v| v.to_str().ok())
    {
        return read_range(&state, &t, rev, &path, range, cors, &span).await;
    }
    let body = match view.as_ref().and_then(|v| v.playlist(&path)) {
        Some(generated) => generated.into_bytes(),
        None if view.is_some() && path.ends_with(".m3u8") => return Err(Problem::not_found("object")),
        None => read(&state, &t, rev, &path, &span).await?,
    };
    let body = if view.is_some() && path.starts_with("captions/") { clip::window(&t, String::from_utf8_lossy(&body).into_owned()).into_bytes() } else { body };
    if path.ends_with(".m3u8") {
        let text = String::from_utf8_lossy(&body).into_owned();
        // Media and subtitle playlists list media objects: the CDN this playlist came
        // through (steering pathway), the bucket's CDN, or the edge.
        let via = q.get("cdn").and_then(|n| cdns.as_ref()?.iter().find(|c| &c.name == n).map(|c| (c.name.clone(), c.base_url.clone(), c.query_token(&pid, now(), exp))));
        let (base, media_token) = match via {
            Some((name, base_url, cdn_token)) => (format!("{base_url}/{pid}"), format!("{derived}&cdn={name}{cdn_token}")),
            None => media_base(&state, &t, &pid, rev, exp, derived),
        };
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
