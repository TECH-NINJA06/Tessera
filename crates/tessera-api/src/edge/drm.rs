//! The edge's DRM endpoints (design review: `tessera_drm`): license URLs for a viewer session, ClearKey licenses, and
//! the Widevine, PlayReady and FairPlay proxies that authorize a request before forwarding it to the vendor.

use axum::body::Bytes;
use serde_json::json;
use tessera_drm::DrmSystem;

use super::*;

fn no_drm() -> Problem {
    Problem::new(StatusCode::NOT_FOUND, "drm.not_protected", "Not protected").detail("this playback ID's asset is not DRM-protected")
}

/// The public base of this edge: `edge_base_url`, else the request's own host.
pub(super) fn public_base(state: &AppState, headers: &HeaderMap) -> String {
    if let Some(b) = &state.config.edge_base_url {
        return b.trim_end_matches('/').to_string();
    }
    let host = header_str(headers, "host").unwrap_or("localhost");
    let proto = header_str(headers, "x-forwarded-proto").unwrap_or("http");
    format!("{proto}://{host}")
}

/// A license token for a viewer session: at most [`tessera_drm::LICENSE_TTL_S`], never past the session's expiry.
fn license_token(state: &AppState, pid: &str, rev: Uuid, kid: &[u8; 16], session_exp: i64) -> (String, i64) {
    let exp = session_exp.min(now() + tessera_drm::LICENSE_TTL_S);
    (tessera_tokens::derive_license(&state.config.edge_key, pid, rev, kid, exp), exp)
}

fn license_url(base: &str, pid: &str, s: DrmSystem, lt: &str) -> String {
    format!("{base}/{pid}/drm/{}?lt={lt}", s.as_str())
}

/// DASH: a `dashif:Laurl` in each system's `ContentProtection`, bound to this session.
pub(super) fn with_license_urls(mpd: &str, base: &str, pid: &str, lt: &str) -> String {
    let mut out = String::with_capacity(mpd.len() + 1024);
    let mut rest = mpd;
    const OPEN: &str = "<ContentProtection schemeIdUri=\"urn:uuid:";
    while let Some(i) = rest.find(OPEN) {
        let id = &rest[i + OPEN.len()..];
        let system = id.get(..36).and_then(tessera_drm::kid_bytes).and_then(|b| DrmSystem::from_system_id(&b)).filter(|s| *s != DrmSystem::FairPlay);
        let Some(end) = rest[i..].find("</ContentProtection>").map(|e| i + e) else { break };
        out.push_str(&rest[..end]);
        if let Some(s) = system {
            out.push_str(&format!("<dashif:Laurl>{}</dashif:Laurl>", license_url(base, pid, s, lt)));
        }
        rest = &rest[end..];
        out.push_str("</ContentProtection>");
        rest = &rest["</ContentProtection>".len()..];
    }
    out.push_str(rest);
    out
}

/// The session's license token for a DRM manifest (its `cenc:default_KID`), if it is one.
pub(super) fn manifest_license_token(state: &AppState, pid: &str, rev: Uuid, exp: i64, mpd: &str) -> Option<String> {
    let at = mpd.find("cenc:default_KID=\"")? + "cenc:default_KID=\"".len();
    let kid = tessera_drm::kid_bytes(mpd.get(at..at + 36)?)?;
    Some(license_token(state, pid, rev, &kid, exp).0)
}

/// `GET /{playback_id}/drm?token=<viewer token>`: the key systems and their license URLs for this session.
pub(super) async fn config(
    State(state): State<AppState>,
    Path(pid): Path<String>,
    Query(q): Query<HashMap<String, String>>,
    headers: HeaderMap,
) -> Result<Response, Problem> {
    let t = target(&state, &pid).await?;
    let cors = cors(&t, &headers)?;
    let exp = viewer(&state, &t, &pid, q.get("token"), "v").await?;
    let rev = playable(&t)?;
    let mut tx = state.db.tenant_read_tx(t.tenant).await?;
    let row = tessera_db::drm::get(&mut tx, t.tenant, t.asset).await?;
    tx.commit().await?;
    let row = row.ok_or_else(no_drm)?;
    let kid = *row.kid.as_bytes();
    let (lt, lexp) = license_token(&state, &pid, rev, &kid, exp);
    let base = public_base(&state, &headers);
    let mut systems = serde_json::Map::new();
    for s in row.systems.iter().filter_map(|s| DrmSystem::parse(s)) {
        let available = !s.commercial() || state.config.drm.licenses.upstream(s).is_some();
        let mut v = json!({"system": s.as_str(), "license_url": license_url(&base, &pid, s, &lt), "available": available});
        if s == DrmSystem::FairPlay {
            v["certificate_url"] = json!(format!("{base}/{pid}/drm/fairplay/certificate?lt={lt}"));
        }
        systems.insert(s.key_system().into(), v);
    }
    let body = json!({"kid": row.kid, "scheme": "cbcs", "license_token": lt, "expires_at": lexp, "key_systems": systems});
    Ok(respond(body.to_string().into_bytes(), "drm.json", false, cors))
}

/// Check a license token against the playback id, its asset's playable revision and the asset's key id.
async fn authorize(state: &AppState, t: &Target, pid: &str, q: &HashMap<String, String>, system: DrmSystem) -> Result<tessera_db::drm::KeyRow, Problem> {
    let lt = q.get("lt").ok_or_else(|| Problem::new(StatusCode::FORBIDDEN, "token.missing", "License not allowed").detail("pass ?lt=<license token> from /{playback_id}/drm"))?;
    let mut checked = Err(TokenError::Malformed);
    for k in state.config.edge_keys() {
        checked = tessera_tokens::check_license(k, pid, lt, now());
        if !matches!(checked, Err(TokenError::BadSignature | TokenError::Malformed)) {
            break;
        }
    }
    let (rev, kid, _) = checked.map_err(forbidden)?;
    let mut tx = state.db.tenant_read_tx(t.tenant).await?;
    let r = revisions::get(&mut tx, t.tenant, rev).await?;
    let row = tessera_db::drm::get(&mut tx, t.tenant, t.asset).await?;
    tx.commit().await?;
    let live = r.is_some_and(|r| r.asset_id == t.asset && r.purged_at.is_none() && (r.state().is_some_and(RevisionState::is_playable) || r.state == "superseded"));
    let row = row.filter(|_| live).ok_or_else(|| forbidden(TokenError::WrongSubject))?;
    if *row.kid.as_bytes() != kid {
        return Err(forbidden(TokenError::WrongSubject));
    }
    if !row.systems.iter().any(|s| s == system.as_str()) {
        return Err(Problem::new(StatusCode::NOT_FOUND, "drm.system_not_enabled", "DRM system not enabled").detail(format!("the asset was not packaged for {}", system.as_str())));
    }
    Ok(row)
}

fn license_response(body: Vec<u8>, content_type: &str, cors: Option<HeaderValue>) -> Response {
    let mut r = respond(body, "license.bin", false, cors);
    if let Ok(v) = HeaderValue::from_str(content_type) {
        r.headers_mut().insert(header::CONTENT_TYPE, v);
    }
    r
}

/// `POST /{playback_id}/drm/{system}?lt=<license token>`: a ClearKey license, or a vendor license through the proxy.
pub(super) async fn license(
    State(state): State<AppState>,
    Path((pid, system)): Path<(String, String)>,
    Query(q): Query<HashMap<String, String>>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response, Problem> {
    let system = DrmSystem::parse(&system).ok_or_else(|| Problem::not_found("DRM system"))?;
    let t = target(&state, &pid).await?;
    let cors = cors(&t, &headers)?;
    let row = authorize(&state, &t, &pid, &q, system).await?;
    if system == DrmSystem::ClearKey {
        let kids = tessera_drm::clearkey::parse_request(&body).map_err(|m| Problem::bad_request("drm.bad_license_request", m))?;
        if kids.iter().any(|k| k != row.kid.as_bytes()) {
            return Err(forbidden(TokenError::WrongSubject));
        }
        let (_, key) = crate::drm::open_key(&state, t.tenant, t.asset).await?.ok_or_else(no_drm)?;
        let license = tessera_drm::clearkey::license(row.kid.as_bytes(), &key);
        return Ok(license_response(serde_json::to_vec(&license).expect("license serializes"), "application/json", cors));
    }
    let up = state.config.drm.licenses.upstream(system).ok_or_else(|| not_configured(system))?;
    forward(&state, reqwest::Method::POST, &up.url, Some((header_str(&headers, "content-type"), body.to_vec())), &row, cors).await
}

fn not_configured(system: DrmSystem) -> Problem {
    Problem::new(StatusCode::NOT_IMPLEMENTED, "drm.provider_not_configured", "License server not configured")
        .detail(format!("{} licenses come from a multi-DRM vendor; none is configured on this edge", system.as_str()))
        .with("system", system.as_str())
}

/// Send an authorized request to the vendor; its answer goes back as is.
async fn forward(state: &AppState, method: reqwest::Method, url: &str, body: Option<(Option<&str>, Vec<u8>)>, row: &tessera_db::drm::KeyRow, cors: Option<HeaderValue>) -> Result<Response, Problem> {
    let mut r = shield_http().request(method, url).header("x-tessera-kid", row.kid.to_string()).header("x-tessera-content-id", row.asset_id.to_string());
    if let Some((n, v)) = &state.config.drm.licenses.header {
        r = r.header(n.as_str(), v.expose());
    }
    if let Some((ct, b)) = body {
        r = r.header("content-type", ct.unwrap_or("application/octet-stream")).body(b);
    }
    let resp = r.send().await.map_err(|e| Problem::new(StatusCode::BAD_GATEWAY, "drm.license_server_failed", "License server failed").detail(e.to_string()))?;
    let status = StatusCode::from_u16(resp.status().as_u16()).unwrap_or(StatusCode::BAD_GATEWAY);
    let ct = resp.headers().get("content-type").and_then(|v| v.to_str().ok()).unwrap_or("application/octet-stream").to_string();
    let bytes = resp.bytes().await.map_err(|e| Problem::new(StatusCode::BAD_GATEWAY, "drm.license_server_failed", "License server failed").detail(e.to_string()))?;
    let mut out = license_response(bytes.to_vec(), &ct, cors);
    *out.status_mut() = status;
    Ok(out)
}

/// `GET /{playback_id}/drm/fairplay/certificate?lt=`: the FairPlay application certificate Safari asks for first.
pub(super) async fn fairplay_certificate(
    State(state): State<AppState>,
    Path(pid): Path<String>,
    Query(q): Query<HashMap<String, String>>,
    headers: HeaderMap,
) -> Result<Response, Problem> {
    let t = target(&state, &pid).await?;
    let cors = cors(&t, &headers)?;
    let row = authorize(&state, &t, &pid, &q, DrmSystem::FairPlay).await?;
    let up = state.config.drm.licenses.fairplay_certificate.as_ref().ok_or_else(|| not_configured(DrmSystem::FairPlay))?;
    forward(&state, reqwest::Method::GET, &up.url, None, &row, cors).await
}

/// CORS preflight of license requests (EME sends them with a content type).
pub(super) async fn preflight(State(state): State<AppState>, Path((pid, _)): Path<(String, String)>, headers: HeaderMap) -> Result<Response, Problem> {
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
    h.insert(header::ACCESS_CONTROL_MAX_AGE, HeaderValue::from_static("600"));
    Ok(r)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dash_license_urls_per_system() {
        let mpd = "<AdaptationSet>\n<ContentProtection schemeIdUri=\"urn:mpeg:dash:mp4protection:2011\" value=\"cbcs\" cenc:default_KID=\"0dc3ec4f-7683-548b-81e7-3c64e582e136\"/>\n<ContentProtection schemeIdUri=\"urn:uuid:edef8ba9-79d6-4ace-a3c8-27dcd51d21ed\" value=\"Widevine\"><cenc:pssh>AA</cenc:pssh></ContentProtection>\n<ContentProtection schemeIdUri=\"urn:uuid:e2719d58-a985-b3c9-781a-b030af78d30e\" value=\"ClearKey1.0\"></ContentProtection>\n</AdaptationSet>";
        let out = with_license_urls(mpd, "https://e.example", "P", "LT");
        assert!(out.contains("<cenc:pssh>AA</cenc:pssh><dashif:Laurl>https://e.example/P/drm/widevine?lt=LT</dashif:Laurl></ContentProtection>"), "{out}");
        assert!(out.contains("value=\"ClearKey1.0\"><dashif:Laurl>https://e.example/P/drm/clearkey?lt=LT</dashif:Laurl></ContentProtection>\n</AdaptationSet>"), "{out}");
        assert_eq!(with_license_urls("<MPD/>", "b", "P", "LT"), "<MPD/>");
    }
}
