//! Phase 5, smart TV and casting (spec: "Chromecast, AirPlay, Roku and Tizen/webOS guidance; player builds where
//! needed"; "tokens in URL for devices without header support"): device URLs and the Cast Web Receiver.

use std::collections::HashMap;

use axum::Json;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use serde_json::{Value, json};
use tessera_db::playback;
use tessera_tokens::TokenError;
use tessera_tokens::device;

use crate::auth::AuthContext;
use crate::problem::{FieldError, Problem};
use crate::state::{ApiConfig, AppState};
use crate::ts;

pub const DEFAULT_TTL_S: i64 = 3600;
pub const MAX_TTL_S: i64 = 86_400;
pub const MIN_TTL_S: i64 = 60;

/// Origins of Cast receivers the edge allows on playback ids with an origin list: `TESSERA_CAST_RECEIVER_ORIGINS`
/// (comma-separated; `none` for none), else the origin of `TESSERA_PUBLIC_URL`, where `/cast/receiver.html` is served.
pub fn receiver_origins_from_env() -> Vec<String> {
    let var = |k: &str| std::env::var(k).ok().filter(|v| !v.trim().is_empty());
    if let Some(list) = var("TESSERA_CAST_RECEIVER_ORIGINS") {
        return parse_origins(&list);
    }
    var("TESSERA_PUBLIC_URL").and_then(|u| origin_of(&u)).into_iter().collect()
}

pub fn parse_origins(list: &str) -> Vec<String> {
    if list.trim().eq_ignore_ascii_case("none") {
        return vec![];
    }
    list.split(',').filter_map(|o| origin_of(o.trim())).collect()
}

fn origin_of(url: &str) -> Option<String> {
    let u = url::Url::parse(url).ok()?;
    matches!(u.scheme(), "https" | "http").then(|| u.origin().ascii_serialization())
}

/// A device token under any accepted edge key (rotation): (device, expiry).
pub fn check_device(config: &ApiConfig, pid: &str, token: &str, now: i64) -> Result<(String, i64), TokenError> {
    let mut first = None;
    for k in config.edge_keys() {
        match device::check(k, pid, token, now) {
            Ok(v) => return Ok(v),
            Err(TokenError::Expired) => return Err(TokenError::Expired),
            Err(e) => {
                first.get_or_insert(e);
            }
        }
    }
    Err(first.unwrap_or(TokenError::Malformed))
}

fn query_errors(q: &HashMap<String, String>) -> (i64, String, Vec<FieldError>) {
    let mut errs = vec![];
    let ttl = match q.get("ttl") {
        None => DEFAULT_TTL_S,
        Some(v) => match v.parse::<i64>() {
            Ok(n) if (MIN_TTL_S..=MAX_TTL_S).contains(&n) => n,
            _ => {
                errs.push(FieldError::new("ttl", format!("seconds from {MIN_TTL_S} to {MAX_TTL_S}")));
                DEFAULT_TTL_S
            }
        },
    };
    let dev = q.get("device").cloned().unwrap_or_else(|| "other".into());
    if !device::DEVICES.contains(&dev.as_str()) {
        errs.push(FieldError::new("device", format!("one of {}", device::DEVICES.join(", "))));
    }
    for k in q.keys().filter(|k| !["ttl", "device"].contains(&k.as_str())) {
        errs.push(FieldError::new(k.clone(), "unknown parameter"));
    }
    (ttl, dev, errs)
}

/// `GET /v1/playback-ids/{id}/device-url?ttl=&device=`: playback URLs with an embedded device token, for receivers
/// that fetch every playlist and segment themselves with no headers or cookies.
pub async fn device_url(
    State(state): State<AppState>,
    auth: AuthContext,
    Path(id): Path<String>,
    Query(q): Query<HashMap<String, String>>,
) -> Result<Json<Value>, Problem> {
    let (ttl, dev, errs) = query_errors(&q);
    if !errs.is_empty() {
        return Err(Problem::invalid("device_url.invalid", errs));
    }
    let mut tx = state.db.tenant_tx(auth.tenant_id).await?;
    let row = playback::get(&mut tx, auth.tenant_id, &id).await?.ok_or_else(|| Problem::not_found("playback ID"))?;
    tx.commit().await?;
    if row.disabled_at.is_some() {
        return Err(Problem::new(StatusCode::CONFLICT, "playback_id.disabled", "Playback ID disabled"));
    }
    let now = time::OffsetDateTime::now_utc();
    let exp = now.unix_timestamp() + ttl;
    let token = device::mint(&state.config.edge_key, &row.id, &dev, exp);
    let base = state.config.edge_base_url.clone().unwrap_or_default();
    let pid = &row.id;
    Ok(Json(json!({
        "playback_id": pid,
        "policy": row.policy,
        "device": dev,
        "token": token,
        "expires_at": ts(now + time::Duration::seconds(ttl)),
        "hls_url": format!("{base}/{pid}.m3u8?token={token}"),
        "dash_url": format!("{base}/{pid}.mpd?token={token}"),
        "thumbnail_url": format!("{base}/{pid}/thumbnail.jpg?token={token}"),
        "beacon_url": format!("{base}/{pid}/beacon"),
    })))
}

const RECEIVER_HTML: &str = include_str!("../../../tv/cast/receiver.html");
const RECEIVER_JS: &str = include_str!("../../../tv/cast/receiver.js");

/// Google's CAF receiver SDK (and the players it loads) from gstatic; media and beacons from any edge or CDN.
pub const RECEIVER_CSP: &str = "default-src 'self'; script-src 'self' https://www.gstatic.com https://ajax.googleapis.com; \
style-src 'self' 'unsafe-inline' https://www.gstatic.com; img-src * data: blob:; media-src * data: blob:; connect-src *; \
font-src https://fonts.gstatic.com https://www.gstatic.com; worker-src 'self' blob:; frame-ancestors 'none'; object-src 'none'; base-uri 'none'";

fn receiver_asset(body: &'static str, content_type: &'static str) -> Response {
    let mut r = body.into_response();
    let h = r.headers_mut();
    h.insert(header::CONTENT_TYPE, HeaderValue::from_static(content_type));
    h.insert(header::CONTENT_SECURITY_POLICY, HeaderValue::from_static(RECEIVER_CSP));
    h.insert(header::CACHE_CONTROL, HeaderValue::from_static("public, max-age=300"));
    // Cast devices load it as a top-level page; scripts are same-origin. No cookies are set or read.
    h.insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, HeaderValue::from_static("*"));
    r
}

/// `GET /cast/receiver.html`: the Cast Web Receiver to register in the Google Cast SDK Developer Console.
pub async fn receiver_html() -> Response {
    receiver_asset(RECEIVER_HTML, "text/html; charset=utf-8")
}

pub async fn receiver_js() -> Response {
    receiver_asset(RECEIVER_JS, "text/javascript; charset=utf-8")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn origins_and_query() {
        assert_eq!(parse_origins("https://api.example.com/x, http://localhost:8080 ,bad"), ["https://api.example.com", "http://localhost:8080"]);
        assert!(parse_origins("none").is_empty());
        let q = |pairs: &[(&str, &str)]| query_errors(&pairs.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect());
        assert_eq!(q(&[]).0, DEFAULT_TTL_S);
        assert_eq!((q(&[("ttl", "600"), ("device", "roku")]).0, q(&[("device", "roku")]).1.as_str()), (600, "roku"));
        for bad in [&[("ttl", "59")][..], &[("ttl", "86401")], &[("ttl", "x")], &[("device", "toaster")], &[("token", "x")]] {
            assert_eq!(q(bad).2.len(), 1, "{bad:?}");
        }
    }
}
