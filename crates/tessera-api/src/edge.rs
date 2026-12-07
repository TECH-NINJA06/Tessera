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
use tessera_tokens::{TokenError, check_derived, derive, resolve, rewrite_playlist};
use uuid::Uuid;

use crate::problem::Problem;
use crate::state::AppState;

pub fn router(state: AppState) -> Router {
    Router::new()
        .route("/{name}", get(entry))
        .route("/{pid}/{*path}", get(object))
        .fallback(|| async { Problem::not_found("route") })
        .with_state(state)
}

fn now() -> i64 {
    time::OffsetDateTime::now_utc().unix_timestamp()
}

fn forbidden(e: TokenError) -> Problem {
    Problem::new(StatusCode::FORBIDDEN, e.code(), "Playback not allowed").detail(e.to_string())
}

struct Target {
    tenant: Uuid,
    asset: Uuid,
    signed: bool,
    origins: Vec<String>,
    current: Option<revisions::RevisionRow>,
    root: String,
    conn: Arc<Connection>,
    duration_s: f64,
}

async fn target(state: &AppState, pid: &str) -> Result<Target, Problem> {
    if pid.len() > 64 || !pid.bytes().all(|b| b.is_ascii_alphanumeric()) {
        return Err(Problem::not_found("playback ID"));
    }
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
    let conn_row = connections::get(&mut tx, p.tenant_id, asset.connection_id)
        .await?
        .ok_or_else(|| Problem::not_found("playback ID"))?;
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
    tx.commit().await?;
    let duration_s = asset
        .metadata
        .as_ref()
        .and_then(|m| m.0["duration_s"].as_f64())
        .unwrap_or(0.0);
    Ok(Target {
        tenant: p.tenant_id,
        asset: p.asset_id,
        signed: p.policy == "signed",
        origins: p.allowed_origins,
        current,
        root: conn_row.root,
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

/// Rewrite the relative URIs of a DASH MPD (initialization/media templates).
fn rewrite_mpd(text: &str, prefix: &str, token: &str) -> String {
    let mut out = String::with_capacity(text.len() + 512);
    let mut rest = text;
    loop {
        let next = ["initialization=\"", "media=\""]
            .iter()
            .filter_map(|a| rest.find(a).map(|i| (i, a.len())))
            .min();
        let Some((i, alen)) = next else {
            out.push_str(rest);
            return out;
        };
        let v = i + alen;
        let Some(end) = rest[v..].find('"') else {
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

async fn entry(
    State(state): State<AppState>,
    Path(name): Path<String>,
    Query(q): Query<HashMap<String, String>>,
    headers: HeaderMap,
) -> Result<Response, Problem> {
    let (pid, kind) = match name.rsplit_once('.') {
        Some((p, "m3u8")) => (p.to_string(), "hls"),
        Some((p, "mpd")) => (p.to_string(), "dash"),
        _ => return Err(Problem::not_found("route")),
    };
    let t = target(&state, &pid).await?;
    let cors = cors(&t, &headers)?;
    let exp = viewer(&state, &t, &pid, q.get("token"), "v").await?;
    let rev = playable(&t)?;
    let token = derive(&state.config.edge_key, &pid, rev, exp);
    let prefix = format!("/{pid}");
    let (path, body) = if kind == "hls" {
        let text = String::from_utf8_lossy(&read(&t, rev, "hls/master.m3u8").await?).into_owned();
        ("master.m3u8", rewrite_playlist(&text, "hls/master.m3u8", &prefix, &token))
    } else {
        let text = String::from_utf8_lossy(&read(&t, rev, "dash/manifest.mpd").await?).into_owned();
        ("manifest.mpd", rewrite_mpd(&text, &prefix, &token))
    };
    state.meter_delivery(t.tenant, t.asset, body.len());
    Ok(respond(body.into_bytes(), path, false, cors))
}

async fn object(
    State(state): State<AppState>,
    Path((pid, path)): Path<(String, String)>,
    Query(q): Query<HashMap<String, String>>,
    headers: HeaderMap,
) -> Result<Response, Problem> {
    let t = target(&state, &pid).await?;
    let cors = cors(&t, &headers)?;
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
        let vtt = String::from_utf8_lossy(&read(&t, rev, "thumbs/sprite.vtt").await?)
            .replace("sprite_", &format!("/{pid}/thumbs/sprite_"))
            .replace(".jpg#", &format!(".jpg?t={token}#"));
        state.meter_delivery(t.tenant, t.asset, vtt.len());
        return Ok(respond(vtt.into_bytes(), &path, false, cors));
    }
    let derived = q.get("t").ok_or_else(|| forbidden(TokenError::Malformed))?;
    let rev = check_derived(&state.config.edge_key, &pid, derived, now()).map_err(forbidden)?;
    let allowed = ["hls/", "cmaf/", "thumbs/", "dash/"].iter().any(|p| path.starts_with(p));
    if !allowed || resolve("", &path).as_deref() != Some(path.as_str()) {
        return Err(Problem::not_found("object"));
    }
    // The pinned revision must belong to this playback id's asset and be playable.
    let mut tx = state.db.tenant_read_tx(t.tenant).await?;
    let r = revisions::get(&mut tx, t.tenant, rev).await?;
    tx.commit().await?;
    let ok = r.is_some_and(|r| {
        r.asset_id == t.asset
            && (r.state().is_some_and(RevisionState::is_playable) || r.state == "superseded")
    });
    if !ok {
        return Err(Problem::not_found("object"));
    }
    let body = read(&t, rev, &path).await?;
    if path.ends_with(".m3u8") {
        let text = String::from_utf8_lossy(&body).into_owned();
        let out = rewrite_playlist(&text, &path, &format!("/{pid}"), derived);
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
    }
}
