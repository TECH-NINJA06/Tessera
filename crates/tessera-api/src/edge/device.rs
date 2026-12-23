//! Phase 5: what casting receivers and TV apps need from the edge: the Cast receiver origin on origin-restricted ids,
//! CORS preflights for `Range` media requests, and exposed range headers. Tokens are always in the URL.

use super::*;

pub(super) const EXPOSE_HEADERS: &str = "content-length, content-range, accept-ranges";
const ALLOW_HEADERS: &str = "range, cmcd-request, cmcd-object, cmcd-status, cmcd-session";

/// An origin list also admits the configured Cast receivers; an empty list already admits every origin.
pub(super) fn with_receivers(config: &crate::state::ApiConfig, mut origins: Vec<String>) -> Vec<String> {
    if !origins.is_empty() {
        for o in &config.cast_receiver_origins {
            if !origins.contains(o) {
                origins.push(o.clone());
            }
        }
    }
    origins
}

fn preflight(cors: Option<HeaderValue>) -> Response {
    let mut r = Response::new(Body::empty());
    *r.status_mut() = StatusCode::NO_CONTENT;
    let h = r.headers_mut();
    if let Some(o) = cors {
        h.insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, o);
    }
    h.insert(header::ACCESS_CONTROL_ALLOW_METHODS, HeaderValue::from_static("GET, HEAD"));
    h.insert(header::ACCESS_CONTROL_ALLOW_HEADERS, HeaderValue::from_static(ALLOW_HEADERS));
    h.insert(header::ACCESS_CONTROL_MAX_AGE, HeaderValue::from_static("86400"));
    r
}

/// `OPTIONS /{playback_id}.m3u8|.mpd`.
pub(super) async fn entry_preflight(State(state): State<AppState>, Path(name): Path<String>, headers: HeaderMap) -> Result<Response, Problem> {
    let pid = name.rsplit_once('.').map(|(p, _)| p).ok_or_else(|| Problem::not_found("route"))?;
    let t = target(&state, pid).await?;
    Ok(preflight(cors(&t, &headers)?))
}

/// `OPTIONS /{playback_id}/{path}`: a receiver about to send `Range` on a media object.
pub(super) async fn object_preflight(
    State(state): State<AppState>,
    Path((pid, _)): Path<(String, String)>,
    headers: HeaderMap,
) -> Result<Response, Problem> {
    let t = target(&state, &pid).await?;
    Ok(preflight(cors(&t, &headers)?))
}
