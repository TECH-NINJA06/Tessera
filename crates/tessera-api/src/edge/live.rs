//! A live playback id at the edge: LL-HLS with blocking playlist reload, preload hints held until the part exists,
//! and LL-DASH segments streamed chunk by chunk while they are produced (design: `crate::live`).

use std::sync::{LazyLock, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures::StreamExt;

use tessera_db::live::LiveSessionRow;
use tessera_live::timeline::{LIVE_MASTER, LIVE_MPD, PlaylistState};

use super::*;

/// A derived token outlives the viewer token by this much: a long watch does not stop mid-stream.
const LIVE_TOKEN_TAIL_S: i64 = 4 * 3600;
const TARGET_TTL_LIVE: Duration = Duration::from_secs(1);
/// Viewers blocked on one playlist share one read per this long.
const PLAYLIST_TTL: Duration = Duration::from_millis(40);
const POLL: Duration = Duration::from_millis(25);

pub(crate) struct LiveTarget {
    pub(crate) t: Arc<Target>,
    pub(crate) session: LiveSessionRow,
}

/// Keyed by (this node's state, playback id): tests run several edges in one process.
type Targets = Mutex<HashMap<(usize, String), (Instant, Arc<LiveTarget>)>>;
static TARGETS: LazyLock<Targets> = LazyLock::new(Default::default);
type Playlists = Mutex<HashMap<(usize, Uuid, String), (Instant, String)>>;
static PLAYLISTS: LazyLock<Playlists> = LazyLock::new(Default::default);

fn not_live() -> Problem {
    Problem::new(StatusCode::CONFLICT, "live.not_live", "Not live").detail("the stream has no session to play yet")
}

/// The stream behind a live playback id and its newest session (a past one plays its recording window).
fn node(state: &AppState) -> usize {
    std::ptr::from_ref::<crate::state::Inner>(state) as usize
}

pub(crate) async fn target(state: &AppState, pid: &str) -> Result<Arc<LiveTarget>, Problem> {
    if let Some((at, t)) = TARGETS.lock().unwrap().get(&(node(state), pid.to_string()))
        && at.elapsed() < TARGET_TTL_LIVE
    {
        return Ok(t.clone());
    }
    let mut c = state.db.pool().acquire().await?;
    let found = tessera_db::live::lookup_playback(&mut c, pid).await?;
    drop(c);
    let p = found.filter(|p| !p.disabled).ok_or_else(|| Problem::not_found("playback ID"))?;
    crate::features::require(state, p.tenant_id, tessera_core::features::Feature::Live).await?;
    let mut tx = state.db.tenant_read_tx(p.tenant_id).await?;
    let stream = tessera_db::live::get(&mut tx, p.tenant_id, p.live_stream_id).await?.ok_or_else(|| Problem::not_found("playback ID"))?;
    let session = tessera_db::live::sessions(&mut tx, p.tenant_id, stream.id, 1).await?.into_iter().next().ok_or_else(not_live)?;
    tx.commit().await?;
    let t = match open_target(state, p.tenant_id, session.asset_id, p.policy == "signed", p.allowed_origins, None).await {
        Ok(t) => Arc::new(t),
        Err(e) if e.status == StatusCode::NOT_FOUND => return Err(not_live()),
        Err(e) => return Err(e),
    };
    let lt = Arc::new(LiveTarget { t, session });
    let mut m = TARGETS.lock().unwrap();
    if m.len() > 50_000 {
        m.clear();
    }
    m.insert((node(state), pid.to_string()), (Instant::now(), lt.clone()));
    Ok(lt)
}

fn no_store(body: Vec<u8>, path: &str, cors: Option<HeaderValue>) -> Response {
    respond(body, path, false, cors)
}

/// `/{pid}.m3u8` and `/{pid}.mpd` of a live playback id.
pub(super) async fn entry(state: &AppState, pid: &str, kind: &str, q: &HashMap<String, String>, headers: &HeaderMap) -> Result<Response, Problem> {
    let lt = target(state, pid).await?;
    let cors = cors(&lt.t, headers)?;
    let exp = viewer(state, &lt.t, pid, q.get("token"), "v").await? + LIVE_TOKEN_TAIL_S;
    crate::billing::check_delivery(state, lt.t.tenant).await?;
    let rev = lt.session.revision_id;
    let token = derive(&state.config.edge_key, pid, rev, exp);
    let span = edge_span(state, &lt.t, &token);
    let file = if kind == "hls" { LIVE_MASTER } else { LIVE_MPD };
    let text = match read(state, &lt.t, rev, file, &span).await {
        Ok(b) => String::from_utf8_lossy(&b).into_owned(),
        Err(e) if e.status == StatusCode::NOT_FOUND => {
            return Err(Problem::new(StatusCode::SERVICE_UNAVAILABLE, "live.starting", "Starting").detail("the encoder is connected; the first segments are on their way").header(header::RETRY_AFTER, "1"));
        }
        Err(e) => return Err(e),
    };
    let prefix = format!("/{pid}");
    let (path, body) = if kind == "hls" {
        ("master.m3u8", rewrite_playlist(&text, file, &prefix, &token))
    } else {
        ("manifest.mpd", rewrite_mpd(&tessera_live::manifest::with_utc(&text, tessera_live::pipeline::now_ms()), &prefix, &token))
    };
    state.meter_delivery(lt.t.tenant, lt.t.asset, body.len());
    Ok(no_store(body.into_bytes(), path, cors))
}

/// A playlist through a short shared cache (blocked viewers poll this, not storage).
async fn playlist(state: &AppState, lt: &LiveTarget, path: &str, fresh: bool, span: &tracing::Span) -> Result<String, Problem> {
    let key = (node(state), lt.session.revision_id, path.to_string());
    if !fresh
        && let Some((at, text)) = PLAYLISTS.lock().unwrap().get(&key)
        && at.elapsed() < PLAYLIST_TTL
    {
        return Ok(text.clone());
    }
    let text = String::from_utf8_lossy(&read(state, &lt.t, lt.session.revision_id, path, span).await?).into_owned();
    let mut m = PLAYLISTS.lock().unwrap();
    if m.len() > 20_000 {
        m.retain(|_, (at, _)| at.elapsed() < PLAYLIST_TTL);
    }
    m.insert(key, (Instant::now(), text.clone()));
    Ok(text)
}

fn parse_u64(q: &HashMap<String, String>, k: &str) -> Result<Option<u64>, Problem> {
    q.get(k).map(|v| v.parse::<u64>().map_err(|_| Problem::bad_request("live.invalid_reload", format!("{k} must be a number")))).transpose()
}

/// A media playlist; with `_HLS_msn` (and `_HLS_part`) held until it has that segment (or part).
async fn blocking_playlist(state: &AppState, lt: &LiveTarget, path: &str, q: &HashMap<String, String>, span: &tracing::Span) -> Result<String, Problem> {
    let msn = parse_u64(q, "_HLS_msn")?;
    let part = parse_u64(q, "_HLS_part")?;
    if part.is_some() && msn.is_none() {
        return Err(Problem::bad_request("live.invalid_reload", "_HLS_part needs _HLS_msn"));
    }
    let Some(msn) = msn else { return playlist(state, lt, path, true, span).await };
    let started = Instant::now();
    let mut limit = Duration::from_secs(6);
    loop {
        match playlist(state, lt, path, false, span).await {
            Ok(text) => {
                if let Some(st) = PlaylistState::parse(&text) {
                    limit = Duration::from_secs(st.target_duration.max(1) * 3);
                    if st.has(msn, part) {
                        return Ok(text);
                    }
                    // LL-HLS: a request more than two segments ahead is an error, not a wait.
                    if msn > st.next_msn + 2 {
                        return Err(Problem::bad_request("live.reload_too_far", "_HLS_msn is more than two segments past the live edge"));
                    }
                }
            }
            Err(e) if e.status == StatusCode::NOT_FOUND => {}
            Err(e) => return Err(e),
        }
        if started.elapsed() > limit {
            return Err(Problem::new(StatusCode::SERVICE_UNAVAILABLE, "live.stalled", "Live stream stalled").header(header::RETRY_AFTER, "1"));
        }
        tokio::time::sleep(POLL).await;
    }
}

/// `cmaf/<rung>/seg_00012.m4s` -> (rung, 12).
fn segment_of(path: &str) -> Option<(&str, u32)> {
    let rest = path.strip_prefix("cmaf/")?;
    let (rung, file) = rest.split_once('/')?;
    let n = file.strip_prefix("seg_")?.strip_suffix(".m4s")?.parse().ok()?;
    Some((rung, n))
}

/// Read an object, or `None` while it does not exist.
async fn try_read(state: &AppState, lt: &LiveTarget, path: &str, span: &tracing::Span) -> Result<Option<Vec<u8>>, Problem> {
    match read(state, &lt.t, lt.session.revision_id, path, span).await {
        Ok(b) => Ok(Some(b)),
        Err(e) if e.status == StatusCode::NOT_FOUND => Ok(None),
        Err(e) => Err(e),
    }
}

/// `/{pid}/{path}` of a live playback id: playlists (blocking reload), parts (held for a preload hint), segments
/// (streamed from their parts when not complete yet), init segments.
pub(super) async fn object(state: &AppState, pid: &str, path: &str, q: &HashMap<String, String>, headers: &HeaderMap) -> Result<Response, Problem> {
    let lt = target(state, pid).await?;
    let cors = cors(&lt.t, headers)?;
    let derived = q.get("t").ok_or_else(|| forbidden(TokenError::Malformed))?;
    let (rev, _) = state.config.check_derived(pid, derived, now()).map_err(forbidden)?;
    let allowed = path.starts_with("live/") || path.starts_with("cmaf/");
    if rev != lt.session.revision_id || !allowed || resolve("", path).as_deref() != Some(path) {
        return Err(Problem::not_found("object"));
    }
    let span = edge_span(state, &lt.t, derived);
    if path.ends_with(".m3u8") {
        let text = blocking_playlist(state, &lt, path, q, &span).await?;
        let out = rewrite_playlist(&text, path, &format!("/{pid}"), derived);
        state.meter_delivery(lt.t.tenant, lt.t.asset, out.len());
        return Ok(no_store(out.into_bytes(), path, cors));
    }
    if path.ends_with(".mpd") {
        return Err(Problem::not_found("object"));
    }
    if let Some(b) = try_read(state, &lt, path, &span).await? {
        state.meter_delivery(lt.t.tenant, lt.t.asset, b.len());
        return Ok(respond(b, path, true, cors));
    }
    let ended = lt.session.ended_at.is_some();
    // A preload hint: the part a player asks for before it exists.
    if path.contains("/part_") && !ended {
        let until = Instant::now() + Duration::from_secs(3);
        while Instant::now() < until {
            tokio::time::sleep(POLL).await;
            if let Some(b) = try_read(state, &lt, path, &span).await? {
                state.meter_delivery(lt.t.tenant, lt.t.asset, b.len());
                return Ok(respond(b, path, true, cors));
            }
        }
        return Err(Problem::not_found("object"));
    }
    match segment_of(path) {
        Some((rung, n)) if !ended => chunked_segment(state, lt.clone(), path.to_string(), rung.to_string(), n, cors, span).await,
        _ => Err(Problem::not_found("object")),
    }
}

/// LL-DASH: a segment announced early (`availabilityTimeOffset`) goes out part by part as each is produced, then
/// whatever the complete segment adds; 404 if its first part does not show up in time.
async fn chunked_segment(state: &AppState, lt: Arc<LiveTarget>, path: String, rung: String, n: u32, cors: Option<HeaderValue>, span: tracing::Span) -> Result<Response, Problem> {
    let part = |i: usize| tessera_live::timeline::part_path(&rung, n, i);
    let deadline = Instant::now() + Duration::from_secs(6);
    let first = loop {
        if let Some(b) = try_read(state, &lt, &part(0), &span).await? {
            break b;
        }
        if let Some(b) = try_read(state, &lt, &path, &span).await? {
            return Ok(respond(b, &path, true, cors));
        }
        if Instant::now() > deadline {
            return Err(Problem::not_found("object"));
        }
        tokio::time::sleep(POLL).await;
    };
    state.meter_delivery(lt.t.tenant, lt.t.asset, first.len());
    struct S {
        state: AppState,
        lt: Arc<LiveTarget>,
        path: String,
        rung: String,
        n: u32,
        next: usize,
        sent: usize,
        done: bool,
        span: tracing::Span,
        deadline: Instant,
    }
    let sent = first.len();
    let s = S { state: state.clone(), lt, path: path.clone(), rung, n, next: 1, sent, done: false, span, deadline: Instant::now() + Duration::from_secs(8) };
    let rest = futures::stream::unfold(s, |mut s| async move {
        while !s.done {
            if let Ok(Some(b)) = try_read(&s.state, &s.lt, &s.path, &s.span).await {
                s.done = true;
                let tail = Bytes::copy_from_slice(b.get(s.sent..).unwrap_or_default());
                return Some((Ok::<_, std::io::Error>(tail), s));
            }
            let p = tessera_live::timeline::part_path(&s.rung, s.n, s.next);
            if let Ok(Some(b)) = try_read(&s.state, &s.lt, &p, &s.span).await {
                s.next += 1;
                s.sent += b.len();
                s.state.meter_delivery(s.lt.t.tenant, s.lt.t.asset, b.len());
                return Some((Ok(Bytes::from(b)), s));
            }
            if Instant::now() > s.deadline {
                return Some((Err(std::io::Error::other("live segment stalled")), S { done: true, ..s }));
            }
            tokio::time::sleep(POLL).await;
        }
        None
    });
    let body = futures::stream::once(async move { Ok::<_, std::io::Error>(Bytes::from(first)) }).chain(rest);
    let mut r = Response::new(Body::from_stream(body));
    let h = r.headers_mut();
    h.insert(header::CONTENT_TYPE, HeaderValue::from_static("video/iso.segment"));
    h.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    if let Some(o) = cors {
        h.insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, o);
    }
    Ok(r)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn segment_paths() {
        assert_eq!(segment_of("cmaf/1080p/seg_00012.m4s"), Some(("1080p", 12)));
        assert_eq!(segment_of("cmaf/1080p/part_00012.1.m4s"), None);
        assert_eq!(segment_of("cmaf/1080p/init.mp4"), None);
    }
}
