//! Live clipping (Phase 5): `POST|GET /v1/live-streams/{id}/clips` (behind `Feature::Live` and
//! `Feature::SemanticClips`) and `POST /v1/assets/{id}/highlights` (`Feature::SemanticClips` and `Feature::AiIndex`).
//!
//! Design review
//! - Goal (spec): "Clip endpoint for live DVR windows; highlight clips from the AI index on recordings". Design point:
//!   "Reuses semantic clips". Done when: "Clip from a live stream within 30 s of the moment".
//! - A live clip is a semantic clip: a `clips` row with its own playback id, served by the edge's virtual VOD
//!   manifests with the same scope checks, signed playback and origin lists. Its parent is the session's asset and
//!   revision, which is what the recording becomes, so nothing is re-pointed when the stream ends.
//! - Ranges: `start`/`end` as RFC 3339 wall clock (the playlists' `EXT-X-PROGRAM-DATE-TIME`), `start_offset_s`/
//!   `end_offset_s` from the live edge (the end of the newest segment every rendition has), or `last_s`. Snapping as
//!   for any clip: start down and end up to the reference rendition's segment boundaries; other renditions keep the
//!   segments whose midpoint is inside (AAC drift).
//! - The moment: an `end` past the live edge (at most 30 s ahead) waits until every rendition has the segment that
//!   holds it, then answers. A request at T for [T-10 s, T] answers about a segment plus the encoder's delay after T
//!   and plays at once; the acceptance test measures it.
//! - The segment table: a live revision has no index.json until it commits. The API reads the live media playlists
//!   (segment numbers, durations exact to the tick at 5 decimals, PDT), each rendition's init segment and its first
//!   clipped segment (track info and `tfdt`; later times follow by summing durations) and stats the rest for sizes.
//!   The trimmed table is kept on the clip (`clips.segment_index`, a few KB) and the edge serves the clip from it,
//!   before and after the recording commits. Those segments are the very objects the recording commits (same paths
//!   in the same revision folder, never rewritten), so the table stays exact; re-pointing to index.json would only
//!   re-derive it. Nothing is written to the customer's storage. Clip times are `tfdt` seconds: the live encoder's
//!   clock starts at 0, so they are the recording's timeline too (the acceptance test checks a recording clip matches).
//! - DVR window only: a range starting before the playlists' window is `422 live_clip.outside_dvr_window` (with the
//!   window). Once the newest session is recorded, the same endpoint cuts a normal clip of the recording (wall clock
//!   to recording time via its `pdt_base_ms`), so older moments are clippable after the end. At most 30 min a clip.
//! - Lifecycle: `record: false` streams are refused (`409 live_clip.not_recorded`): their objects are deleted when
//!   the session ends. A failed recording fails the revision and its clips stop playing; retention and asset deletion
//!   apply as for any clip; deleting the stream keeps them (the recording is an asset).
//! - Highlights: on an indexed asset (a live recording or any other), each query runs `POST /v1/assets/search` over
//!   that asset; the best hit per segment is kept, the top N become clips (`source.kind: highlight`) through the
//!   search-clip path. Live recordings were not queued for the AI index on commit; the worker now queues them (a
//!   sidecar `<source>.vtt`, captions or ASR apply as for uploads).
//! - Flags: no new one. Live clips need `live` and `semantic_clips` (the edge checks both); highlights `ai_index`
//!   and `semantic_clips`.
//! - Not covered: sessions other than the newest; clips across sessions (a reconnect is a new recording);
//!   frame-accurate cuts (new media); highlights before the recording is indexed (the index reads committed
//!   revisions); per-segment SHA-256 in a live table (the recording's commit verifies every object).

use std::time::{Duration, Instant};

use axum::Json;
use axum::extract::{Path, State};
use axum::http::{StatusCode, header};
use axum::response::IntoResponse;
use serde::Deserialize;
use serde_json::{Value, json};
use tessera_core::PlaybackPolicy;
use tessera_core::features::Feature;
use tessera_db::clips::{self, NewClip};
use tessera_db::live::{self, LiveSessionRow, LiveStreamRow};
use tessera_packager::mp4::TrackKind;
use uuid::Uuid;

use crate::auth::AuthContext;
use crate::edge::live_clip::{self as lc, Dvr};
use crate::extract::{ApiJson, ApiQuery, PageParams, path_id};
use crate::features::require;
use crate::problem::{FieldError, Problem};
use crate::state::AppState;

/// Longest live clip.
pub const MAX_CLIP_S: f64 = 1800.0;
/// How far past the live edge `end` may be (the request waits for it).
pub const MAX_AHEAD_S: f64 = 30.0;
/// Requested times within 1 ms of a boundary snap to it.
const EPS_MS: f64 = 1.0;
const MAX_QUERIES: usize = 10;
const MAX_HIGHLIGHTS: usize = 20;

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateLiveClip {
    /// RFC 3339 wall clock.
    #[serde(default)]
    pub start: Option<String>,
    #[serde(default)]
    pub end: Option<String>,
    /// Seconds from the live edge (at most 0).
    #[serde(default)]
    pub start_offset_s: Option<f64>,
    #[serde(default)]
    pub end_offset_s: Option<f64>,
    /// The last N seconds up to the live edge.
    #[serde(default)]
    pub last_s: Option<f64>,
    #[serde(default)]
    pub title: Option<String>,
    #[serde(default)]
    pub policy: Option<PlaybackPolicy>,
    #[serde(default)]
    pub allowed_origins: Vec<String>,
}

/// One end of a requested range.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Bound {
    /// Wall clock, ms.
    At(f64),
    /// Seconds from the live edge.
    FromEdge(f64),
}

impl Bound {
    fn resolve(self, edge_ms: f64) -> f64 {
        match self {
            Bound::At(ms) => ms,
            Bound::FromEdge(s) => edge_ms + s * 1000.0,
        }
    }
}

fn wall(errs: &mut Vec<FieldError>, field: &'static str, v: &str) -> Option<Bound> {
    match time::OffsetDateTime::parse(v, &time::format_description::well_known::Rfc3339) {
        Ok(t) => Some(Bound::At((t.unix_timestamp_nanos() / 1_000_000) as f64)),
        Err(_) => {
            errs.push(FieldError::new(field, "must be an RFC 3339 timestamp"));
            None
        }
    }
}

fn offset(errs: &mut Vec<FieldError>, field: &'static str, v: f64) -> Option<Bound> {
    if !v.is_finite() || v > 0.0 || v < -21600.0 {
        errs.push(FieldError::new(field, "seconds from the live edge: -21600 to 0"));
        return None;
    }
    Some(Bound::FromEdge(v))
}

/// The requested (start, end); `end` defaults to the live edge.
fn bounds(req: &CreateLiveClip, errs: &mut Vec<FieldError>) -> Option<(Bound, Bound)> {
    let start = match (&req.start, req.start_offset_s, req.last_s) {
        (Some(s), None, None) => wall(errs, "start", s),
        (None, Some(o), None) => offset(errs, "start_offset_s", o),
        (None, None, Some(l)) if l.is_finite() && l > 0.0 && l <= MAX_CLIP_S => Some(Bound::FromEdge(-l)),
        (None, None, Some(_)) => {
            errs.push(FieldError::new("last_s", "must be more than 0 and at most 1800"));
            None
        }
        (None, None, None) => {
            errs.push(FieldError::new("start", "give start, start_offset_s or last_s"));
            None
        }
        _ => {
            errs.push(FieldError::new("start", "give only one of start, start_offset_s and last_s"));
            None
        }
    };
    let end = match (&req.end, req.end_offset_s, req.last_s) {
        (Some(_), _, Some(_)) | (_, Some(_), Some(_)) => {
            errs.push(FieldError::new("end", "last_s ends at the live edge: leave end out"));
            None
        }
        (Some(_), Some(_), _) => {
            errs.push(FieldError::new("end", "give end or end_offset_s, not both"));
            None
        }
        (Some(e), None, None) => wall(errs, "end", e),
        (None, Some(o), None) => offset(errs, "end_offset_s", o),
        (None, None, _) => Some(Bound::FromEdge(0.0)),
    };
    Some((start?, end?))
}

fn problem(status: StatusCode, code: &'static str, title: &'static str, detail: impl Into<String>) -> Problem {
    Problem::new(status, code, title).detail(detail)
}

fn iso(ms: f64) -> String {
    tessera_live::manifest::iso_time(ms.round() as i64)
}

/// The reference segments covering `[start_ms, end_ms)` and every rendition's segments whose midpoint is inside.
fn pick(dvr: &Dvr, start_ms: f64, end_ms: f64) -> Option<(f64, f64, lc::Picks)> {
    let r = dvr.reference()?;
    let first = r.segments.iter().position(|s| start_ms < s.end_ms() - EPS_MS)?;
    let last = r.segments.iter().rposition(|s| end_ms > s.start_ms + EPS_MS)?.max(first);
    let (ws, we) = (r.segments[first].start_ms, r.segments[last].end_ms());
    let picks = dvr
        .renditions
        .iter()
        .map(|x| (x.id.clone(), x.segments.iter().filter(|s| s.mid_ms() >= ws && s.mid_ms() < we).copied().collect()))
        .collect();
    Some((ws, we, picks))
}

async fn stream_and_session(state: &AppState, tenant: Uuid, id: Uuid) -> Result<(LiveStreamRow, Option<LiveSessionRow>), Problem> {
    let mut tx = state.db.tenant_read_tx(tenant).await?;
    let s = live::get(&mut tx, tenant, id).await?.ok_or_else(|| Problem::not_found("live stream"))?;
    let session = live::sessions(&mut tx, tenant, id, 1).await?.into_iter().next();
    tx.commit().await?;
    Ok((s, session))
}

fn validate(req: &CreateLiveClip) -> Result<(Bound, Bound), Problem> {
    let mut errs = crate::playback::origin_errors(&req.allowed_origins);
    if req.title.as_ref().is_some_and(|t| t.chars().count() > 200) {
        errs.push(FieldError::new("title", "at most 200 characters"));
    }
    let b = bounds(req, &mut errs);
    match b {
        Some(b) if errs.is_empty() => Ok(b),
        _ => Err(Problem::invalid("live_clip.invalid", errs)),
    }
}

fn range_errors(start_ms: f64, end_ms: f64, now_ms: f64) -> Result<(), Problem> {
    if end_ms <= start_ms {
        return Err(Problem::invalid("live_clip.invalid", vec![FieldError::new("end", "must be after start")]));
    }
    if end_ms - start_ms > MAX_CLIP_S * 1000.0 {
        return Err(Problem::invalid("live_clip.invalid", vec![FieldError::new("end", "a live clip is at most 1800 s")]));
    }
    if end_ms > now_ms + MAX_AHEAD_S * 1000.0 {
        return Err(Problem::invalid("live_clip.invalid", vec![FieldError::new("end", "at most 30 s in the future")]));
    }
    Ok(())
}

/// `POST /v1/live-streams/{id}/clips`: a clip of the newest session's DVR window (or of its recording once
/// recorded), playable at once through its own playback id.
pub async fn create(State(state): State<AppState>, auth: AuthContext, Path(id): Path<String>, ApiJson(req): ApiJson<CreateLiveClip>) -> Result<impl IntoResponse, Problem> {
    let tenant = auth.tenant_id;
    require(&state, tenant, Feature::Live).await?;
    require(&state, tenant, Feature::SemanticClips).await?;
    let id = path_id(&id, "live stream")?;
    let (start_b, end_b) = validate(&req)?;
    let (stream, session) = stream_and_session(&state, tenant, id).await?;
    if !stream.record || session.as_ref().is_some_and(|s| !s.record) {
        return Err(problem(StatusCode::CONFLICT, "live_clip.not_recorded", "Not recorded", "this stream does not record: its segments are deleted when the session ends, so a clip could not outlive it"));
    }
    let session = session.ok_or_else(|| problem(StatusCode::CONFLICT, "live_clip.not_live", "Not live", "the stream has no session to clip yet"))?;
    let v = match session.state.as_str() {
        "connected" | "live" | "ended" => from_dvr(&state, &auth, &stream, &session, &req, start_b, end_b).await?,
        "recorded" => from_recording(&state, &auth, &stream, &session, &req, start_b, end_b).await?,
        _ => return Err(problem(StatusCode::CONFLICT, "live_clip.session_failed", "Session failed", "the stream's newest session failed and has no recording")),
    };
    Ok((StatusCode::CREATED, Json(v)))
}

fn starting() -> Problem {
    problem(StatusCode::CONFLICT, "live_clip.starting", "Starting", "the encoder is connected; the first segments are on their way").header(header::RETRY_AFTER, "1")
}

async fn read_dvr(state: &AppState, store: &lc::LiveStore) -> Result<Dvr, Problem> {
    match store.dvr(state).await {
        Err(e) if e.status == StatusCode::NOT_FOUND => Err(starting()),
        r => r,
    }
}

async fn from_dvr(state: &AppState, auth: &AuthContext, stream: &LiveStreamRow, s: &LiveSessionRow, req: &CreateLiveClip, start_b: Bound, end_b: Bound) -> Result<Value, Problem> {
    let tenant = auth.tenant_id;
    let asked = Instant::now();
    let store = lc::open(state, tenant, s.asset_id, s.revision_id).await?;
    let mut dvr = read_dvr(state, &store).await?;
    let edge = dvr.edge_ms().ok_or_else(starting)?;
    let (start_ms, mut end_ms) = (start_b.resolve(edge), end_b.resolve(edge));
    let now = tessera_live::pipeline::now_ms() as f64;
    range_errors(start_ms, end_ms, now)?;
    // The moment may be ahead of the live edge: wait for its segment in every rendition.
    let deadline = asked + Duration::from_millis(((end_ms - now).max(0.0) + 15_000.0) as u64);
    while dvr.edge_ms().is_some_and(|e| e + EPS_MS < end_ms) && !dvr.ended() {
        if Instant::now() > deadline {
            return Err(problem(StatusCode::SERVICE_UNAVAILABLE, "live_clip.stalled", "Live stream stalled", "the segment holding end did not arrive in time").header(header::RETRY_AFTER, "2"));
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
        dvr = read_dvr(state, &store).await?;
    }
    let edge = dvr.edge_ms().ok_or_else(starting)?;
    end_ms = end_ms.min(edge);
    let window = dvr.window_start_ms().unwrap_or(edge);
    if start_ms + EPS_MS < window || start_ms + EPS_MS >= end_ms {
        return Err(problem(StatusCode::UNPROCESSABLE_ENTITY, "live_clip.outside_dvr_window", "Outside the DVR window", "the range starts before the live DVR window (or after its end); older moments can be clipped from the recording once the stream ends")
            .with("dvr_window", json!({"start": iso(window), "end": iso(edge), "dvr_window_s": stream.dvr_window_s})));
    }
    let (ws, we, picks) = pick(&dvr, start_ms, end_ms).ok_or_else(|| problem(StatusCode::UNPROCESSABLE_ENTITY, "live_clip.outside_dvr_window", "Outside the DVR window", "no segment of the window is in the range"))?;
    let table = store.table(state, &picks).await?;
    let reference = dvr.reference().map(|r| r.id.clone()).unwrap_or_default();
    let r = table.renditions.iter().find(|r| r.id == reference).or(table.renditions.iter().find(|r| r.track.kind == TrackKind::Video)).ok_or_else(|| Problem::internal("empty live clip table"))?;
    let ts = r.track.timescale.max(1) as f64;
    let (first, last) = (r.segments.first().ok_or_else(|| Problem::internal("empty live clip table"))?, r.segments.last().unwrap_or(&r.segments[0]));
    let (start_s, end_s) = (first.t as f64 / ts, (last.t + last.d) as f64 / ts);
    let requested = (start_s + (start_ms - ws) / 1000.0, end_s - (we - end_ms) / 1000.0);
    let source = json!({
        "kind": "live", "live_stream_id": stream.id, "session_id": s.id, "recorded": false,
        "wallclock": {"start": iso(ws), "end": iso(we), "requested_start": iso(start_ms), "requested_end": iso(end_ms)},
        "waited_ms": asked.elapsed().as_millis() as u64,
    });
    let table_json = serde_json::to_value(&table).map_err(Problem::internal)?;
    let title = req.title.as_deref().map(str::trim).filter(|t| !t.is_empty());
    let created_by = crate::clips::created_by(auth);
    let mut tx = state.db.tenant_tx(tenant).await?;
    let row = clips::insert(
        &mut tx,
        &NewClip {
            id: tessera_core::ids::new_id(),
            tenant_id: tenant,
            asset_id: s.asset_id,
            revision_id: s.revision_id,
            title,
            requested: (requested.0.max(start_s), requested.1.min(end_s)),
            snapped: (start_s, end_s),
            segments: r.segments.len() as i32,
            source: &source,
            created_by: &created_by,
            live_stream_id: Some(stream.id),
            segment_index: Some(&table_json),
        },
    )
    .await?;
    let policy = req.policy.unwrap_or(PlaybackPolicy::Public);
    let pid = clips::insert_playback_id(&mut tx, &crate::playback::new_playback_id(), tenant, s.asset_id, row.id, policy.as_str(), &req.allowed_origins).await?;
    tx.commit().await?;
    Ok(crate::clips::view(state, &row, &[pid]))
}

/// The newest session is recorded: wall clock maps to the recording's timeline through its `pdt_base_ms`.
async fn from_recording(state: &AppState, auth: &AuthContext, stream: &LiveStreamRow, s: &LiveSessionRow, req: &CreateLiveClip, start_b: Bound, end_b: Bound) -> Result<Value, Problem> {
    let tenant = auth.tenant_id;
    let mut tx = state.db.tenant_read_tx(tenant).await?;
    let asset = tessera_db::assets::get(&mut tx, tenant, s.asset_id).await?;
    tx.commit().await?;
    let asset = asset.ok_or_else(|| problem(StatusCode::CONFLICT, "live_clip.session_failed", "Recording deleted", "the session's recording was deleted"))?;
    let base = asset.metadata.as_ref().and_then(|m| m.0["live"]["pdt_base_ms"].as_f64()).ok_or_else(|| Problem::internal("the recording has no pdt_base_ms"))?;
    let index = crate::edge::clip::revision_index(state, tenant, s.asset_id, s.revision_id).await?;
    let r = index.renditions.iter().find(|r| r.track.kind == TrackKind::Video).or(index.renditions.first()).ok_or_else(|| Problem::internal("empty recording"))?;
    let t0_ms = r.segments.first().map_or(0.0, |x| x.t as f64 * 1000.0 / r.track.timescale.max(1) as f64);
    let edge = base + t0_ms + r.duration_s() * 1000.0;
    let (start_ms, end_ms) = (start_b.resolve(edge), end_b.resolve(edge).min(edge));
    range_errors(start_ms, end_ms, tessera_live::pipeline::now_ms() as f64)?;
    let rel = |ms: f64| (ms - base - t0_ms) / 1000.0;
    let source = json!({"kind": "live", "live_stream_id": stream.id, "session_id": s.id, "recorded": true, "wallclock": {"requested_start": iso(start_ms), "requested_end": iso(end_ms)}});
    let title = req.title.as_deref().map(str::trim).filter(|t| !t.is_empty());
    let c = crate::clips::Cut {
        asset_id: s.asset_id,
        revision_id: s.revision_id,
        start_s: rel(start_ms),
        end_s: rel(end_ms),
        padding_s: 0.0,
        title,
        source: &source,
        policy: req.policy,
        allowed_origins: &req.allowed_origins,
        live_stream_id: Some(stream.id),
    };
    crate::clips::cut(state, auth, &c).await
}

/// `GET /v1/live-streams/{id}/clips`: clips cut from the stream, oldest first.
pub async fn list(State(state): State<AppState>, auth: AuthContext, Path(id): Path<String>, ApiQuery(page): ApiQuery<PageParams>) -> Result<Json<Value>, Problem> {
    let tenant = auth.tenant_id;
    require(&state, tenant, Feature::Live).await?;
    require(&state, tenant, Feature::SemanticClips).await?;
    let id = path_id(&id, "live stream")?;
    let limit = page.limit();
    let mut tx = state.db.tenant_read_tx(tenant).await?;
    live::get(&mut tx, tenant, id).await?.ok_or_else(|| Problem::not_found("live stream"))?;
    let rows = clips::list_live(&mut tx, tenant, id, page.uuid_cursor()?, limit).await?;
    let mut data = Vec::with_capacity(rows.len());
    for c in &rows {
        data.push(crate::clips::view(&state, c, &clips::playback_ids(&mut tx, tenant, c.id).await?));
    }
    tx.commit().await?;
    let next = (rows.len() as i64 == limit).then(|| rows.last().map(|c| c.id.to_string())).flatten();
    Ok(Json(json!({"data": data, "next_cursor": next})))
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HighlightsRequest {
    pub queries: Vec<String>,
    /// Highlights returned (the best across queries).
    #[serde(default)]
    pub limit: Option<usize>,
    #[serde(default)]
    pub min_score: Option<f32>,
    #[serde(default)]
    pub mode: Option<tessera_index::search::Mode>,
    #[serde(default)]
    pub padding_s: Option<f64>,
    /// Save each highlight as a clip (default true).
    #[serde(default)]
    pub create: Option<bool>,
    #[serde(default)]
    pub policy: Option<PlaybackPolicy>,
    #[serde(default)]
    pub allowed_origins: Vec<String>,
}

#[derive(Debug, Clone)]
struct Hit {
    query: String,
    revision: Option<Uuid>,
    segment: Value,
    start_s: f64,
    end_s: f64,
    score: f64,
    snippet: Value,
}

/// The best hit per segment, the top `limit` by score, in time order.
fn top(mut hits: Vec<Hit>, limit: usize) -> Vec<Hit> {
    hits.sort_by(|a, b| b.score.total_cmp(&a.score));
    let mut kept: Vec<Hit> = vec![];
    for h in hits {
        if !kept.iter().any(|k| k.revision == h.revision && k.segment == h.segment) {
            kept.push(h);
        }
    }
    kept.truncate(limit);
    kept.sort_by(|a, b| a.start_s.total_cmp(&b.start_s));
    kept
}

/// `POST /v1/assets/{id}/highlights`: the asset's best search hits for a list of queries, saved as clips.
pub async fn highlights(State(state): State<AppState>, auth: AuthContext, Path(id): Path<String>, ApiJson(req): ApiJson<HighlightsRequest>) -> Result<Json<Value>, Problem> {
    let tenant = auth.tenant_id;
    require(&state, tenant, Feature::SemanticClips).await?;
    require(&state, tenant, Feature::AiIndex).await?;
    let asset_id = path_id(&id, "asset")?;
    let mut errs = crate::playback::origin_errors(&req.allowed_origins);
    let queries: Vec<String> = req.queries.iter().map(|q| q.trim().to_string()).collect();
    if queries.is_empty() || queries.len() > MAX_QUERIES || queries.iter().any(|q| q.is_empty() || q.chars().count() > 500) {
        errs.push(FieldError::new("queries", "1-10 queries of 1-500 characters"));
    }
    let limit = req.limit.unwrap_or(5);
    if !(1..=MAX_HIGHLIGHTS).contains(&limit) {
        errs.push(FieldError::new("limit", "must be 1-20"));
    }
    let padding = req.padding_s.unwrap_or(0.0);
    if !(0.0..=60.0).contains(&padding) {
        errs.push(FieldError::new("padding_s", "must be 0-60"));
    }
    if !errs.is_empty() {
        return Err(Problem::invalid("highlights.invalid", errs));
    }
    let mut tx = state.db.tenant_read_tx(tenant).await?;
    tessera_db::assets::get(&mut tx, tenant, asset_id).await?.ok_or_else(|| Problem::not_found("asset"))?;
    let lib = tessera_db::ai_index::get(&mut tx, tenant, asset_id).await?;
    tx.commit().await?;
    if lib.as_ref().is_none_or(|l| l.revision_id.is_none()) {
        let st = lib.as_ref().map_or("not queued", |l| l.state.as_str());
        return Err(problem(StatusCode::CONFLICT, "highlights.not_indexed", "Not indexed", format!("the asset's AI index is not ready ({st})")));
    }
    let mut hits = vec![];
    let mut warnings: Vec<Value> = vec![];
    for q in &queries {
        let sr = crate::ai::SearchRequest {
            query: q.clone(),
            asset_ids: Some(vec![asset_id]),
            created_after: None,
            created_before: None,
            min_score: req.min_score,
            limit: Some(limit),
            mode: req.mode,
            weights: None,
            expand: None,
        };
        let Json(r) = crate::ai::search(State(state.clone()), auth.clone(), ApiJson(sr)).await?;
        warnings.extend(r["warnings"].as_array().cloned().unwrap_or_default());
        for h in r["data"].as_array().into_iter().flatten() {
            let (Some(start_s), Some(end_s)) = (h["start_s"].as_f64(), h["end_s"].as_f64()) else { continue };
            hits.push(Hit {
                query: q.clone(),
                revision: h["revision_id"].as_str().and_then(|s| s.parse().ok()),
                segment: h["segment"].clone(),
                start_s,
                end_s,
                score: h["score"].as_f64().unwrap_or(0.0),
                snippet: h["snippet"].clone(),
            });
        }
    }
    let create = req.create.unwrap_or(true);
    let mut data = vec![];
    for h in top(hits, limit) {
        let clip = match (create, h.revision) {
            (true, Some(rev)) => {
                let source = json!({"kind": "highlight", "query": h.query, "segment": h.segment, "score": h.score, "snippet": h.snippet});
                let c = crate::clips::Cut {
                    asset_id,
                    revision_id: rev,
                    start_s: h.start_s,
                    end_s: h.end_s,
                    padding_s: padding,
                    title: Some(&h.query),
                    source: &source,
                    policy: req.policy,
                    allowed_origins: &req.allowed_origins,
                    live_stream_id: None,
                };
                crate::clips::cut(&state, &auth, &c).await?
            }
            _ => Value::Null,
        };
        data.push(json!({"query": h.query, "revision_id": h.revision, "segment": h.segment, "start_s": h.start_s, "end_s": h.end_s, "score": h.score, "snippet": h.snippet, "clip": clip}));
    }
    warnings.dedup();
    let created = data.iter().filter(|d| !d["clip"].is_null()).count();
    Ok(Json(json!({"asset_id": asset_id, "queries": queries, "data": data, "created": created, "warnings": warnings})))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::edge::live_clip::LiveSeg;

    fn seg(n: u32, start_ms: f64, dur_s: f64) -> LiveSeg {
        LiveSeg { n, start_ms, dur_s }
    }

    #[test]
    fn ranges_and_snapping() {
        let mut errs = vec![];
        let r = CreateLiveClip { last_s: Some(30.0), ..Default::default() };
        assert_eq!(bounds(&r, &mut errs), Some((Bound::FromEdge(-30.0), Bound::FromEdge(0.0))));
        let r = CreateLiveClip { start: Some("2026-12-23T10:00:00Z".into()), end_offset_s: Some(-2.0), ..Default::default() };
        assert_eq!(bounds(&r, &mut errs).unwrap().1, Bound::FromEdge(-2.0));
        assert!(errs.is_empty());
        for bad in [
            CreateLiveClip::default(),
            CreateLiveClip { last_s: Some(10.0), end_offset_s: Some(0.0), ..Default::default() },
            CreateLiveClip { start_offset_s: Some(5.0), ..Default::default() },
            CreateLiveClip { start: Some("yesterday".into()), ..Default::default() },
            CreateLiveClip { last_s: Some(4000.0), ..Default::default() },
        ] {
            let mut errs = vec![];
            assert!(bounds(&bad, &mut errs).is_none() && !errs.is_empty(), "{bad:?}");
        }
        // 2 s video and 2.048 s audio segments: [3.5 s, 7 s) snaps to video 2-8 s; audio keeps midpoints inside.
        let video: Vec<LiveSeg> = (0..5).map(|i| seg(i, i as f64 * 2000.0, 2.0)).collect();
        let audio: Vec<LiveSeg> = (0..5).map(|i| seg(i, i as f64 * 2048.0, 2.048)).collect();
        let dvr = Dvr {
            renditions: vec![
                lc::LiveRendition { id: "audio_128k".into(), variant: false, segments: audio, ended: false },
                lc::LiveRendition { id: "480p".into(), variant: true, segments: video, ended: false },
            ],
        };
        let (ws, we, picks) = pick(&dvr, 3500.0, 7000.0).unwrap();
        assert_eq!((ws, we), (2000.0, 8000.0));
        assert_eq!(picks[1].1.iter().map(|s| s.n).collect::<Vec<_>>(), [1, 2, 3]);
        assert_eq!(picks[0].1.iter().map(|s| s.n).collect::<Vec<_>>(), [1, 2, 3]);
        assert_eq!(pick(&dvr, 4000.0, 6000.0).unwrap().2[1].1.len(), 1, "boundaries are exact");
        assert_eq!(dvr.edge_ms(), Some(10000.0));
    }

    #[test]
    fn highlights_keep_the_best_per_segment() {
        let h = |q: &str, seg: u64, start: f64, score: f64| Hit { query: q.into(), revision: None, segment: json!(seg), start_s: start, end_s: start + 2.0, score, snippet: Value::Null };
        let out = top(vec![h("a", 1, 2.0, 0.4), h("b", 1, 2.0, 0.9), h("a", 3, 6.0, 0.5), h("b", 0, 0.0, 0.1)], 2);
        assert_eq!(out.iter().map(|h| (h.query.as_str(), h.start_s)).collect::<Vec<_>>(), [("b", 2.0), ("a", 6.0)]);
    }
}
