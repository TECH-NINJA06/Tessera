//! A saved clip's playback id at the edge: virtual manifests over the pinned revision's segments (design: `crate::clips`).

use std::sync::{LazyLock, Mutex};

use tessera_packager::clip::{self as pc, Window};
use tessera_packager::manifest::{self, Index};

use super::*;

/// The bytes one object may serve to a clip: `[lo, hi)`, or all of it when every segment it holds is in the clip.
struct Span {
    lo: u64,
    hi: u64,
    whole: bool,
}

/// A clip's trimmed index and the objects its playback id may read.
pub(super) struct ClipView {
    index: Index,
    window: Window,
    spans: HashMap<String, Span>,
}

/// Views by (clip, commit checksum): a new commit generation of the revision rebuilds them.
type Views = Mutex<HashMap<(Uuid, String), Arc<ClipView>>>;
static VIEWS: LazyLock<Views> = LazyLock::new(Default::default);

/// The clip row behind a playback id (the primary: it may be seconds old); clips play only while the feature is on.
pub(super) async fn row(state: &AppState, tenant: Uuid, id: Uuid) -> Result<tessera_db::clips::ClipRow, Problem> {
    crate::features::require(state, tenant, tessera_core::features::Feature::SemanticClips).await?;
    let mut tx = state.db.tenant_read_tx(tenant).await?;
    let row = tessera_db::clips::get(&mut tx, tenant, id).await?;
    tx.commit().await?;
    let row = row.ok_or_else(|| Problem::not_found("playback ID"))?;
    // Phase 5: a live clip also needs live streaming on.
    if row.segment_index.is_some() {
        crate::features::require(state, tenant, tessera_core::features::Feature::Live).await?;
    }
    Ok(row)
}

fn window_of(c: &tessera_db::clips::ClipRow) -> Window {
    Window { start_s: c.start_s, end_s: c.end_s, segments: c.segments.max(1) as u32 }
}

/// A clip plays while its pinned revision exists; after retention purged it, `410 clip.revision_purged`.
pub(super) fn playable(t: &Target) -> Result<Uuid, Problem> {
    match &t.current {
        Some(r) if r.purged_at.is_some() => Err(Problem::new(StatusCode::GONE, "clip.revision_purged", "Clip revision deleted")
            .detail("the revision this clip was cut from was deleted by retention; create the clip again from the current revision")),
        Some(r) if r.commit_generation >= 1 && (r.state().is_some_and(RevisionState::is_playable) || r.state == "superseded") => Ok(r.id),
        // Phase 5: a live clip plays its segment table while the session's recording is still pending.
        Some(r) if r.state == "pending" && t.clip.as_ref().is_some_and(|c| c.segment_index.is_some()) => Ok(r.id),
        _ => Err(Problem::new(StatusCode::CONFLICT, "playback.not_ready", "Not ready").detail("the clip's revision is not playable")),
    }
}

/// Read and parse a revision's `index.json` from the customer's storage (read only).
async fn read_index(state: &AppState, t: &Target, rev: Uuid, span: &tracing::Span) -> Result<Index, Problem> {
    let raw = read(state, t, rev, manifest::INDEX, span).await?;
    serde_json::from_slice(&raw).map_err(|e| Problem::internal(format!("index.json: {e}")))
}

/// The index.json of `asset`'s revision `rev`, as playback reads it (the API snaps new clips with it).
pub(crate) async fn revision_index(state: &AppState, tenant: Uuid, asset: Uuid, rev: Uuid) -> Result<Index, Problem> {
    let t = open_target(state, tenant, asset, false, vec![], None).await?;
    let span = edge_span(state, &t, "clip");
    read_index(state, &t, rev, &span).await
}

async fn view(state: &AppState, t: &Target, rev: Uuid, span: &tracing::Span) -> Result<Arc<ClipView>, Problem> {
    let c = t.clip.as_ref().ok_or_else(|| Problem::internal("not a clip"))?;
    let key = (c.id, t.current.as_ref().and_then(|r| r.commit_checksum.clone()).unwrap_or_default());
    if let Some(v) = VIEWS.lock().unwrap().get(&key) {
        return Ok(v.clone());
    }
    let window = window_of(c);
    let (full, index) = match &c.segment_index {
        // Phase 5: a live clip's own table (already trimmed); its segments are the recording's objects.
        Some(ix) => {
            let ix: Index = serde_json::from_value(ix.0.clone()).map_err(|e| Problem::internal(format!("segment_index: {e}")))?;
            (ix.clone(), ix)
        }
        None => {
            let full = read_index(state, t, rev, span).await?;
            let index = pc::trim(&full, &window);
            (full, index)
        }
    };
    if index.renditions.is_empty() {
        return Err(Problem::new(StatusCode::GONE, "clip.out_of_range", "Clip out of range").detail("the revision has no segments in the clip's range"));
    }
    let mut spans: HashMap<String, Span> = HashMap::new();
    for r in &index.renditions {
        spans.insert(r.init.path.clone(), Span { lo: 0, hi: u64::MAX, whole: true });
        for s in &r.segments {
            let (lo, hi) = (s.offset.unwrap_or(0), s.offset.unwrap_or(0) + s.size);
            let e = spans.entry(s.path.clone()).or_insert(Span { lo, hi, whole: false });
            (e.lo, e.hi) = (e.lo.min(lo), e.hi.max(hi));
        }
    }
    for r in &full.renditions {
        for p in r.segments.iter().map(|s| &s.path).collect::<std::collections::HashSet<_>>() {
            let kept = index.renditions.iter().find(|k| k.id == r.id).map_or(0, |k| k.segments.iter().filter(|s| &s.path == p).count());
            if let Some(e) = spans.get_mut(p) {
                e.whole = kept == r.segments.iter().filter(|s| &s.path == p).count();
            }
        }
    }
    let v = Arc::new(ClipView { index, window, spans });
    let mut m = VIEWS.lock().unwrap();
    if m.len() > 4096 {
        m.clear();
    }
    m.insert(key, v.clone());
    Ok(v)
}

/// The clip's HLS master or DASH MPD, relative to the revision folder like the stored ones.
pub(super) async fn entry(state: &AppState, t: &Target, rev: Uuid, kind: &str, span: &tracing::Span) -> Result<String, Problem> {
    let v = view(state, t, rev, span).await?;
    Ok(if kind == "hls" { manifest::master_playlist(&v.index.renditions, &v.index.captions) } else { pc::dash_manifest(&v.index) })
}

/// Cut a WebVTT file (captions, storyboard) to the clip's window; anything else passes through.
pub(super) fn window(t: &Target, vtt: String) -> String {
    match &t.clip {
        Some(c) => pc::window_vtt(&vtt, c.start_s, c.end_s),
        None => vtt,
    }
}

impl ClipView {
    /// A generated media or subtitle playlist (`hls/<id>/media.m3u8`).
    pub(super) fn playlist(&self, path: &str) -> Option<String> {
        let id = path.strip_prefix("hls/")?.strip_suffix("/media.m3u8")?;
        if let Some(r) = self.index.renditions.iter().find(|r| r.id == id) {
            return Some(manifest::media_playlist(r));
        }
        let c = self.index.captions.iter().find(|c| c.id == id)?;
        Some(manifest::subtitle_playlist(c, self.window.duration_s()))
    }
}

/// Bytes `a-b` of a `Range: bytes=a-b` header.
fn closed_range(h: &str) -> Option<(u64, u64)> {
    let (a, b) = h.trim().strip_prefix("bytes=")?.split_once('-')?;
    let (a, b) = (a.trim().parse().ok()?, b.trim().parse().ok()?);
    (a <= b).then_some((a, b))
}

/// A clip's playback id reads only its own objects: playlists it generates, its segments (byte spans of chunk files),
/// init segments, captions and thumbnails. Anything else is `403 clip.out_of_range`.
pub(super) async fn scope(state: &AppState, t: &Target, rev: Uuid, path: &str, headers: &HeaderMap, span: &tracing::Span) -> Result<Arc<ClipView>, Problem> {
    let out = || Problem::new(StatusCode::FORBIDDEN, "clip.out_of_range", "Outside the clip").detail("this playback ID plays only its clip's segments");
    if t.current.as_ref().map(|r| r.id) != Some(rev) {
        return Err(Problem::not_found("object"));
    }
    let v = view(state, t, rev, span).await?;
    if path.ends_with(".m3u8") || path.starts_with("captions/") || path.starts_with("thumbs/") {
        return Ok(v);
    }
    let s = v.spans.get(path).ok_or_else(out)?;
    let range = headers.get(header::RANGE).and_then(|h| h.to_str().ok());
    let ok = s.whole || range.and_then(closed_range).is_some_and(|(a, b)| a >= s.lo && b < s.hi);
    if !ok {
        return Err(out());
    }
    Ok(v)
}
