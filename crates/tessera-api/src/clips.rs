//! Semantic clips (Phase 4, behind `Feature::SemanticClips`): `/v1/assets/{id}/clips` and `/v1/clips`.
//!
//! Design review
//! - Goal: share a moment of a video ("where X is said") as its own playable thing, with no media written (done when:
//!   "A clip plays with no new media written"). Tessera hosts no customer media, so a clip is only metadata.
//! - A clip is a row (`clips`: parent asset, pinned revision, requested and snapped range, title, source, created_by)
//!   plus its own playback id (`playback_ids.clip_id`). That playback id is the clip's token scope: viewer tokens,
//!   origin lists, signed playback, CDN steering and P2P opt-in all work as for any playback id, and it reads only the
//!   clip's objects (`403 clip.out_of_range` otherwise).
//! - Snapping: start snaps down and end up to the segment boundaries of the reference rendition (the first video
//!   rung; all video rungs share boundaries), 1 ms tolerance; padding widens the request first. The API reports the
//!   requested and the snapped range. Other renditions keep the segments whose midpoint is inside the window, which
//!   absorbs AAC frame drift (`tessera_packager::clip`).
//! - Virtual manifests: the edge reads the pinned revision's `index.json`, trims it and renders HLS master/media
//!   playlists and a DASH MPD with the packager's own writers, so Tier A files and Tier B/C chunk byte ranges come out
//!   exactly as for the parent. No `EXT-X-DISCONTINUITY`: a clip is one contiguous run of one encode. Init segments are
//!   the parent's. Captions and the storyboard are WebVTT cut to the window (text generated per request, not media);
//!   the poster is the parent's.
//! - Timeline: a clip starts at 0. DASH sets `presentationTimeOffset` to the first segment's time; HLS players start
//!   at the playlist's first segment; cues are shifted by `start_s`. `start_s` maps clip time back to the parent's.
//! - Search: `query` on create runs `POST /v1/assets/search` over the asset, takes the top hit, pins the revision the
//!   index describes and pads it (`padding_s`); a hit's `clip` object can also be posted as is.
//! - New revisions: a clip stays pinned to its revision. A clip quotes specific content; re-snapping to a new encode
//!   (an edit, a re-cut) could silently change what it shows and where its boundaries fall. Superseded revisions keep
//!   playing until retention purges them, then playback answers `410 clip.revision_purged` and the clip reports
//!   `state: revision_purged`.
//! - Deletion: clips follow their parent (hidden at once, rows cascade on purge); deleting a clip deletes its
//!   playback ids. Clips are left out of the storage-side asset record, so a D0 rebuilt from storage has none.
//! - Live streams (Phase 5): live DVR clips and highlights are in `crate::live::clips`.
//! - Not covered: frame-accurate cuts (they would need new media), the spec's
//!   playback-level `?q=` query without a saved clip.

use axum::Json;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use serde::Deserialize;
use serde_json::{Value, json};
use tessera_core::PlaybackPolicy;
use tessera_core::RevisionState;
use tessera_core::features::Feature;
use tessera_db::clips::{self, ClipRow, NewClip};
use tessera_packager::clip::SnapError;
use uuid::Uuid;

use crate::auth::AuthContext;
use crate::extract::{ApiJson, ApiQuery, PageParams, path_id};
use crate::features::require;
use crate::problem::{FieldError, Problem};
use crate::state::AppState;
use crate::ts;

/// Padding is capped so a padded hit stays a moment, not the whole video.
const MAX_PADDING_S: f64 = 60.0;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateClip {
    #[serde(default)]
    pub start_s: Option<f64>,
    #[serde(default)]
    pub end_s: Option<f64>,
    /// Pin this revision (a search hit's); default the asset's current one.
    #[serde(default)]
    pub revision_id: Option<Uuid>,
    /// Clip the asset's best search hit for this text (needs the AI index).
    #[serde(default)]
    pub query: Option<String>,
    #[serde(default)]
    pub mode: Option<tessera_index::search::Mode>,
    #[serde(default)]
    pub padding_s: Option<f64>,
    #[serde(default)]
    pub title: Option<String>,
    #[serde(default)]
    pub policy: Option<PlaybackPolicy>,
    #[serde(default)]
    pub allowed_origins: Vec<String>,
    /// Accepted for symmetry with a search hit's `clip` object; must be the path's asset.
    #[serde(default)]
    pub asset_id: Option<Uuid>,
}

/// A clip as the API shows it, with its playback ids.
pub fn view(state: &AppState, c: &ClipRow, pids: &[tessera_db::playback::PlaybackIdRow]) -> Value {
    let pids: Vec<Value> = pids.iter().map(|p| crate::playback::playback_view(state, p)).collect();
    let first = pids.first().cloned().unwrap_or(Value::Null);
    json!({
        "id": c.id,
        "asset_id": c.asset_id,
        "revision_id": c.revision_id,
        "title": c.title,
        "start_s": c.start_s,
        "end_s": c.end_s,
        "duration_s": c.end_s - c.start_s,
        "segments": c.segments,
        "requested": {"start_s": c.requested_start_s, "end_s": c.requested_end_s},
        "timeline": {"starts_at_s": 0.0, "parent_offset_s": c.start_s},
        "source": c.source.0,
        "live_stream_id": c.live_stream_id,
        "state": if c.revision_purged { "revision_purged" } else { "ready" },
        "playback_id": first["id"],
        "hls_url": first["hls_url"],
        "dash_url": first["dash_url"],
        "playback_ids": pids,
        "created_by": c.created_by,
        "created_at": ts(c.created_at),
    })
}

pub(crate) fn snap_problem(e: SnapError) -> Problem {
    let field = if e == SnapError::Empty { "end_s" } else { "start_s" };
    Problem::invalid("clip.invalid", vec![FieldError::new(field, e.message())])
}

/// The top search hit of `query` in this asset: (revision, start, end, source).
pub(crate) async fn best_hit(state: &AppState, auth: &AuthContext, asset: Uuid, query: &str, mode: Option<tessera_index::search::Mode>) -> Result<(Option<Uuid>, f64, f64, Value), Problem> {
    let req = crate::ai::SearchRequest {
        query: query.to_string(),
        asset_ids: Some(vec![asset]),
        created_after: None,
        created_before: None,
        min_score: None,
        limit: Some(1),
        mode,
        weights: None,
        expand: None,
    };
    let Json(r) = crate::ai::search(State(state.clone()), auth.clone(), ApiJson(req)).await?;
    let hit = r["data"].get(0).ok_or_else(|| {
        Problem::new(StatusCode::NOT_FOUND, "clip.no_match", "No match").detail("nothing in this asset's index matches the query")
    })?;
    let (Some(start), Some(end)) = (hit["start_s"].as_f64(), hit["end_s"].as_f64()) else {
        return Err(Problem::internal("search hit without a range"));
    };
    let rev = hit["revision_id"].as_str().and_then(|s| s.parse().ok());
    let source = json!({"kind": "search", "query": query, "segment": hit["segment"], "score": hit["score"], "snippet": hit["snippet"]});
    Ok((rev, start, end, source))
}

/// `POST /v1/assets/{id}/clips`: a clip by time range or by search query, snapped to segment boundaries.
pub async fn create(State(state): State<AppState>, auth: AuthContext, Path(id): Path<String>, ApiJson(req): ApiJson<CreateClip>) -> Result<impl IntoResponse, Problem> {
    let tenant = auth.tenant_id;
    require(&state, tenant, Feature::SemanticClips).await?;
    let asset_id = path_id(&id, "asset")?;
    let mut errs = crate::playback::origin_errors(&req.allowed_origins);
    let query = req.query.as_deref().map(str::trim);
    match (query, req.start_s, req.end_s) {
        (Some(q), None, None) if !q.is_empty() && q.chars().count() <= 500 => {}
        (Some(_), None, None) => errs.push(FieldError::new("query", "must be 1-500 characters")),
        (None, Some(_), Some(_)) => {}
        (Some(_), ..) => errs.push(FieldError::new("query", "give either query or start_s and end_s")),
        (None, ..) => errs.push(FieldError::new("start_s", "give start_s and end_s, or query")),
    }
    let padding = req.padding_s.unwrap_or(0.0);
    if !(0.0..=MAX_PADDING_S).contains(&padding) {
        errs.push(FieldError::new("padding_s", "must be 0-60"));
    }
    if req.title.as_ref().is_some_and(|t| t.chars().count() > 200) {
        errs.push(FieldError::new("title", "at most 200 characters"));
    }
    if req.asset_id.is_some_and(|a| a != asset_id) {
        errs.push(FieldError::new("asset_id", "must be the asset in the path"));
    }
    if !errs.is_empty() {
        return Err(Problem::invalid("clip.invalid", errs));
    }

    let mut tx = state.db.tenant_read_tx(tenant).await?;
    let asset = tessera_db::assets::get(&mut tx, tenant, asset_id).await?.ok_or_else(|| Problem::not_found("asset"))?;
    tx.commit().await?;
    let (hit_rev, start, end, source) = match query {
        Some(q) => best_hit(&state, &auth, asset_id, q, req.mode).await?,
        None => (None, req.start_s.unwrap_or_default(), req.end_s.unwrap_or_default(), json!({"kind": "range"})),
    };
    let rev_id = req.revision_id.or(hit_rev).or(asset.current_revision_id).ok_or_else(not_playable)?;
    let title = req.title.as_deref().map(str::trim).filter(|t| !t.is_empty());
    let c = Cut { asset_id, revision_id: rev_id, start_s: start, end_s: end, padding_s: padding, title, source: &source, policy: req.policy, allowed_origins: &req.allowed_origins, live_stream_id: None };
    Ok((StatusCode::CREATED, Json(cut(&state, &auth, &c).await?)))
}

/// A clip to save on a committed revision (by range, search hit, highlight or a recorded live session).
pub(crate) struct Cut<'a> {
    pub asset_id: Uuid,
    pub revision_id: Uuid,
    pub start_s: f64,
    pub end_s: f64,
    pub padding_s: f64,
    pub title: Option<&'a str>,
    pub source: &'a Value,
    pub policy: Option<PlaybackPolicy>,
    pub allowed_origins: &'a [String],
    pub live_stream_id: Option<Uuid>,
}

/// Snap `c` on its revision's segments and save it with a playback id; the clip's view.
pub(crate) async fn cut(state: &AppState, auth: &AuthContext, c: &Cut<'_>) -> Result<Value, Problem> {
    let tenant = auth.tenant_id;
    let asset_id = c.asset_id;
    let mut tx = state.db.tenant_read_tx(tenant).await?;
    let rev = tessera_db::revisions::get(&mut tx, tenant, c.revision_id).await?;
    tx.commit().await?;
    let rev = rev
        .filter(|r| r.asset_id == asset_id)
        .ok_or_else(|| Problem::invalid("clip.invalid", vec![FieldError::new("revision_id", "not a revision of this asset")]))?;
    let playable = rev.state().is_some_and(RevisionState::is_playable) || rev.state == "superseded";
    if rev.purged_at.is_some() || rev.commit_generation < 1 || !playable {
        return Err(not_playable());
    }

    let index = crate::edge::clip::revision_index(state, tenant, asset_id, rev.id).await?;
    let w = tessera_packager::clip::snap(&index, c.start_s - c.padding_s, c.end_s + c.padding_s).map_err(snap_problem)?;
    let created_by = created_by(auth);
    let mut tx = state.db.tenant_tx(tenant).await?;
    let row = clips::insert(
        &mut tx,
        &NewClip {
            id: tessera_core::ids::new_id(),
            tenant_id: tenant,
            asset_id,
            revision_id: rev.id,
            title: c.title,
            requested: (c.start_s, c.end_s),
            snapped: (w.start_s, w.end_s),
            segments: w.segments as i32,
            source: c.source,
            created_by: &created_by,
            live_stream_id: c.live_stream_id,
            segment_index: None,
        },
    )
    .await?;
    let policy = c.policy.unwrap_or(PlaybackPolicy::Public);
    let pid = clips::insert_playback_id(&mut tx, &crate::playback::new_playback_id(), tenant, asset_id, row.id, policy.as_str(), c.allowed_origins).await?;
    tx.commit().await?;
    Ok(view(state, &row, &[pid]))
}

pub(crate) fn created_by(auth: &AuthContext) -> String {
    auth.user_id.map(|u| format!("user:{u}")).unwrap_or_else(|| auth.key_id.clone())
}

pub(crate) fn not_playable() -> Problem {
    Problem::new(StatusCode::CONFLICT, "clip.revision_not_playable", "Revision not playable")
        .detail("clips are cut from a committed revision that retention has not deleted")
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ListParams {
    pub limit: Option<i64>,
    pub cursor: Option<String>,
    pub asset_id: Option<Uuid>,
}

/// `GET /v1/clips?asset_id=`: the tenant's clips, oldest first.
pub async fn list(State(state): State<AppState>, auth: AuthContext, ApiQuery(q): ApiQuery<ListParams>) -> Result<Json<Value>, Problem> {
    let tenant = auth.tenant_id;
    require(&state, tenant, Feature::SemanticClips).await?;
    let page = PageParams { limit: q.limit, cursor: q.cursor };
    let limit = page.limit();
    let mut tx = state.db.tenant_read_tx(tenant).await?;
    let rows = clips::list(&mut tx, tenant, q.asset_id, page.uuid_cursor()?, limit).await?;
    let mut data = Vec::with_capacity(rows.len());
    for c in &rows {
        data.push(view(&state, c, &clips::playback_ids(&mut tx, tenant, c.id).await?));
    }
    tx.commit().await?;
    let next = (rows.len() as i64 == limit).then(|| rows.last().map(|c| c.id.to_string())).flatten();
    Ok(Json(json!({"data": data, "next_cursor": next})))
}

/// `GET /v1/clips/{id}`.
pub async fn get(State(state): State<AppState>, auth: AuthContext, Path(id): Path<String>) -> Result<Json<Value>, Problem> {
    let tenant = auth.tenant_id;
    require(&state, tenant, Feature::SemanticClips).await?;
    let id = path_id(&id, "clip")?;
    let mut tx = state.db.tenant_read_tx(tenant).await?;
    let c = clips::get(&mut tx, tenant, id).await?.ok_or_else(|| Problem::not_found("clip"))?;
    let pids = clips::playback_ids(&mut tx, tenant, id).await?;
    tx.commit().await?;
    Ok(Json(view(&state, &c, &pids)))
}

/// `DELETE /v1/clips/{id}`: the clip and its playback ids; the parent is untouched.
pub async fn delete(State(state): State<AppState>, auth: AuthContext, Path(id): Path<String>) -> Result<Json<Value>, Problem> {
    let tenant = auth.tenant_id;
    require(&state, tenant, Feature::SemanticClips).await?;
    let id = path_id(&id, "clip")?;
    let mut tx = state.db.tenant_tx(tenant).await?;
    let c = clips::delete(&mut tx, tenant, id).await?.ok_or_else(|| Problem::not_found("clip"))?;
    tx.commit().await?;
    state.edge_cache.invalidate();
    Ok(Json(json!({"id": c.id, "asset_id": c.asset_id, "deleted": true})))
}
