//! The AI index API (Phase 4; design in `tessera_index`): `POST /v1/assets/search`, `GET /v1/assets/{id}/transcript`,
//! `GET /v1/index` (the tenant library) and `POST /v1/index/backfill`. All behind `Feature::AiIndex`.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

use axum::Json;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use serde::Deserialize;
use serde_json::{Value, json};
use tessera_core::features::Feature;
use tessera_db::ai_index::{self, LibraryRow};
use tessera_db::connections;
use tessera_index::search::{self, Mode, Query, QueryVectors, Weights};
use tessera_index::{Backends, SegmentIndex};
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;
use uuid::Uuid;

use crate::auth::AuthContext;
use crate::extract::{ApiJson, ApiQuery, PageParams, path_id};
use crate::features::require;
use crate::problem::{FieldError, Problem};
use crate::state::AppState;
use crate::ts;

/// Library rows one query reads at most.
const MAX_ASSETS: i64 = 500;

/// The models this node uses: an all-in-one node (inline jobs) uses its workers' set, so queries match indexes.
pub fn backends(state: &AppState) -> Backends {
    match &state.orchestrator {
        Some(tessera_workflow::Orchestrator::Inline(d)) => d.media.ai.clone(),
        _ => state.config.ai.clone(),
    }
}

/// A library row as the API shows it (also `ai_index` on the asset).
pub fn library_view(r: &LibraryRow) -> Value {
    json!({
        "asset_id": r.asset_id,
        "title": r.title,
        "duration_s": r.duration_s,
        "state": r.state,
        "revision_id": r.revision_id,
        "wanted_revision_id": r.wanted_revision_id,
        "stale": r.revision_id != Some(r.wanted_revision_id),
        "index_version": r.index_version,
        "segments": r.segments,
        "models": r.models.0,
        "transcript_source": r.transcript_source,
        "index_bytes": r.index_bytes,
        "indexed_minutes": r.indexed_minutes,
        "indexed_at": r.indexed_at.map(ts),
        "error": r.error.as_ref().map(|e| &e.0),
        "warnings": r.warnings.0,
        "updated_at": ts(r.updated_at),
    })
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SearchRequest {
    pub query: String,
    #[serde(default)]
    pub asset_ids: Option<Vec<Uuid>>,
    #[serde(default)]
    pub created_after: Option<String>,
    #[serde(default)]
    pub created_before: Option<String>,
    #[serde(default)]
    pub min_score: Option<f32>,
    #[serde(default)]
    pub limit: Option<usize>,
    #[serde(default)]
    pub mode: Option<Mode>,
    #[serde(default)]
    pub weights: Option<Weights>,
    /// Add keywords from the local LLM (`TESSERA_AI_LLM_URL`) before searching.
    #[serde(default)]
    pub expand: Option<bool>,
}

fn time_field(errs: &mut Vec<FieldError>, field: &'static str, v: &Option<String>) -> Option<OffsetDateTime> {
    let s = v.as_ref()?;
    OffsetDateTime::parse(s, &Rfc3339).map_err(|_| errs.push(FieldError::new(field, "must be an RFC 3339 timestamp"))).ok()
}

/// One index, from the cache or the customer's storage.
async fn load(state: &AppState, conn: Arc<tessera_connector::Connection>, tenant: Uuid, r: &LibraryRow) -> Result<Arc<SegmentIndex>, String> {
    let dir = r.index_dir.as_deref().unwrap_or_default();
    let key = format!("{tenant}/{dir}#{}", r.index_sha256.as_deref().unwrap_or_default());
    if let Some(i) = state.ai_cache.get(&key) {
        return Ok(i);
    }
    let (idx, _) = tessera_workflow::index::read_index(&conn, dir).await.map_err(|e| e.to_string())?;
    let idx = Arc::new(idx);
    state.ai_cache.put(&key, idx.clone());
    Ok(idx)
}

/// `POST /v1/assets/search`: segments of the tenant's indexed assets ranked for a text query.
pub async fn search(State(state): State<AppState>, auth: AuthContext, ApiJson(req): ApiJson<SearchRequest>) -> Result<Json<Value>, Problem> {
    let tenant = auth.tenant_id;
    require(&state, tenant, Feature::AiIndex).await?;
    let started = Instant::now();
    let mut errs = vec![];
    let query = req.query.trim().to_string();
    if query.is_empty() || query.chars().count() > 500 {
        errs.push(FieldError::new("query", "must be 1-500 characters"));
    }
    if req.asset_ids.as_ref().is_some_and(|a| a.is_empty() || a.len() > 100) {
        errs.push(FieldError::new("asset_ids", "must list 1-100 assets"));
    }
    let from = time_field(&mut errs, "created_after", &req.created_after);
    let to = time_field(&mut errs, "created_before", &req.created_before);
    let min_score = req.min_score.unwrap_or(0.05);
    if !(0.0..=1.0).contains(&min_score) {
        errs.push(FieldError::new("min_score", "must be 0-1"));
    }
    let limit = req.limit.unwrap_or(10);
    if !(1..=100).contains(&limit) {
        errs.push(FieldError::new("limit", "must be 1-100"));
    }
    let weights = req.weights.unwrap_or_default();
    if [weights.semantic, weights.keyword, weights.visual].iter().any(|w| !(0.0..=1.0).contains(w)) || weights.semantic + weights.keyword + weights.visual <= 0.0 {
        errs.push(FieldError::new("weights", "each 0-1, not all zero"));
    }
    if !errs.is_empty() {
        return Err(Problem::invalid("search.invalid", errs));
    }
    let mode = req.mode.unwrap_or_default();

    let mut tx = state.db.replica_read_tx(tenant).await?;
    let mut rows = ai_index::searchable(&mut tx, tenant, req.asset_ids.as_deref(), from, to, MAX_ASSETS + 1).await?;
    let truncated = rows.len() as i64 > MAX_ASSETS;
    rows.truncate(MAX_ASSETS as usize);
    let mut conns = HashMap::new();
    for id in rows.iter().filter_map(|r| r.connection_id) {
        if conns.contains_key(&id) {
            continue;
        }
        if let Some(row) = connections::get(&mut tx, tenant, id).await? {
            conns.insert(id, state.open_connection(&mut tx, &row).await?);
        }
    }
    tx.commit().await?;

    let mut warnings: Vec<String> = vec![];
    let loads = rows.iter().map(|r| {
        let conn = r.connection_id.and_then(|c| conns.get(&c).cloned());
        let state = state.clone();
        async move {
            match conn {
                Some(c) => load(&state, c, tenant, r).await,
                None => Err("its connection is gone".into()),
            }
        }
    });
    let mut loaded: Vec<(&LibraryRow, Arc<SegmentIndex>)> = vec![];
    for (r, res) in rows.iter().zip(futures::future::join_all(loads).await) {
        match res {
            Ok(i) => loaded.push((r, i)),
            Err(e) => warnings.push(format!("asset {}: index not readable ({e})", r.asset_id)),
        }
    }

    let ai = backends(&state);
    let mut text = query.clone();
    if req.expand == Some(true) {
        match &ai.summarizer {
            Some(llm) => match tessera_index::backends::expand_query(llm.as_ref(), &query).await {
                Ok(x) => text = x,
                Err(e) => warnings.push(format!("query not expanded: {e}")),
            },
            None => warnings.push("expand: no local LLM is configured (TESSERA_AI_LLM_URL)".into()),
        }
    }
    let mut vectors = QueryVectors::default();
    if mode != Mode::Keyword {
        match ai.text.embed_query(&text).await {
            Ok(v) => vectors.text = Some((ai.text.model().id(), v)),
            Err(e) => warnings.push(format!("text embedding unavailable, keyword scores only: {e}")),
        }
        if let Some(f) = &ai.frames {
            match f.embed_text(&text).await {
                Ok(v) => vectors.frames = Some((f.model().id(), v)),
                Err(e) => warnings.push(format!("frame embedding unavailable: {e}")),
            }
        }
    }
    let text_model = vectors.text.as_ref().map(|t| t.0.clone());
    let other = loaded.iter().filter(|(_, i)| i.meta.models.text.as_ref().map(|m| m.id()) != text_model).count();
    if other > 0 && mode != Mode::Keyword {
        warnings.push(format!("{other} asset(s) were indexed with another text model: keyword scores only; backfill with force to re-index"));
    }
    let refs: Vec<&SegmentIndex> = loaded.iter().map(|(_, i)| i.as_ref()).collect();
    let q = Query { text: text.clone(), mode, weights, min_score, limit };
    let hits = search::rank(&refs, &q, &vectors);
    let data: Vec<Value> = hits
        .iter()
        .map(|h| {
            let (row, _) = loaded[h.index];
            json!({
                "asset_id": row.asset_id,
                "revision_id": row.revision_id,
                "title": row.title,
                "segment": h.segment,
                "start_s": h.start_s,
                "end_s": h.end_s,
                "score": h.score,
                "scores": h.scores,
                "snippet": h.snippet,
                "matched_terms": h.matched_terms,
                "thumbnail": h.thumbnail,
                "clip": {"asset_id": row.asset_id, "revision_id": row.revision_id, "start_s": h.start_s, "end_s": h.end_s},
            })
        })
        .collect();
    Ok(Json(json!({
        "query": query,
        "expanded_query": (text != query).then_some(text),
        "mode": mode,
        "data": data,
        "assets_searched": refs.len(),
        "segments_searched": refs.iter().map(|i| i.segments.len()).sum::<usize>(),
        "truncated": truncated,
        "warnings": warnings,
        "took_ms": started.elapsed().as_millis() as u64,
    })))
}

/// The ready row of an asset, or 404 `index.not_found`.
async fn ready_row(state: &AppState, tenant: Uuid, id: Uuid) -> Result<LibraryRow, Problem> {
    let mut tx = state.db.tenant_read_tx(tenant).await?;
    let asset = tessera_db::assets::get(&mut tx, tenant, id).await?.ok_or_else(|| Problem::not_found("asset"))?;
    let row = ai_index::get(&mut tx, tenant, asset.id).await?;
    tx.commit().await?;
    row.filter(|r| r.index_dir.is_some() && r.connection_id.is_some()).ok_or_else(|| {
        Problem::new(StatusCode::NOT_FOUND, "index.not_found", "Not indexed").detail("this asset has no AI index yet (POST /v1/index/backfill)")
    })
}

/// `GET /v1/assets/{id}/transcript`: the indexed transcript, read from the customer's storage.
pub async fn transcript(State(state): State<AppState>, auth: AuthContext, Path(id): Path<String>) -> Result<Json<Value>, Problem> {
    let tenant = auth.tenant_id;
    require(&state, tenant, Feature::AiIndex).await?;
    let r = ready_row(&state, tenant, path_id(&id, "asset")?).await?;
    let mut tx = state.db.tenant_read_tx(tenant).await?;
    let row = connections::get(&mut tx, tenant, r.connection_id.unwrap_or_default()).await?.ok_or_else(|| Problem::not_found("connection"))?;
    let conn = state.open_connection(&mut tx, &row).await?;
    tx.commit().await?;
    let path = format!("{}/transcript.vtt", r.index_dir.as_deref().unwrap_or_default());
    let vtt = conn.read_all(&path).await.map_err(|e| {
        Problem::new(StatusCode::BAD_GATEWAY, e.type_code(), "Customer storage error").with("source", "customer_storage").detail("the transcript could not be read")
    })?;
    let cues = tessera_index::text::parse_vtt(&String::from_utf8_lossy(&vtt));
    Ok(Json(json!({
        "asset_id": r.asset_id,
        "revision_id": r.revision_id,
        "index_version": r.index_version,
        "source": r.transcript_source,
        "models": r.models.0,
        "cues": cues,
    })))
}

/// `GET /v1/index`: the tenant library (assets, titles, durations, index versions and state).
pub async fn library(State(state): State<AppState>, auth: AuthContext, ApiQuery(page): ApiQuery<PageParams>) -> Result<Json<Value>, Problem> {
    let tenant = auth.tenant_id;
    require(&state, tenant, Feature::AiIndex).await?;
    let limit = page.limit();
    let mut tx = state.db.tenant_read_tx(tenant).await?;
    let rows = ai_index::list(&mut tx, tenant, page.uuid_cursor()?, limit).await?;
    tx.commit().await?;
    let next = (rows.len() as i64 == limit).then(|| rows.last().map(|r| r.asset_id.to_string())).flatten();
    Ok(Json(json!({"data": rows.iter().map(library_view).collect::<Vec<_>>(), "next_cursor": next})))
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BackfillRequest {
    #[serde(default)]
    pub asset_ids: Option<Vec<Uuid>>,
    /// Re-index assets already indexed (after a model change).
    #[serde(default)]
    pub force: bool,
}

/// `POST /v1/index/backfill`: queue committed assets that have no index for their current revision.
pub async fn backfill(State(state): State<AppState>, auth: AuthContext, ApiJson(req): ApiJson<BackfillRequest>) -> Result<impl IntoResponse, Problem> {
    let tenant = auth.tenant_id;
    require(&state, tenant, Feature::AiIndex).await?;
    if req.asset_ids.as_ref().is_some_and(|a| a.is_empty() || a.len() > 1000) {
        return Err(Problem::invalid("backfill.invalid", vec![FieldError::new("asset_ids", "must list 1-1000 assets")]));
    }
    let mut tx = state.db.tenant_tx(tenant).await?;
    let found = ai_index::backfill_candidates(&mut tx, tenant, req.asset_ids.as_deref(), req.force, 10_000).await?;
    for (asset, rev, path, duration) in &found {
        ai_index::enqueue(&mut tx, tenant, *asset, *rev, &tessera_workflow::index::title_of(path), *duration).await?;
    }
    tx.commit().await?;
    // An all-in-one node indexes now; otherwise the indexer pool picks the queue up.
    if let (false, Some(tessera_workflow::Orchestrator::Inline(deps))) = (found.is_empty(), &state.orchestrator) {
        let deps = deps.clone();
        tokio::spawn(async move {
            if let Err(e) = tessera_workflow::index::run(&deps, None).await {
                tracing::warn!(error = %e, "backfill not run; the janitor retries");
            }
        });
    }
    let ids: Vec<Uuid> = found.iter().map(|f| f.0).collect();
    Ok((StatusCode::ACCEPTED, Json(json!({"queued": ids.len(), "asset_ids": ids, "force": req.force}))))
}

/// The janitor's turn (all-in-one nodes only): run due index jobs.
pub async fn run_due(state: &AppState) {
    if let Some(tessera_workflow::Orchestrator::Inline(deps)) = &state.orchestrator
        && let Err(e) = tessera_workflow::index::run(deps, None).await
    {
        tracing::warn!(error = %e, "index queue not run");
    }
}
