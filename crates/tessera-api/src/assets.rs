//! `/v1/assets` (spec: "POST /v1/assets: register an existing file by path, or attach an upload; set storage policy
//! and ladder"; "GET /v1/assets/{id}: state, revisions, rungs materialized, durations, errors").

use axum::Json;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::IntoResponse;
use serde::Deserialize;
use serde_json::{Value, json};
use tessera_core::{ConnectionState, JobKind, Provider, RevisionState, StoragePolicy, Tier, ids};
use tessera_db::assets::{self, AssetRow, NewAsset};
use tessera_db::revisions::{self, RevisionRow};
use tessera_db::{Tx, connections, jobs};
use tessera_encode::ladder;
use tessera_workflow::AssetJob;
use uuid::Uuid;

use crate::auth::AuthContext;
use crate::extract::{ApiJson, ApiQuery, PageParams, path_id};
use crate::problem::{FieldError, Problem};
use crate::state::AppState;
use crate::ts;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateAsset {
    pub connection_id: Uuid,
    /// Source object path inside the connection's bucket.
    #[serde(default)]
    pub path: Option<String>,
    /// Google Drive: the id of a file the user picked (Google Picker).
    #[serde(default)]
    pub drive_file_id: Option<String>,
    #[serde(default)]
    pub storage_policy: Option<StoragePolicy>,
    /// Rung names; default: the five default rungs.
    #[serde(default)]
    pub rungs: Option<Vec<String>>,
    /// Lazy and archive: demote rungs built on demand once idle this many days.
    #[serde(default)]
    pub demote_after_days: Option<i32>,
    /// Codec families: `h264` (always, the fallback) and opt-in `av1`.
    #[serde(default)]
    pub codecs: Option<Vec<String>>,
    /// Speech-recognition captions (spec: "Whisper captions, opt-in").
    #[serde(default)]
    pub auto_captions: Option<bool>,
    /// Phase 4: `false` keeps this asset out of the AI index even when the account has it on.
    #[serde(default)]
    pub ai_index: Option<bool>,
    /// Phase 5: CENC cbcs encryption for these DRM systems (tenant feature `drm`).
    #[serde(default)]
    pub drm: Option<crate::drm::DrmRequest>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AddRungs {
    pub rungs: Vec<String>,
}

/// Normalize a source path: no leading slash, no empty or dot segments.
pub fn normalize_source_path(p: &str) -> Result<String, String> {
    let p = p.trim().trim_start_matches('/');
    if p.is_empty() || p.ends_with('/') {
        return Err("must name an object, not a folder".into());
    }
    if p.len() > 1024 {
        return Err("longer than 1024 characters".into());
    }
    if p.split('/').any(|s| s.is_empty() || s == "." || s == "..") {
        return Err("has an empty, \".\" or \"..\" segment".into());
    }
    if p.chars().any(char::is_control) {
        return Err("contains control characters".into());
    }
    Ok(p.to_string())
}

pub(crate) fn ladder_spec(rungs: Option<&[String]>) -> Result<Value, FieldError> {
    ladder_spec_with(rungs, None, false)
}

/// The ladder spec stored on a revision. `codecs` adds a family's twin of every
/// H.264 rung (`av1_720p` for `720p`); H.264 is always kept as the fallback.
pub(crate) fn ladder_spec_with(rungs: Option<&[String]>, codecs: Option<&[String]>, auto_captions: bool) -> Result<Value, FieldError> {
    let mut families = vec![ladder::VideoCodec::H264];
    for c in codecs.unwrap_or_default() {
        match ladder::VideoCodec::parse(c) {
            Some(f) if !families.contains(&f) => families.push(f),
            Some(_) => {}
            None => return Err(FieldError::new("codecs", format!("unknown codec {c:?}; use h264 or av1"))),
        }
    }
    let mut names: Vec<String> = match rungs {
        None => ladder::default_ladder()
            .into_iter()
            .filter(|r| !r.opt_in)
            .map(|r| r.name)
            .collect(),
        Some(list) => {
            if list.is_empty() {
                return Err(FieldError::new("rungs", "must not be empty"));
            }
            for n in list {
                if tessera_encode::hdr::is_hdr_rung(n) {
                    return Err(FieldError::new("rungs", format!("{n:?}: HDR rungs are added for HDR sources when the hdr feature is on")));
                }
                if ladder::by_name(n).is_none() {
                    return Err(FieldError::new("rungs", format!("unknown rung {n:?}")));
                }
            }
            list.to_vec()
        }
    };
    for n in &names {
        let fam = ladder::codec_of(n);
        if !families.contains(&fam) {
            families.push(fam);
        }
    }
    for n in names.clone() {
        let base = ladder::split_name(&n).1;
        names.extend(families.iter().map(|f| ladder::rung_name(*f, base)));
    }
    names.sort_by_key(|n| ladder::by_name(n).map(|r| (r.height, r.codec == ladder::VideoCodec::Av1)).unwrap_or_default());
    names.dedup();
    Ok(json!({
        "rungs": names,
        "codec": "h264",
        "codecs": families.iter().map(|f| f.as_str()).collect::<Vec<_>>(),
        "auto_captions": auto_captions,
        "preset": "faster",
        "fast_start": {"rung": "360p", "preset": "veryfast"},
    }))
}

fn revision_view(r: &RevisionRow, jobs: Option<&[jobs::JobRow]>) -> Value {
    let mut v = json!({
        "id": r.id,
        "state": r.state,
        "rungs_requested": r.ladder_spec.0["rungs"],
        "codecs": r.ladder_spec.0.get("codecs").cloned().unwrap_or_else(|| json!(["h264"])),
        "auto_captions": r.ladder_spec.0["auto_captions"].as_bool().unwrap_or(false),
        "hdr": r.ladder_spec.0.get("hdr").cloned().unwrap_or(Value::Null),
        "per_title": r.ladder_spec.0.get("per_title").cloned().unwrap_or(Value::Null),
        "drm": r.ladder_spec.0.get("drm").cloned().unwrap_or(Value::Null),
        "rungs_materialized": r.rungs_materialized,
        "commit_generation": r.commit_generation,
        "error": r.error.as_ref().map(|e| crate::origin::error_view(&e.0)),
        "created_at": ts(r.created_at),
        "updated_at": ts(r.updated_at),
        "committed_at": r.committed_at.map(ts),
    });
    if let Some(jobs) = jobs {
        v["jobs"] = jobs
            .iter()
            .map(|j| {
                json!({
                    "kind": j.kind,
                    "state": j.state,
                    "attempts": j.attempts,
                    "detail": j.detail.as_ref().map(|d| &d.0),
                    "error": j.error.as_ref().map(|e| crate::origin::error_view(&e.0)),
                    "started_at": j.started_at.map(ts),
                    "finished_at": j.finished_at.map(ts),
                })
            })
            .collect::<Vec<_>>()
            .into();
    }
    v
}

fn asset_view(a: &AssetRow, current: Option<&RevisionRow>) -> Value {
    let metadata = a.metadata.as_ref().map(|m| &m.0);
    json!({
        "id": a.id,
        "connection_id": a.connection_id,
        "path": a.source_path,
        "storage_policy": a.storage_policy,
        "demote_after_days": a.demote_after_days,
        "watch_folder_id": a.watch_folder_id,
        "rungs_materialized": current.map(|r| &r.rungs_materialized),
        "rungs_pending": current.map(|r| crate::demand::pending_rungs(a, r)).unwrap_or_default(),
        "state": current.map(|r| r.state.as_str()),
        "current_revision_id": a.current_revision_id,
        "duration_s": metadata.and_then(|m| m.get("duration_s")),
        "metadata": metadata.filter(|m| m.get("rejection").is_none()),
        "source_version": a.source_version.as_ref().map(|v| &v.0),
        "error": current.and_then(|r| r.error.as_ref()).map(|e| crate::origin::error_view(&e.0)),
        "created_at": ts(a.created_at),
        "updated_at": ts(a.updated_at),
    })
}

async fn full_view(state: &AppState, tx: &mut Tx, tenant: Uuid, a: &AssetRow) -> Result<Value, Problem> {
    let revs = revisions::list_for_asset(tx, tenant, a.id).await?;
    let current = revs.iter().find(|r| Some(r.id) == a.current_revision_id);
    let mut v = asset_view(a, current);
    let mut out = vec![];
    for r in &revs {
        let jobs = if Some(r.id) == a.current_revision_id {
            Some(jobs::list_for_revision(tx, tenant, r.id).await?)
        } else {
            None
        };
        let mut rv = revision_view(r, jobs.as_deref());
        if let Some(p) = revisions::paused(tx, tenant, r.id).await? {
            rv["paused"] = p;
        }
        out.push(rv);
    }
    // Tier B/C: the streaming copy and the write-back to the customer's folder.
    let d3 = tessera_db::d3::list_for_asset(tx, tenant, a.id).await?;
    let wb = tessera_db::writebacks::list_for_asset(tx, tenant, a.id).await?;
    for rv in out.iter_mut() {
        let id = rv["id"].as_str().and_then(|s| s.parse::<Uuid>().ok());
        if let Some(d) = d3.iter().find(|d| Some(d.revision_id) == id) {
            rv["streaming_copy"] = json!({
                "resident": d.evicted_at.is_none(),
                "bytes": d.bytes,
                "objects": d.objects,
                "last_access_at": ts(d.last_access_at),
                "evicted_at": d.evicted_at.map(ts),
                "evictions": d.evictions,
                "restores": d.rematerializations,
            });
        }
        if let Some(w) = wb.iter().find(|w| Some(w.revision_id) == id) {
            rv["writeback"] = writeback_view(w);
        }
    }
    v["paused"] = out.iter().find(|r| r["id"] == json!(a.current_revision_id)).map(|r| r["paused"].clone()).unwrap_or(Value::Null);
    v["revisions"] = out.into();
    v["ai_index"] = tessera_db::ai_index::get(tx, tenant, a.id).await?.as_ref().map(crate::ai::library_view).into();
    v["playback_ids"] = tessera_db::playback::list_for_asset(tx, tenant, a.id)
        .await?
        .iter()
        .map(|p| crate::playback::playback_view(state, p))
        .collect::<Vec<_>>()
        .into();
    Ok(v)
}

pub async fn create(
    State(state): State<AppState>,
    auth: AuthContext,
    ApiJson(req): ApiJson<CreateAsset>,
) -> Result<impl IntoResponse, Problem> {
    let tenant = auth.tenant_id;
    engine(&state)?;
    let mut errs = vec![];
    let path = match (&req.path, &req.drive_file_id) {
        (Some(p), None) => normalize_source_path(p).unwrap_or_else(|m| {
            errs.push(FieldError::new("path", m));
            String::new()
        }),
        (None, Some(id)) if tessera_connector::drive::valid_file_id(id) => format!("{}{id}", tessera_connector::drive::ID_PREFIX),
        (None, Some(_)) => {
            errs.push(FieldError::new("drive_file_id", "not a Drive file id"));
            String::new()
        }
        _ => {
            errs.push(FieldError::new("path", "pass exactly one of path and drive_file_id"));
            String::new()
        }
    };
    if let Some(d) = req.demote_after_days {
        if !(1..=3650).contains(&d) {
            errs.push(FieldError::new("demote_after_days", "must be 1-3650"));
        }
        if req.storage_policy == Some(StoragePolicy::Eager) {
            errs.push(FieldError::new("demote_after_days", "applies to lazy and archive assets only"));
        }
    }
    let mut spec = ladder_spec_with(req.rungs.as_deref(), req.codecs.as_deref(), req.auto_captions.unwrap_or(false)).unwrap_or_else(|e| {
        errs.push(e);
        Value::Null
    });
    if req.ai_index == Some(false) && spec.is_object() {
        spec["ai_index"] = json!(false);
    }
    if !errs.is_empty() {
        return Err(Problem::invalid("asset.invalid", errs));
    }
    // Phase 5: the content key is made before the asset exists, and stored with it.
    let drm = match &req.drm {
        Some(d) => Some(crate::drm::plan(&state, tenant, d, &spec).await?),
        None => None,
    };
    if let Some(d) = &drm {
        spec["drm"] = d.spec();
    }

    let (asset, rev) =
        register_with(&state, tenant, req.connection_id, &path, req.storage_policy, req.demote_after_days, &spec, drm.as_ref()).await?;
    let asset_id = asset.id;
    let mut headers = HeaderMap::new();
    if let Ok(v) = HeaderValue::from_str(&format!("/v1/assets/{asset_id}")) {
        headers.insert(header::LOCATION, v);
    }
    let mut v = asset_view(&asset, Some(&rev));
    v["revisions"] = vec![revision_view(&rev, Some(&[]))].into();
    Ok((StatusCode::CREATED, headers, Json(v)))
}

pub(crate) fn engine(state: &AppState) -> Result<tessera_workflow::Orchestrator, Problem> {
    state.orchestrator.clone().ok_or_else(|| {
        Problem::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "workflow.unavailable",
            "Processing unavailable",
        )
        .detail("this API instance has no job engine configured")
    })
}

/// Default ladder spec (used by uploads that register their asset).
pub fn default_ladder_spec() -> Value {
    ladder_spec(None).expect("default ladder is valid")
}

/// Create an asset and its first revision on an active connection and start the revision's job graph. `policy: None`
/// takes the spec default for the connection's tier (lazy on object stores, eager on drives and local disks).
pub async fn register(
    state: &AppState,
    tenant: Uuid,
    connection_id: Uuid,
    path: &str,
    policy: Option<StoragePolicy>,
    demote_after_days: Option<i32>,
    spec: &Value,
) -> Result<(AssetRow, RevisionRow), Problem> {
    register_with(state, tenant, connection_id, path, policy, demote_after_days, spec, None).await
}

/// [`register`], for an asset with a DRM content key planned ([`crate::drm::plan`]).
#[allow(clippy::too_many_arguments)]
pub async fn register_with(
    state: &AppState,
    tenant: Uuid,
    connection_id: Uuid,
    path: &str,
    policy: Option<StoragePolicy>,
    demote_after_days: Option<i32>,
    spec: &Value,
    drm: Option<&crate::drm::Planned>,
) -> Result<(AssetRow, RevisionRow), Problem> {
    let orchestrator = engine(state)?;
    crate::accounts::require_verified(state, tenant).await?;
    crate::billing::check_encode(state, tenant).await?;
    let mut tx = state.db.tenant_tx(tenant).await?;
    let conn = connections::get(&mut tx, tenant, connection_id)
        .await?
        .ok_or_else(|| {
            Problem::invalid(
                "asset.invalid",
                vec![FieldError::new("connection_id", "no such connection")],
            )
        })?;
    if conn.state != ConnectionState::Active.as_str() {
        return Err(Problem::new(
            StatusCode::CONFLICT,
            "connection.not_active",
            "Connection not active",
        )
        .detail(format!(
            "the connection is {}; it must pass conformance first",
            conn.state
        )));
    }
    // Region pinning: refused before anything is created (week 30).
    let allowed = tessera_db::tenants::get(&mut tx, tenant).await?.map(|t| t.regions_allowed).unwrap_or_default();
    let home = state.home_of(&conn);
    if let Err(tessera_workflow::PlaceError::NotAllowed { region, allowed }) =
        (tessera_workflow::Placement { region: home, allowed, placed_from: None, vpc_pool: None }).check()
    {
        return Err(crate::regions::not_allowed(&region, &allowed));
    }
    let tier: Tier = conn.tier.parse().unwrap_or(Tier::A);
    let invalid = |field: &str, msg: &str| Problem::invalid("asset.invalid", vec![FieldError::new(field, msg)]);
    let by_id = path.starts_with(tessera_connector::drive::ID_PREFIX);
    if conn.provider == Provider::Gdrive.as_str() && !by_id {
        return Err(invalid("path", "Drive sources are chosen with the Picker: pass drive_file_id"));
    }
    if conn.provider != Provider::Gdrive.as_str() && by_id {
        return Err(invalid("drive_file_id", "only for gdrive connections"));
    }
    // Tier C: `<root>/<path>` on the agent's machine, stored as `agent:<root>/<path>`.
    let agent_path;
    let path = if conn.provider == Provider::Agent.as_str() {
        agent_path = format!("{}{}", tessera_connector::agent::ID_PREFIX, path.strip_prefix(tessera_connector::agent::ID_PREFIX).unwrap_or(path));
        if tessera_connector::agent::source_path(&agent_path).is_none() {
            return Err(invalid("path", "agent sources are <root name>/<path inside it>, with no empty, \".\" or \"..\" segments"));
        }
        agent_path.as_str()
    } else {
        path
    };
    // A Tier B or agent source is read once: every rung is made from that one read.
    if tessera_core::model::read_once(&conn.provider, &conn.tier) && policy.is_some_and(|p| p != StoragePolicy::Eager) {
        return Err(invalid("storage_policy", "a Tier B (drive) or agent source is read once, so its rungs are all made at ingest: only eager"));
    }
    // Its renditions stream from the customer's own bucket: Tessera hosts none.
    if tessera_core::model::read_once(&conn.provider, &conn.tier) {
        let streaming = |detail: &str| Problem::new(StatusCode::CONFLICT, "connection.streaming_required", "Streaming bucket required").detail(detail.to_string());
        let Some(id) = conn.streaming_connection_id else {
            return Err(streaming(
                "videos from Google Drive or a local agent stream from your own bucket (Backblaze B2, Cloudflare R2, S3, ...): connect one, then set it as streaming_connection_id on this connection",
            ));
        };
        let bucket = connections::get(&mut tx, tenant, id).await?;
        if !bucket.is_some_and(|b| b.state == tessera_core::ConnectionState::Active.as_str()) {
            return Err(streaming("the streaming bucket's connection is not active: check its state and verify it again"));
        }
    }
    // Customer-VPC: rung jobs do not run on VPC workers yet, so every rung is made at ingest.
    if conn.customer_held() && policy.is_some_and(|p| p != StoragePolicy::Eager) {
        return Err(invalid("storage_policy", "customer-VPC connections make every rung at ingest: only eager"));
    }
    if drm.is_some() && conn.customer_held() {
        return Err(Problem::new(StatusCode::CONFLICT, "drm.vpc_unsupported", "DRM not available here")
            .detail("customer-VPC workers do not receive content keys yet: DRM assets need a Tessera-run connection"));
    }
    let policy = if conn.customer_held() { StoragePolicy::Eager } else { policy.unwrap_or_else(|| StoragePolicy::default_for(tier)) };
    let (asset_id, revision_id) = (drm.map_or_else(ids::new_id, |d| d.asset_id), ids::new_id());
    let mut asset = assets::insert(
        &mut tx,
        &NewAsset {
            id: asset_id,
            tenant_id: tenant,
            connection_id: conn.id,
            source_path: path,
            storage_policy: policy.as_str(),
            ladder: Some(spec),
        },
    )
    .await?;
    if policy != StoragePolicy::Eager && demote_after_days.is_some() {
        assets::set_demote_after_days(&mut tx, tenant, asset_id, demote_after_days).await?;
        asset.demote_after_days = demote_after_days;
    }
    let rev = revisions::insert(&mut tx, revision_id, tenant, asset_id, spec).await?;
    assets::set_current_revision(&mut tx, tenant, asset_id, revision_id).await?;
    if let Some(d) = drm {
        crate::drm::store(state, &mut tx, tenant, d).await?;
    }
    tessera_db::webhooks::emit(
        &mut tx,
        tenant,
        tessera_db::webhooks::ASSET_CREATED,
        json!({"asset_id": asset_id, "revision_id": revision_id, "connection_id": conn.id, "source": path, "storage_policy": policy.as_str()}),
    )
    .await?;
    tx.commit().await?;
    start_graph(state, &orchestrator, tenant, asset_id, revision_id).await?;
    let asset = AssetRow {
        current_revision_id: Some(revision_id),
        ..asset
    };
    Ok((asset, rev))
}

async fn start_graph(
    state: &AppState,
    orchestrator: &tessera_workflow::Orchestrator,
    tenant: Uuid,
    asset_id: Uuid,
    revision_id: Uuid,
) -> Result<(), Problem> {
    let job = AssetJob {
        tenant_id: tenant,
        asset_id,
        revision_id,
    };
    // In the connection's home region; a pinned tenant's job never leaves its regions.
    let started = match tessera_workflow::placement::place(&state.db, &state.config.regions, tenant, asset_id).await {
        Ok(p) => orchestrator.start_in(job, &p).await,
        Err(e) => Err(e.into()),
    };
    if let Err(e) = started {
        tracing::error!(error = %e, revision = %revision_id, "could not start job graph");
        let refused = crate::regions::place_problem(&e);
        let mut tx = state.db.tenant_tx(tenant).await?;
        let err = match &refused {
            Some(p) => json!({"code": p.code, "detail": p.detail.clone()}),
            None => json!({"code": "workflow.unavailable", "detail": "the job engine did not accept the job"}),
        };
        revisions::transition(&mut tx, tenant, revision_id, RevisionState::Failed, Some(&err)).await?;
        tx.commit().await?;
        if let Some(p) = refused {
            return Err(p.with("asset_id", asset_id.to_string()));
        }
        return Err(Problem::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "workflow.unavailable",
            "Processing unavailable",
        )
        .detail("the asset was registered but its processing could not start; retry later")
        .with("asset_id", asset_id.to_string()));
    }
    Ok(())
}

/// Spec "Source change detection": if the source's version token changed, create
/// a new revision and keep serving the current one until the new one commits.
pub async fn check_source(
    State(state): State<AppState>,
    auth: AuthContext,
    Path(id): Path<String>,
) -> Result<Json<Value>, Problem> {
    let id = path_id(&id, "asset")?;
    Ok(Json(reprocess_if_changed(&state, auth.tenant_id, id).await?))
}

/// If the asset's source changed, start a new revision (the current one keeps serving
/// until it commits). Used by `check-source` and by watch folders.
pub async fn reprocess_if_changed(state: &AppState, tenant: Uuid, id: Uuid) -> Result<Value, Problem> {
    let orchestrator = engine(state)?;
    let mut tx = state.db.tenant_tx(tenant).await?;
    let asset = assets::get(&mut tx, tenant, id)
        .await?
        .ok_or_else(|| Problem::not_found("asset"))?;
    // One replacement at a time: a revision still in flight answers the question.
    let revs = revisions::list_for_asset(&mut tx, tenant, id).await?;
    if let Some(r) = revs.iter().find(|r| {
        Some(r.id) != asset.current_revision_id
            && r.state().is_some_and(|s| !s.is_terminal() && s != RevisionState::Committed)
    }) {
        return Ok(json!({"changed": true, "revision_id": r.id, "state": r.state, "in_progress": true}));
    }
    let conn_row = connections::get(&mut tx, tenant, asset.connection_id)
        .await?
        .ok_or_else(|| Problem::not_found("connection"))?;
    let dek = state.tenant_dek(&mut tx, tenant).await?;
    tx.commit().await?;
    let (conn, _) = crate::verify::open_row(&conn_row, &dek, false)?;
    drop(dek);
    let stored = asset.source_version.as_ref().map(|v| v.0.clone()).unwrap_or(Value::Null);
    let changed = match tessera_workflow::steps::source_changed(&conn, &asset.source_path, &stored).await {
        Ok(c) => c,
        Err(tessera_workflow::StepError::Fatal { code, detail }) => {
            return Err(Problem::new(StatusCode::CONFLICT, code, "Source unavailable").detail(detail));
        }
        Err(e) => return Err(Problem::new(StatusCode::BAD_GATEWAY, "storage.error", "Storage error").detail(e.to_string())),
    };
    if !changed {
        return Ok(json!({"changed": false}));
    }
    let spec = asset.ladder.as_ref().map(|l| l.0.clone()).unwrap_or_else(default_ladder_spec);
    let revision_id = ids::new_id();
    let mut tx = state.db.tenant_tx(tenant).await?;
    let rev = revisions::insert(&mut tx, revision_id, tenant, id, &spec).await?;
    tessera_db::webhooks::emit(
        &mut tx,
        tenant,
        tessera_db::webhooks::ASSET_SOURCE_CHANGED,
        json!({"asset_id": id, "revision_id": revision_id, "source": asset.source_path}),
    )
    .await?;
    tx.commit().await?;
    start_graph(state, &orchestrator, tenant, id, revision_id).await?;
    Ok(json!({"changed": true, "revision_id": rev.id, "state": rev.state, "in_progress": true}))
}

/// `POST /v1/assets/{id}/rungs`: "Force materialization of named rungs" on the
/// current, committed revision, whatever its storage policy.
pub async fn add_rungs(
    State(state): State<AppState>,
    auth: AuthContext,
    Path(id): Path<String>,
    ApiJson(req): ApiJson<AddRungs>,
) -> Result<impl IntoResponse, Problem> {
    let tenant = auth.tenant_id;
    let id = path_id(&id, "asset")?;
    engine(&state)?;
    if req.rungs.is_empty() || req.rungs.len() > 14 {
        return Err(Problem::invalid("rungs.invalid", vec![FieldError::new("rungs", "name 1-14 rungs")]));
    }
    if let Some(bad) = req.rungs.iter().find(|r| ladder::by_name(r).is_none() || tessera_encode::hdr::is_hdr_rung(r)) {
        return Err(Problem::invalid("rungs.invalid", vec![FieldError::new("rungs", format!("unknown rung {bad:?}"))]));
    }
    let mut tx = state.db.tenant_tx(tenant).await?;
    let asset = assets::get(&mut tx, tenant, id)
        .await?
        .ok_or_else(|| Problem::not_found("asset"))?;
    let rev = match asset.current_revision_id {
        Some(r) => revisions::get(&mut tx, tenant, r).await?,
        None => None,
    };
    tx.commit().await?;
    let rev = rev
        .filter(|r| r.state() == Some(RevisionState::Committed))
        .ok_or_else(|| {
            Problem::new(StatusCode::CONFLICT, "asset.not_ready", "Asset not ready")
                .detail("rungs can be added once the asset's revision is committed")
        })?;
    if tessera_workflow::drm::wanted(&rev.ladder_spec.0)
        && let Some(r) = req.rungs.iter().find(|r| ladder::codec_of(r) != ladder::VideoCodec::H264)
    {
        return Err(Problem::invalid("rungs.invalid", vec![FieldError::new("rungs", format!("{r:?}: DRM assets are H.264 only for now"))]));
    }
    let mut tx = state.db.tenant_read_tx(tenant).await?;
    let conn = connections::get(&mut tx, tenant, asset.connection_id).await?;
    tx.commit().await?;
    if conn.is_some_and(|c| tessera_core::model::read_once(&c.provider, &c.tier)) {
        return Err(Problem::new(StatusCode::CONFLICT, "rungs.read_once", "Source is read once")
            .detail("a Tier B (drive) source is read once at ingest; its rungs cannot be added later. Re-register the file to change the ladder"));
    }
    // Rungs that would upscale the source are refused, not silently skipped.
    let info: Option<tessera_encode::probe::MediaInfo> =
        asset.metadata.as_ref().and_then(|m| serde_json::from_value(m.0.clone()).ok());
    let buildable = info
        .as_ref()
        .map(|i| tessera_workflow::media::pending_rungs(i, &req.rungs, &[]))
        .unwrap_or_default();
    let too_tall: Vec<&String> = req
        .rungs
        .iter()
        .filter(|r| !buildable.contains(r) && r.as_str() != tessera_workflow::media::FAST_START_RUNG)
        .collect();
    if !too_tall.is_empty() {
        return Err(Problem::invalid(
            "rungs.invalid",
            vec![FieldError::new("rungs", format!("{too_tall:?} would exceed the source's resolution"))],
        ));
    }
    let missing: Vec<String> = buildable.into_iter().filter(|r| !rev.rungs_materialized.contains(r)).collect();
    if missing.is_empty() {
        return Ok((
            StatusCode::OK,
            Json(json!({"asset_id": id, "revision_id": rev.id, "state": "materialized", "rungs": req.rungs})),
        ));
    }
    match crate::demand::trigger(&state, tenant, id, rev.id, JobKind::Materialize, &missing, "forced").await? {
        crate::demand::Triggered::Started { job_id, rungs } => Ok((
            StatusCode::ACCEPTED,
            Json(json!({"asset_id": id, "revision_id": rev.id, "job_id": job_id, "state": "queued", "rungs": rungs})),
        )),
        crate::demand::Triggered::Busy { job_id } => Err(Problem::new(
            StatusCode::CONFLICT,
            "rungs.busy",
            "Rung job in progress",
        )
        .detail("another materialization or demotion is running on this revision; retry when it finishes")
        .with("job_id", job_id.to_string())),
        crate::demand::Triggered::Nothing => Ok((
            StatusCode::OK,
            Json(json!({"asset_id": id, "revision_id": rev.id, "state": "materialized", "rungs": req.rungs})),
        )),
    }
}

fn writeback_view(w: &tessera_db::writebacks::Writeback) -> Value {
    json!({
        "state": w.state,
        "generation": w.generation,
        "done_generation": w.done_generation,
        "attempts": w.attempts,
        "files": w.files,
        "files_skipped": w.files_skipped,
        "bytes": w.bytes,
        "error": w.last_error.as_ref().map(|e| &e.0),
        "next_attempt_at": (w.state == "pending").then(|| ts(w.next_attempt_at)),
        "completed_at": w.completed_at.map(ts),
    })
}

/// `POST /v1/assets/{id}/writeback`: copy the current revision of a Tier C asset to the customer's folder again (for
/// example after it was deleted there). Queued: runs now if the agent is online, else when it reconnects.
pub async fn writeback(
    State(state): State<AppState>,
    auth: AuthContext,
    Path(id): Path<String>,
) -> Result<impl IntoResponse, Problem> {
    let tenant = auth.tenant_id;
    let id = path_id(&id, "asset")?;
    let mut tx = state.db.tenant_tx(tenant).await?;
    let asset = assets::get(&mut tx, tenant, id).await?.ok_or_else(|| Problem::not_found("asset"))?;
    let conn = connections::get(&mut tx, tenant, asset.connection_id).await?;
    if !conn.is_some_and(|c| c.provider == Provider::Agent.as_str()) {
        return Err(Problem::new(StatusCode::CONFLICT, "writeback.not_agent", "Not a Tier C asset")
            .detail("write-back copies the outputs of assets on agent connections to the agent's folder; other assets are written to their storage directly"));
    }
    let rev = match asset.current_revision_id {
        Some(r) => revisions::get(&mut tx, tenant, r).await?,
        None => None,
    }
    .filter(|r| r.commit_generation >= 1)
    .ok_or_else(|| Problem::new(StatusCode::CONFLICT, "asset.not_ready", "Asset not ready").detail("nothing is committed yet"))?;
    tessera_db::writebacks::enqueue(&mut tx, tenant, id, rev.id, asset.connection_id, rev.commit_generation as i64).await?;
    let w = tessera_db::writebacks::get(&mut tx, tenant, rev.id).await?.ok_or_else(|| Problem::internal("write-back row missing"))?;
    tx.commit().await?;
    let (db, creds) = (state.db.clone(), tessera_workflow::CredentialSource::Vault(state.keys.clone()));
    tokio::spawn(async move {
        if let Err(e) = tessera_workflow::writeback::run(&db, &creds, Some(rev.id)).await {
            tracing::warn!(revision = %rev.id, error = %e, "write-back not run; the janitor retries");
        }
    });
    Ok((StatusCode::ACCEPTED, Json(json!({"asset_id": id, "revision_id": rev.id, "writeback": writeback_view(&w)}))))
}

pub async fn get(
    State(state): State<AppState>,
    auth: AuthContext,
    Path(id): Path<String>,
) -> Result<Json<Value>, Problem> {
    let id = path_id(&id, "asset")?;
    let mut tx = state.db.tenant_read_tx(auth.tenant_id).await?;
    let asset = assets::get(&mut tx, auth.tenant_id, id)
        .await?
        .ok_or_else(|| Problem::not_found("asset"))?;
    let v = full_view(&state, &mut tx, auth.tenant_id, &asset).await?;
    tx.commit().await?;
    Ok(Json(v))
}

pub async fn list(
    State(state): State<AppState>,
    auth: AuthContext,
    ApiQuery(page): ApiQuery<PageParams>,
) -> Result<Json<Value>, Problem> {
    let limit = page.limit();
    let after = page.uuid_cursor()?;
    let tenant = auth.tenant_id;
    let mut tx = state.db.tenant_read_tx(tenant).await?;
    let rows = assets::list(&mut tx, tenant, after, limit).await?;
    let mut data = vec![];
    for a in &rows {
        let current = match a.current_revision_id {
            Some(r) => revisions::get(&mut tx, tenant, r).await?,
            None => None,
        };
        data.push(asset_view(a, current.as_ref()));
    }
    tx.commit().await?;
    let next = (rows.len() as i64 == limit)
        .then(|| rows.last().map(|r| r.id.to_string()))
        .flatten();
    Ok(Json(json!({"data": data, "next_cursor": next})))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn source_paths() {
        assert_eq!(normalize_source_path("/media/a b.mp4").unwrap(), "media/a b.mp4");
        for bad in ["", "/", "dir/", "a//b.mp4", "../x.mp4", "a/./b", "a\u{0}b"] {
            assert!(normalize_source_path(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn ladders() {
        let d = ladder_spec(None).unwrap();
        assert_eq!(d["rungs"], json!(["240p", "360p", "480p", "720p", "1080p"]));
        let custom = ladder_spec(Some(&["720p".into(), "240p".into(), "720p".into()])).unwrap();
        assert_eq!(custom["rungs"], json!(["240p", "720p"]));
        assert!(ladder_spec(Some(&["999p".into()])).is_err());
        assert!(ladder_spec(Some(&[])).is_err());
        let av1 = ladder_spec_with(Some(&["720p".into(), "360p".into()]), Some(&["av1".into()]), true).unwrap();
        assert_eq!(av1["rungs"], json!(["360p", "av1_360p", "720p", "av1_720p"]));
        assert_eq!((av1["codecs"].clone(), av1["auto_captions"].clone()), (json!(["h264", "av1"]), json!(true)));
        // An AV1 rung named directly brings its H.264 fallback.
        let named = ladder_spec_with(Some(&["av1_480p".into()]), None, false).unwrap();
        assert_eq!(named["rungs"], json!(["480p", "av1_480p"]));
        assert!(ladder_spec_with(None, Some(&["hevc".into()]), false).is_err());
        assert!(ladder_spec(Some(&["hdr_hevc_720p".into()])).is_err(), "HDR rungs come from the probe");
    }
}
