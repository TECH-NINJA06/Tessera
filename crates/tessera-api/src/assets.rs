//! `/v1/assets` (spec: "POST /v1/assets: register an existing file by path, or
//! attach an upload; set storage policy and ladder"; "GET /v1/assets/{id}: state,
//! revisions, rungs materialized, durations, errors").
//!
//! Registering creates the asset and its first revision (`pending`) and starts the
//! revision's job graph. Phase 1 week 6 runs the probe; later steps follow.

use axum::Json;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::IntoResponse;
use serde::Deserialize;
use serde_json::{Value, json};
use tessera_core::{ConnectionState, RevisionState, StoragePolicy, ids};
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
    pub path: String,
    #[serde(default)]
    pub storage_policy: Option<StoragePolicy>,
    /// Rung names; default: the five default rungs.
    #[serde(default)]
    pub rungs: Option<Vec<String>>,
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

fn ladder_spec(rungs: Option<&[String]>) -> Result<Value, FieldError> {
    let names: Vec<String> = match rungs {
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
                if ladder::by_name(n).is_none() {
                    return Err(FieldError::new("rungs", format!("unknown rung {n:?}")));
                }
            }
            let mut v = list.to_vec();
            v.sort_by_key(|n| ladder::by_name(n).map(|r| r.height).unwrap_or(0));
            v.dedup();
            v
        }
    };
    Ok(json!({
        "rungs": names,
        "codec": "h264",
        "preset": "faster",
        "fast_start": {"rung": "360p", "preset": "veryfast"},
    }))
}

fn revision_view(r: &RevisionRow, jobs: Option<&[jobs::JobRow]>) -> Value {
    let mut v = json!({
        "id": r.id,
        "state": r.state,
        "rungs_requested": r.ladder_spec.0["rungs"],
        "rungs_materialized": r.rungs_materialized,
        "commit_generation": r.commit_generation,
        "error": r.error.as_ref().map(|e| &e.0),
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
                    "error": j.error.as_ref().map(|e| &e.0),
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
        "state": current.map(|r| r.state.as_str()),
        "current_revision_id": a.current_revision_id,
        "duration_s": metadata.and_then(|m| m.get("duration_s")),
        "metadata": metadata.filter(|m| m.get("rejection").is_none()),
        "source_version": a.source_version.as_ref().map(|v| &v.0),
        "error": current.and_then(|r| r.error.as_ref()).map(|e| &e.0),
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
        out.push(revision_view(r, jobs.as_deref()));
    }
    v["revisions"] = out.into();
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
    let path = normalize_source_path(&req.path).unwrap_or_else(|m| {
        errs.push(FieldError::new("path", m));
        String::new()
    });
    let policy = req.storage_policy.unwrap_or(StoragePolicy::Eager);
    if policy != StoragePolicy::Eager {
        errs.push(FieldError::new(
            "storage_policy",
            "only \"eager\" is available yet (lazy and archive arrive in Phase 2)",
        ));
    }
    let spec = ladder_spec(req.rungs.as_deref()).unwrap_or_else(|e| {
        errs.push(e);
        Value::Null
    });
    if !errs.is_empty() {
        return Err(Problem::invalid("asset.invalid", errs));
    }

    let (asset, rev) = register(&state, tenant, req.connection_id, &path, policy, &spec).await?;
    let asset_id = asset.id;
    let mut headers = HeaderMap::new();
    if let Ok(v) = HeaderValue::from_str(&format!("/v1/assets/{asset_id}")) {
        headers.insert(header::LOCATION, v);
    }
    let mut v = asset_view(&asset, Some(&rev));
    v["revisions"] = vec![revision_view(&rev, Some(&[]))].into();
    Ok((StatusCode::CREATED, headers, Json(v)))
}

fn engine(state: &AppState) -> Result<tessera_workflow::Orchestrator, Problem> {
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

/// Create an asset and its first revision on an active connection and start the
/// revision's job graph.
pub async fn register(
    state: &AppState,
    tenant: Uuid,
    connection_id: Uuid,
    path: &str,
    policy: StoragePolicy,
    spec: &Value,
) -> Result<(AssetRow, RevisionRow), Problem> {
    let orchestrator = engine(state)?;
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
    let (asset_id, revision_id) = (ids::new_id(), ids::new_id());
    let asset = assets::insert(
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
    let rev = revisions::insert(&mut tx, revision_id, tenant, asset_id, spec).await?;
    assets::set_current_revision(&mut tx, tenant, asset_id, revision_id).await?;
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
    if let Err(e) = orchestrator.start(job).await {
        tracing::error!(error = %e, revision = %revision_id, "could not start job graph");
        let mut tx = state.db.tenant_tx(tenant).await?;
        let err = json!({"code": "workflow.unavailable", "detail": "the job engine did not accept the job"});
        revisions::transition(&mut tx, tenant, revision_id, RevisionState::Failed, Some(&err)).await?;
        tx.commit().await?;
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
    let tenant = auth.tenant_id;
    let id = path_id(&id, "asset")?;
    let orchestrator = engine(&state)?;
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
        return Ok(Json(json!({"changed": true, "revision_id": r.id, "state": r.state, "in_progress": true})));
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
        return Ok(Json(json!({"changed": false})));
    }
    let spec = asset.ladder.as_ref().map(|l| l.0.clone()).unwrap_or_else(default_ladder_spec);
    let revision_id = ids::new_id();
    let mut tx = state.db.tenant_tx(tenant).await?;
    let rev = revisions::insert(&mut tx, revision_id, tenant, id, &spec).await?;
    tx.commit().await?;
    start_graph(&state, &orchestrator, tenant, id, revision_id).await?;
    Ok(Json(json!({"changed": true, "revision_id": rev.id, "state": rev.state, "in_progress": true})))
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
    }
}
