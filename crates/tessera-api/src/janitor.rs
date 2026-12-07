//! Deletion, retention and usage (Phase 1 week 13).
//!
//! - `DELETE /v1/assets/{id}`: "Remove Tessera-created folders and D0 records; never
//!   the source". The asset disappears from the API and the edge at once
//!   (soft-delete); its `<root>/<asset_id>/` folder and rows go in the background.
//! - Retention: superseded revisions are deleted after the tenant's grace period
//!   (default 7 days), only from folders Tessera created ([`run_once`]).
//! - Usage: encodes are metered by the job steps; delivery by the edge, buffered
//!   in memory and flushed here.

use std::time::Duration;

use axum::Json;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;
use tessera_db::{assets, connections, revisions, tenants, usage};
use uuid::Uuid;

use crate::auth::AuthContext;
use crate::extract::{ApiJson, ApiQuery, path_id};
use crate::problem::{FieldError, Problem};
use crate::state::AppState;

async fn open(state: &AppState, tenant: Uuid, connection: Uuid) -> Result<(std::sync::Arc<tessera_connector::Connection>, String), Problem> {
    let mut tx = state.db.tenant_tx(tenant).await?;
    let row = connections::get(&mut tx, tenant, connection)
        .await?
        .ok_or_else(|| Problem::not_found("connection"))?;
    let conn = match state.cached_connection(tenant, connection) {
        Some(c) => c,
        None => {
            let dek = state.tenant_dek(&mut tx, tenant).await?;
            let (c, _) = crate::verify::open_row(&row, &dek, false)?;
            std::sync::Arc::new(c)
        }
    };
    tx.commit().await?;
    Ok((conn, row.root))
}

async fn delete_folder(conn: &tessera_connector::Connection, prefix: &str) -> Result<(), Problem> {
    conn.operator()
        .delete_with(&format!("{}/", prefix.trim_end_matches('/')))
        .recursive(true)
        .await
        .map_err(|e| Problem::new(StatusCode::BAD_GATEWAY, "storage.error", "Storage error").detail(e.to_string()))
}

pub async fn delete_asset(
    State(state): State<AppState>,
    auth: AuthContext,
    Path(id): Path<String>,
) -> Result<impl IntoResponse, Problem> {
    let tenant = auth.tenant_id;
    let id = path_id(&id, "asset")?;
    let mut tx = state.db.tenant_tx(tenant).await?;
    let asset = assets::soft_delete(&mut tx, tenant, id)
        .await?
        .ok_or_else(|| Problem::not_found("asset"))?;
    let in_flight = revisions::list_for_asset(&mut tx, tenant, id)
        .await?
        .iter()
        .any(|r| r.state().is_some_and(|s| !s.is_terminal() && s != tessera_core::RevisionState::Committed));
    tx.commit().await?;
    let st = state.clone();
    tokio::spawn(async move {
        if let Err(p) = purge_asset(&st, tenant, &asset, in_flight).await {
            tracing::error!(asset = %asset.id, error = %p.title, "asset purge failed; the janitor retries");
        }
    });
    Ok((
        StatusCode::ACCEPTED,
        Json(json!({"id": id, "state": "deleting"})),
    ))
}

async fn purge_asset(state: &AppState, tenant: Uuid, asset: &assets::AssetRow, in_flight: bool) -> Result<(), Problem> {
    let (conn, root) = open(state, tenant, asset.connection_id).await?;
    let folder = format!("{root}/{}", asset.id);
    // Never the source: it lives outside Tessera's per-asset folders.
    if asset.source_path.starts_with(&format!("{folder}/")) {
        return Err(Problem::internal("source inside the asset folder; refusing to delete"));
    }
    delete_folder(&conn, &folder).await?;
    let mut tx = state.db.tenant_tx(tenant).await?;
    assets::hard_delete(&mut tx, tenant, asset.id).await?;
    tx.commit().await?;
    if in_flight {
        // A job that was running may still write a few objects before it notices
        // the asset is gone: sweep once more.
        tokio::time::sleep(Duration::from_secs(30)).await;
        delete_folder(&conn, &folder).await?;
    }
    tracing::info!(asset = %asset.id, "asset deleted");
    Ok(())
}

#[derive(Debug, Default, Serialize)]
pub struct JanitorReport {
    pub purged_revisions: usize,
    pub errors: usize,
}

/// One retention pass: delete superseded revisions past their grace period.
pub async fn run_once(state: &AppState) -> Result<JanitorReport, Problem> {
    let mut c = state.db.pool().acquire().await?;
    let due = revisions::purge_due(&mut c).await?;
    drop(c);
    let mut report = JanitorReport::default();
    for (tenant, asset_id, rev) in due {
        let result = async {
            let mut tx = state.db.tenant_tx(tenant).await?;
            let asset = assets::get(&mut tx, tenant, asset_id).await?;
            tx.commit().await?;
            if let Some(asset) = asset {
                let (conn, root) = open(state, tenant, asset.connection_id).await?;
                delete_folder(&conn, &format!("{root}/{asset_id}/{rev}")).await?;
            }
            let mut tx = state.db.tenant_tx(tenant).await?;
            revisions::mark_purged(&mut tx, tenant, rev).await?;
            tx.commit().await?;
            Ok::<_, Problem>(())
        }
        .await;
        match result {
            Ok(()) => report.purged_revisions += 1,
            Err(p) => {
                report.errors += 1;
                tracing::warn!(revision = %rev, error = %p.title, "retention purge failed");
            }
        }
    }
    Ok(report)
}

/// Write buffered delivery usage.
pub async fn flush_usage(state: &AppState) -> Result<(), Problem> {
    let pending = state.take_delivery_usage();
    for ((tenant, asset), (bytes, requests)) in pending {
        let mut tx = state.db.tenant_tx(tenant).await?;
        usage::record(&mut tx, tenant, usage::DELIVERY_BYTES, bytes, Some(asset), None, None).await?;
        usage::record(&mut tx, tenant, usage::DELIVERY_REQUESTS, requests, Some(asset), None, None).await?;
        tx.commit().await?;
    }
    Ok(())
}

/// Background loop: flush usage every 10 s, retention every `retention_every`.
pub async fn background(state: AppState, retention_every: Duration) {
    let mut last_retention = std::time::Instant::now() - retention_every;
    loop {
        tokio::time::sleep(Duration::from_secs(10)).await;
        if let Err(p) = flush_usage(&state).await {
            tracing::warn!(error = %p.title, "usage flush failed");
        }
        if last_retention.elapsed() >= retention_every {
            last_retention = std::time::Instant::now();
            match run_once(&state).await {
                Ok(r) if r.purged_revisions > 0 || r.errors > 0 => {
                    tracing::info!(purged = r.purged_revisions, errors = r.errors, "retention pass");
                }
                Ok(_) => {}
                Err(p) => tracing::warn!(error = %p.title, "retention pass failed"),
            }
        }
    }
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UsageQuery {
    pub from: Option<String>,
    pub to: Option<String>,
    pub asset_id: Option<Uuid>,
}

/// `GET /v1/usage?from=&to=&asset_id=`: totals per kind (default: last 30 days).
pub async fn get_usage(
    State(state): State<AppState>,
    auth: AuthContext,
    ApiQuery(q): ApiQuery<UsageQuery>,
) -> Result<Json<Value>, Problem> {
    flush_usage(&state).await?;
    let parse = |v: &Option<String>, field: &str| -> Result<Option<OffsetDateTime>, Problem> {
        v.as_deref()
            .map(|s| {
                OffsetDateTime::parse(s, &Rfc3339).map_err(|_| {
                    Problem::invalid("usage.invalid", vec![FieldError::new(field, "must be RFC 3339")])
                })
            })
            .transpose()
    };
    let to = parse(&q.to, "to")?.unwrap_or_else(|| OffsetDateTime::now_utc() + time::Duration::minutes(1));
    let from = parse(&q.from, "from")?.unwrap_or(to - time::Duration::days(30));
    let mut tx = state.db.tenant_read_tx(auth.tenant_id).await?;
    let lines = usage::summary(&mut tx, auth.tenant_id, from, to, q.asset_id).await?;
    tx.commit().await?;
    Ok(Json(json!({
        "from": crate::ts(from),
        "to": crate::ts(to),
        "asset_id": q.asset_id,
        "usage": lines.iter().map(|l| json!({"kind": l.kind, "quantity": l.quantity, "events": l.events})).collect::<Vec<_>>(),
    })))
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Settings {
    pub superseded_grace_days: i32,
}

pub async fn get_settings(State(state): State<AppState>, auth: AuthContext) -> Result<Json<Value>, Problem> {
    let mut tx = state.db.tenant_read_tx(auth.tenant_id).await?;
    let t = tenants::get(&mut tx, auth.tenant_id)
        .await?
        .ok_or_else(|| Problem::internal("tenant row missing"))?;
    tx.commit().await?;
    Ok(Json(json!({"tenant_id": t.id, "name": t.name, "superseded_grace_days": t.superseded_grace_days})))
}

pub async fn patch_settings(
    State(state): State<AppState>,
    auth: AuthContext,
    ApiJson(s): ApiJson<Settings>,
) -> Result<Json<Value>, Problem> {
    if !(0..=365).contains(&s.superseded_grace_days) {
        return Err(Problem::invalid(
            "settings.invalid",
            vec![FieldError::new("superseded_grace_days", "must be 0-365")],
        ));
    }
    let mut tx = state.db.tenant_tx(auth.tenant_id).await?;
    tenants::set_grace_days(&mut tx, auth.tenant_id, s.superseded_grace_days).await?;
    tx.commit().await?;
    get_settings(State(state), auth).await
}
