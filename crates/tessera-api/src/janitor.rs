//! Deletion, retention and usage (Phase 1 week 13).
//!
//! - `DELETE /v1/assets/{id}`: "Remove Tessera-created folders and D0 records; never
//!   the source". The asset disappears from the API and the edge at once
//!   (soft-delete); its `<root>/<asset_id>/` folder and rows go in the background.
//! - Retention: superseded revisions are deleted after the tenant's grace period
//!   (default 7 days), only from folders Tessera created ([`run_once`]).
//! - Usage: encodes are metered by the job steps; delivery by the edge, buffered
//!   in memory and flushed here.
//! - Idle-rung demotion (spec: "Rungs can be demoted (deleted) after a
//!   customer-set idle period"): a demote job drops idle on-demand rungs from the
//!   manifests (a new `tessera.json` generation); their objects are deleted a day
//!   later, once sessions that started on the old ladder have finished.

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
    state.edge_cache.invalidate();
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

/// Delete a D3 prefix (Tier B pinned renditions), if D3 is configured.
async fn purge_d3(state: &AppState, prefix: &str) -> Result<(), Problem> {
    if let Some(d3) = &state.config.d3 {
        d3.delete_prefix(prefix)
            .await
            .map_err(|e| Problem::new(StatusCode::BAD_GATEWAY, "storage.error", "D3 error").detail(e.to_string()))?;
    }
    Ok(())
}

async fn purge_asset(state: &AppState, tenant: Uuid, asset: &assets::AssetRow, in_flight: bool) -> Result<(), Problem> {
    purge_d3(state, &tessera_connector::d3::D3::asset_prefix(tenant, asset.id)).await?;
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
    pub expired_uploads: usize,
    pub demotions_started: usize,
    pub demoted_rungs_deleted: usize,
    pub tokens_checked: usize,
    pub tokens_unhealthy: usize,
    pub usage_reports: usize,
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
            purge_d3(state, &tessera_connector::d3::D3::revision_prefix(tenant, asset_id, rev)).await?;
            if let Some(asset) = asset {
                let (conn, root) = open(state, tenant, asset.connection_id).await?;
                delete_folder(&conn, &format!("{root}/{asset_id}/{rev}")).await?;
            }
            let mut tx = state.db.tenant_tx(tenant).await?;
            revisions::mark_purged(&mut tx, tenant, rev).await?;
            tx.commit().await?;
            state.edge_cache.invalidate();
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
    // Uploads past their expiry: abort the multipart writer, mark them expired.
    let mut c = state.db.pool().acquire().await?;
    let expired = tessera_db::uploads::expired(&mut c).await?;
    drop(c);
    for (tenant, id) in expired {
        crate::uploads::abort_session(state, id).await;
        let mut tx = state.db.tenant_tx(tenant).await?;
        tessera_db::uploads::finish(&mut tx, tenant, id, "expired", None).await?;
        tx.commit().await?;
        report.expired_uploads += 1;
    }
    demote_idle_rungs(state, &mut report).await?;
    token_health(state, &mut report).await?;
    match crate::billing::report_usage(state).await {
        Ok(n) => report.usage_reports = n,
        Err(p) => {
            report.errors += 1;
            tracing::warn!(error = %p.title, detail = ?p.detail, "usage not reported to Stripe; next pass retries");
        }
    }
    Ok(report)
}

/// Spec: "a daily job refreshes each Drive connection's token and alerts the tenant
/// on invalid_grant, so idle archives do not silently break". The result is on the
/// connection (`health`, `GET /v1/connections/{id}/health`); the webhook
/// (`connection.unhealthy`) arrives with webhooks in week 22.
async fn token_health(state: &AppState, report: &mut JanitorReport) -> Result<(), Problem> {
    let mut c = state.db.pool().acquire().await?;
    let due = connections::token_health_due(&mut c).await?;
    drop(c);
    for (tenant, id) in due {
        let mut tx = state.db.tenant_tx(tenant).await?;
        let Some(row) = connections::get(&mut tx, tenant, id).await? else { continue };
        let dek = state.tenant_dek(&mut tx, tenant).await?;
        tx.commit().await?;
        let opened = crate::verify::open_row(&row, &dek, false);
        drop(dek);
        let health = match opened {
            Err(p) => json!({"ok": false, "code": "connection.invalid", "detail": p.detail}),
            Ok((conn, _)) => match conn.drive() {
                None => json!({"ok": false, "code": "connection.invalid", "detail": "no OAuth token"}),
                Some(d) => match d.refresh().await {
                    Ok(_) => json!({"ok": true}),
                    Err(e) if e.to_string().contains(tessera_connector::drive::INVALID_GRANT) => json!({
                        "ok": false,
                        "code": "oauth.invalid_grant",
                        "detail": "Google refused the refresh token (access revoked, password changed, or a 7-day token from an app in Testing): reconnect the drive",
                    }),
                    // Not the token's fault (network, Google outage): check again tomorrow.
                    Err(e) => json!({"ok": true, "warning": e.to_string()}),
                },
            },
        };
        let ok = health["ok"] == true;
        let mut tx = state.db.tenant_tx(tenant).await?;
        connections::set_health(&mut tx, tenant, id, &health).await?;
        if !ok {
            tessera_db::webhooks::emit(
                &mut tx,
                tenant,
                tessera_db::webhooks::CONNECTION_UNHEALTHY,
                json!({"connection_id": id, "name": row.name, "provider": row.provider, "health": health}),
            )
            .await?;
        }
        tx.commit().await?;
        report.tokens_checked += 1;
        if !ok {
            report.tokens_unhealthy += 1;
            tracing::warn!(tenant = %tenant, connection = %id, code = %health["code"], "connection.unhealthy");
        }
    }
    Ok(())
}

/// Start demote jobs for idle on-demand rungs, and delete the objects of rungs
/// demoted over a day ago.
async fn demote_idle_rungs(state: &AppState, report: &mut JanitorReport) -> Result<(), Problem> {
    let mut c = state.db.pool().acquire().await?;
    let due = tessera_db::demand::demotion_due(&mut c).await?;
    let gone = tessera_db::demand::demoted_objects_due(&mut c).await?;
    drop(c);
    let mut by_revision: std::collections::BTreeMap<(Uuid, Uuid, Uuid), Vec<String>> = Default::default();
    for (tenant, asset, rev, rung) in due {
        by_revision.entry((tenant, asset, rev)).or_default().push(rung);
    }
    for ((tenant, asset, rev), rungs) in by_revision {
        match crate::demand::trigger(state, tenant, asset, rev, tessera_core::JobKind::Demote, &rungs, "idle").await {
            Ok(crate::demand::Triggered::Started { .. }) => report.demotions_started += 1,
            Ok(crate::demand::Triggered::Busy { .. } | crate::demand::Triggered::Nothing) => {}
            Err(p) => {
                report.errors += 1;
                tracing::warn!(revision = %rev, error = %p.title, "demotion not started");
            }
        }
    }
    for (tenant, asset_id, rev, rung) in gone {
        let result = async {
            let mut tx = state.db.tenant_tx(tenant).await?;
            let asset = assets::get(&mut tx, tenant, asset_id).await?;
            tx.commit().await?;
            if let Some(asset) = asset {
                let (conn, root) = open(state, tenant, asset.connection_id).await?;
                for dir in ["cmaf", "hls"] {
                    delete_folder(&conn, &format!("{root}/{asset_id}/{rev}/{dir}/{rung}")).await?;
                }
            }
            let mut tx = state.db.tenant_tx(tenant).await?;
            tessera_db::demand::objects_deleted(&mut tx, tenant, rev, &rung).await?;
            tx.commit().await?;
            Ok::<_, Problem>(())
        }
        .await;
        match result {
            Ok(()) => report.demoted_rungs_deleted += 1,
            Err(p) => {
                report.errors += 1;
                tracing::warn!(revision = %rev, %rung, error = %p.title, "demoted rung not deleted");
            }
        }
    }
    Ok(())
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
                Ok(r) if r.purged_revisions + r.demotions_started + r.demoted_rungs_deleted + r.errors > 0 => {
                    tracing::info!(
                        purged = r.purged_revisions,
                        demotions = r.demotions_started,
                        deleted_rungs = r.demoted_rungs_deleted,
                        errors = r.errors,
                        "retention pass"
                    );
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

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ViewsQuery {
    pub from: Option<String>,
    pub to: Option<String>,
    pub asset_id: Option<Uuid>,
}

/// `GET /v1/analytics/views?asset_id=&from=&to=`: viewer QoE from player beacons
/// (default: last 7 days).
pub async fn get_views(
    State(state): State<AppState>,
    auth: AuthContext,
    ApiQuery(q): ApiQuery<ViewsQuery>,
) -> Result<Json<Value>, Problem> {
    let parse = |v: &Option<String>, field: &str| -> Result<Option<OffsetDateTime>, Problem> {
        v.as_deref()
            .map(|s| {
                OffsetDateTime::parse(s, &Rfc3339)
                    .map_err(|_| Problem::invalid("analytics.invalid", vec![FieldError::new(field, "must be RFC 3339")]))
            })
            .transpose()
    };
    let to = parse(&q.to, "to")?.unwrap_or_else(|| OffsetDateTime::now_utc() + time::Duration::minutes(1));
    let from = parse(&q.from, "from")?.unwrap_or(to - time::Duration::days(7));
    let mut tx = state.db.tenant_read_tx(auth.tenant_id).await?;
    let v = tessera_db::qoe::views(&mut tx, auth.tenant_id, q.asset_id, from, to).await?;
    tx.commit().await?;
    Ok(Json(json!({"from": crate::ts(from), "to": crate::ts(to), "asset_id": q.asset_id, "views": v})))
}
