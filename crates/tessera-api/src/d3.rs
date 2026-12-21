//! The streaming copies of Drive and agent videos, and agents going offline (Phase 3
//! week 28; spec: "Tier B/C: the shield reads from D3 pinned renditions; it touches the
//! drive or the agent only to refill D3").
//!
//! - D3 is the customer's own bucket (`streaming_connection_id`): Tessera hosts no
//!   media, so there are no storage quotas or prices ([`store_of`]).
//! - Eviction is the customer's choice, off by default: with `streaming_idle_days` set,
//!   a revision nobody played for that long leaves the bucket, but only when the
//!   customer holds a full copy: Tier B (the drive archive is written at commit) or
//!   Tier C with its write-back confirmed, and only after that copy was compared with
//!   the bucket's ([`evict_idle`]). The next play copies it back first
//!   ([`ensure_resident`]); while an agent is away its revisions are not evicted.
//! - Metrics: usage events `streaming.bytes_evicted`, `streaming.objects_evicted` and
//!   `streaming.bytes_restored`; [`usage_view`] adds the position to `GET /v1/usage`.
//! - Offline agents: an agent offline for over [`AGENT_OFFLINE_ALERT`] marks its
//!   connection unhealthy (`health.code = agent.offline`) and fires
//!   `connection.unhealthy`; the mark clears when it reconnects. Playback is never
//!   affected, ingest pauses, write-back queues.

use std::time::Duration;

use axum::http::StatusCode;
use bytes::Bytes;
use serde_json::{Value, json};
use tessera_connector::Connection;
use tessera_connector::commit::{self, COMMIT_FILE};
use tessera_connector::d3::D3;
use tessera_connector::opendal::ErrorKind;
use tessera_db::connections::ConnectionRow;
use tessera_db::{agents, connections, usage};
use time::OffsetDateTime;
use uuid::Uuid;

use crate::problem::Problem;
use crate::state::AppState;

/// An agent offline this long makes its connection unhealthy.
pub const AGENT_OFFLINE_ALERT: Duration = Duration::from_secs(15 * 60);

/// The streaming bucket of `source` (a drive or an agent) and its connection.
pub async fn store_of(state: &AppState, tenant: Uuid, source: &ConnectionRow) -> Result<(ConnectionRow, D3), Problem> {
    let missing = || {
        Problem::new(StatusCode::CONFLICT, "connection.streaming_required", "Streaming bucket required")
            .detail("the connection of this video's streaming bucket is not set or was deleted")
    };
    let id = source.streaming_connection_id.ok_or_else(missing)?;
    let mut tx = state.db.tenant_read_tx(tenant).await?;
    let row = connections::get(&mut tx, tenant, id).await?.ok_or_else(missing)?;
    let conn = state.open_connection(&mut tx, &row).await?;
    tx.commit().await?;
    let d3 = D3::new(conn, row.root.clone());
    Ok((row, d3))
}

/// The tenant's streaming copies, for `GET /v1/usage`.
pub async fn usage_view(state: &AppState, tenant: Uuid) -> Result<Value, Problem> {
    let mut tx = state.db.tenant_read_tx(tenant).await?;
    let u = tessera_db::d3::usage(&mut tx, tenant).await?;
    tx.commit().await?;
    Ok(json!({
        "bytes": u.bytes,
        "objects": u.objects,
        "revisions": u.revisions,
        "evicted_revisions": u.evicted_revisions,
        "idle_days": u.idle_days,
    }))
}

fn unavailable(detail: String) -> Problem {
    Problem::new(StatusCode::SERVICE_UNAVAILABLE, "streaming.restore_unavailable", "Rendition being restored")
        .detail(detail)
        .header(axum::http::header::RETRY_AFTER, "30")
}

fn d3_error(e: impl std::fmt::Display) -> Problem {
    Problem::new(StatusCode::BAD_GATEWAY, "storage.error", "Streaming bucket error").detail(e.to_string())
}

/// Before serving a revision from D3: note the play (retention), and if the copy was
/// evicted bring it back from the customer's storage (the agent's folder, the drive
/// archive). One copy at a time per revision, also across processes.
pub async fn ensure_resident(state: &AppState, tenant: Uuid, asset: Uuid, conn_row: &ConnectionRow, rev: Uuid) -> Result<(), Problem> {
    let mut tx = state.db.tenant_tx(tenant).await?;
    let row = tessera_db::d3::get(&mut tx, tenant, rev).await?;
    let Some(row) = row else { return Ok(()) };
    if row.evicted_at.is_none() {
        // Sessions served by a CDN or the shield are seen only here.
        if row.last_access_at < OffsetDateTime::now_utc() - time::Duration::hours(1) {
            tessera_db::d3::touch(&mut tx, tenant, asset).await?;
        }
        tx.commit().await?;
        // An eviction may have won the race: look again.
        let mut tx = state.db.tenant_read_tx(tenant).await?;
        let row = tessera_db::d3::get(&mut tx, tenant, rev).await?;
        tx.commit().await?;
        if row.is_none_or(|r| r.evicted_at.is_none()) {
            return Ok(());
        }
    } else {
        tx.commit().await?;
    }
    let local = state.d3_lock(rev);
    let _held = local.lock().await;
    let mut lock = state.db.tenant_tx(tenant).await?;
    tessera_db::d3::lock(&mut lock, rev).await?;
    if tessera_db::d3::get(&mut lock, tenant, rev).await?.is_none_or(|r| r.evicted_at.is_none()) {
        return Ok(());
    }
    let (_, d3) = store_of(state, tenant, conn_row).await?;
    // Whatever a failed copy leaves in D3 is the janitor's to delete.
    let mut tx = state.db.tenant_tx(tenant).await?;
    tessera_db::d3::set_purged(&mut tx, tenant, rev, false).await?;
    tx.commit().await?;
    let (bytes, objects) = rematerialize(state, &d3, tenant, asset, conn_row, rev).await?;
    tessera_db::d3::set_resident(&mut lock, tenant, asset, rev, bytes as i64, objects as i32).await?;
    usage::record(&mut lock, tenant, usage::D3_BYTES_REMATERIALIZED, bytes as f64, Some(asset), Some(rev), None).await?;
    lock.commit().await?;
    tracing::info!(%tenant, revision = %rev, bytes, objects, "D3 copy re-materialized from the customer's storage");
    Ok(())
}

/// The customer's copy of a revision: its connection, `<root>/<asset>/<rev>` and the
/// files there (relative path, size), commit record last. `None`: the agent is away.
async fn customer_copy(state: &AppState, tenant: Uuid, asset: Uuid, conn_row: &ConnectionRow, rev: Uuid) -> Result<Option<(Connection, String, Vec<(String, u64)>)>, Problem> {
    let mut tx = state.db.tenant_tx(tenant).await?;
    let dek = state.tenant_dek(&mut tx, tenant).await?;
    tx.commit().await?;
    let (conn, _) = crate::verify::open_row(conn_row, &dek, false)?;
    drop(dek);
    let prefix = format!("{}/{asset}/{rev}", conn_row.root);
    let mut files: Vec<(String, u64)> = match conn.agent() {
        Some(agent) => {
            // Asked first: a request would wait a minute for an agent that is off.
            if agent.writable_roots().await.ok().flatten().is_none() {
                return Ok(None);
            }
            match agent.walk(&prefix).await {
                Ok(walked) => walked.into_iter().filter_map(|e| Some((e.path.strip_prefix(&format!("{prefix}/"))?.to_string(), e.size))).collect(),
                Err(e) if e.kind() == ErrorKind::NotFound => vec![],
                Err(e) => return Err(storage_error(e)),
            }
        }
        None => tessera_workflow::d3::files(&conn, &prefix).await.map_err(storage_error)?,
    };
    files.sort_by_key(|(rel, _)| rel == COMMIT_FILE);
    Ok(Some((conn, prefix, files)))
}

fn storage_error(e: impl std::fmt::Display) -> Problem {
    Problem::new(StatusCode::BAD_GATEWAY, "storage.error", "Storage error").detail(e.to_string())
}

/// Copy a revision from the customer's storage into D3, commit record last; it must
/// be the generation D0 knows. Returns (bytes, objects).
async fn rematerialize(state: &AppState, d3: &D3, tenant: Uuid, asset: Uuid, conn_row: &ConnectionRow, rev: Uuid) -> Result<(u64, usize), Problem> {
    let Some((conn, src, files)) = customer_copy(state, tenant, asset, conn_row, rev).await? else {
        return Err(unavailable("this rendition was idle and left the streaming bucket after its write-back; the local agent holding the copy is offline. It plays again once the agent reconnects".into()));
    };
    let missing = |why: String| {
        Problem::new(StatusCode::CONFLICT, "streaming.source_copy_missing", "Customer copy missing")
            .detail(format!("the revision was idle and left the streaming bucket, and {src} in the customer's storage cannot replace it: {why}"))
    };
    if files.last().is_none_or(|(rel, _)| rel != COMMIT_FILE) {
        return Err(missing(format!("no {COMMIT_FILE}")));
    }
    let mut tx = state.db.tenant_read_tx(tenant).await?;
    let want = tessera_db::revisions::get(&mut tx, tenant, rev).await?.map(|r| r.commit_generation as u64);
    tx.commit().await?;
    let sealed = read(&conn, &format!("{src}/{COMMIT_FILE}")).await.map_err(storage_error)?;
    let body = commit::unseal(&sealed).map_err(missing)?;
    if body["generation"].as_u64() != want {
        return Err(missing(format!("generation {}, expected {want:?}", body["generation"])));
    }
    let dst = d3.revision_prefix(asset, rev);
    let (mut bytes, n) = (0u64, files.len());
    for (rel, size) in files {
        let data = read(&conn, &format!("{src}/{rel}")).await.map_err(storage_error)?;
        if data.len() as u64 != size {
            return Err(storage_error(format!("{src}/{rel}: read {} of {size} bytes", data.len())));
        }
        bytes += size;
        d3.conn.write(&format!("{dst}/{rel}"), data).await.map_err(d3_error)?;
    }
    Ok((bytes, n))
}

async fn read(conn: &Connection, path: &str) -> Result<Bytes, tessera_connector::ConnectorError> {
    match conn.agent() {
        // Through the connection: its budgets and retries apply.
        Some(_) => conn.read_all(&format!("{}{path}", tessera_connector::agent::ID_PREFIX)).await,
        None => conn.read_all(path).await,
    }
}

#[derive(Debug, Default, Clone, Copy)]
pub struct Evicted {
    pub revisions: usize,
    pub bytes: u64,
    pub objects: u64,
    pub errors: usize,
}

/// Delete D3 copies idle past their tenant's period. Each is compared with the
/// customer's folder first: the same files with the same sizes and the same commit
/// record; a Tier C folder that lost some is written back again instead.
pub async fn evict_idle(state: &AppState) -> Result<Evicted, Problem> {
    let mut out = Evicted::default();
    let mut c = state.db.pool().acquire().await?;
    let due = tessera_db::d3::eviction_due(&mut c, 200).await?;
    drop(c);
    for (tenant, asset, rev, bytes, objects) in due {
        match evict(state, tenant, asset, rev, bytes, objects).await {
            Ok(false) => {}
            Ok(true) => {
                tracing::info!(%tenant, revision = %rev, bytes, objects, "idle D3 copy evicted");
                out.revisions += 1;
                out.bytes += bytes as u64;
                out.objects += objects as u64;
            }
            Err(p) => {
                tracing::warn!(revision = %rev, error = %p.title, detail = ?p.detail, "D3 eviction failed; next pass retries");
                out.errors += 1;
            }
        }
    }
    Ok(out)
}

/// Evict one copy; false when it was kept (or only leftovers were deleted).
async fn evict(state: &AppState, tenant: Uuid, asset: Uuid, rev: Uuid, bytes: i64, objects: i32) -> Result<bool, Problem> {
    let mut tx = state.db.tenant_read_tx(tenant).await?;
    let conn_row = match tessera_db::assets::get(&mut tx, tenant, asset).await? {
        Some(a) => connections::get(&mut tx, tenant, a.connection_id).await?,
        None => None,
    };
    tx.commit().await?;
    let Some(conn_row) = conn_row else { return Ok(false) };
    let (_, d3) = store_of(state, tenant, &conn_row).await?;
    let prefix = d3.revision_prefix(asset, rev);
    let local = state.d3_lock(rev);
    let _held = local.lock().await;
    let mut lock = state.db.tenant_tx(tenant).await?;
    tessera_db::d3::lock(&mut lock, rev).await?;
    let Some(row) = tessera_db::d3::get(&mut lock, tenant, rev).await? else { return Ok(false) };
    let newly = row.evicted_at.is_none();
    if newly {
        let Some((conn, src, theirs)) = customer_copy(state, tenant, asset, &conn_row, rev).await? else { return Ok(false) };
        let ours = tessera_workflow::d3::files(&d3.conn, &prefix).await.map_err(d3_error)?;
        let held: std::collections::HashMap<&str, u64> = theirs.iter().map(|(p, n)| (p.as_str(), *n)).collect();
        let mut same = ours.iter().all(|(p, n)| held.get(p.as_str()) == Some(n)) && held.contains_key(COMMIT_FILE);
        if same {
            let a = read(&conn, &format!("{src}/{COMMIT_FILE}")).await.map_err(storage_error)?;
            same = a == d3.conn.read_all(&format!("{prefix}/{COMMIT_FILE}")).await.map_err(d3_error)?;
        }
        if !same {
            tracing::warn!(revision = %rev, "idle D3 copy kept: the customer's folder does not hold all of it");
            if conn.agent().is_some()
                && let Some(w) = tessera_db::writebacks::get(&mut lock, tenant, rev).await?
            {
                tessera_db::writebacks::enqueue(&mut lock, tenant, asset, rev, w.connection_id, w.generation).await?;
                lock.commit().await?;
            }
            return Ok(false);
        }
        // Marked (and visible) first: a play from now on waits for the lock and then
        // re-materializes.
        let mut tx = state.db.tenant_tx(tenant).await?;
        if !tessera_db::d3::mark_evicted(&mut tx, tenant, rev).await? {
            return Ok(false);
        }
        usage::record(&mut tx, tenant, usage::D3_BYTES_EVICTED, bytes as f64, Some(asset), Some(rev), None).await?;
        usage::record(&mut tx, tenant, usage::D3_OBJECTS_EVICTED, objects as f64, Some(asset), Some(rev), None).await?;
        tx.commit().await?;
        state.edge_cache.invalidate();
    }
    d3.delete_prefix(&prefix).await.map_err(d3_error)?;
    tessera_db::d3::set_purged(&mut lock, tenant, rev, true).await?;
    lock.commit().await?;
    Ok(newly)
}

/// Flag agents offline for longer than `after` (webhook `connection.unhealthy`),
/// and clear the flag of those back online. Returns (flagged, cleared).
pub async fn agent_health(state: &AppState, after: Duration) -> Result<(usize, usize), Problem> {
    let mut c = state.db.pool().acquire().await?;
    let due = agents::health_due(&mut c, after.as_secs_f64()).await?;
    drop(c);
    let mut out = (0, 0);
    for (tenant, id, online) in due {
        let mut tx = state.db.tenant_tx(tenant).await?;
        let Some(row) = connections::get(&mut tx, tenant, id).await? else { continue };
        let health = if online {
            json!({"ok": true})
        } else {
            json!({
                "ok": false,
                "code": "agent.offline",
                "detail": format!("the local agent has been offline for over {} minutes: playback continues from your streaming bucket; new ingests pause and write-back waits until it reconnects", after.as_secs() / 60),
            })
        };
        connections::set_health(&mut tx, tenant, id, &health).await?;
        if !online {
            tessera_db::webhooks::emit(
                &mut tx,
                tenant,
                tessera_db::webhooks::CONNECTION_UNHEALTHY,
                json!({"connection_id": id, "name": row.name, "provider": row.provider, "health": health}),
            )
            .await?;
            out.0 += 1;
            tracing::warn!(%tenant, connection = %id, "agent offline: connection.unhealthy");
        } else {
            out.1 += 1;
        }
        tx.commit().await?;
    }
    Ok(out)
}

/// Run due write-backs (Tier C outputs to the customer's folder).
pub async fn run_writebacks(state: &AppState) -> Result<tessera_workflow::writeback::WritebackReport, Problem> {
    tessera_workflow::writeback::run(&state.db, &state.keys, None).await.map_err(Problem::internal)
}

/// Delete a Tessera folder in the customer's storage: through the agent for Tier C
/// (an error while it is offline), else through the operator.
pub async fn delete_customer_folder(conn: &Connection, prefix: &str) -> Result<(), Problem> {
    match conn.agent() {
        Some(agent) => match agent.delete(prefix).await {
            Ok(_) => Ok(()),
            // Nothing can have been written back there.
            Err(e) if matches!(e.kind(), ErrorKind::NotFound | ErrorKind::PermissionDenied | ErrorKind::Unsupported) => {
                tracing::info!(prefix, error = %e, "nothing to delete in the agent's storage");
                Ok(())
            }
            Err(e) => Err(storage_error(e)),
        },
        None => conn
            .operator()
            .delete_with(&format!("{}/", prefix.trim_end_matches('/')))
            .recursive(true)
            .await
            .map_err(storage_error),
    }
}
