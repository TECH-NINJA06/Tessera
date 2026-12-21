//! Write-back of Tier C outputs (Phase 3 week 28; spec: "Local agent (Tier C) ...
//! write-back of outputs; offline handling backed by D3"; Tier C rendition writes:
//! "Written back by the agent, same layout as Tier B").
//!
//! Outputs are committed in the customer's streaming bucket (D3) first, so delivery never depends on the agent. Then
//! every file of the revision is copied to the customer's folder through the agent,
//! at `<connection root>/<asset>/<revision>/<path>` (the first segment of the root
//! names a writable exported root on the agent), `tessera.json` last: the customer's
//! storage ends up with the canonical copy, exactly like a Tier A bucket.
//!
//! - Each file is written resumably and checksummed by the agent and renamed into
//!   place only when whole ([`AgentClient::write_file`]); files already there with
//!   the same MD5 are skipped, so a retried copy does not resend them.
//! - Queue in D0 (`writebacks`): an offline agent re-queues the copy (30 s), a
//!   missing writable root waits 10 minutes for the operator; newer commit
//!   generations re-queue it. Idle D3 eviction of a Tier C revision waits for its
//!   write-back to be confirmed.

use serde::Serialize;
use serde_json::json;
use tessera_connector::agent::{AGENT_OFFLINE, AgentClient};
use tessera_connector::commit::COMMIT_FILE;
use tessera_core::vault::KeyWrapper;
use tessera_db::Db;
use uuid::Uuid;

/// Lease on a claimed copy, renewed before each file.
const LEASE_S: i32 = 900;
const MAX_PER_RUN: usize = 20;

#[derive(Debug, Default, Clone, Serialize)]
pub struct WritebackReport {
    pub claimed: usize,
    pub done: usize,
    pub requeued: usize,
    pub failed: usize,
    pub files: usize,
    pub files_skipped: usize,
    pub bytes: u64,
}

enum Failure {
    /// The agent is offline (or its tunnel dropped for good): retry soon.
    Offline(String),
    /// The operator has to act (no writable root, no relay): retry later.
    Config(&'static str, String),
    /// The connection, the asset or the outputs are gone: give up.
    Gone(&'static str, String),
    Other(String),
}

/// Run due write-backs (only `revision` when given).
pub async fn run(db: &Db, keys: &KeyWrapper, revision: Option<Uuid>) -> anyhow::Result<WritebackReport> {
    let mut report = WritebackReport::default();
    // One claim at a time: a lease covers only the copy being made.
    while report.claimed < MAX_PER_RUN {
        let mut c = db.pool().acquire().await?;
        let claim = tessera_db::writebacks::claim(&mut c, 1, LEASE_S, revision).await?.pop();
        drop(c);
        let Some((tenant, rev, asset, connection, generation)) = claim else { break };
        report.claimed += 1;
        let outcome = copy(db, keys, tenant, asset, rev, connection).await;
        let mut tx = db.tenant_tx(tenant).await?;
        match outcome {
            Ok((files, skipped, bytes)) => {
                tessera_db::writebacks::done(&mut tx, tenant, rev, generation, files as i32, skipped as i32, bytes as i64).await?;
                tessera_db::usage::record(&mut tx, tenant, tessera_db::usage::WRITEBACK_BYTES, bytes as f64, Some(asset), Some(rev), None).await?;
                report.done += 1;
                report.files += files;
                report.files_skipped += skipped;
                report.bytes += bytes;
                tracing::info!(revision = %rev, files, skipped, bytes, "write-back done");
            }
            Err(f) => {
                let (code, detail, after, give_up) = match f {
                    Failure::Offline(d) => ("agent.offline", d, 30, false),
                    Failure::Config(code, d) => (code, d, 600, false),
                    Failure::Gone(code, d) => (code, d, 0, true),
                    Failure::Other(d) => ("writeback.failed", d, 120, false),
                };
                tracing::info!(revision = %rev, code, %detail, "write-back not done");
                let err = json!({"code": code, "detail": detail});
                tessera_db::writebacks::retry_later(&mut tx, tenant, rev, &err, after, give_up).await?;
                if give_up {
                    report.failed += 1;
                } else {
                    report.requeued += 1;
                }
            }
        }
        tx.commit().await?;
    }
    Ok(report)
}

/// Copy one revision; (files written, files already there, bytes sent).
async fn copy(db: &Db, keys: &KeyWrapper, tenant: Uuid, asset: Uuid, rev: Uuid, connection: Uuid) -> Result<(usize, usize, u64), Failure> {
    let other = |e: &dyn std::fmt::Display| Failure::Other(e.to_string());
    let mut tx = db.tenant_tx(tenant).await.map_err(|e| other(&e))?;
    let row = tessera_db::connections::get(&mut tx, tenant, connection).await.map_err(|e| other(&e))?;
    let Some(row) = row.filter(|r| r.provider == "agent" && r.state == tessera_core::ConnectionState::Active.as_str()) else {
        return Err(Failure::Gone("connection.not_active", "the agent connection is gone or not active".into()));
    };
    let t = tessera_db::tenants::get(&mut tx, tenant).await.map_err(|e| other(&e))?.ok_or_else(|| other(&"tenant row missing"))?;
    let dek = keys.unwrap(&t.dek_wrapper, tenant, &t.wrapped_dek).await.map_err(|e| other(&e))?;
    let d3 = crate::d3::store(&mut tx, &dek, &row).await.map_err(|e| other(&e))?.map_err(|why| Failure::Config("connection.streaming_required", why))?;
    drop(dek);
    tx.commit().await.map_err(|e| other(&e))?;
    let agent = AgentClient::from_env(connection)
        .ok_or_else(|| Failure::Config("agent.no_relay", "no relay configured (TESSERA_RELAY_URL, TESSERA_RELAY_KEY)".into()))?;
    let root_name = row.root.split('/').next().unwrap_or_default().to_string();
    match agent.writable_roots().await {
        Err(e) => return Err(Failure::Offline(format!("relay: {e}"))),
        Ok(None) => return Err(Failure::Offline("the agent is offline".into())),
        Ok(Some(w)) if !w.contains(&root_name) => {
            return Err(Failure::Config(
                "agent.no_writable_root",
                format!("the agent exports no writable root named {root_name:?}: add [[root]] name = {root_name:?} with read_only = false"),
            ));
        }
        Ok(Some(_)) => {}
    }
    let prefix = d3.revision_prefix(asset, rev);
    let mut files = crate::d3::files(&d3.conn, &prefix).await.map_err(|e| other(&e))?;
    if files.is_empty() {
        return Err(Failure::Gone("writeback.nothing_to_copy", "the revision has no files in the streaming bucket".into()));
    }
    // The commit record last: a folder with tessera.json is complete.
    files.sort_by_key(|(rel, _)| rel == COMMIT_FILE);
    let (mut written, mut skipped, mut bytes) = (0, 0, 0);
    for (rel, _) in files {
        let mut tx = db.tenant_tx(tenant).await.map_err(|e| other(&e))?;
        let live = tessera_db::writebacks::renew(&mut tx, tenant, rev, LEASE_S).await.map_err(|e| other(&e))?;
        tx.commit().await.map_err(|e| other(&e))?;
        if !live {
            return Err(Failure::Gone("asset.deleted", "the asset was deleted".into()));
        }
        let data = d3.conn.read_all(&format!("{prefix}/{rel}")).await.map_err(|e| other(&e))?;
        let target = format!("{}/{asset}/{rev}/{rel}", row.root);
        match agent.write_file(&target, data).await {
            Ok(o) if o.skipped => skipped += 1,
            Ok(o) => {
                written += 1;
                bytes += o.bytes_sent;
            }
            Err(e) if e.to_string().contains(AGENT_OFFLINE) => return Err(Failure::Offline(e.to_string())),
            Err(e) => return Err(Failure::Other(format!("{target}: {e}"))),
        }
    }
    Ok((written, skipped, bytes))
}
