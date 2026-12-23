//! Recovery (spec: "Recovery replays steps 2 to 4 from the job log; D0 can be rebuilt by scanning tessera.json files
//! (P2)").

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;
use std::time::Instant;

use serde::Serialize;
use serde_json::{Value, json};
use tessera_connector::Connection;
use tessera_connector::agent::AgentClient;
use tessera_connector::commit::{self, CommitRead};
use tessera_connector::d3::D3;
use tessera_connector::provider::{self, SealedConnection};
use tessera_connector::verify::sha256_hex;
use tessera_core::vault::{DataKey, KeyWrapper};
use tessera_core::{RevisionState, StoragePolicy};
use tessera_db::connections::ConnectionRow;
use tessera_db::playback::PlaybackIdRow;
use tessera_db::sqlx::types::time::OffsetDateTime;
use tessera_db::{Db, Tx, assets, connections, demand, revisions, tenants};
use uuid::Uuid;

use crate::steps::{AssetJob, Loaded};

/// The asset record: `<root>/<asset>/asset.json` in the bucket the asset plays from.
pub const ASSET_RECORD: &str = "asset.json";

pub async fn in_flight(db: &Db) -> Result<Vec<AssetJob>, tessera_db::sqlx::Error> {
    let mut conn = db.pool().acquire().await?;
    Ok(revisions::in_flight(&mut conn)
        .await?
        .into_iter()
        .map(|(tenant_id, asset_id, revision_id)| AssetJob {
            tenant_id,
            asset_id,
            revision_id,
        })
        .collect())
}

/// Rung jobs (materialize, demote) queued or running, across tenants.
pub async fn rung_jobs_in_flight(db: &Db) -> Result<Vec<crate::RungJob>, tessera_db::sqlx::Error> {
    let mut conn = db.pool().acquire().await?;
    Ok(tessera_db::demand::rung_jobs_in_flight(&mut conn)
        .await?
        .into_iter()
        .map(|(tenant_id, asset_id, revision_id, job_id)| crate::RungJob {
            tenant_id,
            asset_id,
            revision_id,
            job_id,
            chunk_queue: None,
        })
        .collect())
}

fn ms(t: OffsetDateTime) -> i64 {
    (t.unix_timestamp_nanos() / 1_000_000) as i64
}

fn from_ms(v: &Value) -> Option<OffsetDateTime> {
    OffsetDateTime::from_unix_timestamp_nanos(v.as_i64()? as i128 * 1_000_000).ok()
}

/// The `recovery` member of a commit body: what D0 holds about the asset and the
/// revision that the rest of the record does not.
pub fn record(l: &Loaded) -> Value {
    json!({
        "tenant_id": l.asset.tenant_id,
        "connection_id": l.asset.connection_id,
        "tier": l.tier,
        "provider": l.provider,
        "storage_policy": l.asset.storage_policy,
        "demote_after_days": l.asset.demote_after_days,
        "ladder": l.rev.ladder_spec.0,
        "media": l.asset.metadata.as_ref().map(|m| &m.0),
        "created_at": ms(l.rev.created_at),
    })
}

#[derive(Debug, Clone, PartialEq)]
pub struct FoundCommit {
    pub asset_id: Uuid,
    pub revision_id: Uuid,
    pub read: CommitRead,
}

/// Every `<root>/<asset>/<revision>/tessera.json` in the connection.
pub async fn scan_commits(conn: &Connection, root: &str) -> anyhow::Result<Vec<FoundCommit>> {
    let entries = conn
        .operator()
        .list_with(&format!("{}/", root.trim_end_matches('/')))
        .recursive(true)
        .await?;
    let mut out = vec![];
    for e in entries {
        let Some((asset_id, revision_id)) = commit_path(root, e.path()) else { continue };
        let prefix = format!("{}/{asset_id}/{revision_id}", root.trim_matches('/'));
        out.push(FoundCommit {
            asset_id,
            revision_id,
            read: commit::read_commit(conn, &prefix).await?,
        });
    }
    out.sort_by_key(|f| f.revision_id);
    Ok(out)
}

/// `<root>/<asset>/<revision>/tessera.json` → (asset, revision).
fn commit_path(root: &str, path: &str) -> Option<(Uuid, Uuid)> {
    let rest = path.trim_start_matches('/').strip_prefix(root.trim_matches('/'))?.strip_prefix('/')?;
    let parts: Vec<&str> = rest.split('/').collect();
    let [asset, revision, commit::COMMIT_FILE] = parts.as_slice() else { return None };
    Some((Uuid::parse_str(asset).ok()?, Uuid::parse_str(revision).ok()?))
}

/// Commit records in an agent's folder (copies evicted from the streaming bucket are
/// only there). `None`: the agent is offline.
async fn scan_agent(agent: &AgentClient, root: &str) -> anyhow::Result<Option<Vec<FoundCommit>>> {
    if agent.writable_roots().await.ok().flatten().is_none() {
        return Ok(None);
    }
    let entries = match agent.walk(root).await {
        Ok(e) => e,
        Err(e) if e.kind() == tessera_connector::opendal::ErrorKind::NotFound => vec![],
        Err(e) => return Err(e.into()),
    };
    let mut out = vec![];
    for e in entries {
        let Some((asset_id, revision_id)) = commit_path(root, &e.path) else { continue };
        let bytes = agent.read_range(&e.path, 0, e.size).await?;
        let read = match commit::unseal(&bytes) {
            Ok(b) => CommitRead::Committed(b),
            Err(why) => CommitRead::Torn(why),
        };
        out.push(FoundCommit { asset_id, revision_id, read });
    }
    Ok(Some(out))
}

#[derive(Debug, Default, Clone, Serialize)]
pub struct RebuildReport {
    pub connections: usize,
    pub commits_found: usize,
    pub torn: usize,
    pub already_in_d0: usize,
    pub rebuilt: usize,
    pub assets_rebuilt: usize,
    pub superseded: usize,
    pub playback_ids: usize,
    /// Tier B/C revisions whose streaming copy is in the bucket, and those that are
    /// not (copied back from the drive or the agent on their next play).
    pub streaming_resident: usize,
    pub streaming_absent: usize,
    pub writebacks_queued: usize,
    /// Copies of other connections' revisions found in a bucket (left to them).
    pub copies_skipped: usize,
    pub details: Vec<String>,
    pub elapsed_s: f64,
}

impl RebuildReport {
    fn add(&mut self, o: RebuildReport) {
        self.connections += o.connections;
        self.commits_found += o.commits_found;
        self.torn += o.torn;
        self.already_in_d0 += o.already_in_d0;
        self.rebuilt += o.rebuilt;
        self.assets_rebuilt += o.assets_rebuilt;
        self.superseded += o.superseded;
        self.playback_ids += o.playback_ids;
        self.streaming_resident += o.streaming_resident;
        self.streaming_absent += o.streaming_absent;
        self.writebacks_queued += o.writebacks_queued;
        self.copies_skipped += o.copies_skipped;
        self.details.extend(o.details);
    }
}

/// Recreate D0 rows for committed revisions found in one connection's storage.
/// With `apply = false` it only reports.
pub async fn rebuild_d0(db: &Db, keys: &KeyWrapper, tenant: Uuid, connection: Uuid, apply: bool) -> anyhow::Result<RebuildReport> {
    let started = Instant::now();
    let mut tx = db.tenant_tx(tenant).await?;
    let row = connections::get(&mut tx, tenant, connection)
        .await?
        .ok_or_else(|| anyhow::anyhow!("no such connection for this tenant"))?;
    let all = connections::list(&mut tx, tenant, None, 10_000).await?;
    tx.commit().await?;
    let mut r = rebuild_connection(db, keys, tenant, &row, &all, apply).await?;
    r.elapsed_s = started.elapsed().as_secs_f64();
    Ok(r)
}

/// Every active connection of the tenant: drives and agents first (they claim their
/// assets' copies in shared buckets), then buckets.
pub async fn rebuild_tenant(db: &Db, keys: &KeyWrapper, tenant: Uuid, apply: bool) -> anyhow::Result<RebuildReport> {
    let started = Instant::now();
    let mut tx = db.tenant_tx(tenant).await?;
    let mut all = connections::list(&mut tx, tenant, None, 10_000).await?;
    tx.commit().await?;
    all.retain(|c| c.state == tessera_core::ConnectionState::Active.as_str());
    all.sort_by_key(|c| (!tessera_core::model::read_once(&c.provider, &c.tier), c.id));
    let mut report = RebuildReport::default();
    for row in &all {
        report.add(rebuild_connection(db, keys, tenant, row, &all, apply).await?);
    }
    report.elapsed_s = started.elapsed().as_secs_f64();
    Ok(report)
}

async fn tenant_dek(db: &Db, keys: &KeyWrapper, tenant: Uuid) -> anyhow::Result<(Tx, DataKey)> {
    let mut tx = db.tenant_tx(tenant).await?;
    let t = tenants::get(&mut tx, tenant).await?.ok_or_else(|| anyhow::anyhow!("no such tenant"))?;
    let dek = keys.unwrap(&t.dek_wrapper, tenant, &t.wrapped_dek).await?;
    Ok((tx, dek))
}

fn open(row: &ConnectionRow, dek: &DataKey) -> anyhow::Result<Connection> {
    let (c, _) = provider::open_sealed(
        &SealedConnection {
            id: row.id,
            tenant_id: row.tenant_id,
            provider: &row.provider,
            options: &row.options.0,
            credentials: row.credentials.as_deref(),
            capabilities: row.capabilities.as_ref().map(|c| &c.0),
        },
        dek,
        false,
    )?;
    Ok(c)
}

/// The bucket a connection's assets play from: itself (Tier A) or its streaming
/// bucket (drives and agents).
async fn delivery(tx: &mut Tx, dek: &DataKey, row: &ConnectionRow) -> anyhow::Result<D3> {
    // An operator's rebuild holds the tenant's data key itself (not a worker grant).
    let row = match row.streaming_connection_id.filter(|_| tessera_core::model::read_once(&row.provider, &row.tier)) {
        Some(id) => &tessera_db::connections::get(tx, row.tenant_id, id)
            .await?
            .ok_or_else(|| anyhow::anyhow!("connection {}: its streaming bucket {id} is gone", row.id))?,
        None if tessera_core::model::read_once(&row.provider, &row.tier) => {
            anyhow::bail!("connection {} has no streaming bucket", row.id)
        }
        None => row,
    };
    Ok(D3::new(Arc::new(open(row, dek)?), row.root.clone()))
}

fn rec(body: &Value) -> &Value {
    &body["recovery"]
}

async fn rebuild_connection(
    db: &Db,
    keys: &KeyWrapper,
    tenant: Uuid,
    row: &ConnectionRow,
    all: &[ConnectionRow],
    apply: bool,
) -> anyhow::Result<RebuildReport> {
    let mut report = RebuildReport { connections: 1, ..Default::default() };
    let (mut tx, dek) = tenant_dek(db, keys, tenant).await?;
    let read_once = tessera_core::model::read_once(&row.provider, &row.tier);
    let agent = row.provider == "agent";
    let store = delivery(&mut tx, &dek, row).await?;
    // A drive holds the archive of every revision; an agent's records are in its
    // streaming bucket (and its folder); a bucket's are in the bucket.
    let scan: (Arc<Connection>, String) = match (read_once, agent) {
        (true, false) => (Arc::new(open(row, &dek)?), row.root.clone()),
        _ => (store.conn.clone(), store.root.clone()),
    };
    drop(dek);
    tx.commit().await?;

    let mut found = scan_commits(&scan.0, &scan.1).await?;
    let own = row.id.to_string();
    let agents_on_bucket = all.iter().filter(|c| c.provider == "agent" && c.streaming_connection_id == row.streaming_connection_id).count();
    found.retain(|f| {
        let CommitRead::Committed(b) = &f.read else { return true };
        let r = rec(b);
        // Whether the record is a drive's or an agent's (whose bucket copies are
        // streamed); older records carry no provider: their folder's.
        let copy = match (r["provider"].as_str(), r["tier"].as_str()) {
            (Some(p), Some(t)) => Some((p == "agent", tessera_core::model::read_once(p, t))),
            _ => None,
        };
        let keep = match (agent, read_once, copy) {
            // An agent shares its bucket with the bucket's own assets and with other
            // agents: its records carry its id, or it is the only agent there.
            (true, _, Some((true, _))) => r["connection_id"].as_str() == Some(own.as_str()) || agents_on_bucket == 1,
            (true, _, _) => false,
            // A drive's folder holds only its own records.
            (false, true, _) => true,
            (false, false, c) => c.is_none_or(|(_, streamed)| !streamed),
        };
        if !keep && copy.is_some_and(|(_, streamed)| streamed) && !agent {
            report.copies_skipped += 1;
        }
        keep
    });
    // Agents: copies evicted from the bucket are only in the customer's folder.
    let in_bucket: HashSet<Uuid> = if agent { found.iter().map(|f| f.revision_id).collect() } else { HashSet::new() };
    if agent {
        match AgentClient::from_env(row.id) {
            Some(client) => match scan_agent(&client, &row.root).await? {
                Some(theirs) => {
                    found.extend(theirs.into_iter().filter(|f| !in_bucket.contains(&f.revision_id)));
                    found.sort_by_key(|f| f.revision_id);
                }
                None => report.details.push(format!("connection {}: agent offline; copies evicted from the streaming bucket were not scanned", row.id)),
            },
            None => report.details.push(format!("connection {}: no relay configured; the agent's folder was not scanned", row.id)),
        }
    }
    report.commits_found = found.len();

    let mut by_asset: BTreeMap<Uuid, Vec<FoundCommit>> = BTreeMap::new();
    for f in found {
        match &f.read {
            CommitRead::Torn(why) => {
                report.torn += 1;
                report.details.push(format!("{}/{}: torn commit record ({why})", f.asset_id, f.revision_id));
            }
            CommitRead::Committed(b) if b["asset_id"] != json!(f.asset_id) || b["revision_id"] != json!(f.revision_id) => {
                report.torn += 1;
                report.details.push(format!("{}/{}: the record names another revision (a copied folder?)", f.asset_id, f.revision_id));
            }
            CommitRead::Committed(_) => by_asset.entry(f.asset_id).or_default().push(f),
            CommitRead::Absent => {}
        }
    }
    for (asset, revs) in by_asset {
        rebuild_asset(db, tenant, row, &store, asset, revs, &in_bucket, apply, &mut report).await?;
    }
    Ok(report)
}

/// Video rungs of a record, by height.
fn video_rungs(body: &Value) -> Vec<String> {
    let mut video: Vec<(u64, String)> = body["renditions"]
        .as_array()
        .map(|a| {
            a.iter()
                .filter(|r| r["kind"] == "video")
                .filter_map(|r| Some((r["height"].as_u64().unwrap_or(0), r["id"].as_str()?.to_string())))
                .collect()
        })
        .unwrap_or_default();
    video.sort();
    video.into_iter().map(|(_, id)| id).collect()
}

fn body_of(f: &FoundCommit) -> Value {
    match &f.read {
        CommitRead::Committed(b) => b.clone(),
        _ => Value::Null,
    }
}

#[allow(clippy::too_many_arguments)]
async fn rebuild_asset(
    db: &Db,
    tenant: Uuid,
    row: &ConnectionRow,
    store: &D3,
    asset: Uuid,
    revs: Vec<FoundCommit>,
    in_bucket: &HashSet<Uuid>,
    apply: bool,
    report: &mut RebuildReport,
) -> anyhow::Result<()> {
    let newest = revs.last().map(body_of).unwrap_or(Value::Null);
    let mut tx = db.tenant_tx(tenant).await?;
    let existing = assets::get(&mut tx, tenant, asset).await?;
    if existing.as_ref().is_some_and(|a| a.connection_id != row.id) {
        report.copies_skipped += revs.len();
        return Ok(());
    }
    let mut todo = vec![];
    for f in &revs {
        if revisions::get(&mut tx, tenant, f.revision_id).await?.is_some() {
            report.already_in_d0 += 1;
        } else {
            report.rebuilt += 1;
            report.details.push(format!("{}/{}: missing from D0 (connection {})", f.asset_id, f.revision_id, row.id));
            todo.push(f);
        }
    }
    if !apply {
        return Ok(());
    }
    let r = rec(&newest);
    let derived = |b: &Value| json!({"rungs": video_rungs(b), "recovered": true});
    let policy: StoragePolicy = r["storage_policy"].as_str().and_then(|p| p.parse().ok()).unwrap_or(StoragePolicy::Eager);
    if existing.is_none() {
        let ladder = r.get("ladder").filter(|l| l.is_object()).cloned().unwrap_or_else(|| derived(&newest));
        assets::insert_recovered(
            &mut tx,
            &assets::NewAsset {
                id: asset,
                tenant_id: tenant,
                connection_id: row.id,
                source_path: newest["source"]["path"].as_str().unwrap_or("unknown"),
                storage_policy: policy.as_str(),
                ladder: Some(&ladder),
            },
            newest["source"].get("version").unwrap_or(&Value::Null),
        )
        .await?;
        let media = r.get("media").filter(|m| m.is_object()).cloned().unwrap_or_else(|| json!({"duration_s": newest["duration_s"]}));
        let demote = r["demote_after_days"].as_i64().map(|d| d as i32);
        tessera_db::recovery::set_asset_details(&mut tx, tenant, asset, Some(&media), demote).await?;
        report.assets_rebuilt += 1;
    }
    let current = revs.last().map(|f| f.revision_id);
    let read_once = tessera_core::model::read_once(&row.provider, &row.tier);
    for f in todo {
        let b = body_of(f);
        let rungs = video_rungs(&b);
        let ladder = rec(&b).get("ladder").filter(|l| l.is_object()).cloned().unwrap_or_else(|| derived(&b));
        let state = match (Some(f.revision_id) == current, b["state"].as_str()) {
            (true, Some("committed")) => RevisionState::Committed,
            (true, _) => RevisionState::FastStartReady,
            (false, _) => RevisionState::Superseded,
        };
        if state == RevisionState::Superseded {
            report.superseded += 1;
        }
        let generation = b["generation"].as_i64().unwrap_or(1);
        let checksum = sha256_hex(&commit::seal(&b));
        revisions::insert_recovered(&mut tx, f.revision_id, tenant, asset, state, &ladder, generation as i32, &checksum, &rungs).await?;
        let version = b["source"].get("version").unwrap_or(&Value::Null);
        tessera_db::recovery::set_revision_origin(&mut tx, tenant, f.revision_id, version, from_ms(&rec(&b)["created_at"])).await?;
        if state == RevisionState::Committed && policy != StoragePolicy::Eager {
            // On-demand rungs start a new idle clock: none is demoted early.
            let built: Vec<String> = rungs.iter().filter(|r| !policy.ingests(r)).cloned().collect();
            demand::rungs_materialized(&mut tx, tenant, f.revision_id, &built).await?;
        }
        if read_once && state != RevisionState::Superseded {
            let prefix = store.revision_prefix(asset, f.revision_id);
            if in_bucket.contains(&f.revision_id) || store.conn.exists(&format!("{prefix}/{}", commit::COMMIT_FILE)).await? {
                let files = crate::d3::files(&store.conn, &prefix).await?;
                let bytes: u64 = files.iter().map(|(_, n)| n).sum();
                tessera_db::d3::set_resident(&mut tx, tenant, asset, f.revision_id, bytes as i64, files.len() as i32).await?;
                report.streaming_resident += 1;
            } else {
                tessera_db::recovery::mark_copy_absent(&mut tx, tenant, asset, f.revision_id).await?;
                report.streaming_absent += 1;
            }
            // The customer's folder converges on the bucket's copy (identical files
            // are skipped).
            if row.provider == "agent" && state == RevisionState::Committed {
                tessera_db::writebacks::enqueue(&mut tx, tenant, asset, f.revision_id, row.id, generation).await?;
                report.writebacks_queued += 1;
            }
        }
    }
    if let Some(cur) = current
        && assets::get(&mut tx, tenant, asset).await?.is_some_and(|a| a.current_revision_id.is_none())
        && revisions::get(&mut tx, tenant, cur).await?.is_some()
    {
        assets::set_current_revision(&mut tx, tenant, asset, cur).await?;
    }
    if let Some(record) = read_asset_record(store, asset).await {
        for p in record["playback_ids"].as_array().into_iter().flatten() {
            let Some(id) = p["id"].as_str() else { continue };
            let pid = PlaybackIdRow {
                id: id.to_string(),
                tenant_id: tenant,
                asset_id: asset,
                policy: p["policy"].as_str().unwrap_or("signed").to_string(),
                allowed_origins: serde_json::from_value(p["allowed_origins"].clone()).unwrap_or_default(),
                created_at: from_ms(&p["created_at"]).unwrap_or_else(OffsetDateTime::now_utc),
                disabled_at: from_ms(&p["disabled_at"]),
                clip_id: None,
            };
            if tessera_db::recovery::insert_playback_id(&mut tx, tenant, &pid).await? {
                report.playback_ids += 1;
            }
        }
    }
    tx.commit().await?;
    Ok(())
}

async fn read_asset_record(store: &D3, asset: Uuid) -> Option<Value> {
    let bytes = store.conn.read_all(&format!("{}/{ASSET_RECORD}", store.asset_prefix(asset))).await.ok()?;
    commit::unseal(&bytes).ok()
}

/// Write the asset record (its playback ids) next to the copy it plays from, so a rebuilt D0 serves the same playback
/// URLs. Writers of one asset are serialized; each writes the whole current state.
pub async fn save_asset_record(db: &Db, keys: &KeyWrapper, tenant: Uuid, asset: Uuid) -> anyhow::Result<()> {
    let (mut tx, dek) = tenant_dek(db, keys, tenant).await?;
    tessera_db::recovery::lock_asset(&mut tx, asset).await?;
    let Some(a) = assets::get(&mut tx, tenant, asset).await? else { return Ok(()) };
    let row = connections::get(&mut tx, tenant, a.connection_id).await?.ok_or_else(|| anyhow::anyhow!("asset without a connection"))?;
    let store = delivery(&mut tx, &dek, &row).await?;
    drop(dek);
    let ids: Vec<Value> = tessera_db::recovery::playback_ids(&mut tx, tenant, asset)
        .await?
        .into_iter()
        .map(|p| json!({"id": p.id, "policy": p.policy, "allowed_origins": p.allowed_origins, "created_at": ms(p.created_at), "disabled_at": p.disabled_at.map(ms)}))
        .collect();
    let body = json!({
        "asset_id": asset,
        "tenant_id": tenant,
        "connection_id": a.connection_id,
        "source_path": a.source_path,
        "playback_ids": ids,
        "updated_at": ms(OffsetDateTime::now_utc()),
    });
    store.conn.write(&format!("{}/{ASSET_RECORD}", store.asset_prefix(asset)), commit::seal(&body)).await?;
    tx.commit().await?;
    Ok(())
}
