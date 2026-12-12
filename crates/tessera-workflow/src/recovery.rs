//! Recovery (spec: "Recovery replays steps 2 to 4 from the job log; D0 can be
//! rebuilt by scanning tessera.json files (P2)").
//!
//! - [`in_flight`]: revisions whose job graph did not finish (a worker or the API
//!   died). Every step is idempotent and starts from what D0 and the bucket say,
//!   so re-running the graph completes them; a half-written revision folder is
//!   never visible because its `tessera.json` generation is written last.
//! - [`scan_commits`] / [`rebuild_d0`]: the customer's bucket is the source of
//!   truth for committed revisions. D0 rows lost or never written (for example a
//!   crash between the commit and the D0 update) are recreated from the sealed
//!   commit records.

use std::collections::HashMap;

use serde::Serialize;
use serde_json::{Value, json};
use tessera_connector::Connection;
use tessera_connector::commit::{self, CommitRead};
use tessera_connector::provider::{self, SealedConnection};
use tessera_connector::verify::sha256_hex;
use tessera_core::RevisionState;
use tessera_core::vault::KeyWrapper;
use tessera_db::{Db, assets, connections, revisions, tenants};
use uuid::Uuid;

use crate::steps::AssetJob;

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
        let path = e.path().trim_start_matches('/');
        let Some(rest) = path
            .strip_prefix(root.trim_matches('/'))
            .and_then(|r| r.strip_prefix('/'))
        else {
            continue;
        };
        let parts: Vec<&str> = rest.split('/').collect();
        let [asset, revision, commit::COMMIT_FILE] = parts.as_slice() else {
            continue;
        };
        let (Ok(asset_id), Ok(revision_id)) = (Uuid::parse_str(asset), Uuid::parse_str(revision)) else {
            continue;
        };
        let prefix = format!("{}/{asset}/{revision}", root.trim_matches('/'));
        out.push(FoundCommit {
            asset_id,
            revision_id,
            read: commit::read_commit(conn, &prefix).await?,
        });
    }
    out.sort_by_key(|f| f.revision_id);
    Ok(out)
}

#[derive(Debug, Default, Serialize)]
pub struct RebuildReport {
    pub commits_found: usize,
    pub torn: usize,
    pub already_in_d0: usize,
    pub rebuilt: usize,
    pub details: Vec<String>,
}

/// Recreate D0 rows for committed revisions found in a connection's bucket.
/// With `apply = false` it only reports.
pub async fn rebuild_d0(
    db: &Db,
    keys: &KeyWrapper,
    tenant: Uuid,
    connection: Uuid,
    apply: bool,
) -> anyhow::Result<RebuildReport> {
    let mut tx = db.tenant_tx(tenant).await?;
    let row = connections::get(&mut tx, tenant, connection)
        .await?
        .ok_or_else(|| anyhow::anyhow!("no such connection for this tenant"))?;
    let t = tenants::get(&mut tx, tenant)
        .await?
        .ok_or_else(|| anyhow::anyhow!("no such tenant"))?;
    let dek = keys.unwrap(&t.dek_wrapper, tenant, &t.wrapped_dek).await?;
    tx.commit().await?;
    let (conn, _) = provider::open_sealed(
        &SealedConnection {
            id: row.id,
            tenant_id: tenant,
            provider: &row.provider,
            options: &row.options.0,
            credentials: row.credentials.as_deref(),
            capabilities: row.capabilities.as_ref().map(|c| &c.0),
        },
        &dek,
        false,
    )?;
    drop(dek);

    let found = scan_commits(&conn, &row.root).await?;
    let mut report = RebuildReport {
        commits_found: found.len(),
        ..Default::default()
    };
    // Newest committed revision per asset becomes the current one.
    let mut newest: HashMap<Uuid, Uuid> = HashMap::new();
    let mut tx = db.tenant_tx(tenant).await?;
    for f in &found {
        let body = match &f.read {
            CommitRead::Committed(b) => b,
            CommitRead::Torn(why) => {
                report.torn += 1;
                report.details.push(format!("{}/{}: torn commit record ({why})", f.asset_id, f.revision_id));
                continue;
            }
            CommitRead::Absent => continue,
        };
        if revisions::get(&mut tx, tenant, f.revision_id).await?.is_some() {
            report.already_in_d0 += 1;
            continue;
        }
        report.rebuilt += 1;
        report.details.push(format!("{}/{}: missing from D0", f.asset_id, f.revision_id));
        if !apply {
            continue;
        }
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
        let video_rungs: Vec<String> = video.into_iter().map(|(_, id)| id).collect();
        let ladder = json!({"rungs": video_rungs, "recovered": true});
        if assets::get(&mut tx, tenant, f.asset_id).await?.is_none() {
            assets::insert_recovered(
                &mut tx,
                &assets::NewAsset {
                    id: f.asset_id,
                    tenant_id: tenant,
                    connection_id: row.id,
                    source_path: body["source"]["path"].as_str().unwrap_or("unknown"),
                    storage_policy: "eager",
                    ladder: Some(&ladder),
                },
                body["source"].get("version").unwrap_or(&Value::Null),
            )
            .await?;
        }
        let state = match body["state"].as_str() {
            Some("committed") => RevisionState::Committed,
            _ => RevisionState::FastStartReady,
        };
        revisions::insert_recovered(
            &mut tx,
            f.revision_id,
            tenant,
            f.asset_id,
            state,
            &ladder,
            body["generation"].as_i64().unwrap_or(1) as i32,
            &sha256_hex(&commit::seal(body)),
            &video_rungs,
        )
        .await?;
        newest.insert(f.asset_id, f.revision_id);
    }
    for (asset, revision) in newest {
        if let Some(a) = assets::get(&mut tx, tenant, asset).await?
            && a.current_revision_id.is_none()
        {
            assets::set_current_revision(&mut tx, tenant, asset, revision).await?;
        }
    }
    tx.commit().await?;
    Ok(report)
}
