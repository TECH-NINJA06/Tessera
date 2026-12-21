//! The streaming copy for jobs (Phase 3 week 28): renditions of a drive's or agent's
//! source are written to the customer's own bucket, its connection's
//! `streaming_connection_id` ([`store`]). At each commit ([`after_commit`]) the copy is
//! listed and its size recorded, and a Tier C revision is queued for write-back to the
//! customer's folder ([`crate::writeback`]).

use std::sync::Arc;

use tessera_connector::d3::D3;
use tessera_connector::opendal::{EntryMode, ErrorKind};
use tessera_connector::provider::{self, SealedConnection};
use tessera_connector::{Connection, ConnectorError};
use tessera_core::ConnectionState;
use tessera_core::vault::DataKey;
use tessera_db::connections::{self, ConnectionRow};
use tessera_db::{Tx, sqlx, tenants};

use crate::steps::{Deps, Loaded, StepError, retry};

/// The streaming bucket of `source` (a drive or an agent), opened. `Ok(Err(why))`: the
/// customer has to connect one, or fix it.
pub async fn store(tx: &mut Tx, dek: &DataKey, source: &ConnectionRow) -> Result<Result<D3, String>, sqlx::Error> {
    let Some(id) = source.streaming_connection_id else {
        return Ok(Err("this connection has no streaming bucket: set streaming_connection_id to a connection of your own bucket".into()));
    };
    let row = connections::get(tx, source.tenant_id, id).await?.filter(|c| c.state == ConnectionState::Active.as_str());
    let Some(row) = row else {
        return Ok(Err(format!("the streaming bucket (connection {id}) is not active")));
    };
    // Pinned after the bucket was chosen: nothing is written outside the tenant's regions.
    let allowed = tenants::get(tx, source.tenant_id).await?.map(|t| t.regions_allowed).unwrap_or_default();
    if let Some(r) = row.region.as_deref().filter(|r| !tessera_core::region::allows(&allowed, r)) {
        return Ok(Err(format!("the streaming bucket (connection {id}) is homed in {r}, outside the tenant's allowed regions")));
    }
    let sealed = SealedConnection {
        id: row.id,
        tenant_id: row.tenant_id,
        provider: &row.provider,
        options: &row.options.0,
        credentials: row.credentials.as_deref(),
        capabilities: row.capabilities.as_ref().map(|c| &c.0),
    };
    Ok(match provider::open_sealed(&sealed, dek, false) {
        Ok((c, _)) => Ok(D3::new(Arc::new(c), row.root)),
        Err(e) => Err(format!("the streaming bucket (connection {id}) does not open: {e}")),
    })
}

/// The revision's streaming copy, if it has one: (bucket, `<root>/<asset>/<revision>`).
pub fn copy_of(l: &Loaded) -> Option<(Arc<Connection>, String)> {
    match &l.mirror {
        Some(m) => Some((m.conn.clone(), m.prefix.clone())),
        None if l.conn.agent().is_some() => Some((l.conn.clone(), l.revision_prefix())),
        None => None,
    }
}

/// Files under a prefix: (path relative to it, size).
pub async fn files(store: &Connection, prefix: &str) -> Result<Vec<(String, u64)>, ConnectorError> {
    let base = format!("{}/", prefix.trim_end_matches('/'));
    let entries = match store.operator().list_with(&base).recursive(true).await {
        Ok(e) => e,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(vec![]),
        Err(e) => return Err(ConnectorError::Storage(e)),
    };
    let mut out = vec![];
    for e in entries {
        if e.metadata().mode() != EntryMode::FILE {
            continue;
        }
        let Some(rel) = e.path().strip_prefix(&base).map(str::to_string) else { continue };
        let size = match e.metadata().content_length() {
            0 => store.stat(e.path()).await?.content_length(),
            n => n,
        };
        out.push((rel, size));
    }
    out.sort();
    Ok(out)
}

/// After a commit: record the copy's size; queue a Tier C revision's
/// write-back and start it.
pub async fn after_commit(deps: &Deps, l: &Loaded, generation: u64) -> Result<(), StepError> {
    let Some((store, prefix)) = copy_of(l) else { return Ok(()) };
    let listed = files(&store, &prefix).await.map_err(retry)?;
    let bytes: u64 = listed.iter().map(|(_, n)| n).sum();
    let (t, a, r) = (l.asset.tenant_id, l.asset.id, l.rev.id);
    let mut tx = deps.db.tenant_tx(t).await.map_err(retry)?;
    tessera_db::d3::set_resident(&mut tx, t, a, r, bytes as i64, listed.len() as i32).await.map_err(retry)?;
    let agent = l.conn.agent().is_some();
    if agent {
        tessera_db::writebacks::enqueue(&mut tx, t, a, r, l.asset.connection_id, generation as i64).await.map_err(retry)?;
    }
    tx.commit().await.map_err(retry)?;
    if agent {
        let (db, keys) = (deps.db.clone(), deps.keys.clone());
        tokio::spawn(async move {
            if let Err(e) = crate::writeback::run(&db, &keys, Some(r)).await {
                tracing::warn!(revision = %r, error = %e, "write-back not run; the janitor retries");
            }
        });
    }
    Ok(())
}
