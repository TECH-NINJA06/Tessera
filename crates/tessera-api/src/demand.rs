//! Demand-driven rungs at the edge (spec: "On-demand rung requests": "When a session
//! asks for a rung the policy has not built yet, the manifest simply does not list
//! it; the demand counter in D0 triggers a materialization job").
//!
//! Triggers, per the storage-policy table:
//! - **lazy**: a session that plays the tallest rung built so far is asking for more
//!   than the ladder offers, so the pending rungs above it are built at once; three
//!   sessions within 24 h build every pending rung;
//! - **archive**: the first session builds every pending rung.
//!
//! New rungs reach new sessions only: the edge reads the master playlist when a
//! session starts, and a session keeps the ladder it started with.

use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::http::StatusCode;
use serde_json::json;
use tessera_core::{JobKind, RevisionState, StoragePolicy};
use tessera_db::assets::AssetRow;
use tessera_db::demand::{self, Claim};
use tessera_db::revisions::RevisionRow;
use tessera_encode::ladder;
use tessera_encode::probe::MediaInfo;
use tessera_workflow::RungJob;
use uuid::Uuid;

use crate::problem::Problem;
use crate::state::AppState;

/// What a committed lazy or archive revision can still build.
#[derive(Debug, Clone)]
pub struct Pending {
    pub tenant: Uuid,
    pub asset: Uuid,
    pub revision: Uuid,
    pub policy: StoragePolicy,
    /// Buildable rungs not materialized, shortest first.
    pub rungs: Vec<String>,
    /// The tallest rung materialized in each codec family (H.264, AV1).
    pub tops: Vec<String>,
}

fn height(rung: &str) -> u32 {
    ladder::by_name(rung).map(|r| r.height).unwrap_or(0)
}

/// Rungs the revision's ladder asks for that this source can have but that are not
/// built yet (empty for eager assets and for revisions not committed).
pub fn pending_rungs(asset: &AssetRow, rev: &RevisionRow) -> Vec<String> {
    let policy: StoragePolicy = asset.storage_policy.parse().unwrap_or(StoragePolicy::Eager);
    if policy == StoragePolicy::Eager || rev.state() != Some(RevisionState::Committed) {
        return vec![];
    }
    let Some(info) = asset
        .metadata
        .as_ref()
        .and_then(|m| serde_json::from_value::<MediaInfo>(m.0.clone()).ok())
    else {
        return vec![];
    };
    let requested: Vec<String> = serde_json::from_value(rev.ladder_spec.0["rungs"].clone()).unwrap_or_default();
    let mut v = tessera_workflow::media::pending_rungs(&info, &requested, &rev.rungs_materialized);
    v.sort_by_key(|r| height(r));
    v
}

pub fn pending(asset: &AssetRow, rev: &RevisionRow) -> Option<Pending> {
    let rungs = pending_rungs(asset, rev);
    if rungs.is_empty() {
        return None;
    }
    Some(Pending {
        tenant: asset.tenant_id,
        asset: asset.id,
        revision: rev.id,
        policy: asset.storage_policy.parse().unwrap_or(StoragePolicy::Eager),
        rungs,
        tops: [ladder::VideoCodec::H264, ladder::VideoCodec::Av1]
            .into_iter()
            .filter_map(|f| {
                rev.rungs_materialized.iter().filter(|r| ladder::codec_of(r) == f).max_by_key(|r| height(r)).cloned()
            })
            .collect(),
    })
}

#[derive(Debug)]
pub enum Triggered {
    Started { job_id: Uuid, rungs: Vec<String> },
    /// A rung job is already queued or running on this revision.
    Busy { job_id: Uuid },
    /// D0 already has the change (a stale cached view asked again).
    Nothing,
}

/// Claim a rung job on the revision and start it.
pub async fn trigger(
    state: &AppState,
    tenant: Uuid,
    asset: Uuid,
    revision: Uuid,
    kind: JobKind,
    rungs: &[String],
    reason: &str,
) -> Result<Triggered, Problem> {
    let Some(orchestrator) = state.orchestrator.clone() else {
        return Err(Problem::new(StatusCode::SERVICE_UNAVAILABLE, "workflow.unavailable", "Processing unavailable")
            .detail("this API instance has no job engine configured"));
    };
    let mut tx = state.db.tenant_tx(tenant).await?;
    // Re-check against D0, not the edge's cached view: what is still to do?
    let Some(rev) = tessera_db::revisions::get(&mut tx, tenant, revision).await? else {
        return Ok(Triggered::Nothing);
    };
    let todo: Vec<String> = rungs
        .iter()
        .filter(|r| rev.rungs_materialized.contains(r) == (kind == JobKind::Demote))
        .cloned()
        .collect();
    if todo.is_empty() || rev.state() != Some(RevisionState::Committed) {
        return Ok(Triggered::Nothing);
    }
    let rungs = &todo[..];
    let claim = demand::claim(&mut tx, tenant, revision, kind, rungs, reason).await?;
    tx.commit().await?;
    let job = match claim {
        Claim::Busy(j) => return Ok(Triggered::Busy { job_id: j.id }),
        Claim::Claimed(j) => j,
    };
    let rj = RungJob { tenant_id: tenant, asset_id: asset, revision_id: revision, job_id: job.id, chunk_queue: None };
    let started = match tessera_workflow::placement::place(&state.db, &state.config.regions, tenant, asset).await {
        Ok(p) => orchestrator.start_rungs_in(rj, &p).await,
        Err(e) => Err(e.into()),
    };
    if let Err(e) = started {
        tracing::error!(error = %e, job = %job.id, "could not start rung job");
        if let Some(p) = crate::regions::place_problem(&e) {
            let mut tx = state.db.tenant_tx(tenant).await?;
            let err = json!({"code": p.code, "detail": p.detail.clone()});
            demand::finish_job(&mut tx, tenant, job.id, tessera_core::JobState::Failed, None, Some(&err)).await?;
            tx.commit().await?;
            return Err(p);
        }
        let mut tx = state.db.tenant_tx(tenant).await?;
        let err = json!({"code": "workflow.unavailable", "detail": "the job engine did not accept the job"});
        demand::finish_job(&mut tx, tenant, job.id, tessera_core::JobState::Failed, None, Some(&err)).await?;
        tx.commit().await?;
        return Err(Problem::new(StatusCode::SERVICE_UNAVAILABLE, "workflow.unavailable", "Processing unavailable")
            .detail("the rung job could not start; retry later"));
    }
    tracing::info!(revision = %revision, job = %job.id, kind = %kind, ?rungs, reason, "rung job started");
    Ok(Triggered::Started { job_id: job.id, rungs: rungs.to_vec() })
}

/// A session started on a revision with pending rungs (entry manifest served).
pub fn on_session(state: &AppState, p: Arc<Pending>) {
    let state = state.clone();
    tokio::spawn(async move {
        if let Err(e) = session(&state, &p).await {
            tracing::warn!(revision = %p.revision, error = %e.title, "demand: session not recorded");
        }
    });
}

async fn session(state: &AppState, p: &Pending) -> Result<(), Problem> {
    let mut tx = state.db.tenant_tx(p.tenant).await?;
    demand::record(&mut tx, p.tenant, p.revision, demand::SESSION, None).await?;
    let sessions = demand::sessions_24h(&mut tx, p.tenant, p.revision).await?;
    tx.commit().await?;
    if p.policy.session_threshold().is_some_and(|n| sessions >= n) {
        let reason = format!("{sessions} session(s) in 24 h");
        trigger(state, p.tenant, p.asset, p.revision, JobKind::Materialize, &p.rungs, &reason).await?;
    }
    Ok(())
}

/// How often one edge node records plays of one rung (activity and triggers).
const PLAY_EVERY: Duration = Duration::from_secs(600);

/// A viewer fetched an object of `rung` (its media playlist or a segment). Records
/// the play for idle-rung demotion and, on a lazy revision, treats playing the
/// tallest built rung as a request for the pending rungs above it.
pub fn on_rung_played(state: &AppState, tenant: Uuid, revision: Uuid, rung: &str, p: Option<Arc<Pending>>) {
    {
        let mut seen = state.edge_cache.plays.lock().unwrap();
        if seen.len() > 100_000 {
            seen.clear();
        }
        let key = (revision, rung.to_string());
        if seen.get(&key).is_some_and(|at| at.elapsed() < PLAY_EVERY) {
            return;
        }
        seen.insert(key, Instant::now());
    }
    let state = state.clone();
    let rung = rung.to_string();
    tokio::spawn(async move {
        let r = async {
            let mut tx = state.db.tenant_tx(tenant).await?;
            demand::played(&mut tx, tenant, revision, &rung).await?;
            let above: Vec<String> = match &p {
                // Within the rung's codec family: AV1 rungs are not "above" H.264 ones.
                Some(p) if p.policy == StoragePolicy::Lazy && p.tops.contains(&rung) => p
                    .rungs
                    .iter()
                    .filter(|r| ladder::codec_of(r) == ladder::codec_of(&rung) && height(r) > height(&rung))
                    .cloned()
                    .collect(),
                _ => vec![],
            };
            if !above.is_empty() {
                demand::record(&mut tx, tenant, revision, demand::RUNG_REQUEST, Some(&rung)).await?;
            }
            tx.commit().await?;
            if let (Some(p), false) = (&p, above.is_empty()) {
                let reason = format!("session playing {rung}, the tallest rung built");
                trigger(&state, tenant, p.asset, revision, JobKind::Materialize, &above, &reason).await?;
            }
            Ok::<_, Problem>(())
        }
        .await;
        if let Err(e) = r {
            tracing::warn!(revision = %revision, error = %e.title, "demand: play not recorded");
        }
    });
}

/// The rung an edge object path belongs to: `hls/<rung>/...` or `cmaf/<rung>/...`.
pub fn rung_of(path: &str) -> Option<&str> {
    let mut parts = path.splitn(3, '/');
    match (parts.next(), parts.next(), parts.next()) {
        (Some("hls" | "cmaf"), Some(rung), Some(_)) if ladder::by_name(rung).is_some() => Some(rung),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rung_paths() {
        assert_eq!(rung_of("hls/720p/media.m3u8"), Some("720p"));
        assert_eq!(rung_of("cmaf/1080p/seg_00001.m4s"), Some("1080p"));
        assert_eq!(rung_of("cmaf/av1_720p/chunk_00001.mp4"), Some("av1_720p"));
        assert_eq!(rung_of("cmaf/audio_128k/seg_00001.m4s"), None);
        assert_eq!(rung_of("hls/master.m3u8"), None);
        assert_eq!(rung_of("thumbs/poster.jpg"), None);
    }
}
