//! Read-once ingest into D1 (spec: "Google Drive policy": "the source is streamed
//! once into D1; probe, encode, thumbnails and AI index all run from that copy"; AM-6:
//! one re-read is allowed on job retry; readers need a stall timeout).
//!
//! Tier B sources (Google Drive) are copied whole into this worker's scratch disk:
//! `<scratch>/d1/<revision>/source`. Every step of the revision then reads that copy
//! through the same range proxy it would use for an object store, so ffmpeg can seek
//! freely without touching the drive again.
//!
//! - The copy is fetched as 32 MiB ranged parts, four at a time. A part log
//!   (`source.parts`) makes a crashed copy resume where it stopped instead of reading
//!   the file again.
//! - The finished copy's MD5 must equal the provider's (Drive's `md5Checksum`): the
//!   one read was complete and correct.
//! - The `ingest` job row records the provider requests and bytes, to compare with
//!   the provider's own metrics (week 19: "exactly one full read, verified in
//!   provider logs").
//! - Quota exhaustion waits for the budget; a per-file download lockout pauses the
//!   job for 24 h ([`StepError::Paused`]); a revoked token fails the revision.

use std::collections::BTreeSet;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde_json::json;
use tessera_connector::{Connection, ConnectionConfig, ConnectorError, Tier};
use tessera_core::{JobKind, JobState};
use tessera_db::jobs;
use uuid::Uuid;

use crate::steps::{Deps, StepError, retry};

pub const PART: u64 = 32 << 20;
const PARALLEL: usize = 4;
/// A part that keeps failing after the connection's own retries is given this many
/// more tries (each a short wait apart) before the step fails and the engine retries.
const PART_TRIES: u32 = 5;
/// D1 copies untouched for this long are left over from failed jobs.
const STALE: Duration = Duration::from_secs(48 * 3600);
const SOURCE: &str = "source";

/// Does this connection's source need a D1 copy? (Tier B, and Tier C through the
/// agent: read once.)
pub fn needs_copy(conn: &Connection) -> bool {
    conn.read_once()
}

pub fn dir(deps: &Deps, revision: Uuid) -> PathBuf {
    deps.media.scratch_dir.join("d1").join(revision.to_string())
}

/// The source for a step: the D1 copy (made now if this worker lacks it) for Tier B,
/// the source object itself otherwise.
pub async fn source(
    deps: &Deps,
    tenant: Uuid,
    revision: Uuid,
    conn: &Arc<Connection>,
    path: &str,
    workflow_id: Option<&str>,
) -> Result<(Arc<Connection>, String), StepError> {
    if !needs_copy(conn) {
        return Ok((conn.clone(), path.to_string()));
    }
    let local = ensure(deps, tenant, revision, conn, path, workflow_id).await?;
    Ok((local, SOURCE.to_string()))
}

/// One copy at a time per revision on this worker.
fn lock_for(revision: Uuid) -> Arc<tokio::sync::Mutex<()>> {
    static LOCKS: Mutex<Option<std::collections::HashMap<Uuid, Arc<tokio::sync::Mutex<()>>>>> = Mutex::new(None);
    let mut m = LOCKS.lock().unwrap();
    m.get_or_insert_with(Default::default).entry(revision).or_default().clone()
}

fn local_connection(dir: &Path) -> Result<Arc<Connection>, StepError> {
    let config = ConnectionConfig {
        scheme: "fs".into(),
        tier: Some(Tier::C),
        options: [("root".to_string(), dir.to_string_lossy().into_owned())].into_iter().collect(),
        quota: None,
        outside_probe: None,
    };
    Connection::open("d1", config).map(Arc::new).map_err(retry)
}

/// Make sure `<scratch>/d1/<revision>/source` holds the whole source.
pub async fn ensure(
    deps: &Deps,
    tenant: Uuid,
    revision: Uuid,
    conn: &Arc<Connection>,
    path: &str,
    workflow_id: Option<&str>,
) -> Result<Arc<Connection>, StepError> {
    let lock = lock_for(revision);
    let _guard = lock.lock().await;
    let dir = dir(deps, revision);
    if dir.join("source.done").exists() {
        return local_connection(&dir);
    }
    sweep(&deps.media.scratch_dir.join("d1"));
    std::fs::create_dir_all(&dir).map_err(retry)?;

    let meta = match conn.stat(path).await {
        Ok(m) => m,
        Err(e) => {
            let e = classify(e);
            crate::steps::note_pause(deps, tenant, revision, Some(&e)).await;
            return Err(e);
        }
    };
    let size = meta.content_length();
    let md5 = meta.content_md5().map(str::to_string);
    let mut tx = deps.db.tenant_tx(tenant).await.map_err(retry)?;
    let job = jobs::start(&mut tx, tenant, revision, JobKind::Ingest, 0, &deps.worker_id, workflow_id)
        .await
        .map_err(retry)?;
    tx.commit().await.map_err(retry)?;

    let started = Instant::now();
    let before = conn.io_stats();
    let copied = copy(conn, path, size, &dir).await;
    let after = conn.io_stats();
    let stats = json!({
        "source_bytes": size,
        "provider_read_requests": after.reads - before.reads,
        "provider_bytes_read": after.read_bytes - before.read_bytes,
        "provider_retries": after.retries - before.retries,
        "provider_throttled": after.throttled - before.throttled,
        "elapsed_s": started.elapsed().as_secs_f64(),
        "mib_per_s": (after.read_bytes - before.read_bytes) as f64 / (1 << 20) as f64 / started.elapsed().as_secs_f64().max(1e-3),
    });
    let outcome = match copied {
        Ok(resumed_parts) => {
            let file = dir.join(SOURCE);
            let got = tokio::task::spawn_blocking(move || md5_file(&file)).await.map_err(retry)?.map_err(retry)?;
            match &md5 {
                Some(want) if !want.eq_ignore_ascii_case(&got) => {
                    // A corrupt copy is discarded; the retry reads the file again.
                    let _ = std::fs::remove_dir_all(&dir);
                    Err((retry(format!("D1 copy MD5 {got} differs from the provider's {want}")), json!({"md5": got})))
                }
                _ => Ok((resumed_parts, got)),
            }
        }
        Err(e) => Err((e, json!({}))),
    };
    crate::steps::note_pause(deps, tenant, revision, outcome.as_ref().err().map(|(e, _)| e)).await;
    let mut tx = deps.db.tenant_tx(tenant).await.map_err(retry)?;
    let result = match outcome {
        Ok((resumed_parts, got)) => {
            std::fs::write(dir.join("source.done"), json!({"size": size, "md5": got}).to_string()).map_err(retry)?;
            let mut detail = stats;
            detail["md5"] = json!(got);
            detail["md5_verified"] = json!(md5.is_some());
            detail["parts_resumed"] = json!(resumed_parts);
            jobs::finish(&mut tx, tenant, job.id, JobState::Succeeded, Some(&detail), None)
                .await
                .map_err(retry)?;
            tracing::info!(revision = %revision, size, "source copied into D1");
            Ok(())
        }
        Err((e, extra)) => {
            let mut detail = stats;
            if let (Some(d), Some(x)) = (detail.as_object_mut(), extra.as_object()) {
                d.extend(x.clone());
            }
            // A pause (agent offline, quota) is recorded as such: the part log keeps
            // what was copied and the job resumes from it.
            let err = match &e {
                StepError::Paused { code, detail, .. } => json!({"code": code, "detail": detail, "paused": true}),
                _ => json!({"code": "ingest.failed", "detail": e.to_string()}),
            };
            jobs::finish(&mut tx, tenant, job.id, JobState::Failed, Some(&detail), Some(&err))
                .await
                .map_err(retry)?;
            Err(e)
        }
    };
    tx.commit().await.map_err(retry)?;
    result?;
    local_connection(&dir)
}

/// Map a connector error to the step outcome the policy asks for.
pub(crate) fn classify(e: ConnectorError) -> StepError {
    match &e {
        // EC-S10: paused, not failed; the part log resumes the copy when it returns.
        // The client already waited `offline_wait` for the agent; look again as often.
        ConnectorError::AgentOffline(_) => StepError::Paused {
            code: "agent.offline".into(),
            detail: "the local agent is offline; the job resumes when it reconnects".into(),
            retry_after: tessera_connector::agent::offline_wait().min(Duration::from_secs(30)),
        },
        ConnectorError::DownloadLocked(_) => StepError::Paused {
            code: "storage.download_locked".into(),
            detail: "the provider locked downloads of this file (403 downloadQuotaExceeded); the job resumes in 24 h".into(),
            retry_after: Duration::from_secs(24 * 3600),
        },
        ConnectorError::QuotaExhausted(q) => StepError::Paused {
            code: "connection.quota_exhausted".into(),
            detail: e.to_string(),
            retry_after: q.retry_after.max(Duration::from_secs(1)),
        },
        ConnectorError::NotFound(_) => StepError::Fatal {
            code: "asset.source_not_found".into(),
            detail: "the source file no longer exists or is in the trash".into(),
        },
        ConnectorError::PermissionDenied(p) if p.to_string().contains(tessera_connector::drive::INVALID_GRANT) => {
            StepError::Fatal {
                code: "connection.invalid_grant".into(),
                detail: "the connection's access was revoked or expired; reconnect it".into(),
            }
        }
        ConnectorError::PermissionDenied(_) => StepError::Fatal {
            code: "connection.permission_denied".into(),
            detail: "the connection cannot read the source".into(),
        },
        _ => retry(e),
    }
}

/// Fetch every part not yet in the part log. Returns how many were already there.
async fn copy(conn: &Arc<Connection>, path: &str, size: u64, dir: &Path) -> Result<usize, StepError> {
    let part_log = dir.join("source.parts");
    let done: BTreeSet<u64> = std::fs::read_to_string(&part_log)
        .unwrap_or_default()
        .lines()
        .filter_map(|l| l.trim().parse().ok())
        .collect();
    let target = dir.join("source.part");
    let file = std::fs::OpenOptions::new().create(true).write(true).truncate(false).open(&target).map_err(retry)?;
    file.set_len(size).map_err(retry)?;
    let file = Arc::new(Mutex::new(file));
    let log = Arc::new(Mutex::new(
        std::fs::OpenOptions::new().create(true).append(true).open(&part_log).map_err(retry)?,
    ));
    let parts: Vec<u64> = (0..size.div_ceil(PART)).filter(|p| !done.contains(p)).collect();
    let resumed = done.len();
    let mut pending = parts.into_iter();
    let mut set = tokio::task::JoinSet::new();
    let spawn = |set: &mut tokio::task::JoinSet<Result<u64, StepError>>, p: u64| {
        let (conn, path, file, log) = (conn.clone(), path.to_string(), file.clone(), log.clone());
        set.spawn(async move {
            let (offset, len) = (p * PART, PART.min(size - p * PART));
            let mut tries = 0;
            let bytes = loop {
                match conn.read_range(&path, offset, len).await {
                    Ok(b) if b.len() as u64 == len => break b,
                    Ok(b) => {
                        return Err(retry(format!("part {p}: provider returned {} of {len} bytes", b.len())));
                    }
                    Err(ConnectorError::QuotaExhausted(q)) => {
                        // Spend-before-call: wait for the budget, it is not a failure.
                        tokio::time::sleep(q.retry_after.max(Duration::from_millis(100))).await;
                    }
                    Err(e) => {
                        let step = classify(e);
                        tries += 1;
                        if !matches!(step, StepError::Retryable(_)) || tries >= PART_TRIES {
                            return Err(step);
                        }
                        tokio::time::sleep(Duration::from_secs(2 * tries as u64)).await;
                    }
                }
            };
            tokio::task::spawn_blocking(move || -> std::io::Result<()> {
                let mut f = file.lock().unwrap();
                f.seek(SeekFrom::Start(offset))?;
                f.write_all(&bytes)?;
                drop(f);
                writeln!(log.lock().unwrap(), "{p}")
            })
            .await
            .map_err(retry)?
            .map_err(retry)?;
            Ok(p)
        });
    };
    for p in pending.by_ref().take(PARALLEL) {
        spawn(&mut set, p);
    }
    while let Some(r) = set.join_next().await {
        if let Err(e) = r.map_err(retry)? {
            set.abort_all();
            return Err(e);
        }
        if let Some(p) = pending.next() {
            spawn(&mut set, p);
        }
    }
    file.lock().unwrap().sync_all().map_err(retry)?;
    drop(file);
    std::fs::rename(&target, dir.join(SOURCE)).map_err(retry)?;
    Ok(resumed)
}

fn md5_file(path: &Path) -> std::io::Result<String> {
    use md5::{Digest, Md5};
    let mut f = std::fs::File::open(path)?;
    let mut h = Md5::new();
    let mut buf = vec![0u8; 8 << 20];
    loop {
        let n = f.read(&mut buf)?;
        if n == 0 {
            break;
        }
        h.update(&buf[..n]);
    }
    Ok(hex::encode(h.finalize()))
}

/// Remove this revision's D1 copy (its last step finished, or it failed).
pub fn release(deps: &Deps, revision: Uuid) {
    let d = dir(deps, revision);
    if d.exists() {
        let _ = std::fs::remove_dir_all(&d);
        tracing::debug!(revision = %revision, "D1 copy released");
    }
}

/// Delete copies left behind by jobs that died on this worker.
fn sweep(root: &Path) {
    let Ok(rd) = std::fs::read_dir(root) else { return };
    for e in rd.flatten() {
        let old = e
            .metadata()
            .and_then(|m| m.modified())
            .ok()
            .and_then(|t| t.elapsed().ok())
            .is_some_and(|age| age > STALE);
        if old {
            let _ = std::fs::remove_dir_all(e.path());
        }
    }
}
