//! The AI index step (Phase 4; design in `tessera_index`): queued by the ladder commit, run by an indexer that
//! reads the committed renditions, writes `ai/` beside them in the customer's storage and updates `ai_library`.

use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use serde::Serialize;
use serde_json::{Value, json};
use tessera_db::sqlx::PgConnection;
use tessera_connector::commit;
use tessera_connector::verify::{sha256_hex, verify_object};
use tessera_connector::{Connection, ConnectorError};
use tessera_core::RevisionState;
use tessera_core::features::Feature;
use tessera_db::{ai_index, assets, connections};
use tessera_index::build::{self, BuildInput};
use tessera_index::format::{self, IndexMeta, Models};
use tessera_index::text::{self, Cue};
use tessera_packager::manifest::{self, Index, Rendition};
use tessera_packager::mp4::TrackKind;
use uuid::Uuid;

use crate::steps::{AssetJob, Deps, StepError, load_committed};

const LEASE_S: i32 = 1800;
const MAX_PER_RUN: usize = 20;
/// The sealed manifest naming the current version, beside `ai/v<N>/`.
pub const MANIFEST: &str = "ai/index.json";

/// A display title: the source's file name.
pub fn title_of(source_path: &str) -> String {
    source_path.rsplit('/').next().unwrap_or(source_path).to_string()
}

/// Queue `revision` when the tenant has the AI index on and the asset did not opt out; in the commit's transaction.
pub async fn queue(tx: &mut PgConnection, asset: &assets::AssetRow, revision: Uuid, ladder_spec: &Value, duration_s: f64) -> Result<bool, tessera_db::sqlx::Error> {
    if ladder_spec.get("ai_index") == Some(&Value::Bool(false)) {
        return Ok(false);
    }
    if !tessera_db::features::enabled(tx, asset.tenant_id, Feature::AiIndex).await? {
        return Ok(false);
    }
    ai_index::enqueue(tx, asset.tenant_id, asset.id, revision, &title_of(&asset.source_path), duration_s).await?;
    Ok(true)
}

#[derive(Debug, Default, Clone, Serialize)]
pub struct IndexReport {
    pub claimed: usize,
    pub ready: usize,
    pub requeued: usize,
    pub failed: usize,
    pub segments: usize,
    pub media_s: f64,
    pub elapsed_s: f64,
}

enum Failure {
    Retry(String),
    Gone(String, String),
}

impl From<StepError> for Failure {
    fn from(e: StepError) -> Self {
        match e {
            StepError::Fatal { code, detail } => Failure::Gone(code, detail),
            other => Failure::Retry(other.to_string()),
        }
    }
}

fn retry(e: impl std::fmt::Display) -> Failure {
    Failure::Retry(e.to_string())
}

/// Run due index jobs (only `asset`'s when given).
pub fn run(deps: &Deps, asset: Option<Uuid>) -> std::pin::Pin<Box<dyn std::future::Future<Output = anyhow::Result<IndexReport>> + Send + '_>> {
    Box::pin(run_due(deps, asset))
}

async fn run_due(deps: &Deps, asset: Option<Uuid>) -> anyhow::Result<IndexReport> {
    let mut report = IndexReport::default();
    let started = Instant::now();
    while report.claimed < MAX_PER_RUN {
        let mut c = deps.db.pool().acquire().await?;
        let claim = ai_index::claim(&mut c, 1, LEASE_S, asset).await?.pop();
        drop(c);
        let Some((tenant, asset_id, revision)) = claim else { break };
        report.claimed += 1;
        let outcome = index_one(deps, tenant, asset_id, revision).await;
        let mut tx = deps.db.tenant_tx(tenant).await?;
        match outcome {
            Ok(w) => {
                let written = ai_index::Written {
                    revision,
                    index_version: w.version as i32,
                    connection: w.connection,
                    index_dir: &w.dir,
                    sha256: &w.sha256,
                    bytes: w.bytes as i64,
                    segments: w.segments as i32,
                    models: &w.models,
                    transcript_source: &w.transcript_source,
                    minutes: w.duration_s / 60.0,
                    warnings: &json!(w.warnings),
                };
                ai_index::ready(&mut tx, tenant, asset_id, &written).await?;
                report.ready += 1;
                report.segments += w.segments;
                report.media_s += w.duration_s;
                tracing::info!(asset = %asset_id, %revision, version = w.version, segments = w.segments, "AI index written");
            }
            Err(f) => {
                let (code, detail, give_up) = match f {
                    Failure::Gone(code, detail) => (code, detail, true),
                    Failure::Retry(detail) => ("index.failed".to_string(), detail, false),
                };
                let attempts = ai_index::get(&mut tx, tenant, asset_id).await?.map(|r| r.attempts).unwrap_or(0);
                let give_up = give_up || attempts >= 5;
                tracing::warn!(asset = %asset_id, %revision, %code, %detail, give_up, "AI index not written");
                let after = 60 * 2i32.pow(attempts.clamp(0, 6) as u32);
                ai_index::retry_later(&mut tx, tenant, asset_id, &json!({"code": code, "detail": detail}), after, give_up).await?;
                if give_up {
                    report.failed += 1;
                } else {
                    report.requeued += 1;
                }
            }
        }
        tx.commit().await?;
    }
    report.elapsed_s = started.elapsed().as_secs_f64();
    Ok(report)
}

struct Written {
    version: u32,
    connection: Uuid,
    dir: String,
    sha256: String,
    bytes: u64,
    segments: usize,
    models: Value,
    transcript_source: String,
    duration_s: f64,
    warnings: Vec<String>,
}

/// A per-run scratch directory, removed on drop.
struct Scratch(std::path::PathBuf);

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

async fn read_part(conn: &Connection, path: &str, range: Option<(u64, u64)>) -> Result<Bytes, ConnectorError> {
    match range {
        Some((off, len)) => conn.read_range(path, off, len).await,
        None => conn.read_all(path).await,
    }
}

/// One rendition as a local fragmented MP4: its init segment then every media segment.
async fn stitch(conn: &Connection, prefix: &str, r: &Rendition, out: &Path) -> Result<(), Failure> {
    let init = conn.read_all(&format!("{prefix}/{}", r.init.path)).await.map_err(retry)?;
    let parts: Vec<(String, Option<(u64, u64)>)> = r.segments.iter().map(|s| (format!("{prefix}/{}", s.path), s.offset.map(|o| (o, s.size)))).collect();
    let mut file = init.to_vec();
    for chunk in parts.chunks(8) {
        for b in futures::future::join_all(chunk.iter().map(|(p, range)| read_part(conn, p, *range))).await {
            file.extend_from_slice(&b.map_err(retry)?);
        }
    }
    std::fs::write(out, file).map_err(retry)
}

fn grid_of(r: &Rendition) -> Vec<(u32, f64, f64)> {
    let ts = f64::from(r.track.timescale.max(1));
    let t0 = r.segments.first().map_or(0, |s| s.t);
    r.segments.iter().map(|s| (s.n, (s.t - t0) as f64 / ts, (s.t - t0 + s.d) as f64 / ts)).collect()
}

async fn read_text(conn: &Connection, path: &str) -> Option<String> {
    match conn.read_all(path).await {
        Ok(b) => Some(String::from_utf8_lossy(&b).into_owned()),
        Err(ConnectorError::NotFound(_)) => None,
        Err(e) => {
            tracing::debug!(path, error = %e, "not read");
            None
        }
    }
}

async fn index_one(deps: &Deps, tenant: Uuid, asset: Uuid, revision: Uuid) -> Result<Written, Failure> {
    let mut tx = deps.db.tenant_read_tx(tenant).await.map_err(retry)?;
    let on = tessera_db::features::enabled(&mut tx, tenant, Feature::AiIndex).await.map_err(retry)?;
    let row = ai_index::get(&mut tx, tenant, asset).await.map_err(retry)?;
    tx.commit().await.map_err(retry)?;
    if !on {
        return Err(Failure::Gone("feature.not_enabled".into(), "ai_index is not enabled for this account".into()));
    }
    let l = load_committed(deps, &AssetJob { tenant_id: tenant, asset_id: asset, revision_id: revision }).await?;
    match l.rev.state() {
        Some(RevisionState::Committed) => {}
        Some(RevisionState::FastStartReady | RevisionState::Encoding | RevisionState::Probing | RevisionState::Pending) => {
            return Err(Failure::Retry("the revision is not committed yet".into()));
        }
        other => return Err(Failure::Gone("revision.not_indexable".into(), format!("revision is {other:?}"))),
    }
    // Read renditions where playback reads them: the streaming copy when there is one.
    let (read_conn, read_prefix) = match &l.mirror {
        Some(m) => (m.conn.clone(), m.prefix.clone()),
        None => (l.conn.clone(), l.revision_prefix()),
    };
    let ix: Index = serde_json::from_slice(&read_conn.read_all(&format!("{read_prefix}/{}", manifest::INDEX)).await.map_err(retry)?).map_err(retry)?;
    let video = ix
        .renditions
        .iter()
        .filter(|r| r.track.kind == TrackKind::Video && r.track.codec.starts_with("avc1"))
        .min_by_key(|r| r.track.height);
    let audio = ix
        .renditions
        .iter()
        .filter(|r| r.track.kind == TrackKind::Audio)
        .max_by_key(|r| (r.default_track, r.id == "audio_128k"));
    let Some(timeline) = video.or(audio) else {
        return Err(Failure::Gone("index.no_media".into(), "the revision has no renditions".into()));
    };
    let ai = &deps.media.ai;
    let started = Instant::now();
    let dir = deps.media.scratch_dir.join(format!("ai-{revision}-{}", tessera_core::ids::random_hex(4)));
    std::fs::create_dir_all(&dir).map_err(retry)?;
    let scratch = Scratch(dir);
    let timeout = Duration::from_secs_f64((ix.duration_s * 4.0).max(600.0));
    let mut warnings = vec![];
    let mut models = Models::default();

    // Transcript: a sidecar beside the source, the revision's captions, or speech recognition.
    let mut cues: Vec<Cue> = vec![];
    let mut source = "none";
    let mut language = audio.and_then(|a| a.language.clone());
    if !l.asset.source_path.starts_with(tessera_connector::drive::ID_PREFIX)
        && let Some(t) = read_text(&l.conn, &format!("{}.vtt", l.asset.source_path)).await
    {
        cues = text::parse_vtt(&t);
        source = "sidecar";
    }
    if cues.is_empty() {
        let lang = language.clone();
        let pick = ix
            .captions
            .iter()
            .find(|c| c.id == "cc_auto")
            .or_else(|| ix.captions.iter().find(|c| lang.is_some() && c.language == lang))
            .or_else(|| ix.captions.first());
        if let Some(c) = pick
            && let Some(t) = read_text(&read_conn, &format!("{read_prefix}/{}", c.file.path)).await
        {
            cues = text::parse_vtt(&t);
            source = "captions";
            language = c.language.clone().or(language);
        }
    }
    if cues.is_empty()
        && let (Some(t), Some(a)) = (&ai.transcriber, audio)
    {
        let m4a = scratch.0.join("audio.mp4");
        let wav = scratch.0.join("speech.wav");
        stitch(&read_conn, &read_prefix, a, &m4a).await?;
        build::extract_wav(&deps.media.ffmpeg, &m4a, &wav, timeout).await.map_err(retry)?;
        let lang = crate::media::whisper_language(a.language.as_deref());
        cues = t.transcribe(&wav, lang).await.map_err(retry)?;
        source = "asr";
        models.transcriber = Some(t.model());
    }
    if cues.is_empty() {
        warnings.push(if ai.transcriber.is_none() && audio.is_some() {
            "no transcript: no sidecar or captions, and this indexer has no transcriber (TESSERA_AI_WHISPER_URL)".to_string()
        } else {
            "no speech found".to_string()
        });
    }

    let mut input = BuildInput { grid: grid_of(timeline), cues: cues.clone(), ..Default::default() };
    if let (Some(_), Some(v)) = (&ai.frames, video) {
        let mp4 = scratch.0.join("video.mp4");
        stitch(&read_conn, &read_prefix, v, &mp4).await?;
        input.frames = build::extract_frames(&deps.media.ffmpeg, &mp4, &scratch.0.join("frames"), ai.frame_interval_s, timeout).await.map_err(retry)?;
    }
    if let Some(t) = read_text(&read_conn, &format!("{read_prefix}/thumbs/sprite.vtt")).await {
        input.thumbnails = text::parse_vtt(&t).into_iter().map(|c| Cue { text: format!("thumbs/{}", c.text), ..c }).collect();
    }
    let version = row.map(|r| r.index_version.max(0) as u32).unwrap_or(0) + 1;
    let mut meta = IndexMeta {
        asset_id: asset.to_string(),
        revision_id: revision.to_string(),
        index_version: version,
        duration_s: ix.duration_s,
        models,
        transcript_source: source.into(),
        language,
        ..Default::default()
    };
    if let (Some(llm), false) = (&ai.summarizer, cues.is_empty()) {
        let all: String = cues.iter().map(|c| c.text.as_str()).collect::<Vec<_>>().join(" ");
        match tessera_index::backends::summarize(llm.as_ref(), &all).await {
            Ok(s) => meta.summary = Some(s),
            Err(e) => warnings.push(format!("summary skipped: {e}")),
        }
    }
    let (idx, _) = build::build(ai, meta, input).await.map_err(retry)?;
    let arrow = format::write_ipc(&idx).map_err(retry)?;
    let vtt = text::to_vtt(&cues);
    let sha = sha256_hex(&arrow);
    let vdir = format!("ai/v{version}");
    let files = vec![(format!("{vdir}/segments.arrow"), Bytes::from(arrow.clone())), (format!("{vdir}/transcript.vtt"), Bytes::from(vtt.clone()))];
    let records = crate::media::upload(&l.conn, &l.revision_prefix(), files, l.mirror.as_ref()).await?;
    for r in &records {
        let v = verify_object(&l.conn, r, false).await.map_err(retry)?;
        if !v.ok {
            return Err(Failure::Retry(format!("{} failed verification: {}", r.path, v.detail)));
        }
    }
    let body = json!({
        "format": format::FORMAT,
        "format_version": format::FORMAT_VERSION,
        "asset_id": asset,
        "revision_id": revision,
        "index_version": version,
        "models": idx.meta.models,
        "transcript_source": source,
        "segments": idx.segments.len(),
        "files": [
            {"path": format!("{vdir}/segments.arrow"), "size": arrow.len(), "sha256": sha},
            {"path": format!("{vdir}/transcript.vtt"), "size": vtt.len(), "sha256": sha256_hex(vtt.as_bytes())},
        ],
        "tessera": env!("CARGO_PKG_VERSION"),
    });
    crate::media::upload(&l.conn, &l.revision_prefix(), vec![(MANIFEST.into(), commit::seal(&body))], l.mirror.as_ref()).await?;
    // The previous version in this revision's folder is no longer named by the manifest.
    if version > 1 {
        for f in ["segments.arrow", "transcript.vtt"] {
            let _ = l.conn.delete(&format!("{}/ai/v{}/{f}", l.revision_prefix(), version - 1)).await;
            if let Some(m) = &l.mirror {
                let _ = m.conn.delete(&format!("{}/ai/v{}/{f}", m.prefix, version - 1)).await;
            }
        }
    }
    // Search reads from where playback does: the streaming bucket for drives and agents.
    let connection = if l.mirror.is_some() || l.conn.agent().is_some() {
        let mut tx = deps.db.tenant_read_tx(tenant).await.map_err(retry)?;
        let row = connections::get(&mut tx, tenant, l.asset.connection_id).await.map_err(retry)?;
        tx.commit().await.map_err(retry)?;
        row.and_then(|r| r.streaming_connection_id).unwrap_or(l.asset.connection_id)
    } else {
        l.asset.connection_id
    };
    tracing::debug!(asset = %asset, elapsed_s = started.elapsed().as_secs_f64(), "index built");
    drop(scratch);
    Ok(Written {
        version,
        connection,
        dir: format!("{read_prefix}/{vdir}"),
        sha256: sha,
        bytes: arrow.len() as u64,
        segments: idx.segments.len(),
        models: idx.meta.models.ids(),
        transcript_source: source.into(),
        duration_s: ix.duration_s,
        warnings,
    })
}

/// Read a ready index (search) or its transcript from the connection the library row names.
pub async fn read_index(conn: &Arc<Connection>, index_dir: &str) -> anyhow::Result<(tessera_index::SegmentIndex, usize)> {
    let b = conn.read_all(&format!("{index_dir}/segments.arrow")).await?;
    Ok((format::read_ipc(&b)?, b.len()))
}
