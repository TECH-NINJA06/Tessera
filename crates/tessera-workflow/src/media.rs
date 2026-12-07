//! Encoding steps: fast-start (week 7) and the chunked ladder (week 8).
//!
//! Both write into `<root>/<asset_id>/<revision_id>/` and commit a `tessera.json`
//! generation last:
//! - **fast-start** (generation 1, `fast_start_ready`): one 360p rung at `veryfast`,
//!   the audio renditions, poster and thumbnail sprites, from one decode;
//! - **ladder** (generation 2, `committed`): the remaining rungs, encoded as 60 s
//!   chunks in parallel (one decode, every rung) with straggler re-dispatch; the
//!   fast-start 360p rung stays as is.
//!
//! Segments are numbered on one global grid (segment `n` = frames
//! `[(n-1)·F, n·F)`), so rungs from either step align for ABR switching.

use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use serde_json::{Value, json};
use tessera_connector::Connection;
use tessera_connector::commit::{self, CommitError};
use tessera_connector::verify::{ObjectRecord, sha256_hex, write_recorded};
use tessera_core::{JobKind, JobState, RevisionState};
use tessera_db::revisions::{self, Transition};
use tessera_db::{assets, jobs, usage};
use tessera_encode::ffmpeg::X264Settings;
use tessera_encode::job::{self as cmd, AudioOut, Grid, Source, Thumbs, VideoOut};
use tessera_encode::ladder;
use tessera_encode::plan::{self, PlanParams, Rational};
use tessera_encode::probe::MediaInfo;
use tessera_encode::run::run_ffmpeg;
use tessera_packager::manifest::{
    self, Index, ObjectRef, Rendition, SegmentRef, init_path, segment_path,
};
use tessera_packager::mp4::Fmp4;
use tessera_packager::segment::{Keep, Segment, cut_audio, cut_video, video_timescale};
use tessera_rangeproxy::RangeProxy;
use uuid::Uuid;

use crate::steps::{AssetJob, Deps, StepError, fatal, load_job, retry};

/// Encoding settings for a worker.
#[derive(Debug, Clone)]
pub struct MediaConfig {
    pub ffmpeg: String,
    /// D1 scratch. Each step works in a fresh subdirectory it deletes afterwards.
    pub scratch_dir: PathBuf,
    pub fast_start_preset: String,
    pub ladder_preset: String,
    pub crf: f32,
    pub plan: PlanParams,
    /// Chunk encodes running at once (each ffmpeg uses every core).
    pub chunk_parallelism: usize,
    /// Re-dispatch a chunk running longer than this times the median chunk time.
    pub straggler_factor: f64,
}

impl Default for MediaConfig {
    fn default() -> Self {
        MediaConfig {
            ffmpeg: "ffmpeg".into(),
            scratch_dir: std::env::temp_dir().join("tessera-scratch"),
            fast_start_preset: "veryfast".into(),
            ladder_preset: "faster".into(),
            crf: 23.0,
            plan: PlanParams::default(),
            chunk_parallelism: 2,
            straggler_factor: 2.0,
        }
    }
}

pub const FAST_START_RUNG: &str = "360p";
const AUDIO_MAIN: (&str, u32) = ("audio_128k", 128);
const AUDIO_LOW: (&str, u32) = ("audio_64k", 64);
const SPRITE_COLUMNS: u32 = 10;
const SPRITE_ROWS: u32 = 10;
const THUMB_WIDTH: u32 = 160;

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct StageOutcome {
    pub state: String,
    pub generation: u64,
    pub renditions: Vec<String>,
}

/// A per-step scratch directory, removed on drop.
struct Scratch(PathBuf);

impl Scratch {
    fn new(base: &std::path::Path, label: &str) -> Result<Scratch, StepError> {
        let dir = base.join(format!("{label}-{}", tessera_core::ids::random_hex(6)));
        std::fs::create_dir_all(&dir).map_err(retry)?;
        Ok(Scratch(dir))
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn even(x: u32) -> u32 {
    (x.max(2) + 1) & !1
}

/// Output size of a rung for this source; the fast-start rung is always made, at
/// the source size when the source is smaller than 360p.
fn rung_size(rung: &str, w: u32, h: u32) -> Option<(u32, u32)> {
    let r = ladder::by_name(rung)?;
    ladder::output_size(&r, w, h).or_else(|| (rung == FAST_START_RUNG).then(|| (even(w) & !1, even(h) & !1)))
}

/// The output grid for a source.
fn grid_for(info: &MediaInfo, p: &PlanParams) -> (Grid, u64) {
    let fps = match &info.video {
        Some(v) => cmd::output_frame_rate(&v.frame_rate, &v.avg_frame_rate, v.vfr_suspected),
        None => Rational { num: 25, den: 1 },
    };
    let gop_frames = plan::frames_for(p.gop_seconds, fps).max(1);
    let (timescale, frame_duration) = video_timescale(fps.num, fps.den);
    (
        Grid {
            fps,
            gop_frames,
            timescale,
        },
        frame_duration,
    )
}

fn x264(preset: &str, crf: f32) -> X264Settings {
    X264Settings {
        preset: preset.into(),
        crf,
        ..Default::default()
    }
}

fn source_for(proxy: &RangeProxy, deps: &Deps, info: &MediaInfo) -> Source {
    let mut opts = deps.proxy.ffmpeg_input_options();
    opts.extend(deps.probe.input_options.iter().cloned());
    Source {
        url: proxy.url(),
        input_options: opts,
        demuxer: info.demuxer.clone(),
        video_stream: info.video.as_ref().map(|v| v.index),
    }
}

fn rendition_from(
    id: &str,
    fmp4: &Fmp4,
    segments: &[Segment],
    frame_rate: Option<(u64, u64)>,
    audio_group: Option<String>,
) -> (Rendition, Vec<(String, Bytes)>) {
    let mut files = vec![(init_path(id), Bytes::from(fmp4.init.to_vec()))];
    let mut refs = vec![];
    for s in segments {
        let path = segment_path(id, s.number);
        refs.push(SegmentRef {
            n: s.number,
            path: path.clone(),
            t: s.start,
            d: s.duration,
            size: s.bytes.len() as u64,
            sha256: sha256_hex(&s.bytes),
            offset: None,
        });
        files.push((path, Bytes::from(s.bytes.clone())));
    }
    let r = Rendition {
        id: id.into(),
        track: fmp4.track.clone(),
        frame_rate,
        audio_group,
        init: ObjectRef {
            path: init_path(id),
            size: fmp4.init.len() as u64,
            sha256: sha256_hex(&fmp4.init),
        },
        segments: refs,
    };
    (r, files)
}

async fn upload(
    conn: &Connection,
    prefix: &str,
    files: Vec<(String, Bytes)>,
) -> Result<Vec<ObjectRecord>, StepError> {
    let mut out = Vec::with_capacity(files.len());
    let mut files = files.into_iter().peekable();
    while files.peek().is_some() {
        let batch: Vec<(String, Bytes)> = files.by_ref().take(16).collect();
        let writes = batch
            .into_iter()
            .map(|(rel, data)| (format!("{prefix}/{rel}"), data))
            .collect::<Vec<_>>();
        let results =
            futures::future::join_all(writes.iter().map(|(p, d)| write_recorded(conn, p, d.clone()))).await;
        for r in results {
            out.push(r.map_err(retry)?);
        }
    }
    Ok(out)
}

/// Playlists, DASH and index.json for a set of renditions.
fn manifests(asset: Uuid, revision: Uuid, renditions: &[Rendition]) -> (Vec<(String, Bytes)>, Index) {
    let duration = renditions.iter().map(Rendition::duration_s).fold(0.0, f64::max);
    let index = Index {
        version: 1,
        asset_id: asset.to_string(),
        revision_id: revision.to_string(),
        duration_s: duration,
        renditions: renditions.to_vec(),
    };
    let mut files: Vec<(String, Bytes)> = renditions
        .iter()
        .map(|r| (manifest::media_playlist_path(&r.id), Bytes::from(manifest::media_playlist(r))))
        .collect();
    files.push((
        manifest::DASH_MANIFEST.into(),
        Bytes::from(manifest::dash_manifest(renditions)),
    ));
    files.push((
        manifest::INDEX.into(),
        Bytes::from(serde_json::to_vec_pretty(&index).expect("index serializes")),
    ));
    files.push((
        manifest::MASTER_PLAYLIST.into(),
        Bytes::from(manifest::master_playlist(renditions)),
    ));
    (files, index)
}

fn commit_body(
    generation: u64,
    state: RevisionState,
    job: &AssetJob,
    source_path: &str,
    source_version: &Value,
    index: &Index,
    index_sha: &str,
    thumbnails: &Value,
    objects: usize,
) -> Value {
    json!({
        "generation": generation,
        "state": state.as_str(),
        "asset_id": job.asset_id,
        "revision_id": job.revision_id,
        "source": {"path": source_path, "version": source_version},
        "duration_s": index.duration_s,
        "renditions": index.renditions.iter().map(|r| json!({
            "id": r.id,
            "kind": r.track.kind,
            "codec": r.track.codec,
            "width": r.track.width,
            "height": r.track.height,
            "segments": r.segments.len(),
        })).collect::<Vec<_>>(),
        "hls": manifest::MASTER_PLAYLIST,
        "dash": manifest::DASH_MANIFEST,
        "index": {"path": manifest::INDEX, "sha256": index_sha},
        "thumbnails": thumbnails,
        "objects": objects,
        "tessera": env!("CARGO_PKG_VERSION"),
    })
}

fn commit_err(e: CommitError) -> StepError {
    match e {
        CommitError::Connector(c) => retry(c),
        other => retry(other),
    }
}

/// Step 2: fast-start. Commits generation 1 and moves the revision to
/// `fast_start_ready`.
pub async fn fast_start(
    deps: &Deps,
    job: &AssetJob,
    workflow_id: Option<&str>,
) -> Result<StageOutcome, StepError> {
    let t = job.tenant_id;
    let l = load_job(deps, job).await?;
    match l.rev.state() {
        Some(RevisionState::Probing) => {}
        Some(RevisionState::FastStartReady | RevisionState::Encoding | RevisionState::Committed) => {
            return Ok(StageOutcome {
                state: l.rev.state.clone(),
                generation: l.rev.commit_generation as u64,
                renditions: l.rev.rungs_materialized.clone(),
            });
        }
        other => {
            return Err(StepError::Fatal {
                code: "revision.invalid_state".into(),
                detail: format!("fast-start cannot run in state {other:?}"),
            });
        }
    }
    let info: MediaInfo = l
        .asset
        .metadata
        .as_ref()
        .and_then(|m| serde_json::from_value(m.0.clone()).ok())
        .ok_or_else(|| StepError::Fatal {
            code: "asset.not_probed".into(),
            detail: "no probe metadata".into(),
        })?;
    let rungs: Vec<String> = serde_json::from_value(l.rev.ladder_spec.0["rungs"].clone()).unwrap_or_default();
    let mut tx = deps.db.tenant_tx(t).await.map_err(retry)?;
    let job_row = jobs::start(&mut tx, t, l.rev.id, JobKind::FastStart, 0, &deps.worker_id, workflow_id)
        .await
        .map_err(retry)?;
    tx.commit().await.map_err(retry)?;

    let started = Instant::now();
    let scratch = Scratch::new(&deps.media.scratch_dir, &format!("fs-{}", l.rev.id))?;
    let path = |name: &str| scratch.0.join(name).to_string_lossy().into_owned();
    let (grid, frame_duration) = grid_for(&info, &deps.media.plan);
    let video_out = info.video.as_ref().and_then(|v| {
        rung_size(FAST_START_RUNG, v.display_width, v.display_height).map(|(w, h)| VideoOut {
            width: w,
            height: h,
            cap_kbps: ladder::by_name(FAST_START_RUNG).map(|r| r.video_cap_kbps).unwrap_or(800),
            path: path("v_360p.mp4"),
        })
    });
    let audio_stream = info
        .audio
        .iter()
        .find(|a| a.default)
        .or(info.audio.first());
    let mut audio_outs = vec![];
    if let Some(a) = audio_stream {
        let offset = info.video.as_ref().map(|v| a.start_s - v.start_s).unwrap_or(0.0);
        let mut wanted = vec![AUDIO_MAIN];
        if rungs.iter().any(|r| r == "240p") && info.video.is_some() {
            wanted.push(AUDIO_LOW);
        }
        for (id, kbps) in wanted {
            audio_outs.push((
                id,
                AudioOut {
                    stream_index: a.index,
                    bitrate_kbps: kbps,
                    channels: a.channels.clamp(1, 2),
                    offset_s: offset,
                    path: path(&format!("{id}.mp4")),
                },
            ));
        }
    }
    let thumbs = info.video.as_ref().map(|v| {
        let duration = info.duration_s;
        let poster_frame = plan::frames_for((duration * 0.1).min(10.0), grid.fps);
        let (pw, ph) = ladder::by_name("720p")
            .and_then(|r| ladder::output_size(&r, v.display_width, v.display_height))
            .unwrap_or((even(v.display_width) & !1, even(v.display_height) & !1));
        let interval = ((duration / 1000.0).ceil() as u32).max(5);
        let th = even((THUMB_WIDTH as f64 * v.display_height as f64 / v.display_width as f64).round() as u32) & !1;
        Thumbs {
            poster_path: path("poster.jpg"),
            poster_frame,
            poster_width: pw,
            poster_height: ph,
            sprite_pattern: path("sprite_%03d.jpg"),
            interval_s: interval,
            thumb_width: THUMB_WIDTH,
            thumb_height: th.max(2),
            columns: SPRITE_COLUMNS,
            rows: SPRITE_ROWS,
        }
    });

    let proxy = RangeProxy::start(l.conn.clone(), &l.asset.source_path, deps.proxy.clone(), 0)
        .await
        .map_err(retry)?;
    let src = source_for(&proxy, deps, &info);
    let audio_only: Vec<AudioOut> = audio_outs.iter().map(|(_, o)| o.clone()).collect();
    let args = cmd::fast_start_args(
        &src,
        &grid,
        video_out.as_ref(),
        &audio_only,
        thumbs.as_ref(),
        &x264(&deps.media.fast_start_preset, deps.media.crf),
    );
    let timeout = Duration::from_secs_f64((info.duration_s * 6.0).max(600.0));
    let ran = run_ffmpeg(&deps.media.ffmpeg, &args, &scratch.0, timeout).await;
    let stats = proxy.stats();
    proxy.shutdown().await;
    if let Err(e) = ran {
        // A source that probed fine but does not decode (EC-M06 beyond repair) is
        // the customer's problem, not a retry: but only ffmpeg's own failure says so.
        return Err(match e {
            tessera_encode::run::RunError::Failed { stderr, .. } => {
                fatal(deps, job, "media.decode_failed", stderr).await
            }
            other => retry(other),
        });
    }
    let encode_s = started.elapsed().as_secs_f64();

    // Package.
    let mut renditions = vec![];
    let mut files: Vec<(String, Bytes)> = vec![];
    let mut frames = 0u64;
    if let Some(v) = &video_out {
        let f = Fmp4::parse(Bytes::from(std::fs::read(&v.path).map_err(retry)?)).map_err(retry)?;
        let frames_per_segment = grid.gop_frames * deps.media.plan.gops_per_segment;
        let cut = cut_video(&f, 0, Keep::ToEnd, 0, frames_per_segment, frame_duration).map_err(retry)?;
        frames = cut.kept_frames;
        let group = audio_outs.first().map(|(id, _)| manifest::audio_group_id(id));
        let (r, fl) = rendition_from(
            FAST_START_RUNG,
            &f,
            &cut.segments,
            Some((grid.fps.num, grid.fps.den)),
            group,
        );
        renditions.push(r);
        files.extend(fl);
    }
    for (id, o) in &audio_outs {
        let f = Fmp4::parse(Bytes::from(std::fs::read(&o.path).map_err(retry)?)).map_err(retry)?;
        let segs = cut_audio(&f).map_err(retry)?;
        let (r, fl) = rendition_from(id, &f, &segs, None, None);
        renditions.push(r);
        files.extend(fl);
    }
    if renditions.is_empty() {
        return Err(fatal(deps, job, "media.no_output", "nothing to encode".into()).await);
    }
    // The 64k audio track belongs to 240p, which the ladder adds later.
    let duration = renditions.iter().map(Rendition::duration_s).fold(0.0, f64::max);
    let mut thumbnails = Value::Null;
    if let Some(th) = &thumbs {
        let poster = std::fs::read(&th.poster_path).map_err(retry)?;
        files.push(("thumbs/poster.jpg".into(), Bytes::from(poster)));
        let mut sheets = 0u32;
        while let Ok(b) = std::fs::read(scratch.0.join(format!("sprite_{:03}.jpg", sheets + 1))) {
            sheets += 1;
            files.push((format!("thumbs/sprite_{sheets:03}.jpg"), Bytes::from(b)));
        }
        let count = ((duration / th.interval_s as f64).ceil() as u32).min(sheets * SPRITE_COLUMNS * SPRITE_ROWS);
        let vtt = manifest::sprite_vtt(count, th.interval_s, duration, SPRITE_COLUMNS, SPRITE_ROWS, th.thumb_width, th.thumb_height);
        files.push(("thumbs/sprite.vtt".into(), Bytes::from(vtt)));
        thumbnails = json!({"poster": "thumbs/poster.jpg", "sprites": sheets, "vtt": "thumbs/sprite.vtt", "interval_s": th.interval_s});
    }
    let prefix = l.revision_prefix();
    // Media first, manifests last: nothing references an object before it exists.
    let mut records = upload(&l.conn, &prefix, files).await?;
    let (mfiles, index) = manifests(job.asset_id, job.revision_id, &renditions);
    let index_sha = sha256_hex(&serde_json::to_vec_pretty(&index).expect("index serializes"));
    let bytes_out: u64 = records.iter().map(|r| r.size).sum::<u64>();
    records.extend(upload(&l.conn, &prefix, mfiles).await?);
    let source_version = l.asset.source_version.as_ref().map(|v| v.0.clone()).unwrap_or(Value::Null);
    let body = commit_body(
        1,
        RevisionState::FastStartReady,
        job,
        &l.asset.source_path,
        &source_version,
        &index,
        &index_sha,
        &thumbnails,
        records.len(),
    );
    commit::commit_generation(&l.conn, &prefix, &records, &body, 1)
        .await
        .map_err(commit_err)?;
    let checksum = sha256_hex(&commit::seal(&body));

    let ids: Vec<String> = renditions.iter().map(|r| r.id.clone()).collect();
    let detail = json!({
        "encode_s": encode_s,
        "realtime_factor": if encode_s > 0.0 { info.duration_s / encode_s } else { 0.0 },
        "frames": frames,
        "renditions": ids,
        "objects": records.len(),
        "bytes_written": bytes_out,
        "origin_bytes": stats.origin_bytes,
        "elapsed_ms": started.elapsed().as_millis() as u64,
    });
    let mut tx = deps.db.tenant_tx(t).await.map_err(retry)?;
    match revisions::transition(&mut tx, t, l.rev.id, RevisionState::FastStartReady, None)
        .await
        .map_err(retry)?
    {
        Transition::Applied | Transition::AlreadyThere => {}
        other => return Err(retry(format!("revision moved during fast-start: {other:?}"))),
    }
    revisions::record_commit(&mut tx, t, l.rev.id, 1, &checksum, &[FAST_START_RUNG.to_string()])
        .await
        .map_err(retry)?;
    // Metered in the same transaction as the state change: exactly once per step.
    let minutes = info.duration_s / 60.0;
    let video_renditions = renditions
        .iter()
        .filter(|r| r.track.kind == tessera_packager::mp4::TrackKind::Video)
        .count()
        .max(1);
    let written: u64 = records.iter().map(|r| r.size).sum();
    for (kind, qty) in [
        (usage::ENCODE_SOURCE_MINUTES, minutes),
        (usage::ENCODE_RENDITION_MINUTES, minutes * video_renditions as f64),
        (usage::STORAGE_BYTES_WRITTEN, written as f64),
    ] {
        usage::record(&mut tx, t, kind, qty, Some(l.asset.id), Some(l.rev.id), None)
            .await
            .map_err(retry)?;
    }
    jobs::finish(&mut tx, t, job_row.id, JobState::Succeeded, Some(&detail), None)
        .await
        .map_err(retry)?;
    tx.commit().await.map_err(retry)?;
    tracing::info!(revision = %l.rev.id, encode_s, "fast-start committed");
    Ok(StageOutcome {
        state: RevisionState::FastStartReady.as_str().into(),
        generation: 1,
        renditions: ids,
    })
}

/// One chunk's output: per rung, the init segment and the kept segments.
struct ChunkOut {
    rungs: Vec<(String, Bytes, Track, Vec<Segment>)>,
    encode_s: f64,
}

type Track = tessera_packager::mp4::TrackInfo;

struct ChunkEnv {
    ffmpeg: String,
    src: Source,
    grid: Grid,
    frame_duration: u64,
    frames_per_segment: u64,
    outputs: Vec<(String, u32, u32, u32)>,
    x: X264Settings,
    scratch: PathBuf,
    timeout: Duration,
    last_index: u64,
}

async fn encode_chunk(env: Arc<ChunkEnv>, c: plan::ChunkSpec, attempt: u32) -> Result<ChunkOut, StepError> {
    let dir = env.scratch.join(format!("c{:05}-a{attempt}", c.index));
    std::fs::create_dir_all(&dir).map_err(retry)?;
    let _cleanup = Scratch(dir.clone());
    let outs: Vec<VideoOut> = env
        .outputs
        .iter()
        .map(|(id, w, h, cap)| VideoOut {
            width: *w,
            height: *h,
            cap_kbps: *cap,
            path: dir.join(format!("{id}.mp4")).to_string_lossy().into_owned(),
        })
        .collect();
    let started = Instant::now();
    let args = cmd::ladder_chunk_args(&env.src, &env.grid, c.encode_start(), c.encode_frames(), &outs, &env.x);
    run_ffmpeg(&env.ffmpeg, &args, &dir, env.timeout).await.map_err(retry)?;
    let encode_s = started.elapsed().as_secs_f64();
    let keep = if c.index == env.last_index { Keep::ToEnd } else { Keep::Frames(c.frames) };
    let mut rungs = vec![];
    for ((id, ..), o) in env.outputs.iter().zip(&outs) {
        let f = Fmp4::parse(Bytes::from(std::fs::read(&o.path).map_err(retry)?)).map_err(retry)?;
        let cut = cut_video(&f, c.warmup_frames, keep, c.first_frame, env.frames_per_segment, env.frame_duration)
            .map_err(|e| retry(format!("chunk {}: {id}: {e}", c.index)))?;
        rungs.push((id.clone(), Bytes::from(f.init.to_vec()), f.track.clone(), cut.segments));
    }
    Ok(ChunkOut { rungs, encode_s })
}

/// Run chunk encodes with bounded parallelism and speculative re-dispatch of
/// stragglers (spec: "a chunk running past 2× the median chunk time is
/// re-dispatched to a second worker; the first to finish wins"). `on_done` runs
/// for the winner of each chunk, in completion order.
async fn run_chunks<F, Fut, T>(
    env: Arc<ChunkEnv>,
    chunks: Vec<plan::ChunkSpec>,
    parallelism: usize,
    factor: f64,
    on_done: F,
) -> Result<(Vec<T>, u32), StepError>
where
    F: Fn(plan::ChunkSpec, ChunkOut) -> Fut,
    Fut: std::future::Future<Output = Result<T, StepError>>,
{
    let mut results = vec![];
    let mut set = tokio::task::JoinSet::new();
    let mut pending: std::collections::VecDeque<plan::ChunkSpec> = chunks.iter().copied().collect();
    // chunk index -> (start of first attempt, attempts running, abort handles)
    let mut running: HashMap<u64, (Instant, Vec<tokio::task::AbortHandle>)> = HashMap::new();
    let mut done: HashMap<u64, bool> = HashMap::new();
    let mut durations: Vec<f64> = vec![];
    let mut speculative = 0u32;
    let mut failures: HashMap<u64, u32> = HashMap::new();
    let by_index: HashMap<u64, plan::ChunkSpec> = chunks.iter().map(|c| (c.index, *c)).collect();
    let spawn = |set: &mut tokio::task::JoinSet<(u64, Result<ChunkOut, StepError>)>, c: plan::ChunkSpec, attempt: u32| {
        let env = env.clone();
        set.spawn(async move { (c.index, encode_chunk(env, c, attempt).await) })
    };
    loop {
        while running.len() < parallelism.max(1) {
            let Some(c) = pending.pop_front() else { break };
            let h = spawn(&mut set, c, 0);
            running.insert(c.index, (Instant::now(), vec![h]));
        }
        if running.is_empty() {
            break;
        }
        let next = tokio::time::timeout(Duration::from_millis(500), set.join_next()).await;
        match next {
            Ok(Some(Ok((index, result)))) => {
                if done.contains_key(&index) {
                    continue; // the losing attempt of a raced chunk
                }
                match result {
                    Ok(out) => {
                        if let Some((_, handles)) = running.remove(&index) {
                            for h in handles {
                                h.abort();
                            }
                        }
                        done.insert(index, true);
                        durations.push(out.encode_s);
                        results.push(on_done(by_index[&index], out).await?);
                    }
                    Err(e) => {
                        let n = failures.entry(index).or_default();
                        *n += 1;
                        let still = running.get_mut(&index).map(|(_, h)| {
                            h.retain(|a| !a.is_finished());
                            h.len()
                        });
                        if still.unwrap_or(0) > 0 {
                            continue; // the other attempt may still win
                        }
                        running.remove(&index);
                        if *n >= 3 {
                            set.abort_all();
                            return Err(e);
                        }
                        tracing::warn!(chunk = index, error = %e, "chunk failed; retrying");
                        pending.push_front(by_index[&index]);
                    }
                }
            }
            Ok(Some(Err(join))) if join.is_cancelled() => {}
            Ok(Some(Err(join))) => return Err(retry(format!("chunk task panicked: {join}"))),
            Ok(None) => {}
            Err(_) => {}
        }
        // Stragglers: a single-attempt chunk running past factor x median.
        if durations.len() >= 3 {
            let mut d = durations.clone();
            d.sort_by(f64::total_cmp);
            let median = d[d.len() / 2];
            let slow: Vec<u64> = running
                .iter()
                .filter(|(_, (start, h))| h.len() == 1 && start.elapsed().as_secs_f64() > factor * median)
                .map(|(i, _)| *i)
                .collect();
            for i in slow {
                tracing::info!(chunk = i, median_s = median, "straggler: re-dispatching");
                let h = spawn(&mut set, by_index[&i], 1);
                running.get_mut(&i).unwrap().1.push(h);
                speculative += 1;
            }
        }
    }
    Ok((results, speculative))
}

/// Step 3: the chunked ladder. Commits generation 2 and moves the revision to
/// `committed`; supersedes the asset's previous revision.
pub async fn encode_ladder(
    deps: &Deps,
    job: &AssetJob,
    workflow_id: Option<&str>,
) -> Result<StageOutcome, StepError> {
    let t = job.tenant_id;
    let l = load_job(deps, job).await?;
    match l.rev.state() {
        Some(RevisionState::FastStartReady | RevisionState::Encoding) => {}
        Some(RevisionState::Committed) => {
            return Ok(StageOutcome {
                state: l.rev.state.clone(),
                generation: l.rev.commit_generation as u64,
                renditions: l.rev.rungs_materialized.clone(),
            });
        }
        other => {
            return Err(StepError::Fatal {
                code: "revision.invalid_state".into(),
                detail: format!("ladder cannot run in state {other:?}"),
            });
        }
    }
    let info: MediaInfo = l
        .asset
        .metadata
        .as_ref()
        .and_then(|m| serde_json::from_value(m.0.clone()).ok())
        .ok_or_else(|| retry("no probe metadata"))?;
    let prefix = l.revision_prefix();
    let gen1: Index = l
        .conn
        .read_all(&format!("{prefix}/{}", manifest::INDEX))
        .await
        .map_err(retry)
        .and_then(|b| serde_json::from_slice(&b).map_err(retry))?;
    let requested: Vec<String> = serde_json::from_value(l.rev.ladder_spec.0["rungs"].clone()).unwrap_or_default();

    let mut tx = deps.db.tenant_tx(t).await.map_err(retry)?;
    revisions::transition(&mut tx, t, l.rev.id, RevisionState::Encoding, None)
        .await
        .map_err(retry)?;
    tx.commit().await.map_err(retry)?;

    let started = Instant::now();
    let (grid, frame_duration) = grid_for(&info, &deps.media.plan);
    let frames_per_segment = grid.gop_frames * deps.media.plan.gops_per_segment;
    let mut outputs = vec![];
    if let Some(v) = &info.video {
        for rung in &requested {
            if rung == FAST_START_RUNG {
                continue;
            }
            let Some(r) = ladder::by_name(rung) else { continue };
            if let Some((w, h)) = ladder::output_size(&r, v.display_width, v.display_height) {
                outputs.push((rung.clone(), w, h, r.video_cap_kbps));
            }
        }
    }
    let fast = gen1.renditions.iter().find(|r| r.id == FAST_START_RUNG);
    let total_frames: u64 = fast
        .map(|r| r.segments.iter().map(|s| s.d / frame_duration).sum())
        .unwrap_or(0);

    let mut new_renditions: BTreeMap<String, (Bytes, Track, Vec<SegmentRef>)> = BTreeMap::new();
    let mut records: Vec<ObjectRecord> = vec![];
    let mut speculative = 0;
    let mut chunk_count = 0;
    if !outputs.is_empty() && total_frames > 0 {
        let chunk_plan = plan::plan(total_frames, grid.fps, &deps.media.plan);
        chunk_count = chunk_plan.chunks.len();
        let scratch = Scratch::new(&deps.media.scratch_dir, &format!("ladder-{}", l.rev.id))?;
        let proxy = RangeProxy::start(l.conn.clone(), &l.asset.source_path, deps.proxy.clone(), 0)
            .await
            .map_err(retry)?;
        let env = Arc::new(ChunkEnv {
            ffmpeg: deps.media.ffmpeg.clone(),
            src: source_for(&proxy, deps, &info),
            grid,
            frame_duration,
            frames_per_segment,
            outputs: outputs.clone(),
            x: x264(&deps.media.ladder_preset, deps.media.crf),
            scratch: scratch.0.clone(),
            timeout: Duration::from_secs_f64((deps.media.plan.segments_per_chunk as f64 * 4.0 * 20.0).max(600.0)),
            last_index: chunk_plan.chunks.last().map(|c| c.index).unwrap_or(0),
        });
        let conn = l.conn.clone();
        let rev_id = l.rev.id;
        let worker = deps.worker_id.clone();
        let db = deps.db.clone();
        let wf = workflow_id.map(str::to_string);
        let prefix_c = prefix.clone();
        let result = run_chunks(
            env,
            chunk_plan.chunks.clone(),
            deps.media.chunk_parallelism,
            deps.media.straggler_factor,
            |c, out| {
                let (conn, prefix, db, worker, wf) =
                    (conn.clone(), prefix_c.clone(), db.clone(), worker.clone(), wf.clone());
                async move {
                    let mut files = vec![];
                    let mut per_rung = vec![];
                    for (id, init, track, segs) in out.rungs {
                        let mut refs = vec![];
                        for s in segs {
                            let path = segment_path(&id, s.number);
                            refs.push(SegmentRef {
                                n: s.number,
                                path: path.clone(),
                                t: s.start,
                                d: s.duration,
                                size: s.bytes.len() as u64,
                                sha256: sha256_hex(&s.bytes),
                                offset: None,
                            });
                            files.push((path, Bytes::from(s.bytes)));
                        }
                        per_rung.push((id, init, track, refs));
                    }
                    let recs = upload(&conn, &prefix, files).await?;
                    // Job row per chunk: the job timeline shows the ladder's progress.
                    let mut tx = db.tenant_tx(t).await.map_err(retry)?;
                    let j = jobs::start(&mut tx, t, rev_id, JobKind::EncodeChunk, c.index as u32, &worker, wf.as_deref())
                        .await
                        .map_err(retry)?;
                    jobs::finish(
                        &mut tx,
                        t,
                        j.id,
                        JobState::Succeeded,
                        Some(&json!({"chunk": c.index, "frames": c.frames, "encode_s": out.encode_s})),
                        None,
                    )
                    .await
                    .map_err(retry)?;
                    tx.commit().await.map_err(retry)?;
                    Ok((recs, per_rung))
                }
            },
        )
        .await;
        proxy.shutdown().await;
        let (chunk_results, spec) = result?;
        speculative = spec;
        for (recs, per_rung) in chunk_results {
            records.extend(recs);
            for (id, init, track, refs) in per_rung {
                let entry = new_renditions
                    .entry(id.clone())
                    .or_insert_with(|| (init.clone(), track, vec![]));
                if entry.0 != init {
                    return Err(retry(format!("{id}: init segment differs between chunks")));
                }
                entry.2.extend(refs);
            }
        }
    }

    // Assemble every rendition: generation 1's plus the new rungs.
    let mut renditions: Vec<Rendition> = gen1.renditions.clone();
    let mut init_files = vec![];
    for (id, (init, track, mut segs)) in new_renditions {
        segs.sort_by_key(|s| s.n);
        init_files.push((init_path(&id), init.clone()));
        let group = if id == "240p" && gen1.renditions.iter().any(|r| r.id == AUDIO_LOW.0) {
            Some(manifest::audio_group_id(AUDIO_LOW.0))
        } else {
            gen1.renditions
                .iter()
                .find(|r| r.id == AUDIO_MAIN.0)
                .map(|r| manifest::audio_group_id(&r.id))
        };
        renditions.retain(|r| r.id != id);
        renditions.push(Rendition {
            id: id.clone(),
            track,
            frame_rate: Some((grid.fps.num, grid.fps.den)),
            audio_group: group,
            init: ObjectRef {
                path: init_path(&id),
                size: init.len() as u64,
                sha256: sha256_hex(&init),
            },
            segments: segs,
        });
    }
    // The 64k audio track only exists for 240p; drop it if 240p was not made.
    if !renditions.iter().any(|r| r.id == "240p") {
        renditions.retain(|r| r.id != AUDIO_LOW.0);
    }
    records.extend(upload(&l.conn, &prefix, init_files).await?);
    let (mfiles, index) = manifests(job.asset_id, job.revision_id, &renditions);
    let index_sha = sha256_hex(&serde_json::to_vec_pretty(&index).expect("index serializes"));
    records.extend(upload(&l.conn, &prefix, mfiles).await?);

    let gen1_body = match commit::read_commit(&l.conn, &prefix).await.map_err(retry)? {
        commit::CommitRead::Committed(b) => b,
        other => return Err(retry(format!("generation 1 not readable: {other:?}"))),
    };
    let source_version = l.asset.source_version.as_ref().map(|v| v.0.clone()).unwrap_or(Value::Null);
    let body = commit_body(
        2,
        RevisionState::Committed,
        job,
        &l.asset.source_path,
        &source_version,
        &index,
        &index_sha,
        &gen1_body["thumbnails"],
        gen1_body["objects"].as_u64().unwrap_or(0) as usize + records.len(),
    );
    commit::commit_generation(&l.conn, &prefix, &records, &body, 2)
        .await
        .map_err(commit_err)?;
    let checksum = sha256_hex(&commit::seal(&body));

    let encode_s = started.elapsed().as_secs_f64();
    let mut video: Vec<&Rendition> = renditions
        .iter()
        .filter(|r| r.track.kind == tessera_packager::mp4::TrackKind::Video)
        .collect();
    video.sort_by_key(|r| (r.track.height, r.track.width));
    let rungs: Vec<String> = video.iter().map(|r| r.id.clone()).collect();
    let mut tx = deps.db.tenant_tx(t).await.map_err(retry)?;
    revisions::transition(&mut tx, t, l.rev.id, RevisionState::Committed, None)
        .await
        .map_err(retry)?;
    revisions::record_commit(&mut tx, t, l.rev.id, 2, &checksum, &rungs)
        .await
        .map_err(retry)?;
    let written: u64 = records.iter().map(|r| r.size).sum();
    for (kind, qty) in [
        (usage::ENCODE_RENDITION_MINUTES, info.duration_s / 60.0 * outputs.len() as f64),
        (usage::STORAGE_BYTES_WRITTEN, written as f64),
    ] {
        usage::record(&mut tx, t, kind, qty, Some(l.asset.id), Some(l.rev.id), None)
            .await
            .map_err(retry)?;
    }
    // The asset now plays this revision; the one it replaces is superseded.
    if let Some(prev) = l.asset.current_revision_id.filter(|p| *p != l.rev.id) {
        revisions::transition(&mut tx, t, prev, RevisionState::Superseded, None)
            .await
            .map_err(retry)?;
        assets::set_current_revision(&mut tx, t, l.asset.id, l.rev.id)
            .await
            .map_err(retry)?;
    }
    let ladder_job = jobs::start(&mut tx, t, l.rev.id, JobKind::Package, 0, &deps.worker_id, workflow_id)
        .await
        .map_err(retry)?;
    jobs::finish(
        &mut tx,
        t,
        ladder_job.id,
        JobState::Succeeded,
        Some(&json!({
            "chunks": chunk_count,
            "speculative_attempts": speculative,
            "rungs": rungs,
            "elapsed_s": encode_s,
            "realtime_factor": if encode_s > 0.0 { info.duration_s / encode_s } else { 0.0 },
        })),
        None,
    )
    .await
    .map_err(retry)?;
    tx.commit().await.map_err(retry)?;
    tracing::info!(revision = %l.rev.id, chunks = chunk_count, encode_s, "ladder committed");
    Ok(StageOutcome {
        state: RevisionState::Committed.as_str().into(),
        generation: 2,
        renditions: rungs,
    })
}
