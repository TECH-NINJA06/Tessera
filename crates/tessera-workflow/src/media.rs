//! Encoding steps: fast-start (week 7) and the chunked ladder (week 8).

use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use serde_json::{Value, json};
use tessera_connector::Connection;
use tessera_connector::commit::{self, CommitError};
use tessera_connector::verify::{ObjectRecord, sha256_hex, write_recorded};
use tessera_core::{JobKind, JobState, RevisionState, StoragePolicy};
use tessera_db::revisions::{self, Transition};
use tessera_db::{assets, demand, jobs, usage};
use tessera_encode::asr::AsrConfig;
use tessera_encode::encoders::{self, Encoders, VideoEncoder};
use tessera_encode::ffmpeg::X264Settings;
use tessera_encode::job::{self as cmd, AudioOut, Grid, Source, Thumbs, VideoOut};
use tessera_encode::ladder;
use tessera_encode::pertitle::{self, ProbeTarget};
use tessera_encode::plan::{self, PlanParams, Rational};
use tessera_encode::probe::MediaInfo;
use tessera_encode::run::run_ffmpeg;
use tessera_packager::manifest::{
    self, Caption, Index, ObjectRef, Rendition, SegmentRef, caption_path, init_path, segment_path,
};
use tessera_packager::mp4::Fmp4;
use tessera_packager::segment::{Keep, Segment, cut_audio, cut_video, video_timescale};
use tessera_rangeproxy::RangeProxy;
use uuid::Uuid;

use crate::steps::{AssetJob, Deps, Loaded, RungJob, StepError, fatal, load_job, retry};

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
    /// Speech-recognition captions for assets that opt in (`TESSERA_ASR_CMD`).
    pub asr: Option<AsrConfig>,
    /// AI index models (`TESSERA_AI_*`; Phase 4).
    pub ai: tessera_index::Backends,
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
            asr: AsrConfig::from_env(),
            ai: tessera_index::Backends::from_env(),
        }
    }
}

pub const FAST_START_RUNG: &str = "360p";
const AUDIO_MAIN: (&str, u32) = ("audio_128k", 128);
const AUDIO_LOW: (&str, u32) = ("audio_64k", 64);
const MAX_AUDIO_TRACKS: usize = 8;
const MAX_CAPTION_TRACKS: usize = 16;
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
        hdr_transfer: info.video.as_ref().and_then(|v| match v.hdr {
            Some(tessera_encode::probe::Hdr::Pq) => Some("smpte2084".into()),
            Some(tessera_encode::probe::Hdr::Hlg) => Some("arib-std-b67".into()),
            None => None,
        }),
    }
}

/// How segments are stored (spec: "Folder layout in customer storage").
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Layout {
    /// Tier A: one object per segment.
    Segments,
    /// Tier B/C: one file per chunk of this many segments, byte-range addressed.
    Chunks(u32),
}

impl Layout {
    pub fn for_connection(deps: &Deps, conn: &Connection) -> Layout {
        if conn.read_once() {
            Layout::Chunks(deps.media.plan.segments_per_chunk.max(1) as u32)
        } else {
            Layout::Segments
        }
    }
}

/// Segment refs and the files that hold them.
fn pack(id: &str, segments: Vec<Segment>, layout: Layout) -> (Vec<SegmentRef>, Vec<(String, Bytes)>) {
    let mut refs = vec![];
    let mut files: Vec<(String, Vec<u8>)> = vec![];
    for s in segments {
        let (path, offset) = match layout {
            Layout::Segments => (segment_path(id, s.number), None),
            Layout::Chunks(per) => {
                let path = manifest::chunk_path(id, (s.number.max(1) - 1) / per + 1);
                if files.last().is_none_or(|(p, _)| *p != path) {
                    files.push((path.clone(), vec![]));
                }
                (path, Some(files.last().unwrap().1.len() as u64))
            }
        };
        refs.push(SegmentRef {
            n: s.number,
            path: path.clone(),
            t: s.start,
            d: s.duration,
            size: s.bytes.len() as u64,
            sha256: sha256_hex(&s.bytes),
            offset,
        });
        match layout {
            Layout::Segments => files.push((path, s.bytes)),
            Layout::Chunks(_) => files.last_mut().unwrap().1.extend_from_slice(&s.bytes),
        }
    }
    (refs, files.into_iter().map(|(p, b)| (p, Bytes::from(b))).collect())
}

#[allow(clippy::too_many_arguments)]
fn rendition_from(
    id: &str,
    fmp4: &Fmp4,
    segments: &[Segment],
    frame_rate: Option<(u64, u64)>,
    audio_group: Option<String>,
    language: Option<String>,
    default_track: bool,
    layout: Layout,
    drm: Option<&crate::drm::RevisionDrm>,
) -> Result<(Rendition, Vec<(String, Bytes)>), StepError> {
    // DRM: init and segments are encrypted before anything is written.
    let (init, segments) = match drm {
        Some(d) => d.track(&fmp4.init, segments.to_vec())?,
        None => (Bytes::from(fmp4.init.to_vec()), segments.to_vec()),
    };
    let (refs, seg_files) = pack(id, segments, layout);
    let mut files = vec![(init_path(id), init.clone())];
    files.extend(seg_files);
    let r = Rendition {
        id: id.into(),
        track: fmp4.track.clone(),
        frame_rate,
        audio_group,
        language,
        default_track,
        init: ObjectRef {
            path: init_path(id),
            size: init.len() as u64,
            sha256: sha256_hex(&init),
        },
        segments: refs,
        protection: drm.map(|d| d.protection.clone()),
    };
    Ok((r, files))
}

/// Write `files` under `prefix` (recorded for the commit verifier), and to the
/// mirror (D3) when the revision has one.
pub(crate) async fn upload(
    conn: &Connection,
    prefix: &str,
    files: Vec<(String, Bytes)>,
    mirror: Option<&crate::steps::Mirror>,
) -> Result<Vec<ObjectRecord>, StepError> {
    if let Some(m) = mirror {
        let copies = files.iter().map(|(rel, data)| {
            let path = format!("{}/{rel}", m.prefix);
            async move { m.conn.write(&path, data.clone()).await }
        });
        for r in futures::future::join_all(copies).await {
            r.map_err(retry)?;
        }
    }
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
fn manifests(
    asset: Uuid,
    revision: Uuid,
    renditions: &[Rendition],
    captions: &[Caption],
) -> (Vec<(String, Bytes)>, Index) {
    let duration = renditions.iter().map(Rendition::duration_s).fold(0.0, f64::max);
    let index = Index {
        version: 1,
        asset_id: asset.to_string(),
        revision_id: revision.to_string(),
        duration_s: duration,
        renditions: renditions.to_vec(),
        captions: captions.to_vec(),
    };
    let mut files: Vec<(String, Bytes)> = renditions
        .iter()
        .map(|r| (manifest::media_playlist_path(&r.id), Bytes::from(manifest::media_playlist(r))))
        .collect();
    for c in captions {
        files.push((
            manifest::media_playlist_path(&c.id),
            Bytes::from(manifest::subtitle_playlist(c, duration)),
        ));
    }
    files.push((
        manifest::DASH_MANIFEST.into(),
        Bytes::from(manifest::dash_manifest(renditions, captions)),
    ));
    files.push((
        manifest::INDEX.into(),
        Bytes::from(serde_json::to_vec_pretty(&index).expect("index serializes")),
    ));
    files.push((
        manifest::MASTER_PLAYLIST.into(),
        Bytes::from(manifest::master_playlist(renditions, captions)),
    ));
    (files, index)
}

/// The sealed commit body. `recovery` carries what D0 needs to rebuild the asset and revision from storage alone
/// (spec P2: "Tessera's database can be rebuilt from the customer's folders"; [`crate::recovery`]).
fn commit_body(
    generation: u64,
    state: RevisionState,
    l: &Loaded,
    index: &Index,
    index_sha: &str,
    thumbnails: &Value,
    objects: usize,
) -> Value {
    let source_version = l.asset.source_version.as_ref().map(|v| v.0.clone()).unwrap_or(Value::Null);
    json!({
        "generation": generation,
        "state": state.as_str(),
        "asset_id": l.asset.id,
        "revision_id": l.rev.id,
        "source": {"path": l.asset.source_path, "version": source_version},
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
        "recovery": crate::recovery::record(l),
    })
}

/// The commit record, also in the mirror (written after the drive's commit, so D3 never claims a generation the drive
/// does not have); then the D3 accounting and (Tier C) the write-back ([`crate::d3::after_commit`]).
async fn mirror_commit(deps: &Deps, l: &Loaded, body: &Value) -> Result<(), StepError> {
    if let Some(m) = &l.mirror {
        m.conn
            .write(&format!("{}/{}", m.prefix, commit::COMMIT_FILE), commit::seal(body))
            .await
            .map_err(retry)?;
    }
    crate::d3::after_commit(deps, l, body["generation"].as_u64().unwrap_or(0)).await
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

    let done = match l.vpc {
        Some(_) => crate::vpc::fast_start(deps, job, &l, &info, &rungs).await,
        None => fast_start_media(deps, job, &l, &info, &rungs, workflow_id).await,
    };
    let FastStartDone { ids, checksum, detail, video_renditions, written, encode_s } = match done {
        Ok(d) => d,
        Err(StepError::Fatal { code, detail }) => return Err(fatal(deps, job, &code, detail).await),
        Err(e) => return Err(e),
    };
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
    tessera_db::webhooks::emit(
        &mut tx,
        t,
        tessera_db::webhooks::ASSET_FAST_START_READY,
        json!({"asset_id": l.asset.id, "revision_id": l.rev.id, "generation": 1, "renditions": ids}),
    )
    .await
    .map_err(retry)?;
    // Metered in the same transaction as the state change: exactly once per step.
    let minutes = info.duration_s / 60.0;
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
    crate::slo::encoded("fast_start", info.duration_s, encode_s);
    crate::slo::fast_start_ready(l.conn.tier(), info.duration_s, crate::slo::since(l.rev.created_at));
    tracing::info!(revision = %l.rev.id, encode_s, "fast-start committed");
    Ok(StageOutcome {
        state: RevisionState::FastStartReady.as_str().into(),
        generation: 1,
        renditions: ids,
    })
}

/// What fast-start's media part produced (generation 1 committed in storage).
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct FastStartDone {
    pub ids: Vec<String>,
    pub checksum: String,
    pub detail: Value,
    pub video_renditions: usize,
    pub written: u64,
    pub encode_s: f64,
}

/// A step's failure for the caller to record in D0 (media parts run without D0 on VPC workers).
fn fatal_now(code: &str, detail: String) -> StepError {
    StepError::Fatal { code: code.into(), detail }
}

/// Fast-start's media part: encode, package, upload and commit generation 1. No D0 access.
pub async fn fast_start_media(
    deps: &Deps,
    job: &AssetJob,
    l: &Loaded,
    info: &MediaInfo,
    rungs: &[String],
    workflow_id: Option<&str>,
) -> Result<FastStartDone, StepError> {
    let t = job.tenant_id;
    let started = Instant::now();
    let scratch = Scratch::new(&deps.media.scratch_dir, &format!("fs-{}", l.rev.id))?;
    let path = |name: &str| scratch.0.join(name).to_string_lossy().into_owned();
    let (grid, frame_duration) = grid_for(info, &deps.media.plan);
    let video_out = info.video.as_ref().and_then(|v| {
        rung_size(FAST_START_RUNG, v.display_width, v.display_height).map(|(w, h)| VideoOut {
            width: w,
            height: h,
            cap_kbps: ladder::by_name(FAST_START_RUNG).map(|r| r.video_cap_kbps).unwrap_or(800),
            path: path("v_360p.mp4"),
            encoder: VideoEncoder::X264,
            hdr: None,
        })
    });
    // EC-M07: every audio track (up to MAX_AUDIO_TRACKS) becomes an alternate
    // rendition at 128 kbps; the default track also gets the 64 kbps one for 240p.
    let default_audio = info
        .audio
        .iter()
        .position(|a| a.default)
        .unwrap_or(0);
    let mut audio_outs: Vec<(String, AudioOut, Option<String>, bool)> = vec![];
    for (i, a) in info.audio.iter().enumerate().take(MAX_AUDIO_TRACKS) {
        let offset = info.video.as_ref().map(|v| a.start_s - v.start_s).unwrap_or(0.0);
        let is_default = i == default_audio;
        let mut wanted = vec![if is_default {
            (AUDIO_MAIN.0.to_string(), AUDIO_MAIN.1)
        } else {
            (format!("{}_s{}", AUDIO_MAIN.0, a.index), AUDIO_MAIN.1)
        }];
        // The 64 kbps track pairs with 240p, so it is made when 240p is made at ingest.
        let policy = policy_of(&l.asset);
        if is_default && rungs.iter().any(|r| r == "240p") && policy.ingests("240p") && info.video.is_some() {
            wanted.push((AUDIO_LOW.0.to_string(), AUDIO_LOW.1));
        }
        for (id, kbps) in wanted {
            audio_outs.push((
                id.clone(),
                AudioOut {
                    stream_index: a.index,
                    bitrate_kbps: kbps,
                    channels: a.channels.clamp(1, 2),
                    offset_s: offset,
                    path: path(&format!("{id}.mp4")),
                },
                a.language.clone(),
                is_default,
            ));
        }
    }
    // EC-M08: text subtitle tracks become WebVTT captions.
    let video_start = info.video.as_ref().map(|v| v.start_s).unwrap_or(0.0);
    let caption_outs: Vec<(Caption, cmd::CaptionOut)> = info
        .subtitles
        .iter()
        .filter(|s| cmd::TEXT_SUBTITLE_CODECS.contains(&s.codec.as_str()))
        .take(MAX_CAPTION_TRACKS)
        .enumerate()
        .map(|(i, sub)| {
            let id = match &sub.language {
                Some(l) if l.chars().all(|c| c.is_ascii_alphanumeric() || c == '-') => format!("cc_{l}_{}", sub.index),
                _ => format!("cc_{}", sub.index),
            };
            let caption = Caption {
                id: id.clone(),
                language: sub.language.clone(),
                label: sub.language.clone().unwrap_or_else(|| format!("Captions {}", i + 1)),
                default: false,
                file: ObjectRef { path: caption_path(&id), size: 0, sha256: String::new() },
                auto_generated: false,
            };
            let out = cmd::CaptionOut {
                stream_index: sub.index,
                offset_s: video_start,
                path: path(&format!("{id}.vtt")),
            };
            (caption, out)
        })
        .collect();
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

    let (src_conn, src_path) = crate::d1::source(deps, t, l.rev.id, &l.conn, &l.asset.source_path, workflow_id).await?;
    let proxy = RangeProxy::start(src_conn, &src_path, deps.proxy.clone(), 0)
        .await
        .map_err(retry)?;
    let src = source_for(&proxy, deps, info);
    let audio_only: Vec<AudioOut> = audio_outs.iter().map(|(_, o, ..)| o.clone()).collect();
    let caption_only: Vec<cmd::CaptionOut> = caption_outs.iter().map(|(_, o)| o.clone()).collect();
    let args = cmd::fast_start_args(
        &src,
        &grid,
        video_out.as_ref(),
        &audio_only,
        &caption_only,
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
                fatal_now("media.decode_failed", stderr)
            }
            other => retry(other),
        });
    }
    let encode_s = started.elapsed().as_secs_f64();
    let drm = crate::drm::load(deps, l).await?;

    // Package.
    let mut warnings: Vec<String> = vec![];
    let mut renditions = vec![];
    let mut files: Vec<(String, Bytes)> = vec![];
    let mut frames = 0u64;
    if let Some(v) = &video_out {
        let f = Fmp4::parse(Bytes::from(std::fs::read(&v.path).map_err(retry)?)).map_err(retry)?;
        let frames_per_segment = grid.gop_frames * deps.media.plan.gops_per_segment;
        let cut = cut_video(&f, 0, Keep::ToEnd, 0, frames_per_segment, frame_duration).map_err(retry)?;
        frames = cut.kept_frames;
        // EC-M06: a corrupt or truncated source plays up to its last decodable frame
        // if over 90% of it decoded; otherwise it fails with a reason.
        let expected = (info.duration_s * grid.fps.as_f64()).round().max(1.0);
        let decoded = frames as f64 / expected;
        if decoded < 0.9 {
            return Err(fatal_now("media.truncated",
                format!(
                    "only {:.0}% of the source decoded ({frames} of {expected} frames); it is corrupt or truncated",
                    decoded * 100.0
                ),
            ));
        }
        if decoded < 0.995 {
            warnings.push(format!("decoded {:.1}% of the source: encoded up to the last decodable frame", decoded * 100.0));
        }
        let group = audio_outs.first().map(|(id, ..)| manifest::audio_group_id(id));
        let (r, fl) = rendition_from(
            FAST_START_RUNG,
            &f,
            &cut.segments,
            Some((grid.fps.num, grid.fps.den)),
            group,
            None,
            false,
            Layout::for_connection(deps, &l.conn),
            drm.as_deref(),
        )?;
        renditions.push(r);
        files.extend(fl);
    }
    for (id, o, language, is_default) in &audio_outs {
        let f = Fmp4::parse(Bytes::from(std::fs::read(&o.path).map_err(retry)?)).map_err(retry)?;
        let segs = cut_audio(&f).map_err(retry)?;
        let (r, fl) = rendition_from(id, &f, &segs, None, None, language.clone(), *is_default, Layout::for_connection(deps, &l.conn), drm.as_deref())?;
        renditions.push(r);
        files.extend(fl);
    }
    let mut captions = vec![];
    for (mut c, o) in caption_outs {
        match std::fs::read(&o.path) {
            Ok(b) if b.starts_with(b"WEBVTT") || b.starts_with("\u{feff}WEBVTT".as_bytes()) => {
                c.file.size = b.len() as u64;
                c.file.sha256 = sha256_hex(&b);
                files.push((c.file.path.clone(), Bytes::from(b)));
                captions.push(c);
            }
            _ => warnings.push(format!("subtitle stream {} could not be converted to WebVTT", o.stream_index)),
        }
    }
    if renditions.is_empty() {
        return Err(fatal_now("media.no_output", "nothing to encode".into()));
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
    let mut records = upload(&l.conn, &prefix, files, l.mirror.as_ref()).await?;
    let (mfiles, index) = manifests(job.asset_id, job.revision_id, &renditions, &captions);
    let index_sha = sha256_hex(&serde_json::to_vec_pretty(&index).expect("index serializes"));
    let bytes_out: u64 = records.iter().map(|r| r.size).sum::<u64>();
    records.extend(upload(&l.conn, &prefix, mfiles, l.mirror.as_ref()).await?);
    let body = commit_body(
        1,
        RevisionState::FastStartReady,
        l,
        &index,
        &index_sha,
        &thumbnails,
        records.len(),
    );
    commit::commit_generation(&l.conn, &prefix, &records, &body, 1)
        .await
        .map_err(commit_err)?;
    mirror_commit(deps, l, &body).await?;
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
        "captions": captions.iter().map(|c| c.id.clone()).collect::<Vec<_>>(),
        "warnings": warnings,
        "elapsed_ms": started.elapsed().as_millis() as u64,
    });
    let video_renditions = renditions
        .iter()
        .filter(|r| r.track.kind == tessera_packager::mp4::TrackKind::Video)
        .count()
        .max(1);
    let written: u64 = records.iter().map(|r| r.size).sum();
    Ok(FastStartDone { ids, checksum, detail, video_renditions, written, encode_s })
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
    /// Phase 4: the revision's per-title plan (CRF offsets per rung).
    plan: Option<pertitle::Plan>,
    encoders: Encoders,
    /// The source's HDR signal, for the HDR rungs among `outputs`.
    hdr: Option<tessera_encode::hdr::HdrSignal>,
    scratch: PathBuf,
    timeout: Duration,
    last_index: u64,
    /// Phase 5: the revision's content key (segments are encrypted in the chunk).
    drm: Option<Arc<crate::drm::RevisionDrm>>,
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
            encoder: env.encoders.for_codec(ladder::codec_of(id)).unwrap_or_default(),
            hdr: env.hdr.clone().filter(|_| tessera_encode::hdr::is_hdr_rung(id)),
        })
        .collect();
    let offsets: Vec<f32> = env.outputs.iter().map(|(id, ..)| env.plan.as_ref().map_or(0.0, |p| p.crf_offset(id))).collect();
    let started = Instant::now();
    let args = cmd::ladder_chunk_args_tuned(&env.src, &env.grid, c.encode_start(), c.encode_frames(), &outs, &env.x, &offsets);
    run_ffmpeg(&env.ffmpeg, &args, &dir, env.timeout).await.map_err(retry)?;
    let encode_s = started.elapsed().as_secs_f64();
    let keep = if c.index == env.last_index { Keep::ToEnd } else { Keep::Frames(c.frames) };
    let mut rungs = vec![];
    for ((id, ..), o) in env.outputs.iter().zip(&outs) {
        let f = Fmp4::parse(Bytes::from(std::fs::read(&o.path).map_err(retry)?)).map_err(retry)?;
        let cut = cut_video(&f, c.warmup_frames, keep, c.first_frame, env.frames_per_segment, env.frame_duration)
            .map_err(|e| retry(format!("chunk {}: {id}: {e}", c.index)))?;
        let init = tessera_packager::mp4::stable_init(&f.init);
        let (init, segments) = match &env.drm {
            Some(d) => d.track(&init, cut.segments)?,
            None => (Bytes::from(init), cut.segments),
        };
        rungs.push((id.clone(), init, f.track.clone(), segments));
    }
    Ok(ChunkOut { rungs, encode_s })
}

/// Run chunk encodes with bounded parallelism and speculative re-dispatch of stragglers (spec: "a chunk running past
/// 2× the median chunk time is re-dispatched to a second worker; the first to finish wins").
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

/// The asset's storage policy (eager if D0 holds something unknown).
fn policy_of(asset: &assets::AssetRow) -> StoragePolicy {
    asset.storage_policy.parse().unwrap_or(StoragePolicy::Eager)
}

/// Encoder outputs `(rung, width, height, cap_kbps)` for the named rungs that fit the
/// source (no upscaling), skipping the fast-start rung, which fast-start makes.
fn rung_outputs<'a>(info: &MediaInfo, rungs: impl IntoIterator<Item = &'a String>) -> Vec<(String, u32, u32, u32)> {
    let Some(v) = &info.video else { return vec![] };
    let mut out = vec![];
    for rung in rungs {
        if rung == FAST_START_RUNG {
            continue;
        }
        let Some(r) = ladder::by_name(rung) else { continue };
        if tessera_encode::hdr::is_hdr_rung(rung) && v.hdr.is_none() {
            continue;
        }
        if let Some((w, h)) = ladder::output_size(&r, v.display_width, v.display_height) {
            out.push((rung.clone(), w, h, r.video_cap_kbps));
        }
    }
    out
}

/// Drop outputs this worker's ffmpeg has no encoder for (an AV1 rung on a build
/// without SVT-AV1 or libaom): the H.264 ladder still plays everywhere.
async fn encodable(deps: &Deps, outputs: Vec<RungOutput>) -> Vec<RungOutput> {
    let enc = encoders::detect(&deps.media.ffmpeg).await;
    outputs
        .into_iter()
        .filter(|(id, ..)| {
            let ok = enc.for_codec(ladder::codec_of(id)).is_some();
            if !ok {
                tracing::warn!(rung = %id, ffmpeg = %deps.media.ffmpeg, "no encoder for this rung's codec: skipped");
            }
            ok
        })
        .collect()
}

/// Rungs `requested` that this source can have but `materialized` lacks: what a
/// lazy or archive revision can still build. Fast-start's rung is always present.
pub fn pending_rungs(info: &MediaInfo, requested: &[String], materialized: &[String]) -> Vec<String> {
    rung_outputs(info, requested.iter().filter(|r| !materialized.contains(r)))
        .into_iter()
        .map(|(id, ..)| id)
        .collect()
}

/// Video rungs of an index, smallest first.
fn video_rungs(renditions: &[Rendition]) -> Vec<String> {
    let mut video: Vec<&Rendition> = renditions
        .iter()
        .filter(|r| r.track.kind == tessera_packager::mp4::TrackKind::Video)
        .collect();
    video.sort_by_key(|r| (r.track.height, r.track.width));
    video.iter().map(|r| r.id.clone()).collect()
}

/// An encoder output: (rung, width, height, video cap kbps).
pub type RungOutput = (String, u32, u32, u32);

/// One rung's share of an encoded chunk.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct ChunkRung {
    pub id: String,
    pub init: Vec<u8>,
    pub track: Track,
    pub segments: Vec<SegmentRef>,
}

/// An encoded chunk whose segments are in storage.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct ChunkResult {
    pub index: u64,
    pub encode_s: f64,
    pub records: Vec<ObjectRecord>,
    pub rungs: Vec<ChunkRung>,
}

/// What a rung job will encode, when it encodes: the workflow fans the chunks out.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct EncodePlan {
    pub outputs: Vec<RungOutput>,
    pub chunks: Vec<plan::ChunkSpec>,
}

/// One chunk of a rung job, for any worker.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct ChunkTask {
    pub job: RungJob,
    pub outputs: Vec<RungOutput>,
    pub chunk: plan::ChunkSpec,
    pub last_index: u64,
}

/// A chunk encoded by [`rung_chunk`]: its [`ChunkResult`] is a small JSON object in
/// the revision folder (Temporal payloads stay small whatever the asset's length).
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct ChunkDone {
    pub index: u64,
    pub path: String,
    pub sha256: String,
    /// The worker that encoded it.
    #[serde(default)]
    pub worker: String,
}

fn chunk_timeout(deps: &Deps) -> Duration {
    Duration::from_secs_f64((deps.media.plan.segments_per_chunk as f64 * 4.0 * 20.0).max(600.0))
}

/// Upload a chunk's segments and describe them.
async fn upload_chunk(
    conn: &Connection,
    prefix: &str,
    index: u64,
    out: ChunkOut,
    layout: Layout,
    mirror: Option<&crate::steps::Mirror>,
) -> Result<ChunkResult, StepError> {
    let mut files = vec![];
    let mut rungs = vec![];
    for (id, init, track, segs) in out.rungs {
        let (refs, fl) = pack(&id, segs, layout);
        files.extend(fl);
        rungs.push(ChunkRung { id, init: init.to_vec(), track, segments: refs });
    }
    let records = upload(conn, prefix, files, mirror).await?;
    Ok(ChunkResult { index, encode_s: out.encode_s, records, rungs })
}

/// Where a rung job's chunk results live until it commits.
fn chunk_result_path(rj: &RungJob, index: u64) -> String {
    format!("work/{}/c{index:05}.json", rj.job_id)
}

async fn read_chunk_result(l: &Loaded, d: &ChunkDone) -> Result<ChunkResult, StepError> {
    let b = l
        .conn
        .read_all(&format!("{}/{}", l.revision_prefix(), d.path))
        .await
        .map_err(retry)?;
    if sha256_hex(&b) != d.sha256 {
        return Err(retry(format!("{}: checksum mismatch", d.path)));
    }
    serde_json::from_slice(&b).map_err(retry)
}

/// A revision's renditions after encoding new rungs on top of a committed index.
struct Layered {
    renditions: Vec<Rendition>,
    index: Index,
    index_sha: String,
    /// Every object written: segments, init segments and manifests.
    records: Vec<ObjectRecord>,
    chunks: usize,
    speculative: u32,
    /// (chunk, encode seconds), for the job detail.
    chunk_times: Vec<(u64, f64)>,
}

/// Encode `outputs` as parallel chunks and lay them over `base` (the revision's committed index): segments and init
/// segments first, then every manifest, so a manifest never names an object that does not exist.
#[allow(clippy::too_many_arguments)]
async fn add_rungs(
    deps: &Deps,
    l: &Loaded,
    info: &MediaInfo,
    base: &Index,
    outputs: Vec<(String, u32, u32, u32)>,
    workflow_id: Option<&str>,
    chunk_rows: bool,
    precomputed: Option<Vec<ChunkDone>>,
) -> Result<Layered, StepError> {
    let t = l.rev.tenant_id;
    let prefix = l.revision_prefix();
    let outputs = if precomputed.is_some() { outputs } else { encodable(deps, outputs).await };
    let drm = crate::drm::load(deps, l).await?;
    let (grid, frame_duration) = grid_for(info, &deps.media.plan);
    let frames_per_segment = grid.gop_frames * deps.media.plan.gops_per_segment;
    // Every policy writes the fast-start rung, so it fixes the frame count.
    let total_frames: u64 = base
        .renditions
        .iter()
        .find(|r| r.id == FAST_START_RUNG)
        .map(|r| r.segments.iter().map(|s| s.d / frame_duration).sum())
        .unwrap_or(0);

    let mut new_renditions: BTreeMap<String, (Bytes, Track, Vec<SegmentRef>)> = BTreeMap::new();
    let mut records: Vec<ObjectRecord> = vec![];
    let mut speculative = 0;
    let mut chunk_count = 0;
    let mut chunk_times = vec![];
    if !outputs.is_empty() && total_frames > 0 {
        let chunk_plan = plan::plan(total_frames, grid.fps, &deps.media.plan);
        chunk_count = chunk_plan.chunks.len();
        let results: Vec<ChunkResult> = match precomputed {
            // Encoded elsewhere (one activity per chunk, across workers).
            Some(done) => {
                let mut v = vec![];
                for d in done {
                    v.push(read_chunk_result(l, &d).await?);
                }
                let mut got: Vec<u64> = v.iter().map(|r| r.index).collect();
                got.sort_unstable();
                let want: Vec<u64> = chunk_plan.chunks.iter().map(|c| c.index).collect();
                if got != want {
                    return Err(retry(format!("chunk results {got:?} do not match the plan {want:?}")));
                }
                v
            }
            None => {
                let scratch = Scratch::new(&deps.media.scratch_dir, &format!("ladder-{}", l.rev.id))?;
                let (src_conn, src_path) =
                    crate::d1::source(deps, t, l.rev.id, &l.conn, &l.asset.source_path, workflow_id).await?;
                let proxy = RangeProxy::start(src_conn, &src_path, deps.proxy.clone(), 0)
                    .await
                    .map_err(retry)?;
                let env = Arc::new(ChunkEnv {
                    ffmpeg: deps.media.ffmpeg.clone(),
                    src: source_for(&proxy, deps, info),
                    grid,
                    frame_duration,
                    frames_per_segment,
                    outputs: outputs.clone(),
                    x: x264(&deps.media.ladder_preset, deps.media.crf),
                    plan: pertitle::Plan::from_spec(&l.rev.ladder_spec.0),
                    encoders: encoders::detect(&deps.media.ffmpeg).await,
                    hdr: tessera_encode::hdr::signal(info),
                    scratch: scratch.0.clone(),
                    timeout: chunk_timeout(deps),
                    last_index: chunk_plan.chunks.last().map(|c| c.index).unwrap_or(0),
                    drm: drm.clone(),
                });
                let conn = l.conn.clone();
                let mirror_all = l.mirror.clone();
                let layout = Layout::for_connection(deps, &l.conn);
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
                        let (conn, prefix, db, worker, wf, mirror) =
                            (conn.clone(), prefix_c.clone(), db.clone(), worker.clone(), wf.clone(), mirror_all.clone());
                        async move {
                            let encode_s = out.encode_s;
                            let r = upload_chunk(&conn, &prefix, c.index, out, layout, mirror.as_ref()).await?;
                            if chunk_rows {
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
                                    Some(&json!({"chunk": c.index, "frames": c.frames, "encode_s": encode_s})),
                                    None,
                                )
                                .await
                                .map_err(retry)?;
                                tx.commit().await.map_err(retry)?;
                            }
                            Ok(r)
                        }
                    },
                )
                .await;
                proxy.shutdown().await;
                let (results, spec) = result?;
                speculative = spec;
                results
            }
        };
        for r in results {
            records.extend(r.records);
            chunk_times.push((r.index, r.encode_s));
            for cr in r.rungs {
                let init = Bytes::from(cr.init);
                let entry = new_renditions
                    .entry(cr.id.clone())
                    .or_insert_with(|| (init.clone(), cr.track, vec![]));
                if entry.0 != init {
                    return Err(retry(format!("{}: init segment differs between chunks", cr.id)));
                }
                entry.2.extend(cr.segments);
            }
        }
        chunk_times.sort_by_key(|(i, _)| *i);
        let made: std::collections::BTreeSet<&String> = new_renditions.keys().collect();
        let asked: std::collections::BTreeSet<&String> = outputs.iter().map(|(id, ..)| id).collect();
        if made != asked {
            return Err(retry(format!("chunks produced {made:?}, expected {asked:?}")));
        }
    }

    // Every rendition: the base's plus the new rungs.
    let mut renditions: Vec<Rendition> = base.renditions.clone();
    let mut init_files = vec![];
    for (id, (init, track, mut segs)) in new_renditions {
        segs.sort_by_key(|s| s.n);
        init_files.push((init_path(&id), init.clone()));
        let group = if ladder::split_name(&id).1 == "240p" && base.renditions.iter().any(|r| r.id == AUDIO_LOW.0) {
            Some(manifest::audio_group_id(AUDIO_LOW.0))
        } else {
            base.renditions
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
            language: None,
            default_track: false,
            init: ObjectRef {
                path: init_path(&id),
                size: init.len() as u64,
                sha256: sha256_hex(&init),
            },
            segments: segs,
            protection: drm.as_ref().map(|d| d.protection.clone()),
        });
    }
    drop_unused_low_audio(&mut renditions);
    records.extend(upload(&l.conn, &prefix, init_files, l.mirror.as_ref()).await?);
    let (index, index_sha, manifest_records) = write_manifests(l, &renditions, &base.captions).await?;
    records.extend(manifest_records);
    Ok(Layered {
        renditions,
        index,
        index_sha,
        records,
        chunks: chunk_count,
        speculative,
        chunk_times,
    })
}

/// The 64k audio track only exists for 240p (H.264 or AV1); drop it if no 240p is there.
fn drop_unused_low_audio(renditions: &mut Vec<Rendition>) {
    if !renditions.iter().any(|r| ladder::split_name(&r.id).1 == "240p") {
        renditions.retain(|r| r.id != AUDIO_LOW.0);
    }
}

/// Write the playlists, DASH manifest and index.json for `renditions`.
async fn write_manifests(
    l: &Loaded,
    renditions: &[Rendition],
    captions: &[Caption],
) -> Result<(Index, String, Vec<ObjectRecord>), StepError> {
    let (mfiles, index) = manifests(l.asset.id, l.rev.id, renditions, captions);
    let index_sha = sha256_hex(&serde_json::to_vec_pretty(&index).expect("index serializes"));
    let records = upload(&l.conn, &l.revision_prefix(), mfiles, l.mirror.as_ref()).await?;
    Ok((index, index_sha, records))
}

async fn read_index(l: &Loaded) -> Result<(Index, String), StepError> {
    let b = l
        .conn
        .read_all(&format!("{}/{}", l.revision_prefix(), manifest::INDEX))
        .await
        .map_err(retry)?;
    let index = serde_json::from_slice(&b).map_err(retry)?;
    Ok((index, sha256_hex(&b)))
}

/// Caption tracks the extras step added, with the objects written for them.
struct Extras {
    captions: Vec<Caption>,
    records: Vec<ObjectRecord>,
    warnings: Vec<String>,
    elapsed_s: f64,
}

/// ISO 639-2 (what containers carry) to the ISO 639-1 codes Whisper expects.
pub(crate) fn whisper_language(l: Option<&str>) -> Option<&str> {
    const MAP: &[(&str, &str)] = &[
        ("eng", "en"), ("spa", "es"), ("fra", "fr"), ("fre", "fr"), ("deu", "de"), ("ger", "de"), ("ita", "it"),
        ("por", "pt"), ("nld", "nl"), ("dut", "nl"), ("rus", "ru"), ("jpn", "ja"), ("kor", "ko"), ("zho", "zh"),
        ("chi", "zh"), ("hin", "hi"), ("ara", "ar"), ("pol", "pl"), ("tur", "tr"), ("swe", "sv"),
    ];
    let l = l?;
    if l.len() == 2 {
        return Some(l);
    }
    MAP.iter().find(|(k, _)| *k == l).map(|(_, v)| *v)
}

fn caption_file(id: &str, language: Option<String>, label: String, auto: bool, b: Vec<u8>, files: &mut Vec<(String, Bytes)>) -> Caption {
    let path = caption_path(id);
    let c = Caption {
        id: id.into(),
        language,
        label,
        default: false,
        file: ObjectRef { path: path.clone(), size: b.len() as u64, sha256: sha256_hex(&b) },
        auto_generated: auto,
    };
    files.push((path, Bytes::from(b)));
    c
}

/// Read a WebVTT file a tool wrote; `None` unless it is WebVTT with a cue.
fn read_vtt(path: &std::path::Path) -> Option<Vec<u8>> {
    let b = std::fs::read(path).ok()?;
    let text = String::from_utf8_lossy(&b);
    (text.trim_start_matches('\u{feff}').starts_with("WEBVTT") && text.contains("-->")).then_some(b)
}

/// Step 4 (spec: "Extras"), run with the ladder: captions that need their own pass over the source. EC-M08:
/// CEA-608/708 captions inside the video stream (subtitle *streams*,
async fn extras(
    deps: &Deps,
    l: &Loaded,
    info: &MediaInfo,
    existing: &[Caption],
    workflow_id: Option<&str>,
) -> Result<Extras, StepError> {
    let started = Instant::now();
    let mut out = Extras { captions: vec![], records: vec![], warnings: vec![], elapsed_s: 0.0 };
    let want_asr = l.rev.ladder_spec.0["auto_captions"].as_bool() == Some(true) && !info.audio.is_empty();
    let has = |id: &str| existing.iter().any(|c| c.id == id);
    if (info.video.is_none() || has("cc_608")) && (!want_asr || has("cc_auto")) {
        return Ok(out);
    }
    let scratch = Scratch::new(&deps.media.scratch_dir, &format!("extras-{}", l.rev.id))?;
    let (src_conn, src_path) =
        crate::d1::source(deps, l.rev.tenant_id, l.rev.id, &l.conn, &l.asset.source_path, workflow_id).await?;
    let proxy = RangeProxy::start(src_conn, &src_path, deps.proxy.clone(), 0)
        .await
        .map_err(retry)?;
    let src = source_for(&proxy, deps, info);
    let timeout = Duration::from_secs_f64((info.duration_s * 4.0).max(600.0));
    let mut files: Vec<(String, Bytes)> = vec![];
    // EC-M08: embedded CEA-608/708.
    if let Some(v) = info.video.as_ref().filter(|_| !has("cc_608")) {
        let probe = tessera_encode::probe::ProbeCommand { input_options: src.input_options.clone(), ..deps.probe.clone() };
        if v.closed_captions || tessera_encode::probe::has_closed_captions(&probe, &src.url, &src.demuxer, 4).await {
            let vtt = scratch.0.join("cc_608.vtt");
            let args = cmd::closed_caption_args(&src, &vtt.to_string_lossy());
            match run_ffmpeg(&deps.media.ffmpeg, &args, &scratch.0, timeout).await {
                Ok(_) => match read_vtt(&vtt) {
                    Some(b) => out.captions.push(caption_file("cc_608", None, "CC".into(), false, b, &mut files)),
                    None => out.warnings.push("closed captions found but they hold no text".into()),
                },
                Err(e) => out.warnings.push(format!("closed captions could not be extracted: {e}")),
            }
        }
    }

    // Speech recognition on the default audio track.
    if want_asr && !has("cc_auto") {
        match &deps.media.asr {
            None => out.warnings.push("auto_captions requested but this worker has no ASR command (TESSERA_ASR_CMD)".into()),
            Some(cfg) => {
                let a = info.audio.iter().find(|a| a.default).unwrap_or(&info.audio[0]);
                let offset = info.video.as_ref().map(|v| a.start_s - v.start_s).unwrap_or(0.0);
                let wav = scratch.0.join("speech.wav");
                let args = cmd::asr_audio_args(&src, a.index, offset, &wav.to_string_lossy());
                let result = match run_ffmpeg(&deps.media.ffmpeg, &args, &scratch.0, timeout).await {
                    Ok(_) => tessera_encode::asr::transcribe(cfg, &wav, &scratch.0, whisper_language(a.language.as_deref())).await,
                    Err(e) => Err(e),
                };
                match result {
                    Ok(vtt) => {
                        let label = format!("{} (auto-generated)", a.language.as_deref().unwrap_or("Captions"));
                        out.captions.push(caption_file("cc_auto", a.language.clone(), label, true, vtt.into_bytes(), &mut files));
                    }
                    Err(e) => out.warnings.push(format!("speech recognition failed: {e}")),
                }
            }
        }
    }
    proxy.shutdown().await;
    out.records = upload(&l.conn, &l.revision_prefix(), files, l.mirror.as_ref()).await?;
    out.elapsed_s = started.elapsed().as_secs_f64();
    Ok(out)
}

/// Phase 4 (`Feature::PerTitle`): analyse the source and store the revision's per-title plan, once, before the
/// ladder. A failed analysis is recorded and the default ladder used; flag off leaves the ladder untouched.
async fn per_title_plan(
    deps: &Deps,
    l: &mut Loaded,
    info: &MediaInfo,
    gen1: &Index,
    requested: &[String],
    workflow_id: Option<&str>,
) -> Result<(), StepError> {
    let t = l.rev.tenant_id;
    let Some(v) = info.video.as_ref().filter(|_| l.rev.ladder_spec.0.get("per_title").is_none()) else { return Ok(()) };
    let mut tx = deps.db.tenant_tx(t).await.map_err(retry)?;
    let on = tessera_db::features::enabled(&mut tx, t, tessera_core::features::Feature::PerTitle).await.map_err(retry)?;
    tx.commit().await.map_err(retry)?;
    if !on {
        return Ok(());
    }
    let mut bases: Vec<&str> = requested.iter().map(|r| ladder::split_name(r).1).chain([FAST_START_RUNG]).collect();
    bases.sort_by_key(|b| ladder::by_name(b).map(|r| r.height).unwrap_or(0));
    bases.dedup();
    let targets: Vec<ProbeTarget> = bases
        .iter()
        .filter_map(|b| {
            let r = ladder::by_name(b)?;
            let (width, height) = ladder::output_size(&r, v.display_width, v.display_height)?;
            Some(ProbeTarget { rung: b.to_string(), width, height, cap_kbps: r.video_cap_kbps, fixed: *b == FAST_START_RUNG })
        })
        .collect();
    if targets.len() < 2 {
        return Ok(());
    }
    let (grid, frame_duration) = grid_for(info, &deps.media.plan);
    let total_frames: u64 = gen1
        .renditions
        .iter()
        .find(|r| r.id == FAST_START_RUNG)
        .map(|r| r.segments.iter().map(|s| s.d / frame_duration).sum())
        .unwrap_or(0);
    let scratch = Scratch::new(&deps.media.scratch_dir, &format!("pertitle-{}", l.rev.id))?;
    let (src_conn, src_path) = crate::d1::source(deps, t, l.rev.id, &l.conn, &l.asset.source_path, workflow_id).await?;
    let proxy = RangeProxy::start(src_conn, &src_path, deps.proxy.clone(), 0).await.map_err(retry)?;
    let x = x264(&deps.media.ladder_preset, deps.media.crf);
    let src = source_for(&proxy, deps, info);
    let analysis = pertitle::analyze(&deps.media.ffmpeg, &src, &grid, total_frames, &targets, &x, &scratch.0, chunk_timeout(deps)).await;
    proxy.shutdown().await;
    let plan = match analysis {
        Ok(a) => {
            let p = pertitle::choose(&a, &pertitle::Params::default());
            tracing::info!(revision = %l.rev.id, dropped = ?p.dropped, analysis_s = a.elapsed_s, "per-title plan");
            serde_json::to_value(p).expect("plan serializes")
        }
        Err(e) => {
            tracing::warn!(revision = %l.rev.id, error = %e, "per-title analysis failed: default ladder");
            pertitle::failed(&e.to_string())
        }
    };
    let mut tx = deps.db.tenant_tx(t).await.map_err(retry)?;
    revisions::set_per_title(&mut tx, t, l.rev.id, &plan).await.map_err(retry)?;
    tx.commit().await.map_err(retry)?;
    l.rev.ladder_spec.0["per_title"] = plan;
    Ok(())
}

/// Step 3: the chunked ladder. Writes the rungs the asset's storage policy builds at ingest (eager: all; lazy: the
/// 720p anchor; archive: none beyond fast-start's 360p), commits generation 2 and moves the revision to `committed`;
pub async fn encode_ladder(
    deps: &Deps,
    job: &AssetJob,
    workflow_id: Option<&str>,
) -> Result<StageOutcome, StepError> {
    let t = job.tenant_id;
    let mut l = load_job(deps, job).await?;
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
    let requested: Vec<String> = serde_json::from_value(l.rev.ladder_spec.0["rungs"].clone()).unwrap_or_default();
    let policy = policy_of(&l.asset);

    let mut tx = deps.db.tenant_tx(t).await.map_err(retry)?;
    revisions::transition(&mut tx, t, l.rev.id, RevisionState::Encoding, None)
        .await
        .map_err(retry)?;
    tx.commit().await.map_err(retry)?;

    let done = match l.vpc {
        Some(_) => crate::vpc::ladder(deps, job, &l, &info, &requested).await,
        // Per-title needs the media, so it runs here only: a VPC tenant's control plane can't read it.
        None => match read_index(&l).await {
            Ok((gen1, _)) => match per_title_plan(deps, &mut l, &info, &gen1, &requested, workflow_id).await {
                Ok(()) => ladder_media(deps, &l, &info, &requested, workflow_id, true).await,
                Err(e) => Err(e),
            },
            Err(e) => Err(e),
        },
    };
    let done = match done {
        Ok(d) => d,
        Err(StepError::Fatal { code, detail }) => return Err(fatal(deps, job, &code, detail).await),
        Err(e) => return Err(e),
    };
    let (checksum, rungs, encoded, written, encode_s) = (&done.checksum, &done.rungs, done.encoded, done.written, done.elapsed_s);
    let mut tx = deps.db.tenant_tx(t).await.map_err(retry)?;
    revisions::transition(&mut tx, t, l.rev.id, RevisionState::Committed, None)
        .await
        .map_err(retry)?;
    revisions::record_commit(&mut tx, t, l.rev.id, 2, checksum, rungs)
        .await
        .map_err(retry)?;
    tessera_db::webhooks::emit(
        &mut tx,
        t,
        tessera_db::webhooks::ASSET_READY,
        json!({"asset_id": l.asset.id, "revision_id": l.rev.id, "generation": 2, "rungs": rungs, "duration_s": info.duration_s}),
    )
    .await
    .map_err(retry)?;
    for (kind, qty) in [
        (usage::ENCODE_RENDITION_MINUTES, info.duration_s / 60.0 * encoded as f64),
        (usage::STORAGE_BYTES_WRITTEN, written as f64),
    ] {
        usage::record(&mut tx, t, kind, qty, Some(l.asset.id), Some(l.rev.id), None)
            .await
            .map_err(retry)?;
    }
    // Phase 4: queue the AI index when the tenant has it on.
    crate::index::queue(&mut tx, &l.asset, l.rev.id, &l.rev.ladder_spec.0, info.duration_s).await.map_err(retry)?;
    // The asset now plays this revision; the one it replaces is superseded.
    if let Some(prev) = l.asset.current_revision_id.filter(|p| *p != l.rev.id) {
        revisions::transition(&mut tx, t, prev, RevisionState::Superseded, None)
            .await
            .map_err(retry)?;
        assets::set_current_revision(&mut tx, t, l.asset.id, l.rev.id)
            .await
            .map_err(retry)?;
    }
    if l.vpc.is_some() {
        for (index, secs) in &done.chunk_times {
            let j = jobs::start(&mut tx, t, l.rev.id, JobKind::EncodeChunk, *index as u32, &deps.worker_id, workflow_id).await.map_err(retry)?;
            let d = json!({"chunk": index, "encode_s": secs, "vpc_pool_id": l.vpc});
            jobs::finish(&mut tx, t, j.id, JobState::Succeeded, Some(&d), None).await.map_err(retry)?;
        }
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
            "chunks": done.chunks,
            "speculative_attempts": done.speculative,
            "rungs": rungs,
            "storage_policy": policy.as_str(),
            "captions_added": done.captions_added,
            "extras_s": done.extras_s,
            "warnings": done.warnings,
            "av1_encoder": done.av1_encoder,
            "hdr": l.rev.ladder_spec.0.get("hdr"),
            "elapsed_s": encode_s,
            "realtime_factor": if encode_s > 0.0 { info.duration_s / encode_s } else { 0.0 },
        })),
        None,
    )
    .await
    .map_err(retry)?;
    tx.commit().await.map_err(retry)?;
    crate::slo::encoded("ladder", info.duration_s, encode_s);
    crate::slo::full_ladder_ready(l.conn.tier(), &l.asset.storage_policy, info.duration_s, crate::slo::since(l.rev.created_at));
    // The ladder was the last step to read the source: free the D1 copy.
    crate::d1::release(deps, l.rev.id);
    tracing::info!(revision = %l.rev.id, chunks = done.chunks, encode_s, "ladder committed");
    Ok(StageOutcome {
        state: RevisionState::Committed.as_str().into(),
        generation: 2,
        renditions: done.rungs,
    })
}

/// What the ladder's media part produced (generation 2 committed in storage).
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct LadderDone {
    pub checksum: String,
    pub rungs: Vec<String>,
    pub encoded: usize,
    pub written: u64,
    pub chunks: usize,
    pub speculative: u32,
    pub chunk_times: Vec<(u64, f64)>,
    pub captions_added: Vec<String>,
    pub extras_s: f64,
    pub warnings: Vec<String>,
    pub av1_encoder: Value,
    pub elapsed_s: f64,
}

/// The ladder's media part: extras, chunked encodes, manifests and the generation 2 commit. With `chunk_rows`, one
/// D0 job row per chunk (local workers only).
pub async fn ladder_media(
    deps: &Deps,
    l: &Loaded,
    info: &MediaInfo,
    requested: &[String],
    workflow_id: Option<&str>,
    chunk_rows: bool,
) -> Result<LadderDone, StepError> {
    let prefix = l.revision_prefix();
    // A retry after its own commit landed but D0 never heard: finish from storage, don't re-encode.
    if let commit::CommitRead::Committed(done) = commit::read_commit(&l.conn, &prefix).await.map_err(retry)?
        && done["generation"].as_u64().is_some_and(|g| g >= 2)
    {
        mirror_commit(deps, l, &done).await?;
        let (index, _) = read_index(l).await?;
        return Ok(LadderDone {
            checksum: sha256_hex(&commit::seal(&done)),
            rungs: video_rungs(&index.renditions),
            encoded: 0,
            written: 0,
            chunks: 0,
            speculative: 0,
            chunk_times: vec![],
            captions_added: vec![],
            extras_s: 0.0,
            warnings: vec!["generation 2 was already committed: finished from storage".into()],
            av1_encoder: Value::Null,
            elapsed_s: 0.0,
        });
    }
    let (gen1, _) = read_index(l).await?;
    let policy = policy_of(&l.asset);

    let started = Instant::now();
    // Extras first: their caption files exist before any manifest names them.
    let mut base = gen1.clone();
    let extra = extras(deps, l, info, &base.captions, workflow_id).await?;
    base.captions.extend(extra.captions.iter().cloned());
    let outputs = rung_outputs(info, requested.iter().filter(|r| policy.ingests(r) && pertitle::keeps(&l.rev.ladder_spec.0, r)));
    let encoded = outputs.len();
    let mut layered = add_rungs(deps, l, info, &base, outputs, workflow_id, chunk_rows, None).await?;
    layered.records.extend(extra.records);

    let gen1_body = match commit::read_commit(&l.conn, &prefix).await.map_err(retry)? {
        commit::CommitRead::Committed(b) => b,
        other => return Err(retry(format!("generation 1 not readable: {other:?}"))),
    };
    let body = commit_body(
        2,
        RevisionState::Committed,
        l,
        &layered.index,
        &layered.index_sha,
        &gen1_body["thumbnails"],
        gen1_body["objects"].as_u64().unwrap_or(0) as usize + layered.records.len(),
    );
    commit::commit_generation(&l.conn, &prefix, &layered.records, &body, 2)
        .await
        .map_err(commit_err)?;
    mirror_commit(deps, l, &body).await?;
    let checksum = sha256_hex(&commit::seal(&body));

    let encode_s = started.elapsed().as_secs_f64();
    let encoders_used = encoders::detect(&deps.media.ffmpeg).await;
    let rungs = video_rungs(&layered.renditions);
    Ok(LadderDone {
        written: layered.records.iter().map(|r| r.size).sum(),
        checksum,
        rungs,
        encoded,
        chunks: layered.chunks,
        speculative: layered.speculative,
        chunk_times: layered.chunk_times.clone(),
        captions_added: extra.captions.iter().map(|c| c.id.clone()).collect(),
        extras_s: extra.elapsed_s,
        warnings: extra.warnings,
        av1_encoder: json!(requested.iter().any(|r| ladder::codec_of(r) == ladder::VideoCodec::Av1).then(|| {
            encoders_used.for_codec(ladder::VideoCodec::Av1).map(|e| e.ffmpeg_name())
        })),
        elapsed_s: encode_s,
    })
}

/// A rung job failed for a reason retrying cannot fix: record it on the job row
/// only. The revision keeps playing what it has.
async fn rung_job_fatal(deps: &Deps, rj: &RungJob, code: &str, detail: String) -> StepError {
    if let Err(e) = fail_rung_job(deps, rj, code, &detail).await {
        return e;
    }
    StepError::Fatal { code: code.into(), detail }
}

/// Record a rung job's failure (also the engine's last resort when retries run out).
pub async fn fail_rung_job(deps: &Deps, rj: &RungJob, code: &str, detail: &str) -> Result<(), StepError> {
    crate::slo::failed("rung");
    let mut tx = deps.db.tenant_tx(rj.tenant_id).await.map_err(retry)?;
    demand::finish_job(
        &mut tx,
        rj.tenant_id,
        rj.job_id,
        JobState::Failed,
        None,
        Some(&json!({"code": code, "detail": detail})),
    )
    .await
    .map_err(retry)?;
    tx.commit().await.map_err(retry)?;
    crate::steps::record_origin(deps, rj.tenant_id, Some(rj.asset_id), rj.revision_id, code, detail).await;
    Ok(())
}

/// Materialize or demote rungs on a committed revision (spec: "A lazy revision stays committed while rungs are added;
/// each addition is a new tessera.json generation").
struct RungCtx {
    kind: JobKind,
    wanted: Vec<String>,
    l: Loaded,
    info: MediaInfo,
    current: Value,
    generation: u64,
    base: Index,
    index_committed: bool,
    have: Vec<String>,
}

/// Load a rung job: `None` when there is nothing to do (finished already, or the revision is no longer the asset's
/// current, committed one: then it is cancelled). `mark_running` starts the job row (an attempt).
async fn load_rung(deps: &Deps, rj: &RungJob, workflow_id: Option<&str>, mark_running: bool) -> Result<Option<RungCtx>, StepError> {
    let t = rj.tenant_id;
    let mut tx = deps.db.tenant_tx(t).await.map_err(retry)?;
    let row = if mark_running {
        demand::start_job(&mut tx, t, rj.job_id, &deps.worker_id, workflow_id).await
    } else {
        demand::get_job(&mut tx, t, rj.job_id)
            .await
            .map(|r| r.filter(|j| j.state == JobState::Queued.as_str() || j.state == JobState::Running.as_str()))
    }
    .map_err(retry)?;
    tx.commit().await.map_err(retry)?;
    let Some(row) = row else { return Ok(None) };
    let kind: JobKind = row
        .kind
        .parse()
        .map_err(|_| retry(format!("job kind {}", row.kind)))?;
    let wanted: Vec<String> = row
        .detail
        .as_ref()
        .and_then(|d| serde_json::from_value(d.0["rungs"].clone()).ok())
        .unwrap_or_default();
    let job = rj.asset_job();
    let l = load_job(deps, &job).await?;
    if l.vpc.is_some() {
        let why = "rung jobs (lazy materialization, demotion) do not run on customer-VPC workers yet".to_string();
        return Err(rung_job_fatal(deps, rj, "vpc.rung_jobs_unsupported", why).await);
    }
    if l.rev.state() != Some(RevisionState::Committed) || l.asset.current_revision_id != Some(l.rev.id) {
        let mut tx = deps.db.tenant_tx(t).await.map_err(retry)?;
        demand::finish_job(&mut tx, t, rj.job_id, JobState::Cancelled, Some(&json!({"outcome": "revision no longer current"})), None)
            .await
            .map_err(retry)?;
        tx.commit().await.map_err(retry)?;
        return Ok(None);
    }
    let info: MediaInfo = l
        .asset
        .metadata
        .as_ref()
        .and_then(|m| serde_json::from_value(m.0.clone()).ok())
        .ok_or_else(|| retry("no probe metadata"))?;
    let current = match commit::read_commit(&l.conn, &l.revision_prefix()).await.map_err(retry)? {
        commit::CommitRead::Committed(b) => b,
        other => return Err(retry(format!("committed record not readable: {other:?}"))),
    };
    let generation = current["generation"].as_u64().unwrap_or(1);
    let (base, base_sha) = read_index(&l).await?;
    let index_committed = current["index"]["sha256"].as_str() == Some(base_sha.as_str());
    let have = video_rungs(&base.renditions);
    Ok(Some(RungCtx { kind, wanted, l, info, current, generation, base, index_committed, have }))
}

/// Temporal fan-out, step 1: what a rung job will encode, chunk by chunk. `None`:
/// nothing to encode (a demotion, a no-op, a finished job): [`rung_job`] does it all.
pub async fn rung_plan(deps: &Deps, rj: &RungJob, workflow_id: Option<&str>) -> Result<Option<EncodePlan>, StepError> {
    let Some(c) = load_rung(deps, rj, workflow_id, true).await? else { return Ok(None) };
    if c.kind != JobKind::Materialize {
        return Ok(None);
    }
    let outputs = encodable(deps, rung_outputs(&c.info, c.wanted.iter().filter(|r| !c.have.contains(r)))).await;
    let (grid, frame_duration) = grid_for(&c.info, &deps.media.plan);
    let total_frames: u64 = c
        .base
        .renditions
        .iter()
        .find(|r| r.id == FAST_START_RUNG)
        .map(|r| r.segments.iter().map(|s| s.d / frame_duration).sum())
        .unwrap_or(0);
    if outputs.is_empty() || total_frames == 0 {
        return Ok(None);
    }
    let chunks = plan::plan(total_frames, grid.fps, &deps.media.plan).chunks;
    Ok(Some(EncodePlan { outputs, chunks }))
}

/// Temporal fan-out, step 2 (any worker): encode one chunk of a rung job, upload its
/// segments, and record the result next to them.
pub async fn rung_chunk(deps: &Deps, task: &ChunkTask) -> Result<ChunkDone, StepError> {
    let l = load_job(deps, &task.job.asset_job()).await?;
    let info: MediaInfo = l
        .asset
        .metadata
        .as_ref()
        .and_then(|m| serde_json::from_value(m.0.clone()).ok())
        .ok_or_else(|| retry("no probe metadata"))?;
    let prefix = l.revision_prefix();
    let path = chunk_result_path(&task.job, task.chunk.index);
    // A retried chunk whose result landed already is done.
    if let Ok(b) = l.conn.read_all(&format!("{prefix}/{path}")).await
        && serde_json::from_slice::<ChunkResult>(&b).is_ok()
    {
        return Ok(ChunkDone { index: task.chunk.index, path, sha256: sha256_hex(&b), worker: deps.worker_id.clone() });
    }
    let (grid, frame_duration) = grid_for(&info, &deps.media.plan);
    let scratch = Scratch::new(&deps.media.scratch_dir, &format!("chunk-{}-{}", task.job.job_id, task.chunk.index))?;
    let (src_conn, src_path) =
        crate::d1::source(deps, task.job.tenant_id, l.rev.id, &l.conn, &l.asset.source_path, None).await?;
    let proxy = RangeProxy::start(src_conn, &src_path, deps.proxy.clone(), 0)
        .await
        .map_err(retry)?;
    let env = Arc::new(ChunkEnv {
        ffmpeg: deps.media.ffmpeg.clone(),
        src: source_for(&proxy, deps, &info),
        grid,
        frame_duration,
        frames_per_segment: grid.gop_frames * deps.media.plan.gops_per_segment,
        outputs: task.outputs.clone(),
        x: x264(&deps.media.ladder_preset, deps.media.crf),
        plan: pertitle::Plan::from_spec(&l.rev.ladder_spec.0),
        encoders: encoders::detect(&deps.media.ffmpeg).await,
        hdr: tessera_encode::hdr::signal(&info),
        scratch: scratch.0.clone(),
        timeout: chunk_timeout(deps),
        last_index: task.last_index,
        drm: crate::drm::load(deps, &l).await?,
    });
    let out = encode_chunk(env, task.chunk, 0).await;
    proxy.shutdown().await;
    let result =
        upload_chunk(&l.conn, &prefix, task.chunk.index, out?, Layout::for_connection(deps, &l.conn), l.mirror.as_ref()).await?;
    let bytes = Bytes::from(serde_json::to_vec(&result).expect("chunk result serializes"));
    let sha256 = sha256_hex(&bytes);
    l.conn.write(&format!("{prefix}/{path}"), bytes).await.map_err(retry)?;
    Ok(ChunkDone { index: task.chunk.index, path, sha256, worker: deps.worker_id.clone() })
}

/// Materialize or demote rungs (see above). `chunks`: the job's chunks, already
/// encoded by [`rung_chunk`] activities; `None` encodes them here.
pub async fn rung_job(
    deps: &Deps,
    rj: &RungJob,
    workflow_id: Option<&str>,
    chunks: Option<Vec<ChunkDone>>,
) -> Result<StageOutcome, StepError> {
    let t = rj.tenant_id;
    let Some(RungCtx { kind, wanted, l, info, current, generation, base, index_committed, have }) =
        load_rung(deps, rj, workflow_id, chunks.is_none()).await?
    else {
        return Ok(StageOutcome { state: "done".into(), generation: 0, renditions: vec![] });
    };
    let prefix = l.revision_prefix();
    // Fan-out: which worker encoded how many chunks.
    let chunk_workers: Option<std::collections::BTreeMap<String, u32>> = chunks.as_ref().map(|c| {
        let mut m = std::collections::BTreeMap::new();
        for d in c {
            *m.entry(d.worker.clone()).or_insert(0) += 1;
        }
        m
    });
    let started = Instant::now();

    // What to change, and the renditions after it.
    let (layered, added, removed) = match kind {
        JobKind::Materialize => {
            let outputs = rung_outputs(&info, wanted.iter().filter(|r| !have.contains(r)));
            if outputs.is_empty() && index_committed {
                (None, vec![], vec![])
            } else {
                let added: Vec<String> = outputs.iter().map(|(id, ..)| id.clone()).collect();
                let lay = match add_rungs(deps, &l, &info, &base, outputs, workflow_id, false, chunks).await {
                    Ok(x) => x,
                    Err(StepError::Fatal { code, detail }) => return Err(rung_job_fatal(deps, rj, &code, detail).await),
                    Err(e) => return Err(e),
                };
                (Some(lay), added, vec![])
            }
        }
        JobKind::Demote => {
            let removed: Vec<String> = wanted
                .iter()
                .filter(|r| have.contains(r) && r.as_str() != FAST_START_RUNG)
                .cloned()
                .collect();
            if removed.is_empty() && index_committed {
                (None, vec![], vec![])
            } else {
                let mut renditions: Vec<Rendition> = base.renditions.clone();
                renditions.retain(|r| !removed.contains(&r.id));
                drop_unused_low_audio(&mut renditions);
                let (index, index_sha, records) = write_manifests(&l, &renditions, &base.captions).await?;
                let lay = Layered { renditions, index, index_sha, records, chunks: 0, speculative: 0, chunk_times: vec![] };
                (Some(lay), vec![], removed)
            }
        }
        other => return Err(rung_job_fatal(deps, rj, "job.invalid_kind", format!("{other} is not a rung job")).await),
    };

    // Commit the next generation, unless storage already has everything.
    let (generation, checksum, renditions, records) = match layered {
        None => (generation, sha256_hex(&commit::seal(&current)), base.renditions.clone(), vec![]),
        Some(lay) => {
            let next = generation + 1;
            let objects = current["objects"].as_u64().unwrap_or(0) as usize + lay.records.len();
            let body = commit_body(
                next,
                RevisionState::Committed,
                &l,
                &lay.index,
                &lay.index_sha,
                &current["thumbnails"],
                objects,
            );
            commit::commit_generation(&l.conn, &prefix, &lay.records, &body, next)
                .await
                .map_err(commit_err)?;
            mirror_commit(deps, &l, &body).await?;
            let detail = json!({"chunks": lay.chunks, "speculative_attempts": lay.speculative, "chunk_encode_s": lay.chunk_times});
            tracing::info!(revision = %l.rev.id, generation = next, ?added, ?removed, "rungs changed");
            (next, sha256_hex(&commit::seal(&body)), lay.renditions, vec![(lay.records, detail)])
        }
    };
    let elapsed = started.elapsed().as_secs_f64();
    let rungs = video_rungs(&renditions);
    let mut tx = deps.db.tenant_tx(t).await.map_err(retry)?;
    revisions::record_commit(&mut tx, t, l.rev.id, generation as i32, &checksum, &rungs)
        .await
        .map_err(retry)?;
    let mut detail = json!({
        "chunk_workers": chunk_workers,
        "generation": generation,
        "added": added,
        "removed": removed,
        "rungs": rungs,
        "elapsed_s": elapsed,
    });
    match kind {
        JobKind::Materialize => {
            // Rungs new to D0 (this run's, or a crashed run's that committed): start
            // their idle clock. Rungs D0 already had keep theirs.
            let built: Vec<String> = wanted
                .iter()
                .filter(|r| rungs.contains(r) && !l.rev.rungs_materialized.contains(r))
                .cloned()
                .collect();
            demand::rungs_materialized(&mut tx, t, l.rev.id, &built).await.map_err(retry)?;
            demand::clear(&mut tx, t, l.rev.id).await.map_err(retry)?;
            if !built.is_empty() {
                tessera_db::webhooks::emit(
                    &mut tx,
                    t,
                    tessera_db::webhooks::ASSET_RUNG_ADDED,
                    json!({"asset_id": l.asset.id, "revision_id": l.rev.id, "generation": generation, "added": built, "rungs": rungs}),
                )
                .await
                .map_err(retry)?;
            }
        }
        _ => {
            let gone: Vec<String> = wanted.iter().filter(|r| !rungs.contains(r)).cloned().collect();
            demand::rungs_demoted(&mut tx, t, l.rev.id, &gone).await.map_err(retry)?;
        }
    }
    for (recs, extra) in &records {
        let written: u64 = recs.iter().map(|r| r.size).sum();
        usage::record(&mut tx, t, usage::STORAGE_BYTES_WRITTEN, written as f64, Some(l.asset.id), Some(l.rev.id), None)
            .await
            .map_err(retry)?;
        if !added.is_empty() {
            usage::record(
                &mut tx,
                t,
                usage::ENCODE_RENDITION_MINUTES,
                info.duration_s / 60.0 * added.len() as f64,
                Some(l.asset.id),
                Some(l.rev.id),
                None,
            )
            .await
            .map_err(retry)?;
        }
        if let (Some(d), Some(e)) = (detail.as_object_mut(), extra.as_object()) {
            d.extend(e.clone());
        }
    }
    demand::finish_job(&mut tx, t, rj.job_id, JobState::Succeeded, Some(&detail), None)
        .await
        .map_err(retry)?;
    tx.commit().await.map_err(retry)?;
    if !added.is_empty() {
        crate::slo::encoded("rung", info.duration_s, started.elapsed().as_secs_f64());
    }
    // Fan-out chunk results are not needed once committed (best effort: a leftover
    // is a few KB in Tessera's own folder, deleted with the revision).
    let _ = l
        .conn
        .operator()
        .delete_with(&format!("{prefix}/work/{}/", rj.job_id))
        .recursive(true)
        .await;
    Ok(StageOutcome {
        state: RevisionState::Committed.as_str().into(),
        generation,
        renditions: rungs,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Week 29: an AV1 rung and an H.264 rung from one chunk decode, chunked like the ladder (two chunks with warm-up): identical init segments
    /// across chunks, a codec string from the stream's own `av1C`, segments that decode…
    #[tokio::test]
    async fn av1_rungs_encode_in_chunks_and_decode() {
        let dir = tempfile::tempdir().unwrap();
        let clip = dir.path().join("clip.mp4");
        let made = tokio::process::Command::new("ffmpeg")
            .args(["-v", "error", "-y", "-f", "lavfi", "-i", "testsrc2=size=640x360:rate=25:duration=10", "-c:v", "libx264", "-preset", "ultrafast"])
            .arg(&clip)
            .status()
            .await;
        let enc = encoders::detect("ffmpeg").await;
        let Some(av1) = enc.for_codec(ladder::VideoCodec::Av1).filter(|_| matches!(made, Ok(s) if s.success())) else {
            eprintln!("SKIPPED: ffmpeg with an AV1 encoder not available");
            return;
        };
        let fps = Rational { num: 25, den: 1 };
        let (timescale, frame_duration) = video_timescale(25, 1);
        let grid = Grid { fps, gop_frames: 50, timescale };
        let src = Source { url: clip.to_string_lossy().into(), input_options: vec![], demuxer: "mov".into(), video_stream: Some(0), hdr_transfer: None };
        // 8 s chunks: a full one and a 2 s tail, as the API tests use.
        let p = plan::plan(250, fps, &PlanParams { segments_per_chunk: 2, ..Default::default() });
        assert_eq!(p.chunks.len(), 2);
        let mut inits: Vec<Vec<u8>> = vec![];
        let mut stitched = vec![];
        let mut secs = (0.0, 0.0);
        for c in &p.chunks {
            for (i, encoder) in [VideoEncoder::X264, av1].into_iter().enumerate() {
                let path = dir.path().join(format!("c{}_{i}.mp4", c.index)).to_string_lossy().into_owned();
                let out = VideoOut { width: 640, height: 360, cap_kbps: if i == 0 { 800 } else { 480 }, path: path.clone(), encoder, hdr: None };
                let args = cmd::ladder_chunk_args(&src, &grid, c.encode_start(), c.encode_frames(), &[out], &x264("faster", 23.0));
                let t = Instant::now();
                run_ffmpeg("ffmpeg", &args, dir.path(), Duration::from_secs(300)).await.unwrap();
                let took = t.elapsed().as_secs_f64();
                if i == 0 { secs.0 += took } else { secs.1 += took }
                if i == 1 {
                    let f = Fmp4::parse(Bytes::from(std::fs::read(&path).unwrap())).unwrap();
                    assert!(f.track.codec.starts_with("av01.0.") && f.track.codec.ends_with("M.08"), "{}", f.track.codec);
                    let keep = if c.index == 1 { Keep::ToEnd } else { Keep::Frames(c.frames) };
                    let cut = cut_video(&f, c.warmup_frames, keep, c.first_frame, 100, frame_duration).unwrap();
                    if inits.is_empty() {
                        stitched.extend(tessera_packager::mp4::stable_init(&f.init));
                    }
                    inits.push(tessera_packager::mp4::stable_init(&f.init));
                    for s in cut.segments {
                        stitched.extend(s.bytes);
                    }
                }
            }
        }
        eprintln!("10 s of 640x360 at 25 fps, 2 chunks: x264 (faster) {:.2} s, {} {:.2} s", secs.0, av1.ffmpeg_name(), secs.1);
        assert_eq!(inits[0], inits[1], "AV1 init segments differ between chunks");
        let out = dir.path().join("av1.mp4");
        std::fs::write(&out, &stitched).unwrap();
        let probe = std::process::Command::new("ffprobe")
            .args(["-v", "error", "-select_streams", "v:0", "-show_entries", "stream=codec_name,width,height", "-of", "csv=p=0"])
            .arg(&out)
            .output()
            .unwrap();
        assert_eq!(String::from_utf8_lossy(&probe.stdout).trim(), "av1,640,360");
        // Decode every frame with libaom's decoder (the native one needs hardware).
        let dec = std::process::Command::new("ffmpeg")
            .args(["-v", "error", "-c:v", "libaom-av1", "-i"])
            .arg(&out)
            .args(["-f", "framecrc", "-"])
            .output()
            .unwrap();
        assert!(dec.status.success(), "{}", String::from_utf8_lossy(&dec.stderr));
        let frames = String::from_utf8_lossy(&dec.stdout).lines().filter(|l| l.starts_with("0,")).count();
        assert_eq!(frames, 250);
    }
}
