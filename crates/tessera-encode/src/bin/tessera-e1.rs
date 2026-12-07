//! `tessera-e1`: Phase 0 experiment E1, "Do chunk boundaries show quality pops?"
//!
//! For every clip and rung: a single-pass encode of the whole clip (the control),
//! plus chunked encodes (60 s chunks) with each warm-up length. At every chunk
//! boundary, per-frame VMAF (against the mezzanine, at source resolution) and
//! per-frame bits are measured over ±`window` seconds.
//!
//! Spec pass criterion: no boundary frame more than 3 VMAF points below its
//! neighbors' mean. Boundary frames are within ±`boundary` s of the boundary;
//! neighbors are the frames between `near` and `window` s away on both sides. The
//! single-pass control has the same keyframe at the boundary, so a dip it shares
//! comes from the content (a cut, a fade), not from chunking. A "chunking-induced"
//! failure is one the control does not show.
//!
//! ```text
//! cargo run --release -p tessera-encode --bin tessera-e1 -- run
//! ```

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;

use clap::{Parser, Subcommand};
use futures::future::try_join_all;
use serde::Serialize;
use tessera_encode::ffmpeg::{RungOutput, X264Settings, chunk_encode_args, seek_args_from};
use tessera_encode::ladder::{self, Rung};
use tessera_encode::plan::{ChunkPlan, PlanParams, Rational, frames_for, plan};
use tokio::sync::Semaphore;

#[derive(Parser)]
#[command(about = "Phase 0 E1: quality at chunk boundaries")]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    Run(RunArgs),
}

#[derive(clap::Args, Clone)]
struct RunArgs {
    /// Directory of mezzanine clips (*.mp4), from prepare-clips.sh.
    #[arg(long, default_value = "D:/tessera-media/e1/mezz")]
    mezz: PathBuf,
    /// Scratch directory for encodes and VMAF logs (resumable).
    #[arg(long, default_value = "D:/tessera-media/e1/work")]
    work: PathBuf,
    #[arg(long, default_value = "experiments/E1-chunk-boundaries/results")]
    out: PathBuf,
    #[arg(long, value_delimiter = ',', default_value = "720p,360p")]
    rungs: Vec<String>,
    /// Chunked variants to compare: "UP" or "UP+DOWN" seconds of warm-up and
    /// warm-down (frames encoded past the chunk end, then dropped). "0" = neither.
    #[arg(long, value_delimiter = ',', default_value = "0,1.5,1.5+2")]
    warmups: Vec<String>,
    /// The variant the verdict is about: 1.5 s warm-up + 2 s warm-down (spec as
    /// amended by AM-1).
    #[arg(long, default_value = "1.5+2")]
    production: String,
    /// The original spec's variant, reported under the original criterion.
    #[arg(long, default_value = "1.5")]
    original: String,
    /// Amended criterion (AM-2): p90 of worst-frame localized excess at most this...
    #[arg(long, default_value_t = 3.0)]
    p90_limit: f64,
    /// ...and no boundary's worst-frame localized excess above this.
    #[arg(long, default_value_t = 5.0)]
    max_limit: f64,
    #[arg(long, default_value = "medium")]
    preset: String,
    #[arg(long, default_value_t = 23.0)]
    crf: f32,
    /// Concurrent ffmpeg processes.
    #[arg(long, default_value_t = 6)]
    jobs: usize,
    /// Only these clips (file stems).
    #[arg(long, value_delimiter = ',')]
    clips: Vec<String>,
    #[arg(long, default_value_t = 3.0)]
    window: f64,
    #[arg(long, default_value_t = 0.5)]
    boundary: f64,
    #[arg(long, default_value_t = 1.0)]
    near: f64,
    #[arg(long, default_value_t = 3.0)]
    threshold: f64,
}

#[derive(Debug, Clone, Serialize)]
struct Clip {
    name: String,
    #[serde(skip)]
    path: PathBuf,
    width: u32,
    height: u32,
    fps: Rational,
    frames: u64,
}

async fn run_cmd(bin: &str, args: &[String], cwd: Option<&Path>) -> anyhow::Result<String> {
    let mut c = tokio::process::Command::new(bin);
    c.args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    if let Some(d) = cwd {
        c.current_dir(d);
    }
    let out = c
        .output()
        .await
        .map_err(|e| anyhow::anyhow!("spawn {bin}: {e}"))?;
    if !out.status.success() {
        anyhow::bail!(
            "{bin} failed ({}): {}",
            out.status,
            String::from_utf8_lossy(&out.stderr)
                .lines()
                .last()
                .unwrap_or("")
        );
    }
    Ok(String::from_utf8_lossy(&out.stdout).into_owned())
}

fn s(v: &str) -> String {
    v.to_string()
}

async fn probe(path: &Path) -> anyhow::Result<Clip> {
    let out = run_cmd(
        "ffprobe",
        &[
            s("-v"),
            s("error"),
            s("-select_streams"),
            s("v:0"),
            s("-show_entries"),
            s("stream=width,height,r_frame_rate,avg_frame_rate,nb_frames,duration"),
            s("-of"),
            s("json"),
            path.display().to_string(),
        ],
        None,
    )
    .await?;
    let v: serde_json::Value = serde_json::from_str(&out)?;
    let st = &v["streams"][0];
    let clip = Clip {
        name: path.file_stem().unwrap().to_string_lossy().into_owned(),
        path: path.to_path_buf(),
        width: st["width"].as_u64().unwrap_or(0) as u32,
        height: st["height"].as_u64().unwrap_or(0) as u32,
        fps: Rational::parse(st["r_frame_rate"].as_str().unwrap_or("0/1"))
            .ok_or_else(|| anyhow::anyhow!("bad fps in {}", path.display()))?,
        frames: st["nb_frames"]
            .as_str()
            .and_then(|x| x.parse().ok())
            .unwrap_or(0),
    };
    // Frame-index chunking and time-based seeking only agree on constant-frame-rate
    // input. A VFR clip (frame count != duration x fps) silently misaligns the
    // single-pass control from the chunked encodes (E1: Elephants Dream).
    let dur: f64 = st["duration"]
        .as_str()
        .and_then(|d| d.parse().ok())
        .unwrap_or(0.0);
    let expected = (dur * clip.fps.as_f64()).round() as i64;
    anyhow::ensure!(
        (expected - clip.frames as i64).abs() <= 1,
        "{} is not constant frame rate ({} frames in {dur:.3} s at {} fps, avg {}); \
         regenerate it with -fps_mode cfr",
        path.display(),
        clip.frames,
        clip.fps.as_f64(),
        st["avg_frame_rate"].as_str().unwrap_or("?")
    );
    Ok(clip)
}

/// Where a variant's output frames live: (file, encode_start, first_frame, frames).
#[derive(Debug, Clone)]
struct Piece {
    file: PathBuf,
    encode_start: u64,
    first_frame: u64,
    frames: u64,
}

/// Warm-up and warm-down seconds of a chunked variant.
#[derive(Debug, Clone, Copy, PartialEq)]
struct Warm {
    up: f64,
    down: f64,
}

fn parse_warm(s: &str) -> anyhow::Result<Warm> {
    let (u, d) = s.split_once('+').unwrap_or((s, "0"));
    Ok(Warm {
        up: u.trim().parse()?,
        down: d.trim().parse()?,
    })
}

fn label(warm: Option<Warm>) -> String {
    match warm {
        None => "single".into(),
        Some(Warm { up, down: 0.0 }) => format!("w{up}"),
        Some(Warm { up, down }) => format!("w{up}+d{down}"),
    }
}

/// Encode one variant; returns its pieces. Existing outputs are reused.
#[allow(clippy::too_many_arguments)]
async fn encode_variant(
    clip: &Clip,
    rung: &Rung,
    size: (u32, u32),
    warm: Option<Warm>,
    plan_single: &ChunkPlan,
    dir: &Path,
    x: &X264Settings,
    sem: Arc<Semaphore>,
) -> anyhow::Result<Vec<Piece>> {
    tokio::fs::create_dir_all(dir).await?;
    let gop = plan_single.gop_frames;
    // (file, encode start, first output frame, output frames, encoded frames)
    let specs: Vec<(PathBuf, u64, u64, u64, u64)> = match warm {
        None => vec![(dir.join("single.mp4"), 0, 0, clip.frames, clip.frames)],
        Some(w) => {
            let params = PlanParams {
                warmup_seconds: w.up,
                warmdown_seconds: w.down,
                ..Default::default()
            };
            let p = plan(clip.frames, clip.fps, &params);
            p.chunks
                .iter()
                .map(|c| {
                    let file = dir.join(format!("chunk_{:03}.mp4", c.index));
                    (
                        file,
                        c.encode_start(),
                        c.first_frame,
                        c.frames,
                        c.encode_frames(),
                    )
                })
                .collect()
        }
    };
    let jobs = specs
        .iter()
        .map(|(file, start, first, frames, encode_frames)| {
            let sem = sem.clone();
            let file = file.clone();
            let encode_frames = *encode_frames;
            async move {
                if !file.exists() {
                    let _permit = sem.acquire().await?;
                    let tmp = file.with_extension("tmp.mp4");
                    let outs = [RungOutput {
                        width: size.0,
                        height: size.1,
                        cap_kbps: rung.video_cap_kbps,
                        path: tmp.display().to_string(),
                    }];
                    let args = chunk_encode_args(
                        &clip.path.display().to_string(),
                        clip.fps,
                        *start,
                        encode_frames,
                        gop,
                        &outs,
                        x,
                    );
                    run_cmd("ffmpeg", &args, None).await?;
                    verify_keyframes(&tmp, clip.fps, *start, encode_frames, gop).await?;
                    tokio::fs::rename(&tmp, &file).await?;
                }
                Ok::<_, anyhow::Error>(Piece {
                    file,
                    encode_start: *start,
                    first_frame: *first,
                    frames: *frames,
                })
            }
        });
    try_join_all(jobs).await
}

/// Keyframes must fall exactly on the global GOP grid (plus the encode's first
/// frame, which is always an IDR). Otherwise the experiment is not measuring what
/// production would produce.
async fn verify_keyframes(
    file: &Path,
    fps: Rational,
    start: u64,
    frames: u64,
    gop: u64,
) -> anyhow::Result<()> {
    let out = run_cmd(
        "ffprobe",
        &[
            s("-v"),
            s("error"),
            s("-select_streams"),
            s("v:0"),
            s("-show_entries"),
            s("packet=pts_time,flags"),
            s("-of"),
            s("csv=p=0"),
            file.display().to_string(),
        ],
        None,
    )
    .await?;
    let mut pts: Vec<(f64, bool)> = out
        .lines()
        .filter_map(|l| {
            let mut it = l.split(',');
            let t: f64 = it.next()?.parse().ok()?;
            let key = it.next().unwrap_or("").contains('K');
            Some((t, key))
        })
        .collect();
    anyhow::ensure!(
        pts.len() as u64 == frames,
        "{}: {} frames, expected {frames}",
        file.display(),
        pts.len()
    );
    let t0 = pts.iter().map(|p| p.0).fold(f64::INFINITY, f64::min);
    pts.sort_by(|a, b| a.0.partial_cmp(&b.0).unwrap());
    for (i, (_, key)) in pts.iter().enumerate() {
        let global = start + i as u64;
        let expect = i == 0 || global.is_multiple_of(gop);
        anyhow::ensure!(
            *key == expect,
            "{}: frame {i} (global {global}) keyframe={key}, expected {expect} (t0 {t0})",
            file.display()
        );
    }
    let _ = fps;
    Ok(())
}

/// Per-frame VMAF of a window that may span several encodes. `runs` are
/// (file, local start frame, frames) in playback order; they are stitched into one
/// continuous stream, exactly as a player would show them, and scored in a single
/// libvmaf pass against `refr` from frame `ref_start`, at source size.
///
/// Scoring each piece separately is wrong: VMAF's motion feature is 0 on the first
/// frame of a run, which made every chunk's first frame look several to 20+ points
/// worse than in the single-pass control (E1 finding).
async fn window_vmaf(
    runs: &[(PathBuf, u64, u64)],
    refr: &Path,
    ref_start: u64,
    clip: &Clip,
    log: &Path,
    threads: usize,
    sem: Arc<Semaphore>,
) -> anyhow::Result<Vec<f64>> {
    let n: u64 = runs.iter().map(|r| r.2).sum();
    if !log.exists() {
        let _permit = sem.acquire().await?;
        let dir = log.parent().unwrap();
        let tmp_name = format!("{}.tmp", log.file_name().unwrap().to_string_lossy());
        let mut a = vec![s("-hide_banner"), s("-v"), s("error"), s("-nostdin")];
        // Seek relative to each file's real first-frame time, so a file whose
        // timestamps do not start at 0 is still read from the right frame.
        for (file, local, _) in runs {
            a.extend(seek_args_from(*local, clip.fps, start_time(file).await?));
            a.extend([s("-i"), file.display().to_string()]);
        }
        a.extend(seek_args_from(ref_start, clip.fps, start_time(refr).await?));
        a.extend([s("-i"), refr.display().to_string()]);
        // Both sides on a 1/fps timebase with pts = frame number, so libvmaf pairs
        // frame i with frame i exactly. (concat outputs a 1/1000000 timebase, where
        // N/24 s truncates; the off-by-a-microsecond pts made libvmaf pair 1 frame in
        // 3 with the wrong reference.)
        let ts = format!("settb={}/{},setpts=N", clip.fps.den, clip.fps.num);
        let (w, h) = (clip.width, clip.height);
        let mut graph = String::new();
        for (i, (_, _, k)) in runs.iter().enumerate() {
            graph.push_str(&format!(
                "[{i}:v]trim=end_frame={k},setpts=PTS-STARTPTS,scale={w}:{h}:flags=bicubic,setsar=1[p{i}];"
            ));
        }
        let parts: String = (0..runs.len()).map(|i| format!("[p{i}]")).collect();
        if runs.len() > 1 {
            graph.push_str(&format!("{parts}concat=n={}:v=1:a=0,{ts}[d];", runs.len()));
        } else {
            graph.push_str(&format!("{parts}{ts}[d];"));
        }
        // trim + shortest=1:repeatlast=0: if either side yields fewer than n frames,
        // the frame count check below fails instead of libvmaf silently comparing
        // against a repeated frame (which looks like a large quality drop).
        graph.push_str(&format!(
            "[{r}:v]trim=end_frame={n},setsar=1,{ts}[r];\
             [d][r]libvmaf=log_fmt=json:log_path={tmp_name}:n_threads={threads}:shortest=1:repeatlast=0",
            r = runs.len()
        ));
        a.extend([
            s("-lavfi"),
            graph,
            s("-frames:v"),
            n.to_string(),
            s("-f"),
            s("null"),
            s("-"),
        ]);
        // Relative log path: avoids escaping a Windows drive colon inside the filter.
        run_cmd("ffmpeg", &a, Some(dir)).await?;
        tokio::fs::rename(dir.join(&tmp_name), log).await?;
    }
    let v: serde_json::Value = serde_json::from_str(&tokio::fs::read_to_string(log).await?)?;
    let frames: Vec<f64> = v["frames"]
        .as_array()
        .map(|a| {
            a.iter()
                .filter_map(|f| f["metrics"]["vmaf"].as_f64())
                .collect()
        })
        .unwrap_or_default();
    anyhow::ensure!(
        frames.len() as u64 == n,
        "{}: {} VMAF frames, expected {n}",
        log.display(),
        frames.len()
    );
    Ok(frames)
}

/// First-frame time of a file's video stream (0 if unknown).
async fn start_time(file: &Path) -> anyhow::Result<f64> {
    let out = run_cmd(
        "ffprobe",
        &[
            s("-v"),
            s("error"),
            s("-select_streams"),
            s("v:0"),
            s("-show_entries"),
            s("stream=start_time"),
            s("-of"),
            s("csv=p=0"),
            file.display().to_string(),
        ],
        None,
    )
    .await?;
    Ok(out.trim().parse().unwrap_or(0.0))
}

/// Bits per output frame of an encode, indexed by local (presentation) frame.
async fn frame_bits(file: &Path, fps: Rational) -> anyhow::Result<Vec<f64>> {
    let out = run_cmd(
        "ffprobe",
        &[
            s("-v"),
            s("error"),
            s("-select_streams"),
            s("v:0"),
            s("-show_entries"),
            s("packet=pts_time,size"),
            s("-of"),
            s("csv=p=0"),
            file.display().to_string(),
        ],
        None,
    )
    .await?;
    let pk: Vec<(f64, f64)> = out
        .lines()
        .filter_map(|l| {
            let (t, z) = l.split_once(',')?;
            Some((t.parse().ok()?, z.trim().parse::<f64>().ok()? * 8.0))
        })
        .collect();
    let t0 = pk.iter().map(|p| p.0).fold(f64::INFINITY, f64::min);
    let mut bits = vec![0.0; pk.len()];
    for (t, b) in pk {
        let i = ((t - t0) * fps.as_f64()).round() as usize;
        if i < bits.len() {
            bits[i] = b;
        }
    }
    Ok(bits)
}

#[derive(Debug, Clone, Serialize)]
struct WindowStats {
    /// Max over boundary frames of (neighbors' mean − frame VMAF). Spec metric.
    worst_drop: f64,
    /// Same, frames at or after the boundary only (cold start of the next chunk).
    head_drop: f64,
    /// Same, frames before the boundary only (end of the previous chunk).
    tail_drop: f64,
    neighbor_mean: f64,
    boundary_min: f64,
    /// Mean bits/frame in the boundary zone ÷ in the neighbor zone.
    bits_ratio: f64,
    /// Quality lost at the boundary relative to the single-pass control, after
    /// removing this encode's overall offset from it. None for single itself.
    excess: Option<Excess>,
}

/// Boundary-localized loss vs the single-pass control. With Δ(f) = single(f) −
/// variant(f) and `offset` = mean Δ over the neighbor frames (a chunked encode is a
/// little better or worse everywhere, just from different rate-control history),
/// these are (Δ − offset) over the boundary frames. This isolates what chunking does
/// at the boundary, independent of content (the control has the same keyframe there)
/// and of global offsets.
#[derive(Debug, Clone, Serialize)]
struct Excess {
    mean: f64,
    /// Worst boundary frame.
    worst: f64,
    /// Worst frame at or after the boundary (start of the next chunk).
    head: f64,
    /// Worst frame before the boundary (end of the previous chunk).
    tail: f64,
}

#[derive(Debug, Clone, Copy)]
struct Zones {
    h: i64,
    b: i64,
    near: i64,
}

fn mean(v: &[f64]) -> f64 {
    if v.is_empty() {
        f64::NAN
    } else {
        v.iter().sum::<f64>() / v.len() as f64
    }
}

fn stats(vmaf: &[f64], bits: &[f64], single: Option<&[f64]>, z: Zones) -> WindowStats {
    let d = |i: usize| i as i64 - z.h;
    let in_b = |i: usize| d(i) >= -z.b && d(i) < z.b;
    let in_n = |i: usize| d(i).abs() >= z.near && (d(i) < z.h);
    let nb: Vec<f64> = (0..vmaf.len())
        .filter(|&i| in_n(i))
        .map(|i| vmaf[i])
        .collect();
    let nm = mean(&nb);
    let drop = |pred: &dyn Fn(usize) -> bool| {
        (0..vmaf.len())
            .filter(|&i| in_b(i) && pred(i))
            .map(|i| nm - vmaf[i])
            .fold(f64::NEG_INFINITY, f64::max)
    };
    let bb: Vec<f64> = (0..bits.len())
        .filter(|&i| in_b(i))
        .map(|i| bits[i])
        .collect();
    let bn: Vec<f64> = (0..bits.len())
        .filter(|&i| in_n(i))
        .map(|i| bits[i])
        .collect();
    let excess = single.map(|s| {
        let dd: Vec<f64> = (0..vmaf.len()).map(|i| s[i] - vmaf[i]).collect();
        let offset = mean(
            &(0..dd.len())
                .filter(|&i| in_n(i))
                .map(|i| dd[i])
                .collect::<Vec<_>>(),
        );
        let bz: Vec<usize> = (0..dd.len()).filter(|&i| in_b(i)).collect();
        let worst = |pred: &dyn Fn(usize) -> bool| {
            bz.iter()
                .filter(|&&i| pred(i))
                .map(|&i| dd[i] - offset)
                .fold(f64::NEG_INFINITY, f64::max)
        };
        Excess {
            mean: mean(&bz.iter().map(|&i| dd[i] - offset).collect::<Vec<_>>()),
            worst: worst(&|_| true),
            head: worst(&|i| d(i) >= 0),
            tail: worst(&|i| d(i) < 0),
        }
    });
    WindowStats {
        worst_drop: drop(&|_| true),
        head_drop: drop(&|i| d(i) >= 0),
        tail_drop: drop(&|i| d(i) < 0),
        neighbor_mean: nm,
        boundary_min: (0..vmaf.len())
            .filter(|&i| in_b(i))
            .map(|i| vmaf[i])
            .fold(f64::INFINITY, f64::min),
        bits_ratio: mean(&bb) / mean(&bn),
        excess,
    }
}

#[derive(Debug, Serialize)]
struct BoundaryResult {
    clip: String,
    rung: String,
    boundary_frame: u64,
    boundary_s: f64,
    /// variant label -> stats
    stats: BTreeMap<String, WindowStats>,
    /// variant label -> per-frame VMAF over the window (for plotting)
    vmaf: BTreeMap<String, Vec<f64>>,
    bits: BTreeMap<String, Vec<f64>>,
}

/// Frames [g0, g0+n) of a variant, as (file, local start) runs.
fn locate(pieces: &[Piece], g0: u64, n: u64) -> Vec<(PathBuf, u64, u64, u64)> {
    let mut out = vec![];
    let mut g = g0;
    let end = g0 + n;
    while g < end {
        let p = pieces
            .iter()
            .find(|p| g >= p.first_frame && g < p.first_frame + p.frames)
            .expect("frame in a piece");
        let take = (p.first_frame + p.frames).min(end) - g;
        out.push((p.file.clone(), g - p.encode_start, g, take));
        g += take;
    }
    out
}

#[allow(clippy::too_many_arguments)]
async fn measure_window(
    clip: &Clip,
    pieces: &[Piece],
    b: u64,
    h: u64,
    dir: &Path,
    threads: usize,
    sem: Arc<Semaphore>,
    bits_cache: &tokio::sync::Mutex<BTreeMap<PathBuf, Vec<f64>>>,
) -> anyhow::Result<(Vec<f64>, Vec<f64>)> {
    let runs = locate(pieces, b - h, 2 * h);
    let stitched: Vec<(PathBuf, u64, u64)> = runs
        .iter()
        .map(|(f, local, _, n)| (f.clone(), *local, *n))
        .collect();
    let log = dir.join(format!("vmaf_b{b}_cont.json"));
    let vmaf = window_vmaf(
        &stitched,
        &clip.path,
        b - h,
        clip,
        &log,
        threads,
        sem.clone(),
    )
    .await?;
    let mut bits = vec![];
    for (file, local, _global, n) in runs.iter() {
        let fb = {
            let mut c = bits_cache.lock().await;
            if !c.contains_key(file) {
                let v = frame_bits(file, clip.fps).await?;
                c.insert(file.clone(), v);
            }
            c[file].clone()
        };
        bits.extend((0..*n).map(|k| fb.get((*local + k) as usize).copied().unwrap_or(f64::NAN)));
    }
    Ok((vmaf, bits))
}

#[derive(Debug, Serialize)]
struct Summary {
    rung: String,
    variant: String,
    boundaries: usize,
    /// Spec metric (drop vs neighbors' mean > threshold).
    spec_fails: usize,
    /// Spec metric fails where the single-pass control passes.
    chunking_induced_fails: usize,
    max_worst_drop: f64,
    /// Boundaries whose localized excess vs single-pass exceeds the threshold.
    excess_fails: Option<usize>,
    excess_mean: Option<f64>,
    excess_worst_median: Option<f64>,
    excess_worst_p90: Option<f64>,
    excess_worst_max: Option<f64>,
    excess_head_p90: Option<f64>,
    excess_tail_p90: Option<f64>,
    median_bits_ratio: f64,
}

fn quantile(mut v: Vec<f64>, q: f64) -> f64 {
    v.retain(|x| x.is_finite());
    if v.is_empty() {
        return f64::NAN;
    }
    v.sort_by(|a, b| a.partial_cmp(b).unwrap());
    v[((v.len() - 1) as f64 * q).round() as usize]
}

fn median(v: Vec<f64>) -> f64 {
    quantile(v, 0.5)
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let Cmd::Run(args) = Cli::parse().cmd;
    let started = jiff::Timestamp::now();
    let x = X264Settings {
        preset: args.preset.clone(),
        crf: args.crf,
        ..Default::default()
    };
    let sem = Arc::new(Semaphore::new(args.jobs.max(1)));
    let cores = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(8);
    let vmaf_threads = (cores / args.jobs.max(1)).max(1);
    let rungs: Vec<Rung> = args
        .rungs
        .iter()
        .map(|r| ladder::by_name(r).ok_or_else(|| anyhow::anyhow!("unknown rung {r}")))
        .collect::<Result<_, _>>()?;

    let mut paths: Vec<PathBuf> = std::fs::read_dir(&args.mezz)?
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| {
            p.extension().is_some_and(|e| e == "mp4") && !p.to_string_lossy().contains(".tmp.")
        })
        .filter(|p| {
            args.clips.is_empty()
                || args
                    .clips
                    .iter()
                    .any(|c| p.file_stem().is_some_and(|s| s == c.as_str()))
        })
        .collect();
    paths.sort();
    anyhow::ensure!(!paths.is_empty(), "no clips in {}", args.mezz.display());

    let bits_cache = tokio::sync::Mutex::new(BTreeMap::new());
    let mut results: Vec<BoundaryResult> = vec![];
    let mut variants: Vec<Option<Warm>> = vec![None];
    for w in &args.warmups {
        variants.push(Some(parse_warm(w)?));
    }
    let prod_warm = parse_warm(&args.production)?;

    for path in &paths {
        let clip = probe(path).await?;
        let base = plan(clip.frames, clip.fps, &PlanParams::default());
        let h = frames_for(args.window, clip.fps);
        let z = Zones {
            h: h as i64,
            b: frames_for(args.boundary, clip.fps) as i64,
            near: frames_for(args.near, clip.fps) as i64,
        };
        let boundaries: Vec<u64> = base
            .boundaries()
            .into_iter()
            .filter(|&b| b >= h && b + h <= clip.frames)
            .collect();
        for rung in &rungs {
            let Some(size) = ladder::output_size(rung, clip.width, clip.height) else {
                eprintln!(
                    "{}: skip {} (would upscale {}x{})",
                    clip.name, rung.name, clip.width, clip.height
                );
                continue;
            };
            eprintln!(
                "{}: {}x{} @ {} fps, {} frames, rung {} {}x{}",
                clip.name,
                clip.width,
                clip.height,
                clip.fps.as_f64(),
                clip.frames,
                rung.name,
                size.0,
                size.1
            );
            // Encode all variants concurrently (bounded by the semaphore).
            let enc = variants.iter().map(|w| {
                let dir = args.work.join(&clip.name).join(&rung.name).join(label(*w));
                let (clip, base, x, sem) = (&clip, &base, &x, sem.clone());
                async move {
                    encode_variant(clip, rung, size, *w, base, &dir, x, sem)
                        .await
                        .map(|p| (*w, p, dir))
                }
            });
            let encoded = try_join_all(enc).await?;

            for &b in &boundaries {
                let meas = encoded.iter().map(|(w, pieces, dir)| {
                    let (clip, sem, bits_cache) = (&clip, sem.clone(), &bits_cache);
                    async move {
                        measure_window(clip, pieces, b, h, dir, vmaf_threads, sem, bits_cache)
                            .await
                            .map(|m| (label(*w), m))
                    }
                });
                let measured: BTreeMap<String, (Vec<f64>, Vec<f64>)> =
                    try_join_all(meas).await?.into_iter().collect();
                let single = measured["single"].0.clone();
                let mut st = BTreeMap::new();
                for (lbl, (v, bits)) in &measured {
                    let sref = (lbl != "single").then_some(single.as_slice());
                    st.insert(lbl.clone(), stats(v, bits, sref, z));
                }
                eprintln!(
                    "  {} boundary {:.1}s: {}",
                    rung.name,
                    clip.fps.frame_time(b),
                    st.iter()
                        .map(|(k, s)| format!("{k} drop {:.2}", s.worst_drop))
                        .collect::<Vec<_>>()
                        .join(", ")
                );
                results.push(BoundaryResult {
                    clip: clip.name.clone(),
                    rung: rung.name.clone(),
                    boundary_frame: b,
                    boundary_s: clip.fps.frame_time(b),
                    stats: st,
                    vmaf: measured
                        .iter()
                        .map(|(k, (v, _))| (k.clone(), v.clone()))
                        .collect(),
                    bits: measured
                        .iter()
                        .map(|(k, (_, b))| (k.clone(), b.clone()))
                        .collect(),
                });
            }
        }
    }

    // Summaries per rung and variant.
    let mut summaries = vec![];
    for rung in &rungs {
        for w in &variants {
            let lbl = label(*w);
            let rs: Vec<&BoundaryResult> = results.iter().filter(|r| r.rung == rung.name).collect();
            if rs.is_empty() {
                continue;
            }
            let get = |r: &BoundaryResult| r.stats[&lbl].clone();
            let thr = args.threshold;
            let max = |f: &dyn Fn(&WindowStats) -> f64| {
                rs.iter()
                    .map(|r| f(&get(r)))
                    .fold(f64::NEG_INFINITY, f64::max)
            };
            let ex = |f: &dyn Fn(&Excess) -> f64| -> Vec<f64> {
                rs.iter()
                    .filter_map(|r| get(r).excess.as_ref().map(f))
                    .collect()
            };
            summaries.push(Summary {
                rung: rung.name.clone(),
                variant: lbl.clone(),
                boundaries: rs.len(),
                spec_fails: rs.iter().filter(|r| get(r).worst_drop > thr).count(),
                chunking_induced_fails: rs
                    .iter()
                    .filter(|r| get(r).worst_drop > thr && r.stats["single"].worst_drop <= thr)
                    .count(),
                max_worst_drop: max(&|s| s.worst_drop),
                excess_fails: w.map(|_| ex(&|e| e.worst).iter().filter(|&&x| x > thr).count()),
                excess_mean: w.map(|_| mean(&ex(&|e| e.mean))),
                excess_worst_median: w.map(|_| quantile(ex(&|e| e.worst), 0.5)),
                excess_worst_p90: w.map(|_| quantile(ex(&|e| e.worst), 0.9)),
                excess_worst_max: w.map(|_| quantile(ex(&|e| e.worst), 1.0)),
                excess_head_p90: w.map(|_| quantile(ex(&|e| e.head), 0.9)),
                excess_tail_p90: w.map(|_| quantile(ex(&|e| e.tail), 0.9)),
                median_bits_ratio: median(rs.iter().map(|r| get(r).bits_ratio).collect()),
            });
        }
    }
    let prod = label(Some(prod_warm));
    let orig = label(Some(parse_warm(&args.original)?));
    // Original criterion: the spec metric, with no chunking-induced failures.
    let orig_rows: Vec<&Summary> = summaries.iter().filter(|s| s.variant == orig).collect();
    let orig_pass =
        !orig_rows.is_empty() && orig_rows.iter().all(|s| s.chunking_induced_fails == 0);
    // Amended criterion (AM-2): localized excess vs single-pass, p90 and max limits.
    let prod_rows: Vec<&Summary> = summaries.iter().filter(|s| s.variant == prod).collect();
    let pass = !prod_rows.is_empty()
        && prod_rows.iter().all(|s| {
            s.excess_worst_p90.is_some_and(|v| v <= args.p90_limit)
                && s.excess_worst_max.is_some_and(|v| v <= args.max_limit)
        });

    let mut md = String::new();
    md.push_str(&format!(
        "## E1: chunk-boundary quality\n\n{} clips, {} boundaries per rung. x264 `{}` CRF {} capped, 2 s closed GOPs, 60 s chunks. \
         Boundary zone ±{} s, neighbors {}–{} s away; fail = boundary frame > {} VMAF below neighbors' mean.\n\n",
        paths.len(),
        summaries.first().map(|s| s.boundaries).unwrap_or(0),
        args.preset,
        args.crf,
        args.boundary,
        args.near,
        args.window,
        args.threshold
    ));
    md.push_str(&format!(
        "Spec metric: drop of a boundary frame below its neighbors' mean. *Induced*: spec fails where the \
         single-pass control passes. Localized excess: boundary-frame loss vs single-pass after removing the \
         encode's overall offset (VMAF points; fail > {}).\n\n",
        args.threshold
    ));
    md.push_str("| Rung | Variant | Boundaries | Spec fails | Induced | Excess fails | Mean excess | Median worst | p90 worst | Max worst | Head p90 | Tail p90 | Median bits ratio |\n|---|---|---|---|---|---|---|---|---|---|---|---|---|\n");
    let f = |v: Option<f64>| v.map(|x| format!("{x:.2}")).unwrap_or_else(|| "–".into());
    for s in &summaries {
        md.push_str(&format!(
            "| {} | {} | {} | {} | {} | {} | {} | {} | {} | {} | {} | {} | {:.2} |\n",
            s.rung,
            s.variant,
            s.boundaries,
            s.spec_fails,
            s.chunking_induced_fails,
            s.excess_fails
                .map(|d| d.to_string())
                .unwrap_or_else(|| "–".into()),
            f(s.excess_mean),
            f(s.excess_worst_median),
            f(s.excess_worst_p90),
            f(s.excess_worst_max),
            f(s.excess_head_p90),
            f(s.excess_tail_p90),
            s.median_bits_ratio
        ));
    }
    md.push_str(&format!(
        "\n**E1 (amended, AM-2): {}**: variant `{prod}`, localized excess vs single-pass, p90 ≤ {} and max ≤ {} VMAF at every rung.\n",
        if pass { "PASS" } else { "FAIL" },
        args.p90_limit,
        args.max_limit
    ));
    for s in &prod_rows {
        md.push_str(&format!(
            "- {}: p90 {} / max {}\n",
            s.rung,
            f(s.excess_worst_p90),
            f(s.excess_worst_max)
        ));
    }
    if !orig_rows.is_empty() {
        md.push_str(&format!(
            "\nOriginal spec criterion (variant `{orig}`, spec metric, no chunking-induced failures): {}\n",
            if orig_pass { "PASS" } else { "FAIL" }
        ));
    }
    println!("{md}");

    std::fs::create_dir_all(&args.out)?;
    let stamp = jiff::Timestamp::now().as_second();
    let report = serde_json::json!({
        "experiment": "E1",
        "started_at": started.to_string(),
        "finished_at": jiff::Timestamp::now().to_string(),
        "config": {
            "rungs": args.rungs, "warmups": args.warmups, "production": args.production,
            "x264": x, "plan": PlanParams::default(), "window_s": args.window, "boundary_s": args.boundary,
            "near_s": args.near, "threshold": args.threshold,
        },
        "clips": paths.iter().map(|p| p.file_stem().unwrap().to_string_lossy().into_owned()).collect::<Vec<_>>(),
        "summary": summaries,
        "pass": pass,
        "boundaries": results,
    });
    let json = args.out.join(format!("e1-{stamp}.json"));
    std::fs::write(&json, serde_json::to_vec(&report)?)?;
    std::fs::write(args.out.join(format!("e1-{stamp}.md")), &md)?;
    eprintln!("report: {}", json.display());
    Ok(())
}
