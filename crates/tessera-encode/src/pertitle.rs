//! Per-title ladders (Phase 4 track "Per-title ladders", behind `Feature::PerTitle`).
//!
//! Design review
//!
//! Goal. Choose the rung count and the bitrate of every rung per asset, so storage drops at equal VMAF.
//! Milestone: the default for new tenants if storage drops at least 20% at equal VMAF; done when measured on
//! 1,000 assets (`tessera-e11` is the corpus runner).
//!
//! Baseline. The default ladder is capped CRF (x264 CRF 23 under per-rung caps), which already spends fewer
//! bits on easy content. Per-title can still save in two places, both decided from measured VMAF:
//! 1. Rungs that add no visible quality over the rung below are dropped: soft or upscaled sources, flat
//!    graphics, and noisy content where the cap binds and the bigger frame looks no better.
//! 2. Each remaining rung's CRF rises while its predicted VMAF stays within `tolerance` (1 point) of what the
//!    default ladder delivers there: VMAF saturates on easy content, so the last bits buy nothing.
//!
//! Analysis (the first pass, before the ladder). Windows of 2 s covering 2% of the asset (3 to 8 windows; short
//! assets whole). Each window is decoded once and encoded into every candidate rung at the default CRF and at
//! CRF + 6, with the production encoder settings (preset, caps, GOP); one VMAF pass per window then scores
//! every probe against the source scaled to the top rung (VMAF 0.6.1, every 4th frame). The cost is bounded
//! by the window budget, not the asset length, and is recorded on the plan.
//!
//! Plan (deterministic for given probe numbers, [`choose`]). Rungs are visited bottom-up; a rung is dropped
//! when the highest kept rung below already reaches its default-ladder VMAF minus `tolerance`. Never dropped:
//! the lowest rung (the bandwidth floor), 360p (fast-start, encoded before the plan exists) and 720p (the lazy
//! policy's anchor). Candidates are the requested rungs that fit the source, so nothing upscales. A kept rung's
//! CRF offset is the largest in [0, 6] (0.5 steps) whose interpolated VMAF still meets every target it serves
//! (its own and those of the rungs it replaced); a rung already at 85% of its cap keeps the default CRF, since
//! the cap sets its bits. Rungs above 1080p are not probed and keep the default.
//!
//! Codecs. AV1 twins follow the H.264 decision: the same rungs are dropped, and the same CRF offset applies on
//! the AV1 encoder's 0-63 scale, whose steps are finer than x264's, so the quality drop is no larger.
//!
//! Storage and API. The plan lives on the revision (`ladder_spec.per_title`, hence also in the commit record)
//! and is shown on the revision in the API. Lazy and archive revisions build later rungs from the same plan;
//! an explicit `POST /v1/assets/{id}/rungs` may still add a dropped rung, at the default CRF. Flag off: no
//! analysis and no plan, so the ladder is the default one byte for byte. A failed analysis records
//! `status: "failed"` and the default ladder is used.
//!
//! Not done. Rung names stay resolution names (`720p`, `av1_720p`), which players and analytics key on, so a
//! rung never moves to another resolution (convex-hull relabelling, e.g. a 720p encode in the 480p bandwidth
//! slot); caps stay the default caps, so a scene the windows missed cannot be starved.

use std::collections::BTreeMap;
use std::path::Path;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::encoders::VideoEncoder;
use crate::ffmpeg::X264Settings;
use crate::job::{Grid, Source, VideoOut, decode_chain, input_args, ladder_chunk_args_tuned};
use crate::ladder;
use crate::run::run_ffmpeg;

pub const PLAN_VERSION: u32 = 1;
pub const DEFAULT_TOLERANCE: f64 = 1.0;
/// The second probe point, and the largest CRF offset a plan uses.
pub const PROBE_STEP: f32 = 6.0;
pub const WINDOW_S: f64 = 2.0;
pub const SAMPLE_SHARE: f64 = 0.02;
pub const MIN_WINDOWS: u64 = 3;
pub const MAX_WINDOWS: u64 = 8;
/// Rungs above this height are not probed (4K VMAF is costly) and keep the default.
pub const MAX_PROBE_HEIGHT: u32 = 1080;
pub const VMAF_SUBSAMPLE: u32 = 4;
/// A rung whose default rate reaches this share of its cap is rate-bound: the cap, not the CRF, sets its bits.
pub const CAP_BOUND: f64 = 0.85;

/// One probe encode of a rung: CRF offset from the default, measured rate and VMAF.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct Probe {
    pub crf_offset: f32,
    pub kbps: f64,
    pub vmaf: f64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RungProbes {
    pub rung: String,
    pub width: u32,
    pub height: u32,
    /// The rung's cap (0: unknown).
    #[serde(default)]
    pub cap_kbps: u32,
    pub points: Vec<Probe>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Analysis {
    /// Smallest rung first.
    pub rungs: Vec<RungProbes>,
    pub windows: usize,
    pub sampled_s: f64,
    pub elapsed_s: f64,
    pub reference: (u32, u32),
}

#[derive(Debug, Clone)]
pub struct Params {
    pub tolerance: f64,
    pub max_offset: f32,
    /// Never dropped.
    pub anchors: Vec<String>,
    /// Encoded at the default CRF elsewhere (the fast-start rung).
    pub fixed: Vec<String>,
}

impl Default for Params {
    fn default() -> Self {
        Params { tolerance: DEFAULT_TOLERANCE, max_offset: PROBE_STEP, anchors: vec!["360p".into(), "720p".into()], fixed: vec!["360p".into()] }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RungPlan {
    pub crf_offset: f32,
    pub est_kbps: u32,
    pub est_vmaf: f64,
    /// What the default ladder would give this rung (offset 0).
    pub default_kbps: u32,
    pub default_vmaf: f64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AnalysisSummary {
    pub windows: usize,
    pub sampled_s: f64,
    pub elapsed_s: f64,
    pub reference: [u32; 2],
}

/// A per-asset ladder: H.264 base rung names; AV1 twins follow (see the module docs).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Plan {
    pub version: u32,
    pub status: String,
    pub rungs: BTreeMap<String, RungPlan>,
    pub dropped: Vec<String>,
    pub tolerance: f64,
    pub analysis: AnalysisSummary,
}

impl Plan {
    /// The plan stored on a revision's ladder spec, if one was made.
    pub fn from_spec(spec: &Value) -> Option<Plan> {
        let p: Plan = serde_json::from_value(spec.get("per_title")?.clone()).ok()?;
        (p.status == "planned").then_some(p)
    }

    /// Whether the ladder builds `rung` (either family) at ingest or on demand.
    pub fn keeps(&self, rung: &str) -> bool {
        !self.dropped.iter().any(|d| d == ladder::split_name(rung).1)
    }

    pub fn crf_offset(&self, rung: &str) -> f32 {
        self.rungs.get(ladder::split_name(rung).1).map_or(0.0, |r| r.crf_offset)
    }
}

/// Whether the rungs named by `spec` include `rung` once its per-title plan (if any) is applied.
pub fn keeps(spec: &Value, rung: &str) -> bool {
    Plan::from_spec(spec).is_none_or(|p| p.keeps(rung))
}

/// The marker stored when analysis fails: the default ladder is used.
pub fn failed(error: &str) -> Value {
    serde_json::json!({"version": PLAN_VERSION, "status": "failed", "error": error})
}

/// Rate and VMAF at `offset`: VMAF linear and rate log-linear between probes, clamped at the ends.
pub fn at(points: &[Probe], offset: f32) -> (f64, f64) {
    let (Some(first), Some(last)) = (points.first(), points.last()) else { return (0.0, 0.0) };
    if offset <= first.crf_offset {
        return (first.kbps, first.vmaf);
    }
    for w in points.windows(2) {
        let (a, b) = (w[0], w[1]);
        if offset <= b.crf_offset {
            let t = (offset - a.crf_offset) as f64 / (b.crf_offset - a.crf_offset) as f64;
            let kbps = (a.kbps.max(1e-3).ln() * (1.0 - t) + b.kbps.max(1e-3).ln() * t).exp();
            return (kbps, a.vmaf + (b.vmaf - a.vmaf) * t);
        }
    }
    (last.kbps, last.vmaf)
}

/// The largest offset in [0, max] (0.5 steps) whose VMAF meets `target`; 0 when none does.
fn offset_for(points: &[Probe], target: f64, max: f32) -> f32 {
    let steps = (max * 2.0).floor() as i32;
    (0..=steps).rev().map(|s| s as f32 / 2.0).find(|o| at(points, *o).1 >= target - 1e-6).unwrap_or(0.0)
}

/// Choose the ladder for probe results `a` (see the module docs). Deterministic.
pub fn choose(a: &Analysis, p: &Params) -> Plan {
    let mut kept: Vec<(usize, f64)> = vec![];
    let mut dropped = vec![];
    for (i, r) in a.rungs.iter().enumerate() {
        let q = at(&r.points, 0.0).1;
        let protected = kept.is_empty() || p.anchors.contains(&r.rung);
        if !protected
            && let Some((l, target)) = kept.last_mut()
            && at(&a.rungs[*l].points, 0.0).1 >= q - p.tolerance
        {
            *target = target.max(q - p.tolerance);
            dropped.push(r.rung.clone());
            continue;
        }
        kept.push((i, q - p.tolerance));
    }
    let round2 = |v: f64| (v * 100.0).round() / 100.0;
    let rungs = kept
        .into_iter()
        .map(|(i, target)| {
            let r = &a.rungs[i];
            let bound = r.cap_kbps > 0 && at(&r.points, 0.0).0 >= CAP_BOUND * r.cap_kbps as f64;
            let off = if p.fixed.contains(&r.rung) || bound { 0.0 } else { offset_for(&r.points, target, p.max_offset) };
            let (kbps, vmaf) = at(&r.points, off);
            let (dk, dv) = at(&r.points, 0.0);
            let plan = RungPlan { crf_offset: off, est_kbps: kbps.round() as u32, est_vmaf: round2(vmaf), default_kbps: dk.round() as u32, default_vmaf: round2(dv) };
            (r.rung.clone(), plan)
        })
        .collect();
    Plan {
        version: PLAN_VERSION,
        status: "planned".into(),
        rungs,
        dropped,
        tolerance: p.tolerance,
        analysis: AnalysisSummary { windows: a.windows, sampled_s: round2(a.sampled_s), elapsed_s: round2(a.elapsed_s), reference: [a.reference.0, a.reference.1] },
    }
}

/// Analysis windows `(start_frame, frames)` for `total_frames` at `fps`: the whole asset when short.
pub fn windows(total_frames: u64, fps: f64) -> Vec<(u64, u64)> {
    let win = ((WINDOW_S * fps).round() as u64).max(1);
    let duration = total_frames as f64 / fps;
    let n = ((duration * SAMPLE_SHARE / WINDOW_S).ceil() as u64).clamp(MIN_WINDOWS, MAX_WINDOWS);
    if n * win >= total_frames {
        return vec![(0, total_frames)];
    }
    // Evenly spread, clear of the last second (the probed duration may overstate the frames).
    let span = total_frames.saturating_sub(win + fps.round() as u64);
    (0..n).map(|k| (span * (2 * k + 1) / (2 * n), win)).collect()
}

/// A rung to probe: its output size and default cap.
#[derive(Debug, Clone)]
pub struct ProbeTarget {
    pub rung: String,
    pub width: u32,
    pub height: u32,
    pub cap_kbps: u32,
    /// Encoded at the default CRF whatever the plan (the fast-start rung): probed once.
    pub fixed: bool,
}

/// One ffmpeg pass scoring `files` (frames `[start, start + frames)` of `src`) against the source at `reference`.
pub fn vmaf_args(src: &Source, grid: &Grid, start_frame: u64, frames: u64, reference: (u32, u32), files: &[String], logs: &[String]) -> Vec<String> {
    let n = files.len();
    let mut a: Vec<String> = ["-hide_banner", "-v", "error", "-nostdin", "-y"].map(String::from).to_vec();
    for f in files {
        a.extend(["-i".to_string(), f.clone()]);
    }
    a.extend(input_args(src, crate::ffmpeg::seek_args(start_frame, grid.fps)).into_iter().skip(5));
    let (w, h) = reference;
    let tail = format!("scale={w}:{h}:flags=bicubic,setsar=1,format=yuv420p,settb={}/{},setpts=N", grid.fps.den, grid.fps.num);
    let vi = src.video_stream.unwrap_or(0);
    let labels: String = (0..n).map(|i| format!("[r{i}]")).collect();
    let mut g = format!("[{n}:{vi}]{},trim=end_frame={frames},{tail},split={n}{labels}", decode_chain(src, grid.fps));
    let threads = (16 / n.max(1)).max(2);
    for (i, log) in logs.iter().enumerate() {
        g.push_str(&format!(
            ";[{i}:v]trim=end_frame={frames},{tail}[d{i}];[d{i}][r{i}]libvmaf=log_fmt=json:log_path={log}:n_subsample={VMAF_SUBSAMPLE}:n_threads={threads}[m{i}]"
        ));
    }
    a.extend(["-filter_complex".to_string(), g]);
    for i in 0..n {
        a.extend(["-map".to_string(), format!("[m{i}]")]);
    }
    a.extend(["-f", "null", "-"].map(String::from));
    a
}

/// Mean VMAF from a libvmaf JSON log.
pub fn parse_vmaf_log(json: &str) -> Option<f64> {
    serde_json::from_str::<Value>(json).ok()?["pooled_metrics"]["vmaf"]["mean"].as_f64()
}

/// Score `files` (relative to `dir`) against frames `[start, start + frames)` of the source.
#[allow(clippy::too_many_arguments)]
pub async fn vmaf_many(
    ffmpeg: &str,
    src: &Source,
    grid: &Grid,
    start_frame: u64,
    frames: u64,
    reference: (u32, u32),
    files: &[String],
    dir: &Path,
    timeout: Duration,
) -> anyhow::Result<Vec<f64>> {
    let logs: Vec<String> = (0..files.len()).map(|i| format!("vmaf_{i}.json")).collect();
    run_ffmpeg(ffmpeg, &vmaf_args(src, grid, start_frame, frames, reference, files, &logs), dir, timeout).await?;
    logs.iter()
        .map(|l| {
            let j = std::fs::read_to_string(dir.join(l))?;
            let _ = std::fs::remove_file(dir.join(l));
            parse_vmaf_log(&j).ok_or_else(|| anyhow::anyhow!("no VMAF in {l}"))
        })
        .collect()
}

/// The first pass: probe every target over the analysis windows (see the module docs). `scratch` must exist.
#[allow(clippy::too_many_arguments)]
pub async fn analyze(
    ffmpeg: &str,
    src: &Source,
    grid: &Grid,
    total_frames: u64,
    targets: &[ProbeTarget],
    x: &X264Settings,
    scratch: &Path,
    timeout: Duration,
) -> anyhow::Result<Analysis> {
    let started = Instant::now();
    let targets: Vec<&ProbeTarget> = targets.iter().filter(|t| t.height <= MAX_PROBE_HEIGHT).collect();
    let top = targets.iter().max_by_key(|t| t.width * t.height).ok_or_else(|| anyhow::anyhow!("nothing to probe"))?;
    let reference = (top.width, top.height);
    let fps = grid.fps.as_f64();
    let wins = windows(total_frames, fps);
    // Probes (target, offset); a fixed rung only needs its default point. Per probe: bytes, VMAF x frames, frames.
    let probes: Vec<(usize, f32)> = targets
        .iter()
        .enumerate()
        .flat_map(|(i, t)| if t.fixed { vec![(i, 0.0)] } else { vec![(i, 0.0), (i, PROBE_STEP)] })
        .collect();
    let mut acc = vec![(0u64, 0f64, 0u64); probes.len()];
    for (w, &(start, frames)) in wins.iter().enumerate() {
        let outs: Vec<VideoOut> = probes
            .iter()
            .enumerate()
            .map(|(k, (i, _))| {
                let t = targets[*i];
                VideoOut { width: t.width, height: t.height, cap_kbps: t.cap_kbps, path: format!("w{w}_{k}.mp4"), encoder: VideoEncoder::X264, hdr: None }
            })
            .collect();
        let offs: Vec<f32> = probes.iter().map(|p| p.1).collect();
        run_ffmpeg(ffmpeg, &ladder_chunk_args_tuned(src, grid, start, frames, &outs, x, &offs), scratch, timeout).await?;
        let files: Vec<String> = outs.iter().map(|o| o.path.clone()).collect();
        let scores = vmaf_many(ffmpeg, src, grid, start, frames, reference, &files, scratch, timeout).await?;
        for ((f, v), e) in files.iter().zip(scores).zip(acc.iter_mut()) {
            let size = std::fs::metadata(scratch.join(f))?.len();
            let _ = std::fs::remove_file(scratch.join(f));
            *e = (e.0 + size, e.1 + v * frames as f64, e.2 + frames);
        }
    }
    let mut rungs: Vec<RungProbes> = targets
        .iter()
        .enumerate()
        .map(|(i, t)| RungProbes {
            rung: t.rung.clone(),
            width: t.width,
            height: t.height,
            cap_kbps: t.cap_kbps,
            points: probes
                .iter()
                .zip(&acc)
                .filter(|((j, _), _)| *j == i)
                .map(|((_, off), (bytes, vf, frames))| Probe {
                    crf_offset: *off,
                    kbps: *bytes as f64 * 8.0 / (*frames.max(&1) as f64 / fps) / 1000.0,
                    vmaf: vf / *frames.max(&1) as f64,
                })
                .collect(),
        })
        .collect();
    rungs.sort_by_key(|r| (r.height, r.width));
    let sampled: u64 = wins.iter().map(|w| w.1).sum();
    Ok(Analysis { rungs, windows: wins.len(), sampled_s: sampled as f64 / fps, elapsed_s: started.elapsed().as_secs_f64(), reference })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rp(rung: &str, h: u32, q0: f64, k0: f64, q6: f64, k6: f64) -> RungProbes {
        let p = |o, k, v| Probe { crf_offset: o, kbps: k, vmaf: v };
        RungProbes { rung: rung.into(), width: h * 16 / 9, height: h, cap_kbps: 0, points: vec![p(0.0, k0, q0), p(6.0, k6, q6)] }
    }

    fn analysis(rungs: Vec<RungProbes>) -> Analysis {
        Analysis { rungs, windows: 3, sampled_s: 6.0, elapsed_s: 1.0, reference: (1920, 1080) }
    }

    /// Film-like: every rung adds quality and VMAF falls fast with CRF: nothing dropped, small trims.
    fn film() -> Analysis {
        analysis(vec![
            rp("240p", 240, 41.0, 400.0, 28.0, 230.0),
            rp("360p", 360, 65.0, 750.0, 52.0, 420.0),
            rp("480p", 480, 78.0, 1160.0, 66.0, 660.0),
            rp("720p", 720, 89.6, 2100.0, 80.5, 1200.0),
            rp("1080p", 1080, 96.9, 4000.0, 90.5, 2300.0),
        ])
    }

    /// An upscaled 480p source: 720p and 1080p add nothing; quality saturates.
    fn soft() -> Analysis {
        analysis(vec![
            rp("240p", 240, 70.0, 150.0, 62.0, 90.0),
            rp("360p", 360, 88.0, 300.0, 84.0, 170.0),
            rp("480p", 480, 95.0, 500.0, 93.5, 280.0),
            rp("720p", 720, 95.6, 900.0, 94.8, 500.0),
            rp("1080p", 1080, 95.9, 1600.0, 95.3, 900.0),
        ])
    }

    #[test]
    fn interpolation_is_linear_in_vmaf_and_log_rate() {
        let p = rp("x", 720, 90.0, 2000.0, 84.0, 1000.0).points;
        assert_eq!(at(&p, 0.0), (2000.0, 90.0));
        let (k, v) = at(&p, 3.0);
        assert!((k - 1414.2).abs() < 0.1 && (v - 87.0).abs() < 1e-9, "{k} {v}");
        assert_eq!(at(&p, 9.0), (1000.0, 84.0), "clamped");
        assert_eq!(offset_for(&p, 89.0, 6.0), 1.0);
        assert_eq!(offset_for(&p, 95.0, 6.0), 0.0, "unreachable targets keep the default");
    }

    #[test]
    fn film_keeps_every_rung_with_small_trims() {
        let plan = choose(&film(), &Params::default());
        assert!(plan.dropped.is_empty(), "{plan:?}");
        assert_eq!(plan.rungs.len(), 5);
        assert_eq!(plan.rungs["360p"].crf_offset, 0.0, "fast-start rung is fixed");
        for (name, r) in &plan.rungs {
            assert!(r.est_vmaf >= r.default_vmaf - DEFAULT_TOLERANCE - 1e-9 && r.est_kbps <= r.default_kbps, "{name}: {r:?}");
        }
        assert_eq!((plan.rungs["720p"].crf_offset, plan.rungs["1080p"].crf_offset), (0.5, 0.5));
    }

    #[test]
    fn soft_source_drops_rungs_but_keeps_anchors_and_floor() {
        let plan = choose(&soft(), &Params::default());
        assert_eq!(plan.dropped, ["1080p"]);
        let kept: Vec<&str> = plan.rungs.keys().map(|s| s.as_str()).collect();
        assert_eq!(kept, ["240p", "360p", "480p", "720p"]);
        // 720p serves 1080p's viewers too: its target is the stricter one.
        let r = &plan.rungs["720p"];
        assert_eq!(r.crf_offset, 5.0);
        assert!(r.est_vmaf >= 95.9 - DEFAULT_TOLERANCE - 1e-9, "{r:?}");
        assert!(plan.keeps("480p") && !plan.keeps("1080p") && !plan.keeps("av1_1080p") && plan.keeps("av1_720p"));
        assert_eq!(plan.crf_offset("av1_720p"), 5.0);
        assert_eq!(plan.crf_offset("1440p"), 0.0, "not probed: default");
        // Without the 720p anchor, 720p itself would go too.
        let p = Params { anchors: vec!["360p".into()], ..Params::default() };
        assert_eq!(choose(&soft(), &p).dropped, ["720p", "1080p"]);
    }

    #[test]
    fn noisy_top_rung_no_better_than_the_one_below_is_dropped() {
        let a = analysis(vec![rp("360p", 360, 30.0, 800.0, 25.0, 800.0), rp("720p", 720, 45.0, 3000.0, 40.0, 3000.0), rp("1080p", 1080, 42.0, 5000.0, 39.0, 5000.0)]);
        let plan = choose(&a, &Params::default());
        assert_eq!(plan.dropped, ["1080p"]);
        assert_eq!(plan.rungs["720p"].crf_offset, 1.0);
        // With caps known, both are rate-bound: the CRF stays (it would not change the bits).
        let mut a = a;
        for (r, cap) in a.rungs.iter_mut().zip([800, 3000, 5000]) {
            r.cap_kbps = cap;
        }
        assert_eq!(choose(&a, &Params::default()).rungs["720p"].crf_offset, 0.0);
    }

    #[test]
    fn plan_is_deterministic_and_round_trips_through_the_spec() {
        let (a, b) = (choose(&soft(), &Params::default()), choose(&soft(), &Params::default()));
        assert_eq!(a, b);
        let spec = serde_json::json!({"rungs": ["240p"], "per_title": a});
        assert_eq!(Plan::from_spec(&spec), Some(b));
        assert!(!keeps(&spec, "1080p") && keeps(&spec, "720p"));
        assert!(keeps(&serde_json::json!({"rungs": []}), "1080p"), "no plan: everything");
        let f = serde_json::json!({"per_title": failed("boom")});
        assert!(Plan::from_spec(&f).is_none() && keeps(&f, "1080p"), "a failed analysis keeps the default ladder");
    }

    #[test]
    fn windows_are_bounded() {
        assert_eq!(windows(96, 24.0), vec![(0, 96)], "4 s: whole");
        assert_eq!(windows(240, 24.0).len(), 3);
        let w = windows(24 * 600, 24.0);
        assert_eq!(w.len(), 6, "2% of 10 min in 2 s windows");
        assert!(w.iter().all(|(s, f)| *f == 48 && s + f <= 24 * 599));
        assert_eq!(windows(24 * 7200, 24.0).len(), MAX_WINDOWS as usize);
        assert_eq!(windows(24 * 60, 24.0).len(), MIN_WINDOWS as usize);
    }

    #[test]
    fn vmaf_pass_scores_every_probe_against_the_source() {
        let src = Source { url: "in.mp4".into(), input_options: vec![], demuxer: "mov".into(), video_stream: Some(0), hdr_transfer: None };
        let grid = Grid { fps: crate::plan::Rational { num: 24, den: 1 }, gop_frames: 48, timescale: 24_000 };
        let a = vmaf_args(&src, &grid, 48, 48, (1920, 800), &["a.mp4".into(), "b.mp4".into()], &["l0.json".into(), "l1.json".into()]);
        let j = a.join(" ");
        assert!(j.contains("-i a.mp4 -i b.mp4 -protocol_whitelist"), "{j}");
        assert!(j.contains("-f mov -ss 1.979167 -i in.mp4"), "{j}");
        let g = &a[a.iter().position(|x| x == "-filter_complex").unwrap() + 1];
        assert!(g.starts_with("[2:0]setpts=PTS-STARTPTS,fps=fps=24/1,trim=end_frame=48,scale=1920:800"), "{g}");
        assert!(g.contains("[d1][r1]libvmaf=log_fmt=json:log_path=l1.json:n_subsample=4"), "{g}");
        assert_eq!(parse_vmaf_log(r#"{"pooled_metrics": {"vmaf": {"mean": 93.5}}}"#), Some(93.5));
    }
}
