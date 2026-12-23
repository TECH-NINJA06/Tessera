//! `tessera-e11`: Phase 4 per-title ladders, measured. For every asset in a folder: the default ladder and the
//! per-title ladder, encoded with the production commands, their bytes and VMAF, and the analysis cost.

use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use clap::Parser;
use serde_json::{Value, json};
use tessera_encode::encoders::VideoEncoder;
use tessera_encode::ffmpeg::X264Settings;
use tessera_encode::job::{self, Grid, Source, VideoOut};
use tessera_encode::ladder::{self, VideoCodec};
use tessera_encode::pertitle::{self, Params, Plan, ProbeTarget};
use tessera_encode::plan::{Rational, frames_for};
use tessera_encode::probe::{self, MediaInfo, ProbeCommand};

#[derive(Parser)]
#[command(about = "Phase 4 E11: per-title ladder savings at equal VMAF")]
struct Args {
    /// A folder of source files (scales to any number of assets).
    #[arg(long, default_value = "D:/tessera-media/per-title/corpus")]
    corpus: PathBuf,
    #[arg(long, default_value = "D:/tessera-media/per-title/work")]
    work: PathBuf,
    #[arg(long, default_value = "experiments/per-title/results")]
    out: PathBuf,
    /// Build the varied-complexity corpus first (film segments, soft, grain, 720p, synthetic).
    #[arg(long)]
    generate: bool,
    /// Film sources the corpus cuts segments from.
    #[arg(long, default_value = "D:/tessera-media/e1/src")]
    films: PathBuf,
    #[arg(long)]
    limit: Option<usize>,
    #[arg(long, default_value_t = pertitle::DEFAULT_TOLERANCE)]
    tolerance: f64,
    #[arg(long, default_value = "faster")]
    preset: String,
    #[arg(long, default_value = "veryfast")]
    fast_start_preset: String,
    /// Also measure the AV1 family (libaom realtime), on every Nth asset (0: never).
    #[arg(long, default_value_t = 0)]
    av1_every: usize,
}

const TIMEOUT: Duration = Duration::from_secs(1800);

fn x264(preset: &str) -> X264Settings {
    X264Settings { preset: preset.into(), crf: 23.0, ..Default::default() }
}

async fn ffmpeg(args: &[String], cwd: &Path) -> anyhow::Result<f64> {
    Ok(tessera_encode::run::run_ffmpeg("ffmpeg", args, cwd, TIMEOUT).await?.wall.as_secs_f64())
}

/// (name, inputs, filter) of every generated corpus asset; 8 s each.
fn corpus_recipes(films: &Path) -> Vec<(String, Vec<String>, String)> {
    let tos = films.join("tears_of_steel_1080p.mov").display().to_string();
    let bbb = films.join("bbb_sunflower_1080p_60fps_normal.mp4").display().to_string();
    let cut = |f: &str, at: u32| vec!["-ss".to_string(), at.to_string(), "-i".into(), f.to_string()];
    let lavfi = |g: &str| vec!["-f".to_string(), "lavfi".into(), "-i".into(), g.to_string()];
    let mut v = vec![];
    for at in [60, 120, 180, 240, 300, 360, 420, 480, 540, 600, 660, 700] {
        v.push((format!("film_tos_{at}"), cut(&tos, at), "null".to_string()));
    }
    for at in [30, 90, 150, 210, 270, 330, 390, 450, 510, 570] {
        v.push((format!("film_bbb_{at}"), cut(&bbb, at), "null".to_string()));
    }
    for (f, n, at, w) in [(&tos, "tos", 100, 640), (&tos, "tos", 250, 960), (&tos, "tos", 400, 640), (&bbb, "bbb", 60, 640), (&bbb, "bbb", 200, 960), (&bbb, "bbb", 350, 854)] {
        v.push((format!("soft_{n}_{at}_{w}"), cut(f, at), format!("scale={w}:-2,scale=1920:-2:flags=bicubic")));
    }
    for (f, n, at) in [(&tos, "tos", 150), (&tos, "tos", 450), (&bbb, "bbb", 100), (&bbb, "bbb", 300)] {
        v.push((format!("grain_{n}_{at}"), cut(f, at), "noise=alls=14:allf=t+u".to_string()));
    }
    for (f, n, at) in [(&tos, "tos", 200), (&tos, "tos", 500), (&bbb, "bbb", 250), (&bbb, "bbb", 550)] {
        v.push((format!("hd720_{n}_{at}"), cut(f, at), "scale=1280:-2,fps=30".to_string()));
    }
    for (n, g) in [
        ("testsrc2", "testsrc2=s=1920x1080:r=30"),
        ("testsrc", "testsrc=s=1920x1080:r=30"),
        ("bars", "smptehdbars=s=1920x1080:r=30"),
        ("mandelbrot", "mandelbrot=s=1920x1080:r=25"),
        ("cellauto", "cellauto=s=1920x1080:rule=110:r=30"),
        ("life", "life=s=1920x1080:mold=10:r=30:ratio=0.1:death_color=#C83232:life_color=#00ff00"),
        ("gradients", "gradients=s=1920x1080:r=30:speed=0.02"),
        ("noise", "color=c=gray:s=1920x1080:r=30,noise=alls=40:allf=t"),
    ] {
        v.push((format!("synth_{n}"), lavfi(g), "null".to_string()));
    }
    v.push(("synth_slide".into(), vec!["-loop".into(), "1".into(), "-framerate".into(), "24".into(), "-i".into(), "still.png".into()], "null".into()));
    v.push(("synth_kenburns".into(), vec!["-loop".into(), "1".into(), "-framerate".into(), "24".into(), "-i".into(), "still.png".into()], "zoompan=z='min(zoom+0.0015,1.5)':d=1:s=1920x800:fps=24".into()));
    v
}

async fn generate(a: &Args) -> anyhow::Result<()> {
    std::fs::create_dir_all(&a.corpus)?;
    let tos = a.films.join("tears_of_steel_1080p.mov").display().to_string();
    let still = a.corpus.join("still.png");
    if !still.exists() {
        let args: Vec<String> = ["-hide_banner", "-v", "error", "-y", "-ss", "330", "-i", &tos, "-frames:v", "1", "still.png"].map(String::from).to_vec();
        ffmpeg(&args, &a.corpus).await?;
    }
    for (name, input, filter) in corpus_recipes(&a.films) {
        let out = a.corpus.join(format!("{name}.mp4"));
        if out.exists() {
            continue;
        }
        let mut args: Vec<String> = ["-hide_banner", "-v", "error", "-y"].map(String::from).to_vec();
        args.extend(input);
        args.extend(["-t", "8", "-an", "-vf", &format!("{filter},format=yuv420p"), "-c:v", "libx264", "-preset", "veryfast", "-crf", "10"].map(String::from));
        args.push(format!("{name}.mp4"));
        ffmpeg(&args, &a.corpus).await?;
        println!("generated {name}");
    }
    let _ = std::fs::remove_file(still);
    Ok(())
}

/// One encoded rung: name, bytes, kbps, VMAF.
#[derive(Debug, Clone)]
struct Enc {
    rung: String,
    bytes: u64,
    kbps: f64,
    vmaf: f64,
}

struct Ctx {
    src: Source,
    grid: Grid,
    frames: u64,
    reference: (u32, u32),
    dir: PathBuf,
}

/// Encode `rungs` (name, size, cap, crf offset) in one process, then score them; files are deleted after.
async fn encode_and_score(c: &Ctx, tag: &str, rungs: &[(String, u32, u32, u32, f32)], x: &X264Settings, enc: VideoEncoder) -> anyhow::Result<(Vec<Enc>, f64)> {
    if rungs.is_empty() {
        return Ok((vec![], 0.0));
    }
    let outs: Vec<VideoOut> = rungs
        .iter()
        .map(|(n, w, h, cap, _)| VideoOut { width: *w, height: *h, cap_kbps: *cap, path: format!("{tag}_{n}.mp4"), encoder: enc, hdr: None })
        .collect();
    let offs: Vec<f32> = rungs.iter().map(|r| r.4).collect();
    let secs = ffmpeg(&job::ladder_chunk_args_tuned(&c.src, &c.grid, 0, c.frames, &outs, x, &offs), &c.dir).await?;
    let files: Vec<String> = outs.iter().map(|o| o.path.clone()).collect();
    let scores = pertitle::vmaf_many("ffmpeg", &c.src, &c.grid, 0, c.frames, c.reference, &files, &c.dir, TIMEOUT).await?;
    let dur = c.frames as f64 / c.grid.fps.as_f64();
    let mut v = vec![];
    for ((r, f), q) in rungs.iter().zip(&files).zip(scores) {
        let bytes = std::fs::metadata(c.dir.join(f))?.len();
        let _ = std::fs::remove_file(c.dir.join(f));
        v.push(Enc { rung: r.0.clone(), bytes, kbps: bytes as f64 * 8.0 / dur / 1000.0, vmaf: q });
    }
    Ok((v, secs))
}

/// Bjøntegaard-style rate difference of `b` vs `a` over their shared VMAF range (piecewise linear in log rate).
fn bd_rate(a: &[Enc], b: &[Enc]) -> Option<f64> {
    let curve = |v: &[Enc]| {
        let mut p: Vec<(f64, f64)> = v.iter().map(|e| (e.kbps.ln(), e.vmaf)).collect();
        p.sort_by(|x, y| x.0.total_cmp(&y.0));
        let mut env: Vec<(f64, f64)> = vec![];
        for q in p {
            if env.last().is_none_or(|l| q.1 > l.1) {
                env.push(q);
            }
        }
        env
    };
    let (ca, cb) = (curve(a), curve(b));
    let lo = ca.first()?.1.max(cb.first()?.1);
    let hi = ca.last()?.1.min(cb.last()?.1);
    if ca.len() < 2 || cb.len() < 2 || hi - lo < 0.5 {
        return None;
    }
    let rate_at = |c: &[(f64, f64)], q: f64| {
        let i = c.windows(2).position(|w| q <= w[1].1).unwrap_or(c.len() - 2);
        let (p0, p1) = (c[i], c[i + 1]);
        p0.0 + (p1.0 - p0.0) * (q - p0.1) / (p1.1 - p0.1)
    };
    let n = 200;
    let mean: f64 = (0..=n).map(|k| lo + (hi - lo) * k as f64 / n as f64).map(|q| rate_at(&cb, q) - rate_at(&ca, q)).sum::<f64>() / (n + 1) as f64;
    Some(mean.exp() - 1.0)
}

/// For every default rung, the best per-title VMAF at no more bandwidth, minus the default rung's VMAF.
fn matched_deltas(fixed: &[Enc], pt: &[Enc]) -> Vec<(String, f64)> {
    fixed
        .iter()
        .map(|f| {
            let best = pt.iter().filter(|p| p.kbps <= f.kbps * 1.02).map(|p| p.vmaf).fold(f64::NAN, f64::max);
            let q = if best.is_nan() { pt.iter().map(|p| p.vmaf).fold(f64::INFINITY, f64::min) } else { best };
            (f.rung.clone(), q - f.vmaf)
        })
        .collect()
}

fn encs_json(v: &[Enc]) -> Value {
    v.iter().map(|e| json!({"rung": e.rung, "bytes": e.bytes, "kbps": (e.kbps * 10.0).round() / 10.0, "vmaf": (e.vmaf * 100.0).round() / 100.0})).collect()
}

async fn measure(a: &Args, path: &Path, av1: bool) -> anyhow::Result<Value> {
    let input = path.display().to_string();
    let json = probe::run_ffprobe(&ProbeCommand::default(), &input).await?.map_err(|r| anyhow::anyhow!("{}", r.detail))?;
    let info: MediaInfo = probe::analyze(&json).map_err(|r| anyhow::anyhow!("{}", r.detail))?;
    let v = info.video.clone().ok_or_else(|| anyhow::anyhow!("no video"))?;
    let fps: Rational = job::output_frame_rate(&v.frame_rate, &v.avg_frame_rate, v.vfr_suspected);
    let grid = Grid { fps, gop_frames: frames_for(2.0, fps).max(1), timescale: (fps.num * 1000) as u32 };
    let frames = (info.duration_s * fps.as_f64()).floor() as u64;
    let dir = a.work.join(path.file_stem().unwrap_or_default());
    std::fs::create_dir_all(&dir)?;
    let src = Source { url: input, input_options: vec![], demuxer: info.demuxer.clone(), video_stream: Some(v.index), hdr_transfer: None };
    // The default ladder's rungs that fit the source, smallest first.
    let rungs: Vec<(String, u32, u32, u32)> = ladder::default_ladder()
        .into_iter()
        .filter(|r| !r.opt_in)
        .filter_map(|r| ladder::output_size(&r, v.display_width, v.display_height).map(|(w, h)| (r.name, w, h, r.video_cap_kbps)))
        .collect();
    let top = rungs.last().ok_or_else(|| anyhow::anyhow!("smaller than 240p"))?;
    let c = Ctx { src, grid, frames, reference: (top.1, top.2), dir: dir.clone() };
    let fs = x264(&a.fast_start_preset);
    let lx = x264(&a.preset);
    let fast = |r: &(String, u32, u32, u32)| r.0 == "360p";
    let with = |rs: Vec<&(String, u32, u32, u32)>, off: &dyn Fn(&str) -> f32| -> Vec<(String, u32, u32, u32, f32)> {
        rs.into_iter().map(|r| (r.0.clone(), r.1, r.2, r.3, off(&r.0))).collect()
    };

    // Default ladder: 360p from fast-start, the rest from the ladder step.
    let (mut fixed, fs_s) = encode_and_score(&c, "fixed", &with(rungs.iter().filter(|r| fast(r)).collect(), &|_| 0.0), &fs, VideoEncoder::X264).await?;
    let (rest, ladder_s) = encode_and_score(&c, "fixed", &with(rungs.iter().filter(|r| !fast(r)).collect(), &|_| 0.0), &lx, VideoEncoder::X264).await?;
    fixed.extend(rest);
    let order = |v: &mut Vec<Enc>| v.sort_by_key(|e| ladder::by_name(&e.rung).map(|r| r.height).unwrap_or(0));
    order(&mut fixed);

    // First pass, plan, per-title ladder (rungs at offset 0 are the default encodes, reused).
    let targets: Vec<ProbeTarget> = rungs.iter().map(|r| ProbeTarget { rung: r.0.clone(), width: r.1, height: r.2, cap_kbps: r.3, fixed: r.0 == "360p" }).collect();
    let analysis = pertitle::analyze("ffmpeg", &c.src, &c.grid, frames, &targets, &lx, &dir, TIMEOUT).await?;
    let plan: Plan = pertitle::choose(&analysis, &Params { tolerance: a.tolerance, ..Params::default() });
    let changed: Vec<&(String, u32, u32, u32)> = rungs.iter().filter(|r| plan.keeps(&r.0) && plan.crf_offset(&r.0) != 0.0).collect();
    let (new, _) = encode_and_score(&c, "pt", &with(changed, &|n| plan.crf_offset(n)), &lx, VideoEncoder::X264).await?;
    let mut pt: Vec<Enc> = fixed.iter().filter(|e| plan.keeps(&e.rung) && plan.crf_offset(&e.rung) == 0.0).cloned().collect();
    pt.extend(new);
    order(&mut pt);

    let bytes = |v: &[Enc]| v.iter().map(|e| e.bytes).sum::<u64>();
    let (bf, bp) = (bytes(&fixed), bytes(&pt));
    let deltas = matched_deltas(&fixed, &pt);
    let mut out = json!({
        "asset": path.file_stem().unwrap_or_default().to_string_lossy(),
        "class": path.file_stem().unwrap_or_default().to_string_lossy().split('_').next().unwrap_or(""),
        "width": v.display_width, "height": v.display_height, "fps": fps.as_f64(), "duration_s": info.duration_s,
        "fixed": encs_json(&fixed), "per_title": encs_json(&pt),
        "plan": plan, "analysis": analysis,
        "bytes_fixed": bf, "bytes_per_title": bp, "savings": 1.0 - bp as f64 / bf as f64,
        "top_vmaf_delta": pt.last().map(|e| e.vmaf).unwrap_or(0.0) - fixed.last().map(|e| e.vmaf).unwrap_or(0.0),
        "matched_deltas": deltas.iter().map(|(r, d)| json!({"rung": r, "delta": (d * 100.0).round() / 100.0})).collect::<Vec<_>>(),
        "min_matched_delta": deltas.iter().map(|d| d.1).fold(f64::INFINITY, f64::min),
        "mean_matched_delta": deltas.iter().map(|d| d.1).sum::<f64>() / deltas.len().max(1) as f64,
        "bd_rate": bd_rate(&fixed, &pt),
        "fast_start_s": fs_s, "ladder_s": ladder_s, "analysis_s": analysis.elapsed_s, "sampled_s": analysis.sampled_s,
    });

    if av1 {
        // AV1 family: every rung from the ladder step; the per-title plan's drops and offsets carry over.
        let ar: Vec<(String, u32, u32, u32)> = rungs
            .iter()
            .map(|r| (ladder::rung_name(VideoCodec::Av1, &r.0), r.1, r.2, r.3 * ladder::AV1_CAP_PERCENT / 100))
            .collect();
        let (mut af, av1_s) = encode_and_score(&c, "afixed", &with(ar.iter().collect(), &|_| 0.0), &lx, VideoEncoder::Aom).await?;
        let changed: Vec<&(String, u32, u32, u32)> = ar.iter().filter(|r| plan.keeps(&r.0) && plan.crf_offset(&r.0) != 0.0).collect();
        let (new, _) = encode_and_score(&c, "apt", &with(changed, &|n| plan.crf_offset(n)), &lx, VideoEncoder::Aom).await?;
        let mut ap: Vec<Enc> = af.iter().filter(|e| plan.keeps(&e.rung) && plan.crf_offset(&e.rung) == 0.0).cloned().collect();
        ap.extend(new);
        order(&mut af);
        order(&mut ap);
        let (abf, abp) = (bytes(&af), bytes(&ap));
        let d = matched_deltas(&af, &ap);
        out["av1"] = json!({
            "fixed": encs_json(&af), "per_title": encs_json(&ap), "bytes_fixed": abf, "bytes_per_title": abp,
            "savings": 1.0 - abp as f64 / abf as f64,
            "top_vmaf_delta": ap.last().map(|e| e.vmaf).unwrap_or(0.0) - af.last().map(|e| e.vmaf).unwrap_or(0.0),
            "mean_matched_delta": d.iter().map(|x| x.1).sum::<f64>() / d.len().max(1) as f64,
            "min_matched_delta": d.iter().map(|x| x.1).fold(f64::INFINITY, f64::min),
            "bd_rate": bd_rate(&af, &ap), "encode_s": av1_s,
        });
    }
    let _ = std::fs::remove_dir_all(&dir);
    Ok(out)
}

fn stats(mut v: Vec<f64>) -> Value {
    if v.is_empty() {
        return Value::Null;
    }
    v.sort_by(f64::total_cmp);
    let n = v.len();
    let median = if n % 2 == 1 { v[n / 2] } else { (v[n / 2 - 1] + v[n / 2]) / 2.0 };
    let r = |x: f64| (x * 10_000.0).round() / 10_000.0;
    json!({"n": n, "mean": r(v.iter().sum::<f64>() / n as f64), "median": r(median), "min": r(v[0]), "max": r(v[n - 1])})
}

fn summarize(rows: &[Value], tolerance: f64) -> Value {
    let col = |rows: &[&Value], k: &str| rows.iter().filter_map(|r| r.pointer(k).and_then(Value::as_f64)).collect::<Vec<_>>();
    let all: Vec<&Value> = rows.iter().collect();
    let sum = |k: &str| col(&all, k).iter().sum::<f64>();
    let mut classes: Vec<String> = rows.iter().filter_map(|r| r["class"].as_str().map(String::from)).collect();
    classes.sort();
    classes.dedup();
    let by_class: serde_json::Map<String, Value> = classes
        .iter()
        .map(|c| {
            let rs: Vec<&Value> = rows.iter().filter(|r| r["class"] == c.as_str()).collect();
            let rung_count: Vec<f64> = rs.iter().map(|r| r["per_title"].as_array().map_or(0, |a| a.len()) as f64 - r["fixed"].as_array().map_or(0, |a| a.len()) as f64).collect();
            (c.clone(), json!({"savings": stats(col(&rs, "/savings")), "top_vmaf_delta": stats(col(&rs, "/top_vmaf_delta")),
                                "mean_matched_delta": stats(col(&rs, "/mean_matched_delta")), "rungs_removed": stats(rung_count.iter().map(|x| -x).collect())}))
        })
        .collect();
    let total_savings = 1.0 - sum("/bytes_per_title") / sum("/bytes_fixed");
    // Analysis cost: per sampled second vs the ladder's cost per source second, projected for long assets.
    let analysis_per_sampled = sum("/analysis_s") / sum("/sampled_s");
    let ladder_per_s = (sum("/ladder_s") + sum("/fast_start_s")) / sum("/duration_s");
    let projected = |d: f64| {
        let frames = (d * 24.0) as u64;
        let sampled: u64 = pertitle::windows(frames, 24.0).iter().map(|w| w.1).sum();
        analysis_per_sampled * sampled as f64 / 24.0 / (ladder_per_s * d)
    };
    let savings = stats(col(&all, "/savings"));
    let mean_delta = stats(col(&all, "/mean_matched_delta"));
    let met = savings["mean"].as_f64().unwrap_or(0.0) >= 0.20 && mean_delta["mean"].as_f64().unwrap_or(-9.0) >= -tolerance;
    json!({
        "assets": rows.len(), "tolerance": tolerance,
        "savings": savings, "total_bytes_savings": total_savings,
        "top_vmaf_delta": stats(col(&all, "/top_vmaf_delta")), "mean_matched_delta": mean_delta,
        "min_matched_delta": stats(col(&all, "/min_matched_delta")), "bd_rate": stats(col(&all, "/bd_rate")),
        "by_class": by_class,
        "analysis_overhead_measured": sum("/analysis_s") / (sum("/ladder_s") + sum("/fast_start_s")),
        "analysis_s_per_sampled_s": analysis_per_sampled, "ladder_s_per_source_s": ladder_per_s,
        "analysis_overhead_projected": {"60s": projected(60.0), "600s": projected(600.0), "3600s": projected(3600.0)},
        "av1": {"assets": col(&all, "/av1/savings").len(), "savings": stats(col(&all, "/av1/savings")),
                "top_vmaf_delta": stats(col(&all, "/av1/top_vmaf_delta")), "mean_matched_delta": stats(col(&all, "/av1/mean_matched_delta"))},
        "bar_20_percent_met": met,
    })
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let a = Args::parse();
    if a.generate {
        generate(&a).await?;
    }
    std::fs::create_dir_all(&a.out)?;
    std::fs::create_dir_all(&a.work)?;
    let rows_path = a.out.join("assets.jsonl");
    let mut rows: Vec<Value> = std::fs::read_to_string(&rows_path)
        .unwrap_or_default()
        .lines()
        .filter_map(|l| serde_json::from_str(l).ok())
        .collect();
    let mut files: Vec<PathBuf> = std::fs::read_dir(&a.corpus)?
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| p.extension().is_some_and(|e| ["mp4", "mov", "mkv", "m4v", "webm"].contains(&e.to_string_lossy().to_lowercase().as_str())))
        .collect();
    files.sort();
    if let Some(n) = a.limit {
        files.truncate(n);
    }
    for (i, f) in files.iter().enumerate() {
        let stem = f.file_stem().unwrap_or_default().to_string_lossy().to_string();
        if rows.iter().any(|r| r["asset"] == stem.as_str()) {
            continue;
        }
        let started = Instant::now();
        match measure(&a, f, a.av1_every > 0 && i % a.av1_every == 0).await {
            Ok(r) => {
                println!(
                    "{stem}: savings {:.1}%, top VMAF {:+.2}, matched {:+.2}, dropped {}, {:.0} s",
                    r["savings"].as_f64().unwrap_or(0.0) * 100.0,
                    r["top_vmaf_delta"].as_f64().unwrap_or(0.0),
                    r["mean_matched_delta"].as_f64().unwrap_or(0.0),
                    r["plan"]["dropped"],
                    started.elapsed().as_secs_f64()
                );
                use std::io::Write;
                let mut fh = std::fs::OpenOptions::new().create(true).append(true).open(&rows_path)?;
                writeln!(fh, "{r}")?;
                rows.push(r);
            }
            Err(e) => eprintln!("{stem}: FAILED {e:#}"),
        }
    }
    let s = summarize(&rows, a.tolerance);
    std::fs::write(a.out.join("summary.json"), serde_json::to_string_pretty(&s)?)?;
    println!("{}", serde_json::to_string_pretty(&s)?);
    Ok(())
}
