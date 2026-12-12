//! `tessera-e3`: Phase 0 experiment E3, "Real encode throughput and cost".
//!
//! Spec method: default ladder, x264 presets, 8 and 16 vCPU, spot and on-demand.
//! Pass: cost at or under $0.004 per media minute.
//!
//! For each CPU count, preset and concurrency, encode one full middle chunk (60 s,
//! with the amended 1.5 s warm-up and 2 s warm-down) of each test clip into all five
//! default rungs. The production command builder does it, with one decode per chunk.
//! The process is pinned to N logical processors, as a cloud machine with N vCPUs
//! would be.
//!
//! - **Speed:** media seconds delivered ÷ wall seconds (warm-up/down frames count as
//!   cost, not as output).
//! - **Cost per media minute:** hourly price ÷ (60 × speed).
//! - **Break-even speed:** hourly price ÷ (60 × budget), the speed a machine at that
//!   price must reach to meet the budget. This holds whatever the hardware is, which
//!   matters because the dev machine's cores are faster than cloud vCPUs.
//!
//! ```text
//! cargo run --release -p tessera-encode --bin tessera-e3 -- run
//! ```

use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::time::Instant;

use clap::{Parser, Subcommand};
use serde::Serialize;
use tessera_encode::ffmpeg::{RungOutput, X264Settings, chunk_encode_args, seek_args};
use tessera_encode::ladder::{self, Rung};
use tessera_encode::plan::{ChunkSpec, PlanParams, Rational, plan};
use tokio::sync::Semaphore;

#[derive(Parser)]
#[command(about = "Phase 0 E3: encode throughput and cost per media minute")]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    Run(RunArgs),
}

#[derive(clap::Args)]
struct RunArgs {
    #[arg(long, default_value = "D:/tessera-media/e1/mezz")]
    mezz: PathBuf,
    #[arg(long, default_value = "D:/tessera-media/e3/work")]
    work: PathBuf,
    #[arg(long, default_value = "experiments/E3-encode-cost/results")]
    out: PathBuf,
    /// Test clips (mezzanine file stems): live action, animation, 1080p60.
    #[arg(long, value_delimiter = ',', default_value = "tos-2,sintel-3,bbb60-2")]
    clips: Vec<String>,
    #[arg(
        long,
        value_delimiter = ',',
        default_value = "veryfast,faster,fast,medium"
    )]
    presets: Vec<String>,
    /// Logical processors to pin to (simulated vCPUs).
    #[arg(long, value_delimiter = ',', default_value = "8,16")]
    cpus: Vec<usize>,
    /// Concurrent chunk encodes per machine.
    #[arg(long, value_delimiter = ',', default_value = "1,2")]
    parallel: Vec<usize>,
    #[arg(long, default_value_t = 23.0)]
    crf: f32,
    /// Hourly prices, "VCPUS:ON_DEMAND:SPOT" (USD). Defaults: c7i.2xlarge/c7i.4xlarge,
    /// us-east-1 list and typical spot (third-party aggregators, Dec 2026).
    #[arg(long = "price", default_values = ["8:0.357:0.154", "16:0.714:0.308"])]
    prices: Vec<String>,
    /// Pass threshold, USD per media minute (spec).
    #[arg(long, default_value_t = 0.004)]
    budget: f64,
    /// Rung whose VMAF is reported per preset (quality side of the speed trade-off).
    #[arg(long, default_value = "720p")]
    vmaf_rung: String,
    /// Skip the VMAF pass (quality per preset does not depend on the hardware; the
    /// cloud confirmation run measures speed and cost only).
    #[arg(long)]
    skip_vmaf: bool,
}

fn s(v: &str) -> String {
    v.to_string()
}

async fn run_cmd(bin: &str, args: &[String]) -> anyhow::Result<String> {
    let out = tokio::process::Command::new(bin)
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .output()
        .await?;
    anyhow::ensure!(
        out.status.success(),
        "{bin} failed: {}",
        String::from_utf8_lossy(&out.stderr)
            .lines()
            .last()
            .unwrap_or("")
    );
    Ok(String::from_utf8_lossy(&out.stdout).into_owned())
}

/// Pin this process (and the ffmpeg processes it starts, which inherit the mask) to
/// the first `n` logical processors. On the i7-13700HX dev box, LPs 0–15 are the 8
/// hyperthreaded P-cores, so 8 = 4 cores × 2 threads and 16 = 8 × 2, like
/// c7i.2xlarge and c7i.4xlarge vCPUs.
fn pin_to(n: usize) -> anyhow::Result<()> {
    #[cfg(windows)]
    {
        use windows_sys::Win32::System::Threading::{GetCurrentProcess, SetProcessAffinityMask};
        let mask: usize = if n >= usize::BITS as usize {
            usize::MAX
        } else {
            (1usize << n) - 1
        };
        // SAFETY: the pseudo-handle from GetCurrentProcess is always valid.
        let ok = unsafe { SetProcessAffinityMask(GetCurrentProcess(), mask) };
        anyhow::ensure!(ok != 0, "SetProcessAffinityMask({mask:#x}) failed");
        Ok(())
    }
    #[cfg(not(windows))]
    {
        // On a cloud instance the run uses the whole machine: nothing to pin.
        let all = std::thread::available_parallelism().map(|n| n.get()).unwrap_or(0);
        anyhow::ensure!(
            n >= all,
            "CPU pinning is implemented for Windows only; on Linux use an instance with {n} vCPUs (this one has {all}) or run under `taskset`"
        );
        Ok(())
    }
}

#[derive(Debug, Clone)]
struct Clip {
    name: String,
    path: PathBuf,
    width: u32,
    height: u32,
    fps: Rational,
    frames: u64,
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
            s("stream=width,height,r_frame_rate,nb_frames"),
            s("-of"),
            s("json"),
            path.display().to_string(),
        ],
    )
    .await?;
    let v: serde_json::Value = serde_json::from_str(&out)?;
    let st = &v["streams"][0];
    Ok(Clip {
        name: path.file_stem().unwrap().to_string_lossy().into_owned(),
        path: path.to_path_buf(),
        width: st["width"].as_u64().unwrap_or(0) as u32,
        height: st["height"].as_u64().unwrap_or(0) as u32,
        fps: Rational::parse(st["r_frame_rate"].as_str().unwrap_or("0/1"))
            .ok_or_else(|| anyhow::anyhow!("bad fps"))?,
        frames: st["nb_frames"]
            .as_str()
            .and_then(|x| x.parse().ok())
            .unwrap_or(0),
    })
}

/// The chunk to benchmark: the first one with both a warm-up and a warm-down.
fn bench_chunk(clip: &Clip) -> (ChunkSpec, u64) {
    let p = plan(clip.frames, clip.fps, &PlanParams::default());
    let c = p
        .chunks
        .iter()
        .find(|c| c.warmup_frames > 0 && c.warmdown_frames > 0)
        .copied()
        .unwrap_or(p.chunks[0]);
    (c, p.gop_frames)
}

fn outputs(clip: &Clip, rungs: &[Rung], dir: &Path) -> Vec<(String, RungOutput)> {
    rungs
        .iter()
        .filter_map(|r| {
            ladder::output_size(r, clip.width, clip.height).map(|(w, h)| {
                (
                    r.name.clone(),
                    RungOutput {
                        width: w,
                        height: h,
                        cap_kbps: r.video_cap_kbps,
                        path: dir.join(format!("{}.mp4", r.name)).display().to_string(),
                    },
                )
            })
        })
        .collect()
}

#[derive(Debug, Serialize)]
struct EncodeResult {
    clip: String,
    wall_s: f64,
    media_s: f64,
    /// Average bitrate per rung, kbps (over all encoded frames).
    kbps: Vec<(String, f64)>,
}

#[derive(Debug, Serialize)]
struct BatchResult {
    cpus: usize,
    preset: String,
    parallel: usize,
    wall_s: f64,
    media_s: f64,
    /// Media seconds delivered per wall second, whole default ladder.
    speed: f64,
    cost_on_demand: Option<f64>,
    cost_spot: Option<f64>,
    encodes: Vec<EncodeResult>,
}

#[derive(Debug, Clone, Copy, Serialize)]
struct Price {
    cpus: usize,
    on_demand: f64,
    spot: f64,
}

fn parse_price(s: &str) -> anyhow::Result<Price> {
    let p: Vec<&str> = s.split(':').collect();
    anyhow::ensure!(p.len() == 3, "price must be VCPUS:ON_DEMAND:SPOT, got {s}");
    Ok(Price {
        cpus: p[0].parse()?,
        on_demand: p[1].parse()?,
        spot: p[2].parse()?,
    })
}

async fn encode_chunk(
    clip: &Clip,
    preset: &str,
    crf: f32,
    rungs: &[Rung],
    dir: &Path,
) -> anyhow::Result<EncodeResult> {
    tokio::fs::create_dir_all(dir).await?;
    let (chunk, gop) = bench_chunk(clip);
    let outs = outputs(clip, rungs, dir);
    let x = X264Settings {
        preset: preset.into(),
        crf,
        ..Default::default()
    };
    let ro: Vec<RungOutput> = outs.iter().map(|(_, o)| o.clone()).collect();
    let args = chunk_encode_args(
        &clip.path.display().to_string(),
        clip.fps,
        chunk.encode_start(),
        chunk.encode_frames(),
        gop,
        &ro,
        &x,
    );
    let t = Instant::now();
    run_cmd("ffmpeg", &args).await?;
    let wall_s = t.elapsed().as_secs_f64();
    let enc_s = chunk.encode_frames() as f64 / clip.fps.as_f64();
    let mut kbps = vec![];
    for (name, o) in &outs {
        let bytes = std::fs::metadata(&o.path).map(|m| m.len()).unwrap_or(0);
        kbps.push((name.clone(), bytes as f64 * 8.0 / 1000.0 / enc_s));
    }
    Ok(EncodeResult {
        clip: clip.name.clone(),
        wall_s,
        media_s: chunk.frames as f64 / clip.fps.as_f64(),
        kbps,
    })
}

/// Mean VMAF of a rung's output frames (warm-up dropped) vs the mezzanine.
async fn vmaf(clip: &Clip, file: &Path) -> anyhow::Result<f64> {
    let (chunk, _) = bench_chunk(clip);
    // Info level: the score line ("VMAF score: X") is logged there.
    let mut a = vec![s("-hide_banner"), s("-nostats"), s("-nostdin")];
    a.extend(seek_args(chunk.warmup_frames, clip.fps));
    a.extend([s("-i"), file.display().to_string()]);
    a.extend(seek_args(chunk.first_frame, clip.fps));
    a.extend([s("-i"), clip.path.display().to_string()]);
    let ts = format!("settb={}/{},setpts=N", clip.fps.den, clip.fps.num);
    let n = chunk.frames;
    a.extend([
        s("-lavfi"),
        format!(
            "[0:v]trim=end_frame={n},scale={w}:{h}:flags=bicubic,setsar=1,{ts}[d];[1:v]trim=end_frame={n},setsar=1,{ts}[r];\
             [d][r]libvmaf=n_threads=16:shortest=1:repeatlast=0",
            w = clip.width,
            h = clip.height
        ),
        s("-f"),
        s("null"),
        s("-"),
    ]);
    // libvmaf prints "VMAF score: X" on stderr at info level.
    let out = tokio::process::Command::new("ffmpeg")
        .args(&a)
        .stdin(Stdio::null())
        .output()
        .await?;
    let err = String::from_utf8_lossy(&out.stderr);
    err.lines()
        .find_map(|l| {
            l.split("VMAF score:")
                .nth(1)
                .and_then(|v| v.trim().parse::<f64>().ok())
        })
        .ok_or_else(|| anyhow::anyhow!("no VMAF score for {}", file.display()))
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let Cmd::Run(args) = Cli::parse().cmd;
    let started = jiff::Timestamp::now();
    let rungs: Vec<Rung> = ladder::default_ladder()
        .into_iter()
        .filter(|r| !r.opt_in)
        .collect();
    let prices: Vec<Price> = args
        .prices
        .iter()
        .map(|p| parse_price(p))
        .collect::<Result<_, _>>()?;
    let mut clips = vec![];
    for c in &args.clips {
        clips.push(probe(&args.mezz.join(format!("{c}.mp4"))).await?);
    }

    // Short warm-up so the first measured batch doesn't run on a cold machine.
    eprintln!("warming up...");
    pin_to(args.cpus[0])?;
    let _ = encode_chunk(
        &clips[0],
        "ultrafast",
        args.crf,
        &rungs[..1],
        &args.work.join("warmup"),
    )
    .await;

    let mut batches: Vec<BatchResult> = vec![];
    for &cpus in &args.cpus {
        pin_to(cpus)?;
        let price = prices.iter().find(|p| p.cpus == cpus).copied();
        for preset in &args.presets {
            for &par in &args.parallel {
                let sem = Arc::new(Semaphore::new(par));
                let t = Instant::now();
                let jobs = clips.iter().map(|clip| {
                    let dir = args
                        .work
                        .join(format!("c{cpus}"))
                        .join(preset)
                        .join(format!("p{par}"))
                        .join(&clip.name);
                    let sem = sem.clone();
                    let rungs = &rungs;
                    let crf = args.crf;
                    async move {
                        let _permit = sem.acquire().await?;
                        encode_chunk(clip, preset, crf, rungs, &dir).await
                    }
                });
                let encodes = futures::future::try_join_all(jobs).await?;
                let wall_s = t.elapsed().as_secs_f64();
                let media_s: f64 = encodes.iter().map(|e| e.media_s).sum();
                let speed = media_s / wall_s;
                let b = BatchResult {
                    cpus,
                    preset: preset.clone(),
                    parallel: par,
                    wall_s,
                    media_s,
                    speed,
                    cost_on_demand: price.map(|p| p.on_demand / (60.0 * speed)),
                    cost_spot: price.map(|p| p.spot / (60.0 * speed)),
                    encodes,
                };
                eprintln!(
                    "{cpus} vCPU {preset:>9} x{par}: {:.0} s media in {:.0} s = {:.2}x realtime; ${:.4} on-demand, ${:.4} spot per media minute",
                    media_s,
                    wall_s,
                    speed,
                    b.cost_on_demand.unwrap_or(f64::NAN),
                    b.cost_spot.unwrap_or(f64::NAN)
                );
                batches.push(b);
            }
        }
    }

    // Quality per preset (from the first CPU config, parallel 1), all cores.
    pin_to(
        std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(24),
    )?;
    let mut quality = vec![];
    for preset in args.presets.iter().filter(|_| !args.skip_vmaf) {
        let mut scores = vec![];
        for clip in &clips {
            let f = args
                .work
                .join(format!("c{}", args.cpus[0]))
                .join(preset)
                .join(format!("p{}", args.parallel[0]))
                .join(&clip.name)
                .join(format!("{}.mp4", args.vmaf_rung));
            let v = vmaf(clip, &f).await?;
            scores.push((clip.name.clone(), v));
        }
        let ladder_kbps: f64 = batches
            .iter()
            .find(|b| &b.preset == preset)
            .map(|b| {
                b.encodes
                    .iter()
                    .map(|e| e.kbps.iter().map(|k| k.1).sum::<f64>())
                    .sum::<f64>()
                    / b.encodes.len() as f64
            })
            .unwrap_or(f64::NAN);
        eprintln!(
            "{preset}: {} VMAF {:?}, ladder {:.0} kbps",
            args.vmaf_rung,
            scores
                .iter()
                .map(|s| format!("{:.1}", s.1))
                .collect::<Vec<_>>(),
            ladder_kbps
        );
        quality.push(serde_json::json!({ "preset": preset, "vmaf_rung": args.vmaf_rung, "vmaf": scores,
                                         "mean_vmaf": scores.iter().map(|s| s.1).sum::<f64>() / scores.len() as f64,
                                         "mean_ladder_kbps": ladder_kbps }));
    }

    // Report.
    let mut md = String::from("## E3: encode throughput and cost\n\n");
    md.push_str(&format!(
        "Clips: {}. One 60 s middle chunk each (1.5 s warm-up + 2 s warm-down), default 5-rung ladder (240p–1080p) in one decode, x264 capped CRF {}. \
         Dev machine: i7-13700HX pinned to N logical processors (P-cores, 2 threads each).\n\n",
        args.clips.join(", "),
        args.crf
    ));
    md.push_str("| vCPU | Preset | Parallel | Speed (× realtime) | $/media min on-demand | $/media min spot | Pass on-demand | Pass spot |\n|---|---|---|---|---|---|---|---|\n");
    for b in &batches {
        let f = |v: Option<f64>| v.map(|x| format!("{x:.4}")).unwrap_or_else(|| "–".into());
        let ok = |v: Option<f64>| match v {
            Some(x) if x <= args.budget => "yes",
            Some(_) => "no",
            None => "–",
        };
        md.push_str(&format!(
            "| {} | {} | {} | {:.2} | {} | {} | {} | {} |\n",
            b.cpus,
            b.preset,
            b.parallel,
            b.speed,
            f(b.cost_on_demand),
            f(b.cost_spot),
            ok(b.cost_on_demand),
            ok(b.cost_spot)
        ));
    }
    md.push_str(&format!(
        "\nBreak-even speed for ${}/media minute:\n\n",
        args.budget
    ));
    for p in &prices {
        md.push_str(&format!(
            "- {} vCPU: on-demand ${}/h → {:.2}× realtime; spot ${}/h → {:.2}×\n",
            p.cpus,
            p.on_demand,
            p.on_demand / (60.0 * args.budget),
            p.spot,
            p.spot / (60.0 * args.budget)
        ));
    }
    md.push_str("\nQuality per preset:\n\n| Preset | Mean VMAF (rung) | Mean ladder bitrate (kbps) |\n|---|---|---|\n");
    for q in &quality {
        md.push_str(&format!(
            "| {} | {:.2} ({}) | {:.0} |\n",
            q["preset"].as_str().unwrap_or(""),
            q["mean_vmaf"].as_f64().unwrap_or(f64::NAN),
            args.vmaf_rung,
            q["mean_ladder_kbps"].as_f64().unwrap_or(f64::NAN)
        ));
    }
    println!("{md}");

    std::fs::create_dir_all(&args.out)?;
    let stamp = jiff::Timestamp::now().as_second();
    let report = serde_json::json!({
        "experiment": "E3", "started_at": started.to_string(), "finished_at": jiff::Timestamp::now().to_string(),
        "machine": "i7-13700HX (8P+8E, 24 LP), Windows 11; pinned to the first N LPs (P-cores)",
        "clips": args.clips, "crf": args.crf, "budget": args.budget, "prices": prices,
        "batches": batches, "quality": quality,
    });
    std::fs::write(
        args.out.join(format!("e3-{stamp}.json")),
        serde_json::to_vec_pretty(&report)?,
    )?;
    std::fs::write(args.out.join(format!("e3-{stamp}.md")), &md)?;
    Ok(())
}
