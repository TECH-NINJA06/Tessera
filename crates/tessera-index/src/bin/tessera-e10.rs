//! E10 harness: index a library with the configured models (`TESSERA_AI_*`), report cost, latency and quality.
//! `synthetic --hours 10` uses the built-in labeled set; `media --dir D --labels L` indexes real files.

use std::path::PathBuf;

use clap::{Parser, Subcommand};
use tessera_index::Backends;
use tessera_index::e10::{self, Label, Source};

#[derive(Parser)]
struct Cli {
    #[command(subcommand)]
    mode: Mode,
    /// Where the index files go (default: a temporary directory).
    #[arg(long, global = true)]
    out: Option<PathBuf>,
    #[arg(long, global = true, default_value = "ffmpeg")]
    ffmpeg: String,
}

#[derive(Subcommand)]
enum Mode {
    Synthetic {
        #[arg(long, default_value_t = 1.0)]
        hours: f64,
        #[arg(long, default_value_t = 7)]
        seed: u64,
    },
    Media {
        #[arg(long)]
        dir: PathBuf,
        /// JSON lines: {"query", "asset": "<file name>", "start_s", "end_s", "kind"}.
        #[arg(long)]
        labels: PathBuf,
        /// Ignore sidecar transcripts and run the transcriber.
        #[arg(long)]
        asr: bool,
    },
}

fn duration_of(path: &std::path::Path) -> anyhow::Result<f64> {
    let out = std::process::Command::new("ffprobe")
        .args(["-v", "error", "-show_entries", "format=duration", "-of", "default=nw=1:nk=1"])
        .arg(path)
        .output()?;
    Ok(String::from_utf8_lossy(&out.stdout).trim().parse()?)
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    let backends = Backends::from_env();
    let tmp = tempfile_dir()?;
    let out = cli.out.clone().unwrap_or_else(|| tmp.clone());
    let (sources, labels) = match cli.mode {
        Mode::Synthetic { hours, seed } => {
            let (assets, labels) = e10::synthetic_library(hours, seed);
            let s = assets.into_iter().map(|(name, d, cues)| Source { name, duration_s: d, cues: Some(cues), media: None }).collect();
            (s, labels)
        }
        Mode::Media { dir, labels, asr } => {
            let labels: Vec<Label> = std::fs::read_to_string(&labels)?
                .lines()
                .filter(|l| !l.trim().is_empty())
                .map(serde_json::from_str)
                .collect::<Result<_, _>>()?;
            let mut sources = vec![];
            for e in std::fs::read_dir(&dir)? {
                let p = e?.path();
                let ext = p.extension().map(|x| x.to_string_lossy().to_lowercase()).unwrap_or_default();
                if !["mp4", "mkv", "mov", "webm", "m4v", "mp3", "wav", "m4a"].contains(&ext.as_str()) {
                    continue;
                }
                let sidecar = PathBuf::from(format!("{}.vtt", p.display()));
                let cues = (!asr).then(|| std::fs::read_to_string(&sidecar).ok()).flatten().map(|t| tessera_index::text::parse_vtt(&t));
                let name = p.file_name().unwrap().to_string_lossy().into_owned();
                sources.push(Source { name, duration_s: duration_of(&p)?, cues, media: Some(p) });
            }
            (sources, labels)
        }
    };
    eprintln!("indexing {} assets with {backends:?}", sources.len());
    let report = e10::run(&backends, &cli.ffmpeg, sources, &labels, &out).await?;
    println!("{}", serde_json::to_string_pretty(&report)?);
    if cli.out.is_none() {
        let _ = std::fs::remove_dir_all(&tmp);
    }
    Ok(())
}

fn tempfile_dir() -> anyhow::Result<PathBuf> {
    let d = std::env::temp_dir().join(format!("tessera-e10-{}", std::process::id()));
    std::fs::create_dir_all(&d)?;
    Ok(d)
}
