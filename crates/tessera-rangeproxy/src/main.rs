//! `tessera-rangeproxy`
//!
//! ```text
//! tessera-rangeproxy serve --conn local-media --path big.mp4        # serve one source
//! tessera-rangeproxy e4 --conn local-media --path a.mp4 --path b.mkv  # run experiment E4
//! ```

use std::path::PathBuf;
use std::process::Stdio;
use std::sync::Arc;
use std::time::Instant;

use clap::{Args as ClapArgs, Parser, Subcommand};
use serde::Serialize;
use tessera_connector::{Connection, ConnectionsFile};
use tessera_rangeproxy::{ProxyConfig, ProxyStats, RangeProxy};

#[derive(Parser)]
#[command(about = "Tessera loopback range proxy (Phase 0, E4)")]
struct Cli {
    #[arg(
        long,
        default_value = "connections.local.toml",
        env = "TESSERA_CONNECTIONS",
        global = true
    )]
    connections: PathBuf,
    #[command(subcommand)]
    cmd: Cmd,
}

/// Overrides for [`ProxyConfig`]; anything not given keeps the library default.
#[derive(ClapArgs, Clone)]
struct ProxyArgs {
    /// Cache block size in KiB (minimum origin read).
    #[arg(long)]
    block_kib: Option<u64>,
    /// Maximum adaptive read-ahead, in blocks.
    #[arg(long)]
    readahead: Option<u64>,
    /// D1 cache capacity in MiB.
    #[arg(long)]
    cache_mib: Option<u64>,
    /// Body chunk size in KiB.
    #[arg(long)]
    chunk_kib: Option<u64>,
    /// Socket send buffer in KiB (0 = OS default).
    #[arg(long)]
    sndbuf_kib: Option<u64>,
    /// hyper per-connection buffer cap in KiB (min 8; hyper default ~400).
    #[arg(long)]
    http_buf_kib: Option<u64>,
    /// Initial bounded-response window in KiB (0 = unbounded responses).
    #[arg(long)]
    window_kib: Option<u64>,
    /// Maximum bounded-response window in MiB.
    #[arg(long)]
    window_max_mib: Option<u64>,
}

impl ProxyArgs {
    fn config(&self) -> ProxyConfig {
        let d = ProxyConfig::default();
        let kib = |v: Option<u64>, default: u64| v.map(|x| x << 10).unwrap_or(default);
        let mib = |v: Option<u64>, default: u64| v.map(|x| x << 20).unwrap_or(default);
        ProxyConfig {
            block_size: kib(self.block_kib, d.block_size),
            max_readahead_blocks: self.readahead.unwrap_or(d.max_readahead_blocks),
            cache_capacity: mib(self.cache_mib, d.cache_capacity),
            chunk_size: kib(self.chunk_kib, d.chunk_size),
            send_buffer: kib(self.sndbuf_kib, d.send_buffer),
            http_buffer: kib(self.http_buf_kib, d.http_buffer),
            window_initial: kib(self.window_kib, d.window_initial),
            window_max: mib(self.window_max_mib, d.window_max),
        }
    }
}

#[derive(Subcommand)]
enum Cmd {
    /// Serve one source until Ctrl-C.
    Serve {
        #[arg(long)]
        conn: String,
        #[arg(long)]
        path: String,
        #[arg(long, default_value_t = 0)]
        port: u16,
        #[command(flatten)]
        proxy: ProxyArgs,
    },
    /// Experiment E4: can ffmpeg probe and seek through the proxy without a full download?
    E4 {
        #[arg(long)]
        conn: String,
        /// Source paths (relative to the connection root). Repeatable.
        #[arg(long = "path", required = true)]
        paths: Vec<String>,
        #[command(flatten)]
        proxy: ProxyArgs,
        #[arg(long, default_value = "experiments/E4-range-proxy/results")]
        out: PathBuf,
        #[arg(long, default_value = "ffprobe")]
        ffprobe: String,
        #[arg(long, default_value = "ffmpeg")]
        ffmpeg: String,
        /// Extra ffmpeg/ffprobe input options, placed before `-i` (repeatable),
        /// e.g. --input-opt=-recv_buffer_size --input-opt=65536
        #[arg(long = "input-opt", allow_hyphen_values = true)]
        input_opts: Vec<String>,
    },
}

#[derive(Serialize)]
struct Phase {
    name: String,
    command: Vec<String>,
    ok: bool,
    exit_code: Option<i32>,
    stderr_tail: String,
    elapsed_ms: u64,
    origin_bytes: u64,
    pct_of_file: f64,
    origin_reads: u64,
    http_requests: u64,
    served_bytes: u64,
    stats: ProxyStats,
}

#[derive(Serialize)]
struct FileResult {
    path: String,
    size: u64,
    duration_s: Option<f64>,
    format: Option<String>,
    phases: Vec<Phase>,
    pass_probe_under_1pct: bool,
    pass_no_full_download: bool,
}

#[derive(Serialize)]
struct E4Report {
    experiment: &'static str,
    started_at: String,
    connection: String,
    scheme: String,
    proxy: ProxyConfig,
    ffmpeg_version: String,
    input_opts: Vec<String>,
    files: Vec<FileResult>,
    pass: bool,
}

async fn run_tool(
    bin: &str,
    args: &[String],
) -> anyhow::Result<(bool, Option<i32>, String, String)> {
    let out = tokio::process::Command::new(bin)
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .output()
        .await
        .map_err(|e| anyhow::anyhow!("running {bin}: {e}"))?;
    let stderr = String::from_utf8_lossy(&out.stderr);
    let tail: String = stderr
        .lines()
        .rev()
        .take(8)
        .collect::<Vec<_>>()
        .into_iter()
        .rev()
        .collect::<Vec<_>>()
        .join("\n");
    Ok((
        out.status.success(),
        out.status.code(),
        String::from_utf8_lossy(&out.stdout).to_string(),
        tail,
    ))
}

async fn phase(
    conn: &Arc<Connection>,
    path: &str,
    cfg: &ProxyConfig,
    name: &str,
    bin: &str,
    args_for: impl Fn(&str) -> Vec<String>,
) -> anyhow::Result<(Phase, String)> {
    let proxy = RangeProxy::start(conn.clone(), path, cfg.clone(), 0).await?;
    let size = proxy.source().size;
    let args = args_for(&proxy.url());
    let t = Instant::now();
    let (ok, code, stdout, stderr_tail) = run_tool(bin, &args).await?;
    let elapsed_ms = t.elapsed().as_millis() as u64;
    // Let in-flight prefetches settle so their bytes are counted.
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    let mut stats = proxy.stats();
    proxy.shutdown().await;
    stats.request_log.truncate(40);
    let mut command = vec![bin.to_string()];
    command.extend(args);
    Ok((
        Phase {
            name: name.to_string(),
            command,
            ok,
            exit_code: code,
            stderr_tail,
            elapsed_ms,
            origin_bytes: stats.origin_bytes,
            pct_of_file: 100.0 * stats.origin_bytes as f64 / size.max(1) as f64,
            origin_reads: stats.origin_reads,
            http_requests: stats.requests,
            served_bytes: stats.served_bytes,
            stats,
        },
        stdout,
    ))
}

fn s(v: &[&str]) -> Vec<String> {
    v.iter().map(|x| x.to_string()).collect()
}

async fn e4(
    conn: Arc<Connection>,
    paths: Vec<String>,
    cfg: ProxyConfig,
    out: PathBuf,
    ffprobe: String,
    ffmpeg: String,
    extra_input_opts: Vec<String>,
) -> anyhow::Result<()> {
    // Options the proxy config requires (e.g. -reconnect 1 for bounded responses),
    // then the caller's.
    let mut input_opts = cfg.ffmpeg_input_options();
    input_opts.extend(extra_input_opts);
    let ffmpeg_version = run_tool(&ffmpeg, &s(&["-hide_banner", "-version"]))
        .await
        .map(|(_, _, o, _)| o.lines().next().unwrap_or("").to_string())
        .unwrap_or_default();
    let mut files = vec![];
    for path in &paths {
        eprintln!("E4: {path}");
        let mut phases = vec![];
        let (probe, stdout) = phase(&conn, path, &cfg, "probe", &ffprobe, |url| {
            let mut a = s(&[
                "-v",
                "error",
                "-show_format",
                "-show_streams",
                "-of",
                "json",
            ]);
            a.extend(input_opts.iter().cloned());
            a.push(url.to_string());
            a
        })
        .await?;
        let probe_json: serde_json::Value = serde_json::from_str(&stdout).unwrap_or_default();
        let duration = probe_json["format"]["duration"]
            .as_str()
            .and_then(|d| d.parse::<f64>().ok());
        let format = probe_json["format"]["format_name"]
            .as_str()
            .map(str::to_string);
        let size = conn.stat(path).await?.content_length();
        phases.push(probe);

        if let Some(d) = duration {
            for (name, at) in [("seek_mid", d / 2.0), ("seek_end", (d - 3.0).max(0.0))] {
                let at = format!("{at:.3}");
                let (p, _) = phase(&conn, path, &cfg, name, &ffmpeg, |url| {
                    let mut a = s(&["-hide_banner", "-v", "error", "-nostdin", "-ss", &at]);
                    a.extend(input_opts.iter().cloned());
                    a.push("-i".into());
                    a.push(url.to_string());
                    a.extend(s(&[
                        "-map",
                        "0:v:0?",
                        "-map",
                        "0:a:0?",
                        "-frames:v",
                        "1",
                        "-f",
                        "null",
                        "-",
                    ]));
                    a
                })
                .await?;
                phases.push(p);
            }
        }
        let pass_probe = phases[0].ok && phases[0].pct_of_file < 1.0;
        let pass_no_full = phases.iter().all(|p| p.ok && p.pct_of_file < 5.0) && phases.len() == 3;
        files.push(FileResult {
            path: path.clone(),
            size,
            duration_s: duration,
            format,
            phases,
            pass_probe_under_1pct: pass_probe,
            pass_no_full_download: pass_no_full,
        });
    }

    let pass = files
        .iter()
        .all(|f| f.pass_probe_under_1pct && f.pass_no_full_download);
    let report = E4Report {
        experiment: "E4",
        started_at: jiff::Timestamp::now().to_string(),
        connection: conn.name.clone(),
        scheme: conn.scheme().to_string(),
        proxy: cfg,
        ffmpeg_version,
        input_opts: input_opts.clone(),
        files,
        pass,
    };

    println!(
        "## E4 - range proxy ({} / {})\n",
        report.connection, report.scheme
    );
    println!(
        "block {} KiB, max read-ahead {} blocks, chunk {} KiB, sndbuf {} KiB. Pass: probe reads < 1% of file; no phase reads >= 5%.\n",
        report.proxy.block_size / 1024,
        report.proxy.max_readahead_blocks,
        report.proxy.chunk_size / 1024,
        report.proxy.send_buffer / 1024
    );
    println!(
        "| File | Size | Phase | OK | Origin bytes | % of file | Origin reads | HTTP reqs | Time |"
    );
    println!("|---|---|---|---|---|---|---|---|---|");
    for f in &report.files {
        for p in &f.phases {
            println!(
                "| {} | {:.2} GB | {} | {} | {:.2} MiB | {:.3}% | {} | {} | {} ms |",
                f.path,
                f.size as f64 / 1e9,
                p.name,
                if p.ok { "yes" } else { "NO" },
                p.origin_bytes as f64 / (1 << 20) as f64,
                p.pct_of_file,
                p.origin_reads,
                p.http_requests,
                p.elapsed_ms
            );
            if !p.ok {
                println!(
                    "|  |  | stderr | {} |",
                    p.stderr_tail.replace('\n', " / ").replace('|', "\\|")
                );
            }
        }
    }
    if !report.input_opts.is_empty() {
        println!("\nffmpeg input options: `{}`", report.input_opts.join(" "));
    }
    println!("\n**E4 {}**", if report.pass { "PASS" } else { "FAIL" });

    std::fs::create_dir_all(&out)?;
    let file = out.join(format!(
        "e4-{}-{}.json",
        report.connection,
        jiff::Timestamp::now().as_second()
    ));
    std::fs::write(&file, serde_json::to_vec_pretty(&report)?)?;
    eprintln!("report: {}", file.display());
    Ok(())
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "warn".into()),
        )
        .init();
    let cli = Cli::parse();
    let file = ConnectionsFile::load(&cli.connections)?;
    match cli.cmd {
        Cmd::Serve {
            conn,
            path,
            port,
            proxy,
        } => {
            let c = Arc::new(Connection::open(&conn, file.get(&conn)?.clone())?);
            let p = RangeProxy::start(c, &path, proxy.config(), port).await?;
            println!(
                "serving {} ({} bytes) at {}",
                path,
                p.source().size,
                p.url()
            );
            println!("stats at http://{}/_stats", p.addr());
            tokio::signal::ctrl_c().await?;
            p.shutdown().await;
        }
        Cmd::E4 {
            conn,
            paths,
            proxy,
            out,
            ffprobe,
            ffmpeg,
            input_opts,
        } => {
            let c = Arc::new(Connection::open(&conn, file.get(&conn)?.clone())?);
            e4(c, paths, proxy.config(), out, ffprobe, ffmpeg, input_opts).await?;
        }
    }
    Ok(())
}
