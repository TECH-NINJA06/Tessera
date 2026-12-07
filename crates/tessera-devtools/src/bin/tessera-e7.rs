//! `tessera-e7`: Phase 0 experiment E7, "Where does Drive lock a file?"
//!
//! Spec method: 16 parallel range readers plus 50 non-contiguous reads on one 10 GB
//! file, authenticated API. Pass: the threshold is recorded and the read-once rule is
//! confirmed or relaxed.
//!
//! Each **round** = 16 readers that each stream their own 1/16 of the file in
//! `--range-mib` requests (together, one full read of the file), then
//! `--random-reads` single reads at random offsets. Rounds repeat until Drive locks
//! the file, or `--max-rounds` / `--max-gib` / `--max-minutes` is reached.
//!
//! Every request is logged (JSON lines, appended as it happens) with status, latency,
//! bytes, and Google's error `reason`. A per-file lock (`downloadQuotaExceeded`,
//! `cannotDownloadFile`) stops the run; rate limiting (`rateLimitExceeded`,
//! `userRateLimitExceeded`, HTTP 429) backs off and retries the same range, and is
//! counted.
//!
//! ```text
//! tessera-e7 plan                    # size, request count, time estimate; no reads
//! tessera-e7 run --max-rounds 1      # one full pass
//! tessera-e7 probe                   # one tiny read: is the file locked right now?
//! ```

use std::io::Write as _;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use clap::{Parser, Subcommand};
use rand::{Rng, SeedableRng, rngs::StdRng};
use serde::Serialize;
use tessera_connector::config::{SECRETS_FILE, Secrets};
use tessera_devtools::gdrive::{Auth, DriveFile, find_files, find_folder};
use tokio::sync::Mutex;

#[derive(Parser)]
#[command(about = "Phase 0 E7: where does Google Drive lock a file?")]
struct Cli {
    #[arg(long, default_value = "moov_end_10g.mp4", global = true)]
    file_name: String,
    #[arg(long, default_value = "tessera", global = true)]
    folder: String,
    #[arg(long, default_value = SECRETS_FILE, global = true)]
    secrets: PathBuf,
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Show what a run would do; no media reads.
    Plan(RunArgs),
    /// Run the experiment.
    Run(RunArgs),
    /// One 1 KiB read to check whether the file is currently locked.
    Probe,
}

#[derive(clap::Args, Clone)]
struct RunArgs {
    #[arg(long, default_value_t = 16)]
    readers: u64,
    #[arg(long, default_value_t = 8)]
    range_mib: u64,
    #[arg(long, default_value_t = 50)]
    random_reads: u64,
    #[arg(long, default_value_t = 1)]
    random_mib: u64,
    #[arg(long, default_value_t = 1)]
    max_rounds: u64,
    #[arg(long, default_value_t = 200)]
    max_gib: u64,
    #[arg(long, default_value_t = 240)]
    max_minutes: u64,
    #[arg(long, default_value = "experiments/E7-drive-lock/results")]
    out: PathBuf,
}

#[derive(Debug, Clone, Serialize)]
struct ReqLog {
    t_ms: u64,
    round: u64,
    kind: &'static str,
    reader: u64,
    offset: u64,
    len: u64,
    status: u16,
    bytes: u64,
    latency_ms: u64,
    reason: Option<String>,
    message: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Outcome {
    Ok,
    Throttled,
    Locked,
    Error,
}

/// Google's error reason for a failed media request, and what it means for E7.
fn classify(status: u16, body: &str) -> (Outcome, Option<String>, Option<String>) {
    let v: serde_json::Value = serde_json::from_str(body).unwrap_or_default();
    let reason = v["error"]["errors"][0]["reason"]
        .as_str()
        .or_else(|| v["error"]["status"].as_str())
        .map(str::to_string);
    let message = v["error"]["message"]
        .as_str()
        .map(|m| m.chars().take(200).collect());
    let r = reason.as_deref().unwrap_or("");
    let outcome = match (status, r) {
        (_, "downloadQuotaExceeded" | "cannotDownloadFile") => Outcome::Locked,
        (429, _) | (_, "rateLimitExceeded" | "userRateLimitExceeded" | "RESOURCE_EXHAUSTED") => {
            Outcome::Throttled
        }
        (403, _) if body.contains("quota") && body.contains("download") => Outcome::Locked,
        (500..=599, _) => Outcome::Throttled, // transient: back off and retry
        _ => Outcome::Error,
    };
    (outcome, reason, message)
}

struct Shared {
    http: reqwest::Client,
    auth: Mutex<Auth>,
    file: DriveFile,
    started: Instant,
    log: std::sync::Mutex<std::fs::File>,
    locked: AtomicBool,
    stop: AtomicBool,
    bytes: AtomicU64,
    requests: AtomicU64,
    throttled: AtomicU64,
    errors: AtomicU64,
    /// 2xx responses whose body stalled or ended short (retried).
    stalls: AtomicU64,
    lock_event: std::sync::Mutex<Option<ReqLog>>,
    max_bytes: u64,
    deadline: Instant,
}

impl Shared {
    fn record(&self, r: &ReqLog) {
        if let Ok(mut f) = self.log.lock() {
            let _ = writeln!(f, "{}", serde_json::to_string(r).unwrap_or_default());
        }
    }

    fn should_stop(&self) -> bool {
        self.locked.load(Ordering::Relaxed)
            || self.stop.load(Ordering::Relaxed)
            || self.bytes.load(Ordering::Relaxed) >= self.max_bytes
            || Instant::now() >= self.deadline
    }

    /// One ranged media read, retried with backoff on throttling (up to 6 times).
    async fn read(
        &self,
        round: u64,
        kind: &'static str,
        reader: u64,
        offset: u64,
        len: u64,
    ) -> Outcome {
        let mut backoff = Duration::from_secs(1);
        for _ in 0..7 {
            let token = match self.auth.lock().await.bearer(&self.http).await {
                Ok(t) => t,
                Err(_) => return Outcome::Error,
            };
            let t0 = Instant::now();
            let resp = self
                .http
                .get(format!(
                    "https://www.googleapis.com/drive/v3/files/{}?alt=media",
                    self.file.id
                ))
                .bearer_auth(token)
                .header("Range", format!("bytes={offset}-{}", offset + len - 1))
                .send()
                .await;
            // A 2xx whose body stalls or ends short is a transient failure, not a
            // success: round 1 had 4 reads whose headers arrived and whose data then
            // stopped until the client timeout (no Drive error at all).
            let mut body_err: Option<String> = None;
            let (status, bytes, body) = match resp {
                Ok(r) => {
                    let st = r.status().as_u16();
                    if (200..300).contains(&st) {
                        match r.bytes().await {
                            Ok(b) => (st, b.len() as u64, String::new()),
                            Err(e) => {
                                body_err = Some(format!("body: {e}"));
                                (st, 0, String::new())
                            }
                        }
                    } else {
                        (st, 0, r.text().await.unwrap_or_default())
                    }
                }
                Err(e) => (0, 0, format!("{{\"error\":{{\"message\":\"{e}\"}}}}")),
            };
            self.requests.fetch_add(1, Ordering::Relaxed);
            self.bytes.fetch_add(bytes, Ordering::Relaxed);
            let (outcome, reason, message) = if (200..300).contains(&status) && bytes == len {
                (Outcome::Ok, None, None)
            } else if (200..300).contains(&status) {
                self.stalls.fetch_add(1, Ordering::Relaxed);
                let why = body_err.unwrap_or_else(|| format!("short body: {bytes} of {len} bytes"));
                (
                    Outcome::Throttled,
                    Some("stalled_body".into()),
                    Some(why.chars().take(200).collect()),
                )
            } else if status == 0 {
                (
                    Outcome::Throttled,
                    Some("network".into()),
                    Some(body.chars().take(200).collect()),
                )
            } else {
                classify(status, &body)
            };
            let entry = ReqLog {
                t_ms: self.started.elapsed().as_millis() as u64,
                round,
                kind,
                reader,
                offset,
                len,
                status,
                bytes,
                latency_ms: t0.elapsed().as_millis() as u64,
                reason,
                message,
            };
            self.record(&entry);
            match outcome {
                Outcome::Ok => return Outcome::Ok,
                Outcome::Locked => {
                    if !self.locked.swap(true, Ordering::Relaxed) {
                        *self.lock_event.lock().unwrap() = Some(entry);
                    }
                    return Outcome::Locked;
                }
                Outcome::Throttled => {
                    self.throttled.fetch_add(1, Ordering::Relaxed);
                    tokio::time::sleep(backoff).await;
                    backoff = (backoff * 2).min(Duration::from_secs(60));
                }
                Outcome::Error => {
                    self.errors.fetch_add(1, Ordering::Relaxed);
                    if status == 401 {
                        let _ = self.auth.lock().await.renew(&self.http).await;
                        continue;
                    }
                    return Outcome::Error;
                }
            }
        }
        Outcome::Error
    }
}

#[derive(Debug, Serialize)]
struct RoundStats {
    round: u64,
    seconds: f64,
    bytes: u64,
    mib_per_s: f64,
    sequential_requests: u64,
    random_read_latency_ms_p50: f64,
    random_read_latency_ms_p95: f64,
}

fn pct(mut v: Vec<f64>, p: f64) -> f64 {
    if v.is_empty() {
        return f64::NAN;
    }
    v.sort_by(|a, b| a.partial_cmp(b).unwrap());
    v[((v.len() - 1) as f64 * p).round() as usize]
}

async fn open(cli: &Cli) -> anyhow::Result<(reqwest::Client, Auth, DriveFile)> {
    // read_timeout: fail a response that sends no data for 30 s (a stall), instead of
    // waiting out the whole-request timeout.
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(300))
        .read_timeout(Duration::from_secs(30))
        .build()?;
    let secrets = Secrets::load(&cli.secrets)?;
    let mut auth = Auth::new(&http, &secrets).await?;
    let folder = find_folder(&http, &mut auth, &cli.folder)
        .await?
        .ok_or_else(|| anyhow::anyhow!("folder {:?} not found in My Drive", cli.folder))?;
    let file = find_files(&http, &mut auth, &folder, &cli.file_name)
        .await?
        .into_iter()
        .max_by_key(|f| f.size)
        .ok_or_else(|| anyhow::anyhow!("{}/{} not found on Drive", cli.folder, cli.file_name))?;
    Ok((http, auth, file))
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    let (http, mut auth, file) = open(&cli).await?;
    let args = match &cli.cmd {
        Cmd::Probe => {
            let r = http
                .get(format!(
                    "https://www.googleapis.com/drive/v3/files/{}?alt=media",
                    file.id
                ))
                .bearer_auth(auth.bearer(&http).await?)
                .header("Range", "bytes=0-1023")
                .send()
                .await?;
            let st = r.status().as_u16();
            let body = r.text().await.unwrap_or_default();
            let (o, reason, msg) = if (200..300).contains(&st) {
                (Outcome::Ok, None, None)
            } else {
                classify(st, &body)
            };
            println!(
                "HTTP {st}: {o:?} {} {}",
                reason.unwrap_or_default(),
                msg.unwrap_or_default()
            );
            return Ok(());
        }
        Cmd::Plan(a) | Cmd::Run(a) => a.clone(),
    };
    let range = args.range_mib << 20;
    let per_round_requests = file.size.div_ceil(range) + args.random_reads;
    let per_round_bytes = file.size + args.random_reads * (args.random_mib << 20);
    println!(
        "{}/{}: {:.2} GB. Each round: {} readers x {} MiB ranges + {} random {} MiB reads = ~{} requests, {:.2} GB.",
        cli.folder,
        cli.file_name,
        file.size as f64 / 1e9,
        args.readers,
        args.range_mib,
        args.random_reads,
        args.random_mib,
        per_round_requests,
        per_round_bytes as f64 / 1e9
    );
    println!(
        "Limits: {} rounds, {} GiB, {} min. At 5 MiB/s a round takes ~{:.0} min; at 100 MiB/s ~{:.1} min.",
        args.max_rounds,
        args.max_gib,
        args.max_minutes,
        per_round_bytes as f64 / (5u64 << 20) as f64 / 60.0,
        per_round_bytes as f64 / (100u64 << 20) as f64 / 60.0
    );
    if matches!(cli.cmd, Cmd::Plan(_)) {
        return Ok(());
    }

    std::fs::create_dir_all(args.out.join("raw"))?;
    let stamp = jiff::Timestamp::now().as_second();
    let log_path = args.out.join("raw").join(format!("e7-{stamp}.jsonl"));
    let shared = Arc::new(Shared {
        http,
        auth: Mutex::new(auth),
        file: file.clone(),
        started: Instant::now(),
        log: std::sync::Mutex::new(std::fs::File::create(&log_path)?),
        locked: AtomicBool::new(false),
        stop: AtomicBool::new(false),
        bytes: AtomicU64::new(0),
        requests: AtomicU64::new(0),
        throttled: AtomicU64::new(0),
        errors: AtomicU64::new(0),
        stalls: AtomicU64::new(0),
        lock_event: std::sync::Mutex::new(None),
        max_bytes: args.max_gib << 30,
        deadline: Instant::now() + Duration::from_secs(args.max_minutes * 60),
    });
    let started_at = jiff::Timestamp::now();
    let mut rounds = vec![];
    let mut rng = StdRng::seed_from_u64(7);

    for round in 1..=args.max_rounds {
        if shared.should_stop() {
            break;
        }
        let t0 = Instant::now();
        let b0 = shared.bytes.load(Ordering::Relaxed);
        // Phase A: readers stream contiguous slices of the file.
        let slice = file.size.div_ceil(args.readers);
        let seq_done = Arc::new(AtomicU64::new(0));
        let mut tasks = vec![];
        for reader in 0..args.readers {
            let (sh, seq_done) = (shared.clone(), seq_done.clone());
            let (lo, hi) = (reader * slice, ((reader + 1) * slice).min(file.size));
            tasks.push(tokio::spawn(async move {
                let mut off = lo;
                while off < hi && !sh.should_stop() {
                    let len = range.min(hi - off);
                    // A non-lock error after retries skips this range; a lock stops.
                    if sh.read(round, "seq", reader, off, len).await != Outcome::Ok
                        && sh.locked.load(Ordering::Relaxed)
                    {
                        break;
                    }
                    seq_done.fetch_add(1, Ordering::Relaxed);
                    off += len;
                }
            }));
        }
        // Progress while phase A runs.
        let total_seq: u64 = (0..args.readers)
            .map(|r| {
                let (lo, hi) = (r * slice, ((r + 1) * slice).min(file.size));
                hi.saturating_sub(lo).div_ceil(range)
            })
            .sum();
        let progress = {
            let (sh, seq_done) = (shared.clone(), seq_done.clone());
            tokio::spawn(async move {
                loop {
                    tokio::time::sleep(Duration::from_secs(30)).await;
                    let d = seq_done.load(Ordering::Relaxed);
                    let mb = sh.bytes.load(Ordering::Relaxed) as f64 / (1u64 << 20) as f64;
                    eprintln!(
                        "round {round}: {d}/{total_seq} ranges, {:.0} MiB total, {:.1} MiB/s, throttled {}, errors {}",
                        mb,
                        mb / sh.started.elapsed().as_secs_f64(),
                        sh.throttled.load(Ordering::Relaxed),
                        sh.errors.load(Ordering::Relaxed)
                    );
                    if d >= total_seq || sh.should_stop() {
                        break;
                    }
                }
            })
        };
        for t in tasks {
            let _ = t.await;
        }
        progress.abort();
        let seq_requests = seq_done.load(Ordering::Relaxed);

        // Phase B: non-contiguous single reads.
        let mut lat = vec![];
        let rlen = args.random_mib << 20;
        for i in 0..args.random_reads {
            if shared.should_stop() {
                break;
            }
            let off = rng.random_range(0..file.size.saturating_sub(rlen).max(1));
            let t = Instant::now();
            let o = shared.read(round, "random", i, off, rlen).await;
            if o == Outcome::Ok {
                lat.push(t.elapsed().as_secs_f64() * 1000.0);
            }
        }
        let secs = t0.elapsed().as_secs_f64();
        let bytes = shared.bytes.load(Ordering::Relaxed) - b0;
        let rs = RoundStats {
            round,
            seconds: secs,
            bytes,
            mib_per_s: bytes as f64 / (1u64 << 20) as f64 / secs,
            sequential_requests: seq_requests,
            random_read_latency_ms_p50: pct(lat.clone(), 0.5),
            random_read_latency_ms_p95: pct(lat, 0.95),
        };
        eprintln!(
            "round {round} done: {:.2} GB in {:.0} s ({:.1} MiB/s); random read p50 {:.0} ms",
            bytes as f64 / 1e9,
            secs,
            rs.mib_per_s,
            rs.random_read_latency_ms_p50
        );
        rounds.push(rs);
    }

    let locked = shared.locked.load(Ordering::Relaxed);
    let lock_event = shared.lock_event.lock().unwrap().clone();
    let total = shared.bytes.load(Ordering::Relaxed);
    let summary = serde_json::json!({
        "experiment": "E7",
        "started_at": started_at.to_string(),
        "finished_at": jiff::Timestamp::now().to_string(),
        "file": { "name": cli.file_name, "size": file.size },
        "config": { "readers": args.readers, "range_mib": args.range_mib, "random_reads": args.random_reads,
                    "random_mib": args.random_mib, "max_rounds": args.max_rounds, "max_gib": args.max_gib,
                    "max_minutes": args.max_minutes },
        "locked": locked,
        "lock_event": lock_event,
        "bytes_read": total,
        "full_file_reads": total as f64 / file.size as f64,
        "requests": shared.requests.load(Ordering::Relaxed),
        "throttled": shared.throttled.load(Ordering::Relaxed),
        "stalled_bodies": shared.stalls.load(Ordering::Relaxed),
        "errors": shared.errors.load(Ordering::Relaxed),
        "rounds": rounds,
        "request_log": log_path.display().to_string(),
    });
    let out = args.out.join(format!("e7-{stamp}.json"));
    std::fs::write(&out, serde_json::to_vec_pretty(&summary)?)?;
    println!(
        "\nE7: {} after {:.2} GB ({:.2} full reads of the file), {} requests, {} throttled/retried, {} stalled bodies, {} errors.",
        if locked { "LOCKED" } else { "no lock" },
        total as f64 / 1e9,
        total as f64 / file.size as f64,
        shared.requests.load(Ordering::Relaxed),
        shared.throttled.load(Ordering::Relaxed),
        shared.stalls.load(Ordering::Relaxed),
        shared.errors.load(Ordering::Relaxed)
    );
    if let Some(e) = lock_event {
        println!(
            "lock: HTTP {} {:?} at t={} ms: {:?}",
            e.status, e.reason, e.t_ms, e.message
        );
    }
    println!("report: {}", out.display());
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classifies_drive_errors() {
        let lock = r#"{"error":{"errors":[{"reason":"downloadQuotaExceeded","message":"The download quota for this file has been exceeded."}],"code":403,"message":"The download quota for this file has been exceeded."}}"#;
        assert_eq!(classify(403, lock).0, Outcome::Locked);
        let rate = r#"{"error":{"errors":[{"reason":"userRateLimitExceeded"}],"code":403,"message":"User rate limit exceeded."}}"#;
        assert_eq!(classify(403, rate).0, Outcome::Throttled);
        assert_eq!(classify(429, "{}").0, Outcome::Throttled);
        assert_eq!(classify(503, "{}").0, Outcome::Throttled);
        assert_eq!(
            classify(404, r#"{"error":{"errors":[{"reason":"notFound"}]}}"#).0,
            Outcome::Error
        );
    }
}
