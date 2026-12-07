//! `tessera-e6`: Phase 0 experiment E6, "Is the commit protocol crash-safe?"
//!
//! Spec method: kill workers at random points across 1,000 jobs. Pass: no reader ever
//! sees a partial revision.
//!
//! - **Worker** (`worker` subcommand, its own process): writes one revision's objects
//!   (playlists, init segment, media segments, index), then commits with
//!   `tessera_connector::commit::commit_revision`: verify every object, write the
//!   sealed `tessera.json` last. It prints its phase before each step.
//! - **Supervisor** (`run`): launches jobs with bounded concurrency and kills a share
//!   of them at a uniformly random moment of their run, abruptly (TerminateProcess /
//!   SIGKILL). A share of jobs is launched twice at once on the same revision, like a
//!   retried job, to exercise two committers.
//! - **Readers:** while jobs run, readers keep re-reading every revision. After the
//!   last job there is one final scan. A revision is committed iff its `tessera.json`
//!   opens (it parses and matches its seal). For every committed revision, every
//!   listed object must exist with the listed size and SHA-256. Any failure is a
//!   **partial read**. Torn commit records (present but not openable) are counted:
//!   they are what a reader that only checked existence would have wrongly accepted.

use std::collections::BTreeMap;
use std::io::Write as _;
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use clap::{Parser, Subcommand};
use rand::{Rng, RngCore, SeedableRng, rngs::StdRng};
use tessera_connector::commit::{CommitError, CommitRead, commit_revision, read_commit};
use tessera_connector::verify::{sha256_hex, write_recorded};
use tessera_connector::{Connection, ConnectionsFile};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::sync::{Mutex, Semaphore};

#[derive(Parser)]
#[command(about = "Phase 0 E6: commit protocol crash safety")]
struct Cli {
    #[arg(long, default_value = "connections.local.toml", global = true)]
    connections: PathBuf,
    #[arg(long, default_value = "local-fs", global = true)]
    conn: String,
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Write and commit one revision (run by the supervisor).
    Worker {
        #[arg(long)]
        prefix: String,
        #[arg(long)]
        seed: u64,
        #[arg(long, default_value_t = 12)]
        segments: usize,
        #[arg(long, default_value_t = 256)]
        kib: usize,
        /// Pause between writes, so kills land in every phase.
        #[arg(long, default_value_t = 10)]
        pace_ms: u64,
    },
    /// Run the experiment.
    Run {
        #[arg(long, default_value_t = 1000)]
        jobs: usize,
        #[arg(long, default_value_t = 16)]
        concurrency: usize,
        /// Share of jobs killed at a random moment.
        #[arg(long, default_value_t = 0.7)]
        kill_fraction: f64,
        /// Share of jobs launched twice at once on the same revision (same content).
        #[arg(long, default_value_t = 0.1)]
        duplicate_fraction: f64,
        #[arg(long, default_value_t = 4)]
        readers: usize,
        #[arg(long, default_value_t = 12)]
        segments: usize,
        #[arg(long, default_value_t = 256)]
        kib: usize,
        #[arg(long, default_value_t = 10)]
        pace_ms: u64,
        #[arg(long, default_value_t = 1)]
        seed: u64,
        #[arg(long, default_value = "experiments/E6-commit-crash/results")]
        out: PathBuf,
        /// Delete the run's objects afterwards.
        #[arg(long)]
        cleanup: bool,
    },
}

fn say(line: &str) {
    let mut out = std::io::stdout();
    let _ = writeln!(out, "{line}");
    let _ = out.flush();
}

/// Deterministic object content for (seed, name): duplicates write identical bytes.
fn content(seed: u64, name: &str, len: usize) -> Bytes {
    let mix = name.bytes().fold(seed, |h, b| {
        h.wrapping_mul(1_099_511_628_211).wrapping_add(b as u64)
    });
    let mut rng = StdRng::seed_from_u64(mix);
    let mut v = vec![0u8; len];
    rng.fill_bytes(&mut v);
    Bytes::from(v)
}

async fn worker(
    conn: &Connection,
    prefix: &str,
    seed: u64,
    segments: usize,
    kib: usize,
    pace: u64,
) -> i32 {
    let mut names = vec![
        "hls/master.m3u8".to_string(),
        "hls/720p/media.m3u8".to_string(),
        "cmaf/720p/init.mp4".to_string(),
    ];
    names.extend((1..=segments).map(|i| format!("cmaf/720p/seg_{i:05}.m4s")));
    names.push("index.json".to_string());
    let mut records = vec![];
    for (i, name) in names.iter().enumerate() {
        say(&format!("phase write {i}"));
        let len = if name.contains("seg_") {
            kib << 10
        } else {
            2048
        };
        let path = format!("{prefix}/{name}");
        match write_recorded(conn, &path, content(seed, name, len)).await {
            Ok(r) => records.push(r),
            Err(e) => {
                say(&format!("error write {e}"));
                return 1;
            }
        }
        tokio::time::sleep(Duration::from_millis(pace)).await;
    }
    let body = serde_json::json!({
        "revision": prefix,
        "seed": seed,
        "objects": records.iter().map(|r| serde_json::json!({
            "path": r.path, "size": r.size, "sha256": r.sha256 })).collect::<Vec<_>>(),
    });
    say("phase commit");
    match commit_revision(conn, prefix, &records, &body).await {
        Ok(o) => {
            say(&format!("phase done repaired={}", o.repaired_torn_record));
            0
        }
        Err(CommitError::AlreadyCommitted(_)) => {
            say("phase already-committed");
            3
        }
        Err(e) => {
            say(&format!("error commit {e}"));
            1
        }
    }
}

#[derive(Default)]
struct Tally {
    checks: AtomicU64,
    committed_seen: AtomicU64,
    absent_seen: AtomicU64,
    torn_seen: AtomicU64,
    violations: AtomicU64,
}

/// Validate one revision as a reader would. Returns a violation description.
async fn check_revision(conn: &Connection, prefix: &str, t: &Tally) -> Option<String> {
    t.checks.fetch_add(1, Ordering::Relaxed);
    let body = match read_commit(conn, prefix).await {
        Ok(CommitRead::Committed(b)) => b,
        Ok(CommitRead::Absent) => {
            t.absent_seen.fetch_add(1, Ordering::Relaxed);
            return None;
        }
        Ok(CommitRead::Torn(_)) => {
            t.torn_seen.fetch_add(1, Ordering::Relaxed);
            return None;
        }
        Err(e) => return Some(format!("{prefix}: reading commit record: {e}")),
    };
    t.committed_seen.fetch_add(1, Ordering::Relaxed);
    let objects = body["objects"].as_array().cloned().unwrap_or_default();
    if objects.is_empty() {
        return Some(format!("{prefix}: committed with no objects"));
    }
    for o in objects {
        let path = o["path"].as_str().unwrap_or_default();
        match conn.read_all(path).await {
            Ok(data) => {
                if data.len() as u64 != o["size"].as_u64().unwrap_or(u64::MAX)
                    || sha256_hex(&data) != o["sha256"].as_str().unwrap_or_default()
                {
                    return Some(format!("{prefix}: {path} does not match its commit record"));
                }
            }
            Err(e) => return Some(format!("{prefix}: {path} listed but unreadable: {e}")),
        }
    }
    None
}

#[derive(Debug, Clone, serde::Serialize)]
struct JobOutcome {
    job: usize,
    duplicate: bool,
    killed: bool,
    /// Last phase the worker reported before exit or kill.
    last_phase: String,
    exit: Option<i32>,
}

#[allow(clippy::too_many_arguments)]
async fn run_job(
    exe: &PathBuf,
    cli: &Cli,
    prefix: &str,
    seed: u64,
    kill_after: Option<Duration>,
    segments: usize,
    kib: usize,
    pace: u64,
) -> anyhow::Result<(bool, String, Option<i32>)> {
    let mut child = tokio::process::Command::new(exe)
        .args([
            "--connections",
            &cli.connections.display().to_string(),
            "--conn",
            &cli.conn,
            "worker",
            "--prefix",
            prefix,
            "--seed",
            &seed.to_string(),
            "--segments",
            &segments.to_string(),
            "--kib",
            &kib.to_string(),
            "--pace-ms",
            &pace.to_string(),
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()?;
    let stdout = child.stdout.take().unwrap();
    let last = Arc::new(Mutex::new(String::from("started")));
    let l2 = last.clone();
    let reader = tokio::spawn(async move {
        let mut lines = BufReader::new(stdout).lines();
        while let Ok(Some(line)) = lines.next_line().await {
            *l2.lock().await = line;
        }
    });
    let mut killed = false;
    let status = match kill_after {
        Some(d) => match tokio::time::timeout(d, child.wait()).await {
            Ok(s) => s?,
            Err(_) => {
                child.kill().await?; // abrupt: TerminateProcess / SIGKILL
                killed = true;
                child.wait().await?
            }
        },
        None => child.wait().await?,
    };
    let _ = reader.await;
    let phase = last.lock().await.clone();
    Ok((killed, phase, if killed { None } else { status.code() }))
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    let file = ConnectionsFile::load(&cli.connections)?;
    let conn = Arc::new(Connection::open(&cli.conn, file.get(&cli.conn)?.clone())?);
    match &cli.cmd {
        Cmd::Worker {
            prefix,
            seed,
            segments,
            kib,
            pace_ms,
        } => {
            let code = worker(&conn, prefix, *seed, *segments, *kib, *pace_ms).await;
            std::process::exit(code);
        }
        Cmd::Run { .. } => {}
    }
    let Cmd::Run {
        jobs,
        concurrency,
        kill_fraction,
        duplicate_fraction,
        readers,
        segments,
        kib,
        pace_ms,
        seed,
        out,
        cleanup,
    } = &cli.cmd
    else {
        unreachable!()
    };
    let exe = std::env::current_exe()?;
    let run = format!(
        "e6/{}-{:06x}",
        jiff::Timestamp::now().as_second(),
        rand::random::<u32>() & 0xffffff
    );
    let prefix_of = |j: usize| format!("{run}/asset-{j:05}/rev-1");

    // Calibrate: how long an unkilled job takes.
    eprintln!("calibrating on {} ({})...", cli.conn, conn.scheme());
    let mut cal = vec![];
    for i in 0..3 {
        let t = Instant::now();
        let (_, phase, code) = run_job(
            &exe,
            &cli,
            &format!("{run}/calibrate-{i}"),
            1000 + i,
            None,
            *segments,
            *kib,
            *pace_ms,
        )
        .await?;
        anyhow::ensure!(code == Some(0), "calibration job failed: {phase}");
        cal.push(t.elapsed());
    }
    let job_time = cal.iter().sum::<Duration>() / cal.len() as u32;
    eprintln!(
        "an unkilled job takes ~{job_time:?}; running {jobs} jobs, concurrency {concurrency}"
    );

    // Readers race the writers.
    let tally = Arc::new(Tally::default());
    let launched = Arc::new(AtomicU64::new(0));
    let done = Arc::new(AtomicBool::new(false));
    let violations: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(vec![]));
    let mut reader_tasks = vec![];
    for r in 0..*readers {
        let (conn, tally, launched, done, violations, run) = (
            conn.clone(),
            tally.clone(),
            launched.clone(),
            done.clone(),
            violations.clone(),
            run.clone(),
        );
        reader_tasks.push(tokio::spawn(async move {
            let mut rng = StdRng::seed_from_u64(9000 + r as u64);
            while !done.load(Ordering::Relaxed) {
                let n = launched.load(Ordering::Relaxed) as usize;
                if n == 0 {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                    continue;
                }
                // Bias towards recent jobs, where writers are active.
                let j = if rng.random_bool(0.7) {
                    n.saturating_sub(1 + rng.random_range(0..32.min(n)))
                } else {
                    rng.random_range(0..n)
                };
                if let Some(v) =
                    check_revision(&conn, &format!("{run}/asset-{j:05}/rev-1"), &tally).await
                {
                    tally.violations.fetch_add(1, Ordering::Relaxed);
                    violations.lock().await.push(v);
                }
            }
        }));
    }

    // Jobs.
    let sem = Arc::new(Semaphore::new(*concurrency));
    let mut rng = StdRng::seed_from_u64(*seed);
    let outcomes: Arc<Mutex<Vec<JobOutcome>>> = Arc::new(Mutex::new(vec![]));
    let mut tasks = vec![];
    let t0 = Instant::now();
    for j in 0..*jobs {
        let dup = rng.random_bool(*duplicate_fraction);
        let copies = if dup { 2 } else { 1 };
        for c in 0..copies {
            let kill = rng.random_bool(*kill_fraction);
            let kill_after = kill.then(|| job_time.mul_f64(rng.random_range(0.0..1.3)));
            let permit = sem.clone().acquire_owned().await?;
            launched.store((j + 1) as u64, Ordering::Relaxed);
            let (exe, outcomes, prefix) = (exe.clone(), outcomes.clone(), prefix_of(j));
            let cli2 = Cli {
                connections: cli.connections.clone(),
                conn: cli.conn.clone(),
                cmd: Cmd::Worker {
                    prefix: String::new(),
                    seed: 0,
                    segments: 0,
                    kib: 0,
                    pace_ms: 0,
                },
            };
            let (segments, kib, pace) = (*segments, *kib, *pace_ms);
            tasks.push(tokio::spawn(async move {
                let r = run_job(
                    &exe, &cli2, &prefix, j as u64, kill_after, segments, kib, pace,
                )
                .await;
                drop(permit);
                let (killed, last_phase, exit) =
                    r.unwrap_or((false, "spawn error".into(), Some(-1)));
                outcomes.lock().await.push(JobOutcome {
                    job: j,
                    duplicate: c == 1,
                    killed,
                    last_phase,
                    exit,
                });
            }));
        }
        if (j + 1) % 100 == 0 {
            eprintln!(
                "  {} jobs launched, {:.0} s, reader checks {}, violations {}",
                j + 1,
                t0.elapsed().as_secs_f64(),
                tally.checks.load(Ordering::Relaxed),
                tally.violations.load(Ordering::Relaxed)
            );
        }
    }
    for t in tasks {
        let _ = t.await;
    }
    done.store(true, Ordering::Relaxed);
    for r in reader_tasks {
        let _ = r.await;
    }

    // Final scan of every revision.
    let mut final_state = BTreeMap::<&str, u64>::new();
    for j in 0..*jobs {
        let p = prefix_of(j);
        match read_commit(&conn, &p).await? {
            CommitRead::Committed(_) => *final_state.entry("committed").or_default() += 1,
            CommitRead::Absent => *final_state.entry("absent").or_default() += 1,
            CommitRead::Torn(_) => *final_state.entry("torn").or_default() += 1,
        }
        if let Some(v) = check_revision(&conn, &p, &tally).await {
            tally.violations.fetch_add(1, Ordering::Relaxed);
            violations.lock().await.push(format!("final: {v}"));
        }
    }

    let outcomes = outcomes.lock().await.clone();
    let mut by_phase = BTreeMap::<String, u64>::new();
    for o in outcomes.iter().filter(|o| o.killed) {
        let phase = o
            .last_phase
            .split_whitespace()
            .take(2)
            .collect::<Vec<_>>()
            .join(" ");
        let bucket = if phase.starts_with("phase write") {
            "during object writes".to_string()
        } else {
            phase
        };
        *by_phase.entry(bucket).or_default() += 1;
    }
    let count = |f: &dyn Fn(&JobOutcome) -> bool| outcomes.iter().filter(|o| f(o)).count();
    let v = violations.lock().await.clone();
    let l = |a: &AtomicU64| a.load(Ordering::Relaxed);
    let report = serde_json::json!({
        "experiment": "E6",
        "finished_at": jiff::Timestamp::now().to_string(),
        "connection": cli.conn, "scheme": conn.scheme(),
        "conditional_write_declared": conn.capabilities().conditional_write.declared,
        "jobs": jobs, "worker_processes": outcomes.len(), "concurrency": concurrency,
        "kill_fraction": kill_fraction, "duplicate_fraction": duplicate_fraction,
        "job_time_ms": job_time.as_millis(), "wall_s": t0.elapsed().as_secs_f64(),
        "killed": count(&|o| o.killed),
        "killed_by_phase": by_phase,
        "completed_commit": count(&|o| o.exit == Some(0)),
        "already_committed": count(&|o| o.exit == Some(3)),
        "worker_errors": count(&|o| !o.killed && o.exit != Some(0) && o.exit != Some(3)),
        "worker_error_examples": outcomes.iter()
            .filter(|o| !o.killed && o.exit != Some(0) && o.exit != Some(3))
            .take(10)
            .map(|o| serde_json::json!({ "job": o.job, "duplicate_copy": o.duplicate, "last": o.last_phase }))
            .collect::<Vec<_>>(),
        "worker_errors_in_duplicated_jobs": outcomes.iter()
            .filter(|o| !o.killed && o.exit != Some(0) && o.exit != Some(3))
            .filter(|o| outcomes.iter().filter(|x| x.job == o.job).count() > 1)
            .count(),
        "repaired_torn_records": count(&|o| o.last_phase.contains("repaired=true")),
        "reader_checks": l(&tally.checks),
        "committed_seen": l(&tally.committed_seen), "absent_seen": l(&tally.absent_seen),
        "torn_seen": l(&tally.torn_seen),
        "final_state": final_state,
        "violations": l(&tally.violations),
        "violation_examples": v.iter().take(20).collect::<Vec<_>>(),
        "pass": v.is_empty(),
    });
    let md = format!(
        "## E6: commit protocol crash safety ({} / {})\n\n\
         {jobs} jobs ({} worker processes incl. duplicates), {} killed at random, concurrency {concurrency}.\n\n\
         | Measure | Value |\n|---|---|\n\
         | Killed before first write / during object writes / during commit / after | {} / {} / {} / {} |\n\
         | Commits completed / already committed (duplicates) / worker errors | {} / {} / {} |\n\
         | Torn commit records seen by readers (would fool an existence-only reader) | {} |\n\
         | Torn records repaired by a later commit | {} |\n\
         | Reader checks / committed revisions verified | {} / {} |\n\
         | Final: committed / absent / torn | {} / {} / {} |\n\
         | **Partial revisions seen (violations)** | **{}** |\n\n\
         **E6 {}**\n",
        cli.conn,
        conn.scheme(),
        outcomes.len(),
        count(&|o| o.killed),
        by_phase.get("started").unwrap_or(&0),
        by_phase.get("during object writes").unwrap_or(&0),
        by_phase.get("phase commit").unwrap_or(&0),
        by_phase
            .iter()
            .filter(|(k, _)| k.starts_with("phase done") || k.starts_with("phase already"))
            .map(|(_, v)| v)
            .sum::<u64>(),
        count(&|o| o.exit == Some(0)),
        count(&|o| o.exit == Some(3)),
        count(&|o| !o.killed && o.exit != Some(0) && o.exit != Some(3)),
        l(&tally.torn_seen),
        count(&|o| o.last_phase.contains("repaired=true")),
        l(&tally.checks),
        l(&tally.committed_seen),
        final_state.get("committed").unwrap_or(&0),
        final_state.get("absent").unwrap_or(&0),
        final_state.get("torn").unwrap_or(&0),
        v.len(),
        if v.is_empty() { "PASS" } else { "FAIL" },
    );
    println!("{md}");
    for e in v.iter().take(5) {
        println!("violation: {e}");
    }
    std::fs::create_dir_all(out)?;
    let stamp = jiff::Timestamp::now().as_second();
    std::fs::write(
        out.join(format!("e6-{}-{stamp}.json", cli.conn)),
        serde_json::to_vec_pretty(&report)?,
    )?;
    std::fs::write(out.join(format!("e6-{}-{stamp}.md", cli.conn)), &md)?;
    if *cleanup {
        let _ = conn
            .operator()
            .delete_with(&format!("{run}/"))
            .recursive(true)
            .await;
    }
    // CI runs this as the crash-injection suite: any violation fails the build.
    anyhow::ensure!(v.is_empty(), "{} readers saw a partial revision", v.len());
    Ok(())
}
