//! `tessera-backup`: D0 base backups, WAL archiving, retention, verification and point-in-time restore.

use std::path::PathBuf;

use clap::{Parser, Subcommand};
use tessera_backup::backup::{self, RestoreOptions, Target};
use tessera_backup::{PgTools, Store};

#[derive(Parser)]
#[command(name = "tessera-backup", about = "D0 backups and point-in-time restore")]
struct Cli {
    /// Backup target: a directory, file:///path, or s3://bucket/prefix?region=..&endpoint=..
    /// (credentials from AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY).
    #[arg(long, env = "TESSERA_BACKUP_TARGET", global = true)]
    target: Option<String>,
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Take a base backup.
    Base {
        #[arg(long, env = "TESSERA_BACKUP_DATABASE_URL", default_value = "postgres://postgres@127.0.0.1:55432/postgres")]
        database_url: String,
        #[arg(long)]
        scratch: Option<PathBuf>,
    },
    /// archive_command: archive-wal "%p" "%f"
    ArchiveWal { path: PathBuf, name: String },
    /// restore_command: fetch-wal %f "%p"
    FetchWal { name: String, dest: PathBuf },
    /// List complete backups.
    List,
    /// Restore a backup into a scratch cluster and check it.
    Verify {
        /// Backup id (default: the newest).
        #[arg(long)]
        backup: Option<String>,
        #[arg(long)]
        scratch: Option<PathBuf>,
        #[arg(long, default_value = "tessera")]
        database: String,
        /// SQL returning one value, run against --database; repeatable.
        #[arg(long)]
        check: Vec<String>,
    },
    /// Lay out a data directory that recovers to a point in time, then start it with pg_ctl.
    Restore {
        #[arg(long)]
        pgdata: PathBuf,
        #[arg(long)]
        backup: Option<String>,
        /// RFC 3339 time: stop before the first transaction committed after it.
        #[arg(long)]
        time: Option<String>,
        /// Stop after this WAL location (e.g. 0/16B3748).
        #[arg(long)]
        lsn: Option<String>,
        #[arg(long)]
        port: Option<u16>,
        /// Keep archive_mode from the backup (the restore becomes the new primary).
        #[arg(long)]
        keep_archiving: bool,
    },
    /// Delete backups (and the WAL only they need) outside the policy.
    Retention {
        #[arg(long, default_value_t = 7)]
        keep_last: usize,
        #[arg(long)]
        keep_days: Option<u32>,
        #[arg(long)]
        apply: bool,
    },
}

fn main() -> std::process::ExitCode {
    // archive/restore commands are run by the server: logs go to stderr (its log).
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()))
        .init();
    let cli = Cli::parse();
    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().expect("runtime");
    match rt.block_on(run(cli)) {
        Ok(code) => code,
        Err(e) => {
            eprintln!("tessera-backup: {e:#}");
            std::process::ExitCode::FAILURE
        }
    }
}

fn options(target: &str, port: Option<u16>, keep_archiving: bool) -> anyhow::Result<RestoreOptions> {
    Ok(RestoreOptions { exe: std::env::current_exe()?, target_url: target.to_string(), port, keep_archiving })
}

async fn pick(store: &Store, id: Option<&str>, target: &Target) -> anyhow::Result<backup::BaseBackup> {
    let all = backup::list(store).await?;
    match id {
        Some(id) => all.into_iter().find(|b| b.id == id).ok_or_else(|| anyhow::anyhow!("no complete backup {id}")),
        None => backup::choose(&all, target).cloned().ok_or_else(|| anyhow::anyhow!("no base backup ends before {target:?}")),
    }
}

async fn run(cli: Cli) -> anyhow::Result<std::process::ExitCode> {
    let url = cli.target.ok_or_else(|| anyhow::anyhow!("--target (TESSERA_BACKUP_TARGET) is required"))?;
    let store = Store::open(&url)?;
    let tools = PgTools::from_env();
    let scratch_or_temp = |s: Option<PathBuf>| s.unwrap_or_else(std::env::temp_dir);
    match cli.cmd {
        Cmd::Base { database_url, scratch } => {
            let b = backup::take_base(&store, &tools, &database_url, &scratch_or_temp(scratch)).await?;
            println!("{}", serde_json::to_string_pretty(&b)?);
        }
        Cmd::ArchiveWal { path, name } => {
            backup::archive_wal(&store, &path, &name).await?;
        }
        Cmd::FetchWal { name, dest } => {
            if !backup::fetch_wal(&store, &name, &dest).await? {
                return Ok(std::process::ExitCode::FAILURE);
            }
        }
        Cmd::List => println!("{}", serde_json::to_string_pretty(&backup::list(&store).await?)?),
        Cmd::Verify { backup: id, scratch, database, check } => {
            let b = pick(&store, id.as_deref(), &Target::Latest).await?;
            let r = backup::verify(&store, &tools, &b, &scratch_or_temp(scratch), &options(&url, None, false)?, &database, &check).await?;
            println!("{}", serde_json::to_string_pretty(&r)?);
            if !r.ok {
                return Ok(std::process::ExitCode::FAILURE);
            }
        }
        Cmd::Restore { pgdata, backup: id, time, lsn, port, keep_archiving } => {
            let target = Target::parse(time.as_deref(), lsn.as_deref())?;
            let b = pick(&store, id.as_deref(), &target).await?;
            let r = backup::restore(&store, &b, &target, &pgdata, &options(&url, port, keep_archiving)?).await?;
            println!("{}", serde_json::to_string_pretty(&r)?);
            eprintln!("start it: pg_ctl -D {} -l restore.log start", pgdata.display());
        }
        Cmd::Retention { keep_last, keep_days, apply } => {
            println!("{}", serde_json::to_string_pretty(&backup::retention(&store, keep_last, keep_days, apply).await?)?);
        }
    }
    Ok(std::process::ExitCode::SUCCESS)
}
