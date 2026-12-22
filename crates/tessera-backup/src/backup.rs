//! Base backups, the WAL archive, retention, verification and point-in-time restore.

use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use anyhow::Context;
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use sqlx::Connection;
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;

use crate::pg::{Cluster, PgTools, free_port};
use crate::store::Store;

pub const BACKUP_FILE: &str = "backup.json";
const FILES: [&str; 3] = ["base.tar.gz", "pg_wal.tar.gz", "backup_manifest"];

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct FileRecord {
    pub name: String,
    pub size: u64,
    pub sha256: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct BaseBackup {
    pub id: String,
    /// Server clock (UTC, RFC 3339) before the backup started and after it ended: a
    /// restore to a time picks a backup that ended before it.
    pub started_at: String,
    pub finished_at: String,
    pub timeline: u32,
    pub start_lsn: String,
    pub end_lsn: String,
    /// First WAL segment the backup needs; older segments are for older backups only.
    pub start_wal: String,
    pub wal_segment_size: u64,
    pub server_version: String,
    pub system_identifier: String,
    pub files: Vec<FileRecord>,
    pub elapsed_s: f64,
}

impl BaseBackup {
    pub fn finished(&self) -> OffsetDateTime {
        OffsetDateTime::parse(&self.finished_at, &Rfc3339).unwrap_or(OffsetDateTime::UNIX_EPOCH)
    }
}

/// Where a restore stops.
#[derive(Debug, Clone, PartialEq)]
pub enum Target {
    /// Replay every archived segment.
    Latest,
    /// Stop at the backup's consistency point (verification).
    Immediate,
    /// Stop before the first transaction committed after this time.
    Time(OffsetDateTime),
    /// Stop after this WAL location.
    Lsn(u64),
}

impl Target {
    pub fn parse(time: Option<&str>, lsn: Option<&str>) -> anyhow::Result<Target> {
        Ok(match (time, lsn) {
            (Some(_), Some(_)) => anyhow::bail!("give a time or an LSN, not both"),
            (Some(t), None) => Target::Time(OffsetDateTime::parse(t, &Rfc3339).with_context(|| format!("{t:?} is not an RFC 3339 time"))?),
            (None, Some(l)) => Target::Lsn(parse_lsn(l)?),
            (None, None) => Target::Latest,
        })
    }
}

pub fn parse_lsn(s: &str) -> anyhow::Result<u64> {
    let (hi, lo) = s.split_once('/').with_context(|| format!("{s:?} is not an LSN like 0/16B3748"))?;
    Ok((u64::from_str_radix(hi, 16)? << 32) | u64::from_str_radix(lo, 16)?)
}

pub fn format_lsn(lsn: u64) -> String {
    format!("{:X}/{:X}", lsn >> 32, lsn & 0xFFFF_FFFF)
}

/// WAL segment file name holding `lsn`.
pub fn wal_name(timeline: u32, lsn: u64, seg_size: u64) -> String {
    let segno = lsn / seg_size;
    let per_id = 0x1_0000_0000 / seg_size;
    format!("{timeline:08X}{:08X}{:08X}", segno / per_id, segno % per_id)
}

/// A WAL segment name (24 hex digits): (timeline, segment number order key).
fn segment_key(name: &str) -> Option<(&str, &str)> {
    (name.len() >= 24 && name[..24].bytes().all(|b| b.is_ascii_hexdigit())).then(|| (&name[..8], &name[8..24]))
}

async fn server_now(c: &mut sqlx::PgConnection) -> anyhow::Result<String> {
    Ok(sqlx::query_scalar("SELECT to_char(clock_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"')")
        .fetch_one(c)
        .await?)
}

/// Take a base backup of the cluster at `url` (a replication-capable role) into the
/// target. `scratch` holds the tar files until they are uploaded.
pub async fn take_base(store: &Store, tools: &PgTools, url: &str, scratch: &Path) -> anyhow::Result<BaseBackup> {
    let started = Instant::now();
    let mut c = sqlx::PgConnection::connect(url).await.context("connecting to the cluster")?;
    let started_at = server_now(&mut c).await?;
    let server_version: String = sqlx::query_scalar("SHOW server_version").fetch_one(&mut c).await?;
    let system_identifier: i64 = sqlx::query_scalar("SELECT system_identifier FROM pg_control_system()").fetch_one(&mut c).await?;
    let seg: String = sqlx::query_scalar("SELECT setting FROM pg_settings WHERE name = 'wal_segment_size'").fetch_one(&mut c).await?;
    let wal_segment_size: u64 = seg.parse()?;
    let id = format!(
        "{}-{}",
        started_at.replace(['-', ':'], "").split('.').next().unwrap_or_default(),
        &hex::encode(rand_bytes())[..6]
    );
    let dir = scratch.join(format!("base-{id}"));
    let d = dir.to_string_lossy().into_owned();
    let label = format!("tessera-{id}");
    tools.run(
        "pg_basebackup",
        &["-d", url, "-D", &d, "-Ft", "-z", "-X", "stream", "--checkpoint=fast", "--no-sync", "-l", &label],
    )?;
    let finished_at = server_now(&mut c).await?;
    let _ = c.close().await;
    let manifest: serde_json::Value = serde_json::from_slice(&std::fs::read(dir.join("backup_manifest"))?)?;
    let range = &manifest["WAL-Ranges"][0];
    let timeline = range["Timeline"].as_u64().context("manifest without a timeline")? as u32;
    let start_lsn = range["Start-LSN"].as_str().context("manifest without Start-LSN")?.to_string();
    let end_lsn = range["End-LSN"].as_str().context("manifest without End-LSN")?.to_string();
    let extra: Vec<String> = std::fs::read_dir(&dir)?
        .filter_map(|e| e.ok()?.file_name().into_string().ok())
        .filter(|n| !FILES.contains(&n.as_str()))
        .collect();
    if !extra.is_empty() {
        anyhow::bail!("unexpected backup files {extra:?} (tablespaces are not supported)");
    }
    let mut files = vec![];
    for name in FILES {
        let (size, sha256) = store.upload(&dir.join(name), &format!("base/{id}/{name}")).await?;
        files.push(FileRecord { name: name.into(), size, sha256 });
    }
    let b = BaseBackup {
        start_wal: wal_name(timeline, parse_lsn(&start_lsn)?, wal_segment_size),
        id,
        started_at,
        finished_at,
        timeline,
        start_lsn,
        end_lsn,
        wal_segment_size,
        server_version,
        system_identifier: system_identifier.to_string(),
        files,
        elapsed_s: started.elapsed().as_secs_f64(),
    };
    store.write(&format!("base/{}/{BACKUP_FILE}", b.id), Bytes::from(serde_json::to_vec_pretty(&b)?)).await?;
    let _ = std::fs::remove_dir_all(&dir);
    tracing::info!(id = %b.id, end_lsn = %b.end_lsn, elapsed_s = b.elapsed_s, "base backup stored");
    Ok(b)
}

fn rand_bytes() -> [u8; 8] {
    use sha2::Digest;
    let seed = format!("{:?}{}", std::time::SystemTime::now(), std::process::id());
    let h = sha2::Sha256::digest(seed.as_bytes());
    let mut out = [0u8; 8];
    out.copy_from_slice(&h[..8]);
    out
}

/// `archive_command`: store a completed WAL segment (or history file). Re-archiving the same content succeeds;
pub async fn archive_wal(store: &Store, local: &Path, name: &str) -> anyhow::Result<bool> {
    let path = format!("wal/{name}");
    let data = Bytes::from(tokio::fs::read(local).await.with_context(|| format!("reading {}", local.display()))?);
    if let Some(existing) = store.read(&path).await? {
        if sha256(&existing) == sha256(&data) {
            return Ok(false);
        }
        anyhow::bail!("{path} is already archived with different content");
    }
    store.write(&path, data).await?;
    Ok(true)
}

/// `restore_command`: fetch a WAL file; `false` when the archive does not have it
/// (the server then ends recovery or tries the next source).
pub async fn fetch_wal(store: &Store, name: &str, dest: &Path) -> anyhow::Result<bool> {
    Ok(store.download(&format!("wal/{name}"), dest).await?.is_some())
}

fn sha256(b: &[u8]) -> String {
    use sha2::Digest;
    hex::encode(sha2::Sha256::digest(b))
}

/// Complete backups, oldest first.
pub async fn list(store: &Store) -> anyhow::Result<Vec<BaseBackup>> {
    let mut out = vec![];
    for dir in store.list("base").await? {
        let id = dir.trim_end_matches('/');
        if let Some(b) = store.read(&format!("base/{id}/{BACKUP_FILE}")).await? {
            out.push(serde_json::from_slice::<BaseBackup>(&b).with_context(|| format!("base/{id}/{BACKUP_FILE}"))?);
        }
    }
    out.sort_by(|a, b| a.id.cmp(&b.id));
    Ok(out)
}

/// The newest backup a restore to `target` can start from.
pub fn choose<'a>(backups: &'a [BaseBackup], target: &Target) -> Option<&'a BaseBackup> {
    backups.iter().rev().find(|b| match target {
        Target::Latest | Target::Immediate => true,
        Target::Time(t) => b.finished() <= *t,
        Target::Lsn(l) => parse_lsn(&b.end_lsn).is_ok_and(|e| e <= *l),
    })
}

#[derive(Debug, Clone)]
pub struct RestoreOptions {
    /// This program, for `restore_command`.
    pub exe: PathBuf,
    /// The target URL as given (for `restore_command`).
    pub target_url: String,
    pub port: Option<u16>,
    /// Keep the backup's archive settings (a production restore that becomes the new
    /// primary); off by default so a drill never writes into the archive.
    pub keep_archiving: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct RestoreReport {
    pub backup: String,
    pub target: String,
    pub data_dir: String,
    pub bytes: u64,
    pub elapsed_s: f64,
}

/// Lay out a data directory that recovers from `backup` to `target` when started: base and WAL tars extracted,
/// checksums checked, `recovery.signal` and the recovery settings in postgresql.auto.conf.
pub async fn restore(store: &Store, backup: &BaseBackup, target: &Target, data: &Path, o: &RestoreOptions) -> anyhow::Result<RestoreReport> {
    let started = Instant::now();
    if data.exists() && std::fs::read_dir(data)?.next().is_some() {
        anyhow::bail!("{} is not empty", data.display());
    }
    std::fs::create_dir_all(data)?;
    let mut bytes = 0;
    for f in &backup.files {
        let local = data.join(format!(".restore-{}", f.name));
        let (size, sha) = store
            .download(&format!("base/{}/{}", backup.id, f.name), &local)
            .await?
            .with_context(|| format!("base/{}/{} is missing", backup.id, f.name))?;
        if (size, sha.as_str()) != (f.size, f.sha256.as_str()) {
            anyhow::bail!("base/{}/{}: {size} bytes sha256 {sha}, expected {} bytes {}", backup.id, f.name, f.size, f.sha256);
        }
        bytes += size;
        match f.name.as_str() {
            "base.tar.gz" => untar(&local, data)?,
            "pg_wal.tar.gz" => untar(&local, &data.join("pg_wal"))?,
            _ => {}
        }
        std::fs::remove_file(&local)?;
    }
    std::fs::write(data.join("recovery.signal"), b"")?;
    let exe = o.exe.to_string_lossy().replace('\\', "/");
    let mut conf = format!(
        "\n# tessera-backup restore of {} to {target:?}\nrestore_command = '\"{exe}\" fetch-wal --target \"{}\" %f \"%p\"'\n",
        backup.id,
        o.target_url.replace('\'', "''")
    );
    match target {
        Target::Latest => {}
        Target::Immediate => conf.push_str("recovery_target = 'immediate'\n"),
        // The server's own syntax: it refuses ISO 8601's `T`.
        Target::Time(t) => conf.push_str(&format!(
            "recovery_target_time = '{}'\n",
            t.to_offset(time::UtcOffset::UTC).format(time::macros::format_description!("[year]-[month]-[day] [hour]:[minute]:[second].[subsecond digits:6]+00"))?
        )),
        Target::Lsn(l) => conf.push_str(&format!("recovery_target_lsn = '{}'\n", format_lsn(*l))),
    }
    if *target != Target::Latest {
        conf.push_str("recovery_target_action = 'promote'\n");
    }
    if !o.keep_archiving {
        conf.push_str("archive_mode = off\n");
    }
    if let Some(p) = o.port {
        conf.push_str(&format!("port = {p}\n"));
    }
    use std::io::Write;
    std::fs::OpenOptions::new().append(true).create(true).open(data.join("postgresql.auto.conf"))?.write_all(conf.as_bytes())?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(data, std::fs::Permissions::from_mode(0o700))?;
    }
    Ok(RestoreReport {
        backup: backup.id.clone(),
        target: format!("{target:?}"),
        data_dir: data.display().to_string(),
        bytes,
        elapsed_s: started.elapsed().as_secs_f64(),
    })
}

fn untar(file: &Path, into: &Path) -> anyhow::Result<()> {
    std::fs::create_dir_all(into)?;
    let gz = flate2::read::GzDecoder::new(std::fs::File::open(file)?);
    let mut a = tar::Archive::new(gz);
    a.set_preserve_permissions(false);
    a.unpack(into).with_context(|| format!("extracting {}", file.display()))?;
    Ok(())
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VerifyReport {
    pub backup: String,
    pub ok: bool,
    pub verified_at: String,
    /// Databases that answered, with their table counts.
    pub databases: Vec<(String, i64)>,
    /// Results of the extra checks (`SQL => first value`).
    pub checks: Vec<(String, String)>,
    /// Archived WAL from the backup's start: segments present, and the first gap.
    pub wal_segments: usize,
    pub wal_gap_after: Option<String>,
    pub error: Option<String>,
    pub restore_s: f64,
    pub elapsed_s: f64,
}

/// Restore `backup` into a scratch cluster (to its consistency point), start it, query every database and run
/// `checks` against `check_db`; then stop and delete it. The report is also stored as `base/<id>/verified.json`.
pub async fn verify(
    store: &Store,
    tools: &PgTools,
    backup: &BaseBackup,
    scratch: &Path,
    o: &RestoreOptions,
    check_db: &str,
    checks: &[String],
) -> anyhow::Result<VerifyReport> {
    let started = Instant::now();
    let data = scratch.join(format!("verify-{}", backup.id));
    let _ = std::fs::remove_dir_all(&data);
    let port = free_port();
    let mut report = VerifyReport {
        backup: backup.id.clone(),
        ok: false,
        verified_at: String::new(),
        databases: vec![],
        checks: vec![],
        wal_segments: 0,
        wal_gap_after: None,
        error: None,
        restore_s: 0.0,
        elapsed_s: 0.0,
    };
    let (n, gap) = wal_chain(store, backup).await?;
    (report.wal_segments, report.wal_gap_after) = (n, gap);
    let opts = RestoreOptions { port: Some(port), keep_archiving: false, ..o.clone() };
    let outcome: anyhow::Result<()> = async {
        restore(store, backup, &Target::Immediate, &data, &opts).await?;
        let mut c = Cluster::existing(tools, &data, port);
        c.start()?;
        c.wait_promoted(Duration::from_secs(300)).await?;
        report.restore_s = started.elapsed().as_secs_f64();
        let mut conn = c.connect("postgres").await?;
        let dbs: Vec<String> = sqlx::query_scalar("SELECT datname::text FROM pg_database WHERE datallowconn AND NOT datistemplate ORDER BY 1")
            .fetch_all(&mut conn)
            .await?;
        for db in dbs {
            let mut dc = c.connect(&db).await?;
            let n: i64 = sqlx::query_scalar("SELECT count(*) FROM pg_class WHERE relkind = 'r'").fetch_one(&mut dc).await?;
            report.databases.push((db.clone(), n));
            if db == check_db {
                for q in checks {
                    let v: Option<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!("SELECT ({q})::text")))
                        .fetch_one(&mut dc)
                        .await
                        .with_context(|| format!("check {q:?}"))?;
                    report.checks.push((q.clone(), v.unwrap_or_default()));
                }
            }
        }
        drop(conn);
        c.stop()?;
        Ok(())
    }
    .await;
    let _ = std::fs::remove_dir_all(&data);
    let _ = std::fs::remove_file(data.with_extension("log"));
    match outcome {
        Ok(()) => report.ok = checks.is_empty() || report.checks.len() == checks.len(),
        Err(e) => report.error = Some(format!("{e:#}")),
    }
    report.verified_at = OffsetDateTime::now_utc().format(&Rfc3339)?;
    report.elapsed_s = started.elapsed().as_secs_f64();
    store
        .write(&format!("base/{}/verified.json", backup.id), Bytes::from(serde_json::to_vec_pretty(&report)?))
        .await?;
    Ok(report)
}

/// Archived segments from the backup's first one on its timeline, and the last one
/// before a hole (a restore past it would stop there).
async fn wal_chain(store: &Store, backup: &BaseBackup) -> anyhow::Result<(usize, Option<String>)> {
    let tl = format!("{:08X}", backup.timeline);
    let per_id = 0x1_0000_0000 / backup.wal_segment_size;
    let num = |n: &str| -> Option<u64> { Some(u64::from_str_radix(&n[8..16], 16).ok()? * per_id + u64::from_str_radix(&n[16..24], 16).ok()?) };
    let mut segs: Vec<u64> = store
        .list("wal")
        .await?
        .into_iter()
        .filter(|n| n.len() == 24 && n.starts_with(&tl) && n.as_str() >= backup.start_wal.as_str())
        .filter_map(|n| num(&n))
        .collect();
    segs.sort();
    let gap = segs.windows(2).find(|w| w[1] != w[0] + 1).map(|w| {
        format!("{tl}{:08X}{:08X}", w[0] / per_id, w[0] % per_id)
    });
    Ok((segs.len(), gap))
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct RetentionReport {
    pub kept: Vec<String>,
    pub deleted: Vec<String>,
    pub wal_deleted: usize,
    pub wal_kept: usize,
    /// Restores can reach back to here.
    pub oldest_restore_point: Option<String>,
}

/// Keep the newest `keep_last` backups (at least one) and every backup that finished within `keep_days`; delete the
/// rest, then the WAL only they needed. History files are always kept.
pub async fn retention(store: &Store, keep_last: usize, keep_days: Option<u32>, apply: bool) -> anyhow::Result<RetentionReport> {
    let backups = list(store).await?;
    let cutoff = keep_days.map(|d| OffsetDateTime::now_utc() - time::Duration::days(d as i64));
    let n = backups.len();
    let keep = |i: usize, b: &BaseBackup| i + keep_last.max(1) >= n || cutoff.is_some_and(|c| b.finished() >= c);
    let mut r = RetentionReport::default();
    for (i, b) in backups.iter().enumerate() {
        if keep(i, b) {
            r.kept.push(b.id.clone());
        } else {
            r.deleted.push(b.id.clone());
            if apply {
                store.delete_dir(&format!("base/{}", b.id)).await?;
            }
        }
    }
    let Some(oldest) = backups.iter().enumerate().find(|(i, b)| keep(*i, b)).map(|(_, b)| b) else { return Ok(r) };
    r.oldest_restore_point = Some(oldest.finished_at.clone());
    let floor = &oldest.start_wal[8..24];
    for name in store.list("wal").await? {
        match segment_key(&name) {
            Some((_, seg)) if seg < floor && !name.ends_with(".history") => {
                r.wal_deleted += 1;
                if apply {
                    store.delete(&format!("wal/{name}")).await?;
                }
            }
            _ => r.wal_kept += 1,
        }
    }
    Ok(r)
}
