//! Point-in-time restore drill (Phase 3 week 34): a throwaway cluster archives its WAL through `tessera-backup
//! archive-wal`; rows are written before and after a base backup at known times;

use std::path::Path;
use std::time::{Duration, Instant};

use tessera_backup::backup::{self, RestoreOptions, Target, parse_lsn};
use tessera_backup::{Cluster, PgTools, Store};
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;

fn tools() -> Option<PgTools> {
    let t = PgTools::from_env();
    match t.version() {
        Some(v) => {
            eprintln!("using {v}");
            Some(t)
        }
        None if std::env::var("TESSERA_REQUIRE_PG_TOOLS").is_ok_and(|v| v == "1") => panic!("PostgreSQL server programs not found"),
        None => {
            eprintln!("SKIPPED: initdb/pg_ctl not found (set TESSERA_PG_BIN)");
            None
        }
    }
}

/// Scratch on `TESSERA_TEST_DIR` when set (clusters and WAL are large).
fn scratch() -> tempfile::TempDir {
    match std::env::var_os("TESSERA_TEST_DIR") {
        Some(d) => {
            std::fs::create_dir_all(&d).unwrap();
            tempfile::tempdir_in(d).unwrap()
        }
        None => tempfile::tempdir().unwrap(),
    }
}

async fn exec(c: &Cluster, sql: &str) {
    let mut conn = c.connect("drill").await.unwrap();
    sqlx::raw_sql(sqlx::AssertSqlSafe(sql.to_string())).execute(&mut conn).await.unwrap();
}

async fn scalar(c: &Cluster, db: &str, sql: &'static str) -> String {
    let mut conn = c.connect(db).await.unwrap();
    sqlx::query_scalar(sql).fetch_one(&mut conn).await.unwrap()
}

/// Rows per batch in a restored cluster.
async fn batches(c: &Cluster) -> Vec<(String, i64)> {
    let mut conn = c.connect("drill").await.unwrap();
    sqlx::query_as("SELECT batch, count(*) FROM rows GROUP BY batch ORDER BY batch").fetch_all(&mut conn).await.unwrap()
}

async fn restore_and_count(store: &Store, tools: &PgTools, o: &RestoreOptions, dir: &Path, name: &str, target: Target) -> (Vec<(String, i64)>, f64) {
    let all = backup::list(store).await.unwrap();
    let b = backup::choose(&all, &target).expect("a backup before the target").clone();
    let started = Instant::now();
    let port = tessera_backup::pg::free_port();
    let data = dir.join(name);
    backup::restore(store, &b, &target, &data, &RestoreOptions { port: Some(port), ..o.clone() }).await.unwrap();
    let mut c = Cluster::existing(tools, &data, port);
    c.start().unwrap();
    c.wait_promoted(Duration::from_secs(300)).await.unwrap();
    let elapsed = started.elapsed().as_secs_f64();
    let rows = batches(&c).await;
    c.stop().unwrap();
    (rows, elapsed)
}

fn rows(spec: &[(&str, i64)]) -> Vec<(String, i64)> {
    spec.iter().map(|(b, n)| (b.to_string(), *n)).collect()
}

#[tokio::test]
async fn point_in_time_restore_drill() {
    let Some(tools) = tools() else { return };
    let dir = scratch();
    let archive = dir.path().join("archive");
    let target_url = archive.to_string_lossy().replace('\\', "/");
    let store = Store::open(&target_url).unwrap();
    let exe = env!("CARGO_BIN_EXE_tessera-backup").replace('\\', "/");
    let o = RestoreOptions { exe: exe.clone().into(), target_url: target_url.clone(), port: None, keep_archiving: false };

    let conf = format!(
        "wal_level = replica\narchive_mode = on\narchive_command = '\"{exe}\" archive-wal --target \"{target_url}\" \"%p\" \"%f\"'\nmax_wal_senders = 4\nfsync = off\n"
    );
    let mut primary = Cluster::init(&tools, &dir.path().join("primary"), tessera_backup::pg::free_port(), &conf).unwrap();
    primary.start().unwrap();
    {
        let mut c = primary.connect("postgres").await.unwrap();
        sqlx::query("CREATE DATABASE drill").execute(&mut c).await.unwrap();
    }
    exec(&primary, "CREATE TABLE rows (id serial PRIMARY KEY, batch text NOT NULL, at timestamptz NOT NULL DEFAULT clock_timestamp())").await;
    exec(&primary, "INSERT INTO rows (batch) SELECT 'a' FROM generate_series(1, 100)").await;

    let t0 = Instant::now();
    let b1 = backup::take_base(&store, &tools, &primary.url("postgres"), dir.path()).await.unwrap();
    let base_s = t0.elapsed().as_secs_f64();
    let base_bytes: u64 = b1.files.iter().map(|f| f.size).sum();

    // After the backup: b, then (a known time) c, then (a known LSN) d.
    exec(&primary, "INSERT INTO rows (batch) SELECT 'b' FROM generate_series(1, 50)").await;
    let after_b = scalar(&primary, "drill", "SELECT to_char(clock_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"')").await;
    tokio::time::sleep(Duration::from_millis(1200)).await;
    exec(&primary, "INSERT INTO rows (batch) SELECT 'c' FROM generate_series(1, 25)").await;
    let after_c = scalar(&primary, "drill", "SELECT pg_current_wal_insert_lsn()::text").await;
    exec(&primary, "INSERT INTO rows (batch) SELECT 'd' FROM generate_series(1, 10)").await;
    // Force the last segment out and wait for the archive to hold it.
    let last = scalar(&primary, "postgres", "SELECT pg_walfile_name(pg_switch_wal())").await;
    let deadline = Instant::now() + Duration::from_secs(120);
    while !store.exists(&format!("wal/{last}")).await.unwrap() {
        assert!(Instant::now() < deadline, "{last} never archived; server log:\n{}", primary.log_tail());
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let archived = store.list("wal").await.unwrap();
    eprintln!("base backup {} ({base_bytes} B) in {base_s:.2}s; {} WAL files archived; b ends {after_b}, c ends at {after_c}", b1.id, archived.len());

    // Archiving the same segment again is a no-op; different content is refused.
    let seg = dir.path().join("primary/pg_wal").join(&last);
    if seg.exists() {
        assert!(!backup::archive_wal(&store, &seg, &last).await.unwrap());
    }
    let other = dir.path().join("other");
    std::fs::write(&other, b"not this segment").unwrap();
    assert!(backup::archive_wal(&store, &other, &last).await.is_err());

    let time_target = Target::Time(OffsetDateTime::parse(&after_b, &Rfc3339).unwrap());
    let (at_time, s1) = restore_and_count(&store, &tools, &o, dir.path(), "r-time", time_target.clone()).await;
    assert_eq!(at_time, rows(&[("a", 100), ("b", 50)]), "restore to {after_b}");
    let (at_lsn, s2) = restore_and_count(&store, &tools, &o, dir.path(), "r-lsn", Target::Lsn(parse_lsn(&after_c).unwrap())).await;
    assert_eq!(at_lsn, rows(&[("a", 100), ("b", 50), ("c", 25)]), "restore to {after_c}");
    let (latest, s3) = restore_and_count(&store, &tools, &o, dir.path(), "r-latest", Target::Latest).await;
    assert_eq!(latest, rows(&[("a", 100), ("b", 50), ("c", 25), ("d", 10)]));
    eprintln!("PITR: to time {s1:.2}s, to LSN {s2:.2}s, to end of archive {s3:.2}s");

    // A restore never writes into the archive (archive_mode off in the restore).
    let after = store.list("wal").await.unwrap();
    assert!(after.iter().all(|n| n.starts_with("00000001") || n == ".tmp/"), "{after:?}");

    // Verification: a scratch restore that answers the checks, recorded next to it.
    let v = backup::verify(&store, &tools, &b1, dir.path(), &o, "drill", &["SELECT count(*) FROM rows".into()]).await.unwrap();
    assert!(v.ok, "{v:?}");
    assert_eq!(v.checks[0].1, "100", "the backup's consistency point holds batch a only");
    assert!(v.databases.iter().any(|(d, _)| d == "drill") && v.wal_gap_after.is_none() && v.wal_segments >= 1, "{v:?}");
    assert!(store.exists(&format!("base/{}/verified.json", b1.id)).await.unwrap());
    eprintln!("verify: {:.2}s ({} WAL segments, no gap)", v.elapsed_s, v.wal_segments);

    // Retention: a second backup; keeping one drops the first and the WAL before it.
    exec(&primary, "INSERT INTO rows (batch) SELECT 'e' FROM generate_series(1, 5)").await;
    let b2 = backup::take_base(&store, &tools, &primary.url("postgres"), dir.path()).await.unwrap();
    let dry = backup::retention(&store, 1, None, false).await.unwrap();
    assert_eq!((dry.kept.clone(), dry.deleted.clone()), (vec![b2.id.clone()], vec![b1.id.clone()]));
    assert!(dry.wal_deleted >= 1, "{dry:?}");
    assert_eq!(backup::list(&store).await.unwrap().len(), 2, "a dry run deletes nothing");
    let applied = backup::retention(&store, 1, None, true).await.unwrap();
    assert_eq!(applied.deleted, vec![b1.id.clone()]);
    let left = backup::list(&store).await.unwrap();
    assert_eq!(left.iter().map(|b| b.id.clone()).collect::<Vec<_>>(), vec![b2.id.clone()]);
    assert!(backup::choose(&left, &time_target).is_none(), "nothing reaches back before the kept backup");
    assert!(store.list("wal").await.unwrap().iter().filter(|n| n.len() == 24).all(|n| n[8..] >= b2.start_wal[8..]));
    // The kept backup still restores to the end of the archive.
    exec(&primary, "INSERT INTO rows (batch) SELECT 'f' FROM generate_series(1, 3)").await;
    let last = scalar(&primary, "postgres", "SELECT pg_walfile_name(pg_switch_wal())").await;
    while !store.exists(&format!("wal/{last}")).await.unwrap() {
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let (end, _) = restore_and_count(&store, &tools, &o, dir.path(), "r-after-retention", Target::Latest).await;
    assert_eq!(end, rows(&[("a", 100), ("b", 50), ("c", 25), ("d", 10), ("e", 5), ("f", 3)]));
    primary.stop().unwrap();
}
