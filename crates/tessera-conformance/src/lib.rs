//! Conformance kit (spec: "What Tessera builds on top of OpenDAL"; Phase 0 E8).
//!
//! Runs against one connection and checks what the provider *actually* does, not what
//! it declares: range semantics, create-only writes under a real two-writer race,
//! checksum and ETag behavior, version tokens, multipart/append/compose, presign, and
//! that credentials cannot write outside the Tessera prefix. Providers that fail a
//! check lose the matching capability (EC-S07).
//!
//! Every object the kit writes lives under `<prefix>/<run_id>/` and is deleted at the
//! end unless `keep` is set.

use std::time::{Duration, Instant};

use bytes::Bytes;
use futures::future::join_all;
use rand::{RngCore, SeedableRng, rngs::StdRng};
use serde::Serialize;
use tessera_connector::capability::{ExposedChecksum, VersionTokenStrength};
use tessera_connector::opendal::options::{ReadOptions, WriteOptions};
use tessera_connector::opendal::{BytesRange, ErrorKind, Operator};
use tessera_connector::verify::{etag_md5, provider_md5, sha256_hex};
use tessera_connector::{CapabilityDescriptor, Connection, ConnectorError, ObjectRecord, Verified};

#[derive(Debug, Clone, Copy, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Outcome {
    Pass,
    Fail,
    Skipped,
    /// Measurement only; no pass criterion.
    Info,
}

#[derive(Debug, Clone, Serialize)]
pub struct CheckResult {
    pub id: &'static str,
    pub title: &'static str,
    pub outcome: Outcome,
    pub detail: String,
    pub elapsed_ms: u64,
    pub observations: serde_json::Value,
}

#[derive(Debug, Clone, Serialize)]
pub struct Report {
    pub connection: String,
    pub scheme: String,
    pub profile: KitProfile,
    pub run_id: String,
    pub started_at: String,
    pub opendal_version: &'static str,
    pub checks: Vec<CheckResult>,
    /// The connection's capability descriptor after verification.
    pub capabilities: CapabilityDescriptor,
    /// One line per gap found, for the E8 "gaps listed with workarounds" table.
    pub gaps: Vec<String>,
}

impl Report {
    pub fn count(&self, o: Outcome) -> usize {
        self.checks.iter().filter(|c| c.outcome == o).count()
    }

    /// Failed checks from [`REQUIRED_CHECKS`]: any one makes the connection unusable.
    pub fn blocking_failures(&self) -> Vec<&CheckResult> {
        self.checks
            .iter()
            .filter(|c| c.outcome == Outcome::Fail && REQUIRED_CHECKS.contains(&c.id))
            .collect()
    }
}

/// How much of the kit to run.
#[derive(Debug, Clone, Copy, Serialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum KitProfile {
    /// Every check (E8, nightly CI).
    #[default]
    Full,
    /// The checks a new connection must pass before Tessera uses it (`POST
    /// /v1/connections`). Skips the slow, quota-heavy ones: 12 MiB multipart,
    /// append, compose and the 16 MiB throughput run. Their capabilities stay
    /// declared-but-unverified until a full run.
    Connect,
}

pub struct KitOptions {
    pub prefix: String,
    pub keep: bool,
    /// Rounds of the conditional-write race.
    pub race_rounds: usize,
    /// Concurrent writers per race round.
    pub race_writers: usize,
    pub profile: KitProfile,
}

impl Default for KitOptions {
    fn default() -> Self {
        KitOptions {
            prefix: "tessera-conformance".into(),
            keep: false,
            race_rounds: 5,
            race_writers: 8,
            profile: KitProfile::Full,
        }
    }
}

impl KitOptions {
    /// The connect profile: a short race and no heavy checks.
    pub fn connect(prefix: impl Into<String>) -> Self {
        KitOptions {
            prefix: prefix.into(),
            race_rounds: 2,
            race_writers: 4,
            profile: KitProfile::Connect,
            ..Default::default()
        }
    }
}

/// Checks a connection must pass to be used at all. A failure of any other check
/// only removes the matching capability.
pub const REQUIRED_CHECKS: &[&str] = &[
    "rw.roundtrip",
    "rw.read_after_write",
    "range.basic",
    "list.delete",
    "scope.outside_prefix",
];

struct Ctx<'a> {
    conn: &'a Connection,
    profile: KitProfile,
    race_rounds: usize,
    race_writers: usize,
    op: Operator,
    base: String,
    written: Vec<String>,
    caps: CapabilityDescriptor,
    gaps: Vec<String>,
    checks: Vec<CheckResult>,
    rng: StdRng,
}

/// Outcome + detail + observations from one check body.
type CheckOut = (Outcome, String, serde_json::Value);

fn pass(detail: impl Into<String>) -> CheckOut {
    (Outcome::Pass, detail.into(), serde_json::Value::Null)
}
fn fail(detail: impl Into<String>) -> CheckOut {
    (Outcome::Fail, detail.into(), serde_json::Value::Null)
}
fn skipped(detail: impl Into<String>) -> CheckOut {
    (Outcome::Skipped, detail.into(), serde_json::Value::Null)
}
fn with_obs(mut c: CheckOut, obs: serde_json::Value) -> CheckOut {
    c.2 = obs;
    c
}

fn verified_from(out: &CheckOut) -> Verified {
    match out.0 {
        Outcome::Pass | Outcome::Info => Verified::Pass,
        Outcome::Fail => Verified::Fail {
            reason: out.1.clone(),
        },
        Outcome::Skipped => Verified::Skipped {
            reason: out.1.clone(),
        },
    }
}

impl<'a> Ctx<'a> {
    fn path(&mut self, name: &str) -> String {
        let p = format!("{}/{}", self.base, name);
        self.written.push(p.clone());
        p
    }

    fn random(&mut self, n: usize) -> Vec<u8> {
        let mut v = vec![0u8; n];
        self.rng.fill_bytes(&mut v);
        v
    }
}

// Check bodies are written as free functions taking the context so that they can
// borrow it mutably inside the async block (closures returning futures that borrow
// their argument are awkward in stable Rust).
macro_rules! check {
    // A check that only runs in the full profile.
    ($ctx:expr, full: $id:literal, $title:literal, $body:ident) => {{
        if $ctx.profile == KitProfile::Full {
            check!($ctx, $id, $title, $body)
        } else {
            let out = skipped("not in the connect profile; run the full kit");
            $ctx.checks.push(CheckResult {
                id: $id,
                title: $title,
                outcome: out.0,
                detail: out.1.clone(),
                elapsed_ms: 0,
                observations: serde_json::Value::Null,
            });
            out
        }
    }};
    ($ctx:expr, $id:literal, $title:literal, $body:ident) => {{
        let t = Instant::now();
        let out = match $body($ctx).await {
            Ok(o) => o,
            Err(e) => fail(format!("error: {e:#}")),
        };
        // Debug only: provider error contexts can include URIs (and, for a failed
        // presign check, a signed URL). The report carries the detail.
        tracing::debug!(id = $id, outcome = ?out.0, "{}", out.1);
        $ctx.checks.push(CheckResult {
            id: $id,
            title: $title,
            outcome: out.0,
            detail: out.1.clone(),
            elapsed_ms: t.elapsed().as_millis() as u64,
            observations: out.2.clone(),
        });
        out
    }};
}

/// Run the whole kit against `conn`. On return, `conn`'s capability descriptor has
/// been updated with the verified results.
pub async fn run_kit(conn: &Connection, opts: &KitOptions) -> Report {
    let run_id = format!(
        "{}-{:08x}",
        jiff::Timestamp::now().as_second(),
        rand::random::<u32>()
    );
    let mut ctx = Ctx {
        conn,
        profile: opts.profile,
        race_rounds: opts.race_rounds.max(1),
        race_writers: opts.race_writers.max(2),
        op: conn.operator().clone(),
        base: format!("{}/{}", opts.prefix.trim_matches('/'), run_id),
        written: vec![],
        caps: conn.capabilities(),
        gaps: vec![],
        checks: vec![],
        rng: StdRng::seed_from_u64(0x7e55e7a),
    };
    let started_at = jiff::Timestamp::now().to_string();

    let rt = check!(
        &mut ctx,
        "rw.roundtrip",
        "Write, read back and stat 1 MiB",
        roundtrip
    );
    if rt.0 == Outcome::Fail {
        // Nothing else is meaningful if basic I/O does not work.
        ctx.gaps.push(format!("basic read/write failed: {}", rt.1));
        return finish(ctx, conn, run_id, started_at, opts).await;
    }
    let wm = check!(
        &mut ctx,
        "rw.write_metadata",
        "Write call returns size/ETag/version",
        write_metadata
    );
    ctx.caps.write_returns_metadata.verified = verified_from(&wm);
    if wm.0 == Outcome::Fail {
        ctx.gaps.push(
            "write returns no usable metadata -> commit verifier stats after every write".into(),
        );
    }
    let raw = check!(
        &mut ctx,
        "rw.read_after_write",
        "Stat and list see an object right after write",
        read_after_write
    );
    ctx.caps.read_after_write.verified = verified_from(&raw);

    let rb = check!(
        &mut ctx,
        "range.basic",
        "Range reads return exact bytes",
        range_basic
    );
    ctx.caps.range_reads.verified = verified_from(&rb);
    check!(
        &mut ctx,
        "range.edges",
        "Range past EOF / at EOF behavior",
        range_edges
    );
    let rs = check!(
        &mut ctx,
        "range.suffix",
        "Suffix range (last N bytes)",
        range_suffix
    );
    ctx.caps.suffix_range_reads.verified = verified_from(&rs);
    check!(
        &mut ctx,
        "range.parallel",
        "16 parallel 256 KiB range reads",
        range_parallel
    );

    let c1 = check!(
        &mut ctx,
        "cond.existing",
        "Create-only write refuses an existing key",
        cond_existing
    );
    let c2 = check!(
        &mut ctx,
        "cond.race",
        "Create-only write under a concurrent-writer race",
        cond_race
    );
    ctx.caps.conditional_write.verified = match (c1.0, c2.0) {
        (Outcome::Fail, _) => verified_from(&c1),
        (_, Outcome::Fail) => verified_from(&c2),
        _ => verified_from(&c2),
    };
    if !ctx.caps.conditional_write.effective() || !ctx.caps.conditional_write.declared {
        ctx.gaps.push(
            "no enforced create-only write -> tessera.json commit uses stat + read-back".into(),
        );
    }

    let vt = check!(
        &mut ctx,
        "version.token",
        "Overwrite changes the version token",
        version_token
    );
    if let Some(s) = vt.2.get("strength").and_then(|v| v.as_str()) {
        ctx.caps.version_token = match s {
            "strong" => Some(VersionTokenStrength::Strong),
            "content" => Some(VersionTokenStrength::Content),
            "weak" => Some(VersionTokenStrength::Weak),
            _ => None,
        };
    }
    match ctx.caps.version_token {
        Some(VersionTokenStrength::Strong) => {}
        Some(VersionTokenStrength::Content) => ctx
            .gaps
            .push("version token is the ETag, not a provider version id -> change detection by ETag".into()),
        Some(VersionTokenStrength::Weak) => ctx.gaps.push(
            "version token is mtime+size only -> change detection needs a checksum probe before reprocessing".into(),
        ),
        None => ctx.gaps.push(
            "no version token at all -> source changes undetectable; provider unusable as a source".into(),
        ),
    }
    let vr = check!(
        &mut ctx,
        "version.read_old",
        "Read a previous object version",
        version_read_old
    );
    ctx.caps.versioned_reads.verified = verified_from(&vr);

    check!(
        &mut ctx,
        "checksum.exposed",
        "Which checksums reach Tessera via metadata",
        checksum_exposed
    );
    let mp = check!(
        &mut ctx,
        full: "write.multipart",
        "Multipart write of 12 MiB",
        multipart
    );
    ctx.caps.multipart.verified = verified_from(&mp);
    let ap = check!(&mut ctx, full: "write.append", "Native append", append);
    ctx.caps.native_append.verified = verified_from(&ap);
    let cp = check!(&mut ctx, full: "compose", "Server-side compose", compose);
    ctx.caps.server_side_compose.verified = verified_from(&cp);
    let ps = check!(
        &mut ctx,
        "presign.read",
        "Presigned GET returns the object",
        presign_read
    );
    ctx.caps.presign.verified = verified_from(&ps);
    check!(
        &mut ctx,
        "missing.not_found",
        "Missing objects report NotFound (not 403)",
        missing_not_found
    );
    check!(
        &mut ctx,
        "list.delete",
        "List finds objects; delete removes them",
        list_delete
    );
    check!(
        &mut ctx,
        "scope.outside_prefix",
        "Credentials cannot write outside the Tessera prefix",
        scope_outside
    );
    check!(
        &mut ctx,
        full: "throughput.read",
        "Read throughput, 16 MiB in 1 MiB ranges",
        throughput
    );

    finish(ctx, conn, run_id, started_at, opts).await
}

async fn finish(
    ctx: Ctx<'_>,
    conn: &Connection,
    run_id: String,
    started_at: String,
    opts: &KitOptions,
) -> Report {
    if !opts.keep {
        for p in ctx.written.iter().rev() {
            let _ = ctx.op.delete(p).await;
        }
        let _ = ctx
            .op
            .delete_with(&format!("{}/", ctx.base))
            .recursive(true)
            .await;
    }
    conn.set_capabilities(ctx.caps.clone());
    Report {
        connection: conn.name.clone(),
        scheme: conn.scheme().to_string(),
        profile: opts.profile,
        run_id,
        started_at,
        opendal_version: "0.59",
        checks: ctx.checks,
        capabilities: ctx.caps,
        gaps: ctx.gaps,
    }
}

// ---------------------------------------------------------------------------------
// Checks

async fn roundtrip(ctx: &mut Ctx<'_>) -> anyhow::Result<CheckOut> {
    let data = ctx.random(1 << 20);
    let p = ctx.path("roundtrip.bin");
    ctx.conn.write(&p, Bytes::from(data.clone())).await?;
    let back = ctx.conn.read_all(&p).await?;
    let meta = ctx.conn.stat(&p).await?;
    if back.len() != data.len() || sha256_hex(&back) != sha256_hex(&data) {
        return Ok(fail(format!(
            "read back {} bytes, content differs",
            back.len()
        )));
    }
    if meta.content_length() != data.len() as u64 {
        return Ok(fail(format!(
            "stat size {} != {}",
            meta.content_length(),
            data.len()
        )));
    }
    Ok(pass("1 MiB round trip ok"))
}

async fn write_metadata(ctx: &mut Ctx<'_>) -> anyhow::Result<CheckOut> {
    let data = ctx.random(4096);
    let p = ctx.path("write-meta.bin");
    let m = ctx.conn.write(&p, Bytes::from(data)).await?;
    let obs = serde_json::json!({
        "content_length": m.content_length(),
        "etag": m.etag(),
        "version": m.version(),
        "content_md5": m.content_md5(),
        "last_modified": m.last_modified().map(|t| t.to_string()),
    });
    let has_size = m.content_length() == 4096;
    let has_identity = m.etag().is_some() || m.version().is_some();
    Ok(with_obs(
        match (has_size, has_identity) {
            (true, true) => pass("write returned size and an ETag/version"),
            (true, false) => pass("write returned size but no ETag/version"),
            _ => fail("write returned no size; verifier must stat after write"),
        },
        obs,
    ))
}

async fn read_after_write(ctx: &mut Ctx<'_>) -> anyhow::Result<CheckOut> {
    let data = ctx.random(1234);
    let p = ctx.path("raw/obj.bin");
    ctx.conn.write(&p, Bytes::from(data)).await?;
    let stat_ok = matches!(ctx.conn.stat(&p).await, Ok(m) if m.content_length() == 1234);
    let dir = format!("{}/raw/", ctx.base);
    let listed = match ctx.op.list(&dir).await {
        Ok(entries) => entries.iter().any(|e| e.path().ends_with("obj.bin")),
        Err(_) => false,
    };
    let obs = serde_json::json!({ "stat_immediately": stat_ok, "list_immediately": listed });
    Ok(with_obs(
        if stat_ok {
            pass(format!(
                "stat ok immediately; list {}",
                if listed { "ok" } else { "lagged" }
            ))
        } else {
            fail("object not visible to stat right after write")
        },
        obs,
    ))
}

const RANGE_OBJ_SIZE: usize = 3 * 1024 * 1024 + 517;

async fn range_object(ctx: &mut Ctx<'_>) -> anyhow::Result<(String, Vec<u8>)> {
    let p = format!("{}/range.bin", ctx.base);
    if !ctx.written.contains(&p) {
        ctx.written.push(p.clone());
        let data = ctx.random(RANGE_OBJ_SIZE);
        ctx.conn.write(&p, Bytes::from(data)).await?;
    }
    // Regenerate deterministically is not possible after RNG moved; read it back.
    let data = ctx.conn.read_all(&p).await?.to_vec();
    Ok((p, data))
}

async fn range_basic(ctx: &mut Ctx<'_>) -> anyhow::Result<CheckOut> {
    let (p, data) = range_object(ctx).await?;
    let n = data.len() as u64;
    let cases = [
        (0, 1),
        (0, 65536),
        (n / 2, 4096),
        (n - 1, 1),
        (1_000_003, 777_777),
    ];
    for (off, len) in cases {
        let got = ctx.conn.read_range(&p, off, len).await?;
        let want = &data[off as usize..(off + len) as usize];
        if &got[..] != want {
            return Ok(fail(format!(
                "range {off}+{len}: got {} bytes, content differs",
                got.len()
            )));
        }
    }
    Ok(pass(format!("{} ranges exact", cases.len())))
}

async fn range_edges(ctx: &mut Ctx<'_>) -> anyhow::Result<CheckOut> {
    let (p, data) = range_object(ctx).await?;
    let n = data.len() as u64;
    let past = match ctx.conn.read_range(&p, n - 10, 100).await {
        Ok(b) if b.len() == 10 && b[..] == data[(n - 10) as usize..] => {
            "truncated_to_eof".to_string()
        }
        Ok(b) => format!("returned {} bytes", b.len()),
        Err(e) => format!(
            "error {}",
            e.opendal()
                .map(|e| e.kind().to_string())
                .unwrap_or_default()
        ),
    };
    let at = match ctx.conn.read_range(&p, n, 10).await {
        Ok(b) => format!("ok({} bytes)", b.len()),
        Err(e) => format!(
            "error {}",
            e.opendal()
                .map(|e| e.kind().to_string())
                .unwrap_or_default()
        ),
    };
    let obs = serde_json::json!({ "past_eof": past, "at_eof": at });
    // The range proxy clamps requests to the object size, so either behavior is
    // workable; this is recorded, not judged.
    Ok(with_obs(
        (
            Outcome::Info,
            format!("past EOF: {past}; at EOF: {at}"),
            serde_json::Value::Null,
        ),
        obs,
    ))
}

async fn range_suffix(ctx: &mut Ctx<'_>) -> anyhow::Result<CheckOut> {
    if !ctx.caps.suffix_range_reads.declared {
        return Ok(skipped("not declared"));
    }
    let (p, data) = range_object(ctx).await?;
    let opts = ReadOptions {
        range: BytesRange::suffix(100),
        ..Default::default()
    };
    let got = ctx.op.read_options(&p, opts).await?.to_bytes();
    if got[..] == data[data.len() - 100..] {
        Ok(pass("last 100 bytes exact"))
    } else {
        Ok(fail(format!(
            "suffix returned {} bytes, content differs",
            got.len()
        )))
    }
}

async fn range_parallel(ctx: &mut Ctx<'_>) -> anyhow::Result<CheckOut> {
    let (p, data) = range_object(ctx).await?;
    let len = 256 * 1024u64;
    let offsets: Vec<u64> = (0..16)
        .map(|_| ctx.rng.next_u64() % (data.len() as u64 - len))
        .collect();
    let conn = ctx.conn;
    let futs = offsets.iter().map(|&off| {
        let p = p.clone();
        async move {
            let t = Instant::now();
            let r = conn.read_range(&p, off, len).await;
            (off, r, t.elapsed())
        }
    });
    let results = join_all(futs).await;
    let mut lat: Vec<f64> = vec![];
    for (off, r, el) in results {
        let got = r?;
        if got[..] != data[off as usize..(off + len) as usize] {
            return Ok(fail(format!("parallel range at {off} differs")));
        }
        lat.push(el.as_secs_f64() * 1000.0);
    }
    lat.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let obs = serde_json::json!({ "latency_ms_p50": lat[lat.len() / 2], "latency_ms_max": lat[lat.len() - 1] });
    Ok(with_obs(
        pass(format!("16 ranges exact; p50 {:.1} ms", lat[lat.len() / 2])),
        obs,
    ))
}

async fn cond_existing(ctx: &mut Ctx<'_>) -> anyhow::Result<CheckOut> {
    if !ctx.caps.conditional_write.declared {
        return Ok(skipped(
            "create-only write not declared by OpenDAL for this service",
        ));
    }
    let p = ctx.path("cond/existing.json");
    ctx.conn.write(&p, Bytes::from_static(b"first")).await?;
    match ctx
        .conn
        .write_if_not_exists(&p, Bytes::from_static(b"second"))
        .await
    {
        Err(ConnectorError::ConditionFailed(e)) => {
            let still = ctx.conn.read_all(&p).await?;
            if &still[..] == b"first" {
                Ok(pass(format!("refused with {}", e.kind())))
            } else {
                Ok(fail("refused but content changed anyway"))
            }
        }
        Ok(_) => Ok(fail(
            "create-only write overwrote an existing object (EC-S07)",
        )),
        Err(e) => Ok(fail(format!("unexpected error kind: {e}"))),
    }
}

async fn cond_race(ctx: &mut Ctx<'_>) -> anyhow::Result<CheckOut> {
    if !ctx.caps.conditional_write.declared {
        return Ok(skipped(
            "create-only write not declared by OpenDAL for this service",
        ));
    }
    let rounds = ctx.race_rounds;
    let writers = ctx.race_writers;
    let mut per_round = vec![];
    for round in 0..rounds {
        let p = ctx.path(&format!("cond/race-{round}.json"));
        let conn = ctx.conn;
        let futs = (0..writers).map(|w| {
            let p = p.clone();
            async move {
                let body = Bytes::from(format!("{{\"writer\":{w}}}"));
                (w, conn.write_if_not_exists(&p, body).await)
            }
        });
        let results = join_all(futs).await;
        let winners: Vec<usize> = results
            .iter()
            .filter(|(_, r)| r.is_ok())
            .map(|(w, _)| *w)
            .collect();
        let odd_errors: Vec<String> = results
            .iter()
            .filter_map(|(_, r)| match r {
                Err(ConnectorError::ConditionFailed(_)) | Ok(_) => None,
                Err(e) => Some(e.to_string()),
            })
            .collect();
        if winners.is_empty() {
            // Every writer was rejected (e.g. HTTP 501 for If-None-Match): the
            // provider does not implement create-only writes at all.
            let first = odd_errors.first().cloned().unwrap_or_default();
            let short: String = first.chars().take(160).collect();
            return Ok(with_obs(
                fail(format!(
                    "round {round}: no writer succeeded; provider rejects create-only writes ({short}...)"
                )),
                serde_json::json!({ "round": round, "other_errors": odd_errors }),
            ));
        }
        let stored = ctx.conn.read_all(&p).await?;
        let stored_writer = String::from_utf8_lossy(&stored).to_string();
        per_round.push(serde_json::json!({
            "round": round, "winners": winners, "stored": stored_writer, "other_errors": odd_errors,
        }));
        if winners.len() != 1 {
            return Ok(with_obs(
                fail(format!(
                    "round {round}: {} writers succeeded (want exactly 1) - EC-S07",
                    winners.len()
                )),
                serde_json::json!({ "rounds": per_round }),
            ));
        }
        if stored_writer != format!("{{\"writer\":{}}}", winners[0]) {
            return Ok(with_obs(
                fail(format!(
                    "round {round}: winner {} but stored {stored_writer}",
                    winners[0]
                )),
                serde_json::json!({ "rounds": per_round }),
            ));
        }
    }
    Ok(with_obs(
        pass(format!(
            "{rounds} rounds x {writers} writers: exactly one winner each, content matches"
        )),
        serde_json::json!({ "rounds": per_round }),
    ))
}

async fn version_token(ctx: &mut Ctx<'_>) -> anyhow::Result<CheckOut> {
    let p = ctx.path("version.bin");
    let a = ctx.random(8192);
    let b = ctx.random(8192); // same size: a weak token must rely on mtime
    ctx.conn.write(&p, Bytes::from(a)).await?;
    let m1 = ctx.conn.stat(&p).await?;
    tokio::time::sleep(Duration::from_millis(1100)).await;
    ctx.conn.write(&p, Bytes::from(b)).await?;
    let m2 = ctx.conn.stat(&p).await?;
    let ver_changed = m1.version().is_some() && m1.version() != m2.version();
    let etag_changed = m1.etag().is_some() && m1.etag() != m2.etag();
    // A content hash in metadata (B2 exposes only Content-MD5) is as good as an ETag.
    let md5_changed = m1.content_md5().is_some() && m1.content_md5() != m2.content_md5();
    let mtime_changed = m1.last_modified().is_some() && m1.last_modified() != m2.last_modified();
    let strength = if ver_changed {
        "strong"
    } else if etag_changed || md5_changed {
        "content"
    } else if mtime_changed {
        "weak"
    } else {
        "none"
    };
    let meta = |m: &tessera_connector::opendal::Metadata| {
        serde_json::json!({
            "version": m.version(), "etag": m.etag(), "content_md5": m.content_md5(),
            "last_modified": m.last_modified().map(|t| t.to_string()),
        })
    };
    let obs = serde_json::json!({ "strength": strength, "before": meta(&m1), "after": meta(&m2) });
    Ok(with_obs(
        if strength == "none" {
            fail(
                "overwrite changed neither version, ETag, Content-MD5 nor mtime: source changes are undetectable",
            )
        } else {
            pass(format!("version token strength: {strength}"))
        },
        obs,
    ))
}

async fn version_read_old(ctx: &mut Ctx<'_>) -> anyhow::Result<CheckOut> {
    if !ctx.caps.versioned_reads.declared {
        return Ok(skipped(
            "versioned reads not declared by OpenDAL for this service",
        ));
    }
    let p = ctx.path("version-old.bin");
    ctx.conn.write(&p, Bytes::from_static(b"old")).await?;
    let m1 = ctx.conn.stat(&p).await?;
    let Some(v1) = m1.version().map(str::to_string) else {
        return Ok(fail(
            "declared, but stat returned no version id (bucket versioning off?)",
        ));
    };
    ctx.conn.write(&p, Bytes::from_static(b"new")).await?;
    let opts = ReadOptions {
        version: Some(v1.clone()),
        ..Default::default()
    };
    match ctx.op.read_options(&p, opts).await {
        Ok(b) if b.to_bytes()[..] == b"old"[..] => Ok(pass(format!("read version {v1}"))),
        Ok(b) => Ok(fail(format!(
            "version read returned {:?}",
            String::from_utf8_lossy(&b.to_bytes())
        ))),
        Err(e) => Ok(fail(format!("version read failed: {e}"))),
    }
}

async fn checksum_exposed(ctx: &mut Ctx<'_>) -> anyhow::Result<CheckOut> {
    let data = ctx.random(100_000);
    let p = ctx.path("checksum.bin");
    let rec = ObjectRecord::from_bytes(&p, &data);
    ctx.conn.write(&p, Bytes::from(data)).await?;
    let m = ctx.conn.stat(&p).await?;
    let mut exposed = vec![];
    let content_md5 = provider_md5(&m);
    if content_md5.as_deref() == Some(rec.md5.as_str()) {
        exposed.push(ExposedChecksum::ContentMd5);
    }
    let etag = etag_md5(&m);
    if etag.as_deref() == Some(rec.md5.as_str()) {
        exposed.push(ExposedChecksum::EtagIsMd5);
    }
    ctx.caps.checksums.exposed = exposed.clone();
    if exposed.is_empty() {
        ctx.gaps.push("no provider checksum exposed via OpenDAL -> verifier uses full read-back / sampled reads".into());
    }
    let obs = serde_json::json!({
        "etag": m.etag(), "content_md5": m.content_md5(), "local_md5": rec.md5, "exposed": exposed,
    });
    Ok(with_obs(
        (
            Outcome::Info,
            format!("exposed: {exposed:?}"),
            serde_json::Value::Null,
        ),
        obs,
    ))
}

async fn multipart(ctx: &mut Ctx<'_>) -> anyhow::Result<CheckOut> {
    if !ctx.caps.multipart.declared {
        return Ok(skipped("multipart not declared"));
    }
    let chunk = ctx
        .caps
        .multipart_min_size
        .unwrap_or(0)
        .max(5 * 1024 * 1024);
    let data = ctx.random(12 * 1024 * 1024);
    let p = ctx.path("multipart.bin");
    // Slow links see dropped connections mid-part (S3 from the dev box: os error
    // 10054). This checks the capability, so retry a temporary failure up to 3 times,
    // and record it: Tessera's streaming writer must retry individual parts.
    let mut attempts = 0;
    let mut last_err = None;
    let mut meta = None;
    while attempts < 3 && meta.is_none() {
        attempts += 1;
        let r: Result<_, tessera_connector::opendal::Error> = async {
            let mut w = ctx
                .op
                .writer_options(
                    &p,
                    WriteOptions {
                        chunk: Some(chunk),
                        concurrent: 2,
                        ..Default::default()
                    },
                )
                .await?;
            for part in data.chunks(chunk) {
                if let Err(e) = w.write(Bytes::copy_from_slice(part)).await {
                    let _ = w.abort().await;
                    return Err(e);
                }
            }
            w.close().await
        }
        .await;
        match r {
            Ok(m) => meta = Some(m),
            Err(e) if e.is_temporary() => last_err = Some(e.to_string()),
            Err(e) => return Err(e.into()),
        }
    }
    let Some(meta) = meta else {
        return Ok(fail(format!(
            "3 attempts failed; last: {}",
            last_err.unwrap_or_default()
        )));
    };
    if attempts > 1 {
        ctx.gaps.push(format!(
            "multipart upload needed {attempts} attempts (temporary errors) -> the streaming writer must retry parts"
        ));
    }
    let back = ctx.conn.read_all(&p).await?;
    if sha256_hex(&back) != sha256_hex(&data) {
        return Ok(fail("multipart object content differs"));
    }
    let stat = ctx.conn.stat(&p).await?;
    let etag = stat.etag().map(str::to_string);
    let composite = etag.as_deref().map(|e| e.trim_matches('"').contains('-'));
    ctx.caps.checksums.full_object_for_multipart = composite.map(|c| !c);
    // Large sources arrive as multipart objects. If such an object carries no
    // version, ETag or MD5, change detection for big sources falls back to mtime
    // (or nothing).
    let has_token = stat.version().is_some() || etag.is_some() || stat.content_md5().is_some();
    if !has_token {
        ctx.gaps.push(
            "multipart (large) objects carry no version, ETag or MD5 -> change detection for large sources needs another token"
                .into(),
        );
    }
    let obs = serde_json::json!({
        "chunk": chunk, "attempts": attempts, "last_temporary_error": last_err,
        "close_etag": meta.etag(), "stat_etag": etag, "composite_etag": composite,
        "stat_version": stat.version(), "stat_content_md5": stat.content_md5(),
        "stat_last_modified": stat.last_modified().map(|t| t.to_string()),
        "has_change_token": has_token,
    });
    Ok(with_obs(
        pass(format!(
            "12 MiB in {} parts ok; etag composite: {composite:?}; change token on large objects: {has_token}",
            data.len().div_ceil(chunk)
        )),
        obs,
    ))
}

async fn append(ctx: &mut Ctx<'_>) -> anyhow::Result<CheckOut> {
    if !ctx.caps.native_append.declared {
        return Ok(skipped("append not declared"));
    }
    let p = ctx.path("append.bin");
    let mut want = vec![];
    for i in 0..3u8 {
        let part = vec![b'a' + i; 1000];
        want.extend_from_slice(&part);
        let mut w = ctx
            .op
            .writer_options(
                &p,
                WriteOptions {
                    append: true,
                    ..Default::default()
                },
            )
            .await?;
        w.write(part).await?;
        w.close().await?;
    }
    let back = ctx.conn.read_all(&p).await?;
    if back[..] == want[..] {
        Ok(pass("3 appends concatenate correctly"))
    } else {
        Ok(fail(format!(
            "append result has {} bytes, content differs",
            back.len()
        )))
    }
}

async fn compose(ctx: &mut Ctx<'_>) -> anyhow::Result<CheckOut> {
    if !ctx.caps.server_side_compose.declared {
        return Ok(skipped("compose not declared"));
    }
    let a = ctx.path("compose-a.bin");
    let b = ctx.path("compose-b.bin");
    let out = ctx.path("compose-out.bin");
    ctx.conn.write(&a, Bytes::from_static(b"hello ")).await?;
    ctx.conn.write(&b, Bytes::from_static(b"world")).await?;
    ctx.op.compose(vec![a.as_str(), b.as_str()], &out).await?;
    let back = ctx.conn.read_all(&out).await?;
    if &back[..] == b"hello world" {
        Ok(pass("compose concatenates"))
    } else {
        Ok(fail(format!(
            "compose returned {:?}",
            String::from_utf8_lossy(&back)
        )))
    }
}

async fn presign_read(ctx: &mut Ctx<'_>) -> anyhow::Result<CheckOut> {
    if !ctx.caps.presign.declared {
        return Ok(skipped("presign not declared"));
    }
    let p = ctx.path("presign.bin");
    let data = ctx.random(10_000);
    ctx.conn.write(&p, Bytes::from(data.clone())).await?;
    let req = ctx.op.presign_read(&p, Duration::from_secs(300)).await?;
    let client = reqwest::Client::new();
    let mut rb = client.request(reqwest::Method::GET, req.uri().to_string());
    for (k, v) in req.header() {
        rb = rb.header(k.as_str(), v.as_bytes());
    }
    let resp = rb.send().await?;
    let status = resp.status();
    let body = resp.bytes().await?;
    if status.is_success() && body[..] == data[..] {
        Ok(pass("presigned GET returned the object"))
    } else {
        Ok(fail(format!(
            "presigned GET: HTTP {status}, {} bytes",
            body.len()
        )))
    }
}

async fn missing_not_found(ctx: &mut Ctx<'_>) -> anyhow::Result<CheckOut> {
    let p = format!("{}/definitely-missing.bin", ctx.base);
    let stat = ctx.conn.stat(&p).await;
    let read = ctx.conn.read_range(&p, 0, 10).await;
    let kind = |r: &Result<_, ConnectorError>| match r {
        Ok(_) => "ok".to_string(),
        Err(e) => e.type_code().to_string(),
    };
    let (ks, kr) = (kind(&stat.map(|_| ())), kind(&read.map(|_| ())));
    let obs = serde_json::json!({ "stat": ks, "read": kr });
    Ok(with_obs(
        if ks == "storage.not_found" && kr == "storage.not_found" {
            pass("stat and read both NotFound")
        } else {
            fail(format!(
                "stat -> {ks}, read -> {kr}; repair jobs (EC-S03) need a clean NotFound"
            ))
        },
        obs,
    ))
}

async fn list_delete(ctx: &mut Ctx<'_>) -> anyhow::Result<CheckOut> {
    let dir = format!("{}/listdel/", ctx.base);
    let names: Vec<String> = (0..3)
        .map(|i| ctx.path(&format!("listdel/o{i}.bin")))
        .collect();
    for n in &names {
        ctx.conn.write(n, Bytes::from_static(b"x")).await?;
    }
    let listed = ctx.op.list(&dir).await?;
    let found = names
        .iter()
        .filter(|n| listed.iter().any(|e| e.path() == n.as_str()))
        .count();
    for n in &names {
        ctx.conn.delete(n).await?;
    }
    let mut gone = 0;
    for n in &names {
        if !ctx.conn.exists(n).await? {
            gone += 1;
        }
    }
    let obs = serde_json::json!({ "listed": found, "deleted": gone });
    Ok(with_obs(
        if found == 3 && gone == 3 {
            pass("listed 3/3, deleted 3/3")
        } else {
            fail(format!("listed {found}/3, deleted {gone}/3"))
        },
        obs,
    ))
}

async fn scope_outside(ctx: &mut Ctx<'_>) -> anyhow::Result<CheckOut> {
    let Some(probe) = ctx.conn.config.outside_probe.clone() else {
        return Ok(skipped("no outside_probe configured for this connection"));
    };
    let op = Operator::via_iter(&ctx.conn.config.scheme, probe.options.clone())?;
    match op
        .write(&probe.path, Bytes::from_static(b"tessera scope probe"))
        .await
    {
        Err(e) if e.kind() == ErrorKind::PermissionDenied => {
            Ok(pass("write outside prefix denied"))
        }
        Err(e) => Ok(fail(format!(
            "write outside prefix failed with {} (want PermissionDenied)",
            e.kind()
        ))),
        Ok(_) => {
            let _ = op.delete(&probe.path).await;
            Ok(fail(
                "write OUTSIDE the Tessera prefix succeeded: credentials are over-scoped",
            ))
        }
    }
}

async fn throughput(ctx: &mut Ctx<'_>) -> anyhow::Result<CheckOut> {
    let size = 16 * 1024 * 1024;
    let data = ctx.random(size);
    let p = ctx.path("throughput.bin");
    let t = Instant::now();
    ctx.conn.write(&p, Bytes::from(data)).await?;
    let write_s = t.elapsed().as_secs_f64();
    let mib = (size / (1 << 20)) as f64;

    let t = Instant::now();
    for i in 0..16u64 {
        ctx.conn.read_range(&p, i << 20, 1 << 20).await?;
    }
    let seq_s = t.elapsed().as_secs_f64();

    let t = Instant::now();
    let conn = ctx.conn;
    let futs = (0..16u64).map(|i| {
        let p = p.clone();
        async move { conn.read_range(&p, i << 20, 1 << 20).await }
    });
    for r in join_all(futs).await {
        r?;
    }
    let par_s = t.elapsed().as_secs_f64();

    // Per-request latency, sequential: what each small range read costs on this
    // provider from here. This is what the MXF partition walk (E4) pays per request.
    let mut small = vec![];
    for i in 0..8u64 {
        let t = Instant::now();
        ctx.conn.read_range(&p, i * 4096, 4096).await?;
        small.push(t.elapsed().as_secs_f64() * 1000.0);
    }
    small.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let small_p50 = small[small.len() / 2];

    let obs = serde_json::json!({
        "write_mib_s": mib / write_s, "read_seq_mib_s": mib / seq_s, "read_par16_mib_s": mib / par_s,
        "small_read_latency_ms_p50": small_p50, "small_read_latency_ms_max": small[small.len() - 1],
        "retries_so_far": ctx.conn.io_stats().retries,
    });
    Ok(with_obs(
        (
            Outcome::Info,
            format!(
                "write {:.1} MiB/s; read seq {:.1} MiB/s, x16 {:.1} MiB/s; 4 KiB read p50 {:.0} ms",
                mib / write_s,
                mib / seq_s,
                mib / par_s,
                small_p50
            ),
            serde_json::Value::Null,
        ),
        obs,
    ))
}

/// Render a report as a Markdown summary.
pub fn to_markdown(r: &Report) -> String {
    let mut s = String::new();
    s.push_str(&format!(
        "## {} ({}) - run {}\n\n{} pass, {} fail, {} skipped, {} info\n\n| Check | Outcome | Detail |\n|---|---|---|\n",
        r.connection,
        r.scheme,
        r.run_id,
        r.count(Outcome::Pass),
        r.count(Outcome::Fail),
        r.count(Outcome::Skipped),
        r.count(Outcome::Info)
    ));
    for c in &r.checks {
        s.push_str(&format!(
            "| `{}` | {:?} | {} |\n",
            c.id,
            c.outcome,
            c.detail.replace('|', "\\|")
        ));
    }
    if !r.gaps.is_empty() {
        s.push_str("\n**Gaps -> workaround**\n\n");
        for g in &r.gaps {
            s.push_str(&format!("- {g}\n"));
        }
    }
    s
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn memory_backend_passes_kit() {
        let conn = Connection::memory("mem");
        let report = run_kit(&conn, &KitOptions::default()).await;
        // OpenDAL's memory service keeps no ETag or mtime, so an overwrite is
        // undetectable there; the kit must report that, and nothing else may fail.
        let fails: Vec<_> = report
            .checks
            .iter()
            .filter(|c| c.outcome == Outcome::Fail)
            .map(|c| c.id)
            .collect();
        assert_eq!(fails, vec!["version.token"], "{}", to_markdown(&report));
        assert!(report.checks.len() >= 15);
        assert!(
            !conn.capabilities().conditional_write.effective()
                || conn.capabilities().conditional_write.is_verified()
        );
    }

    #[tokio::test]
    async fn connect_profile_skips_heavy_checks() {
        let conn = Connection::memory("mem");
        let report = run_kit(&conn, &KitOptions::connect("tessera/_conformance")).await;
        let outcome = |id: &str| report.checks.iter().find(|c| c.id == id).map(|c| c.outcome);
        for id in ["write.multipart", "write.append", "compose", "throughput.read"] {
            assert_eq!(outcome(id), Some(Outcome::Skipped), "{id}");
        }
        assert_eq!(outcome("rw.roundtrip"), Some(Outcome::Pass));
        assert!(report.blocking_failures().is_empty(), "{}", to_markdown(&report));
        assert_eq!(report.profile, KitProfile::Connect);
    }
}
