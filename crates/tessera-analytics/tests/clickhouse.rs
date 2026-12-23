//! Against a real ClickHouse: TESSERA_CLICKHOUSE_URL / _USER / _PASSWORD from the environment or secrets.local.env;
//! skipped when unset. Each test uses a throwaway database.

use std::time::Duration;

use tessera_analytics::{Analytics, BeaconRow, ClickHouse, SinkOptions, ViewsFilter, ch_time};
use time::OffsetDateTime;
use uuid::Uuid;

fn setting(key: &str) -> Option<String> {
    if let Ok(v) = std::env::var(key) {
        return Some(v);
    }
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../secrets.local.env");
    let text = std::fs::read_to_string(path).ok()?;
    text.lines().find_map(|l| l.strip_prefix(key)?.strip_prefix('=').map(|v| v.trim().to_string()))
}

async fn server() -> Option<ClickHouse> {
    let url = setting("TESSERA_CLICKHOUSE_URL")?;
    let user = setting("TESSERA_CLICKHOUSE_USER").unwrap_or_else(|| "default".into());
    let pw = setting("TESSERA_CLICKHOUSE_PASSWORD").unwrap_or_default();
    let db = format!("tessera_test_{}", Uuid::new_v4().simple());
    Some(ClickHouse::new(&url, &db, &user, tessera_core::SecretString::new(pw)).unwrap())
}

fn beacon(tenant: Uuid, asset: Uuid, session: &str, event: &str, at: OffsetDateTime, watch_ms: u64, rebuffer_ms: u64) -> BeaconRow {
    BeaconRow {
        tenant_id: tenant,
        asset_id: asset,
        playback_id: "pid".into(),
        session_id: session.into(),
        event: event.into(),
        received_at: ch_time(at),
        startup_ms: (event == "start").then_some(800),
        watch_ms,
        rebuffer_ms,
        bitrate: 2_000_000,
        device: "desktop".into(),
        country: "IN".into(),
        retention_days: 90,
        ..Default::default()
    }
}

#[tokio::test]
async fn ingest_views_rollup_and_delete() {
    let Some(ch) = server().await else {
        eprintln!("skipped: TESSERA_CLICKHOUSE_URL not set");
        return;
    };
    let a = Analytics::start(ch.clone(), SinkOptions { flush_every: Duration::from_millis(200), ..Default::default() })
        .await
        .unwrap();
    // Migrating again is a no-op.
    tessera_analytics::schema::migrate(&ch).await.unwrap();

    let (tenant, asset, other) = (Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4());
    let now = OffsetDateTime::now_utc();
    // s1: start, two heartbeats (running totals), end. s2: start + error.
    for (i, (ev, w, r)) in [("start", 0, 0), ("heartbeat", 10_000, 500), ("heartbeat", 20_000, 1_000), ("end", 25_000, 1_000)]
        .into_iter()
        .enumerate()
    {
        assert!(a.beacons.push(&beacon(tenant, asset, "session-0001", ev, now + time::Duration::seconds(i as i64), w, r)));
    }
    a.beacons.push(&beacon(tenant, asset, "session-0002", "start", now, 0, 0));
    a.beacons.push(&beacon(tenant, asset, "session-0002", "error", now, 3_000, 0));
    // Another tenant's session must not show up.
    a.beacons.push(&beacon(other, Uuid::new_v4(), "session-0003", "start", now, 0, 0));
    a.flush().await.unwrap();
    assert_eq!(a.beacons.stats.snapshot().written, 7);

    let f = ViewsFilter::new(tenant, now - time::Duration::hours(1), now + time::Duration::hours(1));
    let v = a.views(&f).await.unwrap();
    assert_eq!(v.sessions, 2);
    assert_eq!(v.avg_startup_ms, Some(800.0));
    assert_eq!(v.watch_seconds, 28.0);
    assert_eq!(v.rebuffer_seconds, 1.0);
    assert!((v.rebuffer_ratio.unwrap() - 1.0 / 29.0).abs() < 1e-9);
    assert_eq!(v.sessions_with_errors, 1);
    let one = a.views(&ViewsFilter { asset: Some(asset), ..f.clone() }).await.unwrap();
    assert_eq!(one.sessions, 2);
    let none = a.views(&ViewsFilter { asset: Some(Uuid::new_v4()), ..f.clone() }).await.unwrap();
    assert_eq!((none.sessions, none.avg_startup_ms), (0, None));

    // A retried batch with the same dedup token does not double rows.
    let line = serde_json::to_string(&beacon(tenant, asset, "session-0004", "start", now, 0, 0)).unwrap();
    ch.insert_lines("beacons", line.clone(), "same-token").await.unwrap();
    ch.insert_lines("beacons", line, "same-token").await.unwrap();
    #[derive(serde::Deserialize)]
    struct N {
        n: u64,
    }
    let n: Vec<N> = ch
        .query("SELECT count() AS n FROM beacons WHERE session_id = {s:String}", &[("s", "session-0004".into())])
        .await
        .unwrap();
    assert_eq!(n[0].n, 1, "dedup token");

    // Daily rollup is idempotent.
    a.rollup_day(now.date()).await.unwrap();
    a.rollup_day(now.date()).await.unwrap();
    #[derive(serde::Deserialize)]
    struct D {
        views: u64,
        watch_ms: u64,
        p95: f64,
    }
    let d: Vec<D> = ch
        .query(
            "SELECT sum(views) AS views, sum(watch_ms) AS watch_ms, quantilesTDigestMerge(0.5, 0.95)(startup_quantiles)[2] AS p95
             FROM daily FINAL WHERE tenant_id = {t:UUID}",
            &[("t", tenant.to_string())],
        )
        .await
        .unwrap();
    assert_eq!((d[0].views, d[0].watch_ms), (3, 28_000));
    assert_eq!(d[0].p95, 800.0);

    // Values never reach SQL text.
    let evil = a
        .views(&ViewsFilter { tenant: Uuid::nil(), ..f.clone() })
        .await
        .unwrap();
    assert_eq!(evil.sessions, 0);

    a.delete_asset(tenant, asset).await.unwrap();
    assert_eq!(a.views(&f).await.unwrap().sessions, 0);
    a.delete_tenant(other).await.unwrap();
    ch.drop_database().await.unwrap();
}

#[tokio::test]
async fn sink_retries_then_drops_when_unreachable() {
    let ch = ClickHouse::new("http://127.0.0.1:9", "tessera_none", "default", Default::default()).unwrap();
    let s = tessera_analytics::Sink::spawn(
        ch,
        "beacons",
        SinkOptions { flush_every: Duration::from_millis(50), retry_for: Duration::from_secs(4), capacity: 4, ..Default::default() },
    );
    for _ in 0..4 {
        s.push(&serde_json::json!({"x": 1}));
    }
    assert!(s.flush().await.is_err());
    let snap = s.stats.snapshot();
    assert_eq!(snap.written, 0);
    assert!(snap.failed_flushes >= 1, "{snap:?}");
    assert_eq!(snap.dropped, 4, "{snap:?}");
}

/// Week 26: breakdowns from raw sessions and from the daily rollup agree; exports
/// stream every format, scoped to the tenant.
#[tokio::test]
async fn report_breakdowns_and_exports() {
    use futures::StreamExt;
    use tessera_analytics::{ExportFormat, ExportTable, GroupBy, ReportQuery, Source};
    let Some(ch) = server().await else {
        eprintln!("skipped: TESSERA_CLICKHOUSE_URL not set");
        return;
    };
    let a = Analytics::start(ch.clone(), SinkOptions { flush_every: Duration::from_millis(200), ..Default::default() })
        .await
        .unwrap();
    let (tenant, asset) = (Uuid::new_v4(), Uuid::new_v4());
    let now = OffsetDateTime::now_utc();
    // Four sessions: desktop/IN/cdn-a x2 (startup 400, 600), mobile/US/cdn-b x2 (one rebuffers, one errors).
    let cells = [("desktop", "IN", "cdn-a", 400, 0, false), ("desktop", "IN", "cdn-a", 600, 0, false), ("mobile", "US", "cdn-b", 1000, 2_000, false), ("mobile", "US", "cdn-b", 1200, 0, true)];
    for (i, (device, country, cdn, startup, rebuffer, error)) in cells.into_iter().enumerate() {
        let sid = format!("session-r{i:03}");
        let mut b = beacon(tenant, asset, &sid, "start", now, 0, 0);
        b.startup_ms = Some(startup);
        b.device = device.into();
        b.country = country.into();
        b.cdn = cdn.into();
        b.os = "linux".into();
        b.browser = "chrome".into();
        b.viewer_id = format!("v{}", i % 3);
        a.beacons.push(&b);
        let mut end = BeaconRow { event: if error { "error" } else { "end" }.into(), watch_ms: 18_000, rebuffer_ms: rebuffer, startup_ms: None, ..b };
        end.received_at = ch_time(now + time::Duration::seconds(20));
        a.beacons.push(&end);
    }
    a.flush().await.unwrap();
    let f = ViewsFilter::new(tenant, now - time::Duration::hours(2), now + time::Duration::hours(1));
    let q = |group_by, source| ReportQuery { filter: f.clone(), group_by, source, limit: 10 };

    let r = a.report(&q(Some(GroupBy::Device), Source::Raw)).await.unwrap();
    assert_eq!(r.totals.sessions, 4);
    assert_eq!(r.totals.viewers, Some(3));
    assert_eq!(r.totals.avg_startup_ms, Some(800.0));
    assert_eq!(r.totals.avg_bitrate_kbps, Some(2000.0));
    assert_eq!((r.totals.sessions_with_errors, r.totals.error_rate), (1, Some(0.25)));
    let keys: Vec<_> = r.groups.iter().map(|g| (g.key.as_str(), g.metrics.sessions)).collect();
    assert_eq!(keys, [("desktop", 2), ("mobile", 2)]);
    let mobile = &r.groups[1].metrics;
    assert_eq!(mobile.avg_startup_ms, Some(1100.0));
    assert!((mobile.rebuffer_ratio.unwrap() - 2.0 / 38.0).abs() < 1e-9, "{mobile:?}");
    assert_eq!(r.groups[0].metrics.rebuffer_ratio, Some(0.0));

    // Filters narrow totals and groups; limit truncates.
    let only_us = a.report(&ReportQuery { filter: ViewsFilter { country: Some("US".into()), ..f.clone() }, ..q(Some(GroupBy::Cdn), Source::Raw) }).await.unwrap();
    assert_eq!((only_us.totals.sessions, only_us.groups.len(), only_us.groups[0].key.as_str()), (2, 1, "cdn-b"));
    let one = a.report(&ReportQuery { limit: 1, ..q(Some(GroupBy::Country), Source::Raw) }).await.unwrap();
    assert!(one.truncated && one.groups.len() == 1);
    let hours = a.report(&q(Some(GroupBy::Hour), Source::Raw)).await.unwrap();
    assert!(hours.groups.len() >= 3 && hours.groups.iter().map(|g| g.metrics.sessions).sum::<i64>() == 4, "{hours:?}");

    // The daily rollup answers the same questions (no distinct viewers, no OS/hour).
    a.rollup_day(now.date()).await.unwrap();
    let d = a.report(&q(Some(GroupBy::Device), Source::Daily)).await.unwrap();
    assert_eq!((d.totals.sessions, d.totals.viewers, d.totals.avg_startup_ms), (4, None, Some(800.0)));
    assert_eq!(d.groups.iter().map(|g| (g.key.as_str(), g.metrics.sessions)).collect::<Vec<_>>(), keys);
    assert!((d.totals.rebuffer_ratio.unwrap() - r.totals.rebuffer_ratio.unwrap()).abs() < 1e-12);
    assert!(a.report(&q(Some(GroupBy::Os), Source::Daily)).await.is_err());
    let days = a.report(&q(Some(GroupBy::Day), Source::Daily)).await.unwrap();
    assert_eq!(days.groups.iter().map(|g| g.metrics.sessions).sum::<i64>(), 4);

    // Exports: every row, tenant id stripped, other tenants absent.
    let read = |table, format| {
        let (a, f) = (&a, f.clone());
        async move {
            let mut s = Box::pin(a.export(table, format, &f).await.unwrap());
            let mut out = vec![];
            while let Some(c) = s.next().await {
                out.extend_from_slice(&c.unwrap());
            }
            out
        }
    };
    let nd = String::from_utf8(read(ExportTable::Beacons, ExportFormat::Ndjson).await).unwrap();
    assert_eq!(nd.lines().count(), 8);
    let first: serde_json::Value = serde_json::from_str(nd.lines().next().unwrap()).unwrap();
    assert_eq!(first["asset_id"], asset.to_string());
    assert!(first.get("tenant_id").is_none());
    let csv = String::from_utf8(read(ExportTable::Sessions, ExportFormat::Csv).await).unwrap();
    assert_eq!(csv.lines().count(), 5, "{csv}");
    assert!(csv.lines().next().unwrap().contains("\"session_id\""));
    let pq = read(ExportTable::Sessions, ExportFormat::Parquet).await;
    assert!(pq.starts_with(b"PAR1") && pq.ends_with(b"PAR1"));
    let other = a.export(ExportTable::Beacons, ExportFormat::Ndjson, &ViewsFilter { tenant: Uuid::new_v4(), ..f.clone() }).await.unwrap();
    let bytes: usize = other.map(|c| c.unwrap().len()).collect::<Vec<_>>().await.iter().sum();
    assert_eq!(bytes, 0, "another tenant's export is empty");
    ch.drop_database().await.unwrap();
}

/// Phase 4 P2P delivery: the P2P share per CDN, from the players' running byte totals.
#[tokio::test]
async fn p2p_share_per_cdn() {
    let Some(ch) = server().await else {
        eprintln!("skipped: TESSERA_CLICKHOUSE_URL not set");
        return;
    };
    let a = Analytics::start(ch.clone(), SinkOptions { flush_every: Duration::from_millis(200), ..Default::default() }).await.unwrap();
    let (tenant, asset) = (Uuid::new_v4(), Uuid::new_v4());
    let now = OffsetDateTime::now_utc();
    for (session, cdn, totals) in [("session-p2p1", "cdn-a", [(100, 900, 0), (3_000, 1_000, 2)]), ("session-p2p2", "edge", [(0, 500, 0), (0, 800, 0)])] {
        for (i, (p2p, http, rejected)) in totals.into_iter().enumerate() {
            let b = BeaconRow { cdn: cdn.into(), p2p_bytes: p2p, cdn_bytes: http, p2p_rejected: rejected, ..beacon(tenant, asset, session, "heartbeat", now + time::Duration::seconds(i as i64), 0, 0) };
            assert!(a.beacons.push(&b));
        }
    }
    a.flush().await.unwrap();
    let f = ViewsFilter::new(tenant, now - time::Duration::hours(1), now + time::Duration::hours(1));
    let d = a.delivery(&f).await.unwrap();
    let got: Vec<(String, i64, u64, u64, u64)> = d.into_iter().map(|r| (r.cdn, r.sessions, r.p2p_bytes, r.http_bytes, r.p2p_rejected)).collect();
    assert_eq!(got, vec![("cdn-a".into(), 1, 3_000, 1_000, 2), ("edge".into(), 1, 0, 800, 0)]);
    ch.drop_database().await.unwrap();
}
