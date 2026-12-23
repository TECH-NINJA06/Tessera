//! Viewer QoE on ClickHouse (spec: "QoE analytics: ClickHouse pipeline for player beacons and CMCD; views, startup
//! time, rebuffer ratio, bitrate, errors by asset, device, country and CDN").

pub mod client;
pub mod client_info;
pub mod cmcd;
pub mod report;
pub mod schema;
pub mod sink;

use serde::{Deserialize, Serialize};
use time::OffsetDateTime;
use uuid::Uuid;

pub use client::{ClickHouse, Error, ch_time};
pub use report::{ExportFormat, ExportTable, GroupBy, Group, Metrics, Report, ReportQuery, Source};
pub use sink::{Sink, SinkOptions, SinkSnapshot};

/// Bytes delivered per CDN (P2P share).
#[derive(Debug, Clone, Default, serde::Deserialize, Serialize)]
pub struct Delivery {
    pub cdn: String,
    pub sessions: i64,
    pub p2p_bytes: u64,
    pub http_bytes: u64,
    pub p2p_rejected: u64,
}

/// One player beacon as stored (counters are running totals for the session).
#[derive(Debug, Clone, Default, Serialize)]
pub struct BeaconRow {
    pub tenant_id: Uuid,
    pub asset_id: Uuid,
    pub playback_id: String,
    pub session_id: String,
    pub viewer_id: String,
    pub event: String,
    pub received_at: String,
    pub startup_ms: Option<u32>,
    pub watch_ms: u64,
    pub rebuffer_count: u32,
    pub rebuffer_ms: u64,
    pub bitrate: u32,
    pub bitrate_switches: u32,
    pub rung: String,
    pub dropped_frames: u32,
    pub error: String,
    pub cdn: String,
    pub position_s: f32,
    pub player: String,
    pub format: String,
    pub width: u16,
    pub height: u16,
    pub device: String,
    pub os: String,
    pub browser: String,
    pub country: String,
    pub region: String,
    pub retention_days: u16,
    /// P2P delivery (Phase 4): bytes from peers and over HTTP, and peer segments that failed their hash.
    pub p2p_bytes: u64,
    pub cdn_bytes: u64,
    pub p2p_rejected: u32,
    /// Phase 5: a live player's distance behind the encoder (0: not live).
    pub live_latency_ms: u32,
}

/// One media request that carried CMCD.
#[derive(Debug, Clone, Default, Serialize)]
pub struct CmcdRow {
    pub tenant_id: Uuid,
    pub asset_id: Uuid,
    pub playback_id: String,
    pub received_at: String,
    /// edge, shield or cdn
    pub source: String,
    pub node: String,
    pub region: String,
    pub path: String,
    pub status: u16,
    pub bytes: u64,
    pub duration_ms: u32,
    /// hit, miss or empty when unknown
    pub cache: String,
    pub session_id: String,
    pub content_id: String,
    pub object_type: String,
    pub stream_format: String,
    pub stream_type: String,
    pub encoded_bitrate_kbps: u32,
    pub top_bitrate_kbps: u32,
    pub object_duration_ms: u32,
    pub buffer_length_ms: u32,
    pub buffer_starvation: u8,
    pub deadline_ms: u32,
    pub measured_throughput_kbps: u32,
    pub requested_throughput_kbps: u32,
    pub playback_rate: f32,
    pub startup: u8,
    pub next_object: String,
    pub cmcd_version: u8,
    pub device: String,
    pub os: String,
    pub browser: String,
    pub country: String,
    pub retention_days: u16,
}

impl CmcdRow {
    /// Copy the CMCD keys into the row.
    pub fn with_cmcd(mut self, c: &cmcd::Cmcd) -> Self {
        self.session_id = c.sid.clone().unwrap_or_default();
        self.content_id = c.cid.clone().unwrap_or_default();
        self.object_type = c.ot.clone().unwrap_or_default();
        self.stream_format = c.sf.clone().unwrap_or_default();
        self.stream_type = c.st.clone().unwrap_or_default();
        self.encoded_bitrate_kbps = c.br.unwrap_or(0);
        self.top_bitrate_kbps = c.tb.unwrap_or(0);
        self.object_duration_ms = c.d.unwrap_or(0);
        self.buffer_length_ms = c.bl.unwrap_or(0);
        self.buffer_starvation = c.bs as u8;
        self.deadline_ms = c.dl.unwrap_or(0);
        self.measured_throughput_kbps = c.mtp.unwrap_or(0);
        self.requested_throughput_kbps = c.rtp.unwrap_or(0);
        self.playback_rate = c.pr.unwrap_or(1.0);
        self.startup = c.su as u8;
        self.next_object = c.nor.clone().unwrap_or_default();
        self.cmcd_version = c.v.unwrap_or(1);
        self
    }
}

/// QoE over a set of sessions (same shape as the Postgres fallback's summary).
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct Views {
    pub sessions: i64,
    pub avg_startup_ms: Option<f64>,
    pub p95_startup_ms: Option<f64>,
    pub watch_seconds: f64,
    pub rebuffer_seconds: f64,
    pub rebuffer_ratio: Option<f64>,
    pub sessions_with_errors: i64,
}

#[derive(Debug, Clone)]
pub struct ViewsFilter {
    pub tenant: Uuid,
    pub asset: Option<Uuid>,
    pub from: OffsetDateTime,
    pub to: OffsetDateTime,
    /// Viewer context: device class, ISO country code, CDN as the player reported it.
    pub device: Option<String>,
    pub country: Option<String>,
    pub cdn: Option<String>,
}

impl ViewsFilter {
    /// Every session of a tenant in `[from, to)`.
    pub fn new(tenant: Uuid, from: OffsetDateTime, to: OffsetDateTime) -> Self {
        ViewsFilter { tenant, asset: None, from, to, device: None, country: None, cdn: None }
    }
}

/// Running analytics: the client plus one sink per table.
pub struct Analytics {
    pub ch: ClickHouse,
    pub beacons: Sink,
    pub cmcd: Sink,
    /// This node and its region (stamped on rows).
    pub node: String,
    pub region: String,
}

impl std::fmt::Debug for Analytics {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Analytics")
            .field("ch", &self.ch)
            .field("beacons", &self.beacons)
            .field("cmcd", &self.cmcd)
            .finish()
    }
}

/// Per-session aggregates, re-merged at query time (the `sessions` table may hold several partial rows per session
/// until ClickHouse merges them).
pub(crate) const SESSIONS: &str = "
    SELECT asset_id, session_id,
           min(first_seen) AS started,
           max(startup_ms) AS startup_ms,
           max(watch_ms) AS watch_ms,
           max(rebuffer_ms) AS rebuffer_ms,
           max(rebuffer_count) AS rebuffer_count,
           sum(errors) AS errors,
           sum(bitrate_sum) AS bitrate_sum,
           sum(bitrate_samples) AS bitrate_samples,
           max(dropped_frames) AS dropped_frames,
           max(viewer_id) AS viewer_id,
           max(device) AS device,
           max(os) AS os,
           max(browser) AS browser,
           max(country) AS country,
           max(cdn) AS cdn
    FROM sessions
    WHERE tenant_id = {tenant:UUID}
      AND ({asset:Nullable(UUID)} IS NULL OR asset_id = {asset:Nullable(UUID)})
      AND first_seen < {to:DateTime64(3, 'UTC')}
    GROUP BY asset_id, session_id
    HAVING started >= {from:DateTime64(3, 'UTC')}";

/// Viewer-context filters (`NULL`: any).
pub(crate) const DIMS: &str = "({device:Nullable(String)} IS NULL OR device = {device:Nullable(String)})
      AND ({country:Nullable(String)} IS NULL OR country = {country:Nullable(String)})
      AND ({cdn:Nullable(String)} IS NULL OR cdn = {cdn:Nullable(String)})";

impl Analytics {
    /// Migrate the schema and start the sinks.
    pub async fn start(ch: ClickHouse, opts: SinkOptions) -> Result<Analytics, Error> {
        schema::migrate(&ch).await?;
        let node = std::env::var("TESSERA_NODE_ID")
            .or_else(|_| std::env::var("COMPUTERNAME"))
            .or_else(|_| std::env::var("HOSTNAME"))
            .unwrap_or_default();
        let region = std::env::var("TESSERA_REGION").unwrap_or_default();
        Ok(Analytics {
            beacons: Sink::spawn(ch.clone(), "beacons", opts.clone()),
            cmcd: Sink::spawn(ch.clone(), "cmcd_requests", opts),
            ch,
            node,
            region,
        })
    }

    /// Start without waiting for ClickHouse (week 34 chaos: "ClickHouse unavailable"): the sinks start at once, and
    /// the schema is migrated in the background, retried every `retry` until it succeeds.
    pub fn start_background(ch: ClickHouse, opts: SinkOptions, retry: std::time::Duration) -> Analytics {
        let node = std::env::var("TESSERA_NODE_ID")
            .or_else(|_| std::env::var("COMPUTERNAME"))
            .or_else(|_| std::env::var("HOSTNAME"))
            .unwrap_or_default();
        let migrate = ch.clone();
        tokio::spawn(async move {
            loop {
                match schema::migrate(&migrate).await {
                    Ok(()) => return,
                    Err(e) => tracing::warn!(error = %e, "ClickHouse unavailable; analytics schema not migrated yet"),
                }
                tokio::time::sleep(retry).await;
            }
        });
        Analytics {
            beacons: Sink::spawn(ch.clone(), "beacons", opts.clone()),
            cmcd: Sink::spawn(ch.clone(), "cmcd_requests", opts),
            ch,
            node,
            region: std::env::var("TESSERA_REGION").unwrap_or_default(),
        }
    }

    pub async fn flush(&self) -> Result<(), String> {
        self.beacons.flush().await?;
        self.cmcd.flush().await
    }

    pub(crate) fn filter_params(f: &ViewsFilter) -> Vec<(&'static str, String)> {
        let null = |v: Option<String>| v.unwrap_or_else(|| "\\N".into());
        vec![
            ("tenant", f.tenant.to_string()),
            ("asset", null(f.asset.map(|a| a.to_string()))),
            ("from", ch_time(f.from)),
            ("to", ch_time(f.to)),
            ("device", null(f.device.clone())),
            ("country", null(f.country.clone())),
            ("cdn", null(f.cdn.clone())),
        ]
    }

    /// Sessions that started in the window.
    pub async fn views(&self, f: &ViewsFilter) -> Result<Views, Error> {
        let sql = format!(
            "SELECT toInt64(count()) AS sessions,
                    avgIf(startup_ms, startup_ms > 0) AS avg_startup_ms,
                    quantileExactIf(0.95)(startup_ms, startup_ms > 0) AS p95_startup_ms,
                    sum(watch_ms) / 1000 AS watch_seconds,
                    sum(rebuffer_ms) / 1000 AS rebuffer_seconds,
                    sum(rebuffer_ms) / nullIf(sum(watch_ms) + sum(rebuffer_ms), 0) AS rebuffer_ratio,
                    toInt64(countIf(errors > 0)) AS sessions_with_errors
             FROM ({SESSIONS}) WHERE {DIMS}"
        );
        let mut rows: Vec<Views> = self.ch.query(&sql, &Self::filter_params(f)).await?;
        let mut v = rows.pop().unwrap_or_default();
        if v.sessions == 0 {
            // Empty aggregates come back as 0, not null.
            v.avg_startup_ms = None;
            v.p95_startup_ms = None;
        }
        Ok(v)
    }

    /// P2P and HTTP bytes per CDN for sessions that started in the window.
    pub async fn delivery(&self, f: &ViewsFilter) -> Result<Vec<Delivery>, Error> {
        let sql = "SELECT cdn, toInt64(count()) AS sessions, sum(p2p) AS p2p_bytes, sum(http) AS http_bytes, sum(rejected) AS p2p_rejected
            FROM (SELECT session_id, min(first_seen) AS started, max(cdn) AS cdn, max(p2p_bytes) AS p2p, max(cdn_bytes) AS http,
                         max(p2p_rejected) AS rejected
                  FROM delivery
                  WHERE tenant_id = {tenant:UUID} AND ({asset:Nullable(UUID)} IS NULL OR asset_id = {asset:Nullable(UUID)})
                    AND first_seen < {to:DateTime64(3, 'UTC')}
                  GROUP BY session_id HAVING started >= {from:DateTime64(3, 'UTC')})
            GROUP BY cdn ORDER BY cdn";
        self.ch.query(sql, &Self::filter_params(f)).await
    }

    /// Roll `sessions` up into `daily` for one UTC day (by session start).
    /// Idempotent: a rerun replaces the day's rows.
    pub async fn rollup_day(&self, day: time::Date) -> Result<(), Error> {
        let sql = "INSERT INTO daily
            SELECT tenant_id, asset_id, toDate(started) AS day, device, country, cdn,
                   count() AS views,
                   uniqExactIf(viewer_id, viewer_id != '') AS viewers,
                   sum(watch_ms), sum(rebuffer_ms), sum(rebuffer_count),
                   countIf(errors > 0),
                   countIf(startup_ms > 0), sumIf(startup_ms, startup_ms > 0),
                   quantilesTDigestStateIf(0.5, 0.95)(startup_ms, startup_ms > 0),
                   sum(bitrate_sum), sum(bitrate_samples), sum(dropped_frames),
                   now()
            FROM (
                SELECT tenant_id, asset_id, session_id,
                       min(first_seen) AS started,
                       max(startup_ms) AS startup_ms, max(watch_ms) AS watch_ms,
                       max(rebuffer_ms) AS rebuffer_ms, max(rebuffer_count) AS rebuffer_count,
                       sum(errors) AS errors, sum(bitrate_sum) AS bitrate_sum,
                       sum(bitrate_samples) AS bitrate_samples, max(dropped_frames) AS dropped_frames,
                       max(viewer_id) AS viewer_id, max(device) AS device,
                       max(country) AS country, max(cdn) AS cdn
                FROM sessions
                WHERE first_seen >= toDateTime64({day:Date}, 3, 'UTC') - INTERVAL 1 DAY
                  AND first_seen < toDateTime64({day:Date}, 3, 'UTC') + INTERVAL 1 DAY
                GROUP BY tenant_id, asset_id, session_id
                HAVING toDate(started) = {day:Date}
            )
            GROUP BY tenant_id, asset_id, day, device, country, cdn";
        let d = format!("{:04}-{:02}-{:02}", day.year(), u8::from(day.month()), day.day());
        self.ch.execute(sql, &[("day", d)]).await
    }

    /// Remove a tenant's QoE data (account deletion).
    pub async fn delete_tenant(&self, tenant: Uuid) -> Result<(), Error> {
        for t in ["beacons", "sessions", "cmcd_requests", "daily", "delivery"] {
            self.ch
                .execute(&format!("DELETE FROM {t} WHERE tenant_id = {{tenant:UUID}}"), &[("tenant", tenant.to_string())])
                .await?;
        }
        Ok(())
    }

    /// Remove one viewer's QoE data (week 33: deletion on request;
    pub async fn delete_viewer(&self, tenant: Uuid, viewer: &str) -> Result<usize, Error> {
        #[derive(serde::Deserialize)]
        struct S {
            session_id: String,
        }
        let t = ("tenant", tenant.to_string());
        let v = ("viewer", viewer.to_string());
        let sessions: Vec<S> = self
            .ch
            .query(
                "SELECT DISTINCT session_id FROM beacons WHERE tenant_id = {tenant:UUID} AND viewer_id = {viewer:String}",
                &[t.clone(), v.clone()],
            )
            .await?;
        if !sessions.is_empty() {
            let list = format!("[{}]", sessions.iter().map(|s| format!("'{}'", s.session_id.replace(['\\', '\''], ""))).collect::<Vec<_>>().join(","));
            self.ch
                .execute(
                    "DELETE FROM cmcd_requests WHERE tenant_id = {tenant:UUID} AND session_id IN {sessions:Array(String)}",
                    &[t.clone(), ("sessions", list)],
                )
                .await?;
        }
        for table in ["sessions", "beacons"] {
            self.ch
                .execute(&format!("DELETE FROM {table} WHERE tenant_id = {{tenant:UUID}} AND viewer_id = {{viewer:String}}"), &[t.clone(), v.clone()])
                .await?;
        }
        Ok(sessions.len())
    }

    /// Remove one asset's QoE data.
    pub async fn delete_asset(&self, tenant: Uuid, asset: Uuid) -> Result<(), Error> {
        for t in ["beacons", "sessions", "cmcd_requests", "daily"] {
            self.ch
                .execute(
                    &format!("DELETE FROM {t} WHERE tenant_id = {{tenant:UUID}} AND asset_id = {{asset:UUID}}"),
                    &[("tenant", tenant.to_string()), ("asset", asset.to_string())],
                )
                .await?;
        }
        Ok(())
    }
}
