//! Breakdowns, time series and warehouse exports (Phase 3 week 26; spec: "views,
//! startup time, rebuffer ratio, bitrate, errors by asset, device, country and CDN;
//! GET /v1/analytics/views; warehouse export").
//!
//! Two sources:
//! - `raw`: per-session rows (`sessions`), kept for the plan's raw retention (90 days
//!   free, 395 paid). Every metric and grouping, by the minute.
//! - `daily`: the rollup (`daily`), kept while the tenant exists ("13 months raw for
//!   paid plans, then aggregates"). Groups by asset, device, country, CDN and day;
//!   no OS, browser or hourly series, and no distinct viewers (they do not add up
//!   across days), so `viewers` is null. Windows are whole UTC days.

use serde::{Deserialize, Serialize};
use time::OffsetDateTime;

use crate::{Analytics, DIMS, Error, SESSIONS, ViewsFilter};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum GroupBy {
    Asset,
    Device,
    Country,
    Cdn,
    Os,
    Browser,
    Day,
    Hour,
}

impl GroupBy {
    pub const NAMES: &[&str] = &["asset", "device", "country", "cdn", "os", "browser", "day", "hour"];

    pub fn parse(s: &str) -> Option<Self> {
        use GroupBy::*;
        Some(match s {
            "asset" => Asset,
            "device" => Device,
            "country" => Country,
            "cdn" => Cdn,
            "os" => Os,
            "browser" => Browser,
            "day" => Day,
            "hour" => Hour,
            _ => return None,
        })
    }

    /// A time series (every bucket in the window is returned, empty ones too).
    pub fn is_time(self) -> bool {
        matches!(self, GroupBy::Day | GroupBy::Hour)
    }

    fn raw_key(self) -> &'static str {
        match self {
            GroupBy::Asset => "toString(asset_id)",
            GroupBy::Device => "device",
            GroupBy::Country => "country",
            GroupBy::Cdn => "cdn",
            GroupBy::Os => "os",
            GroupBy::Browser => "browser",
            GroupBy::Day => "toString(toDate(started))",
            GroupBy::Hour => "formatDateTime(toStartOfHour(started), '%Y-%m-%dT%H:00:00Z')",
        }
    }

    /// `None`: not kept in the daily rollup.
    fn daily_key(self) -> Option<&'static str> {
        match self {
            GroupBy::Asset => Some("toString(asset_id)"),
            GroupBy::Device => Some("device"),
            GroupBy::Country => Some("country"),
            GroupBy::Cdn => Some("cdn"),
            GroupBy::Day => Some("toString(day)"),
            GroupBy::Os | GroupBy::Browser | GroupBy::Hour => None,
        }
    }

    pub fn in_daily(self) -> bool {
        self.daily_key().is_some()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Source {
    Raw,
    Daily,
}

/// QoE over a set of sessions. A superset of [`crate::Views`] (same field names).
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct Metrics {
    pub sessions: i64,
    /// Distinct pseudonymous viewers (raw source only).
    pub viewers: Option<i64>,
    pub avg_startup_ms: Option<f64>,
    pub p50_startup_ms: Option<f64>,
    pub p95_startup_ms: Option<f64>,
    pub watch_seconds: f64,
    pub rebuffer_seconds: f64,
    /// Rebuffering time over watch plus rebuffering time.
    pub rebuffer_ratio: Option<f64>,
    pub avg_bitrate_kbps: Option<f64>,
    pub sessions_with_errors: i64,
    pub error_rate: Option<f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Group {
    /// Asset id, device class, ISO country, CDN, OS, browser (empty: unknown),
    /// `YYYY-MM-DD` or `YYYY-MM-DDTHH:00:00Z`.
    pub key: String,
    #[serde(flatten)]
    pub metrics: Metrics,
}

#[derive(Debug, Clone)]
pub struct ReportQuery {
    pub filter: ViewsFilter,
    pub group_by: Option<GroupBy>,
    pub source: Source,
    /// Most groups returned for non-time groupings (by sessions, descending).
    pub limit: u32,
}

#[derive(Debug, Clone, Serialize)]
pub struct Report {
    pub source: Source,
    pub totals: Metrics,
    pub groups: Vec<Group>,
    /// More groups than `limit` matched.
    pub truncated: bool,
}

// Aliases never reuse a source column's name (ClickHouse would resolve it to the
// aggregate elsewhere in the query).
const RAW_METRICS: &str = "toInt64(count()) AS sessions,
    toNullable(toInt64(uniqExactIf(viewer_id, viewer_id != ''))) AS viewers,
    sumIf(startup_ms, startup_ms > 0) / nullIf(countIf(startup_ms > 0), 0) AS avg_startup_ms,
    if(countIf(startup_ms > 0) = 0, NULL, quantileExactIf(0.5)(startup_ms, startup_ms > 0)) AS p50_startup_ms,
    if(countIf(startup_ms > 0) = 0, NULL, quantileExactIf(0.95)(startup_ms, startup_ms > 0)) AS p95_startup_ms,
    sum(watch_ms) / 1000 AS watch_seconds,
    sum(rebuffer_ms) / 1000 AS rebuffer_seconds,
    sum(rebuffer_ms) / nullIf(sum(watch_ms) + sum(rebuffer_ms), 0) AS rebuffer_ratio,
    sum(bitrate_sum) / nullIf(sum(bitrate_samples), 0) / 1000 AS avg_bitrate_kbps,
    toInt64(countIf(errors > 0)) AS sessions_with_errors,
    countIf(errors > 0) / nullIf(count(), 0) AS error_rate";

const DAILY_METRICS: &str = "toInt64(sum(views)) AS sessions,
    CAST(NULL AS Nullable(Int64)) AS viewers,
    sum(startup_ms_sum) / nullIf(sum(startup_samples), 0) AS avg_startup_ms,
    if(sum(startup_samples) = 0, NULL, quantilesTDigestMerge(0.5, 0.95)(startup_quantiles)[1]) AS p50_startup_ms,
    if(sum(startup_samples) = 0, NULL, quantilesTDigestMerge(0.5, 0.95)(startup_quantiles)[2]) AS p95_startup_ms,
    sum(watch_ms) / 1000 AS watch_seconds,
    sum(rebuffer_ms) / 1000 AS rebuffer_seconds,
    sum(rebuffer_ms) / nullIf(sum(watch_ms) + sum(rebuffer_ms), 0) AS rebuffer_ratio,
    sum(bitrate_sum) / nullIf(sum(bitrate_samples), 0) / 1000 AS avg_bitrate_kbps,
    toInt64(sum(errored_sessions)) AS sessions_with_errors,
    sum(errored_sessions) / nullIf(sum(views), 0) AS error_rate";

const DAILY_FROM: &str = "FROM daily FINAL
    WHERE tenant_id = {tenant:UUID}
      AND ({asset:Nullable(UUID)} IS NULL OR asset_id = {asset:Nullable(UUID)})
      AND day >= {from_day:Date} AND day <= {to_day:Date}";

fn day_text(d: time::Date) -> String {
    format!("{:04}-{:02}-{:02}", d.year(), u8::from(d.month()), d.day())
}

/// The last instant inside `[from, to)`, for inclusive day and hour ranges.
fn last_instant(from: OffsetDateTime, to: OffsetDateTime) -> OffsetDateTime {
    (to - time::Duration::milliseconds(1)).max(from).to_offset(time::UtcOffset::UTC)
}

/// Bucket keys covering `[from, to)`, oldest first, formatted as ClickHouse
/// formats them in [`GroupBy::raw_key`]. Empty for non-time groupings.
pub fn buckets(g: GroupBy, from: OffsetDateTime, to: OffsetDateTime) -> Vec<String> {
    let from = from.to_offset(time::UtcOffset::UTC);
    let last = last_instant(from, to);
    let mut out = vec![];
    match g {
        GroupBy::Day => {
            let mut d = from.date();
            while d <= last.date() {
                out.push(day_text(d));
                d = d.next_day().expect("date in range");
            }
        }
        GroupBy::Hour => {
            let hour = |t: OffsetDateTime| t.replace_time(time::Time::from_hms(t.hour(), 0, 0).expect("valid hour"));
            let mut h = hour(from);
            while h <= hour(last) {
                out.push(format!("{}T{:02}:00:00Z", day_text(h.date()), h.hour()));
                h += time::Duration::hours(1);
            }
        }
        _ => {}
    }
    out
}

/// One group per bucket: rows ClickHouse returned, zero-session buckets elsewhere.
pub fn fill_gaps(g: GroupBy, from: OffsetDateTime, to: OffsetDateTime, source: Source, rows: Vec<Group>) -> Vec<Group> {
    let mut by_key: std::collections::HashMap<String, Group> = rows.into_iter().map(|r| (r.key.clone(), r)).collect();
    buckets(g, from, to)
        .into_iter()
        .map(|key| {
            by_key.remove(&key).unwrap_or_else(|| Group {
                key,
                metrics: Metrics { viewers: (source == Source::Raw).then_some(0), ..Default::default() },
            })
        })
        .collect()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExportTable {
    /// One row per session (merged from its beacons), by session start.
    Sessions,
    /// Every player beacon.
    Beacons,
    /// Every media request that carried CMCD.
    Cmcd,
}

impl ExportTable {
    pub fn parse(s: &str) -> Option<Self> {
        Some(match s {
            "sessions" => ExportTable::Sessions,
            "beacons" => ExportTable::Beacons,
            "cmcd" => ExportTable::Cmcd,
            _ => return None,
        })
    }

    pub fn name(self) -> &'static str {
        match self {
            ExportTable::Sessions => "sessions",
            ExportTable::Beacons => "beacons",
            ExportTable::Cmcd => "cmcd",
        }
    }

    /// Without tenant_id; UUIDs as text (warehouses load them as strings).
    fn sql(self) -> &'static str {
        match self {
            ExportTable::Sessions => {
                "SELECT * REPLACE (toString(asset_id) AS asset_id) FROM (
                    SELECT asset_id, session_id,
                           min(first_seen) AS started, max(last_seen) AS last_seen,
                           max(startup_ms) AS startup_ms, max(watch_ms) AS watch_ms,
                           max(rebuffer_count) AS rebuffer_count, max(rebuffer_ms) AS rebuffer_ms,
                           max(bitrate_switches) AS bitrate_switches, max(dropped_frames) AS dropped_frames,
                           sum(bitrate_sum) / nullIf(sum(bitrate_samples), 0) / 1000 AS avg_bitrate_kbps,
                           sum(errors) AS errors, max(ended) AS ended, max(viewer_id) AS viewer_id,
                           max(device) AS device, max(os) AS os, max(browser) AS browser,
                           max(country) AS country, max(cdn) AS cdn, max(player) AS player,
                           max(format) AS format, max(region) AS region
                    FROM sessions
                    WHERE tenant_id = {tenant:UUID}
                      AND ({asset:Nullable(UUID)} IS NULL OR asset_id = {asset:Nullable(UUID)})
                      AND first_seen < {to:DateTime64(3, 'UTC')}
                    GROUP BY asset_id, session_id
                    HAVING started >= {from:DateTime64(3, 'UTC')})
                 ORDER BY started, session_id"
            }
            ExportTable::Beacons => {
                "SELECT * EXCEPT (tenant_id) REPLACE (toString(asset_id) AS asset_id) FROM (
                    SELECT * FROM beacons
                    WHERE tenant_id = {tenant:UUID}
                      AND ({asset:Nullable(UUID)} IS NULL OR asset_id = {asset:Nullable(UUID)})
                      AND received_at >= {from:DateTime64(3, 'UTC')} AND received_at < {to:DateTime64(3, 'UTC')})
                 ORDER BY received_at, session_id"
            }
            ExportTable::Cmcd => {
                "SELECT * EXCEPT (tenant_id) REPLACE (toString(asset_id) AS asset_id) FROM (
                    SELECT * FROM cmcd_requests
                    WHERE tenant_id = {tenant:UUID}
                      AND ({asset:Nullable(UUID)} IS NULL OR asset_id = {asset:Nullable(UUID)})
                      AND received_at >= {from:DateTime64(3, 'UTC')} AND received_at < {to:DateTime64(3, 'UTC')})
                 ORDER BY received_at, session_id"
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExportFormat {
    Ndjson,
    Csv,
    Parquet,
}

impl ExportFormat {
    pub fn parse(s: &str) -> Option<Self> {
        Some(match s {
            "ndjson" => ExportFormat::Ndjson,
            "csv" => ExportFormat::Csv,
            "parquet" => ExportFormat::Parquet,
            _ => return None,
        })
    }

    fn clickhouse(self) -> &'static str {
        match self {
            ExportFormat::Ndjson => "JSONEachRow",
            ExportFormat::Csv => "CSVWithNames",
            ExportFormat::Parquet => "Parquet",
        }
    }

    pub fn content_type(self) -> &'static str {
        match self {
            ExportFormat::Ndjson => "application/x-ndjson",
            ExportFormat::Csv => "text/csv; charset=utf-8",
            ExportFormat::Parquet => "application/vnd.apache.parquet",
        }
    }

    pub fn extension(self) -> &'static str {
        match self {
            ExportFormat::Ndjson => "ndjson",
            ExportFormat::Csv => "csv",
            ExportFormat::Parquet => "parquet",
        }
    }
}

impl Analytics {
    async fn metrics(&self, q: &ReportQuery, group: Option<GroupBy>) -> Result<(Vec<Group>, bool), Error> {
        let (key, metrics, from) = match q.source {
            Source::Raw => (group.map(GroupBy::raw_key), RAW_METRICS, format!("FROM ({SESSIONS}) WHERE {DIMS}")),
            Source::Daily => {
                let key = match group {
                    Some(g) => Some(g.daily_key().ok_or_else(|| Error::Config(format!("{g:?} is not kept in the daily rollup")))?),
                    None => None,
                };
                (key, DAILY_METRICS, format!("{DAILY_FROM} AND {DIMS}"))
            }
        };
        let tail = match group {
            None => String::new(),
            Some(g) if g.is_time() => "GROUP BY key ORDER BY key".into(),
            Some(_) => "GROUP BY key ORDER BY sessions DESC, key LIMIT {limit:UInt32}".into(),
        };
        let sql = format!("SELECT {} AS key, {metrics} {from} {tail}", key.unwrap_or("''"));
        let mut params = Self::filter_params(&q.filter);
        params.push(("from_day", day_text(q.filter.from.to_offset(time::UtcOffset::UTC).date())));
        params.push(("to_day", day_text(last_instant(q.filter.from, q.filter.to).date())));
        params.push(("limit", q.limit.saturating_add(1).to_string()));
        let mut rows: Vec<Group> = self.ch.query(&sql, &params).await?;
        let truncated = group.is_some_and(|g| !g.is_time()) && rows.len() > q.limit as usize;
        if truncated {
            rows.truncate(q.limit as usize);
        }
        Ok((rows, truncated))
    }

    /// Totals and, with `group_by`, one group per key (time series: one per bucket).
    pub async fn report(&self, q: &ReportQuery) -> Result<Report, Error> {
        let (mut totals, _) = self.metrics(q, None).await?;
        let totals = totals.pop().map(|g| g.metrics).unwrap_or_default();
        let (groups, truncated) = match q.group_by {
            None => (vec![], false),
            Some(g) => {
                let (rows, truncated) = self.metrics(q, Some(g)).await?;
                let rows = if g.is_time() { fill_gaps(g, q.filter.from, q.filter.to, q.source, rows) } else { rows };
                (rows, truncated)
            }
        };
        Ok(Report { source: q.source, totals, groups, truncated })
    }

    /// Stream a tenant's rows in `[from, to)` (asset filter honoured; viewer-context
    /// filters are not applied to exports).
    pub async fn export(
        &self,
        table: ExportTable,
        format: ExportFormat,
        f: &ViewsFilter,
    ) -> Result<impl futures::Stream<Item = Result<bytes::Bytes, reqwest::Error>> + Send + 'static + use<>, Error> {
        let params = Self::filter_params(f);
        self.ch
            .query_stream(table.sql(), &params, format.clickhouse(), std::time::Duration::from_secs(3600))
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use time::macros::datetime;

    #[test]
    fn day_buckets_cover_the_window() {
        let b = buckets(GroupBy::Day, datetime!(2026-12-18 10:00 UTC), datetime!(2026-12-20 00:00 UTC));
        assert_eq!(b, ["2026-12-18", "2026-12-19"], "an exclusive end at midnight adds no day");
        let b = buckets(GroupBy::Day, datetime!(2026-12-30 23:00 UTC), datetime!(2027-01-01 00:00:01 UTC));
        assert_eq!(b, ["2026-12-30", "2026-12-31", "2027-01-01"]);
        assert!(buckets(GroupBy::Device, datetime!(2026-12-18 10:00 UTC), datetime!(2026-12-20 00:00 UTC)).is_empty());
    }

    #[test]
    fn hour_buckets_cover_the_window() {
        let b = buckets(GroupBy::Hour, datetime!(2026-12-19 22:30 UTC), datetime!(2026-12-20 01:00 UTC));
        assert_eq!(b, ["2026-12-19T22:00:00Z", "2026-12-19T23:00:00Z", "2026-12-20T00:00:00Z"]);
        // Offsets are normalized to UTC.
        let b = buckets(GroupBy::Hour, datetime!(2026-12-20 05:30 +05:30), datetime!(2026-12-20 06:30 +05:30));
        assert_eq!(b, ["2026-12-20T00:00:00Z"]);
    }

    #[test]
    fn gaps_are_zero_session_buckets() {
        let row = Group { key: "2026-12-19".into(), metrics: Metrics { sessions: 3, avg_startup_ms: Some(500.0), ..Default::default() } };
        let g = fill_gaps(GroupBy::Day, datetime!(2026-12-18 00:00 UTC), datetime!(2026-12-21 00:00 UTC), Source::Raw, vec![row.clone()]);
        assert_eq!(g.iter().map(|g| (g.key.as_str(), g.metrics.sessions)).collect::<Vec<_>>(), [("2026-12-18", 0), ("2026-12-19", 3), ("2026-12-20", 0)]);
        assert_eq!(g[1], row);
        assert_eq!((g[0].metrics.viewers, g[0].metrics.avg_startup_ms, g[0].metrics.rebuffer_ratio), (Some(0), None, None));
        let d = fill_gaps(GroupBy::Day, datetime!(2026-12-18 00:00 UTC), datetime!(2026-12-19 00:00 UTC), Source::Daily, vec![]);
        assert_eq!(d[0].metrics.viewers, None, "daily rollups carry no distinct viewers");
    }

    #[test]
    fn names_round_trip() {
        for n in GroupBy::NAMES {
            let g = GroupBy::parse(n).unwrap();
            assert_eq!(serde_json::to_value(g).unwrap(), *n);
            assert_eq!(g.in_daily(), !matches!(g, GroupBy::Os | GroupBy::Browser | GroupBy::Hour));
        }
        assert_eq!(GroupBy::parse("Device"), None);
        assert_eq!(ExportTable::parse("cmcd").map(ExportTable::name), Some("cmcd"));
        assert_eq!(ExportFormat::parse("parquet").map(ExportFormat::content_type), Some("application/vnd.apache.parquet"));
        assert_eq!(ExportFormat::parse("xlsx"), None);
    }

    #[test]
    fn groups_deserialize_flat() {
        let g: Group = serde_json::from_str(
            r#"{"key":"IN","sessions":2,"viewers":1,"avg_startup_ms":650,"p50_startup_ms":500,"p95_startup_ms":800,"watch_seconds":28,"rebuffer_seconds":1,"rebuffer_ratio":0.0344,"avg_bitrate_kbps":2000,"sessions_with_errors":1,"error_rate":0.5}"#,
        )
        .unwrap();
        assert_eq!((g.key.as_str(), g.metrics.sessions, g.metrics.p95_startup_ms, g.metrics.error_rate), ("IN", 2, Some(800.0), Some(0.5)));
        let v = serde_json::to_value(&g).unwrap();
        assert_eq!(v["key"], "IN");
        assert_eq!(v["rebuffer_ratio"], 0.0344, "metrics are flattened next to the key");
    }
}
