//! Viewer analytics API (Phase 3 week 26; spec: "GET /v1/analytics/views — QoE and views, filterable by asset,
//! device, country, CDN"; "13 months raw for paid plans, then aggregates. Exportable to the customer's warehouse").

use axum::Json;
use axum::body::Body;
use axum::extract::State;
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use serde::Deserialize;
use serde_json::{Value, json};
use tessera_analytics::{ExportFormat, ExportTable, GroupBy, ReportQuery, Source, ViewsFilter};
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;
use uuid::Uuid;

use crate::auth::AuthContext;
use crate::extract::ApiQuery;
use crate::janitor::analytics_error;
use crate::problem::{FieldError, Problem};
use crate::state::AppState;

/// Longest window a query covers (the daily rollup outlives raw rows).
pub const MAX_WINDOW_DAYS: i64 = 731;
/// Longest window for an hourly series (744 buckets).
pub const MAX_HOURLY_DAYS: i64 = 31;
/// Longest window one export request covers; page through longer periods.
pub const MAX_EXPORT_DAYS: i64 = 31;
pub const MAX_GROUPS: u32 = 1000;
const DEVICES: &[&str] = &["desktop", "mobile", "tablet", "tv", "other"];

fn invalid(field: &str, message: &str) -> Problem {
    Problem::invalid("analytics.invalid", vec![FieldError::new(field, message)])
}

fn unavailable(detail: &str) -> Problem {
    Problem::new(StatusCode::SERVICE_UNAVAILABLE, "analytics.unavailable", "Analytics store unavailable").detail(detail.to_string())
}

/// `[from, to)`: defaults to the `default_days` before now; at most `max_days` long.
fn window(from: &Option<String>, to: &Option<String>, default_days: i64, max_days: i64) -> Result<(OffsetDateTime, OffsetDateTime), Problem> {
    let parse = |v: &Option<String>, field: &str| -> Result<Option<OffsetDateTime>, Problem> {
        v.as_deref().map(|s| OffsetDateTime::parse(s, &Rfc3339).map_err(|_| invalid(field, "must be RFC 3339"))).transpose()
    };
    let to = parse(to, "to")?.unwrap_or_else(|| OffsetDateTime::now_utc() + time::Duration::minutes(1));
    let from = parse(from, "from")?.unwrap_or(to - time::Duration::days(default_days));
    if from >= to {
        return Err(invalid("from", "must be before to"));
    }
    if to - from > time::Duration::days(max_days) {
        return Err(invalid("to", &format!("the window is at most {max_days} days")));
    }
    Ok((from, to))
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ViewsQuery {
    pub from: Option<String>,
    pub to: Option<String>,
    pub asset_id: Option<Uuid>,
    pub device: Option<String>,
    pub country: Option<String>,
    pub cdn: Option<String>,
    pub group_by: Option<String>,
    /// auto (default), raw or daily.
    pub source: Option<String>,
    pub limit: Option<u32>,
}

struct Dims {
    device: Option<String>,
    country: Option<String>,
    cdn: Option<String>,
}

fn dims(q: &ViewsQuery) -> Result<Dims, Problem> {
    let mut errs = vec![];
    if q.device.as_deref().is_some_and(|d| !DEVICES.contains(&d)) {
        errs.push(FieldError::new("device", "desktop, mobile, tablet, tv or other"));
    }
    if q.country.as_deref().is_some_and(|c| c.len() != 2 || !c.bytes().all(|b| b.is_ascii_alphabetic())) {
        errs.push(FieldError::new("country", "an ISO 3166-1 alpha-2 code"));
    }
    if q.cdn.as_deref().is_some_and(|c| {
        c.is_empty() || c.len() > 64 || !c.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'_'))
    }) {
        errs.push(FieldError::new("cdn", "1-64 letters, digits, '.', '-' or '_'"));
    }
    if !errs.is_empty() {
        return Err(Problem::invalid("analytics.invalid", errs));
    }
    Ok(Dims { device: q.device.clone(), country: q.country.as_deref().map(str::to_ascii_uppercase), cdn: q.cdn.clone() })
}

/// `GET /v1/analytics/views?asset_id=&from=&to=&device=&country=&cdn=&group_by=&source=&limit=`:
/// viewer QoE from player beacons (default: last 7 days).
pub async fn get_views(
    State(state): State<AppState>,
    auth: AuthContext,
    ApiQuery(q): ApiQuery<ViewsQuery>,
) -> Result<Json<Value>, Problem> {
    let group_by = q
        .group_by
        .as_deref()
        .map(|g| GroupBy::parse(g).ok_or_else(|| invalid("group_by", &GroupBy::NAMES.join(", "))))
        .transpose()?;
    let max_days = if group_by == Some(GroupBy::Hour) { MAX_HOURLY_DAYS } else { MAX_WINDOW_DAYS };
    let (from, to) = window(&q.from, &q.to, 7, max_days)?;
    let d = dims(&q)?;
    let limit = q.limit.unwrap_or(100);
    if !(1..=MAX_GROUPS).contains(&limit) {
        return Err(invalid("limit", &format!("1-{MAX_GROUPS}")));
    }
    let source = match q.source.as_deref() {
        None | Some("auto") => None,
        Some("raw") => Some(Source::Raw),
        Some("daily") => Some(Source::Daily),
        Some(_) => return Err(invalid("source", "auto, raw or daily")),
    };
    let mut out = json!({
        "from": crate::ts(from), "to": crate::ts(to), "asset_id": q.asset_id,
        "device": d.device, "country": d.country, "cdn": d.cdn, "group_by": group_by,
    });
    let Some(a) = &state.config.analytics else {
        if group_by.is_some() || d.device.is_some() || d.country.is_some() || d.cdn.is_some() || source.is_some() {
            return Err(unavailable("breakdowns and filters need ClickHouse (TESSERA_CLICKHOUSE_URL); totals work without it"));
        }
        let mut tx = state.db.replica_read_tx(auth.tenant_id).await?;
        let v = tessera_db::qoe::views(&mut tx, auth.tenant_id, q.asset_id, from, to).await?;
        tx.commit().await?;
        out["source"] = json!("postgres");
        out["views"] = serde_json::to_value(v).map_err(|e| Problem::internal(e.to_string()))?;
        return Ok(Json(out));
    };
    let source = match source {
        Some(s) => s,
        None => {
            // Raw rows older than the plan's retention are gone; the rollup is not.
            let mut tx = state.db.replica_read_tx(auth.tenant_id).await?;
            let plan = tessera_db::tenants::get(&mut tx, auth.tenant_id).await?.map(|t| t.plan).unwrap_or_default();
            tx.commit().await?;
            let kept = time::Duration::days(tessera_analytics::schema::raw_retention_days(&plan).into());
            if from < OffsetDateTime::now_utc() - kept { Source::Daily } else { Source::Raw }
        }
    };
    if source == Source::Daily && group_by.is_some_and(|g| !g.in_daily()) {
        return Err(invalid("group_by", "os, browser and hour are not kept past raw retention (daily rollup: asset, device, country, cdn, day)"));
    }
    let filter = ViewsFilter { asset: q.asset_id, device: d.device, country: d.country, cdn: d.cdn, ..ViewsFilter::new(auth.tenant_id, from, to) };
    let r = a.report(&ReportQuery { filter, group_by, source, limit }).await.map_err(analytics_error)?;
    out["source"] = json!(r.source);
    out["views"] = serde_json::to_value(&r.totals).map_err(|e| Problem::internal(e.to_string()))?;
    if group_by.is_some() {
        out["groups"] = serde_json::to_value(&r.groups).map_err(|e| Problem::internal(e.to_string()))?;
        out["truncated"] = json!(r.truncated);
    }
    Ok(Json(out))
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExportQuery {
    /// sessions (default), beacons or cmcd.
    pub table: Option<String>,
    /// ndjson (default), csv or parquet.
    pub format: Option<String>,
    pub from: Option<String>,
    pub to: Option<String>,
    pub asset_id: Option<Uuid>,
}

/// `GET /v1/analytics/export?table=&format=&from=&to=&asset_id=`: the tenant's raw QoE rows for a window (default:
/// the last day; at most 31 days per request), streamed as NDJSON, CSV (with a header row) or Parquet.
pub async fn get_export(
    State(state): State<AppState>,
    auth: AuthContext,
    ApiQuery(q): ApiQuery<ExportQuery>,
) -> Result<Response, Problem> {
    let table = ExportTable::parse(q.table.as_deref().unwrap_or("sessions")).ok_or_else(|| invalid("table", "sessions, beacons or cmcd"))?;
    let format = ExportFormat::parse(q.format.as_deref().unwrap_or("ndjson")).ok_or_else(|| invalid("format", "ndjson, csv or parquet"))?;
    let (from, to) = window(&q.from, &q.to, 1, MAX_EXPORT_DAYS)?;
    let Some(a) = &state.config.analytics else {
        return Err(unavailable("exports read ClickHouse (TESSERA_CLICKHOUSE_URL)"));
    };
    let filter = ViewsFilter { asset: q.asset_id, ..ViewsFilter::new(auth.tenant_id, from, to) };
    let stream = a.export(table, format, &filter).await.map_err(analytics_error)?;
    let stamp = |t: OffsetDateTime| {
        let t = t.to_offset(time::UtcOffset::UTC);
        format!("{:04}{:02}{:02}T{:02}{:02}{:02}Z", t.year(), u8::from(t.month()), t.day(), t.hour(), t.minute(), t.second())
    };
    let name = format!("tessera-{}-{}-{}.{}", table.name(), stamp(from), stamp(to), format.extension());
    Ok((
        [
            (header::CONTENT_TYPE, format.content_type().to_string()),
            (header::CONTENT_DISPOSITION, format!("attachment; filename=\"{name}\"")),
        ],
        Body::from_stream(stream),
    )
        .into_response())
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeliveryQuery {
    pub from: Option<String>,
    pub to: Option<String>,
    pub asset_id: Option<Uuid>,
}

/// `GET /v1/analytics/delivery?from=&to=&asset_id=`: bytes players got from peers and over HTTP, per CDN (P2P share).
pub async fn get_delivery(
    State(state): State<AppState>,
    auth: AuthContext,
    ApiQuery(q): ApiQuery<DeliveryQuery>,
) -> Result<Json<Value>, Problem> {
    let (from, to) = window(&q.from, &q.to, 7, MAX_WINDOW_DAYS)?;
    let (source, rows): (&str, Vec<tessera_analytics::Delivery>) = match &state.config.analytics {
        Some(a) => {
            let filter = ViewsFilter { asset: q.asset_id, ..ViewsFilter::new(auth.tenant_id, from, to) };
            ("raw", a.delivery(&filter).await.map_err(analytics_error)?)
        }
        None => {
            let mut tx = state.db.replica_read_tx(auth.tenant_id).await?;
            let rows = tessera_db::qoe::delivery(&mut tx, auth.tenant_id, q.asset_id, from, to).await?;
            tx.commit().await?;
            let rows = rows
                .into_iter()
                .map(|r| tessera_analytics::Delivery { cdn: r.cdn, sessions: r.sessions, p2p_bytes: r.p2p_bytes as u64, http_bytes: r.http_bytes as u64, p2p_rejected: r.p2p_rejected as u64 })
                .collect();
            ("postgres", rows)
        }
    };
    let share = |p2p: u64, http: u64| if p2p + http == 0 { None } else { Some(p2p as f64 / (p2p + http) as f64) };
    let (p2p, http) = rows.iter().fold((0, 0), |(p, h), r| (p + r.p2p_bytes, h + r.http_bytes));
    let by_cdn: Vec<Value> = rows
        .iter()
        .map(|r| json!({"cdn": r.cdn, "sessions": r.sessions, "p2p_bytes": r.p2p_bytes, "http_bytes": r.http_bytes, "p2p_share": share(r.p2p_bytes, r.http_bytes), "p2p_rejected": r.p2p_rejected}))
        .collect();
    Ok(Json(json!({
        "from": crate::ts(from), "to": crate::ts(to), "asset_id": q.asset_id, "source": source,
        "totals": {"sessions": rows.iter().map(|r| r.sessions).sum::<i64>(), "p2p_bytes": p2p, "http_bytes": http, "p2p_share": share(p2p, http),
                   "p2p_rejected": rows.iter().map(|r| r.p2p_rejected).sum::<u64>()},
        "by_cdn": by_cdn,
    })))
}
