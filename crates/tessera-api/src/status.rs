//! Public status page and docs site (Phase 2 week 24; Phase 3 week 35: "SLO dashboards, on-call, runbooks, status
//! page").

use std::time::{Duration, Instant};

use axum::Json;
use axum::extract::State;
use axum::response::Html;
use serde_json::{Value, json};
use tessera_db::status as db;
use tessera_metrics::catalog::{
    COMPONENT_DEGRADED, COMPONENT_UP, HTTP_REQUESTS, INCIDENTS_OPEN, JOB_QUEUE_DEPTH, JOB_QUEUE_OLDEST, ORIGIN_OUTAGES_OPEN, STATUS_SAMPLE_TS,
    VIDEO_STARTUP, WEBHOOK_OLDEST, WEBHOOK_PENDING,
};
use time::OffsetDateTime;

use crate::state::AppState;

/// Samples are kept this long (the page shows 30 days).
pub const KEEP_DAYS: i32 = 90;
/// The SLO window (spec: "Service level objectives (v1, monthly)").
pub const WINDOW_DAYS: i64 = 30;

/// Components of the page, in order.
pub const COMPONENTS: &[(&str, &str)] = &[
    ("api", "API"),
    ("database", "Control database"),
    ("jobs", "Processing"),
    ("webhooks", "Webhook delivery"),
    ("watch_folders", "Watch folders"),
];

/// A service level objective (spec: "Service level objectives (v1, monthly)").
pub struct Slo {
    pub id: &'static str,
    pub name: &'static str,
    /// Share of good events required.
    pub objective: f64,
    pub target: &'static str,
}

pub const SLOS: &[Slo] = &[
    Slo { id: "availability", name: "Playback API and manifest availability", objective: 0.9995, target: "99.95% of requests succeed" },
    Slo { id: "segment_delivery", name: "Segment delivery (excluding customer-origin outages)", objective: 0.999, target: "99.9% of segment requests succeed" },
    Slo { id: "fast_start", name: "Fast-start ready, Tier A, files up to 1 h", objective: 0.95, target: "p95 within 1x media duration" },
    Slo { id: "full_ladder", name: "Full ladder ready, Tier A, eager", objective: 0.95, target: "p95 within 2x media duration" },
    Slo { id: "video_startup", name: "Video startup time", objective: 0.75, target: "p75 under 1.5 s" },
    Slo { id: "webhook_delivery", name: "Webhook delivery", objective: 0.99, target: "p99 under 60 s from event" },
];

fn component(name: &str, ok: bool, degraded: bool, detail: Value) -> Value {
    json!({"name": name, "status": if !ok { "outage" } else if degraded { "degraded" } else { "operational" }, "detail": detail})
}

fn worst<'a>(states: impl Iterator<Item = &'a str>) -> &'static str {
    let mut out = "operational";
    for s in states {
        match s {
            "outage" => return "outage",
            "degraded" => out = "degraded",
            _ => {}
        }
    }
    out
}

/// The components as this node sees them now.
async fn live_components(state: &AppState) -> Vec<Value> {
    let mut components = vec![component("api", true, false, json!({"version": env!("CARGO_PKG_VERSION")}))];
    let t = Instant::now();
    let db = state.db.ping().await;
    let db_ms = t.elapsed().as_secs_f64() * 1000.0;
    components.push(component("database", db.is_ok(), db_ms > 500.0, json!({"latency_ms": (db_ms * 10.0).round() / 10.0})));
    let numbers = match &db {
        Ok(_) => match state.db.pool().acquire().await {
            Ok(mut c) => tessera_db::service_status(&mut c).await.ok(),
            Err(_) => None,
        },
        Err(_) => None,
    };
    let engine = match &state.orchestrator {
        None => "none",
        Some(tessera_workflow::Orchestrator::Inline(_)) => "inline",
        Some(tessera_workflow::Orchestrator::Queue(_)) => "queue",
        #[allow(unreachable_patterns)]
        Some(_) => "temporal",
    };
    match &numbers {
        Some(n) => {
            // A job graph waiting more than 6 h has stalled (encodes run several times real time).
            let stalled = n.oldest_in_flight_seconds.is_some_and(|s| s > 6.0 * 3600.0);
            components.push(component("jobs", state.orchestrator.is_some(), stalled, json!({
                "engine": engine, "revisions_in_flight": n.revisions_in_flight, "oldest_in_flight_seconds": n.oldest_in_flight_seconds,
            })));
            let late = n.webhook_oldest_seconds.is_some_and(|s| s > 60.0);
            components.push(component("webhooks", true, late, json!({
                "pending": n.webhooks_pending, "oldest_undelivered_seconds": n.webhook_oldest_seconds,
            })));
            components.push(component("watch_folders", true, n.watch_folders_stale > 0, json!({"behind": n.watch_folders_stale})));
        }
        None => components.push(component("jobs", false, false, json!({"engine": engine}))),
    }
    components
}

/// This process's cumulative (good, total) per counter-based SLI: availability (API and manifests), segment delivery
/// (edge) and video startup (beacons). Failures of customers' storage are neither good nor counted.
fn sli_counters() -> Vec<(&'static str, f64, f64)> {
    let class_sli = |classes: &[&str]| {
        let total = tessera_metrics::sum(&HTTP_REQUESTS, |l| classes.contains(&l[0].as_str()) && l[1] != "origin_error");
        let bad = tessera_metrics::sum(&HTTP_REQUESTS, |l| classes.contains(&l[0].as_str()) && l[1] == "tessera_error");
        (total - bad, total)
    };
    let (ag, at) = class_sli(&["api", "manifest"]);
    let (sg, st) = class_sli(&["segment"]);
    let (vg, vt) = tessera_metrics::histogram_le(&VIDEO_STARTUP, 1.5, |_| true);
    vec![("availability", ag, at), ("segment_delivery", sg, st), ("video_startup", vg, vt)]
}

/// Store one sample and refresh the status gauges. Returns the components sampled.
pub async fn sample_once(state: &AppState) -> anyhow::Result<Vec<Value>> {
    let components = live_components(state).await;
    let states: Vec<(&str, &str)> = components.iter().filter_map(|c| Some((c["name"].as_str()?, c["status"].as_str()?))).collect();
    for (name, status) in &states {
        tessera_metrics::gauge(&COMPONENT_UP, &[name]).set(if *status == "outage" { 0.0 } else { 1.0 });
        tessera_metrics::gauge(&COMPONENT_DEGRADED, &[name]).set(if *status == "degraded" { 1.0 } else { 0.0 });
    }
    // SLI deltas since this node's previous sample (a restart starts from zero).
    let deltas: Vec<(&str, f64, f64)> = {
        let mut last = state.slo_last.lock().unwrap();
        sli_counters()
            .into_iter()
            .map(|(sli, g, t)| {
                let (pg, pt) = last.insert(sli, (g, t)).unwrap_or((0.0, 0.0));
                if t < pt { (sli, g, t) } else { (sli, (g - pg).max(0.0), t - pt) }
            })
            .collect()
    };
    let mut c = state.db.pool().acquire().await?;
    let stored = db::record_samples(&mut c, &state.config.node_id, &states, &deltas).await;
    if let Err(e) = stored {
        // Not stored: count these events in the next sample instead.
        let mut last = state.slo_last.lock().unwrap();
        for (sli, g, t) in &deltas {
            if let Some(v) = last.get_mut(sli) {
                v.0 -= g;
                v.1 -= t;
            }
        }
        return Err(e.into());
    }
    tessera_metrics::gauge(&STATUS_SAMPLE_TS, &[]).set(OffsetDateTime::now_utc().unix_timestamp() as f64);
    for (stage, depth, oldest) in db::job_queue(&mut c).await? {
        tessera_metrics::gauge(&JOB_QUEUE_DEPTH, &[&stage]).set(depth as f64);
        tessera_metrics::gauge(&JOB_QUEUE_OLDEST, &[&stage]).set(oldest.unwrap_or(0.0));
    }
    if let Some(w) = components.iter().find(|c| c["name"] == "webhooks") {
        tessera_metrics::gauge(&WEBHOOK_PENDING, &[]).set(w["detail"]["pending"].as_f64().unwrap_or(0.0));
        tessera_metrics::gauge(&WEBHOOK_OLDEST, &[]).set(w["detail"]["oldest_undelivered_seconds"].as_f64().unwrap_or(0.0));
    }
    db::sweep_origin(&mut c, crate::origin::QUIET.as_secs_f64()).await?;
    for (provider, open) in db::origin_summary(&mut c).await? {
        tessera_metrics::gauge(&ORIGIN_OUTAGES_OPEN, &[&provider]).set(open as f64);
    }
    let since = OffsetDateTime::now_utc() - time::Duration::days(WINDOW_DAYS);
    let open = db::list_incidents(&mut c, since).await?.iter().filter(|i| i.resolved_at.is_none()).count();
    tessera_metrics::gauge(&INCIDENTS_OPEN, &[]).set(open as f64);
    Ok(components)
}

/// Background loop: [`sample_once`] every `every`; hourly, drop old samples.
pub async fn background(state: AppState, every: Duration) {
    let mut pruned: Option<Instant> = None;
    loop {
        if let Err(e) = sample_once(&state).await {
            tracing::warn!(error = %e, "status sample not stored");
        }
        if pruned.is_none_or(|t| t.elapsed() > Duration::from_secs(3600)) {
            pruned = Some(Instant::now());
            if let Ok(mut c) = state.db.pool().acquire().await
                && let Err(e) = db::prune_samples(&mut c, KEEP_DAYS).await
            {
                tracing::warn!(error = %e, "status samples not pruned");
            }
        }
        tokio::time::sleep(every).await;
    }
}

fn round(v: f64, places: i32) -> f64 {
    let m = 10f64.powi(places);
    (v * m).round() / m
}

/// SLO compliance over the window: (good, total) per SLI from samples and D0.
pub(crate) async fn slo_report(c: &mut tessera_db::sqlx::PgConnection) -> anyhow::Result<Value> {
    let since = OffsetDateTime::now_utc() - time::Duration::days(WINDOW_DAYS);
    let mut counts: std::collections::HashMap<String, (f64, f64)> = db::slo_totals(c, since).await?.into_iter().map(|(s, g, t)| (s, (g, t))).collect();
    for (sli, g, t) in db::slo_jobs(c, since).await? {
        counts.insert(sli, (g as f64, t as f64));
    }
    let (g, t) = db::slo_webhooks(c, since).await?;
    counts.insert("webhook_delivery".into(), (g as f64, t as f64));
    let items: Vec<Value> = SLOS
        .iter()
        .map(|s| {
            let (good, total) = counts.get(s.id).copied().unwrap_or((0.0, 0.0));
            let sli = (total > 0.0).then(|| good / total);
            let budget = 1.0 - s.objective;
            let remaining = sli.map(|v| round(1.0 - (1.0 - v) / budget, 4)).unwrap_or(1.0);
            json!({
                "id": s.id, "name": s.name, "target": s.target, "objective": s.objective, "window_days": WINDOW_DAYS,
                "good": good, "total": total, "sli": sli.map(|v| round(v, 6)),
                "met": sli.is_none_or(|v| v >= s.objective),
                "error_budget_remaining": remaining,
                "runbook": format!("/docs/runbooks/slo-{}", s.id.replace('_', "-")),
            })
        })
        .collect();
    let all_met = items.iter().all(|i| i["met"] == true);
    Ok(json!({"window_days": WINDOW_DAYS, "all_met": all_met, "objectives": items}))
}

/// 30-day uptime per component: `uptime` = share of samples not in outage.
async fn uptime_report(c: &mut tessera_db::sqlx::PgConnection) -> anyhow::Result<std::collections::HashMap<String, Value>> {
    let rows = db::uptime_by_day(c, WINDOW_DAYS as i32).await?;
    let mut out = std::collections::HashMap::new();
    for (name, _) in COMPONENTS {
        let mine: Vec<_> = rows.iter().filter(|r| r.component == *name).collect();
        let samples: i64 = mine.iter().map(|r| r.samples).sum();
        let outage: i64 = mine.iter().map(|r| r.outage).sum();
        let days: Vec<Value> = mine
            .iter()
            .map(|r| {
                let status = if r.outage > 0 { "outage" } else if r.degraded > 0 { "degraded" } else { "operational" };
                json!({"date": r.day.to_string(), "uptime": round(1.0 - r.outage as f64 / r.samples.max(1) as f64, 6), "status": status})
            })
            .collect();
        out.insert(
            name.to_string(),
            json!({"uptime_30d": (samples > 0).then(|| round(1.0 - outage as f64 / samples as f64, 6)), "samples_30d": samples, "days": days}),
        );
    }
    Ok(out)
}

fn incident_view(i: &db::IncidentRow, updates: &[db::IncidentUpdateRow]) -> Value {
    json!({
        "id": i.id, "title": i.title, "impact": i.impact, "status": i.status, "components": i.components,
        "started_at": crate::ts(i.started_at), "resolved_at": i.resolved_at.map(crate::ts), "updated_at": crate::ts(i.updated_at),
        "updates": updates.iter().filter(|u| u.incident_id == i.id).rev().map(|u| json!({
            "status": u.status, "message": u.message, "at": crate::ts(u.created_at),
        })).collect::<Vec<_>>(),
    })
}

/// Active and recent incidents (newest first, updates newest first).
pub async fn incidents_report(c: &mut tessera_db::sqlx::PgConnection) -> anyhow::Result<(Vec<Value>, Vec<Value>)> {
    let since = OffsetDateTime::now_utc() - time::Duration::days(WINDOW_DAYS);
    let rows = db::list_incidents(c, since).await?;
    let ids: Vec<_> = rows.iter().map(|i| i.id).collect();
    let updates = db::incident_updates(c, &ids).await?;
    let (active, past): (Vec<_>, Vec<_>) = rows.iter().partition(|i| i.resolved_at.is_none());
    Ok((active.iter().map(|i| incident_view(i, &updates)).collect(), past.iter().map(|i| incident_view(i, &updates)).collect()))
}

/// Everything the page shows.
pub async fn snapshot(state: &AppState) -> Value {
    let mut components = live_components(state).await;
    let history = async {
        let mut c = state.db.pool().acquire().await?;
        let uptime = uptime_report(&mut c).await?;
        let slo = slo_report(&mut c).await?;
        let incidents = incidents_report(&mut c).await?;
        let origin = db::origin_summary(&mut c).await?;
        anyhow::Ok((uptime, slo, incidents, origin))
    }
    .await;
    let (slo, active, past, origin) = match history {
        Ok((uptime, slo, (active, past), origin)) => {
            for c in components.iter_mut() {
                if let Some(u) = c["name"].as_str().and_then(|n| uptime.get(n)) {
                    c["uptime_30d"] = u["uptime_30d"].clone();
                    c["days"] = u["days"].clone();
                }
            }
            (slo, active, past, Some(origin))
        }
        Err(e) => {
            tracing::debug!(error = %e, "status history unavailable");
            (Value::Null, vec![], vec![], None)
        }
    };
    let mut overall = worst(components.iter().filter_map(|c| c["status"].as_str()));
    // An operator's incident outranks what this node sees.
    for i in &active {
        let level = match i["impact"].as_str() {
            Some("critical") => "outage",
            Some("major" | "minor") => "degraded",
            _ => "operational",
        };
        overall = worst([overall, level].into_iter());
    }
    let open: i64 = origin.as_ref().map(|o| o.iter().map(|(_, n)| n).sum()).unwrap_or(0);
    json!({
        "status": overall,
        "checked_at": crate::ts(OffsetDateTime::now_utc()),
        "components": components,
        "incidents": {"active": active, "recent": past},
        "slo": slo,
        "customer_origin": {
            "note": "Failures of customers' own storage are reported separately and do not count against Tessera's SLOs. Each customer sees theirs, with the provider's error, in the dashboard and GET /v1/origin-outages.",
            "open_outages": open,
            "by_provider": origin.map(|o| o.into_iter().map(|(p, n)| json!({"provider": p, "open": n})).collect::<Vec<_>>()).unwrap_or_default(),
        },
    })
}

pub async fn status_json(State(state): State<AppState>) -> Json<Value> {
    Json(snapshot(&state).await)
}

fn esc(s: &str) -> String {
    s.replace('&', "&amp;").replace('<', "&lt;").replace('>', "&gt;").replace('"', "&quot;").replace('\'', "&#39;")
}

fn label(status: &str) -> &'static str {
    match status {
        "operational" => "Operational",
        "degraded" => "Degraded",
        "outage" => "Outage",
        _ => "Unknown",
    }
}

fn pct(v: &Value, places: usize) -> String {
    v.as_f64().map(|x| format!("{:.*}%", places, x * 100.0)).unwrap_or_else(|| "no data".into())
}

/// A row of daily bars (inline SVG): each day's worst status, with a text equivalent.
fn day_bars(days: &[Value]) -> String {
    if days.is_empty() {
        return "<span class=\"muted\">No samples yet</span>".into();
    }
    let bad = days.iter().filter(|d| d["status"] != "operational").count();
    let rects: String = days
        .iter()
        .enumerate()
        .map(|(i, d)| {
            let s = d["status"].as_str().unwrap_or("operational");
            format!(
                "<rect x=\"{}\" y=\"0\" width=\"6\" height=\"24\" rx=\"1\" class=\"b-{s}\"><title>{}: {} ({} up)</title></rect>",
                i * 8,
                esc(d["date"].as_str().unwrap_or("")),
                label(s),
                pct(&d["uptime"], 2)
            )
        })
        .collect();
    format!(
        "<svg width=\"{}\" height=\"24\" role=\"img\" aria-label=\"{} days sampled, {bad} with degradation or outage\">{rects}</svg>",
        days.len() * 8,
        days.len()
    )
}

fn incident_html(i: &Value) -> String {
    let updates: String = i["updates"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|u| {
            format!(
                "<li><strong>{}</strong> <time datetime=\"{at}\">{at}</time><br>{}</li>",
                esc(u["status"].as_str().unwrap_or("")),
                esc(u["message"].as_str().unwrap_or("")),
                at = esc(u["at"].as_str().unwrap_or(""))
            )
        })
        .collect();
    let comps = i["components"].as_array().map(|c| c.iter().filter_map(Value::as_str).map(esc).collect::<Vec<_>>().join(", ")).unwrap_or_default();
    format!(
        "<article class=\"incident\"><h3>{}</h3><p>Impact: <strong>{}</strong> · Status: <strong>{}</strong>{}</p><ol class=\"updates\" reversed>{updates}</ol></article>",
        esc(i["title"].as_str().unwrap_or("")),
        esc(i["impact"].as_str().unwrap_or("")),
        esc(i["status"].as_str().unwrap_or("")),
        if comps.is_empty() { String::new() } else { format!(" · Affects: {comps}") }
    )
}

/// The page, rendered from [`snapshot`].
pub fn render(s: &Value) -> String {
    let overall = s["status"].as_str().unwrap_or("outage");
    let names: std::collections::HashMap<&str, &str> = COMPONENTS.iter().copied().collect();
    let rows: String = s["components"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|c| {
            let name = c["name"].as_str().unwrap_or("");
            let st = c["status"].as_str().unwrap_or("outage");
            let days: Vec<Value> = c["days"].as_array().cloned().unwrap_or_default();
            format!(
                "<tr><th scope=\"row\">{}</th><td><span class=\"dot {st}\" aria-hidden=\"true\"></span>{}</td><td>{}</td><td>{}</td></tr>",
                esc(names.get(name).copied().unwrap_or(name)),
                label(st),
                pct(&c["uptime_30d"], 3),
                day_bars(&days)
            )
        })
        .collect();
    let active: Vec<Value> = s["incidents"]["active"].as_array().cloned().unwrap_or_default();
    let past: Vec<Value> = s["incidents"]["recent"].as_array().cloned().unwrap_or_default();
    let active_html = if active.is_empty() {
        String::new()
    } else {
        format!("<section aria-labelledby=\"active-h\"><h2 id=\"active-h\">Active incidents</h2>{}</section>", active.iter().map(incident_html).collect::<String>())
    };
    let slo_rows: String = s["slo"]["objectives"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|o| {
            let met = o["met"] == true;
            let measured = if o["total"].as_f64().unwrap_or(0.0) > 0.0 { pct(&o["sli"], 3) } else { "no events".into() };
            format!(
                "<tr><th scope=\"row\">{}</th><td>{}</td><td>{measured}</td><td class=\"{}\">{}</td><td>{}</td></tr>",
                esc(o["name"].as_str().unwrap_or("")),
                esc(o["target"].as_str().unwrap_or("")),
                if met { "operational" } else { "outage" },
                if met { "Met" } else { "Not met" },
                pct(&o["error_budget_remaining"], 1)
            )
        })
        .collect();
    let slo_html = if slo_rows.is_empty() {
        "<p class=\"muted\">SLO history is unavailable right now.</p>".to_string()
    } else {
        format!(
            "<table><caption>Service level objectives, last {} days{}</caption><thead><tr><th scope=\"col\">Objective</th><th scope=\"col\">Target</th><th scope=\"col\">Measured</th><th scope=\"col\">Status</th><th scope=\"col\">Error budget left</th></tr></thead><tbody>{slo_rows}</tbody></table>",
            WINDOW_DAYS,
            if s["slo"]["all_met"] == true { ": all met" } else { "" }
        )
    };
    let co = &s["customer_origin"];
    let providers: String = co["by_provider"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|p| format!("<li>{}: {} connection{}</li>", esc(p["provider"].as_str().unwrap_or("")), p["open"], if p["open"] == 1 { "" } else { "s" }))
        .collect();
    let origin_html = format!(
        "<section aria-labelledby=\"origin-h\"><h2 id=\"origin-h\">Customer storage</h2><p>{}</p><p>Open now: <strong>{}</strong> customer storage connection{} reporting errors.</p>{}</section>",
        esc(co["note"].as_str().unwrap_or("")),
        co["open_outages"],
        if co["open_outages"] == 1 { "" } else { "s" },
        if providers.is_empty() { String::new() } else { format!("<ul>{providers}</ul>") }
    );
    let past_html = if past.is_empty() {
        format!("<p class=\"muted\">No incidents in the last {WINDOW_DAYS} days.</p>")
    } else {
        past.iter().map(incident_html).collect()
    };
    format!(
        r##"<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Tessera status: {overall_label}</title>
<style>body{{font:16px/1.5 system-ui,sans-serif;max-width:56em;margin:2em auto;padding:0 1em;color:#1d2330}}
h1{{font-size:24px}}h2{{font-size:19px;margin-top:2em}}h3{{font-size:16px;margin-bottom:.2em}}a{{color:#1d4ed8}}
table{{border-collapse:collapse;width:100%}}caption{{text-align:left;font-weight:600;padding:6px 0}}th,td{{text-align:left;padding:8px 6px;border-bottom:1px solid #d0d5dd;vertical-align:middle}}
thead th{{font-size:14px;color:#344054}}.operational{{color:#067647}}.degraded{{color:#93370d}}.outage{{color:#b42318}}
.banner{{padding:12px 16px;border-radius:8px;border:2px solid;font-weight:600}}.banner.operational{{background:#ecfdf3}}.banner.degraded{{background:#fffaeb}}.banner.outage{{background:#fef3f2}}
.dot{{display:inline-block;width:10px;height:10px;border-radius:50%;margin-right:6px;background:currentColor}}
.b-operational{{fill:#12b76a}}.b-degraded{{fill:#f79009}}.b-outage{{fill:#d92d20}}.muted{{color:#475467}}.incident{{border-left:4px solid #d0d5dd;padding-left:12px;margin:12px 0}}
.skip{{position:absolute;left:-999px}}.skip:focus{{left:1em;top:1em;background:#fff;padding:4px}}</style></head>
<body><a class="skip" href="#main">Skip to content</a><main id="main">
<h1>Tessera status</h1>
<p class="banner {overall}" role="status">{overall_text}</p>
{active_html}
<section aria-labelledby="comp-h"><h2 id="comp-h">Components</h2>
<table><caption class="muted">Now, and over the last {WINDOW_DAYS} days (one bar per day)</caption><thead><tr><th scope="col">Component</th><th scope="col">Now</th><th scope="col">Uptime</th><th scope="col">History</th></tr></thead><tbody>{rows}</tbody></table></section>
<section aria-labelledby="slo-h"><h2 id="slo-h">Objectives</h2>{slo_html}</section>
{origin_html}
<section aria-labelledby="past-h"><h2 id="past-h">Past incidents</h2>{past_html}</section>
</main><footer><p class="muted">Checked <time datetime="{at}">{at}</time>. Reload for the latest. Data: <a href="/status.json">status.json</a> · <a href="/docs/runbooks">Runbooks</a> · <a href="/docs">API reference</a></p></footer></body></html>"##,
        overall_label = label(overall),
        overall_text = match overall {
            "operational" => "All systems operational",
            "degraded" => "Some systems degraded",
            _ => "Service outage",
        },
        at = esc(s["checked_at"].as_str().unwrap_or("")),
    )
}

pub async fn status_page(State(state): State<AppState>) -> Html<String> {
    Html(render(&snapshot(&state).await))
}

pub async fn docs_page() -> Html<&'static str> {
    Html(DOCS_HTML)
}

const DOCS_HTML: &str = r##"<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Tessera API reference</title>
<style>body{margin:0;font:15px/1.55 system-ui,sans-serif;color:#1d2330;display:grid;grid-template-columns:260px 1fr}
nav{position:sticky;top:0;height:100vh;overflow:auto;border-right:1px solid #e4e7ec;padding:16px;background:#f8f9fb;font-size:13px}
nav a{display:block;color:#1d2330;text-decoration:none;padding:2px 0}nav h3{font-size:12px;text-transform:uppercase;color:#667085;margin:14px 0 4px}
main{padding:24px 32px;max-width:980px}h1{font-size:22px}h2{font-size:17px;margin-top:36px;border-top:1px solid #e4e7ec;padding-top:18px}
.m{display:inline-block;min-width:58px;font:600 12px ui-monospace,monospace;padding:2px 6px;border-radius:4px;color:#fff;text-align:center}
.get{background:#12805c}.post{background:#3559e0}.patch{background:#b54708}.delete{background:#b42318}
code,pre{font:12.5px ui-monospace,Consolas,monospace}pre{background:#0f172a;color:#e2e8f0;padding:12px;border-radius:6px;overflow:auto}
.muted{color:#667085}.status{font:600 12px ui-monospace,monospace}@media(max-width:800px){body{grid-template-columns:1fr}nav{position:static;height:auto}}</style></head>
<body><nav id="nav"></nav><main id="main"><p class="muted">Loading the referenceâ€¦</p></main>
<script>
const esc=s=>String(s??'').replace(/[&<>"]/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]));
fetch('/openapi.json').then(r=>r.json()).then(doc=>{
  const byTag={};
  for(const [path,ops] of Object.entries(doc.paths))for(const [m,op] of Object.entries(ops)){if(!['get','post','patch','delete'].includes(m))continue;
    const tag=(op.tags&&op.tags[0])||'other';(byTag[tag]=byTag[tag]||[]).push({path,m,op});}
  let nav='',main=`<h1>${esc(doc.info.title)} <span class="muted">${esc(doc.info.version)}</span></h1><p>${esc(doc.info.description)}</p>
    <p>Authenticate with <code>Authorization: Bearer &lt;api key&gt;</code>. Every example below runs in CI against a live API (<code>every_endpoint_has_a_tested_example</code>).</p>`;
  for(const [tag,ops] of Object.entries(byTag)){nav+=`<h3>${esc(tag)}</h3>`;
    for(const {path,m,op} of ops){const id=(m+path).replace(/[^a-z0-9]+/gi,'-');
      nav+=`<a href="#${id}"><span class="m ${m}">${m.toUpperCase()}</span> ${esc(path.replace('/v1',''))}</a>`;
      const req=op.requestBody&&op.requestBody.content&&op.requestBody.content['application/json']&&op.requestBody.content['application/json'].example;
      const resp=Object.entries(op.responses||{}).find(([,r])=>r.content&&r.content['application/json']&&r.content['application/json'].example!==undefined);
      const errors=Object.entries(op.responses||{}).filter(([s])=>s>='400').map(([s,r])=>`<code>${esc(s)}</code> ${esc(r.description)}`).join(' Â· ');
      const sample=op['x-codeSamples']&&op['x-codeSamples'][0];
      main+=`<h2 id="${id}"><span class="m ${m}">${m.toUpperCase()}</span> <code>${esc(path)}</code></h2><p>${esc(op.summary||'')}</p>
        ${sample?`<p class="muted">Request</p><pre>${esc(sample.source)}</pre>`:''}
        ${req&&!sample?`<pre>${esc(JSON.stringify(req,null,2))}</pre>`:''}
        ${resp?`<p class="muted">Response <span class="status">${esc(resp[0])}</span></p><pre>${esc(JSON.stringify(resp[1].content['application/json'].example,null,2))}</pre>`:''}
        ${errors?`<p class="muted">Errors: ${errors}</p>`:''}`;}}
  document.getElementById('nav').innerHTML=nav;document.getElementById('main').innerHTML=main;
});
</script></body></html>"##;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn page_escapes_and_labels() {
        let s = json!({
            "status": "degraded", "checked_at": "2026-12-22T00:00:00Z",
            "components": [{"name": "api", "status": "operational", "uptime_30d": 0.9999, "days": [{"date": "2026-12-21", "uptime": 1.0, "status": "operational"}, {"date": "2026-12-22", "uptime": 0.9, "status": "outage"}]}],
            "incidents": {"active": [{"title": "<script>x</script>", "impact": "major", "status": "investigating", "components": ["api"], "updates": [{"status": "investigating", "message": "Looking", "at": "2026-12-22T00:00:00Z"}]}], "recent": []},
            "slo": {"all_met": false, "objectives": [{"name": "Webhook delivery", "target": "p99 under 60 s from event", "total": 10.0, "sli": 0.9, "met": false, "error_budget_remaining": -9.0}]},
            "customer_origin": {"note": "n", "open_outages": 2, "by_provider": [{"provider": "s3", "open": 2}]},
        });
        let html = render(&s);
        assert!(!html.contains("<script>x") && html.contains("&lt;script&gt;x"));
        assert!(html.contains("role=\"status\"") && html.contains("Some systems degraded"));
        assert!(html.contains("aria-label=\"2 days sampled, 1 with degradation or outage\""));
        assert!(html.contains("Not met") && html.contains("s3: 2 connections"));
        assert!(html.contains("<th scope=\"row\">API</th>") && html.contains("99.990%"));
    }
}
