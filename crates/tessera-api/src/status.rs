//! Public status page and docs site (Phase 2 week 24).
//!
//! - `GET /status.json`: each component's state and the overall one. Components:
//!   the API, Postgres (D0), the job engine (revisions in flight and the oldest),
//!   D3, webhook delivery (spec: "p99 under 60 s from event") and watch folders.
//!   Aggregates only; no tenant can be identified.
//! - `GET /status`: the same as a page that refreshes itself.
//! - `GET /docs`: the API reference, rendered from `/openapi.json` with every
//!   endpoint's tested example request and response.

use std::time::Instant;

use axum::Json;
use axum::extract::State;
use axum::response::Html;
use serde_json::{Value, json};

use crate::state::AppState;

fn component(name: &str, ok: bool, degraded: bool, detail: Value) -> Value {
    json!({"name": name, "status": if !ok { "outage" } else if degraded { "degraded" } else { "operational" }, "detail": detail})
}

pub async fn status_json(State(state): State<AppState>) -> Json<Value> {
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
    if let Some(d3) = &state.config.d3 {
        let t = Instant::now();
        let ok = d3.conn.operator().list_with(&format!("{}/", tessera_connector::d3::PREFIX)).limit(1).await.is_ok()
            || d3.conn.exists(tessera_connector::d3::PREFIX).await.is_ok();
        components.push(component("d3", ok, false, json!({"latency_ms": (t.elapsed().as_secs_f64() * 10000.0).round() / 10.0})));
    }
    let overall = if components.iter().any(|c| c["status"] == "outage") {
        "outage"
    } else if components.iter().any(|c| c["status"] == "degraded") {
        "degraded"
    } else {
        "operational"
    };
    Json(json!({
        "status": overall,
        "checked_at": crate::ts(time::OffsetDateTime::now_utc()),
        "components": components,
    }))
}

pub async fn status_page() -> Html<&'static str> {
    Html(STATUS_HTML)
}

pub async fn docs_page() -> Html<&'static str> {
    Html(DOCS_HTML)
}

const STATUS_HTML: &str = r##"<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Tessera status</title>
<style>body{font:15px/1.5 system-ui,sans-serif;max-width:44em;margin:2em auto;padding:0 1em;color:#1d2330}
h1{font-size:20px}.row{display:flex;justify-content:space-between;padding:10px 0;border-bottom:1px solid #e4e7ec}
.operational{color:#12805c}.degraded{color:#b54708}.outage{color:#b42318}.muted{color:#667085;font-size:13px}</style></head>
<body><h1>Tessera status: <span id="overall">…</span></h1><div id="rows"></div><p class="muted" id="at"></p>
<script>
const names={api:'API',database:'Control database',jobs:'Processing',webhooks:'Webhook delivery',watch_folders:'Watch folders',d3:'Tier B delivery storage (D3)'};
async function load(){try{const s=await (await fetch('/status.json')).json();
document.getElementById('overall').textContent=s.status.replace('_',' ');document.getElementById('overall').className=s.status;
document.getElementById('rows').innerHTML=s.components.map(c=>`<div class="row"><span>${names[c.name]||c.name}</span><span class="${c.status}">${c.status}</span></div>`).join('');
document.getElementById('at').textContent='Checked '+s.checked_at+' · refreshes every 30 s';}catch(e){document.getElementById('overall').textContent='unreachable';document.getElementById('overall').className='outage';}}
load();setInterval(load,30000);
</script></body></html>"##;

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
<body><nav id="nav"></nav><main id="main"><p class="muted">Loading the reference…</p></main>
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
      const errors=Object.entries(op.responses||{}).filter(([s])=>s>='400').map(([s,r])=>`<code>${esc(s)}</code> ${esc(r.description)}`).join(' · ');
      const sample=op['x-codeSamples']&&op['x-codeSamples'][0];
      main+=`<h2 id="${id}"><span class="m ${m}">${m.toUpperCase()}</span> <code>${esc(path)}</code></h2><p>${esc(op.summary||'')}</p>
        ${sample?`<p class="muted">Request</p><pre>${esc(sample.source)}</pre>`:''}
        ${req&&!sample?`<pre>${esc(JSON.stringify(req,null,2))}</pre>`:''}
        ${resp?`<p class="muted">Response <span class="status">${esc(resp[0])}</span></p><pre>${esc(JSON.stringify(resp[1].content['application/json'].example,null,2))}</pre>`:''}
        ${errors?`<p class="muted">Errors: ${errors}</p>`:''}`;}}
  document.getElementById('nav').innerHTML=nav;document.getElementById('main').innerHTML=main;
});
</script></body></html>"##;
