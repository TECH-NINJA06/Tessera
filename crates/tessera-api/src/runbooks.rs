//! Incident runbooks, served with the product (Phase 3 week 35: "SLO dashboards, on-call, runbooks, status page";
//! done when "Every alert links to a runbook").

use axum::Json;
use axum::extract::Path;
use axum::response::Html;
use serde_json::{Value, json};

use crate::problem::Problem;

pub struct Runbook {
    pub id: &'static str,
    pub title: &'static str,
    /// What usually happens when it fires: `page` (now, any hour) or `ticket`
    /// (working hours).
    pub severity: &'static str,
    pub summary: &'static str,
    pub symptoms: &'static [&'static str],
    pub confirm: &'static [&'static str],
    pub act: &'static [&'static str],
    pub check: &'static [&'static str],
}

/// The alert rules, embedded so each runbook can list the alerts that link to it.
pub const ALERT_RULES: &str = include_str!("../../../deploy/grafana/rules/tessera-alerts.yml");

pub static RUNBOOKS: &[Runbook] = &[
    Runbook {
        id: "incident-process",
        title: "On-call and incident process",
        severity: "page",
        summary: "How the on-call engineer handles any page, and how incidents reach the status page.",
        symptoms: &[
            "A page from Alertmanager (receiver `oncall-pager`) or a customer report of an outage.",
        ],
        confirm: &[
            "Acknowledge the page within 5 minutes; the secondary is paged after 15 (`deploy/alertmanager/oncall.yml`).",
            "Open the alert's runbook (every alert carries `runbook_url`) and the Grafana dashboard \"Tessera SLOs\".",
            "Check `GET /status.json`: is it Tessera, or a customer's storage (the \"Customer storage\" section)?",
        ],
        act: &[
            "Customer-visible impact: declare an incident on the status page within 15 minutes: `POST /ops/incidents` with `Authorization: Bearer <TESSERA_OPS_KEY>` and `{\"title\", \"impact\": \"minor|major|critical\", \"components\": [...], \"message\"}`, or `tessera-api admin incident create`.",
            "Post an update at least every 30 minutes: `PATCH /ops/incidents/{id}` with `{\"status\": \"identified|monitoring\", \"message\"}`.",
            "A customer's storage failing is not a Tessera incident: it shows on their connection (`GET /v1/connections/{id}/health`, `GET /v1/origin-outages`); tell the customer, do not declare one.",
            "Hand over open incidents at the weekly rotation change (Monday 09:00 UTC).",
        ],
        check: &[
            "Resolve with `{\"status\": \"resolved\", \"message\"}`; the status page shows it under past incidents for 30 days.",
            "Write a post-incident review within 5 working days for any major or critical incident, and link new or changed runbooks.",
        ],
    },
    Runbook {
        id: "api-down",
        title: "API down",
        severity: "page",
        summary: "Prometheus cannot scrape an API node, or the node answers nothing.",
        symptoms: &["`up{job=\"tessera-api\"} == 0`.", "`/healthz` times out; the status page is unreachable."],
        confirm: &[
            "`curl -fsS https://<api>/healthz` and `/readyz` from outside and from the node.",
            "The process log: a panic, an exit, or \"connecting to Postgres\" errors at start.",
        ],
        act: &[
            "Restart the process. If `/readyz` fails after it starts, follow `db-down`.",
            "If one node of several is down, take it out of the load balancer first.",
            "A configuration error at start (missing `TESSERA_MASTER_KEY`, bad `TESSERA_REGIONS`) names the variable: fix it and restart.",
        ],
        check: &["`up` is 1 again and `/status.json` answers `operational`."],
    },
    Runbook {
        id: "api-latency",
        title: "API latency high",
        severity: "ticket",
        summary: "p99 latency of the control API or manifests is above its threshold.",
        symptoms: &["Dashboard \"Tessera API and edge\": p99 by class above 2 s."],
        confirm: &[
            "Is it one class? Manifests read the customer's storage when the edge has no shield: check \"Storage connectors\" for that provider's latency.",
            "Database latency in `/status.json` (`database.detail.latency_ms`).",
        ],
        act: &[
            "Customer storage slow: nothing on Tessera's side; a regional shield absorbs it (`TESSERA_SHIELDS`).",
            "Database slow: follow `db-down`; consider the read replica (`TESSERA_DATABASE_READ_URL`).",
            "CPU-bound nodes: add API nodes.",
        ],
        check: &["p99 back under 2 s for 30 minutes."],
    },
    Runbook {
        id: "db-down",
        title: "Database (D0) down or slow",
        severity: "page",
        summary: "Postgres, the control metadata (D0), is unreachable or slow.",
        symptoms: &[
            "`status.json` shows `database: outage`, or `latency_ms` above 500 (`degraded`).",
            "The API answers 5xx and `/readyz` fails.",
        ],
        confirm: &[
            "`pg_isready -h <host> -p <port>`, then the Postgres log.",
            "After an unclean stop, Postgres replays WAL before it accepts connections (\"the database system is starting up\"): normal, seconds to minutes.",
        ],
        act: &[
            "If Postgres is not running, start it.",
            "If it is recovering, wait.",
            "If it is out of disk, free space: WAL needs headroom.",
            "Never delete WAL files.",
        ],
        check: &[
            "`status.json` shows `database: operational`. The API recovers by itself and workflows resume: Temporal retries the activities that failed.",
        ],
    },
    Runbook {
        id: "job-engine-down",
        title: "Job engine (Temporal) or workers down",
        severity: "page",
        summary: "No worker is processing jobs: Temporal is down, or every worker is.",
        symptoms: &[
            "`up{job=\"tessera-worker\"} == 0`.",
            "`status.json` shows `jobs.oldest_in_flight_seconds` growing, or `jobs: degraded`; assets stay `pending` or `probing`.",
        ],
        confirm: &[
            "`temporal operator namespace list --address <host:7233>`.",
            "Worker processes: running, and their logs show \"worker starting\"?",
        ],
        act: &[
            "Restart Temporal, then the workers. Workflows resume where they stopped; every step is idempotent.",
            "A step that keeps failing appears in the asset's job timeline (`GET /v1/assets/{id}`) with its error and its `source`. Fix the cause (the connection, the source), then `POST /v1/assets/{id}/check-source` or re-register.",
        ],
        check: &["Revisions in flight drain, and new assets reach `fast_start_ready`."],
    },
    Runbook {
        id: "jobs-stuck",
        title: "Job queue stalled or backed up",
        severity: "page",
        summary: "Revisions wait too long: the oldest in flight is over 6 hours, or the queue keeps growing.",
        symptoms: &[
            "`tessera_job_queue_oldest_seconds` above 21600, or `tessera_job_queue_depth` rising for an hour.",
            "Dashboard \"Tessera jobs and encoding\": queue depth and age.",
        ],
        confirm: &[
            "Which stage? `pending`/`probing`: the source reads (customer storage, Drive quota); `encoding`: worker capacity.",
            "Paused jobs (Drive lockout, agent offline) wait by design: the asset shows `paused` with the code.",
        ],
        act: &[
            "Workers down: follow `job-engine-down`.",
            "Capacity: add workers in the region (`TESSERA_REGION`); pinned tenants' jobs only run in their regions.",
            "One tenant registering a large batch: expected; the queue drains at worker capacity. Its `encode_source_minutes` usage shows the batch.",
        ],
        check: &["Oldest age falls below an hour and depth returns to its baseline."],
    },
    Runbook {
        id: "job-failures",
        title: "Job failure rate high",
        severity: "ticket",
        summary: "More than 10% of revisions fail.",
        symptoms: &["`tessera_jobs_finished_total{result=\"failed\"}` rising against successes."],
        confirm: &[
            "Group failures by error code and `source` (`customer_storage`, `input`, `tessera`) in `GET /v1/assets/{id}`.",
            "`input` (unsupported or corrupt media) and `customer_storage` are the customer's; `tessera` is ours.",
        ],
        act: &[
            "Tessera errors: read the worker logs for the step named in the job timeline; roll back a recent deploy if it started with one.",
            "Customer storage errors: they also open customer-origin outages; see `customer-origin-errors`.",
        ],
        check: &["Failure ratio under 2% for a day."],
    },
    Runbook {
        id: "encode-slow",
        title: "Encoding slower than real time",
        severity: "ticket",
        summary: "The median encode real-time factor fell below 1: media takes longer to encode than to play.",
        symptoms: &["`tessera_encode_realtime_factor` p50 below 1 for an hour; fast-start and ladder SLOs at risk."],
        confirm: &[
            "Which stage (`fast_start`, `ladder`, `rung`)? AV1 rungs are much slower than H.264.",
            "Worker CPU saturation and `TESSERA_CHUNK_PARALLELISM`; noisy neighbours on shared hosts.",
        ],
        act: &[
            "Add workers or bigger instances; chunk encodes fan out across workers.",
            "Check that hardware encoders are still detected (`av1_encoder` in the ladder job detail).",
        ],
        check: &["p50 real-time factor above 1.5 again; `tessera_job_cost_usd` back to its baseline."],
    },
    Runbook {
        id: "drive-invalid-grant",
        title: "A Drive connection is unhealthy (invalid_grant)",
        severity: "ticket",
        summary: "A customer's Google Drive access was revoked or expired.",
        symptoms: &[
            "The `connection.unhealthy` webhook fires.",
            "`GET /v1/connections/{id}/health` shows `token.ok: false` with code `oauth.invalid_grant`, and an open `outage`.",
            "Jobs fail with `connection.invalid_grant` (`source: customer_storage`).",
        ],
        confirm: &["The user revoked access or changed their password, or the token came from an OAuth app in Testing status (7-day tokens)."],
        act: &[
            "The customer reconnects (dashboard, or `POST /v1/connections/google/authorize`).",
            "Playback is not affected: Tier B assets play from the customer's streaming bucket.",
            "Only new ingests and source checks wait.",
        ],
        check: &["The next daily token check, or a new connection, shows `ok: true`; the outage resolves."],
    },
    Runbook {
        id: "drive-quota-lockout",
        title: "Drive download lockout or quota exhausted",
        severity: "ticket",
        summary: "Google Drive refuses downloads of a file for 24 h, or the project quota ran out.",
        symptoms: &["Jobs pause with `storage.download_locked` (a 24 h hold) or `connection.quota_exhausted`; assets stay in `probing`."],
        confirm: &["`GET /v1/connections/{id}/health` → `quota` shows the buckets' spend; Grafana \"Storage connectors\" shows quota burn per budget."],
        act: &[
            "Usually nothing: paused jobs resume by themselves (quota: seconds to minutes; lockout: 24 h).",
            "Repeated lockouts on one file mean it is downloaded elsewhere too: ask the customer.",
            "A tenant that keeps exhausting the project budget: move it to a customer-owned OAuth client, which has its own quota.",
        ],
        check: &["The job resumes."],
    },
    Runbook {
        id: "webhook-backlog",
        title: "Webhook backlog",
        severity: "page",
        summary: "Events wait more than 60 s for their first delivery attempt (spec: p99 under 60 s from event).",
        symptoms: &[
            "`status.json` shows `webhooks: degraded`; `tessera_webhook_oldest_undelivered_seconds` above 60.",
        ],
        confirm: &["`pending` and `oldest_undelivered_seconds` in `status.json`; the API logs show \"webhook delivery bookkeeping failed\"."],
        act: &[
            "A single slow or failing customer endpoint only delays its own deliveries; they back off on their own schedule (5 s, 5 min, 30 min, 2 h, 5 h, then every 10 h) and do not count against the SLO.",
            "A backlog across all tenants means the dispatcher is not running: restart the API.",
        ],
        check: &[
            "`oldest_undelivered_seconds` drops below 60. Dead letters (after 72 h) are under `GET /v1/webhook-deliveries?state=failed`; customers replay them.",
        ],
    },
    Runbook {
        id: "streaming-bucket-unavailable",
        title: "A customer's streaming bucket is unavailable",
        severity: "ticket",
        summary: "Tier B (Drive) and Tier C (NAS) assets play from the customer's own streaming bucket (`streaming_connection_id`); Tessera hosts no media.",
        symptoms: &[
            "The edge answers 502 with `source: customer_storage` on that tenant's Tier B or C media; Tier A assets of other connections are not affected.",
            "An open outage on the streaming connection (`GET /v1/origin-outages`).",
        ],
        confirm: &["The provider error in the outage (`provider_error.code`, `provider_error.message`): credentials revoked, bucket deleted, provider outage."],
        act: &[
            "Tell the customer; they restore the bucket or its credentials (`PATCH /v1/connections/{id}`).",
            "If objects were lost, re-register the affected assets: their sources are read again from the drive or the agent.",
        ],
        check: &["The outage resolves and a Tier B asset plays."],
    },
    Runbook {
        id: "shield-node-down",
        title: "A shield node down",
        severity: "ticket",
        summary: "One node of a regional shield cluster is unreachable.",
        symptoms: &["Grafana \"Tessera shield\": \"Peers down\" above 0; `tessera_shield_peer_up` is 0 for one peer, or its scrape `up` is 0."],
        confirm: &["`curl http://<node>:8080/_health` from a peer."],
        act: &[
            "Nothing urgent: the others route around it. Viewers see at most one retried request (E5: 0 errors).",
            "Restart the node. It rejoins on the next health probe (every second) and starts with a cold cache.",
        ],
        check: &["\"Peers down\" is 0, and the hit ratio recovers within minutes."],
    },
    Runbook {
        id: "shield-origin-protection",
        title: "Origin protection tripping (shield)",
        severity: "ticket",
        summary: "The shield is protecting a customer's storage: budget spent, circuit open or stale responses.",
        symptoms: &["`tessera_shield_budget_exhausted_total`, `circuit_rejections_total` or `stale_served_total` rise."],
        confirm: &[
            "The customer's storage is slow, failing or rate-limited: `tessera_shield_failed_requests_total{cause=\"customer_origin\"}` rises with it.",
            "Budget refusals (`cause=\"tessera\"`) count against the segment SLO; origin failures do not.",
        ],
        act: &["Check the customer's provider status. Raise `--origin-rps` only if the customer's limits allow it."],
        check: &["`stale_served_total` stops rising, and `origin_errors_total` is flat."],
    },
    Runbook {
        id: "shield-hit-ratio",
        title: "Shield hit ratio low",
        severity: "ticket",
        summary: "Fewer than 60% of shield requests are served from cache.",
        symptoms: &["Grafana \"Tessera shield\": request hit ratio below 0.6 for 30 minutes."],
        confirm: &[
            "A node restart (cold cache) or a new popular asset explains a dip.",
            "Cache size: `tessera_shield_cache_ram_bytes`, `cache_disk_bytes` at their limits and `ram_evictions_total` high.",
        ],
        act: &["Give the nodes more RAM or disk cache, or add nodes to the ring."],
        check: &["Hit ratio back above 0.8."],
    },
    Runbook {
        id: "connector-errors",
        title: "Tessera-side storage connector errors",
        severity: "page",
        summary: "Calls to storage providers fail for reasons on Tessera's side (empty budgets, unsupported calls).",
        symptoms: &["`tessera_connector_requests_total{result=\"tessera_error\"}` above 1% of calls."],
        confirm: &[
            "Dashboard \"Storage connectors\": which provider and operation.",
            "`connection.quota_exhausted`: budgets too tight for the load (see `quota-burn`); `connection.unsupported`: a code path calls a feature the provider lacks (a bug).",
        ],
        act: &["Budgets: raise the rates in the connection's quota config if the provider allows. Bugs: roll back the deploy that started it."],
        check: &["Tessera errors under 0.1% of calls."],
    },
    Runbook {
        id: "customer-origin-errors",
        title: "Customers' storage failing",
        severity: "ticket",
        summary: "A provider's calls fail on the customer's side (permissions, provider 5xx, throttling, agent offline). Not a Tessera outage, and excluded from the SLOs.",
        symptoms: &[
            "`tessera_connector_requests_total{result=\"origin_error\"}` above 5% for a provider.",
            "`tessera_origin_outages_open` above 0; the status page's \"Customer storage\" section counts them.",
        ],
        confirm: &[
            "Many tenants on one provider: the provider has an outage (check its status page).",
            "One tenant: their credentials, bucket policy or agent. The tenant sees it in `GET /v1/origin-outages` with the provider's error.",
        ],
        act: &[
            "Provider outage: no Tessera incident; note it in the on-call log.",
            "One tenant: support contacts them with the provider error; see also `drive-invalid-grant`, `drive-quota-lockout`, `streaming-bucket-unavailable`.",
        ],
        check: &["Outages resolve by themselves when the storage answers again (or after 15 quiet minutes)."],
    },
    Runbook {
        id: "quota-burn",
        title: "Quota budgets draining",
        severity: "ticket",
        summary: "A class of quota budget is nearly empty or refusing calls.",
        symptoms: &["`tessera_quota_drawdown_ratio` above 0.9 for 15 minutes, or `tessera_quota_exhausted_total` rising."],
        confirm: &[
            "Which budget class (`gdrive.project.units`, `gdrive.user_units`, `s3.requests`...)? Burn = `rate(tessera_quota_spent_total[5m]) / tessera_quota_configured_rate`.",
            "Throttling from the provider (`tessera_quota_throttle_events_total`) halves refill rates until calls succeed again.",
        ],
        act: &[
            "Drive project budget: move heavy tenants to customer-owned OAuth clients.",
            "Per-connection budgets: expected under a burst of registrations; jobs wait and resume.",
        ],
        check: &["Drawdown under 0.5 and no exhaustion for an hour."],
    },
    Runbook {
        id: "analytics-drops",
        title: "QoE analytics rows dropped",
        severity: "ticket",
        summary: "The ClickHouse sink is dropping beacon or CMCD rows (queue full, or batches refused for 60 s).",
        symptoms: &["`tessera_analytics_rows_total{result=\"dropped\"}` rising; `tessera_analytics_failed_flushes_total` rising."],
        confirm: &["`SELECT 1` against `TESSERA_CLICKHOUSE_URL`; ClickHouse disk and memory."],
        act: &[
            "Restore ClickHouse; playback is never slowed by the sink.",
            "Dropped rows are lost: note the window, since QoE reports for it undercount.",
        ],
        check: &["Dropped stays flat; written follows accepted."],
    },
    Runbook {
        id: "status-sampler",
        title: "Status samples stale",
        severity: "ticket",
        summary: "No API node stored a status sample for 5 minutes: 30-day uptime and SLO compliance stop updating.",
        symptoms: &["`time() - tessera_status_last_sample_timestamp_seconds` above 300."],
        confirm: &["API logs: \"status sample not stored\" (usually the database)."],
        act: &["Follow `db-down` if the database is the cause; otherwise restart the API."],
        check: &["The timestamp advances every minute."],
    },
    Runbook {
        id: "free-tier-limit",
        title: "A tenant at its free-tier limit",
        severity: "ticket",
        summary: "A customer reports 402 `plan.limit_reached`.",
        symptoms: &["Registering a source (1,000 encoded minutes a month) or starting playback (100,000 delivered minutes a month) answers 402."],
        confirm: &["`GET /v1/billing` shows the plan and the month's usage."],
        act: &[
            "Expected behavior.",
            "The customer upgrades in the dashboard or waits for the next month.",
            "For a goodwill exception, set `tenants.plan` with an owner connection and record why.",
        ],
        check: &["`GET /v1/billing` shows the plan and the month's usage."],
    },
    Runbook {
        id: "stripe-webhooks",
        title: "Stripe webhooks failing",
        severity: "ticket",
        summary: "Customers paid but stay on `free`.",
        symptoms: &["The Stripe dashboard shows failed deliveries to `/stripe/webhook`."],
        confirm: &["The API logs show `billing.bad_signature` responses (400)."],
        act: &["`TESSERA_STRIPE_WEBHOOK_SECRET` must match the endpoint's signing secret in Stripe. Fix it, then resend the events from Stripe."],
        check: &["`GET /v1/billing` shows `pro` and the Stripe customer."],
    },
    Runbook {
        id: "slo-availability",
        title: "SLO: playback API and manifest availability (99.95%)",
        severity: "page",
        summary: "Tessera-caused 5xx on the API and manifests are burning the monthly error budget (0.05%). Failures of customers' storage are excluded.",
        symptoms: &["`TesseraAvailabilityBudgetBurn*`; Grafana \"Tessera SLOs\": availability error budget falling."],
        confirm: &[
            "Dashboard \"Tessera API and edge\": which class (`api`, `manifest`) and which nodes.",
            "`tessera_http_requests_total{outcome=\"tessera_error\"}` against `origin_error`: only the first counts.",
        ],
        act: &[
            "Database errors: `db-down`. A bad deploy: roll back.",
            "Shield errors on manifests (`shield.unavailable`): `shield-node-down`.",
            "Declare an incident if customers see it (`incident-process`).",
        ],
        check: &["Burn rate below 1 on the 1 h window; the 30-day budget stops falling."],
    },
    Runbook {
        id: "slo-segment-delivery",
        title: "SLO: segment delivery from shield (99.9%)",
        severity: "page",
        summary: "Shield-caused failures of segment requests are burning the budget (0.1%). Requests failed by the customer's origin are excluded.",
        symptoms: &["`TesseraSegmentDeliveryBudgetBurn*`."],
        confirm: &[
            "`tessera_shield_failed_requests_total{cause=\"tessera\"}`: budget refusals on a node; peers down (`tessera_shield_peer_up`).",
            "`cause=\"customer_origin\"` is excluded: see `customer-origin-errors`.",
        ],
        act: &["`shield-node-down` for dead peers; `shield-origin-protection` if budgets are too tight for the load."],
        check: &["Burn rate below 1 on the 1 h window."],
    },
    Runbook {
        id: "slo-fast-start",
        title: "SLO: fast-start ready within 1x media duration (p95, Tier A, up to 1 h)",
        severity: "ticket",
        summary: "More than 5% of eligible revisions take longer than their duration to reach `fast_start_ready`.",
        symptoms: &["`TesseraFastStartBudgetBurn*`; `tessera_fast_start_ratio` above 1 for more than 5% of jobs."],
        confirm: &["Queue wait (`tessera_job_queue_oldest_seconds{stage=\"pending\"}`) or encode speed (`tessera_encode_realtime_factor{stage=\"fast_start\"}`)?"],
        act: &["Queue wait: `jobs-stuck`. Encode speed: `encode-slow`."],
        check: &["Burn rate below 1 on the 6 h window."],
    },
    Runbook {
        id: "slo-full-ladder",
        title: "SLO: full ladder ready within 2x media duration (p95, Tier A, eager)",
        severity: "ticket",
        summary: "More than 5% of eligible revisions take longer than twice their duration to commit the ladder.",
        symptoms: &["`TesseraFullLadderBudgetBurn*`; `tessera_full_ladder_ratio` above 2 for more than 5% of jobs."],
        confirm: &["Ladder encode speed (`tessera_encode_realtime_factor{stage=\"ladder\"}`) and worker count; AV1 ladders take longer."],
        act: &["Add workers (`jobs-stuck`, `encode-slow`)."],
        check: &["Burn rate below 1 on the 6 h window."],
    },
    Runbook {
        id: "slo-video-startup",
        title: "SLO: video startup under 1.5 s (p75)",
        severity: "ticket",
        summary: "More than 25% of sessions take over 1.5 s to start (players' `start` beacons).",
        symptoms: &["`TesseraVideoStartupBudgetBurn*`; `tessera_video_startup_seconds` above 1.5 s at p75."],
        confirm: &[
            "The spec's SLO is for broadband with a warm CDN: check the analytics API (`GET /v1/analytics/views`) by CDN, country and device.",
            "Manifest latency (`tessera_http_request_duration_seconds{class=\"manifest\"}`) and shield hit ratio.",
        ],
        act: &["Slow manifests: `api-latency`. Cold shields: `shield-hit-ratio`. One CDN: disable it for steering (`PATCH /v1/cdns/{id}` `enabled: false`)."],
        check: &["Burn rate below 1 on the 6 h window."],
    },
    Runbook {
        id: "slo-webhook-delivery",
        title: "SLO: webhook delivery under 60 s (p99)",
        severity: "page",
        summary: "More than 1% of events wait over 60 s for their first delivery attempt.",
        symptoms: &["`TesseraWebhookBudgetBurn*`; `tessera_webhook_delivery_latency_seconds` above 60 s at p99."],
        confirm: &["`status.json` `webhooks` component; the dispatcher's logs."],
        act: &["Follow `webhook-backlog`."],
        check: &["Burn rate below 1 on the 1 h window."],
    },
];

pub fn get(id: &str) -> Option<&'static Runbook> {
    RUNBOOKS.iter().find(|r| r.id == id)
}

/// The alerts (name, severity) whose `runbook_url` ends in `/docs/runbooks/<id>`.
pub fn alerts_for(id: &str) -> Vec<(String, String)> {
    let mut out = vec![];
    let (mut alert, mut severity) = (String::new(), String::new());
    for line in ALERT_RULES.lines().map(str::trim) {
        if let Some(a) = line.strip_prefix("- alert:") {
            alert = a.trim().to_string();
            severity.clear();
        } else if let Some(s) = line.strip_prefix("severity:") {
            severity = s.trim().trim_matches('"').to_string();
        } else if let Some(u) = line.strip_prefix("runbook_url:")
            && u.trim().trim_matches('"').trim_matches('\'').ends_with(&format!("/docs/runbooks/{id}"))
        {
            out.push((alert.clone(), severity.clone()));
        }
    }
    out
}

fn esc(s: &str) -> String {
    s.replace('&', "&amp;").replace('<', "&lt;").replace('>', "&gt;").replace('"', "&quot;")
}

/// Escape, then turn `code` spans into `<code>`.
fn inline(s: &str) -> String {
    let mut out = String::new();
    for (i, part) in esc(s).split('`').enumerate() {
        if i % 2 == 1 {
            out.push_str("<code>");
            out.push_str(part);
            out.push_str("</code>");
        } else {
            out.push_str(part);
        }
    }
    out
}

const STYLE: &str = "body{font:16px/1.55 system-ui,sans-serif;max-width:46em;margin:2em auto;padding:0 1em;color:#1d2330}\
a{color:#1d4ed8}h1{font-size:24px}h2{font-size:18px;margin-top:1.6em}code{font:14px ui-monospace,Consolas,monospace;background:#f2f4f7;padding:1px 4px;border-radius:4px}\
.sev{display:inline-block;font:600 13px system-ui;padding:2px 8px;border-radius:10px;border:1px solid}.page{color:#b42318}.ticket{color:#175cd3}\
li{margin:4px 0}.muted{color:#475467}.skip{position:absolute;left:-999px}.skip:focus{left:1em;top:1em;background:#fff;padding:4px}";

fn page_shell(title: &str, body: &str) -> String {
    format!(
        "<!doctype html><html lang=\"en\"><head><meta charset=\"utf-8\"><meta name=\"viewport\" content=\"width=device-width,initial-scale=1\">\
<title>{} · Tessera runbooks</title><style>{STYLE}</style></head><body><a class=\"skip\" href=\"#main\">Skip to content</a>\
<nav aria-label=\"Breadcrumb\"><a href=\"/docs\">Docs</a> › <a href=\"/docs/runbooks\">Runbooks</a> · <a href=\"/status\">Status</a></nav>\
<main id=\"main\">{body}</main></body></html>",
        esc(title)
    )
}

fn section(title: &str, items: &[&str], ordered: bool) -> String {
    if items.is_empty() {
        return String::new();
    }
    let tag = if ordered { "ol" } else { "ul" };
    let lis: String = items.iter().map(|i| format!("<li>{}</li>", inline(i))).collect();
    format!("<h2>{}</h2><{tag}>{lis}</{tag}>", esc(title))
}

/// `GET /docs/runbooks`.
pub async fn index() -> Html<String> {
    let rows: String = RUNBOOKS
        .iter()
        .map(|r| {
            let n = alerts_for(r.id).len();
            format!(
                "<li><a href=\"/docs/runbooks/{}\">{}</a> <span class=\"sev {}\">{}</span><br><span class=\"muted\">{} · {n} alert{}</span></li>",
                r.id,
                esc(r.title),
                r.severity,
                r.severity,
                inline(r.summary),
                if n == 1 { "" } else { "s" }
            )
        })
        .collect();
    Html(page_shell(
        "Runbooks",
        &format!(
            "<h1>Incident runbooks</h1><p>Every alert links to one of these (its <code>runbook_url</code>). Each gives the symptom, how to confirm it, what to do, and how to check the fix. First look: <a href=\"/status\">the status page</a> and the Grafana dashboards in <code>deploy/grafana</code>.</p><ul>{rows}</ul>"
        ),
    ))
}

/// `GET /docs/runbooks/{id}`.
pub async fn page(Path(id): Path<String>) -> Result<Html<String>, Problem> {
    let r = get(&id).ok_or_else(|| Problem::not_found("runbook"))?;
    let alerts = alerts_for(r.id);
    let alerts = if alerts.is_empty() {
        String::new()
    } else {
        let lis: String = alerts.iter().map(|(a, s)| format!("<li><code>{}</code> ({})</li>", esc(a), esc(s))).collect();
        format!("<h2>Alerts</h2><ul>{lis}</ul>")
    };
    Ok(Html(page_shell(
        r.title,
        &format!(
            "<h1>{}</h1><p><span class=\"sev {}\">usually {}</span></p><p>{}</p>{}{}{}{}{alerts}",
            esc(r.title),
            r.severity,
            r.severity,
            inline(r.summary),
            section("Symptoms", r.symptoms, false),
            section("Confirm", r.confirm, false),
            section("Act", r.act, true),
            section("Check", r.check, false),
        ),
    )))
}

/// `GET /docs/runbooks.json`.
pub async fn index_json() -> Json<Value> {
    Json(json!({
        "data": RUNBOOKS.iter().map(|r| json!({
            "id": r.id, "title": r.title, "severity": r.severity, "summary": r.summary,
            "url": format!("/docs/runbooks/{}", r.id),
            "alerts": alerts_for(r.id).into_iter().map(|(a, _)| a).collect::<Vec<_>>(),
        })).collect::<Vec<_>>()
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ids_are_unique_slugs_and_pages_render() {
        let mut seen = std::collections::HashSet::new();
        for r in RUNBOOKS {
            assert!(seen.insert(r.id), "{} twice", r.id);
            assert!(r.id.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-'), "{}", r.id);
            assert!(["page", "ticket"].contains(&r.severity), "{}", r.id);
            assert!(!r.act.is_empty() && !r.check.is_empty(), "{}: act and check", r.id);
            for t in r.symptoms.iter().chain(r.confirm).chain(r.act).chain(r.check) {
                assert_eq!(t.matches('`').count() % 2, 0, "{}: unbalanced code span in {t:?}", r.id);
            }
        }
        assert_eq!(inline("a `<b>` c"), "a <code>&lt;b&gt;</code> c");
    }
}
