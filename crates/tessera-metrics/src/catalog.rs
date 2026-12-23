//! Every metric family Tessera's API, edge and workers export. The shield's own `tessera_shield_*` families are
//! written by its node (`tessera-shield`).

use crate::{Family, Kind};

/// Request latency (seconds).
pub const LATENCY_BUCKETS: &[f64] = &[0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0];
/// Time to ready over media duration. `1` and `2` are the fast-start and full-ladder SLO bounds.
pub const RATIO_BUCKETS: &[f64] = &[0.1, 0.25, 0.5, 0.75, 1.0, 1.5, 2.0, 3.0, 5.0, 10.0, 30.0];
/// Encode speed: media seconds per wall-clock second.
pub const RTF_BUCKETS: &[f64] = &[0.25, 0.5, 1.0, 1.5, 2.0, 3.0, 5.0, 10.0, 20.0, 50.0];
/// Estimated cost of one job, USD.
pub const COST_BUCKETS: &[f64] = &[0.0001, 0.0005, 0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1.0, 5.0];
/// Webhook delivery latency (seconds). `60` is the SLO bound.
pub const WEBHOOK_BUCKETS: &[f64] = &[0.5, 1.0, 2.0, 5.0, 10.0, 20.0, 30.0, 60.0, 120.0, 300.0, 900.0, 3600.0];
/// Video startup (seconds). `1.5` is the SLO bound.
pub const STARTUP_BUCKETS: &[f64] = &[0.25, 0.5, 0.75, 1.0, 1.5, 2.0, 3.0, 5.0, 10.0];

const fn counter(name: &'static str, help: &'static str, labels: &'static [&'static str]) -> Family {
    Family { name, help, kind: Kind::Counter, labels, buckets: &[] }
}

const fn gauge(name: &'static str, help: &'static str, labels: &'static [&'static str]) -> Family {
    Family { name, help, kind: Kind::Gauge, labels, buckets: &[] }
}

const fn histogram(name: &'static str, help: &'static str, labels: &'static [&'static str], buckets: &'static [f64]) -> Family {
    Family { name, help, kind: Kind::Histogram, labels, buckets }
}

// HTTP (API and playback edge).
pub static HTTP_REQUESTS: Family = counter("tessera_http_requests_total", "HTTP requests by route class and outcome.", &["class", "outcome"]);
pub static HTTP_DURATION: Family = histogram("tessera_http_request_duration_seconds", "HTTP request latency by route class.", &["class"], LATENCY_BUCKETS);

// Storage connectors.
pub static CONNECTOR_REQUESTS: Family = counter(
    "tessera_connector_requests_total",
    "Provider calls by provider, operation and result (origin_error: the customer's storage failed; tessera_error: Tessera did).",
    &["provider", "op", "result"],
);
pub static CONNECTOR_DURATION: Family = histogram(
    "tessera_connector_request_duration_seconds",
    "Provider call latency, retries included.",
    &["provider", "op"],
    LATENCY_BUCKETS,
);

// Quota budgets.
pub static QUOTA_SPENT: Family = counter("tessera_quota_spent_total", "Units spent from quota budgets.", &["budget", "meter"]);
pub static QUOTA_THROTTLED: Family = counter("tessera_quota_throttle_events_total", "Provider throttling signals (429, rateLimitExceeded) per budget.", &["budget"]);
pub static QUOTA_EXHAUSTED: Family = counter("tessera_quota_exhausted_total", "Calls refused because a budget stayed empty past the wait.", &["budget"]);
pub static QUOTA_RATE: Family = gauge("tessera_quota_configured_rate", "Configured refill rate of live budgets, units per second (burn = rate of spent / this).", &["budget", "meter"]);
pub static QUOTA_DRAWDOWN: Family = gauge("tessera_quota_drawdown_ratio", "Emptiest live budget of the class: 0 full, 1 empty.", &["budget"]);

// Jobs and encoding.
pub static JOB_QUEUE_DEPTH: Family = gauge("tessera_job_queue_depth", "Revisions (and rung jobs) waiting or running, by stage.", &["stage"]);
pub static JOB_QUEUE_OLDEST: Family = gauge("tessera_job_queue_oldest_seconds", "Age of the oldest revision (or rung job) in the stage.", &["stage"]);
pub static JOBS_FINISHED: Family = counter("tessera_jobs_finished_total", "Job stages finished, by result (ok, failed).", &["stage", "result"]);
pub static FAST_START_RATIO: Family = histogram(
    "tessera_fast_start_ratio",
    "Registration to fast-start ready, over media duration (SLO: p95 <= 1, Tier A, files up to 1 h).",
    &["tier", "eligible"],
    RATIO_BUCKETS,
);
pub static FULL_LADDER_RATIO: Family = histogram(
    "tessera_full_ladder_ratio",
    "Registration to full ladder committed, over media duration (SLO: p95 <= 2, Tier A, eager).",
    &["tier", "eligible"],
    RATIO_BUCKETS,
);
pub static ENCODE_RTF: Family = histogram("tessera_encode_realtime_factor", "Encode real-time factor: media seconds per wall-clock second.", &["stage"], RTF_BUCKETS);
pub static ENCODE_MINUTES: Family = counter("tessera_encode_minutes_total", "Wall-clock encode minutes.", &["stage"]);
pub static JOB_COST: Family = histogram("tessera_job_cost_usd", "Estimated compute cost of a job stage from its encode minutes (TESSERA_ENCODE_COST_PER_MINUTE_USD).", &["stage"], COST_BUCKETS);

// Webhooks.
pub static WEBHOOK_LATENCY: Family = histogram(
    "tessera_webhook_delivery_latency_seconds",
    "Event to first delivery attempt (SLO: p99 under 60 s).",
    &[],
    WEBHOOK_BUCKETS,
);
pub static WEBHOOK_ATTEMPTS: Family = counter("tessera_webhook_attempts_total", "Delivery attempts by result (delivered, retry, dead_letter).", &["result"]);
pub static WEBHOOK_PENDING: Family = gauge("tessera_webhook_pending", "Deliveries not yet made.", &[]);
pub static WEBHOOK_OLDEST: Family = gauge("tessera_webhook_oldest_undelivered_seconds", "Age of the oldest event with no delivery attempt.", &[]);

// Viewer QoE (from beacons).
pub static VIDEO_STARTUP: Family = histogram("tessera_video_startup_seconds", "Player-reported startup time, once per session (SLO: p75 under 1.5 s).", &[], STARTUP_BUCKETS);

// Analytics sink.
pub static ANALYTICS_ROWS: Family = counter("tessera_analytics_rows_total", "QoE rows by table and result (accepted, written, dropped).", &["table", "result"]);
pub static ANALYTICS_FAILED_FLUSHES: Family = counter("tessera_analytics_failed_flushes_total", "Batches ClickHouse refused (retried, then dropped).", &["table"]);

// Status.
pub static COMPONENT_UP: Family = gauge("tessera_component_up", "Status page component: 1 operational or degraded, 0 outage.", &["component"]);
pub static COMPONENT_DEGRADED: Family = gauge("tessera_component_degraded", "Status page component degraded (1) or not (0).", &["component"]);
pub static STATUS_SAMPLE_TS: Family = gauge("tessera_status_last_sample_timestamp_seconds", "When this node last stored a status sample (Unix time).", &[]);
pub static INCIDENTS_OPEN: Family = gauge("tessera_status_incidents_open", "Tessera incidents not yet resolved.", &[]);
pub static ORIGIN_OUTAGES_OPEN: Family = gauge("tessera_origin_outages_open", "Customer storage connections with an open outage, by provider (not Tessera outages).", &["provider"]);
pub static BUILD_INFO: Family = gauge("tessera_build_info", "Always 1; the service and version.", &["service", "version"]);

// P2P tracker (relay fleet).
pub static P2P_CONNECTIONS: Family = gauge("tessera_p2p_tracker_connections", "Open tracker WebSocket connections.", &[]);
pub static P2P_PEERS: Family = gauge("tessera_p2p_tracker_peers", "Peers announced in a swarm.", &[]);
pub static P2P_SWARMS: Family = gauge("tessera_p2p_tracker_swarms", "Swarms (tenant, revision, rung, epoch) with at least one peer.", &[]);
pub static P2P_ANNOUNCES: Family = counter("tessera_p2p_tracker_announces_total", "Tracker messages by result (ok, refused).", &["result"]);
pub static P2P_REFUSED: Family = counter("tessera_p2p_tracker_refused_total", "Refused connections and announces by reason.", &["reason"]);
pub static P2P_RELAYED: Family = counter("tessera_p2p_tracker_relayed_total", "Signaling messages relayed between peers, by kind (offer, answer).", &["kind"]);

/// Exported in this order.
pub static CATALOG: &[&Family] = &[
    &HTTP_REQUESTS,
    &HTTP_DURATION,
    &CONNECTOR_REQUESTS,
    &CONNECTOR_DURATION,
    &QUOTA_SPENT,
    &QUOTA_THROTTLED,
    &QUOTA_EXHAUSTED,
    &QUOTA_RATE,
    &QUOTA_DRAWDOWN,
    &JOB_QUEUE_DEPTH,
    &JOB_QUEUE_OLDEST,
    &JOBS_FINISHED,
    &FAST_START_RATIO,
    &FULL_LADDER_RATIO,
    &ENCODE_RTF,
    &ENCODE_MINUTES,
    &JOB_COST,
    &WEBHOOK_LATENCY,
    &WEBHOOK_ATTEMPTS,
    &WEBHOOK_PENDING,
    &WEBHOOK_OLDEST,
    &VIDEO_STARTUP,
    &ANALYTICS_ROWS,
    &ANALYTICS_FAILED_FLUSHES,
    &COMPONENT_UP,
    &COMPONENT_DEGRADED,
    &STATUS_SAMPLE_TS,
    &INCIDENTS_OPEN,
    &ORIGIN_OUTAGES_OPEN,
    &BUILD_INFO,
    &P2P_CONNECTIONS,
    &P2P_PEERS,
    &P2P_SWARMS,
    &P2P_ANNOUNCES,
    &P2P_REFUSED,
    &P2P_RELAYED,
];
