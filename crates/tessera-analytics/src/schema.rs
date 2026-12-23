//! ClickHouse schema and retention (spec: "Stored in ClickHouse; 13 months raw for paid plans, then aggregates").

use crate::client::{ClickHouse, Error};

/// Raw retention in days for a plan.
pub fn raw_retention_days(plan: &str) -> u16 {
    if plan == "free" { 90 } else { 395 }
}

/// CMCD request-log retention in days. Request logs are operational data, ~25x the
/// beacon volume, kept the same for every plan (the shield does not know plans).
pub fn cmcd_retention_days(_plan: &str) -> u16 {
    90
}

const MIGRATIONS: &[(u32, &str, &[&str])] = &[(
    1,
    "beacons, sessions, cmcd_requests, daily",
    &[
        r"CREATE TABLE IF NOT EXISTS beacons (
            tenant_id        UUID,
            asset_id         UUID,
            playback_id      String,
            session_id       String,
            viewer_id        String,
            event            LowCardinality(String),
            received_at      DateTime64(3, 'UTC'),
            startup_ms       Nullable(UInt32),
            watch_ms         UInt64,
            rebuffer_count   UInt32,
            rebuffer_ms      UInt64,
            bitrate          UInt32,
            bitrate_switches UInt32,
            rung             LowCardinality(String),
            dropped_frames   UInt32,
            error            String,
            cdn              LowCardinality(String),
            position_s       Float32,
            player           LowCardinality(String),
            format           LowCardinality(String),
            width            UInt16,
            height           UInt16,
            device           LowCardinality(String),
            os               LowCardinality(String),
            browser          LowCardinality(String),
            country          LowCardinality(String),
            region           LowCardinality(String),
            retention_days   UInt16
        ) ENGINE = MergeTree
        PARTITION BY toYYYYMM(received_at)
        ORDER BY (tenant_id, asset_id, received_at)
        TTL toDateTime(received_at) + toIntervalDay(retention_days)
        SETTINGS non_replicated_deduplication_window = 1000",
        r"CREATE TABLE IF NOT EXISTS sessions (
            tenant_id        UUID,
            asset_id         UUID,
            session_id       String,
            first_seen       SimpleAggregateFunction(min, DateTime64(3, 'UTC')),
            last_seen        SimpleAggregateFunction(max, DateTime64(3, 'UTC')),
            startup_ms       SimpleAggregateFunction(max, UInt32),
            watch_ms         SimpleAggregateFunction(max, UInt64),
            rebuffer_count   SimpleAggregateFunction(max, UInt32),
            rebuffer_ms      SimpleAggregateFunction(max, UInt64),
            bitrate_switches SimpleAggregateFunction(max, UInt32),
            dropped_frames   SimpleAggregateFunction(max, UInt32),
            bitrate_sum      SimpleAggregateFunction(sum, UInt64),
            bitrate_samples  SimpleAggregateFunction(sum, UInt64),
            errors           SimpleAggregateFunction(sum, UInt64),
            ended            SimpleAggregateFunction(max, UInt8),
            viewer_id        SimpleAggregateFunction(max, String),
            device           SimpleAggregateFunction(max, String),
            os               SimpleAggregateFunction(max, String),
            browser          SimpleAggregateFunction(max, String),
            country          SimpleAggregateFunction(max, String),
            cdn              SimpleAggregateFunction(max, String),
            player           SimpleAggregateFunction(max, String),
            format           SimpleAggregateFunction(max, String),
            region           SimpleAggregateFunction(max, String),
            retention_days   SimpleAggregateFunction(max, UInt16)
        ) ENGINE = AggregatingMergeTree
        PARTITION BY toYYYYMM(first_seen)
        ORDER BY (tenant_id, asset_id, session_id)
        TTL toDateTime(last_seen) + toIntervalDay(retention_days)",
        // Counters in beacons are running totals, so max() per session is exact
        // whatever order or how often beacons arrive.
        r"CREATE MATERIALIZED VIEW IF NOT EXISTS sessions_mv TO sessions AS
        SELECT tenant_id, asset_id, session_id,
               min(received_at) AS first_seen,
               max(received_at) AS last_seen,
               max(ifNull(startup_ms, 0)) AS startup_ms,
               max(watch_ms) AS watch_ms,
               max(rebuffer_count) AS rebuffer_count,
               max(rebuffer_ms) AS rebuffer_ms,
               max(bitrate_switches) AS bitrate_switches,
               max(dropped_frames) AS dropped_frames,
               sum(toUInt64(bitrate)) AS bitrate_sum,
               countIf(bitrate > 0) AS bitrate_samples,
               countIf(event = 'error') AS errors,
               max(toUInt8(event = 'end')) AS ended,
               max(viewer_id) AS viewer_id,
               max(toString(device)) AS device,
               max(toString(os)) AS os,
               max(toString(browser)) AS browser,
               max(toString(country)) AS country,
               max(toString(cdn)) AS cdn,
               max(toString(player)) AS player,
               max(toString(format)) AS format,
               max(toString(region)) AS region,
               max(retention_days) AS retention_days
        FROM beacons
        GROUP BY tenant_id, asset_id, session_id",
        r"CREATE TABLE IF NOT EXISTS cmcd_requests (
            tenant_id                 UUID,
            asset_id                  UUID,
            playback_id               String,
            received_at               DateTime64(3, 'UTC'),
            source                    LowCardinality(String),
            node                      LowCardinality(String),
            region                    LowCardinality(String),
            path                      String,
            status                    UInt16,
            bytes                     UInt64,
            duration_ms               UInt32,
            cache                     LowCardinality(String),
            session_id                String,
            content_id                String,
            object_type               LowCardinality(String),
            stream_format             LowCardinality(String),
            stream_type               LowCardinality(String),
            encoded_bitrate_kbps      UInt32,
            top_bitrate_kbps          UInt32,
            object_duration_ms        UInt32,
            buffer_length_ms          UInt32,
            buffer_starvation         UInt8,
            deadline_ms               UInt32,
            measured_throughput_kbps  UInt32,
            requested_throughput_kbps UInt32,
            playback_rate             Float32,
            startup                   UInt8,
            next_object               String,
            cmcd_version              UInt8,
            device                    LowCardinality(String),
            os                        LowCardinality(String),
            browser                   LowCardinality(String),
            country                   LowCardinality(String),
            retention_days            UInt16
        ) ENGINE = MergeTree
        PARTITION BY toYYYYMM(received_at)
        ORDER BY (tenant_id, asset_id, received_at)
        TTL toDateTime(received_at) + toIntervalDay(retention_days)
        SETTINGS non_replicated_deduplication_window = 1000",
        r"CREATE TABLE IF NOT EXISTS daily (
            tenant_id         UUID,
            asset_id          UUID,
            day               Date,
            device            String,
            country           String,
            cdn               String,
            views             UInt64,
            viewers           UInt64,
            watch_ms          UInt64,
            rebuffer_ms       UInt64,
            rebuffer_count    UInt64,
            errored_sessions  UInt64,
            startup_samples   UInt64,
            startup_ms_sum    UInt64,
            startup_quantiles AggregateFunction(quantilesTDigest(0.5, 0.95), UInt32),
            bitrate_sum       UInt64,
            bitrate_samples   UInt64,
            dropped_frames    UInt64,
            rolled_at         DateTime
        ) ENGINE = ReplacingMergeTree(rolled_at)
        ORDER BY (tenant_id, asset_id, day, device, country, cdn)",
    ],
),
(
    2,
    "p2p delivery bytes",
    &[
        "ALTER TABLE beacons ADD COLUMN IF NOT EXISTS p2p_bytes UInt64 DEFAULT 0",
        "ALTER TABLE beacons ADD COLUMN IF NOT EXISTS cdn_bytes UInt64 DEFAULT 0",
        "ALTER TABLE beacons ADD COLUMN IF NOT EXISTS p2p_rejected UInt32 DEFAULT 0",
        // Per session: players send running totals, so max() is exact.
        r"CREATE TABLE IF NOT EXISTS delivery (
            tenant_id      UUID,
            asset_id       UUID,
            session_id     String,
            first_seen     SimpleAggregateFunction(min, DateTime64(3, 'UTC')),
            cdn            SimpleAggregateFunction(max, String),
            p2p_bytes      SimpleAggregateFunction(max, UInt64),
            cdn_bytes      SimpleAggregateFunction(max, UInt64),
            p2p_rejected   SimpleAggregateFunction(max, UInt32),
            retention_days SimpleAggregateFunction(max, UInt16)
        ) ENGINE = AggregatingMergeTree
        PARTITION BY toYYYYMM(first_seen)
        ORDER BY (tenant_id, asset_id, session_id)
        TTL toDateTime(first_seen) + toIntervalDay(retention_days)",
        r"CREATE MATERIALIZED VIEW IF NOT EXISTS delivery_mv TO delivery AS
        SELECT tenant_id, asset_id, session_id,
               min(received_at) AS first_seen,
               max(toString(cdn)) AS cdn,
               max(p2p_bytes) AS p2p_bytes,
               max(cdn_bytes) AS cdn_bytes,
               max(p2p_rejected) AS p2p_rejected,
               max(retention_days) AS retention_days
        FROM beacons
        GROUP BY tenant_id, asset_id, session_id",
    ],
), (
    3,
    "live latency",
    &["ALTER TABLE beacons ADD COLUMN IF NOT EXISTS live_latency_ms UInt32 DEFAULT 0"],
)];

/// Create the database and apply pending migrations. Safe to run from several
/// nodes at once (every statement is idempotent).
pub async fn migrate(ch: &ClickHouse) -> Result<(), Error> {
    ch.execute_server(&format!("CREATE DATABASE IF NOT EXISTS {}", ch.database())).await?;
    ch.execute(
        "CREATE TABLE IF NOT EXISTS schema_migrations (version UInt32, name String, applied_at DateTime DEFAULT now())
         ENGINE = ReplacingMergeTree ORDER BY version",
        &[],
    )
    .await?;
    #[derive(serde::Deserialize)]
    struct V {
        v: u32,
    }
    let done = ch.query::<V>("SELECT max(version) AS v FROM schema_migrations", &[]).await?;
    let current = done.first().map(|r| r.v).unwrap_or(0);
    for (version, name, stmts) in MIGRATIONS {
        if *version <= current {
            continue;
        }
        for s in *stmts {
            ch.execute(s, &[]).await?;
        }
        ch.execute(
            "INSERT INTO schema_migrations (version, name) VALUES ({v:UInt32}, {n:String})",
            &[("v", version.to_string()), ("n", name.to_string())],
        )
        .await?;
        tracing::info!(version, name, "ClickHouse migration applied");
    }
    Ok(())
}

pub fn latest_version() -> u32 {
    MIGRATIONS.last().map(|m| m.0).unwrap_or(0)
}
