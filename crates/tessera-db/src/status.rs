//! Status page data (Phase 3 week 35): health samples and SLI samples, Tessera's
//! incidents, and customer-origin outages (tenant-owned, row-level security).

use sqlx::{FromRow, PgConnection};
use time::OffsetDateTime;
use uuid::Uuid;

pub const INCIDENT_STATUSES: &[&str] = &["investigating", "identified", "monitoring", "resolved"];
pub const INCIDENT_IMPACTS: &[&str] = &["none", "minor", "major", "critical"];

/// Store one sample: each component's status and each SLI's (good, total) since
/// the node's previous sample.
pub async fn record_samples(
    conn: &mut PgConnection,
    node: &str,
    components: &[(&str, &str)],
    slis: &[(&str, f64, f64)],
) -> Result<(), sqlx::Error> {
    let (names, states): (Vec<&str>, Vec<&str>) = components.iter().copied().unzip();
    sqlx::query(
        "INSERT INTO status_samples (sampled_at, node, component, status)
         SELECT date_trunc('second', now()), $1, c, s FROM unnest($2::text[], $3::text[]) AS t(c, s)
         ON CONFLICT DO NOTHING",
    )
    .bind(node)
    .bind(&names)
    .bind(&states)
    .execute(&mut *conn)
    .await?;
    let slis: Vec<_> = slis.iter().filter(|(_, _, t)| *t > 0.0).collect();
    if slis.is_empty() {
        return Ok(());
    }
    let names: Vec<&str> = slis.iter().map(|s| s.0).collect();
    let good: Vec<f64> = slis.iter().map(|s| s.1.min(s.2)).collect();
    let total: Vec<f64> = slis.iter().map(|s| s.2).collect();
    sqlx::query(
        "INSERT INTO slo_samples (sampled_at, node, sli, good, total)
         SELECT date_trunc('second', now()), $1, n, g, t FROM unnest($2::text[], $3::float8[], $4::float8[]) AS x(n, g, t)
         ON CONFLICT (sli, sampled_at, node) DO UPDATE SET good = slo_samples.good + EXCLUDED.good, total = slo_samples.total + EXCLUDED.total",
    )
    .bind(node)
    .bind(&names)
    .bind(&good)
    .bind(&total)
    .execute(conn)
    .await
    .map(|_| ())
}

/// Forget samples older than `keep_days`. Returns rows deleted.
pub async fn prune_samples(conn: &mut PgConnection, keep_days: i32) -> Result<u64, sqlx::Error> {
    let a = sqlx::query("DELETE FROM status_samples WHERE sampled_at < now() - make_interval(days => $1)")
        .bind(keep_days)
        .execute(&mut *conn)
        .await?
        .rows_affected();
    let b = sqlx::query("DELETE FROM slo_samples WHERE sampled_at < now() - make_interval(days => $1)")
        .bind(keep_days)
        .execute(conn)
        .await?
        .rows_affected();
    Ok(a + b)
}

#[derive(Debug, Clone, FromRow)]
pub struct DayUptime {
    pub component: String,
    pub day: time::Date,
    pub samples: i64,
    pub degraded: i64,
    pub outage: i64,
}

/// Per component and UTC day over the last `days` days: samples, degraded, outage.
pub async fn uptime_by_day(conn: &mut PgConnection, days: i32) -> Result<Vec<DayUptime>, sqlx::Error> {
    sqlx::query_as(
        "SELECT component, (sampled_at AT TIME ZONE 'UTC')::date AS day, count(*) AS samples,
                count(*) FILTER (WHERE status = 'degraded') AS degraded,
                count(*) FILTER (WHERE status = 'outage') AS outage
           FROM status_samples
          WHERE sampled_at >= now() - make_interval(days => $1)
          GROUP BY component, day ORDER BY component, day",
    )
    .bind(days)
    .fetch_all(conn)
    .await
}

/// (sli, good, total) summed over samples since `since`.
pub async fn slo_totals(conn: &mut PgConnection, since: OffsetDateTime) -> Result<Vec<(String, f64, f64)>, sqlx::Error> {
    sqlx::query_as("SELECT sli, sum(good)::float8, sum(total)::float8 FROM slo_samples WHERE sampled_at >= $1 GROUP BY sli ORDER BY sli")
        .bind(since)
        .fetch_all(conn)
        .await
}

/// Job SLIs from D0: `fast_start` and `full_ladder` (good, total) since `since`.
pub async fn slo_jobs(conn: &mut PgConnection, since: OffsetDateTime) -> Result<Vec<(String, i64, i64)>, sqlx::Error> {
    sqlx::query_as("SELECT sli, good, total FROM tessera_slo_jobs($1)").bind(since).fetch_all(conn).await
}

/// Webhook SLI from D0: (good, total) since `since`.
pub async fn slo_webhooks(conn: &mut PgConnection, since: OffsetDateTime) -> Result<(i64, i64), sqlx::Error> {
    sqlx::query_as("SELECT good, total FROM tessera_slo_webhooks($1)").bind(since).fetch_one(conn).await
}

/// (stage, depth, oldest seconds) of the job queue.
pub async fn job_queue(conn: &mut PgConnection) -> Result<Vec<(String, i64, Option<f64>)>, sqlx::Error> {
    sqlx::query_as("SELECT stage, depth, oldest_seconds FROM tessera_job_queue()").fetch_all(conn).await
}

#[derive(Debug, Clone, FromRow)]
pub struct IncidentRow {
    pub id: Uuid,
    pub title: String,
    pub impact: String,
    pub status: String,
    pub components: Vec<String>,
    pub started_at: OffsetDateTime,
    pub resolved_at: Option<OffsetDateTime>,
    pub created_at: OffsetDateTime,
    pub updated_at: OffsetDateTime,
}

#[derive(Debug, Clone, FromRow)]
pub struct IncidentUpdateRow {
    pub id: Uuid,
    pub incident_id: Uuid,
    pub status: String,
    pub message: String,
    pub created_at: OffsetDateTime,
}

const INCIDENT_COLUMNS: &str = "id, title, impact, status, components, started_at, resolved_at, created_at, updated_at";

pub async fn create_incident(
    conn: &mut PgConnection,
    id: Uuid,
    title: &str,
    impact: &str,
    status: &str,
    components: &[String],
    message: &str,
) -> Result<IncidentRow, sqlx::Error> {
    let row: IncidentRow = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "INSERT INTO status_incidents (id, title, impact, status, components, resolved_at)
         VALUES ($1, $2, $3, $4, $5, CASE WHEN $4 = 'resolved' THEN now() END) RETURNING {INCIDENT_COLUMNS}"
    )))
    .bind(id)
    .bind(title)
    .bind(impact)
    .bind(status)
    .bind(components)
    .fetch_one(&mut *conn)
    .await?;
    add_update(conn, id, status, message).await?;
    Ok(row)
}

async fn add_update(conn: &mut PgConnection, incident: Uuid, status: &str, message: &str) -> Result<(), sqlx::Error> {
    sqlx::query("INSERT INTO status_incident_updates (id, incident_id, status, message) VALUES ($1, $2, $3, $4)")
        .bind(tessera_core::ids::new_id())
        .bind(incident)
        .bind(status)
        .bind(message)
        .execute(conn)
        .await
        .map(|_| ())
}

/// Post an update; `status = resolved` resolves the incident (another status
/// reopens it). `None` if there is no such incident.
pub async fn update_incident(
    conn: &mut PgConnection,
    id: Uuid,
    status: &str,
    impact: Option<&str>,
    message: &str,
) -> Result<Option<IncidentRow>, sqlx::Error> {
    let row: Option<IncidentRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "UPDATE status_incidents SET status = $2, impact = coalesce($3, impact), updated_at = now(),
                resolved_at = CASE WHEN $2 = 'resolved' THEN coalesce(resolved_at, now()) END
          WHERE id = $1 RETURNING {INCIDENT_COLUMNS}"
    )))
    .bind(id)
    .bind(status)
    .bind(impact)
    .fetch_optional(&mut *conn)
    .await?;
    if row.is_some() {
        add_update(conn, id, status, message).await?;
    }
    Ok(row)
}

/// Open incidents and those resolved since `since`, newest first.
pub async fn list_incidents(conn: &mut PgConnection, since: OffsetDateTime) -> Result<Vec<IncidentRow>, sqlx::Error> {
    sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT {INCIDENT_COLUMNS} FROM status_incidents WHERE resolved_at IS NULL OR resolved_at >= $1 ORDER BY started_at DESC LIMIT 100"
    )))
    .bind(since)
    .fetch_all(conn)
    .await
}

pub async fn get_incident(conn: &mut PgConnection, id: Uuid) -> Result<Option<IncidentRow>, sqlx::Error> {
    sqlx::query_as(sqlx::AssertSqlSafe(format!("SELECT {INCIDENT_COLUMNS} FROM status_incidents WHERE id = $1")))
        .bind(id)
        .fetch_optional(conn)
        .await
}

/// Updates of these incidents, oldest first.
pub async fn incident_updates(conn: &mut PgConnection, ids: &[Uuid]) -> Result<Vec<IncidentUpdateRow>, sqlx::Error> {
    sqlx::query_as(
        "SELECT id, incident_id, status, message, created_at FROM status_incident_updates
          WHERE incident_id = ANY($1) ORDER BY created_at, id",
    )
    .bind(ids)
    .fetch_all(conn)
    .await
}

#[derive(Debug, Clone, FromRow)]
pub struct OriginOutageRow {
    pub id: Uuid,
    pub tenant_id: Uuid,
    pub connection_id: Uuid,
    pub provider: String,
    pub code: String,
    pub message: String,
    pub errors: i64,
    pub started_at: OffsetDateTime,
    pub last_seen_at: OffsetDateTime,
    pub resolved_at: Option<OffsetDateTime>,
}

const OUTAGE_COLUMNS: &str = "id, tenant_id, connection_id, provider, code, message, errors, started_at, last_seen_at, resolved_at";

/// Record `errors` failures of the customer's storage behind `connection`: opens an
/// outage or extends the open one with the latest provider error.
pub async fn record_origin_error(
    conn: &mut PgConnection,
    tenant: Uuid,
    connection: Uuid,
    provider: &str,
    code: &str,
    message: &str,
    errors: i64,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO origin_outages (id, tenant_id, connection_id, provider, code, message, errors)
         VALUES ($1, $2, $3, $4, $5, $6, greatest($7, 1))
         ON CONFLICT (tenant_id, connection_id) WHERE resolved_at IS NULL
         DO UPDATE SET code = EXCLUDED.code, message = EXCLUDED.message, last_seen_at = now(),
                       errors = origin_outages.errors + EXCLUDED.errors",
    )
    .bind(tessera_core::ids::new_id())
    .bind(tenant)
    .bind(connection)
    .bind(provider)
    .bind(code)
    .bind(message)
    .bind(errors)
    .execute(conn)
    .await
    .map(|_| ())
}

/// The customer's storage answered again: close the open outage, if any.
pub async fn resolve_origin(conn: &mut PgConnection, tenant: Uuid, connection: Uuid) -> Result<bool, sqlx::Error> {
    Ok(sqlx::query("UPDATE origin_outages SET resolved_at = now() WHERE tenant_id = $1 AND connection_id = $2 AND resolved_at IS NULL")
        .bind(tenant)
        .bind(connection)
        .execute(conn)
        .await?
        .rows_affected()
        > 0)
}

/// A tenant's outages, newest first: open ones and those started since `since`.
pub async fn list_origin_outages(
    conn: &mut PgConnection,
    tenant: Uuid,
    connection: Option<Uuid>,
    open_only: bool,
    since: OffsetDateTime,
    limit: i64,
) -> Result<Vec<OriginOutageRow>, sqlx::Error> {
    sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT {OUTAGE_COLUMNS} FROM origin_outages
          WHERE tenant_id = $1 AND ($2::uuid IS NULL OR connection_id = $2)
            AND (resolved_at IS NULL OR (NOT $3 AND started_at >= $4))
          ORDER BY started_at DESC LIMIT $5"
    )))
    .bind(tenant)
    .bind(connection)
    .bind(open_only)
    .bind(since)
    .bind(limit)
    .fetch_all(conn)
    .await
}

/// Open outages per provider, across tenants (counts only).
pub async fn origin_summary(conn: &mut PgConnection) -> Result<Vec<(String, i64)>, sqlx::Error> {
    sqlx::query_as("SELECT provider, open FROM tessera_origin_outage_summary()").fetch_all(conn).await
}

/// Close outages quiet for `quiet_s` seconds; returns how many.
pub async fn sweep_origin(conn: &mut PgConnection, quiet_s: f64) -> Result<i64, sqlx::Error> {
    sqlx::query_scalar("SELECT tessera_origin_outages_sweep($1)").bind(quiet_s).fetch_one(conn).await
}
