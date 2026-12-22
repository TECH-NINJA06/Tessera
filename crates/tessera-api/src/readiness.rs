//! GA readiness review (Phase 3 week 36; spec: "GA readiness review, pricing published, launch"; done when "GA
//! checklist signed off"; exit gate: "30 days of SLOs met in beta; pen test clean; pricing and terms published;

use serde::Serialize;
use serde_json::{Value, json};
use tessera_db::sqlx::{self, PgConnection};
use time::OffsetDateTime;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Status {
    Pass,
    Warn,
    Fail,
    /// Only a person can confirm it (an outside pen test, a published DPA).
    Manual,
    /// Postponed by a product decision.
    Deferred,
}

#[derive(Debug, Clone, Serialize)]
pub struct Check {
    pub id: &'static str,
    pub area: &'static str,
    pub title: &'static str,
    pub status: Status,
    pub detail: String,
}

fn check(id: &'static str, area: &'static str, title: &'static str, status: Status, detail: impl Into<String>) -> Check {
    Check { id, area, title, status, detail: detail.into() }
}

/// What the review reads besides the database.
pub struct Inputs<'a> {
    /// Configuration lookup (the process environment in production).
    pub env: &'a dyn Fn(&str) -> Option<String>,
    /// The deployed on-call rotation (`TESSERA_ONCALL_FILE`; default: the repository's
    /// `deploy/alertmanager/oncall.yml`).
    pub oncall: String,
}

/// The repository's on-call rotation, with placeholder members until filled in.
pub const ONCALL_TEMPLATE: &str = include_str!("../../../deploy/alertmanager/oncall.yml");

/// Newest base backup older than this fails the review.
const BACKUP_MAX_AGE_H: i64 = 26;
/// Newest backup must have been restored and checked this recently.
const VERIFY_MAX_AGE_D: i64 = 8;
const PAYING_TENANTS: i64 = 5;

pub async fn review(c: &mut PgConnection, i: &Inputs<'_>) -> Vec<Check> {
    let mut out = vec![];
    out.push(migrations(c).await);
    out.push(backups(i).await);
    let set = |k: &str| (i.env)(k).filter(|v| !v.trim().is_empty());

    // Security.
    let dev = set("TESSERA_DEV").is_some_and(|v| matches!(v.as_str(), "1" | "true" | "yes"));
    out.push(check("security.dev_mode", "security", "Development mode is off", if dev { Status::Fail } else { Status::Pass },
        if dev { "TESSERA_DEV is set: fs connections and private endpoints are allowed" } else { "TESSERA_DEV unset" }));
    let missing: Vec<&str> = ["TESSERA_EDGE_KEY", "TESSERA_METRICS_KEY", "TESSERA_OPS_KEY", "TESSERA_SHIELD_KEY"].into_iter().filter(|k| set(k).is_none()).collect();
    out.push(check("security.keys", "security", "Edge, metrics, ops and shield keys are configured",
        if missing.is_empty() { Status::Pass } else { Status::Fail },
        if missing.is_empty() { "all set".to_string() } else { format!("missing: {}", missing.join(", ")) }));
    let master = set("TESSERA_MASTER_KEY").or_else(|| set("TESSERA_MASTER_KEYS")).is_some();
    out.push(check("security.master_key", "security", "Master key in a KMS", if master { Status::Warn } else { Status::Fail },
        if master { "local key wrapper: move the master key to a cloud KMS when one is available" } else { "no TESSERA_MASTER_KEY / TESSERA_MASTER_KEYS" }));
    let workers: Result<i64, _> = sqlx::query_scalar("SELECT count(*) FROM workers WHERE revoked_at IS NULL").fetch_one(&mut *c).await;
    out.push(match workers {
        Ok(n) if n > 0 => check("security.worker_grants", "security", "Workers use job-scoped credential grants", Status::Pass, format!("{n} worker token(s); workers hold no master key")),
        Ok(_) => check("security.worker_grants", "security", "Workers use job-scoped credential grants", Status::Warn,
            "no worker tokens: jobs run where the master key is (inline engine); create workers with `admin create-worker`"),
        Err(e) => check("security.worker_grants", "security", "Workers use job-scoped credential grants", Status::Fail, e.to_string()),
    });
    out.push(check("security.pen_test", "security", "External penetration test: no open high or critical findings", Status::Manual,
        "the internal review (crates/tessera-api/tests/security.rs) has none open; the spec asks for an outside firm"));

    // Operations.
    let newest: Result<Option<OffsetDateTime>, _> = sqlx::query_scalar("SELECT max(sampled_at) FROM status_samples").fetch_one(&mut *c).await;
    out.push(match newest {
        Ok(Some(t)) if OffsetDateTime::now_utc() - t < time::Duration::minutes(10) => check("ops.status_sampler", "operations", "Status page is sampling", Status::Pass, format!("last sample {}", crate::ts(t))),
        Ok(t) => check("ops.status_sampler", "operations", "Status page is sampling", Status::Fail, format!("last sample {:?}: is an API with the sampler running?", t.map(crate::ts))),
        Err(e) => check("ops.status_sampler", "operations", "Status page is sampling", Status::Fail, e.to_string()),
    });
    out.push(slo_30_days(c).await);
    let open: Result<i64, _> = sqlx::query_scalar("SELECT count(*) FROM status_incidents WHERE resolved_at IS NULL AND impact IN ('major', 'critical')").fetch_one(&mut *c).await;
    out.push(match open {
        Ok(0) => check("ops.incidents", "operations", "No major or critical incident open", Status::Pass, "none open"),
        Ok(n) => check("ops.incidents", "operations", "No major or critical incident open", Status::Fail, format!("{n} open")),
        Err(e) => check("ops.incidents", "operations", "No major or critical incident open", Status::Fail, e.to_string()),
    });
    let unlinked = alerts_without_runbooks();
    out.push(check("ops.alert_runbooks", "operations", "Every alert links to a runbook", if unlinked.is_empty() { Status::Pass } else { Status::Fail },
        if unlinked.is_empty() { format!("{} alerts, all linked", alert_count()) } else { format!("no runbook: {}", unlinked.join(", ")) }));
    let placeholders = i.oncall.contains("PXXXXX") || i.oncall.contains("Platform engineer ");
    out.push(check("ops.oncall", "operations", "On-call rotation has real people", if placeholders { Status::Fail } else { Status::Pass },
        if placeholders { "the rotation still lists placeholder members: point TESSERA_ONCALL_FILE at the deployed oncall.yml" } else { "members set" }));
    out.push(check("ops.analytics", "operations", "QoE analytics on ClickHouse", if set("TESSERA_CLICKHOUSE_URL").is_some() { Status::Pass } else { Status::Warn },
        if set("TESSERA_CLICKHOUSE_URL").is_some() { "configured" } else { "TESSERA_CLICKHOUSE_URL unset: beacons fall back to Postgres, no breakdowns" }));
    out.push(check("ops.ci", "operations", "CI green on this release (restore drill, chaos, security, agent resilience)", Status::Manual,
        "confirm the release commit's CI run, including the weekly chaos job"));

    // Launch.
    out.push(check("launch.dpa", "launch", "DPA and terms published", Status::Manual, "publish the data processing agreement and terms of service"));
    out.push(check("launch.pricing", "launch", "Pricing published", Status::Deferred, "billing and pricing come after every other phase (product decision)"));
    let paying: Result<i64, _> = sqlx::query_scalar("SELECT count(*) FROM tenants WHERE plan <> 'free' AND stripe_subscription_id IS NOT NULL AND disabled_at IS NULL").fetch_one(&mut *c).await;
    out.push(check("launch.paying_tenants", "launch", "At least 5 paying tenants", Status::Deferred,
        format!("{} paying now; billing comes after every other phase", paying.map(|n| n.to_string()).unwrap_or_else(|e| e.to_string()))));
    let _ = PAYING_TENANTS;
    out
}

async fn migrations(c: &mut PgConnection) -> Check {
    let title = "Database migrations applied";
    let applied: Result<Vec<(i64, bool)>, _> = sqlx::query_as("SELECT version, success FROM _sqlx_migrations").fetch_all(&mut *c).await;
    match applied {
        Ok(rows) => {
            let pending: Vec<i64> = tessera_db::MIGRATOR.iter().filter(|m| m.migration_type.is_up_migration()).map(|m| m.version).filter(|v| !rows.iter().any(|(r, ok)| r == v && *ok)).collect();
            if pending.is_empty() {
                check("db.migrations", "database", title, Status::Pass, format!("{} applied", rows.len()))
            } else {
                check("db.migrations", "database", title, Status::Fail, format!("pending or failed: {pending:?} (run `admin migrate`)"))
            }
        }
        Err(e) => check("db.migrations", "database", title, Status::Fail, e.to_string()),
    }
}

async fn backups(i: &Inputs<'_>) -> Check {
    let title = "Recent, verified D0 backup (point-in-time restore)";
    let Some(target) = (i.env)("TESSERA_BACKUP_TARGET").filter(|v| !v.is_empty()) else {
        return check("db.backups", "database", title, Status::Fail, "TESSERA_BACKUP_TARGET unset: no backups to restore from");
    };
    let r = async {
        let store = tessera_backup::store::Store::open(&target)?;
        let mut list = tessera_backup::backup::list(&store).await?;
        list.sort_by_key(|b| b.finished());
        let Some(b) = list.last() else { anyhow::bail!("no base backup in {}", store.display) };
        let age = OffsetDateTime::now_utc() - b.finished();
        if age > time::Duration::hours(BACKUP_MAX_AGE_H) {
            anyhow::bail!("newest base backup {} is {} h old", b.id, age.whole_hours());
        }
        let verified = store.read(&format!("base/{}/verified.json", b.id)).await?;
        let report: Option<tessera_backup::backup::VerifyReport> = verified.map(|v| serde_json::from_slice(&v)).transpose()?;
        let Some(v) = report.filter(|v| v.ok) else {
            anyhow::bail!("newest base backup {} has no passing restore test (`tessera-backup verify`)", b.id);
        };
        let at = OffsetDateTime::parse(&v.verified_at, &time::format_description::well_known::Rfc3339).unwrap_or(OffsetDateTime::UNIX_EPOCH);
        if OffsetDateTime::now_utc() - at > time::Duration::days(VERIFY_MAX_AGE_D) {
            anyhow::bail!("newest backup's restore test is older than {VERIFY_MAX_AGE_D} days");
        }
        if let Some(gap) = &v.wal_gap_after {
            anyhow::bail!("archived WAL has a gap after {gap}: point-in-time restore would stop there");
        }
        anyhow::Ok(format!("base backup {} ({} h old), restored and checked {}, {} WAL segments", b.id, age.whole_hours(), v.verified_at, v.wal_segments))
    }
    .await;
    match r {
        Ok(d) => check("db.backups", "database", title, Status::Pass, d),
        Err(e) => check("db.backups", "database", title, Status::Fail, e.to_string()),
    }
}

/// "All SLOs ... met for 30 consecutive days": every objective met over the window,
/// and samples covering all of it.
async fn slo_30_days(c: &mut PgConnection) -> Check {
    let title = "Every SLO met for 30 consecutive days";
    let r = async {
        let first: Option<OffsetDateTime> = sqlx::query_scalar("SELECT min(sampled_at) FROM slo_samples").fetch_one(&mut *c).await?;
        let report = crate::status::slo_report(c).await?;
        anyhow::Ok((first, report))
    }
    .await;
    match r {
        Err(e) => check("ops.slo_30d", "operations", title, Status::Fail, e.to_string()),
        Ok((first, report)) => {
            let missed: Vec<String> = report["objectives"].as_array().into_iter().flatten().filter(|o| o["met"] != true).filter_map(|o| o["id"].as_str().map(str::to_string)).collect();
            let days = first.map(|f| (OffsetDateTime::now_utc() - f).whole_days()).unwrap_or(0);
            if !missed.is_empty() {
                check("ops.slo_30d", "operations", title, Status::Fail, format!("missed over the last 30 days: {}", missed.join(", ")))
            } else if days < crate::status::WINDOW_DAYS {
                check("ops.slo_30d", "operations", title, Status::Fail, format!("met so far, but only {days} day(s) of data: 30 needed"))
            } else {
                check("ops.slo_30d", "operations", title, Status::Pass, "all met over the last 30 days")
            }
        }
    }
}

fn alert_rules() -> Vec<(String, Option<String>)> {
    let mut out: Vec<(String, Option<String>)> = vec![];
    for line in crate::runbooks::ALERT_RULES.lines().map(str::trim) {
        if let Some(a) = line.strip_prefix("- alert:") {
            out.push((a.trim().to_string(), None));
        } else if let Some(u) = line.strip_prefix("runbook_url:")
            && let Some(last) = out.last_mut()
        {
            last.1 = u.trim().trim_matches(|c| c == '"' || c == '\'').rsplit("/docs/runbooks/").next().map(str::to_string);
        }
    }
    out
}

fn alert_count() -> usize {
    alert_rules().len()
}

/// Alerts without a `runbook_url`, or whose runbook does not exist.
pub fn alerts_without_runbooks() -> Vec<String> {
    alert_rules().into_iter().filter(|(_, id)| id.as_deref().and_then(crate::runbooks::get).is_none()).map(|(a, _)| a).collect()
}

/// Nothing fails; manual and deferred items need an acknowledgement.
pub fn blockers(checks: &[Check], acked: &[String]) -> Vec<String> {
    checks
        .iter()
        .filter_map(|c| match c.status {
            Status::Fail => Some(format!("{} fails: {}", c.id, c.detail)),
            Status::Manual | Status::Deferred if !acked.iter().any(|a| a == c.id) => Some(format!("{} needs --ack {} ({})", c.id, c.id, c.title)),
            _ => None,
        })
        .collect()
}

/// Record a sign-off (refused while [`blockers`] remain).
pub async fn sign_off(c: &mut PgConnection, checks: &[Check], by: &str, acked: &[String]) -> anyhow::Result<uuid::Uuid> {
    let b = blockers(checks, acked);
    anyhow::ensure!(b.is_empty(), "not ready:\n  {}", b.join("\n  "));
    anyhow::ensure!(!by.trim().is_empty() && by.len() <= 200, "--sign-off needs the name of the person signing");
    let id = tessera_core::ids::new_id();
    sqlx::query("INSERT INTO ga_signoffs (id, signed_by, release, report, acknowledged) VALUES ($1, $2, $3, $4, $5)")
        .bind(id)
        .bind(by.trim())
        .bind(env!("CARGO_PKG_VERSION"))
        .bind(sqlx::types::Json(json!(checks)))
        .bind(acked)
        .execute(c)
        .await?;
    Ok(id)
}

/// Text table for the CLI.
pub fn render(checks: &[Check]) -> String {
    let mut s = String::new();
    for c in checks {
        let tag = match c.status {
            Status::Pass => "PASS",
            Status::Warn => "WARN",
            Status::Fail => "FAIL",
            Status::Manual => "MANUAL",
            Status::Deferred => "DEFERRED",
        };
        s.push_str(&format!("{tag:<9} {:<26} {}\n          {}\n", c.id, c.title, c.detail));
    }
    s
}

pub fn summary(checks: &[Check]) -> Value {
    let n = |s: Status| checks.iter().filter(|c| c.status == s).count();
    json!({"pass": n(Status::Pass), "warn": n(Status::Warn), "fail": n(Status::Fail), "manual": n(Status::Manual), "deferred": n(Status::Deferred)})
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_alert_has_a_runbook_and_blockers_need_acks() {
        assert!(alert_count() >= 30, "{}", alert_count());
        assert!(alerts_without_runbooks().is_empty(), "{:?}", alerts_without_runbooks());
        let checks = vec![
            check("a", "x", "A", Status::Pass, ""),
            check("b", "x", "B", Status::Manual, ""),
            check("c", "x", "C", Status::Deferred, ""),
        ];
        assert_eq!(blockers(&checks, &[]).len(), 2);
        assert!(blockers(&checks, &["b".into(), "c".into()]).is_empty());
        let failing = [check("d", "x", "D", Status::Fail, "no")];
        assert_eq!(blockers(&failing, &["d".into()]).len(), 1, "a failure cannot be acknowledged away");
        assert!(ONCALL_TEMPLATE.contains("PXXXXX"), "the template ships with placeholders");
    }
}
