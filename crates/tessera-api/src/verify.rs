//! Connection verification: the conformance kit run against a new (or re-verified)
//! connection, in the background. Spec: "POST /v1/connections ... runs the
//! conformance check"; Phase 1 week 5: "Connection to S3, R2 and GCS created
//! through the API and passes conformance".
//!
//! A connection becomes `active` only if every check in
//! [`tessera_conformance::REQUIRED_CHECKS`] passes, including "writes outside the
//! Tessera root are denied". Other failures only remove capabilities.

use std::sync::Arc;

use serde_json::{Value, json};
use tessera_conformance::{KitOptions, KitProfile, Outcome, Report, run_kit};
use tessera_connector::Connection;
use tessera_core::secret::redact;
use tessera_core::vault::DataKey;
use tessera_core::ConnectionState;
use tessera_db::connections::{self, ConnectionRow, VerificationResult};
use uuid::Uuid;

use crate::problem::Problem;
use tessera_connector::provider::{self, Credentials};
use crate::state::AppState;

/// Prefix (under the Tessera root) where conformance runs write their test objects.
pub const CONFORMANCE_DIR: &str = "_conformance";

struct Verification {
    state: ConnectionState,
    capabilities: Option<Value>,
    conformance: Option<Value>,
    last_error: Option<Value>,
    connection: Option<Arc<Connection>>,
}

impl Verification {
    fn failed(code: &str, detail: impl Into<String>) -> Self {
        Verification {
            state: ConnectionState::Failed,
            capabilities: None,
            conformance: None,
            last_error: Some(json!({"code": code, "detail": detail.into()})),
            connection: None,
        }
    }
}

/// Start a verification run for a connection already marked `verifying` with
/// `verification_id`. Returns immediately.
pub fn spawn(state: AppState, tenant: Uuid, id: Uuid, verification_id: Uuid, profile: KitProfile) {
    tokio::spawn(async move {
        let inner_state = state.clone();
        let task = tokio::spawn(async move {
            let _slot = inner_state.verify_slots.acquire().await;
            match tokio::time::timeout(
                inner_state.config.verify_timeout,
                run(&inner_state, tenant, id, profile),
            )
            .await
            {
                Ok(o) => o,
                Err(_) => Some(Verification::failed(
                    "connection.verification_timeout",
                    format!(
                        "conformance did not finish within {} s",
                        inner_state.config.verify_timeout.as_secs()
                    ),
                )),
            }
        });
        let outcome = match task.await {
            Ok(Some(o)) => o,
            // The connection was deleted meanwhile.
            Ok(None) => return,
            Err(e) => {
                tracing::error!(%tenant, connection = %id, error = %e, "verification task crashed");
                Verification::failed("connection.verification_crashed", "internal error during verification")
            }
        };
        if let Err(e) = record(&state, tenant, id, verification_id, outcome).await {
            tracing::error!(%tenant, connection = %id, error = %e.title, "could not record verification");
        }
    });
}

async fn record(
    state: &AppState,
    tenant: Uuid,
    id: Uuid,
    verification_id: Uuid,
    o: Verification,
) -> Result<(), Problem> {
    let mut tx = state.db.tenant_tx(tenant).await?;
    let current = connections::finish_verification(
        &mut tx,
        tenant,
        id,
        verification_id,
        &VerificationResult {
            state: o.state.as_str(),
            capabilities: o.capabilities.as_ref(),
            conformance: o.conformance.as_ref(),
            last_error: o.last_error.as_ref(),
        },
    )
    .await?;
    tx.commit().await?;
    if current {
        match (o.state, o.connection) {
            (ConnectionState::Active, Some(conn)) => state.cache_connection(tenant, id, conn),
            _ => state.forget_connection(tenant, id),
        }
        tracing::info!(%tenant, connection = %id, state = %o.state, "connection verified");
    }
    Ok(())
}

/// Decrypt a row's credentials and open it. Used by verification and, for active
/// connections, by the jobs that read and write through them.
pub fn open_row(
    row: &ConnectionRow,
    dek: &DataKey,
    with_scope_probe: bool,
) -> Result<(Connection, Credentials), Problem> {
    provider::open_sealed(
        &provider::SealedConnection {
            id: row.id,
            tenant_id: row.tenant_id,
            provider: &row.provider,
            options: &row.options.0,
            credentials: row.credentials.as_deref(),
            capabilities: row.capabilities.as_ref().map(|c| &c.0),
        },
        dek,
        with_scope_probe,
    )
    .map_err(|e| match e {
        provider::OpenError::Invalid(detail) => Problem::new(
            axum::http::StatusCode::UNPROCESSABLE_ENTITY,
            "connection.invalid_options",
            "Invalid connection options",
        )
        .detail(detail),
        other => Problem::internal(other),
    })
}

async fn run(state: &AppState, tenant: Uuid, id: Uuid, profile: KitProfile) -> Option<Verification> {
    let loaded = async {
        let mut tx = state.db.tenant_tx(tenant).await?;
        let Some(row) = connections::get(&mut tx, tenant, id).await? else {
            return Ok::<_, Problem>(None);
        };
        let dek = state.tenant_dek(&mut tx, tenant).await?;
        tx.commit().await?;
        Ok(Some((row, dek)))
    }
    .await;
    let (row, dek) = match loaded {
        Ok(Some(x)) => x,
        Ok(None) => return None,
        Err(p) => return Some(Verification::failed(&p.code, p.detail.unwrap_or(p.title.into_owned()))),
    };
    // Tier C: nothing to probe from here. The agent proves itself to the relay with
    // its token, the relay records its presence, and its folders are confined on
    // the customer's machine; outputs go to D3 until write-back (week 28).
    if row.provider == tessera_core::Provider::Agent.as_str() {
        return Some(Verification {
            state: ConnectionState::Active,
            capabilities: None,
            conformance: Some(json!({"profile": "agent", "checks": [], "note": "agent connections are checked by the relay: token, presence and path confinement"})),
            last_error: None,
            connection: None,
        });
    }
    if !state.config.dev_mode
        && let Some(e) = row.options.0.get("endpoint").and_then(|v| v.as_str())
        && let Err(m) = provider::check_endpoint_resolves(e).await
    {
        return Some(Verification::failed("connection.endpoint_private", format!("endpoint {m}")));
    }
    let (conn, creds) = match open_row(&row, &dek, true) {
        Ok(x) => x,
        Err(p) => return Some(Verification::failed(&p.code, p.detail.unwrap_or(p.title.into_owned()))),
    };
    drop(dek);
    let prefix = format!("{}/{CONFORMANCE_DIR}", row.root);
    let opts = match profile {
        KitProfile::Connect => KitOptions::connect(prefix),
        KitProfile::Full => KitOptions {
            prefix,
            ..Default::default()
        },
    };
    let report = run_kit(&conn, &opts).await;
    Some(evaluate(
        &report,
        &creds.redaction_list(),
        state.config.dev_mode,
        Arc::new(conn),
    ))
}

fn evaluate(report: &Report, secrets: &[&str], dev_mode: bool, conn: Arc<Connection>) -> Verification {
    let mut blocking = vec![];
    let mut warnings = vec![];
    for c in report.blocking_failures() {
        if c.id == "scope.outside_prefix" && dev_mode {
            warnings.push(format!(
                "{}: {} (allowed in development mode only)",
                c.id,
                redact(&c.detail, secrets)
            ));
        } else {
            blocking.push(format!("{}: {}", c.id, redact(&c.detail, secrets)));
        }
    }
    if let Some(c) = report
        .checks
        .iter()
        .find(|c| c.id == "scope.outside_prefix" && c.outcome == Outcome::Skipped)
    {
        warnings.push(format!("{}: {}", c.id, c.detail));
    }
    let conformance = json!({
        "profile": report.profile,
        "run_id": report.run_id,
        "started_at": report.started_at,
        "finished_at": now_rfc3339(),
        "passed": blocking.is_empty(),
        "checks": report.checks.iter().map(|c| json!({
            "id": c.id,
            "title": c.title,
            "outcome": c.outcome,
            "detail": redact(&c.detail, secrets),
            "elapsed_ms": c.elapsed_ms,
        })).collect::<Vec<_>>(),
        "gaps": report.gaps,
        "warnings": warnings,
    });
    let capabilities = serde_json::to_value(&report.capabilities).ok();
    if blocking.is_empty() {
        Verification {
            state: ConnectionState::Active,
            capabilities,
            conformance: Some(conformance),
            last_error: None,
            connection: Some(conn),
        }
    } else {
        Verification {
            state: ConnectionState::Failed,
            capabilities,
            conformance: Some(conformance),
            last_error: Some(json!({
                "code": "connection.conformance_failed",
                "detail": blocking.join("; "),
            })),
            connection: None,
        }
    }
}

fn now_rfc3339() -> String {
    crate::ts(time::OffsetDateTime::now_utc())
}
