//! Customer-origin outages (spec: "Customer-origin outages are reported separately, with the provider's error, so the
//! customer can see whether their storage or Tessera caused a failure"; Phase 3 week 35).

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use axum::Json;
use axum::extract::{Query, State};
use serde::Deserialize;
use serde_json::{Value, json};
use tessera_core::FieldError;
use tessera_db::status::{self as db, OriginOutageRow};
use uuid::Uuid;

use crate::auth::AuthContext;
use crate::problem::Problem;
use crate::state::AppState;
use crate::ts;

/// Writes per connection at most this often while an outage lasts.
const WRITE_EVERY: Duration = Duration::from_secs(15);
/// An outage with no new error for this long is over.
pub const QUIET: Duration = Duration::from_secs(15 * 60);

/// (last write, errors not yet written) of one open outage.
type Pending = (Option<Instant>, i64);

/// Outages this node has open: (tenant, connection) -> pending errors.
#[derive(Default)]
pub struct Tracker {
    open: Mutex<HashMap<(Uuid, Uuid), Pending>>,
}

/// A read of the customer's storage behind `connection` failed with `code`.
pub async fn report(state: &AppState, tenant: Uuid, connection: Uuid, provider: &str, code: &str, message: &str) {
    if !tessera_connector::origin::is_outage(code) {
        return;
    }
    let due = {
        let mut m = state.origin.open.lock().unwrap();
        if m.len() > 10_000 {
            m.clear();
        }
        let e = m.entry((tenant, connection)).or_insert((None, 0));
        e.1 += 1;
        if e.0.is_none_or(|t| t.elapsed() >= WRITE_EVERY) {
            e.0 = Some(Instant::now());
            Some(std::mem::take(&mut e.1))
        } else {
            None
        }
    };
    let Some(errors) = due else { return };
    let msg = tessera_connector::origin::redact_message(message);
    let r = async {
        let mut tx = state.db.tenant_tx(tenant).await?;
        db::record_origin_error(&mut tx, tenant, connection, provider, code, &msg, errors).await?;
        tx.commit().await
    }
    .await;
    if let Err(e) = r {
        tracing::debug!(error = %e, "origin outage not recorded");
    }
}

/// A read of the customer's storage behind `connection` succeeded.
pub async fn ok(state: &AppState, tenant: Uuid, connection: Uuid) {
    if state.origin.open.lock().unwrap().remove(&(tenant, connection)).is_none() {
        return;
    }
    let r = async {
        let mut tx = state.db.tenant_tx(tenant).await?;
        db::resolve_origin(&mut tx, tenant, connection).await?;
        tx.commit().await
    }
    .await;
    if let Err(e) = r {
        tracing::debug!(error = %e, "origin outage not resolved");
    }
}

pub fn outage_view(o: &OriginOutageRow) -> Value {
    json!({
        "id": o.id,
        "connection_id": o.connection_id,
        "provider": o.provider,
        "source": "customer_storage",
        "state": if o.resolved_at.is_some() { "resolved" } else { "open" },
        "provider_error": {"code": o.code, "message": o.message},
        "errors": o.errors,
        "started_at": ts(o.started_at),
        "last_seen_at": ts(o.last_seen_at),
        "resolved_at": o.resolved_at.map(ts),
    })
}

/// An error object (`{"code", "detail"}`) with who caused it: `source` is
/// `customer_storage`, `input` or `tessera`.
pub fn error_view(e: &Value) -> Value {
    let mut v = e.clone();
    if let (Some(code), Some(o)) = (e.get("code").and_then(Value::as_str).map(str::to_string), v.as_object_mut()) {
        o.insert("source".into(), tessera_connector::origin::error_source(&code).as_str().into());
    }
    v
}

#[derive(Debug, Deserialize)]
pub struct OutageQuery {
    pub state: Option<String>,
    pub connection_id: Option<String>,
}

/// `GET /v1/origin-outages`: the tenant's customer-origin outages, open ones and
/// those of the last 30 days (`state=open` for open ones only).
pub async fn list(State(state): State<AppState>, auth: AuthContext, Query(q): Query<OutageQuery>) -> Result<Json<Value>, Problem> {
    let open_only = match q.state.as_deref() {
        None | Some("all") => false,
        Some("open") => true,
        Some(_) => return Err(Problem::invalid("origin_outage.invalid", vec![FieldError::new("state", "open or all")])),
    };
    let connection = match &q.connection_id {
        Some(c) => Some(Uuid::parse_str(c).map_err(|_| Problem::invalid("origin_outage.invalid", vec![FieldError::new("connection_id", "not a connection id")]))?),
        None => None,
    };
    let since = time::OffsetDateTime::now_utc() - time::Duration::days(30);
    let mut tx = state.db.tenant_read_tx(auth.tenant_id).await?;
    let rows = db::list_origin_outages(&mut tx, auth.tenant_id, connection, open_only, since, 200).await?;
    tx.commit().await?;
    Ok(Json(json!({"data": rows.iter().map(outage_view).collect::<Vec<_>>(), "next_cursor": null})))
}

/// A connection's open outage and recent ones (for `/v1/connections/{id}/health`).
pub async fn for_connection(state: &AppState, tenant: Uuid, connection: Uuid) -> Result<(Option<Value>, Vec<Value>), Problem> {
    let since = time::OffsetDateTime::now_utc() - time::Duration::days(30);
    let mut tx = state.db.tenant_read_tx(tenant).await?;
    let rows = db::list_origin_outages(&mut tx, tenant, Some(connection), false, since, 10).await?;
    tx.commit().await?;
    let open = rows.iter().find(|o| o.resolved_at.is_none()).map(outage_view);
    Ok((open, rows.iter().map(outage_view).collect()))
}
