//! The credential broker (Phase 3 week 33: least privilege for workers; threat model in
//! [`tessera_workflow::grants`]).

use axum::Json;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode, header};
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use tessera_core::vault;
use tessera_db::{connections, workers};
use tessera_workflow::grants::{GRANT_TTL, GrantRequest, GrantResponse, WorkerToken, grant_aad, sealed_of};

use crate::extract::ApiJson;
use crate::problem::Problem;
use crate::state::AppState;

/// Grants a worker may ask for per minute.
const GRANTS_PER_WORKER_MINUTE: u32 = 600;

fn refused(code: &'static str, detail: &str) -> Problem {
    Problem::new(StatusCode::FORBIDDEN, code, "Credential grant refused").detail(detail.to_string())
}

fn unauthorized() -> Problem {
    Problem::new(StatusCode::UNAUTHORIZED, "auth.invalid_credentials", "Unauthorized").detail("worker token is unknown, revoked or wrong")
}

pub async fn issue(State(state): State<AppState>, headers: HeaderMap, ApiJson(req): ApiJson<GrantRequest>) -> Result<Json<GrantResponse>, Problem> {
    let token = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .and_then(WorkerToken::parse)
        .ok_or_else(unauthorized)?;
    let mut c = state.db.pool().acquire().await?;
    let worker = workers::lookup(&mut c, token.id).await?;
    drop(c);
    let worker = worker.filter(|w| !w.revoked && crate::auth::ct_eq(&w.token_sha256, &token.verifier())).ok_or_else(unauthorized)?;
    if !state.signup_limiter.allow(&format!("grant:{}", worker.id), GRANTS_PER_WORKER_MINUTE) {
        return Err(Problem::new(StatusCode::TOO_MANY_REQUESTS, "grant.rate_limited", "Too many grants"));
    }
    let tenant = req.tenant_id;
    let mut tx = state.db.tenant_tx(tenant).await?;
    let scope = workers::grant_scope(&mut tx, tenant, req.revision_id)
        .await?
        .filter(|s| s.live)
        .ok_or_else(|| refused("grant.no_work", "the revision has no work in flight"))?;
    if req.connection_id != scope.asset_connection && Some(req.connection_id) != scope.streaming_connection {
        return Err(refused("grant.connection_not_in_job", "the connection is not the revision's source or streaming bucket"));
    }
    if !tessera_core::region::allows(&scope.regions_allowed, worker.region.as_deref().unwrap_or("")) {
        return Err(refused("grant.region_not_allowed", "the worker's region is not one the tenant allows"));
    }
    let row = connections::get(&mut tx, tenant, req.connection_id)
        .await?
        .filter(|r| r.state == tessera_core::ConnectionState::Active.as_str())
        .ok_or_else(|| refused("grant.connection_not_active", "the connection is not active"))?;
    if row.customer_held() {
        return Err(refused("grant.customer_held", "the connection's credentials stay in the customer's account"));
    }
    let dek = state.tenant_dek(&mut tx, tenant).await?;
    let plain = tessera_connector::provider::unseal_credentials(&sealed_of(&row), &dek).map_err(|e| Problem::internal(e.to_string()))?;
    drop(dek);
    let grant_key = state.keys.unwrap(&worker.key_wrapper, worker.id, &worker.grant_key_wrapped).await?;
    let grant_id = tessera_core::ids::new_id();
    let expires = time::OffsetDateTime::now_utc() + GRANT_TTL;
    let expires_at = expires.unix_timestamp();
    let sealed = vault::seal(&grant_key, &grant_aad(worker.id, &req, grant_id, expires_at), &plain);
    drop((grant_key, plain));
    workers::record_grant(&mut tx, grant_id, tenant, worker.id, req.revision_id, req.connection_id, expires).await?;
    tx.commit().await?;
    tracing::info!(worker = %worker.id, %tenant, revision = %req.revision_id, connection = %req.connection_id, grant = %grant_id, "credential grant issued");
    Ok(Json(GrantResponse { grant_id, expires_at, sealed: STANDARD.encode(sealed) }))
}
