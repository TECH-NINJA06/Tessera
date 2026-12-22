//! `GET /v1/features` and the guard every Phase 4 endpoint and job calls first.

use axum::Json;
use axum::extract::State;
use axum::http::StatusCode;
use serde_json::{Value, json};
use tessera_core::features::Feature;
use uuid::Uuid;

use crate::auth::AuthContext;
use crate::problem::Problem;
use crate::state::AppState;

/// `403 feature.not_enabled` unless `feature` is on for `tenant`.
pub async fn require(state: &AppState, tenant: Uuid, feature: Feature) -> Result<(), Problem> {
    let mut tx = state.db.tenant_read_tx(tenant).await?;
    let on = tessera_db::features::enabled(&mut tx, tenant, feature).await?;
    tx.commit().await?;
    if on {
        return Ok(());
    }
    Err(Problem::new(StatusCode::FORBIDDEN, "feature.not_enabled", "Feature not enabled")
        .detail(format!("{} is not enabled for this account", feature.as_str()))
        .with("feature", feature.as_str()))
}

/// `GET /v1/features`: every Phase 4 feature and whether it is on for this tenant.
pub async fn list(State(state): State<AppState>, auth: AuthContext) -> Result<Json<Value>, Problem> {
    let mut tx = state.db.tenant_read_tx(auth.tenant_id).await?;
    let on = tessera_db::features::list(&mut tx, auth.tenant_id).await?;
    tx.commit().await?;
    let all: Vec<Value> = Feature::ALL.iter().map(|f| json!({"feature": f.as_str(), "enabled": on.iter().any(|o| o == f.as_str())})).collect();
    Ok(Json(json!({"data": all})))
}
