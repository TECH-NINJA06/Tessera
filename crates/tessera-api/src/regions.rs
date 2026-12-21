//! Regions and region pinning (Phase 3 week 30: "Second region; region pinning;
//! shield placement by bucket region"; spec Compliance: "Region pinning: a tenant
//! can restrict workers, shields and D3 to chosen regions; jobs never leave them").
//!
//! - A connection's home region is the region serving its bucket's region (the
//!   connection's `region` option), or `home_region` when the bucket says nothing
//!   (drives, agents, fs), else this API's region.
//! - `PATCH /v1/settings {"regions_allowed": [...]}` pins the tenant. A pinned
//!   tenant cannot add a connection homed elsewhere, and its jobs are refused
//!   ([`place_problem`]) if the pin changes later.

use axum::Json;
use axum::extract::State;
use axum::http::StatusCode;
use serde_json::{Value, json};
use tessera_core::FieldError;
use tessera_workflow::PlaceError;

use crate::auth::AuthContext;
use crate::problem::Problem;
use crate::state::AppState;

/// `GET /v1/regions`: the regions this Tessera runs in.
pub async fn list(State(state): State<AppState>, _auth: AuthContext) -> Json<Value> {
    let r = &state.config.regions;
    Json(json!({
        "region": r.local,
        "regions": r.list.iter().map(|g| json!({
            "id": g.id,
            "serves": g.serves,
            "shield": state.config.shields.contains_key(&g.id),
        })).collect::<Vec<_>>(),
    }))
}

/// The home region of a new connection (`None`: no regions configured).
pub fn home_region(state: &AppState, explicit: Option<&str>, bucket_region: Option<&str>) -> Result<Option<String>, FieldError> {
    let r = &state.config.regions;
    match explicit {
        Some(h) if r.contains(h) => Ok(Some(h.to_string())),
        Some(h) => Err(FieldError::new("home_region", format!("{h:?} is not a region of this Tessera (GET /v1/regions)"))),
        None => Ok(r.home_for(bucket_region)),
    }
}

pub fn not_allowed(region: &str, allowed: &[String]) -> Problem {
    Problem::new(StatusCode::CONFLICT, "region.not_allowed", "Region not allowed")
        .detail(format!(
            "the storage's home region {region} is not one of the tenant's allowed regions ({}); jobs and cache never leave them",
            allowed.join(", ")
        ))
        .with("region", region.to_string())
        .with("regions_allowed", json!(allowed))
}

/// A refused placement as a Problem; `None` for other errors.
pub fn place_problem(e: &anyhow::Error) -> Option<Problem> {
    match e.downcast_ref::<PlaceError>()? {
        PlaceError::NotAllowed { region, allowed } => Some(not_allowed(region, allowed)),
        e @ PlaceError::NoWorker { region, .. } => Some(
            Problem::new(StatusCode::SERVICE_UNAVAILABLE, "region.no_worker", "No worker in the region")
                .detail(e.to_string())
                .with("region", region.clone()),
        ),
        PlaceError::Db(_) => None,
    }
}

/// Validate a tenant's `regions_allowed`: configured region ids, no duplicates.
pub fn validate_allowed(state: &AppState, list: &[String]) -> Result<Vec<String>, FieldError> {
    let mut out: Vec<String> = Vec::new();
    for r in list {
        if !state.config.regions.contains(r) {
            return Err(FieldError::new("regions_allowed", format!("{r:?} is not a region of this Tessera (GET /v1/regions)")));
        }
        if !out.contains(r) {
            out.push(r.clone());
        }
    }
    Ok(out)
}
