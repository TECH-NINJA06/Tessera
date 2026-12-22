//! Operators' incident routes for the status page (Phase 3 week 35; runbook `incident-process`).

use axum::Json;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode, header};
use serde::Deserialize;
use serde_json::{Value, json};
use tessera_core::FieldError;
use tessera_db::status::{self as db, INCIDENT_IMPACTS, INCIDENT_STATUSES};

use crate::extract::path_id;
use crate::problem::Problem;
use crate::state::AppState;

fn authorize(state: &AppState, headers: &HeaderMap) -> Result<(), Problem> {
    let auth = headers.get(header::AUTHORIZATION).and_then(|v| v.to_str().ok());
    match &state.config.ops_key {
        Some(k) if tessera_metrics::bearer_ok(auth, k.expose()) => Ok(()),
        Some(_) => Err(Problem::new(StatusCode::UNAUTHORIZED, "ops.unauthorized", "Operator key required").detail("send Authorization: Bearer <TESSERA_OPS_KEY>")),
        None if state.config.dev_mode => Ok(()),
        None => Err(Problem::not_found("route")),
    }
}

#[derive(Debug, Deserialize)]
pub struct NewIncident {
    pub title: String,
    pub impact: String,
    pub status: Option<String>,
    #[serde(default)]
    pub components: Vec<String>,
    pub message: String,
}

#[derive(Debug, Deserialize)]
pub struct IncidentUpdate {
    pub status: String,
    pub message: String,
    pub impact: Option<String>,
}

/// Field checks shared by the routes and the CLI.
pub fn validate(title: Option<&str>, impact: Option<&str>, status: &str, components: &[String], message: &str) -> Vec<FieldError> {
    let mut errors = vec![];
    if let Some(t) = title
        && (t.trim().is_empty() || t.len() > 200)
    {
        errors.push(FieldError::new("title", "1 to 200 characters"));
    }
    if let Some(i) = impact
        && !INCIDENT_IMPACTS.contains(&i)
    {
        errors.push(FieldError::new("impact", "none, minor, major or critical"));
    }
    if !INCIDENT_STATUSES.contains(&status) {
        errors.push(FieldError::new("status", "investigating, identified, monitoring or resolved"));
    }
    if let Some(c) = components.iter().find(|c| !crate::status::COMPONENTS.iter().any(|(n, _)| n == c)) {
        errors.push(FieldError::new("components", format!("unknown component {c:?}")));
    }
    if message.trim().is_empty() || message.len() > 4000 {
        errors.push(FieldError::new("message", "1 to 4000 characters"));
    }
    errors
}

async fn view(state: &AppState, id: uuid::Uuid) -> Result<Value, Problem> {
    let mut c = state.db.pool().acquire().await?;
    let i = db::get_incident(&mut c, id).await?.ok_or_else(|| Problem::not_found("incident"))?;
    let updates = db::incident_updates(&mut c, &[id]).await?;
    Ok(json!({
        "id": i.id, "title": i.title, "impact": i.impact, "status": i.status, "components": i.components,
        "started_at": crate::ts(i.started_at), "resolved_at": i.resolved_at.map(crate::ts),
        "updates": updates.iter().map(|u| json!({"status": u.status, "message": u.message, "at": crate::ts(u.created_at)})).collect::<Vec<_>>(),
    }))
}

/// `POST /ops/incidents`.
pub async fn create(State(state): State<AppState>, headers: HeaderMap, Json(b): Json<NewIncident>) -> Result<(StatusCode, Json<Value>), Problem> {
    authorize(&state, &headers)?;
    let status = b.status.as_deref().unwrap_or("investigating");
    let errors = validate(Some(&b.title), Some(&b.impact), status, &b.components, &b.message);
    if !errors.is_empty() {
        return Err(Problem::invalid("incident.invalid", errors));
    }
    let id = tessera_core::ids::new_id();
    let mut tx = state.db.pool().begin().await?;
    db::create_incident(&mut tx, id, b.title.trim(), &b.impact, status, &b.components, b.message.trim()).await?;
    tx.commit().await?;
    tracing::info!(incident = %id, impact = %b.impact, "incident declared");
    Ok((StatusCode::CREATED, Json(view(&state, id).await?)))
}

/// `PATCH /ops/incidents/{id}`.
pub async fn update(State(state): State<AppState>, headers: HeaderMap, Path(id): Path<String>, Json(b): Json<IncidentUpdate>) -> Result<Json<Value>, Problem> {
    authorize(&state, &headers)?;
    let id = path_id(&id, "incident")?;
    let errors = validate(None, b.impact.as_deref(), &b.status, &[], &b.message);
    if !errors.is_empty() {
        return Err(Problem::invalid("incident.invalid", errors));
    }
    let mut tx = state.db.pool().begin().await?;
    db::update_incident(&mut tx, id, &b.status, b.impact.as_deref(), b.message.trim()).await?.ok_or_else(|| Problem::not_found("incident"))?;
    tx.commit().await?;
    Ok(Json(view(&state, id).await?))
}

/// `GET /ops/incidents`.
pub async fn list(State(state): State<AppState>, headers: HeaderMap) -> Result<Json<Value>, Problem> {
    authorize(&state, &headers)?;
    let mut c = state.db.pool().acquire().await?;
    let (active, recent) = crate::status::incidents_report(&mut c).await.map_err(Problem::internal)?;
    Ok(Json(json!({"active": active, "recent": recent})))
}
