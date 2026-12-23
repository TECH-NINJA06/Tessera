//! Revisions: immutable processed versions of an asset, with a guarded state
//! machine (`tessera_core::RevisionState::can_transition`).

use serde_json::Value;
use sqlx::types::Json;
use sqlx::{FromRow, PgConnection};
use tessera_core::RevisionState;
use time::OffsetDateTime;
use uuid::Uuid;

#[derive(Debug, Clone, FromRow, serde::Serialize, serde::Deserialize)]
pub struct RevisionRow {
    pub id: Uuid,
    pub tenant_id: Uuid,
    pub asset_id: Uuid,
    pub state: String,
    pub source_version: Option<Json<Value>>,
    pub ladder_spec: Json<Value>,
    pub rungs_materialized: Vec<String>,
    pub commit_generation: i32,
    pub commit_checksum: Option<String>,
    pub error: Option<Json<Value>>,
    pub created_at: OffsetDateTime,
    pub updated_at: OffsetDateTime,
    pub committed_at: Option<OffsetDateTime>,
    pub purged_at: Option<OffsetDateTime>,
}

impl RevisionRow {
    pub fn state(&self) -> Option<RevisionState> {
        self.state.parse().ok()
    }
}

pub async fn insert(
    conn: &mut PgConnection,
    id: Uuid,
    tenant: Uuid,
    asset: Uuid,
    ladder_spec: &Value,
) -> Result<RevisionRow, sqlx::Error> {
    sqlx::query_as(
        "INSERT INTO revisions (id, tenant_id, asset_id, state, ladder_spec)
         VALUES ($1, $2, $3, 'pending', $4) RETURNING *",
    )
    .bind(id)
    .bind(tenant)
    .bind(asset)
    .bind(Json(ladder_spec))
    .fetch_one(conn)
    .await
}

pub async fn get(
    conn: &mut PgConnection,
    tenant: Uuid,
    id: Uuid,
) -> Result<Option<RevisionRow>, sqlx::Error> {
    sqlx::query_as("SELECT * FROM revisions WHERE tenant_id = $1 AND id = $2")
        .bind(tenant)
        .bind(id)
        .fetch_optional(conn)
        .await
}

/// Newest first.
pub async fn list_for_asset(
    conn: &mut PgConnection,
    tenant: Uuid,
    asset: Uuid,
) -> Result<Vec<RevisionRow>, sqlx::Error> {
    sqlx::query_as(
        "SELECT * FROM revisions WHERE tenant_id = $1 AND asset_id = $2 ORDER BY id DESC LIMIT 20",
    )
    .bind(tenant)
    .bind(asset)
    .fetch_all(conn)
    .await
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Transition {
    Applied,
    /// Already in the target state (a retried step): nothing to do.
    AlreadyThere,
    /// The revision is in a state the transition does not start from.
    Refused(String),
    NotFound,
}

/// Compare-and-set state change: applies only from a state that `can_transition`
/// to `to`, and only if no one changed the state in between.
pub async fn transition(
    conn: &mut PgConnection,
    tenant: Uuid,
    id: Uuid,
    to: RevisionState,
    error: Option<&Value>,
) -> Result<Transition, sqlx::Error> {
    let Some(current): Option<String> = sqlx::query_scalar(
        "SELECT state FROM revisions WHERE tenant_id = $1 AND id = $2 FOR UPDATE",
    )
    .bind(tenant)
    .bind(id)
    .fetch_optional(&mut *conn)
    .await?
    else {
        return Ok(Transition::NotFound);
    };
    if current == to.as_str() {
        return Ok(Transition::AlreadyThere);
    }
    let allowed = current
        .parse::<RevisionState>()
        .is_ok_and(|from| from.can_transition(to));
    if !allowed {
        return Ok(Transition::Refused(current));
    }
    sqlx::query(
        "UPDATE revisions
         SET state = $3, error = coalesce($4, error), updated_at = now(),
             committed_at = CASE WHEN $3 = 'committed' THEN now() ELSE committed_at END
         WHERE tenant_id = $1 AND id = $2",
    )
    .bind(tenant)
    .bind(id)
    .bind(to.as_str())
    .bind(error.map(Json))
    .execute(conn)
    .await?;
    Ok(Transition::Applied)
}

pub async fn set_source_version(
    conn: &mut PgConnection,
    tenant: Uuid,
    id: Uuid,
    source_version: &Value,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "UPDATE revisions SET source_version = $3, updated_at = now()
         WHERE tenant_id = $1 AND id = $2",
    )
    .bind(tenant)
    .bind(id)
    .bind(Json(source_version))
    .execute(conn)
    .await
    .map(|_| ())
}

/// Replace a revision's ladder spec (the probe adds the HDR rungs, Phase 4).
pub async fn set_ladder_spec(conn: &mut PgConnection, tenant: Uuid, id: Uuid, spec: &Value) -> Result<(), sqlx::Error> {
    sqlx::query("UPDATE revisions SET ladder_spec = $3, updated_at = now() WHERE tenant_id = $1 AND id = $2")
        .bind(tenant)
        .bind(id)
        .bind(Json(spec))
        .execute(conn)
        .await
        .map(|_| ())
}

/// Phase 4: store a revision's per-title ladder plan in its ladder spec (`per_title`).
pub async fn set_per_title(conn: &mut PgConnection, tenant: Uuid, id: Uuid, plan: &Value) -> Result<(), sqlx::Error> {
    sqlx::query("UPDATE revisions SET ladder_spec = jsonb_set(ladder_spec, '{per_title}', $3), updated_at = now() WHERE tenant_id = $1 AND id = $2")
        .bind(tenant)
        .bind(id)
        .bind(Json(plan))
        .execute(conn)
        .await
        .map(|_| ())
}

/// Record a committed `tessera.json` generation.
pub async fn record_commit(
    conn: &mut PgConnection,
    tenant: Uuid,
    id: Uuid,
    generation: i32,
    checksum: &str,
    rungs: &[String],
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "UPDATE revisions
         SET commit_generation = $3, commit_checksum = $4, rungs_materialized = $5, updated_at = now()
         WHERE tenant_id = $1 AND id = $2",
    )
    .bind(tenant)
    .bind(id)
    .bind(generation)
    .bind(checksum)
    .bind(rungs)
    .execute(conn)
    .await
    .map(|_| ())
}

/// Revisions whose job graph has not finished, across tenants: (tenant, asset, revision).
pub async fn in_flight(conn: &mut PgConnection) -> Result<Vec<(Uuid, Uuid, Uuid)>, sqlx::Error> {
    sqlx::query_as("SELECT tenant_id, asset_id, id FROM tessera_revisions_in_flight()")
        .fetch_all(conn)
        .await
}

/// Insert a revision found committed in storage but missing from D0 (rebuild).
pub async fn insert_recovered(
    conn: &mut PgConnection,
    id: Uuid,
    tenant: Uuid,
    asset: Uuid,
    state: RevisionState,
    ladder_spec: &Value,
    generation: i32,
    checksum: &str,
    rungs: &[String],
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO revisions (id, tenant_id, asset_id, state, ladder_spec, commit_generation,
                                commit_checksum, rungs_materialized, committed_at)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, CASE WHEN $4 = 'committed' THEN now() END)
         ON CONFLICT (id) DO NOTHING",
    )
    .bind(id)
    .bind(tenant)
    .bind(asset)
    .bind(state.as_str())
    .bind(Json(ladder_spec))
    .bind(generation)
    .bind(checksum)
    .bind(rungs)
    .execute(conn)
    .await
    .map(|_| ())
}

/// Superseded revisions past their tenant's grace period: (tenant, asset, revision).
pub async fn purge_due(conn: &mut PgConnection) -> Result<Vec<(Uuid, Uuid, Uuid)>, sqlx::Error> {
    sqlx::query_as("SELECT tenant_id, asset_id, id FROM tessera_purge_due()")
        .fetch_all(conn)
        .await
}

pub async fn mark_purged(conn: &mut PgConnection, tenant: Uuid, id: Uuid) -> Result<(), sqlx::Error> {
    sqlx::query("UPDATE revisions SET purged_at = now() WHERE tenant_id = $1 AND id = $2")
        .bind(tenant)
        .bind(id)
        .execute(conn)
        .await
        .map(|_| ())
}

/// Mark a revision paused (`{code, detail, since}`) or, with `None`, resumed.
pub async fn set_paused(conn: &mut PgConnection, tenant: Uuid, id: Uuid, paused: Option<&Value>) -> Result<(), sqlx::Error> {
    sqlx::query(
        "UPDATE revisions SET paused = CASE WHEN $3::jsonb IS NULL THEN NULL
                                            ELSE jsonb_set($3, '{since}', COALESCE(paused->'since', to_jsonb(now()))) END
         WHERE tenant_id = $1 AND id = $2 AND paused IS DISTINCT FROM $3",
    )
    .bind(tenant)
    .bind(id)
    .bind(paused.map(Json))
    .execute(conn)
    .await
    .map(|_| ())
}

/// The pause marker of a revision, if paused.
pub async fn paused(conn: &mut PgConnection, tenant: Uuid, id: Uuid) -> Result<Option<Value>, sqlx::Error> {
    let v: Option<Option<Json<Value>>> = sqlx::query_scalar("SELECT paused FROM revisions WHERE tenant_id = $1 AND id = $2")
        .bind(tenant)
        .bind(id)
        .fetch_optional(conn)
        .await?;
    Ok(v.flatten().map(|j| j.0))
}
