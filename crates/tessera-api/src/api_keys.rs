//! `/v1/api-keys`: a tenant manages its own keys.

use axum::Json;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use serde::Deserialize;
use serde_json::{Value, json};
use tessera_db::api_keys::{self, ApiKeyRow};

use crate::auth::{AuthContext, hash_secret, new_key};
use crate::extract::{ApiJson, ApiQuery, PageParams};
use crate::problem::{FieldError, Problem};
use crate::state::AppState;
use crate::ts;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateKey {
    pub name: String,
}

fn view(k: &ApiKeyRow) -> Value {
    json!({
        "id": k.id,
        "name": k.name,
        "created_at": ts(k.created_at),
        "last_used_at": k.last_used_at.map(ts),
        "revoked_at": k.revoked_at.map(ts),
    })
}

pub async fn create(
    State(state): State<AppState>,
    auth: AuthContext,
    ApiJson(body): ApiJson<CreateKey>,
) -> Result<impl IntoResponse, Problem> {
    let name = body.name.trim();
    if name.is_empty() || name.len() > 200 {
        return Err(Problem::invalid(
            "api_key.invalid",
            vec![FieldError::new("name", "must be 1-200 characters")],
        ));
    }
    let (id, secret) = new_key();
    let mut tx = state.db.tenant_tx(auth.tenant_id).await?;
    let row = api_keys::insert(&mut tx, &id, auth.tenant_id, name, &hash_secret(secret.expose()))
        .await?;
    tx.commit().await?;
    let mut v = view(&row);
    // Shown once; only the hash is stored.
    v["secret"] = secret.expose().into();
    v["token"] = format!("{id}.{}", secret.expose()).into();
    Ok((StatusCode::CREATED, Json(v)))
}

pub async fn list(
    State(state): State<AppState>,
    auth: AuthContext,
    ApiQuery(page): ApiQuery<PageParams>,
) -> Result<Json<Value>, Problem> {
    let limit = page.limit();
    let mut tx = state.db.tenant_tx(auth.tenant_id).await?;
    let rows = api_keys::list(&mut tx, auth.tenant_id, page.cursor.as_deref(), limit).await?;
    tx.commit().await?;
    let next = (rows.len() as i64 == limit).then(|| rows.last().map(|r| r.id.clone()));
    Ok(Json(json!({
        "data": rows.iter().map(view).collect::<Vec<_>>(),
        "next_cursor": next.flatten(),
    })))
}

pub async fn revoke(
    State(state): State<AppState>,
    auth: AuthContext,
    Path(id): Path<String>,
) -> Result<Json<Value>, Problem> {
    let mut tx = state.db.tenant_tx(auth.tenant_id).await?;
    let row = api_keys::revoke(&mut tx, auth.tenant_id, &id)
        .await?
        .ok_or_else(|| Problem::not_found("API key"))?;
    tx.commit().await?;
    Ok(Json(view(&row)))
}
