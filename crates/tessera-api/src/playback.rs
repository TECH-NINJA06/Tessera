//! `/v1/playback-ids` and `/v1/signing-keys` (spec: "POST /v1/playback-ids: create a public or signed playback ID";
//! "Playback: Ed25519 JWS tokens ... public and signed playback IDs").

use axum::Json;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use rand::Rng;
use serde::Deserialize;
use serde_json::{Value, json};
use tessera_core::PlaybackPolicy;
use tessera_db::playback::{self, PlaybackIdRow, SigningKeyRow};
use tessera_db::assets;
use uuid::Uuid;

use crate::auth::AuthContext;
use crate::extract::ApiJson;
use crate::problem::{FieldError, Problem};
use crate::state::AppState;
use crate::ts;

/// 24 random alphanumerics (~143 bits): unguessable, URL-safe, case-sensitive.
pub fn new_playback_id() -> String {
    const ALPHABET: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";
    let mut rng = rand::rng();
    (0..24)
        .map(|_| ALPHABET[rng.random_range(0..ALPHABET.len())] as char)
        .collect()
}

pub fn playback_view(state: &AppState, p: &PlaybackIdRow) -> Value {
    let base = state.config.edge_base_url.clone().unwrap_or_default();
    json!({
        "id": p.id,
        "asset_id": p.asset_id,
        "policy": p.policy,
        "allowed_origins": p.allowed_origins,
        "hls_url": format!("{base}/{}.m3u8", p.id),
        "dash_url": format!("{base}/{}.mpd", p.id),
        "thumbnail_url": format!("{base}/{}/thumbnail.jpg", p.id),
        "storyboard_url": format!("{base}/{}/storyboard.vtt", p.id),
        "created_at": ts(p.created_at),
        "disabled_at": p.disabled_at.map(ts),
        "clip_id": p.clip_id,
    })
}

/// `allowed_origins` must be at most 50 origins like `https://example.com`.
pub fn origin_errors(origins: &[String]) -> Vec<FieldError> {
    let mut errs = vec![];
    for o in origins {
        let ok = url::Url::parse(o).is_ok_and(|u| {
            matches!(u.scheme(), "https" | "http") && u.path() == "/" && !o.ends_with('/')
        });
        if !ok {
            errs.push(FieldError::new("allowed_origins", format!("{o:?} is not an origin like https://example.com")));
        }
    }
    if origins.len() > 50 {
        errs.push(FieldError::new("allowed_origins", "at most 50"));
    }
    errs
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreatePlaybackId {
    pub asset_id: Uuid,
    pub policy: PlaybackPolicy,
    #[serde(default)]
    pub allowed_origins: Vec<String>,
}

pub async fn create(
    State(state): State<AppState>,
    auth: AuthContext,
    ApiJson(req): ApiJson<CreatePlaybackId>,
) -> Result<impl IntoResponse, Problem> {
    let errs = origin_errors(&req.allowed_origins);
    if !errs.is_empty() {
        return Err(Problem::invalid("playback_id.invalid", errs));
    }
    crate::accounts::require_verified(&state, auth.tenant_id).await?;
    let mut tx = state.db.tenant_tx(auth.tenant_id).await?;
    if assets::get(&mut tx, auth.tenant_id, req.asset_id).await?.is_none() {
        return Err(Problem::invalid(
            "playback_id.invalid",
            vec![FieldError::new("asset_id", "no such asset")],
        ));
    }
    let row = playback::insert(
        &mut tx,
        &new_playback_id(),
        auth.tenant_id,
        req.asset_id,
        req.policy.as_str(),
        &req.allowed_origins,
    )
    .await?;
    tx.commit().await?;
    save_record(&state, auth.tenant_id, req.asset_id).await;
    Ok((StatusCode::CREATED, Json(playback_view(&state, &row))))
}

pub async fn get(
    State(state): State<AppState>,
    auth: AuthContext,
    Path(id): Path<String>,
) -> Result<Json<Value>, Problem> {
    let mut tx = state.db.tenant_tx(auth.tenant_id).await?;
    let row = playback::get(&mut tx, auth.tenant_id, &id)
        .await?
        .ok_or_else(|| Problem::not_found("playback ID"))?;
    tx.commit().await?;
    Ok(Json(playback_view(&state, &row)))
}

pub async fn disable(
    State(state): State<AppState>,
    auth: AuthContext,
    Path(id): Path<String>,
) -> Result<Json<Value>, Problem> {
    let mut tx = state.db.tenant_tx(auth.tenant_id).await?;
    let row = playback::disable(&mut tx, auth.tenant_id, &id)
        .await?
        .ok_or_else(|| Problem::not_found("playback ID"))?;
    tx.commit().await?;
    state.edge_cache.invalidate();
    save_record(&state, auth.tenant_id, row.asset_id).await;
    Ok(Json(playback_view(&state, &row)))
}

/// Keep the asset record in the customer's bucket current, so a D0 rebuilt from storage serves the same playback URLs
/// (week 34). D0 stays authoritative: a failed write is logged and the next change rewrites the whole record.
async fn save_record(state: &AppState, tenant: Uuid, asset: Uuid) {
    if let Err(e) = tessera_workflow::recovery::save_asset_record(&state.db, &state.keys, tenant, asset).await {
        tracing::warn!(%asset, error = %e, "asset record not written to storage");
    }
}

fn key_view(k: &SigningKeyRow) -> Value {
    json!({
        "id": k.id,
        "public_key": base64::Engine::encode(&base64::engine::general_purpose::URL_SAFE_NO_PAD, &k.public_key),
        "created_at": ts(k.created_at),
        "revoked_at": k.revoked_at.map(ts),
    })
}

pub async fn create_signing_key(
    State(state): State<AppState>,
    auth: AuthContext,
) -> Result<impl IntoResponse, Problem> {
    let (private, public) = tessera_tokens::generate_signing_key();
    let pk = tessera_tokens::decode_public_key(&public).ok_or_else(|| Problem::internal("key encoding"))?;
    let id = format!("sk_{}", tessera_core::ids::random_hex(10));
    let mut tx = state.db.tenant_tx(auth.tenant_id).await?;
    let row = playback::insert_signing_key(&mut tx, &id, auth.tenant_id, &pk).await?;
    tx.commit().await?;
    let mut v = key_view(&row);
    // Shown once; Tessera keeps only the public key.
    v["private_key"] = private.into();
    Ok((StatusCode::CREATED, Json(v)))
}

pub async fn list_signing_keys(
    State(state): State<AppState>,
    auth: AuthContext,
) -> Result<Json<Value>, Problem> {
    let mut tx = state.db.tenant_tx(auth.tenant_id).await?;
    let rows = playback::list_signing_keys(&mut tx, auth.tenant_id).await?;
    tx.commit().await?;
    Ok(Json(json!({"data": rows.iter().map(key_view).collect::<Vec<_>>(), "next_cursor": null})))
}

pub async fn revoke_signing_key(
    State(state): State<AppState>,
    auth: AuthContext,
    Path(id): Path<String>,
) -> Result<Json<Value>, Problem> {
    let mut tx = state.db.tenant_tx(auth.tenant_id).await?;
    let row = playback::revoke_signing_key(&mut tx, auth.tenant_id, &id)
        .await?
        .ok_or_else(|| Problem::not_found("signing key"))?;
    tx.commit().await?;
    state.edge_cache.invalidate();
    Ok(Json(key_view(&row)))
}
