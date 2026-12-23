//! Phase 5 DRM in the API (design review: `tessera_drm`): content keys made at asset creation, sealed in D0, and the
//! asset's DRM summary. The license endpoints are the edge's (`edge::drm`).

use axum::Json;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use serde::Deserialize;
use serde_json::{Value, json};
use tessera_core::features::Feature;
use tessera_core::vault;
use tessera_db::Tx;
use tessera_drm::{DrmSystem, KeyRequest, ProvidedKey};
use uuid::Uuid;

use crate::auth::AuthContext;
use crate::extract::path_id;
use crate::problem::{FieldError, Problem};
use crate::state::AppState;

/// `drm` of `POST /v1/assets`.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DrmRequest {
    pub systems: Vec<String>,
}

/// A key made for an asset about to be registered.
pub struct Planned {
    pub asset_id: Uuid,
    pub systems: Vec<DrmSystem>,
    pub key: ProvidedKey,
}

impl Planned {
    /// The revision ladder spec's `drm` (no key material).
    pub fn spec(&self) -> Value {
        json!({
            "systems": self.systems.iter().map(|s| s.as_str()).collect::<Vec<_>>(),
            "kid": uuid::Uuid::from_bytes(self.key.kid).to_string(),
            "scheme": "cbcs",
            "provider": self.key.provider,
        })
    }
}

/// Check the request and get a content key from the key provider (CPIX vendor or local).
pub async fn plan(state: &AppState, tenant: Uuid, req: &DrmRequest, spec: &Value) -> Result<Planned, Problem> {
    crate::features::require(state, tenant, Feature::Drm).await?;
    let systems = tessera_drm::parse_systems(&req.systems).map_err(|m| Problem::invalid("asset.invalid", vec![FieldError::new("drm.systems", m)]))?;
    let rungs: Vec<String> = serde_json::from_value(spec["rungs"].clone()).unwrap_or_default();
    if let Some(r) = rungs.iter().find(|r| tessera_encode::ladder::codec_of(r) != tessera_encode::ladder::VideoCodec::H264) {
        return Err(Problem::invalid("asset.invalid", vec![FieldError::new("drm", format!("{r:?}: DRM assets are H.264 only for now (cbcs for AV1 and HEVC is not built yet)"))]));
    }
    let asset_id = tessera_core::ids::new_id();
    let key = state
        .config
        .drm
        .provider
        .content_key(KeyRequest { content_id: &asset_id.to_string(), systems: &systems })
        .await
        .map_err(|e| Problem::new(StatusCode::BAD_GATEWAY, "drm.provider_failed", "Key provider failed").detail(e.to_string()))?;
    Ok(Planned { asset_id, systems, key })
}

/// Seal the planned key with the tenant's data key and store it with the asset (same transaction).
pub async fn store(state: &AppState, tx: &mut Tx, tenant: Uuid, p: &Planned) -> Result<(), Problem> {
    let dek = state.tenant_dek(tx, tenant).await?;
    let kid = Uuid::from_bytes(p.key.kid);
    let sealed = vault::seal(&dek, &tessera_drm::key_aad(tenant, p.asset_id, kid), p.key.key.as_slice());
    let systems: Vec<String> = p.systems.iter().map(|s| s.as_str().to_string()).collect();
    tessera_db::drm::insert(
        tx,
        &tessera_db::drm::NewKey {
            tenant_id: tenant,
            asset_id: p.asset_id,
            kid,
            sealed_key: &sealed,
            iv: &p.key.iv,
            provider: p.key.provider,
            systems: &systems,
            signals: &serde_json::to_value(&p.key.signals).expect("signals serialize"),
        },
    )
    .await?;
    Ok(())
}

/// The asset's content key, opened (license responses).
pub async fn open_key(state: &AppState, tenant: Uuid, asset: Uuid) -> Result<Option<(tessera_db::drm::KeyRow, [u8; 16])>, Problem> {
    let mut tx = state.db.tenant_read_tx(tenant).await?;
    let Some(row) = tessera_db::drm::get(&mut tx, tenant, asset).await? else {
        tx.commit().await?;
        return Ok(None);
    };
    let dek = state.tenant_dek(&mut tx, tenant).await?;
    tx.commit().await?;
    let plain = vault::open(&dek, &tessera_drm::key_aad(tenant, asset, row.kid), &row.sealed_key).map_err(Problem::internal)?;
    let key: [u8; 16] = plain.as_slice().try_into().map_err(|_| Problem::internal("content key is not 16 bytes"))?;
    Ok(Some((row, key)))
}

/// `GET /v1/assets/{id}/drm`: the asset's key id, systems and provider (never the key).
pub async fn get(State(state): State<AppState>, auth: AuthContext, Path(id): Path<String>) -> Result<Json<Value>, Problem> {
    let id = path_id(&id, "asset")?;
    let mut tx = state.db.tenant_read_tx(auth.tenant_id).await?;
    tessera_db::assets::get(&mut tx, auth.tenant_id, id).await?.ok_or_else(|| Problem::not_found("asset"))?;
    let row = tessera_db::drm::get(&mut tx, auth.tenant_id, id).await?;
    tx.commit().await?;
    let row = row.ok_or_else(|| Problem::new(StatusCode::NOT_FOUND, "drm.not_protected", "Not protected").detail("the asset was created without drm"))?;
    let systems: Vec<Value> = row
        .systems
        .iter()
        .filter_map(|s| DrmSystem::parse(s))
        .map(|s| {
            let licensed = !s.commercial() || state.config.drm.licenses.upstream(s).is_some();
            json!({"system": s.as_str(), "key_system": s.key_system(), "system_id": tessera_packager::cenc::uuid_string(&s.system_id()), "license_server": if licensed { "configured" } else { "not_configured" }})
        })
        .collect();
    Ok(Json(json!({"asset_id": id, "kid": row.kid, "scheme": "cbcs", "provider": row.provider, "systems": systems, "signals": row.signals.0})))
}
