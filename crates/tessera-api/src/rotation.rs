//! Key rotation (Phase 3 week 33: "KMS key rotation"), with no downtime:

use axum::Json;
use axum::extract::State;
use serde::Serialize;
use serde_json::{Value, json};
use tessera_core::SecretString;
use tessera_core::vault::{self, DataKey, KeyWrapper};
use tessera_db::sqlx::PgPool;
use tessera_db::{Db, idempotency, keys, webhooks, workers};
use uuid::Uuid;

use crate::auth::AuthContext;
use crate::problem::Problem;
use crate::state::AppState;

#[derive(Debug, Default, Serialize)]
pub struct RewrapReport {
    pub tenants_rewrapped: usize,
    pub tenants_current: usize,
    pub workers_rewrapped: usize,
    /// Wrapped under a key this process does not have: left alone.
    pub unreadable: Vec<Uuid>,
}

/// Rewrap every tenant DEK and worker grant key under `keys`' active key. Runs as
/// the owner (it reads every tenant). Idempotent: a second run rewraps nothing.
pub async fn rewrap_deks(owner: &PgPool, keys: &KeyWrapper) -> anyhow::Result<RewrapReport> {
    let mut report = RewrapReport::default();
    let mut c = owner.acquire().await?;
    for (tenant, wrapper, wrapped) in keys::all_wrapped(&mut c).await? {
        if keys.is_current(&wrapper) {
            report.tenants_current += 1;
            continue;
        }
        match keys.rewrap(&wrapper, tenant, &wrapped).await {
            Ok((id, new)) => {
                // Only if nothing changed it meanwhile (a DEK rotation wraps fresh).
                if keys::set_wrapped(&mut c, tenant, &id, &new, Some(&wrapper)).await? {
                    report.tenants_rewrapped += 1;
                }
            }
            Err(e) => {
                tracing::warn!(%tenant, wrapper, error = %e, "data key not rewrapped");
                report.unreadable.push(tenant);
            }
        }
    }
    for (worker, wrapper, wrapped) in workers::all_wrapped(&mut c).await? {
        if keys.is_current(&wrapper) {
            continue;
        }
        let (id, new) = keys.rewrap(&wrapper, worker, &wrapped).await?;
        workers::set_wrapped(&mut c, worker, &id, &new).await?;
        report.workers_rewrapped += 1;
    }
    Ok(report)
}

#[derive(Debug, Default, Serialize)]
pub struct RotateReport {
    pub connections: usize,
    pub webhook_secrets: usize,
    pub cdn_keys: usize,
    pub idempotent_responses: usize,
    /// Phase 5: DRM content keys.
    pub drm_keys: usize,
}

/// A new data key for `tenant`; every value sealed with the old one is re-sealed in the same transaction, which holds
/// the tenant row, so no reader ever sees a value its data key cannot open.
pub async fn rotate_tenant_dek(db: &Db, keys: &KeyWrapper, tenant: Uuid) -> Result<RotateReport, Problem> {
    let mut tx = db.tenant_tx(tenant).await?;
    let (wrapper, wrapped) = keys::lock_tenant(&mut tx, tenant).await?.ok_or_else(|| Problem::not_found("tenant"))?;
    let old = keys.unwrap(&wrapper, tenant, &wrapped).await?;
    let new = DataKey::generate();
    let mut report = RotateReport::default();
    let reseal = |aad: &[u8], sealed: &[u8]| -> Result<Vec<u8>, Problem> {
        let plain = vault::open(&old, aad, sealed).map_err(|e| Problem::internal(format!("re-sealing: {e}")))?;
        Ok(vault::seal(&new, aad, &plain))
    };
    for (id, sealed) in keys::sealed_connections(&mut tx, tenant).await? {
        let v = reseal(&vault::credentials_aad(tenant, id), &sealed)?;
        keys::set_connection_credentials(&mut tx, tenant, id, &v).await?;
        report.connections += 1;
    }
    for (id, secret, previous) in webhooks::all_secrets(&mut tx, tenant).await? {
        let aad = vault::credentials_aad(tenant, id);
        let s = reseal(&aad, &secret)?;
        let p = previous.map(|p| reseal(&aad, &p)).transpose()?;
        webhooks::set_secrets(&mut tx, tenant, id, &s, p.as_deref()).await?;
        report.webhook_secrets += 1;
    }
    for (kid, sealed) in keys::sealed_cdn_keys(&mut tx, tenant).await? {
        let v = reseal(&crate::cdns::key_aad(tenant, &kid), &sealed)?;
        keys::set_cdn_key(&mut tx, tenant, &kid, &v).await?;
        report.cdn_keys += 1;
    }
    for (asset, kid, sealed) in tessera_db::drm::sealed(&mut tx, tenant).await? {
        let v = reseal(&tessera_drm::key_aad(tenant, asset, kid), &sealed)?;
        tessera_db::drm::set_sealed(&mut tx, tenant, asset, &v).await?;
        report.drm_keys += 1;
    }
    for (key, body) in idempotency::sealed_bodies(&mut tx, tenant).await? {
        let v = reseal(&crate::idempotency::aad(tenant, &key), &body)?;
        idempotency::set_body(&mut tx, tenant, &key, &v).await?;
        report.idempotent_responses += 1;
    }
    let wrapped = keys.wrap(tenant, &new).await?;
    keys::set_wrapped(&mut tx, tenant, keys.id(), &wrapped, None).await?;
    tx.commit().await?;
    tracing::info!(%tenant, connections = report.connections, "tenant data key rotated");
    Ok(report)
}

/// `POST /v1/account/rotate-data-key`: rotate the caller's data key.
pub async fn rotate_data_key(State(state): State<AppState>, auth: AuthContext) -> Result<Json<Value>, Problem> {
    let r = rotate_tenant_dek(&state.db, &state.keys, auth.tenant_id).await?;
    // Opened connections keep their credentials in memory; nothing to drop.
    Ok(Json(json!({"rotated": true, "resealed": r})))
}

/// Register a job worker (owner): its token is shown once; D0 keeps the token's hash
/// and its grant key wrapped by the master key.
pub async fn create_worker(owner: &PgPool, keys: &KeyWrapper, name: &str, region: Option<&str>) -> anyhow::Result<(Uuid, SecretString)> {
    let id = tessera_core::ids::new_id();
    let (token, text) = tessera_workflow::grants::WorkerToken::generate(id);
    let wrapped = keys.wrap(id, &token.grant_key()).await?;
    let mut c = owner.acquire().await?;
    workers::insert(&mut c, id, name, region, &token.verifier(), &wrapped, keys.id()).await?;
    Ok((id, text))
}
