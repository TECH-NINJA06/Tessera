//! Customer-VPC pools (design: `tessera_vpc`): `GET /v1/vpc/pools`, and the operator side: the CA, pool
//! certificates, their rotation and revocation.

use axum::Json;
use axum::extract::State;
use serde_json::{Value, json};
use tessera_core::features::Feature;
use tessera_core::vault::{self, DataKey, KeyWrapper};
use tessera_db::sqlx::PgPool;
use tessera_db::vpc::{self as db, PoolRow};
use tessera_vpc::pki::{self, Ca, Issued};
use uuid::Uuid;

use crate::auth::AuthContext;
use crate::problem::{FieldError, Problem};
use crate::state::AppState;
use crate::ts;

/// The id the CA's data key is wrapped under (the key wrapper binds it like a tenant id).
const CA_KEY_ID: Uuid = Uuid::from_u128(0x7e55_e2a0_0000_4000_8000_0000_0000_c0a1);
const CA_AAD: &[u8] = b"tessera:vpc-ca:v1";

/// The pool a new customer-held connection belongs to: the one named, or the tenant's only active pool.
pub(crate) async fn pool_for_connection(state: &AppState, tenant: Uuid, named: Option<Uuid>) -> Result<Uuid, Problem> {
    crate::features::require(state, tenant, Feature::VpcWorkers).await?;
    let mut tx = state.db.tenant_read_tx(tenant).await?;
    let pools: Vec<PoolRow> = db::list_pools(&mut tx, tenant).await?.into_iter().filter(|p| p.revoked_at.is_none()).collect();
    let allowed = tessera_db::tenants::get(&mut tx, tenant).await?.map(|t| t.regions_allowed).unwrap_or_default();
    tx.commit().await?;
    let invalid = |m: &str| Problem::invalid("connection.invalid_options", vec![FieldError::new("vpc_pool_id", m)]);
    let pool = match named {
        Some(id) => pools.into_iter().find(|p| p.id == id).ok_or_else(|| invalid("no active VPC pool with this id"))?,
        None if pools.len() == 1 => pools.into_iter().next().expect("one pool"),
        None if pools.is_empty() => return Err(invalid("this account has no active VPC pool: ask your operator to create one")),
        None => return Err(invalid("required: this account has several VPC pools")),
    };
    if let Some(r) = &pool.region
        && !tessera_core::region::allows(&allowed, r)
    {
        return Err(crate::regions::not_allowed(r, &allowed));
    }
    Ok(pool.id)
}

fn pool_view(p: &PoolRow, certs: &[db::CertRow]) -> Value {
    json!({
        "id": p.id,
        "name": p.name,
        "region": p.region,
        "state": if p.revoked_at.is_some() { "revoked" } else { "active" },
        "connected_workers": tessera_vpc::gateway::connected(p.id),
        "last_seen_at": p.last_seen_at.map(ts),
        "created_at": ts(p.created_at),
        "revoked_at": p.revoked_at.map(ts),
        "certificates": certs.iter().filter(|c| c.pool_id == p.id).map(|c| json!({
            "id": c.id,
            "fingerprint_sha256": hex::encode(&c.fingerprint),
            "not_after": ts(c.not_after),
            "created_at": ts(c.created_at),
            "revoked_at": c.revoked_at.map(ts),
        })).collect::<Vec<_>>(),
    })
}

/// `GET /v1/vpc/pools`: the tenant's VPC worker pools, their certificates and connected workers.
pub async fn list(State(state): State<AppState>, auth: AuthContext) -> Result<Json<Value>, Problem> {
    crate::features::require(&state, auth.tenant_id, Feature::VpcWorkers).await?;
    let mut tx = state.db.tenant_read_tx(auth.tenant_id).await?;
    let pools = db::list_pools(&mut tx, auth.tenant_id).await?;
    let certs = db::list_certs(&mut tx, auth.tenant_id).await?;
    tx.commit().await?;
    Ok(Json(json!({"data": pools.iter().map(|p| pool_view(p, &certs)).collect::<Vec<_>>()})))
}

/// Operators: the VPC CA, created (and stored sealed under the master key) on first use.
pub async fn load_or_create_ca(owner: &PgPool, keys: &KeyWrapper) -> anyhow::Result<Ca> {
    let mut c = owner.acquire().await?;
    let row = match db::get_ca(&mut c).await? {
        Some(r) => r,
        None => {
            let ca = Ca::generate()?;
            let dek = DataKey::generate();
            let row = db::CaRow {
                cert_pem: ca.cert_pem.clone(),
                key_sealed: vault::seal(&dek, CA_AAD, ca.key_pem().as_bytes()),
                dek_wrapped: keys.wrap(CA_KEY_ID, &dek).await?,
                key_wrapper: keys.id().to_string(),
            };
            db::put_ca(&mut c, &row).await?
        }
    };
    let dek = keys.unwrap(&row.key_wrapper, CA_KEY_ID, &row.dek_wrapped).await?;
    let key = vault::open(&dek, CA_AAD, &row.key_sealed)?;
    Ca::from_pem(&row.cert_pem, std::str::from_utf8(&key)?)
}

/// Operators: the gateway's server certificate for `names` (its DNS names or addresses).
pub async fn issue_gateway_cert(owner: &PgPool, keys: &KeyWrapper, names: Vec<String>) -> anyhow::Result<(String, Issued)> {
    let ca = load_or_create_ca(owner, keys).await?;
    let issued = ca.issue_server(names, pki::SERVER_VALIDITY)?;
    Ok((ca.cert_pem, issued))
}

/// A new pool, or a pool's new certificate: the PEMs its workers mount (the key is shown once).
pub struct PoolCert {
    pub pool: PoolRow,
    pub ca_pem: String,
    pub cert: Issued,
}

async fn issue_for(owner: &PgPool, keys: &KeyWrapper, pool: PoolRow, validity: time::Duration) -> anyhow::Result<PoolCert> {
    let ca = load_or_create_ca(owner, keys).await?;
    let cert = ca.issue_client(pool.id, validity)?;
    let mut c = owner.acquire().await?;
    db::insert_cert(&mut c, cert.serial, &pool, &cert.fingerprint, cert.not_after).await?;
    Ok(PoolCert { pool, ca_pem: ca.cert_pem, cert })
}

/// Operators: register a tenant's VPC pool and issue its first certificate. Needs `vpc_workers` on for the tenant.
pub async fn create_pool(owner: &PgPool, keys: &KeyWrapper, tenant: Uuid, name: &str, region: Option<&str>, validity: time::Duration) -> anyhow::Result<PoolCert> {
    let mut c = owner.acquire().await?;
    anyhow::ensure!(
        tessera_db::features::enabled(&mut c, tenant, Feature::VpcWorkers).await?,
        "vpc_workers is not enabled for tenant {tenant} (tessera-api admin feature --tenant {tenant} --feature vpc_workers)"
    );
    let pool = db::insert_pool(&mut c, tessera_core::ids::new_id(), tenant, name, region).await?;
    drop(c);
    issue_for(owner, keys, pool, validity).await
}

/// Operators: a new certificate for a pool, next to its current ones (revoke those with `revoke_others` once the
/// workers run with the new one).
pub async fn rotate_cert(owner: &PgPool, keys: &KeyWrapper, pool: Uuid, revoke_others: bool, validity: time::Duration) -> anyhow::Result<PoolCert> {
    let mut c = owner.acquire().await?;
    let row = db::pool_by_id(&mut c, pool).await?.ok_or_else(|| anyhow::anyhow!("no VPC pool {pool}"))?;
    anyhow::ensure!(row.revoked_at.is_none(), "VPC pool {pool} is revoked");
    drop(c);
    let issued = issue_for(owner, keys, row, validity).await?;
    if revoke_others {
        let mut c = owner.acquire().await?;
        db::revoke_certs_except(&mut c, pool, issued.cert.serial).await?;
    }
    Ok(issued)
}
