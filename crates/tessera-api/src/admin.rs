//! Operator actions that run as the migration owner, not through the API:
//! creating tenants (and their first API key) until self-serve signup exists.

use tessera_core::SecretString;
use tessera_core::ids::new_id;
use tessera_core::vault::{DataKey, KeyWrapper};
use tessera_db::sqlx::PgPool;
use tessera_db::{api_keys, tenants};
use uuid::Uuid;

use crate::auth::{hash_secret, new_key};

pub struct CreatedTenant {
    pub tenant_id: Uuid,
    pub key_id: String,
    pub secret: SecretString,
}

/// Create a tenant with a fresh data key, and its first API key.
pub async fn create_tenant(
    owner: &PgPool,
    keys: &KeyWrapper,
    name: &str,
) -> anyhow::Result<CreatedTenant> {
    let tenant_id = new_id();
    let dek = DataKey::generate();
    let wrapped = keys.wrap(tenant_id, &dek).await?;
    drop(dek);
    let (key_id, secret) = new_key();
    let mut tx = owner.begin().await?;
    tenants::insert(
        &mut tx,
        &tenants::NewTenant {
            id: tenant_id,
            name,
            wrapped_dek: &wrapped,
            dek_wrapper: keys.id(),
        },
    )
    .await?;
    api_keys::insert(&mut tx, &key_id, tenant_id, "default", &hash_secret(secret.expose())).await?;
    tx.commit().await?;
    Ok(CreatedTenant {
        tenant_id,
        key_id,
        secret,
    })
}
