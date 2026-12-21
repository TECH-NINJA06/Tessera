//! A tenant's CDNs (content steering pathways) and their sealed token keys.

use sqlx::{FromRow, PgConnection};
use time::OffsetDateTime;
use uuid::Uuid;

#[derive(Debug, Clone, FromRow)]
pub struct CdnRow {
    pub id: Uuid,
    pub tenant_id: Uuid,
    pub name: String,
    pub base_url: String,
    pub token_type: String,
    pub priority: i32,
    pub weight: i32,
    pub enabled: bool,
    pub created_at: OffsetDateTime,
    pub updated_at: OffsetDateTime,
}

/// A key, still sealed with the tenant's data key.
#[derive(Clone, FromRow)]
pub struct KeyRow {
    pub kid: String,
    pub cdn_id: Uuid,
    pub sealed_key: Vec<u8>,
    pub created_at: OffsetDateTime,
    pub retire_at: Option<OffsetDateTime>,
}

pub struct NewCdn<'a> {
    pub id: Uuid,
    pub name: &'a str,
    pub base_url: &'a str,
    pub token_type: &'a str,
    pub priority: i32,
    pub weight: i32,
    pub enabled: bool,
}

pub async fn insert(conn: &mut PgConnection, tenant: Uuid, c: &NewCdn<'_>) -> Result<CdnRow, sqlx::Error> {
    sqlx::query_as(
        "INSERT INTO cdns (id, tenant_id, name, base_url, token_type, priority, weight, enabled)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8) RETURNING *",
    )
    .bind(c.id)
    .bind(tenant)
    .bind(c.name)
    .bind(c.base_url)
    .bind(c.token_type)
    .bind(c.priority)
    .bind(c.weight)
    .bind(c.enabled)
    .fetch_one(conn)
    .await
}

pub async fn get(conn: &mut PgConnection, tenant: Uuid, id: Uuid) -> Result<Option<CdnRow>, sqlx::Error> {
    sqlx::query_as("SELECT * FROM cdns WHERE tenant_id = $1 AND id = $2")
        .bind(tenant)
        .bind(id)
        .fetch_optional(conn)
        .await
}

/// Every CDN of a tenant, preferred first.
pub async fn list(conn: &mut PgConnection, tenant: Uuid) -> Result<Vec<CdnRow>, sqlx::Error> {
    sqlx::query_as("SELECT * FROM cdns WHERE tenant_id = $1 ORDER BY priority, created_at")
        .bind(tenant)
        .fetch_all(conn)
        .await
}

/// Change routing fields; `None` keeps the current value.
pub async fn update(
    conn: &mut PgConnection,
    tenant: Uuid,
    id: Uuid,
    base_url: Option<&str>,
    priority: Option<i32>,
    weight: Option<i32>,
    enabled: Option<bool>,
) -> Result<Option<CdnRow>, sqlx::Error> {
    sqlx::query_as(
        "UPDATE cdns SET base_url = coalesce($3, base_url), priority = coalesce($4, priority),
                weight = coalesce($5, weight), enabled = coalesce($6, enabled), updated_at = now()
         WHERE tenant_id = $1 AND id = $2 RETURNING *",
    )
    .bind(tenant)
    .bind(id)
    .bind(base_url)
    .bind(priority)
    .bind(weight)
    .bind(enabled)
    .fetch_optional(conn)
    .await
}

pub async fn delete(conn: &mut PgConnection, tenant: Uuid, id: Uuid) -> Result<Option<CdnRow>, sqlx::Error> {
    sqlx::query_as("DELETE FROM cdns WHERE tenant_id = $1 AND id = $2 RETURNING *")
        .bind(tenant)
        .bind(id)
        .fetch_optional(conn)
        .await
}

/// Add a key; the CDN's previous keys keep verifying until `previous_retire_at`
/// (keys already retiring earlier keep their date).
pub async fn add_key(
    conn: &mut PgConnection,
    tenant: Uuid,
    cdn: Uuid,
    kid: &str,
    sealed_key: &[u8],
    previous_retire_at: OffsetDateTime,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "UPDATE cdn_keys SET retire_at = least(coalesce(retire_at, $3), $3)
         WHERE tenant_id = $1 AND cdn_id = $2",
    )
    .bind(tenant)
    .bind(cdn)
    .bind(previous_retire_at)
    .execute(&mut *conn)
    .await?;
    sqlx::query("INSERT INTO cdn_keys (kid, cdn_id, tenant_id, sealed_key) VALUES ($1, $2, $3, $4)")
        .bind(kid)
        .bind(cdn)
        .bind(tenant)
        .bind(sealed_key)
        .execute(conn)
        .await
        .map(|_| ())
}

/// Keys that still verify, newest (the signing key) first.
pub async fn live_keys(conn: &mut PgConnection, tenant: Uuid) -> Result<Vec<KeyRow>, sqlx::Error> {
    sqlx::query_as(
        "SELECT kid, cdn_id, sealed_key, created_at, retire_at FROM cdn_keys
         WHERE tenant_id = $1 AND (retire_at IS NULL OR retire_at > clock_timestamp())
         ORDER BY created_at DESC, kid DESC",
    )
    .bind(tenant)
    .fetch_all(conn)
    .await
}

/// Probe targets of every tenant's enabled CDNs: (id, tenant, base URL).
pub async fn probe_targets(conn: &mut PgConnection) -> Result<Vec<(Uuid, Uuid, String)>, sqlx::Error> {
    sqlx::query_as("SELECT id, tenant_id, base_url FROM tessera_cdn_probe_targets()")
        .fetch_all(conn)
        .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing::TestDb;

    #[tokio::test]
    async fn cdns_keys_rotation_and_isolation() {
        let Some(t) = TestDb::create().await else { return };
        let (a, b) = (Uuid::now_v7(), Uuid::now_v7());
        for tenant in [a, b] {
            sqlx::query("INSERT INTO tenants (id, name, dek_wrapper, wrapped_dek) VALUES ($1, 't', 'local', '\\x00')")
                .bind(tenant)
                .execute(&t.owner)
                .await
                .unwrap();
        }
        let id = Uuid::now_v7();
        let mut tx = t.db.tenant_tx(a).await.unwrap();
        let new = NewCdn { id, name: "cdn-a", base_url: "https://a.example", token_type: "cat", priority: 1, weight: 100, enabled: true };
        insert(&mut tx, a, &new).await.unwrap();
        let soon = OffsetDateTime::now_utc() + time::Duration::hours(1);
        add_key(&mut tx, a, id, "k1", b"sealed1", soon).await.unwrap();
        add_key(&mut tx, a, id, "k2", b"sealed2", soon).await.unwrap();
        let keys = live_keys(&mut tx, a).await.unwrap();
        assert_eq!(keys.iter().map(|k| k.kid.as_str()).collect::<Vec<_>>(), ["k2", "k1"]);
        assert!(keys[0].retire_at.is_none() && keys[1].retire_at.is_some());
        // Rotating again retires k1 now (its earlier date wins over a later one).
        add_key(&mut tx, a, id, "k3", b"sealed3", OffsetDateTime::now_utc() - time::Duration::seconds(1)).await.unwrap();
        assert_eq!(live_keys(&mut tx, a).await.unwrap().len(), 1);
        let row = update(&mut tx, a, id, None, Some(5), None, Some(false)).await.unwrap().unwrap();
        assert_eq!((row.priority, row.weight, row.enabled), (5, 100, false));
        tx.commit().await.unwrap();
        let mut c = t.db.pool().acquire().await.unwrap();
        assert!(probe_targets(&mut c).await.unwrap().is_empty(), "disabled CDNs are not probed");
        drop(c);

        let mut tx = t.db.tenant_tx(b).await.unwrap();
        assert!(list(&mut tx, b).await.unwrap().is_empty());
        assert!(get(&mut tx, a, id).await.unwrap().is_none(), "RLS hides other tenants' CDNs");
        assert!(live_keys(&mut tx, a).await.unwrap().is_empty());
        tx.commit().await.unwrap();
        let mut tx = t.db.tenant_tx(a).await.unwrap();
        update(&mut tx, a, id, None, None, None, Some(true)).await.unwrap();
        tx.commit().await.unwrap();
        let mut c = t.db.pool().acquire().await.unwrap();
        assert_eq!(probe_targets(&mut c).await.unwrap(), [(id, a, "https://a.example".to_string())]);
        drop(c);
        t.cleanup().await;
    }
}
