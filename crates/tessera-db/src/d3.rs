//! The streaming copies of Tier B/C revisions in the customer's bucket (Phase 3 week
//! 28; spec: "D3 complete: retention rules, ... Tier C offline serving, eviction
//! metrics"). One row per revision: its bytes and objects as of the last commit, last
//! playback, and eviction.

use sqlx::{FromRow, PgConnection};
use time::OffsetDateTime;
use uuid::Uuid;

#[derive(Debug, Clone, FromRow)]
pub struct D3Revision {
    pub revision_id: Uuid,
    pub tenant_id: Uuid,
    pub asset_id: Uuid,
    pub bytes: i64,
    pub objects: i32,
    pub committed_at: OffsetDateTime,
    pub last_access_at: OffsetDateTime,
    pub evicted_at: Option<OffsetDateTime>,
    pub purged: bool,
    pub evictions: i32,
    pub rematerializations: i32,
}

/// A tenant's streaming copies.
#[derive(Debug, Clone, Copy, FromRow)]
pub struct D3Usage {
    pub bytes: i64,
    pub objects: i64,
    pub revisions: i64,
    pub evicted_revisions: i64,
    /// Evict copies idle this long; `None`: never.
    pub idle_days: Option<i32>,
}

pub async fn usage(conn: &mut PgConnection, tenant: Uuid) -> Result<D3Usage, sqlx::Error> {
    sqlx::query_as(
        "SELECT COALESCE(sum(d.bytes) FILTER (WHERE d.evicted_at IS NULL), 0)::bigint AS bytes,
                COALESCE(sum(d.objects) FILTER (WHERE d.evicted_at IS NULL), 0)::bigint AS objects,
                count(d.revision_id) FILTER (WHERE d.evicted_at IS NULL) AS revisions,
                count(d.revision_id) FILTER (WHERE d.evicted_at IS NOT NULL) AS evicted_revisions,
                t.d3_idle_days AS idle_days
         FROM tenants t LEFT JOIN d3_revisions d ON d.tenant_id = t.id
         WHERE t.id = $1
         GROUP BY t.id",
    )
    .bind(tenant)
    .fetch_one(conn)
    .await
}

/// A commit (or a re-materialization): the revision's exact D3 size, resident.
pub async fn set_resident(conn: &mut PgConnection, tenant: Uuid, asset: Uuid, revision: Uuid, bytes: i64, objects: i32) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO d3_revisions (revision_id, tenant_id, asset_id, bytes, objects, committed_at)
         VALUES ($3, $1, $2, $4, $5, now())
         ON CONFLICT (revision_id) DO UPDATE SET bytes = $4, objects = $5, committed_at = now(),
             rematerializations = d3_revisions.rematerializations + (d3_revisions.evicted_at IS NOT NULL)::int,
             evicted_at = NULL, purged = false, last_access_at = now()
         WHERE d3_revisions.tenant_id = $1",
    )
    .bind(tenant)
    .bind(asset)
    .bind(revision)
    .bind(bytes)
    .bind(objects)
    .execute(conn)
    .await
    .map(|_| ())
}

pub async fn get(conn: &mut PgConnection, tenant: Uuid, revision: Uuid) -> Result<Option<D3Revision>, sqlx::Error> {
    sqlx::query_as("SELECT * FROM d3_revisions WHERE tenant_id = $1 AND revision_id = $2")
        .bind(tenant)
        .bind(revision)
        .fetch_optional(conn)
        .await
}

pub async fn list_for_asset(conn: &mut PgConnection, tenant: Uuid, asset: Uuid) -> Result<Vec<D3Revision>, sqlx::Error> {
    sqlx::query_as("SELECT * FROM d3_revisions WHERE tenant_id = $1 AND asset_id = $2")
        .bind(tenant)
        .bind(asset)
        .fetch_all(conn)
        .await
}

/// Playback: the asset's resident copies were used now.
pub async fn touch(conn: &mut PgConnection, tenant: Uuid, asset: Uuid) -> Result<(), sqlx::Error> {
    sqlx::query("UPDATE d3_revisions SET last_access_at = now() WHERE tenant_id = $1 AND asset_id = $2 AND evicted_at IS NULL")
        .bind(tenant)
        .bind(asset)
        .execute(conn)
        .await
        .map(|_| ())
}

/// Hold a revision's D3 copy for eviction or re-materialization until the
/// transaction ends (across processes).
pub async fn lock(conn: &mut PgConnection, revision: Uuid) -> Result<(), sqlx::Error> {
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended('d3-copy:' || $1::text, 0))").bind(revision).execute(conn).await.map(|_| ())
}

/// The revision's copy was deleted: forget it.
pub async fn release(conn: &mut PgConnection, tenant: Uuid, revision: Uuid) -> Result<(), sqlx::Error> {
    sqlx::query("DELETE FROM d3_revisions WHERE tenant_id = $1 AND revision_id = $2").bind(tenant).bind(revision).execute(conn).await.map(|_| ())
}

/// Whether an evicted copy's objects are gone from D3.
pub async fn set_purged(conn: &mut PgConnection, tenant: Uuid, revision: Uuid, purged: bool) -> Result<(), sqlx::Error> {
    sqlx::query("UPDATE d3_revisions SET purged = $3 WHERE tenant_id = $1 AND revision_id = $2 AND evicted_at IS NOT NULL")
        .bind(tenant)
        .bind(revision)
        .bind(purged)
        .execute(conn)
        .await
        .map(|_| ())
}

/// The revision is no longer served from D3 (its objects are deleted next). Refused
/// when it was played since it was found idle.
pub async fn mark_evicted(conn: &mut PgConnection, tenant: Uuid, revision: Uuid) -> Result<bool, sqlx::Error> {
    let r = sqlx::query(
        "UPDATE d3_revisions SET evicted_at = now(), evictions = evictions + 1
         WHERE tenant_id = $1 AND revision_id = $2 AND evicted_at IS NULL
           AND last_access_at < now() - make_interval(days => (SELECT d3_idle_days FROM tenants WHERE id = $1))",
    )
    .bind(tenant)
    .bind(revision)
    .execute(conn)
    .await?;
    Ok(r.rows_affected() == 1)
}

/// Copies due for idle eviction, across tenants: (tenant, asset, revision, bytes, objects).
pub async fn eviction_due(conn: &mut PgConnection, limit: i32) -> Result<Vec<(Uuid, Uuid, Uuid, i64, i32)>, sqlx::Error> {
    sqlx::query_as("SELECT tenant_id, asset_id, revision_id, bytes, objects FROM tessera_d3_eviction_due($1)")
        .bind(limit)
        .fetch_all(conn)
        .await
}

/// `None`: never evict.
pub async fn set_idle_days(conn: &mut PgConnection, tenant: Uuid, days: Option<i32>) -> Result<(), sqlx::Error> {
    sqlx::query("UPDATE tenants SET d3_idle_days = $2 WHERE id = $1").bind(tenant).bind(days).execute(conn).await.map(|_| ())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing::TestDb;

    /// Sizes at commit, idle eviction only when asked for and once the customer's copy is confirmed, and the write-back queue.
    #[tokio::test]
    async fn eviction_and_the_writeback_queue() {
        let Some(t) = TestDb::create().await else { return };
        let (tenant, conn, asset, rev) = (Uuid::now_v7(), Uuid::now_v7(), Uuid::now_v7(), Uuid::now_v7());
        for q in [
            "INSERT INTO tenants (id, name, dek_wrapper, wrapped_dek) VALUES ($1, 't', 'local', '\\x00')",
            "INSERT INTO connections (id, tenant_id, name, provider, tier, root, options, state) VALUES ($2, $1, 'nas', 'agent', 'C', 'tessera', '{}', 'active')",
            "INSERT INTO assets (id, tenant_id, connection_id, source_path, storage_policy) VALUES ($3, $1, $2, 'media/a.mp4', 'lazy')",
            "INSERT INTO revisions (id, tenant_id, asset_id, state, ladder_spec, commit_generation) VALUES ($4, $1, $3, 'committed', '{}', 2)",
        ] {
            sqlx::query(q).bind(tenant).bind(conn).bind(asset).bind(rev).execute(&t.owner).await.unwrap();
        }
        let mut tx = t.db.tenant_tx(tenant).await.unwrap();
        let u = usage(&mut tx, tenant).await.unwrap();
        assert_eq!((u.bytes, u.idle_days), (0, None));
        set_resident(&mut tx, tenant, asset, rev, 300, 7).await.unwrap();
        assert_eq!(usage(&mut tx, tenant).await.unwrap().bytes, 300);
        tx.commit().await.unwrap();

        // Idle past the tenant's period, but the write-back is not confirmed: kept.
        sqlx::query("UPDATE d3_revisions SET last_access_at = now() - interval '40 days'").execute(&t.owner).await.unwrap();
        let mut c = t.db.pool().acquire().await.unwrap();
        assert!(eviction_due(&mut c, 10).await.unwrap().is_empty());

        // Eviction is off until the tenant sets a period.
        let mut tx = t.db.tenant_tx(tenant).await.unwrap();
        assert!(!mark_evicted(&mut tx, tenant, rev).await.unwrap());
        set_idle_days(&mut tx, tenant, Some(30)).await.unwrap();
        tx.commit().await.unwrap();
        assert!(eviction_due(&mut c, 10).await.unwrap().is_empty());

        // Queue, claim (once), confirm generation 1 while 2 is current: still kept.
        let mut tx = t.db.tenant_tx(tenant).await.unwrap();
        crate::writebacks::enqueue(&mut tx, tenant, asset, rev, conn, 1).await.unwrap();
        tx.commit().await.unwrap();
        let claimed = crate::writebacks::claim(&mut c, 10, 60, None).await.unwrap();
        assert_eq!(claimed, vec![(tenant, rev, asset, conn, 1)]);
        assert!(crate::writebacks::claim(&mut c, 10, 60, None).await.unwrap().is_empty(), "leased");
        let mut tx = t.db.tenant_tx(tenant).await.unwrap();
        // Generation 2 commits while 1 is being copied: it stays pending after.
        crate::writebacks::enqueue(&mut tx, tenant, asset, rev, conn, 2).await.unwrap();
        crate::writebacks::done(&mut tx, tenant, rev, 1, 7, 0, 300).await.unwrap();
        assert_eq!(crate::writebacks::get(&mut tx, tenant, rev).await.unwrap().unwrap().state, "pending");
        tx.commit().await.unwrap();
        assert!(eviction_due(&mut c, 10).await.unwrap().is_empty());
        let (_, _, _, _, g) = crate::writebacks::claim(&mut c, 10, 60, Some(rev)).await.unwrap()[0];
        let mut tx = t.db.tenant_tx(tenant).await.unwrap();
        crate::writebacks::done(&mut tx, tenant, rev, g, 7, 7, 0).await.unwrap();
        assert_eq!(crate::writebacks::get(&mut tx, tenant, rev).await.unwrap().unwrap().state, "done");
        tx.commit().await.unwrap();
        assert_eq!(eviction_due(&mut c, 10).await.unwrap(), vec![(tenant, asset, rev, 300, 7)]);

        // Evicted: off the usage, counted; re-materialized: back, counted.
        let mut tx = t.db.tenant_tx(tenant).await.unwrap();
        assert!(mark_evicted(&mut tx, tenant, rev).await.unwrap());
        assert!(!mark_evicted(&mut tx, tenant, rev).await.unwrap());
        tx.commit().await.unwrap();
        // Still due until its objects are deleted.
        assert_eq!(eviction_due(&mut c, 10).await.unwrap().len(), 1);
        let mut tx = t.db.tenant_tx(tenant).await.unwrap();
        set_purged(&mut tx, tenant, rev, true).await.unwrap();
        tx.commit().await.unwrap();
        assert!(eviction_due(&mut c, 10).await.unwrap().is_empty());
        let mut tx = t.db.tenant_tx(tenant).await.unwrap();
        let u = usage(&mut tx, tenant).await.unwrap();
        assert_eq!((u.bytes, u.evicted_revisions), (0, 1));
        set_resident(&mut tx, tenant, asset, rev, 300, 7).await.unwrap();
        let row = get(&mut tx, tenant, rev).await.unwrap().unwrap();
        assert_eq!((row.evictions, row.rematerializations, row.evicted_at.is_none()), (1, 1, true));
        assert!(!mark_evicted(&mut tx, tenant, rev).await.unwrap(), "just used");
        use crate::usage::{D3_BYTES_EVICTED, D3_BYTES_REMATERIALIZED, D3_OBJECTS_EVICTED, WRITEBACK_BYTES};
        for kind in [D3_BYTES_EVICTED, D3_BYTES_REMATERIALIZED, D3_OBJECTS_EVICTED, WRITEBACK_BYTES] {
            crate::usage::record(&mut tx, tenant, kind, 1.0, Some(asset), Some(rev), None).await.unwrap();
        }
        tx.commit().await.unwrap();
        drop(c);
        t.cleanup().await;
    }
}
