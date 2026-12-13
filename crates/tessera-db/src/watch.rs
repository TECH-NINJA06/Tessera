//! Watch folders and the files their change feeds have seen (Phase 2 week 21).

use serde_json::Value;
use sqlx::types::Json;
use sqlx::{FromRow, PgConnection};
use time::OffsetDateTime;
use uuid::Uuid;

#[derive(Debug, Clone, FromRow)]
pub struct WatchFolderRow {
    pub id: Uuid,
    pub tenant_id: Uuid,
    pub connection_id: Uuid,
    pub path: String,
    pub feed: String,
    pub recursive: bool,
    pub storage_policy: Option<String>,
    pub ladder: Option<Json<Value>>,
    pub settle_seconds: i32,
    pub cursor: Option<Json<Value>>,
    pub state: String,
    pub last_polled_at: Option<OffsetDateTime>,
    pub last_error: Option<Json<Value>>,
    pub created_at: OffsetDateTime,
    pub updated_at: OffsetDateTime,
    pub deleted_at: Option<OffsetDateTime>,
}

pub struct NewWatchFolder<'a> {
    pub id: Uuid,
    pub tenant_id: Uuid,
    pub connection_id: Uuid,
    pub path: &'a str,
    pub feed: &'a str,
    pub recursive: bool,
    pub storage_policy: Option<&'a str>,
    pub ladder: &'a Value,
    pub settle_seconds: i32,
}

pub async fn insert(conn: &mut PgConnection, w: &NewWatchFolder<'_>) -> Result<WatchFolderRow, sqlx::Error> {
    sqlx::query_as(
        "INSERT INTO watch_folders (id, tenant_id, connection_id, path, feed, recursive, storage_policy, ladder, settle_seconds, state)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, 'active') RETURNING *",
    )
    .bind(w.id)
    .bind(w.tenant_id)
    .bind(w.connection_id)
    .bind(w.path)
    .bind(w.feed)
    .bind(w.recursive)
    .bind(w.storage_policy)
    .bind(Json(w.ladder))
    .bind(w.settle_seconds)
    .fetch_one(conn)
    .await
}

pub async fn get(conn: &mut PgConnection, tenant: Uuid, id: Uuid) -> Result<Option<WatchFolderRow>, sqlx::Error> {
    sqlx::query_as("SELECT * FROM watch_folders WHERE tenant_id = $1 AND id = $2 AND state <> 'deleted'")
        .bind(tenant)
        .bind(id)
        .fetch_optional(conn)
        .await
}

pub async fn list(conn: &mut PgConnection, tenant: Uuid, after: Option<Uuid>, limit: i64) -> Result<Vec<WatchFolderRow>, sqlx::Error> {
    sqlx::query_as(
        "SELECT * FROM watch_folders WHERE tenant_id = $1 AND state <> 'deleted' AND ($2::uuid IS NULL OR id > $2)
         ORDER BY id LIMIT $3",
    )
    .bind(tenant)
    .bind(after)
    .bind(limit)
    .fetch_all(conn)
    .await
}

pub async fn delete(conn: &mut PgConnection, tenant: Uuid, id: Uuid) -> Result<Option<WatchFolderRow>, sqlx::Error> {
    sqlx::query_as(
        "UPDATE watch_folders SET state = 'deleted', deleted_at = now(), updated_at = now()
         WHERE tenant_id = $1 AND id = $2 AND state <> 'deleted' RETURNING *",
    )
    .bind(tenant)
    .bind(id)
    .fetch_optional(conn)
    .await
}

/// Active watch folders not polled for `every_seconds`, across tenants.
pub async fn due(conn: &mut PgConnection, every_seconds: i32) -> Result<Vec<(Uuid, Uuid)>, sqlx::Error> {
    sqlx::query_as("SELECT tenant_id, id FROM tessera_watch_due($1)")
        .bind(every_seconds)
        .fetch_all(conn)
        .await
}

pub async fn polled(
    conn: &mut PgConnection,
    tenant: Uuid,
    id: Uuid,
    cursor: Option<&Value>,
    error: Option<&Value>,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "UPDATE watch_folders SET last_polled_at = now(), cursor = coalesce($3, cursor), last_error = $4, updated_at = now()
         WHERE tenant_id = $1 AND id = $2",
    )
    .bind(tenant)
    .bind(id)
    .bind(cursor.map(Json))
    .bind(error.map(Json))
    .execute(conn)
    .await
    .map(|_| ())
}

#[derive(Debug, Clone, FromRow)]
pub struct WatchItemRow {
    pub watch_folder_id: Uuid,
    pub tenant_id: Uuid,
    pub key: String,
    pub version: Option<String>,
    pub size: Option<i64>,
    pub first_seen_at: OffsetDateTime,
    pub stable_since: OffsetDateTime,
    pub baseline: bool,
    pub asset_id: Option<Uuid>,
    pub registered_version: Option<String>,
    pub registered_at: Option<OffsetDateTime>,
}

/// Record that the feed saw `key` at (`version`, `size`). A change restarts the
/// settle clock. `baseline`: seen when the folder started (not to be ingested).
pub async fn observe(
    conn: &mut PgConnection,
    tenant: Uuid,
    folder: Uuid,
    key: &str,
    version: Option<&str>,
    size: Option<i64>,
    baseline: bool,
) -> Result<WatchItemRow, sqlx::Error> {
    sqlx::query_as(
        "INSERT INTO watch_items (watch_folder_id, tenant_id, key, version, size, baseline)
         VALUES ($1, $2, $3, $4, $5, $6)
         ON CONFLICT (watch_folder_id, key) DO UPDATE
           SET version = EXCLUDED.version, size = EXCLUDED.size,
               stable_since = CASE WHEN watch_items.version IS DISTINCT FROM EXCLUDED.version
                                     OR watch_items.size IS DISTINCT FROM EXCLUDED.size
                                   THEN now() ELSE watch_items.stable_since END,
               baseline = watch_items.baseline AND watch_items.version IS NOT DISTINCT FROM EXCLUDED.version
         RETURNING *",
    )
    .bind(folder)
    .bind(tenant)
    .bind(key)
    .bind(version)
    .bind(size)
    .bind(baseline)
    .fetch_one(conn)
    .await
}

pub async fn registered(
    conn: &mut PgConnection,
    tenant: Uuid,
    folder: Uuid,
    key: &str,
    asset: Uuid,
    version: Option<&str>,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "UPDATE watch_items SET asset_id = $4, registered_version = $5, registered_at = now()
         WHERE tenant_id = $1 AND watch_folder_id = $2 AND key = $3",
    )
    .bind(tenant)
    .bind(folder)
    .bind(key)
    .bind(asset)
    .bind(version)
    .execute(conn)
    .await
    .map(|_| ())
}

/// The most recent items of a folder (for `GET /v1/watch-folders/{id}`).
pub async fn items(conn: &mut PgConnection, tenant: Uuid, folder: Uuid, limit: i64) -> Result<Vec<WatchItemRow>, sqlx::Error> {
    sqlx::query_as(
        "SELECT * FROM watch_items WHERE tenant_id = $1 AND watch_folder_id = $2
         ORDER BY first_seen_at DESC LIMIT $3",
    )
    .bind(tenant)
    .bind(folder)
    .bind(limit)
    .fetch_all(conn)
    .await
}

pub async fn set_asset_watch_folder(conn: &mut PgConnection, tenant: Uuid, asset: Uuid, folder: Uuid) -> Result<(), sqlx::Error> {
    sqlx::query("UPDATE assets SET watch_folder_id = $3 WHERE tenant_id = $1 AND id = $2")
        .bind(tenant)
        .bind(asset)
        .bind(folder)
        .execute(conn)
        .await
        .map(|_| ())
}
