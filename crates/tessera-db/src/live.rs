//! Live streams (Phase 5): streams with hashed stream keys, their ingest sessions, live playback ids.

use serde_json::Value;
use sqlx::types::Json;
use sqlx::{FromRow, PgConnection};
use time::OffsetDateTime;
use uuid::Uuid;

#[derive(Debug, Clone, FromRow)]
pub struct LiveStreamRow {
    pub id: Uuid,
    pub tenant_id: Uuid,
    pub name: String,
    pub connection_id: Uuid,
    pub ladder: Vec<String>,
    pub latency_mode: String,
    pub dvr_window_s: i32,
    pub record: bool,
    pub key_hash: Vec<u8>,
    pub key_hint: String,
    pub key_rotated_at: OffsetDateTime,
    pub state: String,
    pub created_at: OffsetDateTime,
    pub updated_at: OffsetDateTime,
}

pub struct NewLiveStream<'a> {
    pub id: Uuid,
    pub tenant_id: Uuid,
    pub name: &'a str,
    pub connection_id: Uuid,
    pub ladder: &'a [String],
    pub latency_mode: &'a str,
    pub dvr_window_s: i32,
    pub record: bool,
    pub key_hash: &'a [u8; 32],
    pub key_hint: &'a str,
}

pub async fn insert(conn: &mut PgConnection, s: &NewLiveStream<'_>) -> Result<LiveStreamRow, sqlx::Error> {
    sqlx::query_as(
        "INSERT INTO live_streams (id, tenant_id, name, connection_id, ladder, latency_mode, dvr_window_s, record, key_hash, key_hint)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10) RETURNING *",
    )
    .bind(s.id)
    .bind(s.tenant_id)
    .bind(s.name)
    .bind(s.connection_id)
    .bind(s.ladder)
    .bind(s.latency_mode)
    .bind(s.dvr_window_s)
    .bind(s.record)
    .bind(&s.key_hash[..])
    .bind(s.key_hint)
    .fetch_one(conn)
    .await
}

pub async fn get(conn: &mut PgConnection, tenant: Uuid, id: Uuid) -> Result<Option<LiveStreamRow>, sqlx::Error> {
    sqlx::query_as("SELECT * FROM live_streams WHERE tenant_id = $1 AND id = $2")
        .bind(tenant)
        .bind(id)
        .fetch_optional(conn)
        .await
}

pub async fn list(conn: &mut PgConnection, tenant: Uuid, after: Option<Uuid>, limit: i64) -> Result<Vec<LiveStreamRow>, sqlx::Error> {
    sqlx::query_as("SELECT * FROM live_streams WHERE tenant_id = $1 AND ($2::uuid IS NULL OR id > $2) ORDER BY id LIMIT $3")
        .bind(tenant)
        .bind(after)
        .bind(limit)
        .fetch_all(conn)
        .await
}

/// Delete a stream; its sessions and live playback ids go with it (recordings stay: they are assets).
pub async fn delete(conn: &mut PgConnection, tenant: Uuid, id: Uuid) -> Result<Option<LiveStreamRow>, sqlx::Error> {
    sqlx::query_as("DELETE FROM live_streams WHERE tenant_id = $1 AND id = $2 RETURNING *")
        .bind(tenant)
        .bind(id)
        .fetch_optional(conn)
        .await
}

/// Replace the stream key (the old one stops authenticating new connections at once).
pub async fn rotate_key(conn: &mut PgConnection, tenant: Uuid, id: Uuid, hash: &[u8; 32], hint: &str) -> Result<Option<LiveStreamRow>, sqlx::Error> {
    sqlx::query_as(
        "UPDATE live_streams SET key_hash = $3, key_hint = $4, key_rotated_at = now(), updated_at = now()
         WHERE tenant_id = $1 AND id = $2 RETURNING *",
    )
    .bind(tenant)
    .bind(id)
    .bind(&hash[..])
    .bind(hint)
    .fetch_optional(conn)
    .await
}

pub async fn set_state(conn: &mut PgConnection, tenant: Uuid, id: Uuid, state: &str) -> Result<(), sqlx::Error> {
    sqlx::query("UPDATE live_streams SET state = $3, updated_at = now() WHERE tenant_id = $1 AND id = $2")
        .bind(tenant)
        .bind(id)
        .bind(state)
        .execute(conn)
        .await
        .map(|_| ())
}

/// The worker's key check, before the tenant is known: (tenant, stream).
pub async fn lookup_key(conn: &mut PgConnection, hash: &[u8; 32]) -> Result<Option<(Uuid, Uuid)>, sqlx::Error> {
    sqlx::query_as("SELECT tenant_id, live_stream_id FROM tessera_live_key_lookup($1)")
        .bind(&hash[..])
        .fetch_optional(conn)
        .await
}

#[derive(Debug, Clone, FromRow)]
pub struct LiveSessionRow {
    pub id: Uuid,
    pub tenant_id: Uuid,
    pub live_stream_id: Uuid,
    pub asset_id: Uuid,
    pub revision_id: Uuid,
    pub protocol: String,
    pub worker: String,
    pub state: String,
    pub record: bool,
    pub started_at: OffsetDateTime,
    pub live_at: Option<OffsetDateTime>,
    pub ended_at: Option<OffsetDateTime>,
    pub recorded_at: Option<OffsetDateTime>,
    pub duration_s: Option<f64>,
    pub stats: Json<Value>,
    pub error: Option<Json<Value>>,
}

pub struct NewSession<'a> {
    pub id: Uuid,
    pub tenant_id: Uuid,
    pub live_stream_id: Uuid,
    pub asset_id: Uuid,
    pub revision_id: Uuid,
    pub protocol: &'a str,
    pub worker: &'a str,
    pub record: bool,
}

/// Open a session; `None` if the stream already has one open (another encoder is connected).
pub async fn open_session(conn: &mut PgConnection, s: &NewSession<'_>) -> Result<Option<LiveSessionRow>, sqlx::Error> {
    sqlx::query_as(
        "INSERT INTO live_sessions (id, tenant_id, live_stream_id, asset_id, revision_id, protocol, worker, record)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
         ON CONFLICT (live_stream_id) WHERE state IN ('connected', 'live') DO NOTHING RETURNING *",
    )
    .bind(s.id)
    .bind(s.tenant_id)
    .bind(s.live_stream_id)
    .bind(s.asset_id)
    .bind(s.revision_id)
    .bind(s.protocol)
    .bind(s.worker)
    .bind(s.record)
    .fetch_optional(conn)
    .await
}

pub async fn get_session(conn: &mut PgConnection, tenant: Uuid, id: Uuid) -> Result<Option<LiveSessionRow>, sqlx::Error> {
    sqlx::query_as("SELECT * FROM live_sessions WHERE tenant_id = $1 AND id = $2")
        .bind(tenant)
        .bind(id)
        .fetch_optional(conn)
        .await
}

/// A stream's sessions, newest first.
pub async fn sessions(conn: &mut PgConnection, tenant: Uuid, stream: Uuid, limit: i64) -> Result<Vec<LiveSessionRow>, sqlx::Error> {
    sqlx::query_as("SELECT * FROM live_sessions WHERE tenant_id = $1 AND live_stream_id = $2 ORDER BY started_at DESC, id DESC LIMIT $3")
        .bind(tenant)
        .bind(stream)
        .bind(limit)
        .fetch_all(conn)
        .await
}

/// The first media is out: the session (and its stream) is live.
pub async fn mark_live(conn: &mut PgConnection, tenant: Uuid, session: Uuid) -> Result<(), sqlx::Error> {
    sqlx::query("UPDATE live_sessions SET state = 'live', live_at = now() WHERE tenant_id = $1 AND id = $2 AND state = 'connected'")
        .bind(tenant)
        .bind(session)
        .execute(conn)
        .await
        .map(|_| ())
}

/// The encoder went away (or the stream was stopped): `ended`, or `failed` with an error.
pub async fn end_session(conn: &mut PgConnection, tenant: Uuid, session: Uuid, duration_s: f64, stats: &Value, error: Option<&Value>) -> Result<(), sqlx::Error> {
    sqlx::query(
        "UPDATE live_sessions SET state = CASE WHEN $5::jsonb IS NULL THEN 'ended' ELSE 'failed' END,
             ended_at = coalesce(ended_at, now()), duration_s = $3, stats = $4, error = $5
         WHERE tenant_id = $1 AND id = $2",
    )
    .bind(tenant)
    .bind(session)
    .bind(duration_s)
    .bind(Json(stats))
    .bind(error.map(Json))
    .execute(conn)
    .await
    .map(|_| ())
}

/// The recording is committed: the session's revision becomes the asset's current, playable revision.
pub async fn commit_recording(conn: &mut PgConnection, tenant: Uuid, s: &LiveSessionRow, checksum: &str, rungs: &[String], metadata: &Value) -> Result<(), sqlx::Error> {
    sqlx::query(
        "UPDATE revisions SET state = 'committed', committed_at = now(), updated_at = now(),
             commit_generation = 1, commit_checksum = $3, rungs_materialized = $4
         WHERE tenant_id = $1 AND id = $2 AND state = 'pending'",
    )
    .bind(tenant)
    .bind(s.revision_id)
    .bind(checksum)
    .bind(rungs)
    .execute(&mut *conn)
    .await?;
    sqlx::query("UPDATE assets SET current_revision_id = $3, metadata = $4, updated_at = now() WHERE tenant_id = $1 AND id = $2")
        .bind(tenant)
        .bind(s.asset_id)
        .bind(s.revision_id)
        .bind(Json(metadata))
        .execute(&mut *conn)
        .await?;
    sqlx::query("UPDATE live_sessions SET state = 'recorded', recorded_at = now() WHERE tenant_id = $1 AND id = $2")
        .bind(tenant)
        .bind(s.id)
        .execute(conn)
        .await
        .map(|_| ())
}

/// No recording (or it failed): the session's revision is `failed`.
pub async fn fail_revision(conn: &mut PgConnection, tenant: Uuid, revision: Uuid, error: &Value) -> Result<(), sqlx::Error> {
    sqlx::query("UPDATE revisions SET state = 'failed', error = $3, updated_at = now() WHERE tenant_id = $1 AND id = $2 AND state = 'pending'")
        .bind(tenant)
        .bind(revision)
        .bind(Json(error))
        .execute(conn)
        .await
        .map(|_| ())
}

/// Sessions a worker left open (it stopped mid-stream): (tenant, session).
pub async fn sessions_of_worker(conn: &mut PgConnection, worker: &str) -> Result<Vec<(Uuid, Uuid)>, sqlx::Error> {
    sqlx::query_as("SELECT tenant_id, id FROM tessera_live_sessions_of($1)")
        .bind(worker)
        .fetch_all(conn)
        .await
}

#[derive(Debug, Clone, FromRow)]
pub struct LivePlaybackIdRow {
    pub id: String,
    pub tenant_id: Uuid,
    pub live_stream_id: Uuid,
    pub policy: String,
    pub allowed_origins: Vec<String>,
    pub created_at: OffsetDateTime,
    pub disabled_at: Option<OffsetDateTime>,
}

pub async fn insert_playback_id(
    conn: &mut PgConnection,
    id: &str,
    tenant: Uuid,
    stream: Uuid,
    policy: &str,
    allowed_origins: &[String],
) -> Result<LivePlaybackIdRow, sqlx::Error> {
    sqlx::query_as(
        "INSERT INTO live_playback_ids (id, tenant_id, live_stream_id, policy, allowed_origins) VALUES ($1, $2, $3, $4, $5) RETURNING *",
    )
    .bind(id)
    .bind(tenant)
    .bind(stream)
    .bind(policy)
    .bind(allowed_origins)
    .fetch_one(conn)
    .await
}

pub async fn playback_ids(conn: &mut PgConnection, tenant: Uuid, stream: Uuid) -> Result<Vec<LivePlaybackIdRow>, sqlx::Error> {
    sqlx::query_as("SELECT * FROM live_playback_ids WHERE tenant_id = $1 AND live_stream_id = $2 AND disabled_at IS NULL ORDER BY created_at, id")
        .bind(tenant)
        .bind(stream)
        .fetch_all(conn)
        .await
}

#[derive(Debug, Clone, FromRow)]
pub struct LivePlaybackLookup {
    pub tenant_id: Uuid,
    pub live_stream_id: Uuid,
    pub policy: String,
    pub allowed_origins: Vec<String>,
    pub disabled: bool,
}

/// The edge's lookup of a live playback id, before the tenant is known.
pub async fn lookup_playback(conn: &mut PgConnection, id: &str) -> Result<Option<LivePlaybackLookup>, sqlx::Error> {
    sqlx::query_as("SELECT * FROM tessera_live_playback_lookup($1)")
        .bind(id)
        .fetch_optional(conn)
        .await
}
