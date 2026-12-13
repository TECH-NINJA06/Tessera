//! Resumable uploads (spec: "POST /v1/uploads: create a resumable (tus) upload that
//! lands in a chosen connection"; "tus resumable upload edge streaming into the
//! customer's bucket via multipart upload"; Phase 1 week 12: "Upload a 5 GB file
//! over a flaky link and resume").
//!
//! `POST /v1/uploads` (API key) creates the upload and returns its tus URL. The URL
//! carries a capability for that one upload, so a browser can upload without an
//! API key. The tus endpoints (core protocol 1.0.0 plus termination) stream PATCH
//! bodies straight into an OpenDAL multipart writer for
//! `<root>/uploads/<upload id>/<filename>`; nothing is staged on local disk.
//!
//! The writer lives in this process. A dropped connection only loses what was in
//! flight: `HEAD` reports the offset reached and the client resumes from there. If
//! the process restarts, the multipart upload is gone: `HEAD` then reports offset 0
//! and the client starts over (tus clients do this on their own). Running several
//! API nodes needs sticky routing per upload (or provider multipart APIs, which
//! OpenDAL does not expose yet).

use std::collections::HashMap;
use std::sync::Arc;

use axum::Json;
use axum::Router;
use axum::body::Body;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::any;
use futures::StreamExt;
use serde::Deserialize;
use serde_json::{Value, json};
use tessera_core::{ConnectionState, ids};
use tessera_db::{connections, uploads};
use uuid::Uuid;

use crate::auth::AuthContext;
use crate::extract::{ApiJson, path_id};
use crate::problem::{FieldError, Problem};
use crate::state::AppState;
use crate::ts;

pub const TUS_VERSION: &str = "1.0.0";
pub const MAX_SIZE: u64 = 1 << 40; // 1 TiB
const WRITE_CHUNK: usize = 8 << 20; // multipart part size
const TTL_HOURS: i32 = 24;

/// An upload's open multipart writer.
pub struct Session {
    writer: tessera_connector::opendal::Writer,
    offset: u64,
}

pub type Sessions = std::sync::Mutex<HashMap<Uuid, Arc<tokio::sync::Mutex<Option<Session>>>>>;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateUpload {
    pub connection_id: Uuid,
    pub filename: String,
    /// Total size in bytes (tus `Upload-Length`).
    pub size: u64,
    /// Register an asset from the file once it is complete (default true).
    #[serde(default)]
    pub create_asset: Option<bool>,
}

fn sanitize(name: &str) -> String {
    let base = name.rsplit(['/', '\\']).next().unwrap_or("");
    let clean: String = base
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_') { c } else { '_' })
        .take(200)
        .collect();
    let clean = clean.trim_start_matches('.').to_string();
    if clean.is_empty() { "upload.bin".into() } else { clean }
}

fn capability_scope(tenant: Uuid, id: Uuid) -> String {
    format!("upload|{tenant}|{id}")
}

fn tus_url(state: &AppState, tenant: Uuid, id: Uuid) -> String {
    let cap = tessera_tokens::capability(&state.config.edge_key, &capability_scope(tenant, id));
    format!("/v1/tus/{id}?u={}.{cap}", tenant.simple())
}

fn view(state: &AppState, u: &uploads::UploadRow) -> Value {
    json!({
        "id": u.id,
        "connection_id": u.connection_id,
        "filename": u.filename,
        "path": u.path,
        "size": u.size,
        "offset": u.offset,
        "state": u.state,
        "asset_id": u.asset_id,
        "url": tus_url(state, u.tenant_id, u.id),
        "created_at": ts(u.created_at),
        "completed_at": u.completed_at.map(ts),
        "expires_at": ts(u.expires_at),
    })
}

pub async fn create(
    State(state): State<AppState>,
    auth: AuthContext,
    ApiJson(req): ApiJson<CreateUpload>,
) -> Result<impl IntoResponse, Problem> {
    let tenant = auth.tenant_id;
    if req.size == 0 || req.size > MAX_SIZE {
        return Err(Problem::invalid(
            "upload.invalid",
            vec![FieldError::new("size", format!("must be 1..={MAX_SIZE} bytes"))],
        ));
    }
    let mut tx = state.db.tenant_tx(tenant).await?;
    let conn = connections::get(&mut tx, tenant, req.connection_id)
        .await?
        .filter(|c| c.state == ConnectionState::Active.as_str())
        .ok_or_else(|| {
            Problem::invalid(
                "upload.invalid",
                vec![FieldError::new("connection_id", "no such active connection")],
            )
        })?;
    let id = ids::new_id();
    let filename = sanitize(&req.filename);
    let path = format!("{}/uploads/{id}/{filename}", conn.root);
    let row = uploads::insert(
        &mut tx,
        &uploads::NewUpload {
            id,
            tenant_id: tenant,
            connection_id: conn.id,
            path: &path,
            filename: &filename,
            size: req.size as i64,
            create_asset: req.create_asset.unwrap_or(true),
            ttl_hours: TTL_HOURS,
        },
    )
    .await?;
    tx.commit().await?;
    Ok((StatusCode::CREATED, Json(view(&state, &row))))
}

pub async fn get(
    State(state): State<AppState>,
    auth: AuthContext,
    Path(id): Path<String>,
) -> Result<Json<Value>, Problem> {
    let id = path_id(&id, "upload")?;
    let mut tx = state.db.tenant_read_tx(auth.tenant_id).await?;
    let row = uploads::get(&mut tx, auth.tenant_id, id)
        .await?
        .ok_or_else(|| Problem::not_found("upload"))?;
    tx.commit().await?;
    let mut v = view(&state, &row);
    if let Some(o) = live_offset(&state, id).await {
        v["offset"] = o.into();
    }
    Ok(Json(v))
}

// ---------------------------------------------------------------------------
// tus protocol

pub fn tus_router() -> Router<AppState> {
    Router::new().route("/{id}", any(tus))
}

fn tus_headers(r: &mut Response) {
    let h = r.headers_mut();
    h.insert("tus-resumable", HeaderValue::from_static(TUS_VERSION));
    h.insert("cache-control", HeaderValue::from_static("no-store"));
}

fn tus_status(status: StatusCode, offset: Option<u64>, length: Option<u64>) -> Response {
    let mut r = status.into_response();
    tus_headers(&mut r);
    if let Some(o) = offset {
        r.headers_mut().insert("upload-offset", HeaderValue::from(o));
    }
    if let Some(l) = length {
        r.headers_mut().insert("upload-length", HeaderValue::from(l));
    }
    r
}

/// Tenant from the `u` capability, or `None` (answered as 404: no oracle).
fn authorize(state: &AppState, id: Uuid, u: Option<&String>) -> Option<Uuid> {
    let (t, cap) = u?.split_once('.')?;
    let tenant = Uuid::parse_str(t).ok()?;
    tessera_tokens::check_capability(&state.config.edge_key, &capability_scope(tenant, id), cap)
        .then_some(tenant)
}

fn session_slot(state: &AppState, id: Uuid) -> Arc<tokio::sync::Mutex<Option<Session>>> {
    state
        .upload_sessions
        .lock()
        .unwrap()
        .entry(id)
        .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(None)))
        .clone()
}

async fn live_offset(state: &AppState, id: Uuid) -> Option<u64> {
    let slot = state.upload_sessions.lock().unwrap().get(&id).cloned()?;
    let guard = slot.try_lock().ok()?;
    guard.as_ref().map(|s| s.offset)
}

async fn tus(
    State(state): State<AppState>,
    method: axum::http::Method,
    Path(id): Path<String>,
    Query(q): Query<HashMap<String, String>>,
    headers: HeaderMap,
    body: Body,
) -> Response {
    if method == axum::http::Method::OPTIONS {
        let mut r = StatusCode::NO_CONTENT.into_response();
        tus_headers(&mut r);
        let h = r.headers_mut();
        h.insert("tus-version", HeaderValue::from_static(TUS_VERSION));
        h.insert("tus-extension", HeaderValue::from_static("termination"));
        h.insert("tus-max-size", HeaderValue::from(MAX_SIZE));
        return r;
    }
    let Ok(id) = Uuid::parse_str(&id) else {
        return tus_status(StatusCode::NOT_FOUND, None, None);
    };
    let Some(tenant) = authorize(&state, id, q.get("u")) else {
        return tus_status(StatusCode::NOT_FOUND, None, None);
    };
    let result = match method {
        axum::http::Method::HEAD => head(&state, tenant, id).await,
        axum::http::Method::PATCH => {
            // Run the body loop in its own task: if the client drops the connection
            // the handler is cancelled, but the writer must finish its current part
            // cleanly and the offset must be kept for the resume.
            let st = state.clone();
            match tokio::spawn(async move { patch(&st, tenant, id, &headers, body).await }).await {
                Ok(r) => r,
                Err(e) => Err(Problem::internal(format!("upload task: {e}"))),
            }
        }
        axum::http::Method::DELETE => terminate(&state, tenant, id).await,
        _ => Ok(tus_status(StatusCode::METHOD_NOT_ALLOWED, None, None)),
    };
    match result {
        Ok(r) => r,
        Err(p) => {
            let mut r = p.into_response();
            tus_headers(&mut r);
            r
        }
    }
}

async fn load(state: &AppState, tenant: Uuid, id: Uuid) -> Result<uploads::UploadRow, Problem> {
    let mut tx = state.db.tenant_tx(tenant).await?;
    let row = uploads::get(&mut tx, tenant, id)
        .await?
        .ok_or_else(|| Problem::not_found("upload"))?;
    tx.commit().await?;
    Ok(row)
}

async fn head(state: &AppState, tenant: Uuid, id: Uuid) -> Result<Response, Problem> {
    let row = load(state, tenant, id).await?;
    if row.state == "completed" {
        return Ok(tus_status(StatusCode::OK, Some(row.size as u64), Some(row.size as u64)));
    }
    if row.state != "open" {
        return Ok(tus_status(StatusCode::GONE, None, None));
    }
    let slot = session_slot(state, id);
    let guard = slot.lock().await;
    // No writer in memory: the process restarted, the multipart upload is gone.
    let offset = guard.as_ref().map(|s| s.offset).unwrap_or(0);
    Ok(tus_status(StatusCode::OK, Some(offset), Some(row.size as u64)))
}

async fn patch(
    state: &AppState,
    tenant: Uuid,
    id: Uuid,
    headers: &HeaderMap,
    body: Body,
) -> Result<Response, Problem> {
    let ct = headers.get("content-type").and_then(|v| v.to_str().ok()).unwrap_or("");
    if ct != "application/offset+octet-stream" {
        return Ok(tus_status(StatusCode::UNSUPPORTED_MEDIA_TYPE, None, None));
    }
    let claimed: u64 = headers
        .get("upload-offset")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse().ok())
        .ok_or_else(|| Problem::bad_request("upload.invalid_offset", "Upload-Offset header required"))?;
    let row = load(state, tenant, id).await?;
    if row.state != "open" || row.expires_at < time::OffsetDateTime::now_utc() {
        return Ok(tus_status(StatusCode::GONE, None, None));
    }
    let size = row.size as u64;
    let slot = session_slot(state, id);
    let mut guard = slot.lock().await;
    if guard.is_none() {
        if claimed != 0 {
            // The writer was lost (restart): the client must start over.
            return Ok(tus_status(StatusCode::CONFLICT, Some(0), Some(size)));
        }
        let conn = open_connection(state, tenant, row.connection_id).await?;
        let writer = conn
            .operator()
            .writer_with(&row.path)
            .chunk(WRITE_CHUNK)
            .await
            .map_err(|e| Problem::new(StatusCode::BAD_GATEWAY, "storage.error", "Storage error").detail(e.to_string()))?;
        *guard = Some(Session { writer, offset: 0 });
    }
    let session = guard.as_mut().expect("session just ensured");
    if claimed != session.offset {
        return Ok(tus_status(StatusCode::CONFLICT, Some(session.offset), Some(size)));
    }
    let mut stream = body.into_data_stream();
    let mut write_error = None;
    while let Some(chunk) = stream.next().await {
        let Ok(bytes) = chunk else { break }; // client went away: keep what arrived
        if session.offset + bytes.len() as u64 > size {
            write_error = Some(Problem::new(
                StatusCode::PAYLOAD_TOO_LARGE,
                "upload.too_large",
                "More data than Upload-Length",
            ));
            break;
        }
        let n = bytes.len() as u64;
        if let Err(e) = session.writer.write(bytes).await {
            write_error = Some(Problem::new(StatusCode::BAD_GATEWAY, "storage.error", "Storage error").detail(e.to_string()));
            break;
        }
        session.offset += n;
    }
    let offset = session.offset;
    if let Some(p) = write_error {
        // The writer's state is unknown after a failed part: start over.
        let s = guard.take().expect("session present");
        let mut w = s.writer;
        let _ = w.abort().await;
        persist_offset(state, tenant, id, 0).await;
        return Err(p);
    }
    persist_offset(state, tenant, id, offset as i64).await;
    if offset < size {
        return Ok(tus_status(StatusCode::NO_CONTENT, Some(offset), None));
    }
    // Complete: close the multipart upload, then (optionally) register the asset.
    let mut s = guard.take().expect("session present");
    s.writer
        .close()
        .await
        .map_err(|e| Problem::new(StatusCode::BAD_GATEWAY, "storage.error", "Storage error").detail(e.to_string()))?;
    drop(guard);
    state.upload_sessions.lock().unwrap().remove(&id);
    let asset = if row.create_asset {
        let source = row.path.clone();
        let spec = crate::assets::default_ladder_spec();
        match crate::assets::register(state, tenant, row.connection_id, &source, None, None, &spec).await {
            Ok((a, _)) => Some(a.id),
            Err(p) => {
                tracing::warn!(upload = %id, error = %p.title, "upload complete; asset registration failed");
                None
            }
        }
    } else {
        None
    };
    let mut tx = state.db.tenant_tx(tenant).await?;
    uploads::finish(&mut tx, tenant, id, "completed", asset).await?;
    tessera_db::webhooks::emit(
        &mut tx,
        tenant,
        tessera_db::webhooks::UPLOAD_COMPLETED,
        serde_json::json!({"upload_id": id, "connection_id": row.connection_id, "path": row.path, "size": size, "asset_id": asset}),
    )
    .await?;
    tessera_db::usage::record(&mut tx, tenant, tessera_db::usage::UPLOAD_BYTES, size as f64, asset, None, None).await?;
    tx.commit().await?;
    Ok(tus_status(StatusCode::NO_CONTENT, Some(offset), None))
}

/// Abort an upload's writer, if this process holds one (expiry, termination).
pub async fn abort_session(state: &AppState, id: Uuid) {
    let slot = state.upload_sessions.lock().unwrap().remove(&id);
    if let Some(slot) = slot
        && let Some(s) = slot.lock().await.take()
    {
        let mut w = s.writer;
        let _ = w.abort().await;
    }
}

async fn persist_offset(state: &AppState, tenant: Uuid, id: Uuid, offset: i64) {
    let res = async {
        let mut tx = state.db.tenant_tx(tenant).await?;
        uploads::set_offset(&mut tx, tenant, id, offset).await?;
        tx.commit().await
    }
    .await;
    if let Err(e) = res {
        tracing::warn!(upload = %id, error = %e, "could not record upload offset");
    }
}

async fn terminate(state: &AppState, tenant: Uuid, id: Uuid) -> Result<Response, Problem> {
    let slot = session_slot(state, id);
    if let Some(s) = slot.lock().await.take() {
        let mut w = s.writer;
        let _ = w.abort().await;
    }
    state.upload_sessions.lock().unwrap().remove(&id);
    let mut tx = state.db.tenant_tx(tenant).await?;
    uploads::finish(&mut tx, tenant, id, "aborted", None).await?;
    tx.commit().await?;
    Ok(tus_status(StatusCode::NO_CONTENT, None, None))
}

async fn open_connection(
    state: &AppState,
    tenant: Uuid,
    connection: Uuid,
) -> Result<Arc<tessera_connector::Connection>, Problem> {
    if let Some(c) = state.cached_connection(tenant, connection) {
        return Ok(c);
    }
    let mut tx = state.db.tenant_tx(tenant).await?;
    let row = connections::get(&mut tx, tenant, connection)
        .await?
        .ok_or_else(|| Problem::not_found("connection"))?;
    let dek = state.tenant_dek(&mut tx, tenant).await?;
    tx.commit().await?;
    let (c, _) = crate::verify::open_row(&row, &dek, false)?;
    let c = Arc::new(c);
    state.cache_connection(tenant, connection, c.clone());
    Ok(c)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn filenames_are_sanitized() {
        assert_eq!(sanitize("My Movie (final).mov"), "My_Movie__final_.mov");
        assert_eq!(sanitize("../../etc/passwd"), "passwd");
        assert_eq!(sanitize("C:\\\\x\\\\clip.mp4"), "clip.mp4");
        assert_eq!(sanitize(".hidden"), "hidden");
        assert_eq!(sanitize(""), "upload.bin");
    }
}
