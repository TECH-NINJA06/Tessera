//! The relay's internal HTTP API, for Tessera's workers and API (never public).
//! Every route but `/healthz` needs `Authorization: Bearer <relay key>`.
//!
//! - `GET /internal/v1/agents/{connection}`: status (online, session, version, roots).
//! - `GET /internal/v1/agents/{connection}/stat?path=&checksum=`: an [`Entry`].
//! - `GET /internal/v1/agents/{connection}/list?path=`: `{entries: [Entry]}`.
//! - `GET /internal/v1/agents/{connection}/read?path=&offset=&len=&version=`: the
//!   bytes, streamed as they arrive, with `Content-Length` and `X-Tessera-Version`.
//!   A body shorter than `Content-Length` means the tunnel dropped mid-read.
//! - `PUT /internal/v1/agents/{connection}/write?path=&offset=&last=&md5=`: write-back
//!   of one chunk (the body, at most [`MAX_WRITE`] bytes) into the file's part;
//!   answers `{size, done, md5}`. The writer continues from `size`, whatever it sent.
//! - `DELETE /internal/v1/agents/{connection}/file?path=`: `{existed}`.
//!
//! Errors are problem documents with a stable `code`: `agent.offline` (503),
//! `path.not_found` (404), `path.forbidden` (403), `path.invalid` (400),
//! `source.changed` (412), `path.read_only` (403), `write.checksum` (409),
//! `unsupported` (501), `agent.tunnel` (502).
//!
//! [`Entry`]: tessera_agent::proto::Entry

use axum::Router;
use axum::body::Body;
use axum::extract::{Path, Query, Request, State};
use axum::http::{StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::extract::DefaultBodyLimit;
use axum::routing::{get, put};
use serde::Deserialize;
use serde_json::json;
use tessera_agent::proto::code;
use uuid::Uuid;

use crate::{Relay, RelayError};

/// Header carrying the version token of the file a read came from.
pub const VERSION_HEADER: &str = "x-tessera-version";
/// Largest write-back chunk per request.
pub const MAX_WRITE: usize = 32 << 20;

fn problem(status: StatusCode, code: &str, detail: impl Into<String>) -> Response {
    let body = json!({"type": format!("https://docs.tessera.dev/errors/{code}"), "code": code, "status": status.as_u16(), "detail": detail.into()});
    (status, [(header::CONTENT_TYPE, "application/problem+json")], body.to_string()).into_response()
}

impl IntoResponse for RelayError {
    fn into_response(self) -> Response {
        match self {
            RelayError::Offline => problem(StatusCode::SERVICE_UNAVAILABLE, "agent.offline", "the agent is not connected"),
            RelayError::Tunnel(m) => problem(StatusCode::BAD_GATEWAY, "agent.tunnel", m),
            RelayError::Agent { code: c, message } => {
                let status = match c.as_str() {
                    code::NOT_FOUND => StatusCode::NOT_FOUND,
                    code::PATH_FORBIDDEN | code::READ_ONLY => StatusCode::FORBIDDEN,
                    code::CHECKSUM => StatusCode::CONFLICT,
                    code::PATH_INVALID | code::BAD_REQUEST => StatusCode::BAD_REQUEST,
                    code::CHANGED => StatusCode::PRECONDITION_FAILED,
                    code::UNSUPPORTED => StatusCode::NOT_IMPLEMENTED,
                    _ => StatusCode::BAD_GATEWAY,
                };
                problem(status, &c, message)
            }
        }
    }
}

pub fn router(relay: Relay) -> Router {
    let internal = Router::new()
        .route("/internal/v1/agents/{connection}", get(status))
        .route("/internal/v1/agents/{connection}/stat", get(stat))
        .route("/internal/v1/agents/{connection}/list", get(list))
        .route("/internal/v1/agents/{connection}/read", get(read))
        .route("/internal/v1/agents/{connection}/write", put(write).layer(DefaultBodyLimit::max(MAX_WRITE)))
        .route("/internal/v1/agents/{connection}/file", axum::routing::delete(delete))
        .route_layer(middleware::from_fn_with_state(relay.clone(), authorize));
    Router::new()
        .route("/healthz", get(|State(r): State<Relay>| async move { axum::Json(json!({"ok": true, "agents": r.online()})) }))
        .merge(internal)
        .with_state(relay)
}

fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

async fn authorize(State(relay): State<Relay>, req: Request, next: Next) -> Response {
    let given = req.headers().get(header::AUTHORIZATION).and_then(|v| v.to_str().ok()).and_then(|v| v.strip_prefix("Bearer "));
    match given {
        Some(k) if !relay.key().is_empty() && ct_eq(k.as_bytes(), relay.key().expose().as_bytes()) => next.run(req).await,
        _ => problem(StatusCode::UNAUTHORIZED, "auth.invalid", "relay key required"),
    }
}

async fn status(State(relay): State<Relay>, Path(connection): Path<Uuid>) -> Response {
    axum::Json(relay.status(connection)).into_response()
}

#[derive(Deserialize)]
struct PathQuery {
    path: String,
    #[serde(default)]
    checksum: bool,
}

async fn stat(State(relay): State<Relay>, Path(connection): Path<Uuid>, Query(q): Query<PathQuery>) -> Response {
    match relay.stat(connection, &q.path, q.checksum).await {
        Ok(e) => axum::Json(e).into_response(),
        Err(e) => e.into_response(),
    }
}

async fn list(State(relay): State<Relay>, Path(connection): Path<Uuid>, Query(q): Query<PathQuery>) -> Response {
    match relay.list(connection, &q.path).await {
        Ok(entries) => axum::Json(json!({"entries": entries})).into_response(),
        Err(e) => e.into_response(),
    }
}

#[derive(Deserialize)]
struct ReadQuery {
    path: String,
    offset: u64,
    len: u64,
    #[serde(default)]
    version: Option<String>,
}

async fn read(State(relay): State<Relay>, Path(connection): Path<Uuid>, Query(q): Query<ReadQuery>) -> Response {
    let (n, version, stream) = match relay.read(connection, &q.path, q.offset, q.len, q.version).await {
        Ok(x) => x,
        Err(e) => return e.into_response(),
    };
    // Forward chunks as they arrive. A tunnel error ends the body early: with
    // Content-Length set, the caller sees a short (or aborted) body and resumes.
    let body = futures::stream::unfold(Some(stream), |s| async move {
        let mut s = s?;
        match s.chunk().await {
            Ok(Some(b)) => Some((Ok::<_, std::io::Error>(b), Some(s))),
            Ok(None) => None,
            Err(e) => Some((Err(std::io::Error::other(e.to_string())), None)),
        }
    });
    Response::builder()
        .header(header::CONTENT_LENGTH, n)
        .header(header::CONTENT_TYPE, "application/octet-stream")
        .header(VERSION_HEADER, version)
        .body(Body::from_stream(body))
        .unwrap_or_else(|e| problem(StatusCode::BAD_GATEWAY, "agent.tunnel", e.to_string()))
}

#[derive(Deserialize)]
struct WriteQuery {
    path: String,
    offset: u64,
    #[serde(default)]
    last: bool,
    #[serde(default)]
    md5: Option<String>,
}

async fn write(State(relay): State<Relay>, Path(connection): Path<Uuid>, Query(q): Query<WriteQuery>, body: axum::body::Bytes) -> Response {
    match relay.write(connection, &q.path, q.offset, q.last, q.md5, body).await {
        Ok((size, done, md5)) => axum::Json(json!({"size": size, "done": done, "md5": md5})).into_response(),
        Err(e) => e.into_response(),
    }
}

async fn delete(State(relay): State<Relay>, Path(connection): Path<Uuid>, Query(q): Query<PathQuery>) -> Response {
    match relay.delete(connection, &q.path).await {
        Ok(existed) => axum::Json(json!({"existed": existed})).into_response(),
        Err(e) => e.into_response(),
    }
}
