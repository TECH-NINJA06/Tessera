//! `Idempotency-Key` handling for mutating `/v1` calls.

use axum::body::{Body, to_bytes};
use axum::extract::{Request, State};
use axum::http::{HeaderName, HeaderValue, Method, StatusCode, header};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};
use tessera_db::idempotency::{self, Claim};

use crate::auth::AuthContext;
use crate::problem::Problem;
use crate::state::AppState;

pub const HEADER: &str = "idempotency-key";
pub const REPLAYED: &str = "idempotent-replayed";
const MAX_BODY: usize = 1 << 20;
const MAX_STORED_RESPONSE: usize = 4 << 20;
/// Response headers kept for replay.
const KEPT_HEADERS: &[HeaderName] = &[header::CONTENT_TYPE, header::LOCATION];

pub async fn layer(State(state): State<AppState>, req: Request, next: Next) -> Response {
    let mutating = matches!(
        *req.method(),
        Method::POST | Method::PUT | Method::PATCH | Method::DELETE
    );
    let Some(key) = req.headers().get(HEADER).cloned() else {
        return next.run(req).await;
    };
    if !mutating {
        return next.run(req).await;
    }
    match run(&state, key, req, next).await {
        Ok(r) => r,
        Err(p) => p.into_response(),
    }
}

async fn run(state: &AppState, key: HeaderValue, req: Request, next: Next) -> Result<Response, Problem> {
    let key = key
        .to_str()
        .ok()
        .filter(|k| !k.is_empty() && k.len() <= 255 && k.bytes().all(|b| (0x21..0x7f).contains(&b)))
        .ok_or_else(|| {
            Problem::bad_request(
                "idempotency.invalid_key",
                "Idempotency-Key must be 1-255 visible ASCII characters",
            )
        })?
        .to_string();
    let auth = req
        .extensions()
        .get::<AuthContext>()
        .cloned()
        .ok_or_else(|| Problem::internal("idempotency layer outside the auth layer"))?;

    let (parts, body) = req.into_parts();
    let bytes = to_bytes(body, MAX_BODY).await.map_err(|_| {
        Problem::new(
            StatusCode::PAYLOAD_TOO_LARGE,
            "request.body_too_large",
            "Request body too large",
        )
    })?;
    let mut h = Sha256::new();
    h.update(parts.method.as_str());
    h.update(b"\n");
    h.update(parts.uri.path());
    h.update(b"\n");
    h.update(parts.uri.query().unwrap_or(""));
    h.update(b"\n");
    h.update(&bytes);
    let fingerprint = h.finalize();

    let tenant = auth.tenant_id;
    let mut tx = state.db.tenant_tx(tenant).await?;
    let claim = idempotency::claim(&mut tx, tenant, &key, &fingerprint).await?;
    tx.commit().await?;
    match claim {
        Claim::Proceed => {}
        Claim::Replay(mut stored) => {
            if stored.sealed {
                let mut tx = state.db.tenant_read_tx(tenant).await?;
                let dek = state.tenant_dek(&mut tx, tenant).await?;
                tx.commit().await?;
                stored.response_body = tessera_core::vault::open(&dek, &aad(tenant, &key), &stored.response_body)
                    .map_err(|_| Problem::internal("stored idempotent response unreadable"))?
                    .to_vec();
            }
            return Ok(replay(stored));
        }
        Claim::InProgress => {
            return Err(Problem::new(
                StatusCode::CONFLICT,
                "idempotency.in_progress",
                "Request in progress",
            )
            .detail("a request with this Idempotency-Key is still running; retry later"));
        }
        Claim::Mismatch => {
            return Err(Problem::new(
                StatusCode::UNPROCESSABLE_ENTITY,
                "idempotency.key_reused",
                "Idempotency-Key reused",
            )
            .detail("this Idempotency-Key was used for a different request"));
        }
    }

    let resp = next.run(Request::from_parts(parts, Body::from(bytes))).await;
    let status = resp.status();
    let (rparts, rbody) = resp.into_parts();
    let rbytes = match to_bytes(rbody, MAX_STORED_RESPONSE).await {
        Ok(b) => b,
        Err(e) => {
            release(state, tenant, &key).await;
            return Err(Problem::internal(format!("buffering response: {e}")));
        }
    };
    let retryable = status.is_server_error()
        || status == StatusCode::CONFLICT
        || status == StatusCode::TOO_MANY_REQUESTS;
    if retryable {
        release(state, tenant, &key).await;
    } else {
        let mut kept = Map::new();
        for name in KEPT_HEADERS {
            if let Some(v) = rparts.headers.get(name).and_then(|v| v.to_str().ok()) {
                kept.insert(name.as_str().to_string(), Value::String(v.to_string()));
            }
        }
        let res = async {
            let mut tx = state.db.tenant_tx(tenant).await?;
            let dek = state.tenant_dek(&mut tx, tenant).await?;
            let sealed = tessera_core::vault::seal(&dek, &aad(tenant, &key), &rbytes);
            drop(dek);
            idempotency::complete(&mut tx, tenant, &key, status.as_u16(), &Value::Object(kept), &sealed, true)
                .await?;
            tx.commit().await?;
            Ok::<_, Problem>(())
        }
        .await;
        if let Err(e) = res {
            // The request itself succeeded; a retry will see "in progress" until
            // the claim goes stale.
            tracing::error!(error = %e.title, "could not store idempotent response");
        }
    }
    Ok(Response::from_parts(rparts, Body::from(rbytes)))
}

/// Associated data of a stored response: bound to its tenant and key.
pub fn aad(tenant: uuid::Uuid, key: &str) -> Vec<u8> {
    format!("tessera:idempotency:v1:{tenant}:{key}").into_bytes()
}

async fn release(state: &AppState, tenant: uuid::Uuid, key: &str) {
    let res = async {
        let mut tx = state.db.tenant_tx(tenant).await?;
        idempotency::release(&mut tx, tenant, key).await?;
        tx.commit().await
    }
    .await;
    if let Err(e) = res {
        tracing::error!(error = %e, "could not release idempotency key");
    }
}

fn replay(stored: idempotency::StoredResponse) -> Response {
    let status = StatusCode::from_u16(stored.response_status as u16)
        .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    let mut resp = (status, stored.response_body).into_response();
    if let Value::Object(map) = stored.response_headers.0 {
        for (k, v) in map {
            if let (Ok(name), Some(Ok(value))) = (
                HeaderName::try_from(k.as_str()),
                v.as_str().map(HeaderValue::from_str),
            ) {
                resp.headers_mut().insert(name, value);
            }
        }
    }
    resp.headers_mut()
        .insert(REPLAYED, HeaderValue::from_static("true"));
    resp
}
