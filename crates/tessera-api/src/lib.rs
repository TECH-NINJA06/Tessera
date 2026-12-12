//! Tessera control-plane API (spec: "APIs, SDKs and webhooks").
//!
//! One REST API under `/v1`, JSON in and out, authenticated with tenant API keys.
//! Every mutating call accepts `Idempotency-Key`; errors are RFC 9457 problem
//! documents with stable codes; list endpoints use cursor pagination.

use std::time::Instant;

use axum::Router;
use axum::extract::{DefaultBodyLimit, Request, State};
use axum::http::{HeaderValue, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
#[allow(unused_imports)]
use axum::routing::patch;
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;

pub mod admin;
pub mod api_keys;
pub mod assets;
pub mod auth;
pub mod connections;
pub mod demand;
pub mod edge;
pub mod extract;
pub mod idempotency;
pub mod janitor;
pub mod oauth;
pub mod openapi;
pub mod playback;
pub mod problem;
pub mod state;
pub mod uploads;
pub mod verify;

pub use state::{ApiConfig, AppState, CdnConfig, GoogleConfig};

use problem::Problem;

/// RFC 3339 timestamps in every response.
pub fn ts(t: OffsetDateTime) -> String {
    t.format(&Rfc3339).unwrap_or_default()
}

pub fn router(state: AppState) -> Router {
    let v1 = Router::new()
        .route("/connections", post(connections::create).get(connections::list))
        .route(
            "/connections/{id}",
            get(connections::get).delete(connections::delete),
        )
        .route("/connections/google/authorize", post(oauth::authorize))
        .route("/connections/{id}/picker", get(oauth::picker))
        .route("/connections/{id}/verify", post(connections::verify))
        .route("/connections/{id}/health", get(connections::health))
        .route("/assets", post(assets::create).get(assets::list))
        .route("/assets/{id}", get(assets::get).delete(janitor::delete_asset))
        .route("/assets/{id}/check-source", post(assets::check_source))
        .route("/assets/{id}/rungs", post(assets::add_rungs))
        .route("/usage", get(janitor::get_usage))
        .route("/settings", get(janitor::get_settings).patch(janitor::patch_settings))
        .route("/uploads", post(uploads::create))
        .route("/uploads/{id}", get(uploads::get))
        .route("/playback-ids", post(playback::create))
        .route("/playback-ids/{id}", get(playback::get).delete(playback::disable))
        .route(
            "/signing-keys",
            post(playback::create_signing_key).get(playback::list_signing_keys),
        )
        .route("/signing-keys/{id}", delete(playback::revoke_signing_key))
        .route("/api-keys", post(api_keys::create).get(api_keys::list))
        .route("/api-keys/{id}", delete(api_keys::revoke))
        // Layers run outermost-last-added: auth, then idempotency, then the handler.
        .layer(middleware::from_fn_with_state(
            state.clone(),
            idempotency::layer,
        ))
        .layer(middleware::from_fn_with_state(state.clone(), auth::layer));

    Router::new()
        .nest("/v1", v1)
        // tus endpoints authenticate with the upload URL's capability, not an API key.
        .nest("/v1/tus", uploads::tus_router())
        .route("/healthz", get(|| async { "ok" }))
        .route("/dashboard", get(dashboard))
        // Google's redirect lands here (a browser, no API key): the state nonce is the capability.
        .route("/oauth/google/callback", get(oauth::callback))
        .route("/drive/picker", get(oauth::picker_page))
        .route("/openapi.json", get(|| async { axum::Json(openapi::document()) }))
        .route("/readyz", get(readyz))
        .fallback(|| async { Problem::not_found("route") })
        .layer(DefaultBodyLimit::max(1 << 20))
        .layer(middleware::from_fn(request_log))
        .with_state(state)
}

/// Minimal dashboard (Phase 1 week 13): a static page that calls the API with the
/// key the operator pastes in (kept in the tab's sessionStorage only).
async fn dashboard() -> axum::response::Html<&'static str> {
    axum::response::Html(include_str!("dashboard.html"))
}

async fn readyz(State(state): State<AppState>) -> Response {
    match state.db.ping().await {
        Ok(()) => "ready".into_response(),
        Err(e) => {
            tracing::warn!(error = %e, "readiness check failed");
            Problem::new(
                StatusCode::SERVICE_UNAVAILABLE,
                "service.unavailable",
                "Database unavailable",
            )
            .into_response()
        }
    }
}

/// One log line per request: method, path, status, latency, request id. Never the
/// query string or headers (they can carry tokens and keys).
async fn request_log(req: Request, next: Next) -> Response {
    let start = Instant::now();
    let method = req.method().clone();
    let path = req.uri().path().to_string();
    let request_id = req
        .headers()
        .get("x-request-id")
        .and_then(|v| v.to_str().ok())
        .filter(|s| {
            !s.is_empty()
                && s.len() <= 64
                && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
        })
        .map(str::to_string)
        .unwrap_or_else(|| tessera_core::ids::random_hex(8));
    let mut resp = next.run(req).await;
    if let Ok(v) = HeaderValue::from_str(&request_id) {
        resp.headers_mut().insert("x-request-id", v);
    }
    tracing::info!(
        %method,
        path,
        status = resp.status().as_u16(),
        ms = start.elapsed().as_millis() as u64,
        request_id,
        "request"
    );
    resp
}

/// Resume verifications interrupted by a restart.
pub async fn resume_verifications(state: &AppState) -> anyhow::Result<usize> {
    let mut conn = state.db.pool().acquire().await?;
    let pending = tessera_db::connections::to_verify(&mut conn).await?;
    drop(conn);
    for (tenant, id) in &pending {
        let vid = tessera_core::ids::new_id();
        let mut tx = state.db.tenant_tx(*tenant).await?;
        let started =
            tessera_db::connections::start_verification(&mut tx, *tenant, *id, vid).await?;
        tx.commit().await?;
        if started.is_some() {
            verify::spawn(
                state.clone(),
                *tenant,
                *id,
                vid,
                tessera_conformance::KitProfile::Connect,
            );
        }
    }
    Ok(pending.len())
}
