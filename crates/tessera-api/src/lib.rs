//! Tessera control-plane API (spec: "APIs, SDKs and webhooks").
#![recursion_limit = "512"]

use std::time::Instant;

use axum::Router;
use axum::extract::{DefaultBodyLimit, Request, State};
use axum::http::{HeaderValue, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use axum::routing::patch;
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;

pub mod accounts;
pub mod ai;
pub mod admin;
pub mod analytics;
pub mod api_keys;
pub mod assets;
pub mod auth;
pub mod billing;
pub mod cdns;
pub mod clips;
pub mod connections;
pub mod d3;
pub mod deletion;
pub mod demand;
pub mod drm;
pub mod edge;
pub mod examples;
pub mod extract;
pub mod grants;
pub mod idempotency;
pub mod incidents;
pub mod janitor;
pub mod live;
pub mod metrics;
pub mod oauth;
pub mod openapi;
pub mod origin;
pub mod p2p;
pub mod playback;
pub mod problem;
pub mod regions;
pub mod rotation;
pub mod runbooks;
pub mod state;
pub mod status;
pub mod features;
pub mod readiness;
pub mod steering;
pub mod tv;
pub mod uploads;
pub mod verify;
pub mod vpc;
pub mod watch;
pub mod webhooks;

pub use state::{ApiConfig, AppState, CdnConfig, GoogleConfig, ShieldCluster};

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
            get(connections::get).patch(connections::patch).delete(connections::delete),
        )
        .route("/connections/google/authorize", post(oauth::authorize))
        .route("/connections/{id}/picker", get(oauth::picker))
        .route("/connections/{id}/verify", post(connections::verify))
        .route("/connections/{id}/health", get(connections::health))
        .route("/connections/{id}/agent-token", post(connections::rotate_agent_token))
        .route("/assets", post(assets::create).get(assets::list))
        .route("/assets/{id}", get(assets::get).delete(janitor::delete_asset))
        .route("/assets/{id}/check-source", post(assets::check_source))
        .route("/assets/{id}/rungs", post(assets::add_rungs))
        .route("/assets/{id}/drm", get(drm::get))
        .route("/assets/{id}/writeback", post(assets::writeback))
        // Phase 4: the AI index.
        .route("/assets/search", post(ai::search))
        .route("/assets/{id}/transcript", get(ai::transcript))
        .route("/assets/{id}/clips", post(clips::create))
        .route("/clips", get(clips::list))
        .route("/clips/{id}", get(clips::get).delete(clips::delete))
        // Phase 5: live streaming.
        .route("/live-streams", post(live::create).get(live::list))
        .route("/live-streams/{id}", get(live::get).delete(live::delete))
        .route("/live-streams/{id}/rotate-key", post(live::rotate_key))
        .route("/live-streams/{id}/playback-ids", post(live::create_playback_id))
        // Phase 5: live clipping.
        .route("/live-streams/{id}/clips", post(live::clips::create).get(live::clips::list))
        .route("/assets/{id}/highlights", post(live::clips::highlights))
        .route("/index", get(ai::library))
        .route("/index/backfill", post(ai::backfill))
        .route("/usage", get(janitor::get_usage))
        .route("/analytics/views", get(analytics::get_views))
        .route("/analytics/export", get(analytics::get_export))
        .route("/analytics/delivery", get(analytics::get_delivery))
        .route("/analytics/viewers/{viewer_id}", delete(deletion::delete_viewer))
        .route("/settings", get(janitor::get_settings).patch(janitor::patch_settings))
        .route("/features", get(features::list))
        .route("/vpc/pools", get(vpc::list))
        .route("/regions", get(regions::list))
        .route("/origin-outages", get(origin::list))
        .route("/watch-folders", post(watch::create).get(watch::list))
        .route("/watch-folders/{id}", get(watch::get).delete(watch::delete))
        .route("/webhook-endpoints", post(webhooks::create).get(webhooks::list))
        .route("/webhook-endpoints/{id}", delete(webhooks::delete))
        .route("/webhook-endpoints/{id}/test", post(webhooks::test))
        .route("/webhook-endpoints/{id}/rotate-secret", post(webhooks::rotate_secret))
        .route("/webhook-deliveries", get(webhooks::deliveries))
        .route("/webhook-deliveries/{event_id}/{endpoint_id}/replay", post(webhooks::replay))
        .route("/uploads", post(uploads::create))
        .route("/uploads/{id}", get(uploads::get))
        .route("/playback-ids", post(playback::create))
        .route("/playback-ids/{id}", get(playback::get).delete(playback::disable))
        .route("/playback-ids/{id}/p2p", get(p2p::get).put(p2p::set))
        .route("/playback-ids/{id}/p2p/rotate", post(p2p::rotate))
        // Phase 5: URL-token playback for TVs and casting receivers.
        .route("/playback-ids/{id}/device-url", get(tv::device_url))
        .route(
            "/signing-keys",
            post(playback::create_signing_key).get(playback::list_signing_keys),
        )
        .route("/signing-keys/{id}", delete(playback::revoke_signing_key))
        .route("/me", get(accounts::me))
        .route("/billing", get(billing::get))
        .route("/billing/checkout", post(billing::checkout))
        .route("/logout", post(accounts::logout))
        .route("/api-keys", post(api_keys::create).get(api_keys::list))
        .route("/api-keys/{id}", delete(api_keys::revoke))
        .route("/cdns", post(cdns::create).get(cdns::list))
        .route("/cdns/{id}", get(cdns::get).patch(cdns::patch).delete(cdns::delete))
        .route("/cdns/{id}/rotate-key", post(cdns::rotate_key))
        // Phase 3 week 33: deletion on request, data-key rotation.
        .route("/account/delete", post(deletion::request))
        .route("/account/delete/confirm", post(deletion::confirm))
        .route("/account/rotate-data-key", post(rotation::rotate_data_key))
        // Layers run outermost-last-added: auth, then idempotency, then the handler.
        .layer(middleware::from_fn_with_state(
            state.clone(),
            idempotency::layer,
        ))
        .layer(middleware::from_fn_with_state(state.clone(), auth::layer));

    Router::new()
        .nest("/v1", v1)
        // Self-serve: no credentials yet.
        .route("/v1/signup", post(accounts::signup))
        .route("/v1/login", post(accounts::login))
        .route("/verify-email", get(accounts::verify_email))
        // Stripe's webhook authenticates with its signature.
        .route("/stripe/webhook", post(billing::stripe_webhook))
        // tus endpoints authenticate with the upload URL's capability, not an API key.
        .nest("/v1/tus", uploads::tus_router())
        .route("/healthz", get(|| async { "ok" }))
        .route("/dashboard", get(dashboard))
        .route("/player.js", get(player_js))
        .route("/cast/receiver.html", get(tv::receiver_html))
        .route("/cast/receiver.js", get(tv::receiver_js))
        .route("/status", get(status::status_page))
        .route("/status.json", get(status::status_json))
        .route("/docs", get(status::docs_page))
        // Week 35: runbooks every alert links to, Prometheus metrics, incidents.
        .route("/docs/runbooks", get(runbooks::index))
        .route("/docs/runbooks.json", get(runbooks::index_json))
        .route("/docs/runbooks/{id}", get(runbooks::page))
        .route("/_metrics", get(metrics::scrape))
        .route("/ops/incidents", post(incidents::create).get(incidents::list))
        .route("/ops/incidents/{id}", patch(incidents::update))
        // Google's redirect lands here (a browser, no API key): the state nonce is the capability.
        .route("/oauth/google/callback", get(oauth::callback))
        .route("/drive/picker", get(oauth::picker_page))
        .route("/openapi.json", get(|| async { axum::Json(openapi::document()) }))
        .route("/readyz", get(readyz))
        // A deleted account's receipt: its own token, no API key (week 33).
        .route("/deletion-receipts/{id}", get(deletion::get_receipt))
        // Workers' credential broker: worker tokens, not API keys (week 33).
        .route("/internal/v1/credential-grants", post(grants::issue))
        .fallback(|| async { Problem::not_found("route") })
        .layer(DefaultBodyLimit::max(1 << 20))
        .layer(middleware::from_fn(security_headers))
        .layer(middleware::from_fn(metrics::api_layer))
        .layer(middleware::from_fn(request_log))
        .with_state(state)
}

/// The dashboard (Phase 2 week 23): sign-up, onboarding (connect storage, register a video, watch it), assets (with a
/// per-asset QoE panel), viewer analytics (week 26: QoE cards, inline SVG series, breakdowns, export)…
async fn dashboard() -> axum::response::Html<&'static str> {
    axum::response::Html(include_str!("dashboard.html"))
}

/// `<tessera-player>` for the dashboard and for sites that want it from Tessera.
async fn player_js() -> impl axum::response::IntoResponse {
    (
        [(axum::http::header::CONTENT_TYPE, "text/javascript; charset=utf-8"), (axum::http::header::CACHE_CONTROL, "public, max-age=300")],
        include_str!("../../../player/tessera-player.js"),
    )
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

/// One log line per request: method, path, status, latency, request id. Never the query string or headers (they can
/// carry tokens and keys). Hardening for every API response (the playback edge is separate: players embed it).
async fn security_headers(req: Request, next: Next) -> Response {
    use axum::http::{HeaderValue, header};
    let mut r = next.run(req).await;
    let h = r.headers_mut();
    h.insert(header::X_CONTENT_TYPE_OPTIONS, HeaderValue::from_static("nosniff"));
    h.insert(header::REFERRER_POLICY, HeaderValue::from_static("no-referrer"));
    h.insert(header::X_FRAME_OPTIONS, HeaderValue::from_static("DENY"));
    // Week 33 (finding L2): no framing, plugins or <base> rewriting on any page.
    if !h.contains_key(header::CONTENT_SECURITY_POLICY) {
        h.insert(header::CONTENT_SECURITY_POLICY, HeaderValue::from_static("frame-ancestors 'none'; object-src 'none'; base-uri 'none'"));
    }
    if !h.contains_key(header::CACHE_CONTROL) {
        h.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    }
    r
}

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
