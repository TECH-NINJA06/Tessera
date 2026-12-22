//! Request metrics and `GET /_metrics` (Phase 3 week 35: "SLO dashboards, on-call, runbooks, status page"; spec:
//! "Playback API and manifest availability 99.95%").

use std::time::Instant;

use axum::extract::{Request, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use tessera_connector::origin::{ErrorSource, error_source};
use tessera_metrics::catalog::{ANALYTICS_FAILED_FLUSHES, ANALYTICS_ROWS, BUILD_INFO, HTTP_DURATION, HTTP_REQUESTS};
use tessera_metrics::{Sample, counter, histogram};

use crate::problem::{Problem, ProblemCode};
use crate::state::AppState;

/// The route class of a control-plane path.
pub fn api_class(path: &str) -> &'static str {
    if path.starts_with("/v1/") { "api" } else { "other" }
}

/// The route class of a playback edge path: manifests and playlists (and content
/// steering), media objects, beacons.
pub fn edge_class(path: &str) -> &'static str {
    let p = path.trim_start_matches('/');
    if p.is_empty() || p == "_health" {
        return "other";
    }
    if p.ends_with("/beacon") {
        return "beacon";
    }
    if p.ends_with(".m3u8") || p.ends_with(".mpd") || p.ends_with("/steering") {
        return "manifest";
    }
    if p.ends_with("/thumbnail.jpg") || p.ends_with("/storyboard.vtt") || !p.contains('/') {
        return "other";
    }
    "segment"
}

/// `ok`, `client_error`, `origin_error` or `tessera_error`.
pub fn outcome(status: StatusCode, code: Option<&str>) -> &'static str {
    if status.is_server_error() {
        match code.map(error_source) {
            Some(ErrorSource::CustomerStorage) => "origin_error",
            _ => "tessera_error",
        }
    } else if status.is_client_error() {
        "client_error"
    } else {
        "ok"
    }
}

fn observe(class: &'static str, started: Instant, resp: &Response) {
    let code = resp.extensions().get::<ProblemCode>().map(|c| c.0.as_ref());
    counter(&HTTP_REQUESTS, &[class, outcome(resp.status(), code)]).inc();
    histogram(&HTTP_DURATION, &[class]).observe(started.elapsed().as_secs_f64());
}

/// Middleware for the control-plane router.
pub async fn api_layer(req: Request, next: Next) -> Response {
    let class = api_class(req.uri().path());
    let started = Instant::now();
    let resp = next.run(req).await;
    observe(class, started, &resp);
    resp
}

/// Middleware for the playback edge router.
pub async fn edge_layer(req: Request, next: Next) -> Response {
    let class = edge_class(req.uri().path());
    let started = Instant::now();
    let resp = next.run(req).await;
    observe(class, started, &resp);
    resp
}

/// Samples only this process's state knows: the QoE sink, the build.
fn state_samples(state: &AppState) -> Vec<Sample> {
    let mut out = vec![Sample { family: &BUILD_INFO, labels: vec!["api".into(), env!("CARGO_PKG_VERSION").into()], value: 1.0 }];
    if let Some(a) = &state.config.analytics {
        for (table, sink) in [("beacons", &a.beacons), ("cmcd_requests", &a.cmcd)] {
            let s = sink.stats.snapshot();
            for (result, v) in [("accepted", s.accepted), ("written", s.written), ("dropped", s.dropped)] {
                out.push(Sample { family: &ANALYTICS_ROWS, labels: vec![table.into(), result.into()], value: v as f64 });
            }
            out.push(Sample { family: &ANALYTICS_FAILED_FLUSHES, labels: vec![table.into()], value: s.failed_flushes as f64 });
        }
    }
    out
}

/// `GET /_metrics`.
pub async fn scrape(State(state): State<AppState>, headers: HeaderMap) -> Response {
    let auth = headers.get(header::AUTHORIZATION).and_then(|v| v.to_str().ok());
    match state.config.metrics_key.as_ref() {
        Some(k) if !tessera_metrics::bearer_ok(auth, k.expose()) => {
            return Problem::new(StatusCode::UNAUTHORIZED, "metrics.unauthorized", "Metrics key required")
                .detail("send Authorization: Bearer <TESSERA_METRICS_KEY>")
                .into_response();
        }
        Some(_) => {}
        None if state.config.dev_mode => {}
        None => return Problem::not_found("route").into_response(),
    }
    (
        [(header::CONTENT_TYPE, tessera_metrics::CONTENT_TYPE)],
        tessera_metrics::render_with(&state_samples(&state)),
    )
        .into_response()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classes_and_outcomes() {
        assert_eq!(api_class("/v1/assets"), "api");
        assert_eq!(api_class("/status"), "other");
        assert_eq!(edge_class("/abc123.m3u8"), "manifest");
        assert_eq!(edge_class("/abc123/hls/720p.m3u8"), "manifest");
        assert_eq!(edge_class("/abc123/steering"), "manifest");
        assert_eq!(edge_class("/abc123/cmaf/720p/seg_00001.m4s"), "segment");
        assert_eq!(edge_class("/abc123/beacon"), "beacon");
        assert_eq!(edge_class("/abc123/thumbnail.jpg"), "other");
        assert_eq!(edge_class("/_health"), "other");
        assert_eq!(outcome(StatusCode::OK, None), "ok");
        assert_eq!(outcome(StatusCode::NOT_FOUND, Some("resource.not_found")), "client_error");
        assert_eq!(outcome(StatusCode::BAD_GATEWAY, Some("connection.permission_denied")), "origin_error");
        assert_eq!(outcome(StatusCode::BAD_GATEWAY, Some("origin.unavailable")), "origin_error");
        assert_eq!(outcome(StatusCode::BAD_GATEWAY, Some("shield.unavailable")), "tessera_error");
        assert_eq!(outcome(StatusCode::INTERNAL_SERVER_ERROR, None), "tessera_error");
    }
}
