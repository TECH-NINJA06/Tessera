//! One shield node's request handling, independent of the HTTP server it runs in
//! (the `tessera-shield` binary adapts it to Pingora).
//!
//! - **Edge-to-shield auth:** every request must carry `x-tessera-shield-key` equal to
//!   the cluster key (the CDN adds it as a custom origin header; the Tessera edge
//!   adds it itself). Only `/_health` is open. Alternatively (week 31) a CDN can
//!   present a CTA-5007 Common Access Token (`cat` query parameter or
//!   `CTA-Common-Access-Token` header) signed with one of the node's CAT keys and
//!   scoped (`catu`) to the requested path: it expires and covers only what it
//!   names, unlike a static shared header.
//! - **Routing:** a request belongs to the node that ranks highest for its key
//!   ([`crate::ring`]). Other nodes forward it there, marked `x-tessera-forwarded`
//!   so it is never forwarded twice. If the owner cannot be reached it is marked down
//!   and the next-ranked node (possibly this one) serves: a dead node costs viewers
//!   nothing beyond the failed connection attempt.
//! - **Prefetch:** read-ahead also belongs to the owner. When a node serves a miss it
//!   sends the owner of each next segment a fire-and-forget hint
//!   (`x-tessera-prefetch: 1`), so the cluster still fetches every slice once.
//! - **Health:** peers are probed every second; a peer that answers again is
//!   brought back.
//! - **Region (Phase 3 week 30):** with a [`RegionGate`], tenants not allowed in the
//!   node's region get 403 `region.not_allowed` before cache or origin. Requests
//!   with a `traceparent` are spans of the playback session's trace, tagged with
//!   tenant, region, node and cache outcome.

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use serde_json::json;

use crate::region::RegionGate;
use crate::ring::{Ring, route_key};
use crate::shield::Shield;

pub const AUTH_HEADER: &str = "x-tessera-shield-key";
pub const FORWARDED_HEADER: &str = "x-tessera-forwarded";
pub const PREFETCH_HEADER: &str = "x-tessera-prefetch";

pub struct NodeRequest<'a> {
    pub method: &'a str,
    pub path: &'a str,
    pub range: Option<&'a str>,
    pub auth: Option<&'a str>,
    pub forwarded_by: Option<&'a str>,
    /// A peer's read-ahead hint (`x-tessera-prefetch: 1`): warm the cache, send no body.
    pub prefetch: bool,
    /// Common Access Tokens the request carries (header, then `cat` parameters).
    pub cat: Vec<&'a str>,
    /// W3C `traceparent` of the edge's (or forwarding peer's) span.
    pub traceparent: Option<&'a str>,
}

#[derive(Debug)]
pub struct NodeResponse {
    pub status: u16,
    pub headers: Vec<(&'static str, String)>,
    pub body: Bytes,
}

impl NodeResponse {
    fn text(status: u16, body: &str) -> Self {
        NodeResponse {
            status,
            headers: vec![("content-type", "text/plain".into())],
            body: Bytes::from(body.to_string()),
        }
    }
}

pub struct Node {
    pub shield: Arc<Shield>,
    pub ring: Arc<Ring>,
    key: Option<String>,
    /// CAT keys (kid, key) accepted instead of the cluster key.
    cat_keys: Vec<(String, Vec<u8>)>,
    http: reqwest::Client,
    /// This node's region and its pinning check.
    gate: Option<Arc<RegionGate>>,
}

fn ct_eq(a: &str, b: &str) -> bool {
    a.len() == b.len() && a.bytes().zip(b.bytes()).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

fn range_start(range: Option<&str>) -> u64 {
    range
        .and_then(|r| r.strip_prefix("bytes="))
        .and_then(|r| r.split('-').next())
        .and_then(|s| s.trim().parse().ok())
        .unwrap_or(0)
}

impl Node {
    /// `key: None` disables auth (single-node development only).
    pub fn new(shield: Arc<Shield>, ring: Arc<Ring>, key: Option<String>) -> Self {
        let http = reqwest::Client::builder()
            .pool_max_idle_per_host(256)
            .connect_timeout(Duration::from_millis(500))
            .timeout(Duration::from_secs(30))
            .build()
            .expect("http client");
        if ring.peers.len() > 1 {
            let (ring, http, key) = (ring.clone(), http.clone(), key.clone());
            shield.set_prefetch_router(Arc::new(move |path: &str| {
                let Some(owner) = ring.candidates(&route_key(path, 0)).into_iter().next() else {
                    return true;
                };
                if ring.is_self(&owner) {
                    return true;
                }
                let Ok(rt) = tokio::runtime::Handle::try_current() else { return true };
                let mut req = http
                    .head(format!("{}{path}", owner.url))
                    .header(FORWARDED_HEADER, ring.self_id.as_str())
                    .header(PREFETCH_HEADER, "1");
                if let Some(k) = &key {
                    req = req.header(AUTH_HEADER, k.as_str());
                }
                // Best effort: a lost hint only costs a later miss on the owner.
                rt.spawn(async move {
                    let _ = req.send().await;
                });
                false
            }));
        }
        Node { shield, ring, key, cat_keys: vec![], http, gate: None }
    }

    /// Accept Common Access Tokens under these keys (`TESSERA_SHIELD_CAT_KEYS`).
    pub fn with_cat_keys(mut self, keys: Vec<(String, Vec<u8>)>) -> Self {
        self.cat_keys = keys;
        self
    }

    /// A valid CAT for this path under one of the node's keys.
    fn cat_ok(&self, req: &NodeRequest<'_>) -> bool {
        let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_secs() as i64);
        req.cat.iter().any(|t| {
            let Ok(kid) = tessera_tokens::cat::key_id(t) else { return false };
            self.cat_keys.iter().filter(|(k, _)| *k == kid).any(|(_, key)| {
                tessera_tokens::cat::validate(t, key, &tessera_tokens::cat::Request::path(req.path), now, None).is_ok()
            })
        })
    }

    /// Enforce region pinning for this node's region.
    pub fn with_region(mut self, gate: Arc<RegionGate>) -> Self {
        self.gate = Some(gate);
        self
    }

    pub fn region(&self) -> Option<&str> {
        self.gate.as_ref().map(|g| g.region.as_str())
    }

    pub async fn handle(&self, req: NodeRequest<'_>) -> NodeResponse {
        let tenant = RegionGate::tenant_of(req.path);
        let span = match (tenant, req.traceparent.and_then(tessera_telemetry::parse_traceparent)) {
            (Some(t), Some(parent)) => {
                tessera_telemetry::span("shield.request", parent, t, None, self.region().unwrap_or(""), &self.ring.self_id)
            }
            _ => tracing::Span::none(),
        };
        let r = self.handle_inner(req, tenant, &span).await;
        let cache = r.headers.iter().find(|(k, _)| *k == "x-shield").map(|(_, v)| v.as_str()).unwrap_or("none");
        span.record("cache", cache);
        span.record("outcome", r.status);
        r
    }

    async fn handle_inner(&self, req: NodeRequest<'_>, tenant: Option<uuid::Uuid>, span: &tracing::Span) -> NodeResponse {
        if req.path == "/_health" {
            return NodeResponse::text(200, "ok");
        }
        if let Some(k) = &self.key
            && !req.auth.is_some_and(|a| ct_eq(a, k))
            && !self.cat_ok(&req)
        {
            return NodeResponse::text(401, "missing or wrong x-tessera-shield-key or Common Access Token");
        }
        match req.path {
            "/_stats" => return self.stats_response(),
            "/_metrics" => return self.metrics_response(),
            _ => {}
        }
        if req.method != "GET" && req.method != "HEAD" {
            return NodeResponse::text(405, "GET and HEAD only");
        }
        if let (Some(gate), Some(t)) = (&self.gate, tenant) {
            match gate.allows(t).await {
                Ok(true) => {}
                Ok(false) => return NodeResponse::text(403, "region.not_allowed: the tenant is not allowed in this shield's region"),
                Err(e) => return NodeResponse::text(503, &e.to_string()),
            }
        }
        if req.prefetch && req.forwarded_by.is_some() {
            self.shield.prefetch(req.path);
            return NodeResponse { status: 204, headers: vec![], body: Bytes::new() };
        }
        if req.forwarded_by.is_none() {
            let key = route_key(req.path, range_start(req.range));
            for peer in self.ring.candidates(&key) {
                if self.ring.is_self(&peer) {
                    break;
                }
                match self.forward(&peer.url, &req, span).await {
                    Ok(mut r) => {
                        peer.forwarded.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        r.headers.push(("x-shield-route", format!("{}->{}", self.ring.self_id, peer.id)));
                        return r;
                    }
                    Err(_) => {
                        peer.failures.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        peer.set_healthy(false);
                    }
                }
            }
        }
        self.serve_local(&req).await
    }

    async fn serve_local(&self, req: &NodeRequest<'_>) -> NodeResponse {
        match self.shield.serve(req.path, req.range).await {
            Ok(r) => {
                let mut headers = vec![
                    ("accept-ranges", "bytes".to_string()),
                    ("x-shield", r.cache.as_str().to_string()),
                    ("x-shield-node", self.ring.self_id.clone()),
                ];
                if let Some(cr) = r.content_range {
                    headers.push(("content-range", cr));
                }
                NodeResponse {
                    status: r.status,
                    headers,
                    body: if req.method == "HEAD" { Bytes::new() } else { r.body },
                }
            }
            Err(e) => {
                let mut r = NodeResponse::text(e.status(), &e.to_string());
                if e.status() == 503 {
                    // Back off instead of retrying into an exhausted budget.
                    r.headers.push(("retry-after", "1".into()));
                }
                r
            }
        }
    }

    /// Forward to the owner. A connection failure is an `Err` (fail over); any HTTP
    /// answer, even an error status, is the owner's answer.
    async fn forward(&self, base: &str, req: &NodeRequest<'_>, span: &tracing::Span) -> Result<NodeResponse, reqwest::Error> {
        let mut r = self
            .http
            .request(
                if req.method == "HEAD" { reqwest::Method::HEAD } else { reqwest::Method::GET },
                format!("{base}{}", req.path),
            )
            .header(FORWARDED_HEADER, self.ring.self_id.as_str());
        if let Some(k) = &self.key {
            r = r.header(AUTH_HEADER, k.as_str());
        }
        if let Some(range) = req.range {
            r = r.header("range", range);
        }
        if let Some(tp) = tessera_telemetry::traceparent(span).or_else(|| req.traceparent.map(str::to_string)) {
            r = r.header(tessera_telemetry::TRACEPARENT, tp);
        }
        let resp = r.send().await?;
        let status = resp.status().as_u16();
        let mut headers = vec![];
        for name in ["content-range", "accept-ranges", "x-shield", "x-shield-node", "retry-after", "content-type"] {
            if let Some(v) = resp.headers().get(name).and_then(|v| v.to_str().ok()) {
                headers.push((name, v.to_string()));
            }
        }
        let body = resp.bytes().await?;
        Ok(NodeResponse { status, headers, body })
    }

    fn stats_response(&self) -> NodeResponse {
        let peers: Vec<_> = self
            .ring
            .peers
            .iter()
            .map(|p| {
                json!({
                    "id": p.id, "healthy": p.is_healthy(),
                    "forwarded": p.forwarded.load(std::sync::atomic::Ordering::Relaxed),
                    "failures": p.failures.load(std::sync::atomic::Ordering::Relaxed),
                })
            })
            .collect();
        let body = json!({"node": self.ring.self_id, "shield": self.shield.stats(), "peers": peers});
        NodeResponse {
            status: 200,
            headers: vec![("content-type", "application/json".into())],
            body: Bytes::from(body.to_string()),
        }
    }

    /// Prometheus text format (deploy/grafana/tessera-shield.json charts these).
    fn metrics_response(&self) -> NodeResponse {
        let s = self.shield.stats();
        let node = &self.ring.self_id;
        let mut out = String::new();
        let mut counter = |name: &str, help: &str, v: u64| {
            out.push_str(&format!(
                "# HELP tessera_shield_{name} {help}\n# TYPE tessera_shield_{name} counter\ntessera_shield_{name}{{node=\"{node}\"}} {v}\n"
            ));
        };
        counter("requests_total", "Requests served by this node.", s.requests);
        counter("request_hits_total", "Requests served entirely from cache.", s.request_hits);
        counter("stale_served_total", "Responses served stale because the origin could not answer.", s.stale_served);
        counter("coalesced_total", "Misses that joined an in-flight origin read.", s.coalesced);
        counter("origin_requests_total", "Origin reads.", s.origin_requests);
        counter("origin_bytes_total", "Bytes read from origin.", s.origin_bytes);
        counter("origin_errors_total", "Failed origin reads.", s.origin_errors);
        counter("budget_exhausted_total", "Reads refused because the origin budget was spent.", s.budget_exhausted);
        counter("circuit_rejections_total", "Reads refused while the origin circuit was open.", s.circuit_rejections);
        counter("prefetches_total", "Prefetch reads started.", s.prefetches);
        counter("prefetch_dropped_total", "Prefetches skipped for lack of budget.", s.prefetch_dropped);
        counter("errors_total", "Requests answered with an error.", s.errors);
        counter("ram_hits_total", "Slices served from RAM.", s.ram_hits);
        counter("disk_hits_total", "Slices served from the disk tier.", s.disk_hits);
        counter("ram_evictions_total", "Slices evicted from RAM.", s.ram_evictions);
        for (name, help, v) in [
            ("cache_ram_bytes", "Bytes cached in RAM.", s.cached_ram_bytes),
            ("cache_disk_bytes", "Bytes cached on disk.", s.cached_disk_bytes),
        ] {
            out.push_str(&format!(
                "# HELP tessera_shield_{name} {help}\n# TYPE tessera_shield_{name} gauge\ntessera_shield_{name}{{node=\"{node}\"}} {v}\n"
            ));
        }
        out.push_str("# HELP tessera_shield_peer_up Whether this node can reach the peer (1) or routes around it (0).\n# TYPE tessera_shield_peer_up gauge\n");
        for p in &self.ring.peers {
            out.push_str(&format!(
                "tessera_shield_peer_up{{node=\"{node}\",peer=\"{}\"}} {}\n",
                p.id,
                p.is_healthy() as u8
            ));
        }
        NodeResponse {
            status: 200,
            headers: vec![("content-type", "text/plain; version=0.0.4".into())],
            body: Bytes::from(out),
        }
    }
}

/// Probe peers' `/_health` every `every`; run on its own runtime or task.
pub async fn health_loop(ring: Arc<Ring>, every: Duration) {
    let http = reqwest::Client::builder()
        .timeout(Duration::from_millis(800))
        .build()
        .expect("http client");
    loop {
        for p in ring.peers.iter().filter(|p| p.id != ring.self_id) {
            let up = http
                .get(format!("{}/_health", p.url))
                .send()
                .await
                .is_ok_and(|r| r.status().is_success());
            p.set_healthy(up);
        }
        tokio::time::sleep(every).await;
    }
}

/// Serve a node over plain HTTP with axum (development, tests; production nodes run
/// on Pingora, `tessera-shield`).
pub fn router(node: Arc<Node>) -> axum::Router {
    use axum::http::{HeaderMap, Method, Uri};
    async fn serve(axum::extract::State(node): axum::extract::State<Arc<Node>>, method: Method, uri: Uri, h: HeaderMap) -> axum::response::Response {
        let get = |n: &str| h.get(n).and_then(|v| v.to_str().ok());
        let r = node
            .handle(NodeRequest {
                method: method.as_str(),
                path: uri.path(),
                range: get("range"),
                auth: get(AUTH_HEADER),
                forwarded_by: get(FORWARDED_HEADER),
                prefetch: get(PREFETCH_HEADER) == Some("1"),
                cat: tessera_tokens::cat::from_request(uri.query(), get(tessera_tokens::cat::HEADER)).into_iter().collect(),
                traceparent: get(tessera_telemetry::TRACEPARENT),
            })
            .await;
        let mut resp = axum::response::Response::new(axum::body::Body::from(r.body));
        *resp.status_mut() = axum::http::StatusCode::from_u16(r.status).unwrap_or(axum::http::StatusCode::BAD_GATEWAY);
        for (k, v) in r.headers {
            if let Ok(v) = axum::http::HeaderValue::from_str(&v) {
                resp.headers_mut().insert(k, v);
            }
        }
        resp
    }
    axum::Router::new().fallback(serve).with_state(node)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::origin::{FetchError, Origin};
    use crate::shield::ShieldConfig;
    use tessera_tokens::cat;

    struct Fixed;

    #[async_trait::async_trait]
    impl Origin for Fixed {
        async fn read(&self, _path: &str, start: u64, len: u64, _m: bool) -> Result<(Bytes, u64), FetchError> {
            let end = (start + len).min(100);
            Ok((Bytes::from(vec![7u8; (end - start) as usize]), 100))
        }
    }

    /// Week 31: a CDN may authenticate with a CAT instead of the cluster key.
    #[tokio::test]
    async fn common_access_tokens_authenticate_cdn_requests() {
        let shield = crate::Shield::new(ShieldConfig::default(), Arc::new(Fixed)).unwrap();
        let ring = Arc::new(Ring::single("s1", "http://127.0.0.1:1"));
        let key = b"cdn-origin-cat-key-0123456789abc".to_vec();
        let node = Node::new(shield, ring, Some("cluster".into())).with_cat_keys(vec![("ck_origin".into(), key.clone())]);
        let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_secs() as i64;
        let good = cat::issue(&cat::Claims::delivery("cdn-b", "/t/tenant-1/", now, now + 600), "ck_origin", &key);
        let expired = cat::issue(&cat::Claims::delivery("cdn-b", "/t/tenant-1/", now - 900, now - 300), "ck_origin", &key);
        let other_key = cat::issue(&cat::Claims::delivery("cdn-b", "/t/tenant-1/", now, now + 600), "ck_origin", b"another key");
        let status = |path: &'static str, auth: Option<&'static str>, cat: Vec<String>| {
            let node = &node;
            async move {
                let cat: Vec<&str> = cat.iter().map(String::as_str).collect();
                node.handle(NodeRequest { method: "GET", path, range: None, auth, forwarded_by: None, prefetch: false, cat, traceparent: None }).await.status
            }
        };
        assert_eq!(status("/t/tenant-1/c/seg.m4s", Some("cluster"), vec![]).await, 200);
        assert_eq!(status("/t/tenant-1/c/seg.m4s", None, vec![]).await, 401);
        assert_eq!(status("/t/tenant-1/c/seg.m4s", None, vec![good.clone()]).await, 200);
        assert_eq!(status("/t/tenant-2/c/seg.m4s", None, vec![good.clone()]).await, 401, "outside catu");
        assert_eq!(status("/t/tenant-1/c/seg.m4s", None, vec![expired]).await, 401);
        assert_eq!(status("/t/tenant-1/c/seg.m4s", None, vec![other_key]).await, 401);
        assert_eq!(status("/_stats", None, vec![good]).await, 401);
    }
}
