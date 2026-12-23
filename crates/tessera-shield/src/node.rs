//! One shield node's request handling, independent of the HTTP server it runs in (the `tessera-shield` binary adapts
//! it to Pingora).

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
/// On an error response: who caused it (`customer_origin` or `tessera`).
pub const CAUSE_HEADER: &str = "x-shield-cause";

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
    /// Earlier cluster keys still accepted (rotation).
    previous_keys: Vec<String>,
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
        Node { shield, ring, key, previous_keys: vec![], http, cat_keys: vec![], gate: None }
    }

    /// Also accept these earlier cluster keys (`TESSERA_SHIELD_KEYS_PREVIOUS`).
    pub fn with_previous_keys(mut self, keys: Vec<String>) -> Self {
        self.previous_keys = keys.into_iter().filter(|k| !k.is_empty()).collect();
        self
    }

    fn key_ok(&self, presented: Option<&str>) -> bool {
        let Some(p) = presented else { return false };
        self.key.iter().chain(&self.previous_keys).fold(false, |ok, k| ok | ct_eq(p, k))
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
        if self.key.is_some() && !self.key_ok(req.auth) && !self.cat_ok(&req) {
            return NodeResponse::text(401, "missing or wrong x-tessera-shield-key or Common Access Token");
        }
        if let Some(t) = req.path.strip_prefix("/_purge/t/") {
            // The cluster key itself, not a CAT (which only grants reads of a path).
            if req.method != "POST" || (self.key.is_some() && !self.key_ok(req.auth)) {
                return NodeResponse::text(405, "POST with the cluster key");
            }
            let Ok(tenant) = uuid::Uuid::parse_str(t) else { return NodeResponse::text(404, "bad tenant") };
            let n = self.shield.purge_tenant(tenant);
            return NodeResponse {
                status: 200,
                headers: vec![("content-type", "application/json".into())],
                body: Bytes::from(json!({"purged": n}).to_string()),
            };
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
                if let Some(c) = e.cause() {
                    // The edge reports customer-origin failures separately.
                    r.headers.push((CAUSE_HEADER, c.as_str().to_string()));
                }
                if e.status() == 503 {
                    // Back off instead of retrying into an exhausted budget.
                    r.headers.push(("retry-after", "1".into()));
                }
                r
            }
        }
    }

    /// Phase 5 live: `PUT` an object into the cache of the node that owns its path (cluster key only, not CATs).
    pub async fn push(&self, path: &str, auth: Option<&str>, forwarded_by: Option<&str>, body: Bytes) -> NodeResponse {
        if self.key.is_some() && !self.key_ok(auth) {
            return NodeResponse::text(401, "pushes need the cluster key");
        }
        if !path.starts_with("/t/") || path.contains("/../") || body.len() > 64 << 20 {
            return NodeResponse::text(400, "push /t/<tenant>/<connection>/<path>, at most 64 MiB");
        }
        if forwarded_by.is_none() {
            for peer in self.ring.candidates(&route_key(path, 0)) {
                if self.ring.is_self(&peer) {
                    break;
                }
                let mut r = self.http.put(format!("{}{path}", peer.url)).header(FORWARDED_HEADER, self.ring.self_id.as_str()).body(body.clone());
                if let Some(k) = &self.key {
                    r = r.header(AUTH_HEADER, k.as_str());
                }
                match r.send().await {
                    Ok(resp) => return NodeResponse::text(resp.status().as_u16(), ""),
                    Err(_) => peer.set_healthy(false),
                }
            }
        }
        self.shield.push(path, body);
        NodeResponse { status: 204, headers: vec![], body: Bytes::new() }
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
        for name in ["content-range", "accept-ranges", "x-shield", "x-shield-node", "retry-after", "content-type", CAUSE_HEADER] {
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
        out.push_str("# HELP tessera_shield_failed_requests_total Failed requests by cause (customer_origin: the customer's storage; tessera: the shield).\n# TYPE tessera_shield_failed_requests_total counter\n");
        for (cause, v) in [("customer_origin", s.failed_origin), ("tessera", s.failed_tessera)] {
            out.push_str(&format!("tessera_shield_failed_requests_total{{node=\"{node}\",cause=\"{cause}\"}} {v}\n"));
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
    async fn serve(axum::extract::State(node): axum::extract::State<Arc<Node>>, method: Method, uri: Uri, h: HeaderMap, body: Bytes) -> axum::response::Response {
        let get = |n: &str| h.get(n).and_then(|v| v.to_str().ok());
        let r = if method == Method::PUT {
            node.push(uri.path(), get(AUTH_HEADER), get(FORWARDED_HEADER), body).await
        } else {
            node.handle(NodeRequest {
                method: method.as_str(),
                path: uri.path(),
                range: get("range"),
                auth: get(AUTH_HEADER),
                forwarded_by: get(FORWARDED_HEADER),
                prefetch: get(PREFETCH_HEADER) == Some("1"),
                cat: tessera_tokens::cat::from_request(uri.query(), get(tessera_tokens::cat::HEADER)).into_iter().collect(),
                traceparent: get(tessera_telemetry::TRACEPARENT),
            })
            .await
        };
        let mut resp = axum::response::Response::new(axum::body::Body::from(r.body));
        *resp.status_mut() = axum::http::StatusCode::from_u16(r.status).unwrap_or(axum::http::StatusCode::BAD_GATEWAY);
        for (k, v) in r.headers {
            if let Ok(v) = axum::http::HeaderValue::from_str(&v) {
                resp.headers_mut().insert(k, v);
            }
        }
        resp
    }
    axum::Router::new().fallback(serve).layer(axum::extract::DefaultBodyLimit::max(64 << 20)).with_state(node)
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

    struct Down;

    #[async_trait::async_trait]
    impl Origin for Down {
        async fn read(&self, _path: &str, _start: u64, _len: u64, _m: bool) -> Result<(Bytes, u64), FetchError> {
            Err(FetchError::Origin("AccessDenied".into()))
        }
    }

    /// Week 35: a failure of the customer's origin is labelled as theirs (header and
    /// metrics), apart from the shield's own, for the segment delivery SLO.
    #[tokio::test]
    async fn customer_origin_failures_are_labelled() {
        let shield = crate::Shield::new(ShieldConfig::default(), Arc::new(Down)).unwrap();
        let node = Node::new(shield, Arc::new(Ring::single("s1", "http://127.0.0.1:1")), None);
        let req = |path| NodeRequest { method: "GET", path, range: None, auth: None, forwarded_by: None, prefetch: false, cat: vec![], traceparent: None };
        let r = node.handle(req("/t/a/c/seg.m4s")).await;
        assert_eq!(r.status, 502);
        assert!(r.headers.iter().any(|(k, v)| *k == CAUSE_HEADER && v == "customer_origin"), "{:?}", r.headers);
        let m = String::from_utf8(node.handle(req("/_metrics")).await.body.to_vec()).unwrap();
        assert!(m.contains("tessera_shield_failed_requests_total{node=\"s1\",cause=\"customer_origin\"} 1"), "{m}");
        assert!(m.contains("tessera_shield_failed_requests_total{node=\"s1\",cause=\"tessera\"} 0"), "{m}");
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

    /// Week 33: cluster-key rotation with no downtime, and the D2 purge.
    #[tokio::test]
    async fn previous_cluster_keys_and_tenant_purge() {
        let shield = crate::Shield::new(ShieldConfig::default(), Arc::new(Fixed)).unwrap();
        let ring = Arc::new(Ring::single("s1", "http://127.0.0.1:1"));
        let node = Node::new(shield.clone(), ring.clone(), Some("new-key".into())).with_previous_keys(vec!["old-key".into()]);
        let req = |method: &'static str, path: &'static str, auth: Option<&'static str>| NodeRequest { method, path, range: None, auth, forwarded_by: None, prefetch: false, cat: vec![], traceparent: None };
        let t1 = "/t/0193c0de-0000-7000-8000-000000000001/c/seg.m4s";
        let t2 = "/t/0193c0de-0000-7000-8000-000000000002/c/seg.m4s";
        // During the overlap both keys work; a wrong one does not.
        assert_eq!(node.handle(req("GET", t1, Some("old-key"))).await.status, 200);
        assert_eq!(node.handle(req("GET", t2, Some("new-key"))).await.status, 200);
        assert_eq!(node.handle(req("GET", t1, Some("older-key"))).await.status, 401);
        // Purge: the cluster key only, POST only; drops tenant 1's slices, not tenant 2's.
        assert!(shield.cache.ram_usage().1 >= 2);
        assert_eq!(node.handle(req("POST", "/_purge/t/0193c0de-0000-7000-8000-000000000001", None)).await.status, 401);
        assert_eq!(node.handle(req("GET", "/_purge/t/0193c0de-0000-7000-8000-000000000001", Some("new-key"))).await.status, 405);
        let r = node.handle(req("POST", "/_purge/t/0193c0de-0000-7000-8000-000000000001", Some("new-key"))).await;
        assert_eq!(r.status, 200);
        let v: serde_json::Value = serde_json::from_slice(&r.body).unwrap();
        assert!(v["purged"].as_u64().unwrap() >= 1, "{v}");
        assert_eq!(shield.cache.purge_prefix("/t/0193c0de-0000-7000-8000-000000000001/"), 0, "already gone");
        assert!(shield.cache.purge_prefix("/t/0193c0de-0000-7000-8000-000000000002/") >= 1, "other tenants keep theirs");
        // The overlap ends: the old key is refused.
        let node = Node::new(shield, ring, Some("new-key".into()));
        assert_eq!(node.handle(req("GET", t1, Some("old-key"))).await.status, 401);
        assert_eq!(node.handle(req("GET", t1, Some("new-key"))).await.status, 200);
    }

    struct Missing;

    #[async_trait::async_trait]
    impl Origin for Missing {
        async fn read(&self, _path: &str, _start: u64, _len: u64, _m: bool) -> Result<(Bytes, u64), FetchError> {
            Err(FetchError::NotFound)
        }
    }

    /// Phase 5: a live worker pushes objects into the cache before storage has them; playlists are replaced in place.
    #[tokio::test]
    async fn live_pushes_are_served_from_cache() {
        let shield = crate::Shield::new(ShieldConfig { slice_size: 1 << 20, ..ShieldConfig::default() }, Arc::new(Missing)).unwrap();
        let node = Node::new(shield, Arc::new(Ring::single("s1", "http://127.0.0.1:1")), Some("k".into()));
        let get = |path: &'static str, range: Option<&'static str>| NodeRequest { method: "GET", path, range, auth: Some("k"), forwarded_by: None, prefetch: false, cat: vec![], traceparent: None };
        let seg = "/t/0193c0de-0000-7000-8000-000000000001/c/root/a/r/cmaf/1080p/seg_00001.m4s";
        assert_eq!(node.handle(get(seg, None)).await.status, 404);
        let data: Vec<u8> = (0..(5 << 19)).map(|i| (i % 251) as u8).collect();
        assert_eq!(node.push(seg, Some("bad"), None, Bytes::from(data.clone())).await.status, 401);
        assert_eq!(node.push("/elsewhere", Some("k"), None, Bytes::new()).await.status, 400);
        assert_eq!(node.push(seg, Some("k"), None, Bytes::from(data.clone())).await.status, 204);
        let r = node.handle(get(seg, None)).await;
        assert_eq!((r.status, r.body.len()), (200, data.len()));
        assert_eq!(&r.body[..], &data[..]);
        let r = node.handle(get(seg, Some("bytes=1048570-1048580"))).await;
        assert_eq!((r.status, &r.body[..]), (206, &data[1_048_570..=1_048_580]));
        let pl = "/t/0193c0de-0000-7000-8000-000000000001/c/root/a/r/live/1080p.m3u8";
        node.push(pl, Some("k"), None, Bytes::from_static(b"#EXTM3U\n1")).await;
        node.push(pl, Some("k"), None, Bytes::from_static(b"#EXTM3U\n2")).await;
        assert_eq!(&node.handle(get(pl, None)).await.body[..], b"#EXTM3U\n2");
    }
}
