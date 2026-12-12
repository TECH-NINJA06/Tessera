//! One shield node's request handling, independent of the HTTP server it runs in
//! (the `tessera-shield` binary adapts it to Pingora).
//!
//! - **Edge-to-shield auth:** every request must carry `x-tessera-shield-key` equal to
//!   the cluster key (the CDN adds it as a custom origin header; the Tessera edge
//!   adds it itself). Only `/_health` is open.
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

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use serde_json::json;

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
    http: reqwest::Client,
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
        Node { shield, ring, key, http }
    }

    pub async fn handle(&self, req: NodeRequest<'_>) -> NodeResponse {
        if req.path == "/_health" {
            return NodeResponse::text(200, "ok");
        }
        if let Some(k) = &self.key
            && !req.auth.is_some_and(|a| ct_eq(a, k))
        {
            return NodeResponse::text(401, "missing or wrong x-tessera-shield-key");
        }
        match req.path {
            "/_stats" => return self.stats_response(),
            "/_metrics" => return self.metrics_response(),
            _ => {}
        }
        if req.method != "GET" && req.method != "HEAD" {
            return NodeResponse::text(405, "GET and HEAD only");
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
                match self.forward(&peer.url, &req).await {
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
    async fn forward(&self, base: &str, req: &NodeRequest<'_>) -> Result<NodeResponse, reqwest::Error> {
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
