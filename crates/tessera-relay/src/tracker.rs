//! A WebTorrent-compatible WebSocket tracker for p2p-media-loader, run on the relay fleet (design review:
//! `tessera_api::p2p`). A signed grant from the edge names the swarms a socket may join.

use std::collections::{BTreeMap, HashMap};
use std::net::{IpAddr, SocketAddr};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};

use axum::Router;
use axum::extract::ws::{CloseFrame, Message, WebSocket, WebSocketUpgrade};
use axum::extract::{ConnectInfo, Query, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use futures::{SinkExt, StreamExt};
use rand::SeedableRng;
use rand::rngs::StdRng;
use rand::seq::IteratorRandom;
use serde_json::{Value, json};
use tessera_metrics::catalog as m;
use tessera_tokens::p2p::SwarmGrant;
use tokio::sync::mpsc;
use uuid::Uuid;

use crate::directory::BoxFut;

#[derive(Debug, Clone)]
pub struct TrackerConfig {
    /// Grant keys: the current one first, then earlier ones still accepted.
    pub keys: Vec<Vec<u8>>,
    /// Announce interval asked of clients, in seconds.
    pub interval_s: u64,
    pub max_peers_per_swarm: usize,
    pub max_swarms_per_socket: usize,
    pub max_sockets_per_ip: usize,
    pub max_offers: usize,
    /// Token bucket per socket: messages of burst, refilled per second.
    pub burst: f64,
    pub per_second: f64,
    /// How long a checked epoch is trusted, and how often open sockets are re-checked.
    pub epoch_ttl: Duration,
    pub sweep_every: Duration,
    pub max_message: usize,
    /// Use the first `X-Forwarded-For` address (behind the TLS terminator).
    pub trust_forwarded: bool,
    /// Seeds peer selection (deterministic simulations); `None`: from entropy.
    pub seed: Option<u64>,
}

impl Default for TrackerConfig {
    fn default() -> Self {
        TrackerConfig {
            keys: vec![],
            interval_s: 120,
            max_peers_per_swarm: 5_000,
            max_swarms_per_socket: 16,
            max_sockets_per_ip: 32,
            max_offers: 10,
            burst: 40.0,
            per_second: 10.0,
            epoch_ttl: Duration::from_secs(5),
            sweep_every: Duration::from_secs(5),
            max_message: 64 << 10,
            trust_forwarded: false,
            seed: None,
        }
    }
}

/// The epoch a playback id may swarm in now (`None`: P2P is off for it).
pub trait Epochs: Send + Sync + 'static {
    fn live(&self, tenant: Uuid, playback_id: &str) -> BoxFut<'_, anyhow::Result<Option<i64>>>;
}

/// D0: the tenant feature, the playback id's opt-in and its epoch.
pub struct DbEpochs {
    pub db: tessera_db::Db,
}

impl Epochs for DbEpochs {
    fn live(&self, tenant: Uuid, pid: &str) -> BoxFut<'_, anyhow::Result<Option<i64>>> {
        let pid = pid.to_string();
        Box::pin(async move {
            let mut tx = self.db.tenant_read_tx(tenant).await?;
            let e = tessera_db::p2p::live_epoch(&mut tx, tenant, &pid).await?;
            tx.commit().await?;
            Ok(e)
        })
    }
}

/// Epochs held in memory (tests and simulations).
#[derive(Default)]
pub struct MemoryEpochs(Mutex<HashMap<(Uuid, String), i64>>);

impl MemoryEpochs {
    pub fn set(&self, tenant: Uuid, pid: &str, epoch: Option<i64>) {
        let mut m = self.0.lock().unwrap();
        match epoch {
            Some(e) => m.insert((tenant, pid.to_string()), e),
            None => m.remove(&(tenant, pid.to_string())),
        };
    }
}

impl Epochs for MemoryEpochs {
    fn live(&self, tenant: Uuid, pid: &str) -> BoxFut<'_, anyhow::Result<Option<i64>>> {
        let e = self.0.lock().unwrap().get(&(tenant, pid.to_string())).copied();
        Box::pin(async move { Ok(e) })
    }
}

/// (tenant, revision, epoch, infohash): viewers of other revisions or epochs never meet.
type SwarmKey = (Uuid, Uuid, i64, String);
/// When an epoch was checked, and the live one then.
type Checked = (Instant, Option<i64>);

enum Out {
    Text(String),
    /// Send a failure and close the socket.
    Close(String),
}

struct PeerRef {
    socket: u64,
    tx: mpsc::Sender<Out>,
}

struct SocketMeta {
    tenant: Uuid,
    pid: String,
    epoch: i64,
    tx: mpsc::Sender<Out>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TrackerStats {
    pub sockets: usize,
    pub swarms: usize,
    pub peers: usize,
    pub offers_relayed: u64,
    pub answers_relayed: u64,
    pub refused: BTreeMap<String, u64>,
}

struct Inner {
    cfg: TrackerConfig,
    epochs: Arc<dyn Epochs>,
    swarms: Mutex<HashMap<SwarmKey, BTreeMap<String, PeerRef>>>,
    sockets: Mutex<HashMap<u64, SocketMeta>>,
    ips: Mutex<HashMap<IpAddr, usize>>,
    epoch_cache: Mutex<HashMap<(Uuid, String), Checked>>,
    rng: Mutex<StdRng>,
    next: AtomicU64,
    offers: AtomicU64,
    answers: AtomicU64,
    refused: Mutex<BTreeMap<String, u64>>,
}

#[derive(Clone)]
pub struct Tracker(Arc<Inner>);

fn problem(status: StatusCode, code: &str, detail: &str) -> Response {
    let body = json!({"type": format!("https://docs.tessera.dev/errors/{code}"), "code": code, "status": status.as_u16(), "detail": detail});
    (status, [(header::CONTENT_TYPE, "application/problem+json")], body.to_string()).into_response()
}

fn failure(info_hash: Option<&str>, reason: &str) -> String {
    let mut v = json!({"action": "announce", "failure reason": reason});
    if let Some(h) = info_hash {
        v["info_hash"] = json!(h);
    }
    v.to_string()
}

fn short_str<'a>(v: &'a Value, key: &str, max: usize) -> Option<&'a str> {
    v.get(key).and_then(Value::as_str).filter(|s| !s.is_empty() && s.len() <= max)
}

/// An SDP object `{type, sdp}` of the expected type, at most 16 KiB.
fn sdp(v: Option<&Value>, kind: &str) -> Option<Value> {
    let v = v?;
    let ok = v.get("type").and_then(Value::as_str) == Some(kind) && v.get("sdp").and_then(Value::as_str).is_some_and(|s| s.len() <= 16 << 10);
    ok.then(|| json!({"type": kind, "sdp": v["sdp"]}))
}

impl Tracker {
    /// A tracker; its epoch sweeper runs while the tracker lives (needs a Tokio runtime).
    pub fn new(cfg: TrackerConfig, epochs: Arc<dyn Epochs>) -> Tracker {
        let rng = match cfg.seed {
            Some(s) => StdRng::seed_from_u64(s),
            None => StdRng::from_os_rng(),
        };
        let t = Tracker(Arc::new(Inner {
            cfg,
            epochs,
            swarms: Mutex::default(),
            sockets: Mutex::default(),
            ips: Mutex::default(),
            epoch_cache: Mutex::default(),
            rng: Mutex::new(rng),
            next: AtomicU64::new(1),
            offers: AtomicU64::new(0),
            answers: AtomicU64::new(0),
            refused: Mutex::default(),
        }));
        let weak = Arc::downgrade(&t.0);
        let every = t.0.cfg.sweep_every;
        tokio::spawn(sweep(weak, every));
        t
    }

    /// `GET /tracker?token=<grant>` (WebSocket) and `GET /healthz`.
    pub fn router(&self) -> Router {
        Router::new()
            .route("/tracker", get(upgrade))
            .route("/healthz", get(|State(t): State<Tracker>| async move {
                let s = t.stats();
                axum::Json(json!({"ok": true, "sockets": s.sockets, "swarms": s.swarms, "peers": s.peers}))
            }))
            .with_state(self.clone())
    }

    pub fn stats(&self) -> TrackerStats {
        let swarms = self.0.swarms.lock().unwrap();
        TrackerStats {
            sockets: self.0.sockets.lock().unwrap().len(),
            swarms: swarms.len(),
            peers: swarms.values().map(BTreeMap::len).sum(),
            offers_relayed: self.0.offers.load(Ordering::Relaxed),
            answers_relayed: self.0.answers.load(Ordering::Relaxed),
            refused: self.0.refused.lock().unwrap().clone(),
        }
    }

    fn refuse(&self, reason: &str) {
        *self.0.refused.lock().unwrap().entry(reason.to_string()).or_default() += 1;
        tessera_metrics::counter(&m::P2P_REFUSED, &[reason]).inc();
    }

    fn grant(&self, token: &str) -> Result<SwarmGrant, tessera_tokens::TokenError> {
        let now = time::OffsetDateTime::now_utc().unix_timestamp();
        let mut first = None;
        for k in &self.0.cfg.keys {
            match tessera_tokens::p2p::verify(k, token, now) {
                Ok(g) => return Ok(g),
                Err(tessera_tokens::TokenError::Expired) => return Err(tessera_tokens::TokenError::Expired),
                Err(e) => {
                    first.get_or_insert(e);
                }
            }
        }
        Err(first.unwrap_or(tessera_tokens::TokenError::UnknownKey))
    }

    /// The live epoch, cached for `epoch_ttl`; `Err` when D0 cannot say.
    async fn live_epoch(&self, tenant: Uuid, pid: &str) -> anyhow::Result<Option<i64>> {
        let key = (tenant, pid.to_string());
        if let Some((at, e)) = self.0.epoch_cache.lock().unwrap().get(&key)
            && at.elapsed() < self.0.cfg.epoch_ttl
        {
            return Ok(*e);
        }
        let e = self.0.epochs.live(tenant, pid).await?;
        let mut c = self.0.epoch_cache.lock().unwrap();
        if c.len() > 100_000 {
            c.clear();
        }
        c.insert(key, (Instant::now(), e));
        Ok(e)
    }

    /// Forget cached epochs (tests: see a rotation at once).
    pub fn forget_epochs(&self) {
        self.0.epoch_cache.lock().unwrap().clear();
    }

    fn gauges(&self) {
        let s = self.stats();
        tessera_metrics::gauge(&m::P2P_CONNECTIONS, &[]).set(s.sockets as f64);
        tessera_metrics::gauge(&m::P2P_SWARMS, &[]).set(s.swarms as f64);
        tessera_metrics::gauge(&m::P2P_PEERS, &[]).set(s.peers as f64);
    }

    async fn run(self, ws: WebSocket, grant: SwarmGrant, ip: IpAddr) {
        let id = self.0.next.fetch_add(1, Ordering::Relaxed);
        let (tx, mut rx) = mpsc::channel::<Out>(512);
        self.0.sockets.lock().unwrap().insert(id, SocketMeta { tenant: grant.tenant, pid: grant.playback_id.clone(), epoch: grant.epoch, tx: tx.clone() });
        self.gauges();
        let (mut sink, mut stream) = ws.split();
        let mut writer = tokio::spawn(async move {
            while let Some(o) = rx.recv().await {
                match o {
                    Out::Text(s) => {
                        if sink.send(Message::Text(s.into())).await.is_err() {
                            break;
                        }
                    }
                    Out::Close(reason) => {
                        let _ = sink.send(Message::Text(failure(None, &reason).into())).await;
                        let _ = sink.send(Message::Close(Some(CloseFrame { code: 4001, reason: reason.into() }))).await;
                        break;
                    }
                }
            }
        });
        let mut sock = Sock {
            id,
            allowed: grant.info_hashes().into_iter().map(|(_, h)| h).collect(),
            grant,
            joined: HashMap::new(),
            tokens: self.0.cfg.burst,
            refilled: Instant::now(),
            tx,
        };
        // The writer ends the socket after a close (a revoked epoch) without waiting for the client.
        let mut written = false;
        loop {
            let msg = tokio::select! {
                m = stream.next() => m,
                _ = &mut writer => {
                    written = true;
                    break;
                }
            };
            let text = match msg {
                Some(Ok(Message::Text(t))) => t.to_string(),
                Some(Ok(Message::Binary(b))) => String::from_utf8_lossy(&b).into_owned(),
                Some(Ok(Message::Close(_))) | Some(Err(_)) | None => break,
                Some(Ok(_)) => continue,
            };
            if !self.handle(&mut sock, &text).await {
                break;
            }
        }
        self.leave(&sock);
        self.0.sockets.lock().unwrap().remove(&id);
        drop(sock);
        if !written {
            let _ = writer.await;
        }
        self.release_ip(ip);
        self.gauges();
    }

    fn release_ip(&self, ip: IpAddr) {
        let mut ips = self.0.ips.lock().unwrap();
        if let Some(n) = ips.get_mut(&ip) {
            *n = n.saturating_sub(1);
            if *n == 0 {
                ips.remove(&ip);
            }
        }
    }

    fn leave(&self, sock: &Sock) {
        let mut swarms = self.0.swarms.lock().unwrap();
        for (hash, peer) in &sock.joined {
            let key = sock.key(hash);
            if let Some(s) = swarms.get_mut(&key) {
                if s.get(peer).is_some_and(|p| p.socket == sock.id) {
                    s.remove(peer);
                }
                if s.is_empty() {
                    swarms.remove(&key);
                }
            }
        }
    }

    /// One client message; `false` closes the socket.
    async fn handle(&self, sock: &mut Sock, text: &str) -> bool {
        let elapsed = sock.refilled.elapsed().as_secs_f64();
        sock.refilled = Instant::now();
        sock.tokens = (sock.tokens + elapsed * self.0.cfg.per_second).min(self.0.cfg.burst);
        if sock.tokens < 1.0 {
            self.refuse("rate_limited");
            let _ = sock.tx.try_send(Out::Close("rate limited".into()));
            return false;
        }
        sock.tokens -= 1.0;
        let Ok(v) = serde_json::from_str::<Value>(text) else {
            self.refuse("malformed");
            return sock.send(failure(None, "invalid JSON"));
        };
        // A revoked epoch, a disabled playback id or the feature turned off ends the socket.
        match self.live_epoch(sock.grant.tenant, &sock.grant.playback_id).await {
            Ok(Some(e)) if e == sock.grant.epoch => {}
            Ok(_) => {
                self.refuse("epoch_revoked");
                let _ = sock.tx.try_send(Out::Close("epoch revoked".into()));
                return false;
            }
            Err(e) => tracing::warn!(error = %e, "epoch check failed; keeping the socket"),
        }
        match v.get("action").and_then(Value::as_str) {
            Some("announce") => self.announce(sock, &v),
            Some("scrape") => self.scrape(sock, &v),
            _ => {
                self.refuse("malformed");
                sock.send(failure(None, "unknown action"))
            }
        }
    }

    fn scrape(&self, sock: &Sock, v: &Value) -> bool {
        let asked: Vec<String> = match &v["info_hash"] {
            Value::String(s) => vec![s.clone()],
            Value::Array(a) => a.iter().filter_map(|h| h.as_str().map(str::to_string)).take(32).collect(),
            _ => sock.allowed.clone(),
        };
        let swarms = self.0.swarms.lock().unwrap();
        let files: serde_json::Map<String, Value> = asked
            .into_iter()
            .filter(|h| sock.allowed.contains(h))
            .map(|h| {
                let n = swarms.get(&sock.key(&h)).map_or(0, BTreeMap::len);
                (h, json!({"complete": 0, "incomplete": n, "downloaded": 0}))
            })
            .collect();
        drop(swarms);
        sock.send(json!({"action": "scrape", "files": files}).to_string())
    }

    fn announce(&self, sock: &mut Sock, v: &Value) -> bool {
        let Some(hash) = short_str(v, "info_hash", 64).map(str::to_string) else {
            self.refuse("malformed");
            return sock.send(failure(None, "info_hash missing"));
        };
        if !sock.allowed.contains(&hash) {
            self.refuse("foreign_swarm");
            tessera_metrics::counter(&m::P2P_ANNOUNCES, &["refused"]).inc();
            return sock.send(failure(Some(&hash), "info_hash is not in this token's swarm"));
        }
        let Some(peer) = short_str(v, "peer_id", 64).map(str::to_string) else {
            self.refuse("malformed");
            return sock.send(failure(Some(&hash), "peer_id missing"));
        };
        if sock.joined.get(&hash).is_some_and(|p| *p != peer) {
            self.refuse("peer_id_changed");
            return sock.send(failure(Some(&hash), "peer_id changed"));
        }
        let key = sock.key(&hash);
        let mut swarms = self.0.swarms.lock().unwrap();
        if v.get("event").and_then(Value::as_str) == Some("stopped") {
            if let Some(s) = swarms.get_mut(&key) {
                if s.get(&peer).is_some_and(|p| p.socket == sock.id) {
                    s.remove(&peer);
                }
                if s.is_empty() {
                    swarms.remove(&key);
                }
            }
            sock.joined.remove(&hash);
            drop(swarms);
            self.gauges();
            return true;
        }
        if !sock.joined.contains_key(&hash) {
            if sock.joined.len() >= self.0.cfg.max_swarms_per_socket {
                drop(swarms);
                self.refuse("too_many_swarms");
                return sock.send(failure(Some(&hash), "too many swarms on one socket"));
            }
            let s = swarms.entry(key.clone()).or_default();
            if s.get(&peer).is_some_and(|p| p.socket != sock.id) {
                drop(swarms);
                self.refuse("peer_id_in_use");
                return sock.send(failure(Some(&hash), "peer_id in use"));
            }
            if s.len() >= self.0.cfg.max_peers_per_swarm {
                if s.is_empty() {
                    swarms.remove(&key);
                }
                drop(swarms);
                self.refuse("swarm_full");
                return sock.send(failure(Some(&hash), "swarm full"));
            }
            s.insert(peer.clone(), PeerRef { socket: sock.id, tx: sock.tx.clone() });
            sock.joined.insert(hash.clone(), peer.clone());
        }
        let swarm = swarms.get(&key).expect("joined");
        tessera_metrics::counter(&m::P2P_ANNOUNCES, &["ok"]).inc();
        // An answer goes to the peer that offered, and gets no reply.
        if let Some(answer) = sdp(v.get("answer"), "answer") {
            let (Some(to), Some(offer_id)) = (short_str(v, "to_peer_id", 64), short_str(v, "offer_id", 64)) else {
                return true;
            };
            if let Some(p) = swarm.get(to) {
                let msg = json!({"action": "announce", "info_hash": hash, "peer_id": peer, "offer_id": offer_id, "answer": answer});
                if p.tx.try_send(Out::Text(msg.to_string())).is_ok() {
                    self.0.answers.fetch_add(1, Ordering::Relaxed);
                    tessera_metrics::counter(&m::P2P_RELAYED, &["answer"]).inc();
                }
            }
            return true;
        }
        let reply = json!({"action": "announce", "interval": self.0.cfg.interval_s, "info_hash": hash, "complete": 0, "incomplete": swarm.len()});
        let offers: Vec<(String, Value)> = v
            .get("offers")
            .and_then(Value::as_array)
            .map(|a| {
                a.iter()
                    .take(self.0.cfg.max_offers)
                    .filter_map(|o| Some((short_str(o, "offer_id", 64)?.to_string(), sdp(o.get("offer"), "offer")?)))
                    .collect()
            })
            .unwrap_or_default();
        let targets: Vec<&PeerRef> = if offers.is_empty() {
            vec![]
        } else {
            let mut rng = self.0.rng.lock().unwrap();
            swarm.iter().filter(|(id, _)| **id != peer).map(|(_, p)| p).choose_multiple(&mut *rng, offers.len())
        };
        let mut relayed = 0;
        for (p, (offer_id, offer)) in targets.into_iter().zip(offers) {
            let msg = json!({"action": "announce", "info_hash": hash, "peer_id": peer, "offer_id": offer_id, "offer": offer});
            if p.tx.try_send(Out::Text(msg.to_string())).is_ok() {
                relayed += 1;
            }
        }
        drop(swarms);
        self.0.offers.fetch_add(relayed, Ordering::Relaxed);
        tessera_metrics::counter(&m::P2P_RELAYED, &["offer"]).add(relayed as f64);
        self.gauges();
        sock.send(reply.to_string())
    }
}

struct Sock {
    id: u64,
    grant: SwarmGrant,
    allowed: Vec<String>,
    /// infohash -> the peer id this socket announced in it.
    joined: HashMap<String, String>,
    tokens: f64,
    refilled: Instant,
    tx: mpsc::Sender<Out>,
}

impl Sock {
    fn key(&self, hash: &str) -> SwarmKey {
        (self.grant.tenant, self.grant.revision, self.grant.epoch, hash.to_string())
    }

    fn send(&self, s: String) -> bool {
        let _ = self.tx.try_send(Out::Text(s));
        true
    }
}

/// Close sockets whose epoch was revoked (or whose playback id lost P2P), every `every`.
async fn sweep(weak: Weak<Inner>, every: Duration) {
    loop {
        tokio::time::sleep(every).await;
        let Some(inner) = weak.upgrade() else { return };
        let t = Tracker(inner);
        let open: Vec<(Uuid, String, i64)> = {
            let s = t.0.sockets.lock().unwrap();
            let mut v: Vec<_> = s.values().map(|m| (m.tenant, m.pid.clone(), m.epoch)).collect();
            v.sort();
            v.dedup();
            v
        };
        for (tenant, pid, epoch) in open {
            match t.live_epoch(tenant, &pid).await {
                Ok(e) if e == Some(epoch) => {}
                Ok(_) => {
                    let s = t.0.sockets.lock().unwrap();
                    for m in s.values().filter(|m| m.tenant == tenant && m.pid == pid && m.epoch == epoch) {
                        let _ = m.tx.try_send(Out::Close("epoch revoked".into()));
                    }
                    drop(s);
                    t.refuse("epoch_swept");
                }
                Err(e) => tracing::warn!(error = %e, "epoch sweep failed"),
            }
        }
    }
}

fn client_ip(t: &Tracker, addr: SocketAddr, headers: &HeaderMap) -> IpAddr {
    if t.0.cfg.trust_forwarded
        && let Some(ip) = headers
            .get("x-forwarded-for")
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.split(',').next())
            .and_then(|v| v.trim().parse().ok())
    {
        return ip;
    }
    addr.ip()
}

async fn upgrade(
    State(t): State<Tracker>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    Query(q): Query<HashMap<String, String>>,
    headers: HeaderMap,
    ws: WebSocketUpgrade,
) -> Response {
    let Some(token) = q.get("token") else {
        t.refuse("token_missing");
        return problem(StatusCode::UNAUTHORIZED, "p2p.token_missing", "connect with ?token=<tracker token from the edge>");
    };
    let grant = match t.grant(token) {
        Ok(g) => g,
        Err(e) => {
            t.refuse(e.code());
            return problem(StatusCode::FORBIDDEN, e.code(), &e.to_string());
        }
    };
    match t.live_epoch(grant.tenant, &grant.playback_id).await {
        Ok(Some(e)) if e == grant.epoch => {}
        Ok(None) => {
            t.refuse("p2p_disabled");
            return problem(StatusCode::FORBIDDEN, "p2p.disabled", "P2P is off for this playback ID");
        }
        Ok(Some(_)) => {
            t.refuse("epoch_revoked");
            return problem(StatusCode::FORBIDDEN, "p2p.epoch_revoked", "this swarm epoch was revoked: fetch a new P2P config");
        }
        Err(e) => {
            tracing::warn!(error = %e, "epoch check failed");
            return problem(StatusCode::SERVICE_UNAVAILABLE, "p2p.unavailable", "try again later");
        }
    }
    let ip = client_ip(&t, addr, &headers);
    {
        let mut ips = t.0.ips.lock().unwrap();
        let n = ips.entry(ip).or_default();
        if *n >= t.0.cfg.max_sockets_per_ip {
            drop(ips);
            t.refuse("too_many_sockets");
            return problem(StatusCode::TOO_MANY_REQUESTS, "p2p.too_many_sockets", "too many tracker sockets from one address");
        }
        *n += 1;
    }
    let max = t.0.cfg.max_message;
    let failed = t.clone();
    ws.max_message_size(max)
        .max_frame_size(max)
        .on_failed_upgrade(move |_| failed.release_ip(ip))
        .on_upgrade(move |s| t.run(s, grant, ip))
}

/// Serve the tracker on `listener` (peer addresses are needed for the per-address cap).
pub async fn serve(listener: tokio::net::TcpListener, tracker: Tracker) -> std::io::Result<()> {
    axum::serve(listener, tracker.router().into_make_service_with_connect_info::<SocketAddr>()).await
}
