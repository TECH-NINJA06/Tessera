//! Phase 4 P2P delivery: a deterministic swarm simulator over the real tracker, grants, epochs and segment-hash
//! checks (peers, links and bandwidth are simulated). Fault tests run by default; the E9 curve with `--ignored e9`.

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures::{SinkExt, StreamExt};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tessera_relay::tracker::{MemoryEpochs, Tracker, TrackerConfig, serve};
use tessera_tokens::p2p::{self, HashEntry, SegmentHashes, SwarmGrant, Verdict};
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message;
use uuid::Uuid;

const KEY: &[u8] = b"p2p-test-key-0123456789abcdef0123";
const SEG_S: f64 = 4.0;
const PID: &str = "SimPlaybackId0000000001";

struct Rung {
    name: &'static str,
    bps: f64,
    share: f64,
}

const RUNGS: &[Rung] = &[
    Rung { name: "1080p", bps: 5e6, share: 0.25 },
    Rung { name: "720p", bps: 3e6, share: 0.45 },
    Rung { name: "480p", bps: 1.5e6, share: 0.2 },
    Rung { name: "360p", bps: 0.8e6, share: 0.1 },
];
const UPLINKS: &[f64] = &[0.0, 1e6, 3e6, 5e6, 10e6, 20e6];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Fault {
    /// Flips a byte of every segment it serves.
    Corrupt,
    /// Serves the next segment's bytes.
    Swap,
    /// Serves the same segment of an older revision.
    Stale,
}

#[derive(Clone)]
struct SimConfig {
    viewers: usize,
    seed: u64,
    duration_s: u32,
    warmup_s: u32,
    ramp_s: u32,
    segments: u32,
    mean_watch_s: f64,
    max_neighbors: usize,
    offers: usize,
    reannounce_s: u32,
    connect_p: f64,
    cache_back: u32,
    faults: Vec<(Fault, f64)>,
    revoke_at: Option<u32>,
}

impl SimConfig {
    fn new(viewers: usize, seed: u64) -> SimConfig {
        SimConfig {
            viewers,
            seed,
            duration_s: 900,
            warmup_s: 300,
            ramp_s: 120,
            segments: 300,
            mean_watch_s: 600.0,
            max_neighbors: 10,
            offers: 5,
            reannounce_s: 30,
            connect_p: 0.85,
            cache_back: 60,
            faults: vec![],
            revoke_at: None,
        }
    }
}

#[derive(Debug, Default, Clone, PartialEq, serde::Serialize)]
struct Outcome {
    viewers: usize,
    sessions: usize,
    p2p_bytes: u64,
    http_bytes: u64,
    offload_pct: f64,
    offload_after_warmup_pct: f64,
    stall_s: u64,
    rejected: u64,
    poisoned_played: u64,
    bans: u64,
    refetched: u64,
    offers_relayed: u64,
    answers_relayed: u64,
    mean_neighbors: f64,
    reconnected_after_revoke: usize,
    old_epoch_refused: bool,
}

type WsSink = futures::stream::SplitSink<tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>, Message>;

struct Peer {
    id: String,
    rung: usize,
    fault: Option<Fault>,
    alive: bool,
    joined_at: u32,
    leave_at: u32,
    pos: f64,
    next: u32,
    have: Vec<bool>,
    neighbors: BTreeSet<usize>,
    banned: BTreeSet<usize>,
    upload_bps: f64,
    credits: f64,
    sink: Option<WsSink>,
    in_tracker: bool,
}

fn payload(rev: Uuid, rung: &str, n: u32) -> Vec<u8> {
    let h = Sha256::digest(format!("{rev}|{rung}|{n}").as_bytes());
    [h.as_slice(), h.as_slice()].concat()
}

fn seg_path(rung: &str, n: u32) -> String {
    format!("cmaf/{rung}/seg_{:05}.m4s", n + 1)
}

fn hash_list(rev: Uuid, rung: &str, segments: u32) -> SegmentHashes {
    let entry = |path: String, data: &[u8]| HashEntry { path, offset: None, size: data.len() as u64, sha256: hex::encode(Sha256::digest(data)) };
    SegmentHashes {
        revision: rev,
        rung: rung.into(),
        commit_sha256: "sim".into(),
        init: entry(format!("cmaf/{rung}/init.mp4"), b"init"),
        segments: (0..segments).map(|n| entry(seg_path(rung, n), &payload(rev, rung, n))).collect(),
    }
}

fn vsize(rung: usize) -> u64 {
    (RUNGS[rung].bps * SEG_S / 8.0) as u64
}

async fn start_tracker(seed: u64) -> (Tracker, String, Arc<MemoryEpochs>) {
    let epochs = Arc::new(MemoryEpochs::default());
    let cfg = TrackerConfig {
        keys: vec![KEY.to_vec()],
        interval_s: 30,
        max_sockets_per_ip: 1_000_000,
        burst: 1e9,
        per_second: 1e9,
        epoch_ttl: Duration::ZERO,
        sweep_every: Duration::from_millis(50),
        seed: Some(seed),
        ..Default::default()
    };
    let tracker = Tracker::new(cfg, epochs.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    tokio::spawn(serve(listener, tracker.clone()));
    (tracker, addr, epochs)
}

fn grant(tenant: Uuid, pid: &str, rev: Uuid, epoch: i64) -> SwarmGrant {
    SwarmGrant {
        tenant,
        playback_id: pid.into(),
        revision: rev,
        epoch,
        exp: time::OffsetDateTime::now_utc().unix_timestamp() + 3600,
        swarm: p2p::swarm_id(KEY, tenant, rev, epoch),
        rungs: RUNGS.iter().map(|r| r.name.to_string()).collect(),
    }
}

struct Sim {
    cfg: SimConfig,
    tracker: Tracker,
    addr: String,
    epochs: Arc<MemoryEpochs>,
    rng: StdRng,
    peers: Vec<Peer>,
    by_id: HashMap<String, usize>,
    inbox: mpsc::UnboundedReceiver<(usize, Value)>,
    inbox_tx: mpsc::UnboundedSender<(usize, Value)>,
    pending: Vec<(usize, Value)>,
    hashes: Vec<SegmentHashes>,
    tenant: Uuid,
    rev: Uuid,
    stale_rev: Uuid,
    epoch: i64,
    in_tracker: usize,
    round: u64,
    out: Outcome,
    late: (u64, u64),
    neighbor_samples: (f64, u64),
}

impl Sim {
    async fn new(cfg: SimConfig) -> Sim {
        let (tracker, addr, epochs) = start_tracker(cfg.seed).await;
        let mut rng = StdRng::seed_from_u64(cfg.seed);
        let (tenant, rev, stale_rev) = (Uuid::from_u128(rng.random()), Uuid::from_u128(rng.random()), Uuid::from_u128(rng.random()));
        epochs.set(tenant, PID, Some(1));
        let (inbox_tx, inbox) = mpsc::unbounded_channel();
        let hashes = RUNGS.iter().map(|r| hash_list(rev, r.name, cfg.segments)).collect();
        Sim {
            out: Outcome { viewers: cfg.viewers, ..Default::default() },
            cfg,
            tracker,
            addr,
            epochs,
            rng,
            peers: vec![],
            by_id: HashMap::new(),
            inbox,
            inbox_tx,
            pending: vec![],
            hashes,
            tenant,
            rev,
            stale_rev,
            epoch: 1,
            in_tracker: 0,
            round: 0,
            late: (0, 0),
            neighbor_samples: (0.0, 0),
        }
    }

    fn token(&self) -> String {
        p2p::mint(KEY, &grant(self.tenant, PID, self.rev, self.epoch))
    }

    fn info_hash(&self, idx: usize) -> String {
        p2p::info_hash(&p2p::swarm_id(KEY, self.tenant, self.rev, self.epoch), RUNGS[self.peers[idx].rung].name)
    }

    fn add_peer(&mut self, joined_at: u32) {
        let idx = self.peers.len();
        let roll: f64 = self.rng.random();
        let mut acc = 0.0;
        let rung = RUNGS.iter().position(|r| {
            acc += r.share;
            roll < acc
        });
        let mut fault = None;
        let mut f = self.rng.random::<f64>();
        for (kind, share) in &self.cfg.faults {
            if f < *share {
                fault = Some(*kind);
                break;
            }
            f -= share;
        }
        let watch = (-self.cfg.mean_watch_s * (1.0 - self.rng.random::<f64>()).ln()).clamp(30.0, self.cfg.segments as f64 * SEG_S);
        let seek = self.rng.random_bool(0.3);
        let start = if seek { self.rng.random_range(0..self.cfg.segments.saturating_sub(10).max(1)) } else { 0 };
        let upload_bps = if fault.is_some() { 100e6 } else { UPLINKS[self.rng.random_range(0..UPLINKS.len())] };
        let id = format!("-TS0500-{idx:012}");
        self.by_id.insert(id.clone(), idx);
        self.peers.push(Peer {
            id,
            rung: rung.unwrap_or(RUNGS.len() - 1),
            fault,
            alive: false,
            joined_at,
            leave_at: joined_at + watch as u32,
            pos: start as f64,
            next: start,
            have: vec![false; self.cfg.segments as usize],
            neighbors: BTreeSet::new(),
            banned: BTreeSet::new(),
            upload_bps,
            credits: 0.0,
            sink: None,
            in_tracker: false,
        });
        if fault.is_none() {
            self.out.sessions += 1;
        }
    }

    async fn connect(&mut self, idx: usize, token: &str) -> Result<(), u16> {
        let url = format!("ws://{}/tracker?token={token}", self.addr);
        match tokio_tungstenite::connect_async(url).await {
            Ok((ws, _)) => {
                let (sink, mut stream) = ws.split();
                let tx = self.inbox_tx.clone();
                tokio::spawn(async move {
                    while let Some(Ok(m)) = stream.next().await {
                        if let Message::Text(t) = m
                            && let Ok(v) = serde_json::from_str::<Value>(&t)
                        {
                            let _ = tx.send((idx, v));
                        }
                    }
                    let _ = tx.send((idx, json!({"_closed": true})));
                });
                self.peers[idx].sink = Some(sink);
                Ok(())
            }
            Err(tokio_tungstenite::tungstenite::Error::Http(r)) => Err(r.status().as_u16()),
            Err(e) => panic!("tracker connect: {e}"),
        }
    }

    async fn send(&mut self, idx: usize, v: Value) {
        if let Some(s) = self.peers[idx].sink.as_mut() {
            s.send(Message::Text(v.to_string().into())).await.unwrap();
        }
    }

    /// The first `n` messages matching `f`, pending ones first (others stay pending).
    async fn take(&mut self, n: usize, f: impl Fn(usize, &Value) -> bool) -> Vec<(usize, Value)> {
        let mut got = vec![];
        let mut i = 0;
        while i < self.pending.len() && got.len() < n {
            if f(self.pending[i].0, &self.pending[i].1) {
                got.push(self.pending.remove(i));
            } else {
                i += 1;
            }
        }
        while got.len() < n {
            let (who, v) = tokio::time::timeout(Duration::from_secs(20), self.inbox.recv()).await.expect("tracker message").expect("inbox open");
            if f(who, &v) {
                got.push((who, v));
            } else {
                self.pending.push((who, v));
            }
        }
        got
    }

    async fn settle(&mut self) {
        let deadline = Instant::now() + Duration::from_secs(20);
        while self.tracker.stats().peers != self.in_tracker {
            assert!(Instant::now() < deadline, "tracker peers {} != {}", self.tracker.stats().peers, self.in_tracker);
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    fn link(&mut self, a: usize, b: usize) {
        let max = self.cfg.max_neighbors;
        if a != b && self.peers[a].neighbors.len() < max && self.peers[b].neighbors.len() < max {
            self.peers[a].neighbors.insert(b);
            self.peers[b].neighbors.insert(a);
        }
    }

    fn unlink(&mut self, a: usize, b: usize) {
        self.peers[a].neighbors.remove(&b);
        self.peers[b].neighbors.remove(&a);
    }

    /// Announce with offers through the real tracker; answered offers become links.
    async fn announce(&mut self, idx: usize, first: bool) {
        self.round += 1;
        let room = self.cfg.max_neighbors.saturating_sub(self.peers[idx].neighbors.len());
        let want = self.cfg.offers.min(room);
        let id = self.peers[idx].id.clone();
        let offers: Vec<Value> = (0..want).map(|k| json!({"offer_id": format!("{}-{k}", self.round), "offer": {"type": "offer", "sdp": format!("sim {id}")}})).collect();
        let mut msg = json!({"action": "announce", "info_hash": self.info_hash(idx), "peer_id": id, "numwant": want, "uploaded": 0, "downloaded": 0, "offers": offers});
        if first {
            msg["event"] = json!("started");
        }
        self.send(idx, msg).await;
        let reply = self.take(1, |w, v| w == idx && (v.get("interval").is_some() || v.get("failure reason").is_some())).await.remove(0).1;
        assert!(reply.get("failure reason").is_none(), "announce refused: {reply}");
        if first {
            self.peers[idx].in_tracker = true;
            self.in_tracker += 1;
        }
        let others = reply["incomplete"].as_u64().unwrap_or(1).saturating_sub(1) as usize;
        let expected = want.min(others);
        let mut got = self.take(expected, |_, v| v.get("offer").is_some() && v["peer_id"] == id.as_str()).await;
        got.sort_by(|a, b| (a.0, a.1["offer_id"].as_str()).cmp(&(b.0, b.1["offer_id"].as_str())));
        let mut answered = 0;
        for (r, v) in got {
            let p = &self.peers[r];
            let ok = p.alive
                && p.in_tracker
                && !p.banned.contains(&idx)
                && !self.peers[idx].banned.contains(&r)
                && p.neighbors.len() < self.cfg.max_neighbors
                && !p.neighbors.contains(&idx);
            if ok && self.rng.random_bool(self.cfg.connect_p) {
                let answer = json!({"action": "announce", "info_hash": v["info_hash"], "peer_id": p.id, "to_peer_id": id, "offer_id": v["offer_id"], "answer": {"type": "answer", "sdp": "sim"}});
                self.send(r, answer).await;
                answered += 1;
            }
        }
        let mut answers = self.take(answered, |w, v| w == idx && v.get("answer").is_some()).await;
        answers.sort_by(|a, b| a.1["peer_id"].as_str().cmp(&b.1["peer_id"].as_str()));
        for (_, v) in answers {
            if let Some(&r) = v["peer_id"].as_str().and_then(|p| self.by_id.get(p)) {
                self.link(idx, r);
            }
        }
    }

    async fn join(&mut self, idx: usize) {
        let token = self.token();
        self.connect(idx, &token).await.expect("valid token connects");
        self.peers[idx].alive = true;
        self.announce(idx, true).await;
    }

    async fn leave(&mut self, idx: usize) {
        let msg = json!({"action": "announce", "event": "stopped", "info_hash": self.info_hash(idx), "peer_id": self.peers[idx].id});
        self.send(idx, msg).await;
        if let Some(mut s) = self.peers[idx].sink.take() {
            let _ = s.close().await;
        }
        self.peers[idx].alive = false;
        if self.peers[idx].in_tracker {
            self.peers[idx].in_tracker = false;
            self.in_tracker -= 1;
        }
        for n in std::mem::take(&mut self.peers[idx].neighbors) {
            self.peers[n].neighbors.remove(&idx);
        }
        self.settle().await;
    }

    /// Bump the epoch: the tracker closes every socket; old tokens are refused; players fetch a new config.
    async fn revoke(&mut self) {
        let old = self.token();
        self.epoch += 1;
        self.epochs.set(self.tenant, PID, Some(self.epoch));
        let open: Vec<usize> = (0..self.peers.len()).filter(|&i| self.peers[i].sink.is_some()).collect();
        let set: BTreeSet<usize> = open.iter().copied().collect();
        self.take(open.len(), |w, v| set.contains(&w) && v.get("_closed").is_some()).await;
        self.pending.clear();
        for &i in &open {
            self.peers[i].sink = None;
            self.peers[i].in_tracker = false;
            self.peers[i].neighbors.clear();
        }
        self.in_tracker = 0;
        self.settle().await;
        let probe = self.peers.len();
        self.add_peer(0);
        self.out.sessions -= usize::from(self.peers[probe].fault.is_none());
        self.out.old_epoch_refused = self.connect(probe, &old).await == Err(403);
        for i in open {
            if self.peers[i].alive {
                let token = self.token();
                self.connect(i, &token).await.expect("new epoch token connects");
                self.announce(i, true).await;
                self.out.reconnected_after_revoke += 1;
            }
        }
    }

    fn http(&mut self, idx: usize, n: u32, t: u32) {
        let size = vsize(self.peers[idx].rung);
        self.out.http_bytes += size;
        if t >= self.cfg.warmup_s {
            self.late.1 += size;
        }
        self.peers[idx].have[n as usize] = true;
    }

    fn source(&self, idx: usize, n: u32) -> Option<usize> {
        let size = vsize(self.peers[idx].rung) as f64;
        self.peers[idx]
            .neighbors
            .iter()
            .copied()
            .filter(|&s| {
                let p = &self.peers[s];
                p.alive && p.credits >= size && (p.fault.is_some() || p.have[n as usize])
            })
            .max_by(|a, b| self.peers[*a].credits.total_cmp(&self.peers[*b].credits).then(b.cmp(a)))
    }

    /// A peer-delivered segment: only bytes whose hash matches reach the decoder.
    fn fetch_from_peer(&mut self, idx: usize, src: usize, n: u32, t: u32) {
        let rung = self.peers[idx].rung;
        let name = RUNGS[rung].name;
        let size = vsize(rung);
        self.peers[src].credits -= size as f64;
        let mut bytes = match self.peers[src].fault {
            None | Some(Fault::Corrupt) => payload(self.rev, name, n),
            Some(Fault::Swap) => payload(self.rev, name, n + 1),
            Some(Fault::Stale) => payload(self.stale_rev, name, n),
        };
        if self.peers[src].fault == Some(Fault::Corrupt) {
            bytes[7] ^= 0x40;
        }
        if self.hashes[rung].check(&seg_path(name, n), None, &bytes) == Verdict::Valid {
            if bytes != payload(self.rev, name, n) {
                self.out.poisoned_played += 1;
            }
            self.out.p2p_bytes += size;
            if t >= self.cfg.warmup_s {
                self.late.0 += size;
            }
            self.peers[idx].have[n as usize] = true;
        } else {
            self.out.rejected += 1;
            self.out.bans += 1;
            self.unlink(idx, src);
            self.peers[idx].banned.insert(src);
            self.out.refetched += 1;
            self.http(idx, n, t);
        }
    }

    fn play_and_fetch(&mut self, idx: usize, t: u32) {
        let segs = self.cfg.segments;
        let p = &mut self.peers[idx];
        let at = p.pos as u32;
        if at < segs && p.have[at as usize] {
            p.pos += 1.0 / SEG_S;
        } else if at < segs {
            self.out.stall_s += 1;
        }
        for _ in 0..3 {
            let (n, ahead) = (self.peers[idx].next, self.peers[idx].next as f64 - self.peers[idx].pos);
            if n >= segs || ahead >= 7.5 {
                break;
            }
            if ahead < 2.0 {
                self.http(idx, n, t);
            } else if let Some(src) = self.source(idx, n) {
                self.fetch_from_peer(idx, src, n, t);
            } else if ahead < 4.0 {
                self.http(idx, n, t);
            } else {
                break;
            }
            self.peers[idx].next = n + 1;
        }
        let p = &mut self.peers[idx];
        let keep_from = (p.pos as u32).saturating_sub(self.cfg.cache_back) as usize;
        for h in p.have.iter_mut().take(keep_from) {
            *h = false;
        }
    }

    async fn run(mut self) -> Outcome {
        for _ in 0..self.cfg.viewers {
            let at = self.rng.random_range(0..self.cfg.ramp_s.max(1));
            self.add_peer(at);
        }
        for t in 0..self.cfg.duration_s {
            if self.cfg.revoke_at == Some(t) {
                self.revoke().await;
            }
            let joining: Vec<usize> = (0..self.peers.len()).filter(|&i| self.peers[i].joined_at == t && !self.peers[i].alive && self.peers[i].sink.is_none()).collect();
            for i in joining {
                self.join(i).await;
            }
            let leaving: Vec<usize> = (0..self.peers.len()).filter(|&i| self.peers[i].alive && self.peers[i].leave_at == t).collect();
            for i in leaving {
                self.leave(i).await;
                self.add_peer(t + 1);
            }
            let reannounce: Vec<usize> = (0..self.peers.len())
                .filter(|&i| {
                    let p = &self.peers[i];
                    p.alive && p.in_tracker && t > p.joined_at && (t - p.joined_at).is_multiple_of(self.cfg.reannounce_s) && p.neighbors.len() < self.cfg.max_neighbors
                })
                .collect();
            for i in reannounce {
                self.announce(i, false).await;
            }
            let alive: Vec<usize> = (0..self.peers.len()).filter(|&i| self.peers[i].alive).collect();
            for &i in &alive {
                let p = &mut self.peers[i];
                p.credits = (p.credits + p.upload_bps / 8.0).min(2.0 * p.upload_bps / 8.0);
            }
            let k = alive.len();
            for j in 0..k {
                let i = alive[(j + t as usize) % k];
                if self.peers[i].fault.is_none() {
                    self.play_and_fetch(i, t);
                }
            }
            if t % 30 == 0 && k > 0 {
                let honest: Vec<usize> = alive.iter().copied().filter(|&i| self.peers[i].fault.is_none()).collect();
                let sum: usize = honest.iter().map(|&i| self.peers[i].neighbors.len()).sum();
                self.neighbor_samples.0 += sum as f64 / honest.len().max(1) as f64;
                self.neighbor_samples.1 += 1;
            }
        }
        let total = self.out.p2p_bytes + self.out.http_bytes;
        self.out.offload_pct = round2(100.0 * self.out.p2p_bytes as f64 / total.max(1) as f64);
        self.out.offload_after_warmup_pct = round2(100.0 * self.late.0 as f64 / (self.late.0 + self.late.1).max(1) as f64);
        self.out.mean_neighbors = round2(self.neighbor_samples.0 / self.neighbor_samples.1.max(1) as f64);
        let s = self.tracker.stats();
        self.out.offers_relayed = s.offers_relayed;
        self.out.answers_relayed = s.answers_relayed;
        self.out
    }
}

fn round2(x: f64) -> f64 {
    (x * 100.0).round() / 100.0
}

/// Malicious peers serving corrupted, swapped and stale-revision segments: every one is caught by the hash list,
/// the peer is banned and the segment refetched over HTTP; nothing poisoned is played.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn poisoned_segments_never_reach_the_decoder() {
    let mut cfg = SimConfig::new(60, 7);
    cfg.duration_s = 400;
    cfg.warmup_s = 120;
    cfg.faults = vec![(Fault::Corrupt, 0.1), (Fault::Swap, 0.1), (Fault::Stale, 0.1)];
    let o = Sim::new(cfg).await.run().await;
    eprintln!("{o:?}");
    assert_eq!(o.poisoned_played, 0, "{o:?}");
    assert!(o.rejected > 0 && o.bans == o.rejected && o.refetched == o.rejected, "{o:?}");
    assert!(o.p2p_bytes > 0, "honest peers still share: {o:?}");
}

/// A revoked epoch stops swarming: the tracker closes every socket, the old token is refused, and players rejoin
/// with new tokens in a new swarm.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_revoked_epoch_cannot_keep_swarming() {
    let mut cfg = SimConfig::new(30, 11);
    cfg.duration_s = 240;
    cfg.warmup_s = 60;
    cfg.revoke_at = Some(150);
    cfg.faults = vec![(Fault::Corrupt, 0.1)];
    let o = Sim::new(cfg).await.run().await;
    assert!(o.old_epoch_refused, "{o:?}");
    assert!(o.reconnected_after_revoke > 0, "{o:?}");
    assert_eq!(o.poisoned_played, 0);
}

/// Same seed, same outcome.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_simulator_is_deterministic() {
    let run = || async {
        let mut cfg = SimConfig::new(25, 3);
        cfg.duration_s = 200;
        cfg.warmup_s = 60;
        Sim::new(cfg).await.run().await
    };
    let (a, b) = (run().await, run().await);
    assert_eq!(a, b);
    assert!(a.p2p_bytes > 0, "{a:?}");
}

/// Swarm isolation and auth at the tracker: bad tokens, other tenants', revisions' and epochs' swarms.
#[tokio::test]
async fn tracker_isolates_swarms_and_refuses_bad_grants() {
    let (tracker, addr, epochs) = start_tracker(1).await;
    let (a, b, rev, old_rev) = (Uuid::now_v7(), Uuid::now_v7(), Uuid::now_v7(), Uuid::now_v7());
    epochs.set(a, PID, Some(1));
    epochs.set(b, "OtherTenantPid000000001", Some(1));
    let ws = |token: String| {
        let addr = addr.clone();
        async move { tokio_tungstenite::connect_async(format!("ws://{addr}/tracker?token={token}")).await }
    };
    let status = |r: Result<_, tokio_tungstenite::tungstenite::Error>| match r {
        Err(tokio_tungstenite::tungstenite::Error::Http(r)) => r.status().as_u16(),
        Ok(_) => 101,
        Err(e) => panic!("{e}"),
    };
    assert_eq!(status(tokio_tungstenite::connect_async(format!("ws://{addr}/tracker")).await), 401);
    let ga = grant(a, PID, rev, 1);
    assert_eq!(status(ws(p2p::mint(b"wrong key", &ga)).await), 403, "unsigned");
    assert_eq!(status(ws(p2p::mint(KEY, &SwarmGrant { exp: 1, ..ga.clone() })).await), 403, "expired");
    assert_eq!(status(ws(p2p::mint(KEY, &grant(a, PID, rev, 0))).await), 403, "an old epoch");
    assert_eq!(status(ws(p2p::mint(KEY, &grant(a, "NoP2pPlayback0000000001", rev, 1))).await), 403, "P2P off");

    let announce = |hash: &str, peer: &str| json!({"action": "announce", "info_hash": hash, "peer_id": peer, "numwant": 1, "offers": [{"offer_id": "o1", "offer": {"type": "offer", "sdp": "x"}}]}).to_string();
    let (mut honest, _) = ws(p2p::mint(KEY, &ga)).await.unwrap();
    let honest_hash = ga.info_hashes()[1].1.clone();
    honest.send(Message::Text(announce(&honest_hash, "-TS0500-honest000001").into())).await.unwrap();
    let reply: Value = serde_json::from_str(honest.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
    assert_eq!(reply["incomplete"], 1, "{reply}");

    // Tenant b's viewer names tenant a's swarm.
    let (mut other, _) = ws(p2p::mint(KEY, &grant(b, "OtherTenantPid000000001", rev, 1))).await.unwrap();
    other.send(Message::Text(announce(&honest_hash, "-TS0500-other0000001").into())).await.unwrap();
    let reply: Value = serde_json::from_str(other.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
    assert_eq!(reply["failure reason"], "info_hash is not in this token's swarm", "{reply}");

    // A viewer of an older revision, same tenant and epoch: its own swarm, alone.
    let gs = grant(a, PID, old_rev, 1);
    let (mut stale, _) = ws(p2p::mint(KEY, &gs)).await.unwrap();
    stale.send(Message::Text(announce(&honest_hash, "-TS0500-stale0000001").into())).await.unwrap();
    let reply: Value = serde_json::from_str(stale.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
    assert!(reply["failure reason"].is_string(), "{reply}");
    stale.send(Message::Text(announce(&gs.info_hashes()[1].1, "-TS0500-stale0000001").into())).await.unwrap();
    let reply: Value = serde_json::from_str(stale.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
    assert_eq!(reply["incomplete"], 1, "no viewer of the current revision is in its swarm: {reply}");
    let s = tracker.stats();
    assert_eq!((s.swarms, s.peers, s.offers_relayed), (2, 2, 0), "{s:?}");
    assert_eq!(s.refused.get("foreign_swarm"), Some(&2), "{s:?}");

    // Rotation closes the open sockets.
    epochs.set(a, PID, Some(2));
    let closed = tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(Ok(m)) = honest.next().await {
            if m.is_close() {
                return true;
            }
        }
        true
    })
    .await
    .unwrap();
    assert!(closed);
    let deadline = Instant::now() + Duration::from_secs(5);
    while tracker.stats().sockets != 1 {
        assert!(Instant::now() < deadline, "only tenant b's socket stays: {:?}", tracker.stats());
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    drop(other);
}

/// E9: offload vs concurrent viewers of one revision, with churn. Writes `experiments/E9-p2p/results/`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "E9 experiment: minutes of simulation"]
async fn e9_offload_curve() {
    let levels: Vec<usize> = std::env::var("E9_VIEWERS")
        .map(|v| v.split(',').filter_map(|n| n.trim().parse().ok()).collect())
        .unwrap_or_else(|_| vec![1, 2, 5, 10, 25, 50, 100, 250, 500, 1000]);
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../experiments/E9-p2p/results");
    std::fs::create_dir_all(&dir).unwrap();
    let seeds: u64 = std::env::var("E9_SEEDS").ok().and_then(|v| v.parse().ok()).unwrap_or(3);
    let mut rows = vec![];
    let mut csv = String::from("viewers,seeds,offload_pct_mean,offload_after_warmup_pct_mean,offload_after_warmup_pct_min,offload_after_warmup_pct_max,sessions,stall_s,mean_neighbors,offers_relayed,wall_s\n");
    for n in levels {
        let started = Instant::now();
        let mut runs = vec![];
        for k in 0..seeds {
            runs.push(Sim::new(SimConfig::new(n, 9_000 + 100 * k + n as u64)).await.run().await);
        }
        let wall = started.elapsed().as_secs_f64();
        let mean = |f: &dyn Fn(&Outcome) -> f64| round2(runs.iter().map(f).sum::<f64>() / runs.len() as f64);
        let late: Vec<f64> = runs.iter().map(|o| o.offload_after_warmup_pct).collect();
        let (lo, hi) = (late.iter().copied().fold(f64::MAX, f64::min), late.iter().copied().fold(f64::MIN, f64::max));
        let (total, after) = (mean(&|o| o.offload_pct), mean(&|o| o.offload_after_warmup_pct));
        eprintln!("E9 viewers={n} offload={total}% (after warm-up {after}%, {lo}-{hi}) wall={wall:.1}s");
        csv.push_str(&format!(
            "{n},{seeds},{total},{after},{lo},{hi},{},{},{},{},{wall:.1}\n",
            mean(&|o| o.sessions as f64), mean(&|o| o.stall_s as f64), mean(&|o| o.mean_neighbors), mean(&|o| o.offers_relayed as f64)
        ));
        rows.push(json!({"viewers": n, "offload_pct_mean": total, "offload_after_warmup_pct_mean": after, "offload_after_warmup_pct_range": [lo, hi], "wall_s": round2(wall), "runs": runs}));
        std::fs::write(dir.join("e9-offload.csv"), &csv).unwrap();
    }
    let doc = json!({
        "experiment": "E9 P2P offload in practice",
        "model": {"duration_s": 900, "warmup_s": 300, "segment_s": SEG_S, "segments": 300, "mean_watch_s": 600, "seek_share": 0.3,
                  "rungs": RUNGS.iter().map(|r| json!({"rung": r.name, "bps": r.bps, "share": r.share})).collect::<Vec<_>>(),
                  "uplinks_bps": UPLINKS, "max_neighbors": 10, "connect_p": 0.85, "cache_back_segments": 60,
                  "http_below_s": 8, "p2p_window_s": [8, 30]},
        "rows": rows,
    });
    std::fs::write(dir.join("e9-offload.json"), serde_json::to_string_pretty(&doc).unwrap()).unwrap();
}
