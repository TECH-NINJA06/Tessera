//! `tessera-e5`: Phase 0 experiment E5, "Shield hit ratio and coalescing".
//!
//! Spec method: 10,000 simulated viewers on 50 assets, Zipf popularity. Pass: origin
//! request rate at or under 1% of viewer requests.
//!
//! The chain is the spec's request path:
//!
//! viewers → CDN edges (simulated, in process) → `tessera-shield` (real Pingora
//! process) → synthetic origin (in process).
//!
//! - **Origin:** a synthetic origin that generates deterministic bytes, counts every
//!   request, and adds latency like an object store.
//! - **Viewers:** each joins during the ramp, picks an asset by Zipf popularity and a
//!   rung by a fixed distribution, may seek, watches for an exponentially distributed
//!   time, and requests one video and one audio segment every segment duration.
//!   Payloads are scaled down (`--scale`) so the test is about request counts, not
//!   bandwidth.
//! - **Edges:** each holds what passed through it and collapses concurrent identical
//!   misses, as CDNs do.
//!
//! Reported: hit ratios per layer, coalescing, origin requests vs viewer requests (the
//! spec metric), and vs the **compulsory floor**. The floor is the number of distinct
//! slices viewers asked for. No cache can go below it, so origin/floor measures the
//! shield itself, while floor/viewers measures the workload.
//!
//! ```text
//! tessera-e5 --viewers 10000 --assets 50 --duration 180
//! ```

use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::Router;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode, Uri, header};
use axum::response::{IntoResponse, Response};
use clap::Parser;
use futures::future::{BoxFuture, FutureExt, Shared};
use rand::{Rng, SeedableRng, rngs::StdRng};

/// (object path, optional inclusive byte range) of a viewer request.
type RequestKey = (String, Option<(u64, u64)>);
use tessera_rangeproxy::{RangeSpec, parse_range};

#[derive(Parser, Clone)]
#[command(about = "Phase 0 E5: shield hit ratio and coalescing under a Zipf viewer load")]
struct Args {
    #[arg(long, default_value_t = 10_000)]
    viewers: usize,
    #[arg(long, default_value_t = 50)]
    assets: usize,
    #[arg(long, default_value_t = 1.0)]
    zipf: f64,
    /// Asset length, seconds.
    #[arg(long, default_value_t = 1800)]
    asset_seconds: u64,
    /// Test length, seconds (simulated).
    #[arg(long, default_value_t = 180)]
    duration: u64,
    /// Viewers join uniformly over this many seconds.
    #[arg(long, default_value_t = 60)]
    ramp: u64,
    #[arg(long, default_value_t = 4)]
    seg_seconds: u64,
    /// Rung shares, "name:kbps:share,...".
    #[arg(
        long,
        default_value = "360p:800:0.15,480p:1500:0.25,720p:3000:0.35,1080p:5000:0.25"
    )]
    rungs: String,
    #[arg(long, default_value_t = 128)]
    audio_kbps: u64,
    /// Share of viewers who start at a random position instead of the beginning.
    #[arg(long, default_value_t = 0.3)]
    seek_fraction: f64,
    /// Mean watch time, seconds (exponential).
    #[arg(long, default_value_t = 180.0)]
    watch_mean: f64,
    /// Simulated CDN edges (0 = viewers hit the shield directly).
    #[arg(long, default_value_t = 10)]
    edges: usize,
    /// Extra viewers who all start asset 0, 720p, segment 0 at t=0 (flash crowd, EC-D01).
    #[arg(long, default_value_t = 0)]
    flash: usize,
    /// "segments" (Tier A: one object per segment) or "chunks" (Tier B/C: 60 s files, byte ranges).
    #[arg(long, default_value = "segments")]
    layout: String,
    /// Payload scale-down factor (sizes and slice/cache sizes all divided by it).
    #[arg(long, default_value_t = 64)]
    scale: u64,
    /// Real-world-equivalent shield cache, GiB (divided by --scale).
    #[arg(long, default_value_t = 64)]
    cache_gib: u64,
    #[arg(long, default_value_t = 50)]
    origin_latency_ms: u64,
    #[arg(long, default_value_t = 2)]
    prefetch: u32,
    #[arg(long, default_value_t = 8)]
    shield_threads: usize,
    #[arg(long, default_value_t = 18080)]
    shield_port: u16,
    /// Shield cluster size (nodes listen on shield_port, shield_port+1, ...).
    #[arg(long, default_value_t = 1)]
    nodes: usize,
    /// Kill the last node this many seconds into the run (failover test).
    #[arg(long)]
    kill_node_at: Option<u64>,
    #[arg(long, default_value_t = 19100)]
    origin_port: u16,
    /// Path to tessera-shield (default: next to this binary).
    #[arg(long)]
    shield_bin: Option<PathBuf>,
    #[arg(long, default_value_t = 1)]
    seed: u64,
    #[arg(long, default_value = "experiments/E5-shield/results")]
    out: PathBuf,
}

const CHUNK_SEGS: u64 = 15;
const TENANT: &str = "t1";

#[derive(Debug, Clone)]
struct Track {
    name: String,
    kbps: u64,
    share: f64,
}

#[derive(Clone)]
struct Catalog {
    assets: usize,
    segs: u64,
    seg_seconds: u64,
    scale: u64,
    chunks: bool,
    tracks: HashMap<String, u64>, // name -> kbps (rungs + audio)
}

impl Catalog {
    fn seg_bytes(&self, track: &str) -> u64 {
        let kbps = self.tracks.get(track).copied().unwrap_or(1000);
        (kbps * 1000 / 8 * self.seg_seconds / self.scale).max(256)
    }

    /// (object path, byte range) a player requests for segment `n` of `track`.
    fn request(&self, asset: usize, track: &str, n: u64) -> (String, Option<(u64, u64)>) {
        if self.chunks {
            let sb = self.seg_bytes(track);
            let c = n / CHUNK_SEGS;
            let off = (n % CHUNK_SEGS) * sb;
            (
                format!("/{TENANT}/a{asset}/{track}/chunk_{c:03}.mp4"),
                Some((off, off + sb - 1)),
            )
        } else {
            (format!("/{TENANT}/a{asset}/{track}/seg_{n:05}.m4s"), None)
        }
    }

    /// Object size for a path, or None if it does not exist.
    fn object_size(&self, path: &str) -> Option<u64> {
        let mut parts = path.trim_start_matches('/').split('/');
        let (t, a, track, file) = (parts.next()?, parts.next()?, parts.next()?, parts.next()?);
        if t != TENANT {
            return None;
        }
        let asset: usize = a.strip_prefix('a')?.parse().ok()?;
        if asset >= self.assets || !self.tracks.contains_key(track) {
            return None;
        }
        let sb = self.seg_bytes(track);
        if let Some(n) = file
            .strip_prefix("seg_")
            .and_then(|f| f.strip_suffix(".m4s"))
        {
            let n: u64 = n.parse().ok()?;
            (!self.chunks && n < self.segs).then_some(sb)
        } else if let Some(c) = file
            .strip_prefix("chunk_")
            .and_then(|f| f.strip_suffix(".mp4"))
        {
            let c: u64 = c.parse().ok()?;
            let first = c * CHUNK_SEGS;
            (self.chunks && first < self.segs).then(|| (CHUNK_SEGS.min(self.segs - first)) * sb)
        } else {
            None
        }
    }
}

fn path_seed(path: &str) -> u8 {
    (path
        .bytes()
        .fold(7u32, |h, b| h.wrapping_mul(31).wrapping_add(b as u32))
        % 251) as u8
}

/// Byte at offset `o` of object `path`.
fn byte_at(seed: u8, o: u64) -> u8 {
    ((seed as u64 + o) % 251) as u8
}

// ---------------------------------------------------------------------------------
// Synthetic origin

struct Origin {
    cat: Catalog,
    latency: Duration,
    requests: AtomicU64,
    bytes: AtomicU64,
    /// (path, range start) -> fetch count, to detect duplicate origin reads.
    fetches: Mutex<HashMap<(String, u64), u32>>,
}

async fn origin_handler(State(o): State<Arc<Origin>>, uri: Uri, headers: HeaderMap) -> Response {
    tokio::time::sleep(o.latency).await;
    o.requests.fetch_add(1, Ordering::Relaxed);
    let path = uri.path().to_string();
    let Some(size) = o.cat.object_size(&path) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let spec = headers
        .get(header::RANGE)
        .and_then(|v| v.to_str().ok())
        .map(|r| parse_range(r, size))
        .unwrap_or(RangeSpec::Full);
    let (status, a, b) = match spec {
        RangeSpec::Full => (StatusCode::OK, 0, size - 1),
        RangeSpec::Partial(a, b) => (StatusCode::PARTIAL_CONTENT, a, b),
        RangeSpec::Unsatisfiable => return StatusCode::RANGE_NOT_SATISFIABLE.into_response(),
    };
    *o.fetches
        .lock()
        .unwrap()
        .entry((path.clone(), a))
        .or_insert(0) += 1;
    let seed = path_seed(&path);
    let body: Vec<u8> = (a..=b).map(|i| byte_at(seed, i)).collect();
    o.bytes.fetch_add(body.len() as u64, Ordering::Relaxed);
    let mut r = Response::builder()
        .status(status)
        .header(header::CONTENT_LENGTH, body.len())
        .header(header::ACCEPT_RANGES, "bytes");
    if status == StatusCode::PARTIAL_CONTENT {
        r = r.header(header::CONTENT_RANGE, format!("bytes {a}-{b}/{size}"));
    }
    r.body(axum::body::Body::from(body)).unwrap()
}

// ---------------------------------------------------------------------------------
// Edges

type EdgeFut = Shared<BoxFuture<'static, Result<(), String>>>;

#[derive(Default)]
struct Edge {
    cached: Mutex<HashSet<String>>,
    inflight: Mutex<HashMap<String, EdgeFut>>,
}

const CLUSTER_KEY: &str = "e5-cluster-key";

struct Load {
    cat: Catalog,
    http: reqwest::Client,
    /// Shield nodes; each request goes to a random live one (a load balancer / CDN
    /// origin group). A failed connection marks the node down and is retried once on
    /// another (one segment retry).
    shields: Vec<String>,
    down: Vec<AtomicBool>,
    retries: AtomicU64,
    edges: Vec<Arc<Edge>>,
    viewer_requests: AtomicU64,
    edge_hits: AtomicU64,
    edge_collapsed: AtomicU64,
    shield_requests: AtomicU64,
    errors: AtomicU64,
    bad_bytes: AtomicU64,
    latencies_us: Mutex<Vec<u64>>,
    /// Distinct (path, range) viewers asked for: the compulsory floor.
    unique: Mutex<HashSet<RequestKey>>,
}

impl Load {
    /// Fetch from the shield and check the bytes.
    async fn fetch_shield(
        self: &Arc<Self>,
        path: String,
        range: Option<(u64, u64)>,
    ) -> Result<(), String> {
        self.shield_requests.fetch_add(1, Ordering::Relaxed);
        let live: Vec<usize> = (0..self.shields.len()).filter(|&i| !self.down[i].load(Ordering::Relaxed)).collect();
        let pick = if live.is_empty() {
            rand::random_range(0..self.shields.len())
        } else {
            live[rand::random_range(0..live.len())]
        };
        let send = |node: usize| {
            let mut req = self
                .http
                .get(format!("{}{}", self.shields[node], path))
                .header("x-tessera-shield-key", CLUSTER_KEY);
            if let Some((a, b)) = range {
                req = req.header("Range", format!("bytes={a}-{b}"));
            }
            async move {
                let resp = req.send().await?;
                let status = resp.status();
                Ok::<_, reqwest::Error>((status, resp.bytes().await?))
            }
        };
        let t = Instant::now();
        // A transport failure (refused, or reset mid-response by a dying node) is
        // retried once on another live node, as a player retries a failed segment.
        let (status, body) = match send(pick).await {
            Ok(r) => r,
            Err(e) if self.shields.len() > 1 => {
                if e.is_connect() {
                    self.down[pick].store(true, Ordering::Relaxed);
                }
                self.retries.fetch_add(1, Ordering::Relaxed);
                let next = (1..self.shields.len())
                    .map(|d| (pick + d) % self.shields.len())
                    .find(|&i| !self.down[i].load(Ordering::Relaxed))
                    .unwrap_or((pick + 1) % self.shields.len());
                send(next).await.map_err(|e| e.to_string())?
            }
            Err(e) => return Err(e.to_string()),
        };
        self.latencies_us
            .lock()
            .unwrap()
            .push(t.elapsed().as_micros() as u64);
        if !status.is_success() {
            return Err(format!("HTTP {status}"));
        }
        let size = self.cat.object_size(&path).unwrap_or(0);
        let (a, b) = range.unwrap_or((0, size.saturating_sub(1)));
        let seed = path_seed(&path);
        let ok = body.len() as u64 == b - a + 1
            && [0u64, (b - a) / 2, b - a]
                .iter()
                .all(|&o| body.get(o as usize) == Some(&byte_at(seed, a + o)));
        if !ok {
            self.bad_bytes.fetch_add(1, Ordering::Relaxed);
        }
        Ok(())
    }

    async fn get(self: &Arc<Self>, edge: Option<usize>, path: String, range: Option<(u64, u64)>) {
        self.viewer_requests.fetch_add(1, Ordering::Relaxed);
        self.unique.lock().unwrap().insert((path.clone(), range));
        let r = match edge {
            None => self.fetch_shield(path, range).await,
            Some(e) => {
                let edge = self.edges[e].clone();
                let key = format!("{path}#{range:?}");
                if edge.cached.lock().unwrap().contains(&key) {
                    self.edge_hits.fetch_add(1, Ordering::Relaxed);
                    return;
                }
                let fut = {
                    let mut inflight = edge.inflight.lock().unwrap();
                    if let Some(f) = inflight.get(&key) {
                        self.edge_collapsed.fetch_add(1, Ordering::Relaxed);
                        f.clone()
                    } else {
                        let (this, edge2, key2) = (self.clone(), edge.clone(), key.clone());
                        let f: EdgeFut = async move {
                            let r = this.fetch_shield(path, range).await;
                            if r.is_ok() {
                                edge2.cached.lock().unwrap().insert(key2.clone());
                            }
                            edge2.inflight.lock().unwrap().remove(&key2);
                            r
                        }
                        .boxed()
                        .shared();
                        inflight.insert(key, f.clone());
                        f
                    }
                };
                fut.await
            }
        };
        if r.is_err() {
            self.errors.fetch_add(1, Ordering::Relaxed);
        }
    }
}

struct Viewer {
    edge: Option<usize>,
    asset: usize,
    rung: String,
    start_s: f64,
    start_seg: u64,
    watch_s: f64,
}

fn pct(v: &mut [u64], p: f64) -> f64 {
    if v.is_empty() {
        return f64::NAN;
    }
    v.sort_unstable();
    v[((v.len() - 1) as f64 * p).round() as usize] as f64 / 1000.0
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args = Args::parse();
    let tracks: Vec<Track> = args
        .rungs
        .split(',')
        .map(|r| {
            let p: Vec<&str> = r.split(':').collect();
            anyhow::ensure!(p.len() == 3, "rung must be name:kbps:share");
            Ok(Track {
                name: p[0].into(),
                kbps: p[1].parse()?,
                share: p[2].parse()?,
            })
        })
        .collect::<anyhow::Result<_>>()?;
    let mut track_map: HashMap<String, u64> =
        tracks.iter().map(|t| (t.name.clone(), t.kbps)).collect();
    track_map.insert("audio".into(), args.audio_kbps);
    let cat = Catalog {
        assets: args.assets,
        segs: args.asset_seconds / args.seg_seconds,
        seg_seconds: args.seg_seconds,
        scale: args.scale,
        chunks: args.layout == "chunks",
        tracks: track_map,
    };

    // Origin.
    let origin = Arc::new(Origin {
        cat: cat.clone(),
        latency: Duration::from_millis(args.origin_latency_ms),
        requests: AtomicU64::new(0),
        bytes: AtomicU64::new(0),
        fetches: Mutex::new(HashMap::new()),
    });
    let app = Router::new()
        .fallback(origin_handler)
        .with_state(origin.clone());
    let listener =
        tokio::net::TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], args.origin_port))).await?;
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    // Shield (a real Pingora process).
    let slice_kib = (1024 / args.scale).max(4);
    let cache_mib = ((args.cache_gib << 10) / args.scale).max(16);
    let shield_bin = args.shield_bin.clone().unwrap_or_else(|| {
        let exe = std::env::current_exe().unwrap();
        exe.with_file_name(if cfg!(windows) {
            "tessera-shield.exe"
        } else {
            "tessera-shield"
        })
    });
    let peers: Vec<String> = (0..args.nodes.max(1))
        .map(|i| format!("s{i}=http://127.0.0.1:{}", args.shield_port + i as u16))
        .collect();
    let mut shields = vec![];
    for i in 0..args.nodes.max(1) {
        let child = tokio::process::Command::new(&shield_bin)
            .args([
                "--node-id",
                &format!("s{i}"),
                "--listen",
                &format!("127.0.0.1:{}", args.shield_port + i as u16),
                "--peers",
                &peers.join(","),
                "--origin",
                &format!("http://127.0.0.1:{}", args.origin_port),
                "--slice-kib",
                &slice_kib.to_string(),
                "--cache-mib",
                &cache_mib.to_string(),
                "--prefetch",
                &args.prefetch.to_string(),
                "--threads",
                &args.shield_threads.to_string(),
            ])
            .env("TESSERA_SHIELD_KEY", CLUSTER_KEY)
            .kill_on_drop(true)
            .spawn()
            .map_err(|e| anyhow::anyhow!("starting {}: {e}", shield_bin.display()))?;
        shields.push(Some(child));
    }
    let shield_urls: Vec<String> = (0..args.nodes.max(1))
        .map(|i| format!("http://127.0.0.1:{}", args.shield_port + i as u16))
        .collect();
    let http = reqwest::Client::builder()
        .pool_max_idle_per_host(1024)
        .connect_timeout(Duration::from_millis(500))
        .timeout(Duration::from_secs(30))
        .build()?;
    for u in &shield_urls {
        let mut up = false;
        for _ in 0..100 {
            if http.get(format!("{u}/_health")).send().await.is_ok() {
                up = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        anyhow::ensure!(up, "shield {u} did not start");
    }

    // Viewers.
    let mut rng = StdRng::seed_from_u64(args.seed);
    let weights: Vec<f64> = (1..=args.assets)
        .map(|k| 1.0 / (k as f64).powf(args.zipf))
        .collect();
    let wsum: f64 = weights.iter().sum();
    let cum: Vec<f64> = weights
        .iter()
        .scan(0.0, |acc, w| {
            *acc += w / wsum;
            Some(*acc)
        })
        .collect();
    let rshare: f64 = tracks.iter().map(|t| t.share).sum();
    let mut viewers = vec![];
    for _ in 0..args.viewers {
        let u: f64 = rng.random();
        let asset = cum.iter().position(|&c| u <= c).unwrap_or(args.assets - 1);
        let mut x: f64 = rng.random::<f64>() * rshare;
        let rung = tracks
            .iter()
            .find(|t| {
                x -= t.share;
                x <= 0.0
            })
            .unwrap_or(&tracks[0])
            .name
            .clone();
        let seek = rng.random::<f64>() < args.seek_fraction;
        viewers.push(Viewer {
            edge: (args.edges > 0).then(|| rng.random_range(0..args.edges)),
            asset,
            rung,
            start_s: rng.random::<f64>() * args.ramp as f64,
            start_seg: if seek {
                rng.random_range(0..cat.segs)
            } else {
                0
            },
            watch_s: (-args.watch_mean * (1.0 - rng.random::<f64>()).ln())
                .max(args.seg_seconds as f64),
        });
    }
    for _ in 0..args.flash {
        viewers.push(Viewer {
            edge: (args.edges > 0).then(|| rng.random_range(0..args.edges)),
            asset: 0,
            rung: "720p".into(),
            start_s: 0.0,
            start_seg: 0,
            watch_s: args.duration as f64,
        });
    }

    let load = Arc::new(Load {
        cat: cat.clone(),
        http,
        shields: shield_urls.clone(),
        down: shield_urls.iter().map(|_| AtomicBool::new(false)).collect(),
        retries: AtomicU64::new(0),
        edges: (0..args.edges).map(|_| Arc::new(Edge::default())).collect(),
        viewer_requests: AtomicU64::new(0),
        edge_hits: AtomicU64::new(0),
        edge_collapsed: AtomicU64::new(0),
        shield_requests: AtomicU64::new(0),
        errors: AtomicU64::new(0),
        bad_bytes: AtomicU64::new(0),
        latencies_us: Mutex::new(Vec::new()),
        unique: Mutex::new(HashSet::new()),
    });
    eprintln!(
        "E5: {} viewers (+{} flash) on {} assets, zipf {}, {} s, layout {}, {} edges; shield slice {} KiB, cache {} MiB (scale 1/{})",
        args.viewers,
        args.flash,
        args.assets,
        args.zipf,
        args.duration,
        args.layout,
        args.edges,
        slice_kib,
        cache_mib,
        args.scale
    );
    let t0 = Instant::now();
    let end = args.duration as f64;
    let seg = args.seg_seconds as f64;
    let mut tasks = vec![];
    for v in viewers {
        let load = load.clone();
        tasks.push(tokio::spawn(async move {
            let mut k = 0u64;
            loop {
                let at = v.start_s + k as f64 * seg;
                let n = v.start_seg + k;
                if at >= end || (k as f64) * seg >= v.watch_s || n >= load.cat.segs {
                    break;
                }
                let wait = Duration::from_secs_f64(at).saturating_sub(t0.elapsed());
                tokio::time::sleep(wait).await;
                let (vp, vr) = load.cat.request(v.asset, &v.rung, n);
                let (ap, ar) = load.cat.request(v.asset, "audio", n);
                tokio::join!(load.get(v.edge, vp, vr), load.get(v.edge, ap, ar));
                k += 1;
            }
        }));
    }
    let progress = {
        let load = load.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(15)).await;
                eprintln!(
                    "  t={:>4.0}s viewer requests {}, shield requests {}, errors {}",
                    t0.elapsed().as_secs_f64(),
                    load.viewer_requests.load(Ordering::Relaxed),
                    load.shield_requests.load(Ordering::Relaxed),
                    load.errors.load(Ordering::Relaxed)
                );
            }
        })
    };
    let mut killed = None;
    let kill = args.kill_node_at.map(|at| {
        let victim = shields.len() - 1;
        let mut child = shields[victim].take().expect("node running");
        killed = Some(victim);
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(at)).await;
            let _ = child.kill().await;
            eprintln!("  t={at}s: killed shield node s{victim}");
        })
    });
    for t in tasks {
        let _ = t.await;
    }
    progress.abort();
    if let Some(k) = kill {
        let _ = k.await;
    }
    let wall = t0.elapsed().as_secs_f64();
    // Let prefetches settle before reading counters.
    tokio::time::sleep(Duration::from_secs(2)).await;

    // Sum the live nodes' counters.
    let mut agg: HashMap<&str, f64> = HashMap::new();
    let mut nodes_json = vec![];
    for (i, u) in shield_urls.iter().enumerate() {
        if Some(i) == killed {
            continue;
        }
        let v = load
            .http
            .get(format!("{u}/_stats"))
            .header("x-tessera-shield-key", CLUSTER_KEY)
            .send()
            .await?
            .json_value()
            .await;
        for k in ["requests", "request_hits", "coalesced", "prefetches", "ram_evictions", "origin_requests", "stale_served", "errors"] {
            *agg.entry(k).or_default() += v["shield"][k].as_f64().unwrap_or(0.0);
        }
        nodes_json.push(v);
    }
    let shield_stats = serde_json::json!({
        "requests": agg["requests"], "request_hits": agg["request_hits"], "coalesced": agg["coalesced"],
        "prefetches": agg["prefetches"], "evictions": agg["ram_evictions"], "origin_requests": agg["origin_requests"],
        "stale_served": agg["stale_served"], "errors": agg["errors"], "nodes": nodes_json,
    });
    for c in shields.iter_mut().flatten() {
        let _ = c.kill().await;
    }

    // Compulsory floor: distinct slices behind the distinct viewer requests.
    let slice = slice_kib << 10;
    let mut floor_slices: HashSet<(String, u64)> = HashSet::new();
    let unique = load.unique.lock().unwrap().clone();
    for (path, range) in &unique {
        let size = cat.object_size(path).unwrap_or(0);
        // The shield always reads slice 0 first (it learns the object size there).
        floor_slices.insert((path.clone(), 0));
        let (a, b) = range.unwrap_or((0, size.saturating_sub(1)));
        for k in a / slice..=b / slice {
            floor_slices.insert((path.clone(), k));
        }
    }
    let fetches = origin.fetches.lock().unwrap();
    let max_fetch = fetches.values().copied().max().unwrap_or(0);
    let unique_paths: HashSet<&String> = unique.iter().map(|(p, _)| p).collect();
    let wasted = fetches
        .keys()
        .filter(|(p, _)| !unique_paths.contains(p))
        .count();

    let viewer_req = load.viewer_requests.load(Ordering::Relaxed);
    let shield_req = load.shield_requests.load(Ordering::Relaxed);
    let origin_req = origin.requests.load(Ordering::Relaxed);
    let floor = floor_slices.len() as u64;
    let ratio = origin_req as f64 / viewer_req.max(1) as f64;
    let mut lat = load.latencies_us.lock().unwrap().clone();
    let report = serde_json::json!({
        "experiment": "E5",
        "finished_at": jiff::Timestamp::now().to_string(),
        "config": {
            "viewers": args.viewers, "flash": args.flash, "assets": args.assets, "zipf": args.zipf,
            "asset_seconds": args.asset_seconds, "duration_s": args.duration, "ramp_s": args.ramp,
            "seg_seconds": args.seg_seconds, "rungs": args.rungs, "audio_kbps": args.audio_kbps,
            "seek_fraction": args.seek_fraction, "watch_mean_s": args.watch_mean, "edges": args.edges,
            "layout": args.layout, "scale": args.scale, "shield_slice_kib": slice_kib, "shield_cache_mib": cache_mib,
            "origin_latency_ms": args.origin_latency_ms, "prefetch": args.prefetch, "shield_threads": args.shield_threads,
        },
        "wall_s": wall,
        "viewer_requests": viewer_req,
        "edge_hits": load.edge_hits.load(Ordering::Relaxed),
        "edge_collapsed": load.edge_collapsed.load(Ordering::Relaxed),
        "shield_requests": shield_req,
        "shield": shield_stats,
        "origin_requests": origin_req,
        "origin_bytes": origin.bytes.load(Ordering::Relaxed),
        "compulsory_floor_slices": floor,
        "max_fetches_of_one_slice": max_fetch,
        "prefetch_slices_never_requested": wasted,
        "origin_per_viewer_request": ratio,
        "floor_per_viewer_request": floor as f64 / viewer_req.max(1) as f64,
        "origin_over_floor": origin_req as f64 / floor.max(1) as f64,
        "shield_latency_ms": { "p50": pct(&mut lat, 0.5), "p95": pct(&mut lat, 0.95), "p99": pct(&mut lat, 0.99) },
        "errors": load.errors.load(Ordering::Relaxed),
        "bad_bytes": load.bad_bytes.load(Ordering::Relaxed),
        "nodes": args.nodes.max(1),
        "killed_node_at_s": args.kill_node_at,
        "retries_after_node_failure": load.retries.load(Ordering::Relaxed),
        "pass": ratio <= 0.01,
        "pass_am4": (origin_req as f64) <= 1.05 * floor as f64 && load.errors.load(Ordering::Relaxed) == 0,
        // Week 16: a node kill costs viewers at most one retry per request, never an error.
        "pass_failover": args.kill_node_at.map(|_| load.errors.load(Ordering::Relaxed) == 0 && load.bad_bytes.load(Ordering::Relaxed) == 0),
    });

    let sh = &report["shield"];
    let pctf = |n: f64, d: f64| if d > 0.0 { 100.0 * n / d } else { f64::NAN };
    let md = format!(
        "## E5: shield hit ratio and coalescing\n\n\
         {viewers} viewers{flash} on {assets} assets (Zipf {zipf}), {dur} s, layout `{layout}`, {edges} edges, origin latency {lat} ms, scale 1/{scale}.\n\n\
         | Layer | Requests | Hit ratio | Notes |\n|---|---|---|---|\n\
         | Viewers → edges | {vr} | {eh:.2}% | {ec} collapsed at edges |\n\
         | Edges → shield | {sr} | {shr:.2}% served from cache without waiting | {coal} coalesced misses, {pf} prefetches, {ev} evictions |\n\
         | Shield → origin | {orr} | – | floor {floor} slices; max fetches of one slice: {mf}; prefetched never requested: {waste} |\n\n\
         - **Origin / viewer requests: {ratio:.3}%** (spec pass ≤ 1%)\n\
         - Compulsory floor / viewer requests: {floorp:.3}% (no cache can go below this)\n\
         - Origin / floor: {eff:.3} (1.000 = shield fetched each needed slice exactly once)\n\
         - Shield latency: p50 {p50:.1} ms, p95 {p95:.1} ms, p99 {p99:.1} ms; errors {err}, bad bytes {bad}\n\
         - Cluster: {nodes} node(s){killed}; requests retried on another node: {retries}\n\n\
         **E5 {verdict}** (≤ 1% of viewer requests) · {verdict_line}\n",
        viewers = args.viewers,
        flash = if args.flash > 0 {
            format!(" + {} flash", args.flash)
        } else {
            String::new()
        },
        assets = args.assets,
        zipf = args.zipf,
        dur = args.duration,
        layout = args.layout,
        edges = args.edges,
        lat = args.origin_latency_ms,
        scale = args.scale,
        vr = viewer_req,
        eh = pctf(
            report["edge_hits"].as_f64().unwrap_or(0.0),
            viewer_req as f64
        ),
        ec = report["edge_collapsed"],
        sr = shield_req,
        shr = pctf(
            sh["request_hits"].as_f64().unwrap_or(0.0),
            sh["requests"].as_f64().unwrap_or(0.0)
        ),
        coal = sh["coalesced"],
        pf = sh["prefetches"],
        ev = sh["evictions"],
        orr = origin_req,
        floor = floor,
        mf = max_fetch,
        waste = wasted,
        ratio = 100.0 * ratio,
        floorp = pctf(floor as f64, viewer_req as f64),
        eff = origin_req as f64 / floor.max(1) as f64,
        p50 = report["shield_latency_ms"]["p50"]
            .as_f64()
            .unwrap_or(f64::NAN),
        p95 = report["shield_latency_ms"]["p95"]
            .as_f64()
            .unwrap_or(f64::NAN),
        p99 = report["shield_latency_ms"]["p99"]
            .as_f64()
            .unwrap_or(f64::NAN),
        err = report["errors"],
        bad = report["bad_bytes"],
        verdict = if ratio <= 0.01 { "PASS" } else { "FAIL" },
        verdict_line = match report["pass_failover"].as_bool() {
            // AM-4 is a steady-state rule: a kill run loses one node's cache by design.
            Some(ok) => format!(
                "**Failover {}** (node killed, no errors beyond one retry; AM-4 judged on steady-state runs)",
                if ok { "PASS" } else { "FAIL" }
            ),
            None => format!(
                "**AM-4 {}** (origin ≤ 1.05 × floor, no errors)",
                if report["pass_am4"].as_bool() == Some(true) { "PASS" } else { "FAIL" }
            ),
        },
        nodes = args.nodes.max(1),
        killed = match args.kill_node_at {
            Some(t) => format!(", one killed at {t} s"),
            None => String::new(),
        },
        retries = report["retries_after_node_failure"],
    );
    println!("{md}");
    std::fs::create_dir_all(&args.out)?;
    let stamp = jiff::Timestamp::now().as_second();
    std::fs::write(
        args.out.join(format!("e5-{stamp}.json")),
        serde_json::to_vec_pretty(&report)?,
    )?;
    std::fs::write(args.out.join(format!("e5-{stamp}.md")), &md)?;
    let _ = std::io::Write::flush(&mut std::io::stdout());
    let _ = wall;
    Ok(())
}

/// `reqwest` here is built without its `json` feature; parse by hand.
trait JsonValue {
    async fn json_value(self) -> serde_json::Value;
}

impl JsonValue for reqwest::Response {
    async fn json_value(self) -> serde_json::Value {
        serde_json::from_str(&self.text().await.unwrap_or_default()).unwrap_or_default()
    }
}
