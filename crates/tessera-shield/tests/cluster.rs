//! Shield cluster acceptance tests with real `tessera-shield` processes (Phase 2 weeks 15 and 17): misses route to
//! the owning node; killing a node causes no errors;

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::extract::State;
use axum::http::{HeaderMap, StatusCode, Uri};
use axum::response::{IntoResponse, Response};

const KEY: &str = "test-cluster-key";
const SIZE: u64 = 300_000;

#[derive(Default)]
struct Origin {
    requests: AtomicU64,
    per_path: Mutex<HashMap<String, u64>>,
    down: AtomicBool,
}

fn byte_at(path: &str, i: u64) -> u8 {
    (path.len() as u64 * 31 + i * 7) as u8
}

async fn origin(State(o): State<Arc<Origin>>, uri: Uri, headers: HeaderMap) -> Response {
    o.requests.fetch_add(1, Ordering::Relaxed);
    *o.per_path.lock().unwrap().entry(uri.path().to_string()).or_default() += 1;
    tokio::time::sleep(Duration::from_millis(10)).await;
    if o.down.load(Ordering::Relaxed) {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    }
    let path = uri.path();
    let (a, b) = headers
        .get("range")
        .and_then(|v| v.to_str().ok())
        .and_then(|r| r.strip_prefix("bytes="))
        .and_then(|r| r.split_once('-'))
        .map(|(a, b)| (a.parse().unwrap_or(0), b.parse().unwrap_or(SIZE - 1)))
        .unwrap_or((0, SIZE - 1));
    let b = b.min(SIZE - 1);
    let body: Vec<u8> = (a..=b).map(|i| byte_at(path, i)).collect();
    (
        StatusCode::PARTIAL_CONTENT,
        [("content-range", format!("bytes {a}-{b}/{SIZE}"))],
        body,
    )
        .into_response()
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port()
}

struct Cluster {
    urls: Vec<String>,
    procs: Vec<Option<std::process::Child>>,
}

impl Drop for Cluster {
    fn drop(&mut self) {
        for c in self.procs.iter_mut().flatten() {
            let _ = c.kill();
        }
    }
}

async fn start(origin_url: &str, n: usize, extra: &[&str]) -> Cluster {
    let ports: Vec<u16> = (0..n).map(|_| free_port()).collect();
    let peers: Vec<String> = ports.iter().enumerate().map(|(i, p)| format!("s{i}=http://127.0.0.1:{p}")).collect();
    let mut procs = vec![];
    for (i, p) in ports.iter().enumerate() {
        let mut cmd = std::process::Command::new(env!("CARGO_BIN_EXE_tessera-shield"));
        cmd.args([
            "--node-id", &format!("s{i}"),
            "--listen", &format!("127.0.0.1:{p}"),
            "--peers", &peers.join(","),
            "--origin", origin_url,
            "--slice-kib", "64",
            "--cache-mib", "64",
            "--threads", "2",
            "--manifest-ttl-ms", "200",
        ])
        .args(extra)
        .env("TESSERA_SHIELD_KEY", KEY)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null());
        procs.push(Some(cmd.spawn().expect("start tessera-shield")));
    }
    let urls: Vec<String> = ports.iter().map(|p| format!("http://127.0.0.1:{p}")).collect();
    let http = reqwest::Client::new();
    for u in &urls {
        let mut up = false;
        for _ in 0..100 {
            if http.get(format!("{u}/_health")).send().await.is_ok() {
                up = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert!(up, "{u} did not start");
    }
    // Wait until every node's health loop sees all peers, or ownership routes around a slow starter.
    for u in &urls {
        let mut ready = false;
        for _ in 0..100 {
            let r = http.get(format!("{u}/_stats")).bearer_auth(KEY).send().await;
            if let Ok(r) = r
                && let Ok(v) = r.json::<serde_json::Value>().await
                && v["peers"].as_array().is_some_and(|p| p.iter().all(|p| p["healthy"] == true))
            {
                ready = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert!(ready, "{u} never saw all peers healthy");
    }
    Cluster { urls, procs }
}

async fn start_origin() -> (String, Arc<Origin>) {
    let o = Arc::new(Origin::default());
    let app = axum::Router::new().fallback(origin).with_state(o.clone());
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", l.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    (url, o)
}

async fn get(http: &reqwest::Client, url: &str, key: Option<&str>) -> (u16, HeaderMap, bytes::Bytes) {
    let mut r = http.get(url);
    if let Some(k) = key {
        r = r.header("x-tessera-shield-key", k);
    }
    let resp = r.send().await.unwrap();
    let status = resp.status().as_u16();
    let h = resp.headers().clone();
    (status, h, resp.bytes().await.unwrap())
}

#[tokio::test]
async fn misses_route_to_the_owner_and_a_dead_node_costs_nothing() {
    let (ourl, o) = start_origin().await;
    let mut c = start(&ourl, 3, &["--prefetch", "0"]).await;
    let http = reqwest::Client::new();

    // Auth.
    assert_eq!(get(&http, &format!("{}/t1/a/seg_00001.m4s", c.urls[0]), None).await.0, 401);
    assert_eq!(get(&http, &format!("{}/t1/a/seg_00001.m4s", c.urls[0]), Some("wrong")).await.0, 401);
    let scrape = |token: &str| http.get(format!("{}/_metrics", c.urls[0])).bearer_auth(token.to_string()).send();
    assert_eq!(scrape(KEY).await.unwrap().status(), 200, "Prometheus scrapes with a bearer token");
    assert_eq!(scrape("wrong").await.unwrap().status(), 401);

    // The same segment through every node: one owner, one origin read per slice.
    let path = "/t1/a/cmaf/720p/seg_00001.m4s";
    let mut owners = vec![];
    for u in &c.urls {
        let (s, h, body) = get(&http, &format!("{u}{path}"), Some(KEY)).await;
        assert_eq!(s, 200);
        assert_eq!(body.len() as u64, SIZE);
        assert!((0..SIZE).step_by(9973).all(|i| body[i as usize] == byte_at(path, i)));
        owners.push(h["x-shield-node"].to_str().unwrap().to_string());
    }
    assert!(owners.windows(2).all(|w| w[0] == w[1]), "{owners:?}");
    let slices = SIZE.div_ceil(64 << 10);
    assert_eq!(o.per_path.lock().unwrap()[path], slices, "each slice read once, cluster-wide");

    // Many objects: ownership spreads across the nodes.
    let mut seen = HashMap::new();
    for i in 0..60 {
        let p = format!("/t1/b/cmaf/360p/seg_{i:05}.m4s");
        let (s, h, _) = get(&http, &format!("{}{p}", c.urls[i % 3]), Some(KEY)).await;
        assert_eq!(s, 200);
        *seen.entry(h["x-shield-node"].to_str().unwrap().to_string()).or_insert(0) += 1;
    }
    assert_eq!(seen.len(), 3, "{seen:?}");

    // Kill the owner of `path`: requests through the survivors still succeed.
    let owner = owners[0].trim_start_matches('s').parse::<usize>().unwrap();
    c.procs[owner].take().unwrap().kill().unwrap();
    let survivors: Vec<&String> = c.urls.iter().enumerate().filter(|(i, _)| *i != owner).map(|(_, u)| u).collect();
    for i in 0..30 {
        let p = format!("/t1/c/cmaf/480p/seg_{i:05}.m4s");
        let (s, _, body) = get(&http, &format!("{}{p}", survivors[i % 2]), Some(KEY)).await;
        assert_eq!((s, body.len() as u64), (200, SIZE), "request {i} after the node died");
    }
    let (s, h, _) = get(&http, &format!("{}{path}", survivors[0]), Some(KEY)).await;
    assert_eq!(s, 200);
    assert_ne!(h["x-shield-node"].to_str().unwrap(), owners[0]);
    let (_, _, stats) = get(&http, &format!("{}/_metrics", survivors[0]), Some(KEY)).await;
    let m = String::from_utf8_lossy(&stats);
    assert!(m.contains(&format!("peer=\"{}\"}} 0", owners[0])), "dead peer marked down:\n{m}");
}

#[tokio::test]
async fn prefetch_runs_on_the_owner_so_no_slice_is_fetched_twice() {
    let (ourl, o) = start_origin().await;
    let c = start(&ourl, 3, &["--prefetch", "2"]).await;
    let http = reqwest::Client::new();
    let seg = |i: usize| format!("/t1/play/cmaf/720p/seg_{i:05}.m4s");
    // A viewer plays 12 segments in order, through whichever node its edge picks.
    for i in 0..12 {
        let (s, _, body) = get(&http, &format!("{}{}", c.urls[i % 3], seg(i)), Some(KEY)).await;
        assert_eq!((s, body.len() as u64), (200, SIZE));
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    let per = o.per_path.lock().unwrap().clone();
    let slices = SIZE.div_ceil(64 << 10);
    for i in 0..12 {
        // Slice 0 came from a prefetch hint (i > 0) or the request; never both.
        assert_eq!(per[&seg(i)], slices, "{} read {} times", seg(i), per[&seg(i)]);
    }
    // Read-ahead past the end (seg 12, 13 if any) is at most one read each.
    assert!(per.iter().all(|(p, &n)| n <= slices || !p.contains("/play/")), "{per:?}");
    let reads: u64 = per.iter().filter(|(p, _)| p.contains("/play/")).map(|(_, n)| n).sum();
    assert!(reads <= 12 * slices + 2, "{reads} origin reads for {} slices", 12 * slices);
    let mut prefetches = 0;
    for u in &c.urls {
        let (_, _, m) = get(&http, &format!("{u}/_metrics"), Some(KEY)).await;
        let m = String::from_utf8_lossy(&m);
        let line = m.lines().find(|l| l.starts_with("tessera_shield_prefetches_total")).unwrap();
        prefetches += line.rsplit(' ').next().unwrap().parse::<u64>().unwrap();
    }
    assert!(prefetches >= 4, "read-ahead ran on the owners ({prefetches})");
}

#[tokio::test]
async fn exhaustion_and_outages_degrade_to_stale_not_to_5xx() {
    let (ourl, o) = start_origin().await;
    // A tight budget: 10 origin reads per second, burst 10, 500 ms wait.
    let c = start(&ourl, 1, &["--origin-rps", "10", "--origin-burst", "10", "--budget-wait-ms", "500", "--prefetch", "2"]).await;
    let http = reqwest::Client::builder().pool_max_idle_per_host(64).build().unwrap();
    let base = &c.urls[0];
    let warm: Vec<String> = (1..=4)
        .map(|i| format!("/t1/live/cmaf/720p/seg_{i:05}.m4s"))
        .chain(["/t1/live/hls/720p/media.m3u8".to_string(), "/t1/live/hls/master.m3u8".to_string()])
        .collect();
    for p in &warm {
        for _ in 0..20 {
            let (s, _, _) = get(&http, &format!("{base}{p}"), Some(KEY)).await;
            if s == 200 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }
    // The origin goes down and the manifests expire.
    o.down.store(true, Ordering::Relaxed);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let before = o.requests.load(Ordering::Relaxed);
    let before_paths = o.per_path.lock().unwrap().clone();
    let reqs = (0..400).map(|i| {
        let (http, url) = (http.clone(), format!("{base}{}", warm[i % warm.len()]));
        async move {
            let r = http.get(url).header("x-tessera-shield-key", KEY).send().await.unwrap();
            (r.status().as_u16(), r.headers().get("x-shield").map(|v| v.to_str().unwrap().to_string()))
        }
    });
    let t = std::time::Instant::now();
    let results = futures::future::join_all(reqs).await;
    let elapsed = t.elapsed();
    let errors = results.iter().filter(|r| r.0 >= 500).count();
    let stale = results.iter().filter(|r| r.1.as_deref() == Some("STALE")).count();
    assert_eq!(errors, 0, "warm content must never turn into 5xx");
    assert!(stale > 0, "expired manifests are served stale");
    let origin_calls = o.requests.load(Ordering::Relaxed) - before;
    let calls: Vec<(String, u64)> = o
        .per_path
        .lock()
        .unwrap()
        .iter()
        .map(|(p, n)| (p.clone(), n - before_paths.get(p).copied().unwrap_or(0)))
        .filter(|(_, n)| *n > 0)
        .collect();
    // Tripping the circuit costs 5 failures (plus one per path already in flight);
    // after that a dead origin gets one half-open probe per second.
    let bound = 5 + warm.len() as u64 + elapsed.as_secs() + 1;
    assert!(
        origin_calls <= bound,
        "a down origin must not be hammered: {origin_calls} calls (bound {bound}) for 400 requests in {elapsed:?}: {calls:?}"
    );

    // Cold content while the origin is down: a quick 503 with Retry-After, and the
    // circuit keeps origin traffic bounded.
    let (s, h, _) = get(&http, &format!("{base}/t1/cold/cmaf/720p/seg_00009.m4s"), Some(KEY)).await;
    assert!(s == 502 || s == 503, "{s}");
    if s == 503 {
        assert_eq!(h["retry-after"], "1");
    }
}
