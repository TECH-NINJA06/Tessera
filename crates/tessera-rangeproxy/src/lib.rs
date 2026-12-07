//! Loopback range proxy (spec: "Worker sandbox"; Phase 0 E4).
//!
//! The worker supervisor serves the job's source at `http://127.0.0.1:<port>/src`
//! with full HTTP Range support. Each range request becomes connector reads, block
//! aligned, through a small D1 block cache with single-flight, so ffmpeg can seek
//! freely: MP4/MOV with the moov atom at the end, MKV and MXF all work without pipes
//! and without downloading the file. ffmpeg never sees credentials.
//!
//! ffmpeg always asks for open-ended ranges (`bytes=N-`) and hangs up when it seeks.
//! Whatever the proxy has pushed into the HTTP stack and TCP buffers by then was
//! read from origin for nothing; on Windows loopback that was ~1 MiB per abandoned
//! request regardless of socket options. So the proxy bounds its own commitment
//! instead of relying on TCP backpressure (E4 findings):
//!
//! - **Bounded responses**: a ranged request is answered with a 206 covering at most
//!   a window (64 KiB to start). A request continuing exactly where the last window
//!   ended gets double the window, up to 16 MiB, so sequential decoding ramps up
//!   quickly. ffmpeg follows short 206s when run with `-reconnect 1`
//!   ([`ProxyConfig::ffmpeg_input_options`]); the worker always passes it.
//! - Blocks are small (64 KiB), bounding the origin cost of each abandoned request.
//! - Read-ahead is adaptive: a response that has streamed `n` blocks keeps up to
//!   `min(n, max_readahead_blocks)` blocks ahead *within its window*, fetched as one
//!   origin read per run (up to 4 MiB), so object stores still see large GETs.
//! - hyper's per-connection write buffer is capped (default ~400 KB) and sockets get
//!   a small SO_SNDBUF, which also helps where the OS honors it.
//!
//! Spike limitations (to address in Phase 1): D1 is in memory, not encrypted NVMe;
//! reads are not pinned to the source's version (If-Match), see EC-S02.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use axum::Router;
use axum::body::Body;
use axum::extract::State;
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use bytes::Bytes;
use futures::future::{BoxFuture, FutureExt, Shared};
use serde::Serialize;
use tessera_connector::Connection;

#[derive(Debug, Clone, Serialize)]
pub struct ProxyConfig {
    /// Cache and minimum origin read granularity.
    pub block_size: u64,
    /// Upper bound on adaptive read-ahead, in blocks.
    pub max_readahead_blocks: u64,
    /// D1 cache capacity in bytes.
    pub cache_capacity: u64,
    /// Size of each body chunk handed to the HTTP stack.
    pub chunk_size: u64,
    /// SO_SNDBUF for accepted sockets; 0 leaves the OS default (auto-tuned, often MiBs).
    pub send_buffer: u64,
    /// hyper's per-connection buffer cap (minimum 8 KiB; hyper's default is ~400 KB).
    pub http_buffer: u64,
    /// Bounded responses: a ranged request is answered with at most this many bytes
    /// (a shorter 206; the client continues with a new request). 0 = unbounded.
    pub window_initial: u64,
    /// Windows double, up to this cap, while requests continue exactly where the
    /// previous bounded response ended (sequential decoding).
    pub window_max: u64,
}

impl Default for ProxyConfig {
    fn default() -> Self {
        ProxyConfig {
            block_size: 64 << 10,
            max_readahead_blocks: 64,
            cache_capacity: 512 << 20,
            chunk_size: 16 << 10,
            send_buffer: 64 << 10,
            http_buffer: 16 << 10,
            window_initial: 64 << 10,
            window_max: 16 << 20,
        }
    }
}

impl ProxyConfig {
    /// ffmpeg/ffprobe input options the worker must pass when reading through this
    /// proxy. With bounded responses ffmpeg sees a 206 shorter than it asked for and
    /// needs `-reconnect 1` to continue from where it ended.
    pub fn ffmpeg_input_options(&self) -> Vec<String> {
        if self.window_initial > 0 {
            vec!["-reconnect".into(), "1".into()]
        } else {
            vec![]
        }
    }
}

/// One source object served by the proxy. Size is fixed at open time.
#[derive(Debug, Clone, Serialize)]
pub struct SourceInfo {
    pub path: String,
    pub size: u64,
    pub etag: Option<String>,
    pub last_modified: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct RequestLog {
    pub method: String,
    pub range: Option<String>,
    pub status: u16,
    pub start: u64,
    pub end_inclusive: u64,
    /// Bytes actually handed to the client before it hung up or the range ended.
    pub served: u64,
}

#[derive(Debug)]
struct LogEntry {
    method: String,
    range: Option<String>,
    status: u16,
    start: u64,
    end_inclusive: u64,
    served: Arc<AtomicU64>,
}

impl LogEntry {
    fn snapshot(&self) -> RequestLog {
        RequestLog {
            method: self.method.clone(),
            range: self.range.clone(),
            status: self.status,
            start: self.start,
            end_inclusive: self.end_inclusive,
            served: self.served.load(Ordering::Relaxed),
        }
    }
}

#[derive(Debug, Default)]
struct Counters {
    requests: AtomicU64,
    served_bytes: AtomicU64,
    origin_reads: AtomicU64,
    origin_bytes: AtomicU64,
    cache_hits: AtomicU64,
    cache_misses: AtomicU64,
    coalesced: AtomicU64,
    prefetches: AtomicU64,
}

#[derive(Debug, Clone, Serialize, Default)]
pub struct ProxyStats {
    pub requests: u64,
    pub served_bytes: u64,
    pub origin_reads: u64,
    pub origin_bytes: u64,
    pub cache_hits: u64,
    pub cache_misses: u64,
    pub coalesced: u64,
    pub prefetches: u64,
    pub request_log: Vec<RequestLog>,
}

type BlockFut = Shared<BoxFuture<'static, Result<Bytes, Arc<String>>>>;

struct Lru {
    map: HashMap<u64, (Bytes, u64)>,
    bytes: u64,
    tick: u64,
}

struct Inner {
    conn: Arc<Connection>,
    src: SourceInfo,
    cfg: ProxyConfig,
    cache: Mutex<Lru>,
    inflight: Mutex<HashMap<u64, BlockFut>>,
    counters: Counters,
    log: Mutex<Vec<LogEntry>>,
    /// End offset (exclusive) of recent bounded responses -> the window used, so a
    /// request continuing there gets a doubled window.
    windows: Mutex<HashMap<u64, u64>>,
}

impl Inner {
    /// Pick the response window for a request starting at `start`.
    fn window_for(&self, start: u64) -> u64 {
        let (init, max) = (
            self.cfg.window_initial,
            self.cfg.window_max.max(self.cfg.window_initial),
        );
        if init == 0 {
            return u64::MAX;
        }
        let mut w = self.windows.lock().unwrap();
        match w.remove(&start) {
            Some(prev) => (prev.saturating_mul(2)).min(max),
            None => init,
        }
    }

    fn remember_window(&self, end_exclusive: u64, window: u64) {
        let mut w = self.windows.lock().unwrap();
        if w.len() > 64 {
            w.clear();
        }
        w.insert(end_exclusive, window);
    }

    fn cache_get(&self, idx: u64) -> Option<Bytes> {
        let mut lru = self.cache.lock().unwrap();
        lru.tick += 1;
        let tick = lru.tick;
        lru.map.get_mut(&idx).map(|(b, t)| {
            *t = tick;
            b.clone()
        })
    }

    fn cache_put(&self, idx: u64, b: Bytes) {
        let mut lru = self.cache.lock().unwrap();
        lru.tick += 1;
        let tick = lru.tick;
        lru.bytes += b.len() as u64;
        if let Some((old, _)) = lru.map.insert(idx, (b, tick)) {
            lru.bytes -= old.len() as u64;
        }
        while lru.bytes > self.cfg.cache_capacity && lru.map.len() > 1 {
            let victim = lru
                .map
                .iter()
                .filter(|(k, _)| **k != idx)
                .min_by_key(|(_, (_, t))| *t)
                .map(|(k, _)| *k);
            let Some(v) = victim else { break };
            if let Some((old, _)) = lru.map.remove(&v) {
                lru.bytes -= old.len() as u64;
            }
        }
    }

    fn last_block(&self) -> u64 {
        if self.src.size == 0 {
            0
        } else {
            (self.src.size - 1) / self.cfg.block_size
        }
    }

    fn cache_contains(&self, idx: u64) -> bool {
        self.cache.lock().unwrap().map.contains_key(&idx)
    }

    fn present(&self, idx: u64) -> bool {
        self.inflight.lock().unwrap().contains_key(&idx) || self.cache_contains(idx)
    }

    /// Start (or join) one origin read covering blocks `first..first+count`, trimmed
    /// to the object and to the leading run of blocks that are neither cached nor in
    /// flight. Every block in the run gets its own shared future so any reader can
    /// join it (single-flight). The read runs as its own task, so it completes and is
    /// cached even if the requesting client hangs up. Returns block `first`'s future.
    fn fetch_run(self: &Arc<Self>, first: u64, count: u64) -> BlockFut {
        let bs = self.cfg.block_size;
        let mut inflight = self.inflight.lock().unwrap();
        if let Some(f) = inflight.get(&first) {
            self.counters.coalesced.fetch_add(1, Ordering::Relaxed);
            return f.clone();
        }
        if let Some(b) = self.cache_get(first) {
            // Completed between the caller's cache check and taking the lock.
            return futures::future::ready(Ok(b)).boxed().shared();
        }
        let last = self.last_block();
        let mut n = 1;
        while n < count
            && first + n <= last
            && !inflight.contains_key(&(first + n))
            && !self.cache_contains(first + n)
        {
            n += 1;
        }
        let offset = first * bs;
        let len = (n * bs).min(self.src.size - offset);
        let this = self.clone();
        let handle = tokio::spawn(async move {
            let r = this.conn.read_range(&this.src.path, offset, len).await;
            this.counters.origin_reads.fetch_add(1, Ordering::Relaxed);
            if let Ok(b) = &r {
                this.counters
                    .origin_bytes
                    .fetch_add(b.len() as u64, Ordering::Relaxed);
                for k in 0..n {
                    let s = (k * bs) as usize;
                    if s >= b.len() {
                        break;
                    }
                    let e = (((k + 1) * bs) as usize).min(b.len());
                    this.cache_put(first + k, b.slice(s..e));
                }
            }
            let mut inflight = this.inflight.lock().unwrap();
            for k in 0..n {
                inflight.remove(&(first + k));
            }
            r.map_err(|e| Arc::new(e.to_string()))
        });
        let run: BlockFut = async move {
            handle
                .await
                .unwrap_or_else(|e| Err(Arc::new(format!("fetch task: {e}"))))
        }
        .boxed()
        .shared();
        for k in 0..n {
            let s = (k * bs) as usize;
            let f = run
                .clone()
                .map(move |r| {
                    r.and_then(|b| {
                        if s >= b.len() {
                            Err(Arc::new("short origin read".to_string()))
                        } else {
                            Ok(b.slice(s..(s + bs as usize).min(b.len())))
                        }
                    })
                })
                .boxed()
                .shared();
            inflight.insert(first + k, f);
        }
        inflight[&first].clone()
    }

    async fn block(self: &Arc<Self>, idx: u64) -> Result<Bytes, Arc<String>> {
        if let Some(b) = self.cache_get(idx) {
            self.counters.cache_hits.fetch_add(1, Ordering::Relaxed);
            return Ok(b);
        }
        self.counters.cache_misses.fetch_add(1, Ordering::Relaxed);
        self.fetch_run(idx, 1).await
    }

    /// Keep up to `window` blocks after `idx` (and not past `last`) cached or in
    /// flight. Refills only when less than half the window remains, so origin reads
    /// come in runs rather than one block at a time.
    fn ensure_ahead(self: &Arc<Self>, idx: u64, window: u64, last: u64) {
        if window == 0 {
            return;
        }
        let mut ahead = 0;
        while ahead < window && idx + 1 + ahead <= last && self.present(idx + 1 + ahead) {
            ahead += 1;
        }
        let first = idx + 1 + ahead;
        if ahead >= window.div_ceil(2) || first > last {
            return;
        }
        let count = (window - ahead).min(last - first + 1);
        self.counters.prefetches.fetch_add(1, Ordering::Relaxed);
        // The origin read is already spawned; nobody needs to wait for it here.
        drop(self.fetch_run(first, count));
    }

    fn stats(&self) -> ProxyStats {
        let c = &self.counters;
        let l = |a: &AtomicU64| a.load(Ordering::Relaxed);
        ProxyStats {
            requests: l(&c.requests),
            served_bytes: l(&c.served_bytes),
            origin_reads: l(&c.origin_reads),
            origin_bytes: l(&c.origin_bytes),
            cache_hits: l(&c.cache_hits),
            cache_misses: l(&c.cache_misses),
            coalesced: l(&c.coalesced),
            prefetches: l(&c.prefetches),
            request_log: self
                .log
                .lock()
                .unwrap()
                .iter()
                .map(LogEntry::snapshot)
                .collect(),
        }
    }
}

/// Result of parsing a `Range` header against an object of known size.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RangeSpec {
    Full,
    /// Inclusive byte range, already clamped to the object.
    Partial(u64, u64),
    Unsatisfiable,
}

/// Parse a single-range `Range: bytes=...` header (RFC 9110 §14.1.2). Multi-range
/// requests are served as their first range; ffmpeg never sends them.
pub fn parse_range(value: &str, size: u64) -> RangeSpec {
    let Some(spec) = value.trim().strip_prefix("bytes=") else {
        return RangeSpec::Full;
    };
    let first = spec.split(',').next().unwrap_or("").trim();
    let Some((a, b)) = first.split_once('-') else {
        return RangeSpec::Full;
    };
    let (a, b) = (a.trim(), b.trim());
    if size == 0 {
        return RangeSpec::Unsatisfiable;
    }
    if a.is_empty() {
        // Suffix: last N bytes.
        return match b.parse::<u64>() {
            Ok(0) | Err(_) => RangeSpec::Unsatisfiable,
            Ok(n) => RangeSpec::Partial(size.saturating_sub(n), size - 1),
        };
    }
    let Ok(start) = a.parse::<u64>() else {
        return RangeSpec::Full;
    };
    if start >= size {
        return RangeSpec::Unsatisfiable;
    }
    let end = if b.is_empty() {
        size - 1
    } else {
        match b.parse::<u64>() {
            Ok(e) if e >= start => e.min(size - 1),
            _ => return RangeSpec::Full,
        }
    };
    RangeSpec::Partial(start, end)
}

struct StreamState {
    pos: u64,
    /// Blocks this response has finished streaming; drives the read-ahead window.
    served: u64,
    cur: Option<(u64, Bytes)>,
}

fn body_stream(
    inner: Arc<Inner>,
    start: u64,
    end: u64,
    served_counter: Arc<AtomicU64>,
) -> impl futures::Stream<Item = Result<Bytes, std::io::Error>> + Send + 'static {
    let bs = inner.cfg.block_size;
    let chunk = inner.cfg.chunk_size.max(1) as usize;
    let last_idx = end / bs;
    let init = StreamState {
        pos: start,
        served: 0,
        cur: None,
    };
    futures::stream::unfold(init, move |mut st| {
        let inner = inner.clone();
        let served_counter = served_counter.clone();
        async move {
            if st.pos > end {
                return None;
            }
            let idx = st.pos / bs;
            let block = match &st.cur {
                Some((i, b)) if *i == idx => b.clone(),
                _ => {
                    inner.ensure_ahead(
                        idx,
                        st.served.min(inner.cfg.max_readahead_blocks),
                        last_idx,
                    );
                    match inner.block(idx).await {
                        Ok(b) => {
                            st.cur = Some((idx, b.clone()));
                            b
                        }
                        Err(e) => {
                            st.pos = end + 1;
                            return Some((Err(std::io::Error::other(e.to_string())), st));
                        }
                    }
                }
            };
            let block_start = idx * bs;
            let from = (st.pos - block_start) as usize;
            let limit = (block.len() as u64).min(end - block_start + 1) as usize;
            if from >= limit {
                st.pos = end + 1;
                let e = std::io::Error::other(format!("short origin read at block {idx}"));
                return Some((Err(e), st));
            }
            let to = limit.min(from + chunk);
            let piece = block.slice(from..to);
            inner
                .counters
                .served_bytes
                .fetch_add(piece.len() as u64, Ordering::Relaxed);
            served_counter.fetch_add(piece.len() as u64, Ordering::Relaxed);
            st.pos = block_start + to as u64;
            if to == block.len() {
                st.served += 1;
                st.cur = None;
            }
            Some((Ok(piece), st))
        }
    })
}

async fn serve_src(
    State(inner): State<Arc<Inner>>,
    method: axum::http::Method,
    headers: HeaderMap,
) -> Response {
    inner.counters.requests.fetch_add(1, Ordering::Relaxed);
    let size = inner.src.size;
    let range_hdr = headers
        .get(header::RANGE)
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    let spec = range_hdr
        .as_deref()
        .map(|r| parse_range(r, size))
        .unwrap_or(RangeSpec::Full);

    let (status, start, end) = match spec {
        RangeSpec::Full => (StatusCode::OK, 0, size.saturating_sub(1)),
        RangeSpec::Partial(s, e) => {
            // Bounded response: never commit to more than the window, so a request
            // the client abandons costs at most one window of origin reads.
            let w = inner.window_for(s);
            let e = if e - s + 1 > w {
                let bounded = s + w - 1;
                inner.remember_window(bounded + 1, w);
                bounded
            } else {
                e
            };
            (StatusCode::PARTIAL_CONTENT, s, e)
        }
        RangeSpec::Unsatisfiable => {
            inner.log.lock().unwrap().push(LogEntry {
                method: method.to_string(),
                range: range_hdr,
                status: 416,
                start: 0,
                end_inclusive: 0,
                served: Arc::new(AtomicU64::new(0)),
            });
            return (
                StatusCode::RANGE_NOT_SATISFIABLE,
                [(header::CONTENT_RANGE, format!("bytes */{size}"))],
            )
                .into_response();
        }
    };
    let served = Arc::new(AtomicU64::new(0));
    inner.log.lock().unwrap().push(LogEntry {
        method: method.to_string(),
        range: range_hdr,
        status: status.as_u16(),
        start,
        end_inclusive: end,
        served: served.clone(),
    });

    let len = if size == 0 { 0 } else { end - start + 1 };
    let mut builder = Response::builder()
        .status(status)
        .header(header::ACCEPT_RANGES, "bytes")
        .header(header::CONTENT_TYPE, "application/octet-stream")
        .header(header::CONTENT_LENGTH, len);
    if status == StatusCode::PARTIAL_CONTENT {
        builder = builder.header(header::CONTENT_RANGE, format!("bytes {start}-{end}/{size}"));
    }
    if let Some(etag) = &inner.src.etag
        && let Ok(v) = HeaderValue::from_str(etag)
    {
        builder = builder.header(header::ETAG, v);
    }
    let body = if method == axum::http::Method::HEAD || len == 0 {
        Body::empty()
    } else {
        Body::from_stream(body_stream(inner.clone(), start, end, served))
    };
    builder.body(body).unwrap()
}

async fn serve_stats(State(inner): State<Arc<Inner>>) -> impl IntoResponse {
    axum::Json(
        serde_json::json!({ "source": inner.src, "config": inner.cfg, "stats": inner.stats() }),
    )
}

/// A running proxy. Dropping it does not stop the server; call [`RangeProxy::shutdown`].
pub struct RangeProxy {
    addr: SocketAddr,
    inner: Arc<Inner>,
    shutdown: tokio::sync::oneshot::Sender<()>,
    task: tokio::task::JoinHandle<()>,
}

impl RangeProxy {
    /// Stat the source and start serving it on `127.0.0.1:<port>` (`port` 0 = any).
    pub async fn start(
        conn: Arc<Connection>,
        path: &str,
        cfg: ProxyConfig,
        port: u16,
    ) -> anyhow::Result<Self> {
        let meta = conn.stat(path).await?;
        let src = SourceInfo {
            path: path.to_string(),
            size: meta.content_length(),
            etag: meta.etag().map(str::to_string),
            last_modified: meta.last_modified().map(|t| t.to_string()),
        };
        let inner = Arc::new(Inner {
            conn,
            src,
            cfg,
            cache: Mutex::new(Lru {
                map: HashMap::new(),
                bytes: 0,
                tick: 0,
            }),
            inflight: Mutex::new(HashMap::new()),
            counters: Counters::default(),
            log: Mutex::new(vec![]),
            windows: Mutex::new(HashMap::new()),
        });
        let app = Router::new()
            .route("/src", get(serve_src).head(serve_src))
            .route("/_stats", get(serve_stats))
            .with_state(inner.clone());
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", port)).await?;
        let addr = listener.local_addr()?;
        let send_buffer = inner.cfg.send_buffer as usize;
        let http_buf = (inner.cfg.http_buffer as usize).max(8192);
        let (tx, mut rx) = tokio::sync::oneshot::channel::<()>();
        // hyper is driven directly (not via axum::serve) so its per-connection write
        // buffer can be capped: the ~400 KB default is pure waste for every request
        // ffmpeg abandons (E4 finding).
        let task = tokio::spawn(async move {
            loop {
                let (tcp, _) = tokio::select! {
                    _ = &mut rx => break,
                    r = listener.accept() => match r {
                        Ok(v) => v,
                        Err(_) => continue,
                    },
                };
                let _ = tcp.set_nodelay(true);
                if send_buffer > 0 {
                    let _ = socket2::SockRef::from(&tcp).set_send_buffer_size(send_buffer);
                }
                let svc = hyper_util::service::TowerToHyperService::new(app.clone());
                tokio::spawn(async move {
                    let _ = hyper::server::conn::http1::Builder::new()
                        .max_buf_size(http_buf)
                        .writev(false)
                        .serve_connection(hyper_util::rt::TokioIo::new(tcp), svc)
                        .await;
                });
            }
        });
        tracing::debug!(%addr, size = inner.src.size, "range proxy up");
        Ok(RangeProxy {
            addr,
            inner,
            shutdown: tx,
            task,
        })
    }

    pub fn url(&self) -> String {
        format!("http://{}/src", self.addr)
    }

    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    pub fn source(&self) -> &SourceInfo {
        &self.inner.src
    }

    pub fn stats(&self) -> ProxyStats {
        self.inner.stats()
    }

    pub async fn shutdown(self) {
        let _ = self.shutdown.send(());
        // Streaming responses may hold the server open; don't wait forever.
        let _ = tokio::time::timeout(std::time::Duration::from_secs(2), self.task).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn range_parsing() {
        use RangeSpec::*;
        assert_eq!(parse_range("bytes=0-99", 1000), Partial(0, 99));
        assert_eq!(parse_range("bytes=900-", 1000), Partial(900, 999));
        assert_eq!(parse_range("bytes=900-5000", 1000), Partial(900, 999));
        assert_eq!(parse_range("bytes=-100", 1000), Partial(900, 999));
        assert_eq!(parse_range("bytes=-5000", 1000), Partial(0, 999));
        assert_eq!(parse_range("bytes=1000-", 1000), Unsatisfiable);
        assert_eq!(parse_range("bytes=-0", 1000), Unsatisfiable);
        assert_eq!(parse_range("bytes=5-2", 1000), Full);
        assert_eq!(parse_range("items=0-1", 1000), Full);
        assert_eq!(parse_range("bytes=0-1, 5-6", 1000), Partial(0, 1));
    }

    async fn proxy_with(data: Vec<u8>, cfg: ProxyConfig) -> RangeProxy {
        let conn = Arc::new(Connection::memory("t"));
        conn.write("src.bin", Bytes::from(data)).await.unwrap();
        RangeProxy::start(conn, "src.bin", cfg, 0).await.unwrap()
    }

    fn pattern(n: usize) -> Vec<u8> {
        (0..n).map(|i| (i % 251) as u8).collect()
    }

    #[tokio::test]
    async fn serves_ranges_exactly_and_counts_origin_bytes() {
        let data = pattern(10_000);
        let cfg = ProxyConfig {
            block_size: 1024,
            max_readahead_blocks: 0,
            cache_capacity: 1 << 20,
            ..Default::default()
        };
        let p = proxy_with(data.clone(), cfg).await;
        let client = reqwest::Client::new();

        let r = client
            .get(p.url())
            .header("Range", "bytes=1000-2999")
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 206);
        assert_eq!(r.headers()["content-range"], "bytes 1000-2999/10000");
        assert_eq!(&r.bytes().await.unwrap()[..], &data[1000..3000]);

        // Suffix read crossing a partial final block.
        let r = client
            .get(p.url())
            .header("Range", "bytes=-100")
            .send()
            .await
            .unwrap();
        assert_eq!(&r.bytes().await.unwrap()[..], &data[9900..]);

        let r = client
            .get(p.url())
            .header("Range", "bytes=10000-")
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 416);

        let r = client.head(p.url()).send().await.unwrap();
        assert_eq!(r.headers()["content-length"], "10000");
        assert_eq!(r.headers()["accept-ranges"], "bytes");

        let s = p.stats();
        // Blocks 0..=2 for the first read (1000..2999), block 9 for the suffix.
        assert_eq!(s.origin_reads, 4, "{s:?}");
        assert_eq!(s.origin_bytes, 3 * 1024 + (10_000 - 9 * 1024), "{s:?}");
        p.shutdown().await;
    }

    #[tokio::test]
    async fn full_get_and_cache_reuse() {
        let data = pattern(50_000);
        let cfg = ProxyConfig {
            block_size: 4096,
            max_readahead_blocks: 4,
            cache_capacity: 1 << 20,
            chunk_size: 1000,
            ..Default::default()
        };
        let p = proxy_with(data.clone(), cfg).await;
        let client = reqwest::Client::new();
        let body = client
            .get(p.url())
            .send()
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        assert_eq!(&body[..], &data[..]);
        let first = p.stats().origin_bytes;
        assert_eq!(first, 50_000);
        // Second full read is served from D1.
        let body = client
            .get(p.url())
            .send()
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        assert_eq!(&body[..], &data[..]);
        assert_eq!(p.stats().origin_bytes, first);
        p.shutdown().await;
    }

    #[tokio::test]
    async fn concurrent_requests_coalesce() {
        let data = pattern(64 * 1024);
        let cfg = ProxyConfig {
            block_size: 64 * 1024,
            max_readahead_blocks: 0,
            cache_capacity: 1 << 20,
            ..Default::default()
        };
        let p = proxy_with(data, cfg).await;
        let client = reqwest::Client::new();
        let futs = (0..16).map(|_| {
            let c = client.clone();
            let u = p.url();
            async move {
                c.get(u)
                    .header("Range", "bytes=0-99")
                    .send()
                    .await
                    .unwrap()
                    .bytes()
                    .await
                    .unwrap()
            }
        });
        futures::future::join_all(futs).await;
        // One block, so at most one origin read no matter how requests interleave.
        assert_eq!(p.stats().origin_reads, 1, "{:?}", p.stats());
        p.shutdown().await;
    }

    #[tokio::test]
    async fn sequential_read_coalesces_readahead_into_runs() {
        let data = pattern(64 * 1024);
        let cfg = ProxyConfig {
            block_size: 1024,
            max_readahead_blocks: 8,
            chunk_size: 256,
            ..Default::default()
        };
        let p = proxy_with(data.clone(), cfg).await;
        let body = reqwest::get(p.url()).await.unwrap().bytes().await.unwrap();
        assert_eq!(&body[..], &data[..]);
        let s = p.stats();
        assert_eq!(s.origin_bytes, 64 * 1024, "{s:?}");
        // 64 blocks fetched in multi-block runs, far fewer than 64 origin reads.
        assert!(s.origin_reads < 25, "{s:?}");
        p.shutdown().await;
    }

    #[tokio::test]
    async fn open_ended_requests_get_bounded_growing_windows() {
        let data = pattern(1 << 20);
        let cfg = ProxyConfig {
            block_size: 16 << 10,
            window_initial: 64 << 10,
            window_max: 256 << 10,
            ..Default::default()
        };
        let p = proxy_with(data.clone(), cfg).await;
        let client = reqwest::Client::new();
        let mut pos = 0u64;
        let mut windows = vec![];
        while pos < data.len() as u64 {
            let r = client
                .get(p.url())
                .header("Range", format!("bytes={pos}-"))
                .send()
                .await
                .unwrap();
            assert_eq!(r.status(), 206);
            let body = r.bytes().await.unwrap();
            assert_eq!(&body[..], &data[pos as usize..pos as usize + body.len()]);
            windows.push(body.len() as u64 >> 10);
            pos += body.len() as u64;
        }
        // 64, 128, 256, 256, 256, then the 64 KiB remainder of the 1 MiB object.
        assert_eq!(windows, vec![64, 128, 256, 256, 256, 64]);
        // A non-continuing request starts again at the initial window.
        let r = client
            .get(p.url())
            .header("Range", "bytes=1000-")
            .send()
            .await
            .unwrap();
        assert_eq!(
            r.headers()["content-range"],
            format!("bytes 1000-{}/{}", 1000 + (64 << 10) - 1, 1 << 20)
        );
        p.shutdown().await;
    }

    #[tokio::test]
    async fn cache_evicts_to_capacity() {
        let data = pattern(100 * 1024);
        let cfg = ProxyConfig {
            block_size: 10 * 1024,
            max_readahead_blocks: 0,
            cache_capacity: 30 * 1024,
            ..Default::default()
        };
        let p = proxy_with(data, cfg).await;
        let client = reqwest::Client::new();
        client
            .get(p.url())
            .send()
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        assert!(p.inner.cache.lock().unwrap().bytes <= 30 * 1024);
        p.shutdown().await;
    }
}
