//! Regional shield core (spec: "Delivery plane → Regional shield"; Phase 0 E5).
//!
//! - **Slice cache:** objects cached as fixed-size slices (1 MiB by default), keyed by
//!   (object path, slice index), LRU by bytes. A byte-range request is served from the
//!   slices it covers, so Tier B/C byte-addressed chunk files hit slices directly.
//! - **Single-flight:** concurrent misses for the same slice share one origin read.
//! - **Prefetch:** on a segment's first miss, the next `prefetch_segments` segments of
//!   the same rung are fetched in the background.
//! - **Origin protection:** at most `origin_concurrency` origin reads in flight; the
//!   rest queue (wait time is counted). Serving stale content when a budget runs out is
//!   Phase 1.
//!
//! Spike limits: RAM tier only (no NVMe tier); one node (no consistent hashing).

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use bytes::{Bytes, BytesMut};
use futures::future::{BoxFuture, FutureExt, Shared};
use serde::Serialize;
use tessera_rangeproxy::{RangeSpec, parse_range};
use tokio::sync::Semaphore;

#[derive(Debug, Clone, Serialize)]
pub struct ShieldConfig {
    /// Origin base URL; a request for `/p` is fetched from `{origin}/p`.
    pub origin: String,
    pub slice_size: u64,
    pub cache_bytes: u64,
    pub origin_concurrency: usize,
    pub prefetch_segments: u32,
}

#[derive(Debug, Clone)]
struct Slice {
    data: Bytes,
    /// Full object size, learned from Content-Range.
    total: u64,
}

type SliceKey = (Arc<str>, u64);
type SliceFut = Shared<BoxFuture<'static, Result<Slice, Arc<FetchError>>>>;

#[derive(Debug, Clone, thiserror::Error)]
pub enum FetchError {
    #[error("origin says not found")]
    NotFound,
    #[error("range not satisfiable")]
    Unsatisfiable,
    #[error("origin error: {0}")]
    Origin(String),
}

impl FetchError {
    pub fn status(&self) -> u16 {
        match self {
            FetchError::NotFound => 404,
            FetchError::Unsatisfiable => 416,
            FetchError::Origin(_) => 502,
        }
    }
}

#[derive(Default)]
struct Lru {
    map: HashMap<SliceKey, (Slice, u64)>,
    order: BTreeMap<u64, SliceKey>,
    bytes: u64,
    tick: u64,
}

#[derive(Debug, Default)]
struct Counters {
    requests: AtomicU64,
    /// Requests served entirely from cache, without waiting on any fetch.
    request_hits: AtomicU64,
    slice_hits: AtomicU64,
    slice_misses: AtomicU64,
    /// Misses that joined an in-flight fetch instead of starting one.
    coalesced: AtomicU64,
    origin_requests: AtomicU64,
    origin_bytes: AtomicU64,
    origin_wait_us: AtomicU64,
    prefetches: AtomicU64,
    evictions: AtomicU64,
    errors: AtomicU64,
}

#[derive(Debug, Clone, Serialize)]
pub struct ShieldStats {
    pub requests: u64,
    pub request_hits: u64,
    pub slice_hits: u64,
    pub slice_misses: u64,
    pub coalesced: u64,
    pub origin_requests: u64,
    pub origin_bytes: u64,
    pub origin_wait_ms_total: u64,
    pub prefetches: u64,
    pub evictions: u64,
    pub errors: u64,
    pub cached_bytes: u64,
    pub cached_slices: usize,
}

pub struct Shield {
    pub cfg: ShieldConfig,
    http: reqwest::Client,
    cache: Mutex<Lru>,
    inflight: Mutex<HashMap<SliceKey, SliceFut>>,
    origin_sem: Semaphore,
    c: Counters,
}

/// A response the shield computed for a client request.
pub struct ShieldResponse {
    pub status: u16,
    pub content_range: Option<String>,
    pub body: Bytes,
    pub hit: bool,
}

impl Shield {
    pub fn new(cfg: ShieldConfig) -> Arc<Self> {
        Arc::new(Shield {
            http: reqwest::Client::builder()
                .pool_max_idle_per_host(256)
                .build()
                .expect("http client"),
            origin_sem: Semaphore::new(cfg.origin_concurrency.max(1)),
            cfg,
            cache: Mutex::new(Lru::default()),
            inflight: Mutex::new(HashMap::new()),
            c: Counters::default(),
        })
    }

    pub fn stats(&self) -> ShieldStats {
        let l = |a: &AtomicU64| a.load(Ordering::Relaxed);
        let cache = self.cache.lock().unwrap();
        ShieldStats {
            requests: l(&self.c.requests),
            request_hits: l(&self.c.request_hits),
            slice_hits: l(&self.c.slice_hits),
            slice_misses: l(&self.c.slice_misses),
            coalesced: l(&self.c.coalesced),
            origin_requests: l(&self.c.origin_requests),
            origin_bytes: l(&self.c.origin_bytes),
            origin_wait_ms_total: l(&self.c.origin_wait_us) / 1000,
            prefetches: l(&self.c.prefetches),
            evictions: l(&self.c.evictions),
            errors: l(&self.c.errors),
            cached_bytes: cache.bytes,
            cached_slices: cache.map.len(),
        }
    }

    fn cache_get(&self, key: &SliceKey) -> Option<Slice> {
        let mut lru = self.cache.lock().unwrap();
        lru.tick += 1;
        let tick = lru.tick;
        let (slice, old_tick) = {
            let e = lru.map.get_mut(key)?;
            let old = e.1;
            e.1 = tick;
            (e.0.clone(), old)
        };
        lru.order.remove(&old_tick);
        lru.order.insert(tick, key.clone());
        Some(slice)
    }

    fn cache_put(&self, key: SliceKey, slice: Slice) {
        let mut lru = self.cache.lock().unwrap();
        lru.tick += 1;
        let tick = lru.tick;
        lru.bytes += slice.data.len() as u64;
        if let Some((old, old_tick)) = lru.map.insert(key.clone(), (slice, tick)) {
            lru.bytes -= old.data.len() as u64;
            lru.order.remove(&old_tick);
        }
        lru.order.insert(tick, key);
        while lru.bytes > self.cfg.cache_bytes && lru.map.len() > 1 {
            let Some((&t, _)) = lru.order.iter().next() else {
                break;
            };
            let k = lru.order.remove(&t).unwrap();
            if let Some((old, _)) = lru.map.remove(&k) {
                lru.bytes -= old.data.len() as u64;
                self.c.evictions.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    /// Cached slice, or a (possibly shared) fetch of it. Bool: served from cache.
    async fn slice(
        self: &Arc<Self>,
        path: &Arc<str>,
        idx: u64,
    ) -> Result<(Slice, bool), Arc<FetchError>> {
        let key: SliceKey = (path.clone(), idx);
        if let Some(s) = self.cache_get(&key) {
            self.c.slice_hits.fetch_add(1, Ordering::Relaxed);
            return Ok((s, true));
        }
        self.c.slice_misses.fetch_add(1, Ordering::Relaxed);
        Ok((self.fetch(key).await?, false))
    }

    fn fetch(self: &Arc<Self>, key: SliceKey) -> SliceFut {
        let mut inflight = self.inflight.lock().unwrap();
        if let Some(f) = inflight.get(&key) {
            self.c.coalesced.fetch_add(1, Ordering::Relaxed);
            return f.clone();
        }
        if let Some(s) = self.cache_get(&key) {
            return futures::future::ready(Ok(s)).boxed().shared();
        }
        let this = self.clone();
        let k = key.clone();
        let handle = tokio::spawn(async move {
            let t = Instant::now();
            let permit = this.origin_sem.acquire().await;
            this.c
                .origin_wait_us
                .fetch_add(t.elapsed().as_micros() as u64, Ordering::Relaxed);
            let r = this.fetch_origin(&k).await;
            drop(permit);
            if let Ok(s) = &r {
                this.cache_put(k.clone(), s.clone());
            }
            this.inflight.lock().unwrap().remove(&k);
            r.map_err(Arc::new)
        });
        let fut: SliceFut = async move {
            handle
                .await
                .unwrap_or_else(|e| Err(Arc::new(FetchError::Origin(format!("task: {e}")))))
        }
        .boxed()
        .shared();
        inflight.insert(key, fut.clone());
        fut
    }

    async fn fetch_origin(&self, key: &SliceKey) -> Result<Slice, FetchError> {
        let (path, idx) = key;
        let start = idx * self.cfg.slice_size;
        let end = start + self.cfg.slice_size - 1;
        self.c.origin_requests.fetch_add(1, Ordering::Relaxed);
        let resp = self
            .http
            .get(format!("{}{}", self.cfg.origin, path))
            .header("Range", format!("bytes={start}-{end}"))
            .send()
            .await
            .map_err(|e| FetchError::Origin(e.to_string()))?;
        let status = resp.status().as_u16();
        if status == 404 {
            return Err(FetchError::NotFound);
        }
        if status == 416 {
            return Err(FetchError::Unsatisfiable);
        }
        if !(200..300).contains(&status) {
            return Err(FetchError::Origin(format!("HTTP {status}")));
        }
        let total = resp
            .headers()
            .get("content-range")
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.rsplit('/').next())
            .and_then(|n| n.parse::<u64>().ok());
        let mut data = resp
            .bytes()
            .await
            .map_err(|e| FetchError::Origin(e.to_string()))?;
        // A 200 (origin ignored Range) carries the whole object: keep this slice only.
        let total = match total {
            Some(t) => t,
            None => {
                let t = data.len() as u64;
                let s = (start as usize).min(data.len());
                let e = ((end + 1) as usize).min(data.len());
                data = data.slice(s..e);
                t
            }
        };
        self.c
            .origin_bytes
            .fetch_add(data.len() as u64, Ordering::Relaxed);
        Ok(Slice { data, total })
    }

    /// Serve `path` with an optional `Range` header value.
    pub async fn serve(
        self: &Arc<Self>,
        path: &str,
        range: Option<&str>,
    ) -> Result<ShieldResponse, FetchError> {
        self.c.requests.fetch_add(1, Ordering::Relaxed);
        let path: Arc<str> = Arc::from(path);
        let r = self.serve_inner(&path, range).await;
        if r.is_err() {
            self.c.errors.fetch_add(1, Ordering::Relaxed);
        }
        r
    }

    async fn serve_inner(
        self: &Arc<Self>,
        path: &Arc<str>,
        range: Option<&str>,
    ) -> Result<ShieldResponse, FetchError> {
        // Slice 0 also tells us the object size.
        let (first, first_hit) = self.slice(path, 0).await.map_err(|e| (*e).clone())?;
        let total = first.total;
        if !first_hit {
            self.prefetch_next(path);
        }
        let (status, a, b) = match range.map(|r| parse_range(r, total)) {
            None | Some(RangeSpec::Full) => (200, 0, total.saturating_sub(1)),
            Some(RangeSpec::Partial(a, b)) => (206, a, b),
            Some(RangeSpec::Unsatisfiable) => return Err(FetchError::Unsatisfiable),
        };
        let ss = self.cfg.slice_size;
        let (k0, k1) = (a / ss, b / ss);
        let mut all_hit = first_hit;
        let mut body = BytesMut::with_capacity((b - a + 1) as usize);
        let rest = futures::future::join_all((k0..=k1).map(|k| {
            let first = first.clone();
            async move {
                if k == 0 {
                    Ok((first, first_hit))
                } else {
                    self.slice(path, k).await
                }
            }
        }))
        .await;
        for (i, r) in rest.into_iter().enumerate() {
            let (s, hit) = r.map_err(|e| (*e).clone())?;
            all_hit &= hit;
            let k = k0 + i as u64;
            let base = k * ss;
            let from = (a.max(base) - base) as usize;
            let to = ((b + 1).min(base + s.data.len() as u64) - base) as usize;
            if from < to {
                body.extend_from_slice(&s.data[from..to]);
            }
        }
        if all_hit {
            self.c.request_hits.fetch_add(1, Ordering::Relaxed);
        }
        Ok(ShieldResponse {
            status,
            content_range: (status == 206).then(|| format!("bytes {a}-{b}/{total}")),
            body: body.freeze(),
            hit: all_hit,
        })
    }

    /// `.../seg_00012.m4s` → fetch slice 0 of `seg_00013`, `seg_00014`, ...
    fn prefetch_next(self: &Arc<Self>, path: &Arc<str>) {
        let n = self.cfg.prefetch_segments;
        if n == 0 {
            return;
        }
        let Some((prefix, num, suffix)) = split_segment_number(path) else {
            return;
        };
        for i in 1..=n as u64 {
            let next: Arc<str> = Arc::from(format!(
                "{prefix}{:0width$}{suffix}",
                num + i,
                width = path_digits(path)
            ));
            let key = (next, 0);
            if self.cache.lock().unwrap().map.contains_key(&key)
                || self.inflight.lock().unwrap().contains_key(&key)
            {
                continue;
            }
            self.c.prefetches.fetch_add(1, Ordering::Relaxed);
            drop(self.fetch(key));
        }
    }
}

/// Split ".../seg_00012.m4s" into (".../seg_", 12, ".m4s").
pub fn split_segment_number(path: &str) -> Option<(&str, u64, &str)> {
    let at = path.rfind("seg_")? + 4;
    let digits = path[at..]
        .chars()
        .take_while(|c| c.is_ascii_digit())
        .count();
    if digits == 0 {
        return None;
    }
    let num = path[at..at + digits].parse().ok()?;
    Some((&path[..at], num, &path[at + digits..]))
}

fn path_digits(path: &str) -> usize {
    path.rfind("seg_")
        .map(|at| {
            path[at + 4..]
                .chars()
                .take_while(|c| c.is_ascii_digit())
                .count()
        })
        .unwrap_or(5)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn segment_number_parsing() {
        assert_eq!(
            split_segment_number("/t/a1/720p/seg_00012.m4s"),
            Some(("/t/a1/720p/seg_", 12, ".m4s"))
        );
        assert_eq!(split_segment_number("/t/a1/720p/init.mp4"), None);
        assert_eq!(path_digits("/x/seg_00012.m4s"), 5);
    }
}
