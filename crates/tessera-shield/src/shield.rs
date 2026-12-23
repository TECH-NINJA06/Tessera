//! The shield's serving core: slices, single-flight, prefetch, origin budget, freshness and serve-stale, and a
//! circuit breaker so a failing origin is not hammered.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use futures::future::{BoxFuture, FutureExt, Shared};
use serde::Serialize;
use tessera_rangeproxy::{RangeSpec, parse_range};
use tokio::sync::Semaphore;

use crate::budget::Budget;
use crate::cache::{Slice, SliceCache, SliceKey};
use crate::origin::{Cause, FetchError, Origin};

#[derive(Debug, Clone)]
pub struct ShieldConfig {
    pub slice_size: u64,
    pub ram_bytes: u64,
    /// Disk (NVMe) tier: directory and capacity.
    pub disk: Option<(PathBuf, u64)>,
    pub origin_concurrency: usize,
    pub prefetch_segments: u32,
    /// Playlists and manifests are fresh this long, then revalidated.
    pub mutable_ttl: Duration,
    /// ...and may be served this long past their TTL when the origin can't answer.
    pub max_stale: Duration,
    /// Origin request budget: (requests per second, burst). `None`: unlimited.
    pub origin_budget: Option<(f64, f64)>,
    /// How long a viewer request may wait for budget before getting 503.
    pub budget_wait: Duration,
}

impl Default for ShieldConfig {
    fn default() -> Self {
        ShieldConfig {
            slice_size: 1 << 20,
            ram_bytes: 2 << 30,
            disk: None,
            origin_concurrency: 64,
            prefetch_segments: 2,
            mutable_ttl: Duration::from_secs(2),
            max_stale: Duration::from_secs(24 * 3600),
            origin_budget: None,
            budget_wait: Duration::from_secs(2),
        }
    }
}

/// Objects that change in place (new tessera.json generations rewrite them).
pub fn is_mutable(path: &str) -> bool {
    [".m3u8", ".mpd", ".json"].iter().any(|e| path.ends_with(e))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum CacheStatus {
    Hit,
    Miss,
    Stale,
}

impl CacheStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            CacheStatus::Hit => "HIT",
            CacheStatus::Miss => "MISS",
            CacheStatus::Stale => "STALE",
        }
    }
}

pub struct ShieldResponse {
    pub status: u16,
    pub content_range: Option<String>,
    pub body: Bytes,
    pub cache: CacheStatus,
}

#[derive(Debug, Default)]
struct Counters {
    requests: AtomicU64,
    request_hits: AtomicU64,
    stale_served: AtomicU64,
    coalesced: AtomicU64,
    origin_requests: AtomicU64,
    origin_bytes: AtomicU64,
    origin_errors: AtomicU64,
    origin_wait_us: AtomicU64,
    budget_exhausted: AtomicU64,
    circuit_rejections: AtomicU64,
    prefetches: AtomicU64,
    prefetch_dropped: AtomicU64,
    errors: AtomicU64,
    failed_origin: AtomicU64,
    failed_tessera: AtomicU64,
}

#[derive(Debug, Clone, Serialize)]
pub struct ShieldStats {
    pub requests: u64,
    pub request_hits: u64,
    pub stale_served: u64,
    pub coalesced: u64,
    pub origin_requests: u64,
    pub origin_bytes: u64,
    pub origin_errors: u64,
    pub origin_wait_ms_total: u64,
    pub budget_exhausted: u64,
    pub circuit_rejections: u64,
    pub prefetches: u64,
    pub prefetch_dropped: u64,
    pub errors: u64,
    /// Requests failed because the customer's origin failed (origin error, circuit
    /// open): excluded from the segment delivery SLO (Phase 3 week 35).
    pub failed_origin: u64,
    /// Requests failed by the shield itself (origin budget spent).
    pub failed_tessera: u64,
    pub ram_hits: u64,
    pub disk_hits: u64,
    pub slice_misses: u64,
    pub ram_evictions: u64,
    pub disk_writes: u64,
    pub cached_ram_bytes: u64,
    pub cached_ram_slices: usize,
    pub cached_disk_bytes: u64,
    pub cached_disk_slices: usize,
}

type SliceFut = Shared<BoxFuture<'static, Result<Slice, Arc<FetchError>>>>;

/// Decides where a prefetch runs: `true` = prefetch here; `false` = the router sent it
/// to the node that owns the object (so a cluster fetches each slice once, on its owner).
pub type PrefetchRouter = Arc<dyn Fn(&str) -> bool + Send + Sync>;

/// After this many consecutive origin failures the circuit opens for `OPEN_FOR`:
/// requests fail fast (or are served stale) instead of piling onto the origin.
const TRIP_AFTER: u64 = 5;
const OPEN_FOR: Duration = Duration::from_secs(1);

pub struct Shield {
    pub cfg: ShieldConfig,
    origin: Arc<dyn Origin>,
    pub cache: Arc<SliceCache>,
    inflight: Mutex<HashMap<SliceKey, SliceFut>>,
    origin_sem: Semaphore,
    budget: Option<Budget>,
    consecutive_failures: AtomicU64,
    open_until: Mutex<Option<Instant>>,
    prefetch_router: OnceLock<PrefetchRouter>,
    c: Counters,
}

impl Shield {
    pub fn new(cfg: ShieldConfig, origin: Arc<dyn Origin>) -> std::io::Result<Arc<Self>> {
        Ok(Arc::new(Shield {
            cache: SliceCache::new(cfg.ram_bytes, cfg.disk.clone())?,
            origin_sem: Semaphore::new(cfg.origin_concurrency.max(1)),
            budget: cfg.origin_budget.map(|(r, b)| Budget::new(r, b)),
            origin,
            cfg,
            inflight: Mutex::new(HashMap::new()),
            consecutive_failures: AtomicU64::new(0),
            open_until: Mutex::new(None),
            prefetch_router: OnceLock::new(),
            c: Counters::default(),
        }))
    }

    /// Forget a tenant's D2 copy: every cached slice under `/t/<tenant>/` and what the
    /// origin keeps for it (week 33: deletion on request). Returns the slices dropped.
    pub fn purge_tenant(&self, tenant: uuid::Uuid) -> usize {
        self.origin.forget_tenant(tenant);
        self.cache.purge_prefix(&format!("/t/{tenant}/"))
    }

    pub fn stats(&self) -> ShieldStats {
        let l = |a: &AtomicU64| a.load(Ordering::Relaxed);
        let cc = &self.cache.counters;
        let (rb, rs) = self.cache.ram_usage();
        let (db, ds) = self.cache.disk_usage();
        ShieldStats {
            requests: l(&self.c.requests),
            request_hits: l(&self.c.request_hits),
            stale_served: l(&self.c.stale_served),
            coalesced: l(&self.c.coalesced),
            origin_requests: l(&self.c.origin_requests),
            origin_bytes: l(&self.c.origin_bytes),
            origin_errors: l(&self.c.origin_errors),
            origin_wait_ms_total: l(&self.c.origin_wait_us) / 1000,
            budget_exhausted: l(&self.c.budget_exhausted),
            circuit_rejections: l(&self.c.circuit_rejections),
            prefetches: l(&self.c.prefetches),
            prefetch_dropped: l(&self.c.prefetch_dropped),
            errors: l(&self.c.errors),
            failed_origin: l(&self.c.failed_origin),
            failed_tessera: l(&self.c.failed_tessera),
            ram_hits: l(&cc.ram_hits),
            disk_hits: l(&cc.disk_hits),
            slice_misses: l(&cc.misses),
            ram_evictions: l(&cc.ram_evictions),
            disk_writes: l(&cc.disk_writes),
            cached_ram_bytes: rb,
            cached_ram_slices: rs,
            cached_disk_bytes: db,
            cached_disk_slices: ds,
        }
    }

    /// Phase 5 live: an object written by a live worker, cached as if just fetched (fresh playlists, DVR window).
    pub fn push(&self, path: &str, data: Bytes) {
        let path: Arc<str> = Arc::from(path);
        let total = data.len() as u64;
        let ss = self.cfg.slice_size.max(1);
        let slices = total.div_ceil(ss).max(1);
        for idx in 0..slices {
            let (a, b) = ((idx * ss) as usize, ((idx + 1) * ss).min(total) as usize);
            self.cache.put((path.clone(), idx), Slice { data: data.slice(a..b), total, fetched_at: Instant::now() });
        }
    }

    /// Install the cluster's prefetch router (once; later calls are ignored).
    pub fn set_prefetch_router(&self, r: PrefetchRouter) {
        let _ = self.prefetch_router.set(r);
    }

    /// Read-ahead of slice 0 of `path` into this node's cache, if not cached or in
    /// flight. Takes an origin token only if one is free (viewers come first).
    pub fn prefetch(self: &Arc<Self>, path: &str) {
        let key: SliceKey = (Arc::from(path), 0);
        if is_mutable(path) || self.cache.peek(&key).is_some() || self.inflight.lock().unwrap().contains_key(&key) {
            return;
        }
        self.c.prefetches.fetch_add(1, Ordering::Relaxed);
        drop(self.fetch(key, true, false));
    }

    /// Closed: `None`. Open: `Some(t)` with `t` in the future.
    fn circuit_open(&self) -> bool {
        let mut open = self.open_until.lock().unwrap();
        match *open {
            Some(t) if Instant::now() < t => true,
            Some(_) => {
                *open = Some(Instant::now() + OPEN_FOR);
                false
            }
            None => false,
        }
    }

    fn record(&self, ok: bool) {
        if ok {
            if self.consecutive_failures.swap(0, Ordering::Relaxed) > 0 {
                *self.open_until.lock().unwrap() = None;
            }
        } else if self.consecutive_failures.fetch_add(1, Ordering::Relaxed) + 1 >= TRIP_AFTER {
            // Only a success clears the count, so a failed probe re-opens at once.
            *self.open_until.lock().unwrap() = Some(Instant::now() + OPEN_FOR);
        }
    }

    /// A slice: cached (fresh), refetched, or stale when the origin can't answer.
    async fn slice(self: &Arc<Self>, path: &Arc<str>, idx: u64) -> Result<(Slice, CacheStatus), Arc<FetchError>> {
        let key: SliceKey = (path.clone(), idx);
        let mutable = is_mutable(path);
        let cached = self.cache.get(&key).await;
        if let Some(s) = &cached
            && (!mutable || s.fetched_at.elapsed() < self.cfg.mutable_ttl)
        {
            return Ok((s.clone(), CacheStatus::Hit));
        }
        match self.fetch(key, false, mutable).await {
            Ok(s) => Ok((s, CacheStatus::Miss)),
            Err(e) => match cached {
                // Serve stale rather than fail (spec: "serve-stale on budget exhaustion").
                Some(s) if s.fetched_at.elapsed() < self.cfg.mutable_ttl + self.cfg.max_stale => {
                    self.c.stale_served.fetch_add(1, Ordering::Relaxed);
                    Ok((s, CacheStatus::Stale))
                }
                _ => Err(e),
            },
        }
    }

    fn fetch(self: &Arc<Self>, key: SliceKey, prefetch: bool, mutable: bool) -> SliceFut {
        let mut inflight = self.inflight.lock().unwrap();
        if let Some(f) = inflight.get(&key) {
            self.c.coalesced.fetch_add(1, Ordering::Relaxed);
            return f.clone();
        }
        if !mutable && let Some(s) = self.cache.peek(&key) {
            return futures::future::ready(Ok(s)).boxed().shared();
        }
        let this = self.clone();
        let k = key.clone();
        let handle = tokio::spawn(async move {
            let r = this.fetch_origin(&k, prefetch, mutable).await;
            if let Ok(s) = &r {
                this.cache.put(k.clone(), s.clone());
            }
            this.inflight.lock().unwrap().remove(&k);
            r.map_err(Arc::new)
        });
        let fut: SliceFut = async move {
            handle
                .await
                .unwrap_or_else(|e| Err(Arc::new(FetchError::Internal(format!("task: {e}")))))
        }
        .boxed()
        .shared();
        inflight.insert(key, fut.clone());
        fut
    }

    async fn fetch_origin(&self, key: &SliceKey, prefetch: bool, mutable: bool) -> Result<Slice, FetchError> {
        if self.circuit_open() {
            self.c.circuit_rejections.fetch_add(1, Ordering::Relaxed);
            return Err(FetchError::Unavailable);
        }
        if let Some(b) = &self.budget {
            let ok = if prefetch { b.try_take() } else { b.take(self.cfg.budget_wait).await };
            if !ok {
                if prefetch {
                    self.c.prefetch_dropped.fetch_add(1, Ordering::Relaxed);
                } else {
                    self.c.budget_exhausted.fetch_add(1, Ordering::Relaxed);
                }
                return Err(FetchError::BudgetExhausted);
            }
        }
        let t = Instant::now();
        let permit = self.origin_sem.acquire().await;
        self.c
            .origin_wait_us
            .fetch_add(t.elapsed().as_micros() as u64, Ordering::Relaxed);
        self.c.origin_requests.fetch_add(1, Ordering::Relaxed);
        let (path, idx) = key;
        let r = self
            .origin
            .read(path, idx * self.cfg.slice_size, self.cfg.slice_size, mutable)
            .await;
        drop(permit);
        match &r {
            Ok((data, _)) => {
                self.c.origin_bytes.fetch_add(data.len() as u64, Ordering::Relaxed);
                self.record(true);
            }
            Err(FetchError::NotFound | FetchError::Unsatisfiable | FetchError::BadPath) => self.record(true),
            Err(FetchError::BudgetExhausted) => {
                self.c.budget_exhausted.fetch_add(1, Ordering::Relaxed);
            }
            // The shield's own failure says nothing about the origin.
            Err(FetchError::Internal(_)) => {}
            Err(_) => {
                self.c.origin_errors.fetch_add(1, Ordering::Relaxed);
                self.record(false);
            }
        }
        r.map(|(data, total)| Slice {
            data,
            total,
            fetched_at: Instant::now(),
        })
    }

    /// Serve `path` with an optional `Range` header value.
    pub async fn serve(self: &Arc<Self>, path: &str, range: Option<&str>) -> Result<ShieldResponse, FetchError> {
        self.c.requests.fetch_add(1, Ordering::Relaxed);
        let path: Arc<str> = Arc::from(path);
        let r = self.serve_inner(&path, range).await;
        match &r {
            Ok(resp) if resp.cache == CacheStatus::Hit => {
                self.c.request_hits.fetch_add(1, Ordering::Relaxed);
            }
            Ok(_) => {}
            Err(e) => {
                self.c.errors.fetch_add(1, Ordering::Relaxed);
                match e.cause() {
                    Some(Cause::CustomerOrigin) => self.c.failed_origin.fetch_add(1, Ordering::Relaxed),
                    Some(Cause::Tessera) => self.c.failed_tessera.fetch_add(1, Ordering::Relaxed),
                    None => 0,
                };
            }
        }
        r
    }

    async fn serve_inner(self: &Arc<Self>, path: &Arc<str>, range: Option<&str>) -> Result<ShieldResponse, FetchError> {
        let (first, first_status) = self.slice(path, 0).await.map_err(|e| (*e).clone())?;
        let total = first.total;
        if first_status == CacheStatus::Miss {
            self.prefetch_next(path);
        }
        let (status, a, b) = match range.map(|r| parse_range(r, total)) {
            None | Some(RangeSpec::Full) => (200, 0, total.saturating_sub(1)),
            Some(RangeSpec::Partial(a, b)) => (206, a, b),
            Some(RangeSpec::Unsatisfiable) => return Err(FetchError::Unsatisfiable),
        };
        if total == 0 {
            return Ok(ShieldResponse { status: 200, content_range: None, body: Bytes::new(), cache: first_status });
        }
        let ss = self.cfg.slice_size;
        let (k0, k1) = (a / ss, b / ss);
        let parts = futures::future::join_all((k0..=k1).map(|k| {
            let first = first.clone();
            async move {
                if k == 0 {
                    Ok((first, first_status))
                } else {
                    self.slice(path, k).await
                }
            }
        }))
        .await;
        let mut body = BytesMut::with_capacity((b - a + 1) as usize);
        let mut overall = CacheStatus::Hit;
        for (i, r) in parts.into_iter().enumerate() {
            let (s, st) = r.map_err(|e| (*e).clone())?;
            overall = match (overall, st) {
                (CacheStatus::Stale, _) | (_, CacheStatus::Stale) => CacheStatus::Stale,
                (CacheStatus::Miss, _) | (_, CacheStatus::Miss) => CacheStatus::Miss,
                _ => CacheStatus::Hit,
            };
            let base = (k0 + i as u64) * ss;
            let from = (a.max(base) - base) as usize;
            let to = ((b + 1).min(base + s.data.len() as u64) - base) as usize;
            if from < to {
                body.extend_from_slice(&s.data[from..to]);
            }
        }
        Ok(ShieldResponse {
            status,
            content_range: (status == 206).then(|| format!("bytes {a}-{b}/{total}")),
            body: body.freeze(),
            cache: overall,
        })
    }

    /// `.../seg_00012.m4s` -> slice 0 of the next `prefetch_segments` segments.
    fn prefetch_next(self: &Arc<Self>, path: &Arc<str>) {
        let n = self.cfg.prefetch_segments;
        if n == 0 {
            return;
        }
        let Some((prefix, num, suffix)) = split_segment_number(path) else { return };
        let width = path_digits(path);
        for i in 1..=n as u64 {
            let next = format!("{prefix}{:0width$}{suffix}", num + i);
            if let Some(route) = self.prefetch_router.get()
                && !route(&next)
            {
                continue;
            }
            self.prefetch(&next);
        }
    }
}

/// Split ".../seg_00012.m4s" into (".../seg_", 12, ".m4s").
pub fn split_segment_number(path: &str) -> Option<(&str, u64, &str)> {
    let at = path.rfind("seg_")? + 4;
    let digits = path[at..].chars().take_while(|c| c.is_ascii_digit()).count();
    if digits == 0 {
        return None;
    }
    let num = path[at..at + digits].parse().ok()?;
    Some((&path[..at], num, &path[at + digits..]))
}

fn path_digits(path: &str) -> usize {
    path.rfind("seg_")
        .map(|at| path[at + 4..].chars().take_while(|c| c.is_ascii_digit()).count())
        .unwrap_or(5)
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use std::sync::atomic::AtomicBool;

    /// In-memory origin: deterministic bytes, a request counter, and switches for
    /// outages.
    struct TestOrigin {
        size: u64,
        requests: AtomicU64,
        down: AtomicBool,
        version: AtomicU64,
    }

    #[async_trait]
    impl Origin for TestOrigin {
        async fn read(&self, path: &str, start: u64, len: u64, _m: bool) -> Result<(Bytes, u64), FetchError> {
            self.requests.fetch_add(1, Ordering::Relaxed);
            tokio::time::sleep(Duration::from_millis(20)).await;
            if self.down.load(Ordering::Relaxed) {
                return Err(FetchError::Origin("down".into()));
            }
            if path.contains("missing") {
                return Err(FetchError::NotFound);
            }
            let v = self.version.load(Ordering::Relaxed) as u8;
            let end = (start + len).min(self.size);
            let data: Vec<u8> = (start..end).map(|i| (i as u8).wrapping_add(v)).collect();
            Ok((Bytes::from(data), self.size))
        }
    }

    fn origin(size: u64) -> Arc<TestOrigin> {
        Arc::new(TestOrigin { size, requests: AtomicU64::new(0), down: AtomicBool::new(false), version: AtomicU64::new(0) })
    }

    fn shield(o: Arc<TestOrigin>, cfg: ShieldConfig) -> Arc<Shield> {
        Shield::new(cfg, o).unwrap()
    }

    fn small() -> ShieldConfig {
        ShieldConfig { slice_size: 1000, ram_bytes: 1 << 20, prefetch_segments: 0, ..Default::default() }
    }

    #[tokio::test]
    async fn ranges_span_slices_and_concurrent_misses_coalesce() {
        let o = origin(5000);
        let s = shield(o.clone(), small());
        let reqs = (0..20).map(|_| s.serve("/t1/a/seg_00001.m4s", Some("bytes=900-2100")));
        for r in futures::future::join_all(reqs).await {
            let r = r.unwrap();
            assert_eq!((r.status, r.body.len()), (206, 1201));
            assert_eq!(r.body[0], (900u64 as u8));
            assert_eq!(r.content_range.as_deref(), Some("bytes 900-2100/5000"));
        }
        assert_eq!(o.requests.load(Ordering::Relaxed), 3, "20 viewers, 3 slices, 3 origin reads");
        let r = s.serve("/t1/a/seg_00001.m4s", Some("bytes=0-99")).await.unwrap();
        assert_eq!(r.cache, CacheStatus::Hit);
        assert!(matches!(s.serve("/t1/missing", None).await, Err(FetchError::NotFound)));
    }

    #[tokio::test]
    async fn manifests_revalidate_and_go_stale_when_the_origin_fails() {
        let o = origin(100);
        let s = shield(o.clone(), ShieldConfig { mutable_ttl: Duration::from_millis(100), ..small() });
        let p = "/t1/a/hls/master.m3u8";
        assert_eq!(s.serve(p, None).await.unwrap().cache, CacheStatus::Miss);
        assert_eq!(s.serve(p, None).await.unwrap().cache, CacheStatus::Hit);
        // A new generation at the origin is picked up after the TTL.
        o.version.store(7, Ordering::Relaxed);
        tokio::time::sleep(Duration::from_millis(120)).await;
        let r = s.serve(p, None).await.unwrap();
        assert_eq!((r.cache, r.body[0]), (CacheStatus::Miss, 7));
        // Origin down: the expired copy is served stale, never an error.
        o.down.store(true, Ordering::Relaxed);
        tokio::time::sleep(Duration::from_millis(120)).await;
        let r = s.serve(p, None).await.unwrap();
        assert_eq!((r.status, r.cache, r.body[0]), (200, CacheStatus::Stale, 7));
        // Immutable media are never refetched while cached.
        let seg = "/t1/a/cmaf/720p/seg_00001.m4s";
        o.down.store(false, Ordering::Relaxed);
        s.serve(seg, None).await.unwrap();
        o.down.store(true, Ordering::Relaxed);
        assert_eq!(s.serve(seg, None).await.unwrap().cache, CacheStatus::Hit);
    }

    #[tokio::test]
    async fn a_failing_origin_trips_the_circuit() {
        let o = origin(100);
        o.down.store(true, Ordering::Relaxed);
        let s = shield(o.clone(), small());
        for i in 0..20 {
            let _ = s.serve(&format!("/t1/x/seg_{i:05}.m4s"), None).await;
        }
        let st = s.stats();
        assert!(o.requests.load(Ordering::Relaxed) <= 6, "origin hammered: {}", o.requests.load(Ordering::Relaxed));
        assert!(st.circuit_rejections >= 14, "{st:?}");

        // Half-open: after the window one probe goes out, fails, and re-opens it.
        tokio::time::sleep(OPEN_FOR + Duration::from_millis(50)).await;
        let before = o.requests.load(Ordering::Relaxed);
        for i in 20..40 {
            let _ = s.serve(&format!("/t1/x/seg_{i:05}.m4s"), None).await;
        }
        assert_eq!(o.requests.load(Ordering::Relaxed) - before, 1, "one probe per open window");

        // The origin recovers: the next probe succeeds and the circuit closes.
        o.down.store(false, Ordering::Relaxed);
        tokio::time::sleep(OPEN_FOR + Duration::from_millis(50)).await;
        assert!(s.serve("/t1/x/seg_00099.m4s", None).await.is_ok());
        assert!(s.serve("/t1/x/seg_00098.m4s", None).await.is_ok(), "closed again after a success");
    }

    #[tokio::test]
    async fn budget_bounds_origin_rate_and_prefetch_yields() {
        let o = origin(100);
        let cfg = ShieldConfig {
            origin_budget: Some((20.0, 2.0)),
            budget_wait: Duration::from_millis(300),
            prefetch_segments: 2,
            ..small()
        };
        let s = shield(o.clone(), cfg);
        let t = Instant::now();
        let reqs = (0..12).map(|i| s.serve_owned(format!("/t1/b/seg_{:05}.m4s", i * 10)));
        let results = futures::future::join_all(reqs).await;
        let ok = results.iter().filter(|r| r.is_ok()).count();
        let busy = results.iter().filter(|r| matches!(r, Err(FetchError::BudgetExhausted))).count();
        assert_eq!(ok + busy, 12);
        // 2 burst + 20/s for ~0.3 s: about 8 fetches; the rest get 503, not more load.
        assert!(o.requests.load(Ordering::Relaxed) <= 10, "{}", o.requests.load(Ordering::Relaxed));
        assert!(ok >= 6 && busy >= 1, "ok {ok}, busy {busy}");
        assert!(s.stats().prefetch_dropped > 0, "prefetch must yield to viewers");
        assert!(t.elapsed() < Duration::from_secs(2));
    }

    impl Shield {
        async fn serve_owned(self: &Arc<Self>, p: String) -> Result<ShieldResponse, FetchError> {
            self.serve(&p, None).await
        }
    }

    #[test]
    fn segment_number_parsing() {
        assert_eq!(split_segment_number("/t/a1/720p/seg_00012.m4s"), Some(("/t/a1/720p/seg_", 12, ".m4s")));
        assert_eq!(split_segment_number("/t/a1/720p/init.mp4"), None);
        assert!(is_mutable("/x/hls/master.m3u8") && !is_mutable("/x/cmaf/a/seg_00001.m4s"));
    }
}
