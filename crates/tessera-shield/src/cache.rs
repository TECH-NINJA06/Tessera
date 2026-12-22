//! Two-tier slice cache: RAM (LRU by bytes) over an optional disk tier (the spec's NVMe tier). A slice evicted from
//! RAM moves to disk; a RAM miss checks disk before the origin and promotes what it finds.

use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use bytes::Bytes;

pub type SliceKey = (Arc<str>, u64);

#[derive(Debug, Clone)]
pub struct Slice {
    pub data: Bytes,
    /// Full object size.
    pub total: u64,
    pub fetched_at: Instant,
}

#[derive(Default)]
struct Lru {
    map: HashMap<SliceKey, (Slice, u64)>,
    order: BTreeMap<u64, SliceKey>,
    bytes: u64,
    tick: u64,
}

impl Lru {
    fn touch(&mut self, key: &SliceKey) -> Option<Slice> {
        self.tick += 1;
        let tick = self.tick;
        let e = self.map.get_mut(key)?;
        let old = std::mem::replace(&mut e.1, tick);
        let s = e.0.clone();
        self.order.remove(&old);
        self.order.insert(tick, key.clone());
        Some(s)
    }

    /// Insert; returns what had to be evicted to stay within `cap`.
    fn insert(&mut self, key: SliceKey, s: Slice, cap: u64) -> Vec<(SliceKey, Slice)> {
        self.tick += 1;
        let tick = self.tick;
        self.bytes += s.data.len() as u64;
        if let Some((old, old_tick)) = self.map.insert(key.clone(), (s, tick)) {
            self.bytes -= old.data.len() as u64;
            self.order.remove(&old_tick);
        }
        self.order.insert(tick, key);
        let mut evicted = vec![];
        while self.bytes > cap && self.map.len() > 1 {
            let Some((&t, _)) = self.order.iter().next() else { break };
            let k = self.order.remove(&t).unwrap();
            if let Some((old, _)) = self.map.remove(&k) {
                self.bytes -= old.data.len() as u64;
                evicted.push((k, old));
            }
        }
        evicted
    }

    fn remove(&mut self, key: &SliceKey) {
        if let Some((old, t)) = self.map.remove(key) {
            self.bytes -= old.data.len() as u64;
            self.order.remove(&t);
        }
    }
}

/// Disk index: key -> (file id, bytes, LRU tick); LRU tick -> key; bytes used; last tick.
type DiskIndex = (HashMap<SliceKey, (u64, u64, u64)>, BTreeMap<u64, SliceKey>, u64, u64);

/// Disk tier: one file per slice; index and LRU in memory (wiped at start: the
/// cache is a cache, not a store).
struct DiskTier {
    dir: PathBuf,
    capacity: u64,
    index: Mutex<DiskIndex>,
    next_file: AtomicU64,
}

#[derive(Debug, Default)]
pub struct CacheCounters {
    pub ram_hits: AtomicU64,
    pub disk_hits: AtomicU64,
    pub misses: AtomicU64,
    pub ram_evictions: AtomicU64,
    pub disk_writes: AtomicU64,
    pub disk_evictions: AtomicU64,
}

pub struct SliceCache {
    ram_cap: u64,
    ram: Mutex<Lru>,
    disk: Option<DiskTier>,
    pub counters: CacheCounters,
}

impl SliceCache {
    pub fn new(ram_bytes: u64, disk: Option<(PathBuf, u64)>) -> std::io::Result<Arc<Self>> {
        let disk = match disk {
            Some((dir, capacity)) if capacity > 0 => {
                let _ = std::fs::remove_dir_all(&dir);
                std::fs::create_dir_all(&dir)?;
                Some(DiskTier {
                    dir,
                    capacity,
                    index: Mutex::new((HashMap::new(), BTreeMap::new(), 0, 0)),
                    next_file: AtomicU64::new(0),
                })
            }
            _ => None,
        };
        Ok(Arc::new(SliceCache {
            ram_cap: ram_bytes,
            ram: Mutex::new(Lru::default()),
            disk,
            counters: CacheCounters::default(),
        }))
    }

    pub fn ram_usage(&self) -> (u64, usize) {
        let l = self.ram.lock().unwrap();
        (l.bytes, l.map.len())
    }

    pub fn disk_usage(&self) -> (u64, usize) {
        match &self.disk {
            Some(d) => {
                let i = d.index.lock().unwrap();
                (i.2, i.0.len())
            }
            None => (0, 0),
        }
    }

    /// RAM only (no I/O): for decisions that must not wait.
    pub fn peek(&self, key: &SliceKey) -> Option<Slice> {
        self.ram.lock().unwrap().map.get(key).map(|e| e.0.clone())
    }

    pub async fn get(self: &Arc<Self>, key: &SliceKey) -> Option<Slice> {
        if let Some(s) = self.ram.lock().unwrap().touch(key) {
            self.counters.ram_hits.fetch_add(1, Ordering::Relaxed);
            return Some(s);
        }
        if let Some(s) = self.disk_get(key).await {
            self.counters.disk_hits.fetch_add(1, Ordering::Relaxed);
            self.put(key.clone(), s.clone());
            return Some(s);
        }
        self.counters.misses.fetch_add(1, Ordering::Relaxed);
        None
    }

    pub fn put(self: &Arc<Self>, key: SliceKey, s: Slice) {
        let evicted = self.ram.lock().unwrap().insert(key, s, self.ram_cap);
        if evicted.is_empty() {
            return;
        }
        self.counters
            .ram_evictions
            .fetch_add(evicted.len() as u64, Ordering::Relaxed);
        if self.disk.is_some() {
            let this = self.clone();
            tokio::spawn(async move {
                for (k, s) in evicted {
                    this.disk_put(k, s).await;
                }
            });
        }
    }

    /// Forget every slice whose path starts with `prefix`, in every tier (a tenant's
    /// D2 copy on account deletion: `/t/<tenant>/`). Returns how many.
    pub fn purge_prefix(&self, prefix: &str) -> usize {
        let keys: Vec<SliceKey> = {
            let ram = self.ram.lock().unwrap();
            let mut k: Vec<SliceKey> = ram.map.keys().filter(|(p, _)| p.starts_with(prefix)).cloned().collect();
            if let Some(d) = &self.disk {
                let i = d.index.lock().unwrap();
                k.extend(i.0.keys().filter(|(p, _)| p.starts_with(prefix)).cloned());
            }
            k.sort();
            k.dedup();
            k
        };
        for k in &keys {
            self.invalidate(k);
        }
        keys.len()
    }

    /// Forget a key in every tier (an object that changed at the origin).
    pub fn invalidate(&self, key: &SliceKey) {
        self.ram.lock().unwrap().remove(key);
        if let Some(d) = &self.disk {
            let mut i = d.index.lock().unwrap();
            if let Some((file, size, tick)) = i.0.remove(key) {
                i.1.remove(&tick);
                i.2 -= size;
                let _ = std::fs::remove_file(d.dir.join(format!("{file:016x}.slice")));
            }
        }
    }

    async fn disk_get(&self, key: &SliceKey) -> Option<Slice> {
        let d = self.disk.as_ref()?;
        let file = {
            let mut i = d.index.lock().unwrap();
            i.3 += 1;
            let tick = i.3;
            let (file, _, old) = {
                let e = i.0.get_mut(key)?;
                let old = std::mem::replace(&mut e.2, tick);
                (e.0, e.1, old)
            };
            i.1.remove(&old);
            i.1.insert(tick, key.clone());
            file
        };
        let raw = tokio::fs::read(d.dir.join(format!("{file:016x}.slice"))).await.ok()?;
        // Layout: total (u64 LE) then the slice bytes.
        if raw.len() < 8 {
            return None;
        }
        let total = u64::from_le_bytes(raw[..8].try_into().unwrap());
        Some(Slice {
            data: Bytes::from(raw).slice(8..),
            total,
            fetched_at: Instant::now(),
        })
    }

    async fn disk_put(&self, key: SliceKey, s: Slice) {
        let Some(d) = &self.disk else { return };
        let file = d.next_file.fetch_add(1, Ordering::Relaxed);
        let mut raw = Vec::with_capacity(8 + s.data.len());
        raw.extend_from_slice(&s.total.to_le_bytes());
        raw.extend_from_slice(&s.data);
        if tokio::fs::write(d.dir.join(format!("{file:016x}.slice")), &raw).await.is_err() {
            return;
        }
        self.counters.disk_writes.fetch_add(1, Ordering::Relaxed);
        let mut to_delete = vec![];
        {
            let mut i = d.index.lock().unwrap();
            i.3 += 1;
            let tick = i.3;
            let size = s.data.len() as u64;
            if let Some((old_file, old_size, old_tick)) = i.0.insert(key.clone(), (file, size, tick)) {
                i.1.remove(&old_tick);
                i.2 -= old_size;
                to_delete.push(old_file);
            }
            i.1.insert(tick, key);
            i.2 += size;
            while i.2 > d.capacity && i.0.len() > 1 {
                let Some((&t, _)) = i.1.iter().next() else { break };
                let k = i.1.remove(&t).unwrap();
                if let Some((f, sz, _)) = i.0.remove(&k) {
                    i.2 -= sz;
                    to_delete.push(f);
                    self.counters.disk_evictions.fetch_add(1, Ordering::Relaxed);
                }
            }
        }
        for f in to_delete {
            let _ = tokio::fs::remove_file(d.dir.join(format!("{f:016x}.slice"))).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn slice(n: usize, b: u8) -> Slice {
        Slice {
            data: Bytes::from(vec![b; n]),
            total: 10 * n as u64,
            fetched_at: Instant::now(),
        }
    }

    #[tokio::test]
    async fn ram_evicts_to_disk_and_promotes_back() {
        let dir = tempfile::tempdir().unwrap();
        let c = SliceCache::new(3000, Some((dir.path().join("cache"), 1 << 20))).unwrap();
        let k = |i: u64| (Arc::<str>::from("/t1/a/seg_00001.m4s"), i);
        for i in 0..5 {
            c.put(k(i), slice(1000, i as u8));
        }
        assert!(c.ram_usage().0 <= 3000);
        // Evicted slices reach the disk tier (written in the background).
        for _ in 0..100 {
            if c.disk_usage().1 >= 2 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert!(c.disk_usage().1 >= 2, "{:?}", c.disk_usage());
        let s = c.get(&k(0)).await.expect("slice 0 from disk");
        assert_eq!((s.data[0], s.data.len(), s.total), (0, 1000, 10_000));
        assert_eq!(c.counters.disk_hits.load(Ordering::Relaxed), 1);
        assert!(c.peek(&k(0)).is_some(), "promoted to RAM");
        c.invalidate(&k(0));
        assert!(c.get(&k(0)).await.is_none());
    }

    #[tokio::test]
    async fn disk_tier_is_bounded() {
        let dir = tempfile::tempdir().unwrap();
        let c = SliceCache::new(1000, Some((dir.path().join("cache"), 2500))).unwrap();
        for i in 0..10 {
            c.put((Arc::from("/o"), i), slice(1000, 1));
        }
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        assert!(c.disk_usage().0 <= 2500, "{:?}", c.disk_usage());
    }
}
