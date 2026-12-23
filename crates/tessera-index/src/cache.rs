//! A query node's hot indexes: parsed files kept in memory, least recently used evicted past a byte budget.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use crate::format::SegmentIndex;

#[derive(Debug)]
pub struct IndexCache {
    max_bytes: usize,
    inner: Mutex<Inner>,
    pub hits: AtomicU64,
    pub misses: AtomicU64,
}

#[derive(Debug, Default)]
struct Inner {
    map: HashMap<String, (Arc<SegmentIndex>, usize, u64)>,
    bytes: usize,
    tick: u64,
}

impl Default for IndexCache {
    /// `TESSERA_AI_CACHE_MB` (default 256).
    fn default() -> Self {
        let mb = std::env::var("TESSERA_AI_CACHE_MB").ok().and_then(|v| v.parse().ok()).unwrap_or(256usize);
        IndexCache::new(mb << 20)
    }
}

impl IndexCache {
    pub fn new(max_bytes: usize) -> Self {
        IndexCache { max_bytes, inner: Mutex::default(), hits: AtomicU64::new(0), misses: AtomicU64::new(0) }
    }

    /// Keys name the file and its checksum, so a rewritten index is a new entry.
    pub fn get(&self, key: &str) -> Option<Arc<SegmentIndex>> {
        let mut g = self.inner.lock().unwrap();
        g.tick += 1;
        let tick = g.tick;
        let found = g.map.get_mut(key).map(|e| {
            e.2 = tick;
            e.0.clone()
        });
        let counter = if found.is_some() { &self.hits } else { &self.misses };
        counter.fetch_add(1, Ordering::Relaxed);
        found
    }

    pub fn put(&self, key: &str, idx: Arc<SegmentIndex>) {
        let size = idx.weight();
        if size > self.max_bytes {
            return;
        }
        let mut g = self.inner.lock().unwrap();
        g.tick += 1;
        let tick = g.tick;
        if let Some(old) = g.map.insert(key.to_string(), (idx, size, tick)) {
            g.bytes -= old.1;
        }
        g.bytes += size;
        while g.bytes > self.max_bytes {
            let Some(oldest) = g.map.iter().min_by_key(|e| e.1.2).map(|e| e.0.clone()) else { break };
            if let Some(e) = g.map.remove(&oldest) {
                g.bytes -= e.1;
            }
        }
    }

    /// Drop entries whose key starts with `prefix` (a deleted tenant's or asset's files).
    pub fn forget(&self, prefix: &str) {
        let mut g = self.inner.lock().unwrap();
        let gone: Vec<String> = g.map.keys().filter(|k| k.starts_with(prefix)).cloned().collect();
        for k in gone {
            if let Some(e) = g.map.remove(&k) {
                g.bytes -= e.1;
            }
        }
    }

    pub fn clear(&self) {
        let mut g = self.inner.lock().unwrap();
        g.map.clear();
        g.bytes = 0;
    }

    pub fn len(&self) -> usize {
        self.inner.lock().unwrap().map.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn evicts_least_recently_used() {
        let one = Arc::new(SegmentIndex::default());
        let w = one.weight();
        let c = IndexCache::new(w * 2);
        c.put("a", one.clone());
        c.put("b", one.clone());
        assert!(c.get("a").is_some());
        c.put("c", one.clone());
        assert!(c.get("b").is_none() && c.get("a").is_some() && c.get("c").is_some());
        c.forget("a");
        assert_eq!(c.len(), 1);
        assert_eq!(c.hits.load(Ordering::Relaxed), 3);
    }
}
