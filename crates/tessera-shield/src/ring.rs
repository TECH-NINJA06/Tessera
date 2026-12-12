//! Shield cluster membership and request ownership (spec: "Shield: consistent
//! hashing ... shield-to-edge auth"; region-pinned nodes hashed by object and slice).
//!
//! Ownership is **rendezvous (highest-random-weight) hashing**: every node scores
//! `hash(node id, key)` and the highest score owns the key. All nodes compute the same
//! ranking from the same peer list; when a node goes down only the keys it owned move
//! (to each key's next-ranked node), which is the property consistent hashing is for.
//!
//! A request's key is its object path plus a 16 MiB group of the requested range, so
//! one segment (or one chunk-file region) has one owner, while a 60 s Tier B chunk
//! file spreads across nodes.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

/// Bytes per routing group.
pub const ROUTE_GROUP: u64 = 16 << 20;

/// FNV-1a 64 with a splitmix finalizer: stable across builds and platforms (all
/// nodes must agree), well mixed for rendezvous scores.
pub fn hash64(parts: &[&[u8]]) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for p in parts {
        for b in *p {
            h ^= *b as u64;
            h = h.wrapping_mul(0x0000_0100_0000_01b3);
        }
        h ^= 0xff;
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    h ^= h >> 30;
    h = h.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    h ^= h >> 27;
    h = h.wrapping_mul(0x94d0_49bb_1331_11eb);
    h ^ (h >> 31)
}

/// The routing key of a request for `path` starting at byte `start`.
pub fn route_key(path: &str, start: u64) -> String {
    format!("{path}#{}", start / ROUTE_GROUP)
}

#[derive(Debug)]
pub struct Peer {
    pub id: String,
    /// Base URL, e.g. `http://10.0.0.5:18080`.
    pub url: String,
    healthy: AtomicBool,
    pub forwarded: AtomicU64,
    pub failures: AtomicU64,
}

impl Peer {
    pub fn new(id: impl Into<String>, url: impl Into<String>) -> Self {
        Peer {
            id: id.into(),
            url: url.into().trim_end_matches('/').to_string(),
            healthy: AtomicBool::new(true),
            forwarded: AtomicU64::new(0),
            failures: AtomicU64::new(0),
        }
    }

    pub fn is_healthy(&self) -> bool {
        self.healthy.load(Ordering::Relaxed)
    }

    pub fn set_healthy(&self, up: bool) {
        self.healthy.store(up, Ordering::Relaxed);
    }
}

#[derive(Debug)]
pub struct Ring {
    pub self_id: String,
    pub peers: Vec<Arc<Peer>>,
}

impl Ring {
    /// `peers` must include this node (by id).
    pub fn new(self_id: impl Into<String>, peers: Vec<Peer>) -> Self {
        Ring {
            self_id: self_id.into(),
            peers: peers.into_iter().map(Arc::new).collect(),
        }
    }

    /// A one-node ring.
    pub fn single(self_id: &str, url: &str) -> Self {
        Self::new(self_id, vec![Peer::new(self_id, url)])
    }

    /// Every peer, best owner first.
    pub fn ranked(&self, key: &str) -> Vec<Arc<Peer>> {
        let mut v: Vec<(u64, Arc<Peer>)> = self
            .peers
            .iter()
            .map(|p| (hash64(&[p.id.as_bytes(), key.as_bytes()]), p.clone()))
            .collect();
        v.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.id.cmp(&b.1.id)));
        v.into_iter().map(|(_, p)| p).collect()
    }

    /// Healthy peers in rank order; this node is always eligible (it can serve any
    /// key itself), so the list is never empty.
    pub fn candidates(&self, key: &str) -> Vec<Arc<Peer>> {
        self.ranked(key)
            .into_iter()
            .filter(|p| p.is_healthy() || p.id == self.self_id)
            .collect()
    }

    pub fn is_self(&self, p: &Peer) -> bool {
        p.id == self.self_id
    }

    pub fn peer(&self, id: &str) -> Option<&Arc<Peer>> {
        self.peers.iter().find(|p| p.id == id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ring(n: usize) -> Ring {
        Ring::new(
            "n0",
            (0..n).map(|i| Peer::new(format!("n{i}"), format!("http://h{i}"))).collect(),
        )
    }

    #[test]
    fn ownership_is_balanced_and_deterministic() {
        let r = ring(3);
        let mut counts = [0usize; 3];
        for i in 0..30_000 {
            let k = route_key(&format!("/t/a{}/720p/seg_{i:05}.m4s", i % 50), 0);
            let owner = &r.ranked(&k)[0];
            counts[owner.id[1..].parse::<usize>().unwrap()] += 1;
            assert_eq!(r.ranked(&k)[0].id, owner.id, "same key, same owner");
        }
        for c in counts {
            assert!((9_000..11_000).contains(&c), "{counts:?}");
        }
    }

    #[test]
    fn a_failed_node_only_moves_its_own_keys() {
        let r = ring(3);
        let keys: Vec<String> = (0..10_000).map(|i| route_key(&format!("/o{i}"), 0)).collect();
        let before: Vec<String> = keys.iter().map(|k| r.candidates(k)[0].id.clone()).collect();
        r.peer("n2").unwrap().set_healthy(false);
        for (k, b) in keys.iter().zip(&before) {
            let now = &r.candidates(k)[0].id;
            if b != "n2" {
                assert_eq!(now, b, "a key not owned by n2 moved");
            } else {
                assert_ne!(now, "n2");
            }
        }
        // This node is always a candidate, even if marked down.
        r.peer("n0").unwrap().set_healthy(false);
        assert!(r.candidates("x").iter().any(|p| p.id == "n0"));
    }

    #[test]
    fn route_groups() {
        assert_eq!(route_key("/a", 0), route_key("/a", ROUTE_GROUP - 1));
        assert_ne!(route_key("/a", 0), route_key("/a", ROUTE_GROUP));
        assert_eq!(hash64(&[b"a", b"b"]), hash64(&[b"a", b"b"]));
        assert_ne!(hash64(&[b"ab", b""]), hash64(&[b"a", b"b"]));
    }
}
