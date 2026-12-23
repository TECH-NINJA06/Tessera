//! Byte accounting on the job channel: wire bytes (TLS records, both ways) and every plaintext message by kind.

use std::collections::BTreeMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

#[derive(Default)]
pub struct Tap {
    pub wire_read: AtomicU64,
    pub wire_written: AtomicU64,
    /// Sessions welcomed by the gateway (reconnects count again).
    pub welcomes: AtomicU64,
    /// Set to drop every connection on its next read or write (tests: a network cut).
    pub cut: AtomicBool,
    by_kind: Mutex<BTreeMap<String, (u64, u64)>>,
    capture: Mutex<Option<Vec<Vec<u8>>>>,
    last_error: Mutex<Option<String>>,
}

impl Tap {
    /// A tap that also keeps a copy of every message (for content checks).
    pub fn capturing() -> Tap {
        let t = Tap::default();
        *t.capture.lock().unwrap() = Some(vec![]);
        t
    }

    pub fn record(&self, kind: &str, encoded: &[u8]) {
        let mut m = self.by_kind.lock().unwrap();
        let e = m.entry(kind.to_string()).or_default();
        e.0 += 1;
        e.1 += encoded.len() as u64;
        drop(m);
        if let Some(c) = self.capture.lock().unwrap().as_mut() {
            c.push(encoded.to_vec());
        }
    }

    /// (messages, bytes) per message kind, e.g. `out.job`, `in.result`.
    pub fn by_kind(&self) -> BTreeMap<String, (u64, u64)> {
        self.by_kind.lock().unwrap().clone()
    }

    pub fn message_bytes(&self) -> u64 {
        self.by_kind().values().map(|(_, b)| b).sum()
    }

    pub fn wire_bytes(&self) -> u64 {
        self.wire_read.load(Ordering::Relaxed) + self.wire_written.load(Ordering::Relaxed)
    }

    pub fn captured(&self) -> Vec<Vec<u8>> {
        self.capture.lock().unwrap().clone().unwrap_or_default()
    }

    pub fn set_error(&self, e: impl std::fmt::Display) {
        *self.last_error.lock().unwrap() = Some(e.to_string());
    }

    pub fn last_error(&self) -> Option<String> {
        self.last_error.lock().unwrap().clone()
    }
}
