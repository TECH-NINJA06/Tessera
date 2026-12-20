//! Batched, non-blocking ingest. Request handlers push rows into a bounded queue
//! and return at once; a background task writes them in batches (every
//! `flush_every`, or sooner when a batch fills). A failed batch is retried with
//! backoff for up to `retry_for` under one dedup token, so a retry never doubles
//! rows; after that it is dropped and counted. A full queue drops new rows (counted)
//! instead of slowing playback.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use serde::Serialize;
use tokio::sync::{mpsc, oneshot};

use crate::client::ClickHouse;

#[derive(Debug, Clone)]
pub struct SinkOptions {
    pub max_rows: usize,
    pub max_bytes: usize,
    pub flush_every: Duration,
    /// Rows queued at most (memory bound while ClickHouse is slow or down).
    pub capacity: usize,
    pub retry_for: Duration,
}

impl Default for SinkOptions {
    fn default() -> Self {
        SinkOptions {
            max_rows: 50_000,
            max_bytes: 16 << 20,
            flush_every: Duration::from_secs(1),
            capacity: 200_000,
            retry_for: Duration::from_secs(60),
        }
    }
}

#[derive(Debug, Default)]
pub struct SinkStats {
    pub accepted: AtomicU64,
    pub written: AtomicU64,
    pub dropped: AtomicU64,
    pub failed_flushes: AtomicU64,
    pub batches: AtomicU64,
}

#[derive(Debug, Clone, Copy, Serialize, PartialEq, Eq)]
pub struct SinkSnapshot {
    pub accepted: u64,
    pub written: u64,
    pub dropped: u64,
    pub failed_flushes: u64,
    pub batches: u64,
}

impl SinkStats {
    pub fn snapshot(&self) -> SinkSnapshot {
        SinkSnapshot {
            accepted: self.accepted.load(Ordering::Relaxed),
            written: self.written.load(Ordering::Relaxed),
            dropped: self.dropped.load(Ordering::Relaxed),
            failed_flushes: self.failed_flushes.load(Ordering::Relaxed),
            batches: self.batches.load(Ordering::Relaxed),
        }
    }
}

enum Msg {
    Row(String),
    Flush(oneshot::Sender<Result<(), String>>),
}

pub struct Sink {
    table: &'static str,
    tx: mpsc::Sender<Msg>,
    pub stats: Arc<SinkStats>,
}

impl std::fmt::Debug for Sink {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Sink").field("table", &self.table).field("stats", &self.stats.snapshot()).finish()
    }
}

impl Sink {
    /// Start the writer task (needs a Tokio runtime).
    pub fn spawn(ch: ClickHouse, table: &'static str, opts: SinkOptions) -> Sink {
        let (tx, rx) = mpsc::channel(opts.capacity.max(1));
        let stats = Arc::new(SinkStats::default());
        tokio::spawn(run(ch, table, opts, rx, stats.clone()));
        Sink { table, tx, stats }
    }

    /// Queue one row; `false` if it was dropped (queue full or writer gone).
    pub fn push<T: Serialize>(&self, row: &T) -> bool {
        let Ok(line) = serde_json::to_string(row) else {
            self.stats.dropped.fetch_add(1, Ordering::Relaxed);
            return false;
        };
        match self.tx.try_send(Msg::Row(line)) {
            Ok(()) => {
                self.stats.accepted.fetch_add(1, Ordering::Relaxed);
                true
            }
            Err(_) => {
                self.stats.dropped.fetch_add(1, Ordering::Relaxed);
                false
            }
        }
    }

    /// Write everything queued before this call.
    pub async fn flush(&self) -> Result<(), String> {
        let (done, wait) = oneshot::channel();
        self.tx.send(Msg::Flush(done)).await.map_err(|_| "sink stopped".to_string())?;
        wait.await.map_err(|_| "sink stopped".to_string())?
    }
}

struct Batch {
    buf: String,
    rows: u64,
}

async fn run(ch: ClickHouse, table: &'static str, opts: SinkOptions, mut rx: mpsc::Receiver<Msg>, stats: Arc<SinkStats>) {
    let mut b = Batch { buf: String::new(), rows: 0 };
    let mut tick = tokio::time::interval(opts.flush_every);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            m = rx.recv() => match m {
                None => {
                    let _ = write(&ch, table, &opts, &mut b, &stats).await;
                    return;
                }
                Some(Msg::Row(line)) => {
                    b.buf.push_str(&line);
                    b.buf.push('\n');
                    b.rows += 1;
                    if b.rows as usize >= opts.max_rows || b.buf.len() >= opts.max_bytes {
                        let _ = write(&ch, table, &opts, &mut b, &stats).await;
                    }
                }
                Some(Msg::Flush(done)) => {
                    let _ = done.send(write(&ch, table, &opts, &mut b, &stats).await);
                }
            },
            _ = tick.tick() => {
                if b.rows > 0 {
                    let _ = write(&ch, table, &opts, &mut b, &stats).await;
                }
            }
        }
    }
}

async fn write(ch: &ClickHouse, table: &str, opts: &SinkOptions, b: &mut Batch, stats: &SinkStats) -> Result<(), String> {
    if b.rows == 0 {
        return Ok(());
    }
    let token = uuid::Uuid::new_v4().to_string();
    let started = Instant::now();
    let mut delay = Duration::from_millis(250);
    loop {
        match ch.insert_lines(table, b.buf.clone(), &token).await {
            Ok(()) => {
                stats.written.fetch_add(b.rows, Ordering::Relaxed);
                stats.batches.fetch_add(1, Ordering::Relaxed);
                b.buf.clear();
                b.rows = 0;
                return Ok(());
            }
            Err(e) => {
                stats.failed_flushes.fetch_add(1, Ordering::Relaxed);
                if started.elapsed() + delay > opts.retry_for {
                    tracing::error!(table, rows = b.rows, error = %e, "analytics batch dropped");
                    stats.dropped.fetch_add(b.rows, Ordering::Relaxed);
                    b.buf.clear();
                    b.rows = 0;
                    return Err(e.to_string());
                }
                tracing::warn!(table, rows = b.rows, error = %e, "analytics batch failed; retrying");
                tokio::time::sleep(delay).await;
                delay = (delay * 2).min(Duration::from_secs(5));
            }
        }
    }
}
