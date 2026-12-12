//! Per-origin request budget (spec: "per-connection origin budgets, serve-stale on
//! budget exhaustion"): a token bucket. Viewer-driven fetches may wait a bounded time
//! for a token; prefetches only take a token that is free right now, so read-ahead
//! never competes with viewers for a scarce budget.

use std::sync::Mutex;
use std::time::{Duration, Instant};

#[derive(Debug)]
pub struct Budget {
    /// Tokens per second.
    rate: f64,
    burst: f64,
    state: Mutex<(f64, Instant)>,
}

impl Budget {
    pub fn new(rate_per_s: f64, burst: f64) -> Self {
        Budget {
            rate: rate_per_s.max(0.001),
            burst: burst.max(1.0),
            state: Mutex::new((burst.max(1.0), Instant::now())),
        }
    }

    fn refill(&self, s: &mut (f64, Instant)) {
        let now = Instant::now();
        s.0 = (s.0 + now.duration_since(s.1).as_secs_f64() * self.rate).min(self.burst);
        s.1 = now;
    }

    /// Take a token if one is available now.
    pub fn try_take(&self) -> bool {
        let mut s = self.state.lock().unwrap();
        self.refill(&mut s);
        if s.0 >= 1.0 {
            s.0 -= 1.0;
            true
        } else {
            false
        }
    }

    /// Take a token, waiting at most `max_wait`. Waiters are not strictly FIFO, but
    /// each waits only for the time its token needs at the configured rate.
    pub async fn take(&self, max_wait: Duration) -> bool {
        let deadline = Instant::now() + max_wait;
        loop {
            let wait = {
                let mut s = self.state.lock().unwrap();
                self.refill(&mut s);
                if s.0 >= 1.0 {
                    s.0 -= 1.0;
                    return true;
                }
                Duration::from_secs_f64((1.0 - s.0) / self.rate)
            };
            let now = Instant::now();
            if now + wait > deadline {
                return false;
            }
            tokio::time::sleep(wait.max(Duration::from_millis(1))).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn bucket_limits_rate() {
        let b = Budget::new(100.0, 5.0);
        let mut got = 0;
        for _ in 0..10 {
            if b.try_take() {
                got += 1;
            }
        }
        assert_eq!(got, 5, "burst only");
        let t = Instant::now();
        assert!(b.take(Duration::from_millis(200)).await);
        assert!(t.elapsed() >= Duration::from_millis(5));
        let slow = Budget::new(1.0, 1.0);
        assert!(slow.try_take());
        assert!(!slow.take(Duration::from_millis(50)).await, "would need ~1 s");
    }
}
