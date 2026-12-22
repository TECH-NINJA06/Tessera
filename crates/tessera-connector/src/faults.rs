//! Provider fault injection for chaos tests and drills (Phase 3 week 34; spec: "Crash and chaos: ... provider fault
//! injection (403, 429, slow reads)").

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use opendal::ErrorKind;

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Fault {
    /// 403: permanent until cleared; never retried.
    Forbidden,
    /// 429 Too Many Requests: temporary; retried with backoff and slows the budget.
    Throttled,
    /// The provider answers after `Duration`.
    Slow(Duration),
    /// A request timeout: temporary.
    Timeout,
    /// The response body ended early (OpenDAL's content-length check): temporary.
    Truncated,
}

#[derive(Debug)]
struct Rule {
    fault: Fault,
    /// Fire on every `every`-th call this rule sees (1: every call).
    every: u64,
    /// Fire at most this many times (`None`: until cleared).
    remaining: Option<u64>,
    seen: u64,
}

#[derive(Debug, Default)]
pub struct FaultPlan {
    rules: Mutex<Vec<Rule>>,
    calls: AtomicU64,
    injected: AtomicU64,
}

impl FaultPlan {
    /// Inject `fault` on every `every`-th call, at most `times` times.
    pub fn add(&self, fault: Fault, every: u64, times: Option<u64>) -> &Self {
        self.rules.lock().unwrap().push(Rule { fault, every: every.max(1), remaining: times, seen: 0 });
        self
    }

    pub fn clear(&self) {
        self.rules.lock().unwrap().clear();
    }

    /// Provider calls seen, and faults injected.
    pub fn calls(&self) -> u64 {
        self.calls.load(Ordering::Relaxed)
    }

    pub fn injected(&self) -> u64 {
        self.injected.load(Ordering::Relaxed)
    }

    /// Before a provider call: the error to return instead of calling, if any.
    pub(crate) async fn before(&self) -> Option<opendal::Error> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        let (mut delay, mut fail) = (Duration::ZERO, None);
        {
            let mut rules = self.rules.lock().unwrap();
            for r in rules.iter_mut() {
                r.seen += 1;
                if r.remaining == Some(0) || r.seen % r.every != 0 {
                    continue;
                }
                if let Some(n) = r.remaining.as_mut() {
                    *n -= 1;
                }
                self.injected.fetch_add(1, Ordering::Relaxed);
                match r.fault {
                    Fault::Slow(d) => delay += d,
                    f if fail.is_none() => fail = Some(f),
                    _ => {}
                }
            }
        }
        if !delay.is_zero() {
            tokio::time::sleep(delay).await;
        }
        fail.map(|f| match f {
            Fault::Forbidden => opendal::Error::new(ErrorKind::PermissionDenied, "injected fault: 403 Forbidden"),
            Fault::Throttled => opendal::Error::new(ErrorKind::RateLimited, "injected fault: 429 Too Many Requests").set_temporary(),
            Fault::Timeout => opendal::Error::new(ErrorKind::Unexpected, "injected fault: operation timed out").set_temporary(),
            Fault::Truncated => {
                opendal::Error::new(ErrorKind::Unexpected, "injected fault: response body truncated (content length mismatch)").set_temporary()
            }
            Fault::Slow(_) => unreachable!("slow faults only delay"),
        })
    }
}

static PLANS: RwLock<Vec<(String, Arc<FaultPlan>)>> = RwLock::new(Vec::new());

fn norm(s: &str) -> String {
    s.replace('\\', "/").to_ascii_lowercase()
}

/// Register a plan for connections whose root or bucket contains `scope`.
pub fn register(scope: &str) -> Arc<FaultPlan> {
    let plan = Arc::new(FaultPlan::default());
    PLANS.write().unwrap().push((norm(scope), plan.clone()));
    plan
}

pub fn unregister(scope: &str) {
    let scope = norm(scope);
    PLANS.write().unwrap().retain(|(s, _)| *s != scope);
}

/// The plan for a connection with these options, if one is registered.
pub(crate) fn for_options(options: &std::collections::BTreeMap<String, String>) -> Option<Arc<FaultPlan>> {
    let plans = PLANS.read().unwrap();
    if plans.is_empty() {
        return None;
    }
    let target = norm(&[options.get("root"), options.get("bucket")].into_iter().flatten().cloned().collect::<Vec<_>>().join(" "));
    plans.iter().find(|(s, _)| target.contains(s.as_str())).map(|(_, p)| p.clone())
}
