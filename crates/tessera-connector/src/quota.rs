//! Quota budgets (spec: "What Tessera builds on top of OpenDAL").

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};

/// What a bucket counts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Meter {
    /// One unit per API call.
    Requests,
    /// Provider quota units (e.g. Google Drive: a `files.download` costs 200).
    QuotaUnits,
    /// Bytes transferred (e.g. Drive's 1 TiB/day project egress limit).
    Bytes,
}

/// What a single call costs, in every meter. Each bucket reads the meter it counts.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct Spend {
    pub requests: f64,
    pub quota_units: f64,
    pub bytes: f64,
}

impl Spend {
    pub fn request() -> Self {
        Spend {
            requests: 1.0,
            ..Default::default()
        }
    }
    pub fn with_bytes(mut self, bytes: u64) -> Self {
        self.bytes = bytes as f64;
        self
    }
    pub fn with_quota_units(mut self, units: f64) -> Self {
        self.quota_units = units;
        self
    }
    fn amount(&self, meter: Meter) -> f64 {
        match meter {
            Meter::Requests => self.requests,
            Meter::QuotaUnits => self.quota_units,
            Meter::Bytes => self.bytes,
        }
    }
}

/// Config for one bucket.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BucketConfig {
    pub name: String,
    pub meter: Meter,
    /// Sustained refill rate, units per second.
    pub rate_per_sec: f64,
    /// Bucket capacity (maximum burst).
    pub burst: f64,
}

/// Per-connection quota config (list of buckets the connection spends from).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QuotaConfig {
    pub buckets: Vec<BucketConfig>,
}

impl QuotaConfig {
    /// Conservative defaults per provider. Real limits come from Phase 0 measurements
    /// (E7 for Drive) and are expected to be tuned per tenant.
    pub fn default_for(scheme: &str) -> QuotaConfig {
        let b = |name: &str, meter, rate, burst| BucketConfig {
            name: name.to_string(),
            meter,
            rate_per_sec: rate,
            burst,
        };
        let buckets = match scheme {
            // Drive: 1,000,000 units/min/project and 325,000/user (spec, Dec 2026). One connection is one user; keep
            // well under the per-user share. Per connection (one connection is one user).
            "gdrive" => vec![
                b("gdrive.requests", Meter::Requests, 50.0, 100.0),
                b(
                    "gdrive.user_units",
                    Meter::QuotaUnits,
                    325_000.0 / 60.0 * 0.5,
                    20_000.0,
                ),
            ],
            "onedrive" | "dropbox" => vec![b(
                &format!("{scheme}.requests"),
                Meter::Requests,
                20.0,
                50.0,
            )],
            "fs" | "memory" => vec![b(
                &format!("{scheme}.requests"),
                Meter::Requests,
                100_000.0,
                100_000.0,
            )],
            // Object stores: S3 allows ~5,500 GET/s per prefix; stay far below.
            _ => vec![b(
                &format!("{scheme}.requests"),
                Meter::Requests,
                500.0,
                1_000.0,
            )],
        };
        QuotaConfig { buckets }
    }
}

/// Buckets shared by every connection in this process that names them: Drive's per-OAuth-project and per-tenant
/// budgets (spec: "Token buckets per provider, per OAuth project, per tenant and per file").
pub fn shared(name: &str, make: impl FnOnce() -> BucketConfig) -> Arc<QuotaBudget> {
    static SHARED: Mutex<Option<std::collections::HashMap<String, Arc<QuotaBudget>>>> = Mutex::new(None);
    let mut m = SHARED.lock().unwrap();
    m.get_or_insert_with(Default::default)
        .entry(name.to_string())
        .or_insert_with(|| Arc::new(QuotaBudget::new(make())))
        .clone()
}

/// Drive's project-wide budgets for an OAuth client, and the tenant's share of it. Projects get 1,000,000 units per
/// minute (spend up to 80%) and are budgeted 1 TiB of egress per day as if Google enforced it;
pub fn drive_project_buckets(client_id: &str, tenant: &str) -> Vec<Arc<QuotaBudget>> {
    use sha2::Digest;
    let project = hex::encode(&sha2::Sha256::digest(client_id.as_bytes())[..6]);
    let units = 1_000_000.0 / 60.0;
    let cfg = |name: String, meter, rate: f64, burst: f64| BucketConfig { name, meter, rate_per_sec: rate, burst };
    vec![
        shared(&format!("gdrive.project:{project}.units"), || {
            cfg(format!("gdrive.project:{project}.units"), Meter::QuotaUnits, units * 0.8, 100_000.0)
        }),
        shared(&format!("gdrive.project:{project}.egress_bytes"), || {
            cfg(
                format!("gdrive.project:{project}.egress_bytes"),
                Meter::Bytes,
                (1u64 << 40) as f64 / 86_400.0,
                8.0 * (1u64 << 30) as f64,
            )
        }),
        shared(&format!("gdrive.project:{project}.tenant:{tenant}"), || {
            cfg(format!("gdrive.project:{project}.tenant:{tenant}"), Meter::QuotaUnits, units * 0.25, 50_000.0)
        }),
    ]
}

#[derive(Debug)]
struct BucketState {
    tokens: f64,
    rate: f64,
    last: Instant,
    throttle_events: u64,
    spent: f64,
}

/// One token bucket with AIMD rate adaptation.
#[derive(Debug)]
pub struct QuotaBudget {
    cfg: BucketConfig,
    /// The rate never drops below this fraction of the configured rate.
    floor_frac: f64,
    state: Mutex<BucketState>,
    metrics: BudgetMetrics,
}

/// A budget's class for metric labels: its name with ids (`:<id>` segments) removed, so `gdrive.project:ab12.tenant:<uuid>` is
/// `gdrive.project.tenant` (spec: "quota burn per budget", with bounded cardinality).
pub fn budget_class(name: &str) -> String {
    let mut out = String::with_capacity(name.len());
    let mut skipping = false;
    for c in name.chars() {
        match c {
            ':' => skipping = true,
            '.' => {
                skipping = false;
                out.push('.');
            }
            c if !skipping => out.push(c),
            _ => {}
        }
    }
    out
}

fn meter_name(m: Meter) -> &'static str {
    match m {
        Meter::Requests => "requests",
        Meter::QuotaUnits => "quota_units",
        Meter::Bytes => "bytes",
    }
}

struct BudgetMetrics {
    spent: tessera_metrics::Counter,
    throttled: tessera_metrics::Counter,
}

impl std::fmt::Debug for BudgetMetrics {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("BudgetMetrics")
    }
}

/// Live budgets, for the scrape-time gauges (configured rate, drawdown).
static LIVE: Mutex<Vec<std::sync::Weak<QuotaBudget>>> = Mutex::new(Vec::new());

fn track(b: &Arc<QuotaBudget>) {
    let mut live = LIVE.lock().unwrap();
    if live.len() > 4096 {
        live.retain(|w| w.strong_count() > 0);
    }
    live.push(Arc::downgrade(b));
    tessera_metrics::register_collector("quota", collect);
}

fn collect() -> Vec<tessera_metrics::Sample> {
    use std::collections::BTreeMap;
    let live: Vec<Arc<QuotaBudget>> = {
        let mut l = LIVE.lock().unwrap();
        l.retain(|w| w.strong_count() > 0);
        l.iter().filter_map(|w| w.upgrade()).collect()
    };
    let mut rate: BTreeMap<(String, &'static str), f64> = BTreeMap::new();
    let mut drawdown: BTreeMap<String, f64> = BTreeMap::new();
    let mut seen = std::collections::HashSet::new();
    for b in live {
        // A shared bucket is in many sets: count it once.
        if !seen.insert(Arc::as_ptr(&b) as usize) {
            continue;
        }
        let s = b.snapshot();
        let class = budget_class(&s.name);
        *rate.entry((class.clone(), meter_name(s.meter))).or_default() += s.configured_rate;
        let d = if s.capacity > 0.0 { (1.0 - s.tokens / s.capacity).clamp(0.0, 1.0) } else { 0.0 };
        let e = drawdown.entry(class).or_default();
        *e = e.max(d);
    }
    use tessera_metrics::catalog::{QUOTA_DRAWDOWN, QUOTA_RATE};
    let mut out: Vec<_> = rate
        .into_iter()
        .map(|((b, m), v)| tessera_metrics::Sample { family: &QUOTA_RATE, labels: vec![b, m.to_string()], value: v })
        .collect();
    out.extend(drawdown.into_iter().map(|(b, v)| tessera_metrics::Sample { family: &QUOTA_DRAWDOWN, labels: vec![b], value: v }));
    out
}

/// Point-in-time view of a bucket, for health endpoints and reports.
#[derive(Debug, Clone, Serialize)]
pub struct BudgetSnapshot {
    pub name: String,
    pub meter: Meter,
    pub tokens: f64,
    pub capacity: f64,
    pub configured_rate: f64,
    pub current_rate: f64,
    pub throttle_events: u64,
    pub spent: f64,
}

impl QuotaBudget {
    pub fn new(cfg: BucketConfig) -> Self {
        let now = Instant::now();
        let class = budget_class(&cfg.name);
        let metrics = BudgetMetrics {
            spent: tessera_metrics::counter(&tessera_metrics::catalog::QUOTA_SPENT, &[&class, meter_name(cfg.meter)]),
            throttled: tessera_metrics::counter(&tessera_metrics::catalog::QUOTA_THROTTLED, &[&class]),
        };
        QuotaBudget {
            metrics,
            state: Mutex::new(BucketState {
                tokens: cfg.burst,
                rate: cfg.rate_per_sec,
                last: now,
                throttle_events: 0,
                spent: 0.0,
            }),
            cfg,
            floor_frac: 0.05,
        }
    }

    pub fn name(&self) -> &str {
        &self.cfg.name
    }

    fn refill(&self, s: &mut BucketState, now: Instant) {
        let dt = now.saturating_duration_since(s.last).as_secs_f64();
        s.tokens = (s.tokens + dt * s.rate).min(self.cfg.burst);
        s.last = now;
    }

    /// Spend `spend`'s amount for this bucket's meter, or return how long to wait.
    fn try_take(&self, spend: &Spend, now: Instant) -> Result<f64, Duration> {
        let amount = spend.amount(self.cfg.meter);
        if amount <= 0.0 {
            return Ok(0.0);
        }
        let mut s = self.state.lock().unwrap();
        self.refill(&mut s, now);
        // A single call larger than the whole bucket is allowed once the bucket is
        // full; otherwise a large range read could never run.
        let need = amount.min(self.cfg.burst);
        if s.tokens >= need {
            s.tokens -= amount;
            s.spent += amount;
            Ok(amount)
        } else {
            let deficit = need - s.tokens;
            Err(Duration::from_secs_f64(deficit / s.rate.max(1e-9)))
        }
    }

    fn give_back(&self, amount: f64) {
        let mut s = self.state.lock().unwrap();
        s.tokens = (s.tokens + amount).min(self.cfg.burst);
        s.spent -= amount;
    }

    /// The provider said slow down (HTTP 429, or 403 rateLimitExceeded).
    /// Halve the refill rate and drain the bucket so the next calls wait.
    pub fn on_throttled(&self) {
        let mut s = self.state.lock().unwrap();
        s.rate = (s.rate * 0.5).max(self.cfg.rate_per_sec * self.floor_frac);
        s.tokens = s.tokens.min(0.0);
        s.throttle_events += 1;
        self.metrics.throttled.inc();
    }

    /// A call succeeded: recover 1% of the configured rate, up to the configured rate.
    pub fn on_success(&self) {
        let mut s = self.state.lock().unwrap();
        s.rate = (s.rate + self.cfg.rate_per_sec * 0.01).min(self.cfg.rate_per_sec);
    }

    pub fn snapshot(&self) -> BudgetSnapshot {
        let mut s = self.state.lock().unwrap();
        self.refill(&mut s, Instant::now());
        BudgetSnapshot {
            name: self.cfg.name.clone(),
            meter: self.cfg.meter,
            tokens: s.tokens,
            capacity: self.cfg.burst,
            configured_rate: self.cfg.rate_per_sec,
            current_rate: s.rate,
            throttle_events: s.throttle_events,
            spent: s.spent,
        }
    }
}

/// Returned when a call could not spend within its deadline.
#[derive(Debug, Clone, thiserror::Error)]
#[error("quota budget {budget} exhausted; retry after {retry_after:?}")]
pub struct QuotaExhausted {
    pub budget: String,
    pub retry_after: Duration,
}

/// The ordered set of buckets one call spends from (provider, OAuth project,
/// tenant, file...). Spending is all-or-nothing.
#[derive(Debug, Clone, Default)]
pub struct BudgetSet {
    buckets: Vec<Arc<QuotaBudget>>,
}

impl BudgetSet {
    pub fn new(buckets: Vec<Arc<QuotaBudget>>) -> Self {
        buckets.iter().for_each(track);
        BudgetSet { buckets }
    }

    pub fn from_config(cfg: &QuotaConfig) -> Self {
        BudgetSet::new(
            cfg.buckets
                .iter()
                .cloned()
                .map(|b| Arc::new(QuotaBudget::new(b)))
                .collect(),
        )
    }

    /// A new set that also spends from `extra` (e.g. a per-tenant or per-file bucket).
    pub fn with(&self, extra: Arc<QuotaBudget>) -> Self {
        track(&extra);
        let mut buckets = self.buckets.clone();
        buckets.push(extra);
        BudgetSet { buckets }
    }

    /// All-or-nothing spend. On failure nothing is deducted and the longest wait
    /// among the blocking buckets is returned.
    pub fn try_spend(&self, spend: &Spend) -> Result<(), QuotaExhausted> {
        let now = Instant::now();
        let mut taken: Vec<(usize, f64)> = Vec::with_capacity(self.buckets.len());
        for (i, b) in self.buckets.iter().enumerate() {
            match b.try_take(spend, now) {
                Ok(amount) => taken.push((i, amount)),
                Err(wait) => {
                    for (j, amount) in taken {
                        self.buckets[j].give_back(amount);
                    }
                    return Err(QuotaExhausted {
                        budget: b.name().to_string(),
                        retry_after: wait,
                    });
                }
            }
        }
        for (i, amount) in taken {
            self.buckets[i].metrics.spent.add(amount);
        }
        Ok(())
    }

    /// Wait (without busy-looping) until the spend fits, or give up after `max_wait`.
    pub async fn spend(&self, spend: &Spend, max_wait: Duration) -> Result<(), QuotaExhausted> {
        let deadline = Instant::now() + max_wait;
        loop {
            match self.try_spend(spend) {
                Ok(()) => return Ok(()),
                Err(e) => {
                    let now = Instant::now();
                    if now + e.retry_after > deadline {
                        tessera_metrics::counter(&tessera_metrics::catalog::QUOTA_EXHAUSTED, &[&budget_class(&e.budget)]).inc();
                        return Err(e);
                    }
                    tokio::time::sleep(e.retry_after.max(Duration::from_millis(1))).await;
                }
            }
        }
    }

    pub fn on_throttled(&self) {
        self.buckets.iter().for_each(|b| b.on_throttled());
    }

    pub fn on_success(&self) {
        self.buckets.iter().for_each(|b| b.on_success());
    }

    pub fn snapshots(&self) -> Vec<BudgetSnapshot> {
        self.buckets.iter().map(|b| b.snapshot()).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bucket(name: &str, meter: Meter, rate: f64, burst: f64) -> Arc<QuotaBudget> {
        Arc::new(QuotaBudget::new(BucketConfig {
            name: name.into(),
            meter,
            rate_per_sec: rate,
            burst,
        }))
    }

    /// Week 35: quota burn per budget, with ids stripped from the label.
    #[test]
    fn budget_metrics_are_bounded_classes() {
        assert_eq!(budget_class("gdrive.project:ab12cd.tenant:0190-uuid"), "gdrive.project.tenant");
        assert_eq!(budget_class("gdrive.project:ab12cd.units"), "gdrive.project.units");
        assert_eq!(budget_class("s3.requests"), "s3.requests");
        let set = BudgetSet::new(vec![bucket("w35.test:xyz.requests", Meter::Requests, 10.0, 4.0)]);
        for _ in 0..3 {
            set.try_spend(&Spend::request()).unwrap();
        }
        set.on_throttled();
        use tessera_metrics::catalog::*;
        assert_eq!(tessera_metrics::sum(&QUOTA_SPENT, |l| l[0] == "w35.test.requests"), 3.0);
        assert_eq!(tessera_metrics::sum(&QUOTA_THROTTLED, |l| l[0] == "w35.test.requests"), 1.0);
        let text = tessera_metrics::render();
        assert!(text.contains("tessera_quota_configured_rate{budget=\"w35.test.requests\",meter=\"requests\"} 10"), "{text}");
        let drawdown: f64 = text
            .lines()
            .find_map(|l| l.strip_prefix("tessera_quota_drawdown_ratio{budget=\"w35.test.requests\"} "))
            .and_then(|v| v.parse().ok())
            .unwrap();
        assert!(drawdown > 0.9, "throttling drains the bucket: {drawdown}");
        drop(set);
    }

    #[test]
    fn spends_until_empty_then_reports_wait() {
        let set = BudgetSet::new(vec![bucket("r", Meter::Requests, 10.0, 3.0)]);
        for _ in 0..3 {
            set.try_spend(&Spend::request()).unwrap();
        }
        let err = set.try_spend(&Spend::request()).unwrap_err();
        assert_eq!(err.budget, "r");
        assert!(err.retry_after > Duration::ZERO && err.retry_after <= Duration::from_millis(110));
    }

    #[test]
    fn all_or_nothing_across_buckets() {
        let req = bucket("req", Meter::Requests, 1.0, 10.0);
        let bytes = bucket("bytes", Meter::Bytes, 1.0, 100.0);
        let set = BudgetSet::new(vec![req.clone(), bytes.clone()]);
        // Request bucket has room; byte bucket does not (after the first 100).
        set.try_spend(&Spend::request().with_bytes(100)).unwrap();
        assert!(set.try_spend(&Spend::request().with_bytes(50)).is_err());
        // The failed spend must not have consumed a request token.
        let tokens = req.snapshot().tokens;
        assert!((tokens - 9.0).abs() < 0.01, "request tokens were {tokens}");
    }

    #[test]
    fn throttle_halves_rate_and_success_recovers() {
        let b = bucket("x", Meter::Requests, 100.0, 100.0);
        b.on_throttled();
        assert_eq!(b.snapshot().current_rate, 50.0);
        assert!(b.snapshot().tokens <= 0.01);
        b.on_throttled();
        assert_eq!(b.snapshot().current_rate, 25.0);
        for _ in 0..10 {
            b.on_success();
        }
        assert!((b.snapshot().current_rate - 35.0).abs() < 1e-9);
        // Rate never drops below the 5% floor.
        for _ in 0..20 {
            b.on_throttled();
        }
        assert_eq!(b.snapshot().current_rate, 5.0);
    }

    #[test]
    fn drive_project_buckets_are_shared() {
        let a = drive_project_buckets("client-a", "t1");
        let b = drive_project_buckets("client-a", "t2");
        let c = drive_project_buckets("client-b", "t1");
        assert!(Arc::ptr_eq(&a[0], &b[0]), "one project bucket for every tenant of a client");
        assert!(!Arc::ptr_eq(&a[2], &b[2]), "each tenant has its own share");
        assert!(!Arc::ptr_eq(&a[0], &c[0]), "another client is another project");
        let set = BudgetSet::new(vec![]).with(a[0].clone());
        set.try_spend(&Spend::request().with_quota_units(10.0)).unwrap();
        assert!(b[0].snapshot().spent >= 10.0);
    }

    #[test]
    fn oversized_spend_allowed_when_full() {
        let set = BudgetSet::new(vec![bucket("bytes", Meter::Bytes, 10.0, 100.0)]);
        set.try_spend(&Spend::default().with_bytes(1_000)).unwrap();
        assert!(set.try_spend(&Spend::default().with_bytes(1)).is_err());
    }

    #[tokio::test]
    async fn spend_waits_then_succeeds() {
        let set = BudgetSet::new(vec![bucket("r", Meter::Requests, 100.0, 1.0)]);
        set.try_spend(&Spend::request()).unwrap();
        let t = Instant::now();
        set.spend(&Spend::request(), Duration::from_secs(1))
            .await
            .unwrap();
        assert!(t.elapsed() >= Duration::from_millis(5));
    }

    #[tokio::test]
    async fn spend_gives_up_after_deadline() {
        let set = BudgetSet::new(vec![bucket("r", Meter::Requests, 0.1, 1.0)]);
        set.try_spend(&Spend::request()).unwrap();
        assert!(
            set.spend(&Spend::request(), Duration::from_millis(20))
                .await
                .is_err()
        );
    }
}
