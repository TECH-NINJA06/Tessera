//! Prometheus metrics (spec: "System telemetry ...

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Duration;

pub mod catalog;

pub use catalog::CATALOG;

/// Content type of [`render`]'s output.
pub const CONTENT_TYPE: &str = "text/plain; version=0.0.4; charset=utf-8";

/// Series one family may hold before new label sets fold into `other`.
pub const MAX_SERIES_PER_FAMILY: usize = 500;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Counter,
    Gauge,
    Histogram,
}

impl Kind {
    fn as_str(self) -> &'static str {
        match self {
            Kind::Counter => "counter",
            Kind::Gauge => "gauge",
            Kind::Histogram => "histogram",
        }
    }
}

/// A metric family: name, help, kind, label names and (histograms) bucket bounds.
#[derive(Debug)]
pub struct Family {
    pub name: &'static str,
    pub help: &'static str,
    pub kind: Kind,
    pub labels: &'static [&'static str],
    pub buckets: &'static [f64],
}

/// A value computed at scrape time (collectors, the API's state).
#[derive(Debug, Clone)]
pub struct Sample {
    pub family: &'static Family,
    pub labels: Vec<String>,
    pub value: f64,
}

enum Cell {
    Scalar(AtomicU64),
    Hist { counts: Box<[AtomicU64]>, sum: AtomicU64, count: AtomicU64 },
}

fn add_f64(a: &AtomicU64, v: f64) {
    let _ = a.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |b| Some((f64::from_bits(b) + v).to_bits()));
}

fn load_f64(a: &AtomicU64) -> f64 {
    f64::from_bits(a.load(Ordering::Relaxed))
}

type Key = (&'static str, Vec<String>);
type Collector = (&'static str, fn() -> Vec<Sample>);

struct Registry {
    series: Mutex<BTreeMap<Key, (&'static Family, Arc<Cell>)>>,
    collectors: Mutex<Vec<Collector>>,
}

static REGISTRY: LazyLock<Registry> = LazyLock::new(|| Registry { series: Mutex::new(BTreeMap::new()), collectors: Mutex::new(vec![]) });

fn cell(f: &'static Family, labels: &[&str]) -> Arc<Cell> {
    debug_assert_eq!(labels.len(), f.labels.len(), "{}: label values must match {:?}", f.name, f.labels);
    let mut values: Vec<String> = f.labels.iter().enumerate().map(|(i, _)| labels.get(i).copied().unwrap_or("").to_string()).collect();
    let mut m = REGISTRY.series.lock().unwrap();
    if !m.contains_key(&(f.name, values.clone())) {
        let n = m.range((f.name, vec![])..).take_while(|((name, _), _)| *name == f.name).count();
        if n >= MAX_SERIES_PER_FAMILY {
            values = vec!["other".to_string(); f.labels.len()];
        }
    }
    m.entry((f.name, values))
        .or_insert_with(|| {
            let c = match f.kind {
                Kind::Histogram => Cell::Hist {
                    counts: f.buckets.iter().map(|_| AtomicU64::new(0)).collect(),
                    sum: AtomicU64::new(0f64.to_bits()),
                    count: AtomicU64::new(0),
                },
                _ => Cell::Scalar(AtomicU64::new(0f64.to_bits())),
            };
            (f, Arc::new(c))
        })
        .1
        .clone()
}

/// A counter series. Cheap to clone; keep it to skip the registry lookup.
#[derive(Clone)]
pub struct Counter(Arc<Cell>);

impl Counter {
    pub fn inc(&self) {
        self.add(1.0)
    }
    pub fn add(&self, v: f64) {
        if let Cell::Scalar(a) = &*self.0
            && v > 0.0
        {
            add_f64(a, v)
        }
    }
}

#[derive(Clone)]
pub struct Gauge(Arc<Cell>);

impl Gauge {
    pub fn set(&self, v: f64) {
        if let Cell::Scalar(a) = &*self.0 {
            a.store(v.to_bits(), Ordering::Relaxed)
        }
    }
    pub fn add(&self, v: f64) {
        if let Cell::Scalar(a) = &*self.0 {
            add_f64(a, v)
        }
    }
}

#[derive(Clone)]
pub struct Histogram {
    cell: Arc<Cell>,
    buckets: &'static [f64],
}

impl Histogram {
    pub fn observe(&self, v: f64) {
        if !v.is_finite() {
            return;
        }
        if let Cell::Hist { counts, sum, count } = &*self.cell {
            if let Some(i) = self.buckets.iter().position(|b| v <= *b) {
                counts[i].fetch_add(1, Ordering::Relaxed);
            }
            add_f64(sum, v);
            count.fetch_add(1, Ordering::Relaxed);
        }
    }
}

pub fn counter(f: &'static Family, labels: &[&str]) -> Counter {
    debug_assert_eq!(f.kind, Kind::Counter, "{} is not a counter", f.name);
    Counter(cell(f, labels))
}

pub fn gauge(f: &'static Family, labels: &[&str]) -> Gauge {
    debug_assert_eq!(f.kind, Kind::Gauge, "{} is not a gauge", f.name);
    Gauge(cell(f, labels))
}

pub fn histogram(f: &'static Family, labels: &[&str]) -> Histogram {
    debug_assert_eq!(f.kind, Kind::Histogram, "{} is not a histogram", f.name);
    Histogram { cell: cell(f, labels), buckets: f.buckets }
}

/// Run `f` at every scrape and export its samples (values only known then, such as
/// live quota buckets). Registering the same `id` again is a no-op.
pub fn register_collector(id: &'static str, f: fn() -> Vec<Sample>) {
    let mut c = REGISTRY.collectors.lock().unwrap();
    if !c.iter().any(|(i, _)| *i == id) {
        c.push((id, f));
    }
}

/// Sum of a counter or gauge over the series whose label values satisfy `keep`.
pub fn sum(f: &'static Family, keep: impl Fn(&[String]) -> bool) -> f64 {
    let m = REGISTRY.series.lock().unwrap();
    m.range((f.name, vec![])..)
        .take_while(|((name, _), _)| *name == f.name)
        .filter(|((_, l), _)| keep(l))
        .map(|(_, (_, c))| match &**c {
            Cell::Scalar(a) => load_f64(a),
            Cell::Hist { .. } => 0.0,
        })
        .sum()
}

/// A histogram's (observations at or below `le`, all observations) over the series
/// whose label values satisfy `keep`. `le` should be one of the family's bounds.
pub fn histogram_le(f: &'static Family, le: f64, keep: impl Fn(&[String]) -> bool) -> (f64, f64) {
    let m = REGISTRY.series.lock().unwrap();
    let mut out = (0.0, 0.0);
    for ((_, l), (_, c)) in m.range((f.name, vec![])..).take_while(|((name, _), _)| *name == f.name) {
        if let (true, Cell::Hist { counts, count, .. }) = (keep(l), &**c) {
            out.0 += f.buckets.iter().zip(counts.iter()).filter(|(b, _)| **b <= le).map(|(_, n)| n.load(Ordering::Relaxed) as f64).sum::<f64>();
            out.1 += count.load(Ordering::Relaxed) as f64;
        }
    }
    out
}

fn escape(v: &str) -> String {
    v.replace('\\', "\\\\").replace('"', "\\\"").replace('\n', "\\n")
}

fn label_set(f: &Family, values: &[String], extra: Option<(&str, String)>) -> String {
    let mut parts: Vec<String> = f.labels.iter().zip(values).map(|(k, v)| format!("{k}=\"{}\"", escape(v))).collect();
    if let Some((k, v)) = extra {
        parts.push(format!("{k}=\"{v}\""));
    }
    if parts.is_empty() { String::new() } else { format!("{{{}}}", parts.join(",")) }
}

fn num(v: f64) -> String {
    if v.is_nan() {
        "NaN".into()
    } else if v.is_infinite() {
        if v > 0.0 { "+Inf".into() } else { "-Inf".into() }
    } else {
        format!("{v}")
    }
}

/// The text exposition of every family in [`CATALOG`]: recorded series, collectors'
/// samples and `extra`.
pub fn render_with(extra: &[Sample]) -> String {
    let collectors: Vec<fn() -> Vec<Sample>> = REGISTRY.collectors.lock().unwrap().iter().map(|(_, f)| *f).collect();
    let mut computed: Vec<Sample> = collectors.into_iter().flat_map(|f| f()).collect();
    computed.extend_from_slice(extra);
    let series: Vec<(Key, &'static Family, Arc<Cell>)> =
        REGISTRY.series.lock().unwrap().iter().map(|(k, (f, c))| (k.clone(), *f, c.clone())).collect();
    let mut out = String::new();
    for f in CATALOG {
        let _ = writeln!(out, "# HELP {} {}\n# TYPE {} {}", f.name, f.help, f.name, f.kind.as_str());
        for ((_, values), _, c) in series.iter().filter(|((name, _), _, _)| *name == f.name) {
            match &**c {
                Cell::Scalar(a) => {
                    let _ = writeln!(out, "{}{} {}", f.name, label_set(f, values, None), num(load_f64(a)));
                }
                Cell::Hist { counts, sum, count } => {
                    let mut acc = 0u64;
                    for (b, n) in f.buckets.iter().zip(counts.iter()) {
                        acc += n.load(Ordering::Relaxed);
                        let _ = writeln!(out, "{}_bucket{} {acc}", f.name, label_set(f, values, Some(("le", num(*b)))));
                    }
                    let total = count.load(Ordering::Relaxed);
                    let _ = writeln!(out, "{}_bucket{} {total}", f.name, label_set(f, values, Some(("le", "+Inf".into()))));
                    let _ = writeln!(out, "{}_sum{} {}", f.name, label_set(f, values, None), num(load_f64(sum)));
                    let _ = writeln!(out, "{}_count{} {total}", f.name, label_set(f, values, None));
                }
            }
        }
        for s in computed.iter().filter(|s| s.family.name == f.name) {
            let _ = writeln!(out, "{}{} {}", f.name, label_set(f, &s.labels, None), num(s.value));
        }
    }
    out
}

pub fn render() -> String {
    render_with(&[])
}

/// Every sample name this code can export (histograms: `_bucket`, `_sum`, `_count`).
pub fn exported_names() -> Vec<String> {
    CATALOG
        .iter()
        .flat_map(|f| match f.kind {
            Kind::Histogram => vec![format!("{}_bucket", f.name), format!("{}_sum", f.name), format!("{}_count", f.name)],
            _ => vec![f.name.to_string()],
        })
        .collect()
}

/// The family named `name` (histograms also by their `_bucket`/`_sum`/`_count` names).
pub fn family(name: &str) -> Option<&'static Family> {
    CATALOG.iter().copied().find(|f| {
        f.name == name || (f.kind == Kind::Histogram && ["_bucket", "_sum", "_count"].iter().any(|s| name.strip_suffix(s) == Some(f.name)))
    })
}

/// Constant-time comparison for the scrape key.
pub fn key_matches(presented: &str, key: &str) -> bool {
    let (a, b) = (presented.as_bytes(), key.as_bytes());
    a.len() == b.len() && a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

/// Is `authorization` (a header value) `Bearer <key>`?
pub fn bearer_ok(authorization: Option<&str>, key: &str) -> bool {
    authorization.and_then(|v| v.strip_prefix("Bearer ")).is_some_and(|p| key_matches(p.trim(), key))
}

/// Serve `GET /_metrics` (and `GET /healthz`) on `addr` from a background thread, for processes without an HTTP
/// server (workers). With `key`, scrapes must send `Authorization: Bearer <key>`. Returns the bound address.
pub fn serve(addr: SocketAddr, key: Option<String>) -> std::io::Result<SocketAddr> {
    let listener = TcpListener::bind(addr)?;
    let local = listener.local_addr()?;
    std::thread::Builder::new().name("tessera-metrics".into()).spawn(move || {
        for stream in listener.incoming().flatten() {
            let _ = answer(stream, key.as_deref());
        }
    })?;
    Ok(local)
}

fn answer(mut s: TcpStream, key: Option<&str>) -> std::io::Result<()> {
    s.set_read_timeout(Some(Duration::from_secs(2)))?;
    let mut buf = vec![0u8; 8192];
    let mut n = 0;
    while n < buf.len() {
        let r = s.read(&mut buf[n..])?;
        if r == 0 {
            break;
        }
        n += r;
        if buf[..n].windows(4).any(|w| w == b"\r\n\r\n") {
            break;
        }
    }
    let req = String::from_utf8_lossy(&buf[..n]);
    let mut lines = req.split("\r\n");
    let first = lines.next().unwrap_or("");
    let path = first.split(' ').nth(1).unwrap_or("");
    let auth = lines.find_map(|l| l.split_once(':').filter(|(k, _)| k.eq_ignore_ascii_case("authorization")).map(|(_, v)| v.trim().to_string()));
    let (status, ctype, body) = match path {
        "/healthz" => ("200 OK", "text/plain", "ok".to_string()),
        "/_metrics" | "/metrics" if key.is_none_or(|k| bearer_ok(auth.as_deref(), k)) => ("200 OK", CONTENT_TYPE, render()),
        "/_metrics" | "/metrics" => ("401 Unauthorized", "text/plain", "missing or wrong metrics key".into()),
        _ => ("404 Not Found", "text/plain", "not found".into()),
    };
    write!(s, "HTTP/1.1 {status}\r\nContent-Type: {ctype}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len())?;
    s.flush()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::*;

    #[test]
    fn counters_histograms_and_exposition() {
        counter(&HTTP_REQUESTS, &["api", "ok"]).inc();
        counter(&HTTP_REQUESTS, &["api", "ok"]).add(2.0);
        let h = histogram(&WEBHOOK_LATENCY, &[]);
        for v in [0.5, 3.0, 59.0, 61.0] {
            h.observe(v);
        }
        assert_eq!(sum(&HTTP_REQUESTS, |l| l[0] == "api" && l[1] == "ok"), 3.0);
        assert_eq!(histogram_le(&WEBHOOK_LATENCY, 60.0, |_| true), (3.0, 4.0));
        let text = render();
        assert!(text.contains("tessera_http_requests_total{class=\"api\",outcome=\"ok\"} 3"), "{text}");
        assert!(text.contains("tessera_webhook_delivery_latency_seconds_bucket{le=\"60\"} 3"));
        assert!(text.contains("tessera_webhook_delivery_latency_seconds_bucket{le=\"+Inf\"} 4"));
        assert!(text.contains("tessera_webhook_delivery_latency_seconds_count 4"));
        assert!(exported_names().iter().any(|n| n == "tessera_fast_start_ratio_bucket"));
        assert_eq!(family("tessera_fast_start_ratio_count").map(|f| f.name), Some("tessera_fast_start_ratio"));
    }

    #[test]
    fn catalog_is_well_formed() {
        let mut names = std::collections::HashSet::new();
        for f in CATALOG {
            assert!(names.insert(f.name), "{} declared twice", f.name);
            assert!(f.name.starts_with("tessera_"), "{}", f.name);
            assert_eq!(f.kind == Kind::Counter, f.name.ends_with("_total"), "{}: counters (only) end in _total", f.name);
            assert_eq!(f.kind == Kind::Histogram, !f.buckets.is_empty(), "{}", f.name);
            assert!(f.buckets.windows(2).all(|w| w[0] < w[1]), "{}: buckets ascend", f.name);
            for l in f.labels {
                assert!(!["tenant", "tenant_id", "asset", "connection", "user"].contains(l), "{}: unbounded label {l}", f.name);
            }
        }
    }

    #[test]
    fn cardinality_is_bounded() {
        for i in 0..(MAX_SERIES_PER_FAMILY + 50) {
            counter(&ANALYTICS_FAILED_FLUSHES, &[&format!("t{i}")]).inc();
        }
        let n = render().lines().filter(|l| l.starts_with("tessera_analytics_failed_flushes_total{")).count();
        assert!(n <= MAX_SERIES_PER_FAMILY + 1, "{n}");
        assert!(sum(&ANALYTICS_FAILED_FLUSHES, |l| l[0] == "other") >= 50.0);
    }

    #[test]
    fn worker_endpoint_requires_the_key() {
        let addr = serve("127.0.0.1:0".parse().unwrap(), Some("k3y".into())).unwrap();
        let get = |auth: Option<&str>| {
            let mut s = TcpStream::connect(addr).unwrap();
            let h = auth.map(|a| format!("Authorization: {a}\r\n")).unwrap_or_default();
            write!(s, "GET /_metrics HTTP/1.1\r\nHost: x\r\n{h}\r\n").unwrap();
            let mut out = String::new();
            s.read_to_string(&mut out).unwrap();
            out
        };
        assert!(get(None).starts_with("HTTP/1.1 401"));
        assert!(get(Some("Bearer nope")).starts_with("HTTP/1.1 401"));
        let ok = get(Some("Bearer k3y"));
        assert!(ok.starts_with("HTTP/1.1 200") && ok.contains("# TYPE tessera_http_requests_total counter"), "{ok}");
    }
}
