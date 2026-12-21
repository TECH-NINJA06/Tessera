//! OpenTelemetry traces (spec: "System telemetry: OpenTelemetry traces across API,
//! workflow, worker and shield; one trace per job and a sampled trace per playback
//! session"; Phase 3 week 30: "Pinned tenant's jobs and cache never leave its region
//! (verified by trace)").
//!
//! Spans are `tracing` spans exported through `tracing-opentelemetry`. Every
//! exported span carries `tenant`, `region` and `node`, and job spans `job`:
//!
//! - **One trace per job:** the trace id *is* the job id (the revision id for a
//!   revision graph, the job row id for a rung job). The API, the workflow engine and
//!   every worker activity derive the same parent from it, so all of a job's spans
//!   join one trace on any node, with nothing to carry through Temporal.
//! - **Playback:** the edge derives a trace from the playback session (its derived
//!   token, issued with the entry manifest) and samples it ([`session_context`]); the shield joins it through the W3C
//!   `traceparent` header the edge sends ([`traceparent`], [`parse_traceparent`]).
//!
//! Only spans made here are exported, and only within a job or sampled session
//! (parent-based sampling, roots off). Export: OTLP/HTTP with the `otlp` feature and
//! `OTEL_EXPORTER_OTLP_ENDPOINT` set; nothing otherwise. Tests collect in memory
//! (`testing` feature).

use opentelemetry::trace::{SpanContext, SpanId, TraceContextExt, TraceFlags, TraceId, TraceState, TracerProvider as _};
use opentelemetry::{Context, KeyValue};
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::trace::{Sampler, SdkTracerProvider};
use sha2::{Digest, Sha256};
use tracing::Span;
use tracing_opentelemetry::OpenTelemetrySpanExt;
use tracing_subscriber::Layer;
use tracing_subscriber::filter::{EnvFilter, dynamic_filter_fn};
use tracing::subscriber::Interest;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;
use uuid::Uuid;

/// The target every exported span has; other spans stay local.
pub const TARGET: &str = "tessera_telemetry";

/// W3C trace-context header between the edge and the shield.
pub const TRACEPARENT: &str = "traceparent";

fn remote(trace: TraceId, span: SpanId, sampled: bool) -> Context {
    let flags = if sampled { TraceFlags::SAMPLED } else { TraceFlags::default() };
    Context::new().with_remote_span_context(SpanContext::new(trace, span, flags, true, TraceState::NONE))
}

/// The parent of every span of job `job`: trace id = the job id, always sampled.
pub fn job_context(job: Uuid) -> Context {
    let b = job.as_bytes();
    let span = u64::from_be_bytes(b[8..16].try_into().expect("8 bytes")) | 1;
    remote(TraceId::from_bytes(*b), SpanId::from(span), true)
}

/// The trace id of job `job` (lowercase hex), as exported.
pub fn job_trace_id(job: Uuid) -> String {
    TraceId::from_bytes(*job.as_bytes()).to_string()
}

/// The parent of a playback session's spans; sampled for a `rate` share of sessions
/// (the same sessions on every node: the decision is a hash of the session key).
pub fn session_context(session: &str, rate: f64) -> Context {
    let h = Sha256::digest(session.as_bytes());
    let trace = TraceId::from_bytes(h[..16].try_into().expect("16 bytes"));
    let span = SpanId::from(u64::from_be_bytes(h[16..24].try_into().expect("8 bytes")) | 1);
    let draw = u64::from_be_bytes(h[24..32].try_into().expect("8 bytes")) as f64 / u64::MAX as f64;
    remote(trace, span, draw < rate)
}

/// The trace id of a playback session (lowercase hex), as exported.
pub fn session_trace_id(session: &str) -> String {
    session_context(session, 1.0).span().span_context().trace_id().to_string()
}

/// A span named `name` in the trace of `parent`, with the attributes every
/// Tessera span carries. `job` is `None` outside jobs (playback).
pub fn span(name: &str, parent: Context, tenant: Uuid, job: Option<Uuid>, region: &str, node: &str) -> Span {
    let s = tracing::info_span!(
        target: TARGET, "tessera",
        otel.name = name,
        tenant = %tenant,
        job = job.map(|j| j.to_string()),
        region = if region.is_empty() { "none" } else { region },
        node = node,
        cache = tracing::field::Empty,
        outcome = tracing::field::Empty,
    );
    let _ = s.set_parent(parent);
    s
}

/// A span of job `job` (see [`job_context`]).
pub fn job_span(name: &str, job: Uuid, tenant: Uuid, region: &str, node: &str) -> Span {
    span(name, job_context(job), tenant, Some(job), region, node)
}

/// `00-<trace>-<span>-<flags>` of `span`, for a downstream request.
pub fn traceparent(span: &Span) -> Option<String> {
    let cx = span.context();
    let sc = cx.span().span_context().clone();
    sc.is_valid()
        .then(|| format!("00-{}-{}-{:02x}", sc.trace_id(), sc.span_id(), sc.trace_flags().to_u8()))
}

/// The remote parent named by a `traceparent` header.
pub fn parse_traceparent(v: &str) -> Option<Context> {
    let mut p = v.trim().split('-');
    let (ver, trace, span, flags) = (p.next()?, p.next()?, p.next()?, p.next()?);
    if ver != "00" || trace.len() != 32 || span.len() != 16 || flags.len() != 2 {
        return None;
    }
    let trace = TraceId::from_hex(trace).ok().filter(|t| *t != TraceId::INVALID)?;
    let span = SpanId::from_hex(span).ok().filter(|s| *s != SpanId::INVALID)?;
    let sampled = u8::from_str_radix(flags, 16).ok()? & 1 == 1;
    Some(remote(trace, span, sampled))
}

/// Exports only this crate's spans, and only inside a sampled job or session.
#[cfg_attr(not(any(feature = "otlp", feature = "testing")), allow(dead_code))]
fn provider(service: &str, builder: opentelemetry_sdk::trace::TracerProviderBuilder) -> SdkTracerProvider {
    builder
        .with_sampler(Sampler::ParentBased(Box::new(Sampler::AlwaysOff)))
        .with_resource(
            Resource::builder()
                .with_service_name(service.to_string())
                .with_attribute(KeyValue::new("tessera.region", std::env::var("TESSERA_REGION").unwrap_or_default()))
                .build(),
        )
        .build()
}

fn otel_layer<S>(p: &SdkTracerProvider) -> impl Layer<S> + use<S>
where
    S: tracing::Subscriber + for<'a> tracing_subscriber::registry::LookupSpan<'a>,
{
    // "Sometimes", never "always": an always-on callsite skips the per-layer filter
    // and inherits the decision a disabled `enabled!` probe (sqlx makes one per query)
    // left on the thread, which silently drops the span.
    let ours = |m: &tracing::Metadata<'_>| m.target() == TARGET;
    let filter = dynamic_filter_fn(move |m, _| ours(m))
        .with_callsite_filter(move |m| if ours(m) { Interest::sometimes() } else { Interest::never() })
        .with_max_level_hint(tracing::Level::INFO);
    tracing_opentelemetry::layer().with_tracer(p.tracer("tessera")).with_filter(filter)
}

/// Flushes exported spans when dropped (keep it for the life of `main`).
pub struct Telemetry(Option<SdkTracerProvider>);

impl Drop for Telemetry {
    fn drop(&mut self) {
        if let Some(p) = self.0.take() {
            let _ = p.shutdown();
        }
    }
}

/// Install the process's subscriber: log lines through `filter`, and spans over
/// OTLP when built with `otlp` and `OTEL_EXPORTER_OTLP_ENDPOINT` is set.
pub fn init(service: &str, filter: EnvFilter) -> Telemetry {
    let provider = otlp_provider(service);
    let registry = tracing_subscriber::registry().with(tracing_subscriber::fmt::layer().with_filter(filter));
    match &provider {
        Some(p) => registry.with(otel_layer(p)).init(),
        None => registry.init(),
    }
    Telemetry(provider)
}

#[cfg(feature = "otlp")]
fn otlp_provider(service: &str) -> Option<SdkTracerProvider> {
    std::env::var("OTEL_EXPORTER_OTLP_ENDPOINT").ok().filter(|v| !v.is_empty())?;
    match opentelemetry_otlp::SpanExporter::builder().with_http().build() {
        Ok(e) => Some(provider(service, SdkTracerProvider::builder().with_batch_exporter(e))),
        Err(e) => {
            eprintln!("OTLP trace export disabled: {e}");
            None
        }
    }
}

#[cfg(not(feature = "otlp"))]
fn otlp_provider(_service: &str) -> Option<SdkTracerProvider> {
    None
}

/// An in-memory collector for tests.
#[cfg(feature = "testing")]
pub mod testing {
    use std::sync::OnceLock;

    pub use opentelemetry_sdk::trace::{InMemorySpanExporter, SpanData};

    use super::*;

    /// The process-wide collector, installed (as the global subscriber) on first use.
    pub fn collector() -> &'static InMemorySpanExporter {
        static C: OnceLock<InMemorySpanExporter> = OnceLock::new();
        C.get_or_init(|| {
            let exporter = InMemorySpanExporter::default();
            let p = provider("tessera-test", SdkTracerProvider::builder().with_simple_exporter(exporter.clone()));
            tracing_subscriber::registry()
                .with(otel_layer(&p))
                .try_init()
                .expect("the test process already has a global subscriber");
            std::mem::forget(p);
            exporter
        })
    }

    /// The string value of attribute `key` of `s`.
    pub fn attr(s: &SpanData, key: &str) -> Option<String> {
        s.attributes.iter().find(|kv| kv.key.as_str() == key).map(|kv| kv.value.as_str().into_owned())
    }

    /// Finished spans of the trace `trace` (hex).
    pub fn trace(trace: &str) -> Vec<SpanData> {
        collector()
            .get_finished_spans()
            .unwrap_or_default()
            .into_iter()
            .filter(|s| s.span_context.trace_id().to_string() == trace)
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn contexts() {
        let job = Uuid::now_v7();
        let cx = job_context(job);
        let sc = cx.span().span_context().clone();
        assert_eq!(sc.trace_id().to_string(), job_trace_id(job));
        assert!(sc.is_sampled());
        assert!(!session_context("s", 0.0).span().span_context().is_sampled());
        assert!(session_context("s", 1.0).span().span_context().is_sampled());
        assert_eq!(session_trace_id("s"), session_context("s", 0.0).span().span_context().trace_id().to_string());
        let tp = format!("00-{}-{}-01", sc.trace_id(), sc.span_id());
        let back = parse_traceparent(&tp).unwrap();
        assert_eq!(back.span().span_context().trace_id(), sc.trace_id());
        assert!(parse_traceparent("00-zz-11-01").is_none());
    }

    /// Spans join the job's trace and carry the region (in-memory collector).
    #[cfg(feature = "testing")]
    #[test]
    fn job_spans_are_collected() {
        let c = testing::collector();
        let (job, tenant) = (Uuid::now_v7(), Uuid::now_v7());
        {
            let s = job_span("probe", job, tenant, "ap-south", "w1");
            let _e = s.enter();
            let inner = span("child", s.context(), tenant, Some(job), "ap-south", "w1");
            assert!(traceparent(&inner).unwrap().contains(&job_trace_id(job)));
            // A disabled probe on this thread must not drop the next span.
            let _ = tracing::enabled!(target: "sqlx::query", tracing::Level::DEBUG);
            drop(job_span("after-probe", job, tenant, "ap-south", "w1"));
        }
        let spans = testing::trace(&job_trace_id(job));
        assert_eq!(spans.len(), 3, "{:?}", c.get_finished_spans().map(|s| s.len()));
        assert!(spans.iter().all(|s| testing::attr(s, "region").as_deref() == Some("ap-south")));
        assert!(spans.iter().any(|s| s.name == "probe"));
    }
}
