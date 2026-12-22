//! Job metrics for the SLOs and unit economics (Phase 3 week 35; spec: "job queue depth and age, encode real-time
//! factor, cost per job"; "Fast-start ready, files up to 1 h, Tier A: p95 within 1x media duration";

use tessera_connector::config::Tier;
use tessera_metrics::catalog::{ENCODE_MINUTES, ENCODE_RTF, FAST_START_RATIO, FULL_LADDER_RATIO, JOB_COST, JOBS_FINISHED};

/// Default compute cost of one wall-clock encode minute: a c7i.2xlarge at about $0.36 an hour. Override with
/// `TESSERA_ENCODE_COST_PER_MINUTE_USD`. An estimate for unit economics only, never billed.
pub const DEFAULT_COST_PER_MINUTE_USD: f64 = 0.006;

pub fn cost_per_minute() -> f64 {
    static V: std::sync::OnceLock<f64> = std::sync::OnceLock::new();
    *V.get_or_init(|| {
        std::env::var("TESSERA_ENCODE_COST_PER_MINUTE_USD")
            .ok()
            .and_then(|v| v.parse().ok())
            .filter(|v: &f64| v.is_finite() && *v >= 0.0)
            .unwrap_or(DEFAULT_COST_PER_MINUTE_USD)
    })
}

fn tier_label(t: Tier) -> &'static str {
    match t {
        Tier::A => "A",
        Tier::B => "B",
        Tier::C => "C",
    }
}

/// A stage (`fast_start`, `ladder`, `rung`) encoded `media_s` seconds of media in
/// `encode_s` wall-clock seconds.
pub fn encoded(stage: &'static str, media_s: f64, encode_s: f64) {
    tessera_metrics::counter(&JOBS_FINISHED, &[stage, "ok"]).inc();
    if encode_s <= 0.0 {
        return;
    }
    if media_s > 0.0 {
        tessera_metrics::histogram(&ENCODE_RTF, &[stage]).observe(media_s / encode_s);
    }
    let minutes = encode_s / 60.0;
    tessera_metrics::counter(&ENCODE_MINUTES, &[stage]).add(minutes);
    tessera_metrics::histogram(&JOB_COST, &[stage]).observe(minutes * cost_per_minute());
}

pub fn failed(stage: &'static str) {
    tessera_metrics::counter(&JOBS_FINISHED, &[stage, "failed"]).inc();
}

/// Fast-start ready `since_registration_s` after the revision was created.
pub fn fast_start_ready(tier: Tier, duration_s: f64, since_registration_s: f64) {
    if duration_s <= 0.0 {
        return;
    }
    let eligible = tier == Tier::A && duration_s <= 3600.0;
    tessera_metrics::histogram(&FAST_START_RATIO, &[tier_label(tier), if eligible { "true" } else { "false" }])
        .observe(since_registration_s / duration_s);
}

/// The full ladder committed `since_registration_s` after the revision was created.
pub fn full_ladder_ready(tier: Tier, policy: &str, duration_s: f64, since_registration_s: f64) {
    if duration_s <= 0.0 {
        return;
    }
    let eligible = tier == Tier::A && policy == "eager";
    tessera_metrics::histogram(&FULL_LADDER_RATIO, &[tier_label(tier), if eligible { "true" } else { "false" }])
        .observe(since_registration_s / duration_s);
}

/// Seconds since `t`.
pub fn since(t: tessera_db::sqlx::types::time::OffsetDateTime) -> f64 {
    (tessera_db::sqlx::types::time::OffsetDateTime::now_utc() - t).as_seconds_f64().max(0.0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn eligibility_and_cost() {
        fast_start_ready(Tier::A, 600.0, 300.0);
        fast_start_ready(Tier::A, 7200.0, 300.0);
        fast_start_ready(Tier::B, 600.0, 900.0);
        full_ladder_ready(Tier::A, "lazy", 600.0, 300.0);
        let (le1, n) = tessera_metrics::histogram_le(&FAST_START_RATIO, 1.0, |l| l == ["A", "true"]);
        assert_eq!((le1, n), (1.0, 1.0));
        assert_eq!(tessera_metrics::histogram_le(&FAST_START_RATIO, 1.0, |l| l[1] == "false").1, 2.0);
        assert_eq!(tessera_metrics::histogram_le(&FULL_LADDER_RATIO, 2.0, |l| l == ["A", "true"]).1, 0.0);
        encoded("ladder", 120.0, 60.0);
        assert_eq!(tessera_metrics::sum(&ENCODE_MINUTES, |l| l[0] == "ladder"), 1.0);
        assert_eq!(tessera_metrics::histogram_le(&ENCODE_RTF, 2.0, |l| l[0] == "ladder"), (1.0, 1.0));
        assert_eq!(tessera_metrics::histogram_le(&JOB_COST, 0.01, |l| l[0] == "ladder"), (1.0, 1.0));
    }
}
