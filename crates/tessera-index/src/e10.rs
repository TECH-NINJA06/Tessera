//! Experiment E10 ("AI index cost and query latency"): indexing time per media hour, index bytes, cold and warm
//! query latency, and retrieval quality (MRR, recall@k) on a labeled set.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use serde::{Deserialize, Serialize};

use crate::backends::Backends;
use crate::build::{self, BuildInput};
use crate::cache::IndexCache;
use crate::format::{self, IndexMeta, SegmentIndex};
use crate::search::{self, Mode, Query, QueryVectors, Weights};
use crate::text::Cue;

/// A labeled query: the right answer is segment time `[start_s, end_s)` of `asset`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Label {
    pub query: String,
    pub asset: String,
    pub start_s: f64,
    pub end_s: f64,
    /// `lexical` (shares words with the transcript) or `paraphrase` (needs a semantic model).
    #[serde(default)]
    pub kind: String,
}

/// The built-in relevance set: (transcript line, lexical query, paraphrase query).
pub const TOPICS: &[(&str, &str, &str)] = &[
    ("the chef slices fresh basil for the tomato sauce", "basil tomato sauce", "cutting herbs for a pasta topping"),
    ("our rocket lifts off from the launch pad at dawn", "rocket launch pad", "spacecraft takeoff in the morning"),
    ("the goalkeeper dives and saves the penalty kick", "goalkeeper saves penalty", "football keeper stops a spot kick"),
    ("we replace the bicycle chain and oil the gears", "bicycle chain gears", "fixing a bike drivetrain"),
    ("heavy snow closes the mountain highway tonight", "snow closes mountain highway", "winter storm shuts an alpine road"),
    ("the violinist tunes her strings before the concert", "violinist tunes strings", "musician preparing an instrument for a show"),
    ("solar panels on the roof charge the home battery", "solar panels battery", "rooftop photovoltaics storing energy"),
    ("the surgeon explains the knee replacement procedure", "knee replacement surgeon", "doctor describing joint surgery"),
    ("a puppy chases the ball across the green park", "puppy chases ball park", "young dog playing fetch outside"),
    ("the stock market falls after the interest rate decision", "stock market interest rate", "shares drop when the central bank acts"),
    ("volcanic lava flows into the ocean creating steam", "lava ocean steam", "molten rock meeting seawater"),
    ("the teacher writes the quadratic formula on the board", "quadratic formula board", "math lesson about solving equations"),
    ("firefighters spray water on the burning warehouse", "firefighters burning warehouse", "crews putting out a factory blaze"),
    ("the barista pours steamed milk into the espresso", "barista espresso milk", "making a latte at a coffee shop"),
    ("engineers test the electric car battery in the lab", "electric car battery lab", "researchers checking an ev power pack"),
    ("the referee shows a red card to the defender", "referee red card defender", "player sent off by the official"),
    ("honey bees gather pollen from the sunflowers", "bees pollen sunflowers", "insects collecting from yellow flowers"),
    ("the pilot announces turbulence over the atlantic", "pilot turbulence atlantic", "bumpy flight across the sea"),
    ("a carpenter sands the oak table before varnishing", "carpenter sands oak table", "woodworker finishing furniture"),
    ("the astronaut repairs the telescope during a spacewalk", "astronaut telescope spacewalk", "fixing an observatory in orbit"),
    ("farmers harvest the wheat before the rain arrives", "farmers harvest wheat", "gathering grain ahead of a storm"),
    ("the chess champion sacrifices her queen to win", "chess champion queen", "grandmaster gives up a piece for victory"),
    ("divers explore the coral reef with an underwater camera", "divers coral reef camera", "filming fish below the sea"),
    ("the baker kneads the sourdough and lets it rise", "baker kneads sourdough", "preparing bread dough to proof"),
    ("protesters march to the parliament demanding reform", "protesters parliament reform", "crowd rallying at the legislature"),
    ("the mechanic changes the engine oil and filter", "mechanic engine oil filter", "car service at a garage"),
    ("whales migrate south along the pacific coast", "whales migrate pacific", "marine mammals travelling down the shoreline"),
    ("the programmer fixes a memory leak in the server", "programmer memory leak server", "developer debugging software resources"),
    ("a storm knocks down power lines across the city", "storm power lines city", "outage after high winds downtown"),
    ("the gymnast lands a perfect triple twist on the mat", "gymnast triple twist", "athlete nails a difficult flip"),
];

const FILLER: &[&str] = &[
    "people", "walk", "today", "really", "think", "going", "little", "maybe", "look", "around", "thing", "good", "right",
    "know", "just", "time", "again", "next", "back", "pretty", "great", "nice", "okay", "kind", "lot", "sort", "point",
    "talk", "start", "keep", "turn", "show", "while", "every", "small", "big", "place", "different", "open", "close",
    "minute", "second", "first", "last", "watch", "listen", "move", "stay", "follow", "simple", "clear", "quick", "slow",
];

/// Synthetic assets: (name, duration, transcript).
pub type Library = Vec<(String, f64, Vec<Cue>)>;

/// A synthetic library of `hours` of 10-minute assets, every topic line placed once, plus labels for it.
pub fn synthetic_library(hours: f64, seed: u64) -> (Library, Vec<Label>) {
    let mut rng = seed.max(1);
    let mut next = move || {
        rng ^= rng << 13;
        rng ^= rng >> 7;
        rng ^= rng << 17;
        rng
    };
    let asset_s = 600.0;
    let n_assets = ((hours * 3600.0) / asset_s).ceil().max(1.0) as usize;
    let per = (asset_s / build::SEGMENT_S) as usize;
    let mut placed: Vec<(usize, usize)> = vec![];
    for _ in TOPICS {
        loop {
            let at = ((next() as usize) % n_assets, (next() as usize) % per);
            if !placed.contains(&at) {
                placed.push(at);
                break;
            }
        }
    }
    let mut assets = vec![];
    let mut labels = vec![];
    for a in 0..n_assets {
        let name = format!("synthetic-{a:04}");
        let mut cues = vec![];
        for s in 0..per {
            let start = s as f64 * build::SEGMENT_S;
            let text = match placed.iter().position(|p| *p == (a, s)) {
                Some(t) => {
                    let (line, lexical, paraphrase) = TOPICS[t];
                    for (q, kind) in [(lexical, "lexical"), (paraphrase, "paraphrase")] {
                        labels.push(Label { query: q.into(), asset: name.clone(), start_s: start, end_s: start + build::SEGMENT_S, kind: kind.into() });
                    }
                    line.to_string()
                }
                None => {
                    // Filler, now and then with one word of a topic as a distractor.
                    let mut words: Vec<&str> = (0..10).map(|_| FILLER[(next() as usize) % FILLER.len()]).collect();
                    if next() % 4 == 0 {
                        let t = TOPICS[(next() as usize) % TOPICS.len()].1;
                        let ws: Vec<&str> = t.split(' ').collect();
                        words[3] = ws[(next() as usize) % ws.len()];
                    }
                    words.join(" ")
                }
            };
            cues.push(Cue { start_s: start + 0.2, end_s: start + build::SEGMENT_S - 0.2, text });
        }
        assets.push((name, asset_s, cues));
    }
    (assets, labels)
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct Quality {
    pub queries: usize,
    pub mrr: f64,
    pub recall_at_1: f64,
    pub recall_at_5: f64,
    pub recall_at_10: f64,
}

/// MRR and recall@k given each label's ranked `(asset, start, end)` results.
pub fn quality(labels: &[&Label], ranked: &[Vec<(String, f64, f64)>]) -> Quality {
    let mut q = Quality { queries: labels.len(), ..Default::default() };
    for (l, r) in labels.iter().zip(ranked) {
        let rank = r.iter().position(|(a, s, e)| *a == l.asset && *s < l.end_s && *e > l.start_s);
        if let Some(k) = rank {
            q.mrr += 1.0 / (k as f64 + 1.0);
            q.recall_at_1 += f64::from(k < 1);
            q.recall_at_5 += f64::from(k < 5);
            q.recall_at_10 += f64::from(k < 10);
        }
    }
    let n = labels.len().max(1) as f64;
    q.mrr /= n;
    q.recall_at_1 /= n;
    q.recall_at_5 /= n;
    q.recall_at_10 /= n;
    q
}

fn pct(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    sorted[((sorted.len() as f64 - 1.0) * p).round() as usize]
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct Report {
    pub backends: String,
    pub media_hours: f64,
    pub assets: usize,
    pub segments: usize,
    pub index_s: f64,
    pub index_s_per_media_hour: f64,
    pub transcribe_s: f64,
    pub index_bytes: u64,
    pub index_bytes_per_media_hour: f64,
    pub cold_p50_ms: f64,
    pub cold_p95_ms: f64,
    pub warm_p50_ms: f64,
    pub warm_p95_ms: f64,
    pub lexical: Quality,
    pub paraphrase: Quality,
    pub all: Quality,
}

/// One asset to index: name, duration, and either cues already known or a media file to transcribe and sample.
pub struct Source {
    pub name: String,
    pub duration_s: f64,
    pub cues: Option<Vec<Cue>>,
    pub media: Option<PathBuf>,
}

/// Index `sources` into `out` (one `.arrow` per asset), then run every label's query cold (read and parse
/// from disk) and warm (cached), library-wide.
pub async fn run(backends: &Backends, ffmpeg: &str, sources: Vec<Source>, labels: &[Label], out: &Path) -> anyhow::Result<Report> {
    std::fs::create_dir_all(out)?;
    let mut r = Report { backends: format!("{backends:?}"), assets: sources.len(), ..Default::default() };
    let started = Instant::now();
    let mut files = vec![];
    for s in sources {
        r.media_hours += s.duration_s / 3600.0;
        let mut input = BuildInput { grid: build::grid(s.duration_s), ..Default::default() };
        let mut meta = IndexMeta { asset_id: s.name.clone(), revision_id: "e10".into(), index_version: 1, duration_s: s.duration_s, ..Default::default() };
        let scratch = out.join(format!("{}.work", s.name));
        match (s.cues, &s.media) {
            (Some(c), _) => {
                input.cues = c;
                meta.transcript_source = "sidecar".into();
            }
            (None, Some(m)) => {
                if let Some(t) = &backends.transcriber {
                    std::fs::create_dir_all(&scratch)?;
                    let wav = scratch.join("speech.wav");
                    let t0 = Instant::now();
                    build::extract_wav(ffmpeg, m, &wav, std::time::Duration::from_secs(4 * 3600)).await?;
                    input.cues = t.transcribe(&wav, None).await?;
                    r.transcribe_s += t0.elapsed().as_secs_f64();
                    meta.transcript_source = "asr".into();
                    meta.models.transcriber = Some(t.model());
                }
            }
            (None, None) => {}
        }
        if let (Some(m), Some(_)) = (&s.media, &backends.frames) {
            input.frames = build::extract_frames(ffmpeg, m, &scratch.join("frames"), backends.frame_interval_s, std::time::Duration::from_secs(4 * 3600)).await?;
        }
        let (idx, _) = build::build(backends, meta, input).await?;
        r.segments += idx.segments.len();
        let bytes = format::write_ipc(&idx)?;
        r.index_bytes += bytes.len() as u64;
        let path = out.join(format!("{}.arrow", s.name));
        std::fs::write(&path, bytes)?;
        let _ = std::fs::remove_dir_all(&scratch);
        files.push(path);
    }
    r.index_s = started.elapsed().as_secs_f64();
    let hours = r.media_hours.max(1e-9);
    r.index_s_per_media_hour = r.index_s / hours;
    r.index_bytes_per_media_hour = r.index_bytes as f64 / hours;

    let cache = IndexCache::new(usize::MAX);
    let mut timings = (vec![], vec![]);
    let mut ranked = vec![];
    for warm in [false, true] {
        for l in labels {
            let t0 = Instant::now();
            let mut loaded: Vec<Arc<SegmentIndex>> = vec![];
            for f in &files {
                let key = f.to_string_lossy().into_owned();
                let idx = match cache.get(&key).filter(|_| warm) {
                    Some(i) => i,
                    None => {
                        let i = Arc::new(format::read_ipc(&std::fs::read(f)?)?);
                        cache.put(&key, i.clone());
                        i
                    }
                };
                loaded.push(idx);
            }
            let mut v = QueryVectors { text: Some((backends.text.model().id(), backends.text.embed_query(&l.query).await?)), frames: None };
            if let Some(fe) = &backends.frames {
                v.frames = Some((fe.model().id(), fe.embed_text(&l.query).await?));
            }
            let refs: Vec<&SegmentIndex> = loaded.iter().map(|a| a.as_ref()).collect();
            let q = Query { text: l.query.clone(), mode: Mode::Hybrid, weights: Weights::default(), min_score: 0.0, limit: 10 };
            let hits = search::rank(&refs, &q, &v);
            let ms = t0.elapsed().as_secs_f64() * 1000.0;
            if warm {
                timings.1.push(ms);
                ranked.push(hits.iter().map(|h| (refs[h.index].meta.asset_id.clone(), h.start_s, h.end_s)).collect::<Vec<_>>());
            } else {
                timings.0.push(ms);
            }
        }
    }
    for t in [&mut timings.0, &mut timings.1] {
        t.sort_by(f64::total_cmp);
    }
    (r.cold_p50_ms, r.cold_p95_ms) = (pct(&timings.0, 0.5), pct(&timings.0, 0.95));
    (r.warm_p50_ms, r.warm_p95_ms) = (pct(&timings.1, 0.5), pct(&timings.1, 0.95));
    let pick = |kind: Option<&str>| {
        let idx: Vec<usize> = (0..labels.len()).filter(|i| kind.is_none_or(|k| labels[*i].kind == k)).collect();
        let ls: Vec<&Label> = idx.iter().map(|i| &labels[*i]).collect();
        let rs: Vec<Vec<(String, f64, f64)>> = idx.iter().map(|i| ranked[*i].clone()).collect();
        quality(&ls, &rs)
    };
    r.lexical = pick(Some("lexical"));
    r.paraphrase = pick(Some("paraphrase"));
    r.all = pick(None);
    Ok(r)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// E10 with the fakes at small scale: the harness measures and the lexical half of the set is found.
    #[tokio::test]
    async fn synthetic_e10_runs_with_fakes() {
        let (assets, labels) = synthetic_library(0.5, 7);
        assert_eq!((assets.len(), labels.len()), (3, TOPICS.len() * 2));
        let sources = assets.into_iter().map(|(name, d, cues)| Source { name, duration_s: d, cues: Some(cues), media: None }).collect();
        let dir = tempfile::tempdir().unwrap();
        let r = run(&Backends::fakes(), "ffmpeg", sources, &labels, dir.path()).await.unwrap();
        eprintln!("{}", serde_json::to_string_pretty(&r).unwrap());
        assert_eq!(r.segments, 450);
        assert!(r.lexical.mrr > 0.9 && r.lexical.recall_at_10 == 1.0, "{:?}", r.lexical);
        assert!(r.warm_p50_ms <= r.cold_p50_ms + 1.0);
    }
}
