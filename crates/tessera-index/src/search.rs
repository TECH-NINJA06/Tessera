//! Hybrid ranking over loaded indexes: transcript-vector cosine, BM25 over transcripts, and frame-vector cosine.

use std::collections::HashMap;

use serde::{Deserialize, Serialize};

use crate::backends::cosine;
use crate::format::SegmentIndex;
use crate::text;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Mode {
    #[default]
    Hybrid,
    Semantic,
    Keyword,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct Weights {
    pub semantic: f32,
    pub keyword: f32,
    pub visual: f32,
}

impl Default for Weights {
    fn default() -> Self {
        Weights { semantic: 0.5, keyword: 0.35, visual: 0.15 }
    }
}

#[derive(Debug, Clone)]
pub struct Query {
    pub text: String,
    pub mode: Mode,
    pub weights: Weights,
    pub min_score: f32,
    pub limit: usize,
}

/// Query vectors with the model id each came from: an index built with another model gets no score from it.
#[derive(Debug, Clone, Default)]
pub struct QueryVectors {
    pub text: Option<(String, Vec<f32>)>,
    pub frames: Option<(String, Vec<f32>)>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Scores {
    pub semantic: Option<f32>,
    pub keyword: f32,
    pub visual: Option<f32>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Hit {
    /// Position of the index in the slice given to [`rank`].
    pub index: usize,
    pub segment: u32,
    pub start_s: f64,
    pub end_s: f64,
    pub score: f32,
    pub scores: Scores,
    pub snippet: String,
    pub matched_terms: Vec<String>,
    pub thumbnail: Option<String>,
}

const K1: f32 = 1.2;
const B: f32 = 0.75;
/// BM25 at which the keyword score reaches one half.
const KEYWORD_HALF: f32 = 2.0;

/// Rank every segment of `indexes` for `q`; best first, at most `q.limit`.
pub fn rank(indexes: &[&SegmentIndex], q: &Query, v: &QueryVectors) -> Vec<Hit> {
    let mut terms = text::tokens(&q.text);
    terms.sort();
    terms.dedup();
    // BM25 statistics over the searched corpus.
    let fresh: Vec<Vec<String>> = indexes.iter().flat_map(|i| i.segments.iter().filter(|s| s.terms.is_empty()).map(|s| text::tokens(&s.text))).collect();
    let mut fresh = fresh.iter();
    let docs: Vec<&Vec<String>> = indexes
        .iter()
        .flat_map(|i| i.segments.iter())
        .map(|s| if s.terms.is_empty() { fresh.next().expect("one per segment") } else { &s.terms })
        .collect();
    let n = docs.len().max(1) as f32;
    let avgdl = (docs.iter().map(|d| d.len()).sum::<usize>() as f32 / n).max(1.0);
    let df: HashMap<&str, f32> = terms
        .iter()
        .map(|t| (t.as_str(), docs.iter().filter(|d| d.iter().any(|w| w == t)).count() as f32))
        .collect();
    let use_vectors = q.mode != Mode::Keyword;
    let use_keywords = q.mode != Mode::Semantic;
    let mut hits = vec![];
    let mut doc = 0;
    for (ix, idx) in indexes.iter().enumerate() {
        let models = &idx.meta.models;
        let text_q = v.text.as_ref().filter(|(m, _)| use_vectors && models.text.as_ref().map(|t| t.id()) == Some(m.clone()));
        let frame_q = v.frames.as_ref().filter(|(m, _)| use_vectors && models.frames.as_ref().map(|t| t.id()) == Some(m.clone()));
        for s in &idx.segments {
            let words = docs[doc];
            doc += 1;
            let mut bm25 = 0.0;
            let mut matched = vec![];
            for t in &terms {
                let tf = words.iter().filter(|w| *w == t).count() as f32;
                if tf == 0.0 {
                    continue;
                }
                matched.push(t.clone());
                let idf = ((n - df[t.as_str()] + 0.5) / (df[t.as_str()] + 0.5) + 1.0).ln();
                bm25 += idf * tf * (K1 + 1.0) / (tf + K1 * (1.0 - B + B * words.len() as f32 / avgdl));
            }
            let keyword = bm25 / (bm25 + KEYWORD_HALF);
            let semantic = text_q.map(|(_, qv)| s.text_embedding.as_ref().map_or(0.0, |e| cosine(qv, e).max(0.0)));
            let visual = frame_q.map(|(_, qv)| {
                let best = s.frame_embeddings.iter().map(|f| cosine(qv, f)).fold(f32::MIN, f32::max);
                let key = s.frame_embedding.as_ref().map_or(0.0, |f| cosine(qv, f));
                best.max(key).max(0.0)
            });
            let w = q.weights;
            let mut total = 0.0;
            let mut weight = 0.0;
            if use_keywords {
                total += w.keyword * keyword;
                weight += w.keyword;
            }
            if let Some(x) = semantic {
                total += w.semantic * x;
                weight += w.semantic;
            }
            if let Some(x) = visual {
                total += w.visual * x;
                weight += w.visual;
            }
            let score = if weight > 0.0 { total / weight } else { 0.0 };
            if score <= 0.0 || score < q.min_score {
                continue;
            }
            hits.push(Hit {
                index: ix,
                segment: s.n,
                start_s: s.start_s,
                end_s: s.end_s,
                score,
                scores: Scores { semantic, keyword, visual },
                snippet: text::snippet(&s.text, &matched, 240),
                matched_terms: matched,
                thumbnail: s.thumbnail.clone(),
            });
        }
    }
    hits.sort_by(|a, b| b.score.total_cmp(&a.score).then(a.index.cmp(&b.index)).then(a.segment.cmp(&b.segment)));
    hits.truncate(q.limit);
    hits
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backends::{HashEmbedder, ModelInfo, TextEmbedder};
    use crate::format::{IndexMeta, Models, Segment};

    async fn index(texts: &[&str]) -> SegmentIndex {
        let e = HashEmbedder::default();
        let owned: Vec<String> = texts.iter().map(|t| t.to_string()).collect();
        let vecs = e.embed(&owned).await.unwrap();
        SegmentIndex {
            meta: IndexMeta { models: Models { text: Some(e.model()), ..Default::default() }, ..Default::default() },
            segments: texts
                .iter()
                .zip(vecs)
                .enumerate()
                .map(|(i, (t, v))| Segment {
                    n: i as u32,
                    start_s: i as f64 * 4.0,
                    end_s: i as f64 * 4.0 + 4.0,
                    text: t.to_string(),
                    text_embedding: Some(v),
                    ..Default::default()
                })
                .collect(),
        }
    }

    #[tokio::test]
    async fn hybrid_ranks_the_matching_segment_first() {
        let a = index(&["welcome to the show", "today we bake sourdough bread with rye flour", "bread crumbs"]).await;
        let b = index(&["the rocket launches from the pad", "engines ignite"]).await;
        let e = HashEmbedder::default();
        let q = |text: &str, mode| Query { text: text.into(), mode, weights: Weights::default(), min_score: 0.05, limit: 5 };
        let v = |text: &str| QueryVectors { text: Some((e.model().id(), e.vector(text))), frames: None };
        let hits = rank(&[&a, &b], &q("baking sourdough bread", Mode::Hybrid), &v("baking sourdough bread"));
        assert_eq!((hits[0].index, hits[0].segment, hits[0].start_s, hits[0].end_s), (0, 1, 4.0, 8.0), "{hits:#?}");
        assert!(hits[0].score > hits[1].score && hits[0].matched_terms.contains(&"sourdough".to_string()));
        assert!(hits.iter().all(|h| h.index == 0), "nothing about rockets: {hits:#?}");
        let k = rank(&[&a, &b], &q("rocket", Mode::Keyword), &QueryVectors::default());
        assert_eq!((k.len(), k[0].index, k[0].segment), (1, 1, 0));
        assert!(k[0].scores.semantic.is_none());
        // A query vector from another model scores nothing semantically.
        let other = QueryVectors { text: Some((ModelInfo::new("bge", "1", 256).id(), e.vector("rocket"))), frames: None };
        let s = rank(&[&b], &q("rocket", Mode::Semantic), &other);
        assert!(s.is_empty(), "{s:#?}");
    }
}
