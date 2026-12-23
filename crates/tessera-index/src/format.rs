//! The per-revision index file: one Arrow IPC (Feather v2) table, one row per 4 s segment, vectors as
//! `FixedSizeList<Float32>` (Lance's vector type), metadata as JSON in the schema.

use std::io::Cursor;
use std::sync::Arc;

use anyhow::{Context, bail};
use arrow_array::builder::{FixedSizeListBuilder, Float32Builder, Float64Builder, ListBuilder};
use arrow_array::cast::AsArray;
use arrow_array::types::{Float32Type, Float64Type, UInt32Type};
use arrow_array::{Array, ArrayRef, Float64Array, RecordBatch, StringArray, UInt32Array};
use arrow_schema::{Field, Schema};
use serde::{Deserialize, Serialize};

use crate::backends::ModelInfo;

pub const FORMAT: &str = "tessera-ai-index";
pub const FORMAT_VERSION: u32 = 1;
const META_KEY: &str = "tessera.index";

#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct Models {
    pub transcriber: Option<ModelInfo>,
    pub text: Option<ModelInfo>,
    pub frames: Option<ModelInfo>,
}

impl Models {
    /// Compact form for D0 and API views.
    pub fn ids(&self) -> serde_json::Value {
        serde_json::json!({
            "transcriber": self.transcriber.as_ref().map(ModelInfo::id),
            "text": self.text.as_ref().map(ModelInfo::id),
            "frames": self.frames.as_ref().map(ModelInfo::id),
        })
    }
}

#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct IndexMeta {
    pub format: String,
    pub format_version: u32,
    pub asset_id: String,
    pub revision_id: String,
    /// Increments on every write for the asset: a model change is a new version, never an overwrite.
    pub index_version: u32,
    pub duration_s: f64,
    pub models: Models,
    /// `sidecar`, `captions`, `asr` or `none`.
    pub transcript_source: String,
    #[serde(default)]
    pub language: Option<String>,
    #[serde(default)]
    pub summary: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Default)]
pub struct Segment {
    pub n: u32,
    pub start_s: f64,
    pub end_s: f64,
    pub text: String,
    pub text_embedding: Option<Vec<f32>>,
    /// The normalized mean of the segment's frames (its keyframe vector).
    pub frame_embedding: Option<Vec<f32>>,
    pub frame_times: Vec<f64>,
    pub frame_embeddings: Vec<Vec<f32>>,
    /// Sprite reference, e.g. `thumbs/sprite_001.jpg#xywh=160,0,160,90`.
    pub thumbnail: Option<String>,
    /// Search terms of `text` ([`crate::text::tokens`]), filled by [`SegmentIndex::prepare`]; not stored.
    pub terms: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Default)]
pub struct SegmentIndex {
    pub meta: IndexMeta,
    pub segments: Vec<Segment>,
}

impl SegmentIndex {
    /// Tokenize every segment once, so queries against a cached index skip it.
    pub fn prepare(&mut self) {
        for s in &mut self.segments {
            s.terms = crate::text::tokens(&s.text);
        }
    }

    /// Approximate memory held, for the cache budget.
    pub fn weight(&self) -> usize {
        self.segments
            .iter()
            .map(|s| {
                128 + s.text.len()
                    + 4 * (s.text_embedding.as_ref().map_or(0, Vec::len) + s.frame_embedding.as_ref().map_or(0, Vec::len))
                    + s.frame_embeddings.iter().map(|f| 4 * f.len() + 8).sum::<usize>()
            })
            .sum::<usize>()
            + 512
    }
}

fn dim_of<'a>(it: impl Iterator<Item = &'a Vec<f32>>) -> Option<usize> {
    it.map(Vec::len).find(|d| *d > 0)
}

fn vectors(rows: Vec<Option<&Vec<f32>>>, dim: usize) -> anyhow::Result<ArrayRef> {
    let mut b = FixedSizeListBuilder::new(Float32Builder::new(), dim as i32);
    for r in rows {
        match r {
            Some(v) if v.len() == dim => {
                b.values().append_slice(v);
                b.append(true);
            }
            Some(v) => bail!("vector of width {} in a column of width {dim}", v.len()),
            None => {
                b.values().append_nulls(dim);
                b.append(false);
            }
        }
    }
    Ok(Arc::new(b.finish()))
}

/// Serialize as an Arrow IPC file.
pub fn write_ipc(idx: &SegmentIndex) -> anyhow::Result<Vec<u8>> {
    let s = &idx.segments;
    let mut cols: Vec<(&str, ArrayRef)> = vec![
        ("segment", Arc::new(UInt32Array::from(s.iter().map(|x| x.n).collect::<Vec<_>>()))),
        ("start_s", Arc::new(Float64Array::from(s.iter().map(|x| x.start_s).collect::<Vec<_>>()))),
        ("end_s", Arc::new(Float64Array::from(s.iter().map(|x| x.end_s).collect::<Vec<_>>()))),
        ("text", Arc::new(StringArray::from(s.iter().map(|x| x.text.as_str()).collect::<Vec<_>>()))),
        ("thumbnail", Arc::new(StringArray::from(s.iter().map(|x| x.thumbnail.as_deref()).collect::<Vec<_>>()))),
    ];
    if let Some(d) = dim_of(s.iter().filter_map(|x| x.text_embedding.as_ref())) {
        cols.push(("text_embedding", vectors(s.iter().map(|x| x.text_embedding.as_ref()).collect(), d)?));
    }
    if let Some(d) = dim_of(s.iter().filter_map(|x| x.frame_embedding.as_ref())) {
        cols.push(("frame_embedding", vectors(s.iter().map(|x| x.frame_embedding.as_ref()).collect(), d)?));
        let mut times = ListBuilder::new(Float64Builder::new());
        let mut frames = ListBuilder::new(FixedSizeListBuilder::new(Float32Builder::new(), d as i32));
        for x in s {
            times.values().append_slice(&x.frame_times);
            times.append(true);
            for f in &x.frame_embeddings {
                if f.len() != d {
                    bail!("frame vector of width {} in a column of width {d}", f.len());
                }
                frames.values().values().append_slice(f);
                frames.values().append(true);
            }
            frames.append(true);
        }
        cols.push(("frame_times", Arc::new(times.finish())));
        cols.push(("frame_embeddings", Arc::new(frames.finish())));
    }
    let fields: Vec<Field> = cols.iter().map(|(n, a)| Field::new(*n, a.data_type().clone(), true)).collect();
    let meta: std::collections::HashMap<String, String> = [(META_KEY.to_string(), serde_json::to_string(&idx.meta)?)].into_iter().collect();
    let schema = Arc::new(Schema::new_with_metadata(fields, meta));
    let batch = RecordBatch::try_new(schema.clone(), cols.into_iter().map(|c| c.1).collect())?;
    let mut out = vec![];
    let mut w = arrow_ipc::writer::FileWriter::try_new(&mut out, &schema)?;
    w.write(&batch)?;
    w.finish()?;
    drop(w);
    Ok(out)
}

fn vector_at(col: Option<&ArrayRef>, i: usize) -> Option<Vec<f32>> {
    let l = col?.as_fixed_size_list_opt()?;
    if l.is_null(i) {
        return None;
    }
    Some(l.value(i).as_primitive::<Float32Type>().values().to_vec())
}

/// Parse a file [`write_ipc`] wrote (or any Arrow IPC file with these columns).
pub fn read_ipc(bytes: &[u8]) -> anyhow::Result<SegmentIndex> {
    let reader = arrow_ipc::reader::FileReader::try_new(Cursor::new(bytes), None)?;
    let schema = reader.schema();
    let meta: IndexMeta = serde_json::from_str(schema.metadata().get(META_KEY).context("not a Tessera index (no metadata)")?)?;
    if meta.format != FORMAT || meta.format_version > FORMAT_VERSION {
        bail!("unsupported index format {} v{}", meta.format, meta.format_version);
    }
    let mut segments = vec![];
    for batch in reader {
        let b = batch?;
        let col = |n: &str| b.column_by_name(n);
        let n = col("segment").and_then(|c| c.as_primitive_opt::<UInt32Type>()).context("no segment column")?;
        let start = col("start_s").and_then(|c| c.as_primitive_opt::<Float64Type>()).context("no start_s")?;
        let end = col("end_s").and_then(|c| c.as_primitive_opt::<Float64Type>()).context("no end_s")?;
        let text = col("text").and_then(|c| c.as_string_opt::<i32>()).context("no text")?;
        let thumb = col("thumbnail").and_then(|c| c.as_string_opt::<i32>());
        let times = col("frame_times").and_then(|c| c.as_list_opt::<i32>());
        let frames = col("frame_embeddings").and_then(|c| c.as_list_opt::<i32>());
        for i in 0..b.num_rows() {
            let frame_embeddings = frames
                .map(|f| {
                    let inner = f.value(i);
                    let inner = inner.as_fixed_size_list();
                    (0..inner.len()).map(|j| inner.value(j).as_primitive::<Float32Type>().values().to_vec()).collect()
                })
                .unwrap_or_default();
            segments.push(Segment {
                n: n.value(i),
                start_s: start.value(i),
                end_s: end.value(i),
                text: text.value(i).to_string(),
                text_embedding: vector_at(col("text_embedding"), i),
                frame_embedding: vector_at(col("frame_embedding"), i),
                frame_times: times.map(|t| t.value(i).as_primitive::<Float64Type>().values().to_vec()).unwrap_or_default(),
                frame_embeddings,
                thumbnail: thumb.filter(|t| !t.is_null(i)).map(|t| t.value(i).to_string()),
                terms: vec![],
            });
        }
    }
    let mut idx = SegmentIndex { meta, segments };
    idx.prepare();
    Ok(idx)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample(frames: bool) -> SegmentIndex {
        let seg = |n: u32, text: &str, emb: Option<Vec<f32>>| Segment {
            n,
            start_s: f64::from(n) * 4.0,
            end_s: f64::from(n) * 4.0 + 4.0,
            text: text.into(),
            text_embedding: emb,
            frame_embedding: frames.then(|| vec![0.6, 0.8]),
            frame_times: if frames { vec![f64::from(n) * 4.0, f64::from(n) * 4.0 + 1.0] } else { vec![] },
            frame_embeddings: if frames { vec![vec![1.0, 0.0], vec![0.0, 1.0]] } else { vec![] },
            thumbnail: (n == 0).then(|| "thumbs/sprite_001.jpg#xywh=0,0,160,90".into()),
            terms: vec![],
        };
        SegmentIndex {
            meta: IndexMeta {
                format: FORMAT.into(),
                format_version: FORMAT_VERSION,
                asset_id: "a".into(),
                revision_id: "r".into(),
                index_version: 3,
                duration_s: 8.0,
                models: Models { text: Some(ModelInfo::new("m", "1", 3)), ..Default::default() },
                transcript_source: "sidecar".into(),
                ..Default::default()
            },
            segments: vec![seg(0, "hello", Some(vec![1.0, 0.0, 0.0])), seg(1, "", None)],
        }
    }

    #[test]
    fn arrow_round_trip() {
        for frames in [false, true] {
            let mut idx = sample(frames);
            let bytes = write_ipc(&idx).unwrap();
            assert_eq!(&bytes[..6], b"ARROW1", "an Arrow IPC file");
            idx.prepare();
            assert_eq!(read_ipc(&bytes).unwrap(), idx);
        }
        assert!(read_ipc(b"not arrow").is_err());
    }
}
