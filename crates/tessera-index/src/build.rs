//! Building a revision's index from its segment grid, transcript cues and sampled frames; plus the ffmpeg
//! extraction the builders use.

use std::path::Path;
use std::time::{Duration, Instant};

use serde::Serialize;

use crate::backends::{Backends, normalize};
use crate::format::{FORMAT, FORMAT_VERSION, IndexMeta, Models, Segment, SegmentIndex};
use crate::text::Cue;

/// Rung-independent segment length (the packager's grid).
pub const SEGMENT_S: f64 = 4.0;
const TEXT_BATCH: usize = 32;
const FRAME_BATCH: usize = 16;

/// `(n, start, end)` windows of [`SEGMENT_S`] over `duration_s`.
pub fn grid(duration_s: f64) -> Vec<(u32, f64, f64)> {
    let n = (duration_s / SEGMENT_S).ceil().max(1.0) as u32;
    (0..n).map(|i| (i, f64::from(i) * SEGMENT_S, (f64::from(i + 1) * SEGMENT_S).min(duration_s.max(0.001)))).collect()
}

#[derive(Debug, Default)]
pub struct BuildInput {
    pub grid: Vec<(u32, f64, f64)>,
    pub cues: Vec<Cue>,
    /// `(time, jpeg)`.
    pub frames: Vec<(f64, Vec<u8>)>,
    /// `(start, end, sprite reference)` from the thumbnail VTT.
    pub thumbnails: Vec<Cue>,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct BuildStats {
    pub segments: usize,
    pub frames: usize,
    pub text_embed_s: f64,
    pub frame_embed_s: f64,
}

/// Text of the cues overlapping `[start, end)`.
fn text_in(cues: &[Cue], start: f64, end: f64) -> String {
    cues.iter()
        .filter(|c| c.start_s < end - 0.05 && c.end_s > start + 0.05)
        .map(|c| c.text.as_str())
        .collect::<Vec<_>>()
        .join(" ")
}

/// Embed everything and assemble the index. `meta.models` is filled from `backends`.
pub async fn build(backends: &Backends, mut meta: IndexMeta, input: BuildInput) -> anyhow::Result<(SegmentIndex, BuildStats)> {
    let mut stats = BuildStats { segments: input.grid.len(), frames: input.frames.len(), ..Default::default() };
    let mut segments: Vec<Segment> = input
        .grid
        .iter()
        .map(|&(n, start_s, end_s)| {
            let mid = (start_s + end_s) / 2.0;
            Segment {
                n,
                start_s,
                end_s,
                text: text_in(&input.cues, start_s, end_s),
                thumbnail: input.thumbnails.iter().find(|t| t.start_s <= mid && mid < t.end_s).map(|t| t.text.clone()),
                ..Default::default()
            }
        })
        .collect();

    let started = Instant::now();
    let with_text: Vec<usize> = (0..segments.len()).filter(|i| !segments[*i].text.trim().is_empty()).collect();
    let mut text_model = backends.text.model();
    for chunk in with_text.chunks(TEXT_BATCH) {
        let texts: Vec<String> = chunk.iter().map(|i| segments[*i].text.clone()).collect();
        let vecs = backends.text.embed(&texts).await?;
        anyhow::ensure!(vecs.len() == texts.len(), "the text embedder returned {} vectors for {}", vecs.len(), texts.len());
        for (i, v) in chunk.iter().zip(vecs) {
            text_model.dim = v.len();
            segments[*i].text_embedding = Some(v);
        }
    }
    stats.text_embed_s = started.elapsed().as_secs_f64();

    let started = Instant::now();
    let mut frame_model = None;
    if let (Some(fe), false) = (&backends.frames, input.frames.is_empty()) {
        let mut m = fe.model();
        let mut all = Vec::with_capacity(input.frames.len());
        for chunk in input.frames.chunks(FRAME_BATCH) {
            let jpegs: Vec<Vec<u8>> = chunk.iter().map(|f| f.1.clone()).collect();
            let vecs = fe.embed_images(&jpegs).await?;
            anyhow::ensure!(vecs.len() == jpegs.len(), "the frame embedder returned {} vectors for {}", vecs.len(), jpegs.len());
            all.extend(chunk.iter().map(|f| f.0).zip(vecs));
        }
        for s in segments.iter_mut() {
            let last = s.end_s >= meta.duration_s - 1e-6;
            for (t, v) in all.iter().filter(|(t, _)| *t >= s.start_s && (*t < s.end_s || last)) {
                m.dim = v.len();
                s.frame_times.push(*t);
                s.frame_embeddings.push(v.clone());
            }
            if let Some(first) = s.frame_embeddings.first() {
                let mut mean = vec![0.0f32; first.len()];
                for f in &s.frame_embeddings {
                    mean.iter_mut().zip(f).for_each(|(a, b)| *a += b);
                }
                s.frame_embedding = Some(normalize(mean));
            }
        }
        frame_model = Some(m);
    }
    stats.frame_embed_s = started.elapsed().as_secs_f64();

    meta.format = FORMAT.into();
    meta.format_version = FORMAT_VERSION;
    meta.models = Models {
        transcriber: meta.models.transcriber.take(),
        text: (!with_text.is_empty()).then_some(text_model).or_else(|| Some(backends.text.model())),
        frames: frame_model,
    };
    let mut idx = SegmentIndex { meta, segments };
    idx.prepare();
    Ok((idx, stats))
}

fn ffmpeg_err(e: tessera_encode::run::RunError) -> anyhow::Error {
    anyhow::anyhow!("{e}")
}

/// 16 kHz mono PCM, what Whisper takes.
pub async fn extract_wav(ffmpeg: &str, input: &Path, out: &Path, timeout: Duration) -> anyhow::Result<()> {
    let args: Vec<String> = ["-v", "error", "-y", "-i"]
        .iter()
        .map(|s| s.to_string())
        .chain([input.to_string_lossy().into_owned()])
        .chain(["-vn", "-ac", "1", "-ar", "16000", "-c:a", "pcm_s16le"].iter().map(|s| s.to_string()))
        .chain([out.to_string_lossy().into_owned()])
        .collect();
    let dir = out.parent().unwrap_or(Path::new("."));
    tessera_encode::run::run_ffmpeg(ffmpeg, &args, dir, timeout).await.map_err(ffmpeg_err)?;
    Ok(())
}

/// One small JPEG every `interval_s` (CLIP takes 224 px).
pub async fn extract_frames(ffmpeg: &str, input: &Path, dir: &Path, interval_s: f64, timeout: Duration) -> anyhow::Result<Vec<(f64, Vec<u8>)>> {
    std::fs::create_dir_all(dir)?;
    let args: Vec<String> = vec![
        "-v".into(), "error".into(), "-y".into(), "-i".into(), input.to_string_lossy().into_owned(), "-an".into(),
        "-vf".into(), format!("fps=1/{interval_s},scale=224:224:force_original_aspect_ratio=increase,crop=224:224"),
        "-q:v".into(), "4".into(), "f_%06d.jpg".into(),
    ];
    tessera_encode::run::run_ffmpeg(ffmpeg, &args, dir, timeout).await.map_err(ffmpeg_err)?;
    let mut out = vec![];
    for k in 1.. {
        let Ok(b) = std::fs::read(dir.join(format!("f_{k:06}.jpg"))) else { break };
        out.push((f64::from(k - 1) * interval_s, b));
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn grid_covers_the_duration() {
        assert_eq!(grid(8.0), vec![(0, 0.0, 4.0), (1, 4.0, 8.0)]);
        assert_eq!(grid(9.5).last().copied(), Some((2, 8.0, 9.5)));
    }

    #[tokio::test]
    async fn build_assigns_cues_frames_and_thumbnails() {
        let cue = |a: f64, b: f64, t: &str| Cue { start_s: a, end_s: b, text: t.into() };
        let input = BuildInput {
            grid: grid(8.0),
            cues: vec![cue(0.5, 3.0, "hello"), cue(3.5, 6.0, "across the cut"), cue(6.0, 8.0, "end")],
            frames: (0..8).map(|t| (f64::from(t), vec![t as u8])).collect(),
            thumbnails: vec![cue(0.0, 5.0, "thumbs/sprite_001.jpg#xywh=0,0,160,90"), cue(5.0, 10.0, "thumbs/sprite_001.jpg#xywh=160,0,160,90")],
        };
        let meta = IndexMeta { duration_s: 8.0, ..Default::default() };
        let (idx, stats) = build(&Backends::fakes(), meta, input).await.unwrap();
        assert_eq!(idx.segments[0].text, "hello across the cut");
        assert_eq!(idx.segments[1].text, "across the cut end");
        assert_eq!(idx.segments[1].frame_times, vec![4.0, 5.0, 6.0, 7.0]);
        assert!(idx.segments[1].frame_embedding.is_some() && idx.segments[0].text_embedding.as_ref().unwrap().len() == 256);
        assert_eq!(idx.segments[1].thumbnail.as_deref(), Some("thumbs/sprite_001.jpg#xywh=160,0,160,90"));
        assert_eq!(idx.meta.models.frames.as_ref().unwrap().dim, 32);
        assert_eq!((stats.segments, stats.frames), (2, 8));
    }
}
