//! Chunk planning (spec: "Chunked encoding").
//!
//! Everything is in frames so boundaries are exact at any frame rate: a GOP is
//! `round(2 s × fps)` frames, a segment two GOPs, a chunk 30 GOPs (60 s nominal).
//! Chunk `k > 0` is encoded starting `warmup` frames early; those frames prime the
//! encoder's lookahead and VBV and are dropped from the output.
//!
//! Every chunk but the last can also be encoded `warmdown` frames past its end and
//! those frames dropped. GOPs are closed at the boundary, so no kept frame refers to
//! them; they only give x264's lookahead (mbtree, VBV planning) a future to see. E1
//! found that the last frames of a chunk otherwise lose quality.

use serde::Serialize;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct Rational {
    pub num: u64,
    pub den: u64,
}

impl Rational {
    pub fn as_f64(self) -> f64 {
        self.num as f64 / self.den as f64
    }

    /// Parse ffprobe's `r_frame_rate` ("24/1", "24000/1001").
    pub fn parse(s: &str) -> Option<Rational> {
        let (n, d) = s.trim().split_once('/').unwrap_or((s.trim(), "1"));
        let r = Rational {
            num: n.parse().ok()?,
            den: d.parse().ok()?,
        };
        (r.num > 0 && r.den > 0).then_some(r)
    }

    /// Seconds at which frame `f` starts.
    pub fn frame_time(self, f: u64) -> f64 {
        f as f64 * self.den as f64 / self.num as f64
    }
}

#[derive(Debug, Clone, Copy, Serialize)]
pub struct PlanParams {
    pub gop_seconds: f64,
    pub gops_per_segment: u64,
    pub segments_per_chunk: u64,
    pub warmup_seconds: f64,
    pub warmdown_seconds: f64,
}

impl Default for PlanParams {
    fn default() -> Self {
        // 2 s GOP, 4 s segment, 60 s chunk (15 segments), 1.5 s warm-up (spec), and
        // 2 s warm-down (spec amendment AM-1, from E1).
        PlanParams {
            gop_seconds: 2.0,
            gops_per_segment: 2,
            segments_per_chunk: 15,
            warmup_seconds: 1.5,
            warmdown_seconds: 2.0,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, serde::Deserialize)]
pub struct ChunkSpec {
    pub index: u64,
    /// First frame this chunk contributes to the output (global index).
    pub first_frame: u64,
    /// Frames this chunk contributes to the output.
    pub frames: u64,
    /// Frames before `first_frame` that are encoded only to warm the encoder.
    pub warmup_frames: u64,
    /// Frames after the chunk's last frame that are encoded only so the lookahead
    /// sees a future, then dropped.
    pub warmdown_frames: u64,
}

impl ChunkSpec {
    pub fn encode_start(&self) -> u64 {
        self.first_frame - self.warmup_frames
    }
    pub fn encode_frames(&self) -> u64 {
        self.warmup_frames + self.frames + self.warmdown_frames
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct ChunkPlan {
    pub fps: Rational,
    pub gop_frames: u64,
    pub chunk_frames: u64,
    pub total_frames: u64,
    pub chunks: Vec<ChunkSpec>,
}

impl ChunkPlan {
    /// Frame indices where one chunk ends and the next begins.
    pub fn boundaries(&self) -> Vec<u64> {
        self.chunks.iter().skip(1).map(|c| c.first_frame).collect()
    }
}

pub fn frames_for(seconds: f64, fps: Rational) -> u64 {
    (seconds * fps.as_f64()).round() as u64
}

pub fn plan(total_frames: u64, fps: Rational, p: &PlanParams) -> ChunkPlan {
    let gop_frames = frames_for(p.gop_seconds, fps).max(1);
    let chunk_frames = gop_frames * p.gops_per_segment * p.segments_per_chunk;
    let warm = frames_for(p.warmup_seconds, fps);
    let down = frames_for(p.warmdown_seconds, fps);
    let mut chunks = vec![];
    let mut first = 0;
    let mut index = 0;
    while first < total_frames {
        let frames = chunk_frames.min(total_frames - first);
        let warmup_frames = if index == 0 { 0 } else { warm.min(first) };
        let warmdown_frames = down.min(total_frames - first - frames);
        chunks.push(ChunkSpec {
            index,
            first_frame: first,
            frames,
            warmup_frames,
            warmdown_frames,
        });
        first += frames;
        index += 1;
    }
    ChunkPlan {
        fps,
        gop_frames,
        chunk_frames,
        total_frames,
        chunks,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn plan_24fps_130s() {
        let fps = Rational::parse("24/1").unwrap();
        let p = plan(130 * 24, fps, &PlanParams::default());
        assert_eq!(p.gop_frames, 48);
        assert_eq!(p.chunk_frames, 1440); // 60 s
        assert_eq!(p.chunks.len(), 3);
        assert_eq!(p.boundaries(), vec![1440, 2880]);
        assert_eq!(p.chunks[0].warmup_frames, 0);
        assert_eq!(p.chunks[1].warmup_frames, 36); // 1.5 s
        assert_eq!(p.chunks[1].encode_start(), 1404);
        assert_eq!(p.chunks[2].frames, 240); // final 10 s
        // Chunks tile the output exactly.
        let total: u64 = p.chunks.iter().map(|c| c.frames).sum();
        assert_eq!(total, 3120);
    }

    #[test]
    fn warmdown_extends_all_but_the_last_chunk() {
        let fps = Rational::parse("24/1").unwrap();
        let p = plan(
            130 * 24,
            fps,
            &PlanParams {
                warmdown_seconds: 2.0,
                ..Default::default()
            },
        );
        assert_eq!(p.chunks[0].warmdown_frames, 48);
        assert_eq!(p.chunks[0].encode_frames(), 1440 + 48);
        assert_eq!(p.chunks[1].encode_frames(), 36 + 1440 + 48);
        assert_eq!(
            p.chunks[2].warmdown_frames, 0,
            "nothing after the last chunk"
        );
    }

    #[test]
    fn fractional_frame_rates_stay_frame_exact() {
        let fps = Rational::parse("24000/1001").unwrap();
        let p = plan(10_000, fps, &PlanParams::default());
        assert_eq!(p.gop_frames, 48);
        assert!(p.boundaries().iter().all(|b| b % p.gop_frames == 0));
        assert!((fps.frame_time(1440) - 60.06).abs() < 1e-9);
    }
}
