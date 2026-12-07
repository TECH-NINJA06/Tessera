//! Cut ffmpeg's fragments into CMAF segments on the global grid.
//!
//! Video: every chunk encode yields `[warm-up GOP][kept GOPs...][warm-down GOP]`
//! (closed GOPs forced on the global grid, one fragment each). [`cut_video`] drops
//! the warm frames at fragment boundaries, without re-encoding, and groups the kept
//! GOPs into segments of `frames_per_segment` frames, re-timed so frame `k` of the
//! chunk lands at global frame `first_frame + k`. Segment `n` (1-based) always
//! covers global frames `[(n-1)·F, n·F)`, so segments from different chunks, and
//! from different rungs, line up exactly.

use crate::mp4::{Fmp4, Mp4Error};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Segment {
    /// 1-based segment number on the global grid.
    pub number: u32,
    /// Start (track timescale).
    pub start: u64,
    pub duration: u64,
    pub frames: u64,
    pub bytes: Vec<u8>,
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum SegmentError {
    #[error(transparent)]
    Mp4(#[from] Mp4Error),
    #[error("{0}")]
    Layout(String),
}

/// Frames to keep from a chunk encode: a count, or everything to the end of the
/// file (the last chunk, whose true length is whatever the decoder produced).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Keep {
    Frames(u64),
    ToEnd,
}

pub struct VideoCut {
    pub segments: Vec<Segment>,
    pub kept_frames: u64,
}

/// See the module docs. `frame_duration` is in the track timescale and every
/// fragment must be CFR at that duration.
pub fn cut_video(
    f: &Fmp4,
    skip_frames: u64,
    keep: Keep,
    first_frame: u64,
    frames_per_segment: u64,
    frame_duration: u64,
) -> Result<VideoCut, SegmentError> {
    let err = |m: String| Err(SegmentError::Layout(m));
    if frames_per_segment == 0 || frame_duration == 0 {
        return err("frames_per_segment and frame_duration must be positive".into());
    }
    if first_frame % frames_per_segment != 0 {
        return err(format!(
            "chunk starts at frame {first_frame}, not on the {frames_per_segment}-frame segment grid"
        ));
    }
    let mut seen = 0u64; // frames of the file walked so far
    let mut kept = 0u64;
    let mut out: Vec<Segment> = vec![];
    let mut frags_in_segment = 0u32;
    for (i, frag) in f.fragments.iter().enumerate() {
        let n = frag.samples as u64;
        if frag.duration != n * frame_duration {
            return err(format!(
                "fragment {i}: {} ticks for {n} frames (want {} per frame: not CFR)",
                frag.duration, frame_duration
            ));
        }
        if seen < skip_frames {
            if seen + n > skip_frames {
                return err(format!(
                    "warm-up of {skip_frames} frames ends inside fragment {i} ({seen}..{})",
                    seen + n
                ));
            }
            seen += n;
            continue;
        }
        if let Keep::Frames(limit) = keep {
            if kept >= limit {
                break; // warm-down
            }
            if kept + n > limit {
                return err(format!(
                    "keeping {limit} frames ends inside fragment {i} ({kept}..{})",
                    kept + n
                ));
            }
        }
        if !frag.starts_with_sync {
            return err(format!("fragment {i} does not start with a keyframe"));
        }
        let g = first_frame + kept;
        let number = g / frames_per_segment + 1;
        let offset = g % frames_per_segment;
        if offset + n > frames_per_segment {
            return err(format!(
                "fragment {i} (frames {g}..{}) crosses a segment boundary",
                g + n
            ));
        }
        let number = u32::try_from(number)
            .map_err(|_| SegmentError::Layout("segment number overflow".into()))?;
        // mfhd sequence numbers only need to increase within a track.
        let same = out.last().is_some_and(|s| s.number == number);
        frags_in_segment = if same { frags_in_segment + 1 } else { 0 };
        let seq = number
            .checked_mul(16)
            .and_then(|x| x.checked_add(frags_in_segment))
            .ok_or_else(|| SegmentError::Layout("sequence number overflow".into()))?;
        let bytes = f.retime(frag, g * frame_duration, seq)?;
        match out.last_mut() {
            Some(s) if same => {
                s.duration += frag.duration;
                s.frames += n;
                s.bytes.extend(bytes);
            }
            _ => {
                if offset != 0 {
                    return err(format!("segment {number} would start mid-segment (frame {g})"));
                }
                out.push(Segment {
                    number,
                    start: g * frame_duration,
                    duration: frag.duration,
                    frames: n,
                    bytes,
                });
            }
        }
        seen += n;
        kept += n;
    }
    if let Keep::Frames(limit) = keep
        && kept < limit
    {
        return err(format!("the encode produced {kept} of {limit} frames"));
    }
    // Every segment but the last must be full.
    let full = out.len().saturating_sub(1);
    if let Some(s) = out[..full].iter().find(|s| s.frames != frames_per_segment) {
        return err(format!("segment {} has {} of {frames_per_segment} frames", s.number, s.frames));
    }
    Ok(VideoCut {
        segments: out,
        kept_frames: kept,
    })
}

/// Audio: one segment per fragment, numbered from 1, timing kept as encoded.
pub fn cut_audio(f: &Fmp4) -> Result<Vec<Segment>, SegmentError> {
    let mut out = vec![];
    for (i, frag) in f.fragments.iter().enumerate() {
        let number = (i + 1) as u32;
        out.push(Segment {
            number,
            start: frag.decode_time,
            duration: frag.duration,
            frames: frag.samples as u64,
            bytes: f.retime(frag, frag.decode_time, number)?,
        });
    }
    Ok(out)
}

/// A track timescale in which `fps` has an integer frame duration: 90 kHz when it
/// divides evenly (25, 30, 50, 60, 29.97...), else the rate's numerator.
pub fn video_timescale(fps_num: u64, fps_den: u64) -> (u32, u64) {
    if (90_000 * fps_den) % fps_num == 0 {
        (90_000, 90_000 * fps_den / fps_num)
    } else {
        let mut ts = fps_num;
        while ts < 10_000 {
            ts *= 10;
        }
        (ts as u32, ts * fps_den / fps_num)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn timescales_give_integer_frame_durations() {
        assert_eq!(video_timescale(25, 1), (90_000, 3600));
        assert_eq!(video_timescale(30000, 1001), (90_000, 3003));
        assert_eq!(video_timescale(24000, 1001), (24_000, 1001));
        assert_eq!(video_timescale(60, 1), (90_000, 1500));
        let (ts, d) = video_timescale(7, 1);
        assert_eq!(ts as u64 % 7, 0);
        assert_eq!(d * 7, ts as u64);
    }
}
