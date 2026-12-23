//! Clips: a time window of a revision served as a subset of its existing segments (Phase 4 semantic clips).
//! Times are seconds from the start of each rendition's first segment; a clip's own timeline starts at 0.

use crate::manifest::{self, Index, Rendition};
use crate::mp4::TrackKind;

/// Requested times within 1 ms of a segment boundary snap to that boundary.
const EPS: f64 = 0.001;

/// A snapped clip range on the reference rendition's segment boundaries.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Window {
    pub start_s: f64,
    pub end_s: f64,
    pub segments: u32,
}

impl Window {
    pub fn duration_s(&self) -> f64 {
        self.end_s - self.start_s
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SnapError {
    /// `end_s <= start_s`, or not finite.
    Empty,
    /// The range starts at or after the end of the media.
    OutOfRange,
    /// The revision has no segments.
    NoSegments,
}

impl SnapError {
    pub fn message(self) -> &'static str {
        match self {
            SnapError::Empty => "end_s must be after start_s",
            SnapError::OutOfRange => "the range starts after the end of the media",
            SnapError::NoSegments => "the revision has no segments",
        }
    }
}

/// The rendition clips snap to: the first video rendition (video rungs share boundaries), else the first.
fn reference(ix: &Index) -> Option<&Rendition> {
    ix.renditions.iter().find(|r| r.track.kind == TrackKind::Video).or(ix.renditions.first())
}

/// (start, end) in seconds of each segment, relative to the rendition's first segment.
fn bounds(r: &Rendition) -> Vec<(f64, f64)> {
    let ts = r.track.timescale.max(1) as f64;
    let t0 = r.segments.first().map(|s| s.t).unwrap_or(0);
    r.segments.iter().map(|s| (s.t.saturating_sub(t0) as f64 / ts, (s.t.saturating_sub(t0) + s.d) as f64 / ts)).collect()
}

/// Widen `[start_s, end_s)` to whole segments: start snaps down and end up, to the segments containing them.
pub fn snap(ix: &Index, start_s: f64, end_s: f64) -> Result<Window, SnapError> {
    if !start_s.is_finite() || !end_s.is_finite() || end_s <= start_s {
        return Err(SnapError::Empty);
    }
    let b = reference(ix).map(bounds).unwrap_or_default();
    let Some(&(_, total)) = b.last() else { return Err(SnapError::NoSegments) };
    let (start, end) = (start_s.max(0.0), end_s.min(total));
    if start >= total - EPS || end <= 0.0 {
        return Err(SnapError::OutOfRange);
    }
    let first = b.iter().position(|&(_, e)| start < e - EPS).ok_or(SnapError::OutOfRange)?;
    let last = b.iter().rposition(|&(s, _)| end > s + EPS).ok_or(SnapError::Empty)?.max(first);
    Ok(Window { start_s: b[first].0, end_s: b[last].1, segments: (last - first + 1) as u32 })
}

/// The index restricted to `w`: each rendition keeps the segments whose midpoint falls inside the window.
pub fn trim(ix: &Index, w: &Window) -> Index {
    let renditions = ix
        .renditions
        .iter()
        .filter_map(|r| {
            let b = bounds(r);
            let segments: Vec<_> = r
                .segments
                .iter()
                .zip(b)
                .filter(|(_, (s, e))| {
                    let mid = (s + e) / 2.0;
                    mid >= w.start_s && mid < w.end_s
                })
                .map(|(seg, _)| seg.clone())
                .collect();
            (!segments.is_empty()).then(|| Rendition { segments, ..r.clone() })
        })
        .collect();
    Index { duration_s: w.duration_s(), renditions, ..ix.clone() }
}

/// A DASH MPD of a trimmed index whose timeline starts at 0 (`presentationTimeOffset` = first segment time).
pub fn dash_manifest(trimmed: &Index) -> String {
    const REP: &str = "<Representation id=\"";
    const TS: &str = "timescale=\"";
    let mpd = manifest::dash_manifest(&trimmed.renditions, &trimmed.captions);
    let mut out = String::with_capacity(mpd.len() + 64 * trimmed.renditions.len());
    let mut rest = mpd.as_str();
    while let Some(at) = rest.find(REP) {
        let id_end = rest[at + REP.len()..].find('"').map_or(rest.len(), |i| at + REP.len() + i);
        let first = trimmed.renditions.iter().find(|r| manifest::xml_escape(&r.id) == rest[at + REP.len()..id_end]).and_then(|r| r.segments.first());
        let close = rest[at..].find(TS).map(|i| at + i + TS.len()).and_then(|ts| rest[ts..].find('"').map(|i| ts + i + 1));
        let (Some(seg), Some(close)) = (first, close) else {
            out.push_str(&rest[..id_end]);
            rest = &rest[id_end..];
            continue;
        };
        out.push_str(&rest[..close]);
        out.push_str(&format!(" presentationTimeOffset=\"{}\"", seg.t));
        rest = &rest[close..];
    }
    out.push_str(rest);
    out
}

fn parse_ts(s: &str) -> Option<f64> {
    let (hms, ms) = s.trim().split_once('.')?;
    let parts: Vec<f64> = hms.split(':').map(|p| p.parse().ok()).collect::<Option<_>>()?;
    let secs = parts.iter().fold(0.0, |acc, p| acc * 60.0 + p);
    (parts.len() <= 3 && ms.len() == 3).then_some(secs + ms.parse::<f64>().ok()? / 1000.0)
}

fn format_ts(t: f64) -> String {
    let ms = (t.max(0.0) * 1000.0).round() as u64;
    format!("{:02}:{:02}:{:02}.{:03}", ms / 3_600_000, ms / 60_000 % 60, ms / 1000 % 60, ms % 1000)
}

/// WebVTT cues inside `[start_s, end_s)`, cut to it and shifted so the window starts at 0; headers are kept.
pub fn window_vtt(text: &str, start_s: f64, end_s: f64) -> String {
    let text = text.replace("\r\n", "\n");
    let mut out = String::new();
    for (i, block) in text.split("\n\n").enumerate() {
        let lines: Vec<&str> = block.lines().collect();
        let Some(at) = lines.iter().position(|l| l.contains("-->")) else {
            if i == 0 && !block.starts_with("WEBVTT") {
                out.push_str("WEBVTT\n\n");
            } else if i == 0 || block.starts_with("STYLE") || block.starts_with("REGION") {
                out.push_str(block.trim_end());
                out.push_str("\n\n");
            }
            continue;
        };
        let (from, rest) = lines[at].split_once("-->").unwrap_or_default();
        let mut rest = rest.trim_start().splitn(2, char::is_whitespace);
        let (Some(a), Some(b)) = (parse_ts(from), rest.next().and_then(parse_ts)) else { continue };
        if b <= start_s || a >= end_s {
            continue;
        }
        let settings = rest.next().map(|s| format!(" {}", s.trim())).unwrap_or_default();
        for l in &lines[..at] {
            out.push_str(l);
            out.push('\n');
        }
        out.push_str(&format!("{} --> {}{settings}\n", format_ts(a.max(start_s) - start_s), format_ts(b.min(end_s) - start_s)));
        for l in &lines[at + 1..] {
            out.push_str(l);
            out.push('\n');
        }
        out.push('\n');
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::manifest::{ObjectRef, SegmentRef};
    use crate::mp4::TrackInfo;

    fn rendition(id: &str, video: bool, t0: u64, durations: &[u64], chunked: bool) -> Rendition {
        let timescale = if video { 90_000 } else { 48_000 };
        let mut t = t0;
        let segments = durations
            .iter()
            .enumerate()
            .map(|(i, d)| {
                let s = SegmentRef {
                    n: i as u32 + 1,
                    path: if chunked { manifest::chunk_path(id, i as u32 / 2 + 1) } else { manifest::segment_path(id, i as u32 + 1) },
                    t,
                    d: *d,
                    size: 1000,
                    sha256: "x".into(),
                    offset: chunked.then_some((i as u64 % 2) * 1000),
                };
                t += d;
                s
            })
            .collect();
        Rendition {
            id: id.into(),
            track: TrackInfo {
                kind: if video { TrackKind::Video } else { TrackKind::Audio },
                track_id: 1,
                timescale,
                codec: if video { "avc1.64001e".into() } else { "mp4a.40.2".into() },
                width: 640,
                height: 360,
                channels: 2,
                sample_rate: 48_000,
                color: None,
            },
            frame_rate: video.then_some((25, 1)),
            audio_group: video.then(|| "128k".into()),
            language: None,
            default_track: !video,
            init: ObjectRef { path: manifest::init_path(id), size: 700, sha256: "i".into() },
            segments,
            protection: None,
        }
    }

    /// Video: 4 s segments and a 1 s tail (13 s); audio: AAC frame-aligned segments that drift a little.
    fn index(chunked: bool) -> Index {
        Index {
            version: 1,
            asset_id: "a".into(),
            revision_id: "r".into(),
            duration_s: 13.0,
            renditions: vec![
                rendition("360p", true, 0, &[360_000, 360_000, 360_000, 90_000], chunked),
                rendition("audio_128k", false, 0, &[193_536, 191_488, 192_512, 46_464], chunked),
            ],
            captions: vec![],
        }
    }

    fn w(start_s: f64, end_s: f64, segments: u32) -> Window {
        Window { start_s, end_s, segments }
    }

    #[test]
    fn snapping_at_the_boundaries() {
        let ix = index(false);
        assert_eq!(snap(&ix, 0.0, 4.0), Ok(w(0.0, 4.0, 1)), "exact boundaries stay");
        assert_eq!(snap(&ix, 4.0, 8.0), Ok(w(4.0, 8.0, 1)));
        assert_eq!(snap(&ix, 3.9995, 8.0005), Ok(w(4.0, 8.0, 1)), "within 1 ms of a boundary snaps to it");
        assert_eq!(snap(&ix, 3.99, 8.01), Ok(w(0.0, 12.0, 3)), "past the tolerance widens to the next segments");
        assert_eq!(snap(&ix, 5.0, 6.0), Ok(w(4.0, 8.0, 1)), "inside one segment: that segment");
        assert_eq!(snap(&ix, -3.0, 2.0), Ok(w(0.0, 4.0, 1)), "clamped at 0");
        assert_eq!(snap(&ix, 10.0, 99.0), Ok(w(8.0, 13.0, 2)), "clamped at the end, the short tail included");
        assert_eq!(snap(&ix, 12.5, 13.0), Ok(w(12.0, 13.0, 1)));
        assert_eq!(snap(&ix, 0.0, 13.0), Ok(w(0.0, 13.0, 4)), "the whole asset");
        assert_eq!(snap(&ix, 13.0, 14.0), Err(SnapError::OutOfRange));
        assert_eq!(snap(&ix, 12.9995, 14.0), Err(SnapError::OutOfRange));
        assert_eq!(snap(&ix, 6.0, 6.0), Err(SnapError::Empty));
        assert_eq!(snap(&ix, 7.0, 6.0), Err(SnapError::Empty));
        assert_eq!(snap(&ix, f64::NAN, 6.0), Err(SnapError::Empty));
        assert_eq!(snap(&ix, -5.0, -1.0), Err(SnapError::OutOfRange));
        let empty = Index { renditions: vec![], ..ix };
        assert_eq!(snap(&empty, 0.0, 4.0), Err(SnapError::NoSegments));
    }

    #[test]
    fn trim_keeps_aligned_segments_of_every_rendition() {
        let ix = index(false);
        let t = trim(&ix, &w(4.0, 12.0, 2));
        let numbers = |i: usize| t.renditions[i].segments.iter().map(|s| s.n).collect::<Vec<_>>();
        assert_eq!(numbers(0), [2, 3]);
        assert_eq!(numbers(1), [2, 3], "audio boundaries drift by a frame; midpoints decide");
        assert_eq!(t.duration_s, 8.0);
        let media = manifest::media_playlist(&t.renditions[0]);
        assert!(media.contains("#EXT-X-MAP:URI=\"../../cmaf/360p/init.mp4\""), "{media}");
        assert!(media.contains("../../cmaf/360p/seg_00002.m4s\n") && media.contains("seg_00003.m4s") && !media.contains("seg_00001") && !media.contains("seg_00004"), "{media}");
        assert!(!media.contains("DISCONTINUITY"), "one contiguous run of one encode");
        let mpd = dash_manifest(&t);
        assert!(mpd.contains("timescale=\"90000\" presentationTimeOffset=\"360000\""), "{mpd}");
        assert!(mpd.contains("timescale=\"48000\" presentationTimeOffset=\"193536\""), "{mpd}");
        assert!(mpd.contains("startNumber=\"2\"") && mpd.contains("mediaPresentationDuration=\"PT8.000S\""), "{mpd}");
        // The MPD orders representations by height, not index order: each still gets its own offset.
        let mut ix = index(false);
        let mut low = rendition("240p", true, 0, &[360_000, 360_000, 360_000, 90_000], false);
        low.track.height = 240;
        ix.renditions.push(low);
        let mpd = dash_manifest(&trim(&ix, &w(4.0, 12.0, 2)));
        assert_eq!(mpd.matches("presentationTimeOffset=").count(), 3, "{mpd}");
        assert!(mpd.find("id=\"240p\"").unwrap() < mpd.find("id=\"360p\"").unwrap(), "{mpd}");
    }

    #[test]
    fn chunk_files_keep_their_byte_ranges() {
        let t = trim(&index(true), &w(4.0, 8.0, 1));
        let media = manifest::media_playlist(&t.renditions[0]);
        assert!(media.contains("#EXT-X-BYTERANGE:1000@1000\n../../cmaf/360p/chunk_00001.mp4\n"), "{media}");
        assert_eq!(media.matches("#EXTINF").count(), 1);
        let mpd = dash_manifest(&t);
        assert!(mpd.contains("<SegmentList timescale=\"90000\" presentationTimeOffset=\"360000\">"), "{mpd}");
        assert!(mpd.contains("mediaRange=\"1000-1999\""), "{mpd}");
    }

    #[test]
    fn captions_are_windowed_and_shifted() {
        let vtt = "WEBVTT\nKind: captions\n\n1\n00:00:01.000 --> 00:00:03.000\nbefore\n\n00:00:03.500 --> 00:00:05.000 align:start\nacross the start\n\n00:00:06.000 --> 00:00:07.000\ninside\nsecond line\n\n00:00:07.500 --> 00:00:09.000\nacross the end\n\n00:01:00.000 --> 00:01:02.000\nafter\n";
        let out = window_vtt(vtt, 4.0, 8.0);
        assert!(out.starts_with("WEBVTT\nKind: captions\n\n"), "{out}");
        assert!(!out.contains("before") && !out.contains("after"), "{out}");
        assert!(out.contains("00:00:00.000 --> 00:00:01.000 align:start\nacross the start\n"), "{out}");
        assert!(out.contains("00:00:02.000 --> 00:00:03.000\ninside\nsecond line\n"), "{out}");
        assert!(out.contains("00:00:03.500 --> 00:00:04.000\nacross the end\n"), "{out}");
        assert_eq!(window_vtt("WEBVTT\n\n00:10.000 --> 00:11.000\nshort form\n", 9.0, 12.0), "WEBVTT\n\n00:00:01.000 --> 00:00:02.000\nshort form\n\n");
        assert_eq!(window_vtt("", 0.0, 1.0), "WEBVTT\n\n");
    }
}
