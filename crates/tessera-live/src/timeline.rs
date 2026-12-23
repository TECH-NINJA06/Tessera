//! One rendition's live timeline: fragments become LL-HLS parts and segments, rendered as a media playlist with
//! `EXT-X-PART`, `EXT-X-PRELOAD-HINT` and blocking reload; the complete segments are the recording.

use bytes::{Bytes, BytesMut};
use tessera_packager::manifest::{ObjectRef, Rendition, SegmentRef, segment_path};
use tessera_packager::mp4::{TrackInfo, TrackKind};
use tessera_packager::sha256_hex;

/// Segment and part durations of a latency mode.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Timing {
    pub segment_s: f64,
    /// `None`: no partial segments (standard latency).
    pub part_s: Option<f64>,
}

impl Timing {
    /// LL-HLS: 2 s segments of 0.5 s parts, a keyframe every second.
    pub const LOW: Timing = Timing { segment_s: 2.0, part_s: Some(0.5) };
    /// Plain live HLS: 4 s segments, a keyframe every 2 s.
    pub const STANDARD: Timing = Timing { segment_s: 4.0, part_s: None };

    pub fn for_mode(mode: &str) -> Timing {
        if mode == "standard" { Timing::STANDARD } else { Timing::LOW }
    }

    pub fn gop_s(&self) -> f64 {
        if self.part_s.is_some() { 1.0 } else { self.segment_s / 2.0 }
    }

    pub fn target_duration(&self) -> u64 {
        self.segment_s.ceil() as u64
    }

    /// Players start this far behind the live edge (three part targets).
    pub fn part_hold_back(&self) -> Option<f64> {
        self.part_s.map(|p| p * 3.0)
    }
}

pub const LIVE_MASTER: &str = "live/master.m3u8";
pub const LIVE_MPD: &str = "live/manifest.mpd";

pub fn live_playlist_path(rendition: &str) -> String {
    format!("live/{rendition}.m3u8")
}

pub fn part_path(rendition: &str, msn: u32, part: usize) -> String {
    format!("cmaf/{rendition}/part_{msn:05}.{part}.m4s")
}

/// A fragment's timing (track timescale).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FragInfo {
    pub decode_time: u64,
    pub duration: u64,
    pub samples: u32,
    pub starts_with_sync: bool,
}

impl From<&tessera_packager::mp4::Fragment> for FragInfo {
    fn from(f: &tessera_packager::mp4::Fragment) -> Self {
        FragInfo { decode_time: f.decode_time, duration: f.duration, samples: f.samples, starts_with_sync: f.starts_with_sync }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartMeta {
    pub duration: u64,
    pub independent: bool,
    pub size: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SegMeta {
    pub n: u32,
    pub t: u64,
    pub d: u64,
    pub size: u64,
    pub sha256: String,
    pub parts: Vec<PartMeta>,
}

#[derive(Debug)]
struct Building {
    n: u32,
    t: u64,
    d: u64,
    parts: Vec<PartMeta>,
    bytes: BytesMut,
}

/// What one fragment produced: segments completed by it (written first), then its part.
#[derive(Debug, Default)]
pub struct Pushed {
    pub completed: Vec<(String, Bytes)>,
    pub part: Option<(String, Bytes)>,
}

pub struct Track {
    pub id: String,
    pub info: TrackInfo,
    pub frame_rate: Option<(u64, u64)>,
    pub timing: Timing,
    seg_ticks: u64,
    tol: u64,
    pub segments: Vec<SegMeta>,
    current: Option<Building>,
    pub ended: bool,
    max_part: u64,
}

/// `samples` frames over `ticks`: 30/1, 25/1, 30000/1001...
pub fn frame_rate(samples: u32, ticks: u64, timescale: u32) -> Option<(u64, u64)> {
    if samples == 0 || ticks == 0 {
        return None;
    }
    let fps = samples as f64 * timescale as f64 / ticks as f64;
    if (fps - fps.round()).abs() < 0.01 {
        return Some((fps.round() as u64, 1));
    }
    let ntsc = fps * 1.001;
    if (ntsc - ntsc.round()).abs() < 0.01 {
        return Some((ntsc.round() as u64 * 1000, 1001));
    }
    Some(((fps * 1000.0).round() as u64, 1000))
}

use crate::manifest::iso_time as iso_ms;

impl Track {
    pub fn new(id: &str, info: TrackInfo, timing: Timing) -> Track {
        let ts = info.timescale.max(1) as u64;
        Track {
            id: id.to_string(),
            seg_ticks: (timing.segment_s * ts as f64).round() as u64,
            tol: (ts / 200).max(1),
            info,
            frame_rate: None,
            timing,
            segments: vec![],
            current: None,
            ended: false,
            max_part: 0,
        }
    }

    fn secs(&self, ticks: u64) -> f64 {
        ticks as f64 / self.info.timescale.max(1) as f64
    }

    fn close(&mut self) -> Option<(String, Bytes)> {
        let b = self.current.take()?;
        let bytes = b.bytes.freeze();
        self.segments.push(SegMeta { n: b.n, t: b.t, d: b.d, size: bytes.len() as u64, sha256: sha256_hex(&bytes), parts: b.parts });
        Some((segment_path(&self.id, b.n), bytes))
    }

    /// Add one fragment (a part).
    pub fn push(&mut self, f: &FragInfo, bytes: Bytes) -> Pushed {
        let video = self.info.kind == TrackKind::Video;
        let mut out = Pushed::default();
        if video && self.frame_rate.is_none() {
            self.frame_rate = frame_rate(f.samples, f.duration, self.info.timescale);
        }
        if let Some(b) = &self.current {
            let boundary = (b.n as u64 + 1) * self.seg_ticks;
            if f.decode_time + self.tol >= boundary && (!video || f.starts_with_sync) {
                out.completed.extend(self.close());
            }
        }
        let next = match self.segments.last() {
            Some(s) => s.n + 1,
            None => ((f.decode_time + self.tol) / self.seg_ticks.max(1)) as u32,
        };
        let b = self.current.get_or_insert_with(|| Building { n: next, t: f.decode_time, d: 0, parts: vec![], bytes: BytesMut::new() });
        b.parts.push(PartMeta { duration: f.duration, independent: !video || f.starts_with_sync, size: bytes.len() as u64 });
        b.d += f.duration;
        b.bytes.extend_from_slice(&bytes);
        self.max_part = self.max_part.max(f.duration);
        let (n, idx, end) = (b.n, b.parts.len() - 1, b.t + b.d);
        if self.timing.part_s.is_some() {
            out.part = Some((part_path(&self.id, n, idx), bytes));
        }
        // Complete as soon as the segment is long enough: the next keyframe falls on the boundary.
        if end + self.tol >= (n as u64 + 1) * self.seg_ticks {
            out.completed.extend(self.close());
        }
        out
    }

    /// The encoder stopped: the last segment is complete.
    pub fn finish(&mut self) -> Option<(String, Bytes)> {
        self.ended = true;
        self.close()
    }

    /// Paths of every part written so far.
    pub fn part_paths(&self) -> Vec<String> {
        let mut v: Vec<String> = self.segments.iter().flat_map(|s| (0..s.parts.len()).map(move |i| part_path(&self.id, s.n, i))).collect();
        if let Some(b) = &self.current {
            v.extend((0..b.parts.len()).map(|i| part_path(&self.id, b.n, i)));
        }
        v
    }

    fn part_target(&self) -> f64 {
        let max = self.secs(self.max_part);
        let p = self.timing.part_s.unwrap_or(0.0);
        // Audio parts end on a frame boundary (0.512 s of AAC for 0.5 s).
        if max > p { (max * 1000.0).ceil() / 1000.0 } else { p }
    }

    /// The live media playlist: the DVR window, parts near the live edge, a preload hint, `ENDLIST` once ended.
    pub fn media_playlist(&self, dvr_window_s: f64, pdt_base_ms: Option<i64>) -> String {
        let parts = self.timing.part_s.is_some();
        let mut out = String::from("#EXTM3U\n#EXT-X-VERSION:9\n");
        out.push_str(&format!("#EXT-X-TARGETDURATION:{}\n", self.timing.target_duration()));
        match self.timing.part_hold_back() {
            Some(phb) if !self.ended => {
                out.push_str(&format!("#EXT-X-SERVER-CONTROL:CAN-BLOCK-RELOAD=YES,PART-HOLD-BACK={:.3}\n", phb.max(self.part_target() * 3.0)));
                out.push_str(&format!("#EXT-X-PART-INF:PART-TARGET={:.3}\n", self.part_target()));
            }
            None if !self.ended => out.push_str("#EXT-X-SERVER-CONTROL:CAN-BLOCK-RELOAD=YES\n"),
            _ => {}
        }
        let edge = self.current.as_ref().map(|b| b.t + b.d).or_else(|| self.segments.last().map(|s| s.t + s.d)).unwrap_or(0);
        let window = (dvr_window_s * self.info.timescale as f64) as u64;
        let first = self.segments.iter().position(|s| s.t + s.d + window > edge).unwrap_or(self.segments.len());
        let shown = &self.segments[first..];
        let seq = shown.first().map(|s| s.n).or(self.current.as_ref().map(|b| b.n)).unwrap_or(0);
        out.push_str(&format!("#EXT-X-MEDIA-SEQUENCE:{seq}\n"));
        if self.info.kind == TrackKind::Video {
            out.push_str("#EXT-X-INDEPENDENT-SEGMENTS\n");
        }
        out.push_str(&format!("#EXT-X-MAP:URI=\"../cmaf/{}/init.mp4\"\n", self.id));
        let pdt = |t: u64| pdt_base_ms.map(|b| format!("#EXT-X-PROGRAM-DATE-TIME:{}\n", iso_ms(b + (self.secs(t) * 1000.0).round() as i64)));
        let with_parts_from = shown.len().saturating_sub(2);
        let part_lines = |out: &mut String, n: u32, ps: &[PartMeta]| {
            for (i, p) in ps.iter().enumerate() {
                out.push_str(&format!(
                    "#EXT-X-PART:DURATION={:.5},URI=\"../{}\"{}\n",
                    self.secs(p.duration),
                    part_path(&self.id, n, i),
                    if p.independent { ",INDEPENDENT=YES" } else { "" }
                ));
            }
        };
        for (i, s) in shown.iter().enumerate() {
            out.push_str(&pdt(s.t).unwrap_or_default());
            if parts && !self.ended && i >= with_parts_from {
                part_lines(&mut out, s.n, &s.parts);
            }
            out.push_str(&format!("#EXTINF:{:.5},\n../{}\n", self.secs(s.d), segment_path(&self.id, s.n)));
        }
        if self.ended {
            out.push_str("#EXT-X-ENDLIST\n");
            return out;
        }
        if let Some(b) = &self.current {
            out.push_str(&pdt(b.t).unwrap_or_default());
            if parts {
                part_lines(&mut out, b.n, &b.parts);
            }
        }
        if parts {
            let (n, i) = match &self.current {
                Some(b) => (b.n, b.parts.len()),
                None => (self.segments.last().map_or(0, |s| s.n + 1), 0),
            };
            out.push_str(&format!("#EXT-X-PRELOAD-HINT:TYPE=PART,URI=\"../{}\"\n", part_path(&self.id, n, i)));
        }
        out
    }

    /// The complete segments as a VOD rendition (the recording).
    pub fn rendition(&self, init: ObjectRef, audio_group: Option<String>) -> Rendition {
        Rendition {
            id: self.id.clone(),
            track: self.info.clone(),
            frame_rate: self.frame_rate,
            audio_group,
            language: None,
            default_track: self.info.kind == TrackKind::Audio,
            init,
            segments: self
                .segments
                .iter()
                .map(|s| SegmentRef { n: s.n, path: segment_path(&self.id, s.n), t: s.t, d: s.d, size: s.size, sha256: s.sha256.clone(), offset: None })
                .collect(),
            protection: None,
        }
    }

    pub fn duration_s(&self) -> f64 {
        self.secs(self.segments.iter().map(|s| s.d).sum::<u64>() + self.current.as_ref().map_or(0, |b| b.d))
    }
}

/// What a media playlist holds, for blocking reload: complete segments, parts of the next one, and `ENDLIST`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PlaylistState {
    /// The segment being built (after the last complete one).
    pub next_msn: u64,
    pub parts_in_next: u64,
    pub ended: bool,
    pub target_duration: u64,
}

impl PlaylistState {
    pub fn parse(text: &str) -> Option<PlaylistState> {
        let (mut seq, mut complete, mut parts, mut ended, mut td): (Option<u64>, u64, u64, bool, u64) = (None, 0, 0, false, 0);
        for l in text.lines() {
            if let Some(v) = l.strip_prefix("#EXT-X-MEDIA-SEQUENCE:") {
                seq = v.trim().parse().ok();
            } else if let Some(v) = l.strip_prefix("#EXT-X-TARGETDURATION:") {
                td = v.trim().parse().unwrap_or(0);
            } else if l.starts_with("#EXTINF:") {
                complete += 1;
                parts = 0;
            } else if l.starts_with("#EXT-X-PART:") {
                parts += 1;
            } else if l.starts_with("#EXT-X-ENDLIST") {
                ended = true;
            }
        }
        // Parts listed before an EXTINF belong to that (complete) segment.
        let trailing = text.rsplit("#EXTINF:").next().map_or(0, |tail| tail.matches("#EXT-X-PART:").count() as u64);
        let parts_in_next = if complete == 0 { parts } else { trailing };
        Some(PlaylistState { next_msn: seq? + complete, parts_in_next, ended, target_duration: td })
    }

    /// Does the playlist already hold `msn` (complete) or part `part` of it?
    pub fn has(&self, msn: u64, part: Option<u64>) -> bool {
        if self.ended || msn < self.next_msn {
            return true;
        }
        match part {
            Some(p) => msn == self.next_msn && p < self.parts_in_next,
            None => false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn video_info() -> TrackInfo {
        TrackInfo { kind: TrackKind::Video, track_id: 1, timescale: 90000, codec: "avc1.64002a".into(), width: 1920, height: 1080, channels: 0, sample_rate: 0, color: None }
    }

    fn frag(t: u64, d: u64, sync: bool) -> FragInfo {
        FragInfo { decode_time: t, duration: d, samples: 15, starts_with_sync: sync }
    }

    #[test]
    fn parts_become_segments_and_playlists() {
        let mut t = Track::new("1080p", video_info(), Timing::LOW);
        let mut paths = vec![];
        for i in 0..9u64 {
            let p = t.push(&frag(i * 45000, 45000, i % 2 == 0), Bytes::from(vec![i as u8; 10]));
            paths.extend(p.completed.iter().map(|c| c.0.clone()));
            assert_eq!(p.part.unwrap().0, part_path("1080p", (i / 4) as u32, (i % 4) as usize));
        }
        assert_eq!(paths, ["cmaf/1080p/seg_00000.m4s", "cmaf/1080p/seg_00001.m4s"]);
        assert_eq!(t.frame_rate, Some((30, 1)));
        assert_eq!(t.segments[1].size, 40);
        let pl = t.media_playlist(3600.0, Some(1_766_000_000_000));
        assert!(pl.contains("#EXT-X-SERVER-CONTROL:CAN-BLOCK-RELOAD=YES,PART-HOLD-BACK=1.500\n#EXT-X-PART-INF:PART-TARGET=0.500"), "{pl}");
        assert!(pl.contains("#EXT-X-MEDIA-SEQUENCE:0\n"), "{pl}");
        assert!(pl.contains("#EXT-X-PART:DURATION=0.50000,URI=\"../cmaf/1080p/part_00002.0.m4s\",INDEPENDENT=YES\n#EXT-X-PRELOAD-HINT:TYPE=PART,URI=\"../cmaf/1080p/part_00002.1.m4s\""), "{pl}");
        assert!(pl.contains("#EXTINF:2.00000,\n../cmaf/1080p/seg_00001.m4s"), "{pl}");
        assert!(pl.contains(&format!("#EXT-X-PROGRAM-DATE-TIME:{}\n", iso_ms(1_766_000_002_000))), "{pl}");
        assert_eq!(iso_ms(1_500), "1970-01-01T00:00:01.500Z");
        let st = PlaylistState::parse(&pl).unwrap();
        assert_eq!(st, PlaylistState { next_msn: 2, parts_in_next: 1, ended: false, target_duration: 2 });
        assert!(st.has(1, None) && st.has(1, Some(9)) && st.has(2, Some(0)));
        assert!(!st.has(2, Some(1)) && !st.has(2, None) && !st.has(3, Some(0)));
        // A small DVR window drops old segments from the playlist (not from the recording).
        let pl = t.media_playlist(2.5, None);
        assert!(pl.contains("#EXT-X-MEDIA-SEQUENCE:1\n") && !pl.contains("seg_00000"), "{pl}");
        assert_eq!(t.part_paths().len(), 9);
        let last = t.finish().unwrap();
        assert_eq!(last.0, "cmaf/1080p/seg_00002.m4s");
        let pl = t.media_playlist(3600.0, None);
        assert!(pl.ends_with("#EXT-X-ENDLIST\n") && !pl.contains("EXT-X-PART") && !pl.contains("PRELOAD"), "{pl}");
        assert!(PlaylistState::parse(&pl).unwrap().has(99, Some(0)));
        let r = t.rendition(ObjectRef { path: "cmaf/1080p/init.mp4".into(), size: 1, sha256: "x".into() }, Some("128k".into()));
        assert_eq!((r.segments.len(), r.segments[2].d, r.duration_s()), (3, 45000, 4.5));
    }

    #[test]
    fn audio_parts_cut_on_frame_boundaries() {
        let info = TrackInfo { kind: TrackKind::Audio, timescale: 48000, codec: "mp4a.40.2".into(), width: 0, height: 0, channels: 2, sample_rate: 48000, track_id: 1, color: None };
        let mut t = Track::new("audio_128k", info, Timing::LOW);
        let mut done = vec![];
        for i in 0..9u64 {
            done.extend(t.push(&frag(i * 24576, 24576, true), Bytes::from_static(b"a")).completed);
        }
        // 0.512 s parts: segments end at 2.048 s and 4.096 s.
        assert_eq!(t.segments.iter().map(|s| (s.n, s.t, s.parts.len())).collect::<Vec<_>>(), [(0, 0, 4), (1, 98304, 4)]);
        assert_eq!(done.len(), 2);
        assert!(t.media_playlist(60.0, None).contains("PART-TARGET=0.512"));
    }

    #[test]
    fn standard_latency_has_no_parts() {
        let mut t = Track::new("720p", video_info(), Timing::STANDARD);
        let p = t.push(&frag(0, 180000, true), Bytes::from_static(b"x"));
        assert!(p.part.is_none() && p.completed.is_empty());
        let p = t.push(&frag(180000, 180000, true), Bytes::from_static(b"y"));
        assert_eq!(p.completed.len(), 1);
        let pl = t.media_playlist(60.0, None);
        assert!(!pl.contains("PART") && pl.contains("CAN-BLOCK-RELOAD=YES"), "{pl}");
        assert_eq!(frame_rate(15, 45045, 90000), Some((30000, 1001)));
    }
}
