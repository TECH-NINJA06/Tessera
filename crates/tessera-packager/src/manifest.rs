//! HLS, DASH and index.json for a revision folder (spec: "Folder layout in customer
//! storage"). Every URI is relative, so a revision folder copied anywhere plays from
//! a static file server with no Tessera service running (spec P4).
//!
//! ```text
//! <revision>/hls/master.m3u8            committed rungs only
//! <revision>/hls/<rendition>/media.m3u8
//! <revision>/cmaf/<rendition>/init.mp4, seg_00001.m4s ...
//! <revision>/dash/manifest.mpd
//! <revision>/index.json                 segment table with SHA-256 per object
//! ```

use serde::{Deserialize, Serialize};

use crate::mp4::{TrackInfo, TrackKind};

pub fn init_path(rendition: &str) -> String {
    format!("cmaf/{rendition}/init.mp4")
}

pub fn segment_path(rendition: &str, number: u32) -> String {
    format!("cmaf/{rendition}/seg_{number:05}.m4s")
}

pub fn media_playlist_path(rendition: &str) -> String {
    format!("hls/{rendition}/media.m3u8")
}

pub const MASTER_PLAYLIST: &str = "hls/master.m3u8";
pub const DASH_MANIFEST: &str = "dash/manifest.mpd";
pub const INDEX: &str = "index.json";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ObjectRef {
    /// Relative to the revision folder.
    pub path: String,
    pub size: u64,
    pub sha256: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SegmentRef {
    pub n: u32,
    pub path: String,
    /// Start and duration in the rendition's timescale.
    pub t: u64,
    pub d: u64,
    pub size: u64,
    pub sha256: String,
    /// Byte offset inside a chunk file (Tier B/C); `None` for one object per
    /// segment (Tier A).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub offset: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Rendition {
    /// `360p`, `audio_128k`, ...
    pub id: String,
    pub track: TrackInfo,
    /// Exact frame rate as `num/den` (video).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub frame_rate: Option<(u64, u64)>,
    /// Audio group this video rendition plays with (HLS GROUP-ID).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub audio_group: Option<String>,
    pub init: ObjectRef,
    pub segments: Vec<SegmentRef>,
}

impl Rendition {
    pub fn duration_s(&self) -> f64 {
        let ticks: u64 = self.segments.iter().map(|s| s.d).sum();
        ticks as f64 / self.track.timescale as f64
    }

    fn seg_seconds(&self, s: &SegmentRef) -> f64 {
        s.d as f64 / self.track.timescale as f64
    }

    /// Peak bits per second over segments (HLS BANDWIDTH).
    pub fn peak_bandwidth(&self) -> u64 {
        self.segments
            .iter()
            .map(|s| (s.size as f64 * 8.0 / self.seg_seconds(s).max(0.001)).ceil() as u64)
            .max()
            .unwrap_or(0)
    }

    pub fn average_bandwidth(&self) -> u64 {
        let bytes: u64 = self.segments.iter().map(|s| s.size).sum();
        (bytes as f64 * 8.0 / self.duration_s().max(0.001)).ceil() as u64
    }

    fn is_video(&self) -> bool {
        self.track.kind == TrackKind::Video
    }
}

/// An HLS audio group: `audio_128k` plays with most rungs, `audio_64k` with 240p.
pub fn audio_group_id(rendition: &str) -> String {
    rendition.trim_start_matches("audio_").to_string()
}

pub fn media_playlist(r: &Rendition) -> String {
    let max = r
        .segments
        .iter()
        .map(|s| r.seg_seconds(s))
        .fold(0.0f64, f64::max);
    let mut out = String::from("#EXTM3U\n#EXT-X-VERSION:7\n");
    out.push_str(&format!("#EXT-X-TARGETDURATION:{}\n", max.round().max(1.0) as u64));
    out.push_str("#EXT-X-MEDIA-SEQUENCE:1\n#EXT-X-PLAYLIST-TYPE:VOD\n#EXT-X-INDEPENDENT-SEGMENTS\n");
    out.push_str(&format!("#EXT-X-MAP:URI=\"../../{}\"\n", r.init.path));
    for s in &r.segments {
        out.push_str(&format!("#EXTINF:{:.6},\n../../{}\n", r.seg_seconds(s), s.path));
    }
    out.push_str("#EXT-X-ENDLIST\n");
    out
}

fn fps_string(fr: (u64, u64)) -> String {
    format!("{:.3}", fr.0 as f64 / fr.1 as f64)
}

pub fn master_playlist(renditions: &[Rendition]) -> String {
    let mut out = String::from("#EXTM3U\n#EXT-X-VERSION:7\n#EXT-X-INDEPENDENT-SEGMENTS\n");
    let audio: Vec<&Rendition> = renditions.iter().filter(|r| !r.is_video()).collect();
    for a in &audio {
        out.push_str(&format!(
            "#EXT-X-MEDIA:TYPE=AUDIO,GROUP-ID=\"{}\",NAME=\"audio\",DEFAULT=YES,AUTOSELECT=YES,CHANNELS=\"{}\",URI=\"{}/media.m3u8\"\n",
            audio_group_id(&a.id),
            a.track.channels.max(1),
            a.id
        ));
    }
    let mut video: Vec<&Rendition> = renditions.iter().filter(|r| r.is_video()).collect();
    if video.is_empty() {
        // Audio-only source (EC-M05): each audio rendition is a variant.
        for a in &audio {
            out.push_str(&format!(
                "#EXT-X-STREAM-INF:BANDWIDTH={},AVERAGE-BANDWIDTH={},CODECS=\"{}\"
{}/media.m3u8
",
                a.peak_bandwidth(),
                a.average_bandwidth(),
                a.track.codec,
                a.id
            ));
        }
        return out;
    }
    video.sort_by_key(|r| (r.track.height, r.track.width));
    for v in video {
        let group = v
            .audio_group
            .as_ref()
            .and_then(|g| audio.iter().find(|a| &audio_group_id(&a.id) == g));
        let (peak, avg, codecs) = match group {
            Some(a) => (
                v.peak_bandwidth() + a.peak_bandwidth(),
                v.average_bandwidth() + a.average_bandwidth(),
                format!("{},{}", v.track.codec, a.track.codec),
            ),
            None => (v.peak_bandwidth(), v.average_bandwidth(), v.track.codec.clone()),
        };
        out.push_str(&format!(
            "#EXT-X-STREAM-INF:BANDWIDTH={peak},AVERAGE-BANDWIDTH={avg},CODECS=\"{codecs}\",RESOLUTION={}x{}",
            v.track.width, v.track.height
        ));
        if let Some(fr) = v.frame_rate {
            out.push_str(&format!(",FRAME-RATE={}", fps_string(fr)));
        }
        if let Some(a) = group {
            out.push_str(&format!(",AUDIO=\"{}\"", audio_group_id(&a.id)));
        }
        out.push_str(&format!("\n{}/media.m3u8\n", v.id));
    }
    out
}

fn xml_escape(s: &str) -> String {
    s.replace('&', "&amp;").replace('<', "&lt;").replace('>', "&gt;").replace('"', "&quot;")
}

fn iso_duration(seconds: f64) -> String {
    format!("PT{seconds:.3}S")
}

fn timeline(r: &Rendition) -> String {
    let mut out = String::new();
    let mut i = 0;
    while i < r.segments.len() {
        let s = &r.segments[i];
        let mut repeat = 0;
        while i + repeat + 1 < r.segments.len() {
            let next = &r.segments[i + repeat + 1];
            let prev = &r.segments[i + repeat];
            if next.d == s.d && next.t == prev.t + prev.d {
                repeat += 1;
            } else {
                break;
            }
        }
        if repeat > 0 {
            out.push_str(&format!("<S t=\"{}\" d=\"{}\" r=\"{repeat}\"/>", s.t, s.d));
        } else {
            out.push_str(&format!("<S t=\"{}\" d=\"{}\"/>", s.t, s.d));
        }
        i += repeat + 1;
    }
    out
}

fn representation(r: &Rendition) -> String {
    let first = r.segments.first().map(|s| s.n).unwrap_or(1);
    let mut attrs = format!(
        "id=\"{}\" bandwidth=\"{}\" codecs=\"{}\"",
        xml_escape(&r.id),
        r.peak_bandwidth(),
        xml_escape(&r.track.codec)
    );
    if r.is_video() {
        attrs.push_str(&format!(" width=\"{}\" height=\"{}\"", r.track.width, r.track.height));
        if let Some((n, d)) = r.frame_rate {
            attrs.push_str(&format!(" frameRate=\"{n}/{d}\""));
        }
    } else {
        attrs.push_str(&format!(" audioSamplingRate=\"{}\"", r.track.sample_rate));
    }
    let mut out = format!("      <Representation {attrs}>\n");
    if !r.is_video() {
        out.push_str(&format!(
            "        <AudioChannelConfiguration schemeIdUri=\"urn:mpeg:dash:23003:3:audio_channel_configuration:2011\" value=\"{}\"/>\n",
            r.track.channels
        ));
    }
    out.push_str(&format!(
        "        <SegmentTemplate timescale=\"{}\" initialization=\"../cmaf/{id}/init.mp4\" media=\"../cmaf/{id}/seg_$Number%05d$.m4s\" startNumber=\"{first}\">\n          <SegmentTimeline>{}</SegmentTimeline>\n        </SegmentTemplate>\n",
        r.track.timescale,
        timeline(r),
        id = xml_escape(&r.id),
    ));
    out.push_str("      </Representation>\n");
    out
}

/// A static (VOD) MPD, ISO BMFF live profile (SegmentTemplate + SegmentTimeline).
pub fn dash_manifest(renditions: &[Rendition]) -> String {
    let duration = renditions.iter().map(Rendition::duration_s).fold(0.0, f64::max);
    let max_seg = renditions
        .iter()
        .flat_map(|r| r.segments.iter().map(|s| r.seg_seconds(s)))
        .fold(0.0, f64::max);
    let mut out = format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<MPD xmlns=\"urn:mpeg:dash:schema:mpd:2011\" profiles=\"urn:mpeg:dash:profile:isoff-live:2011\" type=\"static\" mediaPresentationDuration=\"{}\" minBufferTime=\"PT2S\" maxSegmentDuration=\"{}\">\n  <Period id=\"0\" start=\"PT0S\">\n",
        iso_duration(duration),
        iso_duration(max_seg)
    );
    let mut video: Vec<&Rendition> = renditions.iter().filter(|r| r.is_video()).collect();
    video.sort_by_key(|r| r.track.height);
    if !video.is_empty() {
        out.push_str("    <AdaptationSet id=\"0\" contentType=\"video\" mimeType=\"video/mp4\" segmentAlignment=\"true\" startWithSAP=\"1\">\n");
        for v in video {
            out.push_str(&representation(v));
        }
        out.push_str("    </AdaptationSet>\n");
    }
    // One adaptation set per audio rendition: different bitrates of the same audio
    // are alternatives, but DASH players pick audio by adaptation set and bitrate.
    let audio: Vec<&Rendition> = renditions.iter().filter(|r| !r.is_video()).collect();
    if !audio.is_empty() {
        out.push_str("    <AdaptationSet id=\"1\" contentType=\"audio\" mimeType=\"audio/mp4\" segmentAlignment=\"true\" startWithSAP=\"1\">\n");
        for a in audio {
            out.push_str(&representation(a));
        }
        out.push_str("    </AdaptationSet>\n");
    }
    out.push_str("  </Period>\n</MPD>\n");
    out
}

/// WebVTT for thumbnail sprites: one cue per thumbnail, pointing into a sheet of
/// `columns` x `rows` thumbnails (`sprite_001.jpg#xywh=x,y,w,h`).
#[allow(clippy::too_many_arguments)]
pub fn sprite_vtt(
    thumbs: u32,
    interval_s: u32,
    duration_s: f64,
    columns: u32,
    rows: u32,
    width: u32,
    height: u32,
) -> String {
    fn ts(t: f64) -> String {
        let ms = (t * 1000.0).round() as u64;
        format!("{:02}:{:02}:{:02}.{:03}", ms / 3_600_000, ms / 60_000 % 60, ms / 1000 % 60, ms % 1000)
    }
    let per_sheet = columns * rows;
    let mut out = String::from("WEBVTT
");
    for i in 0..thumbs {
        let start = (i * interval_s) as f64;
        if start >= duration_s {
            break;
        }
        let end = (start + interval_s as f64).min(duration_s);
        let sheet = i / per_sheet + 1;
        let cell = i % per_sheet;
        out.push_str(&format!(
            "
{} --> {}
sprite_{sheet:03}.jpg#xywh={},{},{width},{height}
",
            ts(start),
            ts(end),
            (cell % columns) * width,
            (cell / columns) * height
        ));
    }
    out
}

/// `index.json`: the segment table (spec: offsets, durations, SHA-256 per segment).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Index {
    pub version: u32,
    pub asset_id: String,
    pub revision_id: String,
    pub duration_s: f64,
    pub renditions: Vec<Rendition>,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rendition(id: &str, kind: TrackKind, segs: &[(u64, u64)]) -> Rendition {
        let video = kind == TrackKind::Video;
        Rendition {
            id: id.into(),
            track: TrackInfo {
                kind,
                track_id: 1,
                timescale: if video { 90_000 } else { 48_000 },
                codec: if video { "avc1.64001e".into() } else { "mp4a.40.2".into() },
                width: if video { 640 } else { 0 },
                height: if video { 360 } else { 0 },
                channels: if video { 0 } else { 2 },
                sample_rate: if video { 0 } else { 48_000 },
            },
            frame_rate: video.then_some((25, 1)),
            audio_group: video.then(|| "128k".into()),
            init: ObjectRef { path: init_path(id), size: 700, sha256: "x".into() },
            segments: segs
                .iter()
                .enumerate()
                .map(|(i, (t, d))| SegmentRef {
                    n: i as u32 + 1,
                    path: segment_path(id, i as u32 + 1),
                    t: *t,
                    d: *d,
                    size: 100_000,
                    sha256: "y".into(),
                    offset: None,
                })
                .collect(),
        }
    }

    #[test]
    fn hls_playlists() {
        let v = rendition("360p", TrackKind::Video, &[(0, 360_000), (360_000, 360_000), (720_000, 90_000)]);
        let a = rendition("audio_128k", TrackKind::Audio, &[(0, 192_512), (192_512, 100_000)]);
        let media = media_playlist(&v);
        assert!(media.contains("#EXT-X-TARGETDURATION:4\n"));
        assert!(media.contains("#EXT-X-MAP:URI=\"../../cmaf/360p/init.mp4\""));
        assert!(media.contains("#EXTINF:4.000000,\n../../cmaf/360p/seg_00001.m4s\n"));
        assert!(media.contains("#EXTINF:1.000000,\n../../cmaf/360p/seg_00003.m4s\n"));
        assert!(media.ends_with("#EXT-X-ENDLIST\n"));
        let master = master_playlist(&[v.clone(), a.clone()]);
        assert!(master.contains("GROUP-ID=\"128k\""), "{master}");
        assert!(master.contains("CODECS=\"avc1.64001e,mp4a.40.2\",RESOLUTION=640x360,FRAME-RATE=25.000,AUDIO=\"128k\"\n360p/media.m3u8"), "{master}");
        // 100 kB over a 1 s segment is the peak.
        assert!(master.contains(&format!("BANDWIDTH={}", 800_000 + a.peak_bandwidth())));
    }

    #[test]
    fn sprites_and_audio_only() {
        let vtt = sprite_vtt(12, 5, 57.0, 10, 10, 160, 90);
        assert!(vtt.starts_with("WEBVTT
"));
        assert!(vtt.contains("00:00:00.000 --> 00:00:05.000
sprite_001.jpg#xywh=0,0,160,90"));
        assert!(vtt.contains("00:00:55.000 --> 00:00:57.000
sprite_001.jpg#xywh=160,90,160,90"));
        let vtt = sprite_vtt(150, 1, 1000.0, 10, 10, 160, 90);
        assert!(vtt.contains("sprite_002.jpg#xywh=0,0,160,90"));
        let a = rendition("audio_128k", TrackKind::Audio, &[(0, 192_000)]);
        let m = master_playlist(&[a]);
        assert!(m.contains("CODECS=\"mp4a.40.2\"
audio_128k/media.m3u8"), "{m}");
    }

    #[test]
    fn dash_timeline_compresses_repeats() {
        let v = rendition("720p", TrackKind::Video, &[(0, 360_000), (360_000, 360_000), (720_000, 360_000), (1_080_000, 45_000)]);
        let mpd = dash_manifest(&[v]);
        assert!(mpd.contains("<S t=\"0\" d=\"360000\" r=\"2\"/><S t=\"1080000\" d=\"45000\"/>"), "{mpd}");
        assert!(mpd.contains("media=\"../cmaf/720p/seg_$Number%05d$.m4s\" startNumber=\"1\""));
        assert!(mpd.contains("mediaPresentationDuration=\"PT12.500S\""));
    }
}
