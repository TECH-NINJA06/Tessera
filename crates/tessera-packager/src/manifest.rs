//! HLS, DASH and index.json for a revision folder (spec: "Folder layout in customer storage"). Every URI is relative,
//! so a revision folder copied anywhere plays from a static file server with no Tessera service running (spec P4).

use base64::Engine;
use serde::{Deserialize, Serialize};

use crate::mp4::{TrackInfo, TrackKind, VideoRange};

pub fn init_path(rendition: &str) -> String {
    format!("cmaf/{rendition}/init.mp4")
}

pub fn segment_path(rendition: &str, number: u32) -> String {
    format!("cmaf/{rendition}/seg_{number:05}.m4s")
}

/// Tier B/C: one fMP4 file per chunk holding its segments back to back (spec: "cmaf/<rung>/chunk_001.mp4 Tier B/C:
/// one 60 s fMP4 per chunk, byte-range addressed"); segments are `(offset, size)` ranges of it.
pub fn chunk_path(rendition: &str, number: u32) -> String {
    format!("cmaf/{rendition}/chunk_{number:05}.mp4")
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
    /// Audio: BCP 47 / ISO 639 language of the track, if tagged.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub language: Option<String>,
    /// Audio: the track players pick by default (one per group).
    #[serde(default)]
    pub default_track: bool,
    pub init: ObjectRef,
    pub segments: Vec<SegmentRef>,
    /// Phase 5 DRM: the init and segments are CENC cbcs; captions and thumbnails stay clear.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub protection: Option<Protection>,
}

/// How a rendition is encrypted and signalled (no key material: keys never reach the customer's bucket).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Protection {
    /// `cbcs`.
    pub scheme: String,
    /// Key id, `8-4-4-4-12` lowercase.
    pub kid: String,
    pub systems: Vec<DrmSignal>,
}

/// One DRM system's signalling data.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DrmSignal {
    /// `clearkey`, `widevine`, `playready` or `fairplay`.
    pub system: String,
    /// The DASH `urn:uuid:` system id.
    pub system_id: String,
    /// Base64 `pssh` box (DASH `cenc:pssh`; Widevine's HLS key URI).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pssh: Option<String>,
    /// Base64 PlayReady Object (DASH `mspr:pro`, PlayReady's HLS key URI).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pro: Option<String>,
    /// HLS key URI when the system has its own (FairPlay `skd://`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub uri: Option<String>,
}

impl Protection {
    fn kid_hex(&self) -> String {
        self.kid.replace('-', "")
    }

    /// `EXT-X-KEY` (media playlists) or `EXT-X-SESSION-KEY` (master) lines, one per system, all `SAMPLE-AES` (cbcs).
    pub fn hls_keys(&self, tag: &str) -> String {
        let mut out = String::new();
        for s in &self.systems {
            let (uri, format) = match s.system.as_str() {
                "fairplay" => (s.uri.clone().unwrap_or_else(|| format!("skd://{}", self.kid_hex())), "com.apple.streamingkeydelivery"),
                "widevine" => match &s.pssh {
                    Some(p) => (format!("data:text/plain;base64,{p}"), "urn:uuid:edef8ba9-79d6-4ace-a3c8-27dcd51d21ed"),
                    None => continue,
                },
                "playready" => match &s.pro {
                    Some(p) => (format!("data:text/plain;charset=UTF-16;base64,{p}"), "com.microsoft.playready"),
                    None => continue,
                },
                "clearkey" => (format!("data:text/plain;base64,{}", base64::engine::general_purpose::STANDARD.encode(hex::decode(self.kid_hex()).unwrap_or_default())), "org.w3.clearkey"),
                _ => continue,
            };
            out.push_str(&format!(
                "#{tag}:METHOD=SAMPLE-AES,URI=\"{uri}\",KEYID=0x{},KEYFORMAT=\"{format}\",KEYFORMATVERSIONS=\"1\"\n",
                self.kid_hex()
            ));
        }
        out
    }

    /// DASH `ContentProtection` elements: the CENC scheme with `cenc:default_KID`, then one per system.
    pub fn dash_elements(&self, indent: &str) -> String {
        let mut out = format!(
            "{indent}<ContentProtection schemeIdUri=\"urn:mpeg:dash:mp4protection:2011\" value=\"{}\" cenc:default_KID=\"{}\"/>\n",
            xml_escape(&self.scheme),
            xml_escape(&self.kid)
        );
        for s in &self.systems {
            let value = match s.system.as_str() {
                "widevine" => "Widevine",
                "playready" => "MSPR 2.0",
                "clearkey" => "ClearKey1.0",
                "fairplay" => "FairPlay",
                _ => continue,
            };
            out.push_str(&format!("{indent}<ContentProtection schemeIdUri=\"urn:uuid:{}\" value=\"{value}\">", xml_escape(&s.system_id)));
            if let Some(p) = &s.pssh {
                out.push_str(&format!("<cenc:pssh>{}</cenc:pssh>", xml_escape(p)));
            }
            if let Some(p) = &s.pro {
                out.push_str(&format!("<mspr:pro>{}</mspr:pro>", xml_escape(p)));
            }
            out.push_str("</ContentProtection>\n");
        }
        out
    }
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
/// `audio_128k` and `audio_128k_s2` (another track at 128 kbps) are both in group `128k`.
pub fn audio_group_id(rendition: &str) -> String {
    rendition
        .trim_start_matches("audio_")
        .split('_')
        .next()
        .unwrap_or_default()
        .to_string()
}

/// A WebVTT caption track (EC-M08).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Caption {
    /// `cc_eng`, `cc_2`...
    pub id: String,
    pub language: Option<String>,
    pub label: String,
    pub default: bool,
    /// `captions/<id>.vtt`
    pub file: ObjectRef,
    /// Made by speech recognition, not authored (labelled as such).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub auto_generated: bool,
}

pub fn caption_path(id: &str) -> String {
    format!("captions/{id}.vtt")
}

/// A one-segment HLS subtitle playlist for a caption track.
pub fn subtitle_playlist(c: &Caption, duration_s: f64) -> String {
    format!(
        "#EXTM3U\n#EXT-X-VERSION:7\n#EXT-X-TARGETDURATION:{}\n#EXT-X-MEDIA-SEQUENCE:1\n#EXT-X-PLAYLIST-TYPE:VOD\n#EXTINF:{duration_s:.6},\n../../{}\n#EXT-X-ENDLIST\n",
        duration_s.ceil().max(1.0) as u64,
        c.file.path
    )
}

fn label_for(language: Option<&str>, fallback: &str) -> String {
    match language {
        Some(l) if !l.is_empty() => l.to_string(),
        _ => fallback.to_string(),
    }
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
    if let Some(p) = &r.protection {
        out.push_str(&p.hls_keys("EXT-X-KEY"));
    }
    for s in &r.segments {
        out.push_str(&format!("#EXTINF:{:.6},\n", r.seg_seconds(s)));
        if let Some(off) = s.offset {
            out.push_str(&format!("#EXT-X-BYTERANGE:{}@{off}\n", s.size));
        }
        out.push_str(&format!("../../{}\n", s.path));
    }
    out.push_str("#EXT-X-ENDLIST\n");
    out
}

/// The codec family of an RFC 6381 string: `avc1`, `av01`, `mp4a`...
pub fn codec_family(codec: &str) -> &str {
    codec.split('.').next().unwrap_or(codec)
}

/// Variant order across codec families: AV1 first, so clients that can decode it (hls.js and Shaka check `MediaSource.isTypeSupported`; Safari
/// reads CODECS) start there, and every other client skips to the H.264 variants.
fn family_rank(codec: &str) -> u8 {
    match codec_family(codec) {
        "av01" => 0,
        "hvc1" | "hev1" => 1,
        _ => 2,
    }
}

fn fps_string(fr: (u64, u64)) -> String {
    format!("{:.3}", fr.0 as f64 / fr.1 as f64)
}

pub fn master_playlist(renditions: &[Rendition], captions: &[Caption]) -> String {
    let mut out = String::from("#EXTM3U\n#EXT-X-VERSION:7\n#EXT-X-INDEPENDENT-SEGMENTS\n");
    // DRM: the session keys let players start license requests before the first media playlist.
    let mut kids: Vec<&Protection> = renditions.iter().filter_map(|r| r.protection.as_ref()).collect();
    kids.dedup_by(|a, b| a.kid == b.kid);
    for p in kids {
        out.push_str(&p.hls_keys("EXT-X-SESSION-KEY"));
    }
    let audio: Vec<&Rendition> = renditions.iter().filter(|r| !r.is_video()).collect();
    // Groups, each with exactly one DEFAULT=YES member.
    let mut groups: Vec<String> = audio.iter().map(|a| audio_group_id(&a.id)).collect();
    groups.dedup();
    for g in &groups {
        let members: Vec<&&Rendition> = audio.iter().filter(|a| &audio_group_id(&a.id) == g).collect();
        let default_idx = members.iter().position(|a| a.default_track).unwrap_or(0);
        for (i, a) in members.iter().enumerate() {
            let mut line = format!(
                "#EXT-X-MEDIA:TYPE=AUDIO,GROUP-ID=\"{g}\",NAME=\"{}\"",
                label_for(a.language.as_deref(), &format!("Audio {}", i + 1))
            );
            if let Some(l) = &a.language {
                line.push_str(&format!(",LANGUAGE=\"{l}\""));
            }
            line.push_str(&format!(
                ",DEFAULT={},AUTOSELECT=YES,CHANNELS=\"{}\",URI=\"{}/media.m3u8\"\n",
                if i == default_idx { "YES" } else { "NO" },
                a.track.channels.max(1),
                a.id
            ));
            out.push_str(&line);
        }
    }
    for c in captions {
        let mut line = format!("#EXT-X-MEDIA:TYPE=SUBTITLES,GROUP-ID=\"subs\",NAME=\"{}\"", c.label);
        if let Some(l) = &c.language {
            line.push_str(&format!(",LANGUAGE=\"{l}\""));
        }
        line.push_str(&format!(
            ",DEFAULT={},AUTOSELECT=YES,FORCED=NO,URI=\"{}/media.m3u8\"\n",
            if c.default { "YES" } else { "NO" },
            c.id
        ));
        out.push_str(&line);
    }
    let subs = if captions.is_empty() { "" } else { ",SUBTITLES=\"subs\"" };
    // Once a ladder has HDR every variant says its range, so HDR-incapable clients filter by it.
    let ranges = renditions.iter().any(|r| r.is_video() && r.track.video_range() != VideoRange::Sdr);
    let mut video: Vec<&Rendition> = renditions.iter().filter(|r| r.is_video()).collect();
    if video.is_empty() {
        // Audio-only source (EC-M05): the default track of each group is a variant.
        for g in &groups {
            let members: Vec<&&Rendition> = audio.iter().filter(|a| &audio_group_id(&a.id) == g).collect();
            let a = members.iter().find(|a| a.default_track).unwrap_or(&members[0]);
            out.push_str(&format!(
                "#EXT-X-STREAM-INF:BANDWIDTH={},AVERAGE-BANDWIDTH={},CODECS=\"{}\",AUDIO=\"{g}\"{subs}\n{}/media.m3u8\n",
                a.peak_bandwidth(),
                a.average_bandwidth(),
                a.track.codec,
                a.id
            ));
        }
        return out;
    }
    video.sort_by_key(|r| (family_rank(&r.track.codec), r.track.video_range() != VideoRange::Sdr, r.track.height, r.track.width));
    for v in video {
        let group: Vec<&&Rendition> = v
            .audio_group
            .as_ref()
            .map(|g| audio.iter().filter(|a| &audio_group_id(&a.id) == g).collect())
            .unwrap_or_default();
        let (peak, avg, codecs) = match group.first() {
            Some(first) => (
                v.peak_bandwidth() + group.iter().map(|a| a.peak_bandwidth()).max().unwrap_or(0),
                v.average_bandwidth() + group.iter().map(|a| a.average_bandwidth()).max().unwrap_or(0),
                format!("{},{}", v.track.codec, first.track.codec),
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
        if ranges {
            out.push_str(&format!(",VIDEO-RANGE={}", v.track.video_range().as_str()));
        }
        if let Some(first) = group.first() {
            out.push_str(&format!(",AUDIO=\"{}\"", audio_group_id(&first.id)));
        }
        out.push_str(subs);
        out.push_str(&format!("\n{}/media.m3u8\n", v.id));
    }
    out
}

pub(crate) fn xml_escape(s: &str) -> String {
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
    if r.segments.iter().any(|s| s.offset.is_some()) {
        // Byte ranges of chunk files: an explicit segment list.
        out.push_str(&format!(
            "        <SegmentList timescale=\"{}\">\n          <Initialization sourceURL=\"../{}\"/>\n          <SegmentTimeline>{}</SegmentTimeline>\n",
            r.track.timescale,
            xml_escape(&r.init.path),
            timeline(r),
        ));
        for s in &r.segments {
            let off = s.offset.unwrap_or(0);
            out.push_str(&format!(
                "          <SegmentURL media=\"../{}\" mediaRange=\"{off}-{}\"/>\n",
                xml_escape(&s.path),
                off + s.size.saturating_sub(1)
            ));
        }
        out.push_str("        </SegmentList>\n");
    } else {
        out.push_str(&format!(
            "        <SegmentTemplate timescale=\"{}\" initialization=\"../cmaf/{id}/init.mp4\" media=\"../cmaf/{id}/seg_$Number%05d$.m4s\" startNumber=\"{first}\">\n          <SegmentTimeline>{}</SegmentTimeline>\n        </SegmentTemplate>\n",
            r.track.timescale,
            timeline(r),
            id = xml_escape(&r.id),
        ));
    }
    out.push_str("      </Representation>\n");
    out
}

/// HDR signalling (DASH-IF IOP): the transfer is essential (SDR-only clients skip the set); primaries and matrix are
/// supplemental.
fn cicp_properties(c: crate::mp4::ColorInfo) -> String {
    format!(
        "      <EssentialProperty schemeIdUri=\"urn:mpeg:mpegB:cicp:TransferCharacteristics\" value=\"{}\"/>\n      <SupplementalProperty schemeIdUri=\"urn:mpeg:mpegB:cicp:ColourPrimaries\" value=\"{}\"/>\n      <SupplementalProperty schemeIdUri=\"urn:mpeg:mpegB:cicp:MatrixCoefficients\" value=\"{}\"/>\n",
        c.transfer, c.primaries, c.matrix
    )
}

/// A static (VOD) MPD, ISO BMFF live profile (SegmentTemplate + SegmentTimeline).
pub fn dash_manifest(renditions: &[Rendition], captions: &[Caption]) -> String {
    let duration = renditions.iter().map(Rendition::duration_s).fold(0.0, f64::max);
    let max_seg = renditions
        .iter()
        .flat_map(|r| r.segments.iter().map(|s| r.seg_seconds(s)))
        .fold(0.0, f64::max);
    let ns = if renditions.iter().any(|r| r.protection.is_some()) {
        " xmlns:cenc=\"urn:mpeg:cenc:2013\" xmlns:mspr=\"urn:microsoft:playready\" xmlns:dashif=\"https://dashif.org/CPS\""
    } else {
        ""
    };
    let mut out = format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<MPD xmlns=\"urn:mpeg:dash:schema:mpd:2011\"{ns} profiles=\"urn:mpeg:dash:profile:isoff-live:2011\" type=\"static\" mediaPresentationDuration=\"{}\" minBufferTime=\"PT2S\" maxSegmentDuration=\"{}\">\n  <Period id=\"0\" start=\"PT0S\">\n",
        iso_duration(duration),
        iso_duration(max_seg)
    );
    let mut set_id = 0;
    // One video adaptation set per codec family and range: players pick one they can
    // decode and display, and switch bitrates within it.
    let mut video: Vec<&Rendition> = renditions.iter().filter(|r| r.is_video()).collect();
    video.sort_by_key(|r| (family_rank(&r.track.codec), r.track.video_range() != VideoRange::Sdr, r.track.height));
    let mut families: Vec<(&str, VideoRange)> = video.iter().map(|r| (codec_family(&r.track.codec), r.track.video_range())).collect();
    families.dedup();
    for (fam, range) in families {
        out.push_str(&format!("    <AdaptationSet id=\"{set_id}\" contentType=\"video\" mimeType=\"video/mp4\" segmentAlignment=\"true\" startWithSAP=\"1\">\n"));
        set_id += 1;
        let members = || video.iter().filter(|v| codec_family(&v.track.codec) == fam && v.track.video_range() == range);
        if let Some(c) = members().find_map(|v| v.track.color).filter(|_| range != VideoRange::Sdr) {
            out.push_str(&cicp_properties(c));
        }
        if let Some(p) = members().find_map(|v| v.protection.as_ref()) {
            out.push_str(&p.dash_elements("      "));
        }
        for v in members() {
            out.push_str(&representation(v));
        }
        out.push_str("    </AdaptationSet>\n");
    }
    // One adaptation set per audio track (language); its bitrates are alternatives.
    let audio: Vec<&Rendition> = renditions.iter().filter(|r| !r.is_video()).collect();
    let mut tracks: Vec<(Option<String>, bool)> = vec![];
    for a in &audio {
        let key = (a.language.clone(), a.default_track);
        if !tracks.contains(&key) {
            tracks.push(key);
        }
    }
    for (lang, default) in tracks {
        let lang_attr = lang.as_ref().map(|l| format!(" lang=\"{}\"", xml_escape(l))).unwrap_or_default();
        out.push_str(&format!("    <AdaptationSet id=\"{set_id}\" contentType=\"audio\" mimeType=\"audio/mp4\"{lang_attr} segmentAlignment=\"true\" startWithSAP=\"1\">\n"));
        set_id += 1;
        if let Some(p) = audio.iter().filter(|a| a.language == lang && a.default_track == default).find_map(|a| a.protection.as_ref()) {
            out.push_str(&p.dash_elements("      "));
        }
        if default {
            out.push_str("      <Role schemeIdUri=\"urn:mpeg:dash:role:2011\" value=\"main\"/>\n");
        }
        for a in audio.iter().filter(|a| a.language == lang && a.default_track == default) {
            out.push_str(&representation(a));
        }
        out.push_str("    </AdaptationSet>\n");
    }
    for c in captions {
        let lang_attr = c.language.as_ref().map(|l| format!(" lang=\"{}\"", xml_escape(l))).unwrap_or_default();
        out.push_str(&format!(
            "    <AdaptationSet id=\"{set_id}\" contentType=\"text\" mimeType=\"text/vtt\"{lang_attr}>\n      <Role schemeIdUri=\"urn:mpeg:dash:role:2011\" value=\"subtitle\"/>\n      <Representation id=\"{}\" bandwidth=\"256\">\n        <BaseURL>../{}</BaseURL>\n      </Representation>\n    </AdaptationSet>\n",
            xml_escape(&c.id),
            c.file.path
        ));
        set_id += 1;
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
    #[serde(default)]
    pub captions: Vec<Caption>,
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
                color: None,
            },
            frame_rate: video.then_some((25, 1)),
            audio_group: video.then(|| "128k".into()),
            language: None,
            default_track: !video,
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
            protection: None,
        }
    }

    #[test]
    fn chunk_files_are_byte_range_addressed() {
        let mut v = rendition("360p", TrackKind::Video, &[(0, 360_000), (360_000, 360_000), (720_000, 90_000)]);
        // Two segments in chunk 1, one in chunk 2.
        for (s, (chunk, off)) in v.segments.iter_mut().zip([(1, 0), (1, 100_000), (2, 0)]) {
            s.path = chunk_path("360p", chunk);
            s.offset = Some(off);
        }
        let media = media_playlist(&v);
        assert!(media.contains("#EXTINF:4.000000,\n#EXT-X-BYTERANGE:100000@100000\n../../cmaf/360p/chunk_00001.mp4\n"), "{media}");
        assert!(media.contains("#EXT-X-BYTERANGE:100000@0\n../../cmaf/360p/chunk_00002.mp4\n"), "{media}");
        let mpd = dash_manifest(&[v], &[]);
        assert!(mpd.contains("<Initialization sourceURL=\"../cmaf/360p/init.mp4\"/>"), "{mpd}");
        assert!(mpd.contains("<SegmentURL media=\"../cmaf/360p/chunk_00001.mp4\" mediaRange=\"100000-199999\"/>"), "{mpd}");
        assert!(!mpd.contains("SegmentTemplate"));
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
        let master = master_playlist(&[v.clone(), a.clone()], &[]);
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
        let m = master_playlist(&[a], &[]);
        assert!(m.contains("CODECS=\"mp4a.40.2\",AUDIO=\"128k\"\naudio_128k/media.m3u8"), "{m}");
    }

    #[test]
    fn alternate_audio_and_captions() {
        let v = rendition("360p", TrackKind::Video, &[(0, 360_000)]);
        let mut eng = rendition("audio_128k", TrackKind::Audio, &[(0, 192_000)]);
        eng.language = Some("eng".into());
        let mut spa = rendition("audio_128k_s2", TrackKind::Audio, &[(0, 192_000)]);
        spa.language = Some("spa".into());
        spa.default_track = false;
        let cc = Caption {
            id: "cc_fra".into(),
            language: Some("fra".into()),
            label: "fra".into(),
            default: false,
            file: ObjectRef { path: caption_path("cc_fra"), size: 10, sha256: "z".into() },
            auto_generated: false,
        };
        let m = master_playlist(&[v.clone(), eng.clone(), spa.clone()], std::slice::from_ref(&cc));
        assert!(m.contains("GROUP-ID=\"128k\",NAME=\"eng\",LANGUAGE=\"eng\",DEFAULT=YES"), "{m}");
        assert!(m.contains("GROUP-ID=\"128k\",NAME=\"spa\",LANGUAGE=\"spa\",DEFAULT=NO"), "{m}");
        assert!(m.contains("TYPE=SUBTITLES,GROUP-ID=\"subs\",NAME=\"fra\",LANGUAGE=\"fra\""), "{m}");
        assert!(m.contains(",AUDIO=\"128k\",SUBTITLES=\"subs\"\n360p/media.m3u8"), "{m}");
        let sub = subtitle_playlist(&cc, 12.5);
        assert!(sub.contains("#EXTINF:12.500000,\n../../captions/cc_fra.vtt\n"), "{sub}");
        let mpd = dash_manifest(&[v, eng, spa], &[cc]);
        assert!(mpd.contains("lang=\"spa\""), "{mpd}");
        assert!(mpd.contains("<BaseURL>../captions/cc_fra.vtt</BaseURL>"), "{mpd}");
    }

    #[test]
    fn av1_and_h264_families() {
        let mut renditions = vec![];
        for (id, codec, h) in [("360p", "avc1.64001e", 360), ("720p", "avc1.64001f", 720), ("av1_360p", "av01.0.01M.08", 360), ("av1_720p", "av01.0.05M.08", 720)] {
            let mut v = rendition(id, TrackKind::Video, &[(0, 360_000)]);
            v.track.codec = codec.into();
            v.track.height = h;
            renditions.push(v);
        }
        renditions.push(rendition("audio_128k", TrackKind::Audio, &[(0, 192_000)]));
        let m = master_playlist(&renditions, &[]);
        let order: Vec<&str> = m.lines().filter(|l| l.ends_with("/media.m3u8") && !l.starts_with('#')).collect();
        assert_eq!(order, ["av1_360p/media.m3u8", "av1_720p/media.m3u8", "360p/media.m3u8", "720p/media.m3u8"], "{m}");
        assert!(m.contains("CODECS=\"av01.0.05M.08,mp4a.40.2\",RESOLUTION=640x720"), "{m}");
        assert!(m.contains("CODECS=\"avc1.64001f,mp4a.40.2\""), "{m}");
        let mpd = dash_manifest(&renditions, &[]);
        assert_eq!(mpd.matches("contentType=\"video\"").count(), 2, "{mpd}");
        let av1_set = mpd.find("codecs=\"av01.0.01M.08\"").unwrap();
        let second_set = mpd.match_indices("contentType=\"video\"").nth(1).unwrap().0;
        assert!(av1_set < second_set && mpd[second_set..].contains("codecs=\"avc1.64001e\""), "{mpd}");
    }

    #[test]
    fn hdr_ranges_in_hls_and_dash() {
        use crate::mp4::ColorInfo;
        let color = |transfer| Some(ColorInfo { primaries: 9, transfer, matrix: 9, full_range: false });
        let mut renditions = vec![];
        for (id, codec, c) in [("360p", "avc1.64001e", None), ("hdr_hevc_360p", "hvc1.2.4.L63.90", color(16)), ("hdr_av1_360p", "av01.0.01M.10", color(16)), ("av1_360p", "av01.0.01M.08", None)] {
            let mut v = rendition(id, TrackKind::Video, &[(0, 360_000)]);
            v.track.codec = codec.into();
            v.track.color = c.or(Some(ColorInfo { primaries: 1, transfer: 1, matrix: 1, full_range: false }));
            renditions.push(v);
        }
        renditions.push(rendition("audio_128k", TrackKind::Audio, &[(0, 192_000)]));
        let m = master_playlist(&renditions, &[]);
        let order: Vec<&str> = m.lines().filter(|l| l.ends_with("/media.m3u8") && !l.starts_with('#')).collect();
        assert_eq!(order, ["av1_360p/media.m3u8", "hdr_av1_360p/media.m3u8", "hdr_hevc_360p/media.m3u8", "360p/media.m3u8"], "{m}");
        assert!(m.contains("CODECS=\"hvc1.2.4.L63.90,mp4a.40.2\",RESOLUTION=640x360,FRAME-RATE=25.000,VIDEO-RANGE=PQ,AUDIO=\"128k\"\nhdr_hevc_360p/"), "{m}");
        assert!(m.contains("CODECS=\"avc1.64001e,mp4a.40.2\",RESOLUTION=640x360,FRAME-RATE=25.000,VIDEO-RANGE=SDR,"), "{m}");
        assert!(!m.contains("SUPPLEMENTAL-CODECS"));
        let mpd = dash_manifest(&renditions, &[]);
        assert_eq!(mpd.matches("contentType=\"video\"").count(), 4, "{mpd}");
        assert_eq!(mpd.matches("<EssentialProperty schemeIdUri=\"urn:mpeg:mpegB:cicp:TransferCharacteristics\" value=\"16\"/>").count(), 2, "{mpd}");
        assert!(mpd.contains("<SupplementalProperty schemeIdUri=\"urn:mpeg:mpegB:cicp:ColourPrimaries\" value=\"9\"/>"));
        assert!(mpd.contains("cicp:MatrixCoefficients\" value=\"9\"/>\n      <Representation id=\"hdr_hevc_360p\""), "{mpd}");
        // HLG; and a ladder without HDR has no VIDEO-RANGE at all.
        renditions[1].track.color = color(18);
        assert!(master_playlist(&renditions, &[]).contains("VIDEO-RANGE=HLG"));
        assert!(dash_manifest(&renditions, &[]).contains("TransferCharacteristics\" value=\"18\""));
        assert!(!master_playlist(&[renditions[0].clone(), renditions[4].clone()], &[]).contains("VIDEO-RANGE"));
    }

    #[test]
    fn dash_timeline_compresses_repeats() {
        let v = rendition("720p", TrackKind::Video, &[(0, 360_000), (360_000, 360_000), (720_000, 360_000), (1_080_000, 45_000)]);
        let mpd = dash_manifest(&[v], &[]);
        assert!(mpd.contains("<S t=\"0\" d=\"360000\" r=\"2\"/><S t=\"1080000\" d=\"45000\"/>"), "{mpd}");
        assert!(mpd.contains("media=\"../cmaf/720p/seg_$Number%05d$.m4s\" startNumber=\"1\""));
        assert!(mpd.contains("mediaPresentationDuration=\"PT12.500S\""));
    }

    #[test]
    fn drm_signalling_in_hls_and_dash() {
        let kid = "0dc3ec4f-7683-548b-81e7-3c64e582e136";
        let p = Protection {
            scheme: "cbcs".into(),
            kid: kid.into(),
            systems: vec![
                DrmSignal { system: "fairplay".into(), system_id: "94ce86fb-07ff-4f43-adb8-93d2fa968ca2".into(), pssh: None, pro: None, uri: None },
                DrmSignal { system: "widevine".into(), system_id: "edef8ba9-79d6-4ace-a3c8-27dcd51d21ed".into(), pssh: Some("AAAA".into()), pro: None, uri: None },
                DrmSignal { system: "playready".into(), system_id: "9a04f079-9840-4286-ab92-e65be0885f95".into(), pssh: Some("BBBB".into()), pro: Some("CCCC".into()), uri: None },
                DrmSignal { system: "clearkey".into(), system_id: "e2719d58-a985-b3c9-781a-b030af78d30e".into(), pssh: None, pro: None, uri: None },
            ],
        };
        let mut v = rendition("360p", TrackKind::Video, &[(0, 360_000)]);
        let mut a = rendition("audio_128k", TrackKind::Audio, &[(0, 192_000)]);
        v.protection = Some(p.clone());
        a.protection = Some(p);
        let media = media_playlist(&v);
        assert!(media.contains("#EXT-X-MAP:URI=\"../../cmaf/360p/init.mp4\"\n#EXT-X-KEY:METHOD=SAMPLE-AES,URI=\"skd://0dc3ec4f7683548b81e73c64e582e136\",KEYID=0x0dc3ec4f7683548b81e73c64e582e136,KEYFORMAT=\"com.apple.streamingkeydelivery\",KEYFORMATVERSIONS=\"1\"\n"), "{media}");
        assert!(media.contains("URI=\"data:text/plain;base64,AAAA\",KEYID=0x0dc3ec4f7683548b81e73c64e582e136,KEYFORMAT=\"urn:uuid:edef8ba9-79d6-4ace-a3c8-27dcd51d21ed\""), "{media}");
        assert!(media.contains("URI=\"data:text/plain;charset=UTF-16;base64,CCCC\",KEYID=0x0dc3ec4f7683548b81e73c64e582e136,KEYFORMAT=\"com.microsoft.playready\""), "{media}");
        assert!(media.contains("URI=\"data:text/plain;base64,DcPsT3aDVIuB5zxk5YLhNg==\",KEYID=0x0dc3ec4f7683548b81e73c64e582e136,KEYFORMAT=\"org.w3.clearkey\""), "{media}");
        assert_eq!(media.matches("#EXT-X-KEY:").count(), 4);
        let master = master_playlist(&[v.clone(), a.clone()], &[]);
        assert_eq!(master.matches("#EXT-X-SESSION-KEY:METHOD=SAMPLE-AES,").count(), 4, "one per system, once: {master}");
        let mpd = dash_manifest(&[v.clone(), a], &[]);
        assert!(mpd.contains("xmlns:cenc=\"urn:mpeg:cenc:2013\""), "{mpd}");
        assert_eq!(mpd.matches(&format!("<ContentProtection schemeIdUri=\"urn:mpeg:dash:mp4protection:2011\" value=\"cbcs\" cenc:default_KID=\"{kid}\"/>")).count(), 2, "video and audio sets: {mpd}");
        assert!(mpd.contains("<ContentProtection schemeIdUri=\"urn:uuid:edef8ba9-79d6-4ace-a3c8-27dcd51d21ed\" value=\"Widevine\"><cenc:pssh>AAAA</cenc:pssh></ContentProtection>"), "{mpd}");
        assert!(mpd.contains("value=\"MSPR 2.0\"><cenc:pssh>BBBB</cenc:pssh><mspr:pro>CCCC</mspr:pro></ContentProtection>"), "{mpd}");
        assert!(mpd.contains("urn:uuid:e2719d58-a985-b3c9-781a-b030af78d30e\" value=\"ClearKey1.0\">"), "{mpd}");
        // Clear renditions: no signalling at all.
        v.protection = None;
        let clear = dash_manifest(&[v.clone()], &[]);
        assert!(!clear.contains("ContentProtection") && !clear.contains("xmlns:cenc"));
        assert!(!media_playlist(&v).contains("EXT-X-KEY") && !master_playlist(&[v], &[]).contains("SESSION-KEY"));
    }
}
