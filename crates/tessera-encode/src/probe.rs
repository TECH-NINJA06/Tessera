//! Source probing (spec: "Pipeline", step 1: "ffprobe through the range proxy;
//! reject unsupported or corrupt inputs early (EC-M01 to EC-M06)").
//!
//! [`run_ffprobe`] runs ffprobe against a URL (the worker's loopback range proxy)
//! and [`analyze`] turns its JSON into [`MediaInfo`] or a [`Rejection`] with a stable
//! reason code. `analyze` is pure, so every edge case is unit-tested from JSON.
//!
//! What the probe records for later steps:
//! - EC-M02 variable frame rate: `vfr_suspected` (avg vs nominal rate);
//! - EC-M03 rotation: `rotation` (clockwise degrees) and display dimensions;
//! - EC-M04 HDR: `hdr` (PQ or HLG transfer);
//! - EC-M05 audio-only / video-only: `kind`;
//! - EC-M07 multiple audio tracks and EC-M08 captions: every audio and subtitle
//!   stream, plus `closed_captions` on the video stream.

use std::collections::HashMap;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Largest frame dimension accepted (8K).
pub const MAX_DIMENSION: u32 = 8192;

/// Demuxers ffprobe/ffmpeg may use on customer media. Playlist and indirection
/// formats (hls, dash, concat, sdp...) are left out: a "video" that is really a
/// playlist would otherwise make the worker fetch arbitrary URLs.
pub const DEMUXER_WHITELIST: &str = "mov,matroska,mxf,mpegts,mpeg,mpegvideo,avi,flv,asf,ogg,wav,w64,aiff,caf,mp3,aac,ac3,eac3,flac,amr,dv,gxf,lxf,wtv,nut,ivf,h264,hevc,m4v,gif,image2,png_pipe,jpeg_pipe,webp_pipe,bmp_pipe,tiff_pipe";

/// Input protocols: the loopback range proxy (http over tcp) and local files.
pub const PROTOCOL_WHITELIST: &str = "file,http,tcp";

#[derive(Debug, Clone)]
pub struct ProbeCommand {
    pub ffprobe: String,
    /// Input options placed before `-i` (e.g. `-reconnect 1` behind the range proxy).
    pub input_options: Vec<String>,
    pub timeout: Duration,
}

impl Default for ProbeCommand {
    fn default() -> Self {
        ProbeCommand {
            ffprobe: "ffprobe".into(),
            input_options: vec![],
            timeout: Duration::from_secs(120),
        }
    }
}

impl ProbeCommand {
    pub fn args(&self, input: &str) -> Vec<String> {
        let mut a: Vec<String> = [
            "-v", "error", "-hide_banner", "-print_format", "json", "-show_format", "-show_streams",
            "-protocol_whitelist", PROTOCOL_WHITELIST, "-format_whitelist", DEMUXER_WHITELIST,
        ]
        .iter()
        .map(|s| s.to_string())
        .collect();
        a.extend(self.input_options.iter().cloned());
        a.push("-i".into());
        a.push(input.into());
        a
    }
}

/// Infrastructure failures: retry the job. Media problems are [`Rejection`]s.
#[derive(Debug, thiserror::Error)]
pub enum ProbeError {
    #[error("could not start ffprobe: {0}")]
    Spawn(std::io::Error),
    #[error("ffprobe timed out after {0:?}")]
    Timeout(Duration),
}

/// A source Tessera will not process, with a stable reason code.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Rejection {
    pub code: String,
    pub detail: String,
}

impl Rejection {
    fn new(code: &str, detail: impl Into<String>) -> Self {
        Rejection {
            code: code.into(),
            detail: detail.into(),
        }
    }
}

/// Run ffprobe. `Ok(Err(rejection))` means ffprobe ran and could not read the input.
pub async fn run_ffprobe(
    cmd: &ProbeCommand,
    input: &str,
) -> Result<Result<String, Rejection>, ProbeError> {
    let child = tokio::process::Command::new(&cmd.ffprobe)
        .args(cmd.args(input))
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .map_err(ProbeError::Spawn)?;
    let out = tokio::time::timeout(cmd.timeout, child.wait_with_output())
        .await
        .map_err(|_| ProbeError::Timeout(cmd.timeout))?
        .map_err(ProbeError::Spawn)?;
    if out.status.success() {
        return Ok(Ok(String::from_utf8_lossy(&out.stdout).into_owned()));
    }
    let stderr = String::from_utf8_lossy(&out.stderr);
    // The input URL is a loopback proxy address: not useful to the customer.
    let detail: String = stderr
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(|l| l.replace(input, "<source>"))
        .take(3)
        .collect::<Vec<_>>()
        .join("; ");
    Ok(Err(Rejection::new(
        "media.unreadable",
        if detail.is_empty() {
            format!("ffprobe exited with {}", out.status)
        } else {
            detail
        },
    )))
}

/// EC-M08: whether the video stream carries CEA-608/708 captions (A53 side data).
/// ffprobe reports `closed_captions` only when it decoded frames while probing,
/// which it skips for MP4, so this decodes the first `seconds` of video and looks
/// for caption side data. Broadcast captions ride on every frame (null pairs
/// between captions), so a few seconds suffice.
pub async fn has_closed_captions(cmd: &ProbeCommand, input: &str, demuxer: &str, seconds: u32) -> bool {
    let mut a: Vec<String> = ["-v", "error", "-hide_banner", "-protocol_whitelist", PROTOCOL_WHITELIST, "-format_whitelist", DEMUXER_WHITELIST]
        .map(String::from)
        .to_vec();
    a.extend(cmd.input_options.iter().cloned());
    if !demuxer.is_empty() {
        a.extend(["-f".into(), demuxer.into()]);
    }
    a.extend(
        ["-read_intervals", &format!("%+{seconds}"), "-select_streams", "v:0", "-show_entries", "frame_side_data=side_data_type", "-of", "csv=p=0", "-i", input]
            .map(String::from),
    );
    let run = tokio::process::Command::new(&cmd.ffprobe)
        .args(&a)
        .stdin(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true)
        .output();
    match tokio::time::timeout(cmd.timeout, run).await {
        Ok(Ok(out)) => String::from_utf8_lossy(&out.stdout).contains("Closed Captions"),
        _ => false,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MediaKind {
    VideoAndAudio,
    VideoOnly,
    AudioOnly,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Hdr {
    Pq,
    Hlg,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct VideoInfo {
    pub index: u32,
    pub codec: String,
    pub profile: Option<String>,
    /// Stored dimensions.
    pub width: u32,
    pub height: u32,
    /// Clockwise rotation to apply for display: 0, 90, 180 or 270.
    pub rotation: u32,
    /// Dimensions after rotation (what the viewer sees).
    pub display_width: u32,
    pub display_height: u32,
    /// Nominal frame rate (`r_frame_rate`).
    pub fps: f64,
    /// Average frame rate (`avg_frame_rate`).
    pub avg_fps: f64,
    /// Exact rates as ffprobe prints them (`30000/1001`).
    #[serde(default)]
    pub frame_rate: String,
    #[serde(default)]
    pub avg_frame_rate: String,
    /// Stream start time in seconds (A/V alignment).
    #[serde(default)]
    pub start_s: f64,
    /// Nominal and average rates disagree: normalize to CFR before chunking (E1).
    pub vfr_suspected: bool,
    pub pix_fmt: Option<String>,
    pub bit_depth: u8,
    pub hdr: Option<Hdr>,
    pub closed_captions: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AudioInfo {
    pub index: u32,
    pub codec: String,
    pub channels: u32,
    pub sample_rate: u32,
    pub language: Option<String>,
    pub default: bool,
    #[serde(default)]
    pub start_s: f64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SubtitleInfo {
    pub index: u32,
    pub codec: String,
    pub language: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MediaInfo {
    pub container: String,
    /// Demuxer to pin for every later read of this source (`-f`).
    #[serde(default)]
    pub demuxer: String,
    pub duration_s: f64,
    pub size_bytes: Option<u64>,
    pub bit_rate: Option<u64>,
    pub kind: MediaKind,
    pub video: Option<VideoInfo>,
    pub audio: Vec<AudioInfo>,
    pub subtitles: Vec<SubtitleInfo>,
    /// Things later steps handle but the customer may want to know.
    pub warnings: Vec<String>,
}

// ffprobe's JSON (the subset Tessera reads). Every field optional: ffprobe omits
// what it cannot determine.
#[derive(Debug, Default, Deserialize)]
struct FfOutput {
    #[serde(default)]
    streams: Vec<FfStream>,
    format: Option<FfFormat>,
}

#[derive(Debug, Default, Deserialize)]
struct FfStream {
    index: u32,
    codec_type: Option<String>,
    codec_name: Option<String>,
    profile: Option<String>,
    width: Option<u32>,
    height: Option<u32>,
    pix_fmt: Option<String>,
    r_frame_rate: Option<String>,
    avg_frame_rate: Option<String>,
    color_transfer: Option<String>,
    bits_per_raw_sample: Option<String>,
    channels: Option<u32>,
    sample_rate: Option<String>,
    duration: Option<String>,
    start_time: Option<String>,
    closed_captions: Option<i64>,
    #[serde(default)]
    tags: HashMap<String, String>,
    #[serde(default)]
    side_data_list: Vec<Value>,
    #[serde(default)]
    disposition: HashMap<String, i64>,
}

#[derive(Debug, Default, Deserialize)]
struct FfFormat {
    format_name: Option<String>,
    duration: Option<String>,
    size: Option<String>,
    bit_rate: Option<String>,
}

fn rate(s: Option<&str>) -> f64 {
    let Some(s) = s else { return 0.0 };
    match s.split_once('/') {
        Some((n, d)) => {
            let (n, d) = (n.parse::<f64>().unwrap_or(0.0), d.parse::<f64>().unwrap_or(0.0));
            if d > 0.0 { n / d } else { 0.0 }
        }
        None => s.parse().unwrap_or(0.0),
    }
}

fn num<T: std::str::FromStr>(s: Option<&String>) -> Option<T> {
    s.and_then(|v| v.parse().ok())
}

/// Clockwise display rotation from the display matrix (newer ffprobe) or the
/// legacy `rotate` tag.
fn rotation(s: &FfStream) -> u32 {
    let ccw_matrix = s.side_data_list.iter().find_map(|sd| {
        (sd.get("side_data_type").and_then(Value::as_str) == Some("Display Matrix"))
            .then(|| sd.get("rotation").and_then(Value::as_f64))
            .flatten()
    });
    let cw = match (ccw_matrix, s.tags.get("rotate")) {
        // The display matrix angle is counter-clockwise.
        (Some(r), _) => -r,
        (None, Some(t)) => t.parse::<f64>().unwrap_or(0.0),
        (None, None) => 0.0,
    };
    let quarter = ((cw / 90.0).round() as i64).rem_euclid(4) as u32;
    quarter * 90
}

fn bit_depth(s: &FfStream) -> u8 {
    if let Some(b) = num::<u8>(s.bits_per_raw_sample.as_ref()) {
        return b;
    }
    let pf = s.pix_fmt.as_deref().unwrap_or("");
    if pf.contains("12") {
        12
    } else if pf.contains("10") {
        10
    } else {
        8
    }
}

const STILL_IMAGE_CODECS: &[&str] = &["png", "mjpeg", "bmp", "webp", "tiff", "jpegls", "jpeg2000"];

/// Decide whether Tessera can process this source and extract what later steps need.
pub fn analyze(json: &str) -> Result<MediaInfo, Rejection> {
    let out: FfOutput = serde_json::from_str(json)
        .map_err(|e| Rejection::new("media.unreadable", format!("probe output unreadable: {e}")))?;
    let format = out.format.unwrap_or_default();
    let container = format.format_name.clone().unwrap_or_default();
    let mut warnings = vec![];

    // Cover art in audio files is a "video" stream with attached_pic: ignore it.
    let video_stream = out.streams.iter().find(|s| {
        s.codec_type.as_deref() == Some("video")
            && s.disposition.get("attached_pic").copied().unwrap_or(0) == 0
    });
    let audio_streams: Vec<&FfStream> = out
        .streams
        .iter()
        .filter(|s| s.codec_type.as_deref() == Some("audio"))
        .collect();

    if video_stream.is_none() && audio_streams.is_empty() {
        return Err(Rejection::new(
            "media.no_streams",
            "no audio or video stream found",
        ));
    }

    let video = match video_stream {
        None => None,
        Some(s) => {
            let codec = s.codec_name.clone().unwrap_or_default();
            if codec.is_empty() || codec == "none" {
                return Err(Rejection::new(
                    "media.unsupported_codec",
                    "video codec not recognized",
                ));
            }
            let still = STILL_IMAGE_CODECS.contains(&codec.as_str())
                && (container.contains("image2") || container.ends_with("_pipe"));
            if still {
                return Err(Rejection::new(
                    "media.not_video",
                    format!("{codec} still image, not a video"),
                ));
            }
            let (w, h) = (s.width.unwrap_or(0), s.height.unwrap_or(0));
            if w == 0 || h == 0 {
                return Err(Rejection::new(
                    "media.unreadable",
                    "video stream has no dimensions",
                ));
            }
            if w > MAX_DIMENSION || h > MAX_DIMENSION {
                return Err(Rejection::new(
                    "media.unsupported_resolution",
                    format!("{w}x{h} exceeds {MAX_DIMENSION} pixels"),
                ));
            }
            let rot = rotation(s);
            let (dw, dh) = if rot % 180 == 90 { (h, w) } else { (w, h) };
            let fps = rate(s.r_frame_rate.as_deref());
            let avg_fps = rate(s.avg_frame_rate.as_deref());
            if fps <= 0.0 && avg_fps <= 0.0 {
                return Err(Rejection::new(
                    "media.unreadable",
                    "video stream has no frame rate",
                ));
            }
            // r_frame_rate is the lowest rate that represents all timestamps; for
            // VFR phone footage it is often a timebase-like 90000/1 or differs from
            // the average by far more than rounding.
            let vfr_suspected = fps > 240.0
                || (fps > 0.0 && avg_fps > 0.0 && ((fps - avg_fps).abs() / fps) > 0.01);
            if vfr_suspected {
                warnings.push(format!(
                    "variable frame rate suspected (nominal {fps:.3}, average {avg_fps:.3}); \
                     normalized to constant frame rate"
                ));
            }
            let hdr = match s.color_transfer.as_deref() {
                Some("smpte2084") => Some(Hdr::Pq),
                Some("arib-std-b67") => Some(Hdr::Hlg),
                _ => None,
            };
            if hdr.is_some() {
                warnings.push("HDR source: tone-mapped to an SDR ladder (EC-M04)".into());
            }
            if rot != 0 {
                warnings.push(format!("rotated {rot} degrees: rotation applied (EC-M03)"));
            }
            Some(VideoInfo {
                index: s.index,
                codec,
                profile: s.profile.clone(),
                width: w,
                height: h,
                rotation: rot,
                display_width: dw,
                display_height: dh,
                fps,
                avg_fps,
                vfr_suspected,
                frame_rate: s.r_frame_rate.clone().unwrap_or_default(),
                avg_frame_rate: s.avg_frame_rate.clone().unwrap_or_default(),
                start_s: num::<f64>(s.start_time.as_ref()).unwrap_or(0.0),
                pix_fmt: s.pix_fmt.clone(),
                bit_depth: bit_depth(s),
                hdr,
                closed_captions: s.closed_captions.unwrap_or(0) != 0,
            })
        }
    };

    let mut audio = vec![];
    for s in &audio_streams {
        let codec = s.codec_name.clone().unwrap_or_default();
        if codec.is_empty() || codec == "none" {
            warnings.push(format!("audio stream {} has an unknown codec: skipped", s.index));
            continue;
        }
        audio.push(AudioInfo {
            index: s.index,
            codec,
            channels: s.channels.unwrap_or(0),
            sample_rate: num(s.sample_rate.as_ref()).unwrap_or(0),
            language: s.tags.get("language").cloned().filter(|l| l != "und"),
            default: s.disposition.get("default").copied().unwrap_or(0) != 0,
            start_s: num::<f64>(s.start_time.as_ref()).unwrap_or(0.0),
        });
    }
    if video.is_none() && audio.is_empty() {
        return Err(Rejection::new(
            "media.unsupported_codec",
            "no stream with a recognized codec",
        ));
    }
    if audio.len() > 1 {
        warnings.push(format!(
            "{} audio tracks: each becomes an alternate rendition (EC-M07)",
            audio.len()
        ));
    }

    let subtitles: Vec<SubtitleInfo> = out
        .streams
        .iter()
        .filter(|s| s.codec_type.as_deref() == Some("subtitle"))
        .map(|s| SubtitleInfo {
            index: s.index,
            codec: s.codec_name.clone().unwrap_or_default(),
            language: s.tags.get("language").cloned().filter(|l| l != "und"),
        })
        .collect();

    let duration_s = num::<f64>(format.duration.as_ref())
        .filter(|d| *d > 0.0)
        .or_else(|| {
            out.streams
                .iter()
                .filter_map(|s| num::<f64>(s.duration.as_ref()))
                .fold(None, |m: Option<f64>, d| Some(m.map_or(d, |m| m.max(d))))
        })
        .filter(|d| d.is_finite() && *d > 0.0)
        .ok_or_else(|| Rejection::new("media.no_duration", "source has no known duration"))?;
    if duration_s < 0.1 {
        return Err(Rejection::new(
            "media.too_short",
            format!("{duration_s:.3} s is too short to encode"),
        ));
    }
    if duration_s > 12.0 * 3600.0 {
        warnings.push("longer than 12 h: progress is reported per chunk (EC-M09)".into());
    }

    let kind = match (video.is_some(), audio.is_empty()) {
        (true, false) => MediaKind::VideoAndAudio,
        (true, true) => MediaKind::VideoOnly,
        (false, _) => MediaKind::AudioOnly,
    };
    let demuxer = container.split(',').next().unwrap_or_default().to_string();
    Ok(MediaInfo {
        container,
        demuxer,
        duration_s,
        size_bytes: num(format.size.as_ref()),
        bit_rate: num(format.bit_rate.as_ref()),
        kind,
        video,
        audio,
        subtitles,
        warnings,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn video(extra: Value) -> Value {
        let mut v = json!({
            "index": 0, "codec_type": "video", "codec_name": "h264", "profile": "High",
            "width": 1920, "height": 1080, "pix_fmt": "yuv420p",
            "r_frame_rate": "30/1", "avg_frame_rate": "30/1", "disposition": {"default": 1}
        });
        for (k, val) in extra.as_object().unwrap() {
            v[k] = val.clone();
        }
        v
    }

    fn audio(index: u32, lang: &str) -> Value {
        json!({"index": index, "codec_type": "audio", "codec_name": "aac", "channels": 2,
               "sample_rate": "48000", "tags": {"language": lang}, "disposition": {"default": 1}})
    }

    fn probe(streams: Vec<Value>, format: Value) -> String {
        json!({"streams": streams, "format": format}).to_string()
    }

    fn mp4(duration: &str) -> Value {
        json!({"format_name": "mov,mp4,m4a,3gp,3g2,mj2", "duration": duration, "size": "1000000", "bit_rate": "800000"})
    }

    #[test]
    fn ordinary_file() {
        let m = analyze(&probe(vec![video(json!({})), audio(1, "eng")], mp4("60.0"))).unwrap();
        assert_eq!(m.kind, MediaKind::VideoAndAudio);
        let v = m.video.unwrap();
        assert_eq!((v.display_width, v.display_height, v.rotation), (1920, 1080, 0));
        assert!(!v.vfr_suspected);
        assert_eq!(v.bit_depth, 8);
        assert_eq!(m.audio[0].language.as_deref(), Some("eng"));
        assert_eq!(m.duration_s, 60.0);
        assert_eq!(m.size_bytes, Some(1_000_000));
        assert!(m.warnings.is_empty(), "{:?}", m.warnings);
    }

    #[test]
    fn phone_rotation_from_display_matrix() {
        // iPhone portrait: stored 1920x1080, display matrix rotation -90 (ccw).
        let v = video(json!({"side_data_list": [{"side_data_type": "Display Matrix", "rotation": -90}]}));
        let m = analyze(&probe(vec![v], mp4("10"))).unwrap();
        let v = m.video.unwrap();
        assert_eq!(v.rotation, 90);
        assert_eq!((v.display_width, v.display_height), (1080, 1920));
        // Legacy tag form.
        let v = video(json!({"tags": {"rotate": "270"}}));
        assert_eq!(analyze(&probe(vec![v], mp4("10"))).unwrap().video.unwrap().rotation, 270);
    }

    #[test]
    fn vfr_and_hdr_are_flagged() {
        let v = video(json!({"r_frame_rate": "90000/1", "avg_frame_rate": "2997/100"}));
        assert!(analyze(&probe(vec![v], mp4("10"))).unwrap().video.unwrap().vfr_suspected);
        let v = video(json!({"r_frame_rate": "30/1", "avg_frame_rate": "28/1"}));
        assert!(analyze(&probe(vec![v], mp4("10"))).unwrap().video.unwrap().vfr_suspected);
        // NTSC rates are not VFR.
        let v = video(json!({"r_frame_rate": "30000/1001", "avg_frame_rate": "30000/1001"}));
        assert!(!analyze(&probe(vec![v], mp4("10"))).unwrap().video.unwrap().vfr_suspected);

        let v = video(json!({"color_transfer": "smpte2084", "pix_fmt": "yuv420p10le"}));
        let m = analyze(&probe(vec![v], mp4("10"))).unwrap();
        let vi = m.video.unwrap();
        assert_eq!((vi.hdr, vi.bit_depth), (Some(Hdr::Pq), 10));
        let v = video(json!({"color_transfer": "arib-std-b67"}));
        assert_eq!(analyze(&probe(vec![v], mp4("10"))).unwrap().video.unwrap().hdr, Some(Hdr::Hlg));
    }

    #[test]
    fn audio_only_with_cover_art() {
        let art = json!({"index": 1, "codec_type": "video", "codec_name": "mjpeg", "width": 600,
                         "height": 600, "r_frame_rate": "90000/1", "avg_frame_rate": "0/0",
                         "disposition": {"attached_pic": 1}});
        let m = analyze(&probe(vec![audio(0, "und"), art], json!({"format_name": "mp3", "duration": "180.5"}))).unwrap();
        assert_eq!(m.kind, MediaKind::AudioOnly);
        assert!(m.video.is_none());
        assert_eq!(m.audio[0].language, None);
    }

    #[test]
    fn multiple_audio_tracks_and_captions() {
        let sub = json!({"index": 3, "codec_type": "subtitle", "codec_name": "mov_text", "tags": {"language": "fra"}});
        let v = video(json!({"closed_captions": 1}));
        let m = analyze(&probe(vec![v, audio(1, "eng"), audio(2, "spa"), sub], mp4("30"))).unwrap();
        assert_eq!(m.audio.len(), 2);
        assert_eq!(m.subtitles[0].codec, "mov_text");
        assert!(m.video.unwrap().closed_captions);
        assert!(m.warnings.iter().any(|w| w.contains("EC-M07")));
    }

    #[test]
    fn rejections_have_codes() {
        let code = |json: String| analyze(&json).unwrap_err().code;
        assert_eq!(code(probe(vec![], mp4("10"))), "media.no_streams");
        assert_eq!(code("not json".into()), "media.unreadable");
        let png = json!({"index": 0, "codec_type": "video", "codec_name": "png", "width": 100, "height": 100,
                         "r_frame_rate": "25/1", "avg_frame_rate": "0/0"});
        assert_eq!(code(probe(vec![png], json!({"format_name": "png_pipe"}))), "media.not_video");
        assert_eq!(code(probe(vec![video(json!({"width": 0}))], mp4("10"))), "media.unreadable");
        assert_eq!(code(probe(vec![video(json!({"width": 10000}))], mp4("10"))), "media.unsupported_resolution");
        assert_eq!(code(probe(vec![video(json!({"codec_name": "none"}))], mp4("10"))), "media.unsupported_codec");
        assert_eq!(code(probe(vec![video(json!({}))], json!({"format_name": "mpegts"}))), "media.no_duration");
        assert_eq!(code(probe(vec![video(json!({}))], mp4("0.04"))), "media.too_short");
    }

    #[test]
    fn duration_falls_back_to_streams() {
        let v = video(json!({"duration": "12.5"}));
        let m = analyze(&probe(vec![v, audio(1, "eng")], json!({"format_name": "matroska,webm"}))).unwrap();
        assert_eq!(m.duration_s, 12.5);
    }

    #[test]
    fn command_line() {
        let c = ProbeCommand {
            input_options: vec!["-reconnect".into(), "1".into()],
            ..Default::default()
        };
        let a = c.args("http://127.0.0.1:1/src");
        let i = a.iter().position(|x| x == "-i").unwrap();
        assert_eq!(&a[i - 2..], ["-reconnect", "1", "-i", "http://127.0.0.1:1/src"]);
    }

    /// Real ffprobe on generated media, when ffmpeg is installed.
    #[tokio::test]
    async fn real_ffprobe_on_generated_clip() {
        let dir = tempfile::tempdir().unwrap();
        let clip = dir.path().join("clip.mp4");
        let made = tokio::process::Command::new("ffmpeg")
            .args(["-v", "error", "-f", "lavfi", "-i", "testsrc2=size=320x240:rate=25:duration=2",
                   "-f", "lavfi", "-i", "sine=frequency=440:duration=2",
                   "-c:v", "libx264", "-preset", "ultrafast", "-c:a", "aac", "-shortest", "-y"])
            .arg(&clip)
            .status()
            .await;
        if !matches!(made, Ok(s) if s.success()) {
            eprintln!("SKIPPED: ffmpeg not available");
            return;
        }
        let json = run_ffprobe(&ProbeCommand::default(), clip.to_str().unwrap())
            .await
            .unwrap()
            .unwrap();
        let m = analyze(&json).unwrap();
        assert_eq!(m.kind, MediaKind::VideoAndAudio);
        let v = m.video.unwrap();
        assert_eq!((v.width, v.height, v.fps), (320, 240, 25.0));
        assert!((m.duration_s - 2.0).abs() < 0.1, "{}", m.duration_s);

        // A truncated file is rejected with a reason, not a crash.
        let bad = dir.path().join("bad.mp4");
        std::fs::write(&bad, &std::fs::read(&clip).unwrap()[..2000]).unwrap();
        let res = run_ffprobe(&ProbeCommand::default(), bad.to_str().unwrap()).await.unwrap();
        let rejected = match res {
            Err(r) => r,
            Ok(json) => analyze(&json).unwrap_err(),
        };
        assert!(rejected.code.starts_with("media."), "{rejected:?}");
    }
}
