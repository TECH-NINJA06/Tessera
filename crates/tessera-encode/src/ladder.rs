//! Default ladder (spec: "Default ladder (H.264, AAC)"). Bitrates are caps for capped-CRF encoding.

use serde::{Deserialize, Serialize};

/// A ladder's video codec family.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VideoCodec {
    #[default]
    H264,
    Av1,
    /// HEVC Main10: HDR rungs only ([`crate::hdr`]).
    Hevc,
}

impl VideoCodec {
    pub fn as_str(self) -> &'static str {
        match self {
            VideoCodec::H264 => "h264",
            VideoCodec::Av1 => "av1",
            VideoCodec::Hevc => "hevc",
        }
    }

    /// The families a revision can ask for (HEVC comes with the HDR ladder).
    pub fn parse(s: &str) -> Option<VideoCodec> {
        match s {
            "h264" => Some(VideoCodec::H264),
            "av1" => Some(VideoCodec::Av1),
            _ => None,
        }
    }

    /// The rung name prefix of this family (`""` for H.264).
    pub fn prefix(self) -> &'static str {
        match self {
            VideoCodec::H264 => "",
            VideoCodec::Av1 => "av1_",
            VideoCodec::Hevc => "hdr_hevc_",
        }
    }
}

/// AV1 caps as a share of the H.264 caps: AV1 reaches H.264's quality at roughly
/// 60% of the bits on typical content.
pub const AV1_CAP_PERCENT: u32 = 60;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Rung {
    pub name: String,
    /// Bounding box; the output keeps the source aspect ratio inside it.
    pub width: u32,
    pub height: u32,
    pub video_cap_kbps: u32,
    /// 1440p and 2160p are opt-in.
    pub opt_in: bool,
    #[serde(default)]
    pub codec: VideoCodec,
}

fn rung(name: &str, width: u32, height: u32, cap: u32, opt_in: bool) -> Rung {
    Rung {
        name: name.into(),
        width,
        height,
        video_cap_kbps: cap,
        opt_in,
        codec: VideoCodec::H264,
    }
}

pub fn default_ladder() -> Vec<Rung> {
    vec![
        rung("240p", 426, 240, 400, false),
        rung("360p", 640, 360, 800, false),
        rung("480p", 854, 480, 1500, false),
        rung("720p", 1280, 720, 3000, false),
        rung("1080p", 1920, 1080, 5000, false),
        rung("1440p", 2560, 1440, 8000, true),
        rung("2160p", 3840, 2160, 14000, true),
    ]
}

/// A rung by name: `720p` (H.264) or `av1_720p`.
pub fn by_name(name: &str) -> Option<Rung> {
    if crate::hdr::is_hdr_rung(name) {
        return crate::hdr::rung(name);
    }
    let (codec, base) = split_name(name);
    let mut r = default_ladder().into_iter().find(|r| r.name == base)?;
    if codec == VideoCodec::Av1 {
        r.name = name.into();
        r.video_cap_kbps = r.video_cap_kbps * AV1_CAP_PERCENT / 100;
        r.codec = codec;
    }
    Some(r)
}

/// `av1_720p` -> (AV1, `720p`); `720p` -> (H.264, `720p`).
pub fn split_name(name: &str) -> (VideoCodec, &str) {
    if let Some(hdr) = crate::hdr::split(name) {
        return hdr;
    }
    match name.strip_prefix(VideoCodec::Av1.prefix()) {
        Some(base) => (VideoCodec::Av1, base),
        None => (VideoCodec::H264, name),
    }
}

/// The codec family a rung name belongs to.
pub fn codec_of(name: &str) -> VideoCodec {
    split_name(name).0
}

/// The rung named `base` in family `codec`.
pub fn rung_name(codec: VideoCodec, base: &str) -> String {
    format!("{}{base}", codec.prefix())
}

fn even(x: f64) -> u32 {
    let v = x.round() as u32;
    (v + 1) & !1 // round odd values up to even
}

/// Output size for `rung` from a `src_w`×`src_h` source: fit inside the rung's box, keep aspect ratio, even
/// dimensions. `None` if that would upscale (spec: "Rungs never exceed the source resolution").
pub fn output_size(rung: &Rung, src_w: u32, src_h: u32) -> Option<(u32, u32)> {
    let s = f64::min(
        rung.width as f64 / src_w as f64,
        rung.height as f64 / src_h as f64,
    );
    if s > 1.0 + 1e-9 {
        return None;
    }
    Some((
        even(src_w as f64 * s).min(src_w),
        even(src_h as f64 * s).min(src_h),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sizes_fit_box_and_never_upscale() {
        let r720 = by_name("720p").unwrap();
        assert_eq!(output_size(&r720, 1920, 1080), Some((1280, 720)));
        // Scope (2.35:1) source keeps its aspect ratio.
        assert_eq!(output_size(&r720, 1920, 818), Some((1280, 546)));
        // 1080p box on a 1920x818 source: same size as the source, allowed.
        assert_eq!(
            output_size(&by_name("1080p").unwrap(), 1920, 818),
            Some((1920, 818))
        );
        // 720p from a 1024x576 source would upscale.
        assert_eq!(output_size(&r720, 1024, 576), None);
        assert_eq!(
            output_size(&by_name("360p").unwrap(), 1024, 576),
            Some((640, 360))
        );
    }

    #[test]
    fn av1_rungs_mirror_h264() {
        let r = by_name("av1_720p").unwrap();
        assert_eq!((r.codec, r.width, r.height, r.video_cap_kbps), (VideoCodec::Av1, 1280, 720, 1800));
        assert_eq!(split_name("av1_720p"), (VideoCodec::Av1, "720p"));
        assert_eq!(codec_of("1080p"), VideoCodec::H264);
        assert_eq!(rung_name(VideoCodec::Av1, "360p"), "av1_360p");
        assert!(by_name("av1_999p").is_none() && by_name("av1_").is_none());
    }

    #[test]
    fn default_ladder_storage_matches_spec() {
        // Five default rungs at their caps: about 4.9 GB per source hour including
        // audio (spec). Video only: 0.4+0.8+1.5+3.0+5.0 = 10.7 Mbps.
        let kbps: u32 = default_ladder()
            .iter()
            .filter(|r| !r.opt_in)
            .map(|r| r.video_cap_kbps)
            .sum();
        assert_eq!(kbps, 10_700);
    }
}
