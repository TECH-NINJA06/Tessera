//! Which video encoders this ffmpeg has (spec: "AV1 (SVT-AV1) ladder", opt-in).

use std::collections::HashMap;
use std::sync::{Mutex, OnceLock};

use serde::{Deserialize, Serialize};

use crate::ladder::VideoCodec;

/// The encoder behind one video output.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VideoEncoder {
    #[default]
    X264,
    SvtAv1,
    Aom,
    X265,
}

impl VideoEncoder {
    pub fn ffmpeg_name(self) -> &'static str {
        match self {
            VideoEncoder::X264 => "libx264",
            VideoEncoder::SvtAv1 => "libsvtav1",
            VideoEncoder::Aom => "libaom-av1",
            VideoEncoder::X265 => "libx265",
        }
    }

    pub fn codec(self) -> VideoCodec {
        match self {
            VideoEncoder::X264 => VideoCodec::H264,
            VideoEncoder::SvtAv1 | VideoEncoder::Aom => VideoCodec::Av1,
            VideoEncoder::X265 => VideoCodec::Hevc,
        }
    }
}

/// The encoders found in one ffmpeg build.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Encoders {
    pub x264: bool,
    pub svt_av1: bool,
    pub aom_av1: bool,
    pub x265: bool,
}

impl Encoders {
    /// Parse `ffmpeg -hide_banner -encoders`: lines like ` V....D libaom-av1  libaom AV1`.
    pub fn parse(listing: &str) -> Encoders {
        let mut e = Encoders::default();
        for line in listing.lines() {
            let mut cols = line.split_whitespace();
            let (Some(flags), Some(name)) = (cols.next(), cols.next()) else { continue };
            if !flags.starts_with('V') || flags.len() != 6 {
                continue;
            }
            match name {
                "libx264" => e.x264 = true,
                "libsvtav1" => e.svt_av1 = true,
                "libaom-av1" => e.aom_av1 = true,
                "libx265" => e.x265 = true,
                _ => {}
            }
        }
        e
    }

    /// The encoder for a codec family, preferring SVT-AV1 for AV1.
    pub fn for_codec(&self, codec: VideoCodec) -> Option<VideoEncoder> {
        match codec {
            VideoCodec::H264 => self.x264.then_some(VideoEncoder::X264),
            VideoCodec::Av1 if self.svt_av1 => Some(VideoEncoder::SvtAv1),
            VideoCodec::Av1 => self.aom_av1.then_some(VideoEncoder::Aom),
            VideoCodec::Hevc => self.x265.then_some(VideoEncoder::X265),
        }
    }
}

/// The encoders of `ffmpeg` (cached per binary). A binary that cannot be listed is
/// assumed to have x264 only, the one encoder every ladder needs.
pub async fn detect(ffmpeg: &str) -> Encoders {
    static CACHE: OnceLock<Mutex<HashMap<String, Encoders>>> = OnceLock::new();
    let cache = CACHE.get_or_init(Default::default);
    if let Some(e) = cache.lock().unwrap().get(ffmpeg) {
        return *e;
    }
    let out = tokio::process::Command::new(ffmpeg)
        .args(["-hide_banner", "-encoders"])
        .stdin(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true)
        .output()
        .await;
    let e = match out {
        Ok(o) if o.status.success() => Encoders::parse(&String::from_utf8_lossy(&o.stdout)),
        _ => Encoders { x264: true, ..Default::default() },
    };
    cache.lock().unwrap().insert(ffmpeg.to_string(), e);
    e
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prefers_svt_av1() {
        let listing = "Encoders:\n V..... = Video\n ------\n V....D libx264              libx264 H.264\n V....D libaom-av1           libaom AV1 (codec av1)\n V....D av1_nvenc            NVIDIA NVENC av1 encoder (codec av1)\n";
        let e = Encoders::parse(listing);
        assert_eq!(e, Encoders { x264: true, svt_av1: false, aom_av1: true, x265: false });
        assert_eq!(e.for_codec(VideoCodec::Av1), Some(VideoEncoder::Aom));
        let e = Encoders::parse(&format!("{listing} V....D libsvtav1            SVT-AV1(Scalable Video Technology for AV1) encoder (codec av1)\n"));
        assert_eq!(e.for_codec(VideoCodec::Av1), Some(VideoEncoder::SvtAv1));
        assert_eq!(Encoders::default().for_codec(VideoCodec::Av1), None);
        let e = Encoders::parse(" V....D libx265              libx265 H.265 / HEVC (codec hevc)\n");
        assert_eq!(e.for_codec(VideoCodec::Hevc), Some(VideoEncoder::X265));
    }

    #[tokio::test]
    async fn detects_this_ffmpeg() {
        let e = detect("ffmpeg").await;
        eprintln!("ffmpeg encoders: {e:?}");
        assert!(e.x264);
    }
}
