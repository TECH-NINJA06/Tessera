//! Default ladder (spec: "Default ladder (H.264, AAC)"). Bitrates are caps for
//! capped-CRF encoding.

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Rung {
    pub name: String,
    /// Bounding box; the output keeps the source aspect ratio inside it.
    pub width: u32,
    pub height: u32,
    pub video_cap_kbps: u32,
    /// 1440p and 2160p are opt-in.
    pub opt_in: bool,
}

fn rung(name: &str, width: u32, height: u32, cap: u32, opt_in: bool) -> Rung {
    Rung {
        name: name.into(),
        width,
        height,
        video_cap_kbps: cap,
        opt_in,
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

pub fn by_name(name: &str) -> Option<Rung> {
    default_ladder().into_iter().find(|r| r.name == name)
}

fn even(x: f64) -> u32 {
    let v = x.round() as u32;
    (v + 1) & !1 // round odd values up to even
}

/// Output size for `rung` from a `src_w`×`src_h` source: fit inside the rung's box,
/// keep aspect ratio, even dimensions. `None` if that would upscale (spec: "Rungs
/// never exceed the source resolution").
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
