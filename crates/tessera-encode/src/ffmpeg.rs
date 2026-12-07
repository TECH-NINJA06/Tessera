//! ffmpeg/x264 command for one chunk (spec: "Single decode, many outputs").
//!
//! One ffmpeg process decodes the chunk's frames once and encodes every rung.
//! Keyframes are forced where `(global frame) % gop == 0`, so all rungs and all
//! chunks share one GOP grid (closed GOPs, aligned for ABR switching) no matter
//! where an encode starts, including warm-up starts.

use serde::Serialize;

use crate::plan::Rational;

#[derive(Debug, Clone, Serialize)]
pub struct X264Settings {
    pub preset: String,
    pub crf: f32,
    /// VBV buffer = cap × this.
    pub bufsize_factor: f32,
    /// VBV fullness at the first frame (x264 `vbv-init`); the spec's "VBV starts at
    /// a set fullness".
    pub vbv_init: f32,
}

impl Default for X264Settings {
    fn default() -> Self {
        X264Settings {
            preset: "medium".into(),
            crf: 23.0,
            bufsize_factor: 2.0,
            vbv_init: 0.9,
        }
    }
}

#[derive(Debug, Clone)]
pub struct RungOutput {
    pub width: u32,
    pub height: u32,
    pub cap_kbps: u32,
    pub path: String,
}

/// Input seek that lands exactly on `frame` for a CFR input starting at t = 0
/// (half a frame early; ffmpeg's accurate seek drops earlier frames).
pub fn seek_args(frame: u64, fps: Rational) -> Vec<String> {
    seek_args_from(frame, fps, 0.0)
}

/// Like [`seek_args`] for an input whose first frame is at `start_time` seconds.
pub fn seek_args_from(frame: u64, fps: Rational, start_time: f64) -> Vec<String> {
    if frame == 0 {
        return vec![];
    }
    let t = start_time + (frame as f64 - 0.5) * fps.den as f64 / fps.num as f64;
    vec!["-ss".into(), format!("{t:.6}")]
}

/// Encode frames `[start_frame, start_frame + frames)` of `input` into every output.
pub fn chunk_encode_args(
    input: &str,
    fps: Rational,
    start_frame: u64,
    frames: u64,
    gop_frames: u64,
    outputs: &[RungOutput],
    x: &X264Settings,
) -> Vec<String> {
    let s = |v: &str| v.to_string();
    let mut a: Vec<String> = vec![
        s("-hide_banner"),
        s("-v"),
        s("error"),
        s("-nostdin"),
        s("-y"),
    ];
    a.extend(seek_args(start_frame, fps));
    a.extend([s("-i"), s(input)]);

    // Output timestamps start at 0. An input seek otherwise leaves the first frame at
    // a fraction of a frame past 0 (rounded up to a whole frame by the muxer), which
    // shifts every later frame-accurate seek into the chunk by one frame (E1 finding).
    let n = outputs.len();
    let mut graph = if n == 1 {
        String::from("[0:v]setpts=PTS-STARTPTS[s0];")
    } else {
        let labels: String = (0..n).map(|i| format!("[s{i}]")).collect();
        format!("[0:v]setpts=PTS-STARTPTS,split={n}{labels};")
    };
    for (i, o) in outputs.iter().enumerate() {
        graph.push_str(&format!(
            "[s{i}]scale={}:{}:flags=bicubic[o{i}];",
            o.width, o.height
        ));
    }
    graph.pop();
    a.extend([s("-filter_complex"), graph]);

    let off = start_frame % gop_frames;
    let force = format!("expr:eq(mod(n+{off},{gop_frames}),0)");
    for (i, o) in outputs.iter().enumerate() {
        let buf = (o.cap_kbps as f32 * x.bufsize_factor).round() as u32;
        a.extend([
            s("-map"),
            format!("[o{i}]"),
            s("-frames:v"),
            frames.to_string(),
            s("-an"),
            s("-c:v"),
            s("libx264"),
            s("-preset"),
            x.preset.clone(),
            s("-profile:v"),
            s("high"),
            s("-pix_fmt"),
            s("yuv420p"),
            s("-crf"),
            format!("{}", x.crf),
            s("-maxrate"),
            format!("{}k", o.cap_kbps),
            s("-bufsize"),
            format!("{buf}k"),
            s("-g"),
            gop_frames.to_string(),
            s("-keyint_min"),
            gop_frames.to_string(),
            s("-sc_threshold"),
            s("0"),
            s("-force_key_frames"),
            force.clone(),
            s("-x264-params"),
            format!("open-gop=0:vbv-init={}", x.vbv_init),
            o.path.clone(),
        ]);
    }
    a
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn args_align_keyframes_to_global_grid() {
        let fps = Rational { num: 24, den: 1 };
        let outs = vec![
            RungOutput {
                width: 1280,
                height: 720,
                cap_kbps: 3000,
                path: "a.mp4".into(),
            },
            RungOutput {
                width: 640,
                height: 360,
                cap_kbps: 800,
                path: "b.mp4".into(),
            },
        ];
        let a = chunk_encode_args(
            "in.mp4",
            fps,
            1404,
            1476,
            48,
            &outs,
            &X264Settings::default(),
        );
        let j = a.join(" ");
        // Seeks to frame 1404 (58.5 s, minus half a frame).
        assert!(j.contains("-ss 58.479167"), "{j}");
        // 1404 % 48 = 12: keyframe when n + 12 is a multiple of 48, i.e. n = 36 = frame 1440.
        assert!(j.contains("expr:eq(mod(n+12,48),0)"), "{j}");
        assert!(
            j.contains("[0:v]setpts=PTS-STARTPTS,split=2[s0][s1]"),
            "{j}"
        );
        assert!(j.contains("-maxrate 3000k -bufsize 6000k"), "{j}");
        assert_eq!(a.iter().filter(|x| x.as_str() == "libx264").count(), 2);
    }
}
