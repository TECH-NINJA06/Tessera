//! The live ladder: one ffmpeg per stream reads the ingest on stdin and writes every rung (and the audio) as streamed
//! fragmented MP4 to its own TCP socket. No chunking: one continuous encode with a short, forced GOP.

use crate::timeline::Timing;

/// One H.264 rung of the live ladder.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LiveRung {
    pub name: String,
    pub height: u32,
    pub kbps: u32,
}

/// Live rungs: the default ladder's H.264 rungs up to 1080p.
pub const ALLOWED: &[&str] = &["240p", "360p", "480p", "720p", "1080p"];
pub const DEFAULT_LADDER: &[&str] = &["1080p", "720p", "480p"];
pub const AUDIO_RENDITION: &str = "audio_128k";
pub const AUDIO_KBPS: u32 = 128;

pub fn rungs(names: &[String]) -> Result<Vec<LiveRung>, String> {
    let mut out: Vec<LiveRung> = vec![];
    for n in names {
        if !ALLOWED.contains(&n.as_str()) {
            return Err(format!("{n:?}: live rungs are {}", ALLOWED.join(", ")));
        }
        if out.iter().any(|r| &r.name == n) {
            return Err(format!("{n:?} is listed twice"));
        }
        let r = tessera_encode::ladder::by_name(n).ok_or_else(|| format!("{n:?}: unknown rung"))?;
        out.push(LiveRung { name: r.name, height: r.height, kbps: r.video_cap_kbps });
    }
    if out.is_empty() {
        return Err("at least one rung".into());
    }
    out.sort_by_key(|r| std::cmp::Reverse(r.height));
    Ok(out)
}

/// What the ingest carries.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InputFormat {
    Flv,
    MpegTs,
}

/// The video encoder: `libx264` (default) or a hardware one ffmpeg has (`h264_nvenc`, `h264_qsv`, `h264_amf`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Encoder {
    pub name: String,
    /// x264 preset (`veryfast`), or the hardware encoder's (`p2` for NVENC).
    pub preset: String,
}

impl Default for Encoder {
    fn default() -> Self {
        Encoder { name: "libx264".into(), preset: "veryfast".into() }
    }
}

impl Encoder {
    fn args(&self, r: &LiveRung, timing: Timing) -> Vec<String> {
        let k = r.kbps;
        let gop = format!("expr:gte(t,n_forced*{})", timing.gop_s());
        let mut a: Vec<String> = vec!["-c:v".into(), self.name.clone()];
        let s = |v: &[&str]| v.iter().map(|x| x.to_string()).collect::<Vec<_>>();
        match self.name.as_str() {
            "libx264" => a.extend(s(&["-preset", &self.preset, "-tune", "zerolatency", "-profile:v", "high", "-x264-params", "scenecut=0:open_gop=0", "-bf", "0"])),
            "h264_nvenc" => a.extend(s(&["-preset", &self.preset, "-tune", "ll", "-zerolatency", "1", "-rc", "cbr", "-bf", "0", "-forced-idr", "1", "-profile:v", "high"])),
            _ => a.extend(s(&["-bf", "0"])),
        }
        a.extend(s(&["-b:v", &format!("{k}k"), "-maxrate", &format!("{k}k"), "-bufsize", &format!("{}k", k), "-g", "300", "-force_key_frames", &gop]));
        a
    }
}

/// fMP4 written as it is produced: one fragment per part (or per GOP without parts), flushed at once.
fn mux_args(timing: Timing, url: &str) -> Vec<String> {
    let mut a: Vec<String> = ["-f", "mp4", "-movflags", "empty_moov+default_base_moof+frag_keyframe+skip_trailer", "-flush_packets", "1"]
        .iter()
        .map(|s| s.to_string())
        .collect();
    if let Some(p) = timing.part_s {
        a.extend(["-frag_duration".to_string(), format!("{}", (p * 1_000_000.0).round() as u64)]);
    }
    a.push(url.to_string());
    a
}

/// The whole command line after `ffmpeg`. `outputs` are the rungs' URLs in `rungs` order; `audio_out` the audio's.
pub fn args(input: InputFormat, rungs: &[LiveRung], timing: Timing, encoder: &Encoder, outputs: &[String], audio_out: Option<&str>) -> Vec<String> {
    let mut a: Vec<String> = ["-hide_banner", "-nostats", "-loglevel", "warning", "-probesize", "1000000", "-analyzeduration", "1000000"]
        .iter()
        .map(|s| s.to_string())
        .collect();
    a.extend(["-f".into(), if input == InputFormat::Flv { "flv" } else { "mpegts" }.into(), "-i".into(), "pipe:0".into()]);
    let n = rungs.len();
    let mut graph = format!("[0:v:0]format=yuv420p,split={n}");
    graph.extend((0..n).map(|i| format!("[s{i}]")));
    for (i, r) in rungs.iter().enumerate() {
        // Never upscale: a 720p source keeps 720p in its taller rungs.
        graph.push_str(&format!(";[s{i}]scale=w=-2:h='min({},ih)':flags=bicubic[v{i}]", r.height));
    }
    a.extend(["-filter_complex".into(), graph]);
    for (i, (r, url)) in rungs.iter().zip(outputs).enumerate() {
        a.extend(["-map".into(), format!("[v{i}]")]);
        a.extend(encoder.args(r, timing));
        a.extend(["-an".into(), "-video_track_timescale".into(), "90000".into()]);
        a.extend(mux_args(timing, url));
    }
    if let Some(url) = audio_out {
        a.extend(["-map", "0:a:0", "-c:a", "aac", "-b:a", "128k", "-ar", "48000", "-ac", "2", "-vn"].iter().map(|s| s.to_string()));
        a.extend(mux_args(timing, url));
    }
    a
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ladder_and_command() {
        let r = rungs(&["720p".into(), "1080p".into()]).unwrap();
        assert_eq!(r.iter().map(|r| (r.name.as_str(), r.height, r.kbps)).collect::<Vec<_>>(), [("1080p", 1080, 5000), ("720p", 720, 3000)]);
        assert!(rungs(&["1440p".into()]).is_err() && rungs(&[]).is_err() && rungs(&["720p".into(), "720p".into()]).is_err());
        let a = args(InputFormat::MpegTs, &r, Timing::LOW, &Encoder::default(), &["tcp://127.0.0.1:1".into(), "tcp://127.0.0.1:2".into()], Some("tcp://127.0.0.1:3"));
        let line = a.join(" ");
        assert!(line.contains("-f mpegts -i pipe:0"), "{line}");
        assert!(line.contains("[0:v:0]format=yuv420p,split=2[s0][s1];[s0]scale=w=-2:h='min(1080,ih)':flags=bicubic[v0]"), "{line}");
        assert!(line.contains("-tune zerolatency") && line.contains("-force_key_frames expr:gte(t,n_forced*1)"), "{line}");
        assert!(line.contains("-movflags empty_moov+default_base_moof+frag_keyframe+skip_trailer -flush_packets 1 -frag_duration 500000 tcp://127.0.0.1:1"), "{line}");
        assert!(line.ends_with("-map 0:a:0 -c:a aac -b:a 128k -ar 48000 -ac 2 -vn -f mp4 -movflags empty_moov+default_base_moof+frag_keyframe+skip_trailer -flush_packets 1 -frag_duration 500000 tcp://127.0.0.1:3"), "{line}");
        let std = args(InputFormat::Flv, &r[..1], Timing::STANDARD, &Encoder::default(), &["tcp://x".into()], None).join(" ");
        assert!(!std.contains("frag_duration") && std.contains("n_forced*2") && std.contains("-f flv"), "{std}");
    }
}
