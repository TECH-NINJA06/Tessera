//! HDR10 and HLG ladders (spec Phase 4: "HDR ladder"), behind the per-tenant `Feature::Hdr` flag.
//!
//! Design review
//! - Detection: the probe reads the transfer (PQ, HLG), primaries, matrix, bit depth and the HDR10 static metadata
//!   (mastering display, MaxCLL/MaxFALL) from the stream, or from the first frame when it only travels in SEI.
//! - Rungs: `hdr_hevc_<rung>` (HEVC Main10, `hvc1`) twins every H.264 rung from 360p up; `hdr_av1_<rung>` (AV1 Main,
//!   10-bit) twins the AV1 rungs when the revision asked for AV1. HEVC is what Apple TV and iPhones decode in hardware.
//!   Caps are 80% (HEVC) and 70% (AV1) of the H.264 cap: 10-bit PQ costs roughly 15% over the codec's SDR rate.
//! - Decision: at probe time, when the flag is on and the source is HDR, the revision's ladder spec gains the HDR rungs
//!   and an `hdr` block. Storage policies, demand and rung jobs then treat them like any other non-anchor rung.
//! - Encoding: one decode. The HDR branch keeps PQ/HLG at 10 bits and passes HDR10 metadata through (x265
//!   `master-display`/`max-cll`; ffmpeg writes `mdcv`/`clli` for both codecs). The SDR branch tone-maps once and
//!   strips the HDR10 side data, so SDR rungs never claim a mastering display.
//! - Tone curve: Hable rather than Mobius. On a 0-1000 nit PQ ramp Hable keeps 75 distinct 8-bit levels above 120
//!   nits where Mobius keeps 30 (close to clipping); Mobius is brighter in the mid-tones. Highlight detail wins, and
//!   Hable degrades gracefully when MaxCLL is missing or wrong.
//! - Signalling: CMAF `colr` nclx (9/16/9 or 9/18/9) in the sample entry; HLS `VIDEO-RANGE` on every variant once a
//!   ladder has HDR; DASH one AdaptationSet per codec and range, with an EssentialProperty for TransferCharacteristics
//!   (SDR-only clients skip the set) and SupplementalProperty for ColourPrimaries and MatrixCoefficients.
//!   No SUPPLEMENTAL-CODECS: there is no Dolby Vision layer to announce.
//! - Fallback: fast-start and every H.264/AV1 rung stay SDR; players choose HDR only on an HDR display.
//! - Deferred: Dolby Vision (an RPU needs a licensed toolchain), HDR10+ dynamic metadata, per-scene tone-map peaks.

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::ffmpeg::X264Settings;
use crate::job::VideoOut;
use crate::ladder::{self, Rung, VideoCodec};
use crate::probe::{DEMUXER_WHITELIST, Hdr, MediaInfo, PROTOCOL_WHITELIST, ProbeCommand};

/// Rung names of the HDR families: `hdr_hevc_720p`, `hdr_av1_720p`.
pub const PREFIX: &str = "hdr_";
pub const HEVC_CAP_PERCENT: u32 = 80;
pub const AV1_CAP_PERCENT: u32 = 70;
/// Base rungs with no HDR twin (HDR at 240p is not worth the storage).
const NO_TWIN: &[&str] = &["240p"];
/// x265's CRF scale sits about two steps above x264's for the same quality.
const X265_CRF_OFFSET: f32 = 2.0;
pub const TONE_MAP: &str = "hable";

/// SMPTE ST 2086 mastering display: chromaticities in 0.00002 units, luminance in 0.0001 cd/m².
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct MasteringDisplay {
    pub red: (u32, u32),
    pub green: (u32, u32),
    pub blue: (u32, u32),
    pub white: (u32, u32),
    pub max_luminance: u32,
    pub min_luminance: u32,
}

impl MasteringDisplay {
    /// x265's `master-display` value.
    pub fn x265(&self) -> String {
        let (g, b, r, w) = (self.green, self.blue, self.red, self.white);
        format!(
            "G({},{})B({},{})R({},{})WP({},{})L({},{})",
            g.0, g.1, b.0, b.1, r.0, r.1, w.0, w.1, self.max_luminance, self.min_luminance
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ContentLight {
    pub max_cll: u32,
    pub max_fall: u32,
}

/// What the probe found beyond the transfer: stored with the source's metadata.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct HdrMetadata {
    pub primaries: Option<String>,
    pub matrix: Option<String>,
    pub mastering_display: Option<MasteringDisplay>,
    pub content_light: Option<ContentLight>,
}

fn ratio(v: Option<&Value>) -> Option<f64> {
    match v? {
        Value::Number(n) => n.as_f64(),
        Value::String(s) => match s.split_once('/') {
            Some((n, d)) => {
                let (n, d) = (n.parse::<f64>().ok()?, d.parse::<f64>().ok()?);
                (d != 0.0).then(|| n / d)
            }
            None => s.parse().ok(),
        },
        _ => None,
    }
}

/// HDR10 static metadata from ffprobe `side_data_list` entries (stream or frame).
pub fn from_side_data(list: &[Value]) -> (Option<MasteringDisplay>, Option<ContentLight>) {
    let of = |kind: &str| list.iter().find(|s| s.get("side_data_type").and_then(Value::as_str) == Some(kind));
    let md = of("Mastering display metadata").and_then(|s| {
        let xy = |k: &str| -> Option<(u32, u32)> {
            let x = ratio(s.get(format!("{k}_x").as_str()))?;
            let y = ratio(s.get(format!("{k}_y").as_str()))?;
            Some(((x * 50_000.0).round() as u32, (y * 50_000.0).round() as u32))
        };
        Some(MasteringDisplay {
            red: xy("red")?,
            green: xy("green")?,
            blue: xy("blue")?,
            white: xy("white_point")?,
            max_luminance: (ratio(s.get("max_luminance"))? * 10_000.0).round() as u32,
            min_luminance: (ratio(s.get("min_luminance"))? * 10_000.0).round() as u32,
        })
    });
    let cll = of("Content light level metadata").and_then(|s| {
        Some(ContentLight { max_cll: ratio(s.get("max_content"))? as u32, max_fall: ratio(s.get("max_average"))? as u32 })
    });
    (md, cll)
}

/// Fill the HDR10 metadata the stream did not carry from its first frame's side data.
pub fn merge_frame_side_data(info: &mut MediaInfo, frame_side_data: &[Value]) {
    let Some(v) = info.video.as_mut().filter(|v| v.hdr.is_some()) else { return };
    let (md, cll) = from_side_data(frame_side_data);
    let m = v.hdr_metadata.get_or_insert_with(Default::default);
    m.mastering_display = m.mastering_display.or(md);
    m.content_light = m.content_light.or(cll);
}

/// Side data of the first video frame: HEVC and AV1 carry HDR10 metadata in SEI or metadata OBUs that the container
/// may not repeat.
pub async fn first_frame_side_data(cmd: &ProbeCommand, input: &str, demuxer: &str) -> Vec<Value> {
    let mut a: Vec<String> = ["-v", "error", "-hide_banner", "-print_format", "json", "-protocol_whitelist", PROTOCOL_WHITELIST, "-format_whitelist", DEMUXER_WHITELIST]
        .map(String::from)
        .to_vec();
    a.extend(cmd.input_options.iter().cloned());
    if !demuxer.is_empty() {
        a.extend(["-f".into(), demuxer.into()]);
    }
    a.extend(["-select_streams", "v:0", "-read_intervals", "%+#1", "-show_frames", "-show_entries", "frame=color_transfer:frame_side_data", "-i", input].map(String::from));
    let run = tokio::process::Command::new(&cmd.ffprobe)
        .args(&a)
        .stdin(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true)
        .output();
    let Ok(Ok(out)) = tokio::time::timeout(cmd.timeout, run).await else { return vec![] };
    let v: Value = serde_json::from_slice(&out.stdout).unwrap_or_default();
    v["frames"][0]["side_data_list"].as_array().cloned().unwrap_or_default()
}

/// Whether a rung belongs to an HDR family.
pub fn is_hdr_rung(name: &str) -> bool {
    name.starts_with(PREFIX)
}

/// `hdr_hevc_720p` -> (HEVC, `720p`); `hdr_av1_720p` -> (AV1, `720p`).
pub fn split(name: &str) -> Option<(VideoCodec, &str)> {
    let rest = name.strip_prefix(PREFIX)?;
    [VideoCodec::Hevc, VideoCodec::Av1]
        .into_iter()
        .find_map(|c| Some((c, rest.strip_prefix(c.as_str())?.strip_prefix('_')?)))
}

pub fn rung_name(codec: VideoCodec, base: &str) -> String {
    format!("{PREFIX}{}_{base}", codec.as_str())
}

/// An HDR rung by name: the base rung's box at the family's share of its cap.
pub fn rung(name: &str) -> Option<Rung> {
    let (codec, base) = split(name)?;
    if NO_TWIN.contains(&base) {
        return None;
    }
    let mut r = ladder::default_ladder().into_iter().find(|r| r.name == base)?;
    let pct = if codec == VideoCodec::Hevc { HEVC_CAP_PERCENT } else { AV1_CAP_PERCENT };
    r.video_cap_kbps = r.video_cap_kbps * pct / 100;
    r.name = name.into();
    r.codec = codec;
    Some(r)
}

/// The HDR twins of a ladder: HEVC for its H.264 rungs, AV1 for its AV1 rungs.
pub fn hdr_rungs(rungs: &[String]) -> Vec<String> {
    let mut out: Vec<String> = vec![];
    for r in rungs.iter().filter(|r| !is_hdr_rung(r)) {
        let (codec, base) = ladder::split_name(r);
        let twin = rung_name(if codec == VideoCodec::Av1 { VideoCodec::Av1 } else { VideoCodec::Hevc }, base);
        if rung(&twin).is_some() && !out.contains(&twin) {
            out.push(twin);
        }
    }
    out
}

/// Ladder order: by height, then H.264, AV1, HDR HEVC, HDR AV1.
fn order(name: &str) -> (u32, u8) {
    let family = match (is_hdr_rung(name), ladder::codec_of(name)) {
        (false, VideoCodec::Av1) => 1,
        (false, _) => 0,
        (true, VideoCodec::Av1) => 3,
        (true, _) => 2,
    };
    (ladder::by_name(name).map(|r| r.height).unwrap_or(0), family)
}

/// The ladder spec with the HDR rungs and an `hdr` block, or `None` when the source is SDR or nothing qualifies.
pub fn with_hdr(spec: &Value, info: &MediaInfo) -> Option<Value> {
    let transfer = info.video.as_ref()?.hdr?;
    let mut rungs: Vec<String> = serde_json::from_value(spec["rungs"].clone()).unwrap_or_default();
    let add = hdr_rungs(&rungs);
    if add.is_empty() {
        return None;
    }
    rungs.retain(|r| !is_hdr_rung(r));
    rungs.extend(add.iter().cloned());
    rungs.sort_by_key(|r| order(r));
    let mut out = spec.clone();
    out["rungs"] = json!(rungs);
    out["hdr"] = json!({"transfer": transfer, "rungs": add, "tone_map": TONE_MAP});
    Some(out)
}

/// What an HDR output needs from the source.
#[derive(Debug, Clone, PartialEq)]
pub struct HdrSignal {
    pub transfer: Hdr,
    pub mastering_display: Option<MasteringDisplay>,
    pub content_light: Option<ContentLight>,
}

impl HdrSignal {
    /// ffmpeg's name for the transfer.
    pub fn trc(&self) -> &'static str {
        transfer_name(self.transfer)
    }
}

pub fn transfer_name(t: Hdr) -> &'static str {
    match t {
        Hdr::Pq => "smpte2084",
        Hdr::Hlg => "arib-std-b67",
    }
}

/// The source's HDR signal, if it is HDR.
pub fn signal(info: &MediaInfo) -> Option<HdrSignal> {
    let v = info.video.as_ref()?;
    let m = v.hdr_metadata.clone().unwrap_or_default();
    Some(HdrSignal { transfer: v.hdr?, mastering_display: m.mastering_display, content_light: m.content_light })
}

/// HDR (PQ/HLG, BT.2020) -> linear -> Hable -> BT.709, then drop the HDR10 side data so SDR outputs do not inherit
/// `mdcv`/`clli` or mastering-display SEI. The peak comes from the frames' MaxCLL or mastering display when present.
pub fn tone_map(tin: &str) -> String {
    format!(
        "zscale=tin={tin}:min=bt2020nc:pin=bt2020:t=linear:npl=100,format=gbrpf32le,zscale=p=bt709,\
         tonemap=tonemap={TONE_MAP}:desat=0,zscale=t=bt709:m=bt709:r=tv,\
         sidedata=mode=delete:type=MASTERING_DISPLAY_METADATA,sidedata=mode=delete:type=CONTENT_LIGHT_LEVEL"
    )
}

/// Colour tags for an output: BT.709 for SDR, BT.2020 with the source's transfer for HDR.
pub fn color_args(hdr: Option<&HdrSignal>) -> Vec<String> {
    let (p, t, m) = match hdr {
        None => ("bt709", "bt709", "bt709"),
        Some(h) => ("bt2020", h.trc(), "bt2020nc"),
    };
    ["-color_primaries", p, "-color_trc", t, "-colorspace", m].map(String::from).to_vec()
}

/// libx265 Main10 arguments: capped CRF, closed GOPs on the shared key-frame grid, HDR10 metadata in SEI (PQ).
pub fn x265_args(o: &VideoOut, x: &X264Settings, buf_kbps: u32) -> Vec<String> {
    let h = o.hdr.as_ref();
    let mut params = format!("log-level=error:open-gop=0:scenecut=0:info=0:repeat-headers=0:vbv-init={}", x.vbv_init);
    params.push_str(&format!(":colorprim=bt2020:transfer={}:colormatrix=bt2020nc:range=limited", h.map(HdrSignal::trc).unwrap_or("bt709")));
    if let Some(h) = h.filter(|h| h.transfer == Hdr::Pq) {
        params.push_str(":hdr10=1:hdr10-opt=1");
        if let Some(md) = h.mastering_display {
            params.push_str(&format!(":master-display={}", md.x265()));
        }
        if let Some(c) = h.content_light {
            params.push_str(&format!(":max-cll={},{}", c.max_cll, c.max_fall));
        }
    }
    [
        "-preset", &x.preset, "-profile:v", "main10", "-crf", &format!("{}", x.crf + X265_CRF_OFFSET),
        "-maxrate", &format!("{}k", o.cap_kbps), "-bufsize", &format!("{buf_kbps}k"), "-forced-idr", "1",
        "-tag:v", "hvc1", "-x265-params", &params,
    ]
    .map(String::from)
    .to_vec()
}

/// The filter graph of a chunk with HDR outputs: one decode split into an HDR branch (10-bit, untouched transfer) and
/// a tone-mapped SDR branch; output `i` is labelled `[o{i}]`.
pub fn split_graph(head: &str, tin: &str, outputs: &[VideoOut]) -> String {
    let hdr: Vec<usize> = (0..outputs.len()).filter(|i| outputs[*i].hdr.is_some()).collect();
    let sdr: Vec<usize> = (0..outputs.len()).filter(|i| outputs[*i].hdr.is_none()).collect();
    let mut g = head.to_string();
    let branches: Vec<(&str, &Vec<usize>, Option<String>, &str)> = [("h", &hdr, None, "yuv420p10le"), ("t", &sdr, Some(tone_map(tin)), "yuv420p")]
        .into_iter()
        .filter(|b| !b.1.is_empty())
        .collect();
    if branches.len() == 2 {
        g.push_str(",split=2[bh][bt];");
    } else {
        g.push_str(&format!("[b{}];", branches[0].0));
    }
    for (l, idx, chain, fmt) in &branches {
        let labels: String = (0..idx.len()).map(|k| format!("[{l}{k}]")).collect();
        let pre = chain.as_ref().map(|c| format!("{c},")).unwrap_or_default();
        g.push_str(&format!("[b{l}]{pre}split={}{labels};", idx.len()));
        for (k, i) in idx.iter().enumerate() {
            let o = &outputs[*i];
            g.push_str(&format!("[{l}{k}]scale={}:{}:flags=bicubic,setsar=1,format={fmt}[o{i}];", o.width, o.height));
        }
    }
    g.pop();
    g
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::encoders::VideoEncoder;

    fn md_side_data() -> Vec<Value> {
        vec![
            json!({"side_data_type": "H.26[45] User Data Unregistered SEI message"}),
            json!({"side_data_type": "Mastering display metadata", "red_x": "34000/50000", "red_y": "16000/50000",
                   "green_x": "13250/50000", "green_y": "34500/50000", "blue_x": "7500/50000", "blue_y": "3000/50000",
                   "white_point_x": "15635/50000", "white_point_y": "16450/50000", "min_luminance": "1/10000",
                   "max_luminance": "10000000/10000"}),
            json!({"side_data_type": "Content light level metadata", "max_content": 1000, "max_average": 400}),
        ]
    }

    #[test]
    fn side_data_becomes_x265_metadata() {
        let (md, cll) = from_side_data(&md_side_data());
        assert_eq!(md.unwrap().x265(), "G(13250,34500)B(7500,3000)R(34000,16000)WP(15635,16450)L(10000000,1)");
        assert_eq!(cll, Some(ContentLight { max_cll: 1000, max_fall: 400 }));
        assert_eq!(from_side_data(&[]), (None, None));
    }

    #[test]
    fn hdr_rung_names() {
        let r = ladder::by_name("hdr_hevc_720p").unwrap();
        assert_eq!((r.codec, r.width, r.height, r.video_cap_kbps), (VideoCodec::Hevc, 1280, 720, 2400));
        assert_eq!(ladder::by_name("hdr_av1_1080p").unwrap().video_cap_kbps, 3500);
        assert_eq!(ladder::split_name("hdr_av1_360p"), (VideoCodec::Av1, "360p"));
        assert_eq!(ladder::codec_of("hdr_hevc_360p"), VideoCodec::Hevc);
        assert!(ladder::by_name("hdr_hevc_240p").is_none() && ladder::by_name("hdr_vp9_720p").is_none());
        assert_eq!(ladder::rung_name(VideoCodec::Hevc, "480p"), "hdr_hevc_480p");
        assert_eq!(VideoCodec::parse("hevc"), None, "HEVC is not a selectable SDR family");
    }

    #[test]
    fn spec_gains_twins_only_for_hdr_sources() {
        let probe = |trc: &str| {
            let v = json!({"index": 0, "codec_type": "video", "codec_name": "hevc", "width": 1920, "height": 1080, "pix_fmt": "yuv420p10le",
                           "r_frame_rate": "25/1", "avg_frame_rate": "25/1", "color_transfer": trc});
            crate::probe::analyze(&json!({"streams": [v], "format": {"format_name": "mov", "duration": "10"}}).to_string()).unwrap()
        };
        let spec = json!({"rungs": ["240p", "av1_240p", "360p", "av1_360p", "720p"], "codecs": ["h264", "av1"]});
        let out = with_hdr(&spec, &probe("smpte2084")).unwrap();
        assert_eq!(out["rungs"], json!(["240p", "av1_240p", "360p", "av1_360p", "hdr_hevc_360p", "hdr_av1_360p", "720p", "hdr_hevc_720p"]));
        assert_eq!(out["hdr"], json!({"transfer": "pq", "rungs": ["hdr_hevc_360p", "hdr_av1_360p", "hdr_hevc_720p"], "tone_map": "hable"}));
        assert_eq!(out["codecs"], spec["codecs"]);
        assert!(with_hdr(&spec, &probe("bt709")).is_none(), "SDR sources never get HDR rungs");
        assert!(with_hdr(&json!({"rungs": ["240p"]}), &probe("arib-std-b67")).is_none());
    }

    fn out(hdr: Option<HdrSignal>, encoder: VideoEncoder, h: u32) -> VideoOut {
        VideoOut { width: h * 16 / 9, height: h, cap_kbps: 1000, path: "o.mp4".into(), encoder, hdr }
    }

    #[test]
    fn x265_carries_hdr10_metadata() {
        let (md, cll) = from_side_data(&md_side_data());
        let pq = HdrSignal { transfer: Hdr::Pq, mastering_display: md, content_light: cll };
        let a = x265_args(&out(Some(pq), VideoEncoder::X265, 720), &X264Settings::default(), 2000).join(" ");
        assert!(a.contains("-profile:v main10 -crf 25 -maxrate 1000k -bufsize 2000k -forced-idr 1 -tag:v hvc1"), "{a}");
        assert!(a.contains(":transfer=smpte2084:") && a.contains(":hdr10=1:") && a.contains("master-display=G(13250,34500)") && a.ends_with("max-cll=1000,400"), "{a}");
        let hlg = HdrSignal { transfer: Hdr::Hlg, mastering_display: None, content_light: None };
        let a = x265_args(&out(Some(hlg.clone()), VideoEncoder::X265, 720), &X264Settings::default(), 2000).join(" ");
        assert!(a.contains("transfer=arib-std-b67") && !a.contains("hdr10"), "{a}");
        assert_eq!(color_args(Some(&hlg)), ["-color_primaries", "bt2020", "-color_trc", "arib-std-b67", "-colorspace", "bt2020nc"]);
    }

    #[test]
    fn one_decode_two_branches() {
        let pq = HdrSignal { transfer: Hdr::Pq, mastering_display: None, content_light: None };
        let outs = [out(Some(pq.clone()), VideoEncoder::X265, 720), out(None, VideoEncoder::X264, 360), out(Some(pq), VideoEncoder::Aom, 360), out(None, VideoEncoder::X264, 720)];
        let g = split_graph("[0:0]setpts=PTS-STARTPTS,fps=fps=25/1", "smpte2084", &outs);
        assert!(g.starts_with("[0:0]setpts=PTS-STARTPTS,fps=fps=25/1,split=2[bh][bt];[bh]split=2[h0][h1];[h0]scale=1280:720:flags=bicubic,setsar=1,format=yuv420p10le[o0];[h1]scale=640:360"), "{g}");
        assert!(g.contains("[bt]zscale=tin=smpte2084") && g.contains("CONTENT_LIGHT_LEVEL,split=2[t0][t1];[t0]scale=640:360:flags=bicubic,setsar=1,format=yuv420p[o1];"), "{g}");
        assert!(g.ends_with("[t1]scale=1280:720:flags=bicubic,setsar=1,format=yuv420p[o3]"), "{g}");
        let g = split_graph("[0:0]fps=fps=25/1", "arib-std-b67", &outs[..1]);
        assert_eq!(g, "[0:0]fps=fps=25/1[bh];[bh]split=1[h0];[h0]scale=1280:720:flags=bicubic,setsar=1,format=yuv420p10le[o0]");
    }
}
