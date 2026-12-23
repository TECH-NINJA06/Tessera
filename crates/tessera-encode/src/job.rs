//! Production ffmpeg commands for the job graph (Phase 1).

use crate::encoders::VideoEncoder;
use crate::ffmpeg::X264Settings;
use crate::plan::Rational;
use crate::probe::{DEMUXER_WHITELIST, PROTOCOL_WHITELIST};

/// The source as the worker reads it.
#[derive(Debug, Clone)]
pub struct Source {
    pub url: String,
    /// E.g. `-reconnect 1` behind the range proxy.
    pub input_options: Vec<String>,
    /// From the probe (`MediaInfo::demuxer`).
    pub demuxer: String,
    pub video_stream: Option<u32>,
    /// HDR transfer to tone-map from (EC-M04): `smpte2084` (PQ) or `arib-std-b67` (HLG).
    pub hdr_transfer: Option<String>,
}

/// The output frame grid shared by every rung.
#[derive(Debug, Clone, Copy)]
pub struct Grid {
    pub fps: Rational,
    pub gop_frames: u64,
    /// Video track timescale with an integer frame duration.
    pub timescale: u32,
}

#[derive(Debug, Clone)]
pub struct VideoOut {
    pub width: u32,
    pub height: u32,
    pub cap_kbps: u32,
    pub path: String,
    pub encoder: VideoEncoder,
    /// HDR rungs keep the source's transfer at 10 bits; `None` is SDR (tone-mapped from HDR sources).
    pub hdr: Option<crate::hdr::HdrSignal>,
}

/// AV1 quality targets: CRF on each encoder's own scale, capped by the rung's rate.
const SVT_AV1_CRF: u32 = 35;
const SVT_AV1_PRESET: u32 = 10;
const AOM_CRF: u32 = 34;
const AOM_CPU_USED: u32 = 8;

#[derive(Debug, Clone)]
pub struct AudioOut {
    /// Absolute input stream index.
    pub stream_index: u32,
    pub bitrate_kbps: u32,
    pub channels: u32,
    /// Audio start minus video start, seconds: delayed or trimmed so the two stay
    /// in sync once both timelines start at 0.
    pub offset_s: f64,
    pub path: String,
}

/// A text subtitle stream extracted to WebVTT (EC-M08).
#[derive(Debug, Clone)]
pub struct CaptionOut {
    pub stream_index: u32,
    /// Video start time: subtitles move by the same amount as the video timeline.
    pub offset_s: f64,
    pub path: String,
}

/// Subtitle codecs that convert to WebVTT (bitmap formats do not).
/// `eia_608`: QuickTime `c608` closed-caption tracks, decoded by `cc_dec`.
pub const TEXT_SUBTITLE_CODECS: &[&str] = &["mov_text", "subrip", "srt", "webvtt", "ass", "ssa", "text", "eia_608"];

#[derive(Debug, Clone)]
pub struct Thumbs {
    pub poster_path: String,
    pub poster_frame: u64,
    pub poster_width: u32,
    pub poster_height: u32,
    /// `sprite_%03d.jpg`
    pub sprite_pattern: String,
    pub interval_s: u32,
    pub thumb_width: u32,
    pub thumb_height: u32,
    pub columns: u32,
    pub rows: u32,
}

fn s(v: &str) -> String {
    v.to_string()
}

pub(crate) fn input_args(src: &Source, seek: Vec<String>) -> Vec<String> {
    let mut a = vec![
        s("-hide_banner"),
        s("-v"),
        s("error"),
        s("-nostdin"),
        s("-y"),
        s("-protocol_whitelist"),
        s(PROTOCOL_WHITELIST),
        s("-format_whitelist"),
        s(DEMUXER_WHITELIST),
    ];
    a.extend(src.input_options.iter().cloned());
    if !src.demuxer.is_empty() {
        a.extend([s("-f"), src.demuxer.clone()]);
    }
    a.extend(seek);
    a.extend([s("-i"), src.url.clone()]);
    a
}

/// x264 + fragmented-MP4 arguments for one video output fed by `[label]`; `crf_offset` moves the
/// encoder's CRF (per-title ladders; 0 is the default ladder).
fn video_output(
    label: &str,
    o: &VideoOut,
    grid: &Grid,
    start_frame: u64,
    frames: Option<u64>,
    x: &X264Settings,
    crf_offset: f32,
) -> Vec<String> {
    let av1_crf = |base: u32| (base as f32 + crf_offset).round().clamp(1.0, 63.0).to_string();
    let buf = (o.cap_kbps as f32 * x.bufsize_factor).round() as u32;
    let off = start_frame % grid.gop_frames;
    let gop = grid.gop_frames.to_string();
    let mut a = vec![s("-map"), format!("[{label}]")];
    if let Some(n) = frames {
        a.extend([s("-frames:v"), n.to_string()]);
    }
    a.extend([
        s("-an"),
        s("-sn"),
        s("-dn"),
        s("-map_metadata"),
        s("-1"),
        s("-map_chapters"),
        s("-1"),
        s("-c:v"),
        s(o.encoder.ffmpeg_name()),
    ]);
    match o.encoder {
        VideoEncoder::X264 => a.extend([
            s("-preset"),
            x.preset.clone(),
            s("-profile:v"),
            s("high"),
            s("-crf"),
            format!("{}", x.crf + crf_offset),
            s("-maxrate"),
            format!("{}k", o.cap_kbps),
            s("-bufsize"),
            format!("{buf}k"),
            s("-sc_threshold"),
            s("0"),
            s("-x264-params"),
            format!("open-gop=0:vbv-init={}", x.vbv_init),
        ]),
        VideoEncoder::X265 => a.extend(crate::hdr::x265_args(o, x, buf)),
        // Closed GOPs (`irefresh-type=2`: key frames), capped CRF (`mbr`).
        VideoEncoder::SvtAv1 => a.extend([
            s("-preset"),
            SVT_AV1_PRESET.to_string(),
            s("-crf"),
            av1_crf(SVT_AV1_CRF),
            s("-svtav1-params"),
            format!("irefresh-type=2:scd=0:mbr={}", o.cap_kbps),
        ]),
        // Real-time mode: about 10x faster than `good` at a modest efficiency cost;
        // constrained quality (CRF with `-b:v` as the cap). Key frames are closed.
        VideoEncoder::Aom => a.extend([
            s("-usage"),
            s("realtime"),
            s("-cpu-used"),
            AOM_CPU_USED.to_string(),
            s("-row-mt"),
            s("1"),
            s("-tiles"),
            s(if o.width >= 1280 { "2x2" } else { "2x1" }),
            s("-crf"),
            av1_crf(AOM_CRF),
            s("-b:v"),
            format!("{}k", o.cap_kbps),
            s("-maxrate"),
            format!("{}k", o.cap_kbps),
            s("-bufsize"),
            format!("{buf}k"),
        ]),
    }
    // AV1 encoders hand over the sequence header with the first packet: the init
    // segment waits for it (`delay_moov`), or `av1C` would be empty.
    let movflags = if o.encoder.codec() == crate::ladder::VideoCodec::Av1 {
        "+frag_keyframe+empty_moov+delay_moov+default_base_moof+skip_trailer"
    } else {
        "+frag_keyframe+empty_moov+default_base_moof+skip_trailer+negative_cts_offsets"
    };
    a.extend([
        s("-g"),
        gop.clone(),
        s("-keyint_min"),
        gop,
        s("-force_key_frames"),
        format!("expr:eq(mod(n+{off},{}),0)", grid.gop_frames),
    ]);
    a.extend(crate::hdr::color_args(o.hdr.as_ref()));
    a.extend([
        s("-f"),
        s("mp4"),
        s("-movflags"),
        s(movflags),
        s("-video_track_timescale"),
        grid.timescale.to_string(),
        s("-fflags"),
        s("+bitexact"),
        o.path.clone(),
    ]);
    a
}

fn audio_output(o: &AudioOut) -> Vec<String> {
    let mut chain = String::from("asetpts=PTS-STARTPTS");
    if o.offset_s > 0.001 {
        chain.push_str(&format!(",adelay=delays={}:all=1", (o.offset_s * 1000.0).round() as u64));
    } else if o.offset_s < -0.001 {
        chain.push_str(&format!(",atrim=start={:.6},asetpts=PTS-STARTPTS", -o.offset_s));
    }
    chain.push_str(",aresample=async=1:first_pts=0");
    vec![
        s("-map"),
        format!("0:{}", o.stream_index),
        s("-vn"),
        s("-sn"),
        s("-dn"),
        s("-map_metadata"),
        s("-1"),
        s("-map_chapters"),
        s("-1"),
        s("-af"),
        chain,
        s("-c:a"),
        s("aac"),
        s("-b:a"),
        format!("{}k", o.bitrate_kbps),
        s("-ac"),
        o.channels.clamp(1, 2).to_string(),
        s("-ar"),
        s("48000"),
        s("-f"),
        s("mp4"),
        s("-movflags"),
        s("+empty_moov+default_base_moof+skip_trailer"),
        s("-frag_duration"),
        s("4000000"),
        s("-fflags"),
        s("+bitexact"),
        o.path.clone(),
    ]
}

fn scale(w: u32, h: u32) -> String {
    format!("scale={w}:{h}:flags=bicubic,setsar=1,format=yuv420p")
}

fn fps_filter(fps: Rational) -> String {
    format!("fps=fps={}/{}", fps.num, fps.den)
}

/// The decode chain shared by every output: CFR timeline, then HDR to SDR
/// (BT.2020 PQ/HLG -> linear -> Hable tone curve -> BT.709) when needed.
pub(crate) fn decode_chain(src: &Source, fps: Rational) -> String {
    let mut c = format!("setpts=PTS-STARTPTS,{}", fps_filter(fps));
    if let Some(tin) = &src.hdr_transfer {
        c.push_str(&format!(",{}", crate::hdr::tone_map(tin)));
    }
    c
}

fn caption_output(c: &CaptionOut) -> Vec<String> {
    let mut a = vec![s("-map"), format!("0:{}", c.stream_index), s("-vn"), s("-an"), s("-dn")];
    if c.offset_s.abs() > 0.001 {
        a.extend([s("-output_ts_offset"), format!("{:.6}", -c.offset_s)]);
    }
    a.extend([s("-c:s"), s("webvtt"), s("-f"), s("webvtt"), c.path.clone()]);
    a
}

/// The audio track `stream_index` as 16 kHz mono PCM, the input speech recognition
/// expects (see [`crate::asr`]), on the video's timeline.
pub fn asr_audio_args(src: &Source, stream_index: u32, offset_s: f64, path: &str) -> Vec<String> {
    let mut a = input_args(src, vec![]);
    let mut chain = String::from("asetpts=PTS-STARTPTS");
    if offset_s > 0.001 {
        chain.push_str(&format!(",adelay=delays={}:all=1", (offset_s * 1000.0).round() as u64));
    }
    a.extend(
        ["-map", &format!("0:{stream_index}"), "-vn", "-sn", "-dn", "-af", &chain, "-ac", "1", "-ar", "16000", "-c:a", "pcm_s16le", "-f", "wav", path]
            .map(String::from),
    );
    a
}

/// Escape a filter option value twice: for the option parser (`\ ' :`), then for
/// the filtergraph parser (`\ ' [ ] , ;`).
fn filter_escape(v: &str) -> String {
    let esc = |v: &str, special: &str| {
        let mut o = String::with_capacity(v.len() + 8);
        for c in v.chars() {
            if special.contains(c) {
                o.push('\\');
            }
            o.push(c);
        }
        o
    };
    esc(&esc(v, "\\':"), "\\'[],;")
}

/// EC-M08: CEA-608/708 captions carried inside the video stream (H.264/HEVC SEI, MPEG-2 user data) are frame side
/// data, not a stream `-map` can select.
pub fn closed_caption_args(src: &Source, path: &str) -> Vec<String> {
    let mut a = vec![s("-hide_banner"), s("-v"), s("error"), s("-nostdin"), s("-y"), s("-f"), s("lavfi"), s("-i")];
    let mut movie = format!("movie=filename={}", filter_escape(&src.url));
    if !src.demuxer.is_empty() {
        movie.push_str(&format!(":format_name={}", src.demuxer));
    }
    if let Some(vi) = src.video_stream {
        movie.push_str(&format!(":stream_index={vi}"));
    }
    // Input options (`-reconnect 1`: the proxy answers open-ended ranges in
    // windows) go to the source's demuxer and protocol as `format_opts`.
    let opts: Vec<String> = src
        .input_options
        .chunks(2)
        .filter_map(|kv| Some(format!("{}={}", kv[0].strip_prefix('-')?, kv.get(1)?)))
        .collect();
    if !opts.is_empty() {
        movie.push_str(&format!(":format_opts={}", filter_escape(&opts.join(":"))));
    }
    movie.push_str("[out0+subcc]");
    a.push(movie);
    a.extend(["-map", "0:1", "-c:s", "webvtt", "-f", "webvtt", path].map(String::from));
    a
}

/// The fast-start pass. `video` is `None` for audio-only sources (EC-M05).
pub fn fast_start_args(
    src: &Source,
    grid: &Grid,
    video: Option<&VideoOut>,
    audio: &[AudioOut],
    captions: &[CaptionOut],
    thumbs: Option<&Thumbs>,
    x: &X264Settings,
) -> Vec<String> {
    let mut a = input_args(src, vec![]);
    if let (Some(v), Some(vi)) = (video, src.video_stream) {
        let branches = if thumbs.is_some() { 3 } else { 1 };
        let mut graph = format!("[0:{vi}]{}", decode_chain(src, grid.fps));
        if branches > 1 {
            graph.push_str(",split=3[fv][fp][fs];");
        } else {
            graph.push_str("[fv];");
        }
        graph.push_str(&format!("[fv]{}[v0]", scale(v.width, v.height)));
        if let Some(t) = thumbs {
            graph.push_str(&format!(
                ";[fp]trim=start_frame={},setpts=PTS-STARTPTS,scale={}:{}:flags=bicubic,setsar=1[poster]",
                t.poster_frame, t.poster_width, t.poster_height
            ));
            graph.push_str(&format!(
                ";[fs]fps=fps=1/{},scale={}:{}:flags=bicubic,setsar=1,tile={}x{}[sprite]",
                t.interval_s, t.thumb_width, t.thumb_height, t.columns, t.rows
            ));
        }
        a.extend([s("-filter_complex"), graph]);
        a.extend(video_output("v0", v, grid, 0, None, x, 0.0));
        if let Some(t) = thumbs {
            a.extend([
                s("-map"),
                s("[poster]"),
                s("-frames:v"),
                s("1"),
                s("-q:v"),
                s("3"),
                s("-f"),
                s("image2"),
                s("-update"),
                s("1"),
                t.poster_path.clone(),
                s("-map"),
                s("[sprite]"),
                s("-q:v"),
                s("5"),
                s("-f"),
                s("image2"),
                s("-start_number"),
                s("1"),
                t.sprite_pattern.clone(),
            ]);
        }
    }
    for o in audio {
        a.extend(audio_output(o));
    }
    for c in captions {
        a.extend(caption_output(c));
    }
    a
}

/// One ladder chunk: frames `[start_frame, start_frame + frames)` of the CFR
/// timeline, including the chunk's warm-up and warm-down frames.
pub fn ladder_chunk_args(
    src: &Source,
    grid: &Grid,
    start_frame: u64,
    frames: u64,
    outputs: &[VideoOut],
    x: &X264Settings,
) -> Vec<String> {
    ladder_chunk_args_tuned(src, grid, start_frame, frames, outputs, x, &[])
}

/// [`ladder_chunk_args`] with a CRF offset per output (missing entries are 0): a per-title plan.
pub fn ladder_chunk_args_tuned(
    src: &Source,
    grid: &Grid,
    start_frame: u64,
    frames: u64,
    outputs: &[VideoOut],
    x: &X264Settings,
    crf_offsets: &[f32],
) -> Vec<String> {
    let seek = crate::ffmpeg::seek_args(start_frame, grid.fps);
    let mut a = input_args(src, seek);
    let vi = src.video_stream.unwrap_or(0);
    let n = outputs.len();
    let mut graph = format!("[0:{vi}]{}", decode_chain(src, grid.fps));
    if let (true, Some(tin)) = (outputs.iter().any(|o| o.hdr.is_some()), &src.hdr_transfer) {
        let head = format!("[0:{vi}]setpts=PTS-STARTPTS,{}", fps_filter(grid.fps));
        graph = crate::hdr::split_graph(&head, tin, outputs);
    } else {
        if n == 1 {
            graph.push_str("[s0];");
        } else {
            let labels: String = (0..n).map(|i| format!("[s{i}]")).collect();
            graph.push_str(&format!(",split={n}{labels};"));
        }
        for (i, o) in outputs.iter().enumerate() {
            graph.push_str(&format!("[s{i}]{}[o{i}];", scale(o.width, o.height)));
        }
        graph.pop();
    }
    a.extend([s("-filter_complex"), graph]);
    for (i, o) in outputs.iter().enumerate() {
        let off = crf_offsets.get(i).copied().unwrap_or(0.0);
        a.extend(video_output(&format!("o{i}"), o, grid, start_frame, Some(frames), x, off));
    }
    a
}

/// Output frame rate: the nominal rate unless the source is VFR or implausibly
/// fast, then the average; capped at 60 fps (rungs never exceed the source rate).
pub fn output_frame_rate(nominal: &str, average: &str, vfr: bool) -> Rational {
    let nominal = Rational::parse(nominal);
    let average = Rational::parse(average);
    let pick = match (nominal, average) {
        (Some(n), _) if !vfr && n.as_f64() <= 120.0 => n,
        (_, Some(a)) => snap(a.as_f64()),
        (Some(n), None) => snap(n.as_f64()),
        (None, None) => Rational { num: 30, den: 1 },
    };
    if pick.as_f64() > 60.5 {
        Rational { num: 60, den: 1 }
    } else {
        pick
    }
}

/// Snap a measured rate to the nearest common rate.
fn snap(f: f64) -> Rational {
    const COMMON: &[(u64, u64)] = &[
        (24000, 1001), (24, 1), (25, 1), (30000, 1001), (30, 1), (48, 1), (50, 1), (60000, 1001), (60, 1),
    ];
    let mut best = Rational { num: 30, den: 1 };
    let mut err = f64::MAX;
    for &(num, den) in COMMON {
        let e = (num as f64 / den as f64 - f).abs();
        if e < err {
            err = e;
            best = Rational { num, den };
        }
    }
    if err > 1.0 && f > 1.0 {
        Rational { num: f.round() as u64, den: 1 }
    } else {
        best
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn src() -> Source {
        Source {
            url: "http://127.0.0.1:1/src".into(),
            input_options: vec!["-reconnect".into(), "1".into()],
            demuxer: "mov".into(),
            video_stream: Some(0),
            hdr_transfer: None,
        }
    }

    fn grid() -> Grid {
        Grid { fps: Rational { num: 25, den: 1 }, gop_frames: 50, timescale: 90_000 }
    }

    #[test]
    fn frame_rates() {
        assert_eq!(output_frame_rate("30000/1001", "30000/1001", false), Rational { num: 30000, den: 1001 });
        assert_eq!(output_frame_rate("90000/1", "2997/100", true), Rational { num: 30000, den: 1001 });
        assert_eq!(output_frame_rate("120/1", "120/1", false), Rational { num: 60, den: 1 });
        assert_eq!(output_frame_rate("", "", false), Rational { num: 30, den: 1 });
    }

    #[test]
    fn input_is_locked_down() {
        let a = ladder_chunk_args(&src(), &grid(), 1463, 1587, &[VideoOut { width: 1280, height: 720, cap_kbps: 3000, path: "o.mp4".into(), encoder: VideoEncoder::X264, hdr: None }], &X264Settings::default());
        let i = a.iter().position(|x| x == "-i").unwrap();
        let before = &a[..i];
        assert!(before.windows(2).any(|w| w == ["-protocol_whitelist", PROTOCOL_WHITELIST]));
        assert!(before.windows(2).any(|w| w == ["-f", "mov"]));
        assert!(before.windows(2).any(|w| w[0] == "-ss"));
        assert!(a.iter().any(|x| x == "expr:eq(mod(n+13,50),0)"), "{a:?}");
        assert!(a.iter().any(|x| x.contains("negative_cts_offsets")));
        let hdr = Source { hdr_transfer: Some("smpte2084".into()), ..src() };
        let a = ladder_chunk_args(&hdr, &grid(), 0, 100, &[VideoOut { width: 640, height: 360, cap_kbps: 800, path: "o.mp4".into(), encoder: VideoEncoder::X264, hdr: None }], &X264Settings::default());
        let g = &a[a.iter().position(|x| x == "-filter_complex").unwrap() + 1];
        assert!(g.contains("zscale=tin=smpte2084") && g.contains("tonemap=tonemap=hable"), "{g}");
    }

    #[test]
    fn caption_and_asr_inputs() {
        let a = closed_caption_args(&src(), "cc.vtt");
        assert!(a.contains(&r"movie=filename=http\\://127.0.0.1\\:1/src:format_name=mov:stream_index=0:format_opts=reconnect=1[out0+subcc]".to_string()), "{a:?}");
        let a = asr_audio_args(&src(), 2, 0.5, "a.wav");
        assert!(a.join(" ").ends_with("-map 0:2 -vn -sn -dn -af asetpts=PTS-STARTPTS,adelay=delays=500:all=1 -ac 1 -ar 16000 -c:a pcm_s16le -f wav a.wav"), "{a:?}");
    }

    #[test]
    fn av1_outputs() {
        let out = |encoder| VideoOut { width: 1280, height: 720, cap_kbps: 1800, path: "o.mp4".into(), encoder, hdr: None };
        let a = ladder_chunk_args(&src(), &grid(), 50, 100, &[out(VideoEncoder::X264), out(VideoEncoder::Aom)], &X264Settings::default());
        let j = a.join(" ");
        assert!(j.contains("-c:v libaom-av1 -usage realtime -cpu-used 8 -row-mt 1 -tiles 2x2 -crf 34 -b:v 1800k"), "{j}");
        assert_eq!(a.iter().filter(|x| x.contains("delay_moov")).count(), 1, "AV1 only");
        assert_eq!(a.iter().filter(|x| *x == "expr:eq(mod(n+0,50),0)").count(), 2, "one GOP grid for both");
        let a = ladder_chunk_args(&src(), &grid(), 0, 100, &[out(VideoEncoder::SvtAv1)], &X264Settings::default());
        assert!(a.join(" ").contains("-c:v libsvtav1 -preset 10 -crf 35 -svtav1-params irefresh-type=2:scd=0:mbr=1800"), "{a:?}");
        // Per-title CRF offsets: none reproduces the default ladder exactly.
        let outs = [out(VideoEncoder::X264), out(VideoEncoder::Aom)];
        let x = X264Settings::default();
        assert_eq!(ladder_chunk_args_tuned(&src(), &grid(), 0, 100, &outs, &x, &[0.0, 0.0]), ladder_chunk_args(&src(), &grid(), 0, 100, &outs, &x));
        let j = ladder_chunk_args_tuned(&src(), &grid(), 0, 100, &outs, &x, &[2.5, 3.0]).join(" ");
        assert!(j.contains("-crf 25.5 -maxrate 1800k") && j.contains("-tiles 2x2 -crf 37 -b:v 1800k"), "{j}");
    }

    #[test]
    fn fast_start_graph() {
        let thumbs = Thumbs {
            poster_path: "poster.jpg".into(), poster_frame: 50, poster_width: 640, poster_height: 360,
            sprite_pattern: "sprite_%03d.jpg".into(), interval_s: 5, thumb_width: 160, thumb_height: 90,
            columns: 10, rows: 10,
        };
        let audio = [AudioOut { stream_index: 1, bitrate_kbps: 128, channels: 2, offset_s: 0.04, path: "a.mp4".into() }];
        let v = VideoOut { width: 640, height: 360, cap_kbps: 800, path: "v.mp4".into(), encoder: VideoEncoder::X264, hdr: None };
        let cc = [CaptionOut { stream_index: 2, offset_s: 0.0, path: "cc.vtt".into() }];
        let a = fast_start_args(&src(), &grid(), Some(&v), &audio, &cc, Some(&thumbs), &X264Settings::default());
        assert!(a.windows(2).any(|w| w == ["-map", "0:2"]) && a.iter().any(|x| x == "webvtt"));
        let g = &a[a.iter().position(|x| x == "-filter_complex").unwrap() + 1];
        assert!(g.starts_with("[0:0]setpts=PTS-STARTPTS,fps=fps=25/1,split=3[fv][fp][fs];"), "{g}");
        assert!(g.contains("tile=10x10[sprite]"));
        assert!(a.iter().any(|x| x.contains("adelay=delays=40:all=1")));
        // Audio-only.
        let a = fast_start_args(&Source { video_stream: None, ..src() }, &grid(), None, &audio, &[], None, &X264Settings::default());
        assert!(!a.iter().any(|x| x == "-filter_complex"));
    }
}
