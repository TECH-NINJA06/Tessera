//! HDR ladders with the real ffmpeg (Phase 4): probe, HDR10/HLG rungs, tone-mapped SDR rungs.

use std::path::Path;
use std::process::Command;
use std::time::{Duration, Instant};

use tessera_encode::encoders::{self, VideoEncoder};
use tessera_encode::ffmpeg::X264Settings;
use tessera_encode::hdr::{self, HdrSignal};
use tessera_encode::job::{Grid, Source, VideoOut, ladder_chunk_args};
use tessera_encode::ladder::VideoCodec;
use tessera_encode::plan::Rational;
use tessera_encode::probe::{Hdr, MediaInfo, ProbeCommand, analyze, run_ffprobe};
use tessera_encode::run::run_ffmpeg;

pub const MASTER_DISPLAY: &str = "G(13250,34500)B(7500,3000)R(34000,16000)WP(15635,16450)L(10000000,1)";

/// A 640x360 HEVC Main10 source: test pattern on top (diffuse white 203 nits), a 0-1000 nit PQ (or full HLG) luma
/// ramp below. PQ carries HDR10 metadata in SEI only, as cameras and grading tools write it.
fn make_source(path: &Path, hlg: bool, seconds: u32) -> bool {
    let (trc, top, ramp) = if hlg { ("arib-std-b67", "arib-std-b67", 876) } else { ("smpte2084", "smpte2084", 658) };
    let mut params = format!("log-level=error:repeat-headers=1:colorprim=bt2020:transfer={trc}:colormatrix=bt2020nc");
    if !hlg {
        params.push_str(&format!(":hdr10=1:master-display={MASTER_DISPLAY}:max-cll=1000,400"));
    }
    let graph = format!(
        "[0]zscale=tin=bt709:min=bt709:pin=bt709:rin=tv:t={top}:m=bt2020nc:p=bt2020:r=tv:npl=203,format=yuv420p10le[top];\
         [1]format=yuv420p10le,geq=lum='64+X/W*{ramp}':cb=512:cr=512[bot];[top][bot]vstack[v]"
    );
    Command::new("ffmpeg")
        .args(["-hide_banner", "-v", "error", "-y", "-f", "lavfi", "-i", &format!("testsrc2=s=640x180:r=25:d={seconds}"),
               "-f", "lavfi", "-i", &format!("color=c=black:s=640x180:r=25:d={seconds}"), "-filter_complex", &graph,
               "-map", "[v]", "-c:v", "libx265", "-preset", "ultrafast", "-pix_fmt", "yuv420p10le", "-x265-params", &params,
               "-color_primaries", "bt2020", "-color_trc", trc, "-colorspace", "bt2020nc", "-tag:v", "hvc1"])
        .arg(path)
        .status()
        .is_ok_and(|s| s.success())
}

/// `k=v,k=v` for the named stream fields, in the order asked.
fn entries(file: &Path, entries: &str) -> String {
    let out = Command::new("ffprobe").args(["-v", "error", "-select_streams", "v:0", "-show_entries", &format!("stream={entries}"), "-of", "default=nw=1"]).arg(file).output().unwrap();
    let text = String::from_utf8_lossy(&out.stdout).into_owned();
    entries
        .split(',')
        .map(|k| text.lines().find(|l| l.split('=').next() == Some(k)).unwrap_or(k).to_string())
        .collect::<Vec<_>>()
        .join(",")
}

fn first_frame_side_data(file: &Path) -> String {
    let out = Command::new("ffprobe")
        .args(["-v", "error", "-select_streams", "v:0", "-read_intervals", "%+#1", "-show_frames", "-show_entries", "frame_side_data"])
        .arg(file)
        .output()
        .unwrap();
    String::from_utf8_lossy(&out.stdout).into_owned()
}

/// Luma of row 270 (the ramp) of the first frame, as 8-bit gray.
fn ramp_row(file: &Path) -> Vec<u8> {
    let out = Command::new("ffmpeg")
        .args(["-v", "error", "-i"])
        .arg(file)
        .args(["-vf", "crop=640:2:0:270,format=gray", "-frames:v", "1", "-f", "rawvideo", "-"])
        .output()
        .unwrap();
    out.stdout[..640].to_vec()
}

fn has_box(file: &Path, kind: &[u8; 4]) -> bool {
    std::fs::read(file).unwrap().windows(4).any(|w| w == kind)
}

async fn probe(file: &Path) -> MediaInfo {
    let cmd = ProbeCommand::default();
    let json = run_ffprobe(&cmd, file.to_str().unwrap()).await.unwrap().unwrap();
    let mut info = analyze(&json).unwrap();
    let side = hdr::first_frame_side_data(&cmd, file.to_str().unwrap(), &info.demuxer).await;
    hdr::merge_frame_side_data(&mut info, &side);
    info
}

fn out(dir: &Path, name: &str, encoder: VideoEncoder, w: u32, h: u32, cap: u32, hdr: Option<HdrSignal>) -> VideoOut {
    VideoOut { width: w, height: h, cap_kbps: cap, path: dir.join(format!("{name}.mp4")).to_string_lossy().into_owned(), encoder, hdr }
}

#[tokio::test]
async fn hdr10_and_hlg_ladders_with_sdr_fallback() {
    let enc = encoders::detect("ffmpeg").await;
    let dir = tempfile::tempdir().unwrap();
    let pq_src = dir.path().join("pq.mp4");
    let hlg_src = dir.path().join("hlg.mp4");
    if !enc.x265 || !make_source(&pq_src, false, 4) || !make_source(&hlg_src, true, 4) {
        eprintln!("SKIPPED: ffmpeg with libx265 not available");
        return;
    }

    // Probe: PQ with its HDR10 metadata (SEI only, found on the first frame); HLG with none.
    let pq = probe(&pq_src).await;
    let v = pq.video.as_ref().unwrap();
    assert_eq!((v.hdr, v.bit_depth), (Some(Hdr::Pq), 10));
    let m = v.hdr_metadata.clone().unwrap();
    assert_eq!((m.primaries.as_deref(), m.matrix.as_deref()), (Some("bt2020"), Some("bt2020nc")));
    assert_eq!(m.mastering_display.unwrap().x265(), MASTER_DISPLAY);
    assert_eq!(m.content_light.map(|c| (c.max_cll, c.max_fall)), Some((1000, 400)));
    let hlg = probe(&hlg_src).await;
    let hv = hlg.video.as_ref().unwrap();
    assert_eq!(hv.hdr, Some(Hdr::Hlg));
    assert!(hv.hdr_metadata.as_ref().unwrap().mastering_display.is_none());

    let grid = Grid { fps: Rational { num: 25, den: 1 }, gop_frames: 50, timescale: 12_800 };
    let x = X264Settings { preset: "faster".into(), ..Default::default() };
    let av1 = enc.for_codec(VideoCodec::Av1);
    let mut timings = vec![];
    for (label, file, info) in [("pq", &pq_src, &pq), ("hlg", &hlg_src, &hlg)] {
        let sig = hdr::signal(info).unwrap();
        let src = Source { url: file.to_string_lossy().into(), input_options: vec![], demuxer: info.demuxer.clone(), video_stream: Some(0), hdr_transfer: Some(sig.trc().into()) };
        let d = dir.path().join(label);
        std::fs::create_dir_all(&d).unwrap();
        let mut outs = vec![
            out(&d, "hdr_hevc_360p", VideoEncoder::X265, 640, 360, 640, Some(sig.clone())),
            out(&d, "360p", VideoEncoder::X264, 640, 360, 800, None),
        ];
        if let Some(a) = av1 {
            outs.push(out(&d, "hdr_av1_360p", a, 640, 360, 560, Some(sig.clone())));
        }
        let args = ladder_chunk_args(&src, &grid, 0, 100, &outs, &x);
        let started = Instant::now();
        run_ffmpeg("ffmpeg", &args, &d, Duration::from_secs(300)).await.unwrap();
        timings.push(format!("{label}: {} outputs in {:.2} s", outs.len(), started.elapsed().as_secs_f64()));

        let trc = sig.trc();
        let hevc = Path::new(&outs[0].path);
        assert_eq!(entries(hevc, "codec_name,codec_tag_string,profile,pix_fmt,color_transfer,color_primaries,color_space"),
                   format!("codec_name=hevc,codec_tag_string=hvc1,profile=Main 10,pix_fmt=yuv420p10le,color_transfer={trc},color_primaries=bt2020,color_space=bt2020nc"));
        assert!(has_box(hevc, b"colr"));
        let sdr = Path::new(&outs[1].path);
        assert_eq!(entries(sdr, "codec_name,pix_fmt,color_transfer,color_primaries,color_space"), "codec_name=h264,pix_fmt=yuv420p,color_transfer=bt709,color_primaries=bt709,color_space=bt709");
        // SDR rungs never claim a mastering display, in the container or in SEI.
        assert!(!has_box(sdr, b"mdcv") && !has_box(sdr, b"clli") && !first_frame_side_data(sdr).contains("Mastering display"));
        if let Some(a) = outs.get(2) {
            let p = Path::new(&a.path);
            assert_eq!(entries(p, "codec_name,pix_fmt,color_transfer,color_primaries"), format!("codec_name=av1,pix_fmt=yuv420p10le,color_transfer={trc},color_primaries=bt2020"));
        }
        if label == "pq" {
            // HDR10 static metadata passes through: SEI in the HEVC stream, `mdcv`/`clli` in both HDR rungs.
            let side = first_frame_side_data(hevc);
            assert!(side.contains("max_luminance=10000000/10000") && side.contains("max_content=1000"), "{side}");
            assert!(has_box(hevc, b"mdcv") && has_box(hevc, b"clli"));
            if let Some(a) = outs.get(2) {
                assert!(has_box(Path::new(&a.path), b"mdcv"));
            }
        } else {
            assert!(!has_box(hevc, b"mdcv"), "HLG has no static metadata");
        }

        // Tone-mapped SDR: the ramp rises all the way and keeps highlight detail (not clipped, not washed out).
        let row = ramp_row(sdr);
        let at = |c: usize| row[c] as i32;
        let cols = [64, 192, 320, 448, 576, 639];
        assert!(cols.windows(2).all(|w| at(w[1]) > at(w[0]) + 5), "{label}: ramp not monotonic: {:?}", cols.map(at));
        let top: std::collections::BTreeSet<u8> = row[448..].iter().copied().collect();
        assert!(top.len() >= 40, "{label}: highlights clipped to {} levels", top.len());
        assert!(at(639) >= 220 && at(64) <= 40, "{label}: range {:?}", cols.map(at));
        eprintln!("{label} SDR ramp {:?}, {} highlight levels", cols.map(at), top.len());
    }
    eprintln!("encode timings (4 s 640x360 source, 100 frames): {}", timings.join("; "));
}
