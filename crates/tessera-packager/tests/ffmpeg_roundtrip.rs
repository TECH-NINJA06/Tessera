//! Cut real ffmpeg output: two chunks with warm-up and warm-down, stitched back,
//! must decode to exactly the source frame count with continuous timestamps.
//! Skipped when ffmpeg is not installed.

use std::path::Path;
use std::process::Command;

use bytes::Bytes;
use tessera_packager::mp4::{Fmp4, TrackKind};
use tessera_packager::segment::{Keep, cut_audio, cut_video, video_timescale};

const FPS: u64 = 25;
const GOP: u64 = 50; // 2 s
const SEG: u64 = 100; // 4 s
const CHUNK: u64 = 200; // 8 s (two segments) to keep the test quick

fn ffmpeg(args: &[&str]) -> bool {
    Command::new("ffmpeg")
        .args(["-hide_banner", "-v", "error", "-y"])
        .args(args)
        .status()
        .is_ok_and(|s| s.success())
}

/// Encode frames [start, start+count) of the 12 s source into fragmented MP4.
fn encode(src: &Path, out: &Path, start: u64, count: u64, ts: u32) -> bool {
    let ss = if start == 0 { String::new() } else { format!("{:.6}", (start as f64 - 0.5) / FPS as f64) };
    let mut args: Vec<String> = vec![];
    if !ss.is_empty() {
        args.extend(["-ss".into(), ss]);
    }
    let off = start % GOP;
    args.extend([
        "-i".into(), src.to_str().unwrap().into(),
        "-vf".into(), "setpts=PTS-STARTPTS".into(),
        "-frames:v".into(), count.to_string(),
        "-an".into(), "-c:v".into(), "libx264".into(), "-preset".into(), "veryfast".into(),
        "-g".into(), GOP.to_string(), "-keyint_min".into(), GOP.to_string(), "-sc_threshold".into(), "0".into(),
        "-force_key_frames".into(), format!("expr:eq(mod(n+{off},{GOP}),0)"),
        "-x264-params".into(), "open-gop=0".into(),
        "-f".into(), "mp4".into(),
        "-movflags".into(), "+frag_keyframe+empty_moov+default_base_moof+skip_trailer+negative_cts_offsets".into(),
        "-video_track_timescale".into(), ts.to_string(),
        "-fflags".into(), "+bitexact".into(),
        out.to_str().unwrap().into(),
    ]);
    let refs: Vec<&str> = args.iter().map(String::as_str).collect();
    ffmpeg(&refs)
}

#[test]
fn chunks_with_warm_frames_stitch_exactly() {
    let dir = tempfile::tempdir().unwrap();
    let src = dir.path().join("src.mp4");
    // 12 s, 300 frames, intra-only so seeks are exact.
    if !ffmpeg(&["-f", "lavfi", "-i", "testsrc2=size=320x180:rate=25:duration=12",
                 "-c:v", "libx264", "-preset", "ultrafast", "-g", "1", src.to_str().unwrap()]) {
        eprintln!("SKIPPED: ffmpeg not available");
        return;
    }
    let (ts, fd) = video_timescale(FPS, 1);
    let warmup = 37; // 1.5 s
    let warmdown = 50; // 2 s

    // Chunk 0: frames 0..200 plus 50 warm-down frames.
    let c0 = dir.path().join("c0.mp4");
    assert!(encode(&src, &c0, 0, CHUNK + warmdown, ts));
    // Chunk 1: frames 200..300, starting 37 frames early.
    let c1 = dir.path().join("c1.mp4");
    assert!(encode(&src, &c1, CHUNK - warmup, warmup + 100, ts));

    let f0 = Fmp4::parse(Bytes::from(std::fs::read(&c0).unwrap())).unwrap();
    let f1 = Fmp4::parse(Bytes::from(std::fs::read(&c1).unwrap())).unwrap();
    assert_eq!(f0.track.kind, TrackKind::Video);
    assert_eq!((f0.track.width, f0.track.height, f0.track.timescale), (320, 180, ts));
    assert!(f0.track.codec.starts_with("avc1.64"), "{}", f0.track.codec);
    // Same settings, same SPS/PPS: the init segments are interchangeable.
    assert_eq!(f0.init, f1.init, "init segments differ between chunks");
    // Chunk 1: the warm-up is its own (partial) GOP.
    assert_eq!(f1.fragments[0].samples as u64, warmup);

    let s0 = cut_video(&f0, 0, Keep::Frames(CHUNK), 0, SEG, fd).unwrap();
    let s1 = cut_video(&f1, warmup, Keep::ToEnd, CHUNK, SEG, fd).unwrap();
    assert_eq!(s0.kept_frames, 200);
    assert_eq!(s1.kept_frames, 100);
    let numbers: Vec<u32> = s0.segments.iter().chain(&s1.segments).map(|s| s.number).collect();
    assert_eq!(numbers, [1, 2, 3]);
    assert_eq!(s1.segments[0].start, 200 * fd);

    // A misplaced cut is refused rather than producing a broken stream.
    assert!(cut_video(&f1, warmup - 1, Keep::ToEnd, CHUNK, SEG, fd).is_err());
    assert!(cut_video(&f0, 0, Keep::Frames(CHUNK), 1, SEG, fd).is_err());

    // Stitch init + segments and decode: every frame, in order, once.
    let mut stitched = f0.init.to_vec();
    for s in s0.segments.iter().chain(&s1.segments) {
        stitched.extend(&s.bytes);
    }
    let out = dir.path().join("stitched.mp4");
    std::fs::write(&out, &stitched).unwrap();
    let probe = Command::new("ffprobe")
        .args(["-v", "error", "-select_streams", "v:0", "-count_frames", "-show_entries",
               "stream=nb_read_frames", "-of", "csv=p=0", out.to_str().unwrap()])
        .output()
        .unwrap();
    assert_eq!(String::from_utf8_lossy(&probe.stdout).trim(), "300");
    let pts = Command::new("ffprobe")
        .args(["-v", "error", "-select_streams", "v:0", "-show_entries", "frame=pts",
               "-of", "csv=p=0", out.to_str().unwrap()])
        .output()
        .unwrap();
    let pts: Vec<u64> = String::from_utf8_lossy(&pts.stdout)
        .lines()
        .filter_map(|l| l.trim().trim_end_matches(',').parse().ok())
        .collect();
    // ffmpeg's demuxer shifts every timestamp by the largest negative composition
    // offset (B-frame delay, here 2 frames); players apply PTS = DTS + CTO directly.
    // What matters: one constant offset, then the exact global frame grid.
    assert_eq!(pts.len(), 300);
    let shift = pts[0];
    assert!(shift % fd == 0 && shift <= 3 * fd, "shift {shift}");
    let want: Vec<u64> = (0..300).map(|i| shift + i * fd).collect();
    assert_eq!(pts, want, "presentation timestamps must be the global frame grid");
}

#[test]
fn audio_fragments_become_segments() {
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("a.mp4");
    if !ffmpeg(&["-f", "lavfi", "-i", "sine=frequency=440:duration=10", "-c:a", "aac", "-b:a", "128k",
                 "-ac", "2", "-ar", "48000", "-f", "mp4", "-movflags",
                 "+empty_moov+default_base_moof+skip_trailer", "-frag_duration", "4000000",
                 "-fflags", "+bitexact", out.to_str().unwrap()]) {
        eprintln!("SKIPPED: ffmpeg not available");
        return;
    }
    let f = Fmp4::parse(Bytes::from(std::fs::read(&out).unwrap())).unwrap();
    assert_eq!(f.track.kind, TrackKind::Audio);
    assert_eq!((f.track.codec.as_str(), f.track.channels, f.track.sample_rate), ("mp4a.40.2", 2, 48_000));
    let segs = cut_audio(&f).unwrap();
    assert!(segs.len() >= 3, "{} segments", segs.len());
    for w in segs.windows(2) {
        assert_eq!(w[0].start + w[0].duration, w[1].start, "audio segments are contiguous");
    }
    let total: u64 = segs.iter().map(|s| s.duration).sum();
    assert!((total as f64 / 48_000.0 - 10.0).abs() < 0.1);
}
