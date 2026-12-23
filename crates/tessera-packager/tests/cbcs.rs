//! CENC cbcs round trips: segments encrypted here decrypt to the clear encode, in Rust and in ffmpeg's mov demuxer
//! (`-decryption_key`, which implements cbcs).

use std::path::Path;
use std::process::Command;

use bytes::Bytes;
use tessera_packager::cenc::{self, ContentKey, TrackEncryptor};
use tessera_packager::mp4::{Fmp4, TrackKind, children};

const KEY: ContentKey = ContentKey {
    kid: [0x0d, 0xc3, 0xec, 0x4f, 0x76, 0x83, 0x54, 0x8b, 0x81, 0xe7, 0x3c, 0x64, 0xe5, 0x82, 0xe1, 0x36],
    key: [0x58, 0x00, 0xf0, 0x1b, 0x6a, 0x82, 0xaa, 0x4a, 0xb9, 0x4d, 0x59, 0xa5, 0xf9, 0x4e, 0x4f, 0x5f],
    iv: [0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff, 0x00],
};

fn ffmpeg(args: &[&str]) -> bool {
    Command::new("ffmpeg").args(["-v", "error", "-y"]).args(args).status().is_ok_and(|s| s.success())
}

/// Fragmented single-track MP4s like the encoder's (`default_base_moof`, a fragment per keyframe).
fn encode(dir: &Path, name: &str, video_args: &[&str]) -> Option<(Fmp4, Fmp4)> {
    let v = dir.join(format!("{name}_v.mp4"));
    let a = dir.join(format!("{name}_a.mp4"));
    let flags = "+frag_keyframe+empty_moov+default_base_moof";
    let mut args = vec!["-f", "lavfi", "-i", "testsrc2=size=640x360:rate=25:duration=4", "-c:v", "libx264", "-g", "25", "-pix_fmt", "yuv420p"];
    args.extend_from_slice(video_args);
    args.extend(["-movflags", flags, v.to_str().unwrap()]);
    if !ffmpeg(&args) {
        return None;
    }
    let ok = ffmpeg(&["-f", "lavfi", "-i", "sine=frequency=440:duration=4", "-c:a", "aac", "-b:a", "128k", "-frag_duration", "2000000", "-movflags", flags, a.to_str().unwrap()]);
    assert!(ok, "audio encode");
    let parse = |p: &Path| Fmp4::parse(Bytes::from(std::fs::read(p).unwrap())).unwrap();
    Some((parse(&v), parse(&a)))
}

/// (clear file, encrypted file, encrypted segments): init + every fragment re-numbered as a segment.
type Protected = (Vec<u8>, Vec<u8>, Vec<(Vec<u8>, Vec<u8>)>);

fn protect(f: &Fmp4, pssh: &[Vec<u8>]) -> Protected {
    let enc = TrackEncryptor::new(&f.init, &KEY).unwrap();
    let init = enc.init(pssh).unwrap();
    let (mut clear, mut protected, mut segs) = (f.init.to_vec(), init.clone(), vec![]);
    for (i, frag) in f.fragments.iter().enumerate() {
        let seg = f.retime(frag, frag.decode_time, i as u32 + 1).unwrap();
        let e = enc.segment(&seg).unwrap();
        clear.extend_from_slice(&seg);
        protected.extend_from_slice(&e);
        segs.push((seg, e));
    }
    (clear, protected, segs)
}

fn mdat(seg: &[u8]) -> Vec<u8> {
    children(seg, 0, seg.len()).unwrap().into_iter().filter(|b| &b.kind == b"mdat").flat_map(|b| seg[b.body..b.end].to_vec()).collect()
}

fn framemd5(input: &Path, key: Option<&str>, stream: &str) -> String {
    let mut c = Command::new("ffmpeg");
    c.args(["-v", "error"]);
    if let Some(k) = key {
        c.args(["-decryption_key", k]);
    }
    let out = c.arg("-i").arg(input).args(["-map", stream, "-f", "framemd5", "-"]).output().unwrap();
    assert!(out.status.success() || key.is_none(), "ffmpeg {input:?}: {}", String::from_utf8_lossy(&out.stderr));
    String::from_utf8_lossy(&out.stdout).lines().filter(|l| !l.starts_with('#')).collect::<Vec<_>>().join("\n")
}

fn round_trip(name: &str, video_args: &[&str]) {
    let dir = tempfile::tempdir().unwrap();
    let Some((v, a)) = encode(dir.path(), name, video_args) else {
        eprintln!("SKIPPED: ffmpeg with libx264 not available");
        return;
    };
    let pssh = vec![cenc::pssh(&cenc::SYSTEM_COMMON, &[KEY.kid], &[])];
    for (f, stream) in [(&v, "0:v"), (&a, "0:a")] {
        let (clear, protected, segs) = protect(f, &pssh);
        // Rust: every sample decrypts to the clear bytes; the ciphertext differs.
        let init = &protected[..protected.len() - segs.iter().map(|(_, e)| e.len()).sum::<usize>()];
        let tenc = cenc::read_tenc(init).unwrap();
        assert_eq!((&tenc.scheme, tenc.kid, tenc.iv), (b"cbcs", KEY.kid, KEY.iv));
        assert_eq!((tenc.crypt, tenc.skip), if f.track.kind == TrackKind::Video { (1, 9) } else { (0, 0) });
        for (c, e) in &segs {
            assert_ne!(mdat(c), mdat(e), "{name} {stream}: samples are encrypted");
            assert_eq!(mdat(&cenc::decrypt_segment(init, e, &KEY.key).unwrap()), mdat(c), "{name} {stream}");
        }
        // The protected file still parses as the same track.
        let back = Fmp4::parse(Bytes::from(protected.clone())).unwrap();
        assert_eq!((back.track.codec.as_str(), back.fragments.len()), (f.track.codec.as_str(), f.fragments.len()));
        // ffmpeg: decoded frames with the key equal the clear encode's; without it they do not.
        let (cp, ep) = (dir.path().join(format!("{name}_{}_clear.mp4", &stream[2..])), dir.path().join(format!("{name}_{}_cbcs.mp4", &stream[2..])));
        std::fs::write(&cp, &clear).unwrap();
        std::fs::write(&ep, &protected).unwrap();
        let want = framemd5(&cp, None, stream);
        assert!(want.lines().count() >= 100 || stream == "0:a", "{want}");
        assert_eq!(framemd5(&ep, Some(&hex::encode(KEY.key)), stream), want, "{name} {stream}: ffmpeg decrypts to the clear frames");
        assert_ne!(framemd5(&ep, Some(&hex::encode([0u8; 16])), stream), want, "{name} {stream}: the wrong key does not");
    }
}

#[test]
fn cbcs_high_profile_cabac_with_b_frames_and_weighted_prediction() {
    round_trip("high", &["-preset", "faster", "-bf", "3", "-x264-params", "weightp=2:ref=4:b-pyramid=normal"]);
}

#[test]
fn cbcs_baseline_cavlc() {
    round_trip("baseline", &["-preset", "veryfast", "-profile:v", "baseline"]);
}

/// Slice header lengths (bytes, NAL header included) as ffmpeg's `trace_headers` reads them, in decode order.
fn ffmpeg_slice_headers(input: &Path) -> Vec<usize> {
    let out = Command::new("ffmpeg").args(["-v", "trace", "-i"]).arg(input).args(["-c", "copy", "-bsf:v", "trace_headers", "-f", "null", "-"]).output().unwrap();
    let text = String::from_utf8_lossy(&out.stderr);
    let (mut out, mut end, mut inside) = (vec![], 0usize, false);
    for line in text.lines().filter_map(|l| l.split_once("] ").map(|(_, r)| r)) {
        if line.starts_with("Slice Header") || line.starts_with("Packet:") || line.starts_with("nal_unit_type") {
            if inside {
                out.push(end.div_ceil(8));
            }
            inside = line.starts_with("Slice Header");
            continue;
        }
        let f: Vec<&str> = line.split_whitespace().collect();
        if inside && f.len() >= 4 && f[1] != "cabac_alignment_one_bit" && let Ok(pos) = f[0].parse::<usize>() {
            end = pos + f[f.len() - 3].len();
        }
    }
    if inside {
        out.push(end.div_ceil(8));
    }
    out
}

/// The clear region of every slice is exactly its header: checked against ffmpeg's own H.264 header parser.
#[test]
fn slice_header_lengths_match_ffmpeg() {
    use tessera_packager::avc::AvcConfig;
    let dir = tempfile::tempdir().unwrap();
    for (name, args) in [("high", &["-preset", "faster", "-bf", "3", "-x264-params", "weightp=2:ref=4:b-pyramid=normal"][..]), ("base", &["-preset", "veryfast", "-profile:v", "baseline"][..])] {
        let Some((v, _)) = encode(dir.path(), name, args) else {
            eprintln!("SKIPPED: ffmpeg with libx264 not available");
            return;
        };
        let at = v.init.windows(4).position(|w| w == b"avcC").unwrap();
        let size = u32::from_be_bytes(v.init[at - 4..at].try_into().unwrap()) as usize;
        let avc = AvcConfig::from_avcc(&v.init[at + 4..at - 4 + size]).unwrap();
        let mut mine = vec![];
        for frag in &v.fragments {
            let data = mdat(&v.data[frag.start..frag.end]);
            let mut p = 0;
            while p < data.len() {
                let len = u32::from_be_bytes(data[p..p + 4].try_into().unwrap()) as usize;
                let nal = &data[p + 4..p + 4 + len];
                if (1..=5).contains(&(nal[0] & 0x1f)) {
                    mine.push(avc.slice_header_len(nal).unwrap());
                }
                p += 4 + len;
            }
        }
        let theirs = ffmpeg_slice_headers(&dir.path().join(format!("{name}_v.mp4")));
        assert_eq!(mine.len(), 100, "{name}");
        assert_eq!(mine, theirs, "{name}");
    }
}
