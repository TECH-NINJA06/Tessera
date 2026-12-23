//! SRT (libsrt in ffmpeg against srt-tokio) and RTMP (ffmpeg against rml_rtmp) into the live pipeline, with a
//! file sink: stream keys are checked at the handshake, LL-HLS playlists and the recording come out.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use tessera_live::pipeline::{self, Kind, Progress, Recording, Sink};
use tessera_live::{Handler, IngestStream, Protocol, Refusal, Timing};
use tokio::sync::watch;

struct FsSink(PathBuf);

impl Sink for FsSink {
    async fn put(&self, path: &str, data: Bytes, _kind: Kind) -> Result<(), String> {
        let p = self.0.join(path);
        tokio::fs::create_dir_all(p.parent().unwrap()).await.map_err(|e| e.to_string())?;
        tokio::fs::write(&p, &data).await.map_err(|e| e.to_string())
    }
    async fn delete(&self, path: &str, _kind: Kind) -> Result<(), String> {
        let _ = tokio::fs::remove_file(self.0.join(path)).await;
        Ok(())
    }
}

type Done = Vec<(Protocol, Result<Recording, String>, Progress)>;

#[derive(Default)]
struct Test {
    dir: PathBuf,
    done: Mutex<Done>,
    refused: Mutex<Vec<String>>,
}

impl Handler for Test {
    type Ticket = String;
    async fn authorize(&self, key: &str, _p: Protocol, _r: SocketAddr) -> Result<String, Refusal> {
        if key == "good-key" {
            Ok(key.to_string())
        } else {
            self.refused.lock().unwrap().push(key.to_string());
            Err(Refusal::BadKey)
        }
    }
    async fn publish(&self, _t: String, stream: IngestStream) {
        let protocol = stream.protocol;
        let cfg = pipeline::Config {
            ffmpeg: "ffmpeg".into(),
            encoder: Default::default(),
            rungs: tessera_live::ffmpeg::rungs(&["360p".into(), "240p".into()]).unwrap(),
            timing: Timing::LOW,
            dvr_window_s: 60.0,
            input_timeout: Duration::from_secs(10),
        };
        let (tx, rx) = watch::channel(Progress::default());
        let (_stop_tx, stop) = watch::channel(false);
        let out = self.dir.join(protocol.as_str());
        let r = pipeline::run(cfg, stream, Arc::new(FsSink(out)), tx, stop).await.map_err(|e| e.to_string());
        let p = rx.borrow().clone();
        self.done.lock().unwrap().push((protocol, r, p));
    }
}

async fn push(args: &[String]) -> bool {
    let mut base: Vec<String> = ["-hide_banner", "-loglevel", "error", "-re", "-f", "lavfi", "-i", "testsrc2=size=640x360:rate=30", "-f", "lavfi", "-i", "sine=frequency=440:sample_rate=48000", "-t", "6"]
        .iter()
        .map(|s| s.to_string())
        .collect();
    base.extend(["-c:v", "libx264", "-preset", "ultrafast", "-tune", "zerolatency", "-g", "30", "-c:a", "aac"].iter().map(|s| s.to_string()));
    base.extend(args.iter().cloned());
    let out = tokio::time::timeout(Duration::from_secs(60), tokio::process::Command::new("ffmpeg").args(&base).kill_on_drop(true).output()).await;
    match out {
        Ok(Ok(o)) if o.status.success() => true,
        Ok(Ok(o)) => {
            eprintln!("push failed: {}", String::from_utf8_lossy(&o.stderr));
            false
        }
        _ => false,
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn srt_and_rtmp_into_ll_hls() {
    if std::process::Command::new("ffmpeg").arg("-version").output().is_err() {
        eprintln!("SKIPPED: no ffmpeg");
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let h = Arc::new(Test { dir: dir.path().to_path_buf(), ..Default::default() });
    let (srt_addr, _srt) = tessera_live::srt::bind("127.0.0.1:0".parse().unwrap(), h.clone()).await.unwrap();
    let rtmp = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let rtmp_addr = rtmp.local_addr().unwrap();
    tokio::spawn(tessera_live::rtmp::serve(rtmp, h.clone()));

    let srt = |key: &str| vec!["-f".into(), "mpegts".into(), format!("srt://{srt_addr}?latency=120000&streamid=%23!::r={key},m=publish")];
    let rtmp_url = |key: &str| vec!["-f".into(), "flv".into(), format!("rtmp://{rtmp_addr}/live/{key}")];
    assert!(!push(&srt("bad-key")).await, "a wrong SRT key is refused");
    assert!(!push(&rtmp_url("bad-key")).await, "a wrong RTMP key is refused");
    let (srt_good, rtmp_good) = (srt("good-key"), rtmp_url("good-key"));
    let (a, b) = tokio::join!(push(&srt_good), push(&rtmp_good));
    assert!(a && b, "both pushes succeed: srt {a}, rtmp {b}");
    for _ in 0..300 {
        if h.done.lock().unwrap().len() == 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(h.refused.lock().unwrap().len(), 2);
    let done = std::mem::take(&mut *h.done.lock().unwrap());
    assert_eq!(done.len(), 2, "both sessions finished");
    for (protocol, r, p) in done {
        let rec = r.unwrap_or_else(|e| panic!("{protocol:?}: {e}"));
        let ids: Vec<&str> = rec.renditions.iter().map(|r| r.id.as_str()).collect();
        assert_eq!(ids, ["360p", "240p", "audio_128k"], "{protocol:?}");
        assert!((rec.duration_s - 6.0).abs() < 0.6, "{protocol:?}: {}", rec.duration_s);
        assert!(p.live && p.parts >= 30 && p.write_errors == 0, "{protocol:?}: {p:?}");
        let out = dir.path().join(protocol.as_str());
        let pl = std::fs::read_to_string(out.join("live/360p.m3u8")).unwrap();
        assert!(pl.ends_with("#EXT-X-ENDLIST\n") && pl.contains("#EXT-X-PROGRAM-DATE-TIME"), "{pl}");
        let master = std::fs::read_to_string(out.join("live/master.m3u8")).unwrap();
        assert!(master.contains("RESOLUTION=640x360") && master.contains("mp4a.40.2"), "{master}");
        for r in &rec.renditions {
            for s in &r.segments {
                assert_eq!(std::fs::metadata(out.join(&s.path)).unwrap().len(), s.size, "{}", s.path);
            }
            assert!(!out.join(format!("cmaf/{}/part_00000.0.m4s", r.id)).exists(), "parts are deleted at the end");
        }
        // The video segments are 2 s and start on keyframes.
        let v = &rec.renditions[0];
        assert!(v.segments[..v.segments.len() - 1].iter().all(|s| s.d == 180_000), "{:?}", v.segments);
    }
}
