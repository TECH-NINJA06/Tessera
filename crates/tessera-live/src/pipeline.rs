//! One live session end to end: ingest bytes into ffmpeg, its fMP4 outputs into parts and segments, playlists and
//! manifests out to a [`Sink`] as each part lands; at the end the complete segments are the recording.

use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use tessera_packager::manifest::{ObjectRef, Rendition, audio_group_id, init_path};
use tessera_packager::mp4::TrackKind;
use tessera_packager::sha256_hex;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::watch;

use crate::ffmpeg::{AUDIO_KBPS, AUDIO_RENDITION, Encoder, LiveRung};
use crate::fmp4::{Item, Splitter, describe};
use crate::ingest::IngestStream;
use crate::manifest::{Entry, live_mpd, master_playlist};
use crate::timeline::{FragInfo, LIVE_MASTER, LIVE_MPD, Timing, Track, live_playlist_path};

#[derive(Debug, Clone)]
pub struct Config {
    pub ffmpeg: String,
    pub encoder: Encoder,
    pub rungs: Vec<LiveRung>,
    pub timing: Timing,
    pub dvr_window_s: f64,
    /// Stop when the encoder sends nothing for this long.
    pub input_timeout: Duration,
}

/// What an object is, so the sink can route it (parts and playlists change fast; segments are the recording).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Init,
    Part,
    Segment,
    Playlist,
    Manifest,
}

/// Where a session's objects go: paths are relative to the revision folder.
pub trait Sink: Send + Sync + 'static {
    fn put(&self, path: &str, data: Bytes, kind: Kind) -> impl Future<Output = Result<(), String>> + Send;
    fn delete(&self, path: &str, kind: Kind) -> impl Future<Output = Result<(), String>> + Send;
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct Progress {
    /// The master playlist and every rendition's first part are out.
    pub live: bool,
    pub parts: u64,
    pub segments: u64,
    pub bytes: u64,
    pub write_errors: u64,
    /// Wall clock of media time 0 (`EXT-X-PROGRAM-DATE-TIME`, the MPD's `availabilityStartTime`).
    pub pdt_base_ms: Option<i64>,
}

#[derive(Debug, Clone)]
pub struct Recording {
    pub renditions: Vec<Rendition>,
    pub duration_s: f64,
    pub pdt_base_ms: Option<i64>,
    /// ffmpeg's warnings (tail).
    pub log: String,
}

#[derive(Debug, thiserror::Error)]
pub enum PipelineError {
    #[error("ffmpeg failed: {0}")]
    Ffmpeg(String),
    #[error("no media came out of the encoder: {0}")]
    NoMedia(String),
    #[error(transparent)]
    Io(#[from] std::io::Error),
}

pub fn now_ms() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_millis() as i64)
}

/// The rungs a source of `height` gets: none taller than it (but at least the smallest).
pub fn rungs_for(rungs: &[LiveRung], height: Option<u32>) -> Vec<LiveRung> {
    let Some(h) = height.filter(|h| *h > 0) else { return rungs.to_vec() };
    let kept: Vec<LiveRung> = rungs.iter().filter(|r| r.height <= h).cloned().collect();
    if kept.is_empty() { rungs.iter().min_by_key(|r| r.height).cloned().into_iter().collect() } else { kept }
}

struct Output {
    id: String,
    kbps: u32,
}

struct Shared<S> {
    sink: Arc<S>,
    cfg: Config,
    entries: Mutex<Vec<Option<Entry>>>,
    pdt_base: Mutex<Option<i64>>,
    progress: watch::Sender<Progress>,
}

impl<S: Sink> Shared<S> {
    async fn put(&self, path: &str, data: Bytes, kind: Kind) {
        let len = data.len() as u64;
        match self.sink.put(path, data, kind).await {
            Ok(()) => self.progress.send_modify(|p| {
                p.bytes += len;
                match kind {
                    Kind::Part => p.parts += 1,
                    Kind::Segment => p.segments += 1,
                    _ => {}
                }
            }),
            Err(e) => {
                tracing::warn!(path, error = %e, "live write failed");
                self.progress.send_modify(|p| p.write_errors += 1);
            }
        }
    }

    /// Record a rendition's first fragment; the last one to arrive writes the master playlist and the MPD.
    async fn register(&self, index: usize, e: Entry) {
        let all = {
            let mut v = self.entries.lock().unwrap();
            v[index] = Some(e);
            v.iter().all(Option::is_some).then(|| v.iter().flatten().cloned().collect::<Vec<Entry>>())
        };
        let Some(all) = all else { return };
        let (video, audio): (Vec<Entry>, Vec<Entry>) = all.into_iter().partition(|e| e.info.kind == TrackKind::Video);
        let base = self.pdt_base.lock().unwrap().unwrap_or_else(now_ms);
        self.put(LIVE_MPD, Bytes::from(live_mpd(&video, audio.first(), self.cfg.timing, 0, base, self.cfg.dvr_window_s)), Kind::Manifest).await;
        self.put(LIVE_MASTER, Bytes::from(master_playlist(&video, audio.first())), Kind::Manifest).await;
        self.progress.send_modify(|p| p.live = true);
    }
}

/// Run the session to its end (encoder gone, `stop` set, or input silent) and return what was recorded.
pub async fn run<S: Sink>(cfg: Config, mut input: IngestStream, sink: Arc<S>, progress: watch::Sender<Progress>, mut stop: watch::Receiver<bool>) -> Result<Recording, PipelineError> {
    let rungs = rungs_for(&cfg.rungs, input.height);
    let mut outputs: Vec<Output> = rungs.iter().map(|r| Output { id: r.name.clone(), kbps: r.kbps }).collect();
    if input.audio {
        outputs.push(Output { id: AUDIO_RENDITION.into(), kbps: AUDIO_KBPS });
    }
    let mut listeners = vec![];
    for _ in &outputs {
        listeners.push(TcpListener::bind("127.0.0.1:0").await?);
    }
    let urls: Vec<String> = listeners.iter().map(|l| l.local_addr().map(|a| format!("tcp://{a}"))).collect::<Result<_, _>>()?;
    let args = crate::ffmpeg::args(input.format, &rungs, cfg.timing, &cfg.encoder, &urls[..rungs.len()], input.audio.then(|| urls[rungs.len()].as_str()));
    let mut child = tokio::process::Command::new(&cfg.ffmpeg)
        .args(&args)
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .map_err(|e| PipelineError::Ffmpeg(format!("{}: {e}", cfg.ffmpeg)))?;
    let mut stdin = child.stdin.take().expect("piped stdin");
    let mut stderr = child.stderr.take().expect("piped stderr");
    let log = tokio::spawn(async move {
        let mut buf = vec![];
        let _ = stderr.read_to_end(&mut buf).await;
        let s = String::from_utf8_lossy(&buf);
        s.chars().rev().take(8000).collect::<Vec<_>>().into_iter().rev().collect::<String>()
    });
    let timeout = cfg.input_timeout;
    let feeder = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = stop.changed() => if *stop.borrow() { break },
                r = tokio::time::timeout(timeout, input.data.recv()) => match r {
                    Ok(Some(b)) => if stdin.write_all(&b).await.is_err() { break },
                    Ok(None) => break,
                    Err(_) => {
                        tracing::info!("live input silent; ending the session");
                        break;
                    }
                },
            }
        }
        // Closing stdin lets ffmpeg flush its last fragments and exit.
        drop(stdin);
        drop(input);
    });
    let shared = Arc::new(Shared { sink, cfg, entries: Mutex::new(vec![None; outputs.len()]), pdt_base: Mutex::new(None), progress });
    let readers: Vec<_> = listeners
        .into_iter()
        .zip(outputs)
        .enumerate()
        .map(|(i, (l, o))| tokio::spawn(read_output(i, l, o, shared.clone())))
        .collect();
    let status = child.wait().await?;
    let _ = feeder.await;
    let log = log.await.unwrap_or_default();
    let mut tracks = vec![];
    for r in readers {
        match r.await {
            Ok(Ok(Some(t))) => tracks.push(t),
            Ok(Ok(None)) => {}
            Ok(Err(e)) => tracing::warn!(error = %e, "live output failed"),
            Err(e) => tracing::warn!(error = %e, "live output task failed"),
        }
    }
    if tracks.iter().all(|(t, _): &(Track, ObjectRef)| t.segments.is_empty()) {
        return Err(if status.success() { PipelineError::NoMedia(log) } else { PipelineError::Ffmpeg(log) });
    }
    if !status.success() {
        tracing::warn!(?status, log = %log, "live encoder exited with an error; keeping what it produced");
    }
    let audio = tracks.iter().any(|(t, _)| t.info.kind == TrackKind::Audio);
    let group = audio.then(|| audio_group_id(AUDIO_RENDITION));
    let renditions: Vec<Rendition> = tracks
        .iter()
        .map(|(t, init)| t.rendition(init.clone(), group.clone().filter(|_| t.info.kind == TrackKind::Video)))
        .collect();
    // The live MPD becomes a static one over the whole recording; parts are no longer listed anywhere.
    let mpd = tessera_packager::manifest::dash_manifest(&renditions, &[]);
    shared.put(LIVE_MPD, Bytes::from(mpd), Kind::Manifest).await;
    let parts: Vec<String> = tracks.iter().flat_map(|(t, _)| t.part_paths()).collect();
    for batch in parts.chunks(32) {
        futures::future::join_all(batch.iter().map(|p| shared.sink.delete(p, Kind::Part))).await;
    }
    let duration_s = tracks.iter().map(|(t, _)| t.duration_s()).fold(0.0, f64::max);
    let pdt_base_ms = *shared.pdt_base.lock().unwrap();
    Ok(Recording { renditions, duration_s, pdt_base_ms, log })
}

/// One ffmpeg output: its init segment, then fragments until ffmpeg closes the socket.
async fn read_output<S: Sink>(index: usize, listener: TcpListener, o: Output, sh: Arc<Shared<S>>) -> Result<Option<(Track, ObjectRef)>, PipelineError> {
    let accepted = tokio::time::timeout(Duration::from_secs(30), listener.accept()).await;
    let Ok(Ok((mut sock, _))) = accepted else {
        return Ok(None);
    };
    drop(listener);
    sock.set_nodelay(true)?;
    let (timing, dvr) = (sh.cfg.timing, sh.cfg.dvr_window_s);
    let mut splitter = Splitter::default();
    let mut init: Option<(Bytes, ObjectRef)> = None;
    let mut track: Option<Track> = None;
    let mut buf = vec![0u8; 256 * 1024];
    loop {
        let n = sock.read(&mut buf).await?;
        if n == 0 {
            break;
        }
        let items = splitter.push(&buf[..n]).map_err(|e| PipelineError::Ffmpeg(format!("{}: {e}", o.id)))?;
        for item in items {
            match item {
                Item::Init(b) => {
                    let path = init_path(&o.id);
                    let r = ObjectRef { path: path.clone(), size: b.len() as u64, sha256: sha256_hex(&b) };
                    sh.put(&path, b.clone(), Kind::Init).await;
                    init = Some((b, r));
                }
                Item::Fragment(f) => {
                    let Some((init_bytes, _)) = &init else { continue };
                    let (info, frag) = describe(init_bytes, &f).map_err(|e| PipelineError::Ffmpeg(format!("{}: {e}", o.id)))?;
                    let first = track.is_none();
                    let t = track.get_or_insert_with(|| Track::new(&o.id, info.clone(), timing));
                    let end_ms = ((frag.decode_time + frag.duration) as f64 * 1000.0 / info.timescale.max(1) as f64) as i64;
                    let base = *sh.pdt_base.lock().unwrap().get_or_insert_with(|| now_ms() - end_ms);
                    sh.progress.send_if_modified(|p| p.pdt_base_ms.replace(base).is_none());
                    let pushed = t.push(&FragInfo::from(&frag), f);
                    for (path, b) in pushed.completed {
                        sh.put(&path, b, Kind::Segment).await;
                    }
                    if let Some((path, b)) = pushed.part {
                        sh.put(&path, b, Kind::Part).await;
                    }
                    let playlist = t.media_playlist(dvr, Some(base));
                    let entry = first.then(|| Entry { id: o.id.clone(), info, frame_rate: t.frame_rate, kbps: o.kbps });
                    sh.put(&live_playlist_path(&o.id), Bytes::from(playlist), Kind::Playlist).await;
                    if let Some(e) = entry {
                        sh.register(index, e).await;
                    }
                }
            }
        }
    }
    let (Some(mut t), Some((_, init_ref))) = (track, init) else { return Ok(None) };
    if let Some((path, b)) = t.finish() {
        sh.put(&path, b, Kind::Segment).await;
    }
    let base = *sh.pdt_base.lock().unwrap();
    sh.put(&live_playlist_path(&o.id), Bytes::from(t.media_playlist(dvr, base)), Kind::Playlist).await;
    Ok(Some((t, init_ref)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn no_upscaling() {
        let r = crate::ffmpeg::rungs(&["1080p".into(), "720p".into(), "480p".into()]).unwrap();
        let names = |v: Vec<LiveRung>| v.into_iter().map(|r| r.name).collect::<Vec<_>>();
        assert_eq!(names(rungs_for(&r, Some(720))), ["720p", "480p"]);
        assert_eq!(names(rungs_for(&r, Some(240))), ["480p"]);
        assert_eq!(names(rungs_for(&r, None)).len(), 3);
    }
}
