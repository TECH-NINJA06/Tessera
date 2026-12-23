//! The always-on live worker (`tessera-api live`): SRT, RTMP and WHIP listeners, stream-key checks, one pipeline per
//! session writing to the customer's bucket and the shield, and the recording's commit when the encoder leaves.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::extract::State;
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use bytes::Bytes;
use serde_json::{Value, json};
use tessera_connector::Connection;
use tessera_connector::commit;
use tessera_connector::verify::ObjectRecord;
use tessera_core::features::Feature;
use tessera_db::connections::ConnectionRow;
use tessera_db::live::{self, LiveSessionRow, LiveStreamRow};
use tessera_live::pipeline::{self, Kind, Progress, Recording, Sink};
use tessera_live::{Encoder, Handler, IngestStream, Protocol, Refusal, Timing};
use tessera_packager::manifest;
use tessera_packager::mp4::TrackKind;
use tessera_packager::sha256_hex;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, watch};
use uuid::Uuid;

use crate::problem::Problem;
use crate::state::{AppState, ShieldCluster};

#[derive(Debug, Clone)]
pub struct WorkerConfig {
    /// `None`: that protocol is off on this worker.
    pub srt: Option<SocketAddr>,
    pub rtmp: Option<SocketAddr>,
    pub whip: Option<SocketAddr>,
    pub ffmpeg: String,
    pub encoder: Encoder,
    /// Streams this worker encodes at once (each is one ffmpeg running the whole ladder).
    pub max_sessions: usize,
    /// Sessions are tagged with it; on start the worker closes the ones it left open.
    pub node: String,
    pub input_timeout: Duration,
}

impl Default for WorkerConfig {
    fn default() -> Self {
        WorkerConfig {
            srt: None,
            rtmp: None,
            whip: None,
            ffmpeg: "ffmpeg".into(),
            encoder: Encoder::default(),
            max_sessions: 4,
            node: "live".into(),
            input_timeout: Duration::from_secs(15),
        }
    }
}

/// A running worker: the bound addresses (port 0 resolved). Dropping it stops the listeners.
pub struct Running {
    pub srt: Option<SocketAddr>,
    pub rtmp: Option<SocketAddr>,
    pub whip: Option<SocketAddr>,
    pub ingest: Arc<Ingest>,
    tasks: Vec<tokio::task::JoinHandle<()>>,
}

impl Drop for Running {
    fn drop(&mut self) {
        for t in &self.tasks {
            t.abort();
        }
    }
}

pub struct Ingest {
    state: AppState,
    cfg: WorkerConfig,
    slots: Arc<Semaphore>,
    /// Open sessions: session -> stop signal.
    stops: Mutex<HashMap<Uuid, watch::Sender<bool>>>,
}

impl Ingest {
    /// Sessions this worker is running.
    pub fn active(&self) -> usize {
        self.stops.lock().unwrap().len()
    }
}

pub struct Ticket {
    tenant: Uuid,
    stream: LiveStreamRow,
    conn: ConnectionRow,
    _slot: OwnedSemaphorePermit,
}

/// Start the listeners. Sessions this node left open (it crashed) are closed as failed first.
pub async fn start(state: AppState, cfg: WorkerConfig) -> anyhow::Result<Running> {
    recover(&state, &cfg.node).await?;
    let ingest = Arc::new(Ingest { slots: Arc::new(Semaphore::new(cfg.max_sessions.max(1))), state, cfg: cfg.clone(), stops: Mutex::new(HashMap::new()) });
    let mut tasks = vec![];
    let mut out = Running { srt: None, rtmp: None, whip: None, ingest: ingest.clone(), tasks: vec![] };
    if let Some(a) = cfg.srt {
        let (addr, t) = tessera_live::srt::bind(a, ingest.clone()).await?;
        out.srt = Some(addr);
        tasks.push(t);
    }
    if let Some(a) = cfg.rtmp {
        let l = tokio::net::TcpListener::bind(a).await?;
        out.rtmp = Some(l.local_addr()?);
        tasks.push(tokio::spawn(tessera_live::rtmp::serve(l, ingest.clone())));
    }
    if let Some(a) = cfg.whip {
        let l = tokio::net::TcpListener::bind(a).await?;
        out.whip = Some(l.local_addr()?);
        let app = whip_router(ingest.clone());
        tasks.push(tokio::spawn(async move {
            let _ = axum::serve(l, app).await;
        }));
    }
    out.tasks = tasks;
    tracing::info!(srt = ?out.srt, rtmp = ?out.rtmp, whip = ?out.whip, node = %cfg.node, "live worker listening");
    Ok(out)
}

async fn recover(state: &AppState, node: &str) -> anyhow::Result<()> {
    let mut c = state.db.pool().acquire().await?;
    let left = live::sessions_of_worker(&mut c, node).await?;
    drop(c);
    for (tenant, id) in left {
        let mut tx = state.db.tenant_tx(tenant).await?;
        if let Some(s) = live::get_session(&mut tx, tenant, id).await? {
            let e = json!({"code": "live.worker_restarted", "detail": "the worker stopped mid-stream; this session was not recorded"});
            live::end_session(&mut tx, tenant, id, 0.0, &json!({}), Some(&e)).await?;
            live::fail_revision(&mut tx, tenant, s.revision_id, &e).await?;
            live::set_state(&mut tx, tenant, s.live_stream_id, "ended").await?;
        }
        tx.commit().await?;
        tracing::warn!(%tenant, session = %id, "closed a live session left open by a previous run");
    }
    Ok(())
}

impl Handler for Ingest {
    type Ticket = Ticket;

    async fn authorize(&self, key: &str, protocol: Protocol, remote: SocketAddr) -> Result<Ticket, Refusal> {
        let r = self.check(key).await;
        if let Err(e) = &r {
            tracing::info!(%remote, protocol = protocol.as_str(), refusal = ?e, "live ingest refused");
        }
        r
    }

    async fn publish(&self, ticket: Ticket, stream: IngestStream) {
        let (tenant, id) = (ticket.tenant, ticket.stream.id);
        if let Err(e) = self.session(ticket, stream).await {
            tracing::warn!(%tenant, stream = %id, error = %e.detail.unwrap_or_else(|| e.code.to_string()), "live session failed");
        }
    }
}

fn unavailable(e: impl std::fmt::Display) -> Refusal {
    tracing::warn!(error = %e, "live ingest check failed");
    Refusal::Unavailable
}

impl Ingest {
    async fn check(&self, key: &str) -> Result<Ticket, Refusal> {
        if !key.starts_with("lk_") || key.len() > 64 {
            return Err(Refusal::BadKey);
        }
        let mut c = self.state.db.pool().acquire().await.map_err(unavailable)?;
        let (tenant, id) = live::lookup_key(&mut c, &crate::live::key_hash(key)).await.map_err(unavailable)?.ok_or(Refusal::BadKey)?;
        drop(c);
        let mut tx = self.state.db.tenant_read_tx(tenant).await.map_err(unavailable)?;
        if !tessera_db::features::enabled(&mut tx, tenant, Feature::Live).await.map_err(unavailable)? {
            return Err(Refusal::Forbidden("live streaming is not enabled for this account".into()));
        }
        let stream = live::get(&mut tx, tenant, id).await.map_err(unavailable)?.ok_or(Refusal::BadKey)?;
        let conn = tessera_db::connections::get(&mut tx, tenant, stream.connection_id).await.map_err(unavailable)?;
        let open = live::sessions(&mut tx, tenant, id, 1).await.map_err(unavailable)?;
        tx.commit().await.map_err(unavailable)?;
        let conn = conn.filter(|c| c.state == "active").ok_or_else(|| Refusal::Forbidden("the stream's storage connection is not active".into()))?;
        if open.first().is_some_and(|s| s.state == "connected" || s.state == "live") {
            return Err(Refusal::Busy);
        }
        let slot = self.slots.clone().try_acquire_owned().map_err(|_| Refusal::Unavailable)?;
        Ok(Ticket { tenant, stream, conn, _slot: slot })
    }

    async fn session(&self, t: Ticket, input: IngestStream) -> Result<(), Problem> {
        let state = &self.state;
        let (tenant, s) = (t.tenant, &t.stream);
        let (asset, rev, sid) = (tessera_core::ids::new_id(), tessera_core::ids::new_id(), tessera_core::ids::new_id());
        let ladder_spec = json!({"live": {"stream_id": s.id, "session_id": sid, "ladder": s.ladder, "latency_mode": s.latency_mode}});
        let mut tx = state.db.tenant_tx(tenant).await?;
        let source = format!("live/{}/{sid}", s.id);
        tessera_db::assets::insert(&mut tx, &tessera_db::assets::NewAsset { id: asset, tenant_id: tenant, connection_id: s.connection_id, source_path: &source, storage_policy: "eager", ladder: None }).await?;
        tessera_db::revisions::insert(&mut tx, rev, tenant, asset, &ladder_spec).await?;
        let new = live::NewSession { id: sid, tenant_id: tenant, live_stream_id: s.id, asset_id: asset, revision_id: rev, protocol: input.protocol.as_str(), worker: &self.cfg.node, record: s.record };
        let Some(session) = live::open_session(&mut tx, &new).await? else {
            tx.rollback().await?;
            return Err(Problem::new(StatusCode::CONFLICT, "live.busy", "Another encoder is connected"));
        };
        live::set_state(&mut tx, tenant, s.id, "connected").await?;
        let conn = state.open_connection(&mut tx, &t.conn).await?;
        tx.commit().await?;
        let prefix = format!("{}/{asset}/{rev}", t.conn.root.trim_end_matches('/'));
        let shield = state
            .home_of(&t.conn)
            .and_then(|r| state.config.shields.get(&r).cloned())
            .map(|c| (c, format!("/t/{tenant}/{}/{prefix}", t.conn.id)));
        let sink = Arc::new(LiveSink { conn: conn.clone(), prefix: prefix.clone(), shield, records: Mutex::new(vec![]) });
        let rungs = tessera_live::ffmpeg::rungs(&s.ladder).map_err(Problem::internal)?;
        let cfg = pipeline::Config {
            ffmpeg: self.cfg.ffmpeg.clone(),
            encoder: self.cfg.encoder.clone(),
            rungs,
            timing: Timing::for_mode(&s.latency_mode),
            dvr_window_s: s.dvr_window_s as f64,
            input_timeout: self.cfg.input_timeout,
        };
        let (ptx, prx) = watch::channel(Progress::default());
        let (stop_tx, stop_rx) = watch::channel(false);
        self.stops.lock().unwrap().insert(sid, stop_tx.clone());
        let watcher = tokio::spawn(watch_session(state.clone(), tenant, s.id, sid, prx.clone(), stop_tx));
        tracing::info!(%tenant, stream = %s.id, session = %sid, protocol = input.protocol.as_str(), "live session started");
        let result = pipeline::run(cfg, input, sink.clone(), ptx, stop_rx).await;
        watcher.abort();
        self.stops.lock().unwrap().remove(&sid);
        let ended = std::time::Instant::now();
        let p = prx.borrow().clone();
        let stats = json!({"parts": p.parts, "segments": p.segments, "bytes": p.bytes, "write_errors": p.write_errors});
        let (duration, error) = match &result {
            Ok(r) => (r.duration_s, None),
            Err(e) => (0.0, Some(json!({"code": "live.encode_failed", "detail": e.to_string().chars().take(2000).collect::<String>()}))),
        };
        let mut tx = state.db.tenant_tx(tenant).await?;
        live::end_session(&mut tx, tenant, sid, duration, &stats, error.as_ref()).await?;
        // A stream deleted mid-session is gone: only the session's rows remain to update.
        live::set_state(&mut tx, tenant, s.id, "ended").await?;
        tx.commit().await?;
        let session = LiveSessionRow { duration_s: Some(duration), ..session };
        match result {
            Ok(rec) if s.record => {
                let r = record(state, &t.conn, &conn, &session, s, &sink, &rec).await;
                let mut tx = state.db.tenant_tx(tenant).await?;
                match &r {
                    Ok(()) => tracing::info!(session = %sid, ms = ended.elapsed().as_millis() as u64, "live recording committed"),
                    Err(e) => {
                        tracing::warn!(session = %sid, error = %e.detail.clone().unwrap_or_default(), "live recording failed");
                        let err = json!({"code": "live.recording_failed", "detail": e.detail});
                        live::fail_revision(&mut tx, tenant, rev, &err).await?;
                        live::end_session(&mut tx, tenant, sid, duration, &stats, Some(&err)).await?;
                    }
                }
                let video = rec.renditions.iter().filter(|r| r.track.kind == TrackKind::Video).count() as f64;
                let detail = json!({"live_session": sid});
                tessera_db::usage::record(&mut tx, tenant, tessera_db::usage::ENCODE_RENDITION_MINUTES, duration / 60.0 * video, Some(asset), Some(rev), Some(&detail)).await?;
                tessera_db::usage::record(&mut tx, tenant, tessera_db::usage::STORAGE_BYTES_WRITTEN, p.bytes as f64, Some(asset), Some(rev), Some(&detail)).await?;
                tx.commit().await?;
            }
            other => {
                // No recording: the session's objects leave the customer's bucket and its asset goes.
                if let Err(e) = conn.operator().delete_with(&format!("{prefix}/")).recursive(true).await {
                    tracing::warn!(error = %e, "deleting an unrecorded live session's objects failed");
                }
                let mut tx = state.db.tenant_tx(tenant).await?;
                let err = match &other {
                    Ok(_) => json!({"code": "live.not_recorded"}),
                    Err(e) => json!({"code": "live.encode_failed", "detail": e.to_string().chars().take(2000).collect::<String>()}),
                };
                live::fail_revision(&mut tx, tenant, rev, &err).await?;
                tessera_db::assets::soft_delete(&mut tx, tenant, asset).await?;
                tx.commit().await?;
                state.edge_cache.invalidate();
            }
        }
        Ok(())
    }
}

/// Marks the session live once its first media is out; stops it when the stream is deleted or the feature is off.
async fn watch_session(state: AppState, tenant: Uuid, stream: Uuid, session: Uuid, mut progress: watch::Receiver<Progress>, stop: watch::Sender<bool>) {
    let mut marked = false;
    let mut tick = tokio::time::interval(Duration::from_secs(3));
    loop {
        tokio::select! {
            r = progress.changed() => if r.is_err() { return },
            _ = tick.tick() => {
                let check = async {
                    let mut tx = state.db.tenant_read_tx(tenant).await?;
                    let alive = live::get(&mut tx, tenant, stream).await?.is_some() && tessera_db::features::enabled(&mut tx, tenant, Feature::Live).await?;
                    tx.commit().await?;
                    Ok::<bool, tessera_db::sqlx::Error>(alive)
                };
                if matches!(check.await, Ok(false)) {
                    tracing::info!(%stream, "live stream deleted or disabled; stopping its session");
                    let _ = stop.send(true);
                }
            }
        }
        if !marked && progress.borrow().live {
            marked = true;
            let mark = async {
                let mut tx = state.db.tenant_tx(tenant).await?;
                live::mark_live(&mut tx, tenant, session).await?;
                live::set_state(&mut tx, tenant, stream, "live").await?;
                tx.commit().await
            };
            if let Err(e) = mark.await {
                tracing::warn!(error = %e, "marking a live session live failed");
            }
        }
    }
}

/// The recording: VOD manifests next to the live segments, verified and committed as generation 1.
async fn record(state: &AppState, row: &ConnectionRow, conn: &Connection, s: &LiveSessionRow, stream: &LiveStreamRow, sink: &LiveSink, rec: &Recording) -> Result<(), Problem> {
    let fail = |e: String| Problem::new(StatusCode::BAD_GATEWAY, "live.recording_failed", "Recording failed").detail(e);
    let index = manifest::Index {
        version: 1,
        asset_id: s.asset_id.to_string(),
        revision_id: s.revision_id.to_string(),
        duration_s: rec.duration_s,
        renditions: rec.renditions.clone(),
        captions: vec![],
    };
    let index_bytes = serde_json::to_vec_pretty(&index).map_err(Problem::internal)?;
    let mut files: Vec<(String, Bytes)> = rec.renditions.iter().map(|r| (manifest::media_playlist_path(&r.id), Bytes::from(manifest::media_playlist(r)))).collect();
    files.push((manifest::DASH_MANIFEST.into(), Bytes::from(manifest::dash_manifest(&rec.renditions, &[]))));
    files.push((manifest::INDEX.into(), Bytes::from(index_bytes.clone())));
    files.push((manifest::MASTER_PLAYLIST.into(), Bytes::from(manifest::master_playlist(&rec.renditions, &[]))));
    let mut records = std::mem::take(&mut *sink.records.lock().unwrap());
    for (rel, data) in files {
        let path = format!("{}/{rel}", sink.prefix);
        records.push(tessera_connector::verify::write_recorded(conn, &path, data).await.map_err(|e| fail(e.to_string()))?);
    }
    let video = rec.renditions.iter().find(|r| r.track.kind == TrackKind::Video);
    let metadata = json!({
        "duration_s": rec.duration_s,
        "width": video.map(|v| v.track.width), "height": video.map(|v| v.track.height),
        "live": {"stream_id": stream.id, "session_id": s.id, "protocol": s.protocol, "started_at": crate::ts(s.started_at), "pdt_base_ms": rec.pdt_base_ms},
    });
    let body = json!({
        "generation": 1,
        "state": "committed",
        "asset_id": s.asset_id,
        "revision_id": s.revision_id,
        "source": {"path": format!("live/{}/{}", stream.id, s.id), "version": Value::Null},
        "duration_s": rec.duration_s,
        "renditions": rec.renditions.iter().map(|r| json!({"id": r.id, "kind": r.track.kind, "codec": r.track.codec, "width": r.track.width, "height": r.track.height, "segments": r.segments.len()})).collect::<Vec<_>>(),
        "hls": manifest::MASTER_PLAYLIST,
        "dash": manifest::DASH_MANIFEST,
        "index": {"path": manifest::INDEX, "sha256": sha256_hex(&index_bytes)},
        "thumbnails": Value::Null,
        "objects": records.len(),
        "tessera": env!("CARGO_PKG_VERSION"),
        "live": metadata["live"],
        "recovery": {
            "tenant_id": s.tenant_id, "connection_id": row.id, "tier": row.tier, "provider": row.provider, "storage_policy": "eager",
            "demote_after_days": Value::Null, "ladder": {"live": {"ladder": stream.ladder}}, "media": metadata,
            "created_at": (s.started_at.unix_timestamp_nanos() / 1_000_000) as i64,
        },
    });
    commit::commit_revision(conn, &sink.prefix, &records, &body).await.map_err(|e| fail(e.to_string()))?;
    let checksum = sha256_hex(&commit::seal(&body));
    let rungs: Vec<String> = rec.renditions.iter().filter(|r| r.track.kind == TrackKind::Video).map(|r| r.id.clone()).collect();
    let mut tx = state.db.tenant_tx(s.tenant_id).await?;
    live::commit_recording(&mut tx, s.tenant_id, s, &checksum, &rungs, &metadata).await?;
    // Live clipping: the recording is indexed like any committed revision (highlights search it).
    let queued = match tessera_db::assets::get(&mut tx, s.tenant_id, s.asset_id).await? {
        Some(a) => tessera_workflow::index::queue(&mut tx, &a, s.revision_id, &json!({}), rec.duration_s).await?,
        None => false,
    };
    tx.commit().await?;
    state.edge_cache.invalidate();
    if let (true, Some(tessera_workflow::Orchestrator::Inline(deps))) = (queued, &state.orchestrator) {
        let (deps, asset) = (deps.clone(), s.asset_id);
        tokio::spawn(async move {
            if let Err(e) = tessera_workflow::index::run(&deps, Some(asset)).await {
                tracing::warn!(error = %e, "live recording not indexed; the indexer retries");
            }
        });
    }
    Ok(())
}

/// The customer's bucket (and the region's shield) for one session's revision folder.
pub struct LiveSink {
    conn: Arc<Connection>,
    prefix: String,
    shield: Option<(ShieldCluster, String)>,
    /// Init segments and segments, for the commit's verification.
    records: Mutex<Vec<ObjectRecord>>,
}

fn shield_http() -> &'static reqwest::Client {
    static C: std::sync::OnceLock<reqwest::Client> = std::sync::OnceLock::new();
    C.get_or_init(|| reqwest::Client::builder().connect_timeout(Duration::from_millis(500)).timeout(Duration::from_secs(10)).build().expect("http client"))
}

impl LiveSink {
    async fn store(&self, rel: &str, data: Bytes, record: bool) -> Result<(), String> {
        let path = format!("{}/{rel}", self.prefix);
        let mut last = String::new();
        for attempt in 0..3u64 {
            match self.conn.write(&path, data.clone()).await {
                Ok(_) => {
                    if record {
                        self.records.lock().unwrap().push(ObjectRecord::from_bytes(path, &data));
                    }
                    return Ok(());
                }
                Err(e) => last = e.to_string(),
            }
            tokio::time::sleep(Duration::from_millis(100 * (attempt + 1))).await;
        }
        Err(last)
    }

    /// PUT into the node that owns the path (the same hash the edge reads with), the next on failure.
    async fn push(&self, rel: &str, data: Bytes) -> Result<(), String> {
        let Some((cluster, base)) = &self.shield else { return Ok(()) };
        let path = format!("{base}/{rel}");
        let n = cluster.urls.len();
        let hash = path.bytes().fold(0xcbf2_9ce4_8422_2325u64, |h, b| (h ^ u64::from(b)).wrapping_mul(0x100_0000_01b3));
        let mut last = String::from("no shield node");
        for i in 0..n {
            let mut req = shield_http().put(format!("{}{path}", cluster.urls[(hash as usize + i) % n])).body(data.clone());
            if let Some(k) = &cluster.key {
                req = req.header("x-tessera-shield-key", k);
            }
            match req.send().await {
                Ok(r) if r.status().is_success() => return Ok(()),
                Ok(r) => last = format!("shield HTTP {}", r.status()),
                Err(e) => last = e.to_string(),
            }
        }
        Err(last)
    }
}

impl Sink for LiveSink {
    async fn put(&self, rel: &str, data: Bytes, kind: Kind) -> Result<(), String> {
        let shield = self.shield.is_some();
        match kind {
            // The recording: bucket and shield at once.
            Kind::Init | Kind::Segment | Kind::Manifest => {
                let (a, b) = tokio::join!(self.store(rel, data.clone(), kind != Kind::Manifest), self.push(rel, data));
                a.and(b)
            }
            Kind::Part if shield => self.push(rel, data).await,
            // Final playlists (ENDLIST) also reach the bucket.
            Kind::Playlist if shield && !data.ends_with(b"#EXT-X-ENDLIST\n") => self.push(rel, data).await,
            Kind::Playlist if shield => {
                let (a, b) = tokio::join!(self.store(rel, data.clone(), false), self.push(rel, data));
                a.and(b)
            }
            Kind::Part | Kind::Playlist => self.store(rel, data, false).await,
        }
    }

    async fn delete(&self, rel: &str, kind: Kind) -> Result<(), String> {
        if kind == Kind::Part && self.shield.is_some() {
            return Ok(());
        }
        self.conn.delete(&format!("{}/{rel}", self.prefix)).await.map_err(|e| e.to_string())
    }
}

/// WHIP signalling (RFC 9725): key and offer checks, CORS preflight; the media path is not built (501).
fn whip_router(ingest: Arc<Ingest>) -> axum::Router {
    use axum::routing::{delete, post};
    axum::Router::new()
        .route("/whip", post(whip_offer).options(whip_options))
        .route("/whip/{id}", delete(|| async { Problem::not_found("WHIP session") }))
        .with_state(ingest)
}

fn cors(mut r: Response) -> Response {
    let h = r.headers_mut();
    h.insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, HeaderValue::from_static("*"));
    h.insert(header::ACCESS_CONTROL_ALLOW_METHODS, HeaderValue::from_static("POST, DELETE, OPTIONS"));
    h.insert(header::ACCESS_CONTROL_ALLOW_HEADERS, HeaderValue::from_static("authorization, content-type"));
    h.insert(header::ACCESS_CONTROL_EXPOSE_HEADERS, HeaderValue::from_static("location"));
    r
}

async fn whip_options() -> Response {
    let mut r = cors(StatusCode::NO_CONTENT.into_response());
    r.headers_mut().insert("accept-post", HeaderValue::from_static("application/sdp"));
    r
}

async fn whip_offer(State(ingest): State<Arc<Ingest>>, headers: HeaderMap, body: Bytes) -> Response {
    let r = async {
        let ct = headers.get(header::CONTENT_TYPE).and_then(|v| v.to_str().ok()).unwrap_or_default();
        if !ct.starts_with("application/sdp") {
            return Err(Problem::new(StatusCode::UNSUPPORTED_MEDIA_TYPE, "whip.content_type", "Unsupported media type").detail("send the SDP offer as application/sdp"));
        }
        let key = headers.get(header::AUTHORIZATION).and_then(|v| v.to_str().ok()).and_then(|v| v.strip_prefix("Bearer ")).unwrap_or_default();
        let remote: SocketAddr = ([0, 0, 0, 0], 0).into();
        match ingest.authorize(key.trim(), Protocol::Whip, remote).await {
            Ok(_) => {}
            Err(Refusal::BadKey) => return Err(Problem::new(StatusCode::UNAUTHORIZED, "whip.unauthorized", "Unknown stream key")),
            Err(Refusal::Forbidden(m)) => return Err(Problem::new(StatusCode::FORBIDDEN, "whip.forbidden", "Not allowed").detail(m)),
            Err(Refusal::Busy) => return Err(Problem::new(StatusCode::CONFLICT, "whip.busy", "The stream is already live")),
            Err(Refusal::Unavailable) => return Err(Problem::new(StatusCode::SERVICE_UNAVAILABLE, "whip.unavailable", "Ingest unavailable")),
        }
        let offer = tessera_live::whip::parse_offer(&String::from_utf8_lossy(&body)).map_err(|m| Problem::bad_request("whip.invalid_offer", m))?;
        Err(Problem::new(StatusCode::NOT_IMPLEMENTED, "whip.media_unavailable", "WHIP media not available")
            .detail("this worker authenticates WHIP offers but has no WebRTC media path yet; publish over SRT or RTMP")
            .with("offer", json!({"audio": offer.audio, "video": offer.video, "codecs": offer.codecs})))
    }
    .await;
    cors(match r {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(p) => p.into_response(),
    })
}
