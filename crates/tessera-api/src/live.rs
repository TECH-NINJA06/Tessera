//! Live streaming (Phase 5, behind `Feature::Live`): `/v1/live-streams`, the ingest workers ([`worker`]) and live
//! playback at the edge (`edge::live`).
//!
//! Design review
//! - Goal (spec): "Ingest over SRT, RTMP and WHIP; live transcoding on dedicated workers; LL-HLS and low-latency
//!   DASH; recording to the customer's bucket as a normal revision when the stream ends". Done when: "1080p live with
//!   glass-to-glass latency under 5 s in LL-HLS; recording playable within 1 min of stream end".
//! - Streams: a row per stream (`live_streams`) with its target connection (object storage only: Tier B/C sources
//!   are read once and cannot take a live write load), ladder (H.264 rungs up to 1080p), latency mode, DVR window and
//!   `record`. The stream key (`lk_` + 160 random bits) is shown once and stored as SHA-256 (high entropy, so a fast
//!   hash suffices, as for API keys); rotation replaces it at once for new connections, a connected encoder keeps
//!   going. Workers find a key's tenant through a SECURITY DEFINER lookup, then work under the tenant's RLS.
//! - Ingest runs on dedicated always-on workers (`tessera-api live`), not the job graph: one ffmpeg per stream, no
//!   chunking. SRT (srt-tokio) checks the key in the handshake's stream id and rejects with 403 before any media;
//!   RTMP (rml_rtmp) rejects the `publish` command. The worker owns the sockets, so keys, the feature flag, the
//!   account's state and one-encoder-per-stream (a partial unique index) are checked before ffmpeg starts.
//! - WHIP: the signalling endpoint exists (`POST /whip` with the key as bearer, `application/sdp`, auth and offer
//!   checks, CORS preflight) but answers `501 whip.media_unavailable`. A media path needs a WebRTC stack. str0m 0.26
//!   (sans-IO, lighter than webrtc-rs) resolves to ~108 crates even with its `rust-crypto` backend, and its DTLS crate
//!   still pulls aws-lc-sys (a C/CMake build): too heavy for this machine's memory. Depacketizing RTP and A/V sync into
//!   ffmpeg plus ICE on a public UDP range come on top, and nothing local can test it (ffmpeg 7.1 has no WHIP muxer;
//!   it came in 8.0). Deferred, not faked.
//! - Live ladder: `-tune zerolatency`, no B-frames, a forced keyframe every second (2 s in standard mode), each rung
//!   (and AAC audio) streamed to the worker as fMP4 over a loopback socket, one fragment per 0.5 s part. Rungs taller
//!   than the source (when RTMP metadata says) are dropped; scaling never upscales.
//! - Packaging: parts become LL-HLS `EXT-X-PART`s; a segment (2 s) is the concatenation of its parts and closes as soon
//!   as it is long enough. Media playlists carry `EXT-X-SERVER-CONTROL:CAN-BLOCK-RELOAD=YES,PART-HOLD-BACK`,
//!   `EXT-X-PART-INF`, `EXT-X-PRELOAD-HINT` and `EXT-X-PROGRAM-DATE-TIME`. LL-DASH: a dynamic MPD with a number-based
//!   template, `availabilityTimeOffset` = segment - part and `ServiceDescription` latency; the edge serves a segment
//!   that is not complete yet as a chunked response made of its parts (chunked CMAF). Numbering stays contiguous for
//!   HLS, so DASH timing assumes the encoder's clock has no gaps (true for one ffmpeg process).
//! - Storage and shield at once: the session's media lives where its recording will, `<root>/<asset>/<revision>/`
//!   in the customer's bucket. Init and full segments go to the bucket and are pushed (`PUT`, cluster key) into the
//!   home region's shield cache in parallel; parts and playlist updates go to the shield only when there is one (they
//!   are ephemeral; the bucket gets the final playlists), else to the bucket. The DVR window is the playlist's window:
//!   recent segments are shield hits, older ones fall through to the bucket. Tessera keeps no media.
//! - Edge: live playback ids (`live_playback_ids`, same viewer tokens and origin lists as VOD ids) resolve to the
//!   stream's newest session. Blocking playlist reload (`_HLS_msn`/`_HLS_part`) is held at the edge, polling a
//!   per-node 40 ms cache, up to three target durations (then 503); preload-hinted parts wait for the part. Derived
//!   tokens are pinned to the session's revision and outlive the viewer token by 4 h so a long watch does not stop
//!   mid-stream; disabling the playback id still cuts it.
//! - Recording: when the encoder leaves (or the stream is deleted, or input is silent 15 s) ffmpeg drains, the last
//!   segment closes, playlists get `ENDLIST`, parts are deleted, and the worker writes VOD manifests with the
//!   packager's writers and commits `tessera.json` through the existing commit protocol (every object verified). The
//!   revision becomes the asset's current one, so it plays like any upload; nothing is re-encoded or copied, which is
//!   how it is playable seconds after the end. `record: false` deletes the session's objects instead.
//! - Live clipping (DVR clips, highlights on recordings) is in [`clips`].
//! - Not covered: WHIP media; CDN steering, P2P and DRM for live; webhooks for live events; a worker that dies
//!   mid-stream marks its sessions failed on restart rather than salvaging them;
//!   `EXT-X-RENDITION-REPORT` and delta playlists; billing (sessions record duration; usage events at most).

use axum::Json;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use serde::Deserialize;
use serde_json::{Value, json};
use tessera_core::PlaybackPolicy;
use tessera_core::features::Feature;
use tessera_db::live::{self, LivePlaybackIdRow, LiveSessionRow, LiveStreamRow};
use uuid::Uuid;

use crate::auth::AuthContext;
use crate::extract::{ApiJson, ApiQuery, PageParams, path_id};
use crate::features::require;
use crate::problem::{FieldError, Problem};
use crate::state::AppState;
use crate::ts;

pub mod clips;
pub mod worker;

/// Public ingest addresses of the live workers (`TESSERA_LIVE_SRT_URL`, `_RTMP_URL`, `_WHIP_URL`).
#[derive(Debug, Clone)]
pub struct LiveConfig {
    pub srt_url: String,
    pub rtmp_url: String,
    pub whip_url: String,
}

impl Default for LiveConfig {
    fn default() -> Self {
        let var = |k: &str, d: &str| std::env::var(k).ok().filter(|v| !v.is_empty()).unwrap_or_else(|| d.to_string());
        LiveConfig {
            srt_url: var("TESSERA_LIVE_SRT_URL", "srt://127.0.0.1:9000"),
            rtmp_url: var("TESSERA_LIVE_RTMP_URL", "rtmp://127.0.0.1:1935/live"),
            whip_url: var("TESSERA_LIVE_WHIP_URL", "http://127.0.0.1:8090/whip"),
        }
    }
}

const DEFAULT_DVR_S: i32 = 1800;

pub fn new_stream_key() -> String {
    format!("lk_{}", tessera_core::ids::random_hex(20))
}

pub fn key_hash(key: &str) -> [u8; 32] {
    crate::auth::hash_secret(key)
}

/// Where an encoder sends the stream (with the key when it is known: create and rotate answers).
pub fn ingest(state: &AppState, key: Option<&str>) -> Value {
    let c = &state.config.live;
    let k = key.unwrap_or("<stream key>");
    json!({
        "srt": {"url": format!("{}?streamid=%23!::r={k},m=publish", c.srt_url), "stream_id": format!("#!::r={k},m=publish")},
        "rtmp": {"url": format!("{}/{k}", c.rtmp_url.trim_end_matches('/')), "server": c.rtmp_url, "stream_key": k},
        "whip": {"url": c.whip_url, "bearer_token": k, "media": "unavailable"},
    })
}

fn pid_view(state: &AppState, p: &LivePlaybackIdRow) -> Value {
    let base = state.config.edge_base_url.clone().unwrap_or_default();
    json!({
        "id": p.id, "policy": p.policy, "allowed_origins": p.allowed_origins,
        "hls_url": format!("{base}/{}.m3u8", p.id), "dash_url": format!("{base}/{}.mpd", p.id),
        "created_at": ts(p.created_at),
    })
}

fn session_view(s: &LiveSessionRow) -> Value {
    json!({
        "id": s.id, "state": s.state, "protocol": s.protocol, "started_at": ts(s.started_at), "live_at": s.live_at.map(ts),
        "ended_at": s.ended_at.map(ts), "duration_s": s.duration_s,
        "recording": if s.record { json!({"asset_id": s.asset_id, "revision_id": s.revision_id, "state": if s.state == "recorded" { "ready" } else if s.state == "failed" { "failed" } else { "pending" }, "recorded_at": s.recorded_at.map(ts)}) } else { Value::Null },
        "stats": s.stats.0, "error": s.error.as_ref().map(|e| &e.0),
    })
}

pub fn view(state: &AppState, s: &LiveStreamRow, pids: &[LivePlaybackIdRow], sessions: &[LiveSessionRow]) -> Value {
    let pids: Vec<Value> = pids.iter().map(|p| pid_view(state, p)).collect();
    let first = pids.first().cloned().unwrap_or(Value::Null);
    let current = sessions.first().filter(|x| x.state == "connected" || x.state == "live").map(session_view);
    json!({
        "id": s.id, "name": s.name, "connection_id": s.connection_id, "ladder": s.ladder, "latency_mode": s.latency_mode,
        "dvr_window_s": s.dvr_window_s, "record": s.record, "state": s.state,
        "stream_key_hint": format!("…{}", s.key_hint), "key_rotated_at": ts(s.key_rotated_at),
        "ingest": ingest(state, None),
        "playback_id": first["id"], "hls_url": first["hls_url"], "dash_url": first["dash_url"], "playback_ids": pids,
        "current_session": current, "sessions": sessions.iter().map(session_view).collect::<Vec<_>>(),
        "created_at": ts(s.created_at), "updated_at": ts(s.updated_at),
    })
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateLiveStream {
    pub name: String,
    pub connection_id: Uuid,
    #[serde(default)]
    pub ladder: Option<Vec<String>>,
    #[serde(default)]
    pub latency_mode: Option<String>,
    #[serde(default)]
    pub dvr_window_s: Option<i32>,
    #[serde(default)]
    pub record: Option<bool>,
    #[serde(default)]
    pub policy: Option<PlaybackPolicy>,
    #[serde(default)]
    pub allowed_origins: Vec<String>,
}

async fn load(state: &AppState, tenant: Uuid, id: Uuid) -> Result<Value, Problem> {
    let mut tx = state.db.tenant_read_tx(tenant).await?;
    let s = live::get(&mut tx, tenant, id).await?.ok_or_else(|| Problem::not_found("live stream"))?;
    let pids = live::playback_ids(&mut tx, tenant, id).await?;
    let sessions = live::sessions(&mut tx, tenant, id, 10).await?;
    tx.commit().await?;
    Ok(view(state, &s, &pids, &sessions))
}

/// `POST /v1/live-streams`: a stream, its key (shown once), ingest URLs and a playback id.
pub async fn create(State(state): State<AppState>, auth: AuthContext, ApiJson(req): ApiJson<CreateLiveStream>) -> Result<impl IntoResponse, Problem> {
    let tenant = auth.tenant_id;
    require(&state, tenant, Feature::Live).await?;
    let mut errs = crate::playback::origin_errors(&req.allowed_origins);
    let name = req.name.trim();
    if name.is_empty() || name.chars().count() > 200 {
        errs.push(FieldError::new("name", "1-200 characters"));
    }
    let ladder: Vec<String> = req.ladder.clone().unwrap_or_else(|| tessera_live::ffmpeg::DEFAULT_LADDER.iter().map(|s| s.to_string()).collect());
    if let Err(e) = tessera_live::ffmpeg::rungs(&ladder) {
        errs.push(FieldError::new("ladder", e));
    }
    let mode = req.latency_mode.clone().unwrap_or_else(|| "low".into());
    if mode != "low" && mode != "standard" {
        errs.push(FieldError::new("latency_mode", "low or standard"));
    }
    let dvr = req.dvr_window_s.unwrap_or(DEFAULT_DVR_S);
    if !(30..=21600).contains(&dvr) {
        errs.push(FieldError::new("dvr_window_s", "30-21600 seconds"));
    }
    let mut tx = state.db.tenant_tx(tenant).await?;
    match tessera_db::connections::get(&mut tx, tenant, req.connection_id).await? {
        None => errs.push(FieldError::new("connection_id", "no such connection")),
        Some(c) if tessera_core::model::read_once(&c.provider, &c.tier) => {
            errs.push(FieldError::new("connection_id", "live streams write to object storage (a Tier A connection)"))
        }
        Some(c) if c.state != "active" => errs.push(FieldError::new("connection_id", "the connection is not active (verification pending or failed)")),
        Some(_) => {}
    }
    if !errs.is_empty() {
        return Err(Problem::invalid("live_stream.invalid", errs));
    }
    let key = new_stream_key();
    let s = live::insert(
        &mut tx,
        &live::NewLiveStream {
            id: tessera_core::ids::new_id(),
            tenant_id: tenant,
            name,
            connection_id: req.connection_id,
            ladder: &ladder,
            latency_mode: &mode,
            dvr_window_s: dvr,
            record: req.record.unwrap_or(true),
            key_hash: &key_hash(&key),
            key_hint: &key[key.len() - 4..],
        },
    )
    .await?;
    let policy = req.policy.unwrap_or(PlaybackPolicy::Public);
    let pid = live::insert_playback_id(&mut tx, &crate::playback::new_playback_id(), tenant, s.id, policy.as_str(), &req.allowed_origins).await?;
    tx.commit().await?;
    let mut v = view(&state, &s, &[pid], &[]);
    v["stream_key"] = json!(key);
    v["ingest"] = ingest(&state, Some(&key));
    Ok((StatusCode::CREATED, Json(v)))
}

/// `GET /v1/live-streams`.
pub async fn list(State(state): State<AppState>, auth: AuthContext, ApiQuery(page): ApiQuery<PageParams>) -> Result<Json<Value>, Problem> {
    let tenant = auth.tenant_id;
    require(&state, tenant, Feature::Live).await?;
    let limit = page.limit();
    let mut tx = state.db.tenant_read_tx(tenant).await?;
    let rows = live::list(&mut tx, tenant, page.uuid_cursor()?, limit).await?;
    let mut data = vec![];
    for s in &rows {
        let pids = live::playback_ids(&mut tx, tenant, s.id).await?;
        let sessions = live::sessions(&mut tx, tenant, s.id, 1).await?;
        data.push(view(&state, s, &pids, &sessions));
    }
    tx.commit().await?;
    let next = (rows.len() as i64 == limit).then(|| rows.last().map(|s| s.id.to_string())).flatten();
    Ok(Json(json!({"data": data, "next_cursor": next})))
}

/// `GET /v1/live-streams/{id}`: the stream, its playback ids and its last ten sessions (with their recordings).
pub async fn get(State(state): State<AppState>, auth: AuthContext, Path(id): Path<String>) -> Result<Json<Value>, Problem> {
    require(&state, auth.tenant_id, Feature::Live).await?;
    Ok(Json(load(&state, auth.tenant_id, path_id(&id, "live stream")?).await?))
}

/// `DELETE /v1/live-streams/{id}`: a connected encoder is cut off (its recording is kept); recordings stay as assets.
pub async fn delete(State(state): State<AppState>, auth: AuthContext, Path(id): Path<String>) -> Result<Json<Value>, Problem> {
    let tenant = auth.tenant_id;
    require(&state, tenant, Feature::Live).await?;
    let id = path_id(&id, "live stream")?;
    let mut tx = state.db.tenant_tx(tenant).await?;
    let s = live::delete(&mut tx, tenant, id).await?.ok_or_else(|| Problem::not_found("live stream"))?;
    tx.commit().await?;
    state.edge_cache.invalidate();
    Ok(Json(json!({"id": s.id, "deleted": true})))
}

/// `POST /v1/live-streams/{id}/rotate-key`: a new stream key (shown once); the old one stops working at once.
pub async fn rotate_key(State(state): State<AppState>, auth: AuthContext, Path(id): Path<String>) -> Result<Json<Value>, Problem> {
    let tenant = auth.tenant_id;
    require(&state, tenant, Feature::Live).await?;
    let id = path_id(&id, "live stream")?;
    let key = new_stream_key();
    let mut tx = state.db.tenant_tx(tenant).await?;
    live::rotate_key(&mut tx, tenant, id, &key_hash(&key), &key[key.len() - 4..]).await?.ok_or_else(|| Problem::not_found("live stream"))?;
    tx.commit().await?;
    let mut v = load(&state, tenant, id).await?;
    v["stream_key"] = json!(key);
    v["ingest"] = ingest(&state, Some(&key));
    Ok(Json(v))
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateLivePlaybackId {
    pub policy: PlaybackPolicy,
    #[serde(default)]
    pub allowed_origins: Vec<String>,
}

/// `POST /v1/live-streams/{id}/playback-ids`: another playback id (e.g. a signed one) for the stream.
pub async fn create_playback_id(State(state): State<AppState>, auth: AuthContext, Path(id): Path<String>, ApiJson(req): ApiJson<CreateLivePlaybackId>) -> Result<impl IntoResponse, Problem> {
    let tenant = auth.tenant_id;
    require(&state, tenant, Feature::Live).await?;
    let id = path_id(&id, "live stream")?;
    let errs = crate::playback::origin_errors(&req.allowed_origins);
    if !errs.is_empty() {
        return Err(Problem::invalid("playback_id.invalid", errs));
    }
    let mut tx = state.db.tenant_tx(tenant).await?;
    live::get(&mut tx, tenant, id).await?.ok_or_else(|| Problem::not_found("live stream"))?;
    let p = live::insert_playback_id(&mut tx, &crate::playback::new_playback_id(), tenant, id, req.policy.as_str(), &req.allowed_origins).await?;
    tx.commit().await?;
    Ok((StatusCode::CREATED, Json(pid_view(&state, &p))))
}
