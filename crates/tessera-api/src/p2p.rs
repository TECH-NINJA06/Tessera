//! Peer-assisted delivery (Phase 4, behind `Feature::P2p`): `/v1/playback-ids/{id}/p2p` and the edge's P2P config.
//!
//! Design review
//! - Goal: viewers of one revision share segments over WebRTC (p2p-media-loader in the web player), cutting CDN
//!   bytes, without ever playing a byte Tessera did not commit. Tessera hosts no media: peers hold only what they play.
//! - Opt-in, three gates: the tenant feature (operators), the playback id's `p2p_settings.enabled` (tenant), and the
//!   page's consent hook (`p2p-consent` attribute or `p2pConsent` callback, off by default), since peers see IPs.
//! - Integrity: the edge derives a per-rung segment-hash list from the commit record (D0 checksum -> `tessera.json`
//!   -> `index.json` SHA-256 -> per-segment SHA-256), serves it with the session's derived token, never via a CDN,
//!   `no-store`. The player's `validateP2PSegment` checks size and SHA-256 of every peer segment; a mismatch or an
//!   unlisted segment closes that peer, is counted (`p2p_rejected` in beacons) and the segment refetched over HTTP.
//! - Swarms: `swarm_id = HMAC(key, tenant|revision|epoch)`; the player's stream id is the rung, so the infohash is
//!   per (tenant, revision, rung, epoch). Other revisions, rungs, epochs and tenants never share a swarm.
//! - Tracker (relay fleet, `tessera_relay::tracker`): WebTorrent protocol over WebSocket. The socket carries a signed
//!   grant (tenant, playback id, revision, epoch, rungs, expiry) minted by the edge; announces for an infohash
//!   outside the grant are refused; the epoch is re-checked against D0 on every message and swept every few seconds.
//!   Rotating the epoch (`POST .../p2p/rotate`) or turning P2P off closes every socket of the old epoch.
//!   Limits: peers per swarm, swarms per socket, sockets per address, a message token bucket; Prometheus metrics.
//! - NAT traversal: STUN/TURN on the relay fleet with coturn (`deploy/turn/`), `use-auth-secret`; the edge mints
//!   short-lived REST-API credentials (`<exp>:<user>`, HMAC-SHA1). A Rust TURN server is not shipped: the crates.io
//!   options lack coturn's quotas, peer-address deny lists and years of hardening.
//! - Measurement: beacons carry `p2p_bytes`, `cdn_bytes`, `p2p_rejected`; `/v1/analytics/delivery` gives the P2P share
//!   per CDN. E9 (offload vs concurrency) comes from a deterministic simulator over the real tracker.
//! - Not covered: Shaka/DASH P2P, native players, live streams; pricing assumes no P2P savings.

use axum::Json;
use axum::extract::{Path, State};
use serde::Deserialize;
use serde_json::{Value, json};
use tessera_core::features::Feature;
use tessera_db::p2p::P2pSettings;

use crate::auth::AuthContext;
use crate::extract::ApiJson;
use crate::problem::Problem;
use crate::state::AppState;

/// Tracker, STUN and TURN for the edge's P2P config. No key or no tracker: P2P is off everywhere.
#[derive(Debug, Clone, Default)]
pub struct P2pConfig {
    /// Grant and swarm key, shared with the relays' trackers (`TESSERA_P2P_KEY`).
    pub key: Option<tessera_core::SecretString>,
    /// `wss://…/tracker` URLs on the relay fleet (`TESSERA_P2P_TRACKERS`).
    pub trackers: Vec<String>,
    pub stun: Vec<String>,
    pub turn: Vec<String>,
    /// coturn's `static-auth-secret` (`TESSERA_TURN_SECRET`).
    pub turn_secret: Option<tessera_core::SecretString>,
    /// TURN credential lifetime in seconds (0: one hour).
    pub turn_ttl_s: i64,
}

impl P2pConfig {
    /// TESSERA_P2P_KEY, TESSERA_P2P_TRACKERS, TESSERA_STUN_URLS, TESSERA_TURN_URLS (comma lists), TESSERA_TURN_SECRET, TESSERA_TURN_TTL_S.
    pub fn from_env() -> P2pConfig {
        let list = |k: &str| std::env::var(k).unwrap_or_default().split(',').map(str::trim).filter(|s| !s.is_empty()).map(str::to_string).collect();
        let secret = |k: &str| std::env::var(k).ok().filter(|v| v.len() >= 32).map(tessera_core::SecretString::new);
        P2pConfig {
            key: secret("TESSERA_P2P_KEY"),
            trackers: list("TESSERA_P2P_TRACKERS"),
            stun: list("TESSERA_STUN_URLS"),
            turn: list("TESSERA_TURN_URLS"),
            turn_secret: secret("TESSERA_TURN_SECRET"),
            turn_ttl_s: std::env::var("TESSERA_TURN_TTL_S").ok().and_then(|v| v.parse().ok()).unwrap_or(3600),
        }
    }

    pub fn key(&self) -> Option<&[u8]> {
        self.key.as_ref().map(|k| k.expose().as_bytes()).filter(|_| !self.trackers.is_empty())
    }
}

fn view(s: &P2pSettings) -> Value {
    json!({"playback_id": s.playback_id, "enabled": s.enabled, "epoch": s.epoch, "updated_at": crate::ts(s.updated_at)})
}

async fn owned(state: &AppState, auth: &AuthContext, id: &str) -> Result<(), Problem> {
    crate::features::require(state, auth.tenant_id, Feature::P2p).await?;
    let mut tx = state.db.tenant_read_tx(auth.tenant_id).await?;
    let found = tessera_db::playback::get(&mut tx, auth.tenant_id, id).await?;
    tx.commit().await?;
    found.filter(|p| p.disabled_at.is_none()).map(|_| ()).ok_or_else(|| Problem::not_found("playback ID"))
}

/// `GET /v1/playback-ids/{id}/p2p`.
pub async fn get(State(state): State<AppState>, auth: AuthContext, Path(id): Path<String>) -> Result<Json<Value>, Problem> {
    owned(&state, &auth, &id).await?;
    let mut tx = state.db.tenant_read_tx(auth.tenant_id).await?;
    let s = tessera_db::p2p::get(&mut tx, auth.tenant_id, &id).await?;
    tx.commit().await?;
    Ok(Json(match s {
        Some(s) => view(&s),
        None => json!({"playback_id": id, "enabled": false, "epoch": 1, "updated_at": null}),
    }))
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SetP2p {
    pub enabled: bool,
}

/// `PUT /v1/playback-ids/{id}/p2p`: opt this playback id in or out.
pub async fn set(
    State(state): State<AppState>,
    auth: AuthContext,
    Path(id): Path<String>,
    ApiJson(req): ApiJson<SetP2p>,
) -> Result<Json<Value>, Problem> {
    owned(&state, &auth, &id).await?;
    let mut tx = state.db.tenant_tx(auth.tenant_id).await?;
    let s = tessera_db::p2p::set_enabled(&mut tx, auth.tenant_id, &id, req.enabled).await?;
    tx.commit().await?;
    Ok(Json(view(&s)))
}

/// `POST /v1/playback-ids/{id}/p2p/rotate`: a new epoch; every swarm token issued before stops working.
pub async fn rotate(State(state): State<AppState>, auth: AuthContext, Path(id): Path<String>) -> Result<Json<Value>, Problem> {
    owned(&state, &auth, &id).await?;
    let mut tx = state.db.tenant_tx(auth.tenant_id).await?;
    let s = tessera_db::p2p::rotate(&mut tx, auth.tenant_id, &id).await?;
    tx.commit().await?;
    Ok(Json(view(&s)))
}
