//! The edge's P2P config and per-rung segment-hash lists (design review: `crate::p2p`).

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, LazyLock, Mutex};

use sha2::Digest;
use tessera_tokens::p2p::{self as tp, HashEntry, SegmentHashes, SwarmGrant};

use serde_json::json;

use super::*;

type Lists = Arc<BTreeMap<String, SegmentHashes>>;

/// Hash lists by (revision, commit checksum): a new commit generation gets new lists.
static LISTS: LazyLock<Mutex<HashMap<(Uuid, String), Lists>>> = LazyLock::new(Default::default);

fn unverified(why: &str) -> Problem {
    Problem::new(StatusCode::CONFLICT, "p2p.unverified", "Segment hashes unavailable")
        .detail(why.to_string())
        .header(header::RETRY_AFTER, "1")
}

fn sha256_hex(b: &[u8]) -> String {
    hex::encode(sha2::Sha256::digest(b))
}

/// The per-rung hash lists of `rev`, checked along D0 checksum -> commit record -> index.json.
async fn lists(state: &AppState, t: &Target, rev: Uuid, span: &tracing::Span) -> Result<Lists, Problem> {
    let mut tx = state.db.tenant_read_tx(t.tenant).await?;
    let row = revisions::get(&mut tx, t.tenant, rev).await?;
    tx.commit().await?;
    let row = row.filter(|r| r.asset_id == t.asset && r.purged_at.is_none()).ok_or_else(|| Problem::not_found("object"))?;
    let checksum = row.commit_checksum.ok_or_else(|| unverified("the revision has no commit record yet"))?;
    if let Some(l) = LISTS.lock().unwrap().get(&(rev, checksum.clone())) {
        return Ok(l.clone());
    }
    let sealed = read(state, t, rev, tessera_connector::commit::COMMIT_FILE, span).await?;
    if sha256_hex(&sealed) != checksum {
        return Err(unverified("the commit record does not match D0"));
    }
    let body = tessera_connector::commit::unseal(&sealed).map_err(|e| unverified(&e))?;
    let index_sha = body["index"]["sha256"].as_str().ok_or_else(|| unverified("the commit record has no index checksum"))?;
    let raw = read(state, t, rev, body["index"]["path"].as_str().unwrap_or("index.json"), span).await?;
    if sha256_hex(&raw) != index_sha {
        return Err(unverified("index.json does not match the commit record"));
    }
    let index: serde_json::Value = serde_json::from_slice(&raw).map_err(|_| unverified("index.json is not JSON"))?;
    let entry = |v: &serde_json::Value| -> Option<HashEntry> {
        Some(HashEntry { path: v["path"].as_str()?.into(), offset: v["offset"].as_u64(), size: v["size"].as_u64()?, sha256: v["sha256"].as_str()?.into() })
    };
    let mut out = BTreeMap::new();
    for r in index["renditions"].as_array().into_iter().flatten() {
        let (Some(id), Some(init)) = (r["id"].as_str(), entry(&r["init"])) else { continue };
        let segments = r["segments"].as_array().into_iter().flatten().filter_map(entry).collect();
        out.insert(id.to_string(), SegmentHashes { revision: rev, rung: id.into(), commit_sha256: checksum.clone(), init, segments });
    }
    let l = Arc::new(out);
    let mut c = LISTS.lock().unwrap();
    if c.len() > 256 {
        c.clear();
    }
    c.insert((rev, checksum), l.clone());
    Ok(l)
}

async fn live_epoch(state: &AppState, t: &Target, pid: &str) -> Result<Option<i64>, Problem> {
    let mut tx = state.db.tenant_read_tx(t.tenant).await?;
    let e = tessera_db::p2p::live_epoch(&mut tx, t.tenant, pid).await?;
    tx.commit().await?;
    Ok(e)
}

fn json_response(v: serde_json::Value, cors: Option<HeaderValue>) -> Response {
    respond(v.to_string().into_bytes(), "p2p.json", false, cors)
}

/// `GET /{playback_id}/p2p?token=<viewer token>`: tracker, ICE servers and hash lists, or `{"enabled": false}`.
pub(super) async fn config(
    State(state): State<AppState>,
    Path(pid): Path<String>,
    Query(q): Query<HashMap<String, String>>,
    headers: HeaderMap,
) -> Result<Response, Problem> {
    let t = target(&state, &pid).await?;
    let cors = cors(&t, &headers)?;
    let exp = viewer(&state, &t, &pid, q.get("token"), "v").await?;
    let rev = playable(&t)?;
    let off = |reason: &str| json_response(json!({"enabled": false, "reason": reason}), cors.clone());
    // TVs and casting receivers never join swarms (Phase 5).
    if q.get("token").is_some_and(|t| tessera_tokens::device::is_device_token(t)) {
        return Ok(off("p2p.device"));
    }
    let cfg = &state.config.p2p;
    let Some(key) = cfg.key() else { return Ok(off("p2p.not_configured")) };
    let Some(epoch) = live_epoch(&state, &t, &pid).await? else { return Ok(off("p2p.not_enabled")) };
    let span = edge_span(&state, &t, &pid);
    let lists = lists(&state, &t, rev, &span).await?;
    let derived = derive(&state.config.edge_key, &pid, rev, exp);
    let grant = SwarmGrant {
        tenant: t.tenant,
        playback_id: pid.clone(),
        revision: rev,
        epoch,
        exp,
        swarm: tp::swarm_id(key, t.tenant, rev, epoch),
        rungs: lists.keys().cloned().collect(),
    };
    let token = tp::mint(key, &grant);
    let trackers: Vec<String> = cfg.trackers.iter().map(|u| format!("{u}{}token={token}", if u.contains('?') { '&' } else { '?' })).collect();
    let mut ice = vec![];
    if !cfg.stun.is_empty() {
        ice.push(json!({"urls": cfg.stun}));
    }
    if let (false, Some(secret)) = (cfg.turn.is_empty(), &cfg.turn_secret) {
        let ttl = if cfg.turn_ttl_s > 0 { cfg.turn_ttl_s } else { 3600 };
        let (username, credential) = tp::turn_credentials(secret.expose().as_bytes(), &tessera_core::ids::random_hex(8), exp.min(now() + ttl));
        ice.push(json!({"urls": cfg.turn, "username": username, "credential": credential}));
    }
    let streams: Vec<serde_json::Value> = grant
        .info_hashes()
        .into_iter()
        .map(|(rung, hash)| json!({"rung": rung, "info_hash": hash, "hashes": format!("/{pid}/p2p/{rung}?t={derived}")}))
        .collect();
    Ok(json_response(
        json!({"enabled": true, "revision_id": rev, "epoch": epoch, "swarm_id": grant.swarm, "expires_at": exp,
               "trackers": trackers, "ice_servers": ice, "streams": streams}),
        cors,
    ))
}

/// `GET /{playback_id}/p2p/{rung}?t=<derived>`: the rung's segment-hash list (never cached by CDNs).
pub(super) async fn hashes(
    State(state): State<AppState>,
    Path((pid, rung)): Path<(String, String)>,
    Query(q): Query<HashMap<String, String>>,
    headers: HeaderMap,
) -> Result<Response, Problem> {
    let t = target(&state, &pid).await?;
    let cors = cors(&t, &headers)?;
    let derived = q.get("t").ok_or_else(|| forbidden(TokenError::Malformed))?;
    let (rev, _) = state.config.check_derived(&pid, derived, now()).map_err(forbidden)?;
    if state.config.p2p.key().is_none() || live_epoch(&state, &t, &pid).await?.is_none() {
        return Err(Problem::new(StatusCode::FORBIDDEN, "p2p.not_enabled", "P2P not enabled").detail("P2P is off for this playback ID"));
    }
    let span = edge_span(&state, &t, derived);
    let lists = lists(&state, &t, rev, &span).await?;
    let list = lists.get(&rung).ok_or_else(|| Problem::not_found("rung"))?;
    let body = serde_json::to_vec(list).map_err(|e| Problem::internal(e.to_string()))?;
    Ok(respond(body, "hashes.json", false, cors))
}
