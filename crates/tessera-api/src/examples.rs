//! One example request and response per endpoint (Phase 2 week 24; spec: "Docs: every endpoint has an example request
//! and response tested in CI").

use serde_json::{Value, json};

pub struct Example {
    pub method: &'static str,
    /// Path template as in the OpenAPI document; `{id}` and friends are filled from
    /// `fill` (one placeholder name per path parameter, in order).
    pub path: &'static str,
    pub fill: &'static [&'static str],
    pub body: Option<Value>,
    pub status: u16,
    /// A real-looking response; the test checks every top-level field is present.
    pub response: Value,
    /// (placeholder, JSON pointer into the response).
    pub capture: &'static [(&'static str, &'static str)],
    /// After the call, poll GET `path` (filled with `fill`) until `pointer` equals `value`.
    pub wait: Option<(&'static str, &'static [&'static str], &'static str, Value)>,
    /// Authenticate with this captured value instead of the session (`None`: session;
    /// `Some("")`: no credentials).
    pub auth: Option<&'static str>,
}

const UUID: &str = "01a26e8e-eb75-70af-a418-1389a26114fe";
const TS: &str = "2026-12-13T09:00:00Z";

fn ex(method: &'static str, path: &'static str, fill: &'static [&'static str], body: Option<Value>, status: u16, response: Value) -> Example {
    Example { method, path, fill, body, status, response, capture: &[], wait: None, auth: None }
}

pub fn examples() -> Vec<Example> {
    let connection = json!({"id": UUID, "name": "media", "provider": "fs", "tier": "C", "root": "tessera", "state": "verifying", "created_at": TS});
    let asset = json!({"id": UUID, "connection_id": UUID, "path": "in/intro.mp4", "storage_policy": "lazy", "state": "pending", "current_revision_id": UUID, "created_at": TS});
    let playback = json!({"id": "Xb3kT9qLmN2pR7sV4wY6zA1c", "asset_id": UUID, "policy": "public", "hls_url": "https://edge.example/Xb3kT9qLmN2pR7sV4wY6zA1c.m3u8", "dash_url": "https://edge.example/Xb3kT9qLmN2pR7sV4wY6zA1c.mpd", "created_at": TS});
    let key = json!({"id": "sk_3f9a1c2b7d4e8f0a1b2c", "public_key": "q1Vw3yZ0aB4cD5eF6gH7iJ8kL9mN0oP1qR2sT3uV4wX", "created_at": TS});
    let api_key = json!({"id": "ak_0123456789abcdef0123", "name": "ci", "created_at": TS});
    let endpoint = json!({"id": UUID, "url": "https://example.com/tessera-webhooks", "event_types": [], "state": "active", "created_at": TS});
    let watch = json!({"id": UUID, "connection_id": UUID, "path": "incoming", "feed": "listing", "recursive": true, "settle_seconds": 10, "state": "active"});
    let list = |item: Value| json!({"data": [item], "next_cursor": null});
    let clip = json!({"id": UUID, "asset_id": UUID, "revision_id": UUID, "title": "Opening", "start_s": 0.0, "end_s": 4.0, "duration_s": 4.0, "segments": 1,
        "requested": {"start_s": 1.5, "end_s": 3.0}, "timeline": {"starts_at_s": 0.0, "parent_offset_s": 0.0}, "source": {"kind": "range"}, "state": "ready",
        "playback_id": "Qm7cV2xN9pL4rT8sK3wZ6bYd", "hls_url": "https://edge.example/Qm7cV2xN9pL4rT8sK3wZ6bYd.m3u8", "dash_url": "https://edge.example/Qm7cV2xN9pL4rT8sK3wZ6bYd.mpd",
        "playback_ids": [playback.clone()], "created_by": "session", "created_at": TS});
    let live = json!({"id": UUID, "name": "Launch keynote", "connection_id": UUID, "ladder": ["1080p", "720p", "480p"], "latency_mode": "low", "dvr_window_s": 1800, "record": true,
        "state": "idle", "stream_key": "lk_3f9a1c2b7d4e8f0a1b2c3d4e5f6a7b8c9d0e1f2a (shown once)", "stream_key_hint": "…1f2a", "key_rotated_at": TS,
        "ingest": {"srt": {"url": "srt://live.example:9000?streamid=%23!::r=lk_…,m=publish", "stream_id": "#!::r=lk_…,m=publish"},
                   "rtmp": {"url": "rtmp://live.example:1935/live/lk_…", "server": "rtmp://live.example:1935/live", "stream_key": "lk_…"},
                   "whip": {"url": "https://live.example/whip", "bearer_token": "lk_…", "media": "unavailable"}},
        "playback_id": "Lv7cQ2xN9pL4rT8sK3wZ6bYd", "hls_url": "https://edge.example/Lv7cQ2xN9pL4rT8sK3wZ6bYd.m3u8", "dash_url": "https://edge.example/Lv7cQ2xN9pL4rT8sK3wZ6bYd.mpd",
        "playback_ids": [{"id": "Lv7cQ2xN9pL4rT8sK3wZ6bYd", "policy": "public", "allowed_origins": [], "hls_url": "https://edge.example/Lv7cQ2xN9pL4rT8sK3wZ6bYd.m3u8", "dash_url": "https://edge.example/Lv7cQ2xN9pL4rT8sK3wZ6bYd.mpd", "created_at": TS}],
        "current_session": null, "sessions": [], "created_at": TS, "updated_at": TS});
    let mut live_view = live.clone();
    live_view.as_object_mut().unwrap().remove("stream_key");
    let p2p_off = json!({"type": "urn:tessera:problem:feature.not_enabled", "title": "Feature not enabled", "status": 403, "code": "feature.not_enabled", "feature": "p2p"});
    let mut v = vec![
        Example {
            capture: &[("session", "/session/token"), ("api_key", "/api_key/secret")],
            auth: Some(""),
            ..ex("POST", "/v1/signup", &[], Some(json!({"email": "dev@example.com", "password": "correct horse battery", "organization": "Example Films"})), 201,
                json!({"tenant_id": UUID, "user_id": UUID, "email": "dev@example.com", "email_verified": false, "plan": "free",
                       "api_key": {"id": "ak_0123456789abcdef0123", "secret": "ak_0123456789abcdef0123.s3cr3t"},
                       "session": {"token": "ses_…", "expires_at": TS}}))
        },
        Example {
            auth: Some(""),
            ..ex("POST", "/v1/login", &[], Some(json!({"email": "dev@example.com", "password": "correct horse battery"})), 200,
                json!({"tenant_id": UUID, "user_id": UUID, "email_verified": true, "session": {"token": "ses_…", "expires_at": TS}}))
        },
        ex("GET", "/v1/me", &[], None, 200, json!({"tenant_id": UUID, "organization": "Example Films", "plan": "free", "email_verified": true, "user": {"email": "dev@example.com"}, "auth": "session"})),
        Example {
            capture: &[("conn", "/id")],
            wait: Some(("/v1/connections/{id}", &["conn"], "/state", json!("active"))),
            ..ex("POST", "/v1/connections", &[], Some(json!({"name": "media", "provider": "fs", "path": "{fs_dir}"})), 201, connection.clone())
        },
        Example {
            capture: &[("conn2", "/id")],
            wait: Some(("/v1/connections/{id}", &["conn2"], "/state", json!("active"))),
            ..ex("POST", "/v1/connections", &[], Some(json!({"name": "scratch", "provider": "fs", "path": "{fs_dir}", "root": "tessera-scratch"})), 201, connection.clone())
        },
        ex("GET", "/v1/connections", &[], None, 200, list(connection.clone())),
        ex("GET", "/v1/connections/{id}", &["conn"], None, 200, json!({"id": UUID, "provider": "fs", "state": "active", "capabilities": {}, "conformance": {}})),
        Example {
            wait: Some(("/v1/connections/{id}", &["conn"], "/state", json!("active"))),
            ..ex("POST", "/v1/connections/{id}/verify", &["conn"], Some(json!({"profile": "connect"})), 202, json!({"id": UUID, "state": "verifying"}))
        },
        ex("GET", "/v1/connections/{id}/health", &["conn"], None, 200, json!({"id": UUID, "state": "active", "credentials": {"valid": true}, "quota": [], "io": {}, "outage": null, "recent_outages": []})),
        Example {
            capture: &[("agent_conn", "/id")],
            wait: Some(("/v1/connections/{id}", &["agent_conn"], "/state", json!("active"))),
            ..ex("POST", "/v1/connections", &[], Some(json!({"name": "studio-nas", "provider": "agent"})), 201,
                json!({"id": UUID, "name": "studio-nas", "provider": "agent", "tier": "C", "state": "verifying", "enrollment_token": "tsa_…",
                       "agent": {"online": false, "last_seen": null, "agent_version": null, "token_created_at": TS}}))
        },
        ex("PATCH", "/v1/connections/{id}", &["agent_conn"], Some(json!({"streaming_connection_id": "{conn}"})), 200,
            json!({"id": UUID, "provider": "agent", "streaming_connection_id": UUID})),
        ex("POST", "/v1/connections/{id}/agent-token", &["agent_conn"], None, 200,
            json!({"id": UUID, "provider": "agent", "enrollment_token": "tsa_…", "agent": {"online": false, "token_created_at": TS}})),
        Example {
            capture: &[("asset", "/id")],
            wait: Some(("/v1/assets/{id}", &["asset"], "/state", json!("committed"))),
            ..ex("POST", "/v1/assets", &[], Some(json!({"connection_id": "{conn}", "path": "in/intro.mp4", "storage_policy": "lazy", "codecs": ["h264"], "auto_captions": false})), 201, asset.clone())
        },
        ex("GET", "/v1/assets", &[], None, 200, list(asset.clone())),
        ex("GET", "/v1/assets/{id}", &["asset"], None, 200, json!({"id": UUID, "state": "committed", "rungs_materialized": ["360p", "720p"], "rungs_pending": ["240p", "480p"], "revisions": [{"id": UUID, "state": "committed", "codecs": ["h264"], "hdr": {"transfer": "pq", "rungs": ["hdr_hevc_360p", "hdr_hevc_720p"], "tone_map": "hable"}, "per_title": {"version": 1, "status": "planned", "dropped": ["1080p"], "tolerance": 1.0,
                "rungs": {"720p": {"crf_offset": 3.5, "est_kbps": 610, "est_vmaf": 95.1, "default_kbps": 905, "default_vmaf": 95.9}},
                "analysis": {"windows": 3, "sampled_s": 6.0, "elapsed_s": 4.2, "reference": [1920, 1080]}}}], "playback_ids": []})),
        Example {
            wait: Some(("/v1/assets/{id}", &["asset"], "/rungs_materialized/1", json!("480p"))),
            ..ex("POST", "/v1/assets/{id}/rungs", &["asset"], Some(json!({"rungs": ["480p"]})), 202, json!({"asset_id": UUID, "revision_id": UUID, "job_id": UUID, "state": "queued", "rungs": ["480p"]}))
        },
        ex("POST", "/v1/assets/{id}/check-source", &["asset"], None, 200, json!({"changed": false})),
        ex("GET", "/v1/assets/{id}/drm", &["asset"], None, 404, json!({"type": "urn:tessera:problem:drm.not_protected", "title": "Not protected", "status": 404, "code": "drm.not_protected", "detail": "the asset was created without drm"})),
        // Write-back is for Tier C (agent) assets; this one is on a bucket.
        ex("POST", "/v1/assets/{id}/writeback", &["asset"], None, 409,
            json!({"type": "urn:tessera:problem:writeback.not_agent", "title": "Not a Tier C asset", "status": 409, "code": "writeback.not_agent", "detail": "write-back copies the outputs of assets on agent connections to the agent's folder; other assets are written to their storage directly"})),
        Example {
            capture: &[("pid", "/id")],
            ..ex("POST", "/v1/playback-ids", &[], Some(json!({"asset_id": "{asset}", "policy": "public"})), 201, playback.clone())
        },
        ex("GET", "/v1/playback-ids/{id}", &["pid"], None, 200, playback.clone()),
        ex("GET", "/v1/playback-ids/{id}/device-url", &["pid"], None, 200, json!({"playback_id": "Xb3kT9qLmN2pR7sV4wY6zA1c", "policy": "public", "device": "other",
            "token": "dv1.other.1797152400.q1Vw3yZ0aB4cD5eF6gH7iA", "expires_at": TS, "hls_url": "https://edge.example/Xb3kT9qLmN2pR7sV4wY6zA1c.m3u8?token=dv1.other.1797152400.q1Vw3yZ0aB4cD5eF6gH7iA",
            "dash_url": "https://edge.example/Xb3kT9qLmN2pR7sV4wY6zA1c.mpd?token=dv1.other.1797152400.q1Vw3yZ0aB4cD5eF6gH7iA",
            "thumbnail_url": "https://edge.example/Xb3kT9qLmN2pR7sV4wY6zA1c/thumbnail.jpg?token=dv1.other.1797152400.q1Vw3yZ0aB4cD5eF6gH7iA", "beacon_url": "https://edge.example/Xb3kT9qLmN2pR7sV4wY6zA1c/beacon"})),
        // P2P is a Phase 4 feature: operators enable it, then this answers {playback_id, enabled, epoch, updated_at}.
        ex("GET", "/v1/playback-ids/{id}/p2p", &["pid"], None, 403, p2p_off.clone()),
        ex("PUT", "/v1/playback-ids/{id}/p2p", &["pid"], Some(json!({"enabled": true})), 403, p2p_off.clone()),
        ex("POST", "/v1/playback-ids/{id}/p2p/rotate", &["pid"], None, 403, p2p_off),
        Example {
            capture: &[("sk", "/id")],
            ..ex("POST", "/v1/signing-keys", &[], None, 201, {
                let mut k = key.clone();
                k["private_key"] = json!("shown once: keep it on your server");
                k
            })
        },
        ex("GET", "/v1/signing-keys", &[], None, 200, list(key.clone())),
        ex("DELETE", "/v1/signing-keys/{id}", &["sk"], None, 200, json!({"id": "sk_3f9a1c2b7d4e8f0a1b2c", "revoked_at": TS})),
        Example {
            capture: &[("ak", "/id")],
            ..ex("POST", "/v1/api-keys", &[], Some(json!({"name": "ci"})), 201, {
                let mut k = api_key.clone();
                k["token"] = json!("ak_0123456789abcdef0123.s3cr3t");
                k
            })
        },
        ex("GET", "/v1/api-keys", &[], None, 200, list(api_key.clone())),
        ex("DELETE", "/v1/api-keys/{id}", &["ak"], None, 200, json!({"id": "ak_0123456789abcdef0123", "revoked_at": TS})),
        Example {
            capture: &[("wh", "/id")],
            ..ex("POST", "/v1/webhook-endpoints", &[], Some(json!({"url": "{hook_url}", "event_types": []})), 201, {
                let mut e = endpoint.clone();
                e["secret"] = json!("whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw");
                e
            })
        },
        ex("GET", "/v1/webhook-endpoints", &[], None, 200, list(endpoint.clone())),
        Example {
            capture: &[("event", "/event_id")],
            ..ex("POST", "/v1/webhook-endpoints/{id}/test", &["wh"], None, 202, json!({"event_id": "msg_2LZv0Qx7fYc1mN8aB3dE5g"}))
        },
        ex("GET", "/v1/webhook-deliveries", &[], None, 200, json!({"data": [{"event_id": "msg_2LZv0Qx7fYc1mN8aB3dE5g", "endpoint_id": UUID, "type": "asset.ready", "state": "succeeded", "attempts": 1, "payload": {"type": "asset.ready", "timestamp": TS, "data": {}}}], "next_cursor": null})),
        ex("POST", "/v1/webhook-deliveries/{event_id}/{endpoint_id}/replay", &["event", "wh"], None, 202, json!({"event_id": "msg_2LZv0Qx7fYc1mN8aB3dE5g", "endpoint_id": UUID, "state": "pending"})),
        ex("DELETE", "/v1/webhook-endpoints/{id}", &["wh"], None, 200, {
            let mut e = endpoint.clone();
            e["state"] = json!("deleted");
            e
        }),
        Example {
            capture: &[("wf", "/id")],
            ..ex("POST", "/v1/watch-folders", &[], Some(json!({"connection_id": "{conn}", "path": "incoming", "settle_seconds": 10})), 201, {
                let mut w = watch.clone();
                w["baseline_files"] = json!(0);
                w
            })
        },
        ex("GET", "/v1/watch-folders", &[], None, 200, list(watch.clone())),
        ex("GET", "/v1/watch-folders/{id}", &["wf"], None, 200, {
            let mut w = watch.clone();
            w["files"] = json!([]);
            w
        }),
        ex("DELETE", "/v1/watch-folders/{id}", &["wf"], None, 200, {
            let mut w = watch.clone();
            w["state"] = json!("deleted");
            w
        }),
        Example {
            capture: &[("upload", "/id")],
            ..ex("POST", "/v1/uploads", &[], Some(json!({"connection_id": "{conn}", "filename": "keynote.mp4", "size": 1048576})), 201,
                json!({"id": UUID, "connection_id": UUID, "filename": "keynote.mp4", "path": "tessera/uploads/…/keynote.mp4", "size": 1048576, "offset": 0, "state": "open", "url": "https://api.example/v1/tus/…", "expires_at": TS}))
        },
        ex("GET", "/v1/uploads/{id}", &["upload"], None, 200, json!({"id": UUID, "state": "open", "offset": 0, "size": 1048576, "url": "https://api.example/v1/tus/…"})),
        ex("GET", "/v1/usage", &[], None, 200, json!({"from": TS, "to": TS, "usage": [{"kind": "encode.source_minutes", "quantity": 0.1, "events": 1}],
            "streaming_copies": {"bytes": 0, "objects": 0, "revisions": 0, "evicted_revisions": 0, "idle_days": null}})),
        ex("GET", "/v1/features", &[], None, 200, json!({"data": [{"feature": "vpc_workers", "enabled": false}, {"feature": "ai_index", "enabled": false}]})),
        // Phase 4: the AI index (the scenario's account has ai_index on). Backfill waits until the asset is indexed.
        Example {
            wait: Some(("/v1/assets/{id}", &["asset"], "/ai_index/state", json!("ready"))),
            ..ex("POST", "/v1/index/backfill", &[], Some(json!({"force": false})), 202, json!({"queued": 1, "asset_ids": [UUID], "force": false}))
        },
        ex("GET", "/v1/index", &[], None, 200, list(json!({"asset_id": UUID, "title": "intro.mp4", "duration_s": 6.0, "state": "ready", "revision_id": UUID, "index_version": 1,
            "segments": 2, "models": {"transcriber": "ggml-base.en@whisper.cpp", "text": "bge-small-en-v1.5@openai-embeddings", "frames": null}, "transcript_source": "asr", "indexed_at": TS}))),
        ex("POST", "/v1/assets/search", &[], Some(json!({"query": "rocket launch", "limit": 5})), 200, json!({"query": "rocket launch", "expanded_query": null, "mode": "hybrid",
            "data": [{"asset_id": UUID, "revision_id": UUID, "title": "intro.mp4", "segment": 2, "start_s": 4.0, "end_s": 6.0, "score": 0.71,
                      "scores": {"semantic": 0.82, "keyword": 0.6, "visual": null}, "snippet": "and the rocket launches from the pad", "matched_terms": ["rocket", "launch"],
                      "thumbnail": "thumbs/sprite_001.jpg#xywh=160,0,160,90", "clip": {"asset_id": UUID, "revision_id": UUID, "start_s": 4.0, "end_s": 6.0}}],
            "assets_searched": 1, "segments_searched": 2, "truncated": false, "warnings": [], "took_ms": 3})),
        ex("GET", "/v1/assets/{id}/transcript", &["asset"], None, 200, json!({"asset_id": UUID, "revision_id": UUID, "index_version": 1, "source": "asr",
            "models": {"transcriber": "ggml-base.en@whisper.cpp"}, "cues": [{"start_s": 4.2, "end_s": 6.0, "text": "and the rocket launches from the pad"}]})),
        // Off until an operator enables vpc_workers; then {"data": [{"id", "name", "state", "connected_workers", "certificates"}]}.
        ex("GET", "/v1/vpc/pools", &[], None, 403, json!({"code": "feature.not_enabled", "title": "Feature not enabled", "status": 403, "feature": "vpc_workers"})),
        // Phase 4: semantic clips (the scenario's account has semantic_clips on).
        Example {
            capture: &[("clip", "/id")],
            ..ex("POST", "/v1/assets/{id}/clips", &["asset"], Some(json!({"start_s": 1.5, "end_s": 3.0, "padding_s": 0.5, "title": "Opening"})), 201, clip.clone())
        },
        ex("GET", "/v1/clips", &[], None, 200, list(clip.clone())),
        ex("GET", "/v1/clips/{id}", &["clip"], None, 200, clip),
        // Phase 5: highlights of an indexed asset (here without saving clips; `create` defaults to true).
        ex("POST", "/v1/assets/{id}/highlights", &["asset"], Some(json!({"queries": ["rocket launch", "crowd cheers"], "limit": 3, "create": false})), 200,
            json!({"asset_id": UUID, "queries": ["rocket launch", "crowd cheers"], "data": [{"query": "rocket launch", "revision_id": UUID, "segment": 2, "start_s": 4.0, "end_s": 6.0, "score": 0.71, "snippet": "and the rocket launches from the pad", "clip": null}], "created": 0, "warnings": []})),
        ex("DELETE", "/v1/clips/{id}", &["clip"], None, 200, json!({"id": UUID, "asset_id": UUID, "deleted": true})),
        // Phase 5: live streaming (the scenario's account has live on).
        Example {
            capture: &[("live", "/id")],
            ..ex("POST", "/v1/live-streams", &[], Some(json!({"name": "Launch keynote", "connection_id": "{conn}", "ladder": ["1080p", "720p", "480p"], "latency_mode": "low", "dvr_window_s": 1800, "record": true})), 201, live.clone())
        },
        ex("GET", "/v1/live-streams", &[], None, 200, list(live_view.clone())),
        ex("GET", "/v1/live-streams/{id}", &["live"], None, 200, live_view),
        ex("POST", "/v1/live-streams/{id}/rotate-key", &["live"], None, 200, live),
        ex("POST", "/v1/live-streams/{id}/playback-ids", &["live"], Some(json!({"policy": "signed"})), 201,
            json!({"id": "Lv2sK8pQ4mN7rT1xW9zB3cYd", "policy": "signed", "allowed_origins": [], "hls_url": "https://edge.example/Lv2sK8pQ4mN7rT1xW9zB3cYd.m3u8", "dash_url": "https://edge.example/Lv2sK8pQ4mN7rT1xW9zB3cYd.mpd", "created_at": TS})),
        // Phase 5: live clipping. Nothing is streaming in the scenario; while live this answers 201 with a Clip.
        ex("POST", "/v1/live-streams/{id}/clips", &["live"], Some(json!({"last_s": 30, "title": "That goal"})), 409,
            json!({"type": "urn:tessera:problem:live_clip.not_live", "title": "Not live", "status": 409, "code": "live_clip.not_live", "detail": "the stream has no session to clip yet"})),
        ex("GET", "/v1/live-streams/{id}/clips", &["live"], None, 200, json!({"data": [], "next_cursor": null})),
        ex("DELETE", "/v1/live-streams/{id}", &["live"], None, 200, json!({"id": UUID, "deleted": true})),
        ex("GET", "/v1/settings", &[], None, 200, json!({"tenant_id": UUID, "name": "Example Films", "superseded_grace_days": 7, "streaming_idle_days": null, "regions_allowed": []})),
        ex("PATCH", "/v1/settings", &[], Some(json!({"superseded_grace_days": 14, "streaming_idle_days": 60})), 200, json!({"tenant_id": UUID, "superseded_grace_days": 14, "streaming_idle_days": 60, "regions_allowed": []})),
        // With TESSERA_REGIONS=ap-south=ap-south-1;us-east=us-east-1 this lists both.
        ex("GET", "/v1/regions", &[], None, 200, json!({"region": null, "regions": []})),
        ex("GET", "/v1/origin-outages", &[], None, 200, json!({"data": [{"id": UUID, "connection_id": UUID, "provider": "s3", "source": "customer_storage", "state": "open",
            "provider_error": {"code": "connection.permission_denied", "message": "PermissionDenied (persistent) at read => S3Error { code: \"AccessDenied\" }"},
            "errors": 42, "started_at": TS, "last_seen_at": TS, "resolved_at": null}], "next_cursor": null})),
        ex("GET", "/v1/analytics/delivery", &[], None, 200, json!({"from": TS, "to": TS, "source": "postgres", "totals": {"sessions": 0, "p2p_bytes": 0, "http_bytes": 0, "p2p_share": null, "p2p_rejected": 0}, "by_cdn": []})),
        ex("GET", "/v1/analytics/views", &[], None, 200, json!({"from": TS, "to": TS, "source": "postgres", "views": {"sessions": 0, "watch_seconds": 0.0, "rebuffer_seconds": 0.0, "sessions_with_errors": 0}})),
        // The examples run without ClickHouse; with it this streams NDJSON rows such as
        // {"asset_id": "…", "session_id": "…", "started": "2026-12-13 09:00:00.000", "startup_ms": 640, …}.
        ex("GET", "/v1/analytics/export", &[], None, 503, json!({"type": "urn:tessera:problem:analytics.unavailable", "title": "Analytics store unavailable", "status": 503, "code": "analytics.unavailable", "detail": "exports read ClickHouse (TESSERA_CLICKHOUSE_URL)"})),
        ex("GET", "/v1/billing", &[], None, 200, json!({"plan": "free", "month": {"encoded_minutes": 0.1, "delivered_minutes": 0.0}, "limits": {"encoded_minutes": 1000.0, "delivered_minutes": 100000.0}, "stripe": {"configured": true}})),
        ex("POST", "/v1/billing/checkout", &[], Some(json!({"plan": "pro"})), 201, json!({"id": "cs_test_a1B2c3", "url": "https://checkout.stripe.com/c/pay/cs_test_a1B2c3"})),
        Example {
            capture: &[("google_state", "/authorize_url")],
            ..ex("POST", "/v1/connections/google/authorize", &[], Some(json!({"name": "My Drive"})), 200,
                json!({"authorize_url": "https://accounts.google.com/o/oauth2/v2/auth?client_id=…&scope=…drive.file&state=…", "redirect_uri": "https://api.example/oauth/google/callback", "scope": "https://www.googleapis.com/auth/drive.file", "oauth_client": "tessera", "expires_in": 600}))
        },
        ex("GET", "/v1/connections/{id}/picker", &["gdrive"], None, 200, json!({"access_token": "ya29.…", "developer_key": "AIza…", "app_id": "123456789012", "client_id": "…apps.googleusercontent.com", "scope": "https://www.googleapis.com/auth/drive.file"})),
        ex("DELETE", "/v1/playback-ids/{id}", &["pid"], None, 200, json!({"id": "Xb3kT9qLmN2pR7sV4wY6zA1c", "disabled_at": TS})),
        ex("DELETE", "/v1/assets/{id}", &["asset"], None, 202, json!({"id": UUID, "state": "deleting"})),
        ex("DELETE", "/v1/connections/{id}", &["conn2"], None, 200, json!({"id": UUID, "state": "deleted"})),
        ex("POST", "/v1/logout", &[], None, 204, Value::Null),
    ];
    // The connect flow's callback creates `{gdrive}` between authorize and picker
    // (the test runner does it; it is a browser redirect, not an API call).
    let logout = v.len() - 1;
    v.splice(logout..logout, cdn_examples());
    let logout = v.len() - 1;
    v.splice(logout..logout, security_examples());
    v.shrink_to_fit();
    v
}

/// Week 33: secret and data-key rotation, deletion on request. The account deletion
/// example stops at a refused confirmation: the scenario goes on with the account.
fn security_examples() -> Vec<Example> {
    let endpoint = json!({"id": UUID, "url": "https://example.com/tessera-webhooks", "event_types": [], "state": "active", "created_at": TS});
    vec![
        Example {
            capture: &[("wh2", "/id")],
            ..ex("POST", "/v1/webhook-endpoints", &[], Some(json!({"url": "{hook_url}", "event_types": ["asset.ready"]})), 201, {
                let mut e = endpoint.clone();
                e["secret"] = json!("whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw");
                e
            })
        },
        ex("POST", "/v1/webhook-endpoints/{id}/rotate-secret", &["wh2"], Some(json!({"overlap_s": 86400})), 200, {
            let mut e = endpoint;
            e["secret"] = json!("whsec_… (the new secret, shown once)");
            e["previous_secret_expires_at"] = json!(TS);
            e
        }),
        ex("POST", "/v1/account/rotate-data-key", &[], None, 200, json!({"rotated": true, "resealed": {"connections": 2, "webhook_secrets": 1, "cdn_keys": 0, "idempotent_responses": 0, "drm_keys": 0}})),
        ex("DELETE", "/v1/analytics/viewers/{viewer_id}", &["viewer"], None, 200, json!({"viewer_id": "3f9a1c2b7d4e8f0a1b2c3d4e5f6a7b8c", "sessions_deleted": 0, "deleted": true})),
        Example {
            capture: &[("deletion", "/deletion_id")],
            ..ex("POST", "/v1/account/delete", &[], None, 202, json!({"deletion_id": UUID, "confirmation": "Xk3pQ9mN2rT7", "expires_at": TS, "confirm": "POST /v1/account/delete/confirm with deletion_id, confirmation and your password"}))
        },
        // With the right code this answers 202 {receipt_id, receipt_token, receipt_url, state: "running"}.
        ex("POST", "/v1/account/delete/confirm", &[], Some(json!({"deletion_id": "{deletion}", "confirmation": "not-the-code", "password": "correct horse battery"})), 403,
            json!({"type": "urn:tessera:problem:account.confirmation_invalid", "title": "Confirmation failed", "status": 403, "code": "account.confirmation_invalid"})),
    ]
}

/// `/v1/cdns` (week 31).
fn cdn_examples() -> Vec<Example> {
    let health = json!({"state": "healthy", "probe_ok": true, "checked_at": TS, "latency_ms": 12, "consecutive_failures": 0, "error": null, "beacons": null, "beacon_errors": null, "throughput_kbps": null});
    let cdn = json!({"id": UUID, "name": "cdn-a", "base_url": "https://cdn-a.example.net", "token_type": "cat", "token_parameter": "cat", "priority": 1, "weight": 100, "enabled": true,
                     "keys": [{"kid": "ck_5f0e9a2b7c4d1e3f", "created_at": TS, "retire_at": null}], "health": health, "created_at": TS, "updated_at": TS});
    let with = |extra: Value| {
        let mut c = cdn.clone();
        for (k, v) in extra.as_object().unwrap() {
            c[k] = v.clone();
        }
        c
    };
    vec![
        Example {
            capture: &[("cdn", "/id")],
            ..ex("POST", "/v1/cdns", &[], Some(json!({"name": "cdn-a", "base_url": "https://cdn-a.example.net", "token_type": "cat", "priority": 1, "weight": 100})), 201,
                with(json!({"kid": "ck_5f0e9a2b7c4d1e3f", "key": "shown once: configure it in the CDN's token validation"})))
        },
        ex("GET", "/v1/cdns", &[], None, 200, json!({"data": [cdn.clone()], "next_cursor": null})),
        ex("GET", "/v1/cdns/{id}", &["cdn"], None, 200, cdn.clone()),
        ex("PATCH", "/v1/cdns/{id}", &["cdn"], Some(json!({"enabled": false})), 200, with(json!({"enabled": false, "health": {"state": "disabled"}}))),
        ex("POST", "/v1/cdns/{id}/rotate-key", &["cdn"], Some(json!({"grace_seconds": 3600})), 200,
            with(json!({"kid": "ck_0a1b2c3d4e5f6a7b", "key": "shown once", "keys": [{"kid": "ck_0a1b2c3d4e5f6a7b", "created_at": TS, "retire_at": null}, {"kid": "ck_5f0e9a2b7c4d1e3f", "created_at": TS, "retire_at": TS}]}))),
        ex("DELETE", "/v1/cdns/{id}", &["cdn"], None, 200, json!({"id": UUID, "name": "cdn-a", "deleted": true})),
    ]
}

/// Fill `{name}` placeholders in a JSON value from `vars`.
pub fn fill_json(v: &Value, vars: &std::collections::HashMap<String, String>) -> Value {
    match v {
        Value::String(s) => Value::String(fill_str(s, vars)),
        Value::Array(a) => Value::Array(a.iter().map(|x| fill_json(x, vars)).collect()),
        Value::Object(o) => Value::Object(o.iter().map(|(k, x)| (k.clone(), fill_json(x, vars))).collect()),
        other => other.clone(),
    }
}

pub fn fill_str(s: &str, vars: &std::collections::HashMap<String, String>) -> String {
    let mut out = s.to_string();
    for (k, val) in vars {
        out = out.replace(&format!("{{{k}}}"), val);
    }
    out
}

/// The path with its parameters filled, in order, from `fill`.
pub fn fill_path(path: &str, fill: &[&str], vars: &std::collections::HashMap<String, String>) -> String {
    let mut out = String::new();
    let mut rest = path;
    let mut names = fill.iter();
    while let Some(i) = rest.find('{') {
        let j = rest[i..].find('}').map(|j| i + j).unwrap_or(rest.len() - 1);
        out.push_str(&rest[..i]);
        let name = names.next().copied().unwrap_or("");
        out.push_str(vars.get(name).map(String::as_str).unwrap_or(name));
        rest = &rest[j + 1..];
    }
    out.push_str(rest);
    out
}
