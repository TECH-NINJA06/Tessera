//! API integration tests: real Postgres (tessera_db::testing), real conformance kit
//! against `fs` connections in temporary directories.

use std::time::{Duration, Instant};

use axum::Router;
use axum::body::{Body, to_bytes};
use axum::http::{Method, Request, StatusCode};
use serde_json::{Value, json};
use tessera_api::{ApiConfig, AppState, admin, router};
use tessera_core::vault::{KeyWrapper, MasterKey};
use std::sync::Arc;

use tessera_db::testing::TestDb;
use tessera_encode::probe::ProbeCommand;
use tessera_rangeproxy::ProxyConfig;
use tessera_workflow::{AssetJob, Deps, MediaConfig, Orchestrator};
use tower::ServiceExt;

struct Env {
    t: TestDb,
    app: Router,
    edge: Router,
    state: AppState,
    keys_b64: String,
}

/// Small chunks (8 s) so the ladder runs as several chunks on a short clip.
fn test_media() -> MediaConfig {
    let mut m = MediaConfig::default();
    m.plan.segments_per_chunk = 2;
    m.scratch_dir = std::env::temp_dir().join("tessera-test-scratch");
    m.chunk_parallelism = 2;
    m
}

enum Mode {
    None,
    Inline,
    Queue,
}

struct Tenant {
    token: String,
}

impl Env {
    async fn new(dev_mode: bool) -> Option<Env> {
        Self::with_engine(dev_mode, true).await
    }

    async fn with_engine(dev_mode: bool, engine: bool) -> Option<Env> {
        let (env, _, _) = Self::build(dev_mode, if engine { Mode::Inline } else { Mode::None }).await?;
        Some(env)
    }

    /// An API whose jobs go to a queue the test drains by hand, plus the worker
    /// dependencies to run the steps with.
    async fn with_queue() -> Option<(Env, tokio::sync::mpsc::UnboundedReceiver<AssetJob>, Arc<Deps>)> {
        let (env, rx, deps) = Self::build(true, Mode::Queue).await?;
        Some((env, rx.unwrap(), deps))
    }

    async fn build(
        dev_mode: bool,
        mode: Mode,
    ) -> Option<(Env, Option<tokio::sync::mpsc::UnboundedReceiver<AssetJob>>, Arc<Deps>)> {
        let t = TestDb::create().await?;
        let keys_b64 = MasterKey::generate_base64();
        let keys = KeyWrapper::Local(MasterKey::from_base64(&keys_b64).unwrap());
        let deps = Arc::new(Deps {
            db: t.db.clone(),
            keys: keys.clone(),
            probe: ProbeCommand::default(),
            proxy: ProxyConfig::default(),
            worker_id: "test".into(),
            media: test_media(),
        });
        let mut rx = None;
        let orchestrator = match mode {
            Mode::None => None,
            Mode::Inline => Some(Orchestrator::Inline(deps.clone())),
            Mode::Queue => {
                let (tx, r) = tokio::sync::mpsc::unbounded_channel();
                rx = Some(r);
                Some(Orchestrator::Queue(tx))
            }
        };
        let state = AppState::new(
            t.db.clone(),
            keys,
            ApiConfig {
                dev_mode,
                verify_timeout: Duration::from_secs(60),
                max_concurrent_verifications: 4,
                ..Default::default()
            },
            orchestrator,
        );
        Some((
            Env {
                edge: tessera_api::edge::router(state.clone()),
                state: state.clone(),
                app: router(state),
                t,
                keys_b64,
            },
            rx,
            deps,
        ))
    }

    async fn tenant(&self, name: &str) -> Tenant {
        let keys = KeyWrapper::Local(MasterKey::from_base64(&self.keys_b64).unwrap());
        let c = admin::create_tenant(&self.t.owner, &keys, name).await.unwrap();
        Tenant {
            token: format!("Bearer {}.{}", c.key_id, c.secret.expose()),
        }
    }

    async fn call(
        &self,
        auth: Option<&Tenant>,
        method: Method,
        path: &str,
        body: Option<Value>,
        idem: Option<&str>,
    ) -> (StatusCode, axum::http::HeaderMap, Value) {
        let mut req = Request::builder().method(method).uri(path);
        if let Some(t) = auth {
            req = req.header("authorization", &t.token);
        }
        if let Some(k) = idem {
            req = req.header("idempotency-key", k);
        }
        let req = match body {
            Some(b) => req
                .header("content-type", "application/json")
                .body(Body::from(b.to_string()))
                .unwrap(),
            None => req.body(Body::empty()).unwrap(),
        };
        let resp = self.app.clone().oneshot(req).await.unwrap();
        let status = resp.status();
        let headers = resp.headers().clone();
        let bytes = to_bytes(resp.into_body(), usize::MAX).await.unwrap();
        let v = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
        (status, headers, v)
    }

    /// Poll a connection until it leaves `verifying`.
    async fn settled(&self, t: &Tenant, id: &str) -> Value {
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            let (s, _, v) = self
                .call(Some(t), Method::GET, &format!("/v1/connections/{id}"), None, None)
                .await;
            assert_eq!(s, StatusCode::OK, "{v}");
            if v["state"] != "verifying" {
                return v;
            }
            assert!(Instant::now() < deadline, "verification did not finish: {v}");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
}

fn fs_body(name: &str, dir: &std::path::Path) -> Value {
    json!({"name": name, "provider": "fs", "path": dir.to_str().unwrap()})
}

#[tokio::test]
async fn auth_is_required_and_uniform() {
    let Some(env) = Env::new(true).await else { return };
    let (s, h, v) = env.call(None, Method::GET, "/v1/connections", None, None).await;
    assert_eq!(s, StatusCode::UNAUTHORIZED);
    assert_eq!(v["code"], "auth.missing_credentials");
    assert_eq!(h["content-type"], "application/problem+json");
    assert!(h.contains_key("www-authenticate"));

    let t = env.tenant("a").await;
    let wrong = Tenant {
        token: format!("{}x", t.token),
    };
    let unknown = Tenant {
        token: "Bearer ak_00000000000000000000.secret".into(),
    };
    for bad in [&wrong, &unknown] {
        let (s, _, v) = env.call(Some(bad), Method::GET, "/v1/connections", None, None).await;
        assert_eq!(s, StatusCode::UNAUTHORIZED);
        assert_eq!(v["code"], "auth.invalid_credentials");
    }
    let (s, _, v) = env.call(Some(&t), Method::GET, "/v1/connections", None, None).await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(v["data"], json!([]));
    // Unknown routes are problems too.
    let (s, _, v) = env.call(Some(&t), Method::GET, "/v2/nothing", None, None).await;
    assert_eq!((s, v["code"].as_str()), (StatusCode::NOT_FOUND, Some("resource.not_found")));
    env.t.cleanup().await;
}

#[tokio::test]
async fn fs_connection_passes_conformance() {
    let Some(env) = Env::new(true).await else { return };
    let t = env.tenant("a").await;
    let dir = tempfile::tempdir().unwrap();
    let (s, h, v) = env
        .call(Some(&t), Method::POST, "/v1/connections", Some(fs_body("local", dir.path())), None)
        .await;
    assert_eq!(s, StatusCode::CREATED, "{v}");
    assert_eq!(v["state"], "verifying");
    assert_eq!(v["root"], "tessera");
    assert_eq!(v["tier"], "C");
    let id = v["id"].as_str().unwrap().to_string();
    assert_eq!(h["location"], format!("/v1/connections/{id}"));

    let v = env.settled(&t, &id).await;
    assert_eq!(v["state"], "active", "{v:#}");
    assert_eq!(v["conformance"]["passed"], true);
    assert_eq!(v["conformance"]["profile"], "connect");
    assert!(v["capabilities"]["range_reads"]["declared"].as_bool().unwrap());
    assert!(v["verified_at"].is_string());
    // fs cannot prove the scope check: recorded as a warning, not a pass.
    let warnings = v["conformance"]["warnings"].as_array().unwrap();
    assert!(warnings.iter().any(|w| w.as_str().unwrap().starts_with("scope.outside_prefix")));
    // The kit cleaned up after itself, under the Tessera root only.
    let leftovers: Vec<_> = walk(dir.path());
    assert!(leftovers.iter().all(|p| p.starts_with("tessera")), "{leftovers:?}");

    let (s, _, health) = env
        .call(Some(&t), Method::GET, &format!("/v1/connections/{id}/health"), None, None)
        .await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(health["credentials"]["valid"], true);
    assert!(health["io"]["writes"].as_u64().unwrap() > 0, "{health}");
    env.t.cleanup().await;
}

fn walk(dir: &std::path::Path) -> Vec<String> {
    let mut out = vec![];
    let mut stack = vec![dir.to_path_buf()];
    while let Some(d) = stack.pop() {
        for e in std::fs::read_dir(&d).unwrap() {
            let p = e.unwrap().path();
            if p.is_dir() {
                stack.push(p.clone());
            } else {
                out.push(p.strip_prefix(dir).unwrap().to_string_lossy().replace('\\', "/"));
            }
        }
    }
    out
}

#[tokio::test]
async fn failed_verification_is_reported_without_secrets() {
    let Some(env) = Env::new(true).await else { return };
    let t = env.tenant("a").await;
    // Nothing listens on port 9: the roundtrip check fails.
    let body = json!({
        "name": "dead",
        "provider": "s3_compatible",
        "bucket": "media",
        "endpoint": "http://127.0.0.1:9",
        "credentials": {"access_key_id": "AKIATESTKEYID123", "secret_access_key": "TOPSECRETVALUE99"}
    });
    let (s, _, v) = env.call(Some(&t), Method::POST, "/v1/connections", Some(body), None).await;
    assert_eq!(s, StatusCode::CREATED, "{v}");
    let text = v.to_string();
    assert!(!text.contains("TOPSECRETVALUE99") && !text.contains("AKIATESTKEYID123"));
    let id = v["id"].as_str().unwrap().to_string();
    let v = env.settled(&t, &id).await;
    assert_eq!(v["state"], "failed", "{v:#}");
    assert_eq!(v["last_error"]["code"], "connection.conformance_failed");
    assert!(v["last_error"]["detail"].as_str().unwrap().contains("rw.roundtrip"));
    let text = v.to_string();
    assert!(!text.contains("TOPSECRETVALUE99") && !text.contains("AKIATESTKEYID123"), "{text}");

    // At rest the credentials are sealed, not plaintext.
    let sealed: Vec<u8> = tessera_db::sqlx::query_scalar("SELECT credentials FROM connections")
        .fetch_one(&env.t.owner)
        .await
        .unwrap();
    let hay = String::from_utf8_lossy(&sealed);
    assert!(!hay.contains("TOPSECRETVALUE99") && !hay.contains("AKIATESTKEYID123"));
    env.t.cleanup().await;
}

#[tokio::test]
async fn validation_errors_list_fields() {
    let Some(env) = Env::new(false).await else { return };
    let t = env.tenant("a").await;
    let (s, _, v) = env
        .call(
            Some(&t),
            Method::POST,
            "/v1/connections",
            Some(json!({"name": "x", "provider": "s3", "root": "/", "endpoint": "http://10.0.0.1"})),
            None,
        )
        .await;
    assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(v["code"], "connection.invalid_options");
    let fields: Vec<_> = v["errors"].as_array().unwrap().iter().map(|e| e["field"].as_str().unwrap()).collect();
    for f in ["root", "bucket", "credentials.access_key_id", "region", "endpoint"] {
        assert!(fields.contains(&f), "{f} missing from {fields:?}");
    }
    // fs is refused outside development mode.
    let dir = tempfile::tempdir().unwrap();
    let (s, _, v) = env
        .call(Some(&t), Method::POST, "/v1/connections", Some(fs_body("l", dir.path())), None)
        .await;
    assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY, "{v}");
    // Unknown fields and providers are refused, not ignored.
    let (s, _, v) = env
        .call(Some(&t), Method::POST, "/v1/connections", Some(json!({"name": "x", "provider": "s3", "credential_path": "/etc/passwd"})), None)
        .await;
    assert_eq!((s, v["code"].as_str()), (StatusCode::UNPROCESSABLE_ENTITY, Some("request.invalid_body")));
    let (s, _, _) = env
        .call(Some(&t), Method::POST, "/v1/connections", Some(json!({"name": "x", "provider": "dropbox"})), None)
        .await;
    assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY);
    env.t.cleanup().await;
}

#[tokio::test]
async fn tenants_cannot_see_each_other() {
    let Some(env) = Env::new(true).await else { return };
    let (a, b) = (env.tenant("a").await, env.tenant("b").await);
    let dir = tempfile::tempdir().unwrap();
    let (_, _, v) = env
        .call(Some(&a), Method::POST, "/v1/connections", Some(fs_body("local", dir.path())), None)
        .await;
    let id = v["id"].as_str().unwrap().to_string();
    for (m, p) in [
        (Method::GET, format!("/v1/connections/{id}")),
        (Method::GET, format!("/v1/connections/{id}/health")),
        (Method::POST, format!("/v1/connections/{id}/verify")),
        (Method::DELETE, format!("/v1/connections/{id}")),
    ] {
        let (s, _, v) = env.call(Some(&b), m.clone(), &p, None, None).await;
        assert_eq!(s, StatusCode::NOT_FOUND, "{m} {p}: {v}");
    }
    let (_, _, v) = env.call(Some(&b), Method::GET, "/v1/connections", None, None).await;
    assert_eq!(v["data"], json!([]));
    // B can use the same name.
    let (s, _, _) = env
        .call(Some(&b), Method::POST, "/v1/connections", Some(fs_body("local", dir.path())), None)
        .await;
    assert_eq!(s, StatusCode::CREATED);
    env.settled(&a, &id).await;
    env.t.cleanup().await;
}

#[tokio::test]
async fn names_delete_and_reverify() {
    let Some(env) = Env::new(true).await else { return };
    let t = env.tenant("a").await;
    let dir = tempfile::tempdir().unwrap();
    let (_, _, v) = env
        .call(Some(&t), Method::POST, "/v1/connections", Some(fs_body("local", dir.path())), None)
        .await;
    let id = v["id"].as_str().unwrap().to_string();
    let (s, _, v) = env
        .call(Some(&t), Method::POST, "/v1/connections", Some(fs_body("local", dir.path())), None)
        .await;
    assert_eq!((s, v["code"].as_str()), (StatusCode::CONFLICT, Some("connection.name_taken")));
    env.settled(&t, &id).await;

    let (s, _, v) = env
        .call(Some(&t), Method::POST, &format!("/v1/connections/{id}/verify"), Some(json!({"profile": "full"})), None)
        .await;
    assert_eq!(s, StatusCode::ACCEPTED, "{v}");
    let v = env.settled(&t, &id).await;
    assert_eq!(v["state"], "active", "{v:#}");
    assert_eq!(v["conformance"]["profile"], "full");

    let (s, _, v) = env.call(Some(&t), Method::DELETE, &format!("/v1/connections/{id}"), None, None).await;
    assert_eq!((s, v["state"].as_str()), (StatusCode::OK, Some("deleted")));
    let (s, _, _) = env.call(Some(&t), Method::GET, &format!("/v1/connections/{id}"), None, None).await;
    assert_eq!(s, StatusCode::NOT_FOUND);
    let (s, _, _) = env
        .call(Some(&t), Method::POST, "/v1/connections", Some(fs_body("local", dir.path())), None)
        .await;
    assert_eq!(s, StatusCode::CREATED);
    env.t.cleanup().await;
}

#[tokio::test]
async fn idempotency_keys_replay_and_refuse_reuse() {
    let Some(env) = Env::new(true).await else { return };
    let t = env.tenant("a").await;
    let body = json!({"name": "ci"});
    let (s1, h1, v1) = env
        .call(Some(&t), Method::POST, "/v1/api-keys", Some(body.clone()), Some("key-1"))
        .await;
    assert_eq!(s1, StatusCode::CREATED);
    assert!(!h1.contains_key("idempotent-replayed"));
    let (s2, h2, v2) = env
        .call(Some(&t), Method::POST, "/v1/api-keys", Some(body), Some("key-1"))
        .await;
    assert_eq!(s2, StatusCode::CREATED);
    assert_eq!(h2["idempotent-replayed"], "true");
    assert_eq!(v1, v2, "replay must return the same key, not create a second one");
    let (_, _, list) = env.call(Some(&t), Method::GET, "/v1/api-keys", None, None).await;
    assert_eq!(list["data"].as_array().unwrap().len(), 2, "default key + one");

    let (s, _, v) = env
        .call(Some(&t), Method::POST, "/v1/api-keys", Some(json!({"name": "other"})), Some("key-1"))
        .await;
    assert_eq!((s, v["code"].as_str()), (StatusCode::UNPROCESSABLE_ENTITY, Some("idempotency.key_reused")));

    // The new key works; once revoked it does not.
    let new = Tenant {
        token: format!("Bearer {}", v1["token"].as_str().unwrap()),
    };
    let (s, _, _) = env.call(Some(&new), Method::GET, "/v1/api-keys", None, None).await;
    assert_eq!(s, StatusCode::OK);
    let (s, _, _) = env
        .call(Some(&t), Method::DELETE, &format!("/v1/api-keys/{}", v1["id"].as_str().unwrap()), None, None)
        .await;
    assert_eq!(s, StatusCode::OK);
    let (s, _, _) = env.call(Some(&new), Method::GET, "/v1/api-keys", None, None).await;
    assert_eq!(s, StatusCode::UNAUTHORIZED);
    env.t.cleanup().await;
}

#[tokio::test]
async fn pagination_walks_every_row_once() {
    let Some(env) = Env::new(true).await else { return };
    let t = env.tenant("a").await;
    let dir = tempfile::tempdir().unwrap();
    let mut ids = vec![];
    for i in 0..5 {
        let (_, _, v) = env
            .call(Some(&t), Method::POST, "/v1/connections", Some(fs_body(&format!("c{i}"), dir.path())), None)
            .await;
        ids.push(v["id"].as_str().unwrap().to_string());
    }
    let mut seen = vec![];
    let mut cursor: Option<String> = None;
    loop {
        let path = match &cursor {
            Some(c) => format!("/v1/connections?limit=2&cursor={c}"),
            None => "/v1/connections?limit=2".to_string(),
        };
        let (s, _, v) = env.call(Some(&t), Method::GET, &path, None, None).await;
        assert_eq!(s, StatusCode::OK, "{v}");
        seen.extend(v["data"].as_array().unwrap().iter().map(|c| c["id"].as_str().unwrap().to_string()));
        match v["next_cursor"].as_str() {
            Some(c) => cursor = Some(c.to_string()),
            None => break,
        }
    }
    assert_eq!(seen, ids);
    let (s, _, v) = env.call(Some(&t), Method::GET, "/v1/connections?cursor=nope", None, None).await;
    assert_eq!((s, v["code"].as_str()), (StatusCode::BAD_REQUEST, Some("request.invalid_cursor")));
    for id in &ids {
        env.settled(&t, id).await;
    }
    env.t.cleanup().await;
}

/// Generate a short clip with ffmpeg; `None` when ffmpeg is not installed.
async fn make_clip(path: &std::path::Path, size: &str, rotate: Option<&str>) -> Option<()> {
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let mut cmd = tokio::process::Command::new("ffmpeg");
    cmd.args(["-v", "error", "-f", "lavfi", "-i", &format!("testsrc2=size={size}:rate=25:duration=3"),
              "-f", "lavfi", "-i", "sine=frequency=440:duration=3",
              "-c:v", "libx264", "-preset", "ultrafast", "-c:a", "aac", "-shortest"]);
    let ok = cmd.arg("-y").arg(path).status().await.ok()?.success();
    if !ok {
        return None;
    }
    // Rotation as a display matrix (ffmpeg >= 6 ignores the old `rotate` tag).
    // The angle is counter-clockwise: -90 is an iPhone portrait clip.
    if let Some(ccw) = rotate {
        let tmp = path.with_extension("rot.mp4");
        let ok = tokio::process::Command::new("ffmpeg")
            .args(["-v", "error", "-display_rotation", ccw, "-i"])
            .arg(path)
            .args(["-c", "copy", "-y"])
            .arg(&tmp)
            .status()
            .await
            .ok()?
            .success();
        std::fs::rename(&tmp, path).ok()?;
        ok.then_some(())
    } else {
        Some(())
    }
}

impl Env {
    async fn active_fs_connection(&self, t: &Tenant, dir: &std::path::Path) -> String {
        let (s, _, v) = self
            .call(Some(t), Method::POST, "/v1/connections", Some(fs_body("media", dir)), None)
            .await;
        assert_eq!(s, StatusCode::CREATED, "{v}");
        let id = v["id"].as_str().unwrap().to_string();
        assert_eq!(self.settled(t, &id).await["state"], "active");
        id
    }

    /// Poll an asset until its probe job finished (or the revision failed).
    async fn probed(&self, t: &Tenant, id: &str) -> Value {
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            let (s, _, v) = self.call(Some(t), Method::GET, &format!("/v1/assets/{id}"), None, None).await;
            assert_eq!(s, StatusCode::OK, "{v}");
            let jobs = &v["revisions"][0]["jobs"];
            let done = v["state"] == "failed"
                || jobs.as_array().is_some_and(|j| j.iter().any(|j| j["kind"] == "probe" && j["state"] != "running"));
            if done {
                return v;
            }
            assert!(Instant::now() < deadline, "probe did not finish: {v:#}");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
}

#[tokio::test]
async fn register_asset_probes_and_stores_metadata() {
    let Some(env) = Env::new(true).await else { return };
    let t = env.tenant("a").await;
    let dir = tempfile::tempdir().unwrap();
    let clip = dir.path().join("uploads/clip.mp4");
    if make_clip(&clip, "640x360", None).await.is_none() {
        eprintln!("SKIPPED: ffmpeg not available");
        return;
    }
    let conn = env.active_fs_connection(&t, dir.path()).await;
    let (s, h, v) = env
        .call(Some(&t), Method::POST, "/v1/assets", Some(json!({"connection_id": conn, "path": "/uploads/clip.mp4"})), None)
        .await;
    assert_eq!(s, StatusCode::CREATED, "{v}");
    assert_eq!(v["state"], "pending");
    assert_eq!(v["path"], "uploads/clip.mp4");
    let id = v["id"].as_str().unwrap().to_string();
    assert_eq!(h["location"], format!("/v1/assets/{id}"));
    assert_eq!(v["revisions"][0]["rungs_requested"], json!(["240p", "360p", "480p", "720p", "1080p"]));

    let v = env.probed(&t, &id).await;
    // Fast-start and the ladder follow the probe; any of these states is fine here.
    let st = v["state"].as_str().unwrap();
    assert!(["probing", "fast_start_ready", "encoding", "committed"].contains(&st), "{v:#}");
    assert!(v["error"].is_null(), "{v:#}");
    let m = &v["metadata"];
    assert_eq!(m["kind"], "video_and_audio");
    assert_eq!((m["video"]["width"].as_u64(), m["video"]["height"].as_u64()), (Some(640), Some(360)));
    assert!((v["duration_s"].as_f64().unwrap() - 3.0).abs() < 0.1, "{v:#}");
    let size = std::fs::metadata(&clip).unwrap().len();
    assert_eq!(v["source_version"]["size"].as_u64(), Some(size));
    let job = v["revisions"][0]["jobs"].as_array().unwrap().iter().find(|j| j["kind"] == "probe").unwrap().clone();
    assert_eq!((job["state"].as_str(), job["attempts"].as_i64()), (Some("succeeded"), Some(1)));
    let origin = job["detail"]["origin_bytes"].as_u64().unwrap();
    assert!(origin > 0 && origin <= size, "origin {origin} of {size}");

    let (_, _, list) = env.call(Some(&t), Method::GET, "/v1/assets", None, None).await;
    assert_eq!(list["data"][0]["id"], id);
    // The connection now has an asset and cannot be deleted.
    let (s, _, v) = env.call(Some(&t), Method::DELETE, &format!("/v1/connections/{conn}"), None, None).await;
    assert_eq!((s, v["code"].as_str()), (StatusCode::CONFLICT, Some("connection.in_use")));
    env.t.cleanup().await;
}

#[tokio::test]
async fn bad_sources_fail_with_reason_codes() {
    let Some(env) = Env::new(true).await else { return };
    let t = env.tenant("a").await;
    let dir = tempfile::tempdir().unwrap();
    let clip = dir.path().join("good.mp4");
    if make_clip(&clip, "320x240", Some("-90")).await.is_none() {
        eprintln!("SKIPPED: ffmpeg not available");
        return;
    }
    let bytes = std::fs::read(&clip).unwrap();
    std::fs::write(dir.path().join("truncated.mp4"), &bytes[..bytes.len().min(1500)]).unwrap();
    std::fs::write(dir.path().join("empty.mp4"), b"").unwrap();
    std::fs::write(dir.path().join("notes.txt"), b"definitely not a video file\n").unwrap();
    let conn = env.active_fs_connection(&t, dir.path()).await;

    let mut expect = vec![
        ("missing.mp4", "asset.source_not_found"),
        ("empty.mp4", "media.empty"),
        ("truncated.mp4", "media."),
        ("notes.txt", "media."),
    ];
    let mut ids = vec![];
    for (path, _) in &expect {
        let (s, _, v) = env
            .call(Some(&t), Method::POST, "/v1/assets", Some(json!({"connection_id": conn, "path": path})), None)
            .await;
        assert_eq!(s, StatusCode::CREATED, "{v}");
        ids.push(v["id"].as_str().unwrap().to_string());
    }
    for (id, (path, code)) in ids.iter().zip(expect.drain(..)) {
        let v = env.probed(&t, id).await;
        assert_eq!(v["state"], "failed", "{path}: {v:#}");
        let got = v["error"]["code"].as_str().unwrap();
        assert!(got.starts_with(code), "{path}: {got}");
        assert!(v["metadata"].is_null(), "{path}: rejected sources have no metadata");
    }

    // Rotation is applied to the display size (EC-M03).
    let (_, _, v) = env
        .call(Some(&t), Method::POST, "/v1/assets", Some(json!({"connection_id": conn, "path": "good.mp4"})), None)
        .await;
    let v = env.probed(&t, v["id"].as_str().unwrap()).await;
    let video = &v["metadata"]["video"];
    assert_eq!(video["rotation"], 90, "{v:#}");
    assert_eq!((video["display_width"].as_u64(), video["display_height"].as_u64()), (Some(240), Some(320)));
    env.t.cleanup().await;
}

#[tokio::test]
async fn asset_registration_is_validated() {
    let Some(env) = Env::new(true).await else { return };
    let (a, b) = (env.tenant("a").await, env.tenant("b").await);
    let dir = tempfile::tempdir().unwrap();
    let conn = env.active_fs_connection(&a, dir.path()).await;
    let post = |t: &'static str, body: Value| (t, body);
    let cases = [
        post("a", json!({"connection_id": conn, "path": "../etc/passwd"})),
        post("a", json!({"connection_id": conn, "path": "x.mp4", "storage_policy": "lazy"})),
        post("a", json!({"connection_id": conn, "path": "x.mp4", "rungs": ["4320p"]})),
        // Another tenant's connection is "no such connection".
        post("b", json!({"connection_id": conn, "path": "x.mp4"})),
    ];
    for (who, body) in cases {
        let t = if who == "a" { &a } else { &b };
        let (s, _, v) = env.call(Some(t), Method::POST, "/v1/assets", Some(body.clone()), None).await;
        assert_eq!((s, v["code"].as_str()), (StatusCode::UNPROCESSABLE_ENTITY, Some("asset.invalid")), "{body}: {v}");
    }
    // A connection that failed conformance cannot take assets.
    let body = json!({"name": "dead", "provider": "s3_compatible", "bucket": "media", "endpoint": "http://127.0.0.1:9",
                      "credentials": {"access_key_id": "AKIAX", "secret_access_key": "secretxx"}});
    let (_, _, v) = env.call(Some(&a), Method::POST, "/v1/connections", Some(body), None).await;
    let dead = v["id"].as_str().unwrap().to_string();
    env.settled(&a, &dead).await;
    let (s, _, v) = env
        .call(Some(&a), Method::POST, "/v1/assets", Some(json!({"connection_id": dead, "path": "x.mp4"})), None)
        .await;
    assert_eq!((s, v["code"].as_str()), (StatusCode::CONFLICT, Some("connection.not_active")));
    let (s, _, _) = env.call(Some(&b), Method::GET, "/v1/assets/00000000-0000-0000-0000-000000000000", None, None).await;
    assert_eq!(s, StatusCode::NOT_FOUND);
    env.t.cleanup().await;
}

#[tokio::test]
async fn no_engine_means_503() {
    let Some(env) = Env::with_engine(true, false).await else { return };
    let t = env.tenant("a").await;
    let dir = tempfile::tempdir().unwrap();
    let conn = env.active_fs_connection(&t, dir.path()).await;
    let (s, _, v) = env
        .call(Some(&t), Method::POST, "/v1/assets", Some(json!({"connection_id": conn, "path": "x.mp4"})), None)
        .await;
    assert_eq!((s, v["code"].as_str()), (StatusCode::SERVICE_UNAVAILABLE, Some("workflow.unavailable")));
    env.t.cleanup().await;
}


impl Env {
    async fn until_state(&self, t: &Tenant, id: &str, states: &[&str], secs: u64) -> Value {
        let deadline = Instant::now() + Duration::from_secs(secs);
        loop {
            let (_, _, v) = self.call(Some(t), Method::GET, &format!("/v1/assets/{id}"), None, None).await;
            if states.contains(&v["state"].as_str().unwrap_or("")) || v["state"] == "failed" {
                return v;
            }
            assert!(Instant::now() < deadline, "asset stuck: {v:#}");
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    }
}

fn ffprobe_frames(input: &str) -> u64 {
    let out = std::process::Command::new("ffprobe")
        .args(["-v", "error", "-select_streams", "v:0", "-count_frames", "-show_entries",
               "stream=nb_read_frames", "-of", "csv=p=0", input])
        .output()
        .unwrap();
    // HLS inputs print the count once per program and once per stream.
    let n = String::from_utf8_lossy(&out.stdout)
        .lines()
        .find_map(|l| l.trim().parse().ok())
        .unwrap_or(0);
    if n == 0 {
        eprintln!("ffprobe {input}: stdout={:?} stderr={}", String::from_utf8_lossy(&out.stdout), String::from_utf8_lossy(&out.stderr));
    }
    n
}

/// Serve a directory over HTTP (a stand-in for "any static file server").
async fn static_server(dir: std::path::PathBuf) -> String {
    use axum::extract::Path as AxPath;
    let app = axum::Router::new().route(
        "/{*path}",
        axum::routing::get(move |AxPath(p): AxPath<String>| {
            let dir = dir.clone();
            async move {
                match std::fs::read(dir.join(&p)) {
                    Ok(b) => (StatusCode::OK, b).into_response(),
                    Err(_) => StatusCode::NOT_FOUND.into_response(),
                }
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    format!("http://{addr}")
}

use axum::response::IntoResponse;

#[tokio::test]
async fn full_pipeline_commits_a_playable_revision() {
    let Some(env) = Env::new(true).await else { return };
    let t = env.tenant("a").await;
    let dir = tempfile::tempdir().unwrap();
    let clip = dir.path().join("in/talk.mp4");
    std::fs::create_dir_all(clip.parent().unwrap()).unwrap();
    let ok = tokio::process::Command::new("ffmpeg")
        .args(["-v", "error", "-f", "lavfi", "-i", "testsrc2=size=1280x720:rate=25:duration=20",
               "-f", "lavfi", "-i", "sine=frequency=330:duration=20",
               "-c:v", "libx264", "-preset", "ultrafast", "-c:a", "aac", "-shortest", "-y"])
        .arg(&clip)
        .status()
        .await
        .is_ok_and(|s| s.success());
    if !ok {
        eprintln!("SKIPPED: ffmpeg not available");
        return;
    }
    let conn = env.active_fs_connection(&t, dir.path()).await;
    let (s, _, v) = env
        .call(Some(&t), Method::POST, "/v1/assets", Some(json!({"connection_id": conn, "path": "in/talk.mp4"})), None)
        .await;
    assert_eq!(s, StatusCode::CREATED, "{v}");
    let id = v["id"].as_str().unwrap().to_string();

    // Week 7: fast-start first (may already be past it).
    let v = env.until_state(&t, &id, &["fast_start_ready", "encoding", "committed"], 120).await;
    assert_ne!(v["state"], "failed", "{v:#}");
    // Week 8: the ladder.
    let v = env.until_state(&t, &id, &["committed"], 300).await;
    assert_eq!(v["state"], "committed", "{v:#}");
    let rev = &v["revisions"][0];
    assert_eq!(rev["rungs_materialized"], json!(["240p", "360p", "480p", "720p"]), "1080p would upscale a 720p source");
    assert_eq!(rev["commit_generation"], 2);
    let kinds: Vec<&str> = rev["jobs"].as_array().unwrap().iter().map(|j| j["kind"].as_str().unwrap()).collect();
    for k in ["probe", "fast_start", "encode_chunk", "package"] {
        assert!(kinds.contains(&k), "{kinds:?}");
    }
    assert_eq!(kinds.iter().filter(|k| **k == "encode_chunk").count(), 3, "20 s in 8 s chunks");

    let rev_id = rev["id"].as_str().unwrap();
    let folder = dir.path().join("tessera").join(&id).join(rev_id);
    // The commit record is sealed and says generation 2.
    let record = std::fs::read(folder.join("tessera.json")).unwrap();
    let body = tessera_connector::commit::unseal(&record).unwrap();
    assert_eq!((body["generation"].as_u64(), body["state"].as_str()), (Some(2), Some("committed")));

    // Every object the index lists exists with the recorded size and SHA-256.
    let index: tessera_packager::manifest::Index =
        serde_json::from_slice(&std::fs::read(folder.join("index.json")).unwrap()).unwrap();
    let mut grids = vec![];
    for r in &index.renditions {
        let init = std::fs::read(folder.join(&r.init.path)).unwrap();
        assert_eq!(tessera_packager::sha256_hex(&init), r.init.sha256, "{}", r.init.path);
        for s in &r.segments {
            let b = std::fs::read(folder.join(&s.path)).unwrap();
            assert_eq!((b.len() as u64, tessera_packager::sha256_hex(&b)), (s.size, s.sha256.clone()), "{}", s.path);
        }
        if r.track.kind == tessera_packager::mp4::TrackKind::Video {
            grids.push((r.id.clone(), r.segments.iter().map(|s| (s.n, s.t, s.d)).collect::<Vec<_>>()));
            // Each rung decodes to every frame of the source.
            let playlist = folder.join(format!("hls/{}/media.m3u8", r.id));
            assert_eq!(ffprobe_frames(playlist.to_str().unwrap()), 500, "{}", r.id);
        }
    }
    // ABR: every rung has the same segment grid.
    for (id, g) in &grids[1..] {
        assert_eq!(g, &grids[0].1, "{id} vs {}", grids[0].0);
    }
    assert!(index.renditions.iter().any(|r| r.id == "audio_128k"));
    assert!(index.renditions.iter().any(|r| r.id == "audio_64k"), "240p gets the 64 kbps track");

    let master = std::fs::read_to_string(folder.join("hls/master.m3u8")).unwrap();
    assert_eq!(master.matches("#EXT-X-STREAM-INF").count(), 4, "{master}");
    assert!(master.contains("AUDIO=\"64k\"\n240p/media.m3u8"), "{master}");
    // Thumbnails.
    assert!(folder.join("thumbs/poster.jpg").exists());
    assert!(folder.join("thumbs/sprite_001.jpg").exists());
    let vtt = std::fs::read_to_string(folder.join("thumbs/sprite.vtt")).unwrap();
    assert!(vtt.contains("sprite_001.jpg#xywh=0,0,160,90"), "{vtt}");

    // P4: the folder alone plays from a static file server.
    let base = static_server(folder.clone()).await;
    let url = format!("{base}/hls/720p/media.m3u8");
    let frames = tokio::task::spawn_blocking(move || ffprobe_frames(&url)).await.unwrap();
    assert_eq!(frames, 500);
    let mpd = std::fs::read_to_string(folder.join("dash/manifest.mpd")).unwrap();
    assert!(mpd.contains("<Representation id=\"720p\""));
    env.t.cleanup().await;
}


/// Week 10: a worker dies in the middle of the ladder. Readers keep seeing the
/// intact fast-start generation; the revision is found in flight, resumed, and
/// commits a playable generation 2. Then D0 loses the rows and is rebuilt from the
/// bucket.
#[tokio::test]
async fn crash_mid_ladder_recovers_and_d0_rebuilds() {
    use tessera_workflow::{media, recovery, steps};
    let Some((env, mut jobs, deps)) = Env::with_queue().await else { return };
    let t = env.tenant("a").await;
    let dir = tempfile::tempdir().unwrap();
    let clip = dir.path().join("in/crash.mp4");
    std::fs::create_dir_all(clip.parent().unwrap()).unwrap();
    let ok = tokio::process::Command::new("ffmpeg")
        .args(["-v", "error", "-f", "lavfi", "-i", "testsrc2=size=854x480:rate=25:duration=24",
               "-f", "lavfi", "-i", "sine=frequency=220:duration=24",
               "-c:v", "libx264", "-preset", "ultrafast", "-c:a", "aac", "-shortest", "-y"])
        .arg(&clip)
        .status()
        .await
        .is_ok_and(|s| s.success());
    if !ok {
        eprintln!("SKIPPED: ffmpeg not available");
        return;
    }
    let conn = env.active_fs_connection(&t, dir.path()).await;
    let (_, _, v) = env
        .call(Some(&t), Method::POST, "/v1/assets", Some(json!({"connection_id": conn, "path": "in/crash.mp4"})), None)
        .await;
    let asset = v["id"].as_str().unwrap().to_string();
    let job = jobs.recv().await.unwrap();

    assert!(steps::probe(&deps, &job, None).await.unwrap().accepted);
    media::fast_start(&deps, &job, None).await.unwrap();
    let folder = dir.path().join("tessera").join(&asset).join(job.revision_id.to_string());
    let gen1 = std::fs::read(folder.join("tessera.json")).unwrap();

    // Start the ladder and kill it once a chunk has landed.
    let (d2, j2) = (deps.clone(), job.clone());
    let ladder = tokio::spawn(async move { media::encode_ladder(&d2, &j2, None).await });
    let deadline = Instant::now() + Duration::from_secs(120);
    loop {
        let (_, _, v) = env.call(Some(&t), Method::GET, &format!("/v1/assets/{asset}"), None, None).await;
        let chunks = v["revisions"][0]["jobs"].as_array().unwrap().iter().filter(|j| j["kind"] == "encode_chunk").count();
        if chunks >= 1 {
            break;
        }
        assert!(Instant::now() < deadline && !ladder.is_finished(), "no chunk landed: {v:#}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    ladder.abort();
    let _ = ladder.await;

    // Crashed mid-ladder: still encoding, and readers see generation 1 untouched.
    let (_, _, v) = env.call(Some(&t), Method::GET, &format!("/v1/assets/{asset}"), None, None).await;
    assert_eq!(v["state"], "encoding", "{v:#}");
    assert_eq!(std::fs::read(folder.join("tessera.json")).unwrap(), gen1);
    let pending = recovery::in_flight(&deps.db).await.unwrap();
    assert!(pending.contains(&job), "{pending:?}");

    // Resume: the same step converges.
    media::encode_ladder(&deps, &job, None).await.unwrap();
    let (_, _, v) = env.call(Some(&t), Method::GET, &format!("/v1/assets/{asset}"), None, None).await;
    assert_eq!(v["state"], "committed", "{v:#}");
    assert!(!recovery::in_flight(&deps.db).await.unwrap().contains(&job));
    for rung in ["240p", "360p", "480p"] {
        let p = folder.join(format!("hls/{rung}/media.m3u8"));
        assert_eq!(ffprobe_frames(p.to_str().unwrap()), 600, "{rung}");
    }

    // D0 loses the asset; the bucket still has the committed revision.
    let tenant: uuid::Uuid = tessera_db::sqlx::query_scalar("SELECT tenant_id FROM assets")
        .fetch_one(&env.t.owner)
        .await
        .unwrap();
    let conn_id: uuid::Uuid = conn.parse().unwrap();
    for q in ["DELETE FROM jobs", "UPDATE assets SET current_revision_id = NULL", "DELETE FROM revisions", "DELETE FROM assets"] {
        tessera_db::sqlx::query(q).execute(&env.t.owner).await.unwrap();
    }
    let (s, _, _) = env.call(Some(&t), Method::GET, &format!("/v1/assets/{asset}"), None, None).await;
    assert_eq!(s, StatusCode::NOT_FOUND);
    let dry = recovery::rebuild_d0(&deps.db, &deps.keys, tenant, conn_id, false).await.unwrap();
    assert_eq!((dry.commits_found, dry.rebuilt), (1, 1));
    let applied = recovery::rebuild_d0(&deps.db, &deps.keys, tenant, conn_id, true).await.unwrap();
    assert_eq!(applied.rebuilt, 1);
    let (s, _, v) = env.call(Some(&t), Method::GET, &format!("/v1/assets/{asset}"), None, None).await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(v["state"], "committed", "{v:#}");
    assert_eq!(v["path"], "in/crash.mp4");
    assert_eq!(v["revisions"][0]["rungs_materialized"], json!(["240p", "360p", "480p"]));
    let again = recovery::rebuild_d0(&deps.db, &deps.keys, tenant, conn_id, true).await.unwrap();
    assert_eq!((again.already_in_d0, again.rebuilt), (1, 0));
    env.t.cleanup().await;
}


/// Week 11: signed playback through the edge; expired tokens rejected.
#[tokio::test]
async fn signed_playback_through_the_edge() {
    let Some(env) = Env::new(true).await else { return };
    let t = env.tenant("a").await;
    let dir = tempfile::tempdir().unwrap();
    let clip = dir.path().join("v.mp4");
    let ok = tokio::process::Command::new("ffmpeg")
        .args(["-v", "error", "-f", "lavfi", "-i", "testsrc2=size=640x360:rate=25:duration=12",
               "-f", "lavfi", "-i", "sine=frequency=500:duration=12",
               "-c:v", "libx264", "-preset", "ultrafast", "-c:a", "aac", "-shortest", "-y"])
        .arg(&clip)
        .status()
        .await
        .is_ok_and(|s| s.success());
    if !ok {
        eprintln!("SKIPPED: ffmpeg not available");
        return;
    }
    let conn = env.active_fs_connection(&t, dir.path()).await;
    let (_, _, v) = env.call(Some(&t), Method::POST, "/v1/assets", Some(json!({"connection_id": conn, "path": "v.mp4"})), None).await;
    let asset = v["id"].as_str().unwrap().to_string();
    let (s, _, key) = env.call(Some(&t), Method::POST, "/v1/signing-keys", None, None).await;
    assert_eq!(s, StatusCode::CREATED, "{key}");
    let (kid, private) = (key["id"].as_str().unwrap().to_string(), key["private_key"].as_str().unwrap().to_string());
    let (s, _, pb) = env
        .call(Some(&t), Method::POST, "/v1/playback-ids", Some(json!({"asset_id": asset, "policy": "signed"})), None)
        .await;
    assert_eq!(s, StatusCode::CREATED, "{pb}");
    let pid = pb["id"].as_str().unwrap().to_string();

    // Serve the edge on a real port (ffprobe plays through it).
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let edge = env.edge.clone();
    tokio::spawn(async move { axum::serve(listener, edge).await.unwrap() });
    let http = reqwest::Client::new();
    let now = time::OffsetDateTime::now_utc().unix_timestamp();
    let sign = |sub: &str, aud: &str, exp: i64| {
        tessera_tokens::sign(&tessera_tokens::Claims { sub: sub.into(), aud: aud.into(), exp }, &kid, &private).unwrap()
    };

    // Not ready yet, or ready: wait for the fast-start generation at least.
    env.until_state(&t, &asset, &["fast_start_ready", "encoding", "committed"], 120).await;
    let v = env.until_state(&t, &asset, &["committed"], 300).await;
    assert_eq!(v["state"], "committed", "{v:#}");
    assert_eq!(v["playback_ids"][0]["id"], pid);

    let get = |url: String| {
        let http = http.clone();
        async move {
            let r = http.get(url).send().await.unwrap();
            let status = r.status().as_u16();
            let body = r.text().await.unwrap();
            (status, body)
        }
    };
    let (st, body) = get(format!("{base}/{pid}.m3u8")).await;
    assert_eq!(st, 403, "{body}");
    assert!(body.contains("token.missing"));

    let good = sign(&pid, "v", now + 600);
    let (st, master) = get(format!("{base}/{pid}.m3u8?token={good}")).await;
    assert_eq!(st, 200, "{master}");
    assert!(master.contains(&format!("/{pid}/hls/360p/media.m3u8?t=")), "{master}");
    // Plays end to end through the edge.
    let url = format!("{base}/{pid}.m3u8?token={good}");
    let frames = tokio::task::spawn_blocking(move || ffprobe_frames(&url)).await.unwrap();
    assert_eq!(frames, 300);

    // Rejections.
    let (st, body) = get(format!("{base}/{pid}.m3u8?token={}", sign(&pid, "v", now - 1))).await;
    assert_eq!(st, 403, "{body}");
    assert!(body.contains("token.expired"), "{body}");
    let (st, body) = get(format!("{base}/{pid}.m3u8?token={}", sign("someoneelse", "v", now + 600))).await;
    assert!(st == 403 && body.contains("token.wrong_subject"), "{body}");
    let (st, body) = get(format!("{base}/{pid}.m3u8?token={}", sign(&pid, "t", now + 600))).await;
    assert!(st == 403 && body.contains("token.wrong_subject"), "{body}");

    // A segment URL from the rewritten playlist works; a tampered token does not.
    let media_line = master.lines().find(|l| l.contains("/hls/240p/media.m3u8")).unwrap().to_string();
    let (st, media) = get(format!("{base}{media_line}")).await;
    assert_eq!(st, 200, "{media}");
    let seg = media.lines().find(|l| l.contains("seg_00001.m4s")).unwrap().to_string();
    let r = http.get(format!("{base}{seg}")).send().await.unwrap();
    assert_eq!(r.status(), 200);
    assert_eq!(r.headers()["cache-control"], "public, max-age=31536000, immutable");
    assert_eq!(r.headers()["content-type"], "video/iso.segment");
    let tampered = seg.replacen("?t=", "?t=0", 1);
    assert_eq!(get(format!("{base}{tampered}")).await.0, 403);
    // Only playlist-tree objects are served.
    let tok = seg.split("?t=").nth(1).unwrap();
    assert_eq!(get(format!("{base}/{pid}/index.json?t={tok}")).await.0, 404);
    assert_eq!(get(format!("{base}/{pid}/tessera.json?t={tok}")).await.0, 404);

    // Thumbnails take an `aud: t` token.
    let r = http.get(format!("{base}/{pid}/thumbnail.jpg?token={}", sign(&pid, "t", now + 60))).send().await.unwrap();
    assert_eq!((r.status().as_u16(), r.headers()["content-type"].to_str().unwrap()), (200, "image/jpeg"));
    let (st, vtt) = get(format!("{base}/{pid}/storyboard.vtt?token={}", sign(&pid, "t", now + 60))).await;
    assert_eq!(st, 200);
    let sprite = vtt.lines().find(|l| l.contains("sprite_001.jpg")).unwrap();
    let sprite_url = sprite.split('#').next().unwrap();
    assert_eq!(get(format!("{base}{sprite_url}")).await.0, 200, "{sprite}");

    // A public playback id needs no token; origin lists are enforced.
    let (_, _, public) = env
        .call(Some(&t), Method::POST, "/v1/playback-ids",
              Some(json!({"asset_id": asset, "policy": "public", "allowed_origins": ["https://app.example"]})), None)
        .await;
    let ppid = public["id"].as_str().unwrap();
    let r = http.get(format!("{base}/{ppid}.m3u8")).header("origin", "https://app.example").send().await.unwrap();
    assert_eq!(r.status(), 200);
    assert_eq!(r.headers()["access-control-allow-origin"], "https://app.example");
    let r = http.get(format!("{base}/{ppid}.m3u8")).header("origin", "https://evil.example").send().await.unwrap();
    assert_eq!(r.status(), 403);

    // Revoking the key kills its tokens; disabling the id hides it.
    env.call(Some(&t), Method::DELETE, &format!("/v1/signing-keys/{kid}"), None, None).await;
    let (st, body) = get(format!("{base}/{pid}.m3u8?token={good}")).await;
    assert!(st == 403 && body.contains("token.unknown_key"), "{body}");
    env.call(Some(&t), Method::DELETE, &format!("/v1/playback-ids/{ppid}"), None, None).await;
    assert_eq!(get(format!("{base}/{ppid}.m3u8")).await.0, 404);
    env.t.cleanup().await;
}

async fn make_test_clip(path: &std::path::Path, seconds: u32, freq: u32) -> bool {
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    tokio::process::Command::new("ffmpeg")
        .args(["-v", "error", "-f", "lavfi", "-i", &format!("testsrc2=size=640x360:rate=25:duration={seconds}"),
               "-f", "lavfi", "-i", &format!("sine=frequency={freq}:duration={seconds}"),
               "-c:v", "libx264", "-preset", "ultrafast", "-c:a", "aac", "-shortest", "-y"])
        .arg(path)
        .status()
        .await
        .is_ok_and(|s| s.success())
}

/// Week 12: a tus upload over a link that drops mid-request resumes and completes.
#[tokio::test]
async fn tus_upload_survives_a_dropped_connection() {
    let Some(env) = Env::new(true).await else { return };
    let t = env.tenant("a").await;
    let dir = tempfile::tempdir().unwrap();
    let src = tempfile::tempdir().unwrap();
    let clip = src.path().join("clip.mp4");
    if !make_test_clip(&clip, 10, 440).await {
        eprintln!("SKIPPED: ffmpeg not available");
        return;
    }
    let data = std::fs::read(&clip).unwrap();
    let conn = env.active_fs_connection(&t, dir.path()).await;
    let (s, _, up) = env
        .call(Some(&t), Method::POST, "/v1/uploads",
              Some(json!({"connection_id": conn, "filename": "My Clip.mp4", "size": data.len()})), None)
        .await;
    assert_eq!(s, StatusCode::CREATED, "{up}");
    assert_eq!(up["path"].as_str().unwrap(), format!("tessera/uploads/{}/My_Clip.mp4", up["id"].as_str().unwrap()));

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let app = env.app.clone();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let url = format!("{base}{}", up["url"].as_str().unwrap());
    let http = reqwest::Client::new();
    let patch = |offset: usize, body: reqwest::Body| {
        http.patch(&url)
            .header("tus-resumable", "1.0.0")
            .header("content-type", "application/offset+octet-stream")
            .header("upload-offset", offset.to_string())
            .body(body)
            .send()
    };
    let head = || async {
        let r = http.head(&url).header("tus-resumable", "1.0.0").send().await.unwrap();
        assert_eq!(r.status(), 200);
        r.headers()["upload-offset"].to_str().unwrap().parse::<usize>().unwrap()
    };

    let third = data.len() / 3;
    let r = patch(0, reqwest::Body::from(data[..third].to_vec())).await.unwrap();
    assert_eq!(r.status(), 204);
    assert_eq!(r.headers()["upload-offset"].to_str().unwrap().parse::<usize>().unwrap(), third);

    // The link drops in the middle of the second request.
    let piece = bytes::Bytes::from(data[third..2 * third].to_vec());
    let flaky = futures::stream::iter(vec![
        Ok::<_, std::io::Error>(piece),
        Err(std::io::Error::new(std::io::ErrorKind::ConnectionReset, "link dropped")),
    ]);
    assert!(patch(third, reqwest::Body::wrap_stream(flaky)).await.is_err());
    // The server kept what arrived; a stale offset is refused with the real one.
    let mut offset = head().await;
    for _ in 0..50 {
        if offset > third {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
        offset = head().await;
    }
    assert!(offset >= third && offset <= 2 * third, "offset {offset}");
    let r = patch(0, reqwest::Body::from(vec![0u8; 10])).await.unwrap();
    assert_eq!(r.status(), 409);
    assert_eq!(r.headers()["upload-offset"].to_str().unwrap().parse::<usize>().unwrap(), offset);

    // Resume and finish.
    let r = patch(offset, reqwest::Body::from(data[offset..].to_vec())).await.unwrap();
    assert_eq!(r.status(), 204);
    let (_, _, up2) = env.call(Some(&t), Method::GET, &format!("/v1/uploads/{}", up["id"].as_str().unwrap()), None, None).await;
    assert_eq!(up2["state"], "completed", "{up2}");
    let stored = std::fs::read(dir.path().join(up["path"].as_str().unwrap())).unwrap();
    assert_eq!(tessera_packager::sha256_hex(&stored), tessera_packager::sha256_hex(&data), "uploaded bytes differ");
    // The upload became an asset and is processed.
    let asset = up2["asset_id"].as_str().unwrap().to_string();
    let v = env.until_state(&t, &asset, &["fast_start_ready", "encoding", "committed"], 120).await;
    assert_ne!(v["state"], "failed", "{v:#}");

    // A wrong capability is just "not found".
    let bad = url.replacen("?u=", "?u=0", 1);
    assert_eq!(http.head(&bad).send().await.unwrap().status(), 404);
    env.t.cleanup().await;
}

/// Week 12: replacing the source creates a new revision; the old one serves until
/// the new one commits.
#[tokio::test]
async fn replacing_the_source_creates_a_new_revision() {
    let Some(env) = Env::new(true).await else { return };
    let t = env.tenant("a").await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("show.mp4");
    if !make_test_clip(&path, 8, 300).await {
        eprintln!("SKIPPED: ffmpeg not available");
        return;
    }
    let conn = env.active_fs_connection(&t, dir.path()).await;
    let (_, _, v) = env.call(Some(&t), Method::POST, "/v1/assets", Some(json!({"connection_id": conn, "path": "show.mp4"})), None).await;
    let asset = v["id"].as_str().unwrap().to_string();
    let first = v["current_revision_id"].as_str().unwrap().to_string();
    assert_eq!(env.until_state(&t, &asset, &["committed"], 300).await["state"], "committed");

    let check_path = format!("/v1/assets/{asset}/check-source");
    let check = || env.call(Some(&t), Method::POST, &check_path, None, None);
    let (s, _, c) = check().await;
    assert_eq!((s, &c["changed"]), (StatusCode::OK, &json!(false)), "{c}");
    // Rewriting the same bytes moves the mtime only: the checksum probe says unchanged.
    let bytes = std::fs::read(&path).unwrap();
    tokio::time::sleep(Duration::from_millis(1100)).await;
    std::fs::write(&path, &bytes).unwrap();
    let (_, _, c) = check().await;
    assert_eq!(c["changed"], false, "{c}");

    // A different file at the same path is a change.
    let replacement = dir.path().join("tmp.mp4");
    assert!(make_test_clip(&replacement, 12, 600).await);
    std::fs::rename(&replacement, &path).unwrap();
    let (_, _, c) = check().await;
    assert_eq!(c["changed"], true, "{c}");
    let second = c["revision_id"].as_str().unwrap().to_string();
    assert_ne!(second, first);
    // Asking again while it runs returns the same revision.
    let (_, _, again) = check().await;
    assert_eq!(again["revision_id"], c["revision_id"]);

    // The asset keeps playing the first revision until the second commits.
    let (_, _, v) = env.call(Some(&t), Method::GET, &format!("/v1/assets/{asset}"), None, None).await;
    assert_eq!(v["current_revision_id"], first);
    let deadline = Instant::now() + Duration::from_secs(300);
    let v = loop {
        let (_, _, v) = env.call(Some(&t), Method::GET, &format!("/v1/assets/{asset}"), None, None).await;
        if v["current_revision_id"] == second {
            break v;
        }
        assert!(Instant::now() < deadline, "second revision never took over: {v:#}");
        tokio::time::sleep(Duration::from_millis(250)).await;
    };
    assert_eq!(v["state"], "committed");
    let states: Vec<(&str, &str)> = v["revisions"].as_array().unwrap().iter()
        .map(|r| (r["id"].as_str().unwrap(), r["state"].as_str().unwrap())).collect();
    assert!(states.contains(&(first.as_str(), "superseded")), "{states:?}");
    assert!((v["duration_s"].as_f64().unwrap() - 12.0).abs() < 0.2);
    env.t.cleanup().await;
}


/// Week 13: usage matches a hand count; delete removes only Tessera's folders;
/// retention purges superseded revisions after the grace period.
#[tokio::test]
async fn usage_delete_and_retention() {
    let Some(env) = Env::new(true).await else { return };
    let t = env.tenant("a").await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("in/a.mp4");
    if !make_test_clip(&path, 12, 350).await {
        eprintln!("SKIPPED: ffmpeg not available");
        return;
    }
    let conn = env.active_fs_connection(&t, dir.path()).await;
    let (_, _, v) = env.call(Some(&t), Method::POST, "/v1/assets", Some(json!({"connection_id": conn, "path": "in/a.mp4"})), None).await;
    let asset = v["id"].as_str().unwrap().to_string();
    let v = env.until_state(&t, &asset, &["committed"], 300).await;
    assert_eq!(v["state"], "committed");
    let rungs = v["revisions"][0]["rungs_materialized"].as_array().unwrap().len() as f64; // 240p, 360p

    // Play through the edge and count the bytes by hand.
    let (_, _, pb) = env.call(Some(&t), Method::POST, "/v1/playback-ids", Some(json!({"asset_id": asset, "policy": "public"})), None).await;
    let pid = pb["id"].as_str().unwrap().to_string();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let edge = env.edge.clone();
    tokio::spawn(async move { axum::serve(listener, edge).await.unwrap() });
    let http = reqwest::Client::new();
    let mut served = 0usize;
    let mut requests = 0usize;
    let master = http.get(format!("{base}/{pid}.m3u8")).send().await.unwrap().text().await.unwrap();
    served += master.len();
    requests += 1;
    let media_url = master.lines().find(|l| l.contains("/hls/360p/")).unwrap().to_string();
    let media = http.get(format!("{base}{media_url}")).send().await.unwrap().text().await.unwrap();
    served += media.len();
    requests += 1;
    for line in media.lines().filter(|l| l.starts_with('/')).chain(
        media.lines().filter_map(|l| l.split("URI=\"").nth(1).map(|u| u.trim_end_matches('"'))),
    ) {
        let b = http.get(format!("{base}{line}")).send().await.unwrap().bytes().await.unwrap();
        served += b.len();
        requests += 1;
    }

    let (s, _, u) = env.call(Some(&t), Method::GET, "/v1/usage", None, None).await;
    assert_eq!(s, StatusCode::OK, "{u}");
    let q = |kind: &str| {
        u["usage"].as_array().unwrap().iter().find(|l| l["kind"] == kind).map(|l| l["quantity"].as_f64().unwrap()).unwrap_or(0.0)
    };
    assert_eq!(q("delivery.bytes"), served as f64, "{u:#}");
    assert_eq!(q("delivery.requests"), requests as f64);
    let minutes = 12.0 / 60.0;
    assert!((q("encode.source_minutes") - minutes).abs() < 0.01, "{u:#}");
    assert!((q("encode.rendition_minutes") - minutes * rungs).abs() < 0.01, "{u:#}");
    // Bytes written = every object in the revision folder, plus the generation-1
    // manifests that generation 2 rewrote (master, media playlists, MPD, index).
    let folder = dir.path().join("tessera").join(&asset);
    let on_disk: u64 = walk(&folder).iter().map(|p| std::fs::metadata(folder.join(p)).unwrap().len()).sum();
    let written = q("storage.bytes_written") as u64;
    let rev_dir = folder.join(v["revisions"][0]["id"].as_str().unwrap());
    let manifests: u64 = ["hls/master.m3u8", "index.json", "dash/manifest.mpd", "hls/360p/media.m3u8", "hls/audio_128k/media.m3u8"]
        .iter()
        .map(|p| std::fs::metadata(rev_dir.join(p)).map(|m| m.len()).unwrap_or(0))
        .sum();
    assert!(written > on_disk && written - on_disk < manifests, "written {written}, on disk {on_disk}, manifests {manifests}");

    // Retention: a superseded revision is purged once the grace period (0 here) passes.
    let (_, _, st) = env.call(Some(&t), Method::PATCH, "/v1/settings", Some(json!({"superseded_grace_days": 0})), None).await;
    assert_eq!(st["superseded_grace_days"], 0, "{st}");
    let replacement = dir.path().join("in/b.mp4");
    assert!(make_test_clip(&replacement, 8, 700).await);
    std::fs::rename(&replacement, &path).unwrap();
    let (_, _, c) = env.call(Some(&t), Method::POST, &format!("/v1/assets/{asset}/check-source"), None, None).await;
    let second = c["revision_id"].as_str().unwrap().to_string();
    let first = v["revisions"][0]["id"].as_str().unwrap().to_string();
    let deadline = Instant::now() + Duration::from_secs(300);
    loop {
        let (_, _, v) = env.call(Some(&t), Method::GET, &format!("/v1/assets/{asset}"), None, None).await;
        if v["current_revision_id"] == second {
            break;
        }
        assert!(Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    assert!(folder.join(&first).exists());
    let report = tessera_api::janitor::run_once(&env.state).await.unwrap();
    assert_eq!(report.purged_revisions, 1);
    assert!(!folder.join(&first).exists(), "superseded revision folder must be purged");
    assert!(folder.join(&second).join("tessera.json").exists(), "current revision untouched");
    assert_eq!(tessera_api::janitor::run_once(&env.state).await.unwrap().purged_revisions, 0);

    // Delete: hidden at once; Tessera's folder goes; the source stays.
    let (s, _, _) = env.call(Some(&t), Method::DELETE, &format!("/v1/assets/{asset}"), None, None).await;
    assert_eq!(s, StatusCode::ACCEPTED);
    let (s, _, _) = env.call(Some(&t), Method::GET, &format!("/v1/assets/{asset}"), None, None).await;
    assert_eq!(s, StatusCode::NOT_FOUND);
    assert_eq!(http.get(format!("{base}/{pid}.m3u8")).send().await.unwrap().status(), 404);
    let deadline = Instant::now() + Duration::from_secs(30);
    while folder.exists() {
        assert!(Instant::now() < deadline, "asset folder not removed");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(path.exists(), "the source must never be deleted");
    // Usage survives the asset.
    let (_, _, u2) = env.call(Some(&t), Method::GET, "/v1/usage", None, None).await;
    assert!(u2["usage"].as_array().unwrap().iter().any(|l| l["kind"] == "delivery.bytes"));
    env.t.cleanup().await;
}
