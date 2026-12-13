//! API integration tests: real Postgres (tessera_db::testing), real conformance kit
//! against `fs` connections in temporary directories.

use std::collections::HashMap;

use futures::StreamExt;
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
    #[cfg(feature = "temporal")]
    Temporal(tessera_workflow::temporal::Starter),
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
        Self::build_with(dev_mode, mode, test_media()).await
    }

    async fn build_with(
        dev_mode: bool,
        mode: Mode,
        media: MediaConfig,
    ) -> Option<(Env, Option<tokio::sync::mpsc::UnboundedReceiver<AssetJob>>, Arc<Deps>)> {
        Self::build_full(dev_mode, mode, media, None, None).await
    }

    async fn build_full(
        dev_mode: bool,
        mode: Mode,
        media: MediaConfig,
        google: Option<tessera_api::GoogleConfig>,
        d3: Option<tessera_connector::d3::D3>,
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
            media,
            d3: d3.clone(),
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
            #[cfg(feature = "temporal")]
            Mode::Temporal(starter) => Some(Orchestrator::Temporal(starter)),
        };
        let state = AppState::new(
            t.db.clone(),
            keys,
            ApiConfig {
                dev_mode,
                verify_timeout: Duration::from_secs(300),
                max_concurrent_verifications: 4,
                google,
                d3,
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

    /// Poll a connection until it leaves `verifying` (real cloud drives take minutes).
    async fn settled(&self, t: &Tenant, id: &str) -> Value {
        let deadline = Instant::now() + Duration::from_secs(330);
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
        post("a", json!({"connection_id": conn, "path": "x.mp4", "storage_policy": "lazy", "demote_after_days": 0})),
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

    /// Wait until the current revision's materialized rungs are exactly `want`.
    async fn until_rungs(&self, t: &Tenant, id: &str, want: &[&str], secs: u64) -> Value {
        let deadline = Instant::now() + Duration::from_secs(secs);
        loop {
            let (_, _, v) = self.call(Some(t), Method::GET, &format!("/v1/assets/{id}"), None, None).await;
            if v["rungs_materialized"] == json!(want) {
                return v;
            }
            assert!(Instant::now() < deadline, "rungs never became {want:?}: {v:#}");
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    }
}

/// Encode a test clip of `seconds` with ffmpeg; `false` when ffmpeg is not available.
async fn make_av_clip(path: &std::path::Path, size: &str, seconds: u32) -> bool {
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    tokio::process::Command::new("ffmpeg")
        .args(["-v", "error", "-f", "lavfi", "-i", &format!("testsrc2=size={size}:rate=25:duration={seconds}"),
               "-f", "lavfi", "-i", &format!("sine=frequency=440:duration={seconds}"),
               "-c:v", "libx264", "-preset", "ultrafast", "-c:a", "aac", "-shortest", "-y"])
        .arg(path)
        .status()
        .await
        .is_ok_and(|s| s.success())
}

/// Serve the edge on a real port; returns its base URL.
async fn serve_edge(env: &Env) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let edge = env.edge.clone();
    tokio::spawn(async move { axum::serve(listener, edge).await.unwrap() });
    base
}

async fn http_text(url: &str) -> (u16, String) {
    let r = reqwest::get(url).await.unwrap();
    let status = r.status().as_u16();
    (status, r.text().await.unwrap())
}

/// Phase 2 week 18: a lazy asset writes only the 360p and 720p anchors; a session
/// that plays 720p gets 1080p built, three sessions get the rest. New rungs appear
/// only in sessions that start after them.
#[tokio::test]
async fn lazy_policy_builds_rungs_on_demand() {
    let Some(env) = Env::new(true).await else { return };
    let t = env.tenant("a").await;
    let dir = tempfile::tempdir().unwrap();
    if !make_av_clip(&dir.path().join("in/hd.mp4"), "1920x1080", 12).await {
        eprintln!("SKIPPED: ffmpeg not available");
        return;
    }
    let conn = env.active_fs_connection(&t, dir.path()).await;
    let (s, _, v) = env
        .call(Some(&t), Method::POST, "/v1/assets",
              Some(json!({"connection_id": conn, "path": "in/hd.mp4", "storage_policy": "lazy"})), None)
        .await;
    assert_eq!(s, StatusCode::CREATED, "{v}");
    assert_eq!(v["storage_policy"], "lazy");
    let id = v["id"].as_str().unwrap().to_string();
    // Nothing to add rungs to until the revision commits.
    let (s, _, e) = env.call(Some(&t), Method::POST, &format!("/v1/assets/{id}/rungs"), Some(json!({"rungs": ["1080p"]})), None).await;
    assert_eq!((s, e["code"].as_str()), (StatusCode::CONFLICT, Some("asset.not_ready")), "{e}");

    let v = env.until_state(&t, &id, &["committed"], 300).await;
    assert_eq!(v["state"], "committed", "{v:#}");
    assert_eq!(v["rungs_materialized"], json!(["360p", "720p"]), "anchors only");
    assert_eq!(v["rungs_pending"], json!(["240p", "480p", "1080p"]));
    let rev = v["revisions"][0]["id"].as_str().unwrap().to_string();
    let folder = dir.path().join("tessera").join(&id).join(&rev);
    let master = std::fs::read_to_string(folder.join("hls/master.m3u8")).unwrap();
    assert_eq!(master.matches("#EXT-X-STREAM-INF").count(), 2, "{master}");
    assert!(!folder.join("cmaf/1080p").exists() && !folder.join("cmaf/audio_64k").exists());

    let (_, _, pb) = env.call(Some(&t), Method::POST, "/v1/playback-ids", Some(json!({"asset_id": id, "policy": "public"}))
        , None).await;
    let pid = pb["id"].as_str().unwrap().to_string();
    let base = serve_edge(&env).await;

    // Session 1 starts on the anchors and plays the tallest one.
    let (st, master1) = http_text(&format!("{base}/{pid}.m3u8")).await;
    assert_eq!(st, 200, "{master1}");
    assert!(!master1.contains("/hls/1080p/"), "{master1}");
    let line720 = master1.lines().find(|l| l.contains("/hls/720p/media.m3u8")).unwrap().to_string();
    assert_eq!(http_text(&format!("{base}{line720}")).await.0, 200);

    // That builds 1080p, and only 1080p (the rungs above 720p), as generation 3.
    let v = env.until_rungs(&t, &id, &["360p", "720p", "1080p"], 300).await;
    let r = &v["revisions"][0];
    assert_eq!((r["state"].as_str(), r["commit_generation"].as_i64()), (Some("committed"), Some(3)), "{v:#}");
    let job = r["jobs"].as_array().unwrap().iter().find(|j| j["kind"] == "materialize").unwrap();
    assert_eq!(job["state"], "succeeded", "{job:#}");
    assert_eq!(job["detail"]["added"], json!(["1080p"]), "{job:#}");
    assert!(job["detail"]["reason"].as_str().unwrap().contains("720p"), "{job:#}");
    let record = tessera_connector::commit::unseal(&std::fs::read(folder.join("tessera.json")).unwrap()).unwrap();
    assert_eq!((record["generation"].as_u64(), record["state"].as_str()), (Some(3), Some("committed")));

    // Session 1 keeps its ladder (its playlists still play); a new session sees 1080p.
    assert_eq!(http_text(&format!("{base}{line720}")).await.0, 200);
    let (_, master2) = http_text(&format!("{base}/{pid}.m3u8")).await;
    assert!(master2.contains("/hls/1080p/media.m3u8"), "{master2}");
    assert_eq!(master2.matches("#EXT-X-STREAM-INF").count(), 3, "{master2}");

    // Three sessions within 24 h build the remaining rungs.
    for _ in 0..2 {
        assert_eq!(http_text(&format!("{base}/{pid}.m3u8")).await.0, 200);
    }
    let v = env.until_rungs(&t, &id, &["240p", "360p", "480p", "720p", "1080p"], 300).await;
    assert_eq!(v["revisions"][0]["commit_generation"], 4, "{v:#}");
    assert_eq!(v["rungs_pending"], json!([]));

    // Every rung decodes every frame on one segment grid.
    let index: tessera_packager::manifest::Index =
        serde_json::from_slice(&std::fs::read(folder.join("index.json")).unwrap()).unwrap();
    let grid = |id: &str| {
        index.renditions.iter().find(|r| r.id == id).unwrap().segments.iter().map(|s| (s.n, s.t, s.d)).collect::<Vec<_>>()
    };
    for rung in ["240p", "480p", "1080p"] {
        assert_eq!(grid(rung), grid("360p"), "{rung}");
        let p = folder.join(format!("hls/{rung}/media.m3u8"));
        assert_eq!(ffprobe_frames(p.to_str().unwrap()), 300, "{rung}");
    }
    let master = std::fs::read_to_string(folder.join("hls/master.m3u8")).unwrap();
    assert_eq!(master.matches("#EXT-X-STREAM-INF").count(), 5, "{master}");

    // Forcing a built rung is a no-op; a rung taller than the source is refused.
    let (s, _, e) = env.call(Some(&t), Method::POST, &format!("/v1/assets/{id}/rungs"), Some(json!({"rungs": ["1080p"]})), None).await;
    assert_eq!((s, e["state"].as_str()), (StatusCode::OK, Some("materialized")), "{e}");
    let (s, _, e) = env.call(Some(&t), Method::POST, &format!("/v1/assets/{id}/rungs"), Some(json!({"rungs": ["2160p"]})), None).await;
    assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY, "{e}");
    env.t.cleanup().await;
}

/// Phase 2 week 18: archive writes 360p only; a forced rung and the first play add
/// the rest; idle on-demand rungs are demoted, and their objects deleted a day later.
#[tokio::test]
async fn archive_policy_first_play_and_idle_demotion() {
    let Some(env) = Env::new(true).await else { return };
    let t = env.tenant("a").await;
    let dir = tempfile::tempdir().unwrap();
    if !make_av_clip(&dir.path().join("in/cam.mp4"), "1280x720", 8).await {
        eprintln!("SKIPPED: ffmpeg not available");
        return;
    }
    let conn = env.active_fs_connection(&t, dir.path()).await;
    let (s, _, e) = env
        .call(Some(&t), Method::POST, "/v1/assets",
              Some(json!({"connection_id": conn, "path": "in/cam.mp4", "storage_policy": "eager", "demote_after_days": 3})), None)
        .await;
    assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY, "demotion is for lazy and archive: {e}");
    let (s, _, v) = env
        .call(Some(&t), Method::POST, "/v1/assets",
              Some(json!({"connection_id": conn, "path": "in/cam.mp4", "storage_policy": "archive", "demote_after_days": 3})), None)
        .await;
    assert_eq!(s, StatusCode::CREATED, "{v}");
    let id = v["id"].as_str().unwrap().to_string();
    let v = env.until_state(&t, &id, &["committed"], 300).await;
    assert_eq!(v["rungs_materialized"], json!(["360p"]), "{v:#}");
    assert_eq!(v["rungs_pending"], json!(["240p", "480p", "720p"]));
    assert_eq!(v["demote_after_days"], 3);
    let rev = v["revisions"][0]["id"].as_str().unwrap().to_string();
    let folder = dir.path().join("tessera").join(&id).join(&rev);

    // Forced: 480p only.
    let (s, _, j) = env.call(Some(&t), Method::POST, &format!("/v1/assets/{id}/rungs"), Some(json!({"rungs": ["480p"]})), None).await;
    assert_eq!(s, StatusCode::ACCEPTED, "{j}");
    assert_eq!(j["rungs"], json!(["480p"]));
    let (s, _, busy) = env.call(Some(&t), Method::POST, &format!("/v1/assets/{id}/rungs"), Some(json!({"rungs": ["720p"]})), None).await;
    assert!(
        (s == StatusCode::CONFLICT && busy["code"] == "rungs.busy") || s == StatusCode::ACCEPTED,
        "one rung job at a time: {busy}"
    );
    if s == StatusCode::CONFLICT {
        env.until_rungs(&t, &id, &["360p", "480p"], 300).await;
    }

    // The first play builds everything still pending.
    let (_, _, pb) = env.call(Some(&t), Method::POST, "/v1/playback-ids", Some(json!({"asset_id": id, "policy": "public"})), None).await;
    let pid = pb["id"].as_str().unwrap().to_string();
    let base = serve_edge(&env).await;
    let deadline = Instant::now() + Duration::from_secs(300);
    let v = loop {
        // The edge caches the revision for up to 5 s: keep starting sessions until
        // one sees the pending rungs and the job lands.
        assert_eq!(http_text(&format!("{base}/{pid}.m3u8")).await.0, 200);
        let (_, _, v) = env.call(Some(&t), Method::GET, &format!("/v1/assets/{id}"), None, None).await;
        if v["rungs_materialized"] == json!(["240p", "360p", "480p", "720p"]) {
            break v;
        }
        assert!(Instant::now() < deadline, "first play did not build the rungs: {v:#}");
        tokio::time::sleep(Duration::from_secs(1)).await;
    };
    let gen_built = v["revisions"][0]["commit_generation"].as_i64().unwrap();
    assert!(gen_built >= 4, "{v:#}");
    assert!(folder.join("cmaf/720p").exists());

    // Nobody plays the on-demand rungs for longer than the idle period.
    tessera_db::sqlx::query("UPDATE rung_activity SET materialized_at = now() - interval '4 days', last_played_at = NULL")
        .execute(&env.t.owner)
        .await
        .unwrap();
    let report = tessera_api::janitor::run_once(&env.state).await.unwrap();
    assert_eq!(report.demotions_started, 1, "{report:?}");
    let v = env.until_rungs(&t, &id, &["360p"], 120).await;
    assert_eq!(v["revisions"][0]["commit_generation"], gen_built + 1, "{v:#}");
    let master = std::fs::read_to_string(folder.join("hls/master.m3u8")).unwrap();
    assert_eq!(master.matches("#EXT-X-STREAM-INF").count(), 1, "{master}");
    // Objects stay for sessions that started on the old ladder...
    assert!(folder.join("cmaf/720p").exists());
    let report = tessera_api::janitor::run_once(&env.state).await.unwrap();
    assert_eq!((report.demotions_started, report.demoted_rungs_deleted), (0, 0), "{report:?}");
    // ...and go a day after the demotion.
    tessera_db::sqlx::query("UPDATE rung_activity SET demoted_at = now() - interval '2 days'")
        .execute(&env.t.owner)
        .await
        .unwrap();
    let report = tessera_api::janitor::run_once(&env.state).await.unwrap();
    assert_eq!(report.demoted_rungs_deleted, 3, "{report:?}");
    for rung in ["240p", "480p", "720p"] {
        assert!(!folder.join(format!("cmaf/{rung}")).exists() && !folder.join(format!("hls/{rung}")).exists(), "{rung}");
    }
    assert!(folder.join("cmaf/360p/init.mp4").exists());
    assert_eq!(ffprobe_frames(folder.join("hls/360p/media.m3u8").to_str().unwrap()), 200);
    env.t.cleanup().await;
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


/// Week 6 ("workflow engine in place"): the job graph on a real Temporal server.
/// Needs `--features temporal` and `temporal server start-dev` on
/// TESSERA_TEST_TEMPORAL_URL (default 127.0.0.1:7233); skipped otherwise.
#[cfg(feature = "temporal")]
#[tokio::test]
async fn temporal_engine_runs_the_job_graph() {
    use tessera_workflow::temporal;
    let url: url::Url = std::env::var("TESSERA_TEST_TEMPORAL_URL")
        .unwrap_or_else(|_| "http://127.0.0.1:7233".into())
        .parse()
        .unwrap();
    // A private task queue: other test runs' workers must not take these jobs.
    let queue = format!("tessera-test-{}", tessera_core::ids::random_hex(6));
    let starter = match temporal::Starter::connect(url.clone(), "default", &queue).await {
        Ok(s) => s,
        Err(e) => {
            eprintln!("SKIPPED: no Temporal server at {url} ({e})");
            return;
        }
    };
    let Some((env, _, deps)) = Env::build(true, Mode::Temporal(starter)).await else { return };
    // The SDK's worker future is not Send: give it its own thread and runtime,
    // as the tessera-worker binary does. It ends with the test process.
    std::thread::spawn({
        let (deps, url, queue) = (deps.clone(), url.clone(), queue.clone());
        move || {
            let rt = tokio::runtime::Builder::new_multi_thread().enable_all().build().unwrap();
            let _ = rt.block_on(temporal::run_worker(deps, url, "default", &queue));
        }
    });
    let t = env.tenant("a").await;
    let dir = tempfile::tempdir().unwrap();
    if !make_test_clip(&dir.path().join("t.mp4"), 10, 440).await {
        eprintln!("SKIPPED: ffmpeg not available");
        return;
    }
    let conn = env.active_fs_connection(&t, dir.path()).await;
    let (s, _, v) = env.call(Some(&t), Method::POST, "/v1/assets", Some(json!({"connection_id": conn, "path": "t.mp4"})), None).await;
    assert_eq!(s, StatusCode::CREATED, "{v}");
    let asset = v["id"].as_str().unwrap().to_string();
    let rev = v["current_revision_id"].as_str().unwrap().to_string();
    let v = env.until_state(&t, &asset, &["committed"], 300).await;
    assert_eq!(v["state"], "committed", "{v:#}");
    // Every step ran as an activity of the revision's workflow.
    for j in v["revisions"][0]["jobs"].as_array().unwrap() {
        assert_eq!(j["state"], "succeeded", "{j}");
    }
    // (The owner pool: the app role sees nothing without a tenant set.)
    let wf: Vec<Option<String>> = tessera_db::sqlx::query_scalar("SELECT DISTINCT workflow_id FROM jobs")
        .fetch_all(&env.t.owner)
        .await
        .unwrap();
    assert_eq!(wf, vec![Some(format!("revision-{rev}"))]);
    // A duplicate start for the same revision is refused (one workflow per revision).
    let dup = tessera_workflow::temporal::Starter::connect(url, "default", &queue).await.unwrap();
    let job = AssetJob { tenant_id: Default::default(), asset_id: asset.parse().unwrap(), revision_id: rev.parse().unwrap() };
    assert!(dup.start(&job).await.is_err());
    env.t.cleanup().await;
}

/// Phase 2 week 18 on Temporal: a materialization fans its chunks out over every
/// worker (E2's "16 parallel chunks"). Two workers with one encode slot each share
/// a three-chunk 1080p rung; the commit reads their results from storage.
#[cfg(feature = "temporal")]
#[tokio::test]
async fn temporal_rung_chunks_fan_out_across_workers() {
    use tessera_workflow::temporal;
    let url: url::Url = std::env::var("TESSERA_TEST_TEMPORAL_URL")
        .unwrap_or_else(|_| "http://127.0.0.1:7233".into())
        .parse()
        .unwrap();
    let queue = format!("tessera-test-{}", tessera_core::ids::random_hex(6));
    let starter = match temporal::Starter::connect(url.clone(), "default", &queue).await {
        Ok(s) => s,
        Err(e) => {
            eprintln!("SKIPPED: no Temporal server at {url} ({e})");
            return;
        }
    };
    let Some((env, _, deps)) = Env::build(true, Mode::Temporal(starter)).await else { return };
    for name in ["w1", "w2"] {
        let mut media = test_media();
        media.chunk_parallelism = 1;
        let d = Arc::new(Deps {
            db: deps.db.clone(),
            keys: deps.keys.clone(),
            probe: ProbeCommand::default(),
            proxy: ProxyConfig::default(),
            worker_id: name.into(),
            media,
            d3: None,
        });
        let (url, queue) = (url.clone(), queue.clone());
        std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_multi_thread().enable_all().build().unwrap();
            let _ = rt.block_on(temporal::run_worker(d, url, "default", &queue));
        });
    }
    let t = env.tenant("a").await;
    let dir = tempfile::tempdir().unwrap();
    if !make_av_clip(&dir.path().join("in/hd.mp4"), "1920x1080", 20).await {
        eprintln!("SKIPPED: ffmpeg not available");
        return;
    }
    let conn = env.active_fs_connection(&t, dir.path()).await;
    let (s, _, v) = env
        .call(Some(&t), Method::POST, "/v1/assets",
              Some(json!({"connection_id": conn, "path": "in/hd.mp4", "storage_policy": "lazy"})), None)
        .await;
    assert_eq!(s, StatusCode::CREATED, "{v}");
    let id = v["id"].as_str().unwrap().to_string();
    let v = env.until_state(&t, &id, &["committed"], 300).await;
    assert_eq!(v["rungs_materialized"], json!(["360p", "720p"]), "{v:#}");
    let rev = v["current_revision_id"].as_str().unwrap().to_string();

    let (s, _, j) = env.call(Some(&t), Method::POST, &format!("/v1/assets/{id}/rungs"), Some(json!({"rungs": ["1080p"]})), None).await;
    assert_eq!(s, StatusCode::ACCEPTED, "{j}");
    let v = env.until_rungs(&t, &id, &["360p", "720p", "1080p"], 300).await;
    let job = v["revisions"][0]["jobs"].as_array().unwrap().iter().find(|j| j["kind"] == "materialize").unwrap().clone();
    assert_eq!(job["state"], "succeeded", "{job:#}");
    let workers = job["detail"]["chunk_workers"].as_object().unwrap_or_else(|| panic!("{job:#}"));
    assert_eq!(workers.values().map(|n| n.as_u64().unwrap()).sum::<u64>(), 3, "20 s in 8 s chunks: {job:#}");
    assert_eq!(workers.len(), 2, "both workers encoded chunks: {job:#}");
    // The rung plays every frame; the chunk results were cleaned up.
    let folder = dir.path().join("tessera").join(&id).join(&rev);
    assert_eq!(ffprobe_frames(folder.join("hls/1080p/media.m3u8").to_str().unwrap()), 500);
    assert!(std::fs::read_dir(folder.join("work")).map(|d| d.count() == 0).unwrap_or(true), "work/ left behind");
    env.t.cleanup().await;
}

/// Week 19 on Temporal: a Tier B revision's steps run on the worker that holds its D1
/// copy. Two workers with separate scratch disks; if fast-start or the ladder ran
/// on the other one, it would copy the source again (a second ingest attempt).
#[cfg(feature = "temporal")]
#[tokio::test]
async fn temporal_tier_b_steps_stay_with_the_d1_copy() {
    use tessera_workflow::temporal;
    let url: url::Url = std::env::var("TESSERA_TEST_TEMPORAL_URL")
        .unwrap_or_else(|_| "http://127.0.0.1:7233".into())
        .parse()
        .unwrap();
    let queue = format!("tessera-test-{}", tessera_core::ids::random_hex(6));
    let starter = match temporal::Starter::connect(url.clone(), "default", &queue).await {
        Ok(s) => s,
        Err(e) => {
            eprintln!("SKIPPED: no Temporal server at {url} ({e})");
            return;
        }
    };
    let Some((env, _, deps)) = Env::build(true, Mode::Temporal(starter)).await else { return };
    let scratch = tempfile::tempdir().unwrap();
    for name in ["w1", "w2"] {
        let mut media = test_media();
        media.scratch_dir = scratch.path().join(name);
        let d = Arc::new(Deps {
            db: deps.db.clone(),
            keys: deps.keys.clone(),
            probe: ProbeCommand::default(),
            proxy: ProxyConfig::default(),
            worker_id: name.into(),
            media,
            d3: None,
        });
        let (url, queue) = (url.clone(), queue.clone());
        std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_multi_thread().enable_all().build().unwrap();
            let _ = rt.block_on(temporal::run_worker(d, url, "default", &queue));
        });
    }
    let t = env.tenant("a").await;
    let dir = tempfile::tempdir().unwrap();
    if !make_av_clip(&dir.path().join("in/b.mp4"), "854x480", 16).await {
        eprintln!("SKIPPED: ffmpeg not available");
        return;
    }
    let mut body = fs_body("drive", dir.path());
    body["emulate_drive"] = json!(true);
    let (_, _, c) = env.call(Some(&t), Method::POST, "/v1/connections", Some(body), None).await;
    let conn = c["id"].as_str().unwrap().to_string();
    assert_eq!(env.settled(&t, &conn).await["state"], "active");
    let (s, _, v) = env.call(Some(&t), Method::POST, "/v1/assets", Some(json!({"connection_id": conn, "path": "in/b.mp4"})), None).await;
    assert_eq!(s, StatusCode::CREATED, "{v}");
    let id = v["id"].as_str().unwrap().to_string();
    let v = env.until_state(&t, &id, &["committed"], 300).await;
    assert_eq!(v["state"], "committed", "{v:#}");
    let jobs = v["revisions"][0]["jobs"].as_array().unwrap();
    let ingest: Vec<&Value> = jobs.iter().filter(|j| j["kind"] == "ingest").collect();
    assert_eq!(ingest.len(), 1);
    assert_eq!(ingest[0]["attempts"], 1, "one copy: every step ran where it was: {jobs:#?}");
    let rev = v["revisions"][0]["id"].as_str().unwrap();
    for w in ["w1", "w2"] {
        assert!(!scratch.path().join(w).join("d1").join(rev).exists(), "D1 released on {w}");
    }
    env.t.cleanup().await;
}

async fn ffmpeg_ok(args: &[&str]) -> bool {
    tokio::process::Command::new("ffmpeg")
        .args(["-v", "error", "-y"])
        .args(args)
        .status()
        .await
        .is_ok_and(|s| s.success())
}

fn ffprobe_entries(file: &std::path::Path, select: &str, entries: &str) -> String {
    let out = std::process::Command::new("ffprobe")
        .args(["-v", "error", "-select_streams", select, "-show_entries", entries, "-of", "csv=p=0"])
        .arg(file)
        .output()
        .unwrap();
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

/// EC-M04 (HDR), EC-M05 (audio only), EC-M06 (truncated), EC-M07 (alternate audio),
/// EC-M08 (captions).
#[tokio::test]
async fn media_edge_cases() {
    let Some(env) = Env::new(true).await else { return };
    let t = env.tenant("a").await;
    let dir = tempfile::tempdir().unwrap();
    let p = |n: &str| dir.path().join(n);
    std::fs::write(p("subs.srt"), "1\n00:00:01,000 --> 00:00:03,000\nBonjour\n\n2\n00:00:04,000 --> 00:00:06,000\nAu revoir\n").unwrap();
    let made = ffmpeg_ok(&[
        "-f", "lavfi", "-i", "testsrc2=size=640x360:rate=25:duration=8",
        "-f", "lavfi", "-i", "sine=frequency=300:duration=8",
        "-f", "lavfi", "-i", "sine=frequency=600:duration=8",
        "-i", p("subs.srt").to_str().unwrap(),
        "-map", "0", "-map", "1", "-map", "2", "-map", "3",
        "-c:v", "libx264", "-preset", "ultrafast", "-c:a", "aac", "-c:s", "mov_text",
        "-metadata:s:a:0", "language=eng", "-metadata:s:a:1", "language=spa", "-metadata:s:s:0", "language=fra",
        "-disposition:a:0", "default", "-disposition:a:1", "0",
        p("multi.mp4").to_str().unwrap(),
    ]).await;
    if !made {
        eprintln!("SKIPPED: ffmpeg not available");
        return;
    }
    assert!(ffmpeg_ok(&[
        "-f", "lavfi", "-i", "testsrc2=size=640x360:rate=25:duration=6",
        "-vf", "format=yuv420p10le,setparams=color_trc=smpte2084:color_primaries=bt2020:colorspace=bt2020nc",
        "-c:v", "libx264", "-preset", "ultrafast", "-profile:v", "high10",
        p("hdr.mp4").to_str().unwrap(),
    ]).await);
    assert!(ffmpeg_ok(&["-f", "lavfi", "-i", "sine=frequency=440:duration=9", "-c:a", "aac", p("audio.m4a").to_str().unwrap()]).await);
    assert!(ffmpeg_ok(&[
        "-f", "lavfi", "-i", "testsrc2=size=640x360:rate=25:duration=10",
        "-c:v", "libx264", "-preset", "ultrafast", "-movflags", "+faststart", p("whole.mp4").to_str().unwrap(),
    ]).await);
    let whole = std::fs::read(p("whole.mp4")).unwrap();
    std::fs::write(p("cut95.mp4"), &whole[..whole.len() * 95 / 100]).unwrap();
    std::fs::write(p("cut40.mp4"), &whole[..whole.len() * 40 / 100]).unwrap();

    let conn = env.active_fs_connection(&t, dir.path()).await;
    let mut ids = HashMap::new();
    for f in ["multi.mp4", "hdr.mp4", "audio.m4a", "cut95.mp4", "cut40.mp4"] {
        let (s, _, v) = env.call(Some(&t), Method::POST, "/v1/assets", Some(json!({"connection_id": conn, "path": f})), None).await;
        assert_eq!(s, StatusCode::CREATED, "{f}: {v}");
        ids.insert(f, v["id"].as_str().unwrap().to_string());
    }
    let folder = |f: &str, v: &Value| {
        dir.path().join("tessera").join(&ids[f]).join(v["current_revision_id"].as_str().unwrap())
    };

    // EC-M07 + EC-M08.
    let v = env.until_state(&t, &ids["multi.mp4"], &["committed"], 300).await;
    assert_eq!(v["state"], "committed", "{v:#}");
    let dirm = folder("multi.mp4", &v);
    let master = std::fs::read_to_string(dirm.join("hls/master.m3u8")).unwrap();
    assert!(master.contains("NAME=\"eng\",LANGUAGE=\"eng\",DEFAULT=YES"), "{master}");
    assert!(master.contains("NAME=\"spa\",LANGUAGE=\"spa\",DEFAULT=NO"), "{master}");
    assert!(master.contains("TYPE=SUBTITLES") && master.contains("LANGUAGE=\"fra\""), "{master}");
    let index: tessera_packager::manifest::Index = serde_json::from_slice(&std::fs::read(dirm.join("index.json")).unwrap()).unwrap();
    let cc = &index.captions[0];
    let vtt = std::fs::read_to_string(dirm.join(&cc.file.path)).unwrap();
    assert!(vtt.starts_with("WEBVTT") && vtt.contains("Bonjour") && vtt.contains("00:01.000 --> 00:03.000"), "{vtt}");
    let spa = index.renditions.iter().find(|r| r.language.as_deref() == Some("spa")).unwrap();
    assert_eq!(ffprobe_frames_audio(&dirm.join(format!("hls/{}/media.m3u8", spa.id))), true);
    let mpd = std::fs::read_to_string(dirm.join("dash/manifest.mpd")).unwrap();
    assert!(mpd.contains("lang=\"spa\"") && mpd.contains("text/vtt"), "{mpd}");

    // EC-M04: HDR in, tone-mapped SDR out with no HDR transfer left.
    let v = env.until_state(&t, &ids["hdr.mp4"], &["committed"], 300).await;
    assert_eq!(v["state"], "committed", "{v:#}");
    assert_eq!(v["metadata"]["video"]["hdr"], "pq");
    let dirh = folder("hdr.mp4", &v);
    let mut stitched = std::fs::read(dirh.join("cmaf/360p/init.mp4")).unwrap();
    stitched.extend(std::fs::read(dirh.join("cmaf/360p/seg_00001.m4s")).unwrap());
    std::fs::write(p("hdr_out.mp4"), &stitched).unwrap();
    assert_eq!(ffprobe_entries(&p("hdr_out.mp4"), "v:0", "stream=pix_fmt,color_transfer,color_primaries"), "yuv420p,bt709,bt709");

    // EC-M05: audio only plays as an audio variant.
    let v = env.until_state(&t, &ids["audio.m4a"], &["committed"], 300).await;
    assert_eq!(v["state"], "committed", "{v:#}");
    let master = std::fs::read_to_string(folder("audio.m4a", &v).join("hls/master.m3u8")).unwrap();
    assert!(master.contains("CODECS=\"mp4a.40.2\"") && !master.contains("RESOLUTION"), "{master}");
    assert_eq!(v["revisions"][0]["rungs_materialized"], json!([]));

    // EC-M06: 95% present plays (to the last decodable frame); 40% is refused.
    let v = env.until_state(&t, &ids["cut95.mp4"], &["committed"], 300).await;
    assert_eq!(v["state"], "committed", "{v:#}");
    let fs_job = v["revisions"][0]["jobs"].as_array().unwrap().iter().find(|j| j["kind"] == "fast_start").unwrap().clone();
    assert!(fs_job["detail"]["warnings"].to_string().contains("last decodable frame"), "{fs_job}");
    let v = env.until_state(&t, &ids["cut40.mp4"], &["committed"], 300).await;
    assert_eq!(v["state"], "failed", "{v:#}");
    let code = v["error"]["code"].as_str().unwrap();
    assert!(code == "media.truncated" || code.starts_with("media."), "{code}");
    env.t.cleanup().await;
}

fn ffprobe_frames_audio(playlist: &std::path::Path) -> bool {
    let out = std::process::Command::new("ffprobe")
        .args(["-v", "error", "-show_entries", "stream=codec_type", "-of", "csv=p=0"])
        .arg(playlist)
        .output()
        .unwrap();
    String::from_utf8_lossy(&out.stdout).contains("audio")
}

/// Uploads left open past their expiry are aborted by the janitor.
#[tokio::test]
async fn expired_uploads_are_aborted() {
    let Some(env) = Env::new(true).await else { return };
    let t = env.tenant("a").await;
    let dir = tempfile::tempdir().unwrap();
    let conn = env.active_fs_connection(&t, dir.path()).await;
    let (_, _, up) = env
        .call(Some(&t), Method::POST, "/v1/uploads", Some(json!({"connection_id": conn, "filename": "x.mp4", "size": 1000})), None)
        .await;
    let url = up["url"].as_str().unwrap().to_string();
    let id = up["id"].as_str().unwrap().to_string();
    let patch = Request::builder()
        .method(Method::PATCH)
        .uri(&url)
        .header("tus-resumable", "1.0.0")
        .header("content-type", "application/offset+octet-stream")
        .header("upload-offset", "0")
        .body(Body::from(vec![1u8; 100]))
        .unwrap();
    let r = env.app.clone().oneshot(patch).await.unwrap();
    assert_eq!(r.status(), StatusCode::NO_CONTENT);
    tessera_db::sqlx::query("UPDATE uploads SET expires_at = now() - interval '1 minute'")
        .execute(&env.t.owner)
        .await
        .unwrap();
    let report = tessera_api::janitor::run_once(&env.state).await.unwrap();
    assert_eq!(report.expired_uploads, 1);
    let (_, _, v) = env.call(Some(&t), Method::GET, &format!("/v1/uploads/{id}"), None, None).await;
    assert_eq!(v["state"], "expired", "{v}");
    let head = Request::builder().method(Method::HEAD).uri(&url).header("tus-resumable", "1.0.0").body(Body::empty()).unwrap();
    assert_eq!(env.app.clone().oneshot(head).await.unwrap().status(), StatusCode::GONE);
    env.t.cleanup().await;
}

/// Phase 1 acceptance (scaled down): "varied files (codecs, containers, rotations,
/// VFR, broken files) process with no worker crash; every rejection has a reason
/// code".
#[tokio::test]
async fn media_corpus() {
    let Some(env) = Env::new(true).await else { return };
    let t = env.tenant("a").await;
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path().to_path_buf();
    let src = |size: &str, rate: &str, secs: u32| format!("testsrc2=size={size}:rate={rate}:duration={secs}");
    let tone = |secs: u32| format!("sine=frequency=500:duration={secs}");
    // (file, ffmpeg args after -y, valid?)
    let mut cases: Vec<(&str, Vec<String>, bool)> = vec![];
    let mut add = |name: &'static str, args: Vec<String>, valid: bool| cases.push((name, args, valid));
    let av = |v: &str, a: &str, extra: &[&str]| {
        let mut x: Vec<String> = vec!["-f".into(), "lavfi".into(), "-i".into(), src("320x240", "25", 3), "-f".into(), "lavfi".into(), "-i".into(), tone(3)];
        x.extend(v.split(' ').map(String::from));
        x.extend(a.split(' ').map(String::from));
        x.extend(extra.iter().map(|s| s.to_string()));
        x.push("-shortest".into());
        x
    };
    add("h264_aac.mp4", av("-c:v libx264 -preset ultrafast", "-c:a aac", &[]), true);
    add("hevc_aac.mp4", av("-c:v libx265 -preset ultrafast -tag:v hvc1", "-c:a aac", &["-x265-params", "log-level=error"]), true);
    add("vp9_opus.webm", av("-c:v libvpx-vp9 -deadline realtime -cpu-used 8", "-c:a libopus", &[]), true);
    add("av1_opus.mkv", av("-c:v libaom-av1 -cpu-used 8 -crf 40", "-c:a libopus", &[]), true);
    add("mpeg2_ac3.ts", av("-c:v mpeg2video", "-c:a ac3", &[]), true);
    add("mpeg4_mp3.avi", av("-c:v mpeg4", "-c:a libmp3lame", &[]), true);
    add("prores_pcm.mov", av("-c:v prores_ks -profile:v 0", "-c:a pcm_s16le", &[]), true);
    add("dnxhr_pcm.mxf", av("-c:v dnxhd -profile:v dnxhr_lb -pix_fmt yuv422p", "-c:a pcm_s16le -ar 48000", &[]), true);
    add("ffv1_flac.mkv", av("-c:v ffv1", "-c:a flac", &[]), true);
    add("mjpeg_pcm.avi", av("-c:v mjpeg -q:v 5", "-c:a pcm_s16le", &[]), true);
    add("h264_aac.flv", av("-c:v libx264 -preset ultrafast", "-c:a aac -ar 44100", &[]), true);
    add("odd_321x241.mkv", vec!["-f".into(), "lavfi".into(), "-i".into(), src("321x241", "25", 3), "-c:v".into(), "ffv1".into()], true);
    add("fps120.mp4", vec!["-f".into(), "lavfi".into(), "-i".into(), src("320x240", "120", 3), "-c:v".into(), "libx264".into(), "-preset".into(), "ultrafast".into()], true);
    add("fps23976.mp4", vec!["-f".into(), "lavfi".into(), "-i".into(), src("320x240", "24000/1001", 3), "-c:v".into(), "libx264".into(), "-preset".into(), "ultrafast".into()], true);
    add("vfr.mkv", vec!["-f".into(), "lavfi".into(), "-i".into(), src("320x240", "30", 4), "-vf".into(), "select='not(mod(n\\,3))+lt(n\\,30)'".into(), "-fps_mode".into(), "vfr".into(), "-c:v".into(), "libx264".into(), "-preset".into(), "ultrafast".into()], true);
    add("surround_96k.mkv", vec!["-f".into(), "lavfi".into(), "-i".into(), src("320x240", "25", 3), "-f".into(), "lavfi".into(), "-i".into(), "sine=frequency=300:duration=3:sample_rate=96000".into(), "-af".into(), "pan=5.1|c0=c0|c1=c0|c2=c0|c3=c0|c4=c0|c5=c0".into(), "-c:v".into(), "libx264".into(), "-preset".into(), "ultrafast".into(), "-c:a".into(), "flac".into()], true);
    add("mono.mp3", vec!["-f".into(), "lavfi".into(), "-i".into(), tone(3), "-ac".into(), "1".into(), "-c:a".into(), "libmp3lame".into()], true);
    add("video_only.mp4", vec!["-f".into(), "lavfi".into(), "-i".into(), src("320x240", "25", 3), "-c:v".into(), "libx264".into(), "-preset".into(), "ultrafast".into()], true);
    add("hlg_hevc10.mp4", vec!["-f".into(), "lavfi".into(), "-i".into(), src("320x240", "25", 3), "-vf".into(), "format=yuv420p10le,setparams=color_trc=arib-std-b67:color_primaries=bt2020:colorspace=bt2020nc".into(), "-c:v".into(), "libx265".into(), "-preset".into(), "ultrafast".into(), "-x265-params".into(), "log-level=error".into(), "-tag:v".into(), "hvc1".into()], true);
    add("tiny_64.mp4", vec!["-f".into(), "lavfi".into(), "-i".into(), src("64x64", "25", 3), "-c:v".into(), "libx264".into(), "-preset".into(), "ultrafast".into()], true);
    add("portrait.mp4", vec!["-f".into(), "lavfi".into(), "-i".into(), src("360x640", "30", 3), "-c:v".into(), "libx264".into(), "-preset".into(), "ultrafast".into()], true);
    add("still.png", vec!["-f".into(), "lavfi".into(), "-i".into(), src("320x240", "1", 1), "-frames:v".into(), "1".into()], false);
    for (name, args, _) in &cases {
        let mut full: Vec<String> = vec!["-v".into(), "error".into(), "-y".into()];
        full.extend(args.iter().cloned());
        full.push(d.join(name).to_string_lossy().into_owned());
        let ok = tokio::process::Command::new("ffmpeg").args(&full).status().await.is_ok_and(|s| s.success());
        if !ok {
            eprintln!("SKIPPED: could not generate {name} (ffmpeg missing or encoder unavailable)");
            return;
        }
    }
    // Rotated: remux with a display matrix.
    assert!(ffmpeg_ok(&["-display_rotation", "90", "-i", d.join("h264_aac.mp4").to_str().unwrap(), "-c", "copy", d.join("rotated.mp4").to_str().unwrap()]).await);
    // Broken and hostile inputs.
    std::fs::write(d.join("empty.mp4"), b"").unwrap();
    std::fs::write(d.join("noise.mp4"), (0..200_000u32).map(|i| (i.wrapping_mul(2654435761) >> 13) as u8).collect::<Vec<_>>()).unwrap();
    std::fs::write(d.join("notes.mp4"), b"this is a text file, not a video\n").unwrap();
    let good = std::fs::read(d.join("h264_aac.mp4")).unwrap();
    std::fs::write(d.join("header_only.mp4"), &good[..500]).unwrap();
    std::fs::write(d.join("playlist.mp4"), b"#EXTM3U\n#EXT-X-TARGETDURATION:1\n#EXTINF:1,\nhttp://169.254.169.254/latest/meta-data\n#EXT-X-ENDLIST\n").unwrap();

    let mut expect: Vec<(String, bool)> = cases.iter().map(|(n, _, v)| (n.to_string(), *v)).collect();
    expect.push(("rotated.mp4".into(), true));
    for n in ["empty.mp4", "noise.mp4", "notes.mp4", "header_only.mp4", "playlist.mp4"] {
        expect.push((n.into(), false));
    }
    let conn = env.active_fs_connection(&t, &d).await;
    let mut ids = vec![];
    for (name, _) in &expect {
        let (s, _, v) = env.call(Some(&t), Method::POST, "/v1/assets", Some(json!({"connection_id": conn, "path": name})), None).await;
        assert_eq!(s, StatusCode::CREATED, "{name}: {v}");
        ids.push(v["id"].as_str().unwrap().to_string());
    }
    let mut report = vec![];
    for ((name, valid), id) in expect.iter().zip(&ids) {
        let v = env.until_state(&t, id, &["committed"], 900).await;
        let state = v["state"].as_str().unwrap_or("").to_string();
        let code = v["error"]["code"].as_str().unwrap_or("").to_string();
        report.push(format!("{name:<20} {state:<10} {code}"));
        if *valid {
            assert_eq!(state, "committed", "{name}: {v:#}");
            let rev = v["current_revision_id"].as_str().unwrap();
            let master = d.join("tessera").join(id).join(rev).join("hls/master.m3u8");
            assert!(master.exists(), "{name}");
        } else {
            assert_eq!(state, "failed", "{name}: {v:#}");
            assert!(code.starts_with("media.") || code.starts_with("asset."), "{name}: reason {code:?}");
        }
        assert_ne!(code, "job.failed", "{name}: a worker-level failure, not a media decision");
    }
    eprintln!("{}", report.join("\n"));
    env.t.cleanup().await;
}

/// Week 14 load check: the edge under concurrent playback traffic.
#[tokio::test]
async fn edge_under_load() {
    let Some(env) = Env::new(true).await else { return };
    let t = env.tenant("a").await;
    let dir = tempfile::tempdir().unwrap();
    if !make_test_clip(&dir.path().join("l.mp4"), 20, 440).await {
        eprintln!("SKIPPED: ffmpeg not available");
        return;
    }
    let conn = env.active_fs_connection(&t, dir.path()).await;
    let (_, _, v) = env.call(Some(&t), Method::POST, "/v1/assets", Some(json!({"connection_id": conn, "path": "l.mp4"}))
, None).await;
    let asset = v["id"].as_str().unwrap().to_string();
    assert_eq!(env.until_state(&t, &asset, &["committed"], 300).await["state"], "committed");
    let (_, _, pb) = env.call(Some(&t), Method::POST, "/v1/playback-ids", Some(json!({"asset_id": asset, "policy": "public"})), None).await;
    let pid = pb["id"].as_str().unwrap().to_string();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let edge = env.edge.clone();
    tokio::spawn(async move { axum::serve(listener, edge).await.unwrap() });
    let http = reqwest::Client::builder().pool_max_idle_per_host(64).build().unwrap();
    let master = http.get(format!("{base}/{pid}.m3u8")).send().await.unwrap().text().await.unwrap();
    let mut urls = vec![];
    for media in master.lines().filter(|l| l.starts_with('/')) {
        let text = http.get(format!("{base}{media}")).send().await.unwrap().text().await.unwrap();
        urls.push(media.to_string());
        urls.extend(text.lines().filter(|l| l.starts_with('/')).map(String::from));
        urls.extend(text.lines().filter_map(|l| l.split("URI=\"").nth(1)).map(|u| u.trim_end_matches('"').to_string()));
    }
    let total = 3000usize;
    let started = Instant::now();
    let results: Vec<(u16, Duration, usize)> = futures::stream::iter(0..total)
        .map(|i| {
            let (http, url) = (http.clone(), format!("{base}{}", urls[i % urls.len()]));
            async move {
                let t0 = Instant::now();
                let r = http.get(url).send().await.unwrap();
                let status = r.status().as_u16();
                let n = r.bytes().await.map(|b| b.len()).unwrap_or(0);
                (status, t0.elapsed(), n)
            }
        })
        .buffer_unordered(64)
        .collect()
        .await;
    let wall = started.elapsed().as_secs_f64();
    let errors = results.iter().filter(|r| r.0 != 200).count();
    let mut lat: Vec<f64> = results.iter().map(|r| r.1.as_secs_f64() * 1000.0).collect();
    lat.sort_by(f64::total_cmp);
    let bytes: usize = results.iter().map(|r| r.2).sum();
    eprintln!(
        "edge load: {total} requests over {} URLs, concurrency 64: {:.0} req/s, {:.1} MB/s, p50 {:.1} ms, p99 {:.1} ms, errors {errors}",
        urls.len(),
        total as f64 / wall,
        bytes as f64 / wall / 1e6,
        lat[lat.len() / 2],
        lat[lat.len() * 99 / 100]
    );
    assert_eq!(errors, 0);
    env.t.cleanup().await;
}

fn dir_bytes(p: &std::path::Path) -> u64 {
    let Ok(rd) = std::fs::read_dir(p) else { return 0 };
    rd.flatten()
        .map(|e| {
            let m = e.metadata().unwrap();
            if m.is_dir() { dir_bytes(&e.path()) } else { m.len() }
        })
        .sum()
}

/// E2 (spec: "How long does on-demand rung materialization take? 1 h source, 1080p
/// rung, 16 parallel chunks; rung committed within 5 min") and the lazy policy's
/// write-back ("about 1.8 GB per source hour"). Real pipeline, production chunking.
/// Run pinned to 8 logical processors (one c7i.2xlarge, per E3):
///
/// ```text
/// set TESSERA_E2_SOURCE=D:\tessera-media\e1\src\tears_of_steel_1080p.mov
/// set TESSERA_E2_WORK=D:\tessera-media\e2
/// start /affinity FF /wait /b <api test exe> e2_lazy_materialization --ignored --nocapture
/// ```
struct E2Setup {
    work: std::path::PathBuf,
    name: String,
    parallel: usize,
    preset: String,
}

/// Read the E2 settings and link the source into a fresh work folder.
fn e2_prepare() -> Option<(E2Setup, MediaConfig)> {
    let Ok(source) = std::env::var("TESSERA_E2_SOURCE") else {
        eprintln!("SKIPPED: set TESSERA_E2_SOURCE");
        return None;
    };
    let parallel: usize = std::env::var("TESSERA_E2_PARALLEL").ok().and_then(|v| v.parse().ok()).unwrap_or(1);
    let preset = std::env::var("TESSERA_E2_PRESET").unwrap_or_else(|_| "faster".into());
    let work = std::path::PathBuf::from(std::env::var("TESSERA_E2_WORK").unwrap_or_else(|_| "D:/tessera-media/e2".into()))
        .join(format!("run-{}", time::OffsetDateTime::now_utc().unix_timestamp()));
    std::fs::create_dir_all(work.join("in")).unwrap();
    let name = std::path::Path::new(&source).file_name().unwrap().to_string_lossy().into_owned();
    let linked = work.join("in").join(&name);
    if std::fs::hard_link(&source, &linked).is_err() {
        std::fs::copy(&source, &linked).unwrap();
    }
    let mut media = MediaConfig::default();
    media.scratch_dir = work.join("scratch");
    media.chunk_parallelism = parallel;
    media.ladder_preset = preset.clone();
    Some((E2Setup { work, name, parallel, preset }, media))
}

#[tokio::test]
#[ignore = "experiment: needs TESSERA_E2_SOURCE (a long 1080p source) and several minutes"]
async fn e2_lazy_materialization() {
    let Some((setup, media)) = e2_prepare() else { return };
    let Some((env, _, _)) = Env::build_with(true, Mode::Inline, media).await else { return };
    e2_measure(&env, &setup, 1, "inline: chunks in one worker process").await;
    env.t.cleanup().await;
}

/// E2 with chunk fan-out: `TESSERA_E2_WORKERS` lists CPU affinity masks (hex), one
/// `tessera-worker` process per mask, each with one encode slot (`--features temporal`,
/// a Temporal dev server, and a release `tessera-worker` built).
#[cfg(feature = "temporal")]
#[tokio::test]
#[ignore = "experiment: needs TESSERA_E2_SOURCE, TESSERA_E2_WORKERS and Temporal"]
async fn e2_fanout_materialization() {
    let Some((setup, media)) = e2_prepare() else { return };
    let masks: Vec<String> = std::env::var("TESSERA_E2_WORKERS")
        .unwrap_or_else(|_| "FF00,00FF".into())
        .split(',')
        .map(str::to_string)
        .collect();
    let url: url::Url = "http://127.0.0.1:7233".parse().unwrap();
    let queue = format!("tessera-e2-{}", tessera_core::ids::random_hex(6));
    let starter = tessera_workflow::temporal::Starter::connect(url.clone(), "default", &queue).await.expect("Temporal");
    let Some((env, _, _)) = Env::build_with(true, Mode::Temporal(starter), media).await else { return };
    // Next to this test binary: <target>/<profile>/deps/api-*.exe.
    let exe = std::env::current_exe().unwrap();
    let worker_exe = exe.parent().unwrap().parent().unwrap().join("tessera-worker.exe");
    assert!(worker_exe.exists(), "build it: cargo build --release -p tessera-workflow --features temporal --bin tessera-worker");
    let mut procs = vec![];
    for (i, mask) in masks.iter().enumerate() {
        // `start /affinity` pins the worker; its ffmpeg children inherit the mask.
        let child = std::process::Command::new("cmd")
            .args(["/c", "start", "", "/affinity", mask, "/b", "/wait"])
            .arg(&worker_exe)
            .args(["--task-queue", &queue, "--chunk-parallelism", "1"])
            .arg("--database-url")
            .arg(format!("postgres://tessera_app@127.0.0.1:55432/{}", env.t.name))
            .arg("--scratch-dir")
            .arg(setup.work.join(format!("scratch-w{i}")))
            .env("TESSERA_MASTER_KEY", &env.keys_b64)
            .stdout(std::fs::File::create(setup.work.join(format!("worker-{i}.log"))).unwrap())
            .stderr(std::process::Stdio::null())
            .spawn()
            .expect("start tessera-worker");
        procs.push(child);
    }
    e2_measure(&env, &setup, masks.len(), "temporal: one activity per chunk, one encode slot per worker").await;
    for p in procs {
        let _ = std::process::Command::new("taskkill").args(["/F", "/T", "/PID", &p.id().to_string()]).status();
    }
    env.t.cleanup().await;
}

async fn e2_measure(env: &Env, setup: &E2Setup, workers: usize, mode: &str) {
    let E2Setup { work, name, parallel, preset } = setup;
    let (work, parallel, preset) = (work.clone(), *parallel, preset.clone());
    let t = env.tenant("e2").await;
    let conn = env.active_fs_connection(&t, &work).await;
    let started = Instant::now();
    let (s, _, v) = env
        .call(Some(&t), Method::POST, "/v1/assets",
              Some(json!({"connection_id": conn, "path": format!("in/{name}"), "storage_policy": "lazy"})), None)
        .await;
    assert_eq!(s, StatusCode::CREATED, "{v}");
    let id = v["id"].as_str().unwrap().to_string();
    let v = env.until_state(&t, &id, &["committed"], 4 * 3600).await;
    assert_eq!(v["state"], "committed", "{v:#}");
    let ingest_s = started.elapsed().as_secs_f64();
    let duration_s = v["duration_s"].as_f64().unwrap();
    let rev = v["revisions"][0]["id"].as_str().unwrap().to_string();
    let folder = work.join("tessera").join(&id).join(&rev);
    let rung_bytes = |r: &str| dir_bytes(&folder.join("cmaf").join(r));
    let lazy_bytes = dir_bytes(&folder);
    eprintln!("ingest (lazy): {ingest_s:.0} s, {lazy_bytes} bytes, rungs {}", v["rungs_materialized"]);

    // The first session that plays 720p asks for 1080p.
    let (_, _, pb) = env.call(Some(&t), Method::POST, "/v1/playback-ids", Some(json!({"asset_id": id, "policy": "public"})), None).await;
    let pid = pb["id"].as_str().unwrap().to_string();
    let base = serve_edge(&env).await;
    let (_, master) = http_text(&format!("{base}/{pid}.m3u8")).await;
    let line720 = master.lines().find(|l| l.contains("/hls/720p/media.m3u8")).unwrap().to_string();
    let requested = Instant::now();
    assert_eq!(http_text(&format!("{base}{line720}")).await.0, 200);
    let v = env.until_rungs(&t, &id, &["360p", "720p", "1080p"], 4 * 3600).await;
    let committed_s = requested.elapsed().as_secs_f64();
    // When a new session first sees it (the edge caches a revision for up to 5 s).
    let visible_s = loop {
        let (_, m) = http_text(&format!("{base}/{pid}.m3u8")).await;
        if m.contains("/hls/1080p/") {
            break requested.elapsed().as_secs_f64();
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    };
    let job = v["revisions"][0]["jobs"].as_array().unwrap().iter().find(|j| j["kind"] == "materialize").unwrap().clone();
    let chunk_s: Vec<f64> = job["detail"]["chunk_encode_s"].as_array().unwrap().iter().map(|c| c[1].as_f64().unwrap()).collect();
    let job_s = job["detail"]["elapsed_s"].as_f64().unwrap();
    eprintln!("1080p: committed {committed_s:.1} s after the request; job {job_s:.1} s; {} chunks", chunk_s.len());

    // Two more sessions (three since the last commit) build the rest: the eager total.
    let mut sessions = 0;
    let v = loop {
        if sessions < 3 {
            assert_eq!(http_text(&format!("{base}/{pid}.m3u8")).await.0, 200);
            sessions += 1;
        }
        let (_, _, v) = env.call(Some(&t), Method::GET, &format!("/v1/assets/{id}"), None, None).await;
        if v["rungs_materialized"].as_array().is_some_and(|a| a.len() == 5) {
            break v;
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    };
    assert_eq!(v["rungs_pending"], json!([]));
    let all_bytes = dir_bytes(&folder);

    let mut sorted = chunk_s.clone();
    sorted.sort_by(f64::total_cmp);
    let pct = |q: f64| sorted[((sorted.len() - 1) as f64 * q).round() as usize];
    let chunk_media_s = 60.0;
    let overhead_s = committed_s - chunk_s.iter().sum::<f64>() / (parallel * workers) as f64;
    // E2's setup: a 1 h source in 60 s chunks over 16 parallel chunk encodes.
    let waves = (3600.0_f64 / chunk_media_s / 16.0).ceil();
    let projected_s = waves * pct(0.9) + overhead_s.max(0.0) * 3600.0 / duration_s;
    let hour = duration_s / 3600.0;
    let per_rung: serde_json::Map<String, Value> = ["240p", "360p", "480p", "720p", "1080p", "audio_128k"]
        .iter()
        .map(|r| (r.to_string(), json!(rung_bytes(r) as f64 / hour / 1e9)))
        .collect();
    let report = json!({
        "source": name,
        "mode": mode,
        "workers": workers,
        "chunk_workers": job["detail"]["chunk_workers"],
        "duration_s": duration_s,
        "preset": preset,
        "chunk_parallelism": parallel,
        "machine": "i7-13700HX pinned to 8 logical processors (4 P-cores): E3 measured this within 10% of a c7i.2xlarge",
        "ingest_lazy_s": ingest_s,
        "writeback_gb_per_source_hour": {
            "lazy_initial": lazy_bytes as f64 / hour / 1e9,
            "all_rungs": all_bytes as f64 / hour / 1e9,
            "saving": 1.0 - lazy_bytes as f64 / all_bytes as f64,
            "per_rung": per_rung,
        },
        "materialize_1080p": {
            "request_to_commit_s": committed_s,
            "request_to_new_session_s": visible_s,
            "job_elapsed_s": job_s,
            "chunks": chunk_s.len(),
            "chunk_encode_s": {"min": sorted[0], "median": pct(0.5), "p90": pct(0.9), "max": sorted[sorted.len() - 1]},
            "realtime_factor": duration_s / committed_s,
            "overhead_s": overhead_s,
        },
        "e2_projection": {
            "setup": "1 h source, 60 chunks, 16 parallel chunk encodes on 8 vCPU each",
            "waves": waves,
            "projected_s": projected_s,
            "target_s": 300,
            "pass": projected_s <= 300.0,
            "this_setup_projected_s": 3600.0 / (duration_s / committed_s),
        },
    });
    let out = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../experiments/E2-materialization/results");
    std::fs::create_dir_all(&out).unwrap();
    let stamp = time::OffsetDateTime::now_utc().unix_timestamp();
    std::fs::write(out.join(format!("e2-{stamp}.json")), serde_json::to_vec_pretty(&report).unwrap()).unwrap();
    eprintln!("{}", serde_json::to_string_pretty(&report).unwrap());
}

/// Phase 2 week 19 through drive emulation (a dev `fs` connection that behaves as
/// Tier B): the source is read once into D1, every step reads that copy, outputs are
/// one file per chunk with byte-range playlists, and the edge serves ranges.
#[tokio::test]
async fn drive_emulation_reads_once_and_writes_chunk_files() {
    let Some((env, _, deps)) = Env::build(true, Mode::Inline).await else { return };
    let t = env.tenant("a").await;
    let dir = tempfile::tempdir().unwrap();
    if !make_av_clip(&dir.path().join("in/drive.mp4"), "1280x720", 20).await {
        eprintln!("SKIPPED: ffmpeg not available");
        return;
    }
    let source_size = std::fs::metadata(dir.path().join("in/drive.mp4")).unwrap().len();
    let mut body = fs_body("drive", dir.path());
    body["emulate_drive"] = json!(true);
    let (s, _, c) = env.call(Some(&t), Method::POST, "/v1/connections", Some(body), None).await;
    assert_eq!(s, StatusCode::CREATED, "{c}");
    assert_eq!(c["tier"], "B");
    let conn = c["id"].as_str().unwrap().to_string();
    assert_eq!(env.settled(&t, &conn).await["state"], "active");

    // Tier B is read once: no lazy or archive, no Drive ids on a non-Drive connection.
    let (s, _, e) = env
        .call(Some(&t), Method::POST, "/v1/assets",
              Some(json!({"connection_id": conn, "path": "in/drive.mp4", "storage_policy": "lazy"})), None)
        .await;
    assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY, "{e}");
    let (s, _, e) = env
        .call(Some(&t), Method::POST, "/v1/assets",
              Some(json!({"connection_id": conn, "drive_file_id": "1bazFXxYRkDZt7T5Vk1Cz5Twyk2sRSfDF"})), None)
        .await;
    assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY, "{e}");
    let (s, _, v) = env
        .call(Some(&t), Method::POST, "/v1/assets", Some(json!({"connection_id": conn, "path": "in/drive.mp4"})), None)
        .await;
    assert_eq!(s, StatusCode::CREATED, "{v}");
    assert_eq!(v["storage_policy"], "eager", "Tier B defaults to eager");
    let id = v["id"].as_str().unwrap().to_string();
    let v = env.until_state(&t, &id, &["committed"], 300).await;
    assert_eq!(v["state"], "committed", "{v:#}");
    let rev = v["revisions"][0]["id"].as_str().unwrap().to_string();

    // One read of the whole source, before the probe; then D1 is released.
    let jobs = v["revisions"][0]["jobs"].as_array().unwrap();
    let ingest: Vec<&Value> = jobs.iter().filter(|j| j["kind"] == "ingest").collect();
    assert_eq!(ingest.len(), 1, "{jobs:#?}");
    assert_eq!(ingest[0]["state"], "succeeded");
    assert_eq!(ingest[0]["attempts"], 1);
    assert_eq!(ingest[0]["detail"]["provider_bytes_read"].as_u64(), Some(source_size), "{:#}", ingest[0]);
    assert!(!deps.media.scratch_dir.join("d1").join(&rev).exists(), "D1 copy released");

    // One file per chunk (2 segments of 4 s here), byte-range addressed.
    let folder = dir.path().join("tessera").join(&id).join(&rev);
    let names: Vec<String> = std::fs::read_dir(folder.join("cmaf/720p")).unwrap().map(|e| e.unwrap().file_name().into_string().unwrap()).collect();
    assert!(names.contains(&"chunk_00001.mp4".to_string()) && !names.iter().any(|n| n.starts_with("seg_")), "{names:?}");
    assert_eq!(names.iter().filter(|n| n.starts_with("chunk_")).count(), 3, "20 s in 8 s chunks: {names:?}");
    let media = std::fs::read_to_string(folder.join("hls/720p/media.m3u8")).unwrap();
    assert!(media.contains("#EXT-X-BYTERANGE:"), "{media}");
    for rung in ["240p", "360p", "720p"] {
        let p = folder.join(format!("hls/{rung}/media.m3u8"));
        assert_eq!(ffprobe_frames(p.to_str().unwrap()), 500, "{rung} plays from byte ranges");
    }

    // Through the edge: ranges of chunk files, and the whole thing plays.
    let (_, _, pb) = env.call(Some(&t), Method::POST, "/v1/playback-ids", Some(json!({"asset_id": id, "policy": "public"}))
        , None).await;
    let pid = pb["id"].as_str().unwrap().to_string();
    let base = serve_edge(&env).await;
    let (_, master) = http_text(&format!("{base}/{pid}.m3u8")).await;
    let line = master.lines().find(|l| l.contains("/hls/720p/media.m3u8")).unwrap().to_string();
    let (_, playlist) = http_text(&format!("{base}{line}")).await;
    let chunk = playlist.lines().find(|l| l.contains("chunk_00001.mp4")).unwrap().to_string();
    let r = reqwest::Client::new().get(format!("{base}{chunk}")).header("range", "bytes=0-99").send().await.unwrap();
    assert_eq!(r.status(), 206);
    assert!(r.headers()["content-range"].to_str().unwrap().starts_with("bytes 0-99/"));
    assert_eq!(r.bytes().await.unwrap().len(), 100);
    let url = format!("{base}/{pid}.m3u8");
    assert_eq!(tokio::task::spawn_blocking(move || ffprobe_frames(&url)).await.unwrap(), 500);
    let mpd = std::fs::read_to_string(folder.join("dash/manifest.mpd")).unwrap();
    assert!(mpd.contains("mediaRange="), "{mpd}");

    // The source was read once: rungs cannot be added later.
    let (s, _, e) = env.call(Some(&t), Method::POST, &format!("/v1/assets/{id}/rungs"), Some(json!({"rungs": ["480p"]})), None).await;
    assert_eq!((s, e["code"].as_str()), (StatusCode::CONFLICT, Some("rungs.read_once")), "{e}");
    env.t.cleanup().await;
}

/// Week 19 acceptance on real Google Drive: "A 10 GB Drive file processes with
/// exactly one full read, verified in provider logs". Needs `GDRIVE_*` in
/// secrets.local.env (a dedicated test account) and the file's id:
///
/// ```text
/// TESSERA_DRIVE_FILE_ID=<id> cargo test --release -p tessera-api --test api drive_real_read_once -- --ignored --nocapture
/// ```
#[tokio::test]
#[ignore = "acceptance: real Google Drive, ~1-2 h for 10 GB"]
async fn drive_real_read_once() {
    let Ok(file_id) = std::env::var("TESSERA_DRIVE_FILE_ID") else {
        eprintln!("SKIPPED: set TESSERA_DRIVE_FILE_ID");
        return;
    };
    let secrets = tessera_connector::config::Secrets::load(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../secrets.local.env"),
    )
    .unwrap();
    let (Some(id), Some(secret), Some(refresh)) =
        (secrets.get("GDRIVE_CLIENT_ID"), secrets.get("GDRIVE_CLIENT_SECRET"), secrets.get("GDRIVE_REFRESH_TOKEN"))
    else {
        eprintln!("SKIPPED: GDRIVE_* secrets not set");
        return;
    };
    let rungs: Vec<String> = std::env::var("TESSERA_DRIVE_RUNGS")
        .unwrap_or_else(|_| "360p,720p".into())
        .split(',')
        .map(str::to_string)
        .collect();
    let mut media = MediaConfig::default();
    media.scratch_dir = std::path::PathBuf::from(std::env::var("TESSERA_DRIVE_SCRATCH").unwrap_or_else(|_| "D:/tessera-media/drive-scratch".into()));
    let Some((env, _, _)) = Env::build_with(true, Mode::Inline, media).await else { return };
    let t = env.tenant("drive").await;
    let started = Instant::now();
    let (s, _, c) = env
        .call(Some(&t), Method::POST, "/v1/connections", Some(json!({
            "name": "drive", "provider": "gdrive", "root": "tessera-out",
            "credentials": {"refresh_token": refresh, "client_id": id, "client_secret": secret},
        })), None)
        .await;
    assert_eq!(s, StatusCode::CREATED, "{c}");
    let conn = c["id"].as_str().unwrap().to_string();
    let c = env.settled(&t, &conn).await;
    assert_eq!(c["state"], "active", "{c:#}");
    let (s, _, v) = env
        .call(Some(&t), Method::POST, "/v1/assets", Some(json!({"connection_id": conn, "drive_file_id": file_id, "rungs": rungs})), None)
        .await;
    assert_eq!(s, StatusCode::CREATED, "{v}");
    let asset = v["id"].as_str().unwrap().to_string();
    let v = env.until_state(&t, &asset, &["committed"], 6 * 3600).await;
    assert_eq!(v["state"], "committed", "{v:#}");
    let size = v["metadata"]["size_bytes"].as_u64();
    let jobs = v["revisions"][0]["jobs"].as_array().unwrap().clone();
    let ingest = jobs.iter().find(|j| j["kind"] == "ingest").unwrap().clone();
    eprintln!("{}", serde_json::to_string_pretty(&json!({"ingest": ingest, "jobs": jobs.iter().map(|j| json!({"kind": j["kind"], "state": j["state"], "attempts": j["attempts"]})).collect::<Vec<_>>()})).unwrap());
    let d = &ingest["detail"];
    let source = d["source_bytes"].as_u64().unwrap();
    assert_eq!(ingest["attempts"], 1, "one ingest attempt");
    assert_eq!(d["provider_bytes_read"].as_u64(), Some(source), "every byte read exactly once");
    assert_eq!(d["provider_read_requests"].as_u64(), Some(source.div_ceil(tessera_workflow::d1::PART)), "one request per part");
    assert_eq!(d["md5_verified"], true, "the copy matches Drive's md5Checksum");
    assert_eq!(jobs.iter().filter(|j| j["kind"] == "ingest").count(), 1);
    let report = json!({
        "file_id": file_id,
        "source_bytes": source,
        "probe_size_bytes": size,
        "rungs": v["rungs_materialized"],
        "elapsed_s": started.elapsed().as_secs_f64(),
        "ingest": ingest,
        "jobs": jobs,
    });
    let out = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../experiments/E7-drive-lock/results");
    std::fs::create_dir_all(&out).unwrap();
    let stamp = time::OffsetDateTime::now_utc().unix_timestamp();
    std::fs::write(out.join(format!("week19-read-once-{stamp}.json")), serde_json::to_vec_pretty(&report).unwrap()).unwrap();
    env.t.cleanup().await;
}


/// A fake Google: the OAuth token endpoint (code exchange and refresh).
#[derive(Default)]
struct FakeGoogle {
    verifiers: std::sync::Mutex<Vec<String>>,
}

async fn fake_google_token(
    axum::extract::State(g): axum::extract::State<Arc<FakeGoogle>>,
    axum::Form(f): axum::Form<std::collections::HashMap<String, String>>,
) -> axum::response::Response {
    let bad = |e: &str| (StatusCode::BAD_REQUEST, axum::Json(json!({"error": e}))).into_response();
    match f.get("grant_type").map(String::as_str) {
        Some("authorization_code") => {
            g.verifiers.lock().unwrap().push(f.get("code_verifier").cloned().unwrap_or_default());
            match (f.get("code").map(String::as_str), f.get("client_id").map(String::as_str)) {
                (Some("good-code"), Some("tessera-client.apps.googleusercontent.com")) => axum::Json(json!({
                    "access_token": "at", "refresh_token": "1//fake-refresh", "expires_in": 3599,
                    "scope": "https://www.googleapis.com/auth/drive.file"
                }))
                .into_response(),
                // The customer's own client, broader scope.
                (Some("customer-code"), Some("acme-client.apps.googleusercontent.com"))
                    if f.get("client_secret").map(String::as_str) == Some("acme-secret") =>
                {
                    axum::Json(json!({
                        "access_token": "at", "refresh_token": "1//acme-refresh", "expires_in": 3599,
                        "scope": "https://www.googleapis.com/auth/drive.readonly https://www.googleapis.com/auth/drive.file"
                    }))
                    .into_response()
                }
                _ => bad("invalid_grant"),
            }
        }
        Some("refresh_token") if f.get("refresh_token").map(String::as_str) == Some("revoked") => bad("invalid_grant"),
        Some("refresh_token") => axum::Json(json!({"access_token": "at2", "expires_in": 3599})).into_response(),
        _ => bad("unsupported_grant_type"),
    }
}

/// Week 19: the Drive connect flow (consent URL with PKCE, callback, one use per
/// state) and the daily token health job (invalid_grant marks the connection).
#[tokio::test]
async fn google_connect_flow_and_token_health() {
    let g = Arc::new(FakeGoogle::default());
    let app = axum::Router::new()
        .route("/token", axum::routing::post(fake_google_token))
        .with_state(g.clone());
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let fake = format!("http://{}", l.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    let mut google = tessera_api::GoogleConfig::new(
        "tessera-client.apps.googleusercontent.com".into(),
        tessera_core::SecretString::new("client-secret"),
        "https://tessera.example".into(),
    );
    google.token_url = format!("{fake}/token");
    google.picker_api_key = Some("picker-key".into());
    google.app_id = Some("123456789".into());
    let Some((env, _, _)) = Env::build_full(true, Mode::None, test_media(), Some(google), None).await else { return };
    let t = env.tenant("a").await;

    let (s, _, a) = env.call(Some(&t), Method::POST, "/v1/connections/google/authorize", Some(json!({"name": "My Drive"})), None).await;
    assert_eq!(s, StatusCode::OK, "{a}");
    let url = url::Url::parse(a["authorize_url"].as_str().unwrap()).unwrap();
    let q: std::collections::HashMap<String, String> = url.query_pairs().into_owned().collect();
    assert_eq!(q["client_id"], "tessera-client.apps.googleusercontent.com");
    assert_eq!(q["redirect_uri"], "https://tessera.example/oauth/google/callback");
    assert_eq!(q["scope"], "https://www.googleapis.com/auth/drive.file", "drive.file only: no CASA");
    assert_eq!((q["access_type"].as_str(), q["code_challenge_method"].as_str()), ("offline", "S256"));
    let state = q["state"].clone();

    // Google sends the browser back; the code becomes a gdrive connection.
    let callback = |query: String| {
        let app = env.app.clone();
        async move {
            let r = app
                .oneshot(axum::http::Request::get(format!("/oauth/google/callback?{query}")).body(axum::body::Body::empty()).unwrap())
                .await
                .unwrap();
            let status = r.status();
            let body = String::from_utf8(axum::body::to_bytes(r.into_body(), usize::MAX).await.unwrap().to_vec()).unwrap();
            (status, body)
        }
    };
    let (s, html) = callback(format!("code=good-code&state={state}")).await;
    assert_eq!(s, StatusCode::OK, "{html}");
    assert!(html.contains("Google Drive connected"), "{html}");
    // PKCE: the verifier sent to Google hashes to the challenge in the consent URL.
    let verifier = g.verifiers.lock().unwrap()[0].clone();
    use sha2::Digest;
    let challenge = base64::Engine::encode(&base64::engine::general_purpose::URL_SAFE_NO_PAD, sha2::Sha256::digest(verifier.as_bytes()));
    assert_eq!(challenge, q["code_challenge"]);
    // A state works once; unknown states and refusals are pages, not connections.
    assert_eq!(callback(format!("code=good-code&state={state}")).await.0, StatusCode::BAD_REQUEST);
    assert_eq!(callback("code=good-code&state=nope".into()).await.0, StatusCode::BAD_REQUEST);
    let (_, _, a2) = env.call(Some(&t), Method::POST, "/v1/connections/google/authorize", Some(json!({"name": "Other"})), None).await;
    let state2 = url::Url::parse(a2["authorize_url"].as_str().unwrap()).unwrap().query_pairs().find(|(k, _)| k == "state").unwrap().1.into_owned();
    let (s, html) = callback(format!("error=access_denied&state={state2}")).await;
    assert!(s == StatusCode::BAD_REQUEST && html.contains("access_denied"), "{html}");

    let (_, _, list) = env.call(Some(&t), Method::GET, "/v1/connections", None, None).await;
    let drives: Vec<&Value> = list["data"].as_array().unwrap().iter().filter(|c| c["provider"] == "gdrive").collect();
    assert_eq!(drives.len(), 1, "{list:#}");
    assert_eq!((drives[0]["name"].as_str(), drives[0]["tier"].as_str()), (Some("My Drive"), Some("B")));
    let id = drives[0]["id"].as_str().unwrap().to_string();
    env.settled(&t, &id).await; // the conformance run cannot reach Drive with a fake token
    let (s, _, e) = env.call(Some(&t), Method::GET, &format!("/v1/connections/{id}/picker"), None, None).await;
    assert_eq!((s, e["code"].as_str()), (StatusCode::CONFLICT, Some("connection.not_active")), "{e}");

    // Token health: refresh against the fake Google; a revoked token is flagged.
    // SAFETY: test-only override, set before any Drive client in this test is built.
    unsafe { std::env::set_var("TESSERA_GOOGLE_TOKEN_URL", format!("{fake}/token")) };
    let (_, _, revoked) = env
        .call(Some(&t), Method::POST, "/v1/connections", Some(json!({
            "name": "revoked", "provider": "gdrive",
            "credentials": {"refresh_token": "revoked"},
        })), None)
        .await;
    let revoked = revoked["id"].as_str().unwrap().to_string();
    env.settled(&t, &revoked).await;
    tessera_db::sqlx::query("UPDATE connections SET state = 'active', last_error = NULL, verified_at = now() WHERE provider = 'gdrive'")
        .execute(&env.t.owner)
        .await
        .unwrap();
    let r = tessera_api::janitor::run_once(&env.state).await.unwrap();
    assert_eq!((r.tokens_checked, r.tokens_unhealthy), (2, 1), "{r:?}");
    let (_, _, h) = env.call(Some(&t), Method::GET, &format!("/v1/connections/{revoked}/health"), None, None).await;
    assert_eq!((h["token"]["ok"].as_bool(), h["token"]["code"].as_str()), (Some(false), Some("oauth.invalid_grant")), "{h:#}");
    let (_, _, h) = env.call(Some(&t), Method::GET, &format!("/v1/connections/{id}/health"), None, None).await;
    assert_eq!(h["token"]["ok"], true, "{h:#}");
    // Daily: a second pass the same day checks nothing.
    assert_eq!(tessera_api::janitor::run_once(&env.state).await.unwrap().tokens_checked, 0);
    // The Picker gets a fresh access token for an active Drive connection.
    let (s, _, p) = env.call(Some(&t), Method::GET, &format!("/v1/connections/{id}/picker"), None, None).await;
    assert_eq!(s, StatusCode::OK, "{p}");
    assert_eq!((p["access_token"].as_str(), p["developer_key"].as_str(), p["app_id"].as_str()), (Some("at2"), Some("picker-key"), Some("123456789")));
    env.t.cleanup().await;
}

/// Week 20 acceptance through drive emulation: "A Tier B asset plays with the source
/// drive disconnected". Every object is pinned in D3 as it is written; the edge
/// serves Tier B from D3 only, so deleting the drive's folder and destroying the
/// connection's credentials changes nothing for viewers.
#[tokio::test]
async fn tier_b_plays_from_d3_with_the_drive_disconnected() {
    let d3_dir = tempfile::tempdir().unwrap();
    let d3 = tessera_connector::d3::D3::fs(d3_dir.path()).unwrap();
    let Some((env, _, _)) = Env::build_full(true, Mode::Inline, test_media(), None, Some(d3)).await else { return };
    let t = env.tenant("a").await;
    let drive = tempfile::tempdir().unwrap();
    if !make_av_clip(&drive.path().join("in/b.mp4"), "1280x720", 20).await {
        eprintln!("SKIPPED: ffmpeg not available");
        return;
    }
    let mut body = fs_body("drive", drive.path());
    body["emulate_drive"] = json!(true);
    let (_, _, c) = env.call(Some(&t), Method::POST, "/v1/connections", Some(body), None).await;
    let conn = c["id"].as_str().unwrap().to_string();
    assert_eq!(env.settled(&t, &conn).await["state"], "active");
    let (_, _, v) = env.call(Some(&t), Method::POST, "/v1/assets", Some(json!({"connection_id": conn, "path": "in/b.mp4"})), None).await;
    let id = v["id"].as_str().unwrap().to_string();
    let v = env.until_state(&t, &id, &["committed"], 300).await;
    assert_eq!(v["state"], "committed", "{v:#}");
    let rev = v["revisions"][0]["id"].as_str().unwrap().to_string();
    let tenant: uuid::Uuid = tessera_db::sqlx::query_scalar("SELECT tenant_id FROM assets").fetch_one(&env.t.owner).await.unwrap();

    // Pinned: D3 holds the same revision, commit record included.
    let pinned = d3_dir.path().join("d3").join(tenant.to_string()).join(&id).join(&rev);
    let archive = drive.path().join("tessera").join(&id).join(&rev);
    for f in ["tessera.json", "index.json", "hls/master.m3u8", "dash/manifest.mpd", "cmaf/720p/init.mp4", "cmaf/720p/chunk_00001.mp4", "thumbs/poster.jpg"] {
        let (a, b) = (std::fs::read(archive.join(f)).unwrap(), std::fs::read(pinned.join(f)).unwrap_or_default());
        assert_eq!(tessera_packager::sha256_hex(&a), tessera_packager::sha256_hex(&b), "{f} pinned in D3");
    }

    // Disconnect the drive: its files are gone and the connection's credentials
    // destroyed (what a revoke or a DELETE leaves).
    std::fs::remove_dir_all(drive.path()).unwrap();
    tessera_db::sqlx::query("UPDATE connections SET state = 'failed', credentials = NULL")
        .execute(&env.t.owner)
        .await
        .unwrap();

    // A new viewer plays the whole asset, from D3.
    let (_, _, pb) = env.call(Some(&t), Method::POST, "/v1/playback-ids", Some(json!({"asset_id": id, "policy": "public"}))
        , None).await;
    let pid = pb["id"].as_str().unwrap().to_string();
    let base = serve_edge(&env).await;
    let (st, master) = http_text(&format!("{base}/{pid}.m3u8")).await;
    assert_eq!(st, 200, "{master}");
    let url = format!("{base}/{pid}.m3u8");
    assert_eq!(tokio::task::spawn_blocking(move || ffprobe_frames(&url)).await.unwrap(), 500, "plays with the drive gone");
    let r = reqwest::get(format!("{base}/{pid}/thumbnail.jpg")).await.unwrap();
    assert_eq!(r.status(), 200);

    // Deleting the asset removes the pinned copy too.
    let (s, _, _) = env.call(Some(&t), Method::DELETE, &format!("/v1/assets/{id}"), None, None).await;
    assert_eq!(s, StatusCode::ACCEPTED);
    let deadline = Instant::now() + Duration::from_secs(30);
    while d3_dir.path().join("d3").join(tenant.to_string()).join(&id).exists() {
        assert!(Instant::now() < deadline, "D3 copy not deleted");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    env.t.cleanup().await;
}


/// Week 20: customer-owned OAuth client mode. The customer's client and a broader
/// scope go into the consent URL and the code exchange; the connection records it;
/// Tessera's own client stays at drive.file; the Picker is for Tessera's client only.
#[tokio::test]
async fn google_customer_owned_client_mode() {
    let g = Arc::new(FakeGoogle::default());
    let app = axum::Router::new().route("/token", axum::routing::post(fake_google_token)).with_state(g.clone());
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let fake = format!("http://{}", l.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    let mut google = tessera_api::GoogleConfig::new(
        "tessera-client.apps.googleusercontent.com".into(),
        tessera_core::SecretString::new("client-secret"),
        "https://tessera.example".into(),
    );
    google.token_url = format!("{fake}/token");
    google.picker_api_key = Some("picker-key".into());
    google.app_id = Some("123456789".into());
    let Some((env, _, _)) = Env::build_full(true, Mode::None, test_media(), Some(google), None).await else { return };
    let t = env.tenant("a").await;
    let authorize = |body: Value| env.call(Some(&t), Method::POST, "/v1/connections/google/authorize", Some(body), None);

    // Broad scopes need the customer's own client (no CASA for Tessera's).
    let (s, _, e) = authorize(json!({"name": "x", "scope": "drive"})).await;
    assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY, "{e}");
    let (s, _, e) = authorize(json!({"name": "x", "client_id": "acme-client.apps.googleusercontent.com"})).await;
    assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY, "client_id without a secret: {e}");

    let (s, _, a) = authorize(json!({
        "name": "Acme watch folders", "scope": "drive.readonly",
        "client_id": "acme-client.apps.googleusercontent.com", "client_secret": "acme-secret",
    }))
    .await;
    assert_eq!(s, StatusCode::OK, "{a}");
    assert_eq!(a["oauth_client"], "customer");
    let url = url::Url::parse(a["authorize_url"].as_str().unwrap()).unwrap();
    let q: std::collections::HashMap<String, String> = url.query_pairs().into_owned().collect();
    assert_eq!(q["client_id"], "acme-client.apps.googleusercontent.com");
    assert!(q["scope"].contains("drive.readonly"), "{}", q["scope"]);
    let r = env
        .app
        .clone()
        .oneshot(
            axum::http::Request::get(format!("/oauth/google/callback?code=customer-code&state={}", q["state"]))
                .body(axum::body::Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::OK, "the exchange used the customer's client and secret");

    let (_, _, list) = env.call(Some(&t), Method::GET, "/v1/connections", None, None).await;
    let c = list["data"].as_array().unwrap().iter().find(|c| c["provider"] == "gdrive").unwrap().clone();
    assert_eq!(c["oauth_client"], "customer", "{c:#}");
    assert!(c["oauth_scope"].as_str().unwrap().contains("drive.readonly"), "{c:#}");
    let id = c["id"].as_str().unwrap().to_string();
    env.settled(&t, &id).await;
    tessera_db::sqlx::query("UPDATE connections SET state = 'active', last_error = NULL").execute(&env.t.owner).await.unwrap();
    let (s, _, e) = env.call(Some(&t), Method::GET, &format!("/v1/connections/{id}/picker"), None, None).await;
    assert_eq!((s, e["code"].as_str()), (StatusCode::CONFLICT, Some("google.picker_tessera_client_only")), "{e}");
    env.t.cleanup().await;
}

/// Week 20 acceptance on real Google Drive: "A Tier B asset plays with the source
/// drive disconnected". A Drive file is processed with D3 configured; then the
/// connection's credentials are destroyed in D0 (what a revoke or a DELETE leaves)
/// and the asset plays through the edge from D3 alone.
///
/// ```text
/// TESSERA_DRIVE_FILE_ID=<id> cargo test --release -p tessera-api --test api drive_real_plays_from_d3 -- --ignored --nocapture
/// ```
#[tokio::test]
#[ignore = "acceptance: real Google Drive"]
async fn drive_real_plays_from_d3_disconnected() {
    let Ok(file_id) = std::env::var("TESSERA_DRIVE_FILE_ID") else {
        eprintln!("SKIPPED: set TESSERA_DRIVE_FILE_ID");
        return;
    };
    let secrets = tessera_connector::config::Secrets::load(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../secrets.local.env"),
    )
    .unwrap();
    let (Some(id), Some(secret), Some(refresh)) =
        (secrets.get("GDRIVE_CLIENT_ID"), secrets.get("GDRIVE_CLIENT_SECRET"), secrets.get("GDRIVE_REFRESH_TOKEN"))
    else {
        eprintln!("SKIPPED: GDRIVE_* secrets not set");
        return;
    };
    let work = std::path::PathBuf::from("D:/tessera-media/e20").join(format!("run-{}", time::OffsetDateTime::now_utc().unix_timestamp()));
    std::fs::create_dir_all(&work).unwrap();
    let d3 = tessera_connector::d3::D3::fs(&work.join("d3")).unwrap();
    let mut media = MediaConfig::default();
    media.scratch_dir = work.join("scratch");
    let Some((env, _, _)) = Env::build_full(true, Mode::Inline, media, None, Some(d3)).await else { return };
    let t = env.tenant("drive").await;
    let (s, _, c) = env
        .call(Some(&t), Method::POST, "/v1/connections", Some(json!({
            "name": "drive", "provider": "gdrive", "root": "tessera-out",
            "credentials": {"refresh_token": refresh, "client_id": id, "client_secret": secret},
        })), None)
        .await;
    assert_eq!(s, StatusCode::CREATED, "{c}");
    let conn = c["id"].as_str().unwrap().to_string();
    assert_eq!(env.settled(&t, &conn).await["state"], "active");
    let (s, _, v) = env.call(Some(&t), Method::POST, "/v1/assets", Some(json!({"connection_id": conn, "drive_file_id": file_id})), None).await;
    assert_eq!(s, StatusCode::CREATED, "{v}");
    let asset = v["id"].as_str().unwrap().to_string();
    let v = env.until_state(&t, &asset, &["committed"], 3600).await;
    assert_eq!(v["state"], "committed", "{v:#}");
    // Frames in the original: from a local copy of the same file, if given.
    let frames_expected = std::env::var("TESSERA_DRIVE_LOCAL_COPY").ok().map(|p| ffprobe_frames(&p));
    eprintln!("committed: rungs {}", v["rungs_materialized"]);

    // Disconnect the drive.
    tessera_db::sqlx::query("UPDATE connections SET state = 'failed', credentials = NULL")
        .execute(&env.t.owner)
        .await
        .unwrap();
    let (_, _, pb) = env.call(Some(&t), Method::POST, "/v1/playback-ids", Some(json!({"asset_id": asset, "policy": "public"})), None).await;
    let pid = pb["id"].as_str().unwrap().to_string();
    let base = serve_edge(&env).await;
    let url = format!("{base}/{pid}.m3u8");
    let frames = tokio::task::spawn_blocking(move || ffprobe_frames(&url)).await.unwrap();
    eprintln!("played from D3 with the drive disconnected: {frames} frames (source metadata: {frames_expected:?})");
    assert!(frames > 0);
    if let Some(n) = frames_expected {
        assert_eq!(frames, n);
    }
    let report = json!({"file_id": file_id, "asset": asset, "rungs": v["rungs_materialized"], "frames_played": frames, "work": work});
    std::fs::write(work.join("report.json"), serde_json::to_vec_pretty(&report).unwrap()).unwrap();
    env.t.cleanup().await;
}

/// Week 21 acceptance: "A file dropped in a watched folder becomes a playable asset
/// without an API call". Only the watcher runs; nobody calls POST /v1/assets.
#[tokio::test]
async fn watch_folder_turns_dropped_files_into_assets() {
    let Some(env) = Env::new(true).await else { return };
    let t = env.tenant("a").await;
    let dir = tempfile::tempdir().unwrap();
    if !make_av_clip(&dir.path().join("incoming/old.mp4"), "640x360", 8).await {
        eprintln!("SKIPPED: ffmpeg not available");
        return;
    }
    let conn = env.active_fs_connection(&t, dir.path()).await;
    let (s, _, w) = env
        .call(Some(&t), Method::POST, "/v1/watch-folders",
              Some(json!({"connection_id": conn, "path": "incoming", "settle_seconds": 1, "storage_policy": "eager"})), None)
        .await;
    assert_eq!(s, StatusCode::CREATED, "{w}");
    assert_eq!((w["feed"].as_str(), w["baseline_files"].as_u64()), (Some("listing"), Some(1)), "{w:#}");
    let wid = w["id"].as_str().unwrap().to_string();
    tokio::spawn(tessera_api::watch::background(env.state.clone(), Duration::from_secs(1)));

    // Drop a new file (written elsewhere, then moved in: a finished upload) and a non-video.
    assert!(make_av_clip(&dir.path().join("staging/new.mp4"), "640x360", 12).await);
    std::fs::rename(dir.path().join("staging/new.mp4"), dir.path().join("incoming/new.mp4")).unwrap();
    std::fs::write(dir.path().join("incoming/notes.txt"), "not a video").unwrap();

    // It becomes a committed asset by itself.
    let deadline = Instant::now() + Duration::from_secs(300);
    let asset = loop {
        let (_, _, list) = env.call(Some(&t), Method::GET, "/v1/assets", None, None).await;
        if let Some(a) = list["data"].as_array().unwrap().iter().find(|a| a["path"] == "incoming/new.mp4" && a["state"] == "committed") {
            break a.clone();
        }
        assert!(Instant::now() < deadline, "not ingested: {list:#}");
        tokio::time::sleep(Duration::from_millis(500)).await;
    };
    assert_eq!(asset["watch_folder_id"], wid);
    let id = asset["id"].as_str().unwrap().to_string();
    let rev = asset["current_revision_id"].as_str().unwrap().to_string();
    let media = dir.path().join("tessera").join(&id).join(&rev).join("hls/360p/media.m3u8");
    assert_eq!(ffprobe_frames(media.to_str().unwrap()), 300, "playable");

    // The baseline file, the text file and Tessera's own outputs were not ingested.
    tokio::time::sleep(Duration::from_secs(3)).await;
    let (_, _, list) = env.call(Some(&t), Method::GET, "/v1/assets", None, None).await;
    let paths: Vec<&str> = list["data"].as_array().unwrap().iter().map(|a| a["path"].as_str().unwrap()).collect();
    assert_eq!(paths, ["incoming/new.mp4"], "{list:#}");
    let (_, _, w) = env.call(Some(&t), Method::GET, &format!("/v1/watch-folders/{wid}"), None, None).await;
    let files = w["files"].as_array().unwrap();
    assert!(files.iter().any(|f| f["source"] == "incoming/old.mp4" && f["baseline"] == true && f["asset_id"].is_null()), "{w:#}");
    assert!(files.iter().all(|f| !f["source"].as_str().unwrap().starts_with("tessera/")), "{w:#}");

    // A changed file is reprocessed as a new revision of the same asset.
    assert!(make_av_clip(&dir.path().join("staging/v2.mp4"), "640x360", 6).await);
    std::fs::rename(dir.path().join("staging/v2.mp4"), dir.path().join("incoming/new.mp4")).unwrap();
    let deadline = Instant::now() + Duration::from_secs(300);
    loop {
        let (_, _, a) = env.call(Some(&t), Method::GET, &format!("/v1/assets/{id}"), None, None).await;
        let revs = a["revisions"].as_array().unwrap();
        if revs.len() == 2 && a["state"] == "committed" && a["current_revision_id"] != json!(rev) {
            break;
        }
        assert!(Instant::now() < deadline, "change not reprocessed: {a:#}");
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    // Stop watching: nothing new is picked up.
    let (s, _, _) = env.call(Some(&t), Method::DELETE, &format!("/v1/watch-folders/{wid}"), None, None).await;
    assert_eq!(s, StatusCode::OK);
    env.t.cleanup().await;
}

/// Week 21 on real Google Drive: a watch folder fed by Drive's change feed. The test
/// makes an empty folder, starts watching it, uploads a clip into it, and waits for
/// the watcher to produce a committed asset (no POST /v1/assets), then plays it.
///
/// ```text
/// TESSERA_DRIVE_CLIP=D:/tessera-media/e20/tos_30s.mp4 cargo test -p tessera-api --test api drive_real_watch_folder -- --ignored --nocapture
/// ```
#[tokio::test]
#[ignore = "acceptance: real Google Drive"]
async fn drive_real_watch_folder() {
    let Ok(clip) = std::env::var("TESSERA_DRIVE_CLIP") else {
        eprintln!("SKIPPED: set TESSERA_DRIVE_CLIP");
        return;
    };
    let secrets = tessera_connector::config::Secrets::load(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../secrets.local.env"),
    )
    .unwrap();
    let (Some(cid), Some(secret), Some(refresh)) =
        (secrets.get("GDRIVE_CLIENT_ID"), secrets.get("GDRIVE_CLIENT_SECRET"), secrets.get("GDRIVE_REFRESH_TOKEN"))
    else {
        eprintln!("SKIPPED: GDRIVE_* secrets not set");
        return;
    };
    let drive = tessera_connector::drive::DriveClient::new(tessera_connector::drive::DriveCredentials {
        client_id: cid.clone(),
        client_secret: tessera_core::SecretString::new(secret.clone()),
        refresh_token: tessera_core::SecretString::new(refresh.clone()),
    });
    let http = reqwest::Client::new();
    let token = drive.access_token().await.unwrap();
    let stamp = time::OffsetDateTime::now_utc().unix_timestamp();
    let folder: Value = http
        .post("https://www.googleapis.com/drive/v3/files?fields=id")
        .bearer_auth(&token)
        .json(&json!({"name": format!("tessera-watch-{stamp}"), "mimeType": "application/vnd.google-apps.folder"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let folder_id = folder["id"].as_str().unwrap().to_string();

    let work = std::path::PathBuf::from("D:/tessera-media/e21").join(format!("run-{stamp}"));
    std::fs::create_dir_all(&work).unwrap();
    let d3 = tessera_connector::d3::D3::fs(&work.join("d3")).unwrap();
    let mut media = MediaConfig::default();
    media.scratch_dir = work.join("scratch");
    let Some((env, _, _)) = Env::build_full(true, Mode::Inline, media, None, Some(d3)).await else { return };
    let t = env.tenant("drive").await;
    let (_, _, c) = env
        .call(Some(&t), Method::POST, "/v1/connections", Some(json!({
            "name": "drive", "provider": "gdrive", "root": "tessera-out",
            "credentials": {"refresh_token": refresh, "client_id": cid, "client_secret": secret},
        })), None)
        .await;
    let conn = c["id"].as_str().unwrap().to_string();
    assert_eq!(env.settled(&t, &conn).await["state"], "active");
    let (s, _, w) = env
        .call(Some(&t), Method::POST, "/v1/watch-folders", Some(json!({"connection_id": conn, "drive_folder_id": folder_id, "settle_seconds": 0, "rungs": ["360p", "720p"]})), None)
        .await;
    assert_eq!(s, StatusCode::CREATED, "{w}");
    assert_eq!(w["feed"], "drive_changes");
    let wid = w["id"].as_str().unwrap().to_string();
    tokio::spawn(tessera_api::watch::background(env.state.clone(), Duration::from_secs(5)));

    // Upload into the watched folder (multipart; the clip is small).
    let started = Instant::now();
    let bytes = std::fs::read(&clip).unwrap();
    let meta = json!({"name": "dropped.mp4", "parents": [folder_id]}).to_string();
    let boundary = "tessera-boundary-7d2f";
    let mut body = format!("--{boundary}\r\nContent-Type: application/json; charset=UTF-8\r\n\r\n{meta}\r\n--{boundary}\r\nContent-Type: video/mp4\r\n\r\n").into_bytes();
    body.extend_from_slice(&bytes);
    body.extend_from_slice(format!("\r\n--{boundary}--\r\n").as_bytes());
    let up: Value = http
        .post("https://www.googleapis.com/upload/drive/v3/files?uploadType=multipart&fields=id")
        .bearer_auth(drive.access_token().await.unwrap())
        .header("content-type", format!("multipart/related; boundary={boundary}"))
        .body(body)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let file_id = up["id"].as_str().unwrap().to_string();
    eprintln!("uploaded {file_id} into the watched folder");

    let deadline = Instant::now() + Duration::from_secs(1800);
    let asset = loop {
        let (_, _, list) = env.call(Some(&t), Method::GET, "/v1/assets", None, None).await;
        if let Some(a) = list["data"].as_array().unwrap().iter().find(|a| a["watch_folder_id"] == json!(wid)) {
            if a["state"] == "committed" || a["state"] == "failed" {
                break a.clone();
            }
        }
        assert!(Instant::now() < deadline, "not ingested: {list:#}");
        tokio::time::sleep(Duration::from_secs(2)).await;
    };
    assert_eq!(asset["state"], "committed", "{asset:#}");
    assert_eq!(asset["path"], format!("drive:{file_id}"));
    let dropped_to_committed = started.elapsed().as_secs_f64();
    let (_, _, pb) = env.call(Some(&t), Method::POST, "/v1/playback-ids", Some(json!({"asset_id": asset["id"], "policy": "public"})), None).await;
    let base = serve_edge(&env).await;
    let url = format!("{base}/{}.m3u8", pb["id"].as_str().unwrap());
    let frames = tokio::task::spawn_blocking(move || ffprobe_frames(&url)).await.unwrap();
    eprintln!("dropped -> committed in {dropped_to_committed:.0} s; plays {frames} frames");
    assert_eq!(frames, ffprobe_frames(&clip));
    // Leave Drive tidy: the test folder goes to the trash.
    let _ = http
        .patch(format!("https://www.googleapis.com/drive/v3/files/{folder_id}"))
        .bearer_auth(drive.access_token().await.unwrap())
        .json(&json!({"trashed": true}))
        .send()
        .await;
    env.t.cleanup().await;
}

/// A webhook receiver for tests: records every request; `/fail` answers 503 until
/// `healthy` is set.
#[derive(Default)]
struct Receiver {
    got: std::sync::Mutex<Vec<(String, axum::http::HeaderMap, bytes::Bytes)>>,
    healthy: std::sync::atomic::AtomicBool,
}

async fn receive(
    axum::extract::State(r): axum::extract::State<Arc<Receiver>>,
    uri: axum::http::Uri,
    headers: axum::http::HeaderMap,
    body: bytes::Bytes,
) -> StatusCode {
    let path = uri.path().to_string();
    r.got.lock().unwrap().push((path.clone(), headers, body));
    if path == "/fail" && !r.healthy.load(std::sync::atomic::Ordering::SeqCst) {
        StatusCode::SERVICE_UNAVAILABLE
    } else {
        StatusCode::NO_CONTENT
    }
}

/// Week 22: webhooks are signed per Standard Webhooks (verified with the official
/// `standardwebhooks` library), emitted with the state changes, retried with
/// backoff, dead-lettered after 72 h, and replayable.
#[tokio::test]
async fn webhooks_are_signed_retried_and_dead_lettered() {
    let Some(env) = Env::new(true).await else { return };
    let t = env.tenant("a").await;
    let rx = Arc::new(Receiver::default());
    let app = axum::Router::new().fallback(receive).with_state(rx.clone());
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let hook_base = format!("http://{}", l.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });

    let (s, _, ok_ep) = env.call(Some(&t), Method::POST, "/v1/webhook-endpoints", Some(json!({"url": format!("{hook_base}/ok")})), None).await;
    assert_eq!(s, StatusCode::CREATED, "{ok_ep}");
    let secret = ok_ep["secret"].as_str().unwrap().to_string();
    assert!(secret.starts_with("whsec_"));
    let (_, _, fail_ep) = env
        .call(Some(&t), Method::POST, "/v1/webhook-endpoints", Some(json!({"url": format!("{hook_base}/fail"), "event_types": ["asset.ready"]})), None)
        .await;
    let fail_id = fail_ep["id"].as_str().unwrap().to_string();
    let (s, _, e) = env.call(Some(&t), Method::POST, "/v1/webhook-endpoints", Some(json!({"url": "ftp://x", "event_types": ["nope"]})), None).await;
    assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY, "{e}");
    let (_, _, list) = env.call(Some(&t), Method::GET, "/v1/webhook-endpoints", None, None).await;
    assert!(list["data"].as_array().unwrap().iter().all(|e| e.get("secret").is_none()), "secrets are shown once");

    // An asset's life produces its events, delivered and verifiable.
    tokio::spawn(tessera_api::webhooks::background(env.state.clone(), Duration::from_millis(200)));
    let dir = tempfile::tempdir().unwrap();
    assert!(make_av_clip(&dir.path().join("in/v.mp4"), "640x360", 6).await);
    let conn = env.active_fs_connection(&t, dir.path()).await;
    let (_, _, v) = env.call(Some(&t), Method::POST, "/v1/assets", Some(json!({"connection_id": conn, "path": "in/v.mp4"})), None).await;
    let id = v["id"].as_str().unwrap().to_string();
    env.until_state(&t, &id, &["committed"], 300).await;
    let wh = standardwebhooks::Webhook::new(&secret).unwrap();
    let deadline = Instant::now() + Duration::from_secs(30);
    let types = loop {
        let got = rx.got.lock().unwrap().clone();
        let mut types = vec![];
        for (path, headers, body) in got.iter().filter(|(p, ..)| p == "/ok") {
            wh.verify(body, headers).unwrap_or_else(|e| panic!("{path}: official verification failed: {e:?}"));
            let v: Value = serde_json::from_slice(body).unwrap();
            assert_eq!(v["data"]["asset_id"], json!(id));
            types.push(v["type"].as_str().unwrap().to_string());
        }
        if types.len() >= 3 {
            break types;
        }
        assert!(Instant::now() < deadline, "events not delivered: {types:?}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    for want in ["asset.created", "asset.fast_start_ready", "asset.ready"] {
        assert!(types.iter().any(|t| t == want), "{want} missing from {types:?}");
    }
    // A tampered body does not verify.
    let (_, headers, body) = rx.got.lock().unwrap().iter().find(|(p, ..)| p == "/ok").unwrap().clone();
    let mut bad = body.to_vec();
    bad[0] = b' ';
    assert!(wh.verify(&bad, &headers).is_err());

    // The failing endpoint got only asset.ready, and keeps retrying with backoff.
    let (_, _, d) = env.call(Some(&t), Method::GET, "/v1/webhook-deliveries?state=pending", None, None).await;
    let pending: Vec<&Value> = d["data"].as_array().unwrap().iter().filter(|x| x["endpoint_id"] == json!(fail_id)).collect();
    assert_eq!(pending.len(), 1, "{d:#}");
    assert_eq!((pending[0]["type"].as_str(), pending[0]["last_status"].as_i64()), (Some("asset.ready"), Some(503)));
    let event = pending[0]["event_id"].as_str().unwrap().to_string();

    // 72 h later, the next failure dead-letters it.
    tessera_db::sqlx::query("UPDATE webhook_events SET created_at = now() - interval '73 hours' WHERE id = $1")
        .bind(&event)
        .execute(&env.t.owner)
        .await
        .unwrap();
    tessera_db::sqlx::query("UPDATE webhook_deliveries SET next_attempt_at = now() WHERE event_id = $1")
        .bind(&event)
        .execute(&env.t.owner)
        .await
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let (_, _, d) = env.call(Some(&t), Method::GET, "/v1/webhook-deliveries?state=failed", None, None).await;
        if d["data"].as_array().unwrap().iter().any(|x| x["event_id"] == json!(event)) {
            break;
        }
        assert!(Instant::now() < deadline, "not dead-lettered: {d:#}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    // Replay after the receiver is fixed: delivered, and it verifies.
    rx.healthy.store(true, std::sync::atomic::Ordering::SeqCst);
    let (s, _, _) = env.call(Some(&t), Method::POST, &format!("/v1/webhook-deliveries/{event}/{fail_id}/replay"), None, None).await;
    assert_eq!(s, StatusCode::ACCEPTED);
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let (_, _, d) = env.call(Some(&t), Method::GET, "/v1/webhook-deliveries?state=succeeded", None, None).await;
        if d["data"].as_array().unwrap().iter().any(|x| x["event_id"] == json!(event) && x["endpoint_id"] == json!(fail_id)) {
            break;
        }
        assert!(Instant::now() < deadline, "replay not delivered");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let fail_secret_ok = rx.got.lock().unwrap().iter().filter(|(p, ..)| p == "/fail").count();
    assert!(fail_secret_ok >= 3, "first try, the dead-lettering try, the replay");
    // A test event goes to one endpoint only.
    let ok_id = ok_ep["id"].as_str().unwrap();
    let (s, _, _) = env.call(Some(&t), Method::POST, &format!("/v1/webhook-endpoints/{ok_id}/test"), None, None).await;
    assert_eq!(s, StatusCode::ACCEPTED);
    env.t.cleanup().await;
}

/// Week 22: the TypeScript, Python and Go SDKs against a live API and edge: each
/// registers a source, waits for it, signs a viewer token that the edge accepts,
/// and verifies a webhook signed by the server. A missing toolchain skips that SDK.
#[tokio::test]
async fn sdks_work_against_a_live_api() {
    let Some(env) = Env::new(true).await else { return };
    let t = env.tenant("sdk").await;
    let dir = tempfile::tempdir().unwrap();
    if !make_av_clip(&dir.path().join("in/clip.mp4"), "640x360", 4).await {
        eprintln!("SKIPPED: ffmpeg not available");
        return;
    }
    let serve = |router: axum::Router| async move {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", l.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(l, router).await.unwrap() });
        base
    };
    let api = serve(env.app.clone()).await;
    let edge = serve(env.edge.clone()).await;
    let secret = format!("whsec_{}", base64::Engine::encode(&base64::engine::general_purpose::STANDARD, [7u8; 32]));
    let ts = time::OffsetDateTime::now_utc().unix_timestamp();
    let body = json!({"type": "asset.ready", "timestamp": "2026-12-13T00:00:00Z", "data": {"asset_id": "a"}}).to_string();
    let sig = tessera_api::webhooks::sign(&secret, "msg_sdk_smoke_0001", ts, body.as_bytes()).unwrap();
    let sdks = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../sdks");
    let runs: [(&str, &str, Vec<&str>, &str); 3] = [
        ("typescript", "node", vec!["--no-warnings", "examples/smoke.ts"], "typescript"),
        ("python", if cfg!(windows) { "python" } else { "python3" }, vec!["examples/smoke.py"], "python"),
        ("go", "go", vec!["run", "./examples/smoke"], "go"),
    ];
    let mut ran = 0;
    for (name, bin, args, dir_name) in runs {
        let out = tokio::process::Command::new(bin)
            .args(&args)
            .current_dir(sdks.join(dir_name))
            .env("TESSERA_BASE_URL", &api)
            .env("TESSERA_EDGE_URL", &edge)
            .env("TESSERA_API_KEY", t.token.trim_start_matches("Bearer "))
            .env("TESSERA_FS_DIR", dir.path())
            .env("TESSERA_SOURCE", "in/clip.mp4")
            .env("WEBHOOK_SECRET", &secret)
            .env("WEBHOOK_ID", "msg_sdk_smoke_0001")
            .env("WEBHOOK_TS", ts.to_string())
            .env("WEBHOOK_BODY", &body)
            .env("WEBHOOK_SIG", &sig)
            .output()
            .await;
        let Ok(out) = out else {
            eprintln!("SKIPPED {name}: `{bin}` not available");
            continue;
        };
        let stdout = String::from_utf8_lossy(&out.stdout);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(out.status.success() && stdout.contains(&format!("OK {name}")), "{name} SDK failed:\n{stdout}\n{stderr}");
        eprintln!("{}", stdout.trim());
        ran += 1;
    }
    assert!(ran > 0, "no SDK toolchain available");
    env.t.cleanup().await;
}

/// Week 22: the sample app (SDK + player) against a live API and edge, and QoE
/// beacons from a player session showing up in /v1/analytics/views.
#[tokio::test]
async fn sample_app_and_player_beacons() {
    let Some(env) = Env::new(true).await else { return };
    let t = env.tenant("sample").await;
    let dir = tempfile::tempdir().unwrap();
    if !make_av_clip(&dir.path().join("in/trailer.mp4"), "640x360", 4).await {
        eprintln!("SKIPPED: ffmpeg not available");
        return;
    }
    let serve = |router: axum::Router| async move {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", l.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(l, router).await.unwrap() });
        base
    };
    let api = serve(env.app.clone()).await;
    let edge = serve(env.edge.clone()).await;
    tokio::spawn(tessera_api::webhooks::background(env.state.clone(), Duration::from_millis(200)));
    let conn = env.active_fs_connection(&t, dir.path()).await;
    let (_, _, a) = env.call(Some(&t), Method::POST, "/v1/assets", Some(json!({"connection_id": conn, "path": "in/trailer.mp4"})), None).await;
    let asset = a["id"].as_str().unwrap().to_string();
    env.until_state(&t, &asset, &["committed"], 300).await;

    let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    let app = format!("http://127.0.0.1:{port}");
    let (_, _, ep) = env.call(Some(&t), Method::POST, "/v1/webhook-endpoints", Some(json!({"url": format!("{app}/webhooks")})), None).await;
    let state_file = dir.path().join("sample-state.json");
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let child = tokio::process::Command::new("node")
        .args(["--no-warnings", "examples/sample-app/server.ts"])
        .current_dir(&root)
        .env("TESSERA_API_KEY", t.token.trim_start_matches("Bearer "))
        .env("TESSERA_BASE_URL", &api)
        .env("TESSERA_EDGE_URL", &edge)
        .env("WEBHOOK_SECRET", ep["secret"].as_str().unwrap())
        .env("PORT", port.to_string())
        .env("SAMPLE_STATE", &state_file)
        .kill_on_drop(true)
        .stdout(std::process::Stdio::piped())
        .spawn();
    let Ok(mut child) = child else {
        eprintln!("SKIPPED: node not available");
        return;
    };
    let deadline = Instant::now() + Duration::from_secs(30);
    let index = loop {
        if let Ok(r) = reqwest::get(format!("{app}/")).await {
            break r.text().await.unwrap();
        }
        assert!(Instant::now() < deadline, "sample app did not start");
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    assert!(index.contains("in/trailer.mp4") && index.contains(&format!("/watch/{asset}")), "{index}");

    // The watch page: a signed playback ID, a viewer token the edge accepts, the player.
    let (st, html) = http_text(&format!("{app}/watch/{asset}")).await;
    assert_eq!(st, 200, "{html}");
    let attr = |name: &str| {
        let i = html.find(&format!("{name}=\"")).unwrap_or_else(|| panic!("{name} missing: {html}")) + name.len() + 2;
        html[i..i + html[i..].find('"').unwrap()].to_string()
    };
    let (pid, token) = (attr("playback-id"), attr("token"));
    assert_eq!(http_text(&format!("{edge}/{pid}.m3u8?token={token}")).await.0, 200);
    assert_eq!(http_text(&format!("{edge}/{pid}.m3u8")).await.0, 403, "signed: no token, no playback");
    let (_, fresh) = http_text(&format!("{app}/token/{pid}")).await;
    let fresh: Value = serde_json::from_str(&fresh).unwrap();
    assert_eq!(http_text(&format!("{edge}/{pid}.m3u8?token={}", fresh["token"].as_str().unwrap())).await.0, 200);
    let (st, js) = http_text(&format!("{app}/tessera-player.js")).await;
    assert!(st == 200 && js.contains("customElements.define(\"tessera-player\""));

    // Webhooks reach the app, which checks their signature.
    let ep_id = ep["id"].as_str().unwrap();
    env.call(Some(&t), Method::POST, &format!("/v1/webhook-endpoints/{ep_id}/test"), None, None).await;
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let (_, _, d) = env.call(Some(&t), Method::GET, "/v1/webhook-deliveries?state=succeeded", None, None).await;
        if d["data"].as_array().unwrap().iter().any(|x| x["type"] == "webhook.test") {
            break;
        }
        assert!(Instant::now() < deadline, "the app did not accept the signed webhook: {d:#}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let forged = reqwest::Client::new()
        .post(format!("{app}/webhooks"))
        .header("webhook-id", "msg_forged_00000000")
        .header("webhook-timestamp", time::OffsetDateTime::now_utc().unix_timestamp().to_string())
        .header("webhook-signature", "v1,AAAA")
        .body("{}")
        .send()
        .await
        .unwrap();
    assert_eq!(forged.status(), 400, "a forged webhook is refused");

    // A player session's beacons (as <tessera-player> sends them: text/plain).
    let session = "sess-sample-0001";
    for b in [
        json!({"session_id": session, "event": "start", "startup_ms": 850, "watch_ms": 0, "rebuffer_count": 0, "rebuffer_ms": 0, "rung": "360p"}),
        json!({"session_id": session, "event": "rebuffer", "startup_ms": 850, "watch_ms": 9000, "rebuffer_count": 1, "rebuffer_ms": 0}),
        json!({"session_id": session, "event": "heartbeat", "startup_ms": 850, "watch_ms": 18000, "rebuffer_count": 1, "rebuffer_ms": 2000, "dropped_frames": 3}),
        json!({"session_id": session, "event": "end", "startup_ms": 850, "watch_ms": 18000, "rebuffer_count": 1, "rebuffer_ms": 2000, "secret_field": "dropped"}),
    ] {
        let r = reqwest::Client::new()
            .post(format!("{edge}/{pid}/beacon"))
            .header("content-type", "text/plain")
            .body(b.to_string())
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 204);
    }
    let bad = reqwest::Client::new().post(format!("{edge}/{pid}/beacon")).body("{\"event\":\"start\"}").send().await.unwrap();
    assert_eq!(bad.status(), 400, "a beacon needs a session id");
    let (_, _, v) = env.call(Some(&t), Method::GET, &format!("/v1/analytics/views?asset_id={asset}"), None, None).await;
    let views = &v["views"];
    assert_eq!(views["sessions"], 1, "{v:#}");
    assert_eq!(views["avg_startup_ms"], 850.0);
    assert_eq!((views["watch_seconds"].as_f64(), views["rebuffer_seconds"].as_f64()), (Some(18.0), Some(2.0)));
    assert!((views["rebuffer_ratio"].as_f64().unwrap() - 0.1).abs() < 1e-9);
    child.kill().await.ok();
    env.t.cleanup().await;
}

/// Call the API with an explicit Authorization value (or none): what the dashboard does.
async fn call_as(env: &Env, auth: Option<&str>, method: Method, path: &str, body: Option<Value>) -> (StatusCode, Value) {
    let mut req = axum::http::Request::builder().method(method).uri(path);
    if let Some(a) = auth {
        req = req.header("authorization", format!("Bearer {a}"));
    }
    let req = match body {
        Some(b) => req.header("content-type", "application/json").body(axum::body::Body::from(b.to_string())).unwrap(),
        None => req.body(axum::body::Body::empty()).unwrap(),
    };
    let r = env.app.clone().oneshot(req).await.unwrap();
    let status = r.status();
    let bytes = axum::body::to_bytes(r.into_body(), usize::MAX).await.unwrap();
    (status, serde_json::from_slice(&bytes).unwrap_or(Value::Null))
}

/// Week 23 acceptance, the path a stranger takes in the dashboard: sign up, verify
/// the email, connect storage, register a video, play it. Plus sign-in and out,
/// the free tier's limits, and nothing done without verification.
#[tokio::test]
async fn stranger_signs_up_connects_storage_and_plays() {
    let Some(env) = Env::new(true).await else { return };
    let page = env.app.clone().oneshot(axum::http::Request::get("/dashboard").body(axum::body::Body::empty()).unwrap()).await.unwrap();
    let html = String::from_utf8(axum::body::to_bytes(page.into_body(), usize::MAX).await.unwrap().to_vec()).unwrap();
    assert!(html.contains("Create an account") && html.contains("/player.js"));

    let (s, e) = call_as(&env, None, Method::POST, "/v1/signup", Some(json!({"email": "ana@example.com", "password": "short"}))).await;
    assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY, "{e}");
    let (s, me) = call_as(&env, None, Method::POST, "/v1/signup", Some(json!({"email": "Ana@Example.com", "password": "correct horse battery", "organization": "Ana Films"}))).await;
    assert_eq!(s, StatusCode::CREATED, "{me}");
    let session = me["session"]["token"].as_str().unwrap().to_string();
    let api_key = me["api_key"]["secret"].as_str().unwrap().to_string();
    let (s, _) = call_as(&env, None, Method::POST, "/v1/signup", Some(json!({"email": "ana@example.com", "password": "another long one"}))).await;
    assert_eq!(s, StatusCode::CONFLICT, "one account per email");

    let (s, who) = call_as(&env, Some(&session), Method::GET, "/v1/me", None).await;
    assert_eq!(s, StatusCode::OK, "{who}");
    assert_eq!((who["organization"].as_str(), who["plan"].as_str(), who["email_verified"].as_bool()), (Some("Ana Films"), Some("free"), Some(false)));
    assert_eq!(call_as(&env, Some(&api_key), Method::GET, "/v1/me", None).await.1["auth"], "api_key");

    // Connect storage (a dev folder here; the same form takes R2, S3, B2 or GCS).
    let dir = tempfile::tempdir().unwrap();
    assert!(make_av_clip(&dir.path().join("videos/launch.mp4"), "640x360", 6).await);
    let (s, c) = call_as(&env, Some(&session), Method::POST, "/v1/connections", Some(json!({"name": "my-storage", "provider": "fs", "path": dir.path()}))).await;
    assert_eq!(s, StatusCode::CREATED, "{c}");
    let conn = c["id"].as_str().unwrap().to_string();
    let deadline = Instant::now() + Duration::from_secs(60);
    while call_as(&env, Some(&session), Method::GET, &format!("/v1/connections/{conn}"), None).await.1["state"] == "verifying" {
        assert!(Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    // Nothing is processed before the email is verified.
    let asset_body = json!({"connection_id": conn, "path": "videos/launch.mp4"});
    let (s, e) = call_as(&env, Some(&session), Method::POST, "/v1/assets", Some(asset_body.clone())).await;
    assert_eq!((s, e["code"].as_str()), (StatusCode::FORBIDDEN, Some("account.unverified")), "{e}");
    let link = url::Url::parse(me["verification_url"].as_str().unwrap()).unwrap();
    let verify = |q: String| {
        let app = env.app.clone();
        async move {
            let r = app.oneshot(axum::http::Request::get(format!("/verify-email?{q}")).body(axum::body::Body::empty()).unwrap()).await.unwrap();
            r.status()
        }
    };
    assert_eq!(verify(link.query().unwrap().to_string()).await, StatusCode::OK);
    assert_eq!(verify(link.query().unwrap().to_string()).await, StatusCode::BAD_REQUEST, "a link works once");

    // Register, wait, publish, play: as the Get started page does.
    let (s, a) = call_as(&env, Some(&session), Method::POST, "/v1/assets", Some(asset_body)).await;
    assert_eq!(s, StatusCode::CREATED, "{a}");
    let id = a["id"].as_str().unwrap().to_string();
    let deadline = Instant::now() + Duration::from_secs(300);
    loop {
        let (_, a) = call_as(&env, Some(&session), Method::GET, &format!("/v1/assets/{id}"), None).await;
        if a["state"] == "committed" {
            break;
        }
        assert!(a["state"] != "failed" && Instant::now() < deadline, "{a:#}");
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    let (s, pb) = call_as(&env, Some(&session), Method::POST, "/v1/playback-ids", Some(json!({"asset_id": id, "policy": "public"}))).await;
    assert_eq!(s, StatusCode::CREATED, "{pb}");
    let base = serve_edge(&env).await;
    let url = format!("{base}/{}.m3u8", pb["id"].as_str().unwrap());
    assert_eq!(tokio::task::spawn_blocking(move || ffprobe_frames(&url)).await.unwrap(), 150, "it plays");

    // Sign in again, sign out.
    let (s, _) = call_as(&env, None, Method::POST, "/v1/login", Some(json!({"email": "ana@example.com", "password": "wrong password!"}))).await;
    assert_eq!(s, StatusCode::UNAUTHORIZED);
    let (s, l) = call_as(&env, None, Method::POST, "/v1/login", Some(json!({"email": "ANA@example.com", "password": "correct horse battery"}))).await;
    assert_eq!((s, l["email_verified"].as_bool()), (StatusCode::OK, Some(true)), "{l}");
    let s2 = l["session"]["token"].as_str().unwrap().to_string();
    assert_eq!(call_as(&env, Some(&s2), Method::POST, "/v1/logout", None).await.0, StatusCode::NO_CONTENT);
    let (s, e) = call_as(&env, Some(&s2), Method::GET, "/v1/me", None).await;
    assert_eq!((s, e["code"].as_str()), (StatusCode::UNAUTHORIZED, Some("auth.session_expired")));

    // The free tier: 1,000 encoded minutes, then registration is refused (402).
    let (_, b) = call_as(&env, Some(&session), Method::GET, "/v1/billing", None).await;
    assert_eq!((b["plan"].as_str(), b["limits"]["encoded_minutes"].as_f64()), (Some("free"), Some(1000.0)), "{b}");
    let tenant: uuid::Uuid = me["tenant_id"].as_str().unwrap().parse().unwrap();
    tessera_db::sqlx::query("INSERT INTO usage_events (tenant_id, kind, quantity) VALUES ($1, 'encode.source_minutes', 1000)")
        .bind(tenant)
        .execute(&env.t.owner)
        .await
        .unwrap();
    let (s, e) = call_as(&env, Some(&session), Method::POST, "/v1/assets", Some(json!({"connection_id": conn, "path": "videos/launch.mp4"}))).await;
    assert_eq!((s, e["code"].as_str()), (StatusCode::PAYMENT_REQUIRED, Some("plan.limit_reached")), "{e}");
    env.t.cleanup().await;
}

#[derive(Default)]
struct FakeStripe {
    calls: std::sync::Mutex<Vec<(String, std::collections::HashMap<String, String>)>>,
}

async fn fake_stripe(
    axum::extract::State(s): axum::extract::State<Arc<FakeStripe>>,
    uri: axum::http::Uri,
    headers: axum::http::HeaderMap,
    axum::Form(f): axum::Form<std::collections::HashMap<String, String>>,
) -> axum::response::Response {
    let auth = headers.get("authorization").and_then(|v| v.to_str().ok()).unwrap_or_default();
    let want = format!("Basic {}", base64::Engine::encode(&base64::engine::general_purpose::STANDARD, "sk_test_fake:"));
    if auth != want {
        return (StatusCode::UNAUTHORIZED, axum::Json(json!({"error": {"message": "bad key"}}))).into_response();
    }
    s.calls.lock().unwrap().push((uri.path().to_string(), f));
    match uri.path() {
        "/v1/checkout/sessions" => axum::Json(json!({"id": "cs_test_1", "url": "https://checkout.stripe.test/cs_test_1"})).into_response(),
        "/v1/billing/meter_events" => axum::Json(json!({"object": "billing.meter_event"})).into_response(),
        _ => StatusCode::NOT_FOUND.into_response(),
    }
}

fn stripe_sign(secret: &str, body: &str) -> String {
    use hmac::Mac;
    let t = time::OffsetDateTime::now_utc().unix_timestamp();
    let mut mac = hmac::Hmac::<sha2::Sha256>::new_from_slice(secret.as_bytes()).unwrap();
    mac.update(format!("{t}.{body}").as_bytes());
    format!("t={t},v1={}", hex::encode(mac.finalize().into_bytes()))
}

/// Week 23: billing in test mode against a fake Stripe: Checkout, the signed
/// webhook switching the plan, usage reported to Stripe meters, cancellation.
#[tokio::test]
async fn stripe_test_mode_billing() {
    let s = Arc::new(FakeStripe::default());
    let app = axum::Router::new().fallback(fake_stripe).with_state(s.clone());
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let fake = format!("http://{}", l.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    // Build an Env whose config carries Stripe.
    let t = match TestDb::create().await {
        Some(t) => t,
        None => return,
    };
    let keys_b64 = MasterKey::generate_base64();
    let keys = KeyWrapper::Local(MasterKey::from_base64(&keys_b64).unwrap());
    let state = AppState::new(
        t.db.clone(),
        keys,
        ApiConfig {
            dev_mode: true,
            stripe: Some(tessera_api::billing::StripeConfig {
                secret_key: tessera_core::SecretString::new("sk_test_fake"),
                webhook_secret: tessera_core::SecretString::new("whsec_stripe_test"),
                price_pro: "price_pro_test".into(),
                api_base: fake.clone(),
                return_url: "http://127.0.0.1:8080/dashboard".into(),
            }),
            ..Default::default()
        },
        None,
    );
    let api = router(state.clone());
    let call = |auth: Option<String>, method: Method, path: &str, body: Option<Value>, extra: Option<(&str, String)>| {
        let (api, path) = (api.clone(), path.to_string());
        let extra = extra.map(|(k, v)| (k.to_string(), v));
        async move {
            let mut req = axum::http::Request::builder().method(method).uri(path);
            if let Some(a) = auth {
                req = req.header("authorization", format!("Bearer {a}"));
            }
            if let Some((k, v)) = extra {
                req = req.header(k, v);
            }
            let raw = body.map(|b| b.to_string()).unwrap_or_default();
            let req = req.header("content-type", "application/json").body(axum::body::Body::from(raw)).unwrap();
            let r = api.oneshot(req).await.unwrap();
            let st = r.status();
            let b = axum::body::to_bytes(r.into_body(), usize::MAX).await.unwrap();
            (st, serde_json::from_slice::<Value>(&b).unwrap_or(Value::Null))
        }
    };
    let (_, me) = call(None, Method::POST, "/v1/signup", Some(json!({"email": "bo@example.com", "password": "a long password"})), None).await;
    let session = me["session"]["token"].as_str().unwrap().to_string();
    let tenant = me["tenant_id"].as_str().unwrap().to_string();

    let (st, c) = call(Some(session.clone()), Method::POST, "/v1/billing/checkout", Some(json!({"plan": "pro"})), None).await;
    assert_eq!(st, StatusCode::CREATED, "{c}");
    assert_eq!(c["url"], "https://checkout.stripe.test/cs_test_1");
    let calls = s.calls.lock().unwrap().clone();
    let (path, form) = &calls[0];
    assert_eq!(path, "/v1/checkout/sessions");
    assert_eq!((form["mode"].as_str(), form["line_items[0][price]"].as_str()), ("subscription", "price_pro_test"));
    assert_eq!((form["client_reference_id"].as_str(), form["customer_email"].as_str()), (tenant.as_str(), "bo@example.com"));

    // Stripe calls back: a forged event is refused, a signed one makes the tenant pro.
    let event = json!({"type": "checkout.session.completed", "data": {"object": {"client_reference_id": tenant, "customer": "cus_test_1", "subscription": "sub_test_1"}}}).to_string();
    let (st, _) = call(None, Method::POST, "/stripe/webhook", Some(serde_json::from_str(&event).unwrap()), Some(("stripe-signature", "t=1,v1=00".into()))).await;
    assert_eq!(st, StatusCode::BAD_REQUEST);
    let raw_post = |body: String, sig: String| {
        let api = api.clone();
        async move {
            api.oneshot(
                axum::http::Request::post("/stripe/webhook").header("stripe-signature", sig).body(axum::body::Body::from(body)).unwrap(),
            )
            .await
            .unwrap()
            .status()
        }
    };
    assert_eq!(raw_post(event.clone(), stripe_sign("whsec_stripe_test", &event)).await, StatusCode::NO_CONTENT);
    let (_, b) = call(Some(session.clone()), Method::GET, "/v1/billing", None, None).await;
    assert_eq!((b["plan"].as_str(), b["stripe"]["customer"].as_str()), (Some("pro"), Some("cus_test_1")), "{b}");
    assert!(b["limits"].is_null(), "no free-tier limits on pro");

    // Usage since the upgrade goes to Stripe's meters, once.
    let tid: uuid::Uuid = tenant.parse().unwrap();
    tessera_db::sqlx::query("INSERT INTO usage_events (tenant_id, kind, quantity, occurred_at) VALUES ($1, 'encode.source_minutes', 42.2, now()), ($1, 'delivery.bytes', $2, now())")
        .bind(tid)
        .bind(tessera_api::billing::BYTES_PER_DELIVERED_MINUTE * 10.0)
        .execute(&t.owner)
        .await
        .unwrap();
    tessera_db::sqlx::query("UPDATE tenants SET billing_reported_through = now() - interval '1 minute' WHERE id = $1")
        .bind(tid)
        .execute(&t.owner)
        .await
        .unwrap();
    let r = tessera_api::janitor::run_once(&state).await.unwrap();
    assert_eq!(r.usage_reports, 2, "{r:?}");
    let meters: Vec<_> = s.calls.lock().unwrap().iter().filter(|(p, _)| p == "/v1/billing/meter_events").cloned().collect();
    let value = |name: &str| meters.iter().find(|(_, f)| f["event_name"] == name).map(|(_, f)| f["payload[value]"].clone());
    assert_eq!(value("tessera_encoded_minutes").as_deref(), Some("43"), "{meters:?}");
    assert_eq!(value("tessera_delivered_minutes").as_deref(), Some("10"));
    assert!(meters.iter().all(|(_, f)| f["payload[stripe_customer_id]"] == "cus_test_1"));
    assert_eq!(tessera_api::janitor::run_once(&state).await.unwrap().usage_reports, 0, "reported once");

    // Cancellation: back to free.
    let ended = json!({"type": "customer.subscription.deleted", "data": {"object": {"customer": "cus_test_1", "status": "canceled"}}}).to_string();
    assert_eq!(raw_post(ended.clone(), stripe_sign("whsec_stripe_test", &ended)).await, StatusCode::NO_CONTENT);
    let (_, b) = call(Some(session), Method::GET, "/v1/billing", None, None).await;
    assert_eq!(b["plan"], "free", "{b}");
    t.cleanup().await;
}

/// Week 23 acceptance on real storage: a stranger signs up, connects Backblaze B2
/// through its S3 API (R2 is the spec's example; same protocol, R2 account
/// pending), registers a video in the bucket and plays it. Needs B2_* secrets.
///
/// ```text
/// TESSERA_STRANGER_CLIP=D:/tessera-media/e20/tos_30s.mp4 cargo test -p tessera-api --test api stranger_on_b2 -- --ignored --nocapture
/// ```
#[tokio::test]
#[ignore = "acceptance: real Backblaze B2"]
async fn stranger_on_b2() {
    let Ok(clip) = std::env::var("TESSERA_STRANGER_CLIP") else {
        eprintln!("SKIPPED: set TESSERA_STRANGER_CLIP");
        return;
    };
    let secrets = tessera_connector::config::Secrets::load(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../secrets.local.env"),
    )
    .unwrap();
    let (Some(bucket), Some(key_id), Some(app_key)) = (secrets.get("B2_BUCKET"), secrets.get("B2_KEY_ID"), secrets.get("B2_APP_KEY")) else {
        eprintln!("SKIPPED: B2_* secrets not set");
        return;
    };
    // B2 tells us its S3 endpoint.
    let auth: Value = reqwest::Client::new()
        .get("https://api.backblazeb2.com/b2api/v3/b2_authorize_account")
        .basic_auth(&key_id, Some(&app_key))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let endpoint = auth["apiInfo"]["storageApi"]["s3ApiUrl"].as_str().expect("s3ApiUrl").to_string();
    let region = endpoint.trim_start_matches("https://s3.").split('.').next().unwrap().to_string();

    // The stranger's video is already in their bucket.
    let source = format!("tessera/sources/stranger-{}.mp4", time::OffsetDateTime::now_utc().unix_timestamp());
    let uploader = tessera_connector::Connection::open(
        "b2-upload",
        tessera_connector::ConnectionConfig {
            scheme: "s3".into(),
            tier: None,
            options: [
                ("root", "/"), ("bucket", bucket.as_str()), ("endpoint", endpoint.as_str()), ("region", region.as_str()),
                ("access_key_id", key_id.as_str()), ("secret_access_key", app_key.as_str()), ("disable_config_load", "true"),
            ]
            .into_iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect(),
            quota: None,
            outside_probe: None,
        },
    )
    .unwrap();
    uploader.write(&source, bytes::Bytes::from(std::fs::read(&clip).unwrap())).await.unwrap();

    let Some(env) = Env::new(false).await else { return };
    let (_, me) = call_as(&env, None, Method::POST, "/v1/signup", Some(json!({"email": "stranger@example.com", "password": "a stranger's password"}))).await;
    let session = me["session"]["token"].as_str().unwrap().to_string();
    // Production mode returns no link (mail); verify the way the link would.
    let tenant: uuid::Uuid = me["tenant_id"].as_str().unwrap().parse().unwrap();
    tessera_db::sqlx::query("UPDATE users SET email_verified_at = now() WHERE tenant_id = $1").bind(tenant).execute(&env.t.owner).await.unwrap();

    let started = Instant::now();
    let (s, c) = call_as(&env, Some(&session), Method::POST, "/v1/connections", Some(json!({
        "name": "my-b2", "provider": "b2", "bucket": bucket, "endpoint": endpoint, "region": region, "root": "tessera",
        "credentials": {"access_key_id": key_id, "secret_access_key": app_key},
    }))).await;
    assert_eq!(s, StatusCode::CREATED, "{c}");
    let conn = c["id"].as_str().unwrap().to_string();
    let c = loop {
        let (_, c) = call_as(&env, Some(&session), Method::GET, &format!("/v1/connections/{conn}"), None).await;
        if c["state"] != "verifying" {
            break c;
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    };
    assert_eq!(c["state"], "active", "{c:#}");
    let (s, a) = call_as(&env, Some(&session), Method::POST, "/v1/assets", Some(json!({"connection_id": conn, "path": source}))).await;
    assert_eq!(s, StatusCode::CREATED, "{a}");
    let id = a["id"].as_str().unwrap().to_string();
    let deadline = Instant::now() + Duration::from_secs(1800);
    loop {
        let (_, a) = call_as(&env, Some(&session), Method::GET, &format!("/v1/assets/{id}"), None).await;
        if a["state"] == "committed" {
            break;
        }
        assert!(a["state"] != "failed" && Instant::now() < deadline, "{a:#}");
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
    let (_, pb) = call_as(&env, Some(&session), Method::POST, "/v1/playback-ids", Some(json!({"asset_id": id, "policy": "public"}))).await;
    let base = serve_edge(&env).await;
    let url = format!("{base}/{}.m3u8", pb["id"].as_str().unwrap());
    let frames = tokio::task::spawn_blocking(move || ffprobe_frames(&url)).await.unwrap();
    eprintln!("stranger on B2: signed up -> playing in {:.0} s; {frames} frames", started.elapsed().as_secs_f64());
    assert_eq!(frames, ffprobe_frames(&clip));

    // Tidy the bucket: the asset's folder and the source.
    call_as(&env, Some(&session), Method::DELETE, &format!("/v1/assets/{id}"), None).await;
    tokio::time::sleep(Duration::from_secs(5)).await;
    let _ = uploader.delete(&source).await;
    env.t.cleanup().await;
}

/// Week 24 acceptance: "every endpoint has an example request and response tested in
/// CI". Every operation in the OpenAPI document has an example
/// (`tessera_api::examples`), and running them in order against a live API returns
/// each example's status with every field of its example response.
#[tokio::test]
async fn every_endpoint_has_a_tested_example() {
    use tessera_api::examples::{examples, fill_json, fill_path};
    // Coverage first: no endpoint without an example.
    let doc = tessera_api::openapi::document();
    let ex = examples();
    for (path, ops) in doc["paths"].as_object().unwrap() {
        for m in ["get", "post", "patch", "delete"] {
            if ops.get(m).is_some() {
                assert!(
                    ex.iter().any(|e| e.path == path && e.method.eq_ignore_ascii_case(m)),
                    "{} {path} has no example",
                    m.to_uppercase()
                );
                assert!(ops[m]["x-codeSamples"].is_array(), "{m} {path}: no curl sample");
            }
        }
    }

    // A live API: inline jobs, a webhook receiver, a fake Google and a fake Stripe.
    let g = Arc::new(FakeGoogle::default());
    let st = Arc::new(FakeStripe::default());
    let rx = Arc::new(Receiver::default());
    let serve = |router: axum::Router| async move {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", l.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(l, router).await.unwrap() });
        base
    };
    let google_base = serve(axum::Router::new().route("/token", axum::routing::post(fake_google_token)).with_state(g.clone())).await;
    let stripe_base = serve(axum::Router::new().fallback(fake_stripe).with_state(st.clone())).await;
    let hook_base = serve(axum::Router::new().fallback(receive).with_state(rx.clone())).await;
    // SAFETY: test-only override, set before any Drive client in this test is built.
    unsafe { std::env::set_var("TESSERA_GOOGLE_TOKEN_URL", format!("{google_base}/token")) };
    let Some(t) = TestDb::create().await else { return };
    let keys = KeyWrapper::Local(MasterKey::from_base64(&MasterKey::generate_base64()).unwrap());
    let deps = Arc::new(Deps {
        db: t.db.clone(),
        keys: keys.clone(),
        probe: ProbeCommand::default(),
        proxy: ProxyConfig::default(),
        worker_id: "examples".into(),
        media: test_media(),
        d3: None,
    });
    let mut google = tessera_api::GoogleConfig::new(
        "tessera-client.apps.googleusercontent.com".into(),
        tessera_core::SecretString::new("client-secret"),
        "https://api.example".into(),
    );
    google.token_url = format!("{google_base}/token");
    google.picker_api_key = Some("AIza-test".into());
    google.app_id = Some("123456789012".into());
    let state = AppState::new(
        t.db.clone(),
        keys,
        ApiConfig {
            dev_mode: true,
            google: Some(google),
            stripe: Some(tessera_api::billing::StripeConfig {
                secret_key: tessera_core::SecretString::new("sk_test_fake"),
                webhook_secret: tessera_core::SecretString::new("whsec_stripe_test"),
                price_pro: "price_pro_test".into(),
                api_base: stripe_base,
                return_url: "http://127.0.0.1:8080/dashboard".into(),
            }),
            ..Default::default()
        },
        Some(tessera_workflow::Orchestrator::Inline(deps)),
    );
    tokio::spawn(tessera_api::webhooks::background(state.clone(), Duration::from_millis(200)));
    let api = router(state.clone());
    let dir = tempfile::tempdir().unwrap();
    if !make_av_clip(&dir.path().join("in/intro.mp4"), "1280x720", 6).await {
        eprintln!("SKIPPED: ffmpeg not available");
        return;
    }
    std::fs::create_dir_all(dir.path().join("incoming")).unwrap();

    let mut vars: HashMap<String, String> = HashMap::new();
    vars.insert("fs_dir".into(), dir.path().to_string_lossy().into_owned());
    vars.insert("hook_url".into(), format!("{hook_base}/ok"));
    let send = |method: &str, path: String, body: Option<Value>, auth: Option<String>| {
        let (api, method) = (api.clone(), Method::from_bytes(method.as_bytes()).unwrap());
        async move {
            let mut req = axum::http::Request::builder().method(method).uri(path);
            if let Some(a) = auth {
                req = req.header("authorization", format!("Bearer {a}"));
            }
            let req = match body {
                Some(b) => req.header("content-type", "application/json").body(axum::body::Body::from(b.to_string())).unwrap(),
                None => req.body(axum::body::Body::empty()).unwrap(),
            };
            let r = api.oneshot(req).await.unwrap();
            let status = r.status().as_u16();
            let b = axum::body::to_bytes(r.into_body(), usize::MAX).await.unwrap();
            (status, serde_json::from_slice::<Value>(&b).unwrap_or(Value::Null))
        }
    };
    for e in &ex {
        if e.path == "/v1/connections/{id}/picker" && !vars.contains_key("gdrive") {
            // The browser's leg of the connect flow: Google redirects to the callback.
            let url = url::Url::parse(&vars["google_state"]).unwrap();
            let state_param = url.query_pairs().find(|(k, _)| k == "state").unwrap().1.into_owned();
            let r = api
                .clone()
                .oneshot(axum::http::Request::get(format!("/oauth/google/callback?code=good-code&state={state_param}")).body(axum::body::Body::empty()).unwrap())
                .await
                .unwrap();
            assert_eq!(r.status(), StatusCode::OK);
            let (_, list) = send("GET", "/v1/connections".into(), None, vars.get("session").cloned()).await;
            let id = list["data"].as_array().unwrap().iter().find(|c| c["provider"] == "gdrive").unwrap()["id"].as_str().unwrap().to_string();
            // Its conformance run cannot reach Drive with a fake token: settle, then mark it active.
            let deadline = Instant::now() + Duration::from_secs(300);
            while send("GET", format!("/v1/connections/{id}"), None, vars.get("session").cloned()).await.1["state"] == "verifying" {
                assert!(Instant::now() < deadline, "the Drive connection's conformance run did not finish");
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
            tessera_db::sqlx::query("UPDATE connections SET state = 'active', last_error = NULL WHERE provider = 'gdrive'").execute(&t.owner).await.unwrap();
            vars.insert("gdrive".into(), id);
        }
        let path = fill_path(e.path, e.fill, &vars);
        let auth = match e.auth {
            Some("") => None,
            Some(name) => vars.get(name).cloned(),
            None => vars.get("session").cloned(),
        };
        let (status, got) = send(e.method, path.clone(), e.body.as_ref().map(|b| fill_json(b, &vars)), auth).await;
        assert_eq!(status, e.status, "{} {path}: {got:#}", e.method);
        if let Some(want) = e.response.as_object() {
            for k in want.keys() {
                assert!(got.get(k).is_some(), "{} {}: field {k:?} missing from {got:#}", e.method, e.path);
            }
        }
        for (name, ptr) in e.capture {
            let v = got.pointer(ptr).unwrap_or_else(|| panic!("{} {}: nothing at {ptr}", e.method, e.path));
            vars.insert(name.to_string(), v.as_str().map(str::to_string).unwrap_or_else(|| v.to_string()));
        }
        if e.path == "/v1/signup" {
            // The emailed link, followed.
            tessera_db::sqlx::query("UPDATE users SET email_verified_at = now()").execute(&t.owner).await.unwrap();
        }
        if let Some((wpath, wfill, ptr, want)) = &e.wait {
            let p = fill_path(wpath, wfill, &vars);
            let deadline = Instant::now() + Duration::from_secs(300);
            loop {
                let (_, v) = send("GET", p.clone(), None, vars.get("session").cloned()).await;
                if v.pointer(ptr) == Some(want) {
                    break;
                }
                assert!(Instant::now() < deadline, "waiting for {p}{ptr} == {want}: {v:#}");
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        }
    }
    eprintln!("{} examples ran against a live API", ex.len());
    // The docs site renders this document; the status page reports the service.
    let get = |p: &'static str| {
        let api = api.clone();
        async move {
            let r = api.oneshot(axum::http::Request::get(p).body(axum::body::Body::empty()).unwrap()).await.unwrap();
            (r.status(), String::from_utf8(axum::body::to_bytes(r.into_body(), usize::MAX).await.unwrap().to_vec()).unwrap())
        }
    };
    let (s, docs) = get("/docs").await;
    assert!(s == StatusCode::OK && docs.contains("/openapi.json") && docs.contains("x-codeSamples"));
    let (s, status) = get("/status.json").await;
    let status: Value = serde_json::from_str(&status).unwrap();
    assert_eq!(s, StatusCode::OK);
    assert_eq!(status["status"], "operational", "{status:#}");
    let names: Vec<&str> = status["components"].as_array().unwrap().iter().map(|c| c["name"].as_str().unwrap()).collect();
    assert_eq!(names, ["api", "database", "jobs", "webhooks", "watch_folders"], "{status:#}");
    assert_eq!(get("/status").await.0, StatusCode::OK);
    t.cleanup().await;
}
