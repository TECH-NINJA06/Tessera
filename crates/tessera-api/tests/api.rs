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

#[derive(Default)]
struct Tenant {
    token: String,
    id: uuid::Uuid,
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
        Self::build_full(dev_mode, mode, media, None).await
    }

    async fn build_full(
        dev_mode: bool,
        mode: Mode,
        media: MediaConfig,
        google: Option<tessera_api::GoogleConfig>,
    ) -> Option<(Env, Option<tokio::sync::mpsc::UnboundedReceiver<AssetJob>>, Arc<Deps>)> {
        Self::build_config(dev_mode, mode, media, ApiConfig { google, ..Default::default() }).await
    }

    /// `base` supplies every setting the harness does not fix itself.
    async fn build_config(
        dev_mode: bool,
        mode: Mode,
        media: MediaConfig,
        base: ApiConfig,
    ) -> Option<(Env, Option<tokio::sync::mpsc::UnboundedReceiver<AssetJob>>, Arc<Deps>)> {
        let t = TestDb::create().await?;
        let keys_b64 = MasterKey::generate_base64();
        let keys = KeyWrapper::Local(MasterKey::from_base64(&keys_b64).unwrap());
        let deps = Arc::new(Deps {
            db: t.db.clone(),
            creds: keys.clone().into(),
            probe: ProbeCommand::default(),
            proxy: ProxyConfig::default(),
            worker_id: "test".into(),
            media,
            region: None,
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
                ..base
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
            id: c.tenant_id,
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
        ..Default::default()
    };
    let unknown = Tenant {
        token: "Bearer ak_00000000000000000000.secret".into(),
        ..Default::default()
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
        ..Default::default()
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

    /// Give drive or agent connection `source` a streaming bucket: the tenant's own
    /// `fs` "bucket" at `dir`. Copies land in `dir/tessera/<asset>/<revision>`.
    async fn stream_from(&self, t: &Tenant, source: &str, dir: &std::path::Path) -> String {
        let (s, _, v) = self.call(Some(t), Method::POST, "/v1/connections", Some(fs_body(&format!("bucket-{source}"), dir)), None).await;
        assert_eq!(s, StatusCode::CREATED, "{v}");
        let bucket = v["id"].as_str().unwrap().to_string();
        assert_eq!(self.settled(t, &bucket).await["state"], "active");
        let (s, _, c) = self.call(Some(t), Method::PATCH, &format!("/v1/connections/{source}"), Some(json!({"streaming_connection_id": bucket})), None).await;
        assert_eq!((s, c["streaming_connection_id"].as_str()), (StatusCode::OK, Some(bucket.as_str())), "{c}");
        bucket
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

/// Phase 2 week 18: a lazy asset writes only the 360p and 720p anchors; a session that plays 720p gets 1080p built,
/// three sessions get the rest. New rungs appear only in sessions that start after them.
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


/// Week 10: a worker dies in the middle of the ladder. Readers keep seeing the intact fast-start generation; the
/// revision is found in flight, resumed, and commits a playable generation 2.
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
    let dry = recovery::rebuild_d0(&deps.db, deps.creds.keys().unwrap(), tenant, conn_id, false).await.unwrap();
    assert_eq!((dry.commits_found, dry.rebuilt), (1, 1));
    let applied = recovery::rebuild_d0(&deps.db, deps.creds.keys().unwrap(), tenant, conn_id, true).await.unwrap();
    assert_eq!(applied.rebuilt, 1);
    let (s, _, v) = env.call(Some(&t), Method::GET, &format!("/v1/assets/{asset}"), None, None).await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(v["state"], "committed", "{v:#}");
    assert_eq!(v["path"], "in/crash.mp4");
    assert_eq!(v["revisions"][0]["rungs_materialized"], json!(["240p", "360p", "480p"]));
    let again = recovery::rebuild_d0(&deps.db, deps.creds.keys().unwrap(), tenant, conn_id, true).await.unwrap();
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


/// Week 6 ("workflow engine in place"): the job graph on a real Temporal server. Needs `--features temporal` and
/// `temporal server start-dev` on TESSERA_TEST_TEMPORAL_URL (default 127.0.0.1:7233); skipped otherwise.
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

/// Phase 2 week 18 on Temporal: a materialization fans its chunks out over every worker (E2's "16 parallel chunks").
/// Two workers with one encode slot each share a three-chunk 1080p rung; the commit reads their results from storage.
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
            creds: deps.creds.clone(),
            probe: ProbeCommand::default(),
            proxy: ProxyConfig::default(),
            worker_id: name.into(),
            media,
            region: None,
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

/// Week 19 on Temporal: a Tier B revision's steps run on the worker that holds its D1 copy. Two workers with separate
/// scratch disks;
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
            creds: deps.creds.clone(),
            probe: ProbeCommand::default(),
            proxy: ProxyConfig::default(),
            worker_id: name.into(),
            media,
            region: None,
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
    let bucket = tempfile::tempdir().unwrap();
    env.stream_from(&t, &conn, bucket.path()).await;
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

/// Phase 1 acceptance (scaled down): "varied files (codecs, containers, rotations, VFR, broken files) process with no
/// worker crash; every rejection has a reason code".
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

/// E2 (spec: "How long does on-demand rung materialization take? 1 h source, 1080p rung, 16 parallel chunks; rung
/// committed within 5 min") and the lazy policy's write-back ("about 1.8 GB per source hour").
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

/// E2 with chunk fan-out: `TESSERA_E2_WORKERS` lists CPU affinity masks (hex), one `tessera-worker` process per mask,
/// each with one encode slot (`--features temporal`, a Temporal dev server, and a release `tessera-worker` built).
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

/// Phase 2 week 19 through drive emulation (a dev `fs` connection that behaves as Tier B): the source is read once into D1, every step reads that
/// copy, outputs are one file per chunk with byte-range playlists, and the edge serves…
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

    // Its videos stream from the customer's own bucket: without one, a clear refusal.
    let register = json!({"connection_id": conn, "path": "in/drive.mp4"});
    let (s, _, e) = env.call(Some(&t), Method::POST, "/v1/assets", Some(register.clone()), None).await;
    assert_eq!((s, e["code"].as_str()), (StatusCode::CONFLICT, Some("connection.streaming_required")), "{e}");
    let patch = async |id: &str, to: &str| env.call(Some(&t), Method::PATCH, &format!("/v1/connections/{id}"), Some(json!({"streaming_connection_id": to})), None).await;
    let (s, _, e) = patch(&conn, &conn).await;
    assert_eq!((s, e["code"].as_str()), (StatusCode::UNPROCESSABLE_ENTITY, Some("connection.invalid_options")), "a drive cannot stream: {e}");
    let bucket_dir = tempfile::tempdir().unwrap();
    let bucket = env.stream_from(&t, &conn, bucket_dir.path()).await;
    let (s, _, e) = patch(&bucket, &conn).await;
    assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY, "a bucket streams by itself: {e}");
    let (other, id) = (env.tenant("other").await, conn.clone());
    let (s, _, _) = env.call(Some(&other), Method::PATCH, &format!("/v1/connections/{id}"), Some(json!({"streaming_connection_id": bucket})), None).await;
    assert_eq!(s, StatusCode::NOT_FOUND);
    let theirs = env.active_fs_connection(&other, bucket_dir.path()).await;
    let (s, _, _) = patch(&conn, &theirs).await;
    assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY, "another tenant's bucket");
    let (s, _, e) = env.call(Some(&t), Method::DELETE, &format!("/v1/connections/{bucket}"), None, None).await;
    assert_eq!((s, e["code"].as_str()), (StatusCode::CONFLICT, Some("connection.in_use")), "{e}");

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

/// Week 19 acceptance on real Google Drive: "A 10 GB Drive file processes with exactly one full read, verified in
/// provider logs". Needs `GDRIVE_*` in secrets.local.env (a dedicated test account) and the file's id:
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
    let bucket = tempfile::tempdir().unwrap();
    env.stream_from(&t, &conn, bucket.path()).await;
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
    let Some((env, _, _)) = Env::build_full(true, Mode::None, test_media(), Some(google)).await else { return };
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

/// Week 20 acceptance through drive emulation: "A Tier B asset plays with the source drive disconnected". Every
/// object is pinned in D3 as it is written;
#[tokio::test]
async fn tier_b_plays_from_d3_with_the_drive_disconnected() {
    let d3_dir = tempfile::tempdir().unwrap();
    let Some((env, _, _)) = Env::build_full(true, Mode::Inline, test_media(), None).await else { return };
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
    env.stream_from(&t, &conn, d3_dir.path()).await;
    let (_, _, v) = env.call(Some(&t), Method::POST, "/v1/assets", Some(json!({"connection_id": conn, "path": "in/b.mp4"})), None).await;
    let id = v["id"].as_str().unwrap().to_string();
    let v = env.until_state(&t, &id, &["committed"], 300).await;
    assert_eq!(v["state"], "committed", "{v:#}");
    let rev = v["revisions"][0]["id"].as_str().unwrap().to_string();

    // Pinned: D3 holds the same revision, commit record included.
    let pinned = d3_dir.path().join("tessera").join(&id).join(&rev);
    let archive = drive.path().join("tessera").join(&id).join(&rev);
    for f in ["tessera.json", "index.json", "hls/master.m3u8", "dash/manifest.mpd", "cmaf/720p/init.mp4", "cmaf/720p/chunk_00001.mp4", "thumbs/poster.jpg"] {
        let (a, b) = (std::fs::read(archive.join(f)).unwrap(), std::fs::read(pinned.join(f)).unwrap_or_default());
        assert_eq!(tessera_packager::sha256_hex(&a), tessera_packager::sha256_hex(&b), "{f} pinned in D3");
    }

    // Disconnect the drive: its files are gone and the connection's credentials
    // destroyed (what a revoke or a DELETE leaves).
    std::fs::remove_dir_all(drive.path()).unwrap();
    tessera_db::sqlx::query("UPDATE connections SET state = 'failed', credentials = NULL WHERE tier = 'B'")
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
    while d3_dir.path().join("tessera").join(&id).exists() {
        assert!(Instant::now() < deadline, "D3 copy not deleted");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    env.t.cleanup().await;
}


/// Week 20: customer-owned OAuth client mode. The customer's client and a broader scope go into the consent URL and
/// the code exchange; the connection records it; Tessera's own client stays at drive.file;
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
    let Some((env, _, _)) = Env::build_full(true, Mode::None, test_media(), Some(google)).await else { return };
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

/// Week 20 acceptance on real Google Drive: "A Tier B asset plays with the source drive disconnected". A Drive file
/// is processed with D3 configured;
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
    std::fs::create_dir_all(work.join("bucket")).unwrap();
    let mut media = MediaConfig::default();
    media.scratch_dir = work.join("scratch");
    let Some((env, _, _)) = Env::build_full(true, Mode::Inline, media, None).await else { return };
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
    env.stream_from(&t, &conn, &work.join("bucket")).await;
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

/// Week 21 on real Google Drive: a watch folder fed by Drive's change feed.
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
    std::fs::create_dir_all(work.join("bucket")).unwrap();
    let mut media = MediaConfig::default();
    media.scratch_dir = work.join("scratch");
    let Some((env, _, _)) = Env::build_full(true, Mode::Inline, media, None).await else { return };
    let t = env.tenant("drive").await;
    let (_, _, c) = env
        .call(Some(&t), Method::POST, "/v1/connections", Some(json!({
            "name": "drive", "provider": "gdrive", "root": "tessera-out",
            "credentials": {"refresh_token": refresh, "client_id": cid, "client_secret": secret},
        })), None)
        .await;
    let conn = c["id"].as_str().unwrap().to_string();
    assert_eq!(env.settled(&t, &conn).await["state"], "active");
    env.stream_from(&t, &conn, &work.join("bucket")).await;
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

/// Week 22: webhooks are signed per Standard Webhooks (verified with the official `standardwebhooks` library),
/// emitted with the state changes, retried with backoff, dead-lettered after 72 h, and replayable.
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

/// Week 22: the TypeScript, Python and Go SDKs against a live API and edge: each registers a source, waits for it,
/// signs a viewer token that the edge accepts, and verifies a webhook signed by the server.
#[tokio::test]
async fn sdks_work_against_a_live_api() {
    let Some(env) = Env::new(true).await else { return };
    let t = env.tenant("sdk").await;
    let mut c = env.t.owner.acquire().await.unwrap();
    tessera_db::features::set(&mut c, t.id, tessera_core::features::Feature::SemanticClips, true).await.unwrap();
    drop(c);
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

/// Week 23 acceptance, the path a stranger takes in the dashboard: sign up, verify the email, connect storage,
/// register a video, play it. Plus sign-in and out, the free tier's limits, and nothing done without verification.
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

/// Week 23 acceptance on real storage: a stranger signs up, connects Backblaze B2 through its S3 API (R2 is the spec's example; same protocol, R2
/// account pending), registers a video in the bucket and plays it. Needs B2_* secrets.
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

/// Week 24 acceptance: "every endpoint has an example request and response tested in CI".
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
        creds: keys.clone().into(),
        probe: ProbeCommand::default(),
        proxy: ProxyConfig::default(),
        worker_id: "examples".into(),
        media: test_media(),
        region: None,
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
            // Phase 4: the operator turns the AI index and clips on for the scenario's account.
            tessera_db::sqlx::query("INSERT INTO tenant_features (tenant_id, feature, enabled) SELECT t.id, f, true FROM tenants t, unnest(ARRAY['ai_index', 'semantic_clips', 'live']) f").execute(&t.owner).await.unwrap();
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

/// ClickHouse for analytics tests: TESSERA_CLICKHOUSE_URL / _USER / _PASSWORD from
/// the environment or secrets.local.env, with a throwaway database.
fn test_clickhouse() -> Option<tessera_analytics::ClickHouse> {
    let setting = |key: &str| -> Option<String> {
        if let Ok(v) = std::env::var(key) {
            return Some(v);
        }
        let text = std::fs::read_to_string(std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../secrets.local.env")).ok()?;
        text.lines().find_map(|l| l.strip_prefix(key)?.strip_prefix('=').map(|v| v.trim().to_string()))
    };
    let url = setting("TESSERA_CLICKHOUSE_URL")?;
    let db = format!("tessera_test_{}", uuid::Uuid::new_v4().simple());
    let ch = tessera_analytics::ClickHouse::new(
        &url,
        &db,
        &setting("TESSERA_CLICKHOUSE_USER").unwrap_or_else(|| "default".into()),
        tessera_core::SecretString::new(setting("TESSERA_CLICKHOUSE_PASSWORD").unwrap_or_default()),
    )
    .unwrap();
    Some(ch)
}

/// Phase 3 week 25: "Beacons from 1,000 simulated sessions queryable within 60 s".
#[tokio::test]
async fn qoe_thousand_sessions_on_clickhouse() {
    let Some(ch) = test_clickhouse() else {
        eprintln!("SKIPPED: TESSERA_CLICKHOUSE_URL not set");
        return;
    };
    let analytics = Arc::new(tessera_analytics::Analytics::start(ch.clone(), Default::default()).await.unwrap());
    let base = ApiConfig { analytics: Some(analytics.clone()), ..Default::default() };
    let Some((env, _, _)) = Env::build_config(true, Mode::Inline, test_media(), base).await else { return };
    let t = env.tenant("qoe").await;
    let dir = tempfile::tempdir().unwrap();
    if !make_av_clip(&dir.path().join("in/clip.mp4"), "640x360", 4).await {
        eprintln!("SKIPPED: ffmpeg not available");
        return;
    }
    let conn = env.active_fs_connection(&t, dir.path()).await;
    let (_, _, a) = env.call(Some(&t), Method::POST, "/v1/assets", Some(json!({"connection_id": conn, "path": "in/clip.mp4"})), None).await;
    let asset = a["id"].as_str().unwrap().to_string();
    env.until_state(&t, &asset, &["committed"], 300).await;
    let (_, _, pb) = env.call(Some(&t), Method::POST, "/v1/playback-ids", Some(json!({"asset_id": asset, "policy": "public"})), None).await;
    let pid = pb["id"].as_str().unwrap().to_string();
    let edge = serve_edge(&env).await;

    const SESSIONS: usize = 1000;
    let uas = [
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
        "Mozilla/5.0 (iPhone; CPU iPhone OS 17_5 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.5 Mobile/15E148 Safari/604.1",
        "Mozilla/5.0 (Linux; Android 14; Pixel 8) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Mobile Safari/537.36",
        "Mozilla/5.0 (Web0S; Linux/SmartTV) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/87.0.4280.88 Safari/537.36",
    ];
    let countries = ["IN", "US", "DE", "BR", "JP"];
    let http = reqwest::Client::builder().pool_max_idle_per_host(64).build().unwrap();
    let enc = |s: &str| url::form_urlencoded::byte_serialize(s.as_bytes()).collect::<String>();
    let started = Instant::now();
    let results: Vec<Result<(), String>> = futures::stream::iter(0..SESSIONS)
        .map(|i| {
            let (http, edge, pid) = (http.clone(), edge.clone(), pid.clone());
            let (ua, country) = (uas[i % uas.len()], countries[i % countries.len()]);
            async move {
                let sid = format!("sim-{i:06}-{}", uuid::Uuid::new_v4().simple());
                let get = |url: String, cmcd: String| {
                    let sep = if url.contains('?') { '&' } else { '?' };
                    http.get(format!("{url}{sep}CMCD={}", enc(&cmcd))).header("user-agent", ua).header("cf-ipcountry", country).send()
                };
                let first_uri = |text: &str| text.lines().find(|l| !l.is_empty() && !l.starts_with('#')).map(str::to_string);
                let r = get(format!("{edge}/{pid}.m3u8"), format!(r#"cid="{pid}",ot=m,sf=h,sid="{sid}",su"#)).await.map_err(|e| e.to_string())?;
                if r.status() != 200 {
                    return Err(format!("master {}", r.status()));
                }
                let media = first_uri(&r.text().await.unwrap()).ok_or("no media playlist")?;
                let r = get(format!("{edge}{media}"), format!(r#"cid="{pid}",ot=m,sf=h,sid="{sid}",su"#)).await.map_err(|e| e.to_string())?;
                if r.status() != 200 {
                    return Err(format!("media playlist {}", r.status()));
                }
                let seg = first_uri(&r.text().await.unwrap()).ok_or("no segment")?;
                let seg = if seg.starts_with('/') { format!("{edge}{seg}") } else { seg };
                let br = [400, 800, 1600][i % 3];
                let r = get(seg, format!(r#"bl=0,br={br},cid="{pid}",d=4000,mtp={},ot=v,sf=h,sid="{sid}",st=v,su,tb=1600"#, 5000 + i)).await.map_err(|e| e.to_string())?;
                if r.status() != 200 {
                    return Err(format!("segment {}", r.status()));
                }
                r.bytes().await.map_err(|e| e.to_string())?;
                let startup = 300 + (i % 50) * 30;
                let rebuffer = if i % 10 == 0 { 1500 } else { 0 };
                for b in [
                    json!({"session_id": sid, "event": "start", "startup_ms": startup, "watch_ms": 0, "rung": "360p", "bitrate": br * 1000, "player": "hls.js", "format": "hls", "cdn": "edge", "viewer_id": format!("viewer-{}", i % 700)}),
                    json!({"session_id": sid, "event": "heartbeat", "startup_ms": startup, "watch_ms": 10_000, "rebuffer_count": (rebuffer > 0) as u8, "rebuffer_ms": rebuffer, "bitrate": br * 1000, "cdn": "edge"}),
                    json!({"session_id": sid, "event": "end", "startup_ms": startup, "watch_ms": 20_000, "rebuffer_count": (rebuffer > 0) as u8, "rebuffer_ms": rebuffer, "bitrate": br * 1000, "cdn": "edge"}),
                ] {
                    let r = http
                        .post(format!("{edge}/{pid}/beacon"))
                        .header("content-type", "text/plain")
                        .header("user-agent", ua)
                        .header("cf-ipcountry", country)
                        .body(b.to_string())
                        .send()
                        .await
                        .map_err(|e| e.to_string())?;
                    if r.status() != 204 {
                        return Err(format!("beacon {}", r.status()));
                    }
                }
                Ok(())
            }
        })
        .buffer_unordered(64)
        .collect()
        .await;
    let failed: Vec<_> = results.iter().filter_map(|r| r.as_ref().err()).collect();
    assert!(failed.is_empty(), "{} sessions failed, e.g. {:?}", failed.len(), &failed[..failed.len().min(3)]);
    let sent = started.elapsed();
    let last_beacon = Instant::now();

    // Queryable through the API within 60 s of the last beacon.
    let views = loop {
        let (s, _, v) = env.call(Some(&t), Method::GET, &format!("/v1/analytics/views?asset_id={asset}"), None, None).await;
        assert_eq!(s, StatusCode::OK, "{v}");
        if v["views"]["sessions"] == SESSIONS {
            break v["views"].clone();
        }
        assert!(last_beacon.elapsed() < Duration::from_secs(60), "not queryable within 60 s: {v:#}");
        tokio::time::sleep(Duration::from_millis(250)).await;
    };
    let lag = last_beacon.elapsed();
    eprintln!("week 25: {SESSIONS} sessions ({} beacons, {} CMCD requests) sent in {sent:?}; queryable {lag:?} after the last beacon", SESSIONS * 3, SESSIONS * 3);
    assert!(lag < Duration::from_secs(60));
    let expect_startup = (0..SESSIONS).map(|i| (300 + (i % 50) * 30) as f64).sum::<f64>() / SESSIONS as f64;
    assert!((views["avg_startup_ms"].as_f64().unwrap() - expect_startup).abs() < 1e-6, "{views}");
    assert_eq!(views["watch_seconds"], 20.0 * SESSIONS as f64);
    assert_eq!(views["rebuffer_seconds"], 1.5 * (SESSIONS / 10) as f64);
    assert_eq!(views["sessions_with_errors"], 0);

    // Every CMCD request is logged with its session, object type, outcome and viewer context.
    analytics.flush().await.unwrap();
    #[derive(serde::Deserialize, Debug)]
    struct C {
        requests: u64,
        sessions: u64,
        segments: u64,
        ok: u64,
        media_bytes: u64,
        devices: u64,
        countries: u64,
        startup_flagged: u64,
    }
    let c: Vec<C> = ch
        .query(
            "SELECT count() AS requests, uniqExact(session_id) AS sessions, countIf(object_type = 'v') AS segments,
                    countIf(status = 200) AS ok, sumIf(bytes, object_type = 'v') AS media_bytes,
                    uniqExact(device) AS devices, uniqExact(country) AS countries, countIf(startup = 1) AS startup_flagged
             FROM cmcd_requests WHERE tenant_id = {t:UUID} AND asset_id = {a:UUID}",
            &[("t", t.id.to_string()), ("a", asset.clone())],
        )
        .await
        .unwrap();
    let c = &c[0];
    assert_eq!((c.requests, c.sessions, c.segments, c.ok), (3 * SESSIONS as u64, SESSIONS as u64, SESSIONS as u64, 3 * SESSIONS as u64), "{c:?}");
    assert!(c.media_bytes > 0, "{c:?}");
    assert_eq!((c.devices, c.countries, c.startup_flagged), (3, 5, 3 * SESSIONS as u64), "desktop/mobile/tv; 5 countries: {c:?}");
    // Sessions carry device, country and a pseudonymous viewer id (never the raw one).
    #[derive(serde::Deserialize, Debug)]
    struct S {
        device: String,
        n: u64,
        viewers: u64,
    }
    let by_device: Vec<S> = ch
        .query(
            "SELECT device, count() AS n, uniqExact(viewer_id) AS viewers FROM (
                 SELECT session_id, max(device) AS device, max(viewer_id) AS viewer_id FROM sessions
                 WHERE tenant_id = {t:UUID} GROUP BY session_id) GROUP BY device ORDER BY device",
            &[("t", t.id.to_string())],
        )
        .await
        .unwrap();
    assert_eq!(by_device.iter().map(|s| (s.device.as_str(), s.n)).collect::<Vec<_>>(), vec![("desktop", 250), ("mobile", 500), ("tv", 250)]);
    assert!(by_device.iter().all(|s| s.viewers > 0));
    #[derive(serde::Deserialize)]
    struct R {
        raw: u64,
    }
    let raw: Vec<R> = ch
        .query("SELECT count() AS raw FROM beacons WHERE viewer_id LIKE 'viewer-%'", &[])
        .await
        .unwrap();
    assert_eq!(raw[0].raw, 0, "viewer ids are hashed at the edge");
    let snap = (analytics.beacons.stats.snapshot(), analytics.cmcd.stats.snapshot());
    assert_eq!((snap.0.dropped, snap.1.dropped), (0, 0), "{snap:?}");

    // Daily aggregates (kept after raw rows expire).
    tessera_api::janitor::rollup_recent(&analytics).await;
    #[derive(serde::Deserialize)]
    struct D {
        views: u64,
        viewers: u64,
    }
    let d: Vec<D> = ch
        .query("SELECT sum(views) AS views, sum(viewers) AS viewers FROM daily FINAL WHERE tenant_id = {t:UUID}", &[("t", t.id.to_string())])
        .await
        .unwrap();
    assert_eq!(d[0].views, SESSIONS as u64);
    assert!(d[0].viewers >= 700, "distinct viewers per breakdown cell");

    ch.drop_database().await.unwrap();
    env.t.cleanup().await;
}

// ---- Phase 3 week 26 ----

/// GET with the tenant's key; the raw body (exports are not JSON).
async fn get_raw(env: &Env, t: &Tenant, path: &str) -> (StatusCode, axum::http::HeaderMap, Vec<u8>) {
    let req = Request::get(path).header("authorization", &t.token).body(Body::empty()).unwrap();
    let r = env.app.clone().oneshot(req).await.unwrap();
    let (status, headers) = (r.status(), r.headers().clone());
    (status, headers, to_bytes(r.into_body(), usize::MAX).await.unwrap().to_vec())
}

/// Phase 3 week 26 acceptance: "Startup time and rebuffer ratio visible per asset". Sessions with varied devices,
/// countries and CDNs go through the real edge;
#[tokio::test]
async fn qoe_breakdowns_and_exports_on_clickhouse() {
    let Some(ch) = test_clickhouse() else {
        eprintln!("SKIPPED: TESSERA_CLICKHOUSE_URL not set");
        return;
    };
    let analytics = Arc::new(tessera_analytics::Analytics::start(ch.clone(), Default::default()).await.unwrap());
    let base = ApiConfig { analytics: Some(analytics.clone()), ..Default::default() };
    let Some((env, _, _)) = Env::build_config(true, Mode::Inline, test_media(), base).await else { return };
    let (t, other) = (env.tenant("qoe26").await, env.tenant("qoe26-other").await);
    let dir = tempfile::tempdir().unwrap();
    for name in ["a", "b"] {
        if !make_av_clip(&dir.path().join(format!("in/{name}.mp4")), "320x180", 2).await {
            eprintln!("SKIPPED: ffmpeg not available");
            return;
        }
    }
    let conn = env.active_fs_connection(&t, dir.path()).await;
    let mut assets = vec![];
    let mut pids = vec![];
    for name in ["a", "b"] {
        let (_, _, a) = env.call(Some(&t), Method::POST, "/v1/assets", Some(json!({"connection_id": conn, "path": format!("in/{name}.mp4")})), None).await;
        let id = a["id"].as_str().unwrap().to_string();
        env.until_state(&t, &id, &["committed"], 300).await;
        let (_, _, pb) = env.call(Some(&t), Method::POST, "/v1/playback-ids", Some(json!({"asset_id": id, "policy": "public"})), None).await;
        pids.push(pb["id"].as_str().unwrap().to_string());
        assets.push(id);
    }
    let (a, b) = (assets[0].clone(), assets[1].clone());
    let edge = serve_edge(&env).await;
    const DESKTOP: &str = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36";
    const IPHONE: &str = "Mozilla/5.0 (iPhone; CPU iPhone OS 17_5 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.5 Mobile/15E148 Safari/604.1";
    const TV: &str = "Mozilla/5.0 (Web0S; Linux/SmartTV) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/87.0.4280.88 Safari/537.36";
    // (asset, user agent, country, CDN, startup ms, watch ms, rebuffer ms, fails)
    let sessions = [
        (0, DESKTOP, "IN", "cdn-a", 400, 20_000, 0, false),
        (0, DESKTOP, "US", "cdn-a", 600, 20_000, 1_000, false),
        (0, IPHONE, "IN", "cdn-b", 1_000, 10_000, 2_000, false),
        (0, IPHONE, "US", "cdn-b", 1_400, 10_000, 0, true),
        (0, TV, "IN", "cdn-a", 800, 30_000, 0, false),
        (1, DESKTOP, "DE", "cdn-a", 300, 5_000, 0, false),
        (1, IPHONE, "DE", "cdn-b", 500, 5_000, 500, false),
    ];
    let http = reqwest::Client::new();
    for (i, (asset, ua, country, cdn, startup, watch, rebuffer, fails)) in sessions.into_iter().enumerate() {
        let sid = format!("w26-{i:03}-{}", uuid::Uuid::new_v4().simple());
        for body in [
            json!({"session_id": sid, "event": "start", "startup_ms": startup, "watch_ms": 0, "bitrate": 2_000_000, "cdn": cdn, "viewer_id": format!("viewer-{i}")}),
            json!({"session_id": sid, "event": if fails { "error" } else { "end" }, "watch_ms": watch, "rebuffer_ms": rebuffer, "rebuffer_count": (rebuffer > 0) as u8, "bitrate": 2_000_000, "cdn": cdn}),
        ] {
            let r = http
                .post(format!("{edge}/{}/beacon", pids[asset]))
                .header("content-type", "text/plain")
                .header("user-agent", ua)
                .header("cf-ipcountry", country)
                .body(body.to_string())
                .send()
                .await
                .unwrap();
            assert_eq!(r.status(), 204);
        }
    }
    analytics.flush().await.unwrap();
    let views = |q: String| {
        let (env, t) = (&env, &t);
        async move {
            let (s, _, v) = env.call(Some(t), Method::GET, &format!("/v1/analytics/views?{q}"), None, None).await;
            (s, v)
        }
    };
    let ok = |(s, v): (StatusCode, Value)| {
        assert_eq!(s, StatusCode::OK, "{v:#}");
        v
    };
    let close = |v: &Value, want: f64| (v.as_f64().unwrap() - want).abs() < 1e-9;

    // Per asset: startup time and rebuffer ratio.
    let one = ok(views(format!("asset_id={a}")).await);
    assert_eq!((one["source"].as_str(), one["views"]["sessions"].as_i64()), (Some("raw"), Some(5)), "{one:#}");
    assert!(close(&one["views"]["avg_startup_ms"], 840.0) && close(&one["views"]["rebuffer_ratio"], 3_000.0 / 93_000.0), "{one:#}");
    assert_eq!((one["views"]["p95_startup_ms"].as_f64(), one["views"]["viewers"].as_i64()), (Some(1_400.0), Some(5)));
    assert!(close(&one["views"]["error_rate"], 0.2) && close(&one["views"]["avg_bitrate_kbps"], 2_000.0), "{one:#}");
    let by_asset = ok(views("group_by=asset".into()).await);
    let g = by_asset["groups"].as_array().unwrap();
    assert_eq!(g.iter().map(|g| (g["key"].as_str().unwrap(), g["sessions"].as_i64().unwrap())).collect::<Vec<_>>(), [(a.as_str(), 5), (b.as_str(), 2)]);
    assert!(close(&g[1]["avg_startup_ms"], 400.0) && close(&g[1]["rebuffer_ratio"], 500.0 / 10_500.0), "{g:?}");
    assert_eq!((by_asset["views"]["sessions"].as_i64(), by_asset["truncated"].as_bool()), (Some(7), Some(false)));

    // Breakdowns and filters.
    let keys = |v: &Value| v["groups"].as_array().unwrap().iter().map(|g| (g["key"].as_str().unwrap().to_string(), g["sessions"].as_i64().unwrap())).collect::<Vec<_>>();
    let s = |k: &str, n: i64| (k.to_string(), n);
    assert_eq!(keys(&ok(views(format!("asset_id={a}&group_by=device")).await)), [s("desktop", 2), s("mobile", 2), s("tv", 1)]);
    assert_eq!(keys(&ok(views("group_by=country".into()).await)), [s("IN", 3), s("DE", 2), s("US", 2)]);
    assert_eq!(keys(&ok(views("group_by=browser".into()).await)), [s("chrome", 4), s("safari", 3)]);
    assert_eq!(keys(&ok(views("group_by=os".into()).await)), [s("ios", 3), s("windows", 3), s("webos", 1)]);
    let us = ok(views("country=us&group_by=cdn".into()).await);
    assert_eq!((us["country"].as_str(), us["views"]["sessions"].as_i64()), (Some("US"), Some(2)));
    assert_eq!(keys(&us), [s("cdn-a", 1), s("cdn-b", 1)]);
    let mobile_b = ok(views("device=mobile&cdn=cdn-b".into()).await);
    assert_eq!(mobile_b["views"]["sessions"], 3);
    assert!(close(&mobile_b["views"]["error_rate"], 1.0 / 3.0), "{mobile_b:#}");
    let top = ok(views("group_by=device&limit=1".into()).await);
    assert_eq!((keys(&top), top["truncated"].as_bool()), (vec![s("desktop", 3)], Some(true)), "ties break by key");

    // Time series: every bucket in the window, empty ones with zero sessions.
    let today = time::OffsetDateTime::now_utc().replace_time(time::Time::MIDNIGHT);
    let ts = |t: time::OffsetDateTime| t.format(&time::format_description::well_known::Rfc3339).unwrap();
    let days = ok(views(format!("group_by=day&from={}&to={}", ts(today - time::Duration::days(3)), ts(today + time::Duration::days(1)))).await);
    let d = days["groups"].as_array().unwrap();
    assert_eq!(d.len(), 4, "{days:#}");
    assert_eq!(d.iter().map(|g| g["sessions"].as_i64().unwrap()).collect::<Vec<_>>(), [0, 0, 0, 7]);
    assert_eq!(d[0]["key"].as_str().unwrap().len(), 10);
    assert!(d[0]["avg_startup_ms"].is_null() && d[0]["viewers"] == 0, "{:?}", d[0]);
    let hours = ok(views(format!("group_by=hour&from={}", ts(time::OffsetDateTime::now_utc() - time::Duration::hours(5)))).await);
    let h = hours["groups"].as_array().unwrap();
    assert!((6..=7).contains(&h.len()) && h.iter().all(|g| g["key"].as_str().unwrap().ends_with(":00:00Z")), "{hours:#}");
    assert_eq!(h.iter().map(|g| g["sessions"].as_i64().unwrap()).sum::<i64>(), 7);
    assert!(h.windows(2).all(|w| w[0]["key"].as_str() < w[1]["key"].as_str()));

    // Past raw retention: the daily rollup answers (whole days, no distinct viewers).
    tessera_api::janitor::rollup_recent(&analytics).await;
    let daily = ok(views("source=daily&group_by=asset".into()).await);
    assert_eq!((daily["source"].as_str(), daily["views"]["viewers"].is_null()), (Some("daily"), true), "{daily:#}");
    assert_eq!(keys(&daily), keys(&by_asset));
    assert!(close(&daily["groups"][0]["avg_startup_ms"], 840.0) && close(&daily["groups"][0]["rebuffer_ratio"], 3_000.0 / 93_000.0), "{daily:#}");
    let old = ok(views(format!("from={}&group_by=day", ts(today - time::Duration::days(500)))).await);
    assert_eq!((old["source"].as_str(), old["groups"].as_array().unwrap().len()), (Some("daily"), 501), "older than 395 days: daily");

    // Validation.
    for q in [
        "group_by=planet", "device=fridge", "country=USA", "cdn=a%20b", "limit=0", "limit=1001", "source=cold",
        "from=2026-12-10T00:00:00Z&to=2026-12-01T00:00:00Z", "from=yesterday", "group_by=hour&from=2026-10-01T00:00:00Z",
        "from=2020-01-01T00:00:00Z", "source=daily&group_by=browser",
    ] {
        let (st, e) = views(q.into()).await;
        assert_eq!((st, e["code"].as_str()), (StatusCode::UNPROCESSABLE_ENTITY, Some("analytics.invalid")), "{q}: {e}");
    }
    assert_eq!(views("color=red".into()).await.0, StatusCode::BAD_REQUEST);

    // Exports: every format, the right content types, tenant-scoped.
    let (st, h, body) = get_raw(&env, &t, "/v1/analytics/export?table=sessions&format=ndjson").await;
    assert_eq!((st, h["content-type"].to_str().unwrap()), (StatusCode::OK, "application/x-ndjson"));
    assert!(h["content-disposition"].to_str().unwrap().starts_with("attachment; filename=\"tessera-sessions-"));
    let rows: Vec<Value> = String::from_utf8(body).unwrap().lines().map(|l| serde_json::from_str(l).unwrap()).collect();
    assert_eq!(rows.len(), 7);
    assert!(rows.iter().all(|r| r.get("tenant_id").is_none() && (r["asset_id"] == a || r["asset_id"] == b) && r["startup_ms"].as_u64().unwrap() > 0));
    assert_eq!(rows.iter().filter(|r| r["device"] == "mobile").count(), 3);
    let (st, h, body) = get_raw(&env, &t, &format!("/v1/analytics/export?table=beacons&format=csv&asset_id={b}")).await;
    assert_eq!((st, h["content-type"].to_str().unwrap()), (StatusCode::OK, "text/csv; charset=utf-8"));
    let csv = String::from_utf8(body).unwrap();
    let header: Vec<&str> = csv.lines().next().unwrap().split(',').collect();
    assert!(header.contains(&"\"session_id\"") && header.contains(&"\"country\"") && !header.contains(&"\"tenant_id\""), "{header:?}");
    assert_eq!(csv.lines().count(), 1 + 4, "header and asset b's 4 beacons: {csv}");
    let (st, h, body) = get_raw(&env, &t, "/v1/analytics/export?table=sessions&format=parquet").await;
    assert_eq!((st, h["content-type"].to_str().unwrap()), (StatusCode::OK, "application/vnd.apache.parquet"));
    assert!(body.len() > 8 && body.starts_with(b"PAR1") && body.ends_with(b"PAR1"));
    let (st, _, body) = get_raw(&env, &t, "/v1/analytics/export?table=cmcd").await;
    assert_eq!((st, body.len()), (StatusCode::OK, 0), "no CMCD requests were made");
    for q in ["table=users", "format=xlsx", "from=2026-01-01T00:00:00Z", "from=x"] {
        let (st, _, body) = get_raw(&env, &t, &format!("/v1/analytics/export?{q}")).await;
        let e: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!((st, e["code"].as_str()), (StatusCode::UNPROCESSABLE_ENTITY, Some("analytics.invalid")), "{q}: {e}");
    }

    // Another tenant sees nothing, even naming this tenant's asset.
    let (_, _, v) = env.call(Some(&other), Method::GET, &format!("/v1/analytics/views?asset_id={a}&group_by=device"), None, None).await;
    assert_eq!((v["views"]["sessions"].as_i64(), v["groups"].as_array().map(Vec::len)), (Some(0), Some(0)), "{v:#}");
    let (_, _, v) = env.call(Some(&other), Method::GET, "/v1/analytics/views?source=daily&group_by=asset", None, None).await;
    assert_eq!(v["views"]["sessions"], 0, "{v:#}");
    for format in ["ndjson", "csv"] {
        let (st, _, body) = get_raw(&env, &other, &format!("/v1/analytics/export?table=beacons&format={format}")).await;
        assert_eq!(st, StatusCode::OK);
        assert!(String::from_utf8(body).unwrap().lines().count() <= 1, "at most a CSV header");
    }
    eprintln!("week 26: per-asset startup {} ms avg, rebuffer ratio {:.4}", one["views"]["avg_startup_ms"], one["views"]["rebuffer_ratio"].as_f64().unwrap());
    ch.drop_database().await.unwrap();
    env.t.cleanup().await;
}

/// Without ClickHouse: totals from Postgres, a clear 503 for breakdowns and exports. The dashboard carries the
/// analytics tab, the per-asset QoE panel and accessible charts.
#[tokio::test]
async fn analytics_without_clickhouse_and_dashboard() {
    let Some(env) = Env::new(true).await else { return };
    let t = env.tenant("noch").await;
    let (s, _, v) = env.call(Some(&t), Method::GET, "/v1/analytics/views", None, None).await;
    assert_eq!((s, v["source"].as_str(), v["views"]["sessions"].as_i64()), (StatusCode::OK, Some("postgres"), Some(0)), "{v:#}");
    for q in ["group_by=asset", "device=mobile", "country=IN", "cdn=edge", "source=daily"] {
        let (s, h, e) = env.call(Some(&t), Method::GET, &format!("/v1/analytics/views?{q}"), None, None).await;
        assert_eq!((s, e["code"].as_str()), (StatusCode::SERVICE_UNAVAILABLE, Some("analytics.unavailable")), "{q}: {e}");
        assert!(h.get("content-type").is_some());
    }
    let (s, _, e) = env.call(Some(&t), Method::GET, "/v1/analytics/views?group_by=planet", None, None).await;
    assert_eq!((s, e["code"].as_str()), (StatusCode::UNPROCESSABLE_ENTITY, Some("analytics.invalid")), "validation first");
    let (s, _, e) = env.call(Some(&t), Method::GET, "/v1/analytics/export?format=parquet", None, None).await;
    assert_eq!((s, e["code"].as_str()), (StatusCode::SERVICE_UNAVAILABLE, Some("analytics.unavailable")), "{e}");
    assert_eq!(env.call(None, Method::GET, "/v1/analytics/export", None, None).await.0, StatusCode::UNAUTHORIZED);

    let page = env.app.clone().oneshot(Request::get("/dashboard").body(Body::empty()).unwrap()).await.unwrap();
    let html = String::from_utf8(to_bytes(page.into_body(), usize::MAX).await.unwrap().to_vec()).unwrap();
    for needle in [
        "data-tab=\"analytics\"", "Viewer analytics", "Viewer QoE, last 7 days", "renderQoe($('#d-qoe'), { asset_id: a.id",
        "'Startup time'", "'Rebuffer ratio'", "group_by: series", "['device', 'country', 'cdn']", "/v1/analytics/export?",
        "role=\"img\" aria-label=", "<details><summary>Data table", "scope=\"col\"", "<label>Device<select id=\"an-device\"",
        "Export to your warehouse",
    ] {
        assert!(html.contains(needle), "dashboard lacks {needle:?}");
    }
    assert!(!html.contains("<script src=\"http"), "no external chart library");
    env.t.cleanup().await;
}

// ---- Phase 3 week 27 ----

/// A relay in this process, with D0 as its token directory; workers find it through
/// `tessera_connector::agent::set_relay`. Returns the relay and its certificate pin.
async fn start_relay(env: &Env) -> (tessera_relay::Relay, String) {
    use tessera_agent::tls::{fingerprint, server_config};
    let ck = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let der = ck.cert.der().clone();
    let key = rustls::pki_types::PrivateKeyDer::Pkcs8(ck.signing_key.serialize_der().into());
    let relay_key = tessera_core::SecretString::new(tessera_core::ids::random_token(32));
    let relay = tessera_relay::Relay::bind(
        tessera_relay::RelayConfig {
            listen: "127.0.0.1:0".parse().unwrap(),
            tls: server_config(vec![der.clone()], key).unwrap(),
            name: "test-region".into(),
            heartbeat: Duration::from_secs(1),
            key: relay_key.clone(),
        },
        Arc::new(tessera_relay::DbDirectory { db: env.t.db.clone() }),
    )
    .unwrap();
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", l.local_addr().unwrap());
    let router = tessera_relay::http::router(relay.clone());
    tokio::spawn(async move { axum::serve(l, router).await.unwrap() });
    tessera_connector::agent::set_relay(&url, relay_key);
    (relay, fingerprint(&der))
}

/// An agent exporting `dir` as root `media`, dialing `relay` with `token`.
fn start_agent(relay: &tessera_relay::Relay, pin: &str, token: &str, dir: &std::path::Path) -> Arc<tessera_agent::Agent> {
    use tessera_agent::tls::{Trust, client_config};
    let roots = tessera_agent::Roots::new(&[tessera_agent::RootConfig { name: "media".into(), path: dir.into(), read_only: true }]).unwrap();
    let mut o = tessera_agent::AgentOptions::new(
        relay.quic_addr().to_string(),
        "localhost".into(),
        tessera_core::SecretString::new(token),
        client_config(&Trust::Pin(pin.into())).unwrap(),
        roots,
    );
    o.backoff_min = Duration::from_millis(50);
    o.backoff_max = Duration::from_millis(500);
    o.keep_alive = Duration::from_millis(500);
    o.idle_timeout = Duration::from_secs(5);
    let agent = tessera_agent::Agent::new(o).unwrap();
    tokio::spawn(agent.clone().run());
    agent
}

impl Env {
    /// Poll a connection until `pred` holds on its view.
    async fn until_connection(&self, t: &Tenant, id: &str, what: &str, pred: impl Fn(&Value) -> bool) -> Value {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let (_, _, v) = self.call(Some(t), Method::GET, &format!("/v1/connections/{id}"), None, None).await;
            if pred(&v) {
                return v;
            }
            assert!(Instant::now() < deadline, "connection never got {what}: {v:#}");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
}

/// Phase 3 week 27, "NAS file behind NAT ingests with no inbound ports opened".
#[tokio::test]
async fn nas_file_behind_nat_ingests_through_the_agent() {
    let _relay = AGENT_TESTS.lock().await;
    let d3_dir = tempfile::tempdir().unwrap();
    let Some((env, _, _)) = Env::build_full(true, Mode::Inline, test_media(), None).await else { return };
    let nas = tempfile::tempdir().unwrap();
    let clip = nas.path().join("video/clips/a.mp4");
    if !make_av_clip(&clip, "1280x720", 20).await {
        eprintln!("SKIPPED: ffmpeg not available");
        return;
    }
    let size = std::fs::metadata(&clip).unwrap().len();
    let (relay, pin) = start_relay(&env).await;
    let t = env.tenant("a").await;

    // An agent connection: a one-time token, stored only as its SHA-256.
    let (s, _, c) = env.call(Some(&t), Method::POST, "/v1/connections", Some(json!({"name": "nas", "provider": "agent"})), None).await;
    assert_eq!(s, StatusCode::CREATED, "{c:#}");
    let token = c["enrollment_token"].as_str().unwrap().to_string();
    assert!(token.starts_with("tsa_") && c["tier"] == "C" && c["agent"]["online"] == false, "{c:#}");
    let conn = c["id"].as_str().unwrap().to_string();
    let v = env.settled(&t, &conn).await;
    assert_eq!(v["state"], "active", "{v:#}");
    assert!(v.get("enrollment_token").is_none(), "the token is shown once");
    env.stream_from(&t, &conn, d3_dir.path()).await;
    let stored: Vec<u8> = tessera_db::sqlx::query_scalar("SELECT token_sha256 FROM agents").fetch_one(&env.t.owner).await.unwrap();
    assert_eq!(stored, tessera_core::ids::agent_token_sha256(&token));
    let (s, _, bad) = env.call(Some(&t), Method::POST, "/v1/connections", Some(json!({"name": "nas2", "provider": "agent", "bucket": "x"})), None).await;
    assert_eq!((s, bad["code"].as_str()), (StatusCode::UNPROCESSABLE_ENTITY, Some("connection.invalid_options")));

    // The agent dials out; the API shows it online with its version and roots.
    let agent = start_agent(&relay, &pin, &token, &nas.path().join("video"));
    let v = env.until_connection(&t, &conn, "an online agent", |v| v["agent"]["online"] == true).await;
    assert_eq!(v["agent"]["agent_version"], env!("CARGO_PKG_VERSION"));
    assert_eq!(v["agent"]["roots"], json!([{"name": "media", "read_only": true}]));
    assert_eq!(v["agent"]["relay"], "test-region");

    // Ingest, with the tunnel cut at 40% of the source.
    let served_before = agent.bytes_served();
    agent.drop_tunnel_after(served_before + size * 2 / 5);
    let (s, _, a) = env.call(Some(&t), Method::POST, "/v1/assets", Some(json!({"connection_id": conn, "path": "media/clips/a.mp4"})), None).await;
    assert_eq!(s, StatusCode::CREATED, "{a:#}");
    let (s, _, bad) = env.call(Some(&t), Method::POST, "/v1/assets", Some(json!({"connection_id": conn, "path": "media/../secret"})), None).await;
    assert_eq!((s, bad["code"].as_str()), (StatusCode::UNPROCESSABLE_ENTITY, Some("asset.invalid")));
    let id = a["id"].as_str().unwrap().to_string();
    let v = env.until_state(&t, &id, &["committed"], 300).await;
    assert_eq!(v["state"], "committed", "{v:#}");
    let rev = v["revisions"][0]["id"].as_str().unwrap().to_string();

    // The read resumed instead of restarting.
    let served = agent.bytes_served() - served_before;
    let reads: Vec<_> = relay.reads().into_iter().filter(|r| r.connection.to_string() == conn).collect();
    let ingest: Value = tessera_db::sqlx::query_scalar("SELECT detail FROM jobs WHERE kind = 'ingest' AND state = 'succeeded'")
        .fetch_one(&env.t.owner)
        .await
        .unwrap();
    eprintln!(
        "agent ingest: source {size} B, agent served {served} B ({:.3}x), tunnel sessions {}, relay reads {:?}, ingest job {ingest}",
        served as f64 / size as f64,
        agent.sessions(),
        reads.iter().map(|r| (r.offset, r.len)).collect::<Vec<_>>()
    );
    assert_eq!(agent.sessions(), 2, "the tunnel dropped once and the agent redialed by itself");
    assert!(served >= size && served < size + size / 2, "no full restart: {served} bytes served for a {size} byte source");
    let last = reads.last().unwrap();
    assert!(reads.len() >= 2 && reads[0].offset == 0 && reads[1..].iter().all(|r| r.offset > 0) && last.offset + last.len == size, "{reads:?}");
    assert_eq!((ingest["md5_verified"].as_bool(), ingest["provider_read_requests"].as_u64()), (Some(true), Some(1)), "{ingest}");

    // Renditions are pinned in D3, in the Tier B/C chunk layout; nothing is written
    // to the NAS, which exports no writable root here.
    let pinned = d3_dir.path().join("tessera").join(&id).join(&rev);
    for f in ["tessera.json", "index.json", "hls/master.m3u8", "cmaf/720p/init.mp4", "cmaf/720p/chunk_00001.mp4"] {
        assert!(pinned.join(f).is_file(), "{f} pinned in D3");
    }
    assert_eq!(walk(nas.path()), ["video/clips/a.mp4"]);

    // It plays through the edge.
    let (_, _, pb) = env.call(Some(&t), Method::POST, "/v1/playback-ids", Some(json!({"asset_id": id, "policy": "public"})), None).await;
    let pid = pb["id"].as_str().unwrap().to_string();
    let base = serve_edge(&env).await;
    let url = format!("{base}/{pid}.m3u8");
    assert_eq!(tokio::task::spawn_blocking(move || ffprobe_frames(&url)).await.unwrap(), 500);

    // No inbound ports: client-only QUIC sockets, one per dial, and the live one
    // refuses an inbound handshake; nothing listens on TCP there either.
    let sockets = agent.sockets();
    assert_eq!(sockets.len(), 2, "{sockets:?}");
    assert!(sockets.iter().all(|s| s.proto == "udp" && s.role == "quic-client" && !s.accepts_inbound), "{sockets:?}");
    let port = sockets.last().unwrap().local.port();
    let probe_tls = tessera_agent::tls::client_config(&tessera_agent::tls::Trust::Pin(pin.clone())).unwrap();
    let mut probe = quinn::Endpoint::client("127.0.0.1:0".parse().unwrap()).unwrap();
    probe.set_default_client_config(quinn::ClientConfig::new(Arc::new(quinn::crypto::rustls::QuicClientConfig::try_from(probe_tls).unwrap())));
    let dial = probe.connect(format!("127.0.0.1:{port}").parse().unwrap(), "localhost").unwrap();
    assert!(!matches!(tokio::time::timeout(Duration::from_secs(3), dial).await, Ok(Ok(_))), "the agent accepted an inbound connection");
    assert!(tokio::net::TcpStream::connect(("127.0.0.1", port)).await.is_err());

    // Rotating the token revokes the old one: the session ends at its next heartbeat.
    let (s, _, r) = env.call(Some(&t), Method::POST, &format!("/v1/connections/{conn}/agent-token"), None, None).await;
    assert_eq!(s, StatusCode::OK, "{r:#}");
    assert_ne!(r["enrollment_token"].as_str().unwrap(), token);
    env.until_connection(&t, &conn, "an offline agent", |v| v["agent"]["online"] == false).await;
    assert!(!agent.connected());
    env.t.cleanup().await;
}

// ---- Phase 3 week 29 ----

/// Insert CEA-608 captions (ATSC A/53 user data SEI, field 1) for `text` before every frame of an Annex B H.264
/// stream with one slice per frame and no B-frames: the caption pops on at frame 10;
fn insert_cea608(raw: &[u8], text: &str) -> Vec<u8> {
    let parity = |b: u8| if b.count_ones().is_multiple_of(2) { b | 0x80 } else { b };
    // Resume caption loading, erase non-displayed memory, row 15 preamble, text,
    // end of caption (display it).
    let mut pairs = vec![(0x94, 0x20), (0x94, 0xae), (0x94, 0x52)];
    for c in text.as_bytes().chunks(2) {
        pairs.push((parity(c[0]), c.get(1).map_or(0x80, |b| parity(*b))));
    }
    pairs.push((0x94, 0x2f));
    let mut starts = vec![];
    let mut i = 0;
    while i + 3 <= raw.len() {
        if raw[i..i + 3] == [0, 0, 1] {
            starts.push(i + 3);
            i += 3;
        } else {
            i += 1;
        }
    }
    let mut out = vec![];
    let mut frame = 0usize;
    for (k, &s) in starts.iter().enumerate() {
        let mut end = starts.get(k + 1).map_or(raw.len(), |n| n - 3);
        while k + 1 < starts.len() && end > s && raw[end - 1] == 0 {
            end -= 1;
        }
        let nal = &raw[s..end];
        if matches!(nal[0] & 0x1f, 1 | 5) {
            let (a, b) = frame.checked_sub(10).and_then(|j| pairs.get(j)).copied().unwrap_or((0x80, 0x80));
            let payload = [0xb5, 0x00, 0x31, b'G', b'A', b'9', b'4', 0x03, 0x41, 0xff, 0xfc, a, b, 0xff];
            out.extend([0, 0, 0, 1, 0x06, 0x04, payload.len() as u8]);
            out.extend(payload);
            out.push(0x80);
            frame += 1;
        }
        out.extend([0, 0, 0, 1]);
        out.extend_from_slice(nal);
    }
    out
}

/// 640x360, `seconds` long: H.264 with CEA-608 captions in its SEI, English and
/// Spanish audio, a French mov_text subtitle track.
async fn make_week29_clip(dir: &std::path::Path, seconds: u32) -> Option<std::path::PathBuf> {
    let raw = dir.join("raw.h264");
    if !ffmpeg_ok(&["-f", "lavfi", "-i", &format!("testsrc2=size=640x360:rate=25:duration={seconds}"), "-c:v", "libx264",
                    "-preset", "ultrafast", "-bf", "0", "-f", "h264", raw.to_str().unwrap()]).await {
        return None;
    }
    let cc = dir.join("cc.h264");
    std::fs::write(&cc, insert_cea608(&std::fs::read(&raw).unwrap(), "HELLO")).unwrap();
    std::fs::write(dir.join("subs.srt"), "1\n00:00:01,000 --> 00:00:03,000\nBonjour\n").unwrap();
    let out = dir.join("in/multi.mp4");
    std::fs::create_dir_all(out.parent().unwrap()).unwrap();
    let ok = ffmpeg_ok(&[
        "-r", "25", "-i", cc.to_str().unwrap(),
        "-f", "lavfi", "-i", &format!("sine=frequency=300:duration={seconds}"),
        "-f", "lavfi", "-i", &format!("sine=frequency=600:duration={seconds}"),
        "-i", dir.join("subs.srt").to_str().unwrap(),
        "-map", "0", "-map", "1", "-map", "2", "-map", "3", "-c:v", "copy", "-c:a", "aac", "-c:s", "mov_text",
        "-metadata:s:a:0", "language=eng", "-metadata:s:a:1", "language=spa", "-metadata:s:s:0", "language=fra",
        "-disposition:a:0", "default", "-disposition:a:1", "0", out.to_str().unwrap(),
    ])
    .await;
    ok.then_some(out)
}

/// A whisper-cli stand-in: ffmpeg reads the WAV it is given (a missing or bad
/// input fails the run) and writes a canned transcript to `{output}.vtt`.
fn fake_asr(dir: &std::path::Path) -> tessera_encode::asr::AsrConfig {
    let said = dir.join("said.srt");
    std::fs::write(&said, "1\n00:00:01,000 --> 00:00:02,500\nthis is a test\n").unwrap();
    tessera_encode::asr::AsrConfig {
        command: format!(r#"ffmpeg -v error -y -i {{input}} -i "{}" -map 1 -c:s webvtt {{output}}.vtt"#, said.display()),
        model: Some("models/ggml-base.bin".into()),
        timeout: Duration::from_secs(120),
    }
}

/// Frames that decode from an AV1 playlist or file, with libaom's decoder (ffmpeg's
/// native AV1 decoder needs hardware acceleration).
fn av1_frames(input: &str) -> usize {
    let out = std::process::Command::new("ffmpeg")
        .args(["-v", "error", "-protocol_whitelist", "file,http,tcp", "-c:v", "libaom-av1", "-i", input, "-map", "0:v:0", "-f", "framecrc", "-"])
        .output()
        .unwrap();
    assert!(out.status.success(), "{input}: {}", String::from_utf8_lossy(&out.stderr));
    String::from_utf8_lossy(&out.stdout).lines().filter(|l| l.starts_with("0,")).count()
}

/// The variant a client picks from a master playlist: the first one whose every CODECS entry it can decode (what
/// Safari does natively, and hls.js after filtering levels with `MediaSource.isTypeSupported`).
fn pick_variant(master: &str, decodes: impl Fn(&str) -> bool) -> Option<(String, String)> {
    let lines: Vec<&str> = master.lines().collect();
    lines.iter().enumerate().find_map(|(i, l)| {
        let attrs = l.strip_prefix("#EXT-X-STREAM-INF:")?;
        let codecs = attrs.split("CODECS=\"").nth(1)?.split('"').next()?;
        let uri = lines.get(i + 1)?;
        codecs.split(',').all(&decodes).then(|| (codecs.to_string(), uri.to_string()))
    })
}

/// Week 29 done-when: "AV1 plays on supported devices and falls back cleanly elsewhere".
#[tokio::test]
async fn av1_ladder_multi_audio_and_captions_end_to_end() {
    let dir = tempfile::tempdir().unwrap();
    let tools = tempfile::tempdir().unwrap();
    let mut media = test_media();
    media.asr = Some(fake_asr(tools.path()));
    let Some((env, _, _)) = Env::build_with(true, Mode::Inline, media).await else { return };
    let t = env.tenant("a").await;
    let Some(_) = make_week29_clip(dir.path(), 10).await else {
        eprintln!("SKIPPED: ffmpeg not available");
        return;
    };
    if tessera_encode::encoders::detect("ffmpeg").await.for_codec(tessera_encode::ladder::VideoCodec::Av1).is_none() {
        eprintln!("SKIPPED: this ffmpeg has no AV1 encoder");
        return;
    }
    let conn = env.active_fs_connection(&t, dir.path()).await;
    let (s, _, e) = env
        .call(Some(&t), Method::POST, "/v1/assets", Some(json!({"connection_id": conn, "path": "in/multi.mp4", "codecs": ["vp9"]})), None)
        .await;
    assert_eq!((s, e["errors"][0]["field"].as_str()), (StatusCode::UNPROCESSABLE_ENTITY, Some("codecs")), "{e}");
    let started = Instant::now();
    let (s, _, v) = env
        .call(Some(&t), Method::POST, "/v1/assets",
              Some(json!({"connection_id": conn, "path": "in/multi.mp4", "codecs": ["h264", "av1"], "auto_captions": true})), None)
        .await;
    assert_eq!(s, StatusCode::CREATED, "{v}");
    assert_eq!(v["revisions"][0]["codecs"], json!(["h264", "av1"]), "{v}");
    assert_eq!(v["revisions"][0]["rungs_requested"], json!(["240p", "av1_240p", "360p", "av1_360p", "480p", "av1_480p", "720p", "av1_720p", "1080p", "av1_1080p"]));
    let id = v["id"].as_str().unwrap().to_string();
    let v = env.until_state(&t, &id, &["committed"], 600).await;
    assert_eq!(v["state"], "committed", "{v:#}");
    eprintln!("week 29: 10 s clip committed in {:.1} s", started.elapsed().as_secs_f64());
    // Eager (fs is Tier C): both families at ingest, never above the 640x360 source.
    assert_eq!(v["rungs_materialized"], json!(["240p", "av1_240p", "360p", "av1_360p"]), "{v:#}");
    let jobs = v["revisions"][0]["jobs"].as_array().unwrap();
    let package = jobs.iter().find(|j| j["kind"] == "package").unwrap();
    eprintln!("package job: {}", package["detail"]);
    assert_eq!(package["detail"]["captions_added"], json!(["cc_608", "cc_auto"]), "{package:#}");
    assert_eq!(package["detail"]["av1_encoder"], "libaom-av1", "{package:#}");

    let folder = dir.path().join("tessera").join(&id).join(v["current_revision_id"].as_str().unwrap());
    let index: tessera_packager::manifest::Index = serde_json::from_slice(&std::fs::read(folder.join("index.json")).unwrap()).unwrap();
    let r = |id: &str| index.renditions.iter().find(|r| r.id == id).unwrap_or_else(|| panic!("no {id}"));
    // AV1 and H.264 share the segment grid; the CODECS string is the stream's own.
    let grid = |id: &str| r(id).segments.iter().map(|s| (s.n, s.t, s.d)).collect::<Vec<_>>();
    assert_eq!(grid("av1_360p"), grid("360p"));
    assert_eq!(grid("av1_240p"), grid("240p"));
    let av1_codec = r("av1_360p").track.codec.clone();
    assert!(av1_codec.starts_with("av01.0.") && av1_codec.ends_with("M.08"), "{av1_codec}");
    assert!(r("360p").track.codec.starts_with("avc1.64"));
    eprintln!("CODECS: {}", index.renditions.iter().map(|r| format!("{}={}", r.id, r.track.codec)).collect::<Vec<_>>().join(" "));
    // Every AV1 frame decodes, as AV1.
    for rung in ["av1_240p", "av1_360p"] {
        let pl = folder.join(format!("hls/{rung}/media.m3u8"));
        assert_eq!(av1_frames(pl.to_str().unwrap()), 250, "{rung}");
    }
    let mut stitched = std::fs::read(folder.join(&r("av1_360p").init.path)).unwrap();
    stitched.extend(std::fs::read(folder.join(&r("av1_360p").segments[0].path)).unwrap());
    std::fs::write(dir.path().join("seg.mp4"), &stitched).unwrap();
    assert_eq!(ffprobe_entries(&dir.path().join("seg.mp4"), "v:0", "stream=codec_name,width,height"), "av1,640,360");

    // HLS master: both families with accurate CODECS, AV1 listed first.
    let master = std::fs::read_to_string(folder.join("hls/master.m3u8")).unwrap();
    assert!(master.contains(&format!("CODECS=\"{av1_codec},mp4a.40.2\",RESOLUTION=640x360")), "{master}");
    assert!(master.contains(&format!("CODECS=\"{},mp4a.40.2\",RESOLUTION=640x360", r("360p").track.codec)), "{master}");
    assert_eq!(master.matches("#EXT-X-STREAM-INF").count(), 4, "{master}");
    assert!(master.contains("TYPE=AUDIO,GROUP-ID=\"128k\",NAME=\"eng\",LANGUAGE=\"eng\",DEFAULT=YES"), "{master}");
    assert!(master.contains("TYPE=AUDIO,GROUP-ID=\"128k\",NAME=\"spa\",LANGUAGE=\"spa\",DEFAULT=NO"), "{master}");
    assert!(master.contains("TYPE=SUBTITLES,GROUP-ID=\"subs\",NAME=\"fra\",LANGUAGE=\"fra\""), "{master}");
    assert!(master.contains("NAME=\"CC\"") && master.contains("NAME=\"eng (auto-generated)\",LANGUAGE=\"eng\""), "{master}");
    // Fallback: a client without AV1 lands on H.264; one with AV1 starts on AV1.
    let no_av1 = pick_variant(&master, |c| !c.starts_with("av01")).unwrap();
    assert!(no_av1.0.starts_with("avc1.") && !no_av1.1.contains("av1_"), "{no_av1:?}");
    let with_av1 = pick_variant(&master, |_| true).unwrap();
    assert!(with_av1.0.starts_with("av01.") && with_av1.1.starts_with("av1_"), "{with_av1:?}");
    // DASH: one video adaptation set per family, audio per language, text tracks.
    let mpd = std::fs::read_to_string(folder.join("dash/manifest.mpd")).unwrap();
    assert_eq!(mpd.matches("contentType=\"video\"").count(), 2, "{mpd}");
    assert!(mpd.contains(&format!("codecs=\"{av1_codec}\"")) && mpd.contains("lang=\"eng\"") && mpd.contains("lang=\"spa\""), "{mpd}");
    assert_eq!(mpd.matches("contentType=\"text\"").count(), 3, "{mpd}");

    // Captions: mov_text, CEA-608 from the SEI, and speech recognition marked as such.
    let vtt = |id: &str| {
        let c = index.captions.iter().find(|c| c.id.starts_with(id)).unwrap_or_else(|| panic!("no {id}: {:?}", index.captions));
        (c.clone(), std::fs::read_to_string(folder.join(&c.file.path)).unwrap())
    };
    assert!(vtt("cc_fra").1.contains("Bonjour"));
    let (cc, text) = vtt("cc_608");
    assert!(text.starts_with("WEBVTT") && text.contains("HELLO") && !cc.auto_generated, "{text}");
    let (auto, text) = vtt("cc_auto");
    assert!(auto.auto_generated && auto.language.as_deref() == Some("eng"), "{auto:?}");
    assert!(text.contains("NOTE auto-generated") && text.contains("00:01.000 --> 00:02.500\nthis is a test"), "{text}");
    // The commit record covers the caption files like every other output.
    let record = tessera_connector::commit::unseal(&std::fs::read(folder.join("tessera.json")).unwrap()).unwrap();
    assert_eq!(record["generation"], 2);
    assert!(record["renditions"].as_array().unwrap().iter().any(|r| r["id"] == "av1_360p" && r["codec"] == av1_codec.as_str()));

    // Through the edge: master and MPD, an AV1 playlist, segment and the captions.
    let (_, _, pb) = env.call(Some(&t), Method::POST, "/v1/playback-ids", Some(json!({"asset_id": id, "policy": "public"})), None).await;
    let pid = pb["id"].as_str().unwrap().to_string();
    let base = serve_edge(&env).await;
    let (st, m) = http_text(&format!("{base}/{pid}.m3u8")).await;
    assert_eq!(st, 200, "{m}");
    assert!(m.contains(&format!("CODECS=\"{av1_codec},mp4a.40.2\"")) && m.contains("LANGUAGE=\"spa\"") && m.contains("TYPE=SUBTITLES"), "{m}");
    let av1_line = m.lines().find(|l| l.contains("/hls/av1_360p/media.m3u8")).unwrap().to_string();
    let (st, media_pl) = http_text(&format!("{base}{av1_line}")).await;
    assert_eq!(st, 200, "{media_pl}");
    let url = format!("{base}{av1_line}");
    let frames = tokio::task::spawn_blocking(move || av1_frames(&url)).await.unwrap();
    assert_eq!(frames, 250, "AV1 plays through the edge");
    let cc_line = m.lines().find(|l| l.contains("cc_auto")).unwrap();
    let cc_uri = cc_line.split("URI=\"").nth(1).unwrap().trim_end_matches('"');
    let (st, cc_pl) = http_text(&format!("{base}{cc_uri}")).await;
    let vtt_uri = cc_pl.lines().find(|l| l.contains("captions/cc_auto.vtt")).unwrap();
    assert_eq!(st, 200);
    let (st, body) = http_text(&format!("{base}{vtt_uri}")).await;
    assert_eq!((st, body.contains("this is a test")), (200, true), "{body}");
    let (st, mpd) = http_text(&format!("{base}/{pid}.mpd")).await;
    assert_eq!(st, 200, "{mpd}");
    assert!(mpd.contains(&format!("codecs=\"{av1_codec}\"")) && mpd.contains("/captions/cc_608.vtt?t="), "{mpd}");
    env.t.cleanup().await;
}

/// EC-M08 beyond MP4: SRT and ASS subtitle streams in Matroska, and a QuickTime `c608` closed-caption track, become
/// WebVTT tracks. Without `auto_captions` no ASR runs even where one is configured.
#[tokio::test]
async fn mkv_and_c608_subtitle_tracks_become_webvtt() {
    let dir = tempfile::tempdir().unwrap();
    let tools = tempfile::tempdir().unwrap();
    let mut media = test_media();
    media.asr = Some(fake_asr(tools.path()));
    let Some((env, _, _)) = Env::build_with(true, Mode::Inline, media).await else { return };
    let t = env.tenant("a").await;
    let p = |n: &str| dir.path().join(n);
    std::fs::create_dir_all(p("in")).unwrap();
    std::fs::write(p("en.srt"), "1\n00:00:00,500 --> 00:00:01,500\nHello\n").unwrap();
    std::fs::write(p("de.ass"), "[Script Info]\nScriptType: v4.00+\n\n[V4+ Styles]\nFormat: Name, Fontname, Fontsize, PrimaryColour, SecondaryColour, OutlineColour, BackColour, Bold, Italic, Underline, StrikeOut, ScaleX, ScaleY, Spacing, Angle, BorderStyle, Outline, Shadow, Alignment, MarginL, MarginR, MarginV, Encoding\nStyle: Default,Arial,20,&H00FFFFFF,&H000000FF,&H00000000,&H00000000,0,0,0,0,100,100,0,0,1,1,0,2,10,10,10,1\n\n[Events]\nFormat: Layer, Start, End, Style, Name, MarginL, MarginR, MarginV, Effect, Text\nDialogue: 0,0:00:01.00,0:00:02.00,Default,,0,0,0,,Hallo {\\i1}Welt{\\i0}\n").unwrap();
    std::fs::write(p("cc.scc"), "Scenarist_SCC V1.0\n\n00:00:01:00\t9420 9420 94ae 94ae 9452 9452 c845 4c4c 4f80 942f 942f\n\n00:00:03:00\t942c 942c\n\n").unwrap();
    let made = ffmpeg_ok(&[
        "-f", "lavfi", "-i", "testsrc2=size=320x180:rate=25:duration=4", "-f", "lavfi", "-i", "sine=duration=4",
        "-i", p("en.srt").to_str().unwrap(), "-i", p("de.ass").to_str().unwrap(),
        "-map", "0", "-map", "1", "-map", "2", "-map", "3", "-c:v", "libx264", "-preset", "ultrafast", "-c:a", "aac", "-c:s", "copy",
        "-metadata:s:s:0", "language=eng", "-metadata:s:s:1", "language=ger", p("in/subs.mkv").to_str().unwrap(),
    ])
    .await;
    if !made {
        eprintln!("SKIPPED: ffmpeg not available");
        return;
    }
    assert!(ffmpeg_ok(&[
        "-f", "lavfi", "-i", "testsrc2=size=320x180:rate=25:duration=4", "-i", p("cc.scc").to_str().unwrap(),
        "-map", "0", "-map", "1", "-c:v", "libx264", "-preset", "ultrafast", "-c:s", "copy", p("in/c608.mov").to_str().unwrap(),
    ]).await);
    let conn = env.active_fs_connection(&t, dir.path()).await;
    for (file, want) in [("subs.mkv", vec![("cc_eng_2", "Hello"), ("cc_ger_3", "Hallo")]), ("c608.mov", vec![("cc_1", "HELLO")])] {
        let (s, _, v) = env.call(Some(&t), Method::POST, "/v1/assets", Some(json!({"connection_id": conn, "path": format!("in/{file}")})), None).await;
        assert_eq!(s, StatusCode::CREATED, "{v}");
        assert_eq!(v["revisions"][0]["auto_captions"], false);
        let id = v["id"].as_str().unwrap().to_string();
        let v = env.until_state(&t, &id, &["committed"], 300).await;
        assert_eq!(v["state"], "committed", "{file}: {v:#}");
        let folder = dir.path().join("tessera").join(&id).join(v["current_revision_id"].as_str().unwrap());
        let index: tessera_packager::manifest::Index = serde_json::from_slice(&std::fs::read(folder.join("index.json")).unwrap()).unwrap();
        let ids: Vec<&str> = index.captions.iter().map(|c| c.id.as_str()).collect();
        assert_eq!(ids, want.iter().map(|w| w.0).collect::<Vec<_>>(), "{file}");
        for (cid, text) in want {
            let vtt = std::fs::read_to_string(folder.join(format!("captions/{cid}.vtt"))).unwrap();
            assert!(vtt.starts_with("WEBVTT") && vtt.contains(text), "{file} {cid}: {vtt}");
        }
        let master = std::fs::read_to_string(folder.join("hls/master.m3u8")).unwrap();
        assert!(master.contains("TYPE=SUBTITLES") && !master.contains("auto-generated"), "{master}");
    }
    env.t.cleanup().await;
}

// ---- Phase 3 week 28 ----

/// The relay a process uses is global (`set_relay`): agent tests run one at a time.
static AGENT_TESTS: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// An agent exporting `<nas>/media` read-only and `<nas>/tessera` writable.
fn start_writable_agent(relay: &tessera_relay::Relay, pin: &str, token: &str, nas: &std::path::Path) -> Arc<tessera_agent::Agent> {
    use tessera_agent::tls::{Trust, client_config};
    std::fs::create_dir_all(nas.join("tessera")).unwrap();
    let root = |name: &str, read_only| tessera_agent::RootConfig { name: name.into(), path: nas.join(name), read_only };
    let roots = tessera_agent::Roots::new(&[root("media", true), root("tessera", false)]).unwrap();
    let mut o = tessera_agent::AgentOptions::new(
        relay.quic_addr().to_string(),
        "localhost".into(),
        tessera_core::SecretString::new(token),
        client_config(&Trust::Pin(pin.into())).unwrap(),
        roots,
    );
    (o.backoff_min, o.backoff_max) = (Duration::from_millis(50), Duration::from_millis(500));
    (o.keep_alive, o.idle_timeout) = (Duration::from_millis(500), Duration::from_secs(5));
    let agent = tessera_agent::Agent::new(o).unwrap();
    tokio::spawn(agent.clone().run());
    agent
}

impl Env {
    /// Poll an asset until `pred` holds on its view.
    async fn until_asset(&self, t: &Tenant, id: &str, what: &str, secs: u64, pred: impl Fn(&Value) -> bool) -> Value {
        let deadline = Instant::now() + Duration::from_secs(secs);
        loop {
            let (_, _, v) = self.call(Some(t), Method::GET, &format!("/v1/assets/{id}"), None, None).await;
            if pred(&v) {
                return v;
            }
            assert!(Instant::now() < deadline, "asset never got {what}: {v:#}");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// An agent connection: (id, enrollment token), active.
    async fn agent_connection(&self, t: &Tenant) -> (String, String) {
        let (s, _, c) = self.call(Some(t), Method::POST, "/v1/connections", Some(json!({"name": "nas", "provider": "agent"})), None).await;
        assert_eq!(s, StatusCode::CREATED, "{c:#}");
        let conn = c["id"].as_str().unwrap().to_string();
        assert_eq!(self.settled(t, &conn).await["state"], "active");
        (conn, c["enrollment_token"].as_str().unwrap().to_string())
    }

    /// Register a source, wait for the commit; (asset id, revision id).
    async fn ingest(&self, t: &Tenant, conn: &str, path: &str) -> (String, String) {
        let (s, _, a) = self.call(Some(t), Method::POST, "/v1/assets", Some(json!({"connection_id": conn, "path": path})), None).await;
        assert_eq!(s, StatusCode::CREATED, "{a:#}");
        let id = a["id"].as_str().unwrap().to_string();
        let v = self.until_state(t, &id, &["committed"], 300).await;
        assert_eq!(v["state"], "committed", "{v:#}");
        (id, v["current_revision_id"].as_str().unwrap().to_string())
    }

    async fn public_playback(&self, t: &Tenant, asset: &str) -> String {
        let (_, _, pb) = self.call(Some(t), Method::POST, "/v1/playback-ids", Some(json!({"asset_id": asset, "policy": "public"})), None).await;
        pb["id"].as_str().unwrap().to_string()
    }

    async fn sql(&self, q: &'static str) {
        tessera_db::sqlx::query(q).execute(&self.t.owner).await.unwrap();
    }
}

fn written_back(v: &Value) -> bool {
    let r = &v["revisions"][0];
    r["writeback"]["state"] == "done" && r["writeback"]["done_generation"] == r["commit_generation"]
}

/// (files, bytes) of a folder, after checking that `copy` holds exactly the same.
fn assert_same_tree(original: &std::path::Path, copy: &std::path::Path) -> (usize, u64) {
    let (mut a, mut b) = (walk(original), walk(copy));
    a.sort();
    b.sort();
    assert_eq!(a, b);
    let mut bytes = 0;
    for f in &a {
        let (x, y) = (std::fs::read(original.join(f)).unwrap(), std::fs::read(copy.join(f)).unwrap());
        assert_eq!(tessera_packager::sha256_hex(&x), tessera_packager::sha256_hex(&y), "{f}");
        bytes += x.len() as u64;
    }
    (a.len(), bytes)
}

/// Fetch everything a player can reach from the master playlist: every media
/// playlist, init segment and media object. (playlists, objects, media bytes).
async fn play_everything(master: &str) -> (usize, usize, u64) {
    let (mut todo, mut seen) = (vec![reqwest::Url::parse(master).unwrap()], std::collections::HashSet::new());
    let (mut playlists, mut objects, mut bytes) = (0, 0, 0);
    while let Some(url) = todo.pop() {
        if !seen.insert(url.clone()) {
            continue;
        }
        let r = reqwest::get(url.clone()).await.unwrap();
        assert_eq!(r.status(), 200, "{url}");
        if !url.path().ends_with(".m3u8") {
            objects += 1;
            bytes += r.bytes().await.unwrap().len() as u64;
            continue;
        }
        playlists += 1;
        for line in r.text().await.unwrap().lines() {
            let uri = match line.strip_prefix('#') {
                None => Some(line.trim()).filter(|l| !l.is_empty()),
                Some(tag) => tag.split("URI=\"").nth(1).and_then(|u| u.split('"').next()),
            };
            if let Some(u) = uri {
                todo.push(url.join(u).unwrap());
            }
        }
    }
    (playlists, objects, bytes)
}

/// Phase 3 week 28, "Tier C asset keeps playing with the agent switched off".
#[tokio::test]
async fn tier_c_asset_keeps_playing_with_the_agent_switched_off() {
    let _relay = AGENT_TESTS.lock().await;
    let d3_dir = tempfile::tempdir().unwrap();
    let Some((env, _, _)) = Env::build_full(true, Mode::Inline, test_media(), None).await else { return };
    let nas = tempfile::tempdir().unwrap();
    if !make_av_clip(&nas.path().join("media/a.mp4"), "1280x720", 20).await {
        eprintln!("SKIPPED: ffmpeg not available");
        return;
    }
    assert!(make_av_clip(&nas.path().join("media/b.mp4"), "640x360", 6).await);
    tessera_connector::agent::set_offline_wait(Duration::from_secs(1));
    let (relay, pin) = start_relay(&env).await;
    let t = env.tenant("a").await;
    let (s, _, _) = env.call(Some(&t), Method::POST, "/v1/webhook-endpoints", Some(json!({"url": "https://example.com/hook"})), None).await;
    assert_eq!(s, StatusCode::CREATED);
    let (conn, token) = env.agent_connection(&t).await;
    env.stream_from(&t, &conn, d3_dir.path()).await;
    let agent = start_writable_agent(&relay, &pin, &token, nas.path());
    env.until_connection(&t, &conn, "an online agent", |v| v["agent"]["online"] == true).await;

    // Ingest; the customer's folder gets the canonical copy, commit record included.
    let (id, rev) = env.ingest(&t, &conn, "media/a.mp4").await;
    let v = env.until_asset(&t, &id, "its write-back", 60, written_back).await;
    let pinned = d3_dir.path().join("tessera").join(&id).join(&rev);
    let theirs = nas.path().join("tessera").join(&id).join(&rev);
    let (files, bytes) = assert_same_tree(&pinned, &theirs);
    let body = tessera_connector::commit::unseal(&std::fs::read(theirs.join("tessera.json")).unwrap()).unwrap();
    assert_eq!(body["generation"], v["revisions"][0]["commit_generation"]);
    assert_eq!((v["revisions"][0]["streaming_copy"]["bytes"].as_u64(), v["revisions"][0]["streaming_copy"]["objects"].as_u64()), (Some(bytes), Some(files as u64)));

    // The agent is switched off.
    let pid = env.public_playback(&t, &id).await;
    agent.stop();
    env.until_connection(&t, &conn, "an offline agent", |v| v["agent"]["online"] == false).await;
    let asked = relay.reads().len();
    let base = serve_edge(&env).await;
    let url = format!("{base}/{pid}.m3u8");
    let (playlists, objects, played) = play_everything(&url).await;
    let u = url.clone();
    let frames = tokio::task::spawn_blocking(move || ffprobe_frames(&u)).await.unwrap();
    assert_eq!(frames, 500);
    assert_eq!(relay.reads().len(), asked, "playback asked the agent for nothing");
    eprintln!("agent off: {files} files / {bytes} B written back and identical; played {playlists} playlists, {objects} objects, {played} B, {frames} frames");
    assert!(playlists >= 4 && objects >= 8 && played > 1_000_000);

    // A new ingest pauses (it does not fail); a write-back queues.
    let (s, _, b) = env.call(Some(&t), Method::POST, "/v1/assets", Some(json!({"connection_id": conn, "path": "media/b.mp4"})), None).await;
    assert_eq!(s, StatusCode::CREATED, "{b:#}");
    let b = b["id"].as_str().unwrap().to_string();
    let v = env.until_asset(&t, &b, "a pause", 20, |v| v["paused"]["code"] == "agent.offline").await;
    let since = v["paused"]["since"].clone();
    let (s, _, w) = env.call(Some(&t), Method::POST, &format!("/v1/assets/{id}/writeback"), None, None).await;
    assert_eq!(s, StatusCode::ACCEPTED, "{w:#}");
    env.until_asset(&t, &id, "a queued write-back", 10, |v| {
        let w = &v["revisions"][0]["writeback"];
        w["state"] == "pending" && w["error"]["code"] == "agent.offline"
    })
    .await;
    // Well past three pauses it still waits.
    tokio::time::sleep(Duration::from_secs(5)).await;
    let (_, _, v) = env.call(Some(&t), Method::GET, &format!("/v1/assets/{b}"), None, None).await;
    assert!(v["state"] != "failed" && v["paused"]["code"] == "agent.offline" && v["paused"]["since"] == since, "{v:#}");

    // Offline for 20 minutes: unhealthy, once, with a webhook.
    env.sql("UPDATE agents SET last_seen = now() - interval '20 minutes'").await;
    let r = tessera_api::janitor::run_once(&env.state).await.unwrap();
    assert_eq!((r.agents_flagged_offline, r.errors), (1, 0), "{r:?}");
    assert_eq!(tessera_api::janitor::run_once(&env.state).await.unwrap().agents_flagged_offline, 0);
    let (_, _, c) = env.call(Some(&t), Method::GET, &format!("/v1/connections/{conn}"), None, None).await;
    assert_eq!(c["agent"]["writeback"]["pending"], 1, "{c:#}");
    assert!(c["agent"]["offline_for_s"].as_i64().unwrap() >= 1200);
    let (_, _, h) = env.call(Some(&t), Method::GET, &format!("/v1/connections/{conn}/health"), None, None).await;
    assert!(h.to_string().contains("agent.offline"), "{h:#}");
    let alerts: i64 = tessera_db::sqlx::query_scalar("SELECT count(*) FROM webhook_events WHERE type = 'connection.unhealthy'").fetch_one(&env.t.owner).await.unwrap();
    assert_eq!(alerts, 1);

    // The agent comes back (a new process, same token): everything catches up.
    let agent = start_writable_agent(&relay, &pin, &token, nas.path());
    let v = env.until_asset(&t, &b, "its commit and write-back", 180, |v| v["state"] == "committed" && written_back(v)).await;
    assert_eq!(v["paused"], Value::Null, "{v:#}");
    let b_rev = v["current_revision_id"].as_str().unwrap();
    assert_same_tree(&d3_dir.path().join("tessera").join(&b).join(b_rev), &nas.path().join("tessera").join(&b).join(b_rev));
    let received = agent.bytes_received();
    env.sql("UPDATE writebacks SET next_attempt_at = now()").await;
    tessera_api::d3::run_writebacks(&env.state).await.unwrap();
    let v = env.until_asset(&t, &id, "its queued write-back", 30, written_back).await;
    assert_eq!(v["revisions"][0]["writeback"]["files_skipped"], files, "identical files are not resent");
    assert_eq!(agent.bytes_received(), received);
    assert_eq!(tessera_api::janitor::run_once(&env.state).await.unwrap().agents_back_online, 1);

    agent.stop();
    tessera_connector::agent::set_offline_wait(tessera_connector::agent::OFFLINE_WAIT);
    env.t.cleanup().await;
}

/// Idle eviction (opt-in) of a Tier C copy (only when the customer's folder holds all of it), its metrics and
/// metering, and re-materialization through the agent on the next play.
#[tokio::test]
async fn idle_eviction_and_restore_through_the_agent() {
    let _relay = AGENT_TESTS.lock().await;
    let d3_dir = tempfile::tempdir().unwrap();
    let Some((env, _, _)) = Env::build_full(true, Mode::Inline, test_media(), None).await else { return };
    let nas = tempfile::tempdir().unwrap();
    if !make_av_clip(&nas.path().join("media/a.mp4"), "640x360", 6).await {
        eprintln!("SKIPPED: ffmpeg not available");
        return;
    }
    let (relay, pin) = start_relay(&env).await;
    let t = env.tenant("a").await;
    let (conn, token) = env.agent_connection(&t).await;
    env.stream_from(&t, &conn, d3_dir.path()).await;
    let agent = start_writable_agent(&relay, &pin, &token, nas.path());
    env.until_connection(&t, &conn, "an online agent", |v| v["agent"]["online"] == true).await;
    let (id, rev) = env.ingest(&t, &conn, "media/a.mp4").await;
    env.until_asset(&t, &id, "its write-back", 60, written_back).await;
    let tenant_dir = d3_dir.path().join("tessera");
    let (pinned, theirs) = (tenant_dir.join(&id).join(&rev), nas.path().join("tessera").join(&id).join(&rev));
    let (files, bytes) = assert_same_tree(&pinned, &theirs);
    let usage = async || env.call(Some(&t), Method::GET, "/v1/usage", None, None).await.2;
    let u = usage().await;
    assert_eq!((u["streaming_copies"]["bytes"].as_u64(), &u["streaming_copies"]["idle_days"]), (Some(bytes), &Value::Null), "{u:#}");

    // Played recently: kept. Idle, but a file is gone from the customer's folder:
    // kept too, and written back again.
    let (s, _, st) = env.call(Some(&t), Method::PATCH, "/v1/settings", Some(json!({"streaming_idle_days": 10})), None).await;
    assert_eq!((s, st["streaming_idle_days"].as_i64()), (StatusCode::OK, Some(10)), "{st:#}");
    assert_eq!(tessera_api::d3::evict_idle(&env.state).await.unwrap().revisions, 0);
    let idle = "UPDATE d3_revisions SET last_access_at = now() - interval '11 days'";
    env.sql(idle).await;
    std::fs::remove_file(theirs.join("cmaf/360p/init.mp4")).unwrap();
    assert_eq!(tessera_api::d3::evict_idle(&env.state).await.unwrap().revisions, 0);
    assert!(pinned.join("tessera.json").exists());
    assert_eq!(tessera_api::d3::run_writebacks(&env.state).await.unwrap().files, 1, "only the lost file is sent");
    assert_same_tree(&pinned, &theirs);

    // Idle and safe: evicted, and counted.
    let e = tessera_api::d3::evict_idle(&env.state).await.unwrap();
    assert_eq!((e.revisions, e.bytes, e.objects, e.errors), (1, bytes, files as u64, 0));
    assert!(!pinned.join("tessera.json").exists());
    let u = usage().await;
    let kind = |k: &str| u["usage"].as_array().unwrap().iter().find(|l| l["kind"] == k).map(|l| l["quantity"].as_f64().unwrap());
    assert_eq!((kind("streaming.bytes_evicted"), kind("streaming.objects_evicted")), (Some(bytes as f64), Some(files as f64)), "{u:#}");
    assert_eq!((u["streaming_copies"]["bytes"].as_u64(), u["streaming_copies"]["evicted_revisions"].as_u64()), (Some(0), Some(1)));

    // The next play brings it back through the agent (with the agent off: a clear 503).
    let pid = env.public_playback(&t, &id).await;
    let base = serve_edge(&env).await;
    let url = format!("{base}/{pid}.m3u8");
    agent.stop();
    env.until_connection(&t, &conn, "an offline agent", |v| v["agent"]["online"] == false).await;
    let (s, p) = http_text(&url).await;
    assert!(s == 503 && p.contains("streaming.restore_unavailable"), "{s} {p}");
    let agent = start_writable_agent(&relay, &pin, &token, nas.path());
    env.until_connection(&t, &conn, "an online agent", |v| v["agent"]["online"] == true).await;
    let u = url.clone();
    assert_eq!(tokio::task::spawn_blocking(move || ffprobe_frames(&u)).await.unwrap(), 150);
    assert_eq!(assert_same_tree(&theirs, &pinned), (files, bytes));
    let (_, _, v) = env.call(Some(&t), Method::GET, &format!("/v1/assets/{id}"), None, None).await;
    let d = &v["revisions"][0]["streaming_copy"];
    assert_eq!((d["resident"].as_bool(), d["evictions"].as_i64(), d["restores"].as_i64()), (Some(true), Some(1), Some(1)), "{d:#}");
    eprintln!("evicted and re-materialized {files} objects, {bytes} B");

    // Deleting the asset deletes its folder on the NAS, never the source.
    let (s, _, _) = env.call(Some(&t), Method::DELETE, &format!("/v1/assets/{id}"), None, None).await;
    assert_eq!(s, StatusCode::ACCEPTED);
    let deadline = Instant::now() + Duration::from_secs(30);
    while nas.path().join("tessera").join(&id).exists() {
        assert!(Instant::now() < deadline, "folder not deleted from the NAS");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    assert!(nas.path().join("media/a.mp4").is_file());
    agent.stop();
    env.t.cleanup().await;
}

/// Idle eviction of a Tier B copy, and its return from the drive's archive.
#[tokio::test]
async fn idle_tier_b_copy_is_evicted_and_refilled_from_the_drive() {
    let d3_dir = tempfile::tempdir().unwrap();
    let Some((env, _, _)) = Env::build_full(true, Mode::Inline, test_media(), None).await else { return };
    let t = env.tenant("a").await;
    let drive = tempfile::tempdir().unwrap();
    if !make_av_clip(&drive.path().join("in/b.mp4"), "640x360", 6).await {
        eprintln!("SKIPPED: ffmpeg not available");
        return;
    }
    let mut body = fs_body("drive", drive.path());
    body["emulate_drive"] = json!(true);
    let (_, _, c) = env.call(Some(&t), Method::POST, "/v1/connections", Some(body), None).await;
    let conn = c["id"].as_str().unwrap().to_string();
    assert_eq!(env.settled(&t, &conn).await["state"], "active");
    env.stream_from(&t, &conn, d3_dir.path()).await;
    let (id, rev) = env.ingest(&t, &conn, "in/b.mp4").await;
    let pinned = d3_dir.path().join("tessera").join(&id).join(&rev);
    // Off unless the customer asks for it.
    env.sql("UPDATE d3_revisions SET last_access_at = now() - interval '900 days'").await;
    assert_eq!(tessera_api::d3::evict_idle(&env.state).await.unwrap().revisions, 0);
    env.sql("UPDATE tenants SET d3_idle_days = 30").await;
    env.sql("UPDATE d3_revisions SET last_access_at = now() - interval '31 days'").await;
    // An unhealthy drive could not refill it: kept.
    env.sql("UPDATE connections SET health = '{\"ok\": false}' WHERE tier = 'B'").await;
    assert_eq!(tessera_api::d3::evict_idle(&env.state).await.unwrap().revisions, 0);
    env.sql("UPDATE connections SET health = NULL").await;
    let e = tessera_api::d3::evict_idle(&env.state).await.unwrap();
    assert_eq!((e.revisions, e.errors), (1, 0));
    assert!(!pinned.join("tessera.json").exists());
    let pid = env.public_playback(&t, &id).await;
    let url = format!("{}/{pid}.m3u8", serve_edge(&env).await);
    assert_eq!(tokio::task::spawn_blocking(move || ffprobe_frames(&url)).await.unwrap(), 150);
    assert!(pinned.join("tessera.json").exists());
    env.t.cleanup().await;
}

// ---- Phase 3 week 31 ----

use std::sync::Mutex as StdMutex;
use std::sync::atomic::{AtomicU8, AtomicU64, AtomicUsize, Ordering::SeqCst};

const CDN_UP: u8 = 0;
/// Answers 503 to everything, health probes included.
const CDN_503: u8 = 1;
/// Accepts connections and never answers.
const CDN_HANG: u8 = 2;

/// A simulated CDN: a caching reverse proxy in front of the edge that validates its own token (CAT, or HMAC `ct`)
/// with its own keys and shares nothing with Tessera but the key it was given.
#[derive(Default)]
struct SimCdn {
    origin: String,
    /// kid -> key (HMAC-type CDNs have one entry, any kid).
    keys: StdMutex<HashMap<String, Vec<u8>>>,
    hmac: bool,
    mode: AtomicU8,
    /// Path + revision -> (content type, body); immutable objects only.
    cache: StdMutex<HashMap<String, (String, bytes::Bytes)>>,
    segments: AtomicU64,
    rejected: AtomicU64,
    http: reqwest::Client,
}

fn b64url(s: &str) -> Vec<u8> {
    use base64::Engine;
    base64::engine::general_purpose::URL_SAFE_NO_PAD.decode(s).unwrap()
}

fn unix_now() -> i64 {
    time::OffsetDateTime::now_utc().unix_timestamp()
}

async fn sim_cdn(
    axum::extract::State(c): axum::extract::State<Arc<SimCdn>>,
    uri: axum::http::Uri,
    headers: axum::http::HeaderMap,
) -> axum::response::Response {
    use tessera_tokens::{TokenError, cat};
    match c.mode.load(SeqCst) {
        CDN_503 => return StatusCode::SERVICE_UNAVAILABLE.into_response(),
        CDN_HANG => std::future::pending::<()>().await,
        _ => {}
    }
    let (path, query) = (uri.path(), uri.query().unwrap_or(""));
    if path != "/_health" {
        let r = if c.hmac {
            let prefix = format!("/{}/", path.split('/').nth(1).unwrap_or(""));
            let key = c.keys.lock().unwrap().values().next().unwrap().clone();
            query
                .split('&')
                .filter_map(|kv| kv.strip_prefix("ct="))
                .map(|ct| tessera_tokens::check_cdn_token_prefix(&key, &prefix, path, ct, unix_now()))
                .find(Result::is_ok)
                .unwrap_or(Err(TokenError::BadSignature))
        } else {
            let tokens = cat::from_request(Some(query), headers.get(cat::HEADER).and_then(|v| v.to_str().ok()));
            let keys = c.keys.lock().unwrap();
            match cat::pick(&tokens, |kid| keys.get(kid).cloned()) {
                None => Err(TokenError::UnknownKey),
                Some((t, _, key)) => cat::validate(t, &key, &cat::Request::path(path), unix_now(), None).map(|_| ()),
            }
        };
        if let Err(e) = r {
            c.rejected.fetch_add(1, SeqCst);
            return (StatusCode::FORBIDDEN, e.code()).into_response();
        }
    }
    let media = path.contains("/cmaf/") as u64;
    let revision = query.split('&').find_map(|kv| kv.strip_prefix("t=")).and_then(|t| t.split('.').next()).unwrap_or("");
    let key = format!("{path}|{revision}");
    let cached = c.cache.lock().unwrap().get(&key).cloned();
    if let Some((ty, body)) = cached {
        c.segments.fetch_add(media, SeqCst);
        return ([("content-type", ty)], body).into_response();
    }
    let Ok(r) = c.http.get(format!("{}{}", c.origin, uri.path_and_query().unwrap())).send().await else {
        return StatusCode::BAD_GATEWAY.into_response();
    };
    let status = StatusCode::from_u16(r.status().as_u16()).unwrap();
    let head = |n: &str| r.headers().get(n).and_then(|v| v.to_str().ok()).unwrap_or("").to_string();
    let (ty, immutable) = (head("content-type"), head("cache-control").contains("immutable"));
    let body = r.bytes().await.unwrap_or_default();
    if status.is_success() {
        if immutable {
            c.cache.lock().unwrap().insert(key, (ty.clone(), body.clone()));
        }
        c.segments.fetch_add(media, SeqCst);
    }
    (status, [("content-type", ty)], body).into_response()
}

async fn start_sim_cdn(origin: &str, hmac: bool) -> (String, Arc<SimCdn>) {
    let c = Arc::new(SimCdn { origin: origin.into(), hmac, ..Default::default() });
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", l.local_addr().unwrap());
    let app = axum::Router::new().fallback(sim_cdn).with_state(c.clone());
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    (url, c)
}

/// Create a CDN through the API and give the simulated one the key it returned.
async fn add_cdn(env: &Env, t: &Tenant, url: &str, sim: &SimCdn, mut body: Value) -> String {
    body["base_url"] = json!(url);
    let (s, _, v) = env.call(Some(t), Method::POST, "/v1/cdns", Some(body), None).await;
    assert_eq!(s, StatusCode::CREATED, "{v}");
    sim.keys.lock().unwrap().insert(v["kid"].as_str().unwrap().into(), b64url(v["key"].as_str().unwrap()));
    v["id"].as_str().unwrap().to_string()
}

/// An attribute of an HLS tag, unquoted.
fn hls_attr(line: &str, name: &str) -> Option<String> {
    let i = [':', ','].iter().find_map(|s| line.find(&format!("{s}{name}=")))?;
    let v = &line[i + name.len() + 2..];
    Some(match v.strip_prefix('"') {
        Some(q) => q.split('"').next()?.to_string(),
        None => v.split(',').next()?.to_string(),
    })
}

#[derive(Debug, Clone)]
struct Delivered {
    /// Path without the query: identifies the segment whatever the CDN.
    path: String,
    pathway: String,
    at: Instant,
    len: usize,
    sha: [u8; 32],
}

/// What a steered playback did.
#[derive(Default)]
struct PlayLog {
    delivered: StdMutex<Vec<Delivered>>,
    errors: StdMutex<Vec<String>>,
    /// (when, from, to, "steering" or "error")
    switches: StdMutex<Vec<(Instant, String, String, &'static str)>>,
    steering: StdMutex<Vec<(Instant, Vec<String>)>>,
    stalls: AtomicUsize,
    /// Segment numbers fully delivered (0 is the init segments).
    position: AtomicUsize,
}

impl PlayLog {
    async fn until_position(&self, n: usize) {
        let deadline = Instant::now() + Duration::from_secs(30);
        while self.position.load(SeqCst) < n {
            assert!(Instant::now() < deadline, "playback never reached segment {n}");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    fn count(&self, pathway: &str, since: Instant) -> usize {
        self.delivered.lock().unwrap().iter().filter(|d| d.pathway == pathway && d.at >= since).count()
    }
}

/// Media seconds played per wall second.
const SPEED: f64 = 4.0;
const BUFFER_GOAL_S: f64 = 24.0;

async fn fetch(http: &reqwest::Client, url: &str, timeout_ms: u64) -> Result<bytes::Bytes, String> {
    let why = |e: reqwest::Error| if e.is_timeout() { "timeout".to_string() } else { e.to_string() };
    let r = http.get(url).timeout(Duration::from_millis(timeout_ms)).send().await.map_err(why)?;
    if !r.status().is_success() {
        return Err(format!("HTTP {}", r.status()));
    }
    r.bytes().await.map_err(why)
}

/// A client that follows HLS content steering as hls.js does: start on the `PATHWAY-ID` of `EXT-X-CONTENT-STEERING`,
/// poll the steering server every `TTL` (sending `_HLS_pathway` and `_HLS_throughput`), move to the first pathway…
async fn steered_playback(master_url: String, log: Arc<PlayLog>) -> Result<(), String> {
    use sha2::Digest;
    let http = reqwest::Client::new();
    let text = async |u: &str, ms: u64| fetch(&http, u, ms).await.map(|b| String::from_utf8_lossy(&b).into_owned());
    let master = text(&master_url, 5000).await?;
    let lines: Vec<&str> = master.lines().collect();
    let tag = lines.iter().find(|l| l.starts_with("#EXT-X-CONTENT-STEERING:")).ok_or("no steering tag")?;
    let mut steer_url = url::Url::parse(&master_url).unwrap().join(&hls_attr(tag, "SERVER-URI").unwrap()).unwrap();
    let mut pathway = hls_attr(tag, "PATHWAY-ID").unwrap();
    // Pathway -> [video, audio] media playlist of the 360p variant.
    let mut pathways: Vec<(String, [String; 2])> = vec![];
    for (i, l) in lines.iter().enumerate().filter(|(_, l)| l.starts_with("#EXT-X-STREAM-INF:") && l.contains("x360")) {
        let group = hls_attr(l, "AUDIO");
        let audio = lines.iter().find(|m| m.starts_with("#EXT-X-MEDIA:") && hls_attr(m, "GROUP-ID") == group).unwrap();
        pathways.push((hls_attr(l, "PATHWAY-ID").unwrap(), [lines[i + 1].to_string(), hls_attr(audio, "URI").unwrap()]));
    }
    let mut priority: Vec<String> = pathways.iter().map(|p| p.0.clone()).collect();
    let mut penalized: Vec<String> = vec![];
    // Pathway -> [video, audio] segments (URL, duration), init segments first.
    let mut playlists: HashMap<String, [Vec<(String, f64)>; 2]> = HashMap::new();
    let mut throughput = 0.0f64;
    let mut steer_due = Instant::now();
    let mut started: Option<Instant> = None;
    let (mut buffered, mut n) = (0.0f64, 0usize);
    loop {
        if Instant::now() >= steer_due {
            let mut u = steer_url.clone();
            u.query_pairs_mut().append_pair("_HLS_pathway", &pathway).append_pair("_HLS_throughput", &(throughput as u64).to_string());
            let m: Value = serde_json::from_str(&text(u.as_str(), 5000).await?).map_err(|e| e.to_string())?;
            assert_eq!(m["VERSION"], 1);
            steer_due = Instant::now() + Duration::from_secs(m["TTL"].as_u64().unwrap());
            steer_url = steer_url.join(m["RELOAD-URI"].as_str().unwrap()).unwrap();
            priority = m["PATHWAY-PRIORITY"].as_array().unwrap().iter().map(|p| p.as_str().unwrap().to_string()).collect();
            log.steering.lock().unwrap().push((Instant::now(), priority.clone()));
            let want = priority.iter().find(|p| !penalized.contains(p) && pathways.iter().any(|x| x.0 == **p)).cloned();
            if let Some(w) = want.filter(|w| *w != pathway) {
                log.switches.lock().unwrap().push((Instant::now(), pathway.clone(), w.clone(), "steering"));
                pathway = w;
            }
        }
        let playhead = started.map_or(0.0, |s| s.elapsed().as_secs_f64() * SPEED);
        if buffered - playhead > BUFFER_GOAL_S {
            tokio::time::sleep(Duration::from_millis(20)).await;
            continue;
        }
        let step: Result<Option<f64>, String> = async {
            if !playlists.contains_key(&pathway) {
                let mut tracks: [Vec<(String, f64)>; 2] = Default::default();
                for (k, u) in pathways.iter().find(|p| p.0 == pathway).unwrap().1.iter().enumerate() {
                    let mut dur = 0.0;
                    for l in text(u, 1000).await?.lines() {
                        if l.starts_with("#EXT-X-MAP:") {
                            tracks[k].push((hls_attr(l, "URI").unwrap(), 0.0));
                        } else if let Some(d) = l.strip_prefix("#EXTINF:") {
                            dur = d.trim_end_matches(',').parse().unwrap();
                        } else if !l.is_empty() && !l.starts_with('#') {
                            tracks[k].push((l.to_string(), dur));
                        }
                    }
                }
                playlists.insert(pathway.clone(), tracks);
            }
            let tracks = &playlists[&pathway];
            if n >= tracks[0].len().max(tracks[1].len()) {
                return Ok(None);
            }
            for (u, _) in tracks.iter().filter_map(|track| track.get(n)) {
                let path = url::Url::parse(u).unwrap().path().to_string();
                if log.delivered.lock().unwrap().iter().any(|d| d.path == path) {
                    continue; // the other track of this number failed; this one is buffered
                }
                let mut attempt = 0;
                let body = loop {
                    let at = Instant::now();
                    match fetch(&http, u, 1000).await {
                        Ok(b) => {
                            throughput = b.len() as f64 * 8.0 / at.elapsed().as_secs_f64();
                            break b;
                        }
                        Err(e) => {
                            log.errors.lock().unwrap().push(format!("{pathway} {path}: {e}"));
                            attempt += 1;
                            if attempt > 1 {
                                return Err(e);
                            }
                            tokio::time::sleep(Duration::from_millis(50)).await;
                        }
                    }
                };
                log.delivered.lock().unwrap().push(Delivered {
                    path,
                    pathway: pathway.clone(),
                    at: Instant::now(),
                    len: body.len(),
                    sha: sha2::Sha256::digest(&body).into(),
                });
            }
            Ok(Some(tracks[0].get(n).map_or(0.0, |s| s.1)))
        }
        .await;
        match step {
            Ok(None) => return Ok(()),
            Ok(Some(d)) => {
                if let Some(s) = started
                    && s.elapsed().as_secs_f64() * SPEED > buffered
                {
                    log.stalls.fetch_add(1, SeqCst);
                    started = Some(Instant::now() - Duration::from_secs_f64(buffered / SPEED));
                }
                buffered += d;
                if d > 0.0 && started.is_none() {
                    started = Some(Instant::now());
                }
                n += 1;
                log.position.store(n, SeqCst);
            }
            Err(e) => {
                penalized.push(pathway.clone());
                let next = priority.iter().chain(pathways.iter().map(|p| &p.0)).find(|p| !penalized.contains(p)).cloned();
                let Some(next) = next else { return Err(format!("no pathway left at segment {n}: {e}")) };
                log.switches.lock().unwrap().push((Instant::now(), pathway.clone(), next.clone(), "error"));
                pathway = next;
            }
        }
    }
}

/// Phase 3 week 31: "Disabling the primary CDN shifts traffic with no playback failure". Two caching proxies in front
/// of the edge, each with its own CAT key;
#[tokio::test]
async fn disabling_the_primary_cdn_shifts_traffic_without_a_playback_failure() {
    const TTL_S: u32 = 1;
    const PROBE_EVERY: Duration = Duration::from_millis(200);
    let base = ApiConfig { steering_ttl_s: TTL_S, ..Default::default() };
    let Some((env, _, _)) = Env::build_config(true, Mode::Inline, test_media(), base).await else { return };
    let t = env.tenant("multi-cdn").await;
    let dir = tempfile::tempdir().unwrap();
    if !make_av_clip(&dir.path().join("v.mp4"), "640x360", 60).await {
        eprintln!("SKIPPED: ffmpeg not available");
        return;
    }
    let conn = env.active_fs_connection(&t, dir.path()).await;
    let (_, _, v) = env.call(Some(&t), Method::POST, "/v1/assets", Some(json!({"connection_id": conn, "path": "v.mp4", "storage_policy": "eager", "rungs": ["360p"]})), None).await;
    let asset = v["id"].as_str().unwrap().to_string();
    let v = env.until_state(&t, &asset, &["committed"], 300).await;
    assert_eq!(v["state"], "committed", "{v:#}");
    let (_, _, pb) = env.call(Some(&t), Method::POST, "/v1/playback-ids", Some(json!({"asset_id": asset, "policy": "public"})), None).await;
    let pid = pb["id"].as_str().unwrap().to_string();
    let edge = serve_edge(&env).await;

    let (url_a, sim_a) = start_sim_cdn(&edge, false).await;
    let (url_b, sim_b) = start_sim_cdn(&edge, false).await;
    let id_a = add_cdn(&env, &t, &url_a, &sim_a, json!({"name": "cdn-a", "priority": 1})).await;
    add_cdn(&env, &t, &url_b, &sim_b, json!({"name": "cdn-b", "priority": 2})).await;
    tokio::spawn(tessera_api::cdns::health_loop(env.state.clone(), PROBE_EVERY));
    let master_url = format!("{edge}/{pid}.m3u8");

    let health = async |want: &str| {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let (_, _, v) = env.call(Some(&t), Method::GET, &format!("/v1/cdns/{id_a}"), None, None).await;
            if v["health"]["state"] == want {
                return v;
            }
            assert!(Instant::now() < deadline, "cdn-a never became {want}: {v:#}");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    };
    health("healthy").await;

    // An independent player (FFmpeg) plays the steered master through the CDNs.
    let u = master_url.clone();
    assert_eq!(tokio::task::spawn_blocking(move || ffprobe_frames(&u)).await.unwrap(), 1500);
    assert!(sim_a.segments.load(SeqCst) + sim_b.segments.load(SeqCst) > 0);

    let mut whole: Option<Vec<(String, usize, [u8; 32])>> = None;
    for scenario in ["503", "manual switch", "hang"] {
        for s in [&sim_a, &sim_b] {
            s.cache.lock().unwrap().clear();
        }
        let log = Arc::new(PlayLog::default());
        let begin = Instant::now();
        let play = tokio::spawn(steered_playback(master_url.clone(), log.clone()));
        log.until_position(10).await;
        let off = Instant::now();
        match scenario {
            "503" => sim_a.mode.store(CDN_503, SeqCst),
            "hang" => sim_a.mode.store(CDN_HANG, SeqCst),
            _ => {
                let (s, _, v) = env.call(Some(&t), Method::PATCH, &format!("/v1/cdns/{id_a}"), Some(json!({"enabled": false})), None).await;
                assert_eq!((s, v["health"]["state"].as_str()), (StatusCode::OK, Some("disabled")), "{v}");
            }
        }
        let outcome = tokio::time::timeout(Duration::from_secs(60), play).await.expect("playback hung").unwrap();
        let errors = log.errors.lock().unwrap().clone();
        assert_eq!(outcome, Ok(()), "{scenario}: playback failed; errors {errors:?}");

        let mut got: Vec<_> = log.delivered.lock().unwrap().iter().map(|d| (d.path.clone(), d.len, d.sha)).collect();
        got.sort();
        // 15 segments of 4 s: video and audio, plus their init segments.
        assert!(got.iter().filter(|g| g.0.contains("/360p/seg_")).count() == 15 && got.len() >= 32, "{scenario}: {got:?}");
        // Every scenario delivered the same segments with the same bytes.
        assert_eq!(whole.get_or_insert(got.clone()), &got, "{scenario}");
        assert_eq!(log.stalls.load(SeqCst), 0, "{scenario}: the buffer ran dry");

        let switches = log.switches.lock().unwrap().clone();
        assert_eq!(switches.len(), 1, "{scenario}: {switches:?}");
        let (at, from, to, why) = &switches[0];
        assert_eq!((from.as_str(), to.as_str()), ("cdn-a", "cdn-b"));
        let (a, a_after) = (log.count("cdn-a", begin), log.count("cdn-a", *at));
        let (b, b_after) = (log.count("cdn-b", begin), log.count("cdn-b", *at));
        assert!(a > 0 && a_after == 0 && b_after == b && b > 0, "{scenario}: a {a}/{a_after}, b {b}/{b_after}");

        // The steering server moves within its TTL, after detection (probes) or at
        // once (manual switch).
        let steered = log.steering.lock().unwrap().iter().find(|(t, p)| *t >= off && p[0] == "cdn-b").map(|(t, _)| *t - off);
        let steered = steered.unwrap_or_else(|| panic!("{scenario}: steering never preferred cdn-b"));
        let detect = match scenario {
            "manual switch" => Duration::ZERO,
            // Two failed probes; a hung one takes its timeout (4 intervals).
            "503" => PROBE_EVERY * 3,
            _ => PROBE_EVERY * 11,
        };
        let slack = Duration::from_millis(700);
        assert!(steered <= detect + Duration::from_secs(TTL_S as u64) + slack, "{scenario}: steering took {steered:?}");
        if scenario == "manual switch" {
            assert!(errors.is_empty() && *why == "steering", "{why}: {errors:?}");
        }
        let first_b = log.delivered.lock().unwrap().iter().find(|d| d.pathway == "cdn-b").unwrap().at;
        eprintln!(
            "week 31 [{scenario}]: {} segments, 0 playback failures, 0 stalls; before the switch cdn-a {a} cdn-b {}, after it cdn-a {a_after} cdn-b {b_after}; \
             {} failed requests, all recovered; moved by {why} {} ms after the CDN went off; first cdn-b segment at {} ms; steering changed at {} ms (TTL {TTL_S} s)",
            got.len(),
            b - b_after,
            errors.len(),
            (*at - off).as_millis(),
            (first_b - off).as_millis(),
            steered.as_millis(),
        );
        // The primary recovers; probes bring it back to first place.
        sim_a.mode.store(CDN_UP, SeqCst);
        env.call(Some(&t), Method::PATCH, &format!("/v1/cdns/{id_a}"), Some(json!({"enabled": true})), None).await;
        let v = health("healthy").await;
        assert!(v["health"]["throughput_kbps"].as_f64().is_some_and(|x| x > 0.0), "client throughput is kept: {v}");
        let (_, master) = http_text(&master_url).await;
        let tag = master.lines().find(|l| l.starts_with("#EXT-X-CONTENT-STEERING")).unwrap();
        assert!(tag.ends_with("PATHWAY-ID=\"cdn-a\""), "back on cdn-a: {tag}");
    }
    env.t.cleanup().await;
}

/// CATs are required and checked at the CDN and at the edge; keys rotate without breaking sessions; DASH lists every
/// CDN as a service location with tokens each of them accepts, HMAC-type CDNs included;
#[tokio::test]
async fn cdn_tokens_rotation_dash_locations_and_api() {
    use tessera_tokens::cat;
    let Some(env) = Env::new(true).await else { return };
    let t = env.tenant("a").await;
    let dir = tempfile::tempdir().unwrap();
    if !make_av_clip(&dir.path().join("v.mp4"), "640x360", 8).await {
        eprintln!("SKIPPED: ffmpeg not available");
        return;
    }
    let conn = env.active_fs_connection(&t, dir.path()).await;
    let (_, _, v) = env.call(Some(&t), Method::POST, "/v1/assets", Some(json!({"connection_id": conn, "path": "v.mp4", "storage_policy": "eager", "rungs": ["360p"]})), None).await;
    let asset = v["id"].as_str().unwrap().to_string();
    assert_eq!(env.until_state(&t, &asset, &["committed"], 300).await["state"], "committed");
    let mut pids = vec![];
    for _ in 0..2 {
        let (_, _, pb) = env.call(Some(&t), Method::POST, "/v1/playback-ids", Some(json!({"asset_id": asset, "policy": "public"})), None).await;
        pids.push(pb["id"].as_str().unwrap().to_string());
    }
    let pid = &pids[0];
    let edge = serve_edge(&env).await;
    // Without CDNs nothing changes: one copy of each variant, on the edge.
    let (_, plain) = http_text(&format!("{edge}/{pid}.m3u8")).await;
    assert!(!plain.contains("STEERING") && !plain.contains("PATHWAY-ID"), "{plain}");

    let (url_a, sim_a) = start_sim_cdn(&edge, false).await;
    let (url_h, sim_h) = start_sim_cdn(&edge, true).await;
    let id_a = add_cdn(&env, &t, &url_a, &sim_a, json!({"name": "cdn-a"})).await;
    add_cdn(&env, &t, &url_h, &sim_h, json!({"name": "cdn-h", "token_type": "hmac", "priority": 2})).await;

    // HLS: a segment URL on each CDN.
    let segment = async |cdn: &str| {
        let (_, master) = http_text(&format!("{edge}/{pid}.m3u8")).await;
        let ls: Vec<&str> = master.lines().collect();
        let i = ls.iter().position(|l| l.starts_with("#EXT-X-STREAM-INF") && l.ends_with(&format!("PATHWAY-ID=\"{cdn}\""))).unwrap();
        let (st, media) = http_text(ls[i + 1]).await;
        assert_eq!(st, 200, "{media}");
        media.lines().find(|l| l.contains("seg_00001.m4s")).unwrap().to_string()
    };
    let seg = segment("cdn-a").await;
    assert!(seg.starts_with(&url_a) && seg.contains("&cdn=cdn-a&cat="), "{seg}");
    assert_eq!(http_text(&seg).await.0, 200);
    let hmac_seg = segment("cdn-h").await;
    assert!(hmac_seg.starts_with(&url_h) && hmac_seg.contains("&ct="), "{hmac_seg}");
    assert_eq!(http_text(&hmac_seg).await.0, 200);
    assert_eq!(http_text(hmac_seg.split_once("&ct=").unwrap().0).await.0, 403);

    // The CDN refuses a missing, expired, foreign, forged or tampered CAT, even for
    // an object in its cache; so does the edge when it is given one.
    let (bare, token) = seg.split_once("&cat=").unwrap();
    let kid = cat::key_id(token).unwrap();
    let key = sim_a.keys.lock().unwrap()[&kid].clone();
    let now = unix_now();
    let prefix = format!("/{pid}/");
    let mut tampered = token.to_string();
    let at = tampered.len() - 20; // inside the MAC
    let flipped = if tampered.as_bytes()[at] == b'A' { "B" } else { "A" };
    tampered.replace_range(at..at + 1, flipped);
    let cases = [
        ("expired", cat::issue(&cat::Claims::delivery(pid, &prefix, now - 900, now - 1), &kid, &key), "token.expired"),
        ("another playback id", cat::issue(&cat::Claims::delivery(&pids[1], &format!("/{}/", pids[1]), now, now + 60), &kid, &key), "token.wrong_subject"),
        ("wrong key", cat::issue(&cat::Claims::delivery(pid, &prefix, now, now + 60), &kid, b"not the CDN's key"), "token.bad_signature"),
        ("unknown kid", cat::issue(&cat::Claims::delivery(pid, &prefix, now, now + 60), "ck_none", &key), "token.unknown_key"),
        ("tampered", tampered, "token.bad_signature"),
    ];
    assert_eq!(http_text(bare).await, (403, "token.unknown_key".into()), "a CAT is required");
    let on_edge = bare.replacen(&url_a, &edge, 1);
    assert_eq!(http_text(&on_edge).await.0, 200, "the edge itself needs only its derived token");
    assert_eq!(http_text(&format!("{on_edge}&cat={token}")).await.0, 200);
    for (what, bad, code) in &cases {
        assert_eq!(http_text(&format!("{bare}&cat={bad}")).await, (403, code.to_string()), "{what} at the CDN");
        let (st, body) = http_text(&format!("{on_edge}&cat={bad}")).await;
        assert!(st == 403 && body.contains(code), "{what} at the edge: {st} {body}");
    }
    assert_eq!(sim_a.rejected.load(SeqCst), 6);
    // The header works like the query parameter.
    let http = reqwest::Client::new();
    let with_header = async |base: &str, tok: &str| http.get(base).header(cat::HEADER, tok).send().await.unwrap().status().as_u16();
    assert_eq!(with_header(bare, token).await, 200);
    assert_eq!(with_header(&on_edge, token).await, 200);
    assert_eq!(with_header(&on_edge, &cases[2].1).await, 403);
    // The CAT never replaces the derived token, which pins the revision.
    assert_eq!(http_text(&format!("{edge}/{pid}/cmaf/360p/seg_00001.m4s?cat={token}")).await.0, 403);

    // Rotation: new sessions use the new key; a running session's token still works
    // until the grace period ends.
    let rotate = async |grace: u32| {
        let (s, _, r) = env.call(Some(&t), Method::POST, &format!("/v1/cdns/{id_a}/rotate-key"), Some(json!({"grace_seconds": grace})), None).await;
        assert_eq!(s, StatusCode::OK, "{r}");
        sim_a.keys.lock().unwrap().insert(r["kid"].as_str().unwrap().into(), b64url(r["key"].as_str().unwrap()));
        r
    };
    let r = rotate(3600).await;
    assert_ne!(r["kid"], json!(kid));
    assert_eq!(r["keys"].as_array().unwrap().len(), 2, "{r}");
    let rotated = segment("cdn-a").await;
    assert_eq!(cat::key_id(rotated.split_once("&cat=").unwrap().1).unwrap(), r["kid"].as_str().unwrap());
    assert_eq!(http_text(&rotated).await.0, 200);
    assert_eq!(http_text(&seg).await.0, 200);
    assert_eq!(http_text(&format!("{on_edge}&cat={token}")).await.0, 200);
    let r = rotate(0).await;
    assert_eq!(r["keys"].as_array().unwrap().len(), 1, "no grace: older keys stop at once: {r}");
    assert_eq!(http_text(&format!("{on_edge}&cat={token}")).await.0, 403);

    // DASH: one template, a BaseURL per CDN; the same relative URL works on both.
    let (st, mpd) = http_text(&format!("{edge}/{pid}.mpd")).await;
    assert_eq!(st, 200, "{mpd}");
    for (name, u) in [("cdn-a", &url_a), ("cdn-h", &url_h)] {
        assert!(mpd.contains(&format!("<BaseURL serviceLocation=\"{name}\">{u}/{pid}/</BaseURL>")), "{mpd}");
    }
    let init = mpd.split("initialization=\"").nth(1).unwrap().split('"').next().unwrap().replace("&amp;", "&");
    assert!(init.starts_with("cmaf/") && init.contains("&cat=") && init.contains("&ct="), "{init}");
    for u in [&url_a, &url_h] {
        assert_eq!(http_text(&format!("{u}/{pid}/{init}")).await.0, 200, "{u} {init}");
    }
    let steer = mpd.split("<ContentSteering defaultServiceLocation=\"cdn-a\" queryBeforeStart=\"false\">").nth(1).unwrap().split('<').next().unwrap().replace("&amp;", "&");
    let (st, m) = http_text(&format!("{edge}{steer}&_DASH_pathway=%22cdn-a%22&_DASH_throughput=5000000")).await;
    let m: Value = serde_json::from_str(&m).unwrap();
    assert_eq!((st, &m["SERVICE-LOCATION-PRIORITY"], &m["TTL"]), (200, &json!(["cdn-a", "cdn-h"]), &json!(10)), "{m}");
    let (_, _, v) = env.call(Some(&t), Method::GET, &format!("/v1/cdns/{id_a}"), None, None).await;
    assert_eq!(v["health"]["throughput_kbps"], json!(5000.0), "{v}");
    // Steering needs this session's derived token.
    assert_eq!(http_text(&format!("{edge}/{pid}/steering")).await.0, 403);
    assert_eq!(http_text(&format!("{edge}/{}{}", pids[1], steer.strip_prefix(&format!("/{pid}")).unwrap())).await.0, 403);

    // The API: keys are shown once, input is validated, tenants are isolated.
    let (_, _, l) = env.call(Some(&t), Method::GET, "/v1/cdns", None, None).await;
    assert_eq!(l["data"].as_array().unwrap().iter().map(|c| c["name"].as_str().unwrap()).collect::<Vec<_>>(), ["cdn-a", "cdn-h"]);
    assert!(l["data"].as_array().unwrap().iter().all(|c| c["key"].is_null()), "{l}");
    let (s, _, p) = env.call(Some(&t), Method::POST, "/v1/cdns", Some(json!({"name": "cdn-a", "base_url": "https://x.example"})), None).await;
    assert_eq!((s, p["code"].as_str()), (StatusCode::CONFLICT, Some("cdn.name_taken")));
    for bad in [
        json!({"name": "Bad Name", "base_url": "https://x.example"}),
        json!({"name": "x", "base_url": "ftp://x.example"}),
        json!({"name": "x", "base_url": "https://x.example/?q=1"}),
        json!({"name": "x", "base_url": "https://x.example", "token_type": "none"}),
        json!({"name": "x", "base_url": "https://x.example", "weight": 1001}),
        json!({"name": "x", "base_url": "https://x.example", "key": "c2hvcnQ"}),
    ] {
        let (s, _, p) = env.call(Some(&t), Method::POST, "/v1/cdns", Some(bad.clone()), None).await;
        assert_eq!((s, p["code"].as_str()), (StatusCode::UNPROCESSABLE_ENTITY, Some("cdn.invalid")), "{bad}: {p}");
    }
    // A quote in the URL cannot break out of a playlist attribute.
    let (_, _, v) = env.call(Some(&t), Method::POST, "/v1/cdns", Some(json!({"name": "quoted", "base_url": "https://x.example/a\"b/"})), None).await;
    assert_eq!(v["base_url"], "https://x.example/a%22b", "{v}");
    let other = env.tenant("b").await;
    for (m, path, body) in [
        (Method::GET, format!("/v1/cdns/{id_a}"), None),
        (Method::PATCH, format!("/v1/cdns/{id_a}"), Some(json!({"enabled": false}))),
        (Method::POST, format!("/v1/cdns/{id_a}/rotate-key"), None),
        (Method::DELETE, format!("/v1/cdns/{id_a}"), None),
    ] {
        assert_eq!(env.call(Some(&other), m.clone(), &path, body, None).await.0, StatusCode::NOT_FOUND, "{m} {path}");
    }
    assert_eq!(env.call(Some(&t), Method::DELETE, &format!("/v1/cdns/{id_a}"), None, None).await.0, StatusCode::OK);
    let (_, master) = http_text(&format!("{edge}/{pid}.m3u8")).await;
    assert!(master.contains("PATHWAY-ID=\"cdn-h\"") && !master.contains("cdn-a"), "{master}");
    env.t.cleanup().await;
}

/// Player errors in ClickHouse take a CDN out of first place although it answers its
/// health probes.
#[tokio::test]
async fn player_errors_on_clickhouse_steer_away_from_a_cdn() {
    let Some(ch) = test_clickhouse() else {
        eprintln!("SKIPPED: TESSERA_CLICKHOUSE_URL not set");
        return;
    };
    let analytics = Arc::new(tessera_analytics::Analytics::start(ch.clone(), Default::default()).await.unwrap());
    let base = ApiConfig { analytics: Some(analytics.clone()), ..Default::default() };
    let Some((env, _, _)) = Env::build_config(true, Mode::None, test_media(), base).await else { return };
    let t = env.tenant("a").await;
    let edge = serve_edge(&env).await;
    let mut ids = vec![];
    for (name, priority) in [("cdn-a", 1), ("cdn-b", 2)] {
        let (url, sim) = start_sim_cdn(&edge, false).await;
        ids.push(add_cdn(&env, &t, &url, &sim, json!({"name": name, "priority": priority})).await);
    }
    for i in 0..20 {
        for (cdn, event) in [("cdn-a", if i < 15 { "error" } else { "heartbeat" }), ("cdn-b", "heartbeat")] {
            analytics.beacons.push(&tessera_analytics::BeaconRow {
                tenant_id: t.id,
                session_id: format!("session-{i:04}"),
                event: event.into(),
                received_at: tessera_analytics::ch_time(time::OffsetDateTime::now_utc()),
                cdn: cdn.into(),
                retention_days: 30,
                ..Default::default()
            });
        }
    }
    analytics.flush().await.unwrap();
    tokio::spawn(tessera_api::cdns::health_loop(env.state.clone(), Duration::from_millis(200)));
    let deadline = Instant::now() + Duration::from_secs(15);
    let a = loop {
        let (_, _, v) = env.call(Some(&t), Method::GET, &format!("/v1/cdns/{}", ids[0]), None, None).await;
        if v["health"]["state"] == "unhealthy" {
            break v;
        }
        assert!(Instant::now() < deadline, "{v:#}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    assert_eq!((&a["health"]["probe_ok"], &a["health"]["beacons"], &a["health"]["beacon_errors"]), (&json!(true), &json!(20), &json!(15)), "{a}");
    let (_, _, b) = env.call(Some(&t), Method::GET, &format!("/v1/cdns/{}", ids[1]), None, None).await;
    assert_eq!(b["health"]["state"], "healthy", "{b}");
    let cdns = tessera_api::cdns::for_tenant(&env.state, t.id).await.unwrap_or_else(|p| panic!("{}", p.code));
    assert_eq!(tessera_api::cdns::order(&env.state, &cdns, Some("cdn-a"), "session"), ["cdn-b", "cdn-a"]);
    ch.drop_database().await.unwrap();
    env.t.cleanup().await;
}

// ---- Phase 3 week 30 ----

/// Two regions on one machine: a D3 directory and a shield cluster each (two nodes in
/// `ap-south`, one in `us-east`). The shields start once the database exists.
struct TwoRegions {
    d3: HashMap<String, tempfile::TempDir>,
    listeners: Vec<(&'static str, &'static str, String, std::net::TcpListener)>,
}

const SHIELD_KEY: &str = "week30-shield-key";

impl TwoRegions {
    fn new() -> (TwoRegions, ApiConfig) {
        let mut w = TwoRegions { d3: HashMap::new(), listeners: vec![] };
        for r in ["ap-south", "us-east"] {
            w.d3.insert(r.into(), tempfile::tempdir().unwrap());
        }
        for (region, node) in [("ap-south", "as1"), ("ap-south", "as2"), ("us-east", "ue1")] {
            let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            w.listeners.push((region, node, format!("http://{}", l.local_addr().unwrap()), l));
        }
        let cluster = |region: &str| tessera_api::ShieldCluster { urls: w.peers(region).into_iter().map(|p| p.1).collect(), key: Some(SHIELD_KEY.into()) };
        let config = ApiConfig {
            regions: tessera_core::region::Regions::parse("ap-south=ap-south-1;us-east=us-east-1", Some("ap-south")).unwrap(),
            shields: ["ap-south", "us-east"].iter().map(|r| (r.to_string(), cluster(r))).collect(),
            playback_trace_sample: 1.0,
            ..Default::default()
        };
        (w, config)
    }

    fn peers(&self, region: &str) -> Vec<(String, String)> {
        self.listeners.iter().filter(|l| l.0 == region).map(|l| (l.1.to_string(), l.2.clone())).collect()
    }

    /// `tenant`'s own streaming bucket in `region`.
    fn bucket(&self, region: &str, tenant: uuid::Uuid) -> std::path::PathBuf {
        let dir = self.d3[region].path().join(tenant.to_string());
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    /// Files streaming buckets in `region` hold for `tenant`.
    fn d3_files(&self, region: &str, tenant: uuid::Uuid) -> usize {
        let dir = self.d3[region].path().join(tenant.to_string()).join("tessera");
        if dir.exists() { walk(&dir).len() } else { 0 }
    }

    /// A worker's dependencies in `region`, with its own scratch.
    fn worker(&self, env: &Env, region: &str, id: &str) -> Arc<Deps> {
        let mut media = test_media();
        media.chunk_parallelism = 1;
        media.scratch_dir = self.d3[region].path().join("scratch").join(id);
        Arc::new(Deps {
            db: env.t.db.clone(),
            creds: env.state.keys.clone().into(),
            probe: ProbeCommand::default(),
            proxy: ProxyConfig::default(),
            worker_id: id.into(),
            media,
            region: Some(region.into()),
        })
    }

    /// Start every shield node; returns them by node id.
    fn start_shields(&self, env: &Env) -> HashMap<String, (String, Arc<tessera_shield::Node>)> {
        use tessera_shield::{ConnectorOrigin, Node, Peer, RegionGate, Ring, Shield, ShieldConfig};
        let mut out = HashMap::new();
        for (region, id, url, l) in &self.listeners {
            let origin = ConnectorOrigin::new("", env.state.keys.clone(), Duration::from_secs(5))
                .with_db(env.t.db.clone());
            let shield = Shield::new(ShieldConfig { ram_bytes: 64 << 20, ..Default::default() }, Arc::new(origin)).unwrap();
            let ring = Ring::new(*id, self.peers(region).into_iter().map(|(i, u)| Peer::new(i, u)).collect());
            let node = Arc::new(
                Node::new(shield, Arc::new(ring), Some(SHIELD_KEY.into())).with_region(Arc::new(RegionGate::with_db(region, env.t.db.clone()))),
            );
            let l = l.try_clone().unwrap();
            l.set_nonblocking(true).unwrap();
            let l = tokio::net::TcpListener::from_std(l).unwrap();
            let app = tessera_shield::node::router(node.clone());
            tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
            out.insert(id.to_string(), (url.clone(), node));
        }
        out
    }
}

/// The finished spans of `trace`, once one named `last` is among them.
async fn spans_until(trace: &str, last: &str) -> Vec<tessera_telemetry::testing::SpanData> {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let s = tessera_telemetry::testing::trace(trace);
        if s.iter().any(|s| s.name == last) {
            return s;
        }
        assert!(Instant::now() < deadline, "no {last} span in {trace}: {:?}", s.iter().map(|s| &s.name).collect::<Vec<_>>());
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Every span carries `tenant` and ran in `region`; prints the counts by name.
fn assert_all_in(what: &str, spans: &[tessera_telemetry::testing::SpanData], tenant: uuid::Uuid, region: &str) {
    use tessera_telemetry::testing::attr;
    let mut n: std::collections::BTreeMap<(String, String, String), u32> = Default::default();
    for s in spans {
        *n.entry((attr(s, "region").unwrap_or_default(), s.name.to_string(), attr(s, "node").unwrap_or_default())).or_default() += 1;
    }
    println!("trace[{what}] {} spans by (region, span, node): {n:?}", spans.len());
    assert!(!spans.is_empty(), "{what}: empty trace");
    for s in spans {
        assert_eq!(attr(s, "region").as_deref(), Some(region), "{what}: {s:?}");
        assert_eq!(attr(s, "tenant"), Some(tenant.to_string()), "{what}: {s:?}");
    }
}

/// A `home` connection for `t` (Tier B when `drive`), once verified.
async fn region_connection(env: &Env, w: &TwoRegions, t: &Tenant, dir: &std::path::Path, home: &str, drive: bool) -> String {
    let mut body = fs_body(&format!("{home}-{drive}"), dir);
    body["home_region"] = json!(home);
    body["emulate_drive"] = json!(drive);
    let (s, _, c) = env.call(Some(t), Method::POST, "/v1/connections", Some(body), None).await;
    assert_eq!(s, StatusCode::CREATED, "{c}");
    assert_eq!(c["home_region"], home, "{c}");
    let id = c["id"].as_str().unwrap().to_string();
    assert_eq!(env.settled(t, &id).await["state"], "active");
    if drive {
        let mut body = fs_body(&format!("{home}-bucket"), &w.bucket(home, t.id));
        body["home_region"] = json!(home);
        let (_, _, c) = env.call(Some(t), Method::POST, "/v1/connections", Some(body), None).await;
        let bucket = c["id"].as_str().unwrap().to_string();
        assert_eq!(env.settled(t, &bucket).await["state"], "active");
        let (s, _, c) = env.call(Some(t), Method::PATCH, &format!("/v1/connections/{id}"), Some(json!({"streaming_connection_id": bucket})), None).await;
        assert_eq!(s, StatusCode::OK, "{c}");
    }
    id
}

/// Ingest `path`; returns (asset, revision) once committed.
async fn region_ingest(env: &Env, t: &Tenant, conn: &str, path: &str) -> (String, uuid::Uuid) {
    let (s, _, v) = env.call(Some(t), Method::POST, "/v1/assets", Some(json!({"connection_id": conn, "path": path})), None).await;
    assert_eq!(s, StatusCode::CREATED, "{v}");
    let id = v["id"].as_str().unwrap().to_string();
    let v = env.until_state(t, &id, &["committed", "failed"], 300).await;
    assert_eq!(v["state"], "committed", "{v:#}");
    (id, v["revisions"][0]["id"].as_str().unwrap().parse().unwrap())
}

/// Play the whole asset (ffprobe reads every frame); returns the session's spans.
async fn region_play(env: &Env, t: &Tenant, asset: &str, frames: u64) -> Vec<tessera_telemetry::testing::SpanData> {
    let (_, _, pb) = env.call(Some(t), Method::POST, "/v1/playback-ids", Some(json!({"asset_id": asset, "policy": "public"})), None).await;
    let pid = pb["id"].as_str().unwrap().to_string();
    let base = serve_edge(env).await;
    let (s, master) = http_text(&format!("{base}/{pid}.m3u8")).await;
    assert_eq!(s, 200, "{master}");
    let variant = master.lines().find(|l| l.starts_with('/') && l.contains(".m3u8")).unwrap_or_else(|| panic!("{master}")).to_string();
    let token = variant.split_once("?t=").unwrap().1.to_string();
    let url = format!("{base}{variant}");
    assert_eq!(tokio::task::spawn_blocking(move || ffprobe_frames(&url)).await.unwrap(), frames);
    spans_until(&tessera_telemetry::session_trace_id(&token), "shield.request").await
}

/// Region B holds nothing of `tenant`: no D3 object, no shield request or cached
/// byte; and asked directly for its media, the shield refuses before its cache.
async fn assert_nothing_in_us_east(w: &TwoRegions, shields: &HashMap<String, (String, Arc<tessera_shield::Node>)>, tenant: uuid::Uuid, asset: &str, rev: uuid::Uuid) {
    assert!(w.d3_files("ap-south", tenant) > 0);
    assert_eq!(w.d3_files("us-east", tenant), 0);
    let (url, node) = &shields["ue1"];
    let path = format!("/t/{tenant}/{}/tessera/{asset}/{rev}/hls/master.m3u8", uuid::Uuid::nil());
    let r = reqwest::Client::new().get(format!("{url}{path}")).header("x-tessera-shield-key", SHIELD_KEY).send().await.unwrap();
    assert_eq!(r.status(), 403);
    let s = node.shield.stats();
    assert_eq!((s.requests, s.origin_requests, s.cached_ram_bytes, s.cached_disk_bytes), (0, 0, 0, 0));
    let a: u64 = ["as1", "as2"].iter().map(|n| shields[*n].1.shield.stats().cached_ram_bytes).sum();
    assert!(a > 0, "ap-south's shields cached the session");
}

/// Week 30, without Temporal: pinning through the API, the in-process engine, D3, the
/// shields and the read replica (the same database as its own replica).
#[tokio::test]
async fn pinned_tenant_stays_in_its_region_inline() {
    tessera_telemetry::testing::collector();
    let (w, config) = TwoRegions::new();
    let Some((env, _, _)) = Env::build_config(true, Mode::None, test_media(), config).await else { return };
    let (a, b) = (w.worker(&env, "ap-south", "inline-as"), w.worker(&env, "us-east", "inline-ue"));
    let db = env.t.db.clone().with_replica(env.t.db.pool().clone());
    let state = AppState::new(db.clone(), env.state.keys.clone(), env.state.config.clone(), Some(Orchestrator::Inline(a)));
    let env = Env { app: router(state.clone()), edge: tessera_api::edge::router(state.clone()), state, ..env };
    let shields = w.start_shields(&env);

    let (s, _, r) = env.call(None, Method::GET, "/v1/regions", None, None).await;
    assert_eq!(s, StatusCode::UNAUTHORIZED, "{r}");
    let t = env.tenant("pinned").await;
    let (_, _, r) = env.call(Some(&t), Method::GET, "/v1/regions", None, None).await;
    assert_eq!(r["region"], "ap-south");
    assert_eq!(r["regions"][1], json!({"id": "us-east", "serves": ["us-east-1"], "shield": true}));

    // Home region: from the bucket's region, else `home_region`, else this API's.
    let u = env.tenant("free").await;
    let dir = tempfile::tempdir().unwrap();
    if !make_test_clip(&dir.path().join("in/a.mp4"), 6, 440).await {
        eprintln!("SKIPPED: ffmpeg not available");
        return;
    }
    let s3 = |name: &str, region: &str| json!({
        "name": name, "provider": "s3_compatible", "bucket": "media-bucket", "region": region, "endpoint": "http://127.0.0.1:1",
        "credentials": {"access_key_id": "x", "secret_access_key": "y"},
    });
    let (st, _, c) = env.call(Some(&u), Method::POST, "/v1/connections", Some(s3("s3", "us-east-1")), None).await;
    assert_eq!((st, &c["home_region"]), (StatusCode::CREATED, &json!("us-east")), "{c}");
    let elsewhere = region_connection(&env, &w, &u, dir.path(), "us-east", false).await;

    // The pin.
    let (st, _, p) = env.call(Some(&t), Method::PATCH, "/v1/settings", Some(json!({"regions_allowed": ["mars"]})), None).await;
    assert_eq!((st, &p["code"]), (StatusCode::UNPROCESSABLE_ENTITY, &json!("settings.invalid")), "{p}");
    let pin = json!({"regions_allowed": ["ap-south"]});
    let (st, _, p) = env.call(Some(&t), Method::PATCH, "/v1/settings", Some(pin.clone()), None).await;
    assert_eq!((st, &p["regions_allowed"]), (StatusCode::OK, &json!(["ap-south"])), "{p}");
    let (st, _, p) = env.call(Some(&t), Method::POST, "/v1/connections", Some(s3("s3", "us-east-1")), None).await;
    assert_eq!((st, &p["code"]), (StatusCode::CONFLICT, &json!("region.not_allowed")), "{p}");

    // This node runs ap-south jobs only: an unpinned tenant's us-east job is not run
    // here, and once that tenant is pinned elsewhere its asset is refused outright.
    let new = json!({"connection_id": elsewhere, "path": "in/a.mp4"});
    let (st, _, p) = env.call(Some(&u), Method::POST, "/v1/assets", Some(new.clone()), None).await;
    assert_eq!((st, &p["code"]), (StatusCode::SERVICE_UNAVAILABLE, &json!("region.no_worker")), "{p}");
    env.call(Some(&u), Method::PATCH, "/v1/settings", Some(pin), None).await;
    let count = || tessera_db::sqlx::query_scalar::<_, i64>("SELECT count(*) FROM assets").fetch_one(&env.t.owner);
    let before = count().await.unwrap();
    let (st, _, p) = env.call(Some(&u), Method::POST, "/v1/assets", Some(new), None).await;
    assert_eq!((st, &p["code"]), (StatusCode::CONFLICT, &json!("region.not_allowed")), "{p}");
    assert_eq!(count().await.unwrap(), before, "refused before anything is created");

    // Ingest and play in ap-south.
    let conn = region_connection(&env, &w, &t, dir.path(), "ap-south", true).await;
    let (asset, rev) = region_ingest(&env, &t, &conn, "in/a.mp4").await;
    let job = spans_until(&tessera_telemetry::job_trace_id(rev), "step.encode_ladder").await;
    assert_all_in("inline job", &job, t.id, "ap-south");
    for name in ["job.start", "step.probe", "step.fast_start", "step.encode_ladder"] {
        assert!(job.iter().any(|s| s.name == name), "{name}");
    }
    let reads = db.replica_reads();
    let session = region_play(&env, &t, &asset, 150).await;
    assert_all_in("inline playback", &session, t.id, "ap-south");
    assert!(session.iter().any(|s| s.name == "edge.request") && session.iter().any(|s| s.name == "shield.request"));
    assert!(db.replica_reads() > reads, "the edge resolved the playback id on the replica");
    assert_nothing_in_us_east(&w, &shields, t.id, &asset, rev).await;

    // A us-east runner refuses the job, whatever hands it over: at start, and in the step.
    let aj = AssetJob { tenant_id: t.id, asset_id: asset.parse().unwrap(), revision_id: rev };
    let p = tessera_workflow::placement::place(&env.t.db, &env.state.config.regions, t.id, aj.asset_id).await.unwrap();
    assert_eq!(p.region.as_deref(), Some("ap-south"));
    let e = Orchestrator::Inline(b.clone()).start_in(aj.clone(), &p).await.unwrap_err();
    assert!(matches!(e.downcast_ref(), Some(tessera_workflow::PlaceError::NotAllowed { .. })), "{e}");
    let e = tessera_workflow::steps::probe(&b, &aj, None).await.unwrap_err();
    assert!(matches!(&e, tessera_workflow::StepError::Fatal { code, .. } if code == "region.not_allowed"), "{e}");
    env.t.cleanup().await;
}

/// Week 30 acceptance ("Pinned tenant's jobs and cache never leave its region (verified by trace)") on Temporal: two
/// workers in `ap-south`, one in `us-east`, two shield clusters, two D3 stores.
#[cfg(feature = "temporal")]
#[tokio::test(flavor = "multi_thread")]
async fn temporal_pinned_tenant_never_leaves_its_region() {
    use tessera_telemetry::testing::attr;
    use tessera_workflow::temporal;
    let url: url::Url = std::env::var("TESSERA_TEST_TEMPORAL_URL")
        .unwrap_or_else(|_| "http://127.0.0.1:7233".into())
        .parse()
        .unwrap();
    let run = tessera_core::ids::random_hex(6);
    let queue = format!("tessera-test-{run}");
    let starter = match temporal::Starter::connect(url.clone(), "default", &queue).await {
        Ok(s) => s,
        Err(e) => {
            eprintln!("SKIPPED: no Temporal server at {url} ({e})");
            return;
        }
    };
    tessera_telemetry::testing::collector();
    let (w, config) = TwoRegions::new();
    let Some((env, _, _)) = Env::build_config(true, Mode::Temporal(starter), test_media(), config).await else { return };
    let shields = w.start_shields(&env);
    let us_east = format!("ue1-{run}");
    for (region, id) in [("ap-south", format!("as1-{run}")), ("ap-south", format!("as2-{run}")), ("us-east", us_east.clone())] {
        let (d, url, queue) = (w.worker(&env, region, &id), url.clone(), queue.clone());
        std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_multi_thread().enable_all().build().unwrap();
            let _ = rt.block_on(temporal::run_worker(d, url, "default", &queue));
        });
    }
    let dir = tempfile::tempdir().unwrap();
    if !make_test_clip(&dir.path().join("in/a.mp4"), 6, 440).await || !make_av_clip(&dir.path().join("in/hd.mp4"), "1920x1080", 20).await {
        eprintln!("SKIPPED: ffmpeg not available");
        return;
    }
    let t = env.tenant("pinned").await;
    let (st, _, p) = env.call(Some(&t), Method::PATCH, "/v1/settings", Some(json!({"regions_allowed": ["ap-south"]})), None).await;
    assert_eq!(st, StatusCode::OK, "{p}");

    // Tier B: per-worker affinity queues, and renditions pinned in the region's D3.
    let conn = region_connection(&env, &w, &t, dir.path(), "ap-south", true).await;
    let (asset, rev) = region_ingest(&env, &t, &conn, "in/a.mp4").await;
    let job = spans_until(&tessera_telemetry::job_trace_id(rev), "activity.encode_ladder").await;
    assert_all_in("pinned job", &job, t.id, "ap-south");
    for name in ["job.start", "workflow.asset", "activity.probe", "activity.fast_start", "activity.encode_ladder"] {
        assert!(job.iter().any(|s| s.name == name), "{name}");
    }

    // Chunk fan-out: a rung built later, in chunks on the region's chunk queue.
    let conn = region_connection(&env, &w, &t, dir.path(), "ap-south", false).await;
    let (s, _, v) = env.call(Some(&t), Method::POST, "/v1/assets", Some(json!({"connection_id": conn, "path": "in/hd.mp4", "storage_policy": "lazy"})), None).await;
    assert_eq!(s, StatusCode::CREATED, "{v}");
    let hd = v["id"].as_str().unwrap().to_string();
    env.until_state(&t, &hd, &["committed"], 300).await;
    let (s, _, j) = env.call(Some(&t), Method::POST, &format!("/v1/assets/{hd}/rungs"), Some(json!({"rungs": ["1080p"]})), None).await;
    assert_eq!(s, StatusCode::ACCEPTED, "{j}");
    env.until_rungs(&t, &hd, &["360p", "720p", "1080p"], 300).await;
    let rungs = spans_until(&tessera_telemetry::job_trace_id(j["job_id"].as_str().unwrap().parse().unwrap()), "activity.rung_job").await;
    assert_all_in("pinned rung job", &rungs, t.id, "ap-south");
    assert_eq!(rungs.iter().filter(|s| s.name == "activity.rung_chunk").count(), 3, "20 s in 8 s chunks");
    assert!(rungs.iter().any(|s| s.name == "workflow.rungs"));

    let session = region_play(&env, &t, &asset, 150).await;
    assert_all_in("pinned playback", &session, t.id, "ap-south");
    assert!(session.iter().filter(|s| s.name == "shield.request").all(|s| attr(s, "node").unwrap().starts_with("as")));
    assert_nothing_in_us_east(&w, &shields, t.id, &asset, rev).await;
    let tasks = tessera_workflow::steps::tasks_started();
    println!("tasks by worker: {:?}", tasks.iter().filter(|(w, _)| w.ends_with(&run)).collect::<Vec<_>>());
    assert_eq!(tasks.get(&us_east), None, "no us-east worker received a task");

    // An unpinned tenant uses either region: here, storage homed in us-east.
    let u = env.tenant("free").await;
    let conn = region_connection(&env, &w, &u, dir.path(), "us-east", true).await;
    let (asset, rev) = region_ingest(&env, &u, &conn, "in/a.mp4").await;
    let job = spans_until(&tessera_telemetry::job_trace_id(rev), "activity.encode_ladder").await;
    // (The API that starts it is in ap-south; everything that touches media is not.)
    let job: Vec<_> = job.into_iter().filter(|s| s.name != "job.start").collect();
    assert_all_in("unpinned job", &job, u.id, "us-east");
    let session: Vec<_> = region_play(&env, &u, &asset, 150).await.into_iter().filter(|s| s.name == "shield.request").collect();
    assert_all_in("unpinned cache reads", &session, u.id, "us-east");
    assert!(w.d3_files("us-east", u.id) > 0 && w.d3_files("ap-south", u.id) == 0);
    assert!(tessera_workflow::steps::tasks_started()[&us_east] >= 3);
    // The pinned tenant's media is still nowhere in us-east.
    assert_eq!(w.d3_files("us-east", t.id), 0);
    env.t.cleanup().await;
}

// ---- Phase 3 week 33 ----

impl Env {
    /// Another API process on the same D0 with its own keys and settings.
    fn sibling(&self, keys: KeyWrapper, config: ApiConfig) -> (AppState, Router) {
        let state = AppState::new(self.t.db.clone(), keys, config, None);
        (state.clone(), router(state))
    }

    async fn dek_ok(state: &AppState, tenant: uuid::Uuid) -> bool {
        let mut tx = state.db.tenant_read_tx(tenant).await.unwrap();
        let ok = state.tenant_dek(&mut tx, tenant).await.is_ok();
        tx.commit().await.unwrap();
        ok
    }
}

/// Week 33: master key rotation with no downtime. A keyring with the new key active still reads data keys wrapped by
/// the old one; `rewrap-deks` moves every tenant to the new key;
#[tokio::test]
async fn w33_master_key_rotation_rewraps_every_tenant() {
    let Some(env) = Env::with_engine(true, false).await else { return };
    let (a, b) = (env.tenant("a").await, env.tenant("b").await);
    let dir = tempfile::tempdir().unwrap();
    let conn = env.active_fs_connection(&a, dir.path()).await;
    let old = KeyWrapper::Local(MasterKey::from_base64(&env.keys_b64).unwrap());
    let new_b64 = MasterKey::generate_base64();
    let ring = |with_old: bool| {
        let o = with_old.then_some(env.keys_b64.as_str());
        KeyWrapper::Keyring(tessera_core::vault::Keyring::parse(o, Some(&format!("k2={new_b64}")), Some("k2")).unwrap())
    };
    // Rolled out: the new key is active, the old one still unwraps.
    let (rotating, rotating_app) = env.sibling(ring(true), ApiConfig { dev_mode: true, ..Default::default() });
    for t in [&a, &b] {
        assert!(Env::dek_ok(&rotating, t.id).await);
    }
    let health = |app: Router| {
        let token = a.token.clone();
        let path = format!("/v1/connections/{conn}/health");
        async move {
            let r = app.oneshot(Request::get(path).header("authorization", token).body(Body::empty()).unwrap()).await.unwrap();
            r.status()
        }
    };
    assert_eq!(health(rotating_app.clone()).await, StatusCode::OK);
    // New tenants get the new key at once.
    let c = admin::create_tenant(&env.t.owner, &ring(true), "c").await.unwrap();
    let wrapper: String = tessera_db::sqlx::query_scalar("SELECT dek_wrapper FROM tenants WHERE id = $1").bind(c.tenant_id).fetch_one(&env.t.owner).await.unwrap();
    assert_eq!(wrapper, "local:k2");

    let report = tessera_api::rotation::rewrap_deks(&env.t.owner, &ring(true)).await.unwrap();
    assert_eq!((report.tenants_rewrapped, report.tenants_current, report.unreadable.len()), (2, 1, 0), "{report:?}");
    let again = tessera_api::rotation::rewrap_deks(&env.t.owner, &ring(true)).await.unwrap();
    assert_eq!(again.tenants_rewrapped, 0, "idempotent");
    // The old key retired: everything still reads.
    let (retired, retired_app) = env.sibling(ring(false), ApiConfig { dev_mode: true, ..Default::default() });
    for t in [a.id, b.id, c.tenant_id] {
        assert!(Env::dek_ok(&retired, t).await);
    }
    assert_eq!(health(retired_app).await, StatusCode::OK);
    // A process left on the old key alone reads nothing now.
    let (stale, _) = env.sibling(old, ApiConfig { dev_mode: true, ..Default::default() });
    assert!(!Env::dek_ok(&stale, a.id).await);
    env.t.cleanup().await;
}

/// Week 33: a tenant's data key rotates; every sealed value is re-sealed in the same
/// transaction, and everything keeps working with the new key.
#[tokio::test]
async fn w33_tenant_data_key_rotation_reseals_everything() {
    let Some(env) = Env::with_engine(true, false).await else { return };
    let t = env.tenant("a").await;
    let dir = tempfile::tempdir().unwrap();
    let conn = env.active_fs_connection(&t, dir.path()).await;
    let rx = Arc::new(Receiver::default());
    let app = axum::Router::new().fallback(receive).with_state(rx.clone());
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let hook = format!("http://{}/ok", l.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    let (_, _, ep) = env.call(Some(&t), Method::POST, "/v1/webhook-endpoints", Some(json!({"url": hook})), None).await;
    let (_, _, rot) = env.call(Some(&t), Method::POST, &format!("/v1/webhook-endpoints/{}/rotate-secret", ep["id"].as_str().unwrap()), Some(json!({"overlap_s": 600})), None).await;
    let (s, _, cdn) = env.call(Some(&t), Method::POST, "/v1/cdns", Some(json!({"name": "cdn-a", "base_url": "http://127.0.0.1:9"})), None).await;
    assert_eq!(s, StatusCode::CREATED, "{cdn}");
    let (s, _, _) = env.call(Some(&t), Method::POST, "/v1/api-keys", Some(json!({"name": "ci"})), Some("idem-1")).await;
    assert_eq!(s, StatusCode::CREATED);
    let mut tx = env.state.db.tenant_read_tx(t.id).await.unwrap();
    let old_dek = env.state.tenant_dek(&mut tx, t.id).await.unwrap();
    tx.commit().await.unwrap();

    let (s, _, v) = env.call(Some(&t), Method::POST, "/v1/account/rotate-data-key", None, None).await;
    assert_eq!(s, StatusCode::OK, "{v}");
    assert_eq!(v["resealed"], json!({"connections": 1, "webhook_secrets": 1, "cdn_keys": 1, "idempotent_responses": 1, "drm_keys": 0}));
    // The old data key opens nothing any more; the new one opens everything.
    let mut tx = env.state.db.tenant_read_tx(t.id).await.unwrap();
    let row = tessera_db::connections::get(&mut tx, t.id, conn.parse().unwrap()).await.unwrap().unwrap();
    let new_dek = env.state.tenant_dek(&mut tx, t.id).await.unwrap();
    tx.commit().await.unwrap();
    assert!(tessera_api::verify::open_row(&row, &old_dek, false).is_err());
    assert!(tessera_api::verify::open_row(&row, &new_dek, false).is_ok());
    let (s, _, h) = env.call(Some(&t), Method::GET, &format!("/v1/connections/{conn}/health"), None, None).await;
    assert_eq!(s, StatusCode::OK, "{h}");
    // Webhooks still sign with both secrets of the rotation.
    env.call(Some(&t), Method::POST, &format!("/v1/webhook-endpoints/{}/test", ep["id"].as_str().unwrap()), None, None).await;
    tessera_api::webhooks::dispatch_once(&env.state).await.unwrap();
    let got = rx.got.lock().unwrap().clone();
    let (_, headers, body) = got.last().expect("delivered");
    for secret in [ep["secret"].as_str().unwrap(), rot["secret"].as_str().unwrap()] {
        standardwebhooks::Webhook::new(secret).unwrap().verify(body, headers).unwrap();
    }
    // The CDN key still signs CDN tokens; idempotent replays still answer.
    let (s, _, c) = env.call(Some(&t), Method::GET, &format!("/v1/cdns/{}", cdn["id"].as_str().unwrap()), None, None).await;
    assert_eq!(s, StatusCode::OK, "{c}");
    let (s, h, _) = env.call(Some(&t), Method::POST, "/v1/api-keys", Some(json!({"name": "ci"})), Some("idem-1")).await;
    assert_eq!((s, h.get("idempotent-replayed").is_some()), (StatusCode::CREATED, true));
    env.t.cleanup().await;
}

/// Week 33: edge HMAC key rotation. Tokens and upload URLs made under the old key
/// keep working while it is a previous key, and stop when it is removed.
#[tokio::test]
async fn w33_edge_key_rotation_overlap() {
    use tessera_tokens::{TokenError, derive};
    let old = b"edge-key-old-0123456789abcdef0123".to_vec();
    let new = b"edge-key-new-0123456789abcdef0123".to_vec();
    let before = ApiConfig { edge_key: old.clone(), ..Default::default() };
    let during = ApiConfig { edge_key: new.clone(), edge_keys_previous: vec![old.clone()], ..Default::default() };
    let after = ApiConfig { edge_key: new.clone(), ..Default::default() };
    let rev = uuid::Uuid::now_v7();
    let now = 1_900_000_000;
    let old_token = derive(&old, "pid", rev, now + 600);
    let new_token = derive(&new, "pid", rev, now + 600);
    assert_eq!(before.check_derived("pid", &old_token, now), Ok((rev, now + 600)));
    assert_eq!(during.check_derived("pid", &old_token, now), Ok((rev, now + 600)));
    assert_eq!(during.check_derived("pid", &new_token, now), Ok((rev, now + 600)));
    assert_eq!(after.check_derived("pid", &old_token, now), Err(TokenError::BadSignature));
    assert_eq!(after.check_derived("pid", &new_token, now), Ok((rev, now + 600)));
    assert_eq!(during.check_derived("pid", &derive(&old, "pid", rev, now - 1), now), Err(TokenError::Expired));
    assert_eq!(during.check_derived("other", &old_token, now), Err(TokenError::BadSignature));

    // A resumable upload URL handed out before the switch.
    let Some(env) = Env::build_config(true, Mode::None, test_media(), ApiConfig { edge_key: old.clone(), ..Default::default() }).await.map(|(e, ..)| e) else { return };
    let t = env.tenant("a").await;
    let dir = tempfile::tempdir().unwrap();
    let conn = env.active_fs_connection(&t, dir.path()).await;
    let (s, _, up) = env.call(Some(&t), Method::POST, "/v1/uploads", Some(json!({"connection_id": conn, "filename": "x.mp4", "size": 1000})), None).await;
    assert_eq!(s, StatusCode::CREATED, "{up}");
    let url = up["url"].as_str().unwrap().to_string();
    let head = |app: Router| {
        let url = url.clone();
        async move { app.oneshot(Request::head(url).header("tus-resumable", "1.0.0").body(Body::empty()).unwrap()).await.unwrap().status() }
    };
    let keys = KeyWrapper::Local(MasterKey::from_base64(&env.keys_b64).unwrap());
    let (_, during_app) = env.sibling(keys.clone(), ApiConfig { dev_mode: true, ..during });
    let (_, after_app) = env.sibling(keys, ApiConfig { dev_mode: true, ..after });
    assert_eq!(head(env.app.clone()).await, StatusCode::OK);
    assert_eq!(head(during_app).await, StatusCode::OK);
    assert_eq!(head(after_app).await, StatusCode::NOT_FOUND);
    env.t.cleanup().await;
}

/// Week 33: webhook secret rotation. During the overlap every delivery verifies with
/// either secret; after it, only with the new one.
#[tokio::test]
async fn w33_webhook_secret_rotation_overlap() {
    let Some(env) = Env::with_engine(true, false).await else { return };
    let t = env.tenant("a").await;
    let rx = Arc::new(Receiver::default());
    let app = axum::Router::new().fallback(receive).with_state(rx.clone());
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let hook = format!("http://{}/ok", l.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    let (_, _, ep) = env.call(Some(&t), Method::POST, "/v1/webhook-endpoints", Some(json!({"url": hook})), None).await;
    let id = ep["id"].as_str().unwrap().to_string();
    let s1 = ep["secret"].as_str().unwrap().to_string();
    let deliver = || async {
        let (s, _, _) = env.call(Some(&t), Method::POST, &format!("/v1/webhook-endpoints/{id}/test"), None, None).await;
        assert_eq!(s, StatusCode::ACCEPTED);
        assert_eq!(tessera_api::webhooks::dispatch_once(&env.state).await.unwrap().delivered, 1);
        rx.got.lock().unwrap().last().cloned().unwrap()
    };
    let verifies = |secret: &str, (_, h, b): &(String, axum::http::HeaderMap, bytes::Bytes)| standardwebhooks::Webhook::new(secret).unwrap().verify(b, h).is_ok();

    let (s, _, r) = env.call(Some(&t), Method::POST, &format!("/v1/webhook-endpoints/{id}/rotate-secret"), Some(json!({"overlap_s": 3600})), None).await;
    assert_eq!(s, StatusCode::OK, "{r}");
    let s2 = r["secret"].as_str().unwrap().to_string();
    assert_ne!(s1, s2);
    assert!(r["previous_secret_expires_at"].is_string());
    let d = deliver().await;
    assert_eq!(d.1["webhook-signature"].to_str().unwrap().split(' ').count(), 2);
    assert!(verifies(&s1, &d) && verifies(&s2, &d), "receivers on either secret accept it");
    // Rotating again with no overlap ends the old secrets at once.
    let (_, _, r) = env.call(Some(&t), Method::POST, &format!("/v1/webhook-endpoints/{id}/rotate-secret"), Some(json!({"overlap_s": 0})), None).await;
    let s3 = r["secret"].as_str().unwrap().to_string();
    let d = deliver().await;
    assert!(verifies(&s3, &d));
    assert!(!verifies(&s1, &d) && !verifies(&s2, &d), "an old secret still verifies");
    let (s, _, v) = env.call(Some(&t), Method::POST, &format!("/v1/webhook-endpoints/{id}/rotate-secret"), Some(json!({"overlap_s": 10_000_000})), None).await;
    assert_eq!((s, v["code"].as_str()), (StatusCode::UNPROCESSABLE_ENTITY, Some("webhook_endpoint.invalid")));
    env.t.cleanup().await;
}

/// A signed-up account (a user with a session) with an fs connection at `dir`.
async fn signed_up(env: &Env, email: &str, dir: &std::path::Path) -> (Tenant, Tenant, String) {
    let (s, _, v) = env.call(None, Method::POST, "/v1/signup", Some(json!({"email": email, "password": "correct horse battery"})), None).await;
    assert_eq!(s, StatusCode::CREATED, "{v}");
    let id: uuid::Uuid = v["tenant_id"].as_str().unwrap().parse().unwrap();
    let session = Tenant { token: format!("Bearer {}", v["session"]["token"].as_str().unwrap()), id };
    let key = Tenant { token: format!("Bearer {}", v["api_key"]["secret"].as_str().unwrap()), id };
    let conn = env.active_fs_connection(&session, dir).await;
    (session, key, conn)
}

/// Tessera's folder for an asset, as the pipeline leaves it, plus the customer's own
/// files (a source and an upload) that deletion must not touch.
fn tessera_folder(dir: &std::path::Path) -> uuid::Uuid {
    let asset = uuid::Uuid::now_v7();
    std::fs::create_dir_all(dir.join(format!("tessera/{asset}/r1/cmaf"))).unwrap();
    std::fs::write(dir.join(format!("tessera/{asset}/r1/tessera.json")), b"{}").unwrap();
    std::fs::write(dir.join(format!("tessera/{asset}/r1/cmaf/seg.m4s")), b"media").unwrap();
    std::fs::create_dir_all(dir.join("tessera/uploads/u1")).unwrap();
    std::fs::write(dir.join("tessera/uploads/u1/keynote.mp4"), b"customer upload").unwrap();
    std::fs::create_dir_all(dir.join("in")).unwrap();
    std::fs::write(dir.join("in/source.mp4"), b"customer source").unwrap();
    asset
}

async fn receipt_done(env: &Env, id: &str, token: &str) -> Value {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let (s, _, v) = env.call(Some(&Tenant { token: format!("Bearer {token}"), id: Default::default() }), Method::GET, &format!("/deletion-receipts/{id}"), None, None).await;
        assert_eq!(s, StatusCode::OK, "{v}");
        if v["state"] != "running" {
            return v;
        }
        assert!(Instant::now() < deadline, "deletion did not finish: {v:#}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

fn step<'a>(receipt: &'a Value, name: &str) -> &'a Value {
    receipt["steps"].as_array().unwrap().iter().find(|s| s["step"] == name).unwrap_or_else(|| panic!("no step {name}: {receipt:#}"))
}

/// Week 33 (spec: "deletion on request (D0, D2, D3, Tessera-created folders)"): two-step account deletion with a
/// receipt that outlives the account;
#[tokio::test]
async fn w33_account_deletion_with_receipt() {
    // A shield node of the region, holding slices of the account and of another one.
    let shield = tessera_shield::Shield::new(tessera_shield::ShieldConfig::default(), Arc::new(tessera_shield::HttpOrigin::new("http://127.0.0.1:9"))).unwrap();
    let node = tessera_shield::Node::new(shield.clone(), Arc::new(tessera_shield::Ring::single("s1", "http://127.0.0.1:1")), Some("cluster-key".into()));
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let shield_url = format!("http://{}", l.local_addr().unwrap());
    let shield_app = tessera_shield::node::router(Arc::new(node));
    tokio::spawn(async move { axum::serve(l, shield_app).await.unwrap() });
    let mut shields = HashMap::new();
    shields.insert("r1".to_string(), tessera_api::ShieldCluster { urls: vec![shield_url], key: Some("cluster-key".into()) });
    let Some(env) = Env::build_config(true, Mode::None, test_media(), ApiConfig { shields, ..Default::default() }).await.map(|(e, ..)| e) else { return };
    let rx = Arc::new(Receiver::default());
    let app = axum::Router::new().fallback(receive).with_state(rx.clone());
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let hook = format!("http://{}/ok", l.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });

    let (d1, d2) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (session, key, conn) = signed_up(&env, "leaving@example.com", d1.path()).await;
    let (stays, _, _) = signed_up(&env, "staying@example.com", d2.path()).await;
    let asset = tessera_folder(d1.path());
    tessera_db::sqlx::query("INSERT INTO assets (id, tenant_id, connection_id, source_path, storage_policy) VALUES ($1, $2, $3, 'in/source.mp4', 'eager')")
        .bind(asset).bind(session.id).bind(conn.parse::<uuid::Uuid>().unwrap()).execute(&env.t.owner).await.unwrap();
    tessera_db::sqlx::query("INSERT INTO qoe_beacons (tenant_id, asset_id, playback_id, session_id, event, data) VALUES ($1, $2, 'pid0000000000000', 'sess-0001', 'start', '{}')")
        .bind(session.id).bind(asset).execute(&env.t.owner).await.unwrap();
    let (s, _, _) = env.call(Some(&session), Method::POST, "/v1/webhook-endpoints", Some(json!({"url": hook})), None).await;
    assert_eq!(s, StatusCode::CREATED);
    let put = |path: String| shield.cache.put((Arc::from(path.as_str()), 0), tessera_shield::cache::Slice { data: bytes::Bytes::from_static(b"x"), total: 1, fetched_at: Instant::now() });
    put(format!("/t/{}/{conn}/tessera/{asset}/r1/cmaf/seg.m4s", session.id));
    put(format!("/t/{}/other/seg.m4s", stays.id));

    // Step 1 takes a user, not an API key.
    let (s, _, v) = env.call(Some(&key), Method::POST, "/v1/account/delete", None, None).await;
    assert_eq!((s, v["code"].as_str()), (StatusCode::FORBIDDEN, Some("account.session_required")));
    let (s, _, req) = env.call(Some(&session), Method::POST, "/v1/account/delete", None, None).await;
    assert_eq!(s, StatusCode::ACCEPTED, "{req}");
    let confirm = |code: &str, password: &str| json!({"deletion_id": req["deletion_id"], "confirmation": code, "password": password, "delete_storage_folders": true});
    let code = req["confirmation"].as_str().unwrap();
    // Wrong password, wrong code, another account's session: nothing happens.
    for (who, body) in [(&session, confirm(code, "wrong password!")), (&session, confirm("nope", "correct horse battery")), (&stays, confirm(code, "correct horse battery"))] {
        let (s, _, v) = env.call(Some(who), Method::POST, "/v1/account/delete/confirm", Some(body), None).await;
        assert_eq!((s, v["code"].as_str()), (StatusCode::FORBIDDEN, Some("account.confirmation_invalid")), "{v}");
    }
    let (s, _, started) = env.call(Some(&session), Method::POST, "/v1/account/delete/confirm", Some(confirm(code, "correct horse battery")), None).await;
    assert_eq!(s, StatusCode::ACCEPTED, "{started}");
    // A code works once.
    let (s, _, _) = env.call(Some(&session), Method::POST, "/v1/account/delete/confirm", Some(confirm(code, "correct horse battery")), None).await;
    assert!(s == StatusCode::FORBIDDEN || s == StatusCode::UNAUTHORIZED);

    let r = receipt_done(&env, started["receipt_id"].as_str().unwrap(), started["receipt_token"].as_str().unwrap()).await;
    assert_eq!(r["state"], "completed", "{r:#}");
    assert!(r["completed_at"].is_string());
    assert_eq!(step(&r, "webhooks_notified")["status"], "done");
    let st = step(&r, "storage_folders");
    assert_eq!((st["status"].as_str(), st["detail"]["connections"][0]["folders_deleted"].as_u64()), (Some("done"), Some(1)), "{st}");
    let sh = step(&r, "shield_caches");
    assert_eq!((sh["status"].as_str(), sh["detail"]["nodes"][0]["slices_purged"].as_u64()), (Some("done"), Some(1)), "{sh}");
    assert_eq!(step(&r, "qoe_analytics")["status"], "done");
    let d0 = step(&r, "d0");
    assert_eq!(d0["status"], "done");
    for (k, n) in [("api_keys", 1), ("sessions", 1), ("users", 1), ("connections", 1), ("assets", 1), ("webhook_endpoints", 1), ("qoe_beacons", 1)] {
        assert_eq!(d0["detail"][k], n, "{k}: {d0}");
    }
    // Gone: D0, the key, the session, the Tessera folder, the D2 slices. Kept: the
    // customer's source and upload, and the other account.
    let left: i64 = tessera_db::sqlx::query_scalar("SELECT (SELECT count(*) FROM tenants WHERE id = $1) + (SELECT count(*) FROM connections WHERE tenant_id = $1) + (SELECT count(*) FROM api_keys WHERE tenant_id = $1) + (SELECT count(*) FROM qoe_beacons WHERE tenant_id = $1)")
        .bind(session.id).fetch_one(&env.t.owner).await.unwrap();
    assert_eq!(left, 0);
    for who in [&session, &key] {
        let (s, _, _) = env.call(Some(who), Method::GET, "/v1/me", None, None).await;
        assert_eq!(s, StatusCode::UNAUTHORIZED);
    }
    assert!(!d1.path().join(format!("tessera/{asset}")).exists());
    assert!(d1.path().join("in/source.mp4").exists() && d1.path().join("tessera/uploads/u1/keynote.mp4").exists());
    assert_eq!(shield.cache.purge_prefix(&format!("/t/{}/", session.id)), 0);
    assert_eq!(shield.cache.purge_prefix(&format!("/t/{}/", stays.id)), 1, "another account's slices stay");
    let (s, _, _) = env.call(Some(&stays), Method::GET, "/v1/me", None, None).await;
    assert_eq!(s, StatusCode::OK);
    // The endpoint heard first; the mailer has its event.
    let got = rx.got.lock().unwrap().clone();
    assert!(got.iter().any(|(_, _, b)| serde_json::from_slice::<Value>(b).unwrap()["type"] == "account.deletion_started"));
    let (email, event): (Option<String>, Option<tessera_db::sqlx::types::Json<Value>>) =
        tessera_db::sqlx::query_as("SELECT notify_email, event FROM deletion_receipts").fetch_one(&env.t.owner).await.unwrap();
    assert_eq!(email.as_deref(), Some("leaving@example.com"));
    let event = event.unwrap().0;
    assert_eq!((event["type"].as_str(), event["receipt_id"].as_str()), (Some("account.deleted"), started["receipt_id"].as_str()));
    // The receipt needs its token.
    let (s, _, _) = env.call(Some(&stays), Method::GET, &format!("/deletion-receipts/{}", started["receipt_id"].as_str().unwrap()), None, None).await;
    assert_eq!(s, StatusCode::NOT_FOUND);
    env.t.cleanup().await;
}

/// Week 33: by default deletion leaves the customer's storage alone, Tessera's folders
/// included.
#[tokio::test]
async fn w33_account_deletion_keeps_storage_by_default() {
    let Some(env) = Env::with_engine(true, false).await else { return };
    let dir = tempfile::tempdir().unwrap();
    let (session, _, conn) = signed_up(&env, "keep@example.com", dir.path()).await;
    let asset = tessera_folder(dir.path());
    tessera_db::sqlx::query("INSERT INTO assets (id, tenant_id, connection_id, source_path, storage_policy) VALUES ($1, $2, $3, 'in/source.mp4', 'eager')")
        .bind(asset).bind(session.id).bind(conn.parse::<uuid::Uuid>().unwrap()).execute(&env.t.owner).await.unwrap();
    let (_, _, req) = env.call(Some(&session), Method::POST, "/v1/account/delete", None, None).await;
    let (s, _, started) = env
        .call(Some(&session), Method::POST, "/v1/account/delete/confirm", Some(json!({"deletion_id": req["deletion_id"], "confirmation": req["confirmation"], "password": "correct horse battery"})), None)
        .await;
    assert_eq!(s, StatusCode::ACCEPTED, "{started}");
    let r = receipt_done(&env, started["receipt_id"].as_str().unwrap(), started["receipt_token"].as_str().unwrap()).await;
    assert_eq!(r["state"], "completed");
    assert_eq!(step(&r, "storage_folders")["status"], "skipped");
    assert!(dir.path().join(format!("tessera/{asset}/r1/tessera.json")).exists());
    let n: i64 = tessera_db::sqlx::query_scalar("SELECT count(*) FROM tenants WHERE id = $1").bind(session.id).fetch_one(&env.t.owner).await.unwrap();
    assert_eq!(n, 0);
    env.t.cleanup().await;
}

/// Week 33 (spec: "QoE data keyed by pseudonymous viewer IDs"): one viewer's QoE
/// data is deleted on request; other viewers' stays.
#[tokio::test]
async fn w33_viewer_qoe_deletion() {
    let Some(ch) = test_clickhouse() else {
        eprintln!("SKIPPED: TESSERA_CLICKHOUSE_URL not set");
        return;
    };
    let analytics = Arc::new(tessera_analytics::Analytics::start(ch.clone(), Default::default()).await.unwrap());
    let Some(env) = Env::build_config(true, Mode::None, test_media(), ApiConfig { analytics: Some(analytics.clone()), ..Default::default() }).await.map(|(e, ..)| e) else { return };
    let t = env.tenant("qoe").await;
    let pseudonym = |raw: &str| {
        use sha2::Digest;
        hex::encode(&sha2::Sha256::new().chain_update(t.id.as_bytes()).chain_update(raw.as_bytes()).finalize()[..16])
    };
    let asset = uuid::Uuid::now_v7();
    for (sid, viewer) in [("s-0001-aaaa", "viewer-1"), ("s-0002-bbbb", "viewer-1"), ("s-0003-cccc", "viewer-2")] {
        for event in ["start", "end"] {
            analytics.beacons.push(&tessera_analytics::BeaconRow {
                tenant_id: t.id,
                asset_id: asset,
                playback_id: "pid".into(),
                session_id: sid.into(),
                viewer_id: pseudonym(viewer),
                event: event.into(),
                received_at: tessera_analytics::ch_time(time::OffsetDateTime::now_utc()),
                retention_days: 30,
                ..Default::default()
            });
        }
    }
    analytics.flush().await.unwrap();
    #[derive(serde::Deserialize)]
    struct N {
        n: u64,
    }
    let count = |table: &'static str, viewer: String| {
        let ch = ch.clone();
        async move {
            let rows: Vec<N> = ch.query(&format!("SELECT count() AS n FROM {table} WHERE viewer_id = {{v:String}}"), &[("v", viewer)]).await.unwrap();
            rows[0].n
        }
    };
    assert_eq!(count("beacons", pseudonym("viewer-1")).await, 4);
    let (s, _, v) = env.call(Some(&t), Method::DELETE, "/v1/analytics/viewers/viewer-1", None, None).await;
    assert_eq!(s, StatusCode::OK, "{v}");
    assert_eq!((v["viewer_id"].as_str(), v["sessions_deleted"].as_u64()), (Some(pseudonym("viewer-1").as_str()), Some(2)));
    for table in ["beacons", "sessions"] {
        assert_eq!(count(table, pseudonym("viewer-1")).await, 0, "{table}");
        assert!(count(table, pseudonym("viewer-2")).await >= 1, "{table}: other viewers stay");
    }
    let _ = ch.drop_database().await;
    env.t.cleanup().await;
}

// ---- Phase 3 week 34 ----

impl Env {
    /// A second API on a new, empty D0 with the same master key (the KMS key outlives
    /// D0): what an operator stands up after losing the database.
    async fn fresh_d0(&self) -> Option<Env> {
        let t = TestDb::create().await?;
        let keys = KeyWrapper::Local(MasterKey::from_base64(&self.keys_b64).unwrap());
        let deps = Arc::new(Deps {
            db: t.db.clone(),
            creds: keys.clone().into(),
            probe: ProbeCommand::default(),
            proxy: ProxyConfig::default(),
            worker_id: "rebuilt".into(),
            media: test_media(),
            region: None,
        });
        let config = ApiConfig { dev_mode: true, verify_timeout: Duration::from_secs(300), max_concurrent_verifications: 4, ..Default::default() };
        let state = AppState::new(t.db.clone(), keys, config, Some(Orchestrator::Inline(deps)));
        Some(Env { edge: tessera_api::edge::router(state.clone()), app: router(state.clone()), state, t, keys_b64: self.keys_b64.clone() })
    }

    async fn patch_streaming(&self, t: &Tenant, source: &str, bucket: &str) {
        let (s, _, c) = self.call(Some(t), Method::PATCH, &format!("/v1/connections/{source}"), Some(json!({"streaming_connection_id": bucket})), None).await;
        assert_eq!(s, StatusCode::OK, "{c}");
    }

    async fn emulated_drive(&self, t: &Tenant, dir: &std::path::Path) -> String {
        let mut body = fs_body("drive", dir);
        body["emulate_drive"] = json!(true);
        let (s, _, c) = self.call(Some(t), Method::POST, "/v1/connections", Some(body), None).await;
        assert_eq!(s, StatusCode::CREATED, "{c}");
        let id = c["id"].as_str().unwrap().to_string();
        assert_eq!(self.settled(t, &id).await["state"], "active");
        id
    }
}

/// What the API says about an asset that storage can restore (not jobs or times).
fn asset_snapshot(v: &Value) -> Value {
    let mut revs: Vec<Value> = v["revisions"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| json!({"id": r["id"], "state": r["state"], "generation": r["commit_generation"], "rungs": r["rungs_materialized"]}))
        .collect();
    revs.sort_by_key(|r| r["id"].as_str().unwrap().to_string());
    json!({
        "state": v["state"], "current": v["current_revision_id"], "path": v["path"], "policy": v["storage_policy"],
        "rungs": v["rungs_materialized"], "pending": v["rungs_pending"], "duration_s": v["duration_s"], "revisions": revs,
    })
}

async fn edge_status(url: &str) -> u16 {
    reqwest::get(url).await.unwrap().status().as_u16()
}

/// Phase 3 week 34, "Restore drill: D0 deleted in staging and rebuilt from tessera.json files with every committed
/// asset playable".
#[tokio::test]
async fn d0_deleted_and_rebuilt_from_storage_plays_every_asset() {
    let _relay = AGENT_TESTS.lock().await;
    let Some((env, _, _)) = Env::build_full(true, Mode::Inline, test_media(), None).await else { return };
    let (bucket, drive, nas) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    if !make_av_clip(&bucket.path().join("in/eager.mp4"), "640x360", 6).await {
        eprintln!("SKIPPED: ffmpeg not available");
        return;
    }
    assert!(make_av_clip(&bucket.path().join("in/lazy.mp4"), "1280x720", 8).await);
    assert!(make_test_clip(&bucket.path().join("in/show.mp4"), 6, 300).await);
    assert!(make_av_clip(&drive.path().join("in/b.mp4"), "640x360", 6).await);
    assert!(make_av_clip(&nas.path().join("media/c.mp4"), "640x360", 6).await);
    let (relay, pin) = start_relay(&env).await;
    let t = env.tenant("drill").await;
    let a = env.active_fs_connection(&t, bucket.path()).await;
    let b = env.emulated_drive(&t, drive.path()).await;
    env.patch_streaming(&t, &b, &a).await;
    let (c, token) = env.agent_connection(&t).await;
    env.patch_streaming(&t, &c, &a).await;
    let agent = start_writable_agent(&relay, &pin, &token, nas.path());
    env.until_connection(&t, &c, "an online agent", |v| v["agent"]["online"] == true).await;

    let mut ids = vec![];
    for (conn, path, policy) in [(&a, "in/eager.mp4", "eager"), (&a, "in/lazy.mp4", "lazy"), (&a, "in/show.mp4", "eager"), (&b, "in/b.mp4", "eager"), (&c, "media/c.mp4", "eager")] {
        let (s, _, v) = env.call(Some(&t), Method::POST, "/v1/assets", Some(json!({"connection_id": conn, "path": path, "storage_policy": policy})), None).await;
        assert_eq!(s, StatusCode::CREATED, "{v:#}");
        ids.push(v["id"].as_str().unwrap().to_string());
    }
    for id in &ids {
        assert_eq!(env.until_state(&t, id, &["committed"], 300).await["state"], "committed");
    }
    // A second revision of `show`: the source changes.
    let replacement = bucket.path().join("in/next.mp4");
    assert!(make_test_clip(&replacement, 9, 500).await);
    std::fs::rename(&replacement, bucket.path().join("in/show.mp4")).unwrap();
    let (_, _, chk) = env.call(Some(&t), Method::POST, &format!("/v1/assets/{}/check-source", ids[2]), None, None).await;
    let second = chk["revision_id"].as_str().unwrap().to_string();
    env.until_asset(&t, &ids[2], "its second revision", 300, |v| v["current_revision_id"] == second && v["state"] == "committed").await;
    env.until_asset(&t, &ids[4], "its write-back", 60, written_back).await;

    let mut pids = vec![];
    for id in &ids {
        pids.push(env.public_playback(&t, id).await);
    }
    let (s, _, o) = env.call(Some(&t), Method::POST, "/v1/playback-ids", Some(json!({"asset_id": ids[0], "policy": "public", "allowed_origins": ["https://example.com"]})), None).await;
    assert_eq!(s, StatusCode::CREATED, "{o}");
    let with_origins = o["id"].as_str().unwrap().to_string();
    let (_, _, d) = env.call(Some(&t), Method::POST, "/v1/playback-ids", Some(json!({"asset_id": ids[1], "policy": "public"})), None).await;
    let disabled = d["id"].as_str().unwrap().to_string();
    assert_eq!(env.call(Some(&t), Method::DELETE, &format!("/v1/playback-ids/{disabled}"), None, None).await.0, StatusCode::OK);

    let mut before = vec![];
    for id in &ids {
        before.push(asset_snapshot(&env.call(Some(&t), Method::GET, &format!("/v1/assets/{id}"), None, None).await.2));
    }
    let base = serve_edge(&env).await;
    let mut played = vec![];
    for pid in &pids {
        let url = format!("{base}/{pid}.m3u8");
        let u = url.clone();
        let frames = tokio::task::spawn_blocking(move || ffprobe_frames(&u)).await.unwrap();
        played.push((frames, play_everything(&url).await));
    }
    assert_eq!(played.iter().map(|p| p.0).collect::<Vec<_>>(), [150, 200, 225, 150, 150], "{played:?}");
    let disabled_status = edge_status(&format!("{base}/{disabled}.m3u8")).await;
    assert_ne!(disabled_status, 200);
    let tenant = t.id;
    let (b_files, c_files) = (walk(drive.path()).len(), walk(nas.path()).len());

    // D0 is lost: the database is dropped. Storage, the master key and the
    // customer's credentials survive.
    agent.stop();
    let env2 = env.fresh_d0().await.unwrap();
    env.t.cleanup().await;
    let started = Instant::now();
    let keys = KeyWrapper::Local(MasterKey::from_base64(&env2.keys_b64).unwrap());
    let k = admin::create_tenant_with_id(&env2.t.owner, &keys, tenant, "drill").await.unwrap();
    let t2 = Tenant { token: format!("Bearer {}.{}", k.key_id, k.secret.expose()), id: tenant };
    let a2 = env2.active_fs_connection(&t2, bucket.path()).await;
    let b2 = env2.emulated_drive(&t2, drive.path()).await;
    env2.patch_streaming(&t2, &b2, &a2).await;
    let (relay2, pin2) = start_relay(&env2).await;
    let (c2, token2) = env2.agent_connection(&t2).await;
    env2.patch_streaming(&t2, &c2, &a2).await;
    let agent = start_writable_agent(&relay2, &pin2, &token2, nas.path());
    env2.until_connection(&t2, &c2, "an online agent", |v| v["agent"]["online"] == true).await;
    let provision_s = started.elapsed().as_secs_f64();

    let dry = tessera_workflow::recovery::rebuild_tenant(&env2.t.db, &keys, tenant, false).await.unwrap();
    assert_eq!((dry.connections, dry.commits_found, dry.rebuilt, dry.assets_rebuilt), (3, 6, 6, 0), "{dry:#?}");
    let (s, _, _) = env2.call(Some(&t2), Method::GET, &format!("/v1/assets/{}", ids[0]), None, None).await;
    assert_eq!(s, StatusCode::NOT_FOUND, "a dry run writes nothing");
    let r = tessera_workflow::recovery::rebuild_tenant(&env2.t.db, &keys, tenant, true).await.unwrap();
    eprintln!("rebuild report: {}", serde_json::to_string(&r).unwrap());
    assert_eq!((r.rebuilt, r.assets_rebuilt, r.superseded, r.torn), (6, 5, 1, 0), "{r:#?}");
    assert_eq!((r.playback_ids, r.streaming_resident, r.streaming_absent, r.writebacks_queued, r.copies_skipped), (7, 2, 0, 1, 2), "{r:#?}");

    // Every asset: the same API view, and the same playback under its old id.
    let base2 = serve_edge(&env2).await;
    let verify = Instant::now();
    for (i, id) in ids.iter().enumerate() {
        let (s, _, v) = env2.call(Some(&t2), Method::GET, &format!("/v1/assets/{id}"), None, None).await;
        assert_eq!(s, StatusCode::OK, "{v:#}");
        assert_eq!(asset_snapshot(&v), before[i], "asset {i}");
        let url = format!("{base2}/{}.m3u8", pids[i]);
        let u = url.clone();
        let frames = tokio::task::spawn_blocking(move || ffprobe_frames(&u)).await.unwrap();
        assert_eq!((frames, play_everything(&url).await), played[i], "asset {i} plays the same");
    }
    let verify_s = verify.elapsed().as_secs_f64();
    let (_, _, o) = env2.call(Some(&t2), Method::GET, &format!("/v1/playback-ids/{with_origins}"), None, None).await;
    assert_eq!(o["allowed_origins"], json!(["https://example.com"]), "{o}");
    assert_eq!(edge_status(&format!("{base2}/{disabled}.m3u8")).await, disabled_status, "a disabled id stays disabled");

    // The Tier C folder converges without resending a file; the drive and the NAS
    // were never written to by the rebuild.
    let w = tessera_api::d3::run_writebacks(&env2.state).await.unwrap();
    assert_eq!((w.done, w.files), (1, 0), "{w:?}");
    assert!(w.files_skipped > 0);
    assert_eq!((walk(drive.path()).len(), walk(nas.path()).len()), (b_files, c_files));
    // A rebuilt lazy asset still builds its pending rungs (probe metadata and ladder
    // came back from its record).
    let (s, _, e) = env2.call(Some(&t2), Method::POST, &format!("/v1/assets/{}/rungs", ids[1]), Some(json!({"rungs": ["480p"]})), None).await;
    assert!(s.is_success(), "{s} {e}");
    env2.until_asset(&t2, &ids[1], "480p built", 300, |v| v["rungs_materialized"].as_array().is_some_and(|r| r.iter().any(|x| x == "480p"))).await;
    // Rebuilding again finds everything in place.
    let again = tessera_workflow::recovery::rebuild_tenant(&env2.t.db, &keys, tenant, true).await.unwrap();
    assert_eq!((again.rebuilt, again.already_in_d0, again.playback_ids), (0, 6, 0), "{again:#?}");
    eprintln!(
        "D0 restore drill: {} assets / {} revisions / {} playback ids rebuilt; reconnect {provision_s:.2}s, dry run {:.2}s, rebuild {:.2}s, every asset played in {verify_s:.2}s ({} frames)",
        r.assets_rebuilt, r.rebuilt, r.playback_ids, dry.elapsed_s, r.elapsed_s, played.iter().map(|p| p.0).sum::<u64>()
    );
    agent.stop();
    env2.t.cleanup().await;
}

/// A reader's view of a revision folder: no record, a torn one (not committed), or a sealed record whose index
/// matches and whose every listed object exists with its recorded size and SHA-256.
fn reader_view(folder: &std::path::Path) -> Option<u64> {
    let body = tessera_connector::commit::unseal(&std::fs::read(folder.join("tessera.json")).ok()?).ok()?;
    let raw = std::fs::read(folder.join("index.json")).expect("a committed revision has its index");
    assert_eq!(body["index"]["sha256"].as_str(), Some(tessera_packager::sha256_hex(&raw).as_str()), "index matches its record");
    let index: tessera_packager::manifest::Index = serde_json::from_slice(&raw).unwrap();
    for r in &index.renditions {
        let init = std::fs::read(folder.join(&r.init.path)).unwrap_or_else(|_| panic!("{} missing", r.init.path));
        assert_eq!(tessera_packager::sha256_hex(&init), r.init.sha256, "{}", r.init.path);
        for seg in &r.segments {
            let b = std::fs::read(folder.join(&seg.path)).unwrap_or_else(|_| panic!("{} missing", seg.path));
            assert_eq!((b.len() as u64, tessera_packager::sha256_hex(&b)), (seg.size, seg.sha256.clone()), "{}", seg.path);
        }
    }
    body["generation"].as_u64()
}

/// Crash and chaos: the whole job graph (probe, fast-start, ladder) is killed at random moments `kills` times and
/// started again, as a worker pool losing processes would.
async fn random_worker_kills(kills: usize, seconds: u32) {
    let Some((env, mut jobs, deps)) = Env::with_queue().await else { return };
    let t = env.tenant("chaos").await;
    let dir = tempfile::tempdir().unwrap();
    if !make_av_clip(&dir.path().join("in/kill.mp4"), "854x480", seconds).await {
        eprintln!("SKIPPED: ffmpeg not available");
        return;
    }
    let conn = env.active_fs_connection(&t, dir.path()).await;
    let (_, _, v) = env.call(Some(&t), Method::POST, "/v1/assets", Some(json!({"connection_id": conn, "path": "in/kill.mp4"})), None).await;
    let asset = v["id"].as_str().unwrap().to_string();
    let job = jobs.recv().await.unwrap();
    let folder = dir.path().join("tessera").join(&asset).join(job.revision_id.to_string());
    let seed: u64 = std::env::var("TESSERA_CHAOS_SEED").ok().and_then(|s| s.parse().ok()).unwrap_or_else(rand::random);
    eprintln!("chaos seed {seed} (TESSERA_CHAOS_SEED replays it)");
    let mut rng = <rand::rngs::StdRng as rand::SeedableRng>::seed_from_u64(seed);
    let (mut killed, mut runs, mut generations) = (0, 0, std::collections::BTreeSet::new());
    let started = Instant::now();
    loop {
        runs += 1;
        let run = tokio::spawn(tessera_workflow::run_inline(deps.clone(), job.clone()));
        if killed < kills {
            let after = rand::Rng::random_range(&mut rng, 20..1500u64);
            tokio::time::sleep(Duration::from_millis(after)).await;
            if !run.is_finished() {
                run.abort();
                killed += 1;
            }
        }
        let _ = run.await;
        generations.extend(reader_view(&folder));
        let (_, _, v) = env.call(Some(&t), Method::GET, &format!("/v1/assets/{asset}"), None, None).await;
        assert_ne!(v["state"], "failed", "a kill must never fail the revision: {v:#}");
        // Kills land until the revision commits (afterwards a run has nothing to do).
        if v["state"] == "committed" {
            break;
        }
        assert!(runs < kills + 20, "never converged: {v:#}");
    }
    assert!(killed >= 1, "no kill landed before the commit");
    assert_eq!(reader_view(&folder), Some(2));
    assert!(tessera_workflow::recovery::in_flight(&deps.db).await.unwrap().is_empty());
    for rung in ["240p", "360p", "480p"] {
        let p = folder.join(format!("hls/{rung}/media.m3u8"));
        assert_eq!(ffprobe_frames(p.to_str().unwrap()), u64::from(seconds) * 25, "{rung}");
    }
    eprintln!("chaos: {killed} kills over {runs} runs in {:.1}s; generations seen by readers {generations:?}", started.elapsed().as_secs_f64());
    env.t.cleanup().await;
}

#[tokio::test]
async fn chaos_random_worker_kills_never_expose_a_partial_revision() {
    random_worker_kills(4, 16).await;
}

#[tokio::test]
#[ignore = "weekly chaos run: up to 30 random kills on a 90 s source (several minutes)"]
async fn chaos_weekly_random_worker_kills() {
    random_worker_kills(30, 90).await;
}

/// Crash and chaos: Postgres drops the job's connections (every backend of this test's own database is terminated,
/// several times, while the job graph runs). The steps retry, the pool reconnects, and the revision commits;
#[tokio::test]
async fn chaos_postgres_connection_drops_during_jobs() {
    let Some(env) = Env::new(true).await else { return };
    let t = env.tenant("pgdrops").await;
    let dir = tempfile::tempdir().unwrap();
    if !make_av_clip(&dir.path().join("in/a.mp4"), "854x480", 12).await {
        eprintln!("SKIPPED: ffmpeg not available");
        return;
    }
    let conn = env.active_fs_connection(&t, dir.path()).await;
    let (_, _, v) = env.call(Some(&t), Method::POST, "/v1/assets", Some(json!({"connection_id": conn, "path": "in/a.mp4"})), None).await;
    let asset = v["id"].as_str().unwrap().to_string();
    // Only this test's database (`datname` is the throwaway one), from the
    // cluster's admin role: the app and owner roles may not signal backends.
    let admin_url = std::env::var("TESSERA_TEST_ADMIN_URL").unwrap_or_else(|_| tessera_db::testing::DEFAULT_ADMIN_URL.into());
    let mut admin = <tessera_db::sqlx::PgConnection as tessera_db::sqlx::Connection>::connect(&admin_url).await.unwrap();
    let name = env.t.name.clone();
    let killer = tokio::spawn(async move {
        let mut terminated = 0i64;
        for _ in 0..6 {
            tokio::time::sleep(Duration::from_millis(900)).await;
            let n: i64 = tessera_db::sqlx::query_scalar(
                "SELECT count(*) FILTER (WHERE pg_terminate_backend(pid)) FROM pg_stat_activity WHERE datname = $1 AND pid <> pg_backend_pid()",
            )
            .bind(&name)
            .fetch_one(&mut admin)
            .await
            .unwrap();
            terminated += n;
        }
        terminated
    });
    // The API keeps answering while its connections are cut.
    let mut answered = 0;
    while !killer.is_finished() {
        let (s, _, _) = env.call(Some(&t), Method::GET, &format!("/v1/assets/{asset}"), None, None).await;
        answered += s.is_success() as usize;
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    let terminated = killer.await.unwrap();
    assert!(terminated >= 6, "{terminated} backends terminated");
    assert!(answered > 0);
    let v = env.until_state(&t, &asset, &["committed"], 300).await;
    assert_eq!(v["state"], "committed", "{v:#}");
    let rev = v["revisions"][0]["id"].as_str().unwrap();
    let folder = dir.path().join("tessera").join(&asset).join(rev);
    assert_eq!(reader_view(&folder), Some(2));
    assert_eq!(ffprobe_frames(folder.join("hls/480p/media.m3u8").to_str().unwrap()), 300);
    eprintln!("postgres chaos: {terminated} backends terminated mid-job; API answered {answered} times; revision committed");
    env.t.cleanup().await;
}

/// Crash and chaos: ClickHouse is down from the start.
#[tokio::test]
async fn chaos_clickhouse_unavailable_keeps_the_api_healthy() {
    let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    let ch = tessera_analytics::ClickHouse::new(&format!("http://127.0.0.1:{port}"), "tessera", "default", tessera_core::SecretString::new("")).unwrap();
    let opts = tessera_analytics::SinkOptions { retry_for: Duration::from_millis(500), flush_every: Duration::from_millis(100), capacity: 100, ..Default::default() };
    let started = Instant::now();
    let analytics = Arc::new(tessera_analytics::Analytics::start_background(ch, opts, Duration::from_millis(200)));
    assert!(started.elapsed() < Duration::from_secs(1), "start does not wait for ClickHouse");
    let config = ApiConfig { analytics: Some(analytics.clone()), ..Default::default() };
    let Some((env, _, _)) = Env::build_config(true, Mode::Inline, test_media(), config).await else { return };
    let t = env.tenant("noclick").await;
    let dir = tempfile::tempdir().unwrap();
    if !make_av_clip(&dir.path().join("in/a.mp4"), "640x360", 4).await {
        eprintln!("SKIPPED: ffmpeg not available");
        return;
    }
    let conn = env.active_fs_connection(&t, dir.path()).await;
    let (id, _) = env.ingest(&t, &conn, "in/a.mp4").await;
    let pid = env.public_playback(&t, &id).await;
    let base = serve_edge(&env).await;
    let url = format!("{base}/{pid}.m3u8");
    let u = url.clone();
    assert_eq!(tokio::task::spawn_blocking(move || ffprobe_frames(&u)).await.unwrap(), 100, "playback never waits on analytics");
    for i in 0..300 {
        let r = reqwest::Client::new()
            .post(format!("{base}/{pid}/beacon"))
            .header("content-type", "text/plain")
            .body(json!({"session_id": format!("sess-chaos-{i:04}"), "event": "heartbeat", "startup_ms": 500, "watch_ms": 1000, "rebuffer_count": 0, "rebuffer_ms": 0}).to_string())
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 204, "beacons are accepted (and queued or dropped)");
    }
    let asked = Instant::now();
    let (s, _, e) = env.call(Some(&t), Method::GET, "/v1/analytics/views?group_by=asset", None, None).await;
    assert!(s.is_server_error() && e["code"].is_string(), "{s} {e}");
    assert!(asked.elapsed() < Duration::from_secs(10), "analytics fail fast: {:?}", asked.elapsed());
    let (s, _, _) = env.call(Some(&t), Method::GET, "/v1/assets", None, None).await;
    assert_eq!(s, StatusCode::OK);
    let _ = analytics.flush().await;
    let deadline = Instant::now() + Duration::from_secs(10);
    while analytics.beacons.stats.snapshot().dropped == 0 {
        assert!(Instant::now() < deadline, "rows were neither written nor dropped");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let snap = analytics.beacons.stats.snapshot();
    assert!(snap.written == 0 && snap.accepted + snap.dropped >= 300, "{snap:?}");
    eprintln!("clickhouse down: {snap:?}; analytics answered {s} in {:?}", asked.elapsed());
    env.t.cleanup().await;
}

/// Provider fault injection (403, 429, slow reads, timeouts, truncated bodies) on the tenant's bucket. Transient
/// faults during a job are retried within each call's bounded budget and the revision commits;
#[tokio::test]
async fn chaos_provider_faults_retry_and_degrade_gracefully() {
    use tessera_connector::faults::{self, Fault};
    let Some(env) = Env::new(true).await else { return };
    let t = env.tenant("faults").await;
    let dir = tempfile::tempdir().unwrap();
    if !make_av_clip(&dir.path().join("in/a.mp4"), "640x360", 8).await {
        eprintln!("SKIPPED: ffmpeg not available");
        return;
    }
    assert!(make_av_clip(&dir.path().join("in/b.mp4"), "640x360", 4).await);
    // Registered (empty) before the connection opens: the API keeps opened
    // connections, and a plan applies to connections opened after it.
    let scope = dir.path().to_string_lossy().to_string();
    let plan = faults::register(&scope);
    let conn = env.active_fs_connection(&t, dir.path()).await;
    // Bursts spread over the job: each call's bounded retries absorb them.
    plan.add(Fault::Throttled, 13, Some(6)).add(Fault::Timeout, 17, Some(5)).add(Fault::Truncated, 19, Some(5));
    plan.add(Fault::Slow(Duration::from_millis(20)), 3, None);
    let (id, _) = env.ingest(&t, &conn, "in/a.mp4").await;
    let pid = env.public_playback(&t, &id).await;
    let base = serve_edge(&env).await;
    let url = format!("{base}/{pid}.m3u8");
    let u = url.clone();
    assert_eq!(tokio::task::spawn_blocking(move || ffprobe_frames(&u)).await.unwrap(), 200);
    let (playlists, objects, _) = play_everything(&url).await;
    let transient = plan.injected();
    eprintln!("transient faults: {transient} injected over {} provider calls; ingest committed; played {playlists} playlists, {objects} objects", plan.calls());
    assert!(transient >= 10, "{transient}");

    // A persistent 403: clean Problems, one provider call per request (no retries).
    plan.clear();
    plan.add(Fault::Forbidden, 1, None);
    let (calls, injected) = (plan.calls(), plan.injected());
    let master = http_text(&url).await;
    let mut statuses = vec![master.0];
    let variant = master.1.lines().find(|l| l.starts_with('/') && l.contains(".m3u8")).map(str::to_string);
    if let Some(v) = &variant {
        let (s, body) = http_text(&format!("{base}{v}")).await;
        statuses.push(s);
        if let Some(seg) = body.lines().find(|l| !l.starts_with('#') && !l.trim().is_empty()) {
            let seg_url = reqwest::Url::parse(&format!("{base}{v}")).unwrap().join(seg).unwrap();
            let r = reqwest::get(seg_url).await.unwrap();
            let st = r.status().as_u16();
            let body: Value = r.json().await.unwrap_or(Value::Null);
            statuses.push(st);
            if st != 200 {
                assert!(st == 502 || st == 503, "{st} {body}");
                assert_eq!(body["code"], "connection.permission_denied", "{body}");
            }
        }
    }
    assert!(statuses.iter().all(|s| [200, 502, 503].contains(s)), "{statuses:?}");
    assert!(plan.injected() > injected, "the fault was hit");
    assert!(plan.calls() - calls <= statuses.len() as u64 * 2, "no retry storm: {} calls for {} requests", plan.calls() - calls, statuses.len());
    let (s, _, v) = env.call(Some(&t), Method::POST, "/v1/assets", Some(json!({"connection_id": conn, "path": "in/b.mp4"})), None).await;
    if s == StatusCode::CREATED {
        let b = v["id"].as_str().unwrap().to_string();
        let v = env.until_state(&t, &b, &["failed"], 120).await;
        assert_eq!(v["state"], "failed", "{v:#}");
        assert!(v["revisions"][0]["error"]["code"].is_string(), "{v:#}");
        assert!(!dir.path().join("tessera").join(&b).exists() || walk(&dir.path().join("tessera").join(&b)).iter().all(|f| !f.ends_with("tessera.json")));
    } else {
        assert!(v["code"].is_string(), "{s} {v}");
    }
    eprintln!("persistent 403: edge {statuses:?}");

    // Cleared: playback is whole again.
    plan.clear();
    let u = url.clone();
    assert_eq!(tokio::task::spawn_blocking(move || ffprobe_frames(&u)).await.unwrap(), 200);
    faults::unregister(&scope);
    env.t.cleanup().await;
}

/// A process that can die: a TCP front for a server in this process. `kill` closes
/// the listener and cuts every open connection mid-stream, as a crashed node would.
struct Killable {
    accept: tokio::task::JoinHandle<()>,
    conns: Arc<std::sync::Mutex<tokio::task::JoinSet<()>>>,
}

impl Killable {
    fn front(listener: std::net::TcpListener, backend: std::net::SocketAddr) -> Killable {
        listener.set_nonblocking(true).unwrap();
        let listener = tokio::net::TcpListener::from_std(listener).unwrap();
        let conns: Arc<std::sync::Mutex<tokio::task::JoinSet<()>>> = Arc::default();
        let c = conns.clone();
        let accept = tokio::spawn(async move {
            while let Ok((mut inbound, _)) = listener.accept().await {
                c.lock().unwrap().spawn(async move {
                    if let Ok(mut out) = tokio::net::TcpStream::connect(backend).await {
                        let _ = tokio::io::copy_bidirectional(&mut inbound, &mut out).await;
                    }
                });
            }
        });
        Killable { accept, conns }
    }

    fn kill(&self) {
        self.accept.abort();
        self.conns.lock().unwrap().abort_all();
    }
}

/// Crash and chaos, "shield node loss": a region's shield cluster loses a node in the middle of a playback session.
// Several threads: the nodes, their fronts and the edge must not wait on each other
// (a 500 ms connect timeout separates a dead node from a busy one).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn chaos_shield_node_loss_mid_playback() {
    use tessera_shield::{ConnectorOrigin, Node, Peer, Ring, Shield, ShieldConfig};
    let (mut w, config) = TwoRegions::new();
    let Some((env, _, _)) = Env::build_config(true, Mode::None, test_media(), config).await else { return };
    let worker = w.worker(&env, "ap-south", "chaos-as");
    let state = AppState::new(env.t.db.clone(), env.state.keys.clone(), env.state.config.clone(), Some(Orchestrator::Inline(worker)));
    let env = Env { app: router(state.clone()), edge: tessera_api::edge::router(state.clone()), state, ..env };
    let t = env.tenant("shields").await;
    let dir = tempfile::tempdir().unwrap();
    if !make_av_clip(&dir.path().join("in/a.mp4"), "854x480", 20).await {
        eprintln!("SKIPPED: ffmpeg not available");
        return;
    }
    // Every node behind a killable front at the URL the cluster knows. The fronts own
    // the listeners, so a killed node's port really closes.
    let mut fronts = HashMap::new();
    let peers: HashMap<&str, Vec<(String, String)>> = ["ap-south", "us-east"].into_iter().map(|r| (r, w.peers(r))).collect();
    for (region, id, _, l) in std::mem::take(&mut w.listeners) {
        let origin = ConnectorOrigin::new("", env.state.keys.clone(), Duration::from_secs(5)).with_db(env.t.db.clone());
        let shield = Shield::new(ShieldConfig { ram_bytes: 64 << 20, ..Default::default() }, Arc::new(origin)).unwrap();
        let ring = Ring::new(id, peers[region].iter().map(|(i, u)| Peer::new(i, u)).collect());
        let node = Arc::new(Node::new(shield, Arc::new(ring), Some(SHIELD_KEY.into())));
        let inner = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let backend = inner.local_addr().unwrap();
        let app = tessera_shield::node::router(node);
        tokio::spawn(async move { axum::serve(inner, app).await.unwrap() });
        fronts.insert(id.to_string(), Killable::front(l, backend));
    }
    let conn = region_connection(&env, &w, &t, dir.path(), "ap-south", false).await;
    let (asset, _) = region_ingest(&env, &t, &conn, "in/a.mp4").await;
    let pid = env.public_playback(&t, &asset).await;
    let base = serve_edge(&env).await;

    // One session: the master, a variant, then its segments in order; a node dies
    // a third of the way in, while a request may be in flight.
    let http = reqwest::Client::new();
    let (s, master) = http_text(&format!("{base}/{pid}.m3u8")).await;
    assert_eq!(s, 200, "{master}");
    let variant = master.lines().find(|l| l.starts_with('/') && l.contains(".m3u8")).unwrap().to_string();
    let vurl = reqwest::Url::parse(&format!("{base}{variant}")).unwrap();
    let playlist = http.get(vurl.clone()).send().await.unwrap().text().await.unwrap();
    let mut urls = vec![];
    for line in playlist.lines() {
        if let Some(u) = line.split("URI=\"").nth(1).and_then(|u| u.split('"').next()) {
            urls.push(vurl.join(u).unwrap());
        } else if !line.starts_with('#') && !line.trim().is_empty() {
            urls.push(vurl.join(line.trim()).unwrap());
        }
    }
    assert!(urls.len() >= 4, "{playlist}");
    let kill_at = urls.len() / 3;
    let mut bytes = 0;
    for (i, u) in urls.iter().enumerate() {
        if i == kill_at {
            let req = tokio::spawn(http.get(u.clone()).send());
            tokio::time::sleep(Duration::from_millis(3)).await;
            fronts["as1"].kill();
            let resp = req.await.unwrap().unwrap();
            assert_eq!(resp.status(), 200, "{u} as the node died");
            bytes += resp.bytes().await.unwrap().len();
            continue;
        }
        let resp = http.get(u.clone()).send().await.unwrap();
        let status = resp.status();
        let body = resp.bytes().await.unwrap();
        assert_eq!(status, 200, "request {i} ({u}) after the node loss: {}", String::from_utf8_lossy(&body));
        bytes += body.len();
    }
    // A new session decodes every frame through the surviving node.
    let url = format!("{base}/{pid}.m3u8");
    assert_eq!(tokio::task::spawn_blocking(move || ffprobe_frames(&url)).await.unwrap(), 500);
    eprintln!("shield node loss: {} requests ({bytes} B) in one session, node as1 killed at request {kill_at}; none failed", urls.len());
    for f in fronts.values() {
        f.kill();
    }
    env.t.cleanup().await;
}

/// A UDP path between the agent and the relay that the test can break: `epoch` bumps make the path every existing
/// socket uses vanish (a laptop moving to another network: its old address is gone, a new socket gets through);
struct UdpPath {
    front: std::net::SocketAddr,
    down: Arc<std::sync::atomic::AtomicBool>,
    epoch: Arc<std::sync::atomic::AtomicU64>,
}

async fn udp_path(relay: std::net::SocketAddr) -> UdpPath {
    use std::sync::atomic::Ordering::SeqCst;
    use tokio::net::UdpSocket;
    let front = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
    let addr = front.local_addr().unwrap();
    let path = UdpPath { front: addr, down: Arc::default(), epoch: Arc::default() };
    let (down, epoch) = (path.down.clone(), path.epoch.clone());
    tokio::spawn(async move {
        let mut flows: HashMap<std::net::SocketAddr, (Arc<UdpSocket>, u64)> = HashMap::new();
        let mut buf = vec![0u8; 65536];
        while let Ok((n, client)) = front.recv_from(&mut buf).await {
            let now = epoch.load(SeqCst);
            if down.load(SeqCst) {
                continue;
            }
            let back = match flows.get(&client) {
                Some((s, e)) if *e == now => s.clone(),
                Some(_) => continue,
                None => {
                    let s = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
                    s.connect(relay).await.unwrap();
                    flows.insert(client, (s.clone(), now));
                    let (s2, f2, d2, e2) = (s.clone(), front.clone(), down.clone(), epoch.clone());
                    tokio::spawn(async move {
                        let mut buf = vec![0u8; 65536];
                        while let Ok(n) = s2.recv(&mut buf).await {
                            if !d2.load(SeqCst) && e2.load(SeqCst) == now {
                                let _ = f2.send_to(&buf[..n], client).await;
                            }
                        }
                    });
                    s
                }
            };
            let _ = back.send(&buf[..n]).await;
        }
    });
    path
}

/// The agent's process on its own thread and runtime, like the customer's laptop.
struct Laptop {
    handle: tokio::runtime::Handle,
}

impl Laptop {
    fn start(agent: Arc<tessera_agent::Agent>) -> Laptop {
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
            tx.send(rt.handle().clone()).unwrap();
            rt.block_on(agent.run());
        });
        Laptop { handle: rx.recv().unwrap() }
    }

    /// The lid closes for `d`: every task of the process (timers, sockets, transfers)
    /// stops, and on waking the clock has jumped by `d`.
    fn sleep(&self, d: Duration) {
        self.handle.spawn(async move { std::thread::sleep(d) });
    }
}

/// Phase 3 week 34 acceptance, "Agent: survives laptop sleep, network change and a 24 h offline period without manual
/// repair".
#[tokio::test]
async fn agent_survives_sleep_network_change_and_a_day_offline() {
    use std::sync::atomic::Ordering::SeqCst;
    let _relay = AGENT_TESTS.lock().await;
    let d3_dir = tempfile::tempdir().unwrap();
    let Some((env, _, _)) = Env::build_full(true, Mode::Inline, test_media(), None).await else { return };
    let nas = tempfile::tempdir().unwrap();
    for f in ["a", "b", "c", "d"] {
        if !make_av_clip(&nas.path().join(format!("media/{f}.mp4")), "640x360", 4).await {
            eprintln!("SKIPPED: ffmpeg not available");
            return;
        }
    }
    tessera_connector::agent::set_offline_wait(Duration::from_secs(1));
    let (relay, pin) = start_relay(&env).await;
    let t = env.tenant("laptop").await;
    let (conn, token) = env.agent_connection(&t).await;
    env.stream_from(&t, &conn, d3_dir.path()).await;
    let path = udp_path(relay.quic_addr()).await;
    let agent = {
        use tessera_agent::tls::{Trust, client_config};
        std::fs::create_dir_all(nas.path().join("tessera")).unwrap();
        let root = |name: &str, read_only| tessera_agent::RootConfig { name: name.into(), path: nas.path().join(name), read_only };
        let roots = tessera_agent::Roots::new(&[root("media", true), root("tessera", false)]).unwrap();
        let mut o = tessera_agent::AgentOptions::new(
            path.front.to_string(),
            "localhost".into(),
            tessera_core::SecretString::new(&token),
            client_config(&Trust::Pin(pin.clone())).unwrap(),
            roots,
        );
        (o.backoff_min, o.backoff_max) = (Duration::from_millis(50), Duration::from_millis(500));
        (o.keep_alive, o.idle_timeout) = (Duration::from_millis(500), Duration::from_secs(3));
        tessera_agent::Agent::new(o).unwrap()
    };
    let laptop = Laptop::start(agent.clone());
    let online = |v: &Value| v["agent"]["online"] == true;
    env.until_connection(&t, &conn, "an online agent", online).await;
    let (a, _) = env.ingest(&t, &conn, "media/a.mp4").await;
    env.until_asset(&t, &a, "its write-back", 60, written_back).await;
    let post = async |p: &str| {
        let (s, _, v) = env.call(Some(&t), Method::POST, "/v1/assets", Some(json!({"connection_id": conn, "path": p})), None).await;
        assert_eq!(s, StatusCode::CREATED, "{v:#}");
        v["id"].as_str().unwrap().to_string()
    };
    let done = |v: &Value| v["state"] == "committed" && written_back(v);

    // 1. Laptop sleep.
    let s0 = agent.sessions();
    let slept = Instant::now();
    laptop.sleep(Duration::from_secs(8));
    env.until_connection(&t, &conn, "an offline agent (asleep)", |v| v["agent"]["online"] == false).await;
    let b = post("media/b.mp4").await;
    env.until_asset(&t, &b, "a pause", 20, |v| v["paused"]["code"] == "agent.offline").await;
    env.until_connection(&t, &conn, "the agent back after waking", online).await;
    let woke = slept.elapsed().as_secs_f64();
    assert!(agent.sessions() > s0, "it redialed by itself");
    env.until_asset(&t, &b, "its commit and write-back", 180, done).await;

    // 2. Network change.
    let (s1, old_port) = (agent.sessions(), agent.sockets().last().unwrap().local.port());
    let changed = Instant::now();
    path.epoch.fetch_add(1, SeqCst);
    let deadline = Instant::now() + Duration::from_secs(30);
    while !(agent.sessions() > s1 && agent.connected()) {
        assert!(Instant::now() < deadline, "no new tunnel after the network change: {:?}", agent.last_error());
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let moved = changed.elapsed().as_secs_f64();
    assert_ne!(agent.sockets().last().unwrap().local.port(), old_port, "a new socket on the new network");
    let (c, _) = env.ingest(&t, &conn, "media/c.mp4").await;
    env.until_asset(&t, &c, "its write-back", 60, written_back).await;

    // 3. A day offline.
    path.down.store(true, SeqCst);
    env.until_connection(&t, &conn, "an offline agent (no network)", |v| v["agent"]["online"] == false).await;
    let d = post("media/d.mp4").await;
    env.until_asset(&t, &d, "a pause", 20, |v| v["paused"]["code"] == "agent.offline").await;
    let (s, _, w) = env.call(Some(&t), Method::POST, &format!("/v1/assets/{a}/writeback"), None, None).await;
    assert_eq!(s, StatusCode::ACCEPTED, "{w:#}");
    let dials = agent.sockets().len();
    tokio::time::sleep(Duration::from_secs(4)).await;
    let dials = agent.sockets().len() - dials;
    assert!((1..=25).contains(&dials), "{dials} dials in 4 s: bounded by the backoff");
    env.sql("UPDATE agents SET last_seen = last_seen - interval '24 hours'").await;
    env.sql("UPDATE revisions SET paused = jsonb_set(paused, '{since}', to_jsonb((paused->>'since')::timestamptz - interval '24 hours')) WHERE paused IS NOT NULL").await;
    env.sql("UPDATE writebacks SET created_at = created_at - interval '24 hours', updated_at = updated_at - interval '24 hours'").await;
    let r = tessera_api::janitor::run_once(&env.state).await.unwrap();
    assert_eq!((r.agents_flagged_offline, r.errors), (1, 0), "{r:?}");
    let (_, _, v) = env.call(Some(&t), Method::GET, &format!("/v1/assets/{d}"), None, None).await;
    assert!(v["state"] != "failed" && v["paused"]["code"] == "agent.offline", "a day later it still waits: {v:#}");
    assert!(tessera_workflow::steps::MAX_PAUSE >= Duration::from_secs(25 * 3600), "a 24 h outage fits in a pause");

    // Back: no manual repair.
    let back = Instant::now();
    path.down.store(false, SeqCst);
    env.until_connection(&t, &conn, "the agent back online", online).await;
    let reconnect = back.elapsed().as_secs_f64();
    env.until_asset(&t, &d, "its commit and write-back", 180, done).await;
    // The janitor's next write-back pass.
    env.sql("UPDATE writebacks SET next_attempt_at = now()").await;
    tessera_api::d3::run_writebacks(&env.state).await.unwrap();
    env.until_asset(&t, &a, "its queued write-back", 30, written_back).await;
    assert_eq!(tessera_api::janitor::run_once(&env.state).await.unwrap().agents_back_online, 1);
    let (_, _, h) = env.call(Some(&t), Method::GET, &format!("/v1/connections/{conn}/health"), None, None).await;
    // Healthy again; the outage shows only as resolved history (week 35).
    assert!(h["outage"].is_null() && h["last_error"].is_null(), "{h:#}");
    assert!(h["recent_outages"].as_array().unwrap().iter().all(|o| !o["resolved_at"].is_null()), "{h:#}");
    for id in [&a, &b, &c, &d] {
        let pid = env.public_playback(&t, id).await;
        let url = format!("{}/{pid}.m3u8", serve_edge(&env).await);
        assert_eq!(tokio::task::spawn_blocking(move || ffprobe_frames(&url)).await.unwrap(), 100);
    }
    eprintln!(
        "agent: woke and reconnected {woke:.1}s after an 8 s sleep; new tunnel {moved:.1}s after the network change; {dials} dials in 4 s offline; back {reconnect:.1}s after the network returned; {} sessions in all",
        agent.sessions()
    );
    agent.stop();
    drop(laptop);
    tessera_connector::agent::set_offline_wait(tessera_connector::agent::OFFLINE_WAIT);
    env.t.cleanup().await;
}

// ---- Phase 3 week 35 ---- SLO dashboards, on-call, runbooks, status page (done when "Every alert links to a
// runbook").

fn deploy_file(rel: &str) -> String {
    let p = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../deploy").join(rel);
    std::fs::read_to_string(&p).unwrap_or_else(|e| panic!("{}: {e}", p.display()))
}

fn yaml(rel: &str) -> serde_yaml::Value {
    serde_yaml::from_str(&deploy_file(rel)).unwrap_or_else(|e| panic!("{rel} is not valid YAML: {e}"))
}

/// Every rule of a Prometheus rules file.
fn rules_of(rel: &str) -> Vec<serde_yaml::Value> {
    let doc = yaml(rel);
    let groups = doc["groups"].as_sequence().unwrap_or_else(|| panic!("{rel}: no groups"));
    assert!(!groups.is_empty(), "{rel}: no groups");
    groups.iter().flat_map(|g| g["rules"].as_sequence().cloned().unwrap_or_default()).collect()
}

fn ystr<'a>(v: &'a serde_yaml::Value, k: &str) -> Option<&'a str> {
    v.get(k).and_then(|x| x.as_str())
}

const RUNBOOK_PREFIX: &str = "{{ $externalLabels.tessera_url }}/docs/runbooks/";

/// Week 35's done-when: every alert links to a runbook, and the runbook ships in the
/// API (`/docs/runbooks/<id>`).
#[test]
fn every_alert_links_to_a_runbook() {
    let alerts = rules_of("grafana/rules/tessera-alerts.yml");
    assert!(alerts.len() >= 30, "{} alerts", alerts.len());
    let mut names = std::collections::HashSet::new();
    let mut slos = std::collections::HashSet::new();
    for a in &alerts {
        let name = ystr(a, "alert").expect("an alert rule without `alert`");
        assert!(names.insert(name.to_string()), "{name} twice");
        assert!(ystr(a, "expr").is_some_and(|e| !e.trim().is_empty()), "{name}: expr");
        assert!(ystr(a, "for").is_some(), "{name}: for");
        let labels = &a["labels"];
        let severity = ystr(labels, "severity").unwrap_or_else(|| panic!("{name}: severity"));
        assert!(["page", "ticket"].contains(&severity), "{name}: severity {severity}");
        assert!(ystr(labels, "service").is_some(), "{name}: service");
        if ystr(labels, "source") == Some("customer_origin") {
            assert_eq!(severity, "ticket", "{name}: a customer's storage never pages Tessera's on-call");
        }
        if let Some(slo) = ystr(labels, "slo") {
            slos.insert(slo.to_string());
        }
        let ann = &a["annotations"];
        assert!(ystr(ann, "summary").is_some_and(|s| !s.is_empty()), "{name}: summary");
        let url = ystr(ann, "runbook_url").unwrap_or_else(|| panic!("{name}: no runbook_url"));
        let id = url.strip_prefix(RUNBOOK_PREFIX).unwrap_or_else(|| panic!("{name}: runbook_url {url} must start with {RUNBOOK_PREFIX}"));
        let rb = tessera_api::runbooks::get(id).unwrap_or_else(|| panic!("{name}: runbook {id:?} is not served at /docs/runbooks"));
        assert!(tessera_api::runbooks::alerts_for(rb.id).iter().any(|(a, s)| a == name && s == severity), "{name} not listed on {id}");
    }
    assert_eq!(slos.len(), 6, "{slos:?}");
    for slo in &slos {
        for w in ["fast", "slow"] {
            assert!(
                alerts.iter().any(|a| ystr(&a["labels"], "slo") == Some(slo) && ystr(&a["labels"], "window") == Some(w)),
                "{slo}: no {w} burn alert"
            );
        }
    }
    assert_eq!(tessera_api::runbooks::ALERT_RULES, deploy_file("grafana/rules/tessera-alerts.yml"));
    let prom = yaml("grafana/prometheus.yml");
    assert!(ystr(&prom["global"]["external_labels"], "tessera_url").is_some_and(|u| u.starts_with("https://")));
    let files: Vec<&str> = prom["rule_files"].as_sequence().unwrap().iter().filter_map(|f| f.as_str()).collect();
    assert_eq!(files, ["rules/tessera-slo.yml", "rules/tessera-alerts.yml"]);
    for job in ["tessera-api", "tessera-worker", "tessera-shield"] {
        assert!(
            prom["scrape_configs"].as_sequence().unwrap().iter().any(|s| ystr(s, "job_name") == Some(job) && ystr(s, "metrics_path") == Some("/_metrics")),
            "scrape job {job}"
        );
    }
}

/// Identifiers that name series in a PromQL expression: `tessera_*`, `slo:*`, `up`
/// (outside string literals).
fn promql_names(expr: &str) -> Vec<String> {
    let mut out = vec![];
    let (mut in_str, mut cur) = (false, String::new());
    let flush = |cur: &mut String, out: &mut Vec<String>| {
        if cur.starts_with("tessera_") || cur.starts_with("slo:") || cur == "up" {
            out.push(cur.clone());
        }
        cur.clear();
    };
    let mut prev = ' ';
    for c in expr.chars() {
        if c == '"' {
            in_str = !in_str;
            flush(&mut cur, &mut out);
        } else if !in_str && (c.is_ascii_alphanumeric() || c == '_' || c == ':') && !(cur.is_empty() && (c.is_ascii_digit() || prev == '$' || prev == '.')) {
            cur.push(c);
        } else {
            flush(&mut cur, &mut out);
        }
        prev = c;
    }
    flush(&mut cur, &mut out);
    out
}

/// `name{label op "value", ...}` selectors of `tessera_` series in an expression.
fn selectors(expr: &str) -> Vec<(String, Vec<(String, String)>)> {
    let mut out = vec![];
    let mut rest = expr;
    while let Some(i) = rest.find("tessera_") {
        let tail = &rest[i..];
        // A label value ("tessera_error") or part of a longer identifier.
        if rest[..i].ends_with(|c: char| c == '"' || c.is_ascii_alphanumeric() || c == '_') {
            rest = &tail["tessera_".len()..];
            continue;
        }
        let end = tail.find(|c: char| !(c.is_ascii_alphanumeric() || c == '_')).unwrap_or(tail.len());
        let name = tail[..end].to_string();
        let mut matchers = vec![];
        if tail[end..].starts_with('{') {
            let close = tail[end..].find('}').unwrap();
            for m in tail[end + 1..end + close].split(',').map(str::trim).filter(|m| !m.is_empty()) {
                let op = m.find(['=', '!']).unwrap();
                let value = m[op..].trim_start_matches(['=', '!', '~']).trim().trim_matches('"').to_string();
                matchers.push((m[..op].trim().to_string(), value));
            }
        }
        out.push((name, matchers));
        rest = &tail[end..];
    }
    out
}

/// The shield's exported names, from a node's own `/_metrics`.
async fn shield_metric_names() -> std::collections::HashSet<String> {
    use tessera_shield::{ConnectorOrigin, Node, NodeRequest, Ring, Shield, ShieldConfig};
    let keys = KeyWrapper::Local(MasterKey::from_base64(&MasterKey::generate_base64()).unwrap());
    let origin = ConnectorOrigin::new("", keys, Duration::from_secs(1));
    let node = Node::new(Shield::new(ShieldConfig::default(), Arc::new(origin)).unwrap(), Arc::new(Ring::single("s1", "http://127.0.0.1:1")), None);
    let r = node
        .handle(NodeRequest { method: "GET", path: "/_metrics", range: None, auth: None, forwarded_by: None, prefetch: false, cat: vec![], traceparent: None })
        .await;
    String::from_utf8(r.body.to_vec())
        .unwrap()
        .lines()
        .filter(|l| l.starts_with("# TYPE "))
        .map(|l| l.split(' ').nth(2).unwrap().to_string())
        .collect()
}

/// Every series a rule or dashboard queries is one the code exports (API, workers: `tessera_metrics`; shield: its
/// node) or a recording rule;
#[tokio::test]
async fn promql_in_rules_and_dashboards_matches_exported_metrics() {
    let shield = shield_metric_names().await;
    assert!(shield.contains("tessera_shield_failed_requests_total"), "{shield:?}");
    let exported: std::collections::HashSet<String> = tessera_metrics::exported_names().into_iter().collect();
    let recording = rules_of("grafana/rules/tessera-slo.yml");
    let recorded: std::collections::HashSet<String> = recording.iter().filter_map(|r| ystr(r, "record").map(str::to_string)).collect();
    assert!(recorded.contains("slo:error_budget_remaining:ratio_rate30d"));
    for slo in ["availability", "segment_delivery", "fast_start", "full_ladder", "video_startup", "webhook_delivery"] {
        for w in ["5m", "30m", "1h", "2h", "6h", "1d", "3d", "30d"] {
            assert!(recorded.contains(&format!("slo:{slo}:error_ratio_rate{w}")), "{slo} {w}");
        }
    }
    let mut exprs: Vec<(String, String)> = recording.iter().map(|r| (format!("record {}", ystr(r, "record").unwrap()), ystr(r, "expr").unwrap().to_string())).collect();
    exprs.extend(rules_of("grafana/rules/tessera-alerts.yml").iter().map(|r| (format!("alert {}", ystr(r, "alert").unwrap()), ystr(r, "expr").unwrap().to_string())));
    let mut uids = std::collections::HashSet::new();
    for d in ["tessera-slo", "tessera-api", "tessera-jobs", "tessera-connectors", "tessera-webhooks", "tessera-shield"] {
        let doc: Value = serde_json::from_str(&deploy_file(&format!("grafana/{d}.json"))).unwrap_or_else(|e| panic!("{d}.json: {e}"));
        assert!(uids.insert(doc["uid"].as_str().unwrap().to_string()), "{d}: uid twice");
        assert_eq!(doc["uid"], d);
        let mut ids = std::collections::HashSet::new();
        for p in doc["panels"].as_array().unwrap() {
            assert!(ids.insert(p["id"].as_u64().unwrap()), "{d}: panel id twice");
            for t in p["targets"].as_array().into_iter().flatten() {
                let e = t["expr"].as_str().unwrap_or_else(|| panic!("{d}: {} without expr", p["title"]));
                exprs.push((format!("{d}: {}", p["title"]), e.to_string()));
            }
        }
        for v in doc["templating"]["list"].as_array().unwrap() {
            if let Some(q) = v["definition"].as_str() {
                exprs.push((format!("{d}: variable {}", v["name"]), q.to_string()));
            }
        }
    }
    let mut checked = 0;
    for (what, e) in &exprs {
        let names = promql_names(e);
        assert!(!names.is_empty() || e.trim_start().starts_with("vector("), "{what}: queries nothing: {e}");
        for n in names {
            let known = exported.contains(&n) || shield.contains(&n) || recorded.contains(&n) || n == "up";
            assert!(known, "{what}: {n} is neither exported nor recorded");
            checked += 1;
        }
        for (name, matchers) in selectors(e) {
            if name.starts_with("tessera_shield_") {
                for (l, _) in &matchers {
                    assert!(["node", "cause", "peer"].contains(&l.as_str()), "{what}: {name} has no label {l}");
                }
                continue;
            }
            let f = tessera_metrics::family(&name).unwrap_or_else(|| panic!("{what}: no family {name}"));
            for (l, v) in &matchers {
                if l == "le" {
                    assert!(name.ends_with("_bucket"), "{what}: le on {name}");
                    let le: f64 = v.parse().unwrap();
                    assert!(f.buckets.contains(&le), "{what}: {name} has no bucket le={v} (buckets {:?})", f.buckets);
                } else {
                    assert!(f.labels.contains(&l.as_str()), "{what}: {name} has no label {l} ({:?})", f.labels);
                }
            }
        }
    }
    eprintln!("{} expressions, {checked} series references checked", exprs.len());
}

/// On-call: Alertmanager routes pages and tickets to the receivers the rotation names, holds tickets in quiet hours,
/// never pages for a customer's storage, and the rotation always has a distinct primary and secondary.
#[test]
fn alertmanager_routing_and_oncall_rotation() {
    let am = yaml("alertmanager/alertmanager.yml");
    let oncall = yaml("alertmanager/oncall.yml");
    let receivers: std::collections::HashSet<&str> = am["receivers"].as_sequence().unwrap().iter().filter_map(|r| ystr(r, "name")).collect();
    let intervals: std::collections::HashSet<&str> = am["time_intervals"].as_sequence().unwrap().iter().filter_map(|r| ystr(r, "name")).collect();
    assert!(receivers.contains(ystr(&am["route"], "receiver").unwrap()), "default receiver");
    let routes = am["route"]["routes"].as_sequence().unwrap();
    let route_for = |m: &str| {
        routes
            .iter()
            .find(|r| r["matchers"].as_sequence().unwrap().iter().any(|x| x.as_str() == Some(m)))
            .unwrap_or_else(|| panic!("no route for {m}"))
    };
    for r in routes {
        assert!(receivers.contains(ystr(r, "receiver").unwrap()), "route to an unknown receiver: {r:?}");
        for m in r["mute_time_intervals"].as_sequence().into_iter().flatten() {
            assert!(intervals.contains(m.as_str().unwrap()), "unknown time interval {m:?}");
        }
    }
    let routing = &oncall["routing"];
    let (page, ticket, customer, quiet) = (
        ystr(routing, "page").unwrap(),
        ystr(routing, "ticket").unwrap(),
        ystr(routing, "customer_origin").unwrap(),
        ystr(routing, "quiet_hours").unwrap(),
    );
    assert!(intervals.contains(quiet));
    let p = route_for("severity=\"page\"");
    assert_eq!(ystr(p, "receiver"), Some(page));
    assert!(p.get("mute_time_intervals").is_none(), "pages are never held");
    let t = route_for("severity=\"ticket\"");
    assert_eq!(ystr(t, "receiver"), Some(ticket));
    assert!(t["mute_time_intervals"].as_sequence().unwrap().iter().any(|m| m.as_str() == Some(quiet)));
    let c = route_for("source=\"customer_origin\"");
    assert_eq!(ystr(c, "receiver"), Some(customer));
    let pos = |r: &serde_yaml::Value| routes.iter().position(|x| x == r).unwrap();
    assert!(pos(c) < pos(t), "customer-origin alerts are matched before tickets");
    let pager = am["receivers"].as_sequence().unwrap().iter().find(|r| ystr(r, "name") == Some(page)).unwrap();
    let pager = serde_yaml::to_string(pager).unwrap();
    assert!(pager.contains("runbook_url") && pager.contains("routing_key_file"), "runbook passed on, secrets from files");
    for a in rules_of("grafana/rules/tessera-alerts.yml") {
        route_for(&format!("severity=\"{}\"", ystr(&a["labels"], "severity").unwrap()));
    }
    for i in am["inhibit_rules"].as_sequence().unwrap() {
        assert!(!i["source_matchers"].as_sequence().unwrap().is_empty() && !i["target_matchers"].as_sequence().unwrap().is_empty());
    }
    let s = &oncall["schedule"];
    assert_eq!(ystr(s, "rotation"), Some("weekly"));
    let members: Vec<&str> = s["members"].as_sequence().unwrap().iter().map(|m| ystr(m, "id").unwrap()).collect();
    assert!(members.len() >= 2);
    assert_eq!(members.iter().collect::<std::collections::HashSet<_>>().len(), members.len());
    for week in 0..104 {
        assert_ne!(members[week % members.len()], members[(week + 1) % members.len()]);
    }
    let steps: Vec<u64> = oncall["escalation"].as_sequence().unwrap().iter().map(|e| e["after_minutes"].as_u64().unwrap()).collect();
    assert!(steps.windows(2).all(|w| w[0] < w[1]) && steps[0] == 0, "{steps:?}");
    assert!(tessera_api::runbooks::get("incident-process").is_some());
}

async fn w35_get(app: &Router, p: String, auth: Option<&str>) -> (StatusCode, String) {
    let mut req = Request::get(p);
    if let Some(a) = auth {
        req = req.header("authorization", a);
    }
    let r = app.clone().oneshot(req.body(Body::empty()).unwrap()).await.unwrap();
    let s = r.status();
    (s, String::from_utf8(to_bytes(r.into_body(), usize::MAX).await.unwrap().to_vec()).unwrap())
}

/// `/_metrics`: bearer key, off without one outside development; requests counted by
/// route class and outcome; no tenant in any label.
#[tokio::test]
async fn metrics_endpoint_requires_its_key_and_counts_requests() {
    let base = ApiConfig { metrics_key: Some(tessera_core::SecretString::new("m-key")), ..Default::default() };
    let Some((env, _, _)) = Env::build_config(true, Mode::None, test_media(), base).await else { return };
    let t = env.tenant("a").await;
    let ok = || tessera_metrics::sum(&tessera_metrics::catalog::HTTP_REQUESTS, |l| l == ["api", "ok"]);
    let before = ok();
    let (s, _, _) = env.call(Some(&t), Method::GET, "/v1/connections", None, None).await;
    assert_eq!(s, StatusCode::OK);
    assert!(ok() > before);
    assert_eq!(w35_get(&env.app, "/_metrics".into(), None).await.0, StatusCode::UNAUTHORIZED);
    assert_eq!(w35_get(&env.app, "/_metrics".into(), Some("Bearer wrong")).await.0, StatusCode::UNAUTHORIZED);
    let (s, text) = w35_get(&env.app, "/_metrics".into(), Some("Bearer m-key")).await;
    assert_eq!(s, StatusCode::OK);
    for name in ["tessera_http_requests_total{class=\"api\",outcome=\"ok\"}", "# TYPE tessera_fast_start_ratio histogram", "tessera_build_info{service=\"api\""] {
        assert!(text.contains(name), "{name} missing");
    }
    assert!(!text.contains(&t.id.to_string()));
    let prod = AppState::new(env.t.db.clone(), env.state.keys.clone(), ApiConfig::default(), None);
    assert_eq!(w35_get(&router(prod), "/_metrics".into(), None).await.0, StatusCode::NOT_FOUND);
    env.t.cleanup().await;
}

/// Runbook pages ship with the API.
#[tokio::test]
async fn runbook_pages_are_served() {
    let Some(env) = Env::with_engine(true, false).await else { return };
    let (s, index) = w35_get(&env.app, "/docs/runbooks".into(), None).await;
    assert_eq!(s, StatusCode::OK);
    for r in tessera_api::runbooks::RUNBOOKS {
        assert!(index.contains(&format!("/docs/runbooks/{}", r.id)), "{} not indexed", r.id);
        let (s, page) = w35_get(&env.app, format!("/docs/runbooks/{}", r.id), None).await;
        assert_eq!(s, StatusCode::OK, "{}", r.id);
        assert!(page.contains("<html lang=\"en\"") && page.contains("<h2>Act</h2>"), "{}", r.id);
    }
    let (_, db) = w35_get(&env.app, "/docs/runbooks/db-down".into(), None).await;
    assert!(db.contains("TesseraDatabaseDown") && db.contains("<h2>Alerts</h2>"));
    assert_eq!(w35_get(&env.app, "/docs/runbooks/no-such-thing".into(), None).await.0, StatusCode::NOT_FOUND);
    let (s, j) = w35_get(&env.app, "/docs/runbooks.json".into(), None).await;
    let j: Value = serde_json::from_str(&j).unwrap();
    assert_eq!((s, j["data"].as_array().unwrap().len()), (StatusCode::OK, tessera_api::runbooks::RUNBOOKS.len()));
    env.t.cleanup().await;
}

async fn w35_ops(app: &Router, method: Method, path: String, body: Value, key: Option<&str>) -> (StatusCode, Value) {
    let mut req = Request::builder().method(method).uri(path).header("content-type", "application/json");
    if let Some(k) = key {
        req = req.header("authorization", format!("Bearer {k}"));
    }
    let r = app.clone().oneshot(req.body(Body::from(body.to_string())).unwrap()).await.unwrap();
    let s = r.status();
    (s, serde_json::from_slice::<Value>(&to_bytes(r.into_body(), usize::MAX).await.unwrap()).unwrap_or(Value::Null))
}

/// The status page: 30-day uptime from stored samples, Tessera's incidents (operator
/// routes), SLO compliance over 30 days, and customer-origin outages as counts only.
#[tokio::test]
async fn status_page_uptime_incidents_slos_and_customer_storage() {
    let base = ApiConfig { ops_key: Some(tessera_core::SecretString::new("ops-key")), ..Default::default() };
    let Some((env, _, _)) = Env::build_config(true, Mode::Inline, test_media(), base).await else { return };
    let t = env.tenant("a").await;
    let comps = tessera_api::status::sample_once(&env.state).await.unwrap();
    assert_eq!(comps.len(), 5);
    tessera_db::sqlx::query(
        "INSERT INTO status_samples (sampled_at, node, component, status)
         SELECT now() - interval '2 days' + make_interval(mins => g), 'n1', 'database', CASE WHEN g < 30 THEN 'outage' ELSE 'operational' END
           FROM generate_series(0, 119) g",
    )
    .execute(&env.t.owner)
    .await
    .unwrap();
    // 2 Tessera failures in 1,000 requests misses 99.95%.
    tessera_db::sqlx::query("INSERT INTO slo_samples (sampled_at, node, sli, good, total) VALUES (now() - interval '1 day', 'n1', 'availability', 998, 1000)")
        .execute(&env.t.owner)
        .await
        .unwrap();
    let status = || async { serde_json::from_str::<Value>(&w35_get(&env.app, "/status.json".into(), None).await.1).unwrap() };
    let s = status().await;
    assert_eq!(s["status"], "operational", "{s:#}");
    let db = s["components"].as_array().unwrap().iter().find(|c| c["name"] == "database").unwrap();
    let uptime = db["uptime_30d"].as_f64().unwrap();
    assert!(uptime < 0.9 && uptime > 0.7, "30 of 121 samples in outage: {uptime}");
    assert!(db["days"].as_array().unwrap().iter().any(|d| d["status"] == "outage"), "{db:#}");
    let slos = s["slo"]["objectives"].as_array().unwrap();
    let ids: Vec<&str> = slos.iter().map(|o| o["id"].as_str().unwrap()).collect();
    assert_eq!(ids, ["availability", "segment_delivery", "fast_start", "full_ladder", "video_startup", "webhook_delivery"]);
    let avail = &slos[0];
    // (Plus whatever this process counted before the first sample.)
    assert!(avail["met"] == false && avail["total"].as_f64().unwrap() >= 1000.0, "{avail:#}");
    assert!(avail["error_budget_remaining"].as_f64().unwrap() < 0.0);
    assert_eq!(s["slo"]["all_met"], false);
    for o in slos {
        let rb = o["runbook"].as_str().unwrap();
        assert!(tessera_api::runbooks::get(rb.strip_prefix("/docs/runbooks/").unwrap()).is_some(), "{rb}");
    }

    // Incidents: operators only.
    let app = &env.app;
    let new = json!({"title": "Slow <b>manifests</b>", "impact": "major", "components": ["api"], "message": "Investigating elevated manifest latency."});
    assert_eq!(w35_ops(app, Method::POST, "/ops/incidents".into(), new.clone(), None).await.0, StatusCode::UNAUTHORIZED);
    assert_eq!(w35_ops(app, Method::POST, "/ops/incidents".into(), new.clone(), Some("wrong")).await.0, StatusCode::UNAUTHORIZED);
    let (st, v) = w35_ops(app, Method::POST, "/ops/incidents".into(), json!({"title": "x", "impact": "huge", "components": ["nope"], "message": ""}), Some("ops-key")).await;
    assert_eq!(st, StatusCode::UNPROCESSABLE_ENTITY, "{v}");
    assert_eq!(v["errors"].as_array().unwrap().len(), 3, "{v}");
    let (st, inc) = w35_ops(app, Method::POST, "/ops/incidents".into(), new, Some("ops-key")).await;
    assert_eq!(st, StatusCode::CREATED, "{inc}");
    let id = inc["id"].as_str().unwrap().to_string();
    let s = status().await;
    assert_eq!(s["status"], "degraded", "a major incident degrades the page: {s:#}");
    assert_eq!(s["incidents"]["active"][0]["title"], "Slow <b>manifests</b>");
    let (st, v) = w35_ops(app, Method::PATCH, format!("/ops/incidents/{id}"), json!({"status": "identified", "message": "A slow replica."}), Some("ops-key")).await;
    assert_eq!((st, v["updates"].as_array().map(Vec::len)), (StatusCode::OK, Some(2)), "{v}");
    let (st, v) = w35_ops(app, Method::PATCH, format!("/ops/incidents/{id}"), json!({"status": "resolved", "message": "Replica replaced."}), Some("ops-key")).await;
    assert_eq!((st, v["status"].as_str()), (StatusCode::OK, Some("resolved")), "{v}");
    assert!(v["resolved_at"].is_string());
    let (st, _) = w35_ops(app, Method::PATCH, format!("/ops/incidents/{}", uuid::Uuid::nil()), json!({"status": "resolved", "message": "x"}), Some("ops-key")).await;
    assert_eq!(st, StatusCode::NOT_FOUND);
    let (st, v) = w35_ops(app, Method::GET, "/ops/incidents".into(), Value::Null, Some("ops-key")).await;
    assert_eq!((st, v["recent"].as_array().map(Vec::len)), (StatusCode::OK, Some(1)), "{v}");

    // A customer's storage failing: theirs in detail, everyone else's as counts.
    let dir = tempfile::tempdir().unwrap();
    let conn: uuid::Uuid = env.active_fs_connection(&t, dir.path()).await.parse().unwrap();
    tessera_api::origin::report(&env.state, t.id, conn, "s3", "connection.permission_denied", "AccessDenied at https://b.example/k?X-Amz-Signature=secret").await;
    let raw = w35_get(app, "/status.json".into(), None).await.1;
    assert!(!raw.contains(&t.id.to_string()) && !raw.contains(&conn.to_string()) && !raw.contains("AccessDenied"), "{raw}");
    let s: Value = serde_json::from_str(&raw).unwrap();
    assert_eq!(s["status"], "operational", "a customer's storage is not a Tessera outage");
    assert_eq!(s["customer_origin"]["open_outages"], 1);
    assert_eq!(s["customer_origin"]["by_provider"], json!([{"provider": "s3", "open": 1}]));
    assert_eq!(s["incidents"]["recent"][0]["status"], "resolved");
    let (st, html) = w35_get(app, "/status".into(), None).await;
    assert_eq!(st, StatusCode::OK);
    for want in ["<html lang=\"en\"", "role=\"status\"", "<caption", "scope=\"col\"", "Customer storage", "Slow &lt;b&gt;manifests&lt;/b&gt;", "Not met", "s3: 1 connection"] {
        assert!(html.contains(want), "{want} missing from the page");
    }
    assert!(!html.contains("<b>manifests"));
    let (_, _, mine) = env.call(Some(&t), Method::GET, "/v1/origin-outages?state=open", None, None).await;
    let o = &mine["data"][0];
    assert_eq!((o["provider"].as_str(), o["source"].as_str(), o["state"].as_str()), (Some("s3"), Some("customer_storage"), Some("open")), "{mine:#}");
    assert_eq!(o["provider_error"]["code"], "connection.permission_denied");
    let msg = o["provider_error"]["message"].as_str().unwrap();
    assert!(msg.contains("AccessDenied") && !msg.contains("secret"), "{msg}");
    let other = env.tenant("b").await;
    let (_, _, theirs) = env.call(Some(&other), Method::GET, "/v1/origin-outages", None, None).await;
    assert_eq!(theirs["data"], json!([]), "never across tenants");
    let (s, _, v) = env.call(Some(&t), Method::GET, "/v1/origin-outages?state=closed", None, None).await;
    assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY, "{v}");
    tessera_api::origin::ok(&env.state, t.id, conn).await;
    let (_, _, open) = env.call(Some(&t), Method::GET, "/v1/origin-outages?state=open", None, None).await;
    assert_eq!(open["data"], json!([]));
    let (_, _, all) = env.call(Some(&t), Method::GET, "/v1/origin-outages", None, None).await;
    assert_eq!(all["data"][0]["state"], "resolved");
    // Retention.
    tessera_db::sqlx::query("INSERT INTO status_samples (sampled_at, node, component, status) VALUES (now() - interval '200 days', 'n1', 'api', 'operational')")
        .execute(&env.t.owner)
        .await
        .unwrap();
    let mut c = env.t.db.pool().acquire().await.unwrap();
    assert!(tessera_db::status::prune_samples(&mut c, tessera_api::status::KEEP_DAYS).await.unwrap() >= 1);
    drop(c);
    env.t.cleanup().await;
}

/// Customer-origin outages end to end: a failing read of the customer's storage at the edge is a 502 that says whose
/// it was, is counted as `origin_error` (not against the SLOs), shows on the tenant's connection with the…
#[tokio::test]
async fn customer_origin_failures_are_reported_separately() {
    let Some(env) = Env::new(true).await else { return };
    let t = env.tenant("a").await;
    let dir = tempfile::tempdir().unwrap();
    if make_clip(&dir.path().join("v.mp4"), "320x240", None).await.is_none() {
        eprintln!("SKIPPED: ffmpeg not available");
        env.t.cleanup().await;
        return;
    }
    use tessera_metrics::catalog::*;
    let fast_before = tessera_metrics::histogram_le(&FAST_START_RATIO, 30.0, |_| true).1;
    let conn = env.active_fs_connection(&t, dir.path()).await;
    let (_, _, a) = env.call(Some(&t), Method::POST, "/v1/assets", Some(json!({"connection_id": conn, "path": "v.mp4"})), None).await;
    let asset = a["id"].as_str().unwrap().to_string();
    let v = env.until_state(&t, &asset, &["committed"], 300).await;
    assert_eq!(v["state"], "committed", "{v:#}");
    assert!(tessera_metrics::histogram_le(&FAST_START_RATIO, 30.0, |_| true).1 > fast_before);
    assert!(tessera_metrics::histogram_le(&FULL_LADDER_RATIO, 30.0, |l| l[0] == "C").1 >= 1.0);
    assert!(tessera_metrics::sum(&ENCODE_MINUTES, |l| l[0] == "fast_start") > 0.0);
    assert!(tessera_metrics::histogram_le(&JOB_COST, 5.0, |l| l[0] == "ladder").1 >= 1.0);
    assert!(tessera_metrics::sum(&CONNECTOR_REQUESTS, |l| l[0] == "fs" && l[2] == "ok") > 0.0);
    // D0's job SLIs (Tier A only: count this one as Tier A).
    tessera_db::sqlx::query("UPDATE connections SET tier = 'A'").execute(&env.t.owner).await.unwrap();
    let since = time::OffsetDateTime::now_utc() - time::Duration::days(30);
    let mut c = env.t.db.pool().acquire().await.unwrap();
    let jobs = tessera_db::status::slo_jobs(&mut c, since).await.unwrap();
    assert_eq!(jobs.iter().map(|(s, _, t)| (s.as_str(), *t)).collect::<Vec<_>>(), [("fast_start", 1), ("full_ladder", 1)], "{jobs:?}");
    drop(c);

    let rev = v["current_revision_id"].as_str().unwrap();
    let (_, _, pb) = env.call(Some(&t), Method::POST, "/v1/playback-ids", Some(json!({"asset_id": asset, "policy": "public"})), None).await;
    let pid = pb["id"].as_str().unwrap().to_string();
    let edge_app = env.edge.clone();
    let edge = |p: String| {
        let app = edge_app.clone();
        async move {
            let (s, b) = w35_get(&app, p, None).await;
            (s, serde_json::from_str::<Value>(&b).unwrap_or(Value::Null))
        }
    };
    assert_eq!(edge(format!("/{pid}.m3u8")).await.0, StatusCode::OK);
    // Break the customer's storage: the master playlist becomes unreadable.
    let master = dir.path().join("tessera").join(&asset).join(rev).join("hls/master.m3u8");
    let saved = std::fs::read(&master).unwrap();
    std::fs::remove_file(&master).unwrap();
    std::fs::create_dir(&master).unwrap();
    let origin_before = tessera_metrics::sum(&HTTP_REQUESTS, |l| l == ["manifest", "origin_error"]);
    let tessera_before = tessera_metrics::sum(&HTTP_REQUESTS, |l| l == ["manifest", "tessera_error"]);
    let (s, p) = edge(format!("/{pid}.m3u8")).await;
    assert_eq!(s, StatusCode::BAD_GATEWAY, "{p}");
    assert_eq!(p["source"], "customer_storage", "{p}");
    assert!(p.get("detail").is_none(), "viewers do not see the provider's message: {p}");
    assert_eq!(tessera_metrics::sum(&HTTP_REQUESTS, |l| l == ["manifest", "origin_error"]), origin_before + 1.0);
    assert_eq!(tessera_metrics::sum(&HTTP_REQUESTS, |l| l == ["manifest", "tessera_error"]), tessera_before);
    let (_, _, h) = env.call(Some(&t), Method::GET, &format!("/v1/connections/{conn}/health"), None, None).await;
    let o = &h["outage"];
    assert_eq!((o["state"].as_str(), o["provider"].as_str(), o["source"].as_str()), (Some("open"), Some("fs"), Some("customer_storage")), "{h:#}");
    assert_eq!(o["provider_error"]["code"], p["code"], "{h:#}");
    assert!(!o["provider_error"]["message"].as_str().unwrap().is_empty());
    assert_eq!(h["recent_outages"].as_array().unwrap().len(), 1);
    // Repaired: the next read closes it.
    std::fs::remove_dir(&master).unwrap();
    std::fs::write(&master, saved).unwrap();
    assert_eq!(edge(format!("/{pid}.m3u8")).await.0, StatusCode::OK);
    let (_, _, h) = env.call(Some(&t), Method::GET, &format!("/v1/connections/{conn}/health"), None, None).await;
    assert!(h["outage"].is_null(), "{h:#}");
    assert_eq!(h["recent_outages"][0]["state"], "resolved");
    // Asset errors say whose they were.
    assert_eq!(tessera_api::origin::error_view(&json!({"code": "storage.error", "detail": "x"}))["source"], "customer_storage");
    assert_eq!(tessera_api::origin::error_view(&json!({"code": "job.failed", "detail": "x"}))["source"], "tessera");
    // The sampler turns this node's counters into stored SLI samples.
    tessera_api::status::sample_once(&env.state).await.unwrap();
    let n: i64 = tessera_db::sqlx::query_scalar("SELECT count(*) FROM slo_samples WHERE sli = 'availability'").fetch_one(&env.t.owner).await.unwrap();
    assert!(n >= 1);
    env.t.cleanup().await;
}

// ---- Phase 3 week 36 ----

/// Week 36: "GA checklist signed off". An unprepared deployment fails the review and cannot be signed off;
#[tokio::test]
async fn ga_readiness_review_and_sign_off() {
    use tessera_api::readiness::{self, Inputs, Status};
    let Some(env) = Env::new(true).await else { return };
    let mut c = env.t.owner.acquire().await.unwrap();
    let status_of = |checks: &[readiness::Check], id: &str| checks.iter().find(|c| c.id == id).unwrap_or_else(|| panic!("no check {id}")).status;

    // Unprepared: no backups, keys, samples or rotation.
    let none = |_: &str| None;
    let checks = readiness::review(&mut c, &Inputs { env: &none, oncall: readiness::ONCALL_TEMPLATE.into() }).await;
    println!("{}", readiness::render(&checks));
    assert_eq!(status_of(&checks, "db.migrations"), Status::Pass);
    assert_eq!(status_of(&checks, "ops.alert_runbooks"), Status::Pass);
    for id in ["db.backups", "security.keys", "security.master_key", "ops.status_sampler", "ops.slo_30d", "ops.oncall"] {
        assert_eq!(status_of(&checks, id), Status::Fail, "{id}");
    }
    let refused = readiness::sign_off(&mut c, &checks, "Ops Lead", &[]).await.unwrap_err().to_string();
    assert!(refused.contains("db.backups fails"), "{refused}");

    // Ready: a backup finished an hour ago and restored since, 31 days of SLO samples
    // all good, a sample from the sampler a minute ago, keys, a filled rotation.
    let backups = tempfile::tempdir().unwrap();
    let now = time::OffsetDateTime::now_utc();
    let rfc = |t: time::OffsetDateTime| t.format(&time::format_description::well_known::Rfc3339).unwrap();
    let base = backups.path().join("base/20261222T000000Z");
    std::fs::create_dir_all(&base).unwrap();
    let backup = json!({"id": "20261222T000000Z", "started_at": rfc(now - time::Duration::hours(1)), "finished_at": rfc(now - time::Duration::minutes(59)),
        "timeline": 1, "start_lsn": "0/2000028", "end_lsn": "0/2000100", "start_wal": "000000010000000000000002", "wal_segment_size": 16777216,
        "server_version": "16", "system_identifier": "1", "files": [], "elapsed_s": 2.0});
    std::fs::write(base.join("backup.json"), backup.to_string()).unwrap();
    let verified = |ok: bool, gap: Option<&str>| json!({"backup": "20261222T000000Z", "ok": ok, "verified_at": rfc(now - time::Duration::minutes(30)),
        "databases": [["tessera", 40]], "checks": [], "wal_segments": 3, "wal_gap_after": gap, "error": null, "restore_s": 2.6, "elapsed_s": 3.0});
    std::fs::write(base.join("verified.json"), verified(true, None).to_string()).unwrap();
    for (at, n) in [(now - time::Duration::days(31), 1000.0), (now - time::Duration::days(1), 5000.0)] {
        tessera_db::sqlx::query("INSERT INTO slo_samples (sampled_at, node, sli, good, total) VALUES ($1, 'api-1', 'availability', $2, $2)")
            .bind(at).bind(n).execute(&mut *c).await.unwrap();
    }
    tessera_db::sqlx::query("INSERT INTO status_samples (sampled_at, node, component, status) VALUES (now() - interval '1 minute', 'api-1', 'api', 'operational')")
        .execute(&mut *c).await.unwrap();
    let target = backups.path().to_string_lossy().into_owned();
    let vars: HashMap<&str, String> = [
        ("TESSERA_BACKUP_TARGET", target.clone()), ("TESSERA_EDGE_KEY", "e".into()), ("TESSERA_METRICS_KEY", "m".into()),
        ("TESSERA_OPS_KEY", "o".into()), ("TESSERA_SHIELD_KEY", "s".into()), ("TESSERA_MASTER_KEY", "k".into()),
        ("TESSERA_CLICKHOUSE_URL", "http://127.0.0.1:8123".into()),
    ].into_iter().collect();
    let set = |k: &str| vars.get(k).cloned();
    let oncall = readiness::ONCALL_TEMPLATE.replace("PXXXXX", "PABCDE").replace("Platform engineer ", "Engineer #");
    let checks = readiness::review(&mut c, &Inputs { env: &set, oncall: oncall.clone() }).await;
    println!("{}", readiness::render(&checks));
    assert!(checks.iter().all(|c| c.status != Status::Fail), "{}", readiness::render(&checks));
    assert_eq!(status_of(&checks, "db.backups"), Status::Pass);
    assert_eq!(status_of(&checks, "ops.slo_30d"), Status::Pass);
    assert_eq!(status_of(&checks, "launch.pricing"), Status::Deferred, "billing comes last");

    // Every manual and deferred item must be acknowledged by name.
    let manual: Vec<String> = checks.iter().filter(|c| matches!(c.status, Status::Manual | Status::Deferred)).map(|c| c.id.to_string()).collect();
    assert_eq!(manual.len(), 5, "{manual:?}");
    let err = readiness::sign_off(&mut c, &checks, "Ops Lead", &manual[1..]).await.unwrap_err().to_string();
    assert!(err.contains(&format!("needs --ack {}", manual[0])), "{err}");
    let id = readiness::sign_off(&mut c, &checks, "Ops Lead", &manual).await.unwrap();
    let (by, acked): (String, Vec<String>) = tessera_db::sqlx::query_as("SELECT signed_by, acknowledged FROM ga_signoffs WHERE id = $1").bind(id).fetch_one(&mut *c).await.unwrap();
    assert_eq!((by.as_str(), acked), ("Ops Lead", manual.clone()));

    // What turns it red again: a backup whose restore test found a WAL gap, a stale
    // sampler, a major incident.
    std::fs::write(base.join("verified.json"), verified(true, Some("000000010000000000000003")).to_string()).unwrap();
    tessera_db::sqlx::query("UPDATE status_samples SET sampled_at = now() - interval '1 hour'").execute(&mut *c).await.unwrap();
    tessera_db::sqlx::query("INSERT INTO status_incidents (id, title, impact, status) VALUES ($1, 'Edge errors', 'major', 'investigating')")
        .bind(uuid::Uuid::now_v7()).execute(&mut *c).await.unwrap();
    let checks = readiness::review(&mut c, &Inputs { env: &set, oncall }).await;
    for id in ["db.backups", "ops.status_sampler", "ops.incidents"] {
        assert_eq!(status_of(&checks, id), Status::Fail, "{id}: {}", readiness::render(&checks));
    }
    assert!(readiness::sign_off(&mut c, &checks, "Ops Lead", &manual).await.is_err());
    drop(c);
    env.t.cleanup().await;
}

/// Phase 4: features are off until an operator turns one on for a tenant, and only for
/// that tenant; the guard refuses with `feature.not_enabled`.
#[tokio::test]
async fn phase4_features_are_per_tenant_and_off_by_default() {
    use tessera_core::features::Feature;
    let Some(env) = Env::new(true).await else { return };
    let (a, b) = (env.tenant("a").await, env.tenant("b").await);
    let (s, _, v) = env.call(Some(&a), Method::GET, "/v1/features", None, None).await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(v["data"].as_array().unwrap().len(), Feature::ALL.len());
    assert!(v["data"].as_array().unwrap().iter().all(|f| f["enabled"] == false), "{v}");
    let p = tessera_api::features::require(&env.state, a.id, Feature::AiIndex).await.unwrap_err();
    assert_eq!((p.status, p.code.as_ref()), (StatusCode::FORBIDDEN, "feature.not_enabled"));
    let mut c = env.t.owner.acquire().await.unwrap();
    tessera_db::features::set(&mut c, a.id, Feature::AiIndex, true).await.unwrap();
    drop(c);
    tessera_api::features::require(&env.state, a.id, Feature::AiIndex).await.unwrap();
    assert!(tessera_api::features::require(&env.state, b.id, Feature::AiIndex).await.is_err(), "only tenant a");
    let (_, _, v) = env.call(Some(&a), Method::GET, "/v1/features", None, None).await;
    assert!(v["data"].as_array().unwrap().iter().any(|f| f["feature"] == "ai_index" && f["enabled"] == true), "{v}");
    env.t.cleanup().await;
}

// ---- Phase 4: AI index ----

/// An inline API whose workers index with the fakes (hash text embedder, fake frame vectors).
async fn ai_env() -> Option<Env> {
    let mut media = test_media();
    media.ai = tessera_index::Backends::fakes();
    let (env, _, _) = Env::build_with(true, Mode::Inline, media).await?;
    Some(env)
}

async fn ai_on(env: &Env, t: &Tenant) {
    let mut c = env.t.owner.acquire().await.unwrap();
    tessera_db::features::set(&mut c, t.id, tessera_core::features::Feature::AiIndex, true).await.unwrap();
}

/// An 8 s clip at `dir/in/<name>` with a transcript sidecar beside it (`<name>.vtt`), one cue per 4 s segment.
async fn ai_clip(dir: &std::path::Path, name: &str, seconds: u32, lines: &[&str]) -> bool {
    let path = dir.join("in").join(name);
    if !make_test_clip(&path, seconds, 300).await {
        return false;
    }
    let mut vtt = String::from("WEBVTT\n");
    for (i, l) in lines.iter().enumerate() {
        vtt.push_str(&format!("\n00:00:{:02}.200 --> 00:00:{:02}.800\n{l}\n", i * 4, i * 4 + 3));
    }
    std::fs::write(dir.join("in").join(format!("{name}.vtt")), vtt).unwrap();
    true
}

/// Poll until the asset's AI index is ready for its current revision.
async fn until_indexed(env: &Env, t: &Tenant, id: &str) -> Value {
    let deadline = Instant::now() + Duration::from_secs(300);
    loop {
        let (_, _, v) = env.call(Some(t), Method::GET, &format!("/v1/assets/{id}"), None, None).await;
        let ai = &v["ai_index"];
        assert_ne!(ai["state"], "failed", "{v:#}");
        if ai["state"] == "ready" && ai["revision_id"] == v["current_revision_id"] {
            return v;
        }
        assert!(Instant::now() < deadline, "never indexed: {v:#}");
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

async fn ai_register(env: &Env, t: &Tenant, conn: &str, path: &str, extra: Value) -> String {
    let mut body = json!({"connection_id": conn, "path": path});
    body.as_object_mut().unwrap().extend(extra.as_object().unwrap().clone());
    let (s, _, v) = env.call(Some(t), Method::POST, "/v1/assets", Some(body), None).await;
    assert_eq!(s, StatusCode::CREATED, "{v}");
    let id = v["id"].as_str().unwrap().to_string();
    assert_eq!(env.until_state(t, &id, &["committed"], 300).await["state"], "committed");
    id
}

async fn ai_search(env: &Env, t: &Tenant, body: Value) -> (StatusCode, Value) {
    let (s, _, v) = env.call(Some(t), Method::POST, "/v1/assets/search", Some(body), None).await;
    (s, v)
}

/// Week 41/45: new revisions are indexed into the customer's storage, and search ranks the spoken segment first,
/// with timestamps; the index never lands in Tessera's database; tenants only search their own library.
#[tokio::test]
async fn ai_index_written_for_new_revisions_and_searchable() {
    let Some(env) = ai_env().await else { return };
    let (a, b) = (env.tenant("a").await, env.tenant("b").await);
    ai_on(&env, &a).await;
    ai_on(&env, &b).await;
    let dir = tempfile::tempdir().unwrap();
    if !ai_clip(dir.path(), "cooking.mp4", 8, &["welcome to the kitchen show", "today we bake sourdough bread with rye flour"]).await {
        eprintln!("SKIPPED: ffmpeg not available");
        return;
    }
    assert!(ai_clip(dir.path(), "rocket.mp4", 8, &["the rocket rolls out to the pad", "engines ignite and the crowd cheers"]).await);
    let conn = env.active_fs_connection(&a, dir.path()).await;
    let cooking = ai_register(&env, &a, &conn, "in/cooking.mp4", json!({})).await;
    let rocket = ai_register(&env, &a, &conn, "in/rocket.mp4", json!({})).await;
    let v = until_indexed(&env, &a, &cooking).await;
    until_indexed(&env, &a, &rocket).await;
    let ai = &v["ai_index"];
    assert_eq!((ai["index_version"].as_i64(), ai["segments"].as_i64(), ai["transcript_source"].as_str()), (Some(1), Some(2), Some("sidecar")), "{ai:#}");
    assert_eq!(ai["models"]["text"], "tessera-hash-bow@1", "{ai:#}");
    assert_eq!(ai["models"]["frames"], "tessera-fake-frames@1", "{ai:#}");

    // The files sit beside the renditions, in the customer's storage: an Arrow table and a sealed manifest.
    let rev = v["current_revision_id"].as_str().unwrap();
    let folder = dir.path().join("tessera").join(&cooking).join(rev);
    let idx = tessera_index::format::read_ipc(&std::fs::read(folder.join("ai/v1/segments.arrow")).unwrap()).unwrap();
    assert_eq!(idx.segments.len(), 2);
    assert!(idx.segments[1].text.contains("sourdough") && !idx.segments[1].frame_times.is_empty(), "{:?}", idx.segments[1]);
    assert!(idx.segments[0].thumbnail.as_deref().is_some_and(|t| t.starts_with("thumbs/sprite_")), "{:?}", idx.segments[0].thumbnail);
    let manifest = tessera_connector::commit::unseal(&std::fs::read(folder.join("ai/index.json")).unwrap()).unwrap();
    assert_eq!((manifest["index_version"].as_u64(), manifest["format"].as_str()), (Some(1), Some("tessera-ai-index")), "{manifest:#}");
    assert!(std::fs::read_to_string(folder.join("ai/v1/transcript.vtt")).unwrap().contains("sourdough"));
    let rows: Vec<String> = tessera_db::sqlx::query_scalar("SELECT row_to_json(l)::text FROM ai_library l").fetch_all(&env.t.owner).await.unwrap();
    assert_eq!(rows.len(), 2);
    assert!(rows.iter().all(|r| !r.contains("sourdough") && !r.contains("rocket rolls")), "no transcript text in D0: {rows:?}");

    // Search: the spoken segment first, with its timestamps.
    let (s, r) = ai_search(&env, &a, json!({"query": "baking sourdough bread"})).await;
    assert_eq!(s, StatusCode::OK, "{r:#}");
    let top = &r["data"][0];
    assert_eq!((top["asset_id"].as_str(), top["segment"].as_u64()), (Some(cooking.as_str()), Some(2)), "{r:#}");
    assert!((top["start_s"].as_f64().unwrap() - 4.0).abs() < 0.05 && (top["end_s"].as_f64().unwrap() - 8.0).abs() < 0.05, "{top:#}");
    assert!(top["snippet"].as_str().unwrap().contains("sourdough") && top["scores"]["visual"].is_number(), "{top:#}");
    assert_eq!(top["clip"]["start_s"], top["start_s"]);
    assert_eq!((r["assets_searched"].as_u64(), r["segments_searched"].as_u64()), (Some(2), Some(4)));
    assert!(r["data"].as_array().unwrap().iter().all(|h| h["asset_id"] != rocket.as_str()), "{r:#}");
    let (_, r) = ai_search(&env, &a, json!({"query": "rocket engines ignite", "mode": "keyword"})).await;
    assert_eq!((r["data"][0]["asset_id"].as_str(), r["data"][0]["segment"].as_u64()), (Some(rocket.as_str()), Some(2)), "{r:#}");
    let (_, r) = ai_search(&env, &a, json!({"query": "sourdough", "asset_ids": [rocket]})).await;
    assert_eq!(r["data"], json!([]), "filtered to the other asset: {r:#}");
    let (s, r) = ai_search(&env, &a, json!({"query": "", "limit": 0, "created_after": "yesterday"})).await;
    assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY, "{r}");
    assert_eq!(r["errors"].as_array().unwrap().len(), 3, "{r}");

    // Transcript and library.
    let (s, _, tr) = env.call(Some(&a), Method::GET, &format!("/v1/assets/{cooking}/transcript"), None, None).await;
    assert_eq!(s, StatusCode::OK, "{tr}");
    assert_eq!(tr["cues"][1]["text"], "today we bake sourdough bread with rye flour", "{tr:#}");
    assert!((tr["cues"][1]["start_s"].as_f64().unwrap() - 4.2).abs() < 1e-6);
    let (_, _, lib) = env.call(Some(&a), Method::GET, "/v1/index", None, None).await;
    assert_eq!(lib["data"].as_array().unwrap().len(), 2, "{lib:#}");
    assert!(lib["data"].as_array().unwrap().iter().any(|e| e["title"] == "cooking.mp4" && e["duration_s"].as_f64().unwrap() > 7.0));

    // Tenant isolation: b has the feature but sees none of a's library.
    let (s, r) = ai_search(&env, &b, json!({"query": "sourdough bread"})).await;
    assert_eq!((s, r["data"].clone(), r["assets_searched"].as_u64()), (StatusCode::OK, json!([]), Some(0)), "{r:#}");
    let (_, r) = ai_search(&env, &b, json!({"query": "sourdough", "asset_ids": [cooking]})).await;
    assert_eq!(r["data"], json!([]));
    let (s, _, _) = env.call(Some(&b), Method::GET, &format!("/v1/assets/{cooking}/transcript"), None, None).await;
    assert_eq!(s, StatusCode::NOT_FOUND);
    let (_, _, lib) = env.call(Some(&b), Method::GET, "/v1/index", None, None).await;
    assert_eq!(lib["data"], json!([]));
    env.t.cleanup().await;
}

/// Flag off: every AI route answers 403 and committing writes no index. Week 48: once an operator turns it on,
/// a backfill indexes the older asset.
#[tokio::test]
async fn ai_index_off_by_default_then_backfilled() {
    let Some(env) = ai_env().await else { return };
    let t = env.tenant("c").await;
    let dir = tempfile::tempdir().unwrap();
    if !ai_clip(dir.path(), "talk.mp4", 8, &["opening remarks", "the glacier is melting faster every year"]).await {
        eprintln!("SKIPPED: ffmpeg not available");
        return;
    }
    let conn = env.active_fs_connection(&t, dir.path()).await;
    for (m, p, body) in [
        (Method::POST, "/v1/assets/search", Some(json!({"query": "glacier"}))),
        (Method::POST, "/v1/index/backfill", Some(json!({}))),
        (Method::GET, "/v1/index", None),
    ] {
        let (s, _, v) = env.call(Some(&t), m, p, body, None).await;
        assert_eq!((s, v["code"].as_str()), (StatusCode::FORBIDDEN, Some("feature.not_enabled")), "{p}: {v}");
    }
    let id = ai_register(&env, &t, &conn, "in/talk.mp4", json!({})).await;
    let (s, _, v) = env.call(Some(&t), Method::GET, &format!("/v1/assets/{id}/transcript"), None, None).await;
    assert_eq!(s, StatusCode::FORBIDDEN, "{v}");
    tokio::time::sleep(Duration::from_millis(500)).await;
    let (_, _, v) = env.call(Some(&t), Method::GET, &format!("/v1/assets/{id}"), None, None).await;
    assert!(v["ai_index"].is_null(), "{v:#}");
    let rev = v["current_revision_id"].as_str().unwrap();
    assert!(!dir.path().join("tessera").join(&id).join(rev).join("ai").exists(), "no index written");
    let n: i64 = tessera_db::sqlx::query_scalar("SELECT count(*) FROM ai_library").fetch_one(&env.t.owner).await.unwrap();
    assert_eq!(n, 0);

    // Turned on: the existing asset is backfilled.
    ai_on(&env, &t).await;
    let (s, _, v) = env.call(Some(&t), Method::POST, "/v1/index/backfill", Some(json!({"asset_ids": ["nope"]})), None).await;
    assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY, "{v}");
    let (s, _, v) = env.call(Some(&t), Method::POST, "/v1/index/backfill", Some(json!({})), None).await;
    assert_eq!((s, v["queued"].as_u64()), (StatusCode::ACCEPTED, Some(1)), "{v}");
    assert_eq!(v["asset_ids"], json!([id]));
    let v = until_indexed(&env, &t, &id).await;
    assert_eq!(v["ai_index"]["index_version"], 1);
    assert!(dir.path().join("tessera").join(&id).join(rev).join("ai/v1/segments.arrow").exists());
    let (_, r) = ai_search(&env, &t, json!({"query": "glacier melting"})).await;
    assert_eq!((r["data"][0]["asset_id"].as_str(), r["data"][0]["segment"].as_u64()), (Some(id.as_str()), Some(2)), "{r:#}");
    // Nothing left to queue; force re-indexes (a model change), as a new version.
    let (_, _, v) = env.call(Some(&t), Method::POST, "/v1/index/backfill", Some(json!({})), None).await;
    assert_eq!(v["queued"], 0, "{v}");
    let (_, _, v) = env.call(Some(&t), Method::POST, "/v1/index/backfill", Some(json!({"force": true})), None).await;
    assert_eq!(v["queued"], 1, "{v}");
    let deadline = Instant::now() + Duration::from_secs(120);
    loop {
        let (_, _, v) = env.call(Some(&t), Method::GET, &format!("/v1/assets/{id}"), None, None).await;
        if v["ai_index"]["index_version"] == 2 && v["ai_index"]["state"] == "ready" {
            break;
        }
        assert!(Instant::now() < deadline, "no second version: {v:#}");
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    let ai = dir.path().join("tessera").join(&id).join(rev).join("ai");
    assert!(ai.join("v2/segments.arrow").exists() && !ai.join("v1/segments.arrow").exists());
    env.t.cleanup().await;
}

/// Incremental updates: a new revision of the source is re-indexed and search follows it; an asset that opted out
/// is never indexed.
#[tokio::test]
async fn ai_index_follows_new_revisions() {
    let Some(env) = ai_env().await else { return };
    let t = env.tenant("d").await;
    ai_on(&env, &t).await;
    let dir = tempfile::tempdir().unwrap();
    if !ai_clip(dir.path(), "show.mp4", 8, &["intro music", "lava flows from the volcano"]).await {
        eprintln!("SKIPPED: ffmpeg not available");
        return;
    }
    assert!(ai_clip(dir.path(), "private.mp4", 8, &["secret volcano notes", "more notes"]).await);
    let conn = env.active_fs_connection(&t, dir.path()).await;
    let id = ai_register(&env, &t, &conn, "in/show.mp4", json!({})).await;
    let private = ai_register(&env, &t, &conn, "in/private.mp4", json!({"ai_index": false})).await;
    let v = until_indexed(&env, &t, &id).await;
    let first = v["current_revision_id"].as_str().unwrap().to_string();
    let (_, r) = ai_search(&env, &t, json!({"query": "volcano lava"})).await;
    assert_eq!(r["data"][0]["revision_id"], first.as_str(), "{r:#}");
    assert!(r["data"].as_array().unwrap().iter().all(|h| h["asset_id"] != private.as_str()), "opted out: {r:#}");

    // A new take at the same path, with a new transcript.
    let tmp = tempfile::tempdir().unwrap();
    assert!(ai_clip(tmp.path(), "show.mp4", 12, &["new intro", "ice sheets and glaciers", "the end"]).await);
    std::fs::rename(tmp.path().join("in/show.mp4"), dir.path().join("in/show.mp4")).unwrap();
    std::fs::rename(tmp.path().join("in/show.mp4.vtt"), dir.path().join("in/show.mp4.vtt")).unwrap();
    let (_, _, c) = env.call(Some(&t), Method::POST, &format!("/v1/assets/{id}/check-source"), None, None).await;
    assert_eq!(c["changed"], true, "{c}");
    let second = c["revision_id"].as_str().unwrap().to_string();
    let deadline = Instant::now() + Duration::from_secs(300);
    let v = loop {
        let (_, _, v) = env.call(Some(&t), Method::GET, &format!("/v1/assets/{id}"), None, None).await;
        if v["current_revision_id"] == second.as_str() && v["ai_index"]["revision_id"] == second.as_str() && v["ai_index"]["state"] == "ready" {
            break v;
        }
        assert!(Instant::now() < deadline, "the new revision was not indexed: {v:#}");
        tokio::time::sleep(Duration::from_millis(250)).await;
    };
    assert_eq!((v["ai_index"]["index_version"].as_i64(), v["ai_index"]["segments"].as_i64(), v["ai_index"]["stale"].as_bool()), (Some(2), Some(3), Some(false)), "{v:#}");
    let (_, r) = ai_search(&env, &t, json!({"query": "glaciers ice"})).await;
    assert_eq!((r["data"][0]["revision_id"].as_str(), r["data"][0]["segment"].as_u64()), (Some(second.as_str()), Some(2)), "{r:#}");
    let (_, r) = ai_search(&env, &t, json!({"query": "lava", "asset_ids": [id]})).await;
    assert_eq!(r["data"], json!([]), "the old take is no longer searched: {r:#}");
    assert!(dir.path().join("tessera").join(&id).join(&second).join("ai/v2/segments.arrow").exists());
    let (_, _, p) = env.call(Some(&t), Method::GET, &format!("/v1/assets/{private}"), None, None).await;
    assert!(p["ai_index"].is_null(), "{p:#}");
    env.t.cleanup().await;
}

// ---- Phase 4: P2P delivery ----

const P2P_KEY: &str = "p2p-api-test-key-0123456789abcdef";
const TURN_SECRET: &str = "turn-api-test-secret-0123456789abcdef";

async fn tracker_frame(ws: &mut tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>) -> Value {
    loop {
        let m = tokio::time::timeout(Duration::from_secs(10), ws.next()).await.expect("tracker reply").expect("open").expect("frame");
        if let tokio_tungstenite::tungstenite::Message::Text(t) = m {
            return serde_json::from_str(&t).unwrap();
        }
    }
}

async fn tracker_status(url: &str) -> u16 {
    match tokio_tungstenite::connect_async(url).await {
        Ok(_) => 101,
        Err(tokio_tungstenite::tungstenite::Error::Http(r)) => r.status().as_u16(),
        Err(e) => panic!("{e}"),
    }
}

/// P2P is off without the tenant flag and the playback id's opt-in; with both, the edge's config carries a tracker
/// grant, TURN credentials and hash lists derived from the commit record. The tracker (on D0) refuses another
/// tenant's swarm and, after a rotation, the old epoch.
#[tokio::test]
async fn p2p_config_flag_hashes_and_tracker_isolation() {
    use futures::SinkExt;
    use tessera_core::features::Feature;
    use tessera_relay::tracker::{DbEpochs, Tracker, TrackerConfig};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let tracker_url = format!("ws://{}/tracker", listener.local_addr().unwrap());
    let p2p = tessera_api::p2p::P2pConfig {
        key: Some(tessera_core::SecretString::new(P2P_KEY)),
        trackers: vec![tracker_url.clone()],
        stun: vec!["stun:relay.example:3478".into()],
        turn: vec!["turn:relay.example:3478?transport=udp".into()],
        turn_secret: Some(tessera_core::SecretString::new(TURN_SECRET)),
        turn_ttl_s: 600,
    };
    let Some((env, _, _)) = Env::build_config(true, Mode::Inline, test_media(), ApiConfig { p2p, ..Default::default() }).await else { return };
    let cfg = TrackerConfig { keys: vec![P2P_KEY.as_bytes().to_vec()], epoch_ttl: Duration::from_millis(50), sweep_every: Duration::from_millis(100), ..Default::default() };
    let tracker = Tracker::new(cfg, Arc::new(DbEpochs { db: env.t.db.clone() }));
    tokio::spawn(tessera_relay::tracker::serve(listener, tracker.clone()));
    let (a, b) = (env.tenant("a").await, env.tenant("b").await);
    let dir = tempfile::tempdir().unwrap();
    if !make_av_clip(&dir.path().join("v.mp4"), "640x360", 6).await {
        eprintln!("SKIPPED: ffmpeg not available");
        return;
    }
    let conn = env.active_fs_connection(&a, dir.path()).await;
    let (_, _, v) = env.call(Some(&a), Method::POST, "/v1/assets", Some(json!({"connection_id": conn, "path": "v.mp4"})), None).await;
    let asset = v["id"].as_str().unwrap().to_string();
    let (s, _, pb) = env.call(Some(&a), Method::POST, "/v1/playback-ids", Some(json!({"asset_id": asset, "policy": "public"})), None).await;
    assert_eq!(s, StatusCode::CREATED, "{pb}");
    let pid = pb["id"].as_str().unwrap().to_string();
    let v = env.until_state(&a, &asset, &["committed"], 300).await;
    assert_eq!(v["state"], "committed", "{v:#}");
    let base = serve_edge(&env).await;
    let config = {
        let url = format!("{base}/{pid}/p2p");
        move || {
            let url = url.clone();
            async move { serde_json::from_str::<Value>(&http_text(&url).await.1).unwrap() }
        }
    };

    // Flag off: no P2P config, and the tenant cannot opt in.
    assert_eq!(config().await, json!({"enabled": false, "reason": "p2p.not_enabled"}));
    let (s, _, v) = env.call(Some(&a), Method::PUT, &format!("/v1/playback-ids/{pid}/p2p"), Some(json!({"enabled": true})), None).await;
    assert_eq!((s, v["code"].as_str()), (StatusCode::FORBIDDEN, Some("feature.not_enabled")), "{v}");
    let mut c = env.t.owner.acquire().await.unwrap();
    tessera_db::features::set(&mut c, a.id, Feature::P2p, true).await.unwrap();
    tessera_db::features::set(&mut c, b.id, Feature::P2p, true).await.unwrap();
    drop(c);
    assert_eq!(config().await["enabled"], false, "the flag alone is not the playback id's opt-in");
    let (s, _, v) = env.call(Some(&a), Method::PUT, &format!("/v1/playback-ids/{pid}/p2p"), Some(json!({"enabled": true})), None).await;
    assert_eq!((s, v["enabled"].as_bool(), v["epoch"].as_i64()), (StatusCode::OK, Some(true), Some(1)), "{v}");

    let cfg = config().await;
    assert_eq!((cfg["enabled"].as_bool(), cfg["epoch"].as_i64()), (Some(true), Some(1)), "{cfg:#}");
    let streams = cfg["streams"].as_array().unwrap().clone();
    assert!(streams.iter().any(|s| s["rung"] == "360p"), "{cfg:#}");
    let token_url = cfg["trackers"][0].as_str().unwrap().to_string();
    assert!(token_url.starts_with(&format!("{tracker_url}?token=")));
    let turn = &cfg["ice_servers"][1];
    let (user, cred) = (turn["username"].as_str().unwrap(), turn["credential"].as_str().unwrap());
    let (exp, who) = user.split_once(':').unwrap();
    let exp: i64 = exp.parse().unwrap();
    assert!(exp <= time::OffsetDateTime::now_utc().unix_timestamp() + 600, "short-lived");
    assert_eq!(tessera_tokens::p2p::turn_credentials(TURN_SECRET.as_bytes(), who, exp).1, cred);

    // The hash list matches the bytes the edge serves.
    let s360 = streams.iter().find(|s| s["rung"] == "360p").unwrap();
    let (status, text) = http_text(&format!("{base}{}", s360["hashes"].as_str().unwrap())).await;
    assert_eq!(status, 200, "{text}");
    let list: tessera_tokens::p2p::SegmentHashes = serde_json::from_str(&text).unwrap();
    assert!(!list.segments.is_empty());
    let derived = s360["hashes"].as_str().unwrap().split("t=").nth(1).unwrap().to_string();
    let seg = &list.segments[0];
    let bytes = reqwest::get(format!("{base}/{pid}/{}?t={derived}", seg.path)).await.unwrap().bytes().await.unwrap();
    let seg_bytes = match seg.offset {
        Some(o) => bytes[o as usize..(o + seg.size) as usize].to_vec(),
        None => bytes.to_vec(),
    };
    assert_eq!(list.check(&seg.path, seg.offset, &seg_bytes), tessera_tokens::p2p::Verdict::Valid);
    let (status, _) = http_text(&format!("{base}/{pid}/p2p/360p?t=bad")).await;
    assert_eq!(status, 403, "hash lists need the session's derived token");

    // The tracker on D0: tenant a joins its swarm; tenant b's own valid grant cannot name it.
    let (mut ws_a, _) = tokio_tungstenite::connect_async(token_url.as_str()).await.unwrap();
    let hash = s360["info_hash"].as_str().unwrap().to_string();
    let announce = |peer: &str| json!({"action": "announce", "info_hash": hash, "peer_id": peer, "numwant": 0, "offers": []}).to_string();
    ws_a.send(tokio_tungstenite::tungstenite::Message::Text(announce("-TS0500-tenantA00001").into())).await.unwrap();
    assert_eq!(tracker_frame(&mut ws_a).await["incomplete"], 1);
    let dir_b = tempfile::tempdir().unwrap();
    std::fs::copy(dir.path().join("v.mp4"), dir_b.path().join("v.mp4")).unwrap();
    let conn_b = env.active_fs_connection(&b, dir_b.path()).await;
    let (_, _, v) = env.call(Some(&b), Method::POST, "/v1/assets", Some(json!({"connection_id": conn_b, "path": "v.mp4"})), None).await;
    let (_, _, pb_b) = env.call(Some(&b), Method::POST, "/v1/playback-ids", Some(json!({"asset_id": v["id"], "policy": "public"})), None).await;
    let pid_b = pb_b["id"].as_str().unwrap().to_string();
    let (s, _, _) = env.call(Some(&b), Method::PUT, &format!("/v1/playback-ids/{pid_b}/p2p"), Some(json!({"enabled": true})), None).await;
    assert_eq!(s, StatusCode::OK);
    let rev = cfg["revision_id"].as_str().unwrap().parse().unwrap();
    let grant_b = tessera_tokens::p2p::SwarmGrant {
        tenant: b.id,
        playback_id: pid_b.clone(),
        revision: rev,
        epoch: 1,
        exp: exp + 3600,
        swarm: tessera_tokens::p2p::swarm_id(P2P_KEY.as_bytes(), b.id, rev, 1),
        rungs: streams.iter().map(|s| s["rung"].as_str().unwrap().to_string()).collect(),
    };
    let (mut ws_b, _) = tokio_tungstenite::connect_async(format!("{tracker_url}?token={}", tessera_tokens::p2p::mint(P2P_KEY.as_bytes(), &grant_b))).await.unwrap();
    ws_b.send(tokio_tungstenite::tungstenite::Message::Text(announce("-TS0500-tenantB00001").into())).await.unwrap();
    assert_eq!(tracker_frame(&mut ws_b).await["failure reason"], "info_hash is not in this token's swarm");
    let forged = tessera_tokens::p2p::SwarmGrant { tenant: b.id, ..grant_b.clone() };
    let forged = tessera_tokens::p2p::SwarmGrant { playback_id: pid.clone(), ..forged };
    assert_eq!(tracker_status(&format!("{tracker_url}?token={}", tessera_tokens::p2p::mint(P2P_KEY.as_bytes(), &forged))).await, 403, "tenant b cannot claim a's playback id");

    // Rotation: the old epoch is refused and its sockets closed; the new config is another swarm.
    let (s, _, v) = env.call(Some(&a), Method::POST, &format!("/v1/playback-ids/{pid}/p2p/rotate"), None, None).await;
    assert_eq!((s, v["epoch"].as_i64()), (StatusCode::OK, Some(2)), "{v}");
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(tracker_status(&token_url).await, 403, "an expired epoch");
    let closed = tracker_frame(&mut ws_a).await;
    assert_eq!(closed["failure reason"], "epoch revoked", "{closed}");
    let cfg2 = config().await;
    assert_eq!(cfg2["epoch"], 2);
    assert_ne!(cfg2["swarm_id"], cfg["swarm_id"]);
    assert_eq!(tracker_status(cfg2["trackers"][0].as_str().unwrap()).await, 101);

    // The flag off again: no config, no tracker.
    let mut c = env.t.owner.acquire().await.unwrap();
    tessera_db::features::set(&mut c, a.id, Feature::P2p, false).await.unwrap();
    drop(c);
    assert_eq!(config().await["enabled"], false);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(tracker_status(cfg2["trackers"][0].as_str().unwrap()).await, 403);

    // Beacons carry the byte split; analytics report the P2P share.
    let beacon = json!({"session_id": "p2p-session-0001", "event": "heartbeat", "cdn": "edge", "p2p_bytes": 6_000, "cdn_bytes": 2_000, "p2p_rejected": 1});
    let r = reqwest::Client::new().post(format!("{base}/{pid}/beacon")).body(beacon.to_string()).send().await.unwrap();
    assert_eq!(r.status(), 204);
    let (s, _, v) = env.call(Some(&a), Method::GET, "/v1/analytics/delivery", None, None).await;
    assert_eq!(s, StatusCode::OK, "{v}");
    assert_eq!(v["totals"], json!({"sessions": 1, "p2p_bytes": 6000, "http_bytes": 2000, "p2p_share": 0.75, "p2p_rejected": 1}), "{v}");
    assert_eq!(v["by_cdn"][0]["cdn"], "edge");
    drop((ws_a, ws_b));
    env.t.cleanup().await;
}

/// The coturn deploy config uses the REST-API secret the edge mints credentials with, and never relays inward.
#[test]
fn turn_deploy_config_matches_the_edge() {
    let conf = std::fs::read_to_string(std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../deploy/turn/turnserver.conf")).unwrap();
    let lines: Vec<&str> = conf.lines().map(str::trim).filter(|l| !l.starts_with('#') && !l.is_empty()).collect();
    for want in ["use-auth-secret", "static-auth-secret=__TESSERA_TURN_SECRET__", "no-tcp-relay", "fingerprint", "no-cli"] {
        assert!(lines.contains(&want), "{want}");
    }
    assert!(!lines.iter().any(|l| l.starts_with("user=") || *l == "lt-cred-mech" || *l == "no-auth"), "no static users");
    for range in ["10.0.0.0-10.255.255.255", "172.16.0.0-172.31.255.255", "192.168.0.0-192.168.255.255", "127.0.0.0-127.255.255.255", "169.254.0.0-169.254.255.255"] {
        assert!(lines.contains(&format!("denied-peer-ip={range}").as_str()), "{range}");
    }
}

// ---- Phase 4: customer-VPC workers ----

/// A stand-in for an S3 bucket in the customer's account: objects on disk, every request must carry its access key.
struct VpcBucket {
    dir: std::path::PathBuf,
    key_id: String,
    markers: std::sync::Mutex<std::collections::BTreeSet<String>>,
    write_lock: std::sync::Mutex<()>,
    signed: std::sync::atomic::AtomicU64,
    refused: std::sync::atomic::AtomicU64,
    bytes: std::sync::atomic::AtomicU64,
}

fn vpc_decode(s: &str) -> String {
    url::form_urlencoded::parse(format!("k={}", s.replace('+', "%2B")).as_bytes()).next().map(|(_, v)| v.into_owned()).unwrap_or_default()
}

fn vpc_etag(b: &[u8]) -> String {
    format!("\"{}\"", &tessera_packager::sha256_hex(b)[..32])
}

fn vpc_http_date(t: std::time::SystemTime) -> String {
    let t = time::OffsetDateTime::from(t);
    let f = time::macros::format_description!("[weekday repr:short], [day] [month repr:short] [year] [hour]:[minute]:[second] GMT");
    t.format(&f).unwrap()
}

fn vpc_xml_escape(s: &str) -> String {
    s.replace('&', "&amp;").replace('<', "&lt;").replace('>', "&gt;")
}

async fn vpc_bucket_handler(
    axum::extract::State(b): axum::extract::State<Arc<VpcBucket>>,
    method: Method,
    uri: axum::http::Uri,
    headers: axum::http::HeaderMap,
    body: bytes::Bytes,
) -> axum::response::Response {
    use std::sync::atomic::Ordering::Relaxed;
    let err = |status: StatusCode, code: &str| (status, [("content-type", "application/xml")], format!("<Error><Code>{code}</Code></Error>")).into_response();
    let auth = headers.get("authorization").and_then(|v| v.to_str().ok()).unwrap_or("");
    let presigned = uri.query().is_some_and(|q| q.contains(&format!("X-Amz-Credential={}%2F", b.key_id)));
    if !auth.contains(&format!("Credential={}/", b.key_id)) && !presigned {
        b.refused.fetch_add(1, Relaxed);
        return err(StatusCode::FORBIDDEN, "AccessDenied");
    }
    b.signed.fetch_add(1, Relaxed);
    let path = uri.path().trim_start_matches('/');
    let (_bucket, raw_key) = path.split_once('/').unwrap_or((path, ""));
    let key = vpc_decode(raw_key);
    let q: HashMap<String, String> = url::form_urlencoded::parse(uri.query().unwrap_or("").as_bytes()).into_owned().collect();
    let file = b.dir.join(&key);
    if key.is_empty() && method == Method::GET {
        let prefix = q.get("prefix").cloned().unwrap_or_default();
        let delim = q.get("delimiter").cloned().unwrap_or_default();
        let mut keys: std::collections::BTreeSet<String> = walk(&b.dir).into_iter().filter(|k| !k.contains(".tmp-")).collect();
        keys.extend(b.markers.lock().unwrap().iter().cloned());
        let (mut contents, mut prefixes, mut count) = (String::new(), std::collections::BTreeSet::new(), 0);
        for k in keys.iter().filter(|k| k.starts_with(&prefix)) {
            let rest = &k[prefix.len()..];
            if !delim.is_empty()
                && let Some(i) = rest.find(&delim)
                && i + delim.len() < rest.len()
            {
                prefixes.insert(format!("{prefix}{}", &rest[..i + delim.len()]));
                continue;
            }
            let data = if k.ends_with('/') { vec![] } else { std::fs::read(b.dir.join(k)).unwrap_or_default() };
            count += 1;
            contents.push_str(&format!(
                "<Contents><Key>{}</Key><LastModified>2026-12-22T00:00:00.000Z</LastModified><ETag>{}</ETag><Size>{}</Size><StorageClass>STANDARD</StorageClass></Contents>",
                vpc_xml_escape(k),
                vpc_etag(&data),
                data.len()
            ));
        }
        let cps: String = prefixes.iter().map(|p| format!("<CommonPrefixes><Prefix>{}</Prefix></CommonPrefixes>", vpc_xml_escape(p))).collect();
        let xml = format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Name>media</Name><Prefix>{}</Prefix><KeyCount>{}</KeyCount><MaxKeys>1000</MaxKeys><IsTruncated>false</IsTruncated>{contents}{cps}</ListBucketResult>",
            vpc_xml_escape(&prefix),
            count + prefixes.len()
        );
        return (StatusCode::OK, [("content-type", "application/xml")], xml).into_response();
    }
    if key.is_empty() && method == Method::POST && q.contains_key("delete") {
        let text = String::from_utf8_lossy(&body);
        let mut deleted = String::new();
        for part in text.split("<Key>").skip(1) {
            let k = part.split("</Key>").next().unwrap_or("").replace("&lt;", "<").replace("&gt;", ">").replace("&amp;", "&");
            let _ = std::fs::remove_file(b.dir.join(&k));
            b.markers.lock().unwrap().remove(&k);
            deleted.push_str(&format!("<Deleted><Key>{}</Key></Deleted>", vpc_xml_escape(&k)));
        }
        let xml = format!("<?xml version=\"1.0\" encoding=\"UTF-8\"?><DeleteResult>{deleted}</DeleteResult>");
        return (StatusCode::OK, [("content-type", "application/xml")], xml).into_response();
    }
    let marker = key.ends_with('/');
    match method {
        Method::HEAD | Method::GET => {
            let data = if marker {
                if !b.markers.lock().unwrap().contains(&key) {
                    return if method == Method::HEAD { StatusCode::NOT_FOUND.into_response() } else { err(StatusCode::NOT_FOUND, "NoSuchKey") };
                }
                vec![]
            } else {
                match std::fs::read(&file) {
                    Ok(d) => d,
                    Err(_) if method == Method::HEAD => return StatusCode::NOT_FOUND.into_response(),
                    Err(_) => return err(StatusCode::NOT_FOUND, "NoSuchKey"),
                }
            };
            let modified = std::fs::metadata(&file).and_then(|m| m.modified()).unwrap_or(std::time::SystemTime::now());
            let (etag, len) = (vpc_etag(&data), data.len());
            let range = headers.get("range").and_then(|v| v.to_str().ok()).and_then(|r| r.strip_prefix("bytes=")).map(str::to_string);
            let (status, slice, content_range) = match range.as_deref().and_then(|r| r.split_once('-')) {
                Some((a, z)) if len > 0 => {
                    let start: usize = a.parse().unwrap_or(0);
                    let end: usize = z.parse().map(|e: usize| e.min(len - 1)).unwrap_or(len - 1);
                    if start >= len {
                        return err(StatusCode::RANGE_NOT_SATISFIABLE, "InvalidRange");
                    }
                    (StatusCode::PARTIAL_CONTENT, data[start..=end].to_vec(), Some(format!("bytes {start}-{end}/{len}")))
                }
                _ => (StatusCode::OK, data, None),
            };
            let mut resp = axum::response::Response::builder()
                .status(status)
                .header("etag", &etag)
                .header("last-modified", vpc_http_date(modified))
                .header("content-type", "application/octet-stream")
                .header("accept-ranges", "bytes")
                .header("content-length", slice.len());
            if let Some(cr) = content_range {
                resp = resp.header("content-range", cr);
            }
            if method == Method::HEAD {
                return resp.body(Body::empty()).unwrap();
            }
            b.bytes.fetch_add(slice.len() as u64, Relaxed);
            resp.body(Body::from(slice)).unwrap()
        }
        Method::PUT => {
            if q.contains_key("partNumber") || headers.contains_key("x-amz-copy-source") {
                return err(StatusCode::NOT_IMPLEMENTED, "NotImplemented");
            }
            let _g = b.write_lock.lock().unwrap();
            let current = if marker { b.markers.lock().unwrap().contains(&key).then(Vec::new) } else { std::fs::read(&file).ok() };
            if headers.get("if-none-match").is_some_and(|v| v == "*") && current.is_some() {
                return err(StatusCode::PRECONDITION_FAILED, "PreconditionFailed");
            }
            if let Some(m) = headers.get("if-match").and_then(|v| v.to_str().ok())
                && current.as_ref().map(|c| vpc_etag(c)).as_deref() != Some(m)
            {
                return err(StatusCode::PRECONDITION_FAILED, "PreconditionFailed");
            }
            if marker {
                b.markers.lock().unwrap().insert(key);
            } else {
                std::fs::create_dir_all(file.parent().unwrap()).unwrap();
                let tmp = file.with_extension(format!("tmp-{}", tessera_core::ids::random_hex(4)));
                std::fs::write(&tmp, &body).unwrap();
                std::fs::rename(&tmp, &file).unwrap();
                b.bytes.fetch_add(body.len() as u64, Relaxed);
            }
            (StatusCode::OK, [("etag", vpc_etag(&body))]).into_response()
        }
        Method::DELETE => {
            let _ = std::fs::remove_file(&file);
            b.markers.lock().unwrap().remove(&key);
            StatusCode::NO_CONTENT.into_response()
        }
        _ => err(StatusCode::NOT_IMPLEMENTED, "NotImplemented"),
    }
}

async fn vpc_bucket(dir: &std::path::Path, key_id: &str) -> (String, Arc<VpcBucket>) {
    std::fs::create_dir_all(dir).unwrap();
    let b = Arc::new(VpcBucket {
        dir: dir.to_path_buf(),
        key_id: key_id.into(),
        markers: Default::default(),
        write_lock: Default::default(),
        signed: Default::default(),
        refused: Default::default(),
        bytes: Default::default(),
    });
    let app = axum::Router::new().fallback(vpc_bucket_handler).layer(axum::extract::DefaultBodyLimit::disable()).with_state(b.clone());
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", l.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    (base, b)
}

/// Tessera's side of a VPC deployment: the gateway (mTLS) and a pool with its first certificate.
struct VpcControl {
    gateway: String,
    gateway_tap: Arc<tessera_vpc::Tap>,
    ca_pem: String,
    pool: tessera_api::vpc::PoolCert,
    keys: KeyWrapper,
}

async fn vpc_control(env: &Env, tenant: uuid::Uuid) -> VpcControl {
    use tessera_core::features::Feature;
    let keys = KeyWrapper::Local(MasterKey::from_base64(&env.keys_b64).unwrap());
    let mut c = env.t.owner.acquire().await.unwrap();
    tessera_db::features::set(&mut c, tenant, Feature::VpcWorkers, true).await.unwrap();
    drop(c);
    let (ca_pem, server) = tessera_api::vpc::issue_gateway_cert(&env.t.owner, &keys, vec!["localhost".into()]).await.unwrap();
    let pool = tessera_api::vpc::create_pool(&env.t.owner, &keys, tenant, "test-account", None, time::Duration::days(90)).await.unwrap();
    let tls = tessera_vpc::tls::server_config(&server.cert_pem, &server.key_pem, &ca_pem).unwrap();
    let gateway_tap = Arc::new(tessera_vpc::Tap::default());
    let gw = tessera_vpc::Gateway::new(env.t.db.clone()).with_tap(gateway_tap.clone()).recheck_every(Duration::from_millis(300));
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let gateway = format!("127.0.0.1:{}", l.local_addr().unwrap().port());
    tokio::spawn(gw.serve(l, tls));
    VpcControl { gateway, gateway_tap, ca_pem, pool, keys }
}

fn vpc_client(ctl: &VpcControl, cert: &tessera_vpc::pki::Issued, name: &str) -> tessera_vpc::client::ClientConfig {
    tessera_vpc::client::ClientConfig {
        gateway: ctl.gateway.clone(),
        server_name: "localhost".into(),
        ca_pem: ctl.ca_pem.clone(),
        cert_pem: cert.cert_pem.clone(),
        key_pem: tessera_core::SecretString::new(cert.key_pem.as_str()),
        worker_name: name.into(),
        slots: 2,
        connections: vec![],
    }
}

/// A TCP listener standing in for "any database": counts connection attempts (a VPC worker must make none).
async fn vpc_db_trap() -> (String, Arc<std::sync::atomic::AtomicU64>) {
    let n = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("postgres://nobody@127.0.0.1:{}/none", l.local_addr().unwrap().port());
    let counted = n.clone();
    tokio::spawn(async move {
        while let Ok((s, _)) = l.accept().await {
            counted.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            drop(s);
        }
    });
    (url, n)
}

/// The worker in the customer's account: no D0, no master key, its own credentials and scratch.
fn vpc_worker(
    cfg: tessera_vpc::client::ClientConfig,
    creds: Arc<tessera_workflow::vpc::LocalCredentials>,
    db_url: &str,
    scratch: &std::path::Path,
) -> (Arc<tessera_vpc::Tap>, tokio::sync::watch::Sender<bool>) {
    let mut media = test_media();
    media.scratch_dir = scratch.to_path_buf();
    let deps = Arc::new(Deps {
        db: tessera_workflow::vpc::detached_db(db_url).unwrap(),
        creds: tessera_workflow::CredentialSource::Customer(creds.clone()),
        probe: ProbeCommand::default(),
        proxy: ProxyConfig::default(),
        worker_id: cfg.worker_name.clone(),
        media,
        region: None,
    });
    let tap = Arc::new(tessera_vpc::Tap::capturing());
    let (stop, rx) = tokio::sync::watch::channel(false);
    tokio::spawn(tessera_workflow::vpc::run_worker(cfg, deps, creds, tap.clone(), rx));
    (tap, stop)
}

async fn vpc_wait(what: &str, secs: u64, mut ok: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(secs);
    while !ok() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// 32-byte windows of media files that could not occur by chance in metadata (not printable text, not constant).
fn vpc_media_windows(files: &[Vec<u8>]) -> std::collections::HashSet<[u8; 32]> {
    let mut set = std::collections::HashSet::new();
    for f in files {
        for w in f.as_chunks::<32>().0 {
            let distinct: std::collections::BTreeSet<u8> = w.iter().copied().collect();
            if distinct.len() >= 12 && !w.iter().all(|b| b.is_ascii_graphic() || *b == b' ') {
                set.insert(*w);
            }
        }
    }
    set
}

fn vpc_usage(u: &Value, k: &str) -> f64 {
    u["usage"].as_array().unwrap().iter().find(|l| l["kind"] == k).map(|l| l["quantity"].as_f64().unwrap()).unwrap_or(0.0)
}

#[tokio::test]
async fn vpc_tenant_processes_assets_with_no_media_or_credentials_leaving_its_account() {
    use std::sync::atomic::Ordering::Relaxed;
    let Some(env) = Env::new(true).await else { return };
    let (vt, other) = (env.tenant("vpc").await, env.tenant("plain").await);
    // The customer's account: a bucket with its own key, a worker, its scratch.
    let account = tempfile::tempdir().unwrap();
    let bucket_dir = account.path().join("bucket");
    if !make_av_clip(&bucket_dir.join("in/talk.mp4"), "1280x720", 10).await {
        eprintln!("SKIPPED: ffmpeg not available");
        return;
    }
    let (ak, sk) = ("custkey-only-in-account-0001", "customer-secret-never-leaves-0001");
    let (endpoint, bucket) = vpc_bucket(&bucket_dir, ak).await;
    let ctl = vpc_control(&env, vt.id).await;

    // A customer-held connection: no credentials sent, none stored.
    let body = json!({"name": "acct", "provider": "s3_compatible", "bucket": "media", "endpoint": endpoint, "region": "us-east-1", "credentials_location": "customer"});
    let (s, _, v) = env.call(Some(&vt), Method::POST, "/v1/connections", Some(body), None).await;
    assert_eq!(s, StatusCode::CREATED, "{v}");
    assert_eq!(v["credentials_location"], "customer");
    assert_eq!(v["vpc_pool_id"], json!(ctl.pool.pool.id));
    let conn: uuid::Uuid = v["id"].as_str().unwrap().parse().unwrap();
    let creds = Arc::new(tessera_workflow::vpc::LocalCredentials::new(None, false));
    creds.insert(conn, json!({"access_key_id": ak, "secret_access_key": sk}).to_string().as_bytes());
    let (db_url, db_attempts) = vpc_db_trap().await;
    let (tap, _stop) = vpc_worker(vpc_client(&ctl, &ctl.pool.cert, "customer-worker-1"), creds, &db_url, &account.path().join("scratch"));

    // Verified by the worker, in the account.
    let v = env.settled(&vt, &conn.to_string()).await;
    assert_eq!(v["state"], "active", "{v:#}");
    assert_eq!(v["conformance"]["passed"], true);
    assert!(!v.to_string().contains(sk) && !v.to_string().contains(ak));

    // A non-VPC tenant on the same control plane keeps working, in process.
    let plain_dir = tempfile::tempdir().unwrap();
    assert!(make_av_clip(&plain_dir.path().join("in/b.mp4"), "640x360", 4).await);
    let plain_conn = env.active_fs_connection(&other, plain_dir.path()).await;
    let (s, _, pa) = env.call(Some(&other), Method::POST, "/v1/assets", Some(json!({"connection_id": plain_conn, "path": "in/b.mp4"})), None).await;
    assert_eq!(s, StatusCode::CREATED, "{pa}");

    let (s, _, a) = env.call(Some(&vt), Method::POST, "/v1/assets", Some(json!({"connection_id": conn, "path": "in/talk.mp4", "storage_policy": "lazy"})), None).await;
    assert_eq!((s, a["errors"][0]["field"].as_str()), (StatusCode::UNPROCESSABLE_ENTITY, Some("storage_policy")), "{a}");
    let (s, _, a) = env.call(Some(&vt), Method::POST, "/v1/assets", Some(json!({"connection_id": conn, "path": "in/talk.mp4"})), None).await;
    assert_eq!(s, StatusCode::CREATED, "{a}");
    let id = a["id"].as_str().unwrap().to_string();
    let v = env.until_state(&vt, &id, &["committed"], 600).await;
    assert_eq!(v["state"], "committed", "{v:#}");
    let rev = &v["revisions"][0];
    assert_eq!(rev["rungs_materialized"], json!(["240p", "360p", "480p", "720p"]));
    let kinds: Vec<&str> = rev["jobs"].as_array().unwrap().iter().map(|j| j["kind"].as_str().unwrap()).collect();
    for k in ["probe", "fast_start", "encode_chunk", "package"] {
        assert!(kinds.contains(&k), "{kinds:?}");
    }
    let pv = env.until_state(&other, pa["id"].as_str().unwrap(), &["committed"], 300).await;
    assert_eq!(pv["state"], "committed", "the non-VPC tenant: {pv:#}");
    assert!(plain_dir.path().join("tessera").join(pv["id"].as_str().unwrap()).exists());

    // Committed and playable from the customer's storage alone.
    let folder = bucket_dir.join("tessera").join(&id).join(rev["id"].as_str().unwrap());
    let record = tessera_connector::commit::unseal(&std::fs::read(folder.join("tessera.json")).unwrap()).unwrap();
    assert_eq!((record["generation"].as_u64(), record["state"].as_str()), (Some(2), Some("committed")));
    let index: tessera_packager::manifest::Index = serde_json::from_slice(&std::fs::read(folder.join("index.json")).unwrap()).unwrap();
    let mut media_files = vec![std::fs::read(bucket_dir.join("in/talk.mp4")).unwrap()];
    for r in &index.renditions {
        media_files.push(std::fs::read(folder.join(&r.init.path)).unwrap());
        for seg in &r.segments {
            let b = std::fs::read(folder.join(&seg.path)).unwrap();
            assert_eq!(tessera_packager::sha256_hex(&b), seg.sha256, "{}", seg.path);
            media_files.push(b);
        }
    }
    for t in walk(&folder).iter().filter(|p| p.ends_with(".jpg")) {
        media_files.push(std::fs::read(folder.join(t)).unwrap());
    }
    let playlist = folder.join("hls/720p/media.m3u8");
    let frames = tokio::task::spawn_blocking(move || ffprobe_frames(playlist.to_str().unwrap())).await.unwrap();
    assert_eq!(frames, 250, "10 s at 25 fps, decoded from the customer's bucket");

    // What crossed the account boundary: only the job channel, and no media in it.
    let media_bytes: u64 = media_files.iter().map(|f| f.len() as u64).sum();
    let (wire, messages) = (tap.wire_bytes(), tap.message_bytes());
    let windows = vpc_media_windows(&media_files);
    let captured = tap.captured();
    let hits = captured.iter().flat_map(|m| m.windows(32)).filter(|w| windows.contains(*w)).count();
    eprintln!(
        "VPC boundary: channel wire {wire} B (read {} / written {}), messages {messages} B by kind {:?}; media in the account {media_bytes} B in {} files ({} windows checked); in-account storage traffic {} B; media windows on the channel: {hits}; database connections from the worker: {}",
        tap.wire_read.load(Relaxed),
        tap.wire_written.load(Relaxed),
        tap.by_kind(),
        media_files.len(),
        windows.len(),
        bucket.bytes.load(Relaxed),
        db_attempts.load(Relaxed)
    );
    assert_eq!(hits, 0, "no source, init or segment bytes on the channel");
    assert!(windows.len() > 10_000, "the check covers the media");
    assert!(wire < media_bytes / 20, "the channel carries metadata only: {wire} B vs {media_bytes} B of media");
    let all: Vec<u8> = captured.concat();
    for secret in [ak, sk] {
        assert!(!all.windows(secret.len()).any(|w| w == secret.as_bytes()), "credential on the channel");
    }
    assert_eq!(db_attempts.load(Relaxed), 0, "the worker never contacts a database");
    assert_eq!(bucket.refused.load(Relaxed), 0, "nothing without the customer's key touched the bucket (Tessera holds none)");
    assert!(bucket.signed.load(Relaxed) > 0);
    let jobs = tap.by_kind().get("in.job").map(|(n, _)| *n).unwrap_or(0);
    assert_eq!(jobs, 4, "verify, probe, fast-start and ladder came to the worker; the other tenant's did not");

    // Tessera's database holds no credential material for the connection, and cannot open it.
    let row = {
        let mut tx = env.t.db.tenant_tx(vt.id).await.unwrap();
        let r = tessera_db::connections::get(&mut tx, vt.id, conn).await.unwrap().unwrap();
        tx.commit().await.unwrap();
        r
    };
    assert!(row.credentials.is_none() && row.customer_held());
    let tables: Vec<String> = tessera_db::sqlx::query_scalar("SELECT tablename::text FROM pg_tables WHERE schemaname = 'public'").fetch_all(&env.t.owner).await.unwrap();
    for table in tables {
        let q = format!("SELECT coalesce(string_agg(row_to_json(t)::text, ''), '') FROM \"{table}\" t");
        let dump: String = tessera_db::sqlx::query_scalar(tessera_db::sqlx::AssertSqlSafe(q)).fetch_one(&env.t.owner).await.unwrap();
        assert!(!dump.contains(ak) && !dump.contains(sk), "credential material in {table}");
    }
    let mut tx = env.t.db.tenant_tx(vt.id).await.unwrap();
    let dek = env.state.tenant_dek(&mut tx, vt.id).await.unwrap();
    let Err(p) = tessera_api::verify::open_row(&row, &dek, false) else { panic!("the API opened a customer-held connection") };
    assert_eq!(p.code, "connection.customer_held");
    let vault = tessera_workflow::CredentialSource::Vault(ctl.keys.clone());
    assert!(vault.open(&mut tx, uuid::Uuid::nil(), &row).await.is_err());
    tx.commit().await.unwrap();

    // Usage came back for metering.
    let (_, _, u) = env.call(Some(&vt), Method::GET, "/v1/usage", None, None).await;
    assert_eq!(vpc_usage(&u, "vpc.jobs"), 4.0, "{u}");
    assert!(vpc_usage(&u, "vpc.worker_seconds") > 0.0 && vpc_usage(&u, "vpc.bytes_written") > 0.0, "{u}");
    assert!(vpc_usage(&u, "encode.source_minutes") > 0.0, "{u}");
    let (_, _, pools) = env.call(Some(&vt), Method::GET, "/v1/vpc/pools", None, None).await;
    assert_eq!(pools["data"][0]["connected_workers"], 1, "{pools}");
    assert!(ctl.gateway_tap.welcomes.load(Relaxed) >= 1);
    env.t.cleanup().await;
}

/// Echoes jobs back, so the channel can be tested without media.
struct VpcEcho;

impl tessera_vpc::client::JobHandler for VpcEcho {
    fn run(&self, job: tessera_vpc::proto::Job) -> futures::future::BoxFuture<'static, tessera_vpc::client::JobReport> {
        Box::pin(async move {
            let usage = tessera_vpc::client::UsageReport { worker_seconds: 1.5, source_bytes_read: 10, bytes_written: 20 };
            tessera_vpc::client::JobReport { result: Ok(job.job_id.into_bytes()), usage }
        })
    }
}

fn vpc_echo(cfg: tessera_vpc::client::ClientConfig) -> (Arc<tessera_vpc::Tap>, tokio::sync::watch::Sender<bool>) {
    let tap = Arc::new(tessera_vpc::Tap::default());
    let (stop, rx) = tokio::sync::watch::channel(false);
    tokio::spawn(tessera_vpc::client::run(cfg, Arc::new(VpcEcho), tap.clone(), rx));
    (tap, stop)
}

async fn vpc_echo_job(pool: uuid::Uuid) -> Result<tessera_vpc::Outcome, tessera_vpc::DispatchError> {
    let job = tessera_vpc::proto::Job { job_id: uuid::Uuid::now_v7().to_string(), kind: "probe".into(), ..Default::default() };
    tessera_vpc::gateway::dispatch(pool, job, Default::default(), Duration::from_secs(5), Duration::from_secs(10)).await
}

async fn vpc_session(ctl: &VpcControl, cert: &tessera_vpc::pki::Issued) -> anyhow::Result<()> {
    tessera_vpc::client::session(&vpc_client(ctl, cert, "probe-session"), Arc::new(VpcEcho), Arc::new(tessera_vpc::Tap::default())).await
}

#[tokio::test]
async fn vpc_mtls_refuses_wrong_and_revoked_certificates_and_reconnects() {
    use std::sync::atomic::Ordering::Relaxed;
    let Some(env) = Env::new(true).await else { return };
    let t = env.tenant("vpc").await;
    let ctl = vpc_control(&env, t.id).await;
    let pool = ctl.pool.pool.id;

    // A certificate from another CA fails the handshake; one from Tessera's CA that D0 never issued is refused.
    let foreign = tessera_vpc::pki::Ca::generate().unwrap().issue_client(pool, time::Duration::days(1)).unwrap();
    assert!(vpc_session(&ctl, &foreign).await.is_err(), "foreign CA");
    let ca = tessera_api::vpc::load_or_create_ca(&env.t.owner, &ctl.keys).await.unwrap();
    let unknown = ca.issue_client(pool, time::Duration::days(1)).unwrap();
    let e = vpc_session(&ctl, &unknown).await.unwrap_err().to_string();
    assert!(e.contains("vpc.cert_unknown"), "{e}");
    assert_eq!(ctl.gateway_tap.welcomes.load(Relaxed), 0);
    assert!(matches!(vpc_echo_job(pool).await, Err(tessera_vpc::DispatchError::NoWorker(_))));

    // The pool's certificate connects; jobs round-trip and report usage.
    let (tap, _stop) = vpc_echo(vpc_client(&ctl, &ctl.pool.cert, "w1"));
    vpc_wait("the first session", 10, || tap.welcomes.load(Relaxed) == 1).await;
    assert!(matches!(vpc_echo_job(pool).await, Ok(tessera_vpc::Outcome::Ok(_))));

    // A network cut: the session drops, the worker reconnects on its own, jobs flow again.
    tap.cut.store(true, Relaxed);
    vpc_wait("the gateway to notice", 60, || tessera_vpc::gateway::connected(pool) == 0).await;
    tap.cut.store(false, Relaxed);
    vpc_wait("the reconnect", 15, || tap.welcomes.load(Relaxed) == 2 && tessera_vpc::gateway::connected(pool) == 1).await;
    assert!(matches!(vpc_echo_job(pool).await, Ok(tessera_vpc::Outcome::Ok(_))));

    // Rotation: a second certificate works alongside; revoking the others closes the old stream.
    let rotated = tessera_api::vpc::rotate_cert(&env.t.owner, &ctl.keys, pool, false, time::Duration::days(90)).await.unwrap();
    let (tap2, _stop2) = vpc_echo(vpc_client(&ctl, &rotated.cert, "w2"));
    vpc_wait("the rotated certificate", 10, || tap2.welcomes.load(Relaxed) == 1 && tessera_vpc::gateway::connected(pool) == 2).await;
    let mut c = env.t.owner.acquire().await.unwrap();
    tessera_db::vpc::revoke_certs_except(&mut c, pool, rotated.cert.serial).await.unwrap();
    drop(c);
    vpc_wait("the old certificate's stream to close", 10, || tessera_vpc::gateway::connected(pool) == 1).await;
    let e = vpc_session(&ctl, &ctl.pool.cert).await.unwrap_err().to_string();
    assert!(e.contains("vpc.cert_revoked"), "{e}");

    // A revoked pool: every stream closes and nothing reconnects.
    let mut c = env.t.owner.acquire().await.unwrap();
    assert!(tessera_db::vpc::revoke_pool(&mut c, pool).await.unwrap());
    drop(c);
    vpc_wait("the pool's streams to close", 10, || tessera_vpc::gateway::connected(pool) == 0).await;
    let e = vpc_session(&ctl, &rotated.cert).await.unwrap_err().to_string();
    assert!(e.contains("vpc.pool_revoked"), "{e}");
    tokio::time::sleep(Duration::from_millis(800)).await;
    assert_eq!(tessera_vpc::gateway::connected(pool), 0, "the revoked workers' retries are refused");

    // Each finished job was metered once, against the pool's tenant.
    let (_, _, u) = env.call(Some(&t), Method::GET, "/v1/usage", None, None).await;
    let got = (vpc_usage(&u, "vpc.jobs"), vpc_usage(&u, "vpc.worker_seconds"), vpc_usage(&u, "vpc.bytes_written"));
    assert_eq!(got, (2.0, 3.0, 40.0), "{u}");
    env.t.cleanup().await;
}

#[tokio::test]
async fn vpc_connections_are_gated_and_never_take_credentials() {
    let Some(env) = Env::new(true).await else { return };
    let t = env.tenant("vpc").await;
    let body = |extra: Value| {
        let mut b = json!({"name": "acct", "provider": "s3_compatible", "bucket": "media", "endpoint": "http://127.0.0.1:9", "credentials_location": "customer"});
        b.as_object_mut().unwrap().extend(extra.as_object().unwrap().clone());
        b
    };
    // Off by default: the flag gates connections, pools and pool creation.
    let (s, _, v) = env.call(Some(&t), Method::POST, "/v1/connections", Some(body(json!({}))), None).await;
    assert_eq!((s, v["code"].as_str()), (StatusCode::FORBIDDEN, Some("feature.not_enabled")), "{v}");
    let (s, _, _) = env.call(Some(&t), Method::GET, "/v1/vpc/pools", None, None).await;
    assert_eq!(s, StatusCode::FORBIDDEN);
    let keys = KeyWrapper::Local(MasterKey::from_base64(&env.keys_b64).unwrap());
    assert!(tessera_api::vpc::create_pool(&env.t.owner, &keys, t.id, "p", None, time::Duration::days(1)).await.is_err());
    let mut c = env.t.owner.acquire().await.unwrap();
    tessera_db::features::set(&mut c, t.id, tessera_core::features::Feature::VpcWorkers, true).await.unwrap();
    drop(c);
    let (s, _, v) = env.call(Some(&t), Method::POST, "/v1/connections", Some(body(json!({}))), None).await;
    assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY, "no pool yet: {v}");
    assert_eq!(v["errors"][0]["field"], "vpc_pool_id");
    let pool = tessera_api::vpc::create_pool(&env.t.owner, &keys, t.id, "acct", None, time::Duration::days(1)).await.unwrap();

    for (extra, field) in [
        (json!({"credentials": {"access_key_id": "AKIA1", "secret_access_key": "S1"}}), "credentials"),
        (json!({"credentials_location": "elsewhere"}), "credentials_location"),
    ] {
        let (s, _, v) = env.call(Some(&t), Method::POST, "/v1/connections", Some(body(extra)), None).await;
        assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY, "{v}");
        assert!(v["errors"].as_array().unwrap().iter().any(|e| e["field"] == field), "{v}");
    }
    let agent = json!({"name": "d", "provider": "agent", "credentials_location": "customer"});
    let (s, _, v) = env.call(Some(&t), Method::POST, "/v1/connections", Some(agent), None).await;
    assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY, "{v}");
    let dir = tempfile::tempdir().unwrap();
    let fs = json!({"name": "f", "provider": "fs", "path": dir.path(), "vpc_pool_id": pool.pool.id});
    let (s, _, v) = env.call(Some(&t), Method::POST, "/v1/connections", Some(fs), None).await;
    assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY, "{v}");

    // Accepted without credentials; with no worker connected, verification says so instead of trying itself.
    let (s, _, v) = env.call(Some(&t), Method::POST, "/v1/connections", Some(body(json!({}))), None).await;
    assert_eq!(s, StatusCode::CREATED, "{v}");
    let id: uuid::Uuid = v["id"].as_str().unwrap().parse().unwrap();
    let creds: Option<Vec<u8>> = tessera_db::sqlx::query_scalar("SELECT credentials FROM connections WHERE id = $1").bind(id).fetch_one(&env.t.owner).await.unwrap();
    assert!(creds.is_none());
    let bad = tessera_db::sqlx::query("UPDATE connections SET credentials = '\\x00'::bytea WHERE id = $1").bind(id).execute(&env.t.owner).await;
    assert!(bad.is_err(), "D0 refuses credentials for a customer-held connection");
    let v = env.settled(&t, &id.to_string()).await;
    assert_eq!((v["state"].as_str(), v["last_error"]["code"].as_str()), (Some("failed"), Some("vpc.no_worker")), "{v:#}");
    let (s, _, v) = env.call(Some(&t), Method::GET, "/v1/vpc/pools", None, None).await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!((v["data"][0]["name"].as_str(), v["data"][0]["state"].as_str()), (Some("acct"), Some("active")), "{v}");
    assert_eq!(v["data"][0]["certificates"][0]["fingerprint_sha256"], hex::encode(pool.cert.fingerprint));
    env.t.cleanup().await;
}

// ---- Phase 4: semantic clips ----

async fn clips_on(env: &Env, t: &Tenant, on: bool) {
    let mut c = env.t.owner.acquire().await.unwrap();
    tessera_db::features::set(&mut c, t.id, tessera_core::features::Feature::SemanticClips, on).await.unwrap();
    drop(c);
    env.state.forget_tenant(t.id);
}

/// Every file under `dir` with its size and modification time.
fn listing(dir: &std::path::Path) -> Vec<(String, u64, std::time::SystemTime)> {
    let mut v: Vec<_> = walk(dir)
        .into_iter()
        .map(|p| {
            let m = std::fs::metadata(dir.join(&p)).unwrap();
            (p, m.len(), m.modified().unwrap())
        })
        .collect();
    v.sort();
    v
}

async fn new_clip(env: &Env, t: &Tenant, asset: &str, body: Value) -> (StatusCode, Value) {
    let (s, _, v) = env.call(Some(t), Method::POST, &format!("/v1/assets/{asset}/clips"), Some(body), None).await;
    (s, v)
}

fn approx(v: &Value, want: f64) -> bool {
    v.as_f64().is_some_and(|x| (x - want).abs() < 0.01)
}

/// A media-object URL of a playlist line, with the Range header a BYTERANGE tag asks for.
fn segment_requests(media: &str) -> Vec<(String, Option<String>)> {
    let mut out = vec![];
    let mut range = None;
    for l in media.lines() {
        if let Some(r) = l.strip_prefix("#EXT-X-BYTERANGE:") {
            let (len, off) = r.split_once('@').unwrap();
            let (len, off): (u64, u64) = (len.parse().unwrap(), off.parse().unwrap());
            range = Some(format!("bytes={off}-{}", off + len - 1));
        } else if !l.starts_with('#') && !l.is_empty() {
            out.push((l.to_string(), range.take()));
        }
    }
    out
}

/// Week 46-50 acceptance: clips by time and from a search hit play through the edge (signed and public, HLS and
/// DASH) with frame counts of the snapped range, and nothing is written to the customer's storage; scope, feature
/// flag, tenant isolation and parent deletion.
#[tokio::test]
async fn clips_play_through_the_edge_with_no_new_media() {
    let Some(env) = ai_env().await else { return };
    let (a, b, c) = (env.tenant("a").await, env.tenant("b").await, env.tenant("c").await);
    ai_on(&env, &a).await;
    clips_on(&env, &a, true).await;
    clips_on(&env, &b, true).await;
    let dir = tempfile::tempdir().unwrap();
    if !ai_clip(dir.path(), "talk.mp4", 12, &["welcome to the show", "the volcano erupts and lava flows", "thanks for watching"]).await {
        eprintln!("SKIPPED: ffmpeg not available");
        return;
    }
    let conn = env.active_fs_connection(&a, dir.path()).await;
    let asset = ai_register(&env, &a, &conn, "in/talk.mp4", json!({})).await;
    let v = until_indexed(&env, &a, &asset).await;
    let rev = v["current_revision_id"].as_str().unwrap().to_string();
    let (_, _, parent) = env.call(Some(&a), Method::POST, "/v1/playback-ids", Some(json!({"asset_id": asset, "policy": "public"})), None).await;
    let parent_pid = parent["id"].as_str().unwrap().to_string();
    let (_, _, key) = env.call(Some(&a), Method::POST, "/v1/signing-keys", None, None).await;
    let (kid, private) = (key["id"].as_str().unwrap().to_string(), key["private_key"].as_str().unwrap().to_string());
    let sign = |sub: &str, aud: &str| {
        let exp = time::OffsetDateTime::now_utc().unix_timestamp() + 600;
        tessera_tokens::sign(&tessera_tokens::Claims { sub: sub.into(), aud: aud.into(), exp }, &kid, &private).unwrap()
    };
    let before = listing(dir.path());

    // Feature off: 403 on every clip route.
    for (m, p, body) in [
        (Method::POST, format!("/v1/assets/{asset}/clips"), Some(json!({"start_s": 0, "end_s": 4}))),
        (Method::GET, "/v1/clips".to_string(), None),
        (Method::GET, format!("/v1/clips/{}", uuid::Uuid::nil()), None),
        (Method::DELETE, format!("/v1/clips/{}", uuid::Uuid::nil()), None),
    ] {
        let (s, _, v) = env.call(Some(&c), m, &p, body, None).await;
        assert_eq!((s, v["code"].as_str()), (StatusCode::FORBIDDEN, Some("feature.not_enabled")), "{p}: {v}");
    }

    // By time, signed: 4.5-11 s snaps to 4-12 s (two segments).
    let (s, by_time) = new_clip(&env, &a, &asset, json!({"start_s": 4.5, "end_s": 11.0, "title": "  The eruption ", "policy": "signed"})).await;
    assert_eq!(s, StatusCode::CREATED, "{by_time:#}");
    assert!(approx(&by_time["start_s"], 4.0) && approx(&by_time["end_s"], 12.0) && approx(&by_time["duration_s"], 8.0), "{by_time:#}");
    assert_eq!((by_time["segments"].as_i64(), by_time["title"].as_str(), by_time["revision_id"].as_str()), (Some(2), Some("The eruption"), Some(rev.as_str())));
    assert!(approx(&by_time["requested"]["start_s"], 4.5) && approx(&by_time["timeline"]["parent_offset_s"], 4.0), "{by_time:#}");
    assert_eq!((by_time["source"]["kind"].as_str(), by_time["state"].as_str(), by_time["playback_ids"][0]["policy"].as_str()), (Some("range"), Some("ready"), Some("signed")));
    let time_pid = by_time["playback_id"].as_str().unwrap().to_string();
    assert_eq!(by_time["playback_ids"][0]["clip_id"], by_time["id"]);

    // From search: the query's hit (4-8 s), and a hit's `clip` object posted as is.
    let (s, by_query) = new_clip(&env, &a, &asset, json!({"query": "volcano lava", "padding_s": 0})).await;
    assert_eq!(s, StatusCode::CREATED, "{by_query:#}");
    assert!(approx(&by_query["start_s"], 4.0) && approx(&by_query["end_s"], 8.0), "{by_query:#}");
    assert_eq!((by_query["source"]["kind"].as_str(), by_query["source"]["segment"].as_u64()), (Some("search"), Some(2)), "{by_query:#}");
    assert!(by_query["source"]["snippet"].as_str().unwrap().contains("volcano"));
    let (_, hits) = ai_search(&env, &a, json!({"query": "thanks for watching"})).await;
    let (s, from_hit) = new_clip(&env, &a, &asset, hits["data"][0]["clip"].clone()).await;
    assert_eq!(s, StatusCode::CREATED, "{from_hit:#}");
    assert!(approx(&from_hit["start_s"], 8.0) && approx(&from_hit["end_s"], 12.0), "{from_hit:#}");
    let (s, padded) = new_clip(&env, &a, &asset, json!({"query": "volcano lava", "padding_s": 0.5})).await;
    assert!(s == StatusCode::CREATED && approx(&padded["start_s"], 0.0) && approx(&padded["end_s"], 12.0), "padding widens to the neighbours: {padded:#}");
    let query_pid = by_query["playback_id"].as_str().unwrap().to_string();

    // Validation.
    for (body, field) in [
        (json!({"start_s": 6, "end_s": 5}), "end_s"),
        (json!({"start_s": 99, "end_s": 100}), "start_s"),
        (json!({"start_s": 1, "end_s": 2, "query": "lava"}), "query"),
        (json!({"end_s": 2}), "start_s"),
        (json!({"start_s": 1, "end_s": 2, "padding_s": 61}), "padding_s"),
        (json!({"start_s": 1, "end_s": 2, "allowed_origins": ["nope"]}), "allowed_origins"),
    ] {
        let (s, v) = new_clip(&env, &a, &asset, body.clone()).await;
        assert_eq!((s, v["errors"][0]["field"].as_str()), (StatusCode::UNPROCESSABLE_ENTITY, Some(field)), "{body}: {v}");
    }
    let (s, v) = new_clip(&env, &a, &asset, json!({"query": "zzzqqq xylophone", "mode": "keyword"})).await;
    assert_eq!((s, v["code"].as_str()), (StatusCode::NOT_FOUND, Some("clip.no_match")), "{v}");

    // Play both through the edge: frames match the snapped duration (25 fps).
    let base = serve_edge(&env).await;
    let tok = sign(&time_pid, "v");
    assert_eq!(http_text(&format!("{base}/{time_pid}.m3u8")).await.0, 403, "signed clips need a viewer token");
    assert_eq!(http_text(&format!("{base}/{time_pid}.m3u8?token={}", sign(&parent_pid, "v"))).await.0, 403, "another id's token");
    let (st, master) = http_text(&format!("{base}/{time_pid}.m3u8?token={tok}")).await;
    assert_eq!(st, 200, "{master}");
    assert!(master.contains(&format!("/{time_pid}/hls/360p/media.m3u8?t=")), "{master}");
    let url = format!("{base}/{time_pid}.m3u8?token={tok}");
    assert_eq!(tokio::task::spawn_blocking(move || ffprobe_frames(&url)).await.unwrap(), 200, "8 s of the time clip");
    let url = format!("{base}/{query_pid}.m3u8");
    assert_eq!(tokio::task::spawn_blocking(move || ffprobe_frames(&url)).await.unwrap(), 100, "4 s of the search clip");
    let url = format!("{base}/{query_pid}.mpd");
    assert_eq!(tokio::task::spawn_blocking(move || ffprobe_frames(&url)).await.unwrap(), 100, "the DASH clip");
    let (_, mpd) = http_text(&format!("{base}/{query_pid}.mpd")).await;
    assert!(mpd.contains("presentationTimeOffset=") && mpd.matches("presentationTimeOffset=").count() == mpd.matches("<Representation ").count() && mpd.contains("mediaPresentationDuration=\"PT4.0"), "{mpd}");

    // The media playlist lists only the clip's segments, the parent's objects; others are refused.
    let media_line = master.lines().find(|l| l.contains("/hls/360p/media.m3u8")).unwrap();
    let (_, media) = http_text(&format!("{base}{media_line}")).await;
    let (_, parent_master) = http_text(&format!("{base}/{parent_pid}.m3u8")).await;
    let parent_line = parent_master.lines().find(|l| l.contains("/hls/360p/media.m3u8")).unwrap();
    let (_, parent_media) = http_text(&format!("{base}{parent_line}")).await;
    let ours = segment_requests(&media);
    let theirs = segment_requests(&parent_media);
    assert_eq!((ours.len(), theirs.len()), (2, 3), "{media}\n{parent_media}");
    let path_of = |u: &str| u.split('?').next().unwrap().split_once("/cmaf/").unwrap().1.to_string();
    assert_eq!(path_of(&ours[0].0), path_of(&theirs[1].0), "the same objects as the parent");
    assert!(!media.contains("DISCONTINUITY") && media.contains("#EXT-X-MAP:URI="), "{media}");
    let http = reqwest::Client::new();
    let get = |url: String, range: Option<String>| {
        let http = http.clone();
        async move {
            let mut r = http.get(url);
            if let Some(h) = range {
                r = r.header("range", h);
            }
            let r = r.send().await.unwrap();
            (r.status().as_u16(), r.text().await.unwrap_or_default())
        }
    };
    let (st, _) = get(format!("{base}{}", ours[0].0), ours[0].1.clone()).await;
    assert!(st == 200 || st == 206, "{st}");
    let derived = ours[0].0.split("?t=").nth(1).unwrap();
    let outside = format!("{base}/{time_pid}/cmaf/{}?t={derived}", path_of(&theirs[0].0));
    let (st, body) = get(outside, theirs[0].1.clone()).await;
    assert!(st == 403 && body.contains("clip.out_of_range"), "the first segment is not in the clip: {st} {body}");

    // Storyboard and captions are cut to the window and start at 0.
    let (st, board) = http_text(&format!("{base}/{time_pid}/storyboard.vtt?token={}", sign(&time_pid, "t"))).await;
    assert_eq!(st, 200, "{board}");
    let (_, parent_board) = http_text(&format!("{base}/{parent_pid}/storyboard.vtt")).await;
    assert!(board.contains("00:00:00.000 --> 00:00:01.000") && board.contains("--> 00:00:08.000") && !board.contains("00:00:1"), "{board}");
    assert!(parent_board.contains("00:00:00.000 --> 00:00:05.000"), "the parent's is not cut: {parent_board}");
    if let Some(sub) = master.lines().find(|l| l.contains("TYPE=SUBTITLES")) {
        let uri = sub.split("URI=\"").nth(1).unwrap().split('"').next().unwrap();
        let (_, sp) = http_text(&format!("{base}{uri}")).await;
        let vtt_url = sp.lines().find(|l| l.contains("/captions/")).unwrap();
        let (st, vtt) = http_text(&format!("{base}{vtt_url}")).await;
        assert!(st == 200 && vtt.starts_with("WEBVTT") && !vtt.contains("welcome"), "{vtt}");
    }
    let (st, thumb) = get(format!("{base}/{time_pid}/thumbnail.jpg?token={}", sign(&time_pid, "t")), None).await;
    assert_eq!(st, 200, "{thumb}");

    // No object was written to the customer's storage by any clip call or play.
    assert_eq!(listing(dir.path()), before, "clips wrote to the customer's storage");

    // List, get, and the parent's own playback ids.
    let (s, _, l) = env.call(Some(&a), Method::GET, &format!("/v1/clips?asset_id={asset}"), None, None).await;
    assert_eq!((s, l["data"].as_array().map(Vec::len)), (StatusCode::OK, Some(4)), "{l:#}");
    let (_, _, l) = env.call(Some(&a), Method::GET, "/v1/clips?limit=2", None, None).await;
    assert_eq!((l["data"].as_array().unwrap().len(), l["data"][0]["id"].clone()), (2, by_time["id"].clone()), "{l:#}");
    let (_, _, l2) = env.call(Some(&a), Method::GET, &format!("/v1/clips?limit=2&cursor={}", l["next_cursor"].as_str().unwrap()), None, None).await;
    assert_eq!(l2["data"][0]["id"], from_hit["id"], "{l2:#}");
    let clip_id = by_time["id"].as_str().unwrap().to_string();
    let (s, _, g) = env.call(Some(&a), Method::GET, &format!("/v1/clips/{clip_id}"), None, None).await;
    assert_eq!((s, g["playback_id"].as_str()), (StatusCode::OK, Some(time_pid.as_str())), "{g:#}");
    let (_, _, av) = env.call(Some(&a), Method::GET, &format!("/v1/assets/{asset}"), None, None).await;
    assert_eq!(av["playback_ids"].as_array().unwrap().len(), 1, "clip playback ids are not the asset's: {av:#}");

    // Tenant isolation.
    let (s, _, _) = env.call(Some(&b), Method::GET, &format!("/v1/clips/{clip_id}"), None, None).await;
    assert_eq!(s, StatusCode::NOT_FOUND);
    let (_, _, l) = env.call(Some(&b), Method::GET, "/v1/clips", None, None).await;
    assert_eq!(l["data"], json!([]));
    let (s, v) = new_clip(&env, &b, &asset, json!({"start_s": 0, "end_s": 4})).await;
    assert_eq!(s, StatusCode::NOT_FOUND, "{v}");
    let (s, _, _) = env.call(Some(&b), Method::DELETE, &format!("/v1/clips/{clip_id}"), None, None).await;
    assert_eq!(s, StatusCode::NOT_FOUND);

    // The flag off stops clip playback too; on again, it plays.
    clips_on(&env, &a, false).await;
    let (st, body) = http_text(&format!("{base}/{query_pid}.m3u8")).await;
    assert!(st == 403 && body.contains("feature.not_enabled"), "{st} {body}");
    assert_eq!(http_text(&format!("{base}/{parent_pid}.m3u8")).await.0, 200, "the parent is not a clip");
    clips_on(&env, &a, true).await;
    assert_eq!(http_text(&format!("{base}/{query_pid}.m3u8")).await.0, 200);

    // Deleting a clip removes its playback id.
    let (s, _, d) = env.call(Some(&a), Method::DELETE, &format!("/v1/clips/{}", by_query["id"].as_str().unwrap()), None, None).await;
    assert_eq!((s, d["deleted"].as_bool()), (StatusCode::OK, Some(true)), "{d}");
    assert_eq!(http_text(&format!("{base}/{query_pid}.m3u8")).await.0, 404);
    assert_eq!(http_text(&format!("{base}/{parent_pid}.m3u8")).await.0, 200);

    // Parent deletion: its clips go with it.
    let (s, _, _) = env.call(Some(&a), Method::DELETE, &format!("/v1/assets/{asset}"), None, None).await;
    assert_eq!(s, StatusCode::ACCEPTED);
    assert_eq!(http_text(&format!("{base}/{time_pid}.m3u8?token={tok}")).await.0, 404);
    let (s, _, _) = env.call(Some(&a), Method::GET, &format!("/v1/clips/{clip_id}"), None, None).await;
    assert_eq!(s, StatusCode::NOT_FOUND);
    let (_, _, l) = env.call(Some(&a), Method::GET, "/v1/clips", None, None).await;
    assert_eq!(l["data"], json!([]), "{l:#}");
    env.t.cleanup().await;
}

/// A clip stays pinned to its revision when the source changes, and reports a clear error once retention purges it.
#[tokio::test]
async fn clips_stay_pinned_until_their_revision_is_purged() {
    let Some(env) = Env::new(true).await else { return };
    let t = env.tenant("p").await;
    clips_on(&env, &t, true).await;
    let dir = tempfile::tempdir().unwrap();
    if !make_test_clip(&dir.path().join("v.mp4"), 8, 400).await {
        eprintln!("SKIPPED: ffmpeg not available");
        return;
    }
    let conn = env.active_fs_connection(&t, dir.path()).await;
    let (_, _, v) = env.call(Some(&t), Method::POST, "/v1/assets", Some(json!({"connection_id": conn, "path": "v.mp4"})), None).await;
    let asset = v["id"].as_str().unwrap().to_string();
    let v = env.until_state(&t, &asset, &["committed"], 300).await;
    let first = v["current_revision_id"].as_str().unwrap().to_string();
    let (s, clip) = new_clip(&env, &t, &asset, json!({"start_s": 0, "end_s": 3})).await;
    assert_eq!(s, StatusCode::CREATED, "{clip:#}");
    let pid = clip["playback_id"].as_str().unwrap().to_string();
    let base = serve_edge(&env).await;

    // A longer take replaces the source: the clip keeps its revision.
    assert!(make_test_clip(&dir.path().join("v2.mp4"), 12, 600).await);
    std::fs::rename(dir.path().join("v2.mp4"), dir.path().join("v.mp4")).unwrap();
    let (_, _, c) = env.call(Some(&t), Method::POST, &format!("/v1/assets/{asset}/check-source"), None, None).await;
    assert_eq!(c["changed"], true, "{c}");
    let second = c["revision_id"].as_str().unwrap().to_string();
    let deadline = Instant::now() + Duration::from_secs(300);
    while env.call(Some(&t), Method::GET, &format!("/v1/assets/{asset}"), None, None).await.2["current_revision_id"] != second.as_str() {
        assert!(Instant::now() < deadline, "the new revision never became current");
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    env.state.forget_tenant(t.id);
    let url = format!("{base}/{pid}.m3u8");
    assert_eq!(tokio::task::spawn_blocking(move || ffprobe_frames(&url)).await.unwrap(), 100, "still the first take's 0-4 s");
    let (_, _, g) = env.call(Some(&t), Method::GET, &format!("/v1/clips/{}", clip["id"].as_str().unwrap()), None, None).await;
    assert_eq!((g["revision_id"].as_str(), g["state"].as_str()), (Some(first.as_str()), Some("ready")), "{g:#}");
    let (s, v) = new_clip(&env, &t, &asset, json!({"start_s": 9, "end_s": 10})).await;
    assert!(s == StatusCode::CREATED && v["revision_id"] == second.as_str(), "new clips cut the current revision: {v:#}");
    let (s, v) = new_clip(&env, &t, &asset, json!({"start_s": 0, "end_s": 1, "revision_id": uuid::Uuid::nil()})).await;
    assert_eq!((s, v["errors"][0]["field"].as_str()), (StatusCode::UNPROCESSABLE_ENTITY, Some("revision_id")), "{v}");

    // Retention purges the old revision: the clip answers 410 and says why.
    let (s, _, v) = env.call(Some(&t), Method::PATCH, "/v1/settings", Some(json!({"superseded_grace_days": 0})), None).await;
    assert_eq!(s, StatusCode::OK, "{v}");
    let report = tessera_api::janitor::run_once(&env.state).await.unwrap();
    assert_eq!(report.purged_revisions, 1, "{report:?}");
    let (st, body) = http_text(&format!("{base}/{pid}.m3u8")).await;
    assert!(st == 410 && body.contains("clip.revision_purged"), "{st} {body}");
    let (_, _, g) = env.call(Some(&t), Method::GET, &format!("/v1/clips/{}", clip["id"].as_str().unwrap()), None, None).await;
    assert_eq!(g["state"], "revision_purged", "{g:#}");
    let (s, v) = new_clip(&env, &t, &asset, json!({"start_s": 0, "end_s": 1, "revision_id": first})).await;
    assert_eq!((s, v["code"].as_str()), (StatusCode::CONFLICT, Some("clip.revision_not_playable")), "{v}");
    env.t.cleanup().await;
}

// ---- Phase 4: HDR ----

/// A 640x360 HEVC Main10 HDR clip with audio: a test pattern on top and a luma ramp (0-1000 nits PQ, or full-scale
/// HLG) on rows 180-359. The PQ clip carries HDR10 metadata in SEI only, as cameras write it.
async fn make_hdr_clip(path: &std::path::Path, hlg: bool, seconds: u32) -> bool {
    let (trc, ramp) = if hlg { ("arib-std-b67", 876) } else { ("smpte2084", 658) };
    let mut params = format!("log-level=error:repeat-headers=1:colorprim=bt2020:transfer={trc}:colormatrix=bt2020nc");
    if !hlg {
        params.push_str(":hdr10=1:master-display=G(13250,34500)B(7500,3000)R(34000,16000)WP(15635,16450)L(10000000,1):max-cll=1000,400");
    }
    let graph = format!(
        "[0]zscale=tin=bt709:min=bt709:pin=bt709:rin=tv:t={trc}:m=bt2020nc:p=bt2020:r=tv:npl=203,format=yuv420p10le[top];\
         [1]format=yuv420p10le,geq=lum='64+X/W*{ramp}':cb=512:cr=512[bot];[top][bot]vstack[v]"
    );
    ffmpeg_ok(&[
        "-f", "lavfi", "-i", &format!("testsrc2=s=640x180:r=25:d={seconds}"),
        "-f", "lavfi", "-i", &format!("color=c=black:s=640x180:r=25:d={seconds}"),
        "-f", "lavfi", "-i", &format!("sine=frequency=440:duration={seconds}"),
        "-filter_complex", &graph, "-map", "[v]", "-map", "2:a",
        "-c:v", "libx265", "-preset", "ultrafast", "-pix_fmt", "yuv420p10le", "-x265-params", &params,
        "-color_primaries", "bt2020", "-color_trc", trc, "-colorspace", "bt2020nc", "-tag:v", "hvc1", "-c:a", "aac",
        path.to_str().unwrap(),
    ])
    .await
}

/// `key=value` stream fields of the first video stream.
fn video_fields(file: &std::path::Path) -> HashMap<String, String> {
    let out = std::process::Command::new("ffprobe").args(["-v", "error", "-select_streams", "v:0", "-show_streams", "-of", "default=nw=1"]).arg(file).output().unwrap();
    String::from_utf8_lossy(&out.stdout).lines().filter_map(|l| l.split_once('=')).map(|(k, v)| (k.to_string(), v.to_string())).collect()
}

/// A rendition's init segment and first media segment as one playable file.
fn stitch(folder: &std::path::Path, r: &tessera_packager::manifest::Rendition, out: &std::path::Path) -> std::path::PathBuf {
    let mut b = std::fs::read(folder.join(&r.init.path)).unwrap();
    b.extend(std::fs::read(folder.join(&r.segments[0].path)).unwrap());
    let p = out.join(format!("{}.mp4", r.id));
    std::fs::write(&p, &b).unwrap();
    p
}

/// The ramp row of the first frame as 8-bit luma.
fn ramp_luma(file: &std::path::Path) -> Vec<u8> {
    let out = std::process::Command::new("ffmpeg")
        .args(["-v", "error", "-i"]).arg(file)
        .args(["-vf", "crop=640:2:0:270,format=gray", "-frames:v", "1", "-f", "rawvideo", "-"])
        .output()
        .unwrap();
    out.stdout[..640].to_vec()
}

/// Frames decoded from a playlist (ffprobe adds a field for the stream's side data on HDR streams).
fn hdr_frames(input: &str) -> u64 {
    let out = std::process::Command::new("ffprobe")
        .args(["-v", "error", "-select_streams", "v:0", "-count_frames", "-show_entries", "stream=nb_read_frames", "-of", "default=nw=1:nk=1", input])
        .output()
        .unwrap();
    String::from_utf8_lossy(&out.stdout).lines().find_map(|l| l.trim().parse().ok()).unwrap_or(0)
}

/// The master playlist line of a rung.
fn variant_line<'a>(master: &'a str, rung: &str) -> &'a str {
    let lines: Vec<&str> = master.lines().collect();
    let i = lines.iter().position(|l| l.contains(&format!("{rung}/media.m3u8")) && !l.starts_with('#')).unwrap_or_else(|| panic!("no {rung}: {master}"));
    lines[i - 1]
}

/// Week 54 done-when: "HDR plays on Apple TV, recent iPhones and HDR-capable browsers; SDR devices get tone-mapped
/// rungs". HDR10 and HLG with the flag on (HEVC, and AV1 where this ffmpeg has it), an SDR source, and the flag off.
#[tokio::test]
async fn hdr_ladders_signalled_and_played_through_the_edge() {
    use tessera_core::features::Feature;
    let Some(env) = Env::new(true).await else { return };
    let on = env.tenant("hdr-on").await;
    let off = env.tenant("hdr-off").await;
    let (dir_on, dir_off, work) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let enc = tessera_encode::encoders::detect("ffmpeg").await;
    if !enc.x265 || !make_hdr_clip(&dir_on.path().join("pq.mp4"), false, 4).await {
        eprintln!("SKIPPED: ffmpeg with libx265 not available");
        return;
    }
    assert!(make_hdr_clip(&dir_on.path().join("hlg.mp4"), true, 4).await);
    std::fs::copy(dir_on.path().join("pq.mp4"), dir_off.path().join("pq.mp4")).unwrap();
    assert!(make_av_clip(&dir_on.path().join("sdr.mp4"), "640x360", 4).await);
    let av1 = enc.for_codec(tessera_encode::ladder::VideoCodec::Av1).is_some();
    let mut c = env.t.owner.acquire().await.unwrap();
    tessera_db::features::set(&mut c, on.id, Feature::Hdr, true).await.unwrap();
    drop(c);

    let conn_on = env.active_fs_connection(&on, dir_on.path()).await;
    let conn_off = env.active_fs_connection(&off, dir_off.path()).await;
    let (s, _, e) = env.call(Some(&on), Method::POST, "/v1/assets", Some(json!({"connection_id": conn_on, "path": "pq.mp4", "rungs": ["hdr_hevc_720p"]})), None).await;
    assert_eq!((s, e["errors"][0]["field"].as_str()), (StatusCode::UNPROCESSABLE_ENTITY, Some("rungs")), "{e}");
    let started = Instant::now();
    let mut ids = HashMap::new();
    for (t, conn, name, codecs) in [(&on, &conn_on, "pq.mp4", json!(["h264"])), (&on, &conn_on, "hlg.mp4", if av1 { json!(["h264", "av1"]) } else { json!(["h264"]) }),
                                    (&on, &conn_on, "sdr.mp4", json!(["h264"])), (&off, &conn_off, "pq.mp4", json!(["h264"]))] {
        let (s, _, v) = env.call(Some(t), Method::POST, "/v1/assets", Some(json!({"connection_id": conn, "path": name, "codecs": codecs})), None).await;
        assert_eq!(s, StatusCode::CREATED, "{name}: {v}");
        ids.insert((t.id, name), v["id"].as_str().unwrap().to_string());
    }
    let mut done = HashMap::new();
    for ((tid, name), id) in &ids {
        let t = if *tid == on.id { &on } else { &off };
        let v = env.until_state(t, id, &["committed"], 600).await;
        assert_eq!(v["state"], "committed", "{name}: {v:#}");
        done.insert((*tid, *name), v);
    }
    eprintln!("HDR: four 4 s 640x360 assets committed in {:.1} s", started.elapsed().as_secs_f64());
    let folder = |root: &std::path::Path, v: &Value| root.join("tessera").join(v["id"].as_str().unwrap()).join(v["current_revision_id"].as_str().unwrap());
    let index_of = |f: &std::path::Path| -> tessera_packager::manifest::Index { serde_json::from_slice(&std::fs::read(f.join("index.json")).unwrap()).unwrap() };
    let base = serve_edge(&env).await;

    // HDR10, flag on: probe metadata, HEVC Main10 PQ rung beside the tone-mapped SDR ladder.
    let v = &done[&(on.id, "pq.mp4")];
    let md = &v["metadata"]["video"]["hdr_metadata"];
    assert_eq!((v["metadata"]["video"]["hdr"].as_str(), md["primaries"].as_str()), (Some("pq"), Some("bt2020")), "{v:#}");
    assert_eq!((md["mastering_display"]["max_luminance"].as_u64(), md["content_light"]["max_cll"].as_u64()), (Some(10_000_000), Some(1000)), "{md}");
    let rev = &v["revisions"][0];
    assert_eq!(rev["hdr"], json!({"transfer": "pq", "rungs": ["hdr_hevc_360p", "hdr_hevc_480p", "hdr_hevc_720p", "hdr_hevc_1080p"], "tone_map": "hable"}), "{rev:#}");
    assert_eq!(v["rungs_materialized"], json!(["240p", "360p", "hdr_hevc_360p"]), "{v:#}");
    let f = folder(dir_on.path(), v);
    let index = index_of(&f);
    let r = |id: &str| index.renditions.iter().find(|r| r.id == id).unwrap().clone();
    let hevc = r("hdr_hevc_360p");
    assert!(hevc.track.codec.starts_with("hvc1.2.4.L"), "{}", hevc.track.codec);
    assert_eq!(hevc.track.color.map(|c| (c.primaries, c.transfer, c.matrix)), Some((9, 16, 9)));
    let hf = video_fields(&stitch(&f, &hevc, work.path()));
    eprintln!("hdr_hevc_360p ffprobe: {:?}", ["codec_tag_string", "profile", "pix_fmt", "color_transfer", "color_primaries", "color_space"].map(|k| format!("{k}={}", hf[k])));
    assert_eq!(["codec_tag_string", "profile", "pix_fmt", "color_transfer", "color_primaries"].map(|k| hf[k].as_str()), ["hvc1", "Main 10", "yuv420p10le", "smpte2084", "bt2020"]);
    let hevc_init = std::fs::read(f.join(&hevc.init.path)).unwrap();
    assert!(hevc_init.windows(4).any(|w| w == b"mdcv") && hevc_init.windows(4).any(|w| w == b"clli"), "HDR10 metadata in the init segment");
    for sdr in ["360p", "240p"] {
        let s = r(sdr);
        let path = stitch(&f, &s, work.path());
        let sf = video_fields(&path);
        assert_eq!(["pix_fmt", "color_transfer", "color_primaries", "color_space"].map(|k| sf[k].as_str()), ["yuv420p", "bt709", "bt709", "bt709"], "{sdr}");
        assert!(!std::fs::read(f.join(&s.init.path)).unwrap().windows(4).any(|w| w == b"mdcv"), "{sdr}: no mastering display on SDR");
    }
    // Tone-mapped, not clipped or washed out: the 0-1000 nit ramp rises across the frame with highlight detail.
    let row = ramp_luma(&stitch(&f, &r("360p"), work.path()));
    let cols = [64usize, 192, 320, 448, 576, 639].map(|c| row[c]);
    let highlights: std::collections::BTreeSet<u8> = row[448..].iter().copied().collect();
    eprintln!("tone-mapped 360p ramp {cols:?}, {} highlight levels", highlights.len());
    assert!(cols.windows(2).all(|w| w[1] > w[0] + 5) && cols[5] >= 220 && cols[0] <= 40 && highlights.len() >= 40, "{cols:?} {}", highlights.len());

    // Through the edge: VIDEO-RANGE and CODECS in HLS, CICP properties in DASH, and the HDR rung plays.
    let (_, _, pb) = env.call(Some(&on), Method::POST, "/v1/playback-ids", Some(json!({"asset_id": v["id"], "policy": "public"})), None).await;
    let pid = pb["id"].as_str().unwrap().to_string();
    let (st, m) = http_text(&format!("{base}/{pid}.m3u8")).await;
    assert_eq!(st, 200, "{m}");
    let hl = variant_line(&m, "hdr_hevc_360p");
    eprintln!("{hl}");
    assert!(hl.contains(&format!("CODECS=\"{},mp4a.40.2\"", hevc.track.codec)) && hl.contains(",VIDEO-RANGE=PQ,"), "{hl}");
    assert!(variant_line(&m, "/360p").contains("VIDEO-RANGE=SDR") && variant_line(&m, "/240p").contains("VIDEO-RANGE=SDR"), "{m}");
    assert!(!m.contains("SUPPLEMENTAL-CODECS"));
    let hdr_url = format!("{base}{}", m.lines().find(|l| l.contains("/hls/hdr_hevc_360p/media.m3u8")).unwrap());
    let frames = tokio::task::spawn_blocking(move || hdr_frames(&hdr_url)).await.unwrap();
    assert_eq!(frames, 100, "the HDR10 rung plays through the edge");
    let (st, mpd) = http_text(&format!("{base}/{pid}.mpd")).await;
    assert_eq!(st, 200, "{mpd}");
    assert!(mpd.contains("<EssentialProperty schemeIdUri=\"urn:mpeg:mpegB:cicp:TransferCharacteristics\" value=\"16\"/>"), "{mpd}");
    assert!(mpd.contains("cicp:ColourPrimaries\" value=\"9\"") && mpd.contains("cicp:MatrixCoefficients\" value=\"9\""), "{mpd}");
    assert_eq!(mpd.matches("EssentialProperty").count(), 1, "only the HDR set: {mpd}");

    // HLG, flag on: HLG rungs (HEVC, and AV1 10-bit with an AV1 ladder).
    let v = &done[&(on.id, "hlg.mp4")];
    assert_eq!(v["revisions"][0]["hdr"]["transfer"], "hlg");
    let f = folder(dir_on.path(), v);
    let index = index_of(&f);
    let hevc = index.renditions.iter().find(|r| r.id == "hdr_hevc_360p").unwrap();
    assert_eq!(video_fields(&stitch(&f, hevc, work.path()))["color_transfer"], "arib-std-b67");
    assert!(!std::fs::read(f.join(&hevc.init.path)).unwrap().windows(4).any(|w| w == b"mdcv"), "HLG has no static metadata");
    let (_, _, pb) = env.call(Some(&on), Method::POST, "/v1/playback-ids", Some(json!({"asset_id": v["id"], "policy": "public"})), None).await;
    let pid = pb["id"].as_str().unwrap().to_string();
    let (_, m) = http_text(&format!("{base}/{pid}.m3u8")).await;
    assert!(variant_line(&m, "hdr_hevc_360p").contains("VIDEO-RANGE=HLG"), "{m}");
    let (_, mpd) = http_text(&format!("{base}/{pid}.mpd")).await;
    assert!(mpd.contains("cicp:TransferCharacteristics\" value=\"18\""), "{mpd}");
    if av1 {
        let a = index.renditions.iter().find(|r| r.id == "hdr_av1_360p").unwrap_or_else(|| panic!("{:?}", index.renditions.iter().map(|r| &r.id).collect::<Vec<_>>()));
        assert!(a.track.codec.starts_with("av01.0.") && a.track.codec.ends_with("M.10"), "{}", a.track.codec);
        let af = video_fields(&stitch(&f, a, work.path()));
        assert_eq!(["pix_fmt", "color_transfer", "color_primaries"].map(|k| af[k].as_str()), ["yuv420p10le", "arib-std-b67", "bt2020"]);
        let al = variant_line(&m, "hdr_av1_360p");
        eprintln!("{al}");
        assert!(al.contains(&format!("CODECS=\"{},mp4a.40.2\"", a.track.codec)) && al.contains("VIDEO-RANGE=HLG"), "{al}");
        assert!(variant_line(&m, "/av1_360p").contains("VIDEO-RANGE=SDR"), "{m}");
        let url = format!("{base}{}", m.lines().find(|l| l.contains("/hls/hdr_av1_360p/media.m3u8")).unwrap());
        assert_eq!(tokio::task::spawn_blocking(move || av1_frames(&url)).await.unwrap(), 100, "HLG AV1 plays through the edge");
    }

    // SDR sources never get HDR rungs; with the flag off an HDR source gets today's tone-mapped SDR ladder only.
    for (tid, name, root) in [(on.id, "sdr.mp4", dir_on.path()), (off.id, "pq.mp4", dir_off.path())] {
        let v = &done[&(tid, name)];
        assert_eq!(v["revisions"][0]["hdr"], Value::Null, "{name}");
        assert!(!v["revisions"][0]["rungs_requested"].to_string().contains("hdr_"), "{name}: {v:#}");
        assert_eq!(v["rungs_materialized"], json!(["240p", "360p"]), "{name}");
        let f = folder(root, v);
        let master = std::fs::read_to_string(f.join("hls/master.m3u8")).unwrap();
        assert!(!master.contains("VIDEO-RANGE") && !master.contains("hvc1"), "{name}: {master}");
        let s = index_of(&f).renditions.into_iter().find(|r| r.id == "360p").unwrap();
        let trc = video_fields(&stitch(&f, &s, work.path()))["color_transfer"].clone();
        assert!(trc == "bt709" || (name == "sdr.mp4" && trc == "unknown"), "{name}: {trc}");
    }
    let row = ramp_luma(&stitch(&folder(dir_off.path(), &done[&(off.id, "pq.mp4")]), &index_of(&folder(dir_off.path(), &done[&(off.id, "pq.mp4")])).renditions.into_iter().find(|r| r.id == "360p").unwrap(), work.path()));
    assert!(row[639] >= 220 && row[448..].iter().collect::<std::collections::BTreeSet<_>>().len() >= 40, "flag off: same tone mapping");
    env.t.cleanup().await;
}

// ---- Phase 4: per-title ladders ----

/// Video bytes of a revision's renditions, by rung, from its index.
fn video_bytes(folder: &std::path::Path) -> std::collections::BTreeMap<String, u64> {
    let index: tessera_packager::manifest::Index = serde_json::from_slice(&std::fs::read(folder.join("index.json")).unwrap()).unwrap();
    index
        .renditions
        .iter()
        .filter(|r| r.track.kind == tessera_packager::mp4::TrackKind::Video)
        .map(|r| (r.id.clone(), r.segments.iter().map(|s| s.size).sum()))
        .collect()
}

/// A flat, low-complexity source: with `Feature::PerTitle` on, the first pass drops rungs that add nothing or
/// lowers their bitrate, the plan shows on the revision, and the asset plays through the edge. Flag off (another
/// tenant, the same file): no analysis, no plan, the default ladder.
#[tokio::test]
async fn per_title_ladder_for_a_simple_source_plays_through_the_edge() {
    use tessera_core::features::Feature;
    let Some(env) = Env::new(true).await else { return };
    let (on, off) = (env.tenant("a").await, env.tenant("b").await);
    let mut c = env.t.owner.acquire().await.unwrap();
    tessera_db::features::set(&mut c, on.id, Feature::PerTitle, true).await.unwrap();
    drop(c);
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(dir.path().join("in")).unwrap();
    let ok = tokio::process::Command::new("ffmpeg")
        .args(["-v", "error", "-f", "lavfi", "-i", "gradients=s=1280x720:r=25:speed=0.01:d=8", "-f", "lavfi", "-i", "sine=frequency=330:duration=8",
               "-c:v", "libx264", "-preset", "veryfast", "-crf", "12", "-pix_fmt", "yuv420p", "-c:a", "aac", "-shortest", "-y"])
        .arg(dir.path().join("in/flat.mp4"))
        .status()
        .await
        .is_ok_and(|s| s.success());
    if !ok {
        eprintln!("SKIPPED: ffmpeg not available");
        return;
    }
    let dir_off = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(dir_off.path().join("in")).unwrap();
    std::fs::copy(dir.path().join("in/flat.mp4"), dir_off.path().join("in/flat.mp4")).unwrap();
    let mut runs = vec![];
    for (t, root) in [(&on, dir.path()), (&off, dir_off.path())] {
        let conn = env.active_fs_connection(t, root).await;
        let (s, _, v) = env.call(Some(t), Method::POST, "/v1/assets", Some(json!({"connection_id": conn, "path": "in/flat.mp4"})), None).await;
        assert_eq!(s, StatusCode::CREATED, "{v}");
        let id = v["id"].as_str().unwrap().to_string();
        let v = env.until_state(t, &id, &["committed"], 300).await;
        assert_eq!(v["state"], "committed", "{v:#}");
        let rev = v["revisions"][0].clone();
        let folder = root.join("tessera").join(&id).join(rev["id"].as_str().unwrap());
        runs.push((id, rev, video_bytes(&folder)));
    }
    let (on_id, on_rev, on_bytes) = &runs[0];
    let (_, off_rev, off_bytes) = &runs[1];
    assert_eq!(off_rev["per_title"], Value::Null, "flag off: no plan");
    assert_eq!(off_rev["rungs_materialized"], json!(["240p", "360p", "480p", "720p"]));

    let plan = &on_rev["per_title"];
    assert_eq!((plan["status"].as_str(), plan["version"].as_u64()), (Some("planned"), Some(1)), "{plan:#}");
    assert!(plan["analysis"]["windows"].as_u64() >= Some(1) && plan["analysis"]["elapsed_s"].is_number(), "{plan:#}");
    let kept: Vec<&String> = plan["rungs"].as_object().unwrap().keys().collect();
    for anchor in ["240p", "360p", "720p"] {
        assert!(kept.iter().any(|k| *k == anchor), "floor and anchors kept: {plan:#}");
    }
    assert!(!kept.iter().any(|k| *k == "1080p"), "never above the source");
    let dropped: Vec<&str> = plan["dropped"].as_array().unwrap().iter().filter_map(Value::as_str).collect();
    let trimmed = plan["rungs"].as_object().unwrap().values().any(|r| r["crf_offset"].as_f64() > Some(0.0));
    assert!(!dropped.is_empty() || trimmed, "fewer or cheaper rungs: {plan:#}");
    assert_eq!(plan["rungs"]["360p"]["crf_offset"], 0.0, "fast-start's rung is as fast-start made it");
    let materialized: Vec<&str> = on_rev["rungs_materialized"].as_array().unwrap().iter().filter_map(Value::as_str).collect();
    assert!(dropped.iter().all(|d| !materialized.contains(d)), "{materialized:?} vs {dropped:?}");
    let total = |b: &std::collections::BTreeMap<String, u64>| b.values().sum::<u64>();
    assert!(total(on_bytes) < total(off_bytes), "per-title {on_bytes:?} vs default {off_bytes:?}");
    assert_eq!(on_bytes.get("360p"), off_bytes.get("360p"), "the fast-start rung is identical");

    let pid = env.public_playback(&on, on_id).await;
    let base = serve_edge(&env).await;
    let url = format!("{base}/{pid}.m3u8");
    let (playlists, objects, _) = play_everything(&url).await;
    assert!(playlists > materialized.len(), "master, every rung and audio: {playlists}");
    assert!(objects > materialized.len(), "{objects}");
    let u = url.clone();
    assert_eq!(tokio::task::spawn_blocking(move || ffprobe_frames(&u)).await.unwrap(), 200);
    env.t.cleanup().await;
}

// ---- Phase 5: smart TV and casting ----

/// Every URI a playlist lists, resolved against its URL (media lines and `URI="..."` attributes).
fn playlist_uris(url: &reqwest::Url, text: &str) -> Vec<reqwest::Url> {
    text.lines()
        .filter_map(|line| match line.strip_prefix('#') {
            None => Some(line.trim()).filter(|l| !l.is_empty()),
            Some(tag) => tag.split("URI=\"").nth(1).and_then(|u| u.split('"').next()),
        })
        .map(|u| url.join(u).unwrap())
        .collect()
}

/// A receiver that sends no headers or cookies (Apple TV over AirPlay, Roku, a Cast device): it fetches the master,
/// every playlist and every object with only the URLs it was given. Returns (playlists, objects).
async fn device_crawl(http: &reqwest::Client, master: &str) -> (usize, usize) {
    let (mut todo, mut seen) = (vec![reqwest::Url::parse(master).unwrap()], std::collections::HashSet::new());
    let (mut playlists, mut objects) = (0, 0);
    while let Some(url) = todo.pop() {
        if !seen.insert(url.clone()) {
            continue;
        }
        let q = url.query().unwrap_or("");
        assert!(q.contains("t=") || q.contains("token="), "a URL without its token: {url}");
        let r = http.get(url.clone()).send().await.unwrap();
        assert_eq!(r.status(), 200, "{url}");
        assert!(r.headers().get("set-cookie").is_none(), "no cookies: {url}");
        if !url.path().ends_with(".m3u8") {
            objects += 1;
            r.bytes().await.unwrap();
            continue;
        }
        playlists += 1;
        todo.extend(playlist_uris(&url, &r.text().await.unwrap()));
    }
    (playlists, objects)
}

/// Phase 5, "tokens in URL for devices without header support": device URLs play through the edge with nothing but
/// the URLs (HLS and DASH, ffprobe as the player); expired, tampered and other-ID tokens are refused; P2P is off for
/// devices; the Cast receiver origin passes origin lists, with range preflights; the receiver page is served.
#[tokio::test]
async fn device_urls_play_without_headers_or_cookies() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let receiver = "https://cast.tessera.example".to_string();
    let config = ApiConfig { edge_base_url: Some(base.clone()), cast_receiver_origins: vec![receiver.clone()], ..Default::default() };
    let Some((env, _, _)) = Env::build_config(true, Mode::Inline, test_media(), config).await else { return };
    let edge = env.edge.clone();
    tokio::spawn(async move { axum::serve(listener, edge).await.unwrap() });
    let t = env.tenant("tv").await;
    let dir = tempfile::tempdir().unwrap();
    if !make_av_clip(&dir.path().join("v.mp4"), "640x360", 8).await {
        eprintln!("SKIPPED: ffmpeg not available");
        return;
    }
    let conn = env.active_fs_connection(&t, dir.path()).await;
    let (_, _, v) = env.call(Some(&t), Method::POST, "/v1/assets", Some(json!({"connection_id": conn, "path": "v.mp4"})), None).await;
    let asset = v["id"].as_str().unwrap().to_string();
    let new_id = |body: Value| {
        let env = &env;
        let t = &t;
        async move {
            let (s, _, pb) = env.call(Some(t), Method::POST, "/v1/playback-ids", Some(body), None).await;
            assert_eq!(s, StatusCode::CREATED, "{pb}");
            pb["id"].as_str().unwrap().to_string()
        }
    };
    let pid = new_id(json!({"asset_id": asset, "policy": "signed"})).await;
    let other = new_id(json!({"asset_id": asset, "policy": "signed"})).await;
    let restricted = new_id(json!({"asset_id": asset, "policy": "public", "allowed_origins": ["https://app.example"]})).await;
    let v = env.until_state(&t, &asset, &["committed"], 300).await;
    assert_eq!(v["state"], "committed", "{v:#}");

    // The customer's backend asks for a device URL (its API key never reaches the TV).
    let (s, _, d) = env.call(Some(&t), Method::GET, &format!("/v1/playback-ids/{pid}/device-url?ttl=600&device=roku"), None, None).await;
    assert_eq!(s, StatusCode::OK, "{d}");
    let token = d["token"].as_str().unwrap().to_string();
    assert!(token.starts_with("dv1.roku."), "{d}");
    assert_eq!((d["playback_id"].as_str(), d["device"].as_str(), d["policy"].as_str()), (Some(pid.as_str()), Some("roku"), Some("signed")));
    assert_eq!(d["hls_url"], json!(format!("{base}/{pid}.m3u8?token={token}")));
    assert_eq!(d["beacon_url"], json!(format!("{base}/{pid}/beacon")));
    let left = time::OffsetDateTime::parse(d["expires_at"].as_str().unwrap(), &time::format_description::well_known::Rfc3339).unwrap() - time::OffsetDateTime::now_utc();
    assert!((590..=601).contains(&left.whole_seconds()), "{left}");

    // A device with no headers and no cookie jar plays it all: every playlist and object URL carries a token.
    let http = reqwest::Client::builder().no_proxy().build().unwrap();
    let hls = d["hls_url"].as_str().unwrap().to_string();
    let (playlists, objects) = device_crawl(&http, &hls).await;
    assert!(playlists >= 3 && objects >= 4, "{playlists} playlists, {objects} objects");
    eprintln!("device crawl: {playlists} playlists, {objects} objects, all with URL tokens");
    let u = hls.clone();
    assert_eq!(tokio::task::spawn_blocking(move || ffprobe_frames(&u)).await.unwrap(), 200, "ffprobe plays the device URL");
    let u = d["dash_url"].as_str().unwrap().to_string();
    assert_eq!(tokio::task::spawn_blocking(move || ffprobe_frames(&u)).await.unwrap(), 200, "and its DASH URL");
    let r = http.get(d["thumbnail_url"].as_str().unwrap()).send().await.unwrap();
    assert_eq!((r.status().as_u16(), r.headers()["content-type"].to_str().unwrap()), (200, "image/jpeg"), "posters too (no `aud: t` token needed)");
    // Beacons need no token: POST text/plain, as the Roku channel and the Cast receiver send them.
    let r = http.post(d["beacon_url"].as_str().unwrap()).body(json!({"session_id": "roku-0123456789", "event": "start", "startup_ms": 900, "player": "tessera-roku/0.1"}).to_string()).send().await.unwrap();
    assert_eq!(r.status(), 204);

    // Refusals: expired, tampered, another playback ID's, and the device token on that other ID.
    let now = time::OffsetDateTime::now_utc().unix_timestamp();
    let expired = tessera_tokens::device::mint(&env.state.config.edge_key, &pid, "roku", now - 1);
    let refused = |url: String| {
        let http = http.clone();
        async move {
            let r = http.get(url).send().await.unwrap();
            (r.status().as_u16(), r.text().await.unwrap())
        }
    };
    let (st, body) = refused(format!("{base}/{pid}.m3u8?token={expired}")).await;
    assert!(st == 403 && body.contains("token.expired"), "{st} {body}");
    let (st, body) = refused(format!("{base}/{other}.m3u8?token={token}")).await;
    assert!(st == 403 && body.contains("token.bad_signature"), "scoped to one playback ID: {st} {body}");
    let longer = token.replacen(&format!(".{}.", token.split('.').nth(2).unwrap()), &format!(".{}.", now + 999_999), 1);
    assert_eq!(refused(format!("{base}/{pid}.m3u8?token={longer}")).await.0, 403, "the expiry is signed");
    assert_eq!(refused(format!("{base}/{pid}/thumbnail.jpg?token={expired}")).await.0, 403);
    // The other ID's own device URL works; asking with bad parameters, for nothing, or for a disabled ID does not.
    let (s, _, d2) = env.call(Some(&t), Method::GET, &format!("/v1/playback-ids/{other}/device-url"), None, None).await;
    assert_eq!((s, d2["device"].as_str()), (StatusCode::OK, Some("other")), "{d2}");
    assert_eq!(refused(d2["hls_url"].as_str().unwrap().to_string()).await.0, 200);
    for q in ["ttl=59", "ttl=86401", "device=toaster", "token=x"] {
        let (s, _, p) = env.call(Some(&t), Method::GET, &format!("/v1/playback-ids/{pid}/device-url?{q}"), None, None).await;
        assert_eq!((s, p["code"].as_str()), (StatusCode::UNPROCESSABLE_ENTITY, Some("device_url.invalid")), "{q}: {p}");
    }
    let stranger = env.tenant("stranger").await;
    assert_eq!(env.call(Some(&stranger), Method::GET, &format!("/v1/playback-ids/{pid}/device-url"), None, None).await.0, StatusCode::NOT_FOUND);
    assert_eq!(env.call(None, Method::GET, &format!("/v1/playback-ids/{pid}/device-url"), None, None).await.0, StatusCode::UNAUTHORIZED);
    env.call(Some(&t), Method::DELETE, &format!("/v1/playback-ids/{other}"), None, None).await;
    let (s, _, p) = env.call(Some(&t), Method::GET, &format!("/v1/playback-ids/{other}/device-url"), None, None).await;
    assert_eq!((s, p["code"].as_str()), (StatusCode::CONFLICT, Some("playback_id.disabled")), "{p}");

    // TVs and receivers never join P2P swarms.
    let (st, body) = refused(format!("{base}/{pid}/p2p?token={token}")).await;
    assert_eq!(st, 200, "{body}");
    assert_eq!(serde_json::from_str::<Value>(&body).unwrap()["reason"], "p2p.device", "{body}");

    // Cast: the receiver's origin passes an origin list; range preflights are answered; range headers are exposed.
    let r = http.get(format!("{base}/{restricted}.m3u8")).header("origin", &receiver).send().await.unwrap();
    assert_eq!((r.status().as_u16(), r.headers()["access-control-allow-origin"].to_str().unwrap()), (200, receiver.as_str()));
    let master_url = reqwest::Url::parse(&format!("{base}/{restricted}.m3u8")).unwrap();
    let media = playlist_uris(&master_url, &r.text().await.unwrap()).into_iter().find(|u| u.path().ends_with("/media.m3u8")).unwrap();
    let text = http.get(media.clone()).header("origin", &receiver).send().await.unwrap().text().await.unwrap();
    let seg = playlist_uris(&media, &text).into_iter().find(|u| u.path().ends_with(".m4s")).unwrap();
    let r = http.request(Method::OPTIONS, seg.clone()).header("origin", &receiver).header("access-control-request-method", "GET").header("access-control-request-headers", "range").send().await.unwrap();
    assert_eq!(r.status(), 204);
    assert_eq!(r.headers()["access-control-allow-origin"], receiver.as_str());
    assert!(r.headers()["access-control-allow-headers"].to_str().unwrap().contains("range"));
    let r = http.get(seg.clone()).header("origin", &receiver).header("range", "bytes=0-99").send().await.unwrap();
    assert_eq!(r.status(), 206);
    assert!(r.headers()["access-control-expose-headers"].to_str().unwrap().contains("content-range"));
    let r = http.request(Method::OPTIONS, seg).header("origin", "https://evil.example").send().await.unwrap();
    assert_eq!(r.status(), 403, "other origins stay refused");
    assert_eq!(http.get(format!("{base}/{restricted}.m3u8")).header("origin", "https://evil.example").send().await.unwrap().status(), 403);

    // The Cast Web Receiver: Google's SDK allowed by its CSP, served without cookies.
    let get = |path: &'static str| {
        let app = env.app.clone();
        async move {
            let resp = app.oneshot(Request::builder().uri(path).body(Body::empty()).unwrap()).await.unwrap();
            let h = resp.headers().clone();
            (resp.status(), h, String::from_utf8(to_bytes(resp.into_body(), usize::MAX).await.unwrap().to_vec()).unwrap())
        }
    };
    let (s, h, html) = get("/cast/receiver.html").await;
    assert_eq!((s, h["content-type"].to_str().unwrap()), (StatusCode::OK, "text/html; charset=utf-8"));
    let csp = h["content-security-policy"].to_str().unwrap();
    for want in ["script-src 'self' https://www.gstatic.com", "media-src * data: blob:", "connect-src *", "frame-ancestors 'none'"] {
        assert!(csp.contains(want), "{want}: {csp}");
    }
    assert!(html.contains("cast_receiver_framework.js") && html.contains("/cast/receiver.js"), "{html}");
    assert!(h.get("set-cookie").is_none());
    let (s, h, js) = get("/cast/receiver.js").await;
    assert_eq!((s, h["content-type"].to_str().unwrap()), (StatusCode::OK, "text/javascript; charset=utf-8"));
    assert!(js.contains("from \"/player.js\"") && js.contains("receiverMedia"));
    let (_, _, player) = get("/player.js").await;
    for export in ["export function receiverMedia", "export function castBeaconTarget", "export class QoeTracker"] {
        assert!(player.contains(export), "{export}");
    }
    env.t.cleanup().await;
}

// ---- Phase 5: DRM ----

/// A multi-DRM vendor stand-in: license and certificate endpoints that record what the edge forwarded.
#[derive(Default)]
struct DrmVendor {
    /// (path, x-vendor-key, x-tessera-kid, body)
    seen: StdMutex<Vec<(String, Option<String>, Option<String>, Vec<u8>)>>,
}

async fn drm_vendor(axum::extract::State(v): axum::extract::State<Arc<DrmVendor>>, uri: axum::http::Uri, headers: axum::http::HeaderMap, body: axum::body::Bytes) -> (StatusCode, Vec<u8>) {
    let h = |n: &str| headers.get(n).and_then(|x| x.to_str().ok()).map(str::to_string);
    v.seen.lock().unwrap().push((uri.path().to_string(), h("x-vendor-key"), h("x-tessera-kid"), body.to_vec()));
    let mut out = format!("{}:", uri.path().trim_start_matches('/')).into_bytes();
    out.extend_from_slice(&body);
    (StatusCode::OK, out)
}

async fn drm_serve(router: axum::Router) -> String {
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", l.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(l, router).await.unwrap() });
    base
}

/// The bytes of a segment (a whole object, or a byte range of a chunk file).
fn drm_segment(folder: &std::path::Path, s: &tessera_packager::manifest::SegmentRef) -> Vec<u8> {
    let b = std::fs::read(folder.join(&s.path)).unwrap();
    let off = s.offset.unwrap_or(0) as usize;
    b[off..off + s.size as usize].to_vec()
}

fn drm_mdat(seg: &[u8]) -> Vec<u8> {
    tessera_packager::mp4::children(seg, 0, seg.len()).unwrap().into_iter().filter(|b| &b.kind == b"mdat").flat_map(|b| seg[b.body..b.end].to_vec()).collect()
}

/// A rendition's init and every segment as one file.
fn drm_stitch(folder: &std::path::Path, r: &tessera_packager::manifest::Rendition, out: &std::path::Path) -> std::path::PathBuf {
    let mut b = std::fs::read(folder.join(&r.init.path)).unwrap();
    for s in &r.segments {
        b.extend(drm_segment(folder, s));
    }
    std::fs::write(out, &b).unwrap();
    out.to_path_buf()
}

fn drm_framemd5(file: &std::path::Path, key: Option<&str>) -> String {
    let mut c = std::process::Command::new("ffmpeg");
    c.args(["-v", "error"]);
    if let Some(k) = key {
        c.args(["-decryption_key", k]);
    }
    let out = c.arg("-i").arg(file).args(["-f", "framemd5", "-"]).output().unwrap();
    String::from_utf8_lossy(&out.stdout).lines().filter(|l| !l.starts_with('#')).collect::<Vec<_>>().join("\n")
}

fn drm_index(folder: &std::path::Path) -> tessera_packager::manifest::Index {
    serde_json::from_slice(&std::fs::read(folder.join("index.json")).unwrap()).unwrap()
}

async fn drm_post(url: &str, content_type: &str, body: Vec<u8>) -> (u16, Vec<u8>) {
    let r = reqwest::Client::new().post(url).header("content-type", content_type).body(body).send().await.unwrap();
    (r.status().as_u16(), r.bytes().await.unwrap().to_vec())
}

fn drm_code(b: &[u8]) -> String {
    serde_json::from_slice::<Value>(b).ok().and_then(|v| v["code"].as_str().map(str::to_string)).unwrap_or_default()
}

/// Phase 5 done-when, as far as runs here: "Protected playback on Chrome, Edge, Safari, Android and iOS". One cbcs
/// segment set signalled for ClearKey, Widevine, PlayReady and FairPlay; the bucket holds no key; ffmpeg decrypts
/// every rendition to the clear encode's frames; ClearKey licenses through the edge are bound to the session, and
/// vendor licenses are authorized, then forwarded. A clear asset of the same file is unchanged.
#[tokio::test]
async fn drm_assets_encrypt_in_the_bucket_and_license_through_the_edge() {
    use base64::Engine;
    use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
    use tessera_core::features::Feature;
    let vendor = Arc::new(DrmVendor::default());
    let vendor_base = drm_serve(axum::Router::new().fallback(drm_vendor).with_state(vendor.clone())).await;
    let up = |p: &str| Some(tessera_drm::Upstream { url: format!("{vendor_base}/{p}") });
    let config = ApiConfig {
        drm: tessera_drm::DrmConfig {
            provider: Arc::new(tessera_drm::LocalKeyProvider),
            licenses: tessera_drm::LicenseServers { widevine: up("wv"), fairplay_certificate: up("fps-cert"), header: Some(("x-vendor-key".into(), tessera_core::SecretString::new("vk-1"))), ..Default::default() },
        },
        ..Default::default()
    };
    let Some((env, _, _)) = Env::build_config(true, Mode::Inline, test_media(), config).await else { return };
    let t = env.tenant("drm").await;
    let dir = tempfile::tempdir().unwrap();
    if !make_av_clip(&dir.path().join("in/a.mp4"), "640x360", 12).await {
        eprintln!("SKIPPED: ffmpeg not available");
        return;
    }
    let conn = env.active_fs_connection(&t, dir.path()).await;
    let systems = json!(["clearkey", "widevine", "playready", "fairplay"]);
    let body = |drm: Value| json!({"connection_id": conn, "path": "in/a.mp4", "storage_policy": "eager", "drm": drm});

    // The flag off: 403, nothing registered.
    let (s, _, e) = env.call(Some(&t), Method::POST, "/v1/assets", Some(body(json!({"systems": systems}))), None).await;
    assert_eq!((s, e["code"].as_str(), e["feature"].as_str()), (StatusCode::FORBIDDEN, Some("feature.not_enabled"), Some("drm")), "{e}");
    let (_, _, list) = env.call(Some(&t), Method::GET, "/v1/assets", None, None).await;
    assert_eq!(list["data"].as_array().map(Vec::len), Some(0));
    let mut c = env.t.owner.acquire().await.unwrap();
    tessera_db::features::set(&mut c, t.id, Feature::Drm, true).await.unwrap();
    drop(c);
    let (s, _, e) = env.call(Some(&t), Method::POST, "/v1/assets", Some(body(json!({"systems": ["primetime"]}))), None).await;
    assert_eq!((s, e["errors"][0]["field"].as_str()), (StatusCode::UNPROCESSABLE_ENTITY, Some("drm.systems")), "{e}");
    let mut av1 = body(json!({"systems": ["clearkey"]}));
    av1["codecs"] = json!(["h264", "av1"]);
    let (s, _, e) = env.call(Some(&t), Method::POST, "/v1/assets", Some(av1), None).await;
    assert_eq!((s, e["errors"][0]["field"].as_str()), (StatusCode::UNPROCESSABLE_ENTITY, Some("drm")), "H.264 only: {e}");

    let (s, _, v) = env.call(Some(&t), Method::POST, "/v1/assets", Some(body(json!({"systems": systems}))), None).await;
    assert_eq!(s, StatusCode::CREATED, "{v}");
    let id = v["id"].as_str().unwrap().to_string();
    assert_eq!(v["revisions"][0]["drm"]["systems"], systems, "{v}");
    let mut clear_body = body(Value::Null);
    clear_body.as_object_mut().unwrap().remove("drm");
    let (s, _, cv) = env.call(Some(&t), Method::POST, "/v1/assets", Some(clear_body), None).await;
    assert_eq!(s, StatusCode::CREATED, "{cv}");
    let clear_id = cv["id"].as_str().unwrap().to_string();
    let done = env.until_state(&t, &id, &["committed"], 600).await;
    assert_eq!(done["state"], "committed", "{done:#}");
    let clear_done = env.until_state(&t, &clear_id, &["committed"], 600).await;
    assert_eq!(clear_done["state"], "committed", "{clear_done:#}");
    let rev: uuid::Uuid = done["revisions"][0]["id"].as_str().unwrap().parse().unwrap();
    let clear_rev: uuid::Uuid = clear_done["revisions"][0]["id"].as_str().unwrap().parse().unwrap();
    let folder = dir.path().join("tessera").join(&id).join(rev.to_string());
    let clear_folder = dir.path().join("tessera").join(&clear_id).join(clear_rev.to_string());

    // The key, from D0; the API shows its id, never the key.
    let (row, key) = tessera_api::drm::open_key(&env.state, t.id, id.parse().unwrap()).await.unwrap().unwrap();
    let kid = *row.kid.as_bytes();
    let (s, _, info) = env.call(Some(&t), Method::GET, &format!("/v1/assets/{id}/drm"), None, None).await;
    assert_eq!((s, info["kid"].as_str(), info["provider"].as_str()), (StatusCode::OK, Some(row.kid.to_string().as_str()), Some("local")), "{info}");
    let servers: Vec<(&str, &str)> = info["systems"].as_array().unwrap().iter().map(|s| (s["system"].as_str().unwrap(), s["license_server"].as_str().unwrap())).collect();
    assert_eq!(servers, [("clearkey", "configured"), ("widevine", "configured"), ("playready", "not_configured"), ("fairplay", "not_configured")]);
    let forms = [hex::encode(key), STANDARD.encode(key), URL_SAFE_NO_PAD.encode(key)];
    assert!(forms.iter().all(|f| !info.to_string().contains(f.as_str())), "no key in the API");
    let (s, _, e) = env.call(Some(&t), Method::GET, &format!("/v1/assets/{clear_id}/drm"), None, None).await;
    assert_eq!((s, e["code"].as_str()), (StatusCode::NOT_FOUND, Some("drm.not_protected")));

    // Keys never reach the bucket: no object holds the key, in any encoding.
    let files = walk(dir.path());
    assert!(files.len() > 20, "{files:?}");
    for f in &files {
        let b = std::fs::read(dir.path().join(f)).unwrap();
        assert!(!b.windows(16).any(|w| w == key), "{f} holds the content key");
        let text = String::from_utf8_lossy(&b);
        assert!(forms.iter().all(|k| !text.contains(k.as_str())), "{f} holds the content key (text)");
    }

    // Every audio and video rendition is cbcs with this KID; captions and thumbnails are not touched.
    let (ix, clear_ix) = (drm_index(&folder), drm_index(&clear_folder));
    let ids = |ix: &tessera_packager::manifest::Index| ix.renditions.iter().map(|r| r.id.clone()).collect::<Vec<_>>();
    assert_eq!(ids(&ix), ids(&clear_ix));
    assert!(ids(&ix).iter().any(|r| r == "240p") && ids(&ix).iter().any(|r| r == "audio_128k"), "{:?}", ids(&ix));
    let work = tempfile::tempdir().unwrap();
    for r in &ix.renditions {
        let p = r.protection.as_ref().unwrap_or_else(|| panic!("{} unprotected", r.id));
        assert_eq!((p.scheme.as_str(), p.kid.as_str(), p.systems.len()), ("cbcs", row.kid.to_string().as_str(), 4), "{}", r.id);
        let init = std::fs::read(folder.join(&r.init.path)).unwrap();
        let tenc = tessera_packager::cenc::read_tenc(&init).unwrap();
        assert_eq!((&tenc.scheme, tenc.kid), (b"cbcs", kid), "{}", r.id);
        let c = clear_ix.renditions.iter().find(|c| c.id == r.id).unwrap();
        assert!(c.protection.is_none());
        let clear_init = std::fs::read(clear_folder.join(&c.init.path)).unwrap();
        assert!(!clear_init.windows(4).any(|w| w == b"encv" || w == b"enca" || w == b"tenc"), "{}: the clear asset is not encrypted", c.id);
        // Rust: each segment decrypts to the clear encode's samples, byte for byte.
        assert_eq!(r.segments.len(), c.segments.len());
        for (s, cs) in r.segments.iter().zip(&c.segments) {
            let enc = drm_segment(&folder, s);
            let clear = drm_segment(&clear_folder, cs);
            assert_ne!(drm_mdat(&enc), drm_mdat(&clear), "{} seg {}: encrypted", r.id, s.n);
            assert_eq!(drm_mdat(&tessera_packager::cenc::decrypt_segment(&init, &enc, &key).unwrap()), drm_mdat(&clear), "{} seg {}", r.id, s.n);
        }
        // ffmpeg: decrypted frames are the clear encode's; the wrong key's are not.
        let e = drm_stitch(&folder, r, &work.path().join(format!("{}_drm.mp4", r.id)));
        let cf = drm_stitch(&clear_folder, c, &work.path().join(format!("{}_clear.mp4", r.id)));
        let want = drm_framemd5(&cf, None);
        assert!(want.lines().count() > 100, "{}: {want}", r.id);
        assert_eq!(drm_framemd5(&e, Some(&hex::encode(key))), want, "{}: ffmpeg decrypts cbcs", r.id);
        assert_ne!(drm_framemd5(&e, Some(&hex::encode([0u8; 16]))), want, "{}", r.id);
    }
    assert!(ix.captions.iter().all(|c| c.file.path.starts_with("captions/")));
    let poster = std::fs::read(folder.join("thumbs/poster.jpg")).unwrap();
    assert_eq!(poster, std::fs::read(clear_folder.join("thumbs/poster.jpg")).unwrap(), "thumbnails stay clear");

    // Manifests through the edge.
    let pid = env.public_playback(&t, &id).await;
    let pid2 = env.public_playback(&t, &id).await;
    let clear_pid = env.public_playback(&t, &clear_id).await;
    let base = serve_edge(&env).await;
    let kid_hex = hex::encode(kid);
    let (s, master) = http_text(&format!("{base}/{pid}.m3u8")).await;
    assert_eq!(s, 200, "{master}");
    assert_eq!(master.matches("#EXT-X-SESSION-KEY:METHOD=SAMPLE-AES,").count(), 4, "{master}");
    for f in ["com.apple.streamingkeydelivery", "urn:uuid:edef8ba9-79d6-4ace-a3c8-27dcd51d21ed", "com.microsoft.playready", "org.w3.clearkey"] {
        assert!(master.contains(&format!("KEYID=0x{kid_hex},KEYFORMAT=\"{f}\",KEYFORMATVERSIONS=\"1\"")), "{f}: {master}");
    }
    let media_url = master.lines().find(|l| l.contains("/hls/360p/media.m3u8")).unwrap();
    let (_, media) = http_text(&format!("{base}{media_url}")).await;
    assert!(media.contains(&format!("#EXT-X-KEY:METHOD=SAMPLE-AES,URI=\"skd://{kid_hex}\",KEYID=0x{kid_hex},KEYFORMAT=\"com.apple.streamingkeydelivery\"")), "{media}");
    let wv = ix.renditions[0].protection.as_ref().unwrap().systems.iter().find(|s| s.system == "widevine").unwrap().pssh.clone().unwrap();
    assert!(media.contains(&format!("URI=\"data:text/plain;base64,{wv}\"")), "Widevine data URI survives rewriting: {media}");
    let map = media.find("#EXT-X-MAP:URI=\"/").unwrap();
    assert!(map < media.find("#EXT-X-KEY:").unwrap() && media.contains("/cmaf/360p/init.mp4?t="), "{media}");
    let (s, mpd) = http_text(&format!("{base}/{pid}.mpd")).await;
    assert_eq!(s, 200);
    assert_eq!(mpd.matches(&format!("<ContentProtection schemeIdUri=\"urn:mpeg:dash:mp4protection:2011\" value=\"cbcs\" cenc:default_KID=\"{}\"/>", row.kid)).count(), 2, "video and audio: {mpd}");
    assert!(mpd.contains(&format!("value=\"Widevine\"><cenc:pssh>{wv}</cenc:pssh><dashif:Laurl>{base}/{pid}/drm/widevine?lt=")), "{mpd}");
    assert!(mpd.contains("value=\"MSPR 2.0\"><cenc:pssh>") && mpd.contains("</mspr:pro><dashif:Laurl>"), "{mpd}");
    assert!(mpd.contains("value=\"ClearKey1.0\"><cenc:pssh>") && mpd.contains(&format!("{base}/{pid}/drm/clearkey?lt=")), "{mpd}");
    assert!(!mpd.contains("/drm/fairplay"), "FairPlay is HLS only");
    let (_, cmaster) = http_text(&format!("{base}/{clear_pid}.m3u8")).await;
    let (_, cmpd) = http_text(&format!("{base}/{clear_pid}.mpd")).await;
    assert!(!cmaster.contains("KEY") && !cmpd.contains("ContentProtection") && !cmpd.contains("cenc"), "clear manifests unchanged");
    let u = format!("{base}/{clear_pid}.m3u8");
    assert_eq!(tokio::task::spawn_blocking(move || ffprobe_frames(&u)).await.unwrap(), 300, "the clear asset plays as before");

    // The session's DRM config, and ClearKey licenses.
    let (s, cfg) = http_text(&format!("{base}/{pid}/drm")).await;
    assert_eq!(s, 200, "{cfg}");
    let cfg: Value = serde_json::from_str(&cfg).unwrap();
    let ks = &cfg["key_systems"];
    assert_eq!((ks["com.widevine.alpha"]["available"].as_bool(), ks["com.microsoft.playready"]["available"].as_bool(), ks["com.apple.fps"]["available"].as_bool()), (Some(true), Some(false), Some(false)), "{cfg}");
    assert!(cfg["expires_at"].as_i64().unwrap() <= time::OffsetDateTime::now_utc().unix_timestamp() + tessera_drm::LICENSE_TTL_S, "short-lived");
    let ck = ks["org.w3.clearkey"]["license_url"].as_str().unwrap().to_string();
    let req = tessera_drm::clearkey::request(&[kid]);
    let (s, lic) = drm_post(&ck, "application/json", req.clone()).await;
    assert_eq!(s, 200, "{}", String::from_utf8_lossy(&lic));
    let lic: Value = serde_json::from_slice(&lic).unwrap();
    assert_eq!((lic["keys"][0]["kty"].as_str(), lic["keys"][0]["kid"].as_str()), (Some("oct"), Some(URL_SAFE_NO_PAD.encode(kid).as_str())), "{lic}");
    let k = URL_SAFE_NO_PAD.decode(lic["keys"][0]["k"].as_str().unwrap()).unwrap();
    assert_eq!(k, key, "the license carries the content key");
    let r = &ix.renditions[0];
    let init = std::fs::read(folder.join(&r.init.path)).unwrap();
    let licensed: [u8; 16] = k.try_into().unwrap();
    assert!(tessera_packager::cenc::decrypt_segment(&init, &drm_segment(&folder, &r.segments[0]), &licensed).is_ok());
    let pre = reqwest::Client::new().request(reqwest::Method::OPTIONS, &ck).header("origin", "https://site.example").send().await.unwrap();
    assert_eq!(pre.status(), 204);
    assert_eq!(pre.headers()["access-control-allow-methods"], "POST");
    // The DASH Laurl's token works too.
    let laurl = mpd.split("<dashif:Laurl>").find(|p| p.starts_with(&format!("{base}/{pid}/drm/clearkey"))).unwrap().split('<').next().unwrap().to_string();
    assert_eq!(drm_post(&laurl, "application/json", req.clone()).await.0, 200);

    // Refused: another key id, no token, an expired token, another playback id, another asset, a disabled id.
    let (s, b) = drm_post(&ck, "application/json", tessera_drm::clearkey::request(&[[9u8; 16]])).await;
    assert_eq!((s, drm_code(&b).as_str()), (403, "token.wrong_subject"));
    let (s, b) = drm_post(&ck, "application/json", b"{}".to_vec()).await;
    assert_eq!((s, drm_code(&b).as_str()), (400, "drm.bad_license_request"));
    let (s, b) = drm_post(&format!("{base}/{pid}/drm/clearkey"), "application/json", req.clone()).await;
    assert_eq!((s, drm_code(&b).as_str()), (403, "token.missing"));
    let edge_key = env.state.config.edge_key.clone();
    let now = time::OffsetDateTime::now_utc().unix_timestamp();
    let mint = |p: &str, r: uuid::Uuid, k: &[u8; 16], exp: i64| tessera_tokens::derive_license(&edge_key, p, r, k, exp);
    let (s, b) = drm_post(&format!("{base}/{pid}/drm/clearkey?lt={}", mint(&pid, rev, &kid, now - 1)), "application/json", req.clone()).await;
    assert_eq!((s, drm_code(&b).as_str()), (403, "token.expired"));
    let lt = cfg["license_token"].as_str().unwrap().to_string();
    let (s, b) = drm_post(&format!("{base}/{pid2}/drm/clearkey?lt={lt}"), "application/json", req.clone()).await;
    assert_eq!((s, drm_code(&b).as_str()), (403, "token.bad_signature"), "a token is for one playback id");
    let (s, b) = drm_post(&format!("{base}/{pid}/drm/clearkey?lt={}", mint(&pid, clear_rev, &kid, now + 60)), "application/json", req.clone()).await;
    assert_eq!((s, drm_code(&b).as_str()), (403, "token.wrong_subject"), "another asset's revision");
    let (s, b) = drm_post(&format!("{base}/{pid}/drm/clearkey?lt={}", mint(&pid, rev, &[7u8; 16], now + 60)), "application/json", req.clone()).await;
    assert_eq!((s, drm_code(&b).as_str()), (403, "token.wrong_subject"), "another key id");
    let (s, b) = drm_post(&format!("{base}/{clear_pid}/drm/clearkey?lt={}", mint(&clear_pid, clear_rev, &kid, now + 60)), "application/json", req.clone()).await;
    assert_eq!((s, drm_code(&b).as_str()), (403, "token.wrong_subject"), "the clear asset has no key");
    let (s, b) = http_text(&format!("{base}/{clear_pid}/drm")).await;
    assert_eq!((s, drm_code(b.as_bytes()).as_str()), (404, "drm.not_protected"));
    let pid2_lt = mint(&pid2, rev, &kid, now + 60);
    assert_eq!(drm_post(&format!("{base}/{pid2}/drm/clearkey?lt={pid2_lt}"), "application/json", req.clone()).await.0, 200);
    assert_eq!(env.call(Some(&t), Method::DELETE, &format!("/v1/playback-ids/{pid2}"), None, None).await.0, StatusCode::OK);
    let (s, _) = drm_post(&format!("{base}/{pid2}/drm/clearkey?lt={pid2_lt}"), "application/json", req.clone()).await;
    assert_eq!(s, 404, "a disabled playback id gets no license");

    // Vendor systems: authorized, then forwarded; unconfigured ones are a clear 501.
    let wv_url = ks["com.widevine.alpha"]["license_url"].as_str().unwrap();
    let (s, b) = drm_post(wv_url, "application/octet-stream", b"CHALLENGE".to_vec()).await;
    assert_eq!((s, b.as_slice()), (200, &b"wv:CHALLENGE"[..]), "{}", String::from_utf8_lossy(&b));
    let seen = vendor.seen.lock().unwrap().clone();
    assert_eq!(seen, vec![("/wv".to_string(), Some("vk-1".to_string()), Some(row.kid.to_string()), b"CHALLENGE".to_vec())]);
    let (s, b) = drm_post(&format!("{base}/{pid}/drm/widevine?lt={}", mint(&pid, rev, &kid, now - 1)), "application/octet-stream", b"X".to_vec()).await;
    assert_eq!((s, drm_code(&b).as_str()), (403, "token.expired"));
    assert_eq!(vendor.seen.lock().unwrap().len(), 1, "a refused request never reaches the vendor");
    let (s, b) = drm_post(ks["com.microsoft.playready"]["license_url"].as_str().unwrap(), "text/xml", b"<soap/>".to_vec()).await;
    assert_eq!((s, drm_code(&b).as_str()), (501, "drm.provider_not_configured"));
    let (s, b) = drm_post(ks["com.apple.fps"]["license_url"].as_str().unwrap(), "application/octet-stream", b"SPC".to_vec()).await;
    assert_eq!((s, drm_code(&b).as_str()), (501, "drm.provider_not_configured"));
    let cert = reqwest::get(ks["com.apple.fps"]["certificate_url"].as_str().unwrap()).await.unwrap();
    assert_eq!((cert.status().as_u16(), cert.bytes().await.unwrap().to_vec()), (200, b"fps-cert:".to_vec()));

    // A data-key rotation re-seals the content key; licenses carry the same key after it.
    let (s, _, rot) = env.call(Some(&t), Method::POST, "/v1/account/rotate-data-key", None, None).await;
    assert_eq!((s, rot["resealed"]["drm_keys"].as_u64()), (StatusCode::OK, Some(1)), "{rot}");
    let (s, lic) = drm_post(&ck, "application/json", req).await;
    assert_eq!(s, 200);
    let lic: Value = serde_json::from_slice(&lic).unwrap();
    assert_eq!(URL_SAFE_NO_PAD.decode(lic["keys"][0]["k"].as_str().unwrap()).unwrap(), key);
    env.t.cleanup().await;
}

/// Keys from a CPIX vendor: the request names the asset and systems; the vendor's key and PSSH are what Tessera
/// seals and signals. A failing vendor fails the asset creation with a 502.
#[tokio::test]
async fn drm_keys_from_a_cpix_vendor() {
    use tessera_core::features::Feature;
    #[derive(Default)]
    struct Cpix {
        requests: StdMutex<Vec<String>>,
        fail: std::sync::atomic::AtomicBool,
    }
    async fn cpix(axum::extract::State(v): axum::extract::State<Arc<Cpix>>, body: String) -> (StatusCode, String) {
        v.requests.lock().unwrap().push(body.clone());
        if v.fail.load(SeqCst) {
            return (StatusCode::SERVICE_UNAVAILABLE, String::new());
        }
        let req = tessera_drm::cpix::parse(&body).unwrap();
        let kid = tessera_packager::cenc::uuid_string(&req.keys[0].kid);
        let pssh = base64::Engine::encode(&base64::engine::general_purpose::STANDARD, tessera_packager::cenc::pssh(&tessera_packager::cenc::SYSTEM_WIDEVINE, &[], b"from-the-vendor"));
        (StatusCode::OK, format!(
            r#"<?xml version="1.0"?><cpix:CPIX xmlns:cpix="urn:dashif:org:cpix" xmlns:pskc="urn:ietf:params:xml:ns:keyprov:pskc" version="2.3"><cpix:ContentKeyList><cpix:ContentKey kid="{kid}" commonEncryptionScheme="cbcs" explicitIV="AAECAwQFBgcICQoLDA0ODw=="><cpix:Data><pskc:Secret><pskc:PlainValue>AQEBAQEBAQEBAQEBAQEBAQ==</pskc:PlainValue></pskc:Secret></cpix:Data></cpix:ContentKey></cpix:ContentKeyList><cpix:DRMSystemList><cpix:DRMSystem kid="{kid}" systemId="edef8ba9-79d6-4ace-a3c8-27dcd51d21ed"><cpix:PSSH>{pssh}</cpix:PSSH></cpix:DRMSystem><cpix:DRMSystem kid="{kid}" systemId="94ce86fb-07ff-4f43-adb8-93d2fa968ca2"><cpix:URIExtXKey>c2tkOi8vdmVuZG9yLmV4YW1wbGUva2V5</cpix:URIExtXKey></cpix:DRMSystem></cpix:DRMSystemList></cpix:CPIX>"#
        ))
    }
    let v = Arc::new(Cpix::default());
    let base = drm_serve(axum::Router::new().route("/cpix", axum::routing::post(cpix)).with_state(v.clone())).await;
    let provider = tessera_drm::provider::HttpCpixProvider::new(format!("{base}/cpix"), Some(tessera_core::SecretString::new("Bearer k"))).unwrap();
    let config = ApiConfig { drm: tessera_drm::DrmConfig { provider: Arc::new(provider), licenses: Default::default() }, ..Default::default() };
    let Some((env, _jobs, _)) = Env::build_config(true, Mode::Queue, test_media(), config).await else { return };
    let t = env.tenant("cpix").await;
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(dir.path().join("in")).unwrap();
    std::fs::write(dir.path().join("in/a.mp4"), b"not decoded: the job queue is not drained").unwrap();
    let conn = env.active_fs_connection(&t, dir.path()).await;
    let mut c = env.t.owner.acquire().await.unwrap();
    tessera_db::features::set(&mut c, t.id, Feature::Drm, true).await.unwrap();
    drop(c);
    let body = json!({"connection_id": conn, "path": "in/a.mp4", "drm": {"systems": ["widevine", "fairplay"]}});
    let (s, _, a) = env.call(Some(&t), Method::POST, "/v1/assets", Some(body.clone()), None).await;
    assert_eq!(s, StatusCode::CREATED, "{a}");
    let id = a["id"].as_str().unwrap();
    let sent = v.requests.lock().unwrap()[0].clone();
    assert!(sent.contains(&format!("contentId=\"{id}\"")) && sent.contains("commonEncryptionScheme=\"cbcs\""), "{sent}");
    assert!(sent.contains("systemId=\"edef8ba9-79d6-4ace-a3c8-27dcd51d21ed\"") && sent.contains("systemId=\"94ce86fb-07ff-4f43-adb8-93d2fa968ca2\""), "{sent}");
    let (s, _, info) = env.call(Some(&t), Method::GET, &format!("/v1/assets/{id}/drm"), None, None).await;
    assert_eq!((s, info["provider"].as_str()), (StatusCode::OK, Some("cpix")), "{info}");
    assert_eq!(info["signals"][1]["uri"], "skd://vendor.example/key", "the vendor's FairPlay key URI");
    let wv = base64::Engine::decode(&base64::engine::general_purpose::STANDARD, info["signals"][0]["pssh"].as_str().unwrap()).unwrap();
    assert_eq!(tessera_packager::cenc::parse_pssh(&wv).unwrap().2, b"from-the-vendor");
    let (row, key) = tessera_api::drm::open_key(&env.state, t.id, id.parse().unwrap()).await.unwrap().unwrap();
    assert_eq!((key, row.iv.as_slice(), row.provider.as_str()), ([1u8; 16], &(0u8..16).collect::<Vec<_>>()[..], "cpix"), "the vendor's key and IV, sealed in D0");
    v.fail.store(true, SeqCst);
    let (s, _, e) = env.call(Some(&t), Method::POST, "/v1/assets", Some(body), None).await;
    assert_eq!((s, e["code"].as_str()), (StatusCode::BAD_GATEWAY, Some("drm.provider_failed")), "{e}");
    let (_, _, list) = env.call(Some(&t), Method::GET, "/v1/assets", None, None).await;
    assert_eq!(list["data"].as_array().map(Vec::len), Some(1), "nothing registered without a key");
    env.t.cleanup().await;
}

/// The ladder's generation 2 commit lands but the D0 update after it is lost (a dropped
/// connection): the retried step finishes from storage instead of failing the revision.
#[tokio::test]
async fn ladder_retry_after_its_commit_landed_finishes_from_storage() {
    use tessera_workflow::{media, steps};
    let Some((env, mut jobs, deps)) = Env::with_queue().await else { return };
    let t = env.tenant("a").await;
    let dir = tempfile::tempdir().unwrap();
    if !make_av_clip(&dir.path().join("in/a.mp4"), "640x360", 6).await {
        eprintln!("SKIPPED: ffmpeg not available");
        return;
    }
    let conn = env.active_fs_connection(&t, dir.path()).await;
    let (_, _, v) = env.call(Some(&t), Method::POST, "/v1/assets", Some(json!({"connection_id": conn, "path": "in/a.mp4"})), None).await;
    let asset = v["id"].as_str().unwrap().to_string();
    let job = jobs.recv().await.unwrap();
    assert!(steps::probe(&deps, &job, None).await.unwrap().accepted);
    media::fast_start(&deps, &job, None).await.unwrap();
    media::encode_ladder(&deps, &job, None).await.unwrap();
    let folder = dir.path().join("tessera").join(&asset).join(job.revision_id.to_string());
    let committed = std::fs::read(folder.join("tessera.json")).unwrap();

    // D0 never heard of the commit.
    tessera_db::sqlx::query("UPDATE revisions SET state = 'encoding', commit_generation = 1 WHERE id = $1")
        .bind(job.revision_id)
        .execute(&env.t.owner)
        .await
        .unwrap();
    let out = media::encode_ladder(&deps, &job, None).await.unwrap();
    assert_eq!(out.generation, 2);
    assert_eq!(std::fs::read(folder.join("tessera.json")).unwrap(), committed, "not re-encoded or re-committed");
    let v = env.until_state(&t, &asset, &["committed"], 30).await;
    assert_eq!((v["state"].as_str(), v["revisions"][0]["commit_generation"].as_i64()), (Some("committed"), Some(2)), "{v:#}");
    env.t.cleanup().await;
}

// ---- Phase 5: live streaming ----

async fn live_on(env: &Env, t: &Tenant, on: bool) {
    let mut c = env.t.owner.acquire().await.unwrap();
    tessera_db::features::set(&mut c, t.id, tessera_core::features::Feature::Live, on).await.unwrap();
}

/// A live worker on loopback ports (SRT, RTMP, WHIP), encoding with `TESSERA_LIVE_TEST_ENCODER` (default libx264).
async fn live_worker(state: &AppState, node: &str) -> tessera_api::live::worker::Running {
    let encoder = std::env::var("TESSERA_LIVE_TEST_ENCODER").unwrap_or_else(|_| "libx264".into());
    let preset = if encoder == "h264_nvenc" { "p2" } else { "veryfast" };
    let cfg = tessera_api::live::worker::WorkerConfig {
        srt: Some("127.0.0.1:0".parse().unwrap()),
        rtmp: Some("127.0.0.1:0".parse().unwrap()),
        whip: Some("127.0.0.1:0".parse().unwrap()),
        encoder: tessera_live::Encoder { name: encoder, preset: preset.into() },
        node: node.into(),
        input_timeout: Duration::from_secs(5),
        ..Default::default()
    };
    tessera_api::live::worker::start(state.clone(), cfg).await.unwrap()
}

async fn new_live(env: &Env, t: &Tenant, body: Value) -> (StatusCode, Value) {
    let (s, _, v) = env.call(Some(t), Method::POST, "/v1/live-streams", Some(body), None).await;
    (s, v)
}

/// An encoder pushing `seconds` of testsrc2 (`size`) with a 440 Hz tone; `true` if ffmpeg reached the end.
async fn live_push(size: &str, seconds: u32, out: &[String]) -> (bool, String) {
    let mut args: Vec<String> = ["-hide_banner", "-loglevel", "error", "-re", "-f", "lavfi", "-i", &format!("testsrc2=size={size}:rate=30"), "-f", "lavfi", "-i", "sine=frequency=440:sample_rate=48000", "-t", &seconds.to_string(),
        "-c:v", "libx264", "-preset", "veryfast", "-tune", "zerolatency", "-g", "30", "-b:v", "6M", "-pix_fmt", "yuv420p", "-c:a", "aac"]
        .iter()
        .map(|s| s.to_string())
        .collect();
    args.extend(out.iter().cloned());
    let o = tokio::process::Command::new("ffmpeg").args(&args).kill_on_drop(true).output().await.unwrap();
    (o.status.success(), String::from_utf8_lossy(&o.stderr).into_owned())
}

fn srt_out(addr: std::net::SocketAddr, key: &str) -> Vec<String> {
    vec!["-f".into(), "mpegts".into(), format!("srt://{addr}?latency=120000&streamid=%23!::r={key},m=publish")]
}

fn rtmp_out(addr: std::net::SocketAddr, key: &str) -> Vec<String> {
    vec!["-f".into(), "flv".into(), format!("rtmp://{addr}/live/{key}")]
}

fn sdp_offer() -> &'static str {
    "v=0\r\no=- 1 2 IN IP4 127.0.0.1\r\ns=-\r\nt=0 0\r\na=ice-ufrag:abcd\r\na=fingerprint:sha-256 AA:BB\r\nm=video 9 UDP/TLS/RTP/SAVPF 96\r\na=rtpmap:96 H264/90000\r\na=sendonly\r\n"
}

async fn whip(addr: std::net::SocketAddr, key: &str, ct: &str) -> (u16, Value) {
    let r = reqwest::Client::new().post(format!("http://{addr}/whip")).header("authorization", format!("Bearer {key}")).header("content-type", ct).body(sdp_offer()).send().await.unwrap();
    let s = r.status().as_u16();
    (s, r.json().await.unwrap_or(Value::Null))
}

/// Phase 5: live streams behind the `live` flag; keys shown once, stored hashed, rotated; WHIP signalling answers
/// with auth and offer checks (media path deferred: 501); tenant isolation; a playback id before any session.
#[tokio::test]
async fn live_streams_keys_flag_whip_and_isolation() {
    let Some(env) = Env::new(true).await else { return };
    let (a, b) = (env.tenant("a").await, env.tenant("b").await);
    let dir = tempfile::tempdir().unwrap();
    let conn = env.active_fs_connection(&a, dir.path()).await;
    let body = json!({"name": "keynote", "connection_id": conn});
    let (s, v) = new_live(&env, &a, body.clone()).await;
    assert_eq!((s, v["code"].as_str()), (StatusCode::FORBIDDEN, Some("feature.not_enabled")), "{v}");
    live_on(&env, &a, true).await;
    live_on(&env, &b, true).await;
    for bad in [json!({"ladder": ["1440p"]}), json!({"ladder": []}), json!({"latency_mode": "ultra"}), json!({"dvr_window_s": 5}), json!({"name": " "})] {
        let mut req = body.clone();
        req.as_object_mut().unwrap().extend(bad.as_object().unwrap().clone());
        let (s, v) = new_live(&env, &a, req).await;
        assert_eq!((s, v["code"].as_str()), (StatusCode::UNPROCESSABLE_ENTITY, Some("live_stream.invalid")), "{v}");
    }
    let (s, v) = new_live(&env, &b, body.clone()).await;
    assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY, "b cannot stream into a's connection: {v}");
    let (s, v) = new_live(&env, &a, body.clone()).await;
    assert_eq!(s, StatusCode::CREATED, "{v}");
    let (id, key) = (v["id"].as_str().unwrap().to_string(), v["stream_key"].as_str().unwrap().to_string());
    assert_eq!(v["ladder"], json!(["1080p", "720p", "480p"]));
    assert_eq!((v["state"].as_str(), v["latency_mode"].as_str(), v["record"].as_bool()), (Some("idle"), Some("low"), Some(true)));
    assert!(v["ingest"]["srt"]["url"].as_str().unwrap().ends_with(&format!("streamid=%23!::r={key},m=publish")), "{v}");
    assert!(v["ingest"]["rtmp"]["url"].as_str().unwrap().ends_with(&format!("/live/{key}")), "{v}");
    let pid = v["playback_id"].as_str().unwrap().to_string();
    // Stored hashed: the row has neither the key nor anything but its last 4 characters.
    let row: (Vec<u8>, String) = tessera_db::sqlx::query_as("SELECT key_hash, key_hint FROM live_streams WHERE id = $1").bind(uuid::Uuid::parse_str(&id).unwrap()).fetch_one(&env.t.owner).await.unwrap();
    assert_eq!(row.0, tessera_api::live::key_hash(&key).to_vec());
    assert_eq!(row.1, key[key.len() - 4..]);
    let (s, _, got) = env.call(Some(&a), Method::GET, &format!("/v1/live-streams/{id}"), None, None).await;
    assert_eq!(s, StatusCode::OK);
    assert!(got.get("stream_key").is_none() && !got.to_string().contains(&key), "the key is shown once: {got}");
    // Isolation: b sees nothing of a's.
    for (m, p) in [(Method::GET, format!("/v1/live-streams/{id}")), (Method::DELETE, format!("/v1/live-streams/{id}")), (Method::POST, format!("/v1/live-streams/{id}/rotate-key"))] {
        let (s, _, _) = env.call(Some(&b), m, &p, None, None).await;
        assert_eq!(s, StatusCode::NOT_FOUND);
    }
    let (_, _, list) = env.call(Some(&b), Method::GET, "/v1/live-streams", None, None).await;
    assert_eq!(list["data"].as_array().unwrap().len(), 0);
    // Nothing has been streamed: the playback id answers 409.
    let edge = serve_edge(&env).await;
    let r = reqwest::get(format!("{edge}/{pid}.m3u8")).await.unwrap();
    assert_eq!(r.status().as_u16(), 409);
    // WHIP: auth and offer checks, then 501 (no media path).
    let w = live_worker(&env.state, "live-a").await;
    let wa = w.whip.unwrap();
    assert_eq!(whip(wa, "lk_wrong", "application/sdp").await.0, 401);
    assert_eq!(whip(wa, &key, "text/plain").await.0, 415);
    let (s, v) = whip(wa, &key, "application/sdp").await;
    assert_eq!((s, v["code"].as_str()), (501, Some("whip.media_unavailable")), "{v}");
    assert_eq!(v["offer"]["video"], true);
    let pre = reqwest::Client::new().request(reqwest::Method::OPTIONS, format!("http://{wa}/whip")).send().await.unwrap();
    assert_eq!(pre.headers()["accept-post"], "application/sdp");
    // Rotation: the old key stops working at once.
    let (s, _, v) = env.call(Some(&a), Method::POST, &format!("/v1/live-streams/{id}/rotate-key"), None, None).await;
    assert_eq!(s, StatusCode::OK);
    let key2 = v["stream_key"].as_str().unwrap().to_string();
    assert_ne!(key, key2);
    assert_eq!(whip(wa, &key, "application/sdp").await.0, 401);
    assert_eq!(whip(wa, &key2, "application/sdp").await.0, 501);
    // The flag off: the API answers 403 and workers refuse the key.
    live_on(&env, &a, false).await;
    assert_eq!(env.call(Some(&a), Method::GET, "/v1/live-streams", None, None).await.0, StatusCode::FORBIDDEN);
    assert_eq!(whip(wa, &key2, "application/sdp").await.0, 403);
    live_on(&env, &a, true).await;
    let (s, _, v) = env.call(Some(&a), Method::POST, &format!("/v1/live-streams/{id}/playback-ids"), Some(json!({"policy": "signed"})), None).await;
    assert_eq!((s, v["policy"].as_str()), (StatusCode::CREATED, Some("signed")), "{v}");
    let (_, _, got) = env.call(Some(&a), Method::GET, &format!("/v1/live-streams/{id}"), None, None).await;
    assert_eq!(got["playback_ids"].as_array().unwrap().len(), 2);
    let (s, _, _) = env.call(Some(&a), Method::DELETE, &format!("/v1/live-streams/{id}"), None, None).await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(whip(wa, &key2, "application/sdp").await.0, 401, "a deleted stream's key is gone");
    assert_eq!(reqwest::get(format!("{edge}/{pid}.m3u8")).await.unwrap().status().as_u16(), 404);
    env.t.cleanup().await;
}

/// The LL-HLS media playlist's segments and parts as (msn, part, start_s, duration_s), parts of complete segments
/// included; and whether it has ENDLIST.
fn ll_parts(pl: &str) -> (Vec<(u64, u64, f64, f64)>, bool, u64) {
    let mut msn: u64 = pl.lines().find_map(|l| l.strip_prefix("#EXT-X-MEDIA-SEQUENCE:")).and_then(|v| v.parse().ok()).unwrap_or(0);
    let (mut t, mut part, mut seg_start, mut out) = (0.0f64, 0u64, 0.0f64, vec![]);
    for l in pl.lines() {
        if let Some(a) = l.strip_prefix("#EXT-X-PART:DURATION=") {
            let d: f64 = a.split(',').next().unwrap().parse().unwrap();
            out.push((msn, part, t, d));
            t += d;
            part += 1;
        } else if let Some(a) = l.strip_prefix("#EXTINF:") {
            let d: f64 = a.trim_end_matches(',').parse().unwrap();
            seg_start += d;
            t = seg_start;
            msn += 1;
            part = 0;
        }
    }
    (out, pl.contains("#EXT-X-ENDLIST"), msn)
}

#[derive(Default, Debug)]
struct LiveRun {
    latencies_ms: Vec<f64>,
    first_part_ms: Option<f64>,
    parts_seen: usize,
    dash_chunked_ok: bool,
}

/// Play the live stream like hls.js in low-latency mode: blocking reloads of the top rung for the next part; note
/// when each part first appears. Latency = availability minus the encoder's wall clock for the part's first frame.
async fn ll_player(edge: String, pid: String, start_ms: f64, deadline: Instant) -> LiveRun {
    let http = reqwest::Client::new();
    let mut run = LiveRun::default();
    let master = loop {
        let r = http.get(format!("{edge}/{pid}.m3u8")).send().await.unwrap();
        if r.status() == 200 {
            break r.text().await.unwrap();
        }
        assert!(Instant::now() < deadline, "the live master playlist never appeared");
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    let top = master.lines().find(|l| l.contains("/live/") && !l.starts_with('#') && !l.contains("audio")).unwrap().to_string();
    let top = format!("{edge}{top}");
    let mut seen = std::collections::HashSet::new();
    let (mut want_msn, mut want_part) = (None::<u64>, 0u64);
    loop {
        let url = match want_msn {
            Some(m) => format!("{top}&_HLS_msn={m}&_HLS_part={want_part}"),
            None => top.clone(),
        };
        let r = http.get(&url).send().await.unwrap();
        let now = tessera_live::pipeline::now_ms() as f64;
        if r.status() != 200 {
            assert!(Instant::now() < deadline, "playlist: HTTP {}", r.status());
            tokio::time::sleep(Duration::from_millis(50)).await;
            continue;
        }
        let pl = r.text().await.unwrap();
        let (parts, ended, next_msn) = ll_parts(&pl);
        for (msn, part, t, _) in &parts {
            if seen.insert((*msn, *part)) && want_msn.is_some() {
                run.latencies_ms.push(now - (start_ms + t * 1000.0));
                run.first_part_ms.get_or_insert(now - start_ms);
            }
        }
        run.parts_seen = seen.len();
        // LL-DASH: once, fetch the segment being built; the edge streams it chunk by chunk.
        if !run.dash_chunked_ok && want_msn.is_some() && seen.len() > 8 {
            let seg = format!("{}/cmaf/{}/seg_{next_msn:05}.m4s{}", top.split("/live/").next().unwrap(), top.split("/live/").nth(1).unwrap().split('.').next().unwrap(), &top[top.find('?').unwrap()..]);
            let b = http.get(&seg).send().await.unwrap();
            run.dash_chunked_ok = b.status() == 200 && b.bytes().await.unwrap().len() > 1000;
        }
        if ended || Instant::now() > deadline {
            return run;
        }
        let in_progress = parts.iter().filter(|p| p.0 == next_msn).count() as u64;
        want_msn = Some(next_msn);
        want_part = in_progress;
    }
}

fn percentile(v: &[f64], p: f64) -> f64 {
    let mut s = v.to_vec();
    s.sort_by(|a, b| a.partial_cmp(b).unwrap());
    s[((s.len() - 1) as f64 * p).round() as usize]
}

/// Phase 5 acceptance (weeks 61-72): 1080p over SRT (through a shield: segments pushed to it and the bucket) and
/// RTMP (no shield: the bucket only), played as LL-HLS through the edge with glass-to-glass latency under 5 s; LL-DASH
/// chunked delivery; wrong keys refused; each session's recording committed and playable within 60 s of the end.
/// `TESSERA_LIVE_TEST_SIZE` (default 1920x1080) and `_SECONDS` (default 20) shrink it for slow CI.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn live_ll_hls_latency_and_recording_over_srt_and_rtmp() {
    if std::process::Command::new("ffmpeg").arg("-version").output().is_err() {
        eprintln!("SKIPPED: ffmpeg not available");
        return;
    }
    let size = std::env::var("TESSERA_LIVE_TEST_SIZE").unwrap_or_else(|_| "1920x1080".into());
    let seconds: u32 = std::env::var("TESSERA_LIVE_TEST_SECONDS").ok().and_then(|v| v.parse().ok()).unwrap_or(20);
    // One region with a one-node shield; the RTMP worker below runs without one.
    let shield_l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let shield_url = format!("http://{}", shield_l.local_addr().unwrap());
    let config = ApiConfig {
        regions: tessera_core::region::Regions::parse("local=local-1", Some("local")).unwrap(),
        shields: [("local".to_string(), tessera_api::ShieldCluster { urls: vec![shield_url.clone()], key: Some(SHIELD_KEY.into()) })].into_iter().collect(),
        ..Default::default()
    };
    let Some((env, _, _)) = Env::build_config(true, Mode::Inline, test_media(), config).await else { return };
    {
        use tessera_shield::{ConnectorOrigin, Node, Ring, Shield, ShieldConfig};
        let origin = ConnectorOrigin::new("", env.state.keys.clone(), Duration::from_secs(5)).with_db(env.t.db.clone());
        let shield = Shield::new(ShieldConfig { ram_bytes: 512 << 20, ..Default::default() }, Arc::new(origin)).unwrap();
        let node = Arc::new(Node::new(shield, Arc::new(Ring::single("s1", &shield_url)), Some(SHIELD_KEY.into())));
        shield_l.set_nonblocking(true).unwrap();
        let l = tokio::net::TcpListener::from_std(shield_l).unwrap();
        tokio::spawn(async move { axum::serve(l, tessera_shield::node::router(node)).await.unwrap() });
    }
    let a = env.tenant("a").await;
    live_on(&env, &a, true).await;
    let dir = tempfile::tempdir().unwrap();
    let conn = env.active_fs_connection(&a, dir.path()).await;
    let (s, v) = new_live(&env, &a, json!({"name": "acceptance", "connection_id": conn, "dvr_window_s": 600})).await;
    assert_eq!(s, StatusCode::CREATED, "{v}");
    let (id, key, pid) = (v["id"].as_str().unwrap().to_string(), v["stream_key"].as_str().unwrap().to_string(), v["playback_id"].as_str().unwrap().to_string());
    let shielded = live_worker(&env.state, "live-shielded").await;
    let plain_state = AppState::new(env.t.db.clone(), env.state.keys.clone(), ApiConfig { dev_mode: true, edge_key: env.state.config.edge_key.clone(), ..Default::default() }, None);
    let plain = live_worker(&plain_state, "live-plain").await;
    let shield_edge = serve_edge(&env).await;
    let plain_edge = {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", l.local_addr().unwrap());
        let app = tessera_api::edge::router(plain_state.clone());
        tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
        base
    };
    // Wrong keys are refused at the handshake (SRT) and at publish (RTMP); nothing starts.
    let (ok, _) = live_push("320x240", 2, &srt_out(shielded.srt.unwrap(), "lk_0000000000000000000000000000000000000000")).await;
    assert!(!ok, "a wrong SRT key is refused");
    let (ok, err) = live_push("320x240", 2, &rtmp_out(plain.rtmp.unwrap(), "lk_0000000000000000000000000000000000000000")).await;
    assert!(!ok && err.contains("unknown stream key"), "{err}");
    let (_, _, v) = env.call(Some(&a), Method::GET, &format!("/v1/live-streams/{id}"), None, None).await;
    assert_eq!(v["sessions"].as_array().unwrap().len(), 0);

    let mut report = vec![];
    for (protocol, out, edge) in [("srt", srt_out(shielded.srt.unwrap(), &key), &shield_edge), ("rtmp", rtmp_out(plain.rtmp.unwrap(), &key), &plain_edge)] {
        let start_ms = tessera_live::pipeline::now_ms() as f64;
        let sz = size.clone();
        let push = tokio::spawn(async move {
            let r = live_push(&sz, seconds, &out).await;
            (r, Instant::now())
        });
        // The player starts once this session is the stream's newest (edge caches hold a target for 1 s).
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            let (_, _, v) = env.call(Some(&a), Method::GET, &format!("/v1/live-streams/{id}"), None, None).await;
            if v["current_session"]["protocol"] == protocol {
                break;
            }
            assert!(Instant::now() < deadline, "{protocol}: no session: {v:#}");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        tokio::time::sleep(Duration::from_millis(1100)).await;
        let run = ll_player(edge.clone(), pid.clone(), start_ms, Instant::now() + Duration::from_secs(seconds as u64 + 60)).await;
        let ((ok, err), ended) = push.await.unwrap();
        assert!(ok, "{protocol} push failed: {err}");
        // The recording: a committed revision of a new asset.
        let (session, recorded_in) = loop {
            let (_, _, v) = env.call(Some(&a), Method::GET, &format!("/v1/live-streams/{id}"), None, None).await;
            let s = v["sessions"][0].clone();
            if s["recording"]["state"] == "ready" && s["protocol"] == protocol {
                break (s, ended.elapsed());
            }
            assert_ne!(s["recording"]["state"], "failed", "{v:#}");
            assert!(ended.elapsed() < Duration::from_secs(60), "{protocol}: no recording within 60 s: {v:#}");
            tokio::time::sleep(Duration::from_millis(100)).await;
        };
        let asset = session["recording"]["asset_id"].as_str().unwrap().to_string();
        let rev = session["recording"]["revision_id"].as_str().unwrap().to_string();
        let (s, _, av) = env.call(Some(&a), Method::GET, &format!("/v1/assets/{asset}"), None, None).await;
        assert_eq!((s, av["current_revision_id"].as_str()), (StatusCode::OK, Some(rev.as_str())), "{av:#}");
        let folder = dir.path().join("tessera").join(&asset).join(&rev);
        assert!(folder.join("tessera.json").exists() && folder.join("hls/master.m3u8").exists());
        assert!(walk(&folder).iter().all(|p| !p.contains("part_")), "parts are deleted after the session");
        let rung = ["1080p", "720p", "480p"].into_iter().find(|r| folder.join(format!("hls/{r}/media.m3u8")).exists()).unwrap();
        let top = format!("{}", folder.join(format!("hls/{rung}/media.m3u8")).display());
        let frames = tokio::task::spawn_blocking(move || ffprobe_frames(&top)).await.unwrap();
        let expected = seconds as f64 * 30.0;
        assert!((frames as f64 - expected).abs() <= expected * 0.05, "{protocol}: {frames} frames for {seconds} s");
        // The recording plays through the edge like any asset.
        let (s, _, p) = env.call(Some(&a), Method::POST, "/v1/playback-ids", Some(json!({"asset_id": asset, "policy": "public"})), None).await;
        assert_eq!(s, StatusCode::CREATED, "{p}");
        let (st, master) = http_text(&format!("{shield_edge}/{}.m3u8", p["id"].as_str().unwrap())).await;
        assert!(st == 200 && master.contains("RESOLUTION="), "{st} {master}");
        // Steady state (after the first 4 s of media): glass-to-glass under 5 s.
        let steady: Vec<f64> = run.latencies_ms.iter().copied().skip(8).collect();
        assert!(steady.len() as f64 >= (seconds as f64 - 8.0) * 2.0 * 0.8, "{protocol}: saw {} parts: {run:?}", steady.len());
        let (p50, p95, max) = (percentile(&steady, 0.5), percentile(&steady, 0.95), percentile(&steady, 1.0));
        assert!(p95 < 5000.0, "{protocol}: p95 glass-to-glass {p95:.0} ms");
        assert!(run.dash_chunked_ok, "{protocol}: LL-DASH chunked segment");
        report.push(format!(
            "{protocol} {size}: part availability latency p50 {p50:.0} ms, p95 {p95:.0} ms, max {max:.0} ms ({} parts; +PART-HOLD-BACK 1.5 s for a player: p50 {:.0} ms); the player's first part {:.0} ms after the encoder started; recording ready {:.1} s after the encoder stopped, {frames} frames",
            steady.len(), p50 + 1500.0, run.first_part_ms.unwrap_or(0.0), recorded_in.as_secs_f64()
        ));
    }
    for r in &report {
        eprintln!("LIVE ACCEPTANCE {r}");
    }
    let (_, _, v) = env.call(Some(&a), Method::GET, &format!("/v1/live-streams/{id}"), None, None).await;
    assert_eq!((v["state"].as_str(), v["sessions"].as_array().unwrap().len()), (Some("ended"), 2), "{v:#}");
    drop((shielded, plain));
    env.t.cleanup().await;
}

// ---- Phase 5: live clipping ----

async fn live_clip(env: &Env, t: &Tenant, stream: &str, body: Value) -> (StatusCode, Value) {
    let (s, _, v) = env.call(Some(t), Method::POST, &format!("/v1/live-streams/{stream}/clips"), Some(body), None).await;
    (s, v)
}

/// The flags (403), validation, `record: false` and a stream with no session (409), tenant isolation; no ffmpeg.
#[tokio::test]
async fn live_clips_flags_validation_and_isolation() {
    let Some(env) = Env::new(true).await else { return };
    let (a, b) = (env.tenant("a").await, env.tenant("b").await);
    let nil = uuid::Uuid::nil();
    let calls = |stream: String| {
        [
            (Method::POST, format!("/v1/live-streams/{stream}/clips"), Some(json!({"last_s": 10}))),
            (Method::GET, format!("/v1/live-streams/{stream}/clips"), None),
            (Method::POST, format!("/v1/assets/{nil}/highlights"), Some(json!({"queries": ["goal"]}))),
        ]
    };
    for (m, p, body) in calls(nil.to_string()) {
        let (s, _, v) = env.call(Some(&a), m, &p, body, None).await;
        assert_eq!((s, v["code"].as_str()), (StatusCode::FORBIDDEN, Some("feature.not_enabled")), "{p}: {v}");
    }
    // Live on, clips off: still 403 (semantic_clips); highlights also need ai_index.
    live_on(&env, &a, true).await;
    let (s, v) = live_clip(&env, &a, &nil.to_string(), json!({"last_s": 10})).await;
    assert_eq!((s, v["feature"].as_str()), (StatusCode::FORBIDDEN, Some("semantic_clips")), "{v}");
    clips_on(&env, &a, true).await;
    let (s, _, v) = env.call(Some(&a), Method::POST, &format!("/v1/assets/{nil}/highlights"), Some(json!({"queries": ["goal"]})), None).await;
    assert_eq!((s, v["feature"].as_str()), (StatusCode::FORBIDDEN, Some("ai_index")), "{v}");
    ai_on(&env, &a).await;
    let (s, _, v) = env.call(Some(&a), Method::POST, &format!("/v1/assets/{nil}/highlights"), Some(json!({"queries": []})), None).await;
    assert_eq!((s, v["errors"][0]["field"].as_str()), (StatusCode::UNPROCESSABLE_ENTITY, Some("queries")), "{v}");
    let (s, _, _) = env.call(Some(&a), Method::POST, &format!("/v1/assets/{nil}/highlights"), Some(json!({"queries": ["goal"]})), None).await;
    assert_eq!(s, StatusCode::NOT_FOUND);

    let dir = tempfile::tempdir().unwrap();
    let conn = env.active_fs_connection(&a, dir.path()).await;
    let (_, v) = new_live(&env, &a, json!({"name": "match", "connection_id": conn})).await;
    let id = v["id"].as_str().unwrap().to_string();
    let (s, v) = live_clip(&env, &a, &id, json!({"last_s": 10})).await;
    assert_eq!((s, v["code"].as_str()), (StatusCode::CONFLICT, Some("live_clip.not_live")), "{v}");
    for (body, field) in [
        (json!({}), "start"),
        (json!({"last_s": 10, "end_offset_s": 0}), "end"),
        (json!({"start": "yesterday"}), "start"),
        (json!({"start_offset_s": 5}), "start_offset_s"),
        (json!({"last_s": 4000}), "last_s"),
        (json!({"last_s": 5, "allowed_origins": ["nope"]}), "allowed_origins"),
    ] {
        let (s, v) = live_clip(&env, &a, &id, body.clone()).await;
        assert_eq!((s, v["code"].as_str(), v["errors"][0]["field"].as_str()), (StatusCode::UNPROCESSABLE_ENTITY, Some("live_clip.invalid"), Some(field)), "{body}: {v}");
    }
    let (_, v) = new_live(&env, &a, json!({"name": "unrecorded", "connection_id": conn, "record": false})).await;
    let (s, v) = live_clip(&env, &a, v["id"].as_str().unwrap(), json!({"last_s": 10})).await;
    assert_eq!((s, v["code"].as_str()), (StatusCode::CONFLICT, Some("live_clip.not_recorded")), "{v}");
    let (s, _, v) = env.call(Some(&a), Method::GET, &format!("/v1/live-streams/{id}/clips"), None, None).await;
    assert_eq!((s, v["data"].as_array().map(Vec::len)), (StatusCode::OK, Some(0)), "{v}");
    // b, with every flag on, sees nothing of a's stream.
    live_on(&env, &b, true).await;
    clips_on(&env, &b, true).await;
    let (s, _) = live_clip(&env, &b, &id, json!({"last_s": 10})).await;
    assert_eq!(s, StatusCode::NOT_FOUND);
    assert_eq!(env.call(Some(&b), Method::GET, &format!("/v1/live-streams/{id}/clips"), None, None).await.0, StatusCode::NOT_FOUND);
    env.t.cleanup().await;
}

/// The edge's media playlist of a clip's top rendition, through its master playlist.
async fn clip_media(edge: &str, pid: &str) -> String {
    let (st, master) = http_text(&format!("{edge}/{pid}.m3u8")).await;
    assert_eq!(st, 200, "{master}");
    let line = master.lines().find(|l| l.contains("/hls/") && !l.starts_with('#')).unwrap();
    let (st, media) = http_text(&format!("{edge}{line}")).await;
    assert_eq!(st, 200, "{media}");
    media
}

/// Phase 5 acceptance (weeks 79-84): "Clip from a live stream within 30 s of the moment". At a moment T of an RTMP
/// stream a clip of [T-10 s, T] is requested by wall clock; it plays through the edge (ffprobe frames) and the time
/// from T to playable is measured. The clip keeps playing after the recording commits, on the same objects. Also:
/// offsets from the live edge, a range outside the DVR window, tenant isolation and the clip's segment scope, a
/// clip of the recording, and highlights of the indexed recording (fake embedder, sidecar transcript).
/// `TESSERA_LIVE_TEST_SIZE` (default 320x240) sets the encoder's size.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn live_clip_within_30s_of_the_moment_and_after_the_recording() {
    if std::process::Command::new("ffmpeg").arg("-version").output().is_err() {
        eprintln!("SKIPPED: ffmpeg not available");
        return;
    }
    let size = std::env::var("TESSERA_LIVE_TEST_SIZE").unwrap_or_else(|_| "320x240".into());
    let Some(env) = ai_env().await else { return };
    let (a, b) = (env.tenant("a").await, env.tenant("b").await);
    for t in [&a, &b] {
        live_on(&env, t, true).await;
        clips_on(&env, t, true).await;
    }
    ai_on(&env, &a).await;
    let dir = tempfile::tempdir().unwrap();
    let conn = env.active_fs_connection(&a, dir.path()).await;
    let (s, v) = new_live(&env, &a, json!({"name": "launch", "connection_id": conn, "ladder": ["480p"], "dvr_window_s": 30})).await;
    assert_eq!(s, StatusCode::CREATED, "{v}");
    let (id, key) = (v["id"].as_str().unwrap().to_string(), v["stream_key"].as_str().unwrap().to_string());
    let worker = live_worker(&env.state, "live-clips").await;
    let edge = serve_edge(&env).await;
    let out = rtmp_out(worker.rtmp.unwrap(), &key);
    let sz = size.clone();
    let push = tokio::spawn(async move {
        let r = live_push(&sz, 28, &out).await;
        (r, Instant::now())
    });
    let deadline = Instant::now() + Duration::from_secs(30);
    let session = loop {
        let (_, _, v) = env.call(Some(&a), Method::GET, &format!("/v1/live-streams/{id}"), None, None).await;
        if v["current_session"]["state"] == "live" {
            break v["current_session"].clone();
        }
        assert!(Instant::now() < deadline, "never live: {v:#}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    let sid = session["id"].as_str().unwrap().to_string();
    let asset = session["recording"]["asset_id"].as_str().unwrap().to_string();
    let rev = session["recording"]["revision_id"].as_str().unwrap().to_string();
    // The recording's transcript sidecar (`<source>.vtt`), on the recording's timeline.
    let side = dir.path().join("live").join(&id);
    std::fs::create_dir_all(&side).unwrap();
    std::fs::write(side.join(format!("{sid}.vtt")), "WEBVTT\n\n00:00:02.200 --> 00:00:03.800\nthe rocket rolls out to the launch pad\n\n00:00:14.200 --> 00:00:15.800\nthe crowd cheers as the engines ignite\n").unwrap();
    // Let 14 s of media build up.
    tokio::time::sleep(Duration::from_secs(14)).await;

    // The moment T: clip [T-10 s, T] by wall clock.
    let t_ms = tessera_live::pipeline::now_ms();
    let moment = Instant::now();
    let iso = tessera_live::manifest::iso_time;
    let (s, clip) = live_clip(&env, &a, &id, json!({"start": iso(t_ms - 10_000), "end": iso(t_ms), "title": "liftoff"})).await;
    let answered = moment.elapsed();
    assert_eq!(s, StatusCode::CREATED, "{clip:#}");
    let pid = clip["playback_id"].as_str().unwrap().to_string();
    let url = format!("{edge}/{pid}.m3u8");
    let frames = tokio::task::spawn_blocking(move || ffprobe_frames(&url)).await.unwrap();
    let playable = moment.elapsed();
    let dur = clip["duration_s"].as_f64().unwrap();
    assert!(playable < Duration::from_secs(30), "clip playable {playable:?} after the moment");
    assert_eq!(frames, (dur * 30.0).round() as u64, "{clip:#}");
    assert!((10.0..=14.1).contains(&dur) && clip["segments"].as_i64().unwrap() >= 5, "{clip:#}");
    assert_eq!((clip["asset_id"].as_str(), clip["revision_id"].as_str(), clip["live_stream_id"].as_str()), (Some(asset.as_str()), Some(rev.as_str()), Some(id.as_str())));
    assert_eq!((clip["source"]["kind"].as_str(), clip["source"]["session_id"].as_str(), clip["title"].as_str()), (Some("live"), Some(sid.as_str()), Some("liftoff")), "{clip:#}");
    let snapped = |k: &str| time::OffsetDateTime::parse(clip["source"]["wallclock"][k].as_str().unwrap(), &time::format_description::well_known::Rfc3339).unwrap();
    let ms = |t: time::OffsetDateTime| (t.unix_timestamp_nanos() / 1_000_000) as i64;
    assert!(ms(snapped("start")) <= t_ms - 10_000 && ms(snapped("end")) >= t_ms, "the snapped range holds [T-10 s, T]: {clip:#}");
    let url = format!("{edge}/{pid}.mpd");
    assert_eq!(tokio::task::spawn_blocking(move || ffprobe_frames(&url)).await.unwrap(), frames, "the DASH clip");
    let media = clip_media(&edge, &pid).await;
    assert!(media.contains("#EXT-X-ENDLIST") && !media.contains("DISCONTINUITY"), "a VOD playlist: {media}");
    // The clip's playback id reads only its segments.
    let seg = media.lines().find(|l| l.contains("/cmaf/") && !l.starts_with('#')).unwrap();
    let first_n: u32 = seg.split("seg_").nth(1).unwrap()[..5].parse().unwrap();
    assert!(first_n > 0, "{media}");
    let outside = seg.replace(&format!("seg_{first_n:05}"), "seg_00000");
    assert_eq!(reqwest::get(format!("{edge}{outside}")).await.unwrap().status().as_u16(), 403);
    assert_eq!(reqwest::get(format!("{edge}{seg}")).await.unwrap().status().as_u16(), 200);

    // From the live edge, and the errors.
    let (s, last) = live_clip(&env, &a, &id, json!({"last_s": 4})).await;
    assert_eq!(s, StatusCode::CREATED, "{last:#}");
    assert!(last["duration_s"].as_f64().unwrap() >= 4.0 && last["source"]["waited_ms"].as_u64().unwrap() < 2000, "{last:#}");
    let (s, v) = live_clip(&env, &a, &id, json!({"start": iso(t_ms - 300_000), "end": iso(t_ms - 290_000)})).await;
    assert_eq!((s, v["code"].as_str(), v["dvr_window"]["dvr_window_s"].as_i64()), (StatusCode::UNPROCESSABLE_ENTITY, Some("live_clip.outside_dvr_window"), Some(30)), "{v}");
    let (s, v) = live_clip(&env, &a, &id, json!({"start": iso(t_ms), "end": iso(t_ms + 120_000)})).await;
    assert_eq!((s, v["errors"][0]["field"].as_str()), (StatusCode::UNPROCESSABLE_ENTITY, Some("end")), "{v}");
    // Isolation: b cannot clip a's stream or see a's clip.
    assert_eq!(live_clip(&env, &b, &id, json!({"last_s": 4})).await.0, StatusCode::NOT_FOUND);
    assert_eq!(env.call(Some(&b), Method::GET, &format!("/v1/clips/{}", clip["id"].as_str().unwrap()), None, None).await.0, StatusCode::NOT_FOUND);
    let (_, _, listed) = env.call(Some(&a), Method::GET, &format!("/v1/live-streams/{id}/clips"), None, None).await;
    assert_eq!(listed["data"].as_array().unwrap().len(), 2, "{listed:#}");

    // The stream ends; the recording commits; the clip still plays, from the same objects.
    let ((ok, err), _) = push.await.unwrap();
    assert!(ok, "push failed: {err}");
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let (_, _, v) = env.call(Some(&a), Method::GET, &format!("/v1/live-streams/{id}"), None, None).await;
        if v["sessions"][0]["recording"]["state"] == "ready" {
            break;
        }
        assert_ne!(v["sessions"][0]["recording"]["state"], "failed", "{v:#}");
        assert!(Instant::now() < deadline, "no recording: {v:#}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    tokio::time::sleep(Duration::from_millis(5200)).await;
    let url = format!("{edge}/{pid}.m3u8");
    assert_eq!(tokio::task::spawn_blocking(move || ffprobe_frames(&url)).await.unwrap(), frames, "the clip after the recording committed");
    let paths = |m: &str| m.lines().map(|l| l.split('?').next().unwrap().to_string()).collect::<Vec<_>>();
    assert_eq!(paths(&clip_media(&edge, &pid).await), paths(&media), "the same segments");
    let (_, _, got) = env.call(Some(&a), Method::GET, &format!("/v1/clips/{}", clip["id"].as_str().unwrap()), None, None).await;
    assert_eq!((got["state"].as_str(), got["revision_id"].as_str()), (Some("ready"), Some(rev.as_str())), "{got:#}");
    // The live clip's times are the recording's: a clip of the recording over them snaps to the same range.
    let (s, same) = new_clip(&env, &a, &asset, json!({"start_s": clip["start_s"], "end_s": clip["end_s"]})).await;
    assert_eq!(s, StatusCode::CREATED, "{same:#}");
    assert!(approx(&same["start_s"], clip["start_s"].as_f64().unwrap()) && same["segments"] == clip["segments"], "{same:#}\n{clip:#}");
    // Recorded: the same endpoint clips the recording.
    let (s, rec) = live_clip(&env, &a, &id, json!({"start": iso(t_ms - 6_000), "end": iso(t_ms - 2_000)})).await;
    assert_eq!((s, rec["source"]["recorded"].as_bool()), (StatusCode::CREATED, Some(true)), "{rec:#}");
    assert!(rec["start_s"].as_f64().unwrap() >= clip["start_s"].as_f64().unwrap() && rec["duration_s"].as_f64().unwrap() >= 4.0, "{rec:#}");

    // Highlights of the indexed recording.
    let v = until_indexed(&env, &a, &asset).await;
    assert_eq!(v["ai_index"]["transcript_source"], "sidecar", "{v:#}");
    let (s, _, h) = env.call(Some(&a), Method::POST, &format!("/v1/assets/{asset}/highlights"), Some(json!({"queries": ["rocket launch pad", "crowd cheers"], "limit": 2, "mode": "keyword"})), None).await;
    assert_eq!((s, h["created"].as_u64()), (StatusCode::OK, Some(2)), "{h:#}");
    let data = h["data"].as_array().unwrap();
    assert!(data[0]["snippet"].as_str().unwrap().contains("rocket") && data[1]["snippet"].as_str().unwrap().contains("crowd"), "in time order: {h:#}");
    assert!(data[0]["start_s"].as_f64().unwrap() <= 2.2 && data[1]["end_s"].as_f64().unwrap() >= 15.8, "{h:#}");
    assert_eq!(data[0]["clip"]["source"]["kind"], "highlight");
    let hp = data[1]["clip"]["playback_id"].as_str().unwrap().to_string();
    let url = format!("{edge}/{hp}.m3u8");
    let hf = tokio::task::spawn_blocking(move || ffprobe_frames(&url)).await.unwrap();
    assert_eq!(hf, (data[1]["clip"]["duration_s"].as_f64().unwrap() * 30.0).round() as u64, "{h:#}");
    assert_eq!(env.call(Some(&b), Method::POST, &format!("/v1/assets/{asset}/highlights"), Some(json!({"queries": ["rocket"]})), None).await.0, StatusCode::FORBIDDEN, "b has no ai_index");
    ai_on(&env, &b).await;
    assert_eq!(env.call(Some(&b), Method::POST, &format!("/v1/assets/{asset}/highlights"), Some(json!({"queries": ["rocket"]})), None).await.0, StatusCode::NOT_FOUND);
    eprintln!(
        "LIVE CLIP ACCEPTANCE {size}: clip of [T-10 s, T] answered {:.2} s after T and played through the edge {:.2} s after T ({frames} frames, {dur:.1} s, {} segments); still plays after the recording committed",
        answered.as_secs_f64(), playable.as_secs_f64(), clip["segments"]
    );
    drop(worker);
    env.t.cleanup().await;
}
