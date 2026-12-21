//! Phase 1 acceptance: "No credentials, tokens or signed URLs appear in logs
//! (scanner in CI)". Captures every log line (DEBUG and up) while exercising the
//! secret-bearing paths, then scans for each secret. Its own test binary, so the
//! global log subscriber sees everything.

use std::io::Write;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::body::{Body, to_bytes};
use axum::http::{Method, Request, StatusCode};
use serde_json::{Value, json};
use tessera_api::{ApiConfig, AppState, admin, router};
use tessera_core::vault::{KeyWrapper, MasterKey};
use tessera_db::testing::TestDb;
use tessera_encode::probe::ProbeCommand;
use tessera_rangeproxy::ProxyConfig;
use tessera_workflow::{Deps, MediaConfig, Orchestrator};
use tower::ServiceExt;

#[derive(Clone, Default)]
struct Capture(Arc<Mutex<Vec<u8>>>);

impl Write for Capture {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

async fn call(app: &axum::Router, token: Option<&str>, method: Method, path: &str, body: Option<Value>) -> (StatusCode, Value) {
    let mut req = Request::builder().method(method).uri(path);
    if let Some(t) = token {
        req = req.header("authorization", t);
    }
    let req = match body {
        Some(b) => req.header("content-type", "application/json").body(Body::from(b.to_string())).unwrap(),
        None => req.body(Body::empty()).unwrap(),
    };
    let resp = app.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let bytes = to_bytes(resp.into_body(), usize::MAX).await.unwrap();
    (status, serde_json::from_slice(&bytes).unwrap_or(Value::Null))
}

#[tokio::test]
async fn logs_never_contain_secrets() {
    let capture = Capture::default();
    let writer = capture.clone();
    let _ = tracing_subscriber::fmt()
        // Debug everywhere, as an operator chasing a bug would run it, with the
        // pinned directives every Tessera binary appends.
        .with_env_filter(format!("debug,{}", tessera_connector::QUIET_SECRET_LOGGERS))
        .with_writer(move || writer.clone())
        .with_ansi(false)
        .try_init();

    let Some(t) = TestDb::create().await else { return };
    let master_b64 = MasterKey::generate_base64();
    let keys = KeyWrapper::Local(MasterKey::from_base64(&master_b64).unwrap());
    let deps = Arc::new(Deps {
        db: t.db.clone(),
        keys: keys.clone(),
        probe: ProbeCommand::default(),
        proxy: ProxyConfig::default(),
        worker_id: "log-scan".into(),
        media: MediaConfig::default(),
        region: None,
    });
    let state = AppState::new(
        t.db.clone(),
        keys.clone(),
        ApiConfig { dev_mode: true, ..Default::default() },
        Some(Orchestrator::Inline(deps)),
    );
    let app = router(state.clone());
    let edge = tessera_api::edge::router(state.clone());
    let created = admin::create_tenant(&t.owner, &keys, "scan").await.unwrap();
    let api_secret = created.secret.expose().to_string();
    let auth = format!("Bearer {}.{api_secret}", created.key_id);
    let mut secrets: Vec<(String, String)> = vec![
        ("API key secret".into(), api_secret.clone()),
        ("master key".into(), master_b64.clone()),
    ];

    // Storage credentials on a connection that fails (error paths log the most).
    let s3_key = "AKIALOGSCANKEYID0001".to_string();
    let s3_secret = "logscanSecretAccessKey/0123456789abcdefXYZ".to_string();
    secrets.push(("S3 access key id".into(), s3_key.clone()));
    secrets.push(("S3 secret key".into(), s3_secret.clone()));
    let (s, v) = call(&app, Some(&auth), Method::POST, "/v1/connections", Some(json!({
        "name": "dead", "provider": "s3_compatible", "bucket": "media", "endpoint": "http://127.0.0.1:9",
        "credentials": {"access_key_id": s3_key, "secret_access_key": s3_secret}
    }))).await;
    assert_eq!(s, StatusCode::CREATED, "{v}");
    let dead = v["id"].as_str().unwrap().to_string();

    // A media asset with signed playback through the edge.
    let dir = tempfile::tempdir().unwrap();
    let clip = dir.path().join("c.mp4");
    let ok = tokio::process::Command::new("ffmpeg")
        .args(["-v", "error", "-f", "lavfi", "-i", "testsrc2=size=320x240:rate=25:duration=4",
               "-f", "lavfi", "-i", "sine=duration=4", "-c:v", "libx264", "-preset", "ultrafast", "-c:a", "aac", "-shortest", "-y"])
        .arg(&clip)
        .status()
        .await
        .is_ok_and(|s| s.success());
    if !ok {
        eprintln!("SKIPPED: ffmpeg not available");
        return;
    }
    let (_, v) = call(&app, Some(&auth), Method::POST, "/v1/connections",
        Some(json!({"name": "fs", "provider": "fs", "path": dir.path().to_str().unwrap()}))).await;
    let conn = v["id"].as_str().unwrap().to_string();
    let deadline = Instant::now() + Duration::from_secs(120);
    for id in [&conn, &dead] {
        loop {
            let (_, v) = call(&app, Some(&auth), Method::GET, &format!("/v1/connections/{id}"), None).await;
            if v["state"] != "verifying" {
                break;
            }
            assert!(Instant::now() < deadline);
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
    let (_, v) = call(&app, Some(&auth), Method::POST, "/v1/assets", Some(json!({"connection_id": conn, "path": "c.mp4"}))).await;
    let asset = v["id"].as_str().unwrap().to_string();
    loop {
        let (_, v) = call(&app, Some(&auth), Method::GET, &format!("/v1/assets/{asset}"), None).await;
        if v["state"] == "committed" || v["state"] == "failed" {
            assert_eq!(v["state"], "committed", "{v:#}");
            break;
        }
        assert!(Instant::now() < deadline + Duration::from_secs(180));
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let (_, key) = call(&app, Some(&auth), Method::POST, "/v1/signing-keys", None).await;
    let private = key["private_key"].as_str().unwrap().to_string();
    secrets.push(("signing key".into(), private.clone()));
    let (_, pb) = call(&app, Some(&auth), Method::POST, "/v1/playback-ids", Some(json!({"asset_id": asset, "policy": "signed"}))).await;
    let pid = pb["id"].as_str().unwrap().to_string();
    let exp = time::OffsetDateTime::now_utc().unix_timestamp() + 600;
    let viewer = tessera_tokens::sign(&tessera_tokens::Claims { sub: pid.clone(), aud: "v".into(), exp }, key["id"].as_str().unwrap(), &private).unwrap();
    secrets.push(("viewer token".into(), viewer.clone()));
    let master = edge.clone().oneshot(Request::get(format!("/{pid}.m3u8?token={viewer}")).body(Body::empty()).unwrap()).await.unwrap();
    assert_eq!(master.status(), StatusCode::OK);
    let master = String::from_utf8(to_bytes(master.into_body(), usize::MAX).await.unwrap().to_vec()).unwrap();
    let derived = master.split("?t=").nth(1).unwrap().lines().next().unwrap().to_string();
    secrets.push(("derived segment token".into(), derived.clone()));
    let media_url = master.lines().find(|l| l.starts_with('/')).unwrap();
    let r = edge.clone().oneshot(Request::get(media_url).body(Body::empty()).unwrap()).await.unwrap();
    assert_eq!(r.status(), StatusCode::OK);
    // Rejected requests log too.
    let _ = edge.clone().oneshot(Request::get(format!("/{pid}.m3u8?token={viewer}x")).body(Body::empty()).unwrap()).await;

    // A tus upload URL carries a capability.
    let (_, up) = call(&app, Some(&auth), Method::POST, "/v1/uploads", Some(json!({"connection_id": conn, "filename": "u.bin", "size": 10}))).await;
    let url = up["url"].as_str().unwrap().to_string();
    let cap = url.split("?u=").nth(1).unwrap().to_string();
    secrets.push(("upload capability".into(), cap));
    let patch = Request::builder().method(Method::PATCH).uri(&url)
        .header("tus-resumable", "1.0.0").header("content-type", "application/offset+octet-stream").header("upload-offset", "0")
        .body(Body::from(vec![7u8; 10])).unwrap();
    let _ = app.clone().oneshot(patch).await.unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;

    let logs = String::from_utf8_lossy(&capture.0.lock().unwrap()).into_owned();
    assert!(logs.lines().count() > 20, "the capture saw too little to be meaningful:\n{logs}");
    let leaks: Vec<&str> = secrets
        .iter()
        .filter(|(_, v)| logs.contains(v.as_str()))
        .map(|(k, _)| k.as_str())
        .collect();
    if !leaks.is_empty() {
        let (_, v) = secrets.iter().find(|(k, _)| k == leaks[0]).unwrap();
        let line = logs.lines().find(|l| l.contains(v.as_str())).unwrap_or("");
        let redacted = line.replace(v.as_str(), "<SECRET>");
        panic!("secrets in logs: {leaks:?}; first line: {}", &redacted[..redacted.len().min(400)]);
    }
    assert!(!logs.contains("authorization:") && !logs.contains("Bearer "), "auth headers logged");
    t.cleanup().await;
}
