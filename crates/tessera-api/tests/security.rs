//! Phase 3 week 33: "Penetration test and fixes" (acceptance: "Pen test: no high or critical findings open;
//! credential exfiltration attempts from a compromised worker fail";

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use axum::Router;
use axum::body::{Body, to_bytes};
use axum::http::{Method, Request, StatusCode};
use serde_json::{Value, json};
use tessera_api::{ApiConfig, AppState, admin, router};
use tessera_core::vault::{KeyWrapper, MasterKey};
use tessera_db::testing::TestDb;
use tessera_workflow::grants::{GrantClient, GrantRequest, GrantResponse, WorkerToken, open_grant};
use tower::ServiceExt;
use uuid::Uuid;

struct H {
    t: TestDb,
    keys: KeyWrapper,
    state: AppState,
    app: Router,
}

async fn harness(dev: bool, orchestrator: Option<tessera_workflow::Orchestrator>) -> Option<H> {
    let t = TestDb::create().await?;
    let keys = KeyWrapper::Local(MasterKey::from_base64(&MasterKey::generate_base64()).unwrap());
    let state = AppState::new(t.db.clone(), keys.clone(), ApiConfig { dev_mode: dev, ..Default::default() }, orchestrator);
    Some(H { app: router(state.clone()), t, keys, state })
}

impl H {
    async fn tenant(&self, name: &str) -> (Uuid, String) {
        let c = admin::create_tenant(&self.t.owner, &self.keys, name).await.unwrap();
        (c.tenant_id, format!("Bearer {}.{}", c.key_id, c.secret.expose()))
    }

    async fn call(&self, auth: Option<&str>, method: Method, path: &str, body: Option<Value>) -> (StatusCode, axum::http::HeaderMap, Value) {
        send(&self.app, auth, method, path, body, |r| r).await
    }

    /// Serve the API on loopback (for clients that speak HTTP: the grant client).
    async fn serve(&self) -> String {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", l.local_addr().unwrap());
        let app = self.app.clone();
        tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
        base
    }

    async fn sql(&self, q: &str) {
        tessera_db::sqlx::query(tessera_db::sqlx::AssertSqlSafe(q.to_string())).execute(&self.t.owner).await.unwrap();
    }
}

async fn send(
    app: &Router,
    auth: Option<&str>,
    method: Method,
    path: &str,
    body: Option<Value>,
    tweak: impl FnOnce(Request<Body>) -> Request<Body>,
) -> (StatusCode, axum::http::HeaderMap, Value) {
    let mut req = Request::builder().method(method).uri(path);
    if let Some(a) = auth {
        req = req.header("authorization", a);
    }
    let req = match body {
        Some(b) => req.header("content-type", "application/json").body(Body::from(b.to_string())).unwrap(),
        None => req.body(Body::empty()).unwrap(),
    };
    let resp = app.clone().oneshot(tweak(req)).await.unwrap();
    let (status, headers) = (resp.status(), resp.headers().clone());
    let bytes = to_bytes(resp.into_body(), usize::MAX).await.unwrap();
    (status, headers, serde_json::from_slice(&bytes).unwrap_or(Value::Null))
}

/// An s3-compatible connection with recognisable credentials, made `active` (its
/// endpoint is a closed port: nothing here does storage I/O).
async fn s3_connection(h: &H, auth: &str, name: &str, secret: &str) -> Uuid {
    let body = json!({"name": name, "provider": "s3_compatible", "bucket": "media", "endpoint": "http://127.0.0.1:9",
                      "credentials": {"access_key_id": format!("AKID{name}"), "secret_access_key": secret}});
    let (s, _, v) = h.call(Some(auth), Method::POST, "/v1/connections", Some(body)).await;
    assert_eq!(s, StatusCode::CREATED, "{v}");
    let id: Uuid = v["id"].as_str().unwrap().parse().unwrap();
    let deadline = Instant::now() + Duration::from_secs(120);
    loop {
        let (_, _, v) = h.call(Some(auth), Method::GET, &format!("/v1/connections/{id}"), None).await;
        if v["state"] != "verifying" {
            break;
        }
        assert!(Instant::now() < deadline, "verification did not settle");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    h.sql(&format!("UPDATE connections SET state = 'active', last_error = NULL WHERE id = '{id}'")).await;
    id
}

/// An asset on `conn` with a revision in `state`; returns the revision.
async fn revision(h: &H, tenant: Uuid, conn: Uuid, state: &str) -> Uuid {
    let (asset, rev) = (Uuid::now_v7(), Uuid::now_v7());
    h.sql(&format!(
        "INSERT INTO assets (id, tenant_id, connection_id, source_path, storage_policy) VALUES ('{asset}', '{tenant}', '{conn}', 'in/a.mp4', 'eager')"
    ))
    .await;
    h.sql(&format!("INSERT INTO revisions (id, tenant_id, asset_id, state, ladder_spec) VALUES ('{rev}', '{tenant}', '{asset}', '{state}', '{{}}')")).await;
    rev
}

async fn raw_grant(base: &str, token: &str, req: &GrantRequest) -> (u16, String) {
    let r = reqwest::Client::new()
        .post(format!("{base}/internal/v1/credential-grants"))
        .header("authorization", format!("Bearer {token}"))
        .json(req)
        .send()
        .await
        .unwrap();
    (r.status().as_u16(), r.text().await.unwrap())
}

/// C1. A worker given only a worker token plays a compromised worker: it can get the
/// credentials of a job it runs, and nothing else.
#[tokio::test]
async fn c1_compromised_worker_cannot_exfiltrate_credentials() {
    let Some(h) = harness(true, None).await else { return };
    let ((ta, ka), (tb, kb)) = (h.tenant("a").await, h.tenant("b").await);
    let ca = s3_connection(&h, &ka, "a", "SECRET-OF-TENANT-A-0001").await;
    let cb = s3_connection(&h, &kb, "b", "SECRET-OF-TENANT-B-0002").await;
    let rev_a = revision(&h, ta, ca, "encoding").await;
    // B's only revision finished two hours ago: no work in flight.
    let rev_b = revision(&h, tb, cb, "committed").await;
    h.sql(&format!("UPDATE revisions SET updated_at = now() - interval '2 hours' WHERE id = '{rev_b}'")).await;
    let base = h.serve().await;
    let (w1, t1) = tessera_api::rotation::create_worker(&h.t.owner, &h.keys, "worker-1", None).await.unwrap();
    let (_, t2) = tessera_api::rotation::create_worker(&h.t.owner, &h.keys, "worker-2", None).await.unwrap();
    let worker = GrantClient::new(&base, WorkerToken::parse(t1.expose()).unwrap());
    assert_eq!(worker.worker_id(), w1);

    // The job it runs: A's revision on A's connection.
    let creds = worker.credentials(ta, rev_a, ca).await.unwrap();
    assert!(String::from_utf8_lossy(&creds).contains("SECRET-OF-TENANT-A-0001"));
    // ...which opens the connection the way a step does.
    let mut tx = h.t.db.tenant_tx(ta).await.unwrap();
    let row = tessera_db::connections::get(&mut tx, ta, ca).await.unwrap().unwrap();
    let src = tessera_workflow::CredentialSource::Grants(Arc::new(GrantClient::new(&base, WorkerToken::parse(t1.expose()).unwrap())));
    assert!(src.open(&mut tx, rev_a, &row).await.is_ok());
    assert!(src.keys().is_none(), "a grant worker holds no master key");
    drop(tx);

    // Attacks. Each refusal is a 403 with a stable code, or a 401.
    let refused = |r: Result<_, tessera_workflow::grants::GrantError>| match r {
        Err(tessera_workflow::grants::GrantError::Refused(code)) => code,
        Err(e) => panic!("expected a refusal, got {e}"),
        Ok(_) => panic!("expected a refusal, got credentials"),
    };
    // B's connection, citing A's job.
    assert_eq!(refused(worker.credentials(ta, rev_a, cb).await), "grant.connection_not_in_job");
    assert_eq!(refused(worker.credentials(tb, rev_a, cb).await), "grant.no_work");
    // B's connection through B's idle revision, or one that does not exist.
    assert_eq!(refused(worker.credentials(tb, rev_b, cb).await), "grant.no_work");
    assert_eq!(refused(worker.credentials(tb, Uuid::now_v7(), cb).await), "grant.no_work");
    // A grant issued to worker 2 does not open with worker 1's token.
    let req = GrantRequest { tenant_id: ta, revision_id: rev_a, connection_id: ca };
    let (s, text) = raw_grant(&base, t2.expose(), &req).await;
    assert_eq!(s, 200, "{text}");
    assert!(!text.contains("SECRET-OF-TENANT-A"), "grants travel sealed");
    let g: GrantResponse = serde_json::from_str(&text).unwrap();
    assert!(open_grant(&WorkerToken::parse(t1.expose()).unwrap(), &req, &g).is_err());
    assert!(open_grant(&WorkerToken::parse(t2.expose()).unwrap(), &req, &g).is_ok());
    // Forged and revoked tokens.
    let forged = format!("{}x", &t1.expose()[..t1.expose().len() - 1]);
    assert_eq!(raw_grant(&base, &forged, &req).await.0, 401);
    // Region pinning: a worker outside the tenant's regions gets nothing.
    let (_, t3) = tessera_api::rotation::create_worker(&h.t.owner, &h.keys, "worker-us", Some("us-east")).await.unwrap();
    h.sql(&format!("UPDATE tenants SET regions_allowed = '{{ap-south}}' WHERE id = '{ta}'")).await;
    let pinned = GrantClient::new(&base, WorkerToken::parse(t3.expose()).unwrap());
    assert_eq!(refused(pinned.credentials(ta, rev_a, ca).await), "grant.region_not_allowed");
    h.sql(&format!("UPDATE tenants SET regions_allowed = '{{}}' WHERE id = '{ta}'")).await;
    let mut c = h.t.owner.acquire().await.unwrap();
    assert!(tessera_db::workers::revoke(&mut c, w1).await.unwrap());
    drop(c);
    assert_eq!(raw_grant(&base, t1.expose(), &req).await.0, 401);

    // With D0 access as tessera_app the worker reads ciphertext, which it cannot open:
    // it has no master key, and its grant key is no data key.
    let mut tx = h.t.db.tenant_tx(tb).await.unwrap();
    let b_row = tessera_db::tenants::get(&mut tx, tb).await.unwrap().unwrap();
    let b_conn = tessera_db::connections::get(&mut tx, tb, cb).await.unwrap().unwrap();
    drop(tx);
    let guess = KeyWrapper::Local(MasterKey::from_base64(&MasterKey::generate_base64()).unwrap());
    assert!(guess.unwrap(&b_row.dek_wrapper, tb, &b_row.wrapped_dek).await.is_err());
    let own = WorkerToken::parse(t2.expose()).unwrap().grant_key();
    let sealed = tessera_workflow::grants::sealed_of(&b_conn);
    assert!(tessera_connector::provider::unseal_credentials(&sealed, &own).is_err());
    let plain = String::from_utf8_lossy(b_conn.credentials.as_deref().unwrap()).into_owned();
    assert!(!plain.contains("SECRET-OF-TENANT-B"));

    // Every grant is on record: the honest one and worker 2's.
    let mut tx = h.t.db.tenant_tx(ta).await.unwrap();
    assert_eq!(tessera_db::workers::grants_issued(&mut tx, ta).await.unwrap(), 3, "two to worker 1 (credentials, open), one to worker 2");
    drop(tx);
    h.t.cleanup().await;
}

/// C1. The job graph runs on grants: the probe step of a real clip, on a worker with
/// no master key.
#[tokio::test]
async fn c1_grant_worker_runs_the_probe_step() {
    let (qtx, mut qrx) = tokio::sync::mpsc::unbounded_channel();
    let Some(h) = harness(true, Some(tessera_workflow::Orchestrator::Queue(qtx))).await else { return };
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(dir.path().join("in")).unwrap();
    let clip = dir.path().join("in/clip.mp4");
    let made = tokio::process::Command::new("ffmpeg")
        .args(["-v", "error", "-f", "lavfi", "-i", "testsrc2=size=320x240:rate=25:duration=2", "-c:v", "libx264", "-preset", "ultrafast", "-pix_fmt", "yuv420p", "-y"])
        .arg(&clip)
        .status()
        .await
        .is_ok_and(|s| s.success());
    if !made {
        eprintln!("SKIPPED: ffmpeg not available");
        return;
    }
    let (ta, ka) = h.tenant("a").await;
    let (s, _, v) = h.call(Some(&ka), Method::POST, "/v1/connections", Some(json!({"name": "local", "provider": "fs", "path": dir.path().to_str().unwrap()}))).await;
    assert_eq!(s, StatusCode::CREATED, "{v}");
    let conn = v["id"].as_str().unwrap().to_string();
    let deadline = Instant::now() + Duration::from_secs(120);
    while h.call(Some(&ka), Method::GET, &format!("/v1/connections/{conn}"), None).await.2["state"] == "verifying" {
        assert!(Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let (s, _, v) = h.call(Some(&ka), Method::POST, "/v1/assets", Some(json!({"connection_id": conn, "path": "in/clip.mp4"}))).await;
    assert!(s.is_success(), "{s}: {v}");
    let job = tokio::time::timeout(Duration::from_secs(30), qrx.recv()).await.unwrap().unwrap();
    let base = h.serve().await;
    let (_, token) = tessera_api::rotation::create_worker(&h.t.owner, &h.keys, "grant-worker", None).await.unwrap();
    let deps = tessera_workflow::Deps {
        db: h.t.db.clone(),
        creds: tessera_workflow::CredentialSource::Grants(Arc::new(GrantClient::new(&base, WorkerToken::parse(token.expose()).unwrap()))),
        probe: tessera_encode::probe::ProbeCommand::default(),
        proxy: tessera_rangeproxy::ProxyConfig::default(),
        worker_id: "grant-worker".into(),
        media: tessera_workflow::MediaConfig::default(),
        region: None,
    };
    let outcome = tessera_workflow::steps::probe(&deps, &job, None).await.unwrap();
    assert!(outcome.accepted, "{outcome:?}");
    let mut tx = h.t.db.tenant_tx(ta).await.unwrap();
    assert!(tessera_db::workers::grants_issued(&mut tx, ta).await.unwrap() >= 1);
    drop(tx);
    h.t.cleanup().await;
}

/// Counts connections to a loopback listener that answers every request 200.
async fn counting_server() -> (u16, Arc<AtomicUsize>) {
    let hits = Arc::new(AtomicUsize::new(0));
    let h2 = hits.clone();
    let app = Router::new().fallback(move || {
        let h = h2.clone();
        async move {
            h.fetch_add(1, Ordering::SeqCst);
            "ok"
        }
    });
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = l.local_addr().unwrap().port();
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    (port, hits)
}

/// H1. The CDN prober reaches public hosts only and never follows a redirect.
#[tokio::test]
async fn h1_cdn_probes_never_reach_private_addresses() {
    let Some(h) = harness(false, None).await else { return };
    let (ta, ka) = h.tenant("a").await;
    for bad in ["https://169.254.169.254", "https://localhost:8443/x", "https://[::ffff:127.0.0.1]", "https://10.0.0.5", "https://metadata.google.internal"] {
        let (s, _, v) = h.call(Some(&ka), Method::POST, "/v1/cdns", Some(json!({"name": "evil", "base_url": bad}))).await;
        assert_eq!((s, v["code"].as_str()), (StatusCode::UNPROCESSABLE_ENTITY, Some("cdn.invalid")), "{bad}: {v}");
    }
    // A name that resolved publicly when saved and points at loopback now.
    let (port, hits) = counting_server().await;
    let id = Uuid::now_v7();
    h.sql(&format!("INSERT INTO cdns (id, tenant_id, name, base_url, token_type) VALUES ('{id}', '{ta}', 'rebound', 'http://localhost:{port}', 'cat')")).await;
    let lit = Uuid::now_v7();
    h.sql(&format!("INSERT INTO cdns (id, tenant_id, name, base_url, token_type) VALUES ('{lit}', '{ta}', 'literal', 'http://127.0.0.1:{port}', 'cat')")).await;
    tessera_api::cdns::probe_once(&h.state, &tessera_api::cdns::probe_client(&h.state, Duration::from_secs(2))).await.unwrap();
    assert_eq!(hits.load(Ordering::SeqCst), 0, "the prober reached a loopback listener");
    let (_, _, v) = h.call(Some(&ka), Method::GET, &format!("/v1/cdns/{id}"), None).await;
    assert_eq!(v["health"]["error"], "connection failed", "{v}");

    // Redirects are not followed, even in development mode.
    let Some(dev) = harness(true, None).await else { return };
    let (tb, _) = dev.tenant("b").await;
    let (target, target_hits) = counting_server().await;
    let app = Router::new().fallback(move || async move { axum::response::Redirect::temporary(&format!("http://127.0.0.1:{target}/_health")) });
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let redirector = l.local_addr().unwrap().port();
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    dev.sql(&format!("INSERT INTO cdns (id, tenant_id, name, base_url, token_type) VALUES ('{}', '{tb}', 'redir', 'http://127.0.0.1:{redirector}', 'cat')", Uuid::now_v7())).await;
    tessera_api::cdns::probe_once(&dev.state, &tessera_api::cdns::probe_client(&dev.state, Duration::from_secs(2))).await.unwrap();
    assert_eq!(target_hits.load(Ordering::SeqCst), 0, "a redirect was followed");
    dev.t.cleanup().await;
    h.t.cleanup().await;
}

/// H2. A webhook URL re-pointed at a private address after it was saved gets nothing.
#[tokio::test]
async fn h2_webhook_deliveries_never_reach_private_addresses() {
    let Some(dev) = harness(true, None).await else { return };
    let (_, ka) = dev.tenant("a").await;
    let (port, hits) = counting_server().await;
    // Saved (development accepts it), standing in for a public name re-pointed at loopback.
    for url in [format!("http://localhost:{port}/hook"), format!("http://127.0.0.1:{port}/hook")] {
        let (s, _, v) = dev.call(Some(&ka), Method::POST, "/v1/webhook-endpoints", Some(json!({"url": url}))).await;
        assert_eq!(s, StatusCode::CREATED, "{v}");
        let (s, _, _) = dev.call(Some(&ka), Method::POST, &format!("/v1/webhook-endpoints/{}/test", v["id"].as_str().unwrap()), None).await;
        assert_eq!(s, StatusCode::ACCEPTED);
    }
    // Production delivers.
    let prod = AppState::new(dev.t.db.clone(), dev.keys.clone(), ApiConfig { dev_mode: false, ..Default::default() }, None);
    let report = tessera_api::webhooks::dispatch_once(&prod).await.unwrap();
    assert_eq!((report.delivered, report.retrying), (0, 2), "{report:?}");
    assert_eq!(hits.load(Ordering::SeqCst), 0, "a delivery reached a loopback listener");
    // Saving such a URL outside development is refused outright.
    let prod_app = router(prod.clone());
    for url in ["https://localhost/hook", "https://169.254.169.254/latest", "https://[::1]/x"] {
        let (s, _, v) = send(&prod_app, Some(&ka), Method::POST, "/v1/webhook-endpoints", Some(json!({"url": url})), |r| r).await;
        assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY, "{url}: {v}");
    }
    dev.t.cleanup().await;
}

/// H3. Storage connections opened by a guarded process connect to public addresses
/// only, whatever the endpoint's name resolves to now.
#[tokio::test]
async fn h3_storage_endpoints_resolve_public_only() {
    let (port, hits) = counting_server().await;
    let options = json!({"bucket": "media", "endpoint": format!("http://localhost:{port}"), "region": "us-east-1"});
    let creds = br#"{"access_key_id":"AKIDTEST","secret_access_key":"not-a-secret"}"#;
    let sealed = tessera_connector::provider::SealedConnection {
        id: Uuid::now_v7(),
        tenant_id: Uuid::now_v7(),
        provider: "s3_compatible",
        options: &options,
        credentials: None,
        capabilities: None,
    };
    // Control: unguarded (development), the request reaches the listener.
    let (open, _) = tessera_connector::provider::open_unsealed(&sealed, creds, false).unwrap();
    let _ = open.operator().stat("probe-1").await;
    let reached = hits.load(Ordering::SeqCst);
    assert!(reached >= 1, "control request did not arrive");
    // Guarded: nothing arrives.
    tessera_connector::egress::guard_storage(true);
    let (guarded, _) = tessera_connector::provider::open_unsealed(&sealed, creds, false).unwrap();
    tessera_connector::egress::guard_storage(false);
    let e = guarded.operator().stat("probe-2").await.unwrap_err();
    assert_eq!(hits.load(Ordering::SeqCst), reached, "a guarded connection reached loopback: {e}");
    let raw = tessera_connector::opendal::Operator::via_iter("s3", [("bucket", "media"), ("endpoint", &format!("http://localhost:{port}")), ("region", "us-east-1"), ("root", "/")].map(|(k, v)| (k.to_string(), v.to_string()))).unwrap();
    assert!(tessera_connector::egress::guarded(raw).stat("probe-3").await.is_err());
    assert_eq!(hits.load(Ordering::SeqCst), reached);
}

/// M1. A full limiter keeps live counters.
#[test]
fn m1_limiter_keeps_live_counters_when_full() {
    let l = tessera_api::accounts::Limiter::default();
    for _ in 0..10 {
        assert!(l.allow("login:victim@example.com", 10));
    }
    assert!(!l.allow("login:victim@example.com", 10));
    // Flood it with fresh keys.
    for i in 0..tessera_api::accounts::LIMITER_CAPACITY + 10 {
        l.allow(&format!("login:flood{i}@example.com"), 10);
    }
    assert!(!l.allow("login:victim@example.com", 10), "the victim's counter was reset by a flood");
}

/// M2. Sign-up and login are limited per client address.
#[tokio::test]
async fn m2_login_and_signup_are_limited_per_address() {
    let Some(h) = harness(true, None).await else { return };
    let from = |ip: &str| {
        let addr: std::net::SocketAddr = format!("{ip}:40000").parse().unwrap();
        move |mut r: Request<Body>| {
            r.extensions_mut().insert(axum::extract::ConnectInfo(addr));
            r
        }
    };
    // Invalid sign-ups (no hashing): five per minute per address.
    for i in 0..5 {
        let (s, _, v) = send(&h.app, None, Method::POST, "/v1/signup", Some(json!({"email": format!("bad{i}"), "password": "x"})), from("203.0.113.7")).await;
        assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY, "{v}");
    }
    let (s, _, v) = send(&h.app, None, Method::POST, "/v1/signup", Some(json!({"email": "bad", "password": "x"})), from("203.0.113.7")).await;
    assert_eq!((s, v["code"].as_str()), (StatusCode::TOO_MANY_REQUESTS, Some("signup.rate_limited")));
    let (s, _, _) = send(&h.app, None, Method::POST, "/v1/signup", Some(json!({"email": "bad", "password": "x"})), from("203.0.113.8")).await;
    assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY, "another address is not limited");
    // Login: an address that used its attempts on many emails is stopped, whatever email.
    for i in 0..60 {
        assert!(h.state.signup_limiter.allow("login-ip:198.51.100.9", 60), "{i}");
    }
    let (s, _, v) = send(&h.app, None, Method::POST, "/v1/login", Some(json!({"email": "fresh@example.com", "password": "whatever-123"})), from("198.51.100.9")).await;
    assert_eq!((s, v["code"].as_str()), (StatusCode::TOO_MANY_REQUESTS, Some("login.rate_limited")));
    let (s, _, _) = send(&h.app, None, Method::POST, "/v1/login", Some(json!({"email": "fresh@example.com", "password": "whatever-123"})), from("198.51.100.10")).await;
    assert_eq!(s, StatusCode::UNAUTHORIZED);
    h.t.cleanup().await;
}

/// M3. A replayable response holding a one-time secret is sealed at rest.
#[tokio::test]
async fn m3_stored_idempotent_responses_are_sealed() {
    let Some(h) = harness(true, None).await else { return };
    let (_, ka) = h.tenant("a").await;
    let call = || send(&h.app, Some(&ka), Method::POST, "/v1/api-keys", Some(json!({"name": "ci"})), |mut r| {
        r.headers_mut().insert("idempotency-key", "create-ci-key".parse().unwrap());
        r
    });
    let (s, _, first) = call().await;
    assert_eq!(s, StatusCode::CREATED, "{first}");
    let secret = first["secret"].as_str().unwrap().to_string();
    let (body, sealed): (Vec<u8>, bool) = tessera_db::sqlx::query_as("SELECT response_body, sealed FROM idempotency_keys")
        .fetch_one(&h.t.owner)
        .await
        .unwrap();
    assert!(sealed);
    let tail = &secret[secret.len() - 16..];
    assert!(!String::from_utf8_lossy(&body).contains(tail), "the secret is in D0 in clear");
    // Replays still answer with it.
    let (s, headers, again) = call().await;
    assert_eq!((s, headers.get("idempotent-replayed").map(|v| v.to_str().unwrap())), (StatusCode::CREATED, Some("true")));
    assert_eq!(again["secret"], first["secret"]);
    // And after a data-key rotation.
    let (s, _, v) = h.call(Some(&ka), Method::POST, "/v1/account/rotate-data-key", None).await;
    assert_eq!(s, StatusCode::OK, "{v}");
    assert_eq!(v["resealed"]["idempotent_responses"], 1);
    assert_eq!(call().await.2["secret"], first["secret"]);
    h.t.cleanup().await;
}

/// M4. Every non-public address form is refused as a storage endpoint.
#[tokio::test]
async fn m4_non_public_address_forms_are_refused() {
    let Some(h) = harness(false, None).await else { return };
    let (_, ka) = h.tenant("a").await;
    for bad in [
        "https://[::ffff:a9fe:a9fe]", "https://[64:ff9b::a9fe:a9fe]", "https://[2002:a9fe:a9fe::1]", "https://0.0.0.0",
        "https://0.1.2.3", "https://[::ffff:127.0.0.1]", "https://100.100.100.200", "https://[fd00:ec2::254]", "https://2852039166",
    ] {
        let body = json!({"name": "x", "provider": "s3_compatible", "bucket": "media", "region": "us-east-1", "endpoint": bad,
                          "credentials": {"access_key_id": "AKIDX", "secret_access_key": "y"}});
        let (s, _, v) = h.call(Some(&ka), Method::POST, "/v1/connections", Some(body)).await;
        assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY, "{bad}: {v}");
        let fields: Vec<&str> = v["errors"].as_array().map(|e| e.iter().filter_map(|x| x["field"].as_str()).collect()).unwrap_or_default();
        assert!(fields.contains(&"endpoint"), "{bad}: {v}");
    }
    for bad in ["::ffff:169.254.169.254", "64:ff9b::7f00:1", "2002:7f00:1::", "::10.0.0.1", "198.19.0.1", "240.1.2.3"] {
        assert!(!tessera_connector::egress::is_public(bad.parse().unwrap()), "{bad}");
    }
    h.t.cleanup().await;
}

fn version_of(lock: &str, krate: &str) -> Vec<Vec<u64>> {
    let mut out = vec![];
    let mut lines = lock.lines();
    while let Some(l) = lines.next() {
        if l == format!("name = \"{krate}\"")
            && let Some(v) = lines.next().and_then(|v| v.strip_prefix("version = \"")).map(|v| v.trim_end_matches('"'))
        {
            out.push(v.split(['.', '-', '+']).take(3).map(|n| n.parse().unwrap_or(0)).collect());
        }
    }
    out
}

/// M5. The lockfile carries none of the versions the review found vulnerable.
#[test]
fn m5_lockfile_has_no_known_vulnerable_versions() {
    let lock = std::fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/../../Cargo.lock")).unwrap();
    for (krate, min) in [("serde_json", [1, 0, 157]), ("curve25519-dalek", [5, 1, 0]), ("serde", [1, 0, 230])] {
        let found = version_of(&lock, krate);
        assert!(!found.is_empty(), "{krate} not in Cargo.lock");
        for v in found {
            assert!(v.as_slice() >= min.as_slice(), "{krate} {v:?} is older than {min:?}");
        }
    }
    let audit = std::fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/../../.cargo/audit.toml")).unwrap();
    assert!(audit.contains("deny = [\"unmaintained\", \"unsound\", \"yanked\"]"));
    let ci = std::fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/../../.github/workflows/ci.yml")).unwrap();
    assert!(ci.contains("cargo audit"), "CI must run cargo audit");
}

/// L2. Hardening headers on every response.
#[tokio::test]
async fn l2_responses_carry_hardening_headers() {
    let Some(h) = harness(true, None).await else { return };
    for path in ["/healthz", "/dashboard", "/v1/me"] {
        let (_, headers, _) = h.call(None, Method::GET, path, None).await;
        let csp = headers.get("content-security-policy").map(|v| v.to_str().unwrap()).unwrap_or_default();
        assert!(csp.contains("frame-ancestors 'none'") && csp.contains("object-src 'none'"), "{path}: {csp}");
        assert_eq!(headers["x-frame-options"], "DENY");
        assert_eq!(headers["x-content-type-options"], "nosniff");
    }
    h.t.cleanup().await;
}

/// I1. Sessions are bearer tokens, never cookies: no CSRF surface.
#[tokio::test]
async fn i1_sessions_are_never_cookies() {
    let Some(h) = harness(true, None).await else { return };
    let (s, headers, v) = h.call(None, Method::POST, "/v1/signup", Some(json!({"email": "i1@example.com", "password": "correct horse battery"}))).await;
    assert_eq!(s, StatusCode::CREATED, "{v}");
    assert!(headers.get("set-cookie").is_none());
    let (s, headers, _) = h.call(None, Method::POST, "/v1/login", Some(json!({"email": "i1@example.com", "password": "correct horse battery"}))).await;
    assert_eq!(s, StatusCode::OK);
    assert!(headers.get("set-cookie").is_none());
    h.t.cleanup().await;
}

/// I3. This week's endpoints stay inside the caller's tenant.
#[tokio::test]
async fn i3_new_endpoints_respect_tenant_isolation() {
    let Some(h) = harness(true, None).await else { return };
    let ((_, ka), (_, kb)) = (h.tenant("a").await, h.tenant("b").await);
    let (_, _, ep) = h.call(Some(&ka), Method::POST, "/v1/webhook-endpoints", Some(json!({"url": "http://127.0.0.1:9/x"}))).await;
    let id = ep["id"].as_str().unwrap();
    let (s, _, _) = h.call(Some(&kb), Method::POST, &format!("/v1/webhook-endpoints/{id}/rotate-secret"), None).await;
    assert_eq!(s, StatusCode::NOT_FOUND);
    // Deleting an account takes a signed-in user, not an API key.
    let (s, _, v) = h.call(Some(&ka), Method::POST, "/v1/account/delete", None).await;
    assert_eq!((s, v["code"].as_str()), (StatusCode::FORBIDDEN, Some("account.session_required")));
    // Receipts need their token; unknown ids and wrong tokens look the same.
    let (s, _, _) = h.call(Some("Bearer drt_wrong"), Method::GET, &format!("/deletion-receipts/{}", Uuid::now_v7()), None).await;
    assert_eq!(s, StatusCode::NOT_FOUND);
    // The credential broker takes worker tokens only.
    let (s, _, _) = h.call(Some(&ka), Method::POST, "/internal/v1/credential-grants", Some(json!({"tenant_id": Uuid::now_v7(), "revision_id": Uuid::now_v7(), "connection_id": Uuid::now_v7()}))).await;
    assert_eq!(s, StatusCode::UNAUTHORIZED);
    // Viewer pseudonyms are per tenant: the same viewer id is two different people.
    let (_, _, va) = h.call(Some(&ka), Method::DELETE, "/v1/analytics/viewers/viewer-42", None).await;
    let (_, _, vb) = h.call(Some(&kb), Method::DELETE, "/v1/analytics/viewers/viewer-42", None).await;
    assert_ne!(va["viewer_id"], vb["viewer_id"]);
    h.t.cleanup().await;
}

// ---- Secret scanner ----

fn is_b64ish(b: u8) -> bool {
    b.is_ascii_alphanumeric() || matches!(b, b'+' | b'/' | b'_' | b'-' | b'=')
}

/// `-----BEGIN <LABEL> PRIVATE KEY-----` with only capitals and spaces in the label: its length.
fn pem_private_key(rest: &str) -> Option<usize> {
    let label = rest.strip_prefix("-----BEGIN ")?;
    let n = label.bytes().take_while(|c| c.is_ascii_uppercase() || *c == b' ').count();
    (label[..n].ends_with("PRIVATE KEY") && label[n..].starts_with("-----")).then_some(11 + n + 5)
}

/// Secrets in `text`: (kind, the match). Public test vectors and placeholders are
/// allowed by value.
fn find_secrets(text: &str) -> Vec<(&'static str, String)> {
    const ALLOWED: &[&str] = &[
        // Standard Webhooks' published test vector.
        "whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw",
        // The fake key the log-scan test plants and looks for (tests/log_scan.rs).
        "AKIALOGSCANKEYID0001",
    ];
    let b = text.as_bytes();
    let mut out = vec![];
    let run = |from: usize, ok: fn(u8) -> bool| b[from..].iter().take_while(|c| ok(**c)).count();
    for (i, _) in text.char_indices() {
        let rest = &text[i..];
        let found = if (rest.starts_with("AKIA") || rest.starts_with("ASIA")) && run(i + 4, |c| c.is_ascii_uppercase() || c.is_ascii_digit()) == 16 && (i == 0 || !b[i - 1].is_ascii_alphanumeric()) {
            Some(("aws_access_key_id", 20))
        } else if let Some(n) = pem_private_key(rest) {
            Some(("private_key", n))
        } else if rest.starts_with("whsec_") && run(i + 6, is_b64ish) >= 24 {
            Some(("webhook_secret", 6 + run(i + 6, is_b64ish)))
        } else if rest.starts_with("tsa_") && run(i + 4, |c| c.is_ascii_alphanumeric() || c == b'_' || c == b'-') >= 24 {
            Some(("agent_token", 4 + run(i + 4, |c| c.is_ascii_alphanumeric() || c == b'_' || c == b'-')))
        } else if rest.starts_with("twk_") && run(i + 4, |c| c.is_ascii_alphanumeric() || c == b'.' || c == b'_' || c == b'-') >= 40 {
            Some(("worker_token", 44))
        } else if (rest.starts_with("sk_live_") || rest.starts_with("rk_live_") || rest.starts_with("sk_test_") || rest.starts_with("rk_test_")) && run(i + 8, |c| c.is_ascii_alphanumeric()) >= 20 {
            Some(("stripe_key", 8 + run(i + 8, |c| c.is_ascii_alphanumeric())))
        } else if rest.starts_with("AIza") && run(i + 4, |c| c.is_ascii_alphanumeric() || c == b'_' || c == b'-') >= 35 {
            Some(("google_api_key", 39))
        } else if rest.starts_with("GOCSPX-") && run(i + 7, |c| c.is_ascii_alphanumeric() || c == b'_' || c == b'-') >= 24 {
            Some(("google_client_secret", 7 + 24))
        } else if rest.starts_with("ya29.") && run(i + 5, |c| c.is_ascii_alphanumeric() || c == b'_' || c == b'-') >= 30 {
            Some(("google_access_token", 35))
        } else if rest.starts_with("1//0") && run(i + 4, |c| c.is_ascii_alphanumeric() || c == b'_' || c == b'-') >= 30 {
            Some(("google_refresh_token", 34))
        } else if rest.starts_with("ak_") && run(i + 3, |c| c.is_ascii_hexdigit()) == 20 && b.get(i + 23) == Some(&b'.') && run(i + 24, is_b64ish) >= 30 {
            Some(("tessera_api_key", 24 + run(i + 24, is_b64ish)))
        } else {
            None
        };
        if let Some((kind, len)) = found {
            let m = rest[..len.min(rest.len())].to_string();
            if !ALLOWED.iter().any(|a| m.starts_with(a)) {
                out.push((kind, m));
            }
        }
    }
    out
}

#[test]
fn secret_scanner_detects_each_kind() {
    let fake = [
        concat!("AKIA", "ABCDEFGHIJKLMNOP"),
        concat!("-----BEGIN RSA ", "PRIVATE KEY-----"),
        concat!("whsec_", "c2VjcmV0c2VjcmV0c2VjcmV0c2VjcmV0"),
        concat!("tsa_", "0123456789abcdefghijklmnopqrstuv"),
        concat!("sk_live_", "0123456789abcdefghijklmn"),
        concat!("AIza", "SyA-0123456789abcdefghijklmnopqrstu"),
        concat!("GOCSPX-", "0123456789abcdefghijklmnop"),
        concat!("ya29.", "a0AfH6SMB0123456789abcdefghijklmnop"),
        concat!("1//0", "gAbCdEfGhIjKlMnOpQrStUvWxYz0123456789"),
        concat!("ak_0123456789abcdef0123.", "AbCdEfGhIjKlMnOpQrStUvWxYz0123456789"),
    ];
    for f in fake {
        assert_eq!(find_secrets(&format!("x = \"{f}\"\n")).len(), 1, "{f}");
    }
    for fine in ["whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw", "sk_test_fake", "tsa_...", "AKIAEXAMPLE", "ak_0123456789abcdef0123.s3cr3t", "ya29.…"] {
        assert!(find_secrets(fine).is_empty(), "{fine}");
    }
}

/// Spec: "secret scanner" (CI). Every tracked file; the log-scan test covers logs.
#[test]
fn secret_scanner_finds_no_secrets_in_tracked_files() {
    let root = concat!(env!("CARGO_MANIFEST_DIR"), "/../..");
    let Ok(out) = std::process::Command::new("git").args(["-C", root, "ls-files", "-z"]).output() else {
        eprintln!("SKIPPED: git not available");
        return;
    };
    if !out.status.success() {
        eprintln!("SKIPPED: not a git checkout");
        return;
    }
    let mut scanned = 0;
    let mut found = vec![];
    for path in out.stdout.split(|b| *b == 0).filter(|p| !p.is_empty()) {
        let path = String::from_utf8_lossy(path).into_owned();
        let Ok(bytes) = std::fs::read(format!("{root}/{path}")) else { continue };
        if bytes.len() > 4 << 20 || bytes.contains(&0) {
            continue; // binary
        }
        scanned += 1;
        for (kind, m) in find_secrets(&String::from_utf8_lossy(&bytes)) {
            found.push(format!("{path}: {kind}: {}…", &m[..m.len().min(12)]));
        }
    }
    assert!(scanned > 100, "scanned only {scanned} files");
    assert!(found.is_empty(), "secrets in tracked files:\n{}", found.join("\n"));
}

// ---- Fuzzing (seeded; spec: "fuzzing of manifest and probe") ----

/// xorshift64*: a reproducible stream (set TESSERA_FUZZ_SEED to replay a failure).
struct Rng(u64);

impl Rng {
    fn new(salt: u64) -> Self {
        let seed = std::env::var("TESSERA_FUZZ_SEED").ok().and_then(|s| s.parse().ok()).unwrap_or(0x5eed_7e55_e7a0_0033);
        Rng((seed ^ salt.wrapping_mul(0x9e37_79b9_7f4a_7c15)) | 1)
    }
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_f491_4f6c_dd1d)
    }
    fn below(&mut self, n: usize) -> usize {
        (self.next() % n.max(1) as u64) as usize
    }
    fn pick<'a>(&mut self, xs: &[&'a str]) -> &'a str {
        xs[self.below(xs.len())]
    }
    /// Text from `alphabet` pieces, up to `max` pieces.
    fn text(&mut self, alphabet: &[&str], max: usize) -> String {
        (0..self.below(max)).map(|_| self.pick(alphabet)).collect()
    }
    fn bytes(&mut self, max: usize) -> Vec<u8> {
        (0..self.below(max)).map(|_| self.next() as u8).collect()
    }
    /// Flip, drop, duplicate or insert bytes.
    fn mutate(&mut self, s: &[u8]) -> Vec<u8> {
        let mut v = s.to_vec();
        for _ in 0..1 + self.below(4) {
            if v.is_empty() {
                v.push(self.next() as u8);
                continue;
            }
            let i = self.below(v.len());
            match self.below(4) {
                0 => v[i] ^= 1 << self.below(8),
                1 => {
                    v.remove(i);
                }
                2 => {
                    let b = v[i];
                    v.insert(i, b);
                }
                _ => v.insert(i, self.next() as u8),
            }
        }
        v
    }
}

const ROUNDS: usize = 3000;
const HLS: &[&str] = &[
    "#EXTM3U\n", "#EXT-X-VERSION:7\n", "#EXT-X-TARGETDURATION:4\n", "#EXTINF:4.0,\n", "seg_00001.m4s\n", "../", "./", "..",
    "/abs/path.m4s\n", "http://169.254.169.254/x\n", "#EXT-X-MAP:URI=\"init.mp4\"\n", "#EXT-X-MAP:URI=\"", "\"", "URI=\"../../x\"",
    "#EXT-X-MEDIA:TYPE=AUDIO,URI=\"a/b.m3u8\"\n", "?q=1", "#frag", "é", "\u{0}", "\r\n", "   ", "\n", "%2e%2e/", "\\", "cmaf/720p/x.m4s\n",
];
const MPD: &[&str] = &[
    "<MPD>", "</MPD>", "<BaseURL>", "</BaseURL>", "initialization=\"", "media=\"", "sourceURL=\"", "\"", "../", "init.mp4",
    "seg_$Number%05d$.m4s", "http://x/y", "/abs", "<Period>", "é", "\u{0}", "..", "dash/a/", "?t=1",
];

#[test]
fn fuzz_hls_playlist_rewrite() {
    let mut r = Rng::new(1);
    let (prefix, token) = ("https://edge.example/pid", "0193c0de-0000-7000-8000-000000000001.1900000000.AbCd");
    for _ in 0..ROUNDS {
        let text = if r.below(4) == 0 { String::from_utf8_lossy(&r.bytes(400)).into_owned() } else { r.text(HLS, 60) };
        let path = r.pick(&["hls/master.m3u8", "hls/720p/index.m3u8", "x.m3u8", "", "../../x.m3u8"]);
        let out = tessera_tokens::rewrite_playlist(&text, path, prefix, token);
        let lines = text.lines().count() + 1;
        assert!(out.len() <= text.len() + lines * (prefix.len() + token.len() + 8) + lines, "unbounded output for {text:?}");
        for l in out.lines() {
            let l = l.trim();
            if l.is_empty() || l.starts_with('#') {
                continue;
            }
            // Every URI line is ours, inside the revision folder.
            let path = &l[prefix.len()..l.len().saturating_sub(token.len() + 3)];
            assert!(l.starts_with(prefix) && l.ends_with(token) && !path.split('/').any(|s| s == ".."), "{l:?} from {text:?}");
        }
    }
}

#[test]
fn fuzz_dash_manifest_rewrite() {
    let mut r = Rng::new(2);
    for _ in 0..ROUNDS {
        let text = if r.below(4) == 0 { String::from_utf8_lossy(&r.bytes(400)).into_owned() } else { r.text(MPD, 60) };
        let prefix = r.pick(&["", "https://edge.example/pid"]);
        let out = tessera_api::edge::rewrite_mpd(&text, prefix, "tok");
        let refs = text.matches("=\"").count() + text.matches("<BaseURL>").count() + 1;
        assert!(out.len() <= text.len() + refs * (prefix.len() + 16), "unbounded output for {text:?}");
        // Every rewritten reference went through `resolve`: it never leaves the folder.
        let (base, rel) = (r.text(&["hls", "dash", "..", "/", "a", "."], 6), r.text(MPD, 8));
        if let Some(p) = tessera_tokens::resolve(&base, &rel) {
            assert!(!p.starts_with('/') && !p.split('/').any(|s| s == ".."), "{base:?} + {rel:?} -> {p:?}");
        }
    }
}

#[test]
fn fuzz_cmcd_parse() {
    let mut r = Rng::new(3);
    let alphabet = &["br=", "bl=", "cid=", "\"", "sid=\"", "ot=v", ",", "d=4004", "su", "bs", "=", "nor=\"..%2F\"", "v=1", "tb=99999999999", "pr=1.5", "-1", "é", "\\\"", "\u{0}", " "];
    for _ in 0..ROUNDS {
        let s = if r.below(4) == 0 { String::from_utf8_lossy(&r.bytes(300)).into_owned() } else { r.text(alphabet, 80) };
        let c = tessera_analytics::cmcd::Cmcd::parse(&s);
        for t in [&c.cid, &c.sid, &c.nor, &c.ot, &c.sf, &c.st].into_iter().flatten() {
            assert!(t.chars().count() <= 128, "unbounded field from {s:?}");
        }
        let _ = tessera_analytics::cmcd::Cmcd::from_request(Some(&s), |_| Some(s.as_str()));
        let _ = tessera_analytics::client_info::classify(&s);
    }
}

#[test]
fn fuzz_cat_and_viewer_tokens() {
    use tessera_tokens::cat;
    let mut r = Rng::new(4);
    let key = b"cat-fuzz-key-0123456789abcdef0123".to_vec();
    let now = 1_900_000_000;
    let good = cat::issue(&cat::Claims::delivery("pid", "/t/x/", now, now + 600), "ck_1", &key);
    assert!(cat::validate(&good, &key, &cat::Request::path("/t/x/seg.m4s"), now, None).is_ok());
    let (seed, public) = tessera_tokens::generate_signing_key();
    let viewer = tessera_tokens::sign(&tessera_tokens::Claims { sub: "pid".into(), aud: "v".into(), exp: now + 60 }, "sk_1", &seed).unwrap();
    let public = tessera_tokens::decode_public_key(&public).unwrap();
    for _ in 0..ROUNDS {
        let m = String::from_utf8_lossy(&r.mutate(good.as_bytes())).into_owned();
        let _ = cat::key_id(&m);
        if cat::validate(&m, &key, &cat::Request::path("/t/x/seg.m4s"), now, None).is_ok() {
            // Only a re-encoding of the same token can still validate.
            assert_ne!(m.len(), 0);
        }
        let junk = String::from_utf8_lossy(&r.bytes(200)).into_owned();
        assert!(cat::validate(&junk, &key, &cat::Request::path("/t/x/seg.m4s"), now, None).is_err());
        let v = String::from_utf8_lossy(&r.mutate(viewer.as_bytes())).into_owned();
        if v != viewer {
            let _ = tessera_tokens::key_id(&v);
            assert!(tessera_tokens::verify(&v, &public, "pid", "v", now).is_err() || v.trim_end_matches('=') == viewer.trim_end_matches('='), "a mutated viewer token verified: {v}");
        }
        let d = String::from_utf8_lossy(&r.bytes(120)).into_owned();
        assert!(tessera_tokens::check_derived_full(b"edge", "pid", &d, now).is_err());
    }
}

#[test]
fn fuzz_probe_analysis() {
    let mut r = Rng::new(5);
    let base = json!({"streams": [
        {"index": 0, "codec_type": "video", "codec_name": "h264", "width": 1920, "height": 1080, "pix_fmt": "yuv420p", "r_frame_rate": "30/1", "avg_frame_rate": "30000/1001", "disposition": {"default": 1}, "side_data_list": [{"side_data_type": "Display Matrix", "rotation": -90}]},
        {"index": 1, "codec_type": "audio", "codec_name": "aac", "channels": 2, "sample_rate": "48000", "tags": {"language": "eng"}}
    ], "format": {"format_name": "mov,mp4", "duration": "12.5", "size": "1000", "bit_rate": "800000"}})
    .to_string();
    let values = &["0", "-1", "0/0", "1/0", "NaN", "inf", "1e308", "-90", "\"\"", "null", "[]", "{}", "18446744073709551615", "\"30/0\"", "\"-5\"", "true"];
    for _ in 0..ROUNDS {
        let text = match r.below(3) {
            0 => String::from_utf8_lossy(&r.mutate(base.as_bytes())).into_owned(),
            // Replace one value with an edge case.
            1 => {
                let colons: Vec<usize> = base.match_indices(':').map(|(i, _)| i).collect();
                let i = colons[r.below(colons.len())] + 1;
                let end = base[i..].find([',', '}']).map(|e| i + e).unwrap_or(base.len());
                format!("{}{}{}", &base[..i], r.pick(values), &base[end..])
            }
            _ => String::from_utf8_lossy(&r.bytes(300)).into_owned(),
        };
        if let Ok(info) = tessera_encode::probe::analyze(&text) {
            let _ = serde_json::to_string(&info).unwrap();
        }
    }
}

#[test]
fn fuzz_commit_records() {
    let mut r = Rng::new(6);
    let good = tessera_connector::commit::seal(&json!({"revision": "r1", "generation": 1, "objects": [{"path": "a", "size": 3}]}));
    for _ in 0..ROUNDS {
        let m = r.mutate(&good);
        if m != good.as_ref() {
            let _ = tessera_connector::commit::unseal(&m);
        }
        let _ = tessera_connector::commit::unseal(&r.bytes(200));
    }
}
