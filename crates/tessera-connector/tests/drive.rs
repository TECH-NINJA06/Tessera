//! The Drive client against a fake Drive API: ids, ranges, token renewal, revoked
//! tokens, throttling and per-file download lockouts, through a budgeted Connection.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use tessera_connector::drive::{DriveClient, DriveCredentials};
use tessera_connector::{Connection, ConnectorError};
use tessera_core::SecretString;

const SIZE: u64 = 1_000_000;

#[derive(Default)]
struct Fake {
    tokens_issued: AtomicU64,
    /// Next N media reads answer this status.
    fail_next: AtomicU64,
    fail_status: AtomicU64,
    media_bytes: AtomicU64,
    revoked: std::sync::atomic::AtomicBool,
}

fn byte(i: u64) -> u8 {
    (i * 31 % 251) as u8
}

async fn token(State(f): State<Arc<Fake>>) -> Response {
    if f.revoked.load(Ordering::SeqCst) {
        return (StatusCode::BAD_REQUEST, r#"{"error":"invalid_grant"}"#).into_response();
    }
    let n = f.tokens_issued.fetch_add(1, Ordering::SeqCst) + 1;
    axum::Json(serde_json::json!({"access_token": format!("tok{n}"), "expires_in": 3600})).into_response()
}

async fn file(
    State(f): State<Arc<Fake>>,
    Path(id): Path<String>,
    Query(q): Query<std::collections::HashMap<String, String>>,
    h: HeaderMap,
) -> Response {
    // tok1 is "expired" on purpose: the client must renew on 401.
    if h.get("authorization").and_then(|v| v.to_str().ok()) == Some("Bearer tok1") {
        return (StatusCode::UNAUTHORIZED, "{}").into_response();
    }
    if id != "FILEid0123456789" {
        return (StatusCode::NOT_FOUND, r#"{"error":{"errors":[{"reason":"notFound"}]}}"#).into_response();
    }
    if q.get("alt").map(String::as_str) != Some("media") {
        return axum::Json(serde_json::json!({
            "id": id, "name": "clip.mp4", "mimeType": "video/mp4", "size": SIZE.to_string(),
            "md5Checksum": "0123456789abcdef0123456789abcdef", "headRevisionId": "rev7",
            "modifiedTime": "2026-12-01T10:00:00.000Z"
        }))
        .into_response();
    }
    if f.fail_next.load(Ordering::SeqCst) > 0 {
        f.fail_next.fetch_sub(1, Ordering::SeqCst);
        let status = f.fail_status.load(Ordering::SeqCst) as u16;
        let reason = if status == 403 { "downloadQuotaExceeded" } else { "rateLimitExceeded" };
        let body = format!(r#"{{"error":{{"errors":[{{"reason":"{reason}"}}]}}}}"#);
        return (StatusCode::from_u16(status).unwrap(), body).into_response();
    }
    let range = h.get("range").and_then(|v| v.to_str().ok()).and_then(|r| r.strip_prefix("bytes="));
    let (a, b) = range
        .and_then(|r| r.split_once('-'))
        .map(|(a, b)| (a.parse().unwrap(), b.parse::<u64>().unwrap().min(SIZE - 1)))
        .unwrap_or((0, SIZE - 1));
    let body: Vec<u8> = (a..=b).map(byte).collect();
    f.media_bytes.fetch_add(body.len() as u64, Ordering::SeqCst);
    (StatusCode::PARTIAL_CONTENT, body).into_response()
}

async fn fake() -> (String, Arc<Fake>) {
    let f = Arc::new(Fake::default());
    let app = axum::Router::new()
        .route("/token", post(token))
        .route("/drive/v3/files/{id}", get(file))
        .with_state(f.clone());
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", l.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    (base, f)
}

fn connection(base: &str) -> Connection {
    let client = DriveClient::with_endpoints(
        DriveCredentials {
            client_id: "cid".into(),
            client_secret: SecretString::new("secret"),
            refresh_token: SecretString::new("refresh"),
        },
        &format!("{base}/drive/v3"),
        &format!("{base}/token"),
    );
    let mut c = Connection::memory("drive-test").with_drive(client);
    c.retry.base_delay = std::time::Duration::from_millis(5);
    c
}

#[tokio::test]
async fn reads_by_id_with_ranges_and_token_renewal() {
    let (base, f) = fake().await;
    let c = connection(&base);
    let meta = c.stat("drive:FILEid0123456789").await.unwrap();
    assert_eq!(meta.content_length(), SIZE);
    assert_eq!(meta.version(), Some("rev7"), "headRevisionId is the version token");
    assert_eq!(meta.etag(), Some("0123456789abcdef0123456789abcdef"));
    // The first token was refused once (401) and renewed.
    assert_eq!(f.tokens_issued.load(Ordering::SeqCst), 2);
    let b = c.read_range("drive:FILEid0123456789", 999_990, 100).await.unwrap();
    assert_eq!(b.len(), 10, "short read at the end");
    assert!(b.iter().enumerate().all(|(i, x)| *x == byte(999_990 + i as u64)));
    let all = c.read_all("drive:FILEid0123456789").await.unwrap();
    assert_eq!(all.len() as u64, SIZE);
    assert_eq!(c.io_stats().read_bytes, SIZE + 10);
    let e = c.stat("drive:NOPEid0123456789").await.unwrap_err();
    assert!(matches!(e, ConnectorError::NotFound(_)), "{e:?}");
    // Paths that are not Drive ids still go to the operator.
    assert!(matches!(c.stat("in/x.mp4").await.unwrap_err(), ConnectorError::NotFound(_)));
}

#[tokio::test]
async fn throttling_retries_but_a_download_lockout_stops() {
    let (base, f) = fake().await;
    let c = connection(&base);
    // Two 429s, then success: retried within the policy (3 attempts).
    f.fail_status.store(429, Ordering::SeqCst);
    f.fail_next.store(2, Ordering::SeqCst);
    let b = c.read_range("drive:FILEid0123456789", 0, 1000).await.unwrap();
    assert_eq!(b.len(), 1000);
    assert_eq!(c.io_stats().throttled, 2);
    // A per-file lockout is not retried: one request, a hard stop.
    f.fail_status.store(403, Ordering::SeqCst);
    f.fail_next.store(1, Ordering::SeqCst);
    let e = c.read_range("drive:FILEid0123456789", 0, 1000).await.unwrap_err();
    assert!(matches!(e, ConnectorError::DownloadLocked(_)), "{e:?}");
    assert_eq!(e.type_code(), "storage.download_locked");
    assert_eq!(f.fail_next.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn a_revoked_token_is_invalid_grant() {
    let (base, f) = fake().await;
    f.revoked.store(true, Ordering::SeqCst);
    let c = connection(&base);
    let e = c.stat("drive:FILEid0123456789").await.unwrap_err();
    assert!(matches!(e, ConnectorError::PermissionDenied(_)), "{e:?}");
    assert!(e.to_string().contains("invalid_grant"), "{e}");
    let e = c.drive().unwrap().refresh().await.unwrap_err();
    assert!(e.to_string().contains("invalid_grant"));
}
