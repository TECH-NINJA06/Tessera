//! Google Drive sources addressed by file id (spec: "Google Drive policy").
//!
//! With the `drive.file` scope and the Google Picker, Tessera knows a source by the
//! id the user picked, not by a path, so source reads go straight to the Drive API
//! (`files.get`, and `alt=media` with a `Range` header, which Drive bills in its
//! cheaper bucket). Outputs still go through OpenDAL's `gdrive` service, by path,
//! under the connection's folder.
//!
//! A source path `drive:<file id>` on a `gdrive` connection is served here; every call
//! still spends from the connection's quota budgets and goes through its retry
//! policy ([`crate::Connection`]). Errors come back as `opendal::Error`s of the kind
//! the connection already classifies:
//! - 404: not found; 401: the access token is renewed once, then permission denied;
//! - a refresh refused with `invalid_grant`: permission denied, message
//!   `invalid_grant` (the token health job looks for it);
//! - 403 `downloadQuotaExceeded`: the file is locked for 24 h (`download locked`);
//! - 403 `rateLimitExceeded` / `userRateLimitExceeded` and 429: rate limited;
//! - 5xx and timeouts (including a read that stalls for 30 s, AM-6): temporary.

use std::sync::Mutex;
use std::time::{Duration, Instant};

use bytes::Bytes;
use opendal::{Error, ErrorKind, Metadata};
use serde::Deserialize;
use tessera_core::SecretString;

/// Source paths of the form `drive:<file id>`.
pub const ID_PREFIX: &str = "drive:";

/// The file id in a `drive:<id>` path.
pub fn file_id(path: &str) -> Option<&str> {
    path.strip_prefix(ID_PREFIX).filter(|id| valid_file_id(id))
}

/// Drive file ids are URL-safe base64-ish tokens.
pub fn valid_file_id(id: &str) -> bool {
    (10..=200).contains(&id.len()) && id.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

/// Marker in an error message for a refused refresh token.
pub const INVALID_GRANT: &str = "invalid_grant";
/// Marker in an error message for a per-file download lockout.
pub const DOWNLOAD_LOCKED: &str = "downloadQuotaExceeded";

const API: &str = "https://www.googleapis.com/drive/v3";
const TOKEN_URL: &str = "https://oauth2.googleapis.com/token";
/// A read that delivers no data for this long is abandoned and retried (AM-6).
pub const STALL_TIMEOUT: Duration = Duration::from_secs(30);

/// What `files.get` says about a source.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DriveFile {
    pub id: String,
    pub name: String,
    #[serde(default)]
    pub mime_type: String,
    #[serde(default, deserialize_with = "num_string")]
    pub size: Option<u64>,
    #[serde(default)]
    pub md5_checksum: Option<String>,
    #[serde(default)]
    pub head_revision_id: Option<String>,
    #[serde(default)]
    pub modified_time: Option<String>,
    #[serde(default)]
    pub trashed: bool,
    #[serde(default)]
    pub parents: Vec<String>,
}

/// One entry of Drive's change feed (`changes.list`).
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Change {
    #[serde(default)]
    pub file_id: String,
    #[serde(default)]
    pub removed: bool,
    #[serde(default)]
    pub file: Option<DriveFile>,
}

const FILE_FIELDS: &str = "id,name,mimeType,size,md5Checksum,headRevisionId,modifiedTime,trashed,parents";

fn num_string<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<u64>, D::Error> {
    let v = Option::<String>::deserialize(d)?;
    Ok(v.and_then(|s| s.parse().ok()))
}

impl DriveFile {
    pub fn metadata(&self) -> Metadata {
        let mut b = opendal::MetadataBuilder::file(self.size.unwrap_or(0));
        if let Some(v) = &self.head_revision_id {
            b.version(v.clone());
        }
        if let Some(md5) = &self.md5_checksum {
            b.etag(md5.clone());
            b.content_md5(md5.clone());
        }
        if let Some(t) = self.modified_time.as_deref().and_then(|t| t.parse().ok()) {
            b.last_modified(t);
        }
        if !self.mime_type.is_empty() {
            b.content_type(self.mime_type.clone());
        }
        b.build()
    }
}

/// OAuth client and refresh token of one Drive connection.
pub struct DriveCredentials {
    pub client_id: String,
    pub client_secret: SecretString,
    pub refresh_token: SecretString,
}

/// Drive API access for one connection.
pub struct DriveClient {
    http: reqwest::Client,
    creds: DriveCredentials,
    api: String,
    token_url: String,
    token: Mutex<Option<(String, Instant)>>,
}

impl std::fmt::Debug for DriveClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DriveClient").field("api", &self.api).finish()
    }
}

fn err(kind: ErrorKind, msg: impl Into<String>) -> Error {
    Error::new(kind, msg.into())
}

/// Google's error reason (`error.errors[0].reason` or `error.status`).
fn reason(body: &str) -> String {
    let v: serde_json::Value = serde_json::from_str(body).unwrap_or_default();
    v["error"]["errors"][0]["reason"]
        .as_str()
        .or_else(|| v["error"]["status"].as_str())
        .or_else(|| v["error"].as_str())
        .unwrap_or("")
        .to_string()
}

fn status_error(status: u16, body: &str) -> Error {
    let why = reason(body);
    match status {
        404 => err(ErrorKind::NotFound, format!("drive: file not found ({why})")),
        429 => err(ErrorKind::RateLimited, format!("drive: 429 {why}")).set_temporary(),
        403 if why == DOWNLOAD_LOCKED => err(ErrorKind::PermissionDenied, format!("drive: {DOWNLOAD_LOCKED}")),
        403 if why.contains("ateLimitExceeded") => err(ErrorKind::RateLimited, format!("drive: 403 {why}")).set_temporary(),
        401 | 403 => err(ErrorKind::PermissionDenied, format!("drive: HTTP {status} {why}")),
        416 => err(ErrorKind::RangeNotSatisfied, "drive: range not satisfiable"),
        s if s >= 500 => err(ErrorKind::Unexpected, format!("drive: HTTP {s} {why}")).set_temporary(),
        s => err(ErrorKind::Unexpected, format!("drive: HTTP {s} {why}")),
    }
}

fn transport(e: reqwest::Error) -> Error {
    // Connection resets, timeouts and stalled bodies are worth a retry.
    err(ErrorKind::Unexpected, format!("drive: {e}")).set_temporary()
}

impl DriveClient {
    /// Google's endpoints; `TESSERA_DRIVE_API_URL` and `TESSERA_GOOGLE_TOKEN_URL`
    /// override them (development and tests against a fake Google).
    pub fn new(creds: DriveCredentials) -> Self {
        let env = |k: &str, d: &str| std::env::var(k).ok().filter(|v| !v.is_empty()).unwrap_or_else(|| d.to_string());
        Self::with_endpoints(creds, &env("TESSERA_DRIVE_API_URL", API), &env("TESSERA_GOOGLE_TOKEN_URL", TOKEN_URL))
    }

    /// For tests: a fake Drive API and token endpoint.
    pub fn with_endpoints(creds: DriveCredentials, api: &str, token_url: &str) -> Self {
        DriveClient {
            http: reqwest::Client::builder()
                .connect_timeout(Duration::from_secs(10))
                .read_timeout(STALL_TIMEOUT)
                .build()
                .expect("http client"),
            creds,
            api: api.trim_end_matches('/').to_string(),
            token_url: token_url.to_string(),
            token: Mutex::new(None),
        }
    }

    /// Exchange the refresh token for an access token. `invalid_grant` means the
    /// user revoked access or the token expired (7 days for apps in Testing).
    pub async fn refresh(&self) -> Result<String, Error> {
        let resp = self
            .http
            .post(&self.token_url)
            .form(&[
                ("client_id", self.creds.client_id.as_str()),
                ("client_secret", self.creds.client_secret.expose()),
                ("refresh_token", self.creds.refresh_token.expose()),
                ("grant_type", "refresh_token"),
            ])
            .send()
            .await
            .map_err(transport)?;
        let status = resp.status().as_u16();
        let body = resp.text().await.map_err(transport)?;
        let v: serde_json::Value = serde_json::from_str(&body).unwrap_or_default();
        if status != 200 {
            let code = v["error"].as_str().unwrap_or("");
            if code == INVALID_GRANT {
                return Err(err(ErrorKind::PermissionDenied, format!("drive: {INVALID_GRANT} (access revoked or token expired)")));
            }
            let e = err(ErrorKind::PermissionDenied, format!("drive: token refresh failed: HTTP {status} {code}"));
            return Err(if status >= 500 { e.set_temporary() } else { e });
        }
        let token = v["access_token"].as_str().unwrap_or_default().to_string();
        let ttl = v["expires_in"].as_u64().unwrap_or(3600);
        // Renew a few minutes before it expires.
        let valid_until = Instant::now() + Duration::from_secs(ttl.saturating_sub(300).max(60));
        *self.token.lock().unwrap() = Some((token.clone(), valid_until));
        Ok(token)
    }

    /// A valid access token (also handed to the Google Picker for this connection).
    pub async fn access_token(&self) -> Result<String, Error> {
        if let Some((t, until)) = self.token.lock().unwrap().as_ref()
            && Instant::now() < *until
        {
            return Ok(t.clone());
        }
        self.refresh().await
    }

    /// GET with the access token; a 401 renews it once.
    async fn get(&self, url: &str, range: Option<(u64, u64)>) -> Result<reqwest::Response, Error> {
        for attempt in 0..2 {
            let token = if attempt == 0 { self.access_token().await? } else { self.refresh().await? };
            let mut req = self.http.get(url).bearer_auth(token);
            if let Some((a, b)) = range {
                req = req.header("Range", format!("bytes={a}-{b}"));
            }
            let resp = req.send().await.map_err(transport)?;
            if resp.status().as_u16() == 401 && attempt == 0 {
                continue;
            }
            if !resp.status().is_success() {
                let status = resp.status().as_u16();
                let body = resp.text().await.unwrap_or_default();
                return Err(status_error(status, &body));
            }
            return Ok(resp);
        }
        unreachable!("the loop returns on its second attempt")
    }

    pub async fn file(&self, id: &str) -> Result<DriveFile, Error> {
        let url = format!("{}/files/{id}?fields={FILE_FIELDS}&supportsAllDrives=true", self.api);
        let body = self.get(&url, None).await?.text().await.map_err(transport)?;
        let f: DriveFile = serde_json::from_str(&body).map_err(|e| err(ErrorKind::Unexpected, format!("drive: files.get: {e}")))?;
        if f.trashed {
            return Err(err(ErrorKind::NotFound, "drive: file is in the trash"));
        }
        if f.size.is_none() {
            return Err(err(ErrorKind::Unsupported, format!("drive: {} has no binary content (a Google Docs file?)", f.mime_type)));
        }
        Ok(f)
    }

    pub async fn stat(&self, id: &str) -> Result<Metadata, Error> {
        Ok(self.file(id).await?.metadata())
    }

    /// Change feed: the token to start from (changes after now).
    pub async fn start_page_token(&self) -> Result<String, Error> {
        let url = format!("{}/changes/startPageToken?supportsAllDrives=true", self.api);
        let body = self.get(&url, None).await?.text().await.map_err(transport)?;
        let v: serde_json::Value = serde_json::from_str(&body).unwrap_or_default();
        v["startPageToken"]
            .as_str()
            .map(str::to_string)
            .ok_or_else(|| err(ErrorKind::Unexpected, "drive: no startPageToken"))
    }

    /// Change feed: every change since `token`, and the token to continue from.
    pub async fn changes(&self, token: &str) -> Result<(Vec<Change>, String), Error> {
        let mut out = vec![];
        let mut page = token.to_string();
        for _ in 0..1000 {
            let url = format!(
                "{}/changes?pageToken={}&pageSize=1000&spaces=drive&includeItemsFromAllDrives=true&supportsAllDrives=true\
                 &fields=nextPageToken,newStartPageToken,changes(fileId,removed,file({FILE_FIELDS}))",
                self.api,
                urlencode(&page)
            );
            let body = self.get(&url, None).await?.text().await.map_err(transport)?;
            let v: serde_json::Value =
                serde_json::from_str(&body).map_err(|e| err(ErrorKind::Unexpected, format!("drive: changes.list: {e}")))?;
            out.extend(serde_json::from_value::<Vec<Change>>(v["changes"].clone()).unwrap_or_default());
            if let Some(next) = v["nextPageToken"].as_str() {
                page = next.to_string();
                continue;
            }
            let start = v["newStartPageToken"].as_str().unwrap_or(&page).to_string();
            return Ok((out, start));
        }
        Err(err(ErrorKind::Unexpected, "drive: change feed did not end"))
    }

    /// The files directly in a folder (not trashed).
    pub async fn list_folder(&self, folder: &str) -> Result<Vec<DriveFile>, Error> {
        let mut out = vec![];
        let mut page: Option<String> = None;
        loop {
            let q = urlencode(&format!("'{folder}' in parents and trashed = false"));
            let mut url = format!(
                "{}/files?q={q}&pageSize=1000&supportsAllDrives=true&includeItemsFromAllDrives=true&fields=nextPageToken,files({FILE_FIELDS})",
                self.api
            );
            if let Some(p) = &page {
                url.push_str(&format!("&pageToken={}", urlencode(p)));
            }
            let body = self.get(&url, None).await?.text().await.map_err(transport)?;
            let v: serde_json::Value =
                serde_json::from_str(&body).map_err(|e| err(ErrorKind::Unexpected, format!("drive: files.list: {e}")))?;
            out.extend(serde_json::from_value::<Vec<DriveFile>>(v["files"].clone()).unwrap_or_default());
            match v["nextPageToken"].as_str() {
                Some(p) => page = Some(p.to_string()),
                None => return Ok(out),
            }
        }
    }

    /// `len` bytes at `offset` (fewer at the end of the file).
    pub async fn read_range(&self, id: &str, offset: u64, len: u64) -> Result<Bytes, Error> {
        if len == 0 {
            return Ok(Bytes::new());
        }
        let url = format!("{}/files/{id}?alt=media&supportsAllDrives=true", self.api);
        let resp = match self.get(&url, Some((offset, offset + len - 1))).await {
            Err(e) if e.kind() == ErrorKind::RangeNotSatisfied => return Ok(Bytes::new()),
            r => r?,
        };
        let full = resp.status().as_u16() == 200;
        let body = resp.bytes().await.map_err(transport)?;
        // A server that ignored the Range header sent the whole file.
        Ok(if full { body.slice((offset as usize).min(body.len())..((offset + len) as usize).min(body.len())) } else { body })
    }
}

fn urlencode(s: &str) -> String {
    url::form_urlencoded::byte_serialize(s.as_bytes()).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ids_and_errors() {
        assert_eq!(file_id("drive:1bazFXxYRkDZt7T5Vk1Cz5Twyk2sRSfDF"), Some("1bazFXxYRkDZt7T5Vk1Cz5Twyk2sRSfDF"));
        assert_eq!(file_id("drive:../etc"), None);
        assert_eq!(file_id("in/clip.mp4"), None);
        let locked = status_error(403, r#"{"error":{"errors":[{"reason":"downloadQuotaExceeded"}]}}"#);
        assert_eq!(locked.kind(), ErrorKind::PermissionDenied);
        assert!(locked.to_string().contains(DOWNLOAD_LOCKED) && !locked.is_temporary());
        let slow = status_error(403, r#"{"error":{"errors":[{"reason":"userRateLimitExceeded"}]}}"#);
        assert_eq!(slow.kind(), ErrorKind::RateLimited);
        assert!(status_error(503, "").is_temporary());
        assert_eq!(status_error(404, "").kind(), ErrorKind::NotFound);
    }
}
