//! Minimal Google Drive API access for test tooling (direct REST, not OpenDAL), so
//! experiments can see Drive's exact statuses and error reasons.

use std::time::{Duration, Instant};

use tessera_connector::config::Secrets;

/// OAuth access for `GDRIVE_*` secrets. Never prints tokens.
pub struct Auth {
    id: String,
    secret: String,
    refresh: String,
    token: String,
    fetched: Instant,
}

impl Auth {
    pub async fn new(http: &reqwest::Client, s: &Secrets) -> anyhow::Result<Self> {
        let need = |k: &str| {
            s.get(k)
                .ok_or_else(|| anyhow::anyhow!("{k} not set in secrets"))
        };
        let mut a = Auth {
            id: need("GDRIVE_CLIENT_ID")?,
            secret: need("GDRIVE_CLIENT_SECRET")?,
            refresh: need("GDRIVE_REFRESH_TOKEN")?,
            token: String::new(),
            fetched: Instant::now(),
        };
        a.renew(http).await?;
        Ok(a)
    }

    pub async fn renew(&mut self, http: &reqwest::Client) -> anyhow::Result<()> {
        let resp = http
            .post("https://oauth2.googleapis.com/token")
            .form(&[
                ("client_id", self.id.as_str()),
                ("client_secret", self.secret.as_str()),
                ("refresh_token", self.refresh.as_str()),
                ("grant_type", "refresh_token"),
            ])
            .send()
            .await?;
        let status = resp.status();
        let v: serde_json::Value = serde_json::from_str(&resp.text().await?).unwrap_or_default();
        anyhow::ensure!(
            status.is_success(),
            "token refresh failed (HTTP {status}): {} (rerun tessera-oauth google if the token expired)",
            v["error"].as_str().unwrap_or("")
        );
        self.token = v["access_token"].as_str().unwrap_or_default().to_string();
        self.fetched = Instant::now();
        Ok(())
    }

    /// Bearer token, renewed when older than 45 minutes (tokens last 60).
    pub async fn bearer(&mut self, http: &reqwest::Client) -> anyhow::Result<String> {
        if self.fetched.elapsed() > Duration::from_secs(45 * 60) {
            self.renew(http).await?;
        }
        Ok(self.token.clone())
    }
}

/// Parse a successful JSON response, or fail with the status and a body excerpt.
pub async fn json(resp: reqwest::Response) -> anyhow::Result<serde_json::Value> {
    let status = resp.status();
    let text = resp.text().await?;
    anyhow::ensure!(
        status.is_success(),
        "Drive API HTTP {status}: {}",
        text.chars().take(300).collect::<String>()
    );
    Ok(serde_json::from_str(&text)?)
}

fn quote(name: &str) -> String {
    name.replace('\\', "\\\\").replace('\'', "\\'")
}

/// The id of folder `name` directly under My Drive's root, if it exists.
pub async fn find_folder(
    http: &reqwest::Client,
    auth: &mut Auth,
    name: &str,
) -> anyhow::Result<Option<String>> {
    let q = format!(
        "name = '{}' and mimeType = 'application/vnd.google-apps.folder' and 'root' in parents and trashed = false",
        quote(name)
    );
    let v = json(
        http.get("https://www.googleapis.com/drive/v3/files")
            .bearer_auth(auth.bearer(http).await?)
            .query(&[("q", q.as_str()), ("fields", "files(id)")])
            .send()
            .await?,
    )
    .await?;
    Ok(v["files"][0]["id"].as_str().map(str::to_string))
}

pub async fn find_or_create_folder(
    http: &reqwest::Client,
    auth: &mut Auth,
    name: &str,
) -> anyhow::Result<String> {
    if let Some(id) = find_folder(http, auth, name).await? {
        return Ok(id);
    }
    let body = serde_json::json!({ "name": name, "mimeType": "application/vnd.google-apps.folder", "parents": ["root"] });
    let v = json(
        http.post("https://www.googleapis.com/drive/v3/files?fields=id")
            .bearer_auth(auth.bearer(http).await?)
            .header("Content-Type", "application/json")
            .body(body.to_string())
            .send()
            .await?,
    )
    .await?;
    Ok(v["id"].as_str().unwrap_or_default().to_string())
}

#[derive(Debug, Clone)]
pub struct DriveFile {
    pub id: String,
    pub size: u64,
    pub md5: String,
}

/// Files named `name` in `folder` (not trashed).
pub async fn find_files(
    http: &reqwest::Client,
    auth: &mut Auth,
    folder: &str,
    name: &str,
) -> anyhow::Result<Vec<DriveFile>> {
    let q = format!(
        "name = '{}' and '{folder}' in parents and trashed = false",
        quote(name)
    );
    let v = json(
        http.get("https://www.googleapis.com/drive/v3/files")
            .bearer_auth(auth.bearer(http).await?)
            .query(&[("q", q.as_str()), ("fields", "files(id,size,md5Checksum)")])
            .send()
            .await?,
    )
    .await?;
    Ok(v["files"]
        .as_array()
        .map(|fs| {
            fs.iter()
                .map(|f| DriveFile {
                    id: f["id"].as_str().unwrap_or_default().into(),
                    size: f["size"].as_str().and_then(|s| s.parse().ok()).unwrap_or(0),
                    md5: f["md5Checksum"].as_str().unwrap_or_default().into(),
                })
                .collect()
        })
        .unwrap_or_default())
}
