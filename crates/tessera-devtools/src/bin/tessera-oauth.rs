//! `tessera-oauth`: get a long-lived refresh token for Google Drive or OneDrive and
//! save it straight into `secrets.local.env`, never printing it.
//!
//! ```text
//! cargo run -p tessera-devtools --bin tessera-oauth -- google
//! cargo run -p tessera-devtools --bin tessera-oauth -- microsoft
//! ```
//!
//! Reads the OAuth client from `secrets.local.env` (or the environment):
//! `GDRIVE_CLIENT_ID` / `GDRIVE_CLIENT_SECRET`, or `ONEDRIVE_CLIENT_ID` /
//! `ONEDRIVE_CLIENT_SECRET`. Opens the browser, catches the redirect on
//! `localhost:53682`, exchanges the code (with PKCE), checks the token by reading the
//! account's drive info, and writes `GDRIVE_REFRESH_TOKEN` or `ONEDRIVE_REFRESH_TOKEN`.

use std::path::PathBuf;
use std::time::Duration;

use base64::Engine;
use clap::{Parser, Subcommand};
use rand::distr::{Alphanumeric, SampleString};
use reqwest::Url;
use sha2::{Digest, Sha256};
use tessera_connector::config::{SECRETS_FILE, Secrets};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

/// Fixed so it can be registered as an exact redirect URI (Microsoft requires that).
const PORT: u16 = 53682;

#[derive(Parser)]
#[command(about = "Get a Drive/OneDrive refresh token into secrets.local.env")]
struct Cli {
    /// Secrets file to read the client from and write the token to.
    #[arg(long, default_value = SECRETS_FILE)]
    secrets: PathBuf,
    /// Print the sign-in URL instead of opening a browser.
    #[arg(long)]
    no_browser: bool,
    #[command(subcommand)]
    provider: Provider,
}

#[derive(Subcommand)]
enum Provider {
    /// Google Drive (OAuth client of type "Desktop app").
    Google {
        /// `drive` lets the kit and E7 read files you uploaded through the Drive UI.
        #[arg(long, default_value = "https://www.googleapis.com/auth/drive")]
        scope: String,
    },
    /// OneDrive via Microsoft Graph (app registration with a client secret).
    Microsoft,
}

struct Flow {
    name: &'static str,
    client_id_key: &'static str,
    client_secret_key: &'static str,
    token_key: &'static str,
    auth_url: &'static str,
    token_url: &'static str,
    redirect_uri: String,
    scope: String,
    extra_auth_params: Vec<(&'static str, &'static str)>,
    /// Send `scope` in the token request too (Microsoft wants it; Google ignores it).
    scope_in_token_request: bool,
}

fn pkce() -> (String, String) {
    let verifier = Alphanumeric.sample_string(&mut rand::rng(), 64);
    let challenge = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .encode(Sha256::digest(verifier.as_bytes()));
    (verifier, challenge)
}

fn open_browser(url: &str) {
    #[cfg(windows)]
    let r = std::process::Command::new("rundll32")
        .args(["url.dll,FileProtocolHandler", url])
        .spawn();
    #[cfg(target_os = "macos")]
    let r = std::process::Command::new("open").arg(url).spawn();
    #[cfg(all(unix, not(target_os = "macos")))]
    let r = std::process::Command::new("xdg-open").arg(url).spawn();
    if r.is_err() {
        eprintln!("(could not open a browser automatically)");
    }
}

/// Wait for the OAuth redirect on 127.0.0.1 and [::1] (browsers resolve `localhost`
/// to either) and return its query parameters.
async fn wait_for_redirect() -> anyhow::Result<Vec<(String, String)>> {
    let (tx, mut rx) = tokio::sync::mpsc::channel::<Vec<(String, String)>>(1);
    let mut bound = 0;
    for addr in ["127.0.0.1", "[::1]"] {
        let Ok(listener) = TcpListener::bind(format!("{addr}:{PORT}")).await else {
            continue;
        };
        bound += 1;
        let tx = tx.clone();
        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    continue;
                };
                let mut buf = vec![0u8; 8192];
                let n = sock.read(&mut buf).await.unwrap_or(0);
                let req = String::from_utf8_lossy(&buf[..n]).to_string();
                let path = req.split_whitespace().nth(1).unwrap_or("/").to_string();
                let params: Vec<(String, String)> = Url::parse(&format!("http://localhost{path}"))
                    .map(|u| {
                        u.query_pairs()
                            .map(|(k, v)| (k.into_owned(), v.into_owned()))
                            .collect()
                    })
                    .unwrap_or_default();
                let done = params.iter().any(|(k, _)| k == "code" || k == "error");
                let body = if done {
                    "<html><body style='font-family:sans-serif'><h2>Tessera: done.</h2>You can close this tab and go back to the terminal.</body></html>"
                } else {
                    "waiting for the OAuth redirect"
                };
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: text/html; charset=utf-8\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = sock.write_all(resp.as_bytes()).await;
                if done {
                    let _ = tx.send(params).await;
                    return;
                }
            }
        });
    }
    anyhow::ensure!(
        bound > 0,
        "port {PORT} is busy; close whatever is using it and retry"
    );
    drop(tx);
    tokio::time::timeout(Duration::from_secs(300), rx.recv())
        .await
        .map_err(|_| anyhow::anyhow!("no sign-in within 5 minutes"))?
        .ok_or_else(|| anyhow::anyhow!("listener stopped"))
}

fn get(params: &[(String, String)], key: &str) -> Option<String> {
    params
        .iter()
        .find(|(k, _)| k == key)
        .map(|(_, v)| v.clone())
}

async fn run(flow: Flow, secrets_path: &PathBuf, no_browser: bool) -> anyhow::Result<String> {
    let secrets = Secrets::load(secrets_path)?;
    let missing = |k: &str| {
        anyhow::anyhow!(
            "{k} is not set; add it to {} first (see docs/credentials-setup.md)",
            secrets_path.display()
        )
    };
    let client_id = secrets
        .get(flow.client_id_key)
        .ok_or_else(|| missing(flow.client_id_key))?;
    let client_secret = secrets
        .get(flow.client_secret_key)
        .ok_or_else(|| missing(flow.client_secret_key))?;

    let (verifier, challenge) = pkce();
    let state = Alphanumeric.sample_string(&mut rand::rng(), 24);
    let mut params = vec![
        ("client_id", client_id.as_str()),
        ("redirect_uri", flow.redirect_uri.as_str()),
        ("response_type", "code"),
        ("scope", flow.scope.as_str()),
        ("state", state.as_str()),
        ("code_challenge", challenge.as_str()),
        ("code_challenge_method", "S256"),
    ];
    params.extend(flow.extra_auth_params.iter().copied());
    let url = Url::parse_with_params(flow.auth_url, &params)?;

    let waiter = tokio::spawn(wait_for_redirect());
    // Give the listeners a moment to bind before the browser hits them.
    tokio::time::sleep(Duration::from_millis(200)).await;
    if no_browser {
        println!(
            "Open this URL in a browser on this machine to sign in to {}:\n\n{url}\n",
            flow.name
        );
    } else {
        println!("Opening your browser to sign in to {}.", flow.name);
        println!("If it does not open, paste this URL into a browser:\n\n{url}\n");
        open_browser(url.as_str());
    }

    let reply = waiter.await??;
    if let Some(err) = get(&reply, "error") {
        anyhow::bail!(
            "sign-in failed: {err}: {}",
            get(&reply, "error_description").unwrap_or_default()
        );
    }
    anyhow::ensure!(
        get(&reply, "state").as_deref() == Some(state.as_str()),
        "state mismatch; aborting"
    );
    let code = get(&reply, "code").ok_or_else(|| anyhow::anyhow!("redirect had no code"))?;

    let mut form = vec![
        ("client_id", client_id.as_str()),
        ("client_secret", client_secret.as_str()),
        ("code", code.as_str()),
        ("redirect_uri", flow.redirect_uri.as_str()),
        ("grant_type", "authorization_code"),
        ("code_verifier", verifier.as_str()),
    ];
    if flow.scope_in_token_request {
        form.push(("scope", flow.scope.as_str()));
    }
    let http = reqwest::Client::new();
    let resp = http.post(flow.token_url).form(&form).send().await?;
    let status = resp.status();
    let body: serde_json::Value = serde_json::from_str(&resp.text().await?).unwrap_or_default();
    if !status.is_success() {
        anyhow::bail!(
            "token exchange failed (HTTP {status}): {} {}",
            body["error"].as_str().unwrap_or(""),
            body["error_description"].as_str().unwrap_or("")
        );
    }
    let refresh = body["refresh_token"].as_str().ok_or_else(|| {
        anyhow::anyhow!("no refresh_token returned; for Google, remove the app's access at myaccount.google.com/permissions and retry")
    })?;
    let access = body["access_token"]
        .as_str()
        .unwrap_or_default()
        .to_string();

    Secrets::upsert_file(secrets_path, flow.token_key, refresh)?;
    println!(
        "Saved {} to {} (not printed).",
        flow.token_key,
        secrets_path.display()
    );
    Ok(access)
}

fn gib(v: &serde_json::Value) -> String {
    let n = v
        .as_str()
        .and_then(|s| s.parse::<f64>().ok())
        .or_else(|| v.as_f64());
    n.map(|b| format!("{:.1} GiB", b / (1u64 << 30) as f64))
        .unwrap_or_else(|| "?".into())
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    let http = reqwest::Client::new();
    match cli.provider {
        Provider::Google { scope } => {
            let flow = Flow {
                name: "Google Drive",
                client_id_key: "GDRIVE_CLIENT_ID",
                client_secret_key: "GDRIVE_CLIENT_SECRET",
                token_key: "GDRIVE_REFRESH_TOKEN",
                auth_url: "https://accounts.google.com/o/oauth2/v2/auth",
                token_url: "https://oauth2.googleapis.com/token",
                redirect_uri: format!("http://127.0.0.1:{PORT}/"),
                scope,
                // offline + consent: always return a refresh token.
                extra_auth_params: vec![("access_type", "offline"), ("prompt", "consent")],
                scope_in_token_request: false,
            };
            let access = run(flow, &cli.secrets, cli.no_browser).await?;
            let about: serde_json::Value = http
                .get("https://www.googleapis.com/drive/v3/about?fields=user(emailAddress),storageQuota(limit,usage)")
                .bearer_auth(&access)
                .send()
                .await?
                .json_value()
                .await;
            println!(
                "Signed in as {}; Drive storage used {} of {}.",
                about["user"]["emailAddress"].as_str().unwrap_or("?"),
                gib(&about["storageQuota"]["usage"]),
                gib(&about["storageQuota"]["limit"])
            );
        }
        Provider::Microsoft => {
            let flow = Flow {
                name: "OneDrive",
                client_id_key: "ONEDRIVE_CLIENT_ID",
                client_secret_key: "ONEDRIVE_CLIENT_SECRET",
                token_key: "ONEDRIVE_REFRESH_TOKEN",
                // `common` accepts personal and work accounts; OpenDAL refreshes there too.
                auth_url: "https://login.microsoftonline.com/common/oauth2/v2.0/authorize",
                token_url: "https://login.microsoftonline.com/common/oauth2/v2.0/token",
                redirect_uri: format!("http://localhost:{PORT}/"),
                // The scope OpenDAL's onedrive service refreshes with.
                scope: "offline_access Files.ReadWrite".into(),
                extra_auth_params: vec![("response_mode", "query"), ("prompt", "select_account")],
                scope_in_token_request: true,
            };
            let access = run(flow, &cli.secrets, cli.no_browser).await?;
            let drive: serde_json::Value = http
                .get("https://graph.microsoft.com/v1.0/me/drive?$select=driveType,quota")
                .bearer_auth(&access)
                .send()
                .await?
                .json_value()
                .await;
            println!(
                "OneDrive type {}; used {} of {}.",
                drive["driveType"].as_str().unwrap_or("?"),
                gib(&drive["quota"]["used"]),
                gib(&drive["quota"]["total"])
            );
        }
    }
    Ok(())
}

/// `reqwest` here is built without its `json` feature; parse by hand.
trait JsonValue {
    async fn json_value(self) -> serde_json::Value;
}

impl JsonValue for reqwest::Response {
    async fn json_value(self) -> serde_json::Value {
        let text = self.text().await.unwrap_or_default();
        serde_json::from_str(&text).unwrap_or_default()
    }
}
