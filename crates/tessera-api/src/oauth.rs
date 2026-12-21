//! Google Drive connect flow (spec: "Google Drive policy": "Default mode,
//! Tessera-owned client: drive.file scope plus the Google Picker. The user picks
//! files; no folder watching; no CASA needed").
//!
//! 1. `POST /v1/connections/google/authorize {name, root?}` returns Google's consent
//!    URL for Tessera's client, scope `drive.file`, with PKCE (S256).
//! 2. Google sends the browser to `GET /oauth/google/callback?code&state`; Tessera
//!    exchanges the code for a refresh token and creates the `gdrive` connection
//!    (its conformance check starts at once).
//! 3. `GET /v1/connections/{id}/picker` gives the browser what the Google Picker needs
//!    (a short-lived access token, the API key and the project number); each file the
//!    user picks becomes accessible to Tessera and is registered with
//!    `POST /v1/assets {connection_id, drive_file_id}`. `/drive/picker` is a page
//!    that does exactly this.
//!
//! **Customer-owned client** (spec: "Watch-folder mode, customer-owned client"): the
//! authorize call may carry the customer's own `client_id` and `client_secret` (a
//! Google Cloud project of theirs, Internal user type on Workspace: no 100-user cap,
//! no 7-day token limit) and a broader `scope` (`drive.readonly` or `drive`, for
//! watch folders). Quotas and any Drive charges then sit on their project; their
//! connections spend from their own project budget. They must add Tessera's
//! callback URL to the client's authorized redirect URIs.
//!
//! Pending authorizations live in this API process for 10 minutes (one API node; a
//! multi-node deployment needs them in D0, like tus sessions).

use std::time::{Duration, Instant};

use axum::Json;
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::{Html, IntoResponse};
use base64::Engine;
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tessera_core::{ConnectionState, Provider, SecretString};
use uuid::Uuid;

use crate::auth::AuthContext;
use crate::connections::{CreateConnection, create_connection};
use crate::extract::{ApiJson, path_id};
use crate::problem::{FieldError, Problem};
use crate::state::{AppState, GoogleConfig};
use tessera_connector::provider::Credentials;

pub const SCOPE: &str = "https://www.googleapis.com/auth/drive.file";
const PENDING_FOR: Duration = Duration::from_secs(600);

/// An authorization the user has not finished yet.
pub struct Pending {
    tenant: Uuid,
    name: String,
    root: Option<String>,
    verifier: SecretString,
    created: Instant,
    /// The customer's own OAuth client, if they brought one.
    client: Option<(String, SecretString)>,
    scope: String,
}

/// Scopes a customer-owned client may ask for (Tessera's own client: `drive.file` only).
const CUSTOMER_SCOPES: &[(&str, &str)] = &[
    ("drive.file", "https://www.googleapis.com/auth/drive.file"),
    ("drive.readonly", "https://www.googleapis.com/auth/drive.readonly https://www.googleapis.com/auth/drive.file"),
    ("drive", "https://www.googleapis.com/auth/drive"),
];

fn google(state: &AppState) -> Result<&GoogleConfig, Problem> {
    state.config.google.as_ref().ok_or_else(|| {
        Problem::new(StatusCode::SERVICE_UNAVAILABLE, "google.not_configured", "Google Drive unavailable")
            .detail("this Tessera has no Google OAuth client (TESSERA_GOOGLE_CLIENT_ID / TESSERA_GOOGLE_CLIENT_SECRET)")
    })
}

fn redirect_uri(g: &GoogleConfig) -> String {
    format!("{}/oauth/google/callback", g.public_url.trim_end_matches('/'))
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Authorize {
    pub name: String,
    #[serde(default)]
    pub root: Option<String>,
    /// Customer-owned client mode.
    #[serde(default)]
    pub client_id: Option<String>,
    #[serde(default)]
    pub client_secret: Option<SecretString>,
    /// `drive.file` (default), or with a customer-owned client `drive.readonly` / `drive`.
    #[serde(default)]
    pub scope: Option<String>,
}

pub async fn authorize(
    State(state): State<AppState>,
    auth: AuthContext,
    ApiJson(req): ApiJson<Authorize>,
) -> Result<Json<Value>, Problem> {
    let g = google(&state)?;
    let name = req.name.trim().to_string();
    if name.is_empty() || name.len() > 200 {
        return Err(Problem::invalid("connection.invalid_options", vec![FieldError::new("name", "must be 1-200 characters")]));
    }
    if let Some(r) = &req.root
        && let Err(m) = tessera_connector::provider::normalize_root(r)
    {
        return Err(Problem::invalid("connection.invalid_options", vec![FieldError::new("root", m)]));
    }
    let client = match (req.client_id.as_deref().map(str::trim), req.client_secret) {
        (None, None) => None,
        (Some(id), Some(secret)) if id.ends_with(".apps.googleusercontent.com") && !secret.is_empty() => {
            Some((id.to_string(), secret))
        }
        _ => {
            return Err(Problem::invalid(
                "connection.invalid_options",
                vec![FieldError::new("client_id", "pass both client_id (…apps.googleusercontent.com) and client_secret, or neither")],
            ));
        }
    };
    let scope = match (req.scope.as_deref().unwrap_or("drive.file"), &client) {
        ("drive.file", _) => SCOPE.to_string(),
        (s, Some(_)) => match CUSTOMER_SCOPES.iter().find(|(name, _)| *name == s) {
            Some((_, full)) => full.to_string(),
            None => {
                return Err(Problem::invalid("connection.invalid_options", vec![FieldError::new("scope", "drive.file, drive.readonly or drive")]));
            }
        },
        (_, None) => {
            return Err(Problem::invalid(
                "connection.invalid_options",
                vec![FieldError::new("scope", "Tessera's own client uses drive.file only; broader scopes need your own OAuth client (client_id, client_secret)")],
            ));
        }
    };
    let client_id = client.as_ref().map(|(id, _)| id.clone()).unwrap_or_else(|| g.client_id.clone());
    let nonce = tessera_core::ids::random_token(24);
    let verifier = tessera_core::ids::random_token(48);
    let challenge = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(Sha256::digest(verifier.as_bytes()));
    {
        let mut pending = state.google_pending.lock().unwrap();
        pending.retain(|_, p| p.created.elapsed() < PENDING_FOR);
        if pending.len() > 10_000 {
            return Err(Problem::new(StatusCode::SERVICE_UNAVAILABLE, "google.busy", "Too many pending authorizations"));
        }
        pending.insert(
            nonce.clone(),
            Pending {
                tenant: auth.tenant_id,
                name,
                root: req.root,
                verifier: SecretString::new(verifier),
                created: Instant::now(),
                client,
                scope: scope.clone(),
            },
        );
    }
    let mut url = url::Url::parse(&g.auth_url).map_err(|_| Problem::internal("google auth url"))?;
    url.query_pairs_mut()
        .append_pair("client_id", &client_id)
        .append_pair("redirect_uri", &redirect_uri(g))
        .append_pair("response_type", "code")
        .append_pair("scope", &scope)
        // A refresh token, every time (Drive connections must outlive the session).
        .append_pair("access_type", "offline")
        .append_pair("prompt", "consent")
        .append_pair("state", &nonce)
        .append_pair("code_challenge", &challenge)
        .append_pair("code_challenge_method", "S256");
    Ok(Json(json!({
        "authorize_url": url.as_str(),
        "redirect_uri": redirect_uri(g),
        "scope": scope,
        "oauth_client": if client_id == g.client_id { "tessera" } else { "customer" },
        "expires_in": PENDING_FOR.as_secs(),
    })))
}

#[derive(Debug, Deserialize)]
pub struct Callback {
    pub code: Option<String>,
    pub state: Option<String>,
    pub error: Option<String>,
}

fn page(status: StatusCode, title: &str, body: &str) -> (StatusCode, Html<String>) {
    let esc = |s: &str| s.replace('&', "&amp;").replace('<', "&lt;").replace('>', "&gt;");
    (
        status,
        Html(format!(
            "<!doctype html><meta charset=utf-8><title>Tessera: {t}</title>\
             <body style=\"font:16px system-ui;max-width:40em;margin:3em auto\"><h1>{t}</h1><p>{b}</p>",
            t = esc(title),
            b = body
        )),
    )
}

pub async fn callback(State(state): State<AppState>, Query(q): Query<Callback>) -> impl IntoResponse {
    let esc = |s: &str| s.replace('&', "&amp;").replace('<', "&lt;").replace('>', "&gt;");
    let pending = q.state.as_deref().and_then(|s| state.google_pending.lock().unwrap().remove(s));
    let Some(p) = pending.filter(|p| p.created.elapsed() < PENDING_FOR) else {
        return page(StatusCode::BAD_REQUEST, "Link expired", "This authorization is unknown or older than 10 minutes. Start again from Tessera.");
    };
    if let Some(e) = &q.error {
        return page(StatusCode::BAD_REQUEST, "Not connected", &format!("Google did not grant access ({}).", esc(e)));
    }
    let Some(code) = q.code.as_deref() else {
        return page(StatusCode::BAD_REQUEST, "Not connected", "Google sent no authorization code.");
    };
    let Ok(g) = google(&state) else {
        return page(StatusCode::SERVICE_UNAVAILABLE, "Not connected", "Google Drive is not configured on this Tessera.");
    };
    let (client_id, client_secret) = match &p.client {
        Some((id, secret)) => (id.clone(), secret.clone()),
        None => (g.client_id.clone(), g.client_secret.clone()),
    };
    let (refresh, granted) = match exchange(g, &client_id, &client_secret, code, &p.verifier).await {
        Ok(r) => r,
        Err(msg) => return page(StatusCode::BAD_GATEWAY, "Not connected", &esc(&msg)),
    };
    let req = CreateConnection {
        name: p.name.clone(),
        provider: Provider::Gdrive,
        root: p.root.clone(),
        bucket: None,
        region: None,
        endpoint: None,
        account_id: None,
        path: None,
        emulate_drive: None,
        oauth_scope: Some(granted.unwrap_or_else(|| p.scope.clone())),
        home_region: None,
        // Chosen after the connect flow: PATCH /v1/connections/{id}.
        streaming_connection_id: None,
        credentials: Credentials {
            refresh_token: Some(refresh),
            client_id: Some(SecretString::new(client_id)),
            client_secret: Some(client_secret),
            ..Default::default()
        },
    };
    match create_connection(&state, p.tenant, req).await {
        Ok(row) => page(
            StatusCode::OK,
            "Google Drive connected",
            &format!(
                "Connection <code>{id}</code> ({name}) is being verified. \
                 <a href=\"/drive/picker?connection={id}\">Pick videos</a>, or close this tab.",
                id = row.id,
                name = esc(&row.name)
            ),
        ),
        Err(p) => page(p.status, "Not connected", &esc(&p.detail.unwrap_or_else(|| p.title.to_string()))),
    }
}

/// Authorization code -> refresh token (PKCE).
async fn exchange(
    g: &GoogleConfig,
    client_id: &str,
    client_secret: &SecretString,
    code: &str,
    verifier: &SecretString,
) -> Result<(SecretString, Option<String>), String> {
    let resp = reqwest::Client::new()
        .post(&g.token_url)
        .timeout(Duration::from_secs(20))
        .form(&[
            ("code", code),
            ("client_id", client_id),
            ("client_secret", client_secret.expose()),
            ("redirect_uri", redirect_uri(g).as_str()),
            ("grant_type", "authorization_code"),
            ("code_verifier", verifier.expose()),
        ])
        .send()
        .await
        .map_err(|e| format!("could not reach Google ({})", e.without_url()))?;
    let status = resp.status();
    let v: Value = serde_json::from_str(&resp.text().await.unwrap_or_default()).unwrap_or_default();
    if !status.is_success() {
        return Err(format!("Google refused the code: {}", v["error"].as_str().unwrap_or("unknown error")));
    }
    let granted = v["scope"].as_str().map(str::to_string);
    v["refresh_token"]
        .as_str()
        .filter(|t| !t.is_empty())
        .map(|t| (SecretString::new(t), granted))
        .ok_or_else(|| {
            "Google returned no refresh token. Remove Tessera at myaccount.google.com/permissions and connect again.".into()
        })
}

/// `GET /v1/connections/{id}/picker`: what the Google Picker needs for this connection.
pub async fn picker(State(state): State<AppState>, auth: AuthContext, Path(id): Path<String>) -> Result<Json<Value>, Problem> {
    let g = google(&state)?;
    let id = path_id(&id, "connection")?;
    let (Some(key), Some(app)) = (&g.picker_api_key, &g.app_id) else {
        return Err(Problem::new(StatusCode::SERVICE_UNAVAILABLE, "google.picker_not_configured", "Picker unavailable")
            .detail("set TESSERA_GOOGLE_PICKER_API_KEY and TESSERA_GOOGLE_APP_ID (the Cloud project number)"));
    };
    let mut tx = state.db.tenant_tx(auth.tenant_id).await?;
    let row = tessera_db::connections::get(&mut tx, auth.tenant_id, id)
        .await?
        .filter(|c| c.provider == Provider::Gdrive.as_str())
        .ok_or_else(|| Problem::not_found("Drive connection"))?;
    if row.state != ConnectionState::Active.as_str() {
        return Err(Problem::new(StatusCode::CONFLICT, "connection.not_active", "Connection not active"));
    }
    let dek = state.tenant_dek(&mut tx, auth.tenant_id).await?;
    tx.commit().await?;
    if row.options.0.get("oauth_client").and_then(|v| v.as_str()) == Some("customer") {
        return Err(Problem::new(StatusCode::CONFLICT, "google.picker_tessera_client_only", "Picker unavailable")
            .detail("the Picker runs in Tessera's Google project; a connection with your own OAuth client registers files by drive_file_id (or, from week 21, watch folders)"));
    }
    let (conn, _) = crate::verify::open_row(&row, &dek, false)?;
    drop(dek);
    let token = conn
        .drive()
        .ok_or_else(|| Problem::internal("Drive client missing"))?
        .access_token()
        .await
        .map_err(|e| Problem::new(StatusCode::BAD_GATEWAY, "connection.token_refresh_failed", "Google refused the token").detail(e.to_string()))?;
    Ok(Json(json!({
        "access_token": token,
        "developer_key": key,
        "app_id": app,
        "client_id": g.client_id,
        "scope": SCOPE,
    })))
}

/// `/drive/picker`: connect Drive, pick videos, register them.
pub async fn picker_page() -> Html<&'static str> {
    Html(include_str!("picker.html"))
}
