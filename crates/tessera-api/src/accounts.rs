//! Self-serve accounts (Phase 2 week 23; spec: "Sign-up, email verification").

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use argon2::password_hash::{PasswordHash, PasswordHasher, PasswordVerifier, SaltString};
use argon2::Argon2;
use axum::Json;
use axum::extract::{Query, State};
use axum::http::StatusCode;
use axum::response::{Html, IntoResponse};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tessera_core::SecretString;
use tessera_core::ids::{new_id, random_token};
use tessera_core::vault::DataKey;
use tessera_db::accounts::{self, Signup};
use uuid::Uuid;

use crate::auth::{AuthContext, hash_secret, new_key};
use crate::extract::ApiJson;
use crate::problem::{FieldError, Problem};
use crate::state::AppState;
use crate::ts;

const SESSION_FOR: time::Duration = time::Duration::days(7);
const SIGNUPS_PER_MINUTE: u32 = 20;
const SIGNUPS_PER_ADDRESS_MINUTE: u32 = 5;
const LOGINS_PER_EMAIL_MINUTE: u32 = 10;
const LOGINS_PER_ADDRESS_MINUTE: u32 = 60;
/// Counters a limiter keeps at most.
pub const LIMITER_CAPACITY: usize = 100_000;

/// Simple per-process fixed-window limiter.
#[derive(Default)]
pub struct Limiter(Mutex<HashMap<String, (Instant, u32)>>);

impl Limiter {
    pub fn allow(&self, key: &str, per_minute: u32) -> bool {
        let mut m = self.0.lock().unwrap();
        if m.len() >= LIMITER_CAPACITY && !m.contains_key(key) {
            // Forget only finished windows; a live counter is never dropped. Still
            // full: refuse new keys until windows end (fail closed).
            m.retain(|_, (t, _)| t.elapsed() <= Duration::from_secs(60));
            if m.len() >= LIMITER_CAPACITY {
                return false;
            }
        }
        let e = m.entry(key.to_string()).or_insert((Instant::now(), 0));
        if e.0.elapsed() > Duration::from_secs(60) {
            *e = (Instant::now(), 0);
        }
        e.1 += 1;
        e.1 <= per_minute
    }
}

pub fn sha256(s: &str) -> Vec<u8> {
    Sha256::digest(s.as_bytes()).to_vec()
}

fn hash_password(pw: &str) -> Result<String, Problem> {
    let mut salt = [0u8; 16];
    rand::RngCore::fill_bytes(&mut rand::rng(), &mut salt);
    let salt = SaltString::encode_b64(&salt).map_err(|e| Problem::internal(e.to_string()))?;
    Argon2::default()
        .hash_password(pw.as_bytes(), &salt)
        .map(|h| h.to_string())
        .map_err(|e| Problem::internal(e.to_string()))
}

pub(crate) fn password_ok(pw: &str, hash: &str) -> bool {
    PasswordHash::new(hash).is_ok_and(|h| Argon2::default().verify_password(pw.as_bytes(), &h).is_ok())
}

fn valid_email(e: &str) -> bool {
    let Some((local, domain)) = e.split_once('@') else { return false };
    !local.is_empty() && domain.contains('.') && !domain.starts_with('.') && !domain.ends_with('.')
        && e.len() <= 254 && !e.chars().any(|c| c.is_whitespace() || c.is_control())
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SignupRequest {
    pub email: String,
    pub password: SecretString,
    #[serde(default)]
    pub organization: Option<String>,
}

/// The client's address (the TCP peer), when the server records it.
pub struct ClientAddr(pub Option<std::net::IpAddr>);

impl<S: Send + Sync> axum::extract::FromRequestParts<S> for ClientAddr {
    type Rejection = std::convert::Infallible;

    async fn from_request_parts(parts: &mut axum::http::request::Parts, _: &S) -> Result<Self, Self::Rejection> {
        Ok(ClientAddr(parts.extensions.get::<axum::extract::ConnectInfo<std::net::SocketAddr>>().map(|c| c.0.ip())))
    }
}

pub async fn signup(State(state): State<AppState>, addr: ClientAddr, ApiJson(req): ApiJson<SignupRequest>) -> Result<impl IntoResponse, Problem> {
    let per_address = addr.0.is_none_or(|ip| state.signup_limiter.allow(&format!("signup-ip:{ip}"), SIGNUPS_PER_ADDRESS_MINUTE));
    if !per_address || !state.signup_limiter.allow("signup", SIGNUPS_PER_MINUTE) {
        return Err(Problem::new(StatusCode::TOO_MANY_REQUESTS, "signup.rate_limited", "Too many sign-ups").detail("try again in a minute"));
    }
    let email = req.email.trim().to_lowercase();
    let mut errs = vec![];
    if !valid_email(&email) {
        errs.push(FieldError::new("email", "not an email address"));
    }
    let pw = req.password.expose();
    if pw.chars().count() < 10 || pw.len() > 256 {
        errs.push(FieldError::new("password", "10-256 characters"));
    }
    let org = req.organization.as_deref().map(str::trim).filter(|o| !o.is_empty()).unwrap_or(&email).to_string();
    if org.len() > 200 {
        errs.push(FieldError::new("organization", "at most 200 characters"));
    }
    if !errs.is_empty() {
        return Err(Problem::invalid("signup.invalid", errs));
    }
    let (tenant, user) = (new_id(), new_id());
    let dek = DataKey::generate();
    let wrapped = state.keys.wrap(tenant, &dek).await.map_err(|e| Problem::internal(e.to_string()))?;
    drop(dek);
    let (key_id, secret) = new_key();
    let verify = random_token(32);
    let password_hash = hash_password(pw)?;
    let mut c = state.db.pool().acquire().await?;
    accounts::signup(
        &mut c,
        &Signup {
            tenant_id: tenant,
            name: &org,
            wrapped_dek: &wrapped,
            dek_wrapper: state.keys.id(),
            user_id: user,
            email: &email,
            password_hash: &password_hash,
            verify_sha256: &sha256(&verify),
            key_id: &key_id,
            key_sha256: &hash_secret(secret.expose()),
        },
    )
    .await
    .map_err(|e| {
        if tessera_db::is_unique_violation(&e, accounts::EMAIL_INDEX) {
            Problem::new(StatusCode::CONFLICT, "signup.email_taken", "Email already registered").detail("sign in instead")
        } else {
            e.into()
        }
    })?;
    drop(c);
    let session = new_session(&state, tenant, user).await?;
    let link = format!("{}/verify-email?token={verify}", public_url(&state));
    let mut v = json!({
        "tenant_id": tenant,
        "user_id": user,
        "email": email,
        "email_verified": false,
        "plan": "free",
        "api_key": {"id": key_id, "secret": format!("{key_id}.{}", secret.expose())},
        "session": session,
    });
    if state.config.dev_mode {
        // No mail service yet: development hands the link back directly.
        v["verification_url"] = link.into();
    } else {
        tracing::warn!(tenant = %tenant, "email verification link not sent: no mail service configured");
    }
    Ok((StatusCode::CREATED, Json(v)))
}

fn public_url(state: &AppState) -> String {
    state
        .config
        .google
        .as_ref()
        .map(|g| g.public_url.clone())
        .or_else(|| std::env::var("TESSERA_PUBLIC_URL").ok())
        .unwrap_or_else(|| "http://127.0.0.1:8080".into())
        .trim_end_matches('/')
        .to_string()
}

async fn new_session(state: &AppState, tenant: Uuid, user: Uuid) -> Result<Value, Problem> {
    let token = format!("ses_{}", random_token(32));
    let expires = time::OffsetDateTime::now_utc() + SESSION_FOR;
    let mut tx = state.db.tenant_tx(tenant).await?;
    accounts::insert_session(&mut tx, tenant, user, &sha256(&token), expires).await?;
    tx.commit().await?;
    Ok(json!({"token": token, "expires_at": ts(expires)}))
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LoginRequest {
    pub email: String,
    pub password: SecretString,
}

pub async fn login(State(state): State<AppState>, addr: ClientAddr, ApiJson(req): ApiJson<LoginRequest>) -> Result<Json<Value>, Problem> {
    let email = req.email.trim().to_lowercase();
    let per_address = addr.0.is_none_or(|ip| state.signup_limiter.allow(&format!("login-ip:{ip}"), LOGINS_PER_ADDRESS_MINUTE));
    if !per_address || !state.signup_limiter.allow(&format!("login:{email}"), LOGINS_PER_EMAIL_MINUTE) {
        return Err(Problem::new(StatusCode::TOO_MANY_REQUESTS, "login.rate_limited", "Too many attempts"));
    }
    let wrong = || Problem::new(StatusCode::UNAUTHORIZED, "login.invalid", "Wrong email or password");
    let mut c = state.db.pool().acquire().await?;
    let row = accounts::login_lookup(&mut c, &email).await?;
    drop(c);
    let Some(row) = row else {
        // Same work as a real check, so timing does not tell which emails exist.
        let _ = password_ok(req.password.expose(), "$argon2id$v=19$m=19456,t=2,p=1$AAAAAAAAAAAAAAAAAAAAAA$AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA");
        return Err(wrong());
    };
    if !password_ok(req.password.expose(), &row.password_hash) {
        return Err(wrong());
    }
    if row.tenant_disabled {
        return Err(Problem::new(StatusCode::FORBIDDEN, "auth.tenant_disabled", "Tenant disabled"));
    }
    let session = new_session(&state, row.tenant_id, row.user_id).await?;
    Ok(Json(json!({"tenant_id": row.tenant_id, "user_id": row.user_id, "email_verified": row.verified, "session": session})))
}

pub async fn logout(State(state): State<AppState>, auth: AuthContext, headers: axum::http::HeaderMap) -> Result<impl IntoResponse, Problem> {
    if let Some(token) = crate::auth::session_token(&headers) {
        let mut tx = state.db.tenant_tx(auth.tenant_id).await?;
        accounts::revoke_session(&mut tx, auth.tenant_id, &sha256(&token)).await?;
        tx.commit().await?;
    }
    Ok(StatusCode::NO_CONTENT)
}

pub async fn me(State(state): State<AppState>, auth: AuthContext) -> Result<Json<Value>, Problem> {
    let mut tx = state.db.tenant_read_tx(auth.tenant_id).await?;
    let tenant = tessera_db::tenants::get(&mut tx, auth.tenant_id).await?.ok_or_else(|| Problem::internal("tenant row missing"))?;
    let user = match auth.user_id {
        Some(u) => accounts::get_user(&mut tx, auth.tenant_id, u).await?,
        None => None,
    };
    let unverified = accounts::unverified(&mut tx, auth.tenant_id).await?;
    tx.commit().await?;
    Ok(Json(json!({
        "tenant_id": tenant.id,
        "organization": tenant.name,
        "plan": tenant.plan,
        "email_verified": !unverified,
        "user": user.map(|u| json!({"id": u.id, "email": u.email, "role": u.role, "email_verified": u.email_verified_at.is_some()})),
        "auth": if auth.user_id.is_some() { "session" } else { "api_key" },
    })))
}

#[derive(Debug, Deserialize)]
pub struct VerifyQuery {
    pub token: Option<String>,
}

pub async fn verify_email(State(state): State<AppState>, Query(q): Query<VerifyQuery>) -> impl IntoResponse {
    let page = |status: StatusCode, title: &str, body: &str| {
        (status, Html(format!(
            "<!doctype html><meta charset=utf-8><title>Tessera</title><body style=\"font:16px system-ui;max-width:36em;margin:3em auto\"><h1>{title}</h1><p>{body}</p><p><a href=\"/dashboard\">Open the dashboard</a></p>"
        )))
    };
    let Some(token) = q.token.filter(|t| t.len() <= 128) else {
        return page(StatusCode::BAD_REQUEST, "Link incomplete", "This verification link is missing its token.");
    };
    let verified = async {
        let mut c = state.db.pool().acquire().await?;
        accounts::verify_email(&mut c, &sha256(&token)).await
    }
    .await;
    match verified {
        Ok(Some(_)) => page(StatusCode::OK, "Email verified", "Your account can now process and publish video."),
        Ok(None) => page(StatusCode::BAD_REQUEST, "Link expired", "This link was already used or is unknown. Sign in to see your account."),
        Err(_) => page(StatusCode::SERVICE_UNAVAILABLE, "Try again", "Verification is unavailable right now."),
    }
}

/// Refuse processing and publishing until the account's email is verified.
pub async fn require_verified(state: &AppState, tenant: Uuid) -> Result<(), Problem> {
    let mut tx = state.db.tenant_read_tx(tenant).await?;
    let unverified = accounts::unverified(&mut tx, tenant).await?;
    tx.commit().await?;
    if unverified {
        return Err(Problem::new(StatusCode::FORBIDDEN, "account.unverified", "Email not verified")
            .detail("open the verification link sent to your email, then try again"));
    }
    Ok(())
}
