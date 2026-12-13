//! Tenant API keys (spec: "authenticated with tenant API keys (key ID plus secret,
//! HMAC or bearer)").
//!
//! A key is an id (`ak_` + 20 hex) and a 256-bit secret. Clients send either
//! - `Authorization: Basic base64(<key id>:<secret>)`, or
//! - `Authorization: Bearer <key id>.<secret>`.
//!
//! Unknown ids, wrong secrets and revoked keys all get the same 401, so the
//! response is no oracle for which key ids exist. HMAC request signing is not
//! implemented yet.

use std::time::{Duration, Instant};

use axum::extract::{FromRequestParts, Request, State};
use axum::http::request::Parts;
use axum::http::{HeaderMap, StatusCode, header};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use sha2::{Digest, Sha256};
use tessera_core::SecretString;
use tessera_core::ids::{random_hex, random_token};
use tessera_db::api_keys;
use uuid::Uuid;

use crate::problem::Problem;
use crate::state::AppState;

/// The authenticated caller, available to every `/v1` handler.
#[derive(Debug, Clone)]
pub struct AuthContext {
    pub tenant_id: Uuid,
    /// The API key, or `session` for a dashboard session.
    pub key_id: String,
    /// The signed-in user (dashboard sessions only).
    pub user_id: Option<Uuid>,
}

/// A dashboard session token (`Bearer ses_…`), if that is what was sent.
pub fn session_token(headers: &HeaderMap) -> Option<String> {
    let v = headers.get(header::AUTHORIZATION)?.to_str().ok()?;
    let (scheme, rest) = v.split_once(' ')?;
    let t = rest.trim();
    (scheme.eq_ignore_ascii_case("bearer") && t.starts_with("ses_") && t.len() <= 128).then(|| t.to_string())
}

impl<S: Send + Sync> FromRequestParts<S> for AuthContext {
    type Rejection = Problem;

    async fn from_request_parts(parts: &mut Parts, _: &S) -> Result<Self, Self::Rejection> {
        parts
            .extensions
            .get::<AuthContext>()
            .cloned()
            .ok_or_else(|| Problem::internal("handler mounted outside the auth layer"))
    }
}

/// A new key: (id, secret). The secret is shown to the caller once and stored only
/// as its SHA-256.
pub fn new_key() -> (String, SecretString) {
    (
        format!("ak_{}", random_hex(10)),
        SecretString::new(random_token(32)),
    )
}

pub fn hash_secret(secret: &str) -> [u8; 32] {
    Sha256::digest(secret.as_bytes()).into()
}

fn is_key_id(s: &str) -> bool {
    s.len() == 23
        && s.starts_with("ak_")
        && s[3..]
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

fn unauthorized(code: &'static str, detail: &'static str) -> Problem {
    Problem::new(StatusCode::UNAUTHORIZED, code, "Unauthorized")
        .detail(detail)
        .header(header::WWW_AUTHENTICATE, "Basic realm=\"tessera\", Bearer")
}

fn invalid() -> Problem {
    unauthorized("auth.invalid_credentials", "API key is unknown, revoked or wrong")
}

/// Parse the Authorization header into (key id, secret).
pub fn parse_authorization(headers: &HeaderMap) -> Result<(String, SecretString), Problem> {
    let Some(value) = headers.get(header::AUTHORIZATION) else {
        return Err(unauthorized(
            "auth.missing_credentials",
            "send an API key with Basic or Bearer authorization",
        ));
    };
    let value = value.to_str().map_err(|_| invalid())?;
    let (scheme, rest) = value.split_once(' ').ok_or_else(invalid)?;
    let (id, secret) = if scheme.eq_ignore_ascii_case("basic") {
        let decoded = STANDARD.decode(rest.trim()).map_err(|_| invalid())?;
        let decoded = String::from_utf8(decoded).map_err(|_| invalid())?;
        let decoded = SecretString::new(decoded);
        let (id, secret) = decoded.expose().split_once(':').ok_or_else(invalid)?;
        (id.to_string(), SecretString::new(secret))
    } else if scheme.eq_ignore_ascii_case("bearer") {
        let (id, secret) = rest.trim().split_once('.').ok_or_else(invalid)?;
        (id.to_string(), SecretString::new(secret))
    } else {
        return Err(invalid());
    };
    if !is_key_id(&id) || secret.is_empty() {
        return Err(invalid());
    }
    Ok((id, secret))
}

/// Middleware for `/v1`: authenticates the key and attaches [`AuthContext`].
pub async fn layer(State(state): State<AppState>, mut req: Request, next: Next) -> Response {
    match authenticate(&state, req.headers()).await {
        Ok(ctx) => {
            req.extensions_mut().insert(ctx);
            next.run(req).await
        }
        Err(p) => p.into_response(),
    }
}

async fn authenticate(state: &AppState, headers: &HeaderMap) -> Result<AuthContext, Problem> {
    if let Some(token) = session_token(headers) {
        let mut conn = state.db.pool().acquire().await?;
        let found = tessera_db::accounts::session_lookup(&mut conn, &crate::accounts::sha256(&token)).await?;
        drop(conn);
        let Some(s) = found.filter(|s| s.valid) else {
            return Err(unauthorized("auth.session_expired", "the session expired or was revoked: sign in again"));
        };
        if s.tenant_disabled {
            return Err(Problem::new(StatusCode::FORBIDDEN, "auth.tenant_disabled", "Tenant disabled"));
        }
        return Ok(AuthContext { tenant_id: s.tenant_id, key_id: "session".into(), user_id: Some(s.user_id) });
    }
    let (key_id, secret) = parse_authorization(headers)?;
    let mut conn = state.db.pool().acquire().await?;
    let Some(found) = api_keys::auth_lookup(&mut conn, &key_id).await? else {
        return Err(invalid());
    };
    drop(conn);
    if !ct_eq(&hash_secret(secret.expose()), &found.secret_sha256) || found.revoked {
        return Err(invalid());
    }
    if found.tenant_disabled {
        return Err(Problem::new(
            StatusCode::FORBIDDEN,
            "auth.tenant_disabled",
            "Tenant disabled",
        ));
    }
    touch(state, found.tenant_id, &key_id).await;
    Ok(AuthContext {
        tenant_id: found.tenant_id,
        key_id,
        user_id: None,
    })
}

/// Record key use at most once a minute per key and process.
async fn touch(state: &AppState, tenant: Uuid, key_id: &str) {
    {
        let mut seen = state.key_touched.lock().unwrap();
        let now = Instant::now();
        match seen.get(key_id) {
            Some(t) if now.duration_since(*t) < Duration::from_secs(60) => return,
            _ => {
                seen.insert(key_id.to_string(), now);
            }
        }
    }
    let res = async {
        let mut tx = state.db.tenant_tx(tenant).await?;
        api_keys::touch(&mut tx, tenant, key_id).await?;
        tx.commit().await
    }
    .await;
    if let Err(e) = res {
        tracing::warn!(error = %e, "could not record API key use");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::HeaderValue;

    fn headers(v: &str) -> HeaderMap {
        let mut h = HeaderMap::new();
        h.insert(header::AUTHORIZATION, HeaderValue::from_str(v).unwrap());
        h
    }

    #[test]
    fn parses_basic_and_bearer() {
        let (id, secret) = new_key();
        let basic = STANDARD.encode(format!("{id}:{}", secret.expose()));
        let (i, s) = parse_authorization(&headers(&format!("Basic {basic}"))).unwrap();
        assert_eq!((i.as_str(), s.expose()), (id.as_str(), secret.expose()));
        let (i, s) =
            parse_authorization(&headers(&format!("Bearer {id}.{}", secret.expose()))).unwrap();
        assert_eq!((i.as_str(), s.expose()), (id.as_str(), secret.expose()));
    }

    #[test]
    fn rejects_malformed() {
        assert_eq!(
            parse_authorization(&HeaderMap::new()).unwrap_err().code,
            "auth.missing_credentials"
        );
        for bad in [
            "Bearer nodot",
            "Bearer ak_zz.secret",
            "Bearer ak_0123456789abcdef0123.",
            "Token abc",
            "Basic !!!",
        ] {
            assert_eq!(
                parse_authorization(&headers(bad)).unwrap_err().code,
                "auth.invalid_credentials",
                "{bad}"
            );
        }
    }

    #[test]
    fn constant_time_eq() {
        assert!(ct_eq(b"abc", b"abc"));
        assert!(!ct_eq(b"abc", b"abd"));
        assert!(!ct_eq(b"abc", b"ab"));
    }
}
