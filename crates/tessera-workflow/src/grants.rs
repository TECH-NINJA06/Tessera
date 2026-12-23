//! Least privilege for job workers (Phase 3 week 33 acceptance: "credential exfiltration attempts from a compromised
//! worker fail"; spec: "decrypted only inside the connector process for the duration of a call").

use std::sync::Arc;
use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use serde::{Deserialize, Serialize};
use tessera_connector::Connection;
use tessera_connector::provider::{self, SealedConnection};
use tessera_core::SecretString;
use tessera_core::vault::{self, DataKey, KeyWrapper};
use tessera_db::Tx;
use tessera_db::connections::ConnectionRow;
use uuid::Uuid;
use zeroize::Zeroizing;

/// How long a grant is good for. Workers ask again for a later step.
pub const GRANT_TTL: Duration = Duration::from_secs(15 * 60);
const GRANT_KEY_LABEL: &str = "tessera:grant-key:v1:";
pub const TOKEN_PREFIX: &str = "twk_";

/// A worker's token: `twk_<worker id, 32 hex>.<secret>`.
pub struct WorkerToken {
    pub id: Uuid,
    secret: SecretString,
}

impl std::fmt::Debug for WorkerToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "WorkerToken({}, [redacted])", self.id)
    }
}

impl WorkerToken {
    /// A new token for worker `id`: (token, its text, shown once).
    pub fn generate(id: Uuid) -> (WorkerToken, SecretString) {
        let secret = tessera_core::ids::random_token(32);
        let text = SecretString::new(format!("{TOKEN_PREFIX}{}.{secret}", id.simple()));
        (WorkerToken { id, secret: SecretString::new(secret) }, text)
    }

    pub fn parse(s: &str) -> Option<WorkerToken> {
        let (id, secret) = s.trim().strip_prefix(TOKEN_PREFIX)?.split_once('.')?;
        if secret.len() < 32 || secret.len() > 128 {
            return None;
        }
        Some(WorkerToken { id: Uuid::parse_str(id).ok()?, secret: SecretString::new(secret) })
    }

    /// What D0 stores to authenticate the token.
    pub fn verifier(&self) -> [u8; 32] {
        use sha2::Digest;
        sha2::Sha256::digest(self.secret.expose().as_bytes()).into()
    }

    /// The key grants for this worker are sealed under. The broker keeps it wrapped
    /// by the master key; the worker derives it from its token.
    pub fn grant_key(&self) -> DataKey {
        DataKey::derive(GRANT_KEY_LABEL, self.secret.expose().as_bytes())
    }

    fn header(&self) -> String {
        format!("Bearer {TOKEN_PREFIX}{}.{}", self.id.simple(), self.secret.expose())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GrantRequest {
    pub tenant_id: Uuid,
    pub revision_id: Uuid,
    pub connection_id: Uuid,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GrantResponse {
    pub grant_id: Uuid,
    /// Unix seconds.
    pub expires_at: i64,
    /// The connection's credentials sealed under the worker's grant key, base64.
    pub sealed: String,
}

/// Associated data of a grant: it opens only for this worker, tenant, revision,
/// connection, grant id and expiry.
pub fn grant_aad(worker: Uuid, r: &GrantRequest, grant: Uuid, expires_at: i64) -> Vec<u8> {
    format!("tessera:grant:v1:{worker}:{}:{}:{}:{grant}:{expires_at}", r.tenant_id, r.revision_id, r.connection_id).into_bytes()
}

#[derive(Debug, thiserror::Error)]
pub enum GrantError {
    /// The broker is unreachable or failed: try again.
    #[error("credential broker unavailable: {0}")]
    Unavailable(String),
    /// The broker said no (no work in flight, wrong connection, region, revoked).
    #[error("credential grant refused: {0}")]
    Refused(String),
    #[error("credential grant unreadable: {0}")]
    Invalid(String),
}

/// A worker's client for the credential broker.
pub struct GrantClient {
    url: String,
    token: WorkerToken,
    http: reqwest::Client,
}

impl std::fmt::Debug for GrantClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GrantClient").field("url", &self.url).field("worker", &self.token.id).finish()
    }
}

impl GrantClient {
    /// `broker`: the API's base URL (`TESSERA_BROKER_URL`).
    pub fn new(broker: &str, token: WorkerToken) -> Self {
        let http = reqwest::Client::builder().timeout(Duration::from_secs(10)).build().expect("http client");
        GrantClient { url: format!("{}/internal/v1/credential-grants", broker.trim_end_matches('/')), token, http }
    }

    pub fn worker_id(&self) -> Uuid {
        self.token.id
    }

    /// The credentials of `connection` for work on `revision`, in clear (wiped on drop).
    pub async fn credentials(&self, tenant: Uuid, revision: Uuid, connection: Uuid) -> Result<Zeroizing<Vec<u8>>, GrantError> {
        let req = GrantRequest { tenant_id: tenant, revision_id: revision, connection_id: connection };
        let resp = self
            .http
            .post(&self.url)
            .header(reqwest::header::AUTHORIZATION, self.token.header())
            .json(&req)
            .send()
            .await
            .map_err(|e| GrantError::Unavailable(e.without_url().to_string()))?;
        let status = resp.status();
        if status.is_server_error() || status == reqwest::StatusCode::TOO_MANY_REQUESTS {
            return Err(GrantError::Unavailable(format!("HTTP {}", status.as_u16())));
        }
        if !status.is_success() {
            let body: serde_json::Value = resp.json().await.unwrap_or_default();
            return Err(GrantError::Refused(body["code"].as_str().unwrap_or("grant.refused").to_string()));
        }
        let g: GrantResponse = resp.json().await.map_err(|e| GrantError::Invalid(e.to_string()))?;
        open_grant(&self.token, &req, &g)
    }
}

/// Open a grant with the worker's token (checks its expiry too).
pub fn open_grant(token: &WorkerToken, req: &GrantRequest, g: &GrantResponse) -> Result<Zeroizing<Vec<u8>>, GrantError> {
    let now = time::OffsetDateTime::now_utc().unix_timestamp();
    if g.expires_at <= now {
        return Err(GrantError::Invalid("expired".into()));
    }
    let sealed = STANDARD.decode(&g.sealed).map_err(|_| GrantError::Invalid("not base64".into()))?;
    vault::open(&token.grant_key(), &grant_aad(token.id, req, g.grant_id, g.expires_at), &sealed)
        .map_err(|e| GrantError::Invalid(e.to_string()))
}

/// Where a worker's connection credentials come from.
#[derive(Debug, Clone)]
pub enum CredentialSource {
    /// The control plane (the API, its in-process engine, admin commands): the
    /// master key, every tenant.
    Vault(KeyWrapper),
    /// A remote worker: job-scoped grants from the broker, nothing else.
    Grants(Arc<GrantClient>),
    /// A customer-VPC worker: credentials local to the customer's account, by connection id.
    Customer(Arc<crate::vpc::LocalCredentials>),
}

impl From<KeyWrapper> for CredentialSource {
    fn from(k: KeyWrapper) -> Self {
        CredentialSource::Vault(k)
    }
}

/// Why a connection did not open.
#[derive(Debug)]
pub enum OpenFailure {
    /// Infrastructure (database, broker): retry.
    Retry(String),
    /// The broker refused the grant.
    Refused(String),
    /// The connection itself is bad (options, credentials).
    Invalid(String),
}

impl std::fmt::Display for OpenFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            OpenFailure::Retry(e) | OpenFailure::Invalid(e) => f.write_str(e),
            OpenFailure::Refused(e) => write!(f, "credential grant refused: {e}"),
        }
    }
}

pub fn sealed_of(row: &ConnectionRow) -> SealedConnection<'_> {
    SealedConnection {
        id: row.id,
        tenant_id: row.tenant_id,
        provider: &row.provider,
        options: &row.options.0,
        credentials: row.credentials.as_deref(),
        capabilities: row.capabilities.as_ref().map(|c| &c.0),
    }
}

impl CredentialSource {
    /// The master keys, when this process has them.
    pub fn keys(&self) -> Option<&KeyWrapper> {
        match self {
            CredentialSource::Vault(k) => Some(k),
            CredentialSource::Grants(_) | CredentialSource::Customer(_) => None,
        }
    }

    /// Open `row` for work on `revision`. `tx` is the tenant's transaction (the vault
    /// reads the wrapped data key with it).
    pub async fn open(&self, tx: &mut Tx, revision: Uuid, row: &ConnectionRow) -> Result<Connection, OpenFailure> {
        if row.customer_held() && !matches!(self, CredentialSource::Customer(_)) {
            return Err(OpenFailure::Invalid("connection.customer_held: its credentials stay in the customer's account".into()));
        }
        let opened = match self {
            CredentialSource::Vault(keys) => {
                let t = tessera_db::tenants::get(tx, row.tenant_id)
                    .await
                    .map_err(|e| OpenFailure::Retry(e.to_string()))?
                    .ok_or_else(|| OpenFailure::Retry("tenant row missing".into()))?;
                let dek = keys.unwrap(&t.dek_wrapper, row.tenant_id, &t.wrapped_dek).await.map_err(|e| OpenFailure::Retry(e.to_string()))?;
                provider::open_sealed(&sealed_of(row), &dek, false)
            }
            CredentialSource::Grants(client) => {
                let plain = client.credentials(row.tenant_id, revision, row.id).await.map_err(|e| match e {
                    GrantError::Unavailable(m) => OpenFailure::Retry(m),
                    GrantError::Refused(m) => OpenFailure::Refused(m),
                    GrantError::Invalid(m) => OpenFailure::Retry(format!("grant: {m}")),
                })?;
                provider::open_unsealed(&sealed_of(row), &plain, false)
            }
            CredentialSource::Customer(local) => {
                let spec = crate::vpc::ConnSpec::of(row);
                return local.open(&spec, false).map(|(c, _)| c).map_err(OpenFailure::Invalid);
            }
        };
        opened.map(|(c, _)| c).map_err(|e| OpenFailure::Invalid(e.to_string()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tokens_parse_and_grants_bind_to_their_worker() {
        let (t, text) = WorkerToken::generate(Uuid::now_v7());
        let back = WorkerToken::parse(text.expose()).unwrap();
        assert_eq!((back.id, back.verifier()), (t.id, t.verifier()));
        assert!(!format!("{back:?}").contains(&text.expose()[40..]));
        assert!(WorkerToken::parse("twk_nothex.secret").is_none() && WorkerToken::parse("ak_x.y").is_none());
        let req = GrantRequest { tenant_id: Uuid::now_v7(), revision_id: Uuid::now_v7(), connection_id: Uuid::now_v7() };
        let (gid, exp) = (Uuid::now_v7(), time::OffsetDateTime::now_utc().unix_timestamp() + 60);
        let sealed = vault::seal(&t.grant_key(), &grant_aad(t.id, &req, gid, exp), b"{\"k\":1}");
        let g = GrantResponse { grant_id: gid, expires_at: exp, sealed: STANDARD.encode(&sealed) };
        assert_eq!(open_grant(&back, &req, &g).unwrap().as_slice(), b"{\"k\":1}");
        // Another worker, another connection, a stretched expiry: nothing opens.
        let (other, _) = WorkerToken::generate(t.id);
        assert!(open_grant(&other, &req, &g).is_err());
        let moved = GrantRequest { connection_id: Uuid::now_v7(), ..req.clone() };
        assert!(open_grant(&back, &moved, &g).is_err());
        assert!(open_grant(&back, &req, &GrantResponse { expires_at: exp + 3600, ..g.clone() }).is_err());
        assert!(open_grant(&back, &req, &GrantResponse { expires_at: 1, ..g }).is_err());
    }
}
