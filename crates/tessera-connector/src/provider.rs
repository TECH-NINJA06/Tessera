//! Tenant connections: provider-specific options, their validation, the OpenDAL
//! option map, and opening a connection from its sealed D0 form.
//!
//! Tenants never pass OpenDAL options directly. The API accepts a fixed set of
//! fields per provider and builds the map itself, so a tenant cannot, for example,
//! set GCS `credential_path` to read a file on the server, or leave S3 credentials
//! empty and inherit the server's own AWS credentials from its environment.

use std::collections::BTreeMap;
use std::net::IpAddr;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Map, Value};
use tessera_core::{Provider, SecretString};
use zeroize::Zeroizing;

use tessera_core::FieldError;

/// Non-secret connection options, stored in D0 as given (and returned by the API).
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct ConnectionOptions {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bucket: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub region: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,
    /// Cloudflare account id (R2).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub account_id: Option<String>,
    /// Directory on the API host (`fs`, development only).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    /// Development only (`fs`): behave like a Tier B drive (read-once ingest into
    /// D1, one file per chunk), so drive behavior is testable without a cloud drive.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub emulate_drive: Option<bool>,
    /// gdrive, set by the server: `tessera` (Tessera's OAuth client, drive.file) or
    /// `customer` (the customer's own client and Cloud project).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub oauth_client: Option<String>,
    /// gdrive, set by the server: the scopes Google granted (watch folders need more
    /// than `drive.file`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub oauth_scope: Option<String>,
}

impl ConnectionOptions {
    /// The tier a connection with these options runs as.
    pub fn tier(&self, provider: Provider) -> tessera_core::Tier {
        if provider == Provider::Fs && self.emulate_drive == Some(true) {
            tessera_core::Tier::B
        } else {
            provider.tier()
        }
    }
}

/// Secret connection options. Sealed with the tenant's data key at rest.
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Credentials {
    #[serde(default)]
    pub access_key_id: Option<SecretString>,
    #[serde(default)]
    pub secret_access_key: Option<SecretString>,
    /// GCS service-account key: the JSON document, as an object or a string.
    #[serde(default, deserialize_with = "secret_json")]
    pub service_account_json: Option<SecretString>,
    /// Google Drive: the OAuth refresh token (from the connect flow).
    #[serde(default)]
    pub refresh_token: Option<SecretString>,
    /// Google Drive: the OAuth client the token belongs to. The API fills in
    /// Tessera's own client unless the customer brings theirs.
    #[serde(default)]
    pub client_id: Option<SecretString>,
    #[serde(default)]
    pub client_secret: Option<SecretString>,
}

fn secret_json<'de, D: Deserializer<'de>>(d: D) -> Result<Option<SecretString>, D::Error> {
    Ok(match Option::<Value>::deserialize(d)? {
        None | Some(Value::Null) => None,
        Some(Value::String(s)) => Some(SecretString::new(s)),
        Some(v) => Some(SecretString::new(v.to_string())),
    })
}

impl Credentials {
    pub fn kind(&self) -> &'static str {
        if self.service_account_json.is_some() {
            "service_account"
        } else if self.refresh_token.is_some() {
            "oauth"
        } else if self.access_key_id.is_some() {
            "access_keys"
        } else {
            "none"
        }
    }

    /// Serialized for sealing. The buffer is wiped on drop.
    pub fn to_sealable(&self) -> Zeroizing<Vec<u8>> {
        let mut m = Map::new();
        for (k, v) in [
            ("access_key_id", &self.access_key_id),
            ("secret_access_key", &self.secret_access_key),
            ("service_account_json", &self.service_account_json),
            ("refresh_token", &self.refresh_token),
            ("client_id", &self.client_id),
            ("client_secret", &self.client_secret),
        ] {
            if let Some(v) = v {
                m.insert(k.into(), Value::String(v.expose().to_string()));
            }
        }
        Zeroizing::new(serde_json::to_vec(&Value::Object(m)).expect("map serializes"))
    }

    pub fn from_sealable(bytes: &[u8]) -> Result<Self, serde_json::Error> {
        serde_json::from_slice(bytes)
    }

    /// Values to scrub from provider error messages.
    pub fn redaction_list(&self) -> Vec<&str> {
        [&self.access_key_id, &self.secret_access_key, &self.refresh_token, &self.client_secret]
            .into_iter()
            .flatten()
            .map(|s| s.expose())
            .collect()
    }
}

/// Validate a root prefix and return it normalized (no leading/trailing slash).
pub fn normalize_root(root: &str) -> Result<String, String> {
    let r = root.trim().trim_matches('/');
    if r.is_empty() {
        return Err("must name a prefix inside the bucket (e.g. \"tessera\"), not the bucket root, \
                    so that the conformance check can prove writes outside it are denied"
            .into());
    }
    if r.len() > 512 {
        return Err("too long".into());
    }
    for seg in r.split('/') {
        if seg.is_empty() || seg == "." || seg == ".." {
            return Err("has an empty, \".\" or \"..\" segment".into());
        }
        if !seg
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
        {
            return Err("segments may use letters, digits, '-', '_' and '.'".into());
        }
    }
    Ok(r.to_string())
}

/// Check the options and credentials a provider needs. `dev_mode` relaxes the
/// endpoint rules and allows `fs`.
pub fn validate(
    provider: Provider,
    o: &ConnectionOptions,
    c: &Credentials,
    dev_mode: bool,
) -> Vec<FieldError> {
    let mut errs = vec![];
    let need = |present: bool, field: &str, errs: &mut Vec<FieldError>| {
        if !present {
            errs.push(FieldError::new(field, format!("required for provider {provider}")));
        }
    };
    let forbid = |present: bool, field: &str, errs: &mut Vec<FieldError>| {
        if present {
            errs.push(FieldError::new(field, format!("not used by provider {provider}")));
        }
    };
    let s3_family = matches!(
        provider,
        Provider::S3 | Provider::R2 | Provider::B2 | Provider::S3Compatible
    );
    if !matches!(provider, Provider::Fs | Provider::Gdrive | Provider::Agent) {
        need(o.bucket.as_deref().is_some_and(valid_bucket), "bucket", &mut errs);
        forbid(o.path.is_some(), "path", &mut errs);
    }
    if provider != Provider::Gdrive {
        forbid(c.refresh_token.is_some(), "credentials.refresh_token", &mut errs);
        forbid(c.client_id.is_some(), "credentials.client_id", &mut errs);
        forbid(c.client_secret.is_some(), "credentials.client_secret", &mut errs);
    }
    if s3_family {
        need(c.access_key_id.as_ref().is_some_and(|s| !s.is_empty()), "credentials.access_key_id", &mut errs);
        need(
            c.secret_access_key.as_ref().is_some_and(|s| !s.is_empty()),
            "credentials.secret_access_key",
            &mut errs,
        );
        forbid(c.service_account_json.is_some(), "credentials.service_account_json", &mut errs);
    }
    match provider {
        Provider::S3 => {
            need(o.region.as_deref().is_some_and(valid_token), "region", &mut errs);
            forbid(o.account_id.is_some(), "account_id", &mut errs);
        }
        Provider::R2 => {
            need(
                o.account_id
                    .as_deref()
                    .is_some_and(|a| a.len() == 32 && a.bytes().all(|b| b.is_ascii_hexdigit())),
                "account_id",
                &mut errs,
            );
            forbid(o.endpoint.is_some(), "endpoint", &mut errs);
        }
        Provider::B2 | Provider::S3Compatible => {
            need(o.endpoint.is_some(), "endpoint", &mut errs);
            if provider == Provider::B2 {
                need(o.region.as_deref().is_some_and(valid_token), "region", &mut errs);
            }
            forbid(o.account_id.is_some(), "account_id", &mut errs);
        }
        Provider::Gcs => {
            need(c.service_account_json.is_some(), "credentials.service_account_json", &mut errs);
            if let Some(j) = &c.service_account_json
                && serde_json::from_str::<Map<String, Value>>(j.expose())
                    .map(|m| m.get("type").and_then(Value::as_str) != Some("service_account"))
                    .unwrap_or(true)
            {
                errs.push(FieldError::new(
                    "credentials.service_account_json",
                    "must be a service-account key (JSON with \"type\": \"service_account\")",
                ));
            }
            forbid(c.access_key_id.is_some(), "credentials.access_key_id", &mut errs);
            forbid(o.endpoint.is_some(), "endpoint", &mut errs);
            forbid(o.account_id.is_some(), "account_id", &mut errs);
        }
        Provider::Gdrive => {
            need(c.refresh_token.as_ref().is_some_and(|s| !s.is_empty()), "credentials.refresh_token", &mut errs);
            need(c.client_id.as_ref().is_some_and(|s| !s.is_empty()), "credentials.client_id", &mut errs);
            need(c.client_secret.as_ref().is_some_and(|s| !s.is_empty()), "credentials.client_secret", &mut errs);
            for (present, field) in [
                (o.bucket.is_some(), "bucket"),
                (o.path.is_some(), "path"),
                (o.endpoint.is_some(), "endpoint"),
                (o.region.is_some(), "region"),
                (o.account_id.is_some(), "account_id"),
            ] {
                forbid(present, field, &mut errs);
            }
            forbid(c.access_key_id.is_some(), "credentials.access_key_id", &mut errs);
            forbid(c.service_account_json.is_some(), "credentials.service_account_json", &mut errs);
        }
        Provider::Agent => {
            // Everything about the source is the agent's: its token is issued by the
            // API, its folders are configured on the customer's machine.
            for (present, field) in [
                (o.bucket.is_some(), "bucket"),
                (o.path.is_some(), "path"),
                (o.endpoint.is_some(), "endpoint"),
                (o.region.is_some(), "region"),
                (o.account_id.is_some(), "account_id"),
                (c.kind() != "none", "credentials"),
            ] {
                forbid(present, field, &mut errs);
            }
        }
        Provider::Fs => {
            if !dev_mode {
                errs.push(FieldError::new("provider", "fs connections are only allowed in development mode"));
            }
            need(o.path.as_deref().is_some_and(|p| std::path::Path::new(p).is_absolute()), "path", &mut errs);
            forbid(o.bucket.is_some(), "bucket", &mut errs);
            forbid(c.kind() != "none", "credentials", &mut errs);
        }
    }
    if o.emulate_drive.is_some() && provider != Provider::Fs {
        errs.push(FieldError::new("emulate_drive", "only for fs connections in development mode"));
    }
    if let Some(e) = &o.endpoint
        && let Err(msg) = check_endpoint(e, dev_mode)
    {
        errs.push(FieldError::new("endpoint", msg));
    }
    errs
}

fn valid_bucket(b: &str) -> bool {
    (3..=222).contains(&b.len())
        && b.chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || matches!(c, '-' | '.' | '_'))
}

fn valid_token(s: &str) -> bool {
    !s.is_empty() && s.len() <= 64 && s.chars().all(|c| c.is_ascii_alphanumeric() || c == '-')
}

/// Endpoints must be https and public. Development mode also allows http and
/// loopback/private addresses (local MinIO or RustFS).
///
/// Literal addresses are checked here; a hostname that *resolves* to a private
/// address needs a resolver-level check in the connector's HTTP client (TODO before
/// a hosted beta).
pub fn check_endpoint(e: &str, dev_mode: bool) -> Result<(), String> {
    let url = url::Url::parse(e).map_err(|_| "not a valid URL".to_string())?;
    match url.scheme() {
        "https" => {}
        "http" if dev_mode => {}
        _ => return Err("must use https".into()),
    }
    if !url.username().is_empty() || url.password().is_some() {
        return Err("must not contain credentials".into());
    }
    if url.path() != "/" && !url.path().is_empty() || url.query().is_some() {
        return Err("must be a bare origin (scheme, host, optional port)".into());
    }
    let host = url.host_str().ok_or("has no host")?;
    if !dev_mode {
        let h = host.trim_start_matches('[').trim_end_matches(']');
        let private = match h.parse::<IpAddr>() {
            Ok(IpAddr::V4(v4)) => {
                v4.is_private() || v4.is_loopback() || v4.is_link_local() || v4.is_unspecified()
                    || v4.is_broadcast() || v4.octets()[0] == 100 && (v4.octets()[1] & 0xc0) == 64
            }
            Ok(IpAddr::V6(v6)) => {
                v6.is_loopback() || v6.is_unspecified() || (v6.segments()[0] & 0xfe00) == 0xfc00
                    || (v6.segments()[0] & 0xffc0) == 0xfe80
            }
            Err(_) => h.eq_ignore_ascii_case("localhost") || h.ends_with(".localhost") || h.ends_with(".internal"),
        };
        if private {
            return Err("must be a public address".into());
        }
    }
    Ok(())
}

fn is_private(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => {
            v4.is_private()
                || v4.is_loopback()
                || v4.is_link_local()
                || v4.is_unspecified()
                || v4.is_broadcast()
                || (v4.octets()[0] == 100 && (v4.octets()[1] & 0xc0) == 64)
        }
        IpAddr::V6(v6) => {
            v6.is_loopback()
                || v6.is_unspecified()
                || (v6.segments()[0] & 0xfe00) == 0xfc00
                || (v6.segments()[0] & 0xffc0) == 0xfe80
                || v6.to_ipv4_mapped().is_some_and(|v4| is_private(IpAddr::V4(v4)))
        }
    }
}

/// Resolve a custom endpoint's host and refuse private, loopback and link-local
/// addresses (SSRF: a tenant must not point Tessera at internal services). Run at
/// creation and before every verification, so a name re-pointed later is caught
/// at the next check.
pub async fn check_endpoint_resolves(endpoint: &str) -> Result<(), String> {
    let url = url::Url::parse(endpoint).map_err(|_| "not a valid URL".to_string())?;
    let host = url.host_str().ok_or("has no host")?.trim_start_matches('[').trim_end_matches(']').to_string();
    let port = url.port_or_known_default().unwrap_or(443);
    let addrs: Vec<_> = tokio::net::lookup_host((host.as_str(), port))
        .await
        .map_err(|e| format!("does not resolve ({e})"))?
        .collect();
    if addrs.is_empty() {
        return Err("does not resolve".into());
    }
    if let Some(a) = addrs.iter().find(|a| is_private(a.ip())) {
        return Err(format!("resolves to a private address ({})", a.ip()));
    }
    Ok(())
}

/// The OpenDAL option map. Object stores are rooted at the bucket root: sources
/// can live anywhere in the bucket, and Tessera writes only under its root prefix.
pub fn opendal_options(
    provider: Provider,
    o: &ConnectionOptions,
    c: &Credentials,
) -> BTreeMap<String, String> {
    // Plain map: OpenDAL keeps its own copy of these values for the operator's life.
    let mut m = BTreeMap::new();
    let mut set = |k: &str, v: &str| {
        m.insert(k.to_string(), v.to_string());
    };
    match provider {
        Provider::S3 | Provider::R2 | Provider::B2 | Provider::S3Compatible => {
            set("root", "/");
            set("bucket", o.bucket.as_deref().unwrap_or_default());
            let region = match provider {
                Provider::R2 => "auto",
                _ => o.region.as_deref().unwrap_or("us-east-1"),
            };
            set("region", region);
            match provider {
                Provider::R2 => set(
                    "endpoint",
                    &format!(
                        "https://{}.r2.cloudflarestorage.com",
                        o.account_id.as_deref().unwrap_or_default()
                    ),
                ),
                _ => {
                    if let Some(e) = &o.endpoint {
                        set("endpoint", e.trim_end_matches('/'));
                    }
                }
            }
            if let Some(k) = &c.access_key_id {
                set("access_key_id", k.expose());
            }
            if let Some(k) = &c.secret_access_key {
                set("secret_access_key", k.expose());
            }
            // Never fall back to the server's own credentials.
            set("disable_config_load", "true");
            set("disable_ec2_metadata", "true");
        }
        Provider::Gcs => {
            set("root", "/");
            set("bucket", o.bucket.as_deref().unwrap_or_default());
            if let Some(j) = &c.service_account_json {
                let b64 = Zeroizing::new(STANDARD.encode(j.expose()));
                set("credential", &b64);
            }
            set("disable_config_load", "true");
            set("disable_vm_metadata", "true");
        }
        Provider::Gdrive => {
            // My Drive; Tessera writes only under the connection's root folder.
            set("root", "/");
            for (k, v) in [("refresh_token", &c.refresh_token), ("client_id", &c.client_id), ("client_secret", &c.client_secret)] {
                if let Some(v) = v {
                    set(k, v.expose());
                }
            }
        }
        // Reads go to the agent; nothing is written to it before write-back.
        Provider::Agent => {}
        Provider::Fs => {
            let root = o.path.as_deref().unwrap_or_default();
            set("root", root);
            // Write to a temporary file, then rename: readers never see a torn
            // object (tessera.json generations replace each other in place).
            set(
                "atomic_write_dir",
                &std::path::Path::new(root).join(".tessera-tmp").to_string_lossy(),
            );
        }
    }
    m
}

/// A path outside the Tessera root for the scope check: writing it must be denied.
pub fn scope_probe_path() -> String {
    format!("_tessera-scope-probe-{}/probe.txt", tessera_core::ids::random_hex(6))
}

/// Why a stored connection could not be opened.
#[derive(Debug, thiserror::Error)]
pub enum OpenError {
    #[error("stored connection is corrupt: {0}")]
    Corrupt(String),
    #[error(transparent)]
    Vault(#[from] tessera_core::vault::VaultError),
    /// OpenDAL refused the options (already redacted).
    #[error("invalid connection options: {0}")]
    Invalid(String),
}

/// A connection as D0 stores it: options in clear, credentials sealed.
pub struct SealedConnection<'a> {
    pub id: uuid::Uuid,
    pub tenant_id: uuid::Uuid,
    pub provider: &'a str,
    pub options: &'a Value,
    pub credentials: Option<&'a [u8]>,
    /// Verified capability descriptor from the last conformance run, if any.
    pub capabilities: Option<&'a Value>,
}

/// Unseal the credentials and open the connection. Credentials exist in clear only
/// inside the returned values (spec: "decrypted only inside the connector process").
/// `with_scope_probe` arms the conformance kit's write-outside-the-root check.
pub fn open_sealed(
    s: &SealedConnection<'_>,
    dek: &tessera_core::vault::DataKey,
    with_scope_probe: bool,
) -> Result<(crate::Connection, Credentials), OpenError> {
    use tessera_core::vault;
    let provider: Provider = s
        .provider
        .parse()
        .map_err(|e| OpenError::Corrupt(format!("provider: {e}")))?;
    let options: ConnectionOptions = serde_json::from_value(s.options.clone())
        .map_err(|e| OpenError::Corrupt(format!("options: {e}")))?;
    let sealed = s
        .credentials
        .ok_or_else(|| OpenError::Corrupt("no credentials (deleted connection?)".into()))?;
    let plain = vault::open(dek, &vault::credentials_aad(s.tenant_id, s.id), sealed)?;
    let creds = Credentials::from_sealable(&plain)
        .map_err(|e| OpenError::Corrupt(format!("credentials: {e}")))?;
    let map = opendal_options(provider, &options, &creds);
    // drive.file cannot be narrowed to one folder (it reaches what the app created or
    // the user picked), so Drive has no scope probe.
    let outside_probe = (with_scope_probe && !matches!(provider, Provider::Fs | Provider::Gdrive | Provider::Agent)).then(|| {
        crate::config::OutsideProbe {
            options: map.clone(),
            path: scope_probe_path(),
        }
    });
    let tier = match options.tier(provider) {
        tessera_core::Tier::A => crate::Tier::A,
        tessera_core::Tier::B => crate::Tier::B,
        tessera_core::Tier::C => crate::Tier::C,
    };
    let config = crate::ConnectionConfig {
        scheme: provider.scheme().to_string(),
        tier: Some(tier),
        options: map,
        quota: None,
        outside_probe,
    };
    if provider == Provider::Agent {
        let agent = crate::agent::AgentClient::from_env(s.id)
            .ok_or_else(|| OpenError::Invalid("no relay configured for agent connections (TESSERA_RELAY_URL, TESSERA_RELAY_KEY)".into()))?;
        // A placeholder store that `Connection::writable` keeps unused.
        let placeholder = opendal::Operator::via_iter("memory", std::iter::empty::<(String, String)>()).map_err(|e| OpenError::Invalid(e.to_string()))?;
        let conn = crate::Connection::from_operator(s.id.to_string(), config, placeholder).with_agent(agent);
        // The agent reports the file's MD5: a content token.
        let mut caps = conn.capabilities();
        caps.version_token = Some(crate::VersionTokenStrength::Content);
        conn.set_capabilities(caps);
        return Ok((conn, creds));
    }
    let conn = crate::Connection::open(s.id.to_string(), config).map_err(|e| {
        OpenError::Invalid(tessera_core::secret::redact(
            &e.to_string(),
            &creds.redaction_list(),
        ))
    })?;
    let conn = match (&creds.client_id, &creds.client_secret, &creds.refresh_token) {
        (Some(id), Some(secret), Some(refresh)) if provider == Provider::Gdrive => {
            conn.with_budgets(crate::quota::drive_project_buckets(id.expose(), &s.tenant_id.to_string()))
                .with_drive(crate::drive::DriveClient::new(crate::drive::DriveCredentials {
                client_id: id.expose().to_string(),
                client_secret: secret.clone(),
                refresh_token: refresh.clone(),
            }))
        }
        _ => conn,
    };
    if let Some(caps) = s.capabilities
        && let Ok(caps) = serde_json::from_value::<crate::CapabilityDescriptor>(caps.clone())
    {
        conn.set_capabilities(caps);
    }
    Ok((conn, creds))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn creds() -> Credentials {
        Credentials {
            access_key_id: Some(SecretString::new("AKIAEXAMPLE")),
            secret_access_key: Some(SecretString::new("secretsecret")),
            ..Default::default()
        }
    }

    fn opts(bucket: &str) -> ConnectionOptions {
        ConnectionOptions {
            bucket: Some(bucket.into()),
            region: Some("eu-west-1".into()),
            ..Default::default()
        }
    }

    #[test]
    fn roots_are_normalized_and_checked() {
        assert_eq!(normalize_root("/tessera/").unwrap(), "tessera");
        assert_eq!(normalize_root("media/tessera-out").unwrap(), "media/tessera-out");
        for bad in ["", "/", "a//b", "../x", "a/./b", "a b", "a\\b"] {
            assert!(normalize_root(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn s3_requires_keys_and_never_loads_server_credentials() {
        assert!(validate(Provider::S3, &opts("my-bucket"), &creds(), false).is_empty());
        let errs = validate(Provider::S3, &opts("my-bucket"), &Credentials::default(), false);
        let fields: Vec<_> = errs.iter().map(|e| e.field.as_str()).collect();
        assert_eq!(fields, ["credentials.access_key_id", "credentials.secret_access_key"]);
        let m = opendal_options(Provider::S3, &opts("my-bucket"), &creds());
        assert_eq!(m["disable_config_load"], "true");
        assert_eq!(m["disable_ec2_metadata"], "true");
        assert_eq!(m["root"], "/");
    }

    #[test]
    fn r2_endpoint_is_derived() {
        let o = ConnectionOptions {
            bucket: Some("media".into()),
            account_id: Some("0123456789abcdef0123456789abcdef".into()),
            ..Default::default()
        };
        assert!(validate(Provider::R2, &o, &creds(), false).is_empty());
        let m = opendal_options(Provider::R2, &o, &creds());
        assert_eq!(m["endpoint"], "https://0123456789abcdef0123456789abcdef.r2.cloudflarestorage.com");
        assert_eq!(m["region"], "auto");
    }

    #[test]
    fn gcs_needs_a_service_account() {
        let o = ConnectionOptions {
            bucket: Some("media".into()),
            ..Default::default()
        };
        let sa = Credentials {
            service_account_json: Some(SecretString::new(r#"{"type":"service_account","client_email":"x"}"#)),
            ..Default::default()
        };
        assert!(validate(Provider::Gcs, &o, &sa, false).is_empty());
        let m = opendal_options(Provider::Gcs, &o, &sa);
        assert_eq!(m["disable_vm_metadata"], "true");
        assert!(!m.contains_key("credential_path"));
        let not_sa = Credentials {
            service_account_json: Some(SecretString::new(r#"{"type":"authorized_user"}"#)),
            ..Default::default()
        };
        assert_eq!(validate(Provider::Gcs, &o, &not_sa, false).len(), 1);
    }

    #[test]
    fn gdrive_needs_a_token_and_client_only() {
        let c = Credentials {
            refresh_token: Some(SecretString::new("1//refresh")),
            client_id: Some(SecretString::new("client.apps.googleusercontent.com")),
            client_secret: Some(SecretString::new("shh")),
            ..Default::default()
        };
        assert!(validate(Provider::Gdrive, &ConnectionOptions::default(), &c, false).is_empty());
        let m = opendal_options(Provider::Gdrive, &ConnectionOptions::default(), &c);
        assert_eq!((m["root"].as_str(), m["refresh_token"].as_str()), ("/", "1//refresh"));
        assert!(validate(Provider::Gdrive, &opts("bucket-x"), &c, false).iter().any(|e| e.field == "bucket"));
        assert!(validate(Provider::S3, &opts("my-bucket"), &c, false).iter().any(|e| e.field == "credentials.refresh_token"));
        assert_eq!(c.redaction_list(), ["1//refresh", "shh"]);
        let back = Credentials::from_sealable(&c.to_sealable()).unwrap();
        assert_eq!(back.client_id.unwrap().expose(), "client.apps.googleusercontent.com");
    }

    #[test]
    fn agent_connections_take_no_options() {
        assert!(validate(Provider::Agent, &ConnectionOptions::default(), &Credentials::default(), false).is_empty());
        let fields: Vec<_> = validate(Provider::Agent, &opts("my-bucket"), &creds(), false).into_iter().map(|e| e.field).collect();
        assert_eq!(fields, ["bucket", "region", "credentials"]);
        assert!(opendal_options(Provider::Agent, &ConnectionOptions::default(), &Credentials::default()).is_empty());
    }

    #[test]
    fn fs_only_in_dev_mode() {
        let o = ConnectionOptions {
            path: Some(if cfg!(windows) { "C:\\media" } else { "/media" }.into()),
            ..Default::default()
        };
        assert!(validate(Provider::Fs, &o, &Credentials::default(), true).is_empty());
        assert!(!validate(Provider::Fs, &o, &Credentials::default(), false).is_empty());
    }

    #[test]
    fn endpoints() {
        assert!(check_endpoint("https://s3.us-east-005.backblazeb2.com", false).is_ok());
        for bad in [
            "http://s3.example.com",
            "https://127.0.0.1:9000",
            "https://10.0.0.5",
            "https://169.254.169.254",
            "https://[::1]",
            "https://localhost:9000",
            "https://user:pw@s3.example.com",
            "https://s3.example.com/bucket",
            "ftp://x",
        ] {
            assert!(check_endpoint(bad, false).is_err(), "{bad}");
        }
        assert!(check_endpoint("http://127.0.0.1:9100", true).is_ok());
    }

    #[tokio::test]
    async fn hostnames_resolving_privately_are_refused() {
        let e = check_endpoint_resolves("https://localhost:9000").await.unwrap_err();
        assert!(e.contains("private"), "{e}");
        assert!(check_endpoint_resolves("https://no-such-host.invalid").await.is_err());
    }

    #[test]
    fn sealable_round_trip_and_redaction() {
        let c = creds();
        let back = Credentials::from_sealable(&c.to_sealable()).unwrap();
        assert_eq!(back.access_key_id.unwrap().expose(), "AKIAEXAMPLE");
        assert_eq!(c.redaction_list(), ["AKIAEXAMPLE", "secretsecret"]);
        assert_eq!(format!("{c:?}").matches("[redacted]").count(), 2);
    }
}
