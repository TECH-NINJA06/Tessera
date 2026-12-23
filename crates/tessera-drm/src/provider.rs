//! Where content keys come from: a [`KeyProvider`]. [`LocalKeyProvider`] makes them here (development, ClearKey, or
//! until a vendor is chosen); [`HttpCpixProvider`] asks a multi-DRM vendor's CPIX endpoint.

use futures::future::BoxFuture;
use rand::RngCore;
use tessera_core::SecretString;
use zeroize::Zeroizing;

use crate::{DrmError, DrmSignal, DrmSystem, cpix, systems};

/// What an asset needs a key for.
#[derive(Debug, Clone, Copy)]
pub struct KeyRequest<'a> {
    /// Sent as the CPIX `contentId` (the asset id).
    pub content_id: &'a str,
    pub systems: &'a [DrmSystem],
}

/// A content key and the signalling of each requested system.
pub struct ProvidedKey {
    pub kid: [u8; 16],
    pub key: Zeroizing<[u8; 16]>,
    pub iv: [u8; 16],
    pub signals: Vec<DrmSignal>,
    /// `local` or `cpix`.
    pub provider: &'static str,
}

impl std::fmt::Debug for ProvidedKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "ProvidedKey(kid={}, provider={}, key=[redacted])", tessera_packager::cenc::uuid_string(&self.kid), self.provider)
    }
}

pub trait KeyProvider: Send + Sync + std::fmt::Debug {
    fn name(&self) -> &'static str;
    fn content_key<'a>(&'a self, req: KeyRequest<'a>) -> BoxFuture<'a, Result<ProvidedKey, DrmError>>;
}

fn random16() -> [u8; 16] {
    let mut b = [0u8; 16];
    rand::rng().fill_bytes(&mut b);
    b
}

/// A fresh KID: a random (v4) UUID.
pub fn new_kid() -> [u8; 16] {
    *uuid::Uuid::new_v4().as_bytes()
}

/// Keys made in this process from the OS RNG; signalling built from the public `pssh` formats.
#[derive(Debug, Clone, Copy, Default)]
pub struct LocalKeyProvider;

impl KeyProvider for LocalKeyProvider {
    fn name(&self) -> &'static str {
        "local"
    }

    fn content_key<'a>(&'a self, req: KeyRequest<'a>) -> BoxFuture<'a, Result<ProvidedKey, DrmError>> {
        Box::pin(async move {
            let kid = new_kid();
            let signals = req.systems.iter().map(|s| systems::signal(*s, &kid, None, None)).collect();
            Ok(ProvidedKey { kid, key: Zeroizing::new(random16()), iv: random16(), signals, provider: "local" })
        })
    }
}

/// A multi-DRM vendor's CPIX key server: one POST of a CPIX request per asset.
#[derive(Debug, Clone)]
pub struct HttpCpixProvider {
    url: String,
    /// The `Authorization` header value the vendor issued.
    auth: Option<SecretString>,
    http: reqwest::Client,
}

impl HttpCpixProvider {
    pub fn new(url: String, auth: Option<SecretString>) -> Result<Self, String> {
        let u = reqwest::Url::parse(&url).map_err(|e| format!("CPIX url {url:?}: {e}"))?;
        if !matches!(u.scheme(), "https" | "http") {
            return Err(format!("CPIX url {url:?}: http(s) only"));
        }
        let http = reqwest::Client::builder().timeout(std::time::Duration::from_secs(20)).build().map_err(|e| e.to_string())?;
        Ok(HttpCpixProvider { url, auth, http })
    }

    /// The key and signalling for `kid` from a vendor's CPIX response.
    pub fn from_response(doc: &cpix::Document, kid: &[u8; 16], systems: &[DrmSystem]) -> Result<ProvidedKey, DrmError> {
        let k = doc.keys.iter().find(|k| &k.kid == kid).ok_or_else(|| DrmError::Provider("the CPIX response has no key for the requested KID".into()))?;
        if k.encrypted {
            return Err(DrmError::Provider("the CPIX response encrypts the key with a document key, which Tessera does not support yet: ask for PSKC plain values over TLS".into()));
        }
        if k.scheme.as_deref().is_some_and(|s| s != "cbcs") {
            return Err(DrmError::Provider(format!("the CPIX key is for {:?}, not cbcs", k.scheme)));
        }
        let key = k.key.clone().ok_or_else(|| DrmError::Provider("the CPIX response has no content key value".into()))?;
        let signals = systems
            .iter()
            .map(|s| {
                let d = doc.drm_systems.iter().find(|d| d.system_id == s.system_id() && &d.kid == kid);
                systems::signal(*s, kid, d.and_then(|d| d.pssh.clone()), d.and_then(|d| d.uri_ext_x_key.clone()))
            })
            .collect();
        Ok(ProvidedKey { kid: *kid, key, iv: k.explicit_iv.unwrap_or_else(random16), signals, provider: "cpix" })
    }
}

impl KeyProvider for HttpCpixProvider {
    fn name(&self) -> &'static str {
        "cpix"
    }

    fn content_key<'a>(&'a self, req: KeyRequest<'a>) -> BoxFuture<'a, Result<ProvidedKey, DrmError>> {
        Box::pin(async move {
            let kid = new_kid();
            let body = cpix::request_document(req.content_id, &kid, req.systems);
            let mut r = self.http.post(&self.url).header("content-type", "application/xml").body(body);
            if let Some(a) = &self.auth {
                r = r.header("authorization", a.expose());
            }
            let resp = r.send().await.map_err(|e| DrmError::Provider(format!("CPIX request failed: {e}")))?;
            let status = resp.status();
            let text = resp.text().await.map_err(|e| DrmError::Provider(format!("CPIX response: {e}")))?;
            if !status.is_success() {
                return Err(DrmError::Provider(format!("CPIX server answered {status}")));
            }
            let doc = cpix::parse(&text).map_err(|e| DrmError::Provider(e.to_string()))?;
            Self::from_response(&doc, &kid, req.systems)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn local_keys_are_fresh_and_signalled() {
        let a = LocalKeyProvider.content_key(KeyRequest { content_id: "a", systems: &[DrmSystem::ClearKey, DrmSystem::FairPlay] }).await.unwrap();
        let b = LocalKeyProvider.content_key(KeyRequest { content_id: "a", systems: &[DrmSystem::ClearKey] }).await.unwrap();
        assert!(a.kid != b.kid && *a.key != *b.key);
        assert_eq!(a.signals.iter().map(|s| s.system.as_str()).collect::<Vec<_>>(), ["clearkey", "fairplay"]);
        assert!(!format!("{a:?}").contains(&hex::encode(*a.key)));
    }

    /// A vendor stand-in: answers each CPIX request with the key and a Widevine PSSH for the KID it was sent.
    #[tokio::test]
    async fn http_cpix_exchange() {
        use axum::routing::post;
        async fn vendor(headers: axum::http::HeaderMap, body: String) -> (axum::http::StatusCode, String) {
            if headers.get("authorization").and_then(|v| v.to_str().ok()) != Some("Bearer vendor-secret") {
                return (axum::http::StatusCode::UNAUTHORIZED, String::new());
            }
            let req = cpix::parse(&body).unwrap();
            let kid = tessera_packager::cenc::uuid_string(&req.keys[0].kid);
            let pssh = base64::Engine::encode(&base64::engine::general_purpose::STANDARD, tessera_packager::cenc::pssh(&tessera_packager::cenc::SYSTEM_WIDEVINE, &[], b"vendor"));
            let doc = format!(
                r#"<cpix:CPIX xmlns:cpix="urn:dashif:org:cpix" xmlns:pskc="urn:ietf:params:xml:ns:keyprov:pskc" contentId="{}"><cpix:ContentKeyList><cpix:ContentKey kid="{kid}" commonEncryptionScheme="cbcs"><cpix:Data><pskc:Secret><pskc:PlainValue>AQEBAQEBAQEBAQEBAQEBAQ==</pskc:PlainValue></pskc:Secret></cpix:Data></cpix:ContentKey></cpix:ContentKeyList><cpix:DRMSystemList><cpix:DRMSystem kid="{kid}" systemId="edef8ba9-79d6-4ace-a3c8-27dcd51d21ed"><cpix:PSSH>{pssh}</cpix:PSSH></cpix:DRMSystem></cpix:DRMSystemList></cpix:CPIX>"#,
                req.content_id.unwrap_or_default()
            );
            (axum::http::StatusCode::OK, doc)
        }
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/cpix", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, axum::Router::new().route("/cpix", post(vendor))).await.unwrap() });
        let p = HttpCpixProvider::new(url.clone(), Some(SecretString::new("Bearer vendor-secret"))).unwrap();
        let k = p.content_key(KeyRequest { content_id: "asset-1", systems: &[DrmSystem::Widevine, DrmSystem::PlayReady] }).await.unwrap();
        assert_eq!((*k.key, k.provider), ([1u8; 16], "cpix"));
        let wv = base64::Engine::decode(&base64::engine::general_purpose::STANDARD, k.signals[0].pssh.as_ref().unwrap()).unwrap();
        assert_eq!(tessera_packager::cenc::parse_pssh(&wv).unwrap().2, b"vendor", "the vendor's PSSH is used");
        assert!(k.signals[1].pro.is_some(), "PlayReady without vendor data: built here");
        let denied = HttpCpixProvider::new(url, None).unwrap();
        let e = denied.content_key(KeyRequest { content_id: "x", systems: &[DrmSystem::Widevine] }).await.unwrap_err();
        assert!(e.to_string().contains("401"), "{e}");
    }
}
