//! Phase 5 DRM (spec: "Widevine, PlayReady and FairPlay through a multi-DRM key provider via CPIX; CENC cbcs
//! packaging so one set of segments serves all DRM systems"; "Keys never stored in the customer's bucket; license
//! tokens tied to playback tokens"). Per tenant behind `Feature::Drm`; per asset with `drm: {systems: [...]}`.
//!
//! # Design review
//!
//! **Keys.** One content key per asset (KID, AES-128 key, constant IV), made when the asset is created: by a
//! multi-DRM vendor through a CPIX document exchange ([`cpix`], [`provider::HttpCpixProvider`]) or, with no vendor,
//! locally ([`provider::LocalKeyProvider`]). The key is sealed in D0 with the tenant's data key (AES-256-GCM, bound
//! to tenant, asset and KID: [`key_aad`]) and re-sealed by data-key rotation. It is never written to the customer's
//! bucket: the bucket holds only ciphertext, KIDs, `pssh` boxes and manifests. Losing D0 loses locally made keys
//! (rebuild-from-bucket recovers metadata, not keys); vendor keys can be fetched again by KID.
//!
//! **Packaging.** CENC `cbcs` (`tessera_packager::cenc`): H.264 video with 1:9 pattern subsample encryption (NAL and
//! slice headers clear), AAC audio full-sample, constant IVs, `tenc`/`sinf`/`schm` in the init and `senc`/`saiz`/
//! `saio` per fragment. One segment set plays on Widevine (Chrome, Edge, Android), PlayReady (Edge, TVs), FairPlay
//! (Safari, iOS) and ClearKey. Captions, thumbnails and manifests stay clear. AV1, HEVC and HDR rungs are not made for
//! DRM assets yet (their subsample rules need frame-header parsing).
//!
//! **Signalling.** Every rendition in `index.json` carries its [`Protection`]: HLS `EXT-X-KEY`/`EXT-X-SESSION-KEY`
//! (`SAMPLE-AES`, one per KEYFORMAT), DASH `ContentProtection` (`mp4protection` with `cenc:default_KID`, then each
//! system with `cenc:pssh`/`mspr:pro`). The edge adds `dashif:Laurl` license URLs bound to the viewer's session and
//! serves `/{playback_id}/drm` (license URLs and a license token) to players.
//!
//! **Licenses.** A license token is derived from the viewer's playback session: an HMAC over playback id, revision,
//! KID and expiry under the edge key, valid [`LICENSE_TTL_S`] at most. The edge checks it, that the playback id is
//! enabled, that the revision is this asset's and still playable, and that the KID is the asset's. ClearKey licenses
//! (W3C EME JSON, [`clearkey`]) are answered by Tessera. Widevine, PlayReady and FairPlay licenses are proxied: the
//! request is authorized, then forwarded to the vendor's license server ([`LicenseServers`]); with none configured
//! the edge answers `501 drm.provider_not_configured`.
//!
//! **What a commercial provider adds.** Real Widevine/PlayReady/FairPlay licensing needs a multi-DRM vendor account
//! (or direct agreements: Google Widevine, Microsoft PlayReady, an Apple FairPlay Streaming deployment package with
//! its certificate and key). Configure its CPIX endpoint (`TESSERA_DRM_CPIX_URL`, `TESSERA_DRM_CPIX_AUTH`) and
//! license URLs (`TESSERA_DRM_{WIDEVINE,PLAYREADY,FAIRPLAY}_LICENSE_URL`, `TESSERA_DRM_FAIRPLAY_CERTIFICATE_URL`,
//! `TESSERA_DRM_LICENSE_HEADER`). Not done here: CPIX encrypted key delivery (document keys), per-tenant vendor
//! accounts, license policies (output protection, persistence, rental windows) and key rotation within an asset.

use std::sync::Arc;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use serde::{Deserialize, Serialize};
use tessera_core::SecretString;
use tessera_packager::cenc;
use uuid::Uuid;

pub mod clearkey;
pub mod cpix;
pub mod provider;
pub mod systems;

pub use provider::{KeyProvider, KeyRequest, LocalKeyProvider, ProvidedKey};
pub use tessera_packager::manifest::{DrmSignal, Protection};

/// The longest a license token lives.
pub const LICENSE_TTL_S: i64 = 600;

#[derive(Debug, thiserror::Error)]
pub enum DrmError {
    #[error("key provider: {0}")]
    Provider(String),
    #[error("invalid: {0}")]
    Invalid(String),
}

/// A DRM system an asset can be licensed for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum DrmSystem {
    ClearKey,
    Widevine,
    PlayReady,
    FairPlay,
}

impl DrmSystem {
    pub const ALL: &[DrmSystem] = &[DrmSystem::ClearKey, DrmSystem::Widevine, DrmSystem::PlayReady, DrmSystem::FairPlay];

    pub fn as_str(self) -> &'static str {
        match self {
            DrmSystem::ClearKey => "clearkey",
            DrmSystem::Widevine => "widevine",
            DrmSystem::PlayReady => "playready",
            DrmSystem::FairPlay => "fairplay",
        }
    }

    pub fn parse(s: &str) -> Option<DrmSystem> {
        DrmSystem::ALL.iter().copied().find(|d| d.as_str() == s)
    }

    /// The DASH system id (`urn:uuid:`), also the CPIX `systemId`.
    pub fn system_id(self) -> [u8; 16] {
        match self {
            DrmSystem::ClearKey => cenc::SYSTEM_CLEARKEY,
            DrmSystem::Widevine => cenc::SYSTEM_WIDEVINE,
            DrmSystem::PlayReady => cenc::SYSTEM_PLAYREADY,
            DrmSystem::FairPlay => cenc::SYSTEM_FAIRPLAY,
        }
    }

    pub fn from_system_id(id: &[u8; 16]) -> Option<DrmSystem> {
        DrmSystem::ALL.iter().copied().find(|d| &d.system_id() == id)
    }

    /// The W3C EME key system players ask for.
    pub fn key_system(self) -> &'static str {
        match self {
            DrmSystem::ClearKey => "org.w3.clearkey",
            DrmSystem::Widevine => "com.widevine.alpha",
            DrmSystem::PlayReady => "com.microsoft.playready",
            DrmSystem::FairPlay => "com.apple.fps",
        }
    }

    /// Licensed by a commercial vendor (Tessera answers ClearKey itself).
    pub fn commercial(self) -> bool {
        self != DrmSystem::ClearKey
    }
}

/// Parse and de-duplicate the systems of an asset's `drm` request.
pub fn parse_systems(names: &[String]) -> Result<Vec<DrmSystem>, String> {
    if names.is_empty() {
        return Err("name at least one of clearkey, widevine, playready, fairplay".into());
    }
    let mut out = vec![];
    for n in names {
        let s = DrmSystem::parse(n).ok_or_else(|| format!("unknown DRM system {n:?}: use clearkey, widevine, playready or fairplay"))?;
        if !out.contains(&s) {
            out.push(s);
        }
    }
    Ok(out)
}

/// Associated data of a sealed content key.
pub fn key_aad(tenant: Uuid, asset: Uuid, kid: Uuid) -> Vec<u8> {
    format!("tessera:drm-key:v1:{tenant}:{asset}:{kid}").into_bytes()
}

/// The `Protection` every rendition of an asset carries.
pub fn protection(kid: &[u8; 16], signals: Vec<DrmSignal>) -> Protection {
    Protection { scheme: "cbcs".into(), kid: cenc::uuid_string(kid), systems: signals }
}

/// `pssh` boxes for init segments: the common system's (key ids for ClearKey and generic CENC) and each system's.
pub fn pssh_boxes(p: &Protection) -> Vec<Vec<u8>> {
    let kid = kid_bytes(&p.kid).unwrap_or_default();
    let mut out = vec![cenc::pssh(&cenc::SYSTEM_COMMON, &[kid], &[])];
    for s in &p.systems {
        if let Some(b) = s.pssh.as_ref().and_then(|b| STANDARD.decode(b).ok())
            && !out.contains(&b)
        {
            out.push(b);
        }
    }
    out
}

/// A KID's 16 bytes from its UUID (or 32-hex) form.
pub fn kid_bytes(s: &str) -> Option<[u8; 16]> {
    Uuid::parse_str(s).ok().map(|u| *u.as_bytes())
}

/// An upstream license (or certificate) server.
#[derive(Debug, Clone)]
pub struct Upstream {
    pub url: String,
}

/// Vendor license servers the edge forwards to after authorizing a request.
#[derive(Debug, Clone, Default)]
pub struct LicenseServers {
    pub widevine: Option<Upstream>,
    pub playready: Option<Upstream>,
    pub fairplay: Option<Upstream>,
    /// FairPlay application certificate (DER), fetched by Safari before the first license request.
    pub fairplay_certificate: Option<Upstream>,
    /// `Name: value` sent with every forwarded request (the vendor's API key or token).
    pub header: Option<(String, SecretString)>,
}

impl LicenseServers {
    pub fn upstream(&self, s: DrmSystem) -> Option<&Upstream> {
        match s {
            DrmSystem::ClearKey => None,
            DrmSystem::Widevine => self.widevine.as_ref(),
            DrmSystem::PlayReady => self.playready.as_ref(),
            DrmSystem::FairPlay => self.fairplay.as_ref(),
        }
    }
}

/// DRM settings of an API/edge process.
#[derive(Debug, Clone)]
pub struct DrmConfig {
    pub provider: Arc<dyn KeyProvider>,
    pub licenses: LicenseServers,
}

impl Default for DrmConfig {
    fn default() -> Self {
        DrmConfig { provider: Arc::new(LocalKeyProvider), licenses: LicenseServers::default() }
    }
}

impl DrmConfig {
    /// `TESSERA_DRM_CPIX_URL` (+ `TESSERA_DRM_CPIX_AUTH`, an Authorization header value) selects a CPIX vendor;
    /// otherwise keys are made locally. License servers: `TESSERA_DRM_{WIDEVINE,PLAYREADY,FAIRPLAY}_LICENSE_URL`,
    /// `TESSERA_DRM_FAIRPLAY_CERTIFICATE_URL`, `TESSERA_DRM_LICENSE_HEADER` (`Name: value`).
    pub fn from_env() -> Result<DrmConfig, String> {
        let var = |k: &str| std::env::var(k).ok().map(|v| v.trim().to_string()).filter(|v| !v.is_empty());
        let provider: Arc<dyn KeyProvider> = match var("TESSERA_DRM_CPIX_URL") {
            Some(url) => Arc::new(provider::HttpCpixProvider::new(url, var("TESSERA_DRM_CPIX_AUTH").map(SecretString::new))?),
            None => Arc::new(LocalKeyProvider),
        };
        let up = |k: &str| var(k).map(|url| Upstream { url });
        let header = match var("TESSERA_DRM_LICENSE_HEADER") {
            Some(h) => {
                let (n, v) = h.split_once(':').ok_or("TESSERA_DRM_LICENSE_HEADER must be `Name: value`")?;
                Some((n.trim().to_string(), SecretString::new(v.trim())))
            }
            None => None,
        };
        Ok(DrmConfig {
            provider,
            licenses: LicenseServers {
                widevine: up("TESSERA_DRM_WIDEVINE_LICENSE_URL"),
                playready: up("TESSERA_DRM_PLAYREADY_LICENSE_URL"),
                fairplay: up("TESSERA_DRM_FAIRPLAY_LICENSE_URL"),
                fairplay_certificate: up("TESSERA_DRM_FAIRPLAY_CERTIFICATE_URL"),
                header,
            },
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn systems_parse_and_dedupe() {
        let got = parse_systems(&["widevine".into(), "fairplay".into(), "widevine".into()]).unwrap();
        assert_eq!(got, [DrmSystem::Widevine, DrmSystem::FairPlay]);
        assert!(parse_systems(&[]).is_err() && parse_systems(&["primetime".into()]).is_err());
        for s in DrmSystem::ALL {
            assert_eq!(DrmSystem::from_system_id(&s.system_id()), Some(*s));
        }
        assert_eq!(DrmSystem::Widevine.key_system(), "com.widevine.alpha");
    }
}
