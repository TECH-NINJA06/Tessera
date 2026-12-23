//! Playback tokens (spec: "Tokens are compact JWS signed with EdDSA (Ed25519), carrying playback ID, expiry, ...";
//! "manifest rewriting with derived segment tokens").

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD as B64;
use ed25519_dalek::{Signature, Signer, SigningKey, Verifier, VerifyingKey};
use hmac::{Hmac, Mac};
use rand::RngCore;
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use uuid::Uuid;

pub mod cat;
pub mod cbor;
pub mod device;
pub mod p2p;

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum TokenError {
    #[error("token is malformed")]
    Malformed,
    #[error("token signing key is unknown or revoked")]
    UnknownKey,
    #[error("token signature is invalid")]
    BadSignature,
    #[error("token has expired")]
    Expired,
    #[error("token is for another playback ID or audience")]
    WrongSubject,
    #[error("token is not valid yet")]
    NotYetValid,
    #[error("token carries a restriction this validator cannot enforce")]
    UnsupportedClaim,
    #[error("token was already used")]
    Replayed,
}

impl TokenError {
    /// Stable problem code.
    pub fn code(&self) -> &'static str {
        match self {
            TokenError::Malformed => "token.malformed",
            TokenError::UnknownKey => "token.unknown_key",
            TokenError::BadSignature => "token.bad_signature",
            TokenError::Expired => "token.expired",
            TokenError::WrongSubject => "token.wrong_subject",
            TokenError::NotYetValid => "token.not_yet_valid",
            TokenError::UnsupportedClaim => "token.unsupported_claim",
            TokenError::Replayed => "token.replayed",
        }
    }
}

/// A new signing key pair: (private seed, public key), both URL-safe base64.
pub fn generate_signing_key() -> (String, String) {
    let mut seed = [0u8; 32];
    rand::rng().fill_bytes(&mut seed);
    let sk = SigningKey::from_bytes(&seed);
    (B64.encode(seed), B64.encode(sk.verifying_key().to_bytes()))
}

pub fn decode_public_key(b64: &str) -> Option<[u8; 32]> {
    B64.decode(b64).ok()?.try_into().ok()
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Claims {
    /// Playback id.
    pub sub: String,
    /// `v` (video) or `t` (thumbnails).
    pub aud: String,
    /// Expiry, unix seconds.
    pub exp: i64,
}

#[derive(Serialize, Deserialize)]
struct Header {
    alg: String,
    typ: String,
    kid: String,
}

/// Sign a viewer token (what the customer's server does; also used by tests and
/// the `tessera-api admin sign-token` helper).
pub fn sign(claims: &Claims, kid: &str, private_seed_b64: &str) -> Result<String, TokenError> {
    let seed: [u8; 32] = B64
        .decode(private_seed_b64)
        .ok()
        .and_then(|b| b.try_into().ok())
        .ok_or(TokenError::Malformed)?;
    let header = Header {
        alg: "EdDSA".into(),
        typ: "JWT".into(),
        kid: kid.into(),
    };
    let signing_input = format!(
        "{}.{}",
        B64.encode(serde_json::to_vec(&header).expect("header serializes")),
        B64.encode(serde_json::to_vec(claims).expect("claims serialize"))
    );
    let sig = SigningKey::from_bytes(&seed).sign(signing_input.as_bytes());
    Ok(format!("{signing_input}.{}", B64.encode(sig.to_bytes())))
}

/// The `kid` of a token, to look its public key up before [`verify`].
pub fn key_id(token: &str) -> Result<String, TokenError> {
    let header = token.split('.').next().ok_or(TokenError::Malformed)?;
    let h: Header = serde_json::from_slice(&B64.decode(header).map_err(|_| TokenError::Malformed)?)
        .map_err(|_| TokenError::Malformed)?;
    if h.alg != "EdDSA" {
        return Err(TokenError::Malformed);
    }
    Ok(h.kid)
}

/// Verify a viewer token for `playback_id` and `audience` at time `now`.
pub fn verify(
    token: &str,
    public_key: &[u8; 32],
    playback_id: &str,
    audience: &str,
    now: i64,
) -> Result<Claims, TokenError> {
    if token.len() > 4096 {
        return Err(TokenError::Malformed);
    }
    let mut parts = token.split('.');
    let (Some(h), Some(c), Some(s), None) = (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return Err(TokenError::Malformed);
    };
    let key = VerifyingKey::from_bytes(public_key).map_err(|_| TokenError::UnknownKey)?;
    let sig: [u8; 64] = B64
        .decode(s)
        .ok()
        .and_then(|b| b.try_into().ok())
        .ok_or(TokenError::Malformed)?;
    key.verify(format!("{h}.{c}").as_bytes(), &Signature::from_bytes(&sig))
        .map_err(|_| TokenError::BadSignature)?;
    let header: Header = serde_json::from_slice(&B64.decode(h).map_err(|_| TokenError::Malformed)?)
        .map_err(|_| TokenError::Malformed)?;
    if header.alg != "EdDSA" {
        return Err(TokenError::Malformed);
    }
    let claims: Claims = serde_json::from_slice(&B64.decode(c).map_err(|_| TokenError::Malformed)?)
        .map_err(|_| TokenError::Malformed)?;
    if claims.sub != playback_id || claims.aud != audience {
        return Err(TokenError::WrongSubject);
    }
    if claims.exp <= now {
        return Err(TokenError::Expired);
    }
    Ok(claims)
}

type HmacSha256 = Hmac<Sha256>;

fn mac(edge_key: &[u8], playback_id: &str, revision: Uuid, exp: i64) -> Vec<u8> {
    let mut m = HmacSha256::new_from_slice(edge_key).expect("HMAC takes any key length");
    m.update(format!("{playback_id}|{revision}|{exp}").as_bytes());
    m.finalize().into_bytes()[..16].to_vec()
}

/// A derived token: `<revision>.<exp>.<mac>`.
pub fn derive(edge_key: &[u8], playback_id: &str, revision: Uuid, exp: i64) -> String {
    format!("{revision}.{exp}.{}", B64.encode(mac(edge_key, playback_id, revision, exp)))
}

/// Check a derived token; returns the revision it is pinned to.
pub fn check_derived(edge_key: &[u8], playback_id: &str, token: &str, now: i64) -> Result<Uuid, TokenError> {
    check_derived_full(edge_key, playback_id, token, now).map(|(r, _)| r)
}

/// Check a derived token; returns its revision and expiry.
pub fn check_derived_full(
    edge_key: &[u8],
    playback_id: &str,
    token: &str,
    now: i64,
) -> Result<(Uuid, i64), TokenError> {
    let mut parts = token.split('.');
    let (Some(r), Some(e), Some(m), None) = (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return Err(TokenError::Malformed);
    };
    let revision = Uuid::parse_str(r).map_err(|_| TokenError::Malformed)?;
    let exp: i64 = e.parse().map_err(|_| TokenError::Malformed)?;
    let got = B64.decode(m).map_err(|_| TokenError::Malformed)?;
    let want = mac(edge_key, playback_id, revision, exp);
    let equal = got.len() == want.len() && got.iter().zip(&want).fold(0u8, |a, (x, y)| a | (x ^ y)) == 0;
    if !equal {
        return Err(TokenError::BadSignature);
    }
    if exp <= now {
        return Err(TokenError::Expired);
    }
    Ok((revision, exp))
}

fn license_mac(edge_key: &[u8], playback_id: &str, revision: Uuid, kid: &str, exp: i64) -> Vec<u8> {
    let mut m = HmacSha256::new_from_slice(edge_key).expect("HMAC takes any key length");
    m.update(format!("license|{playback_id}|{revision}|{kid}|{exp}").as_bytes());
    m.finalize().into_bytes()[..16].to_vec()
}

/// Phase 5 DRM: a license token `<revision>.<kid hex>.<exp>.<mac>`, for one playback id, revision and key id.
pub fn derive_license(edge_key: &[u8], playback_id: &str, revision: Uuid, kid: &[u8; 16], exp: i64) -> String {
    let k = hex::encode(kid);
    format!("{revision}.{k}.{exp}.{}", B64.encode(license_mac(edge_key, playback_id, revision, &k, exp)))
}

/// Check a license token for `playback_id`: (revision, key id, expiry).
pub fn check_license(edge_key: &[u8], playback_id: &str, token: &str, now: i64) -> Result<(Uuid, [u8; 16], i64), TokenError> {
    let mut parts = token.split('.');
    let (Some(r), Some(k), Some(e), Some(m), None) = (parts.next(), parts.next(), parts.next(), parts.next(), parts.next()) else {
        return Err(TokenError::Malformed);
    };
    let revision = Uuid::parse_str(r).map_err(|_| TokenError::Malformed)?;
    let kid: [u8; 16] = hex::decode(k).ok().and_then(|b| b.try_into().ok()).ok_or(TokenError::Malformed)?;
    let exp: i64 = e.parse().map_err(|_| TokenError::Malformed)?;
    let got = B64.decode(m).map_err(|_| TokenError::Malformed)?;
    let want = license_mac(edge_key, playback_id, revision, k, exp);
    if got.len() != want.len() || got.iter().zip(&want).fold(0u8, |a, (x, y)| a | (x ^ y)) != 0 {
        return Err(TokenError::BadSignature);
    }
    if exp <= now {
        return Err(TokenError::Expired);
    }
    Ok((revision, kid, exp))
}

/// Folders under a revision that the CDN serves (immutable media objects).
pub const CDN_FOLDERS: &[&str] = &["/cmaf/", "/thumbs/", "/captions/"];

/// The revision folder (`<root>/<asset>/<revision>/`) of a CDN object path, by the
/// first CDN folder marker. `None` for anything else (manifests, `tessera.json`).
pub fn cdn_prefix(path: &str) -> Option<&str> {
    if path.contains("..") || path.starts_with('/') {
        return None;
    }
    let cut = CDN_FOLDERS
        .iter()
        .filter_map(|m| path.find(m))
        .filter(|i| *i > 0)
        .min()?;
    Some(&path[..=cut])
}

fn cdn_mac(key: &[u8], prefix: &str, exp: i64) -> String {
    let mut m = HmacSha256::new_from_slice(key).expect("HMAC takes any key length");
    m.update(format!("cdn|{prefix}|{exp}").as_bytes());
    B64.encode(m.finalize().into_bytes())
}

/// A CDN token for every object under one revision folder: `<exp>.<mac>`. The CloudFront viewer-request function
/// (`deploy/cdn/token-function.js`) checks it with the same key; it is not part of the cache key.
pub fn cdn_token(key: &[u8], revision_prefix: &str, exp: i64) -> String {
    format!("{exp}.{}", cdn_mac(key, revision_prefix, exp))
}

/// The edge's own check of a CDN token (tests; the CDN does this in JavaScript).
pub fn check_cdn_token(key: &[u8], object_path: &str, token: &str, now: i64) -> Result<(), TokenError> {
    let prefix = cdn_prefix(object_path).ok_or(TokenError::WrongSubject)?;
    let (e, m) = token.split_once('.').ok_or(TokenError::Malformed)?;
    let exp: i64 = e.parse().map_err(|_| TokenError::Malformed)?;
    let want = cdn_mac(key, prefix, exp);
    let equal = want.len() == m.len() && want.bytes().zip(m.bytes()).fold(0u8, |a, (x, y)| a | (x ^ y)) == 0;
    if !equal {
        return Err(TokenError::BadSignature);
    }
    if exp <= now {
        return Err(TokenError::Expired);
    }
    Ok(())
}

/// Check a CDN token issued with [`cdn_token`] for a known `prefix` (CDNs in front
/// of the edge use the playback prefix `<base path>/<playback id>/`).
pub fn check_cdn_token_prefix(key: &[u8], prefix: &str, path: &str, token: &str, now: i64) -> Result<(), TokenError> {
    if !path.starts_with(prefix) || path.contains("..") {
        return Err(TokenError::WrongSubject);
    }
    let (e, m) = token.split_once('.').ok_or(TokenError::Malformed)?;
    let exp: i64 = e.parse().map_err(|_| TokenError::Malformed)?;
    let want = cdn_mac(key, prefix, exp);
    let equal = want.len() == m.len() && want.bytes().zip(m.bytes()).fold(0u8, |a, (x, y)| a | (x ^ y)) == 0;
    if !equal {
        return Err(TokenError::BadSignature);
    }
    if exp <= now {
        return Err(TokenError::Expired);
    }
    Ok(())
}

/// A capability: URL-safe MAC of `scope` under `key` (e.g. a resumable-upload URL
/// that works without an API key, for one upload only).
pub fn capability(key: &[u8], scope: &str) -> String {
    let mut m = HmacSha256::new_from_slice(key).expect("HMAC takes any key length");
    m.update(b"capability|");
    m.update(scope.as_bytes());
    B64.encode(&m.finalize().into_bytes()[..16])
}

pub fn check_capability(key: &[u8], scope: &str, token: &str) -> bool {
    let want = capability(key, scope);
    want.len() == token.len()
        && want.bytes().zip(token.bytes()).fold(0u8, |a, (x, y)| a | (x ^ y)) == 0
}

/// Resolve `rel` against the folder `base` (both inside a revision folder).
/// `None` if it escapes the folder or is absolute.
pub fn resolve(base: &str, rel: &str) -> Option<String> {
    if rel.contains("://") || rel.starts_with('/') || rel.contains('?') || rel.contains('#') {
        return None;
    }
    let mut parts: Vec<&str> = vec![];
    // The base is normalized too: a `..` in it must not survive into the result.
    for seg in base.split('/').chain(rel.split('/')) {
        match seg {
            "" | "." => {}
            ".." => {
                parts.pop()?;
            }
            s => parts.push(s),
        }
    }
    Some(parts.join("/"))
}

/// Rewrite an HLS playlist at `playlist_path` (inside the revision folder) so every URI becomes
/// `<url_prefix>/<path>?t=<token>`. URIs that leave the revision folder are dropped (they cannot be served anyway).
pub fn rewrite_playlist(text: &str, playlist_path: &str, url_prefix: &str, token: &str) -> String {
    let base = playlist_path.rsplit_once('/').map(|(d, _)| d).unwrap_or("");
    let url = |rel: &str| {
        // `data:` and `skd:` key URIs (DRM) are not objects.
        if rel.contains(':') {
            return None;
        }
        resolve(base, rel).map(|p| format!("{url_prefix}/{p}?t={token}"))
    };
    let mut out = String::with_capacity(text.len() + 256);
    for line in text.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            out.push('\n');
            continue;
        }
        if !trimmed.starts_with('#') {
            if let Some(u) = url(trimmed) {
                out.push_str(&u);
            }
            out.push('\n');
            continue;
        }
        // Tags with URI="..." attributes (EXT-X-MAP, EXT-X-MEDIA).
        if let Some(start) = trimmed.find("URI=\"") {
            let v = start + 5;
            if let Some(len) = trimmed[v..].find('"') {
                let rel = &trimmed[v..v + len];
                if let Some(u) = url(rel) {
                    out.push_str(&trimmed[..v]);
                    out.push_str(&u);
                    out.push_str(&trimmed[v + len..]);
                    out.push('\n');
                    continue;
                }
            }
        }
        out.push_str(trimmed);
        out.push('\n');
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn token(exp: i64, sub: &str, aud: &str) -> (String, [u8; 32]) {
        let (seed, public) = generate_signing_key();
        let t = sign(&Claims { sub: sub.into(), aud: aud.into(), exp }, "sk_test", &seed).unwrap();
        (t, decode_public_key(&public).unwrap())
    }

    #[test]
    fn viewer_tokens() {
        let (t, pk) = token(2_000, "pid123", "v");
        assert_eq!(key_id(&t).unwrap(), "sk_test");
        assert_eq!(verify(&t, &pk, "pid123", "v", 1_000).unwrap().exp, 2_000);
        assert_eq!(verify(&t, &pk, "pid123", "v", 2_000), Err(TokenError::Expired));
        assert_eq!(verify(&t, &pk, "other", "v", 1_000), Err(TokenError::WrongSubject));
        assert_eq!(verify(&t, &pk, "pid123", "t", 1_000), Err(TokenError::WrongSubject));
        // Another key's signature.
        let (_, other_pk) = token(2_000, "pid123", "v");
        assert_eq!(verify(&t, &other_pk, "pid123", "v", 1_000), Err(TokenError::BadSignature));
        // Tampered claims (extended expiry) break the signature.
        let parts: Vec<&str> = t.split('.').collect();
        let forged_claims = B64.encode(br#"{"sub":"pid123","aud":"v","exp":9999999999}"#);
        let forged = format!("{}.{}.{}", parts[0], forged_claims, parts[2]);
        assert_eq!(verify(&forged, &pk, "pid123", "v", 1_000), Err(TokenError::BadSignature));
        assert_eq!(verify("a.b", &pk, "pid123", "v", 0), Err(TokenError::Malformed));
    }

    #[test]
    fn derived_tokens_are_pinned_and_expire() {
        let key = b"edge key for tests";
        let rev = Uuid::now_v7();
        let d = derive(key, "pid", rev, 500);
        assert_eq!(check_derived(key, "pid", &d, 100).unwrap(), rev);
        assert_eq!(check_derived(key, "pid", &d, 500), Err(TokenError::Expired));
        assert_eq!(check_derived(key, "other", &d, 100), Err(TokenError::BadSignature));
        assert_eq!(check_derived(b"another key", "pid", &d, 100), Err(TokenError::BadSignature));
        let other_rev = derive(key, "pid", Uuid::now_v7(), 500);
        let spliced = format!("{rev}.{}", other_rev.split_once('.').unwrap().1);
        assert_eq!(check_derived(key, "pid", &spliced, 100), Err(TokenError::BadSignature));
    }

    #[test]
    fn cdn_tokens_cover_one_revision_folder() {
        let key = b"cdn key";
        let p = "tessera/A/R1/";
        assert_eq!(cdn_prefix("tessera/A/R1/cmaf/720p/seg_00001.m4s"), Some(p));
        assert_eq!(cdn_prefix("media/tessera/A/R1/thumbs/sprite_001.jpg"), Some("media/tessera/A/R1/"));
        assert_eq!(cdn_prefix("tessera/A/R1/tessera.json"), None);
        assert_eq!(cdn_prefix("tessera/A/R1/cmaf/../../R2/cmaf/x"), None);
        let t = cdn_token(key, p, 500);
        assert!(check_cdn_token(key, "tessera/A/R1/cmaf/360p/init.mp4", &t, 100).is_ok());
        assert_eq!(check_cdn_token(key, "tessera/A/R2/cmaf/360p/init.mp4", &t, 100), Err(TokenError::BadSignature));
        assert_eq!(check_cdn_token(key, "tessera/A/R1/cmaf/360p/init.mp4", &t, 500), Err(TokenError::Expired));
        assert_eq!(check_cdn_token(b"other", "tessera/A/R1/cmaf/360p/init.mp4", &t, 100), Err(TokenError::BadSignature));
    }

    #[test]
    fn path_resolution_stays_inside_the_folder() {
        assert_eq!(resolve("hls/720p", "../../cmaf/720p/seg_00001.m4s").as_deref(), Some("cmaf/720p/seg_00001.m4s"));
        assert_eq!(resolve("hls", "720p/media.m3u8").as_deref(), Some("hls/720p/media.m3u8"));
        assert_eq!(resolve("hls", "../../../etc/passwd"), None);
        assert_eq!(resolve("hls", "https://evil.example/x"), None);
        assert_eq!(resolve("hls", "/abs"), None);
    }

    #[test]
    fn playlists_are_rewritten() {
        let master = "#EXTM3U\n#EXT-X-MEDIA:TYPE=AUDIO,GROUP-ID=\"128k\",URI=\"audio_128k/media.m3u8\"\n#EXT-X-STREAM-INF:BANDWIDTH=1\n360p/media.m3u8\n";
        let out = rewrite_playlist(master, "hls/master.m3u8", "/p/abc", "TOK");
        assert!(out.contains("URI=\"/p/abc/hls/audio_128k/media.m3u8?t=TOK\""), "{out}");
        assert!(out.contains("\n/p/abc/hls/360p/media.m3u8?t=TOK\n"), "{out}");
        let media = "#EXTM3U\n#EXT-X-MAP:URI=\"../../cmaf/360p/init.mp4\"\n#EXTINF:4.0,\n../../cmaf/360p/seg_00001.m4s\n#EXT-X-ENDLIST\n";
        let out = rewrite_playlist(media, "hls/360p/media.m3u8", "/p/abc", "TOK");
        assert!(out.contains("#EXT-X-MAP:URI=\"/p/abc/cmaf/360p/init.mp4?t=TOK\""), "{out}");
        assert!(out.contains("\n/p/abc/cmaf/360p/seg_00001.m4s?t=TOK\n"), "{out}");
        assert!(out.ends_with("#EXT-X-ENDLIST\n"));
    }
}

/// The CloudFront function (deploy/cdn/token-function.js) accepts exactly what
/// `cdn_token` issues. Runs the real file under Node when Node is installed.
#[cfg(test)]
mod cdn_function {
    use super::*;

    #[test]
    fn javascript_function_matches_rust_tokens() {
        let fn_path = concat!(env!("CARGO_MANIFEST_DIR"), "/../../deploy/cdn/token-function.js");
        let Ok(code) = std::fs::read_to_string(fn_path) else { return };
        let key = "test-cdn-key";
        let code = code.replace("__CDN_KEY__", key);
        let now = 1_900_000_000i64;
        let good = cdn_token(key.as_bytes(), "tessera/A/R1/", now + 600);
        let expired = cdn_token(key.as_bytes(), "tessera/A/R1/", 100);
        let other_rev = cdn_token(key.as_bytes(), "tessera/A/R2/", now + 600);
        let cases = [
            ("/tessera/A/R1/cmaf/720p/seg_00001.m4s", good.as_str(), "pass"),
            ("/tessera/A/R1/thumbs/sprite_001.jpg", good.as_str(), "pass"),
            ("/tessera/A/R1/cmaf/720p/seg_00001.m4s", expired.as_str(), "token.expired"),
            ("/tessera/A/R1/cmaf/720p/seg_00001.m4s", other_rev.as_str(), "token.bad_signature"),
            ("/tessera/A/R1/tessera.json", good.as_str(), "path"),
            ("/tessera/A/R1/cmaf/../../R2/cmaf/x.m4s", good.as_str(), "path"),
            ("/tessera/A/R1/cmaf/720p/seg_00001.m4s", "", "token.missing"),
        ];
        let mut harness = format!("{code}\nDate.now = () => {}000;\nconst out = [];\n", now);
        for (uri, t, _) in &cases {
            let qs = if t.is_empty() { "{}".to_string() } else { format!("{{t: {{value: {t:?}}}}}") };
            harness.push_str(&format!(
                "{{ const r = handler({{request: {{method: 'GET', uri: {uri:?}, querystring: {qs}, headers: {{}}}}}}); out.push(r.statusCode ? r.headers['x-tessera-reason'].value : (Object.keys(r.querystring).length === 0 ? 'pass' : 'kept-query')); }}\n"
            ));
        }
        harness.push_str("console.log(out.join(','));\n");
        let dir = std::env::temp_dir().join(format!("tessera-cdnfn-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let file = dir.join("harness.js");
        std::fs::write(&file, harness).unwrap();
        let Ok(out) = std::process::Command::new("node").arg(&file).output() else {
            eprintln!("SKIPPED: node not installed");
            return;
        };
        let got = String::from_utf8_lossy(&out.stdout).trim().to_string();
        let want: Vec<&str> = cases.iter().map(|c| c.2).collect();
        assert_eq!(got, want.join(","), "stderr: {}", String::from_utf8_lossy(&out.stderr));
    }

    #[test]
    fn license_tokens_bind_playback_id_revision_and_kid() {
        let (key, rev, kid) = (b"edge-key", Uuid::now_v7(), [7u8; 16]);
        let t = derive_license(key, "pid1", rev, &kid, 1_000);
        assert_eq!(check_license(key, "pid1", &t, 999), Ok((rev, kid, 1_000)));
        assert_eq!(check_license(key, "pid1", &t, 1_000), Err(TokenError::Expired));
        assert_eq!(check_license(key, "pid2", &t, 999), Err(TokenError::BadSignature), "another playback id");
        let other_kid = t.replacen(&hex::encode(kid), &hex::encode([8u8; 16]), 1);
        assert_eq!(check_license(key, "pid1", &other_kid, 999), Err(TokenError::BadSignature));
        assert_eq!(check_license(key, "pid1", &derive(key, "pid1", rev, 1_000), 999), Err(TokenError::Malformed), "a segment token is not a license token");
        // DRM key URIs survive playlist rewriting untouched.
        let pl = "#EXTM3U\n#EXT-X-KEY:METHOD=SAMPLE-AES,URI=\"data:text/plain;base64,AAAA/BB+\",KEYFORMAT=\"x\"\n#EXT-X-KEY:METHOD=SAMPLE-AES,URI=\"skd://abc\"\n#EXT-X-MAP:URI=\"../../cmaf/360p/init.mp4\"\n";
        let out = rewrite_playlist(pl, "hls/360p/media.m3u8", "/p", "T");
        assert!(out.contains("URI=\"data:text/plain;base64,AAAA/BB+\"") && out.contains("URI=\"skd://abc\""), "{out}");
        assert!(out.contains("URI=\"/p/cmaf/360p/init.mp4?t=T\""));
    }
}
