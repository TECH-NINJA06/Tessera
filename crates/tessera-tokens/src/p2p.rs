//! P2P delivery: swarm ids, tracker grants, p2p-media-loader info hashes, TURN credentials and
//! the per-rung segment-hash lists peers verify against (design review: `tessera_api::p2p`).

use base64::Engine;
use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD as B64};
use hmac::{Hmac, Mac};
use serde::{Deserialize, Serialize};
use sha1::Sha1;
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::TokenError;

type HmacSha256 = Hmac<Sha256>;

/// p2p-media-loader 5.x peer protocol version, the prefix of every stream swarm id.
pub const PEER_PROTOCOL: &str = "v3";
/// Longest tracker token accepted (a grant lists every rung of one revision).
pub const MAX_TOKEN_LEN: usize = 4096;

fn hmac(key: &[u8], parts: &[&[u8]]) -> Vec<u8> {
    let mut m = HmacSha256::new_from_slice(key).expect("HMAC takes any key length");
    for p in parts {
        m.update(p);
    }
    m.finalize().into_bytes().to_vec()
}

fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

/// The opaque swarm id of (tenant, revision, epoch): peers never learn the ids behind it.
pub fn swarm_id(key: &[u8], tenant: Uuid, revision: Uuid, epoch: i64) -> String {
    let mac = hmac(key, &[format!("p2p-swarm|{tenant}|{revision}|{epoch}").as_bytes()]);
    format!("ts{}", B64.encode(&mac[..12]))
}

/// The infohash p2p-media-loader announces: base64 of the first 15 bytes of SHA-1(`v3-<swarm>-<stream>`).
pub fn info_hash(swarm: &str, stream: &str) -> String {
    let d = Sha1::digest(format!("{PEER_PROTOCOL}-{swarm}-{stream}").as_bytes());
    STANDARD.encode(&d[..15])
}

/// What a tracker token allows: one revision's rung swarms in one epoch, until `exp`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SwarmGrant {
    #[serde(rename = "t")]
    pub tenant: Uuid,
    #[serde(rename = "p")]
    pub playback_id: String,
    #[serde(rename = "r")]
    pub revision: Uuid,
    #[serde(rename = "e")]
    pub epoch: i64,
    #[serde(rename = "x")]
    pub exp: i64,
    #[serde(rename = "s")]
    pub swarm: String,
    #[serde(rename = "g")]
    pub rungs: Vec<String>,
}

impl SwarmGrant {
    /// (rung, infohash) for every rung the grant names.
    pub fn info_hashes(&self) -> Vec<(String, String)> {
        self.rungs.iter().map(|r| (r.clone(), info_hash(&self.swarm, r))).collect()
    }
}

/// A tracker token: `<base64url JSON grant>.<base64url HMAC>`.
pub fn mint(key: &[u8], grant: &SwarmGrant) -> String {
    let body = B64.encode(serde_json::to_vec(grant).expect("grant serializes"));
    let mac = hmac(key, &[b"p2p-grant|", body.as_bytes()]);
    format!("{body}.{}", B64.encode(mac))
}

/// Check a tracker token's signature and expiry.
pub fn verify(key: &[u8], token: &str, now: i64) -> Result<SwarmGrant, TokenError> {
    if token.len() > MAX_TOKEN_LEN {
        return Err(TokenError::Malformed);
    }
    let (body, mac) = token.split_once('.').ok_or(TokenError::Malformed)?;
    let got = B64.decode(mac).map_err(|_| TokenError::Malformed)?;
    if !ct_eq(&got, &hmac(key, &[b"p2p-grant|", body.as_bytes()])) {
        return Err(TokenError::BadSignature);
    }
    let json = B64.decode(body).map_err(|_| TokenError::Malformed)?;
    let grant: SwarmGrant = serde_json::from_slice(&json).map_err(|_| TokenError::Malformed)?;
    if grant.exp <= now {
        return Err(TokenError::Expired);
    }
    Ok(grant)
}

/// coturn REST-API credentials (`use-auth-secret`): username `<exp>:<user>`, password base64(HMAC-SHA1(secret, username)).
pub fn turn_credentials(secret: &[u8], user: &str, exp: i64) -> (String, String) {
    let username = format!("{exp}:{user}");
    let mut m = Hmac::<Sha1>::new_from_slice(secret).expect("HMAC takes any key length");
    m.update(username.as_bytes());
    (username, STANDARD.encode(m.finalize().into_bytes()))
}

/// One object (or byte range of a chunk file) a peer may serve.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HashEntry {
    pub path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub offset: Option<u64>,
    pub size: u64,
    pub sha256: String,
}

/// The segment-hash list of one rung of one revision, derived from the commit record's index.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SegmentHashes {
    pub revision: Uuid,
    pub rung: String,
    /// The D0 commit checksum the list was derived from.
    pub commit_sha256: String,
    pub init: HashEntry,
    pub segments: Vec<HashEntry>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Verdict {
    Valid,
    Mismatch,
    /// Not in the list: never accepted from a peer.
    Unknown,
}

impl SegmentHashes {
    pub fn find(&self, path: &str, offset: Option<u64>) -> Option<&HashEntry> {
        std::iter::once(&self.init)
            .chain(&self.segments)
            .find(|e| e.path == path && e.offset.unwrap_or(0) == offset.unwrap_or(0))
    }

    /// Check bytes a peer delivered; only `Valid` may reach the decoder.
    pub fn check(&self, path: &str, offset: Option<u64>, data: &[u8]) -> Verdict {
        match self.find(path, offset) {
            None => Verdict::Unknown,
            Some(e) if e.size == data.len() as u64 && ct_eq(hex::encode(Sha256::digest(data)).as_bytes(), e.sha256.as_bytes()) => Verdict::Valid,
            Some(_) => Verdict::Mismatch,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn info_hash_matches_p2p_media_loader() {
        assert_eq!(info_hash("tsSWARM", "720p"), "h3TL3WTBY4d3l9KbSJ9S");
        assert_eq!(info_hash("tsSWARM", "720p").len(), 20);
    }

    #[test]
    fn turn_credentials_follow_the_rest_api_convention() {
        let (u, p) = turn_credentials(b"turnsecret", "viewer", 1_767_225_600);
        assert_eq!((u.as_str(), p.as_str()), ("1767225600:viewer", "DNnRcDgxAQz5pMKHMeVKheYm7T4="));
    }

    #[test]
    fn grants_are_signed_and_expire() {
        let (t, r) = (Uuid::now_v7(), Uuid::now_v7());
        let g = SwarmGrant { tenant: t, playback_id: "P".into(), revision: r, epoch: 2, exp: 100, swarm: swarm_id(b"k", t, r, 2), rungs: vec!["360p".into()] };
        let tok = mint(b"k", &g);
        assert_eq!(verify(b"k", &tok, 99).unwrap(), g);
        assert_eq!(verify(b"k", &tok, 100), Err(TokenError::Expired));
        assert_eq!(verify(b"other", &tok, 99), Err(TokenError::BadSignature));
        let (body, mac) = tok.split_once('.').unwrap();
        let mut forged: SwarmGrant = serde_json::from_slice(&B64.decode(body).unwrap()).unwrap();
        forged.epoch = 3;
        let forged = format!("{}.{mac}", B64.encode(serde_json::to_vec(&forged).unwrap()));
        assert_eq!(verify(b"k", &forged, 99), Err(TokenError::BadSignature));
        assert_ne!(swarm_id(b"k", t, r, 2), swarm_id(b"k", t, r, 3), "epochs never share a swarm");
    }

    #[test]
    fn hash_lists_reject_corrupt_swapped_and_unknown_bytes() {
        let e = |path: &str, data: &[u8], offset| HashEntry { path: path.into(), offset, size: data.len() as u64, sha256: hex::encode(Sha256::digest(data)) };
        let h = SegmentHashes {
            revision: Uuid::nil(),
            rung: "360p".into(),
            commit_sha256: String::new(),
            init: e("cmaf/360p/init.mp4", b"init", None),
            segments: vec![e("cmaf/360p/seg_00001.m4s", b"one", None), e("cmaf/360p/chunk_00001.mp4", b"two", Some(3))],
        };
        assert_eq!(h.check("cmaf/360p/seg_00001.m4s", None, b"one"), Verdict::Valid);
        assert_eq!(h.check("cmaf/360p/seg_00001.m4s", None, b"onE"), Verdict::Mismatch);
        assert_eq!(h.check("cmaf/360p/seg_00001.m4s", None, b"two"), Verdict::Mismatch);
        assert_eq!(h.check("cmaf/360p/chunk_00001.mp4", Some(3), b"two"), Verdict::Valid);
        assert_eq!(h.check("cmaf/360p/chunk_00001.mp4", Some(0), b"two"), Verdict::Unknown);
        assert_eq!(h.check("cmaf/720p/seg_00001.m4s", None, b"one"), Verdict::Unknown);
    }
}
