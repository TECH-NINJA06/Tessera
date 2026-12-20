//! Ids and random tokens.

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use rand::RngCore;
use uuid::Uuid;

/// A new entity id. UUIDv7: time-ordered, so `ORDER BY id` is creation order and an
/// id works as a pagination cursor.
pub fn new_id() -> Uuid {
    Uuid::now_v7()
}

/// `n` random bytes from the OS-seeded generator, URL-safe base64 without padding.
pub fn random_token(n: usize) -> String {
    let mut buf = vec![0u8; n];
    rand::rng().fill_bytes(&mut buf);
    URL_SAFE_NO_PAD.encode(buf)
}

/// `n` random bytes, lowercase hex.
pub fn random_hex(n: usize) -> String {
    let mut buf = vec![0u8; n];
    rand::rng().fill_bytes(&mut buf);
    hex::encode(buf)
}

/// Prefix of a local agent's enrollment token (Tier C).
pub const AGENT_TOKEN_PREFIX: &str = "tsa_";

/// A new agent enrollment token: `tsa_` + 32 random bytes. Shown once; D0 keeps only
/// [`agent_token_sha256`].
pub fn new_agent_token() -> crate::SecretString {
    crate::SecretString::new(format!("{AGENT_TOKEN_PREFIX}{}", random_token(32)))
}

/// The only form of an agent token Tessera stores.
pub fn agent_token_sha256(token: &str) -> [u8; 32] {
    use sha2::{Digest, Sha256};
    Sha256::digest(token.as_bytes()).into()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ids_sort_by_creation() {
        let a = new_id();
        let b = new_id();
        assert!(a < b);
        assert_eq!(a.get_version_num(), 7);
    }

    #[test]
    fn tokens_are_url_safe() {
        let t = random_token(32);
        assert_eq!(t.len(), 43);
        assert!(t.chars().all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_'));
        assert_ne!(t, random_token(32));
        assert_eq!(random_hex(10).len(), 20);
    }

    #[test]
    fn agent_tokens_hash_to_32_bytes() {
        let t = new_agent_token();
        assert!(t.expose().starts_with(AGENT_TOKEN_PREFIX) && t.expose().len() == 47);
        assert_eq!(format!("{t:?}"), "[redacted]");
        let h = agent_token_sha256(t.expose());
        assert_eq!(h, agent_token_sha256(t.expose()));
        assert_ne!(h, agent_token_sha256(new_agent_token().expose()));
        // Known answer: SHA-256("abc").
        assert_eq!(hex::encode(agent_token_sha256("abc")), "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad");
    }
}
