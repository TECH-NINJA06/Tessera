//! Envelope encryption for connection credentials.

use aes_gcm::aead::{Aead, KeyInit, Payload};
use aes_gcm::{Aes256Gcm, Key, Nonce};
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use rand::RngCore;
use uuid::Uuid;
use zeroize::Zeroizing;

/// Format byte of sealed blobs: `[VERSION] || nonce (12) || ciphertext+tag`.
const VERSION: u8 = 1;
const NONCE_LEN: usize = 12;

pub const LOCAL_WRAPPER_ID: &str = "local-v1";

#[derive(Debug, thiserror::Error)]
pub enum VaultError {
    #[error("master key must be 32 bytes of standard base64")]
    BadMasterKey,
    #[error("sealed value is malformed")]
    Malformed,
    #[error("decryption failed: wrong key, or the value was tampered with or moved")]
    Decrypt,
    #[error("data key was wrapped by {0:?}, which this process does not have")]
    UnknownWrapper(String),
}

/// A tenant's data key. Wiped on drop.
#[derive(Clone)]
pub struct DataKey(Zeroizing<[u8; 32]>);

impl DataKey {
    pub fn generate() -> Self {
        let mut k = Zeroizing::new([0u8; 32]);
        rand::rng().fill_bytes(k.as_mut());
        DataKey(k)
    }

    /// A key derived from a high-entropy secret: SHA-256(`label` || `secret`). For keys both sides compute from a
    /// token (a worker's grant key), never from a password.
    pub fn derive(label: &str, secret: &[u8]) -> Self {
        use sha2::Digest;
        let d = sha2::Sha256::new().chain_update(label.as_bytes()).chain_update(secret).finalize();
        let mut k = Zeroizing::new([0u8; 32]);
        k.copy_from_slice(&d);
        DataKey(k)
    }

    fn cipher(&self) -> Aes256Gcm {
        Aes256Gcm::new(Key::<Aes256Gcm>::from_slice(self.0.as_ref()))
    }
}

impl std::fmt::Debug for DataKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("DataKey([redacted])")
    }
}

/// The local wrapper's master key.
#[derive(Clone)]
pub struct MasterKey(DataKey);

impl MasterKey {
    pub fn from_base64(s: &str) -> Result<Self, VaultError> {
        let bytes = Zeroizing::new(
            STANDARD
                .decode(s.trim())
                .map_err(|_| VaultError::BadMasterKey)?,
        );
        let arr: [u8; 32] = bytes
            .as_slice()
            .try_into()
            .map_err(|_| VaultError::BadMasterKey)?;
        Ok(MasterKey(DataKey(Zeroizing::new(arr))))
    }

    /// A fresh master key, base64, for `TESSERA_MASTER_KEY`.
    pub fn generate_base64() -> String {
        let k = DataKey::generate();
        STANDARD.encode(k.0.as_ref())
    }
}

impl std::fmt::Debug for MasterKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("MasterKey([redacted])")
    }
}

/// Versioned local master keys: every key unwraps, the active one wraps.
#[derive(Debug, Clone)]
pub struct Keyring {
    active: String,
    keys: Vec<(String, MasterKey)>,
}

impl Keyring {
    /// `keys`: (wrapper id, key). `active` must be one of them.
    pub fn new(active: &str, keys: Vec<(String, MasterKey)>) -> Result<Self, VaultError> {
        if !keys.iter().any(|(id, _)| id == active) {
            return Err(VaultError::UnknownWrapper(active.to_string()));
        }
        Ok(Keyring { active: active.to_string(), keys })
    }

    /// From the environment's shape: the original key (`TESSERA_MASTER_KEY`, id `local-v1`, optional once retired),
    /// `TESSERA_MASTER_KEYS` (`<kid>=<base64>,...`, ids `local:<kid>`) and `TESSERA_MASTER_KEY_ID` (the active key…
    pub fn parse(original: Option<&str>, more: Option<&str>, active: Option<&str>) -> Result<Self, VaultError> {
        let mut keys = vec![];
        if let Some(k) = original.filter(|k| !k.trim().is_empty()) {
            keys.push((LOCAL_WRAPPER_ID.to_string(), MasterKey::from_base64(k)?));
        }
        for part in more.unwrap_or_default().split(',').map(str::trim).filter(|p| !p.is_empty()) {
            let (kid, k) = part.split_once('=').ok_or(VaultError::BadMasterKey)?;
            let kid = kid.trim();
            if kid.is_empty() || kid.len() > 32 || !kid.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_') {
                return Err(VaultError::BadMasterKey);
            }
            keys.push((format!("local:{kid}"), MasterKey::from_base64(k)?));
        }
        let active = match active.map(str::trim).filter(|a| !a.is_empty()) {
            Some(a) if a == LOCAL_WRAPPER_ID || a.starts_with("local:") => a.to_string(),
            Some(a) => format!("local:{a}"),
            None => keys.last().map(|(id, _)| id.clone()).ok_or(VaultError::BadMasterKey)?,
        };
        Keyring::new(&active, keys)
    }

    fn get(&self, id: &str) -> Option<&MasterKey> {
        self.keys.iter().find(|(k, _)| k == id).map(|(_, m)| m)
    }

    /// Wrapper ids this ring can unwrap.
    pub fn ids(&self) -> Vec<&str> {
        self.keys.iter().map(|(k, _)| k.as_str()).collect()
    }
}

/// Wraps and unwraps tenant data keys.
#[derive(Debug, Clone)]
pub enum KeyWrapper {
    Local(MasterKey),
    /// Several master keys during a rotation.
    Keyring(Keyring),
}

impl KeyWrapper {
    /// Stored next to every wrapped DEK: the key that wraps new DEKs.
    pub fn id(&self) -> &str {
        match self {
            KeyWrapper::Local(_) => LOCAL_WRAPPER_ID,
            KeyWrapper::Keyring(r) => &r.active,
        }
    }

    fn key(&self, id: &str) -> Option<&MasterKey> {
        match self {
            KeyWrapper::Local(mk) => (id == LOCAL_WRAPPER_ID).then_some(mk),
            KeyWrapper::Keyring(r) => r.get(id),
        }
    }

    /// Whether a DEK wrapped by `wrapper_id` is already under the active key.
    pub fn is_current(&self, wrapper_id: &str) -> bool {
        wrapper_id == self.id()
    }

    pub async fn wrap(&self, tenant: Uuid, dek: &DataKey) -> Result<Vec<u8>, VaultError> {
        let mk = self.key(self.id()).ok_or_else(|| VaultError::UnknownWrapper(self.id().to_string()))?;
        Ok(seal(&mk.0, &dek_aad(tenant), dek.0.as_ref()))
    }

    pub async fn unwrap(
        &self,
        wrapper_id: &str,
        tenant: Uuid,
        wrapped: &[u8],
    ) -> Result<DataKey, VaultError> {
        let mk = self.key(wrapper_id).ok_or_else(|| VaultError::UnknownWrapper(wrapper_id.to_string()))?;
        let plain = open(&mk.0, &dek_aad(tenant), wrapped)?;
        let arr: [u8; 32] = plain
            .as_slice()
            .try_into()
            .map_err(|_| VaultError::Malformed)?;
        Ok(DataKey(Zeroizing::new(arr)))
    }

    /// The process's master keys: `TESSERA_MASTER_KEY` alone (the usual case), or a [`Keyring`] when
    /// `TESSERA_MASTER_KEYS` is set. `None`: no master key at all (a grant-only worker).
    pub fn from_env() -> Result<Option<KeyWrapper>, VaultError> {
        let var = |k: &str| std::env::var(k).ok().filter(|v| !v.trim().is_empty());
        let (original, more, active) = (var("TESSERA_MASTER_KEY"), var("TESSERA_MASTER_KEYS"), var("TESSERA_MASTER_KEY_ID"));
        match (original, more) {
            (None, None) => Ok(None),
            (Some(k), None) if active.as_deref().is_none_or(|a| a == LOCAL_WRAPPER_ID) => Ok(Some(KeyWrapper::Local(MasterKey::from_base64(&k)?))),
            (o, m) => Ok(Some(KeyWrapper::Keyring(Keyring::parse(o.as_deref(), m.as_deref(), active.as_deref())?))),
        }
    }

    /// Rewrap a DEK under the active key: (new wrapper id, wrapped DEK). The DEK
    /// itself is unchanged, so nothing sealed with it needs touching.
    pub async fn rewrap(&self, wrapper_id: &str, tenant: Uuid, wrapped: &[u8]) -> Result<(String, Vec<u8>), VaultError> {
        let dek = self.unwrap(wrapper_id, tenant, wrapped).await?;
        Ok((self.id().to_string(), self.wrap(tenant, &dek).await?))
    }
}

fn dek_aad(tenant: Uuid) -> Vec<u8> {
    format!("tessera:dek:v1:{tenant}").into_bytes()
}

/// Associated data for a connection's credentials.
pub fn credentials_aad(tenant: Uuid, connection: Uuid) -> Vec<u8> {
    format!("tessera:credentials:v1:{tenant}:{connection}").into_bytes()
}

/// Encrypt `plaintext` under `key`, bound to `aad`.
pub fn seal(key: &DataKey, aad: &[u8], plaintext: &[u8]) -> Vec<u8> {
    let mut nonce = [0u8; NONCE_LEN];
    rand::rng().fill_bytes(&mut nonce);
    let ct = key
        .cipher()
        .encrypt(
            Nonce::from_slice(&nonce),
            Payload {
                msg: plaintext,
                aad,
            },
        )
        .expect("AES-GCM encryption of an in-memory buffer cannot fail");
    let mut out = Vec::with_capacity(1 + NONCE_LEN + ct.len());
    out.push(VERSION);
    out.extend_from_slice(&nonce);
    out.extend_from_slice(&ct);
    out
}

/// Decrypt a value made by [`seal`] with the same key and associated data.
pub fn open(key: &DataKey, aad: &[u8], sealed: &[u8]) -> Result<Zeroizing<Vec<u8>>, VaultError> {
    if sealed.len() < 1 + NONCE_LEN + 16 || sealed[0] != VERSION {
        return Err(VaultError::Malformed);
    }
    let (nonce, ct) = sealed[1..].split_at(NONCE_LEN);
    key.cipher()
        .decrypt(Nonce::from_slice(nonce), Payload { msg: ct, aad })
        .map(Zeroizing::new)
        .map_err(|_| VaultError::Decrypt)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn wrapper() -> KeyWrapper {
        KeyWrapper::Local(MasterKey::from_base64(&MasterKey::generate_base64()).unwrap())
    }

    #[test]
    fn seal_open_round_trip() {
        let k = DataKey::generate();
        let sealed = seal(&k, b"aad", b"secret credentials");
        assert_ne!(&sealed[1 + NONCE_LEN..], b"secret credentials");
        assert_eq!(open(&k, b"aad", &sealed).unwrap().as_slice(), b"secret credentials");
    }

    #[test]
    fn moved_or_tampered_values_do_not_open() {
        let k = DataKey::generate();
        let t = Uuid::now_v7();
        let (c1, c2) = (Uuid::now_v7(), Uuid::now_v7());
        let mut sealed = seal(&k, &credentials_aad(t, c1), b"creds");
        // Copied to another connection's row: the associated data differs.
        assert!(matches!(
            open(&k, &credentials_aad(t, c2), &sealed),
            Err(VaultError::Decrypt)
        ));
        // Another key.
        assert!(open(&DataKey::generate(), &credentials_aad(t, c1), &sealed).is_err());
        // A flipped bit.
        let last = sealed.len() - 1;
        sealed[last] ^= 1;
        assert!(open(&k, &credentials_aad(t, c1), &sealed).is_err());
        assert!(matches!(open(&k, b"", &[1, 2, 3]), Err(VaultError::Malformed)));
    }

    #[test]
    fn wrapped_data_keys_are_bound_to_the_tenant() {
        let w = wrapper();
        let (t1, t2) = (Uuid::now_v7(), Uuid::now_v7());
        let dek = DataKey::generate();
        let wrapped = block_on(w.wrap(t1, &dek)).unwrap();
        let back = block_on(w.unwrap(LOCAL_WRAPPER_ID, t1, &wrapped)).unwrap();
        assert_eq!(back.0.as_ref(), dek.0.as_ref());
        assert!(block_on(w.unwrap(LOCAL_WRAPPER_ID, t2, &wrapped)).is_err());
        assert!(matches!(
            block_on(w.unwrap("aws-kms", t1, &wrapped)),
            Err(VaultError::UnknownWrapper(_))
        ));
        // Another master key cannot unwrap it.
        assert!(block_on(wrapper().unwrap(LOCAL_WRAPPER_ID, t1, &wrapped)).is_err());
    }

    #[test]
    fn keyring_rotation_keeps_old_dek_readable_until_rewrapped() {
        let (k1, k2) = (MasterKey::generate_base64(), MasterKey::generate_base64());
        let t = Uuid::now_v7();
        let dek = DataKey::generate();
        let old = KeyWrapper::Local(MasterKey::from_base64(&k1).unwrap());
        let wrapped = block_on(old.wrap(t, &dek)).unwrap();
        // Rotation: k2 is active, k1 still unwraps.
        let ring = KeyWrapper::Keyring(Keyring::parse(Some(&k1), Some(&format!("k2={k2}")), Some("k2")).unwrap());
        assert_eq!(ring.id(), "local:k2");
        assert!(!ring.is_current(LOCAL_WRAPPER_ID));
        assert_eq!(block_on(ring.unwrap(LOCAL_WRAPPER_ID, t, &wrapped)).unwrap().0.as_ref(), dek.0.as_ref());
        let (id, rewrapped) = block_on(ring.rewrap(LOCAL_WRAPPER_ID, t, &wrapped)).unwrap();
        assert_eq!(id, "local:k2");
        // After the rewrap the old key can be retired.
        let retired = KeyWrapper::Keyring(Keyring::parse(None, Some(&format!("k2={k2}")), None).unwrap());
        assert_eq!(block_on(retired.unwrap(&id, t, &rewrapped)).unwrap().0.as_ref(), dek.0.as_ref());
        assert!(matches!(block_on(retired.unwrap(LOCAL_WRAPPER_ID, t, &wrapped)), Err(VaultError::UnknownWrapper(_))));
        // The old process (k1 only) cannot read what k2 wrapped.
        assert!(block_on(old.unwrap(&id, t, &rewrapped)).is_err());
        assert!(Keyring::parse(Some(&k1), None, Some("nope")).is_err());
        assert!(Keyring::parse(None, Some("bad kid!=x"), None).is_err());
    }

    #[test]
    fn master_key_validation() {
        assert!(MasterKey::from_base64("too-short").is_err());
        assert!(MasterKey::from_base64(&STANDARD.encode([0u8; 16])).is_err());
        assert_eq!(format!("{:?}", wrapper()), "Local(MasterKey([redacted]))");
    }

    /// The local wrapper never awaits, so polling once completes it.
    fn block_on<F: std::future::Future>(f: F) -> F::Output {
        use std::task::{Context, Poll, Waker};
        let mut f = std::pin::pin!(f);
        match f.as_mut().poll(&mut Context::from_waker(Waker::noop())) {
            Poll::Ready(v) => v,
            Poll::Pending => panic!("local key wrapper must not suspend"),
        }
    }
}
