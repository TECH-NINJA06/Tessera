//! Envelope encryption for connection credentials.
//!
//! Spec ("Credentials"): secrets are envelope-encrypted with a per-tenant data key
//! held in a KMS and decrypted only inside the connector process for the duration
//! of a call.
//!
//! - Each tenant has a random 256-bit **data key** (DEK). D0 stores it only
//!   *wrapped* by a key wrapper, together with the wrapper's id.
//! - Credentials are sealed with the DEK (AES-256-GCM). The associated data binds
//!   each ciphertext to its tenant and connection, so a ciphertext copied to
//!   another row does not decrypt.
//! - [`KeyWrapper::Local`] wraps DEKs with a master key from the environment
//!   (development and single-node installs). A KMS wrapper (AWS KMS) slots in as
//!   another variant: wrapped DEKs record which wrapper made them.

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

/// Wraps and unwraps tenant data keys.
#[derive(Debug, Clone)]
pub enum KeyWrapper {
    Local(MasterKey),
}

impl KeyWrapper {
    /// Stored next to every wrapped DEK.
    pub fn id(&self) -> &'static str {
        match self {
            KeyWrapper::Local(_) => LOCAL_WRAPPER_ID,
        }
    }

    pub async fn wrap(&self, tenant: Uuid, dek: &DataKey) -> Result<Vec<u8>, VaultError> {
        match self {
            KeyWrapper::Local(mk) => Ok(seal(&mk.0, &dek_aad(tenant), dek.0.as_ref())),
        }
    }

    pub async fn unwrap(
        &self,
        wrapper_id: &str,
        tenant: Uuid,
        wrapped: &[u8],
    ) -> Result<DataKey, VaultError> {
        if wrapper_id != self.id() {
            return Err(VaultError::UnknownWrapper(wrapper_id.to_string()));
        }
        match self {
            KeyWrapper::Local(mk) => {
                let plain = open(&mk.0, &dek_aad(tenant), wrapped)?;
                let arr: [u8; 32] = plain
                    .as_slice()
                    .try_into()
                    .map_err(|_| VaultError::Malformed)?;
                Ok(DataKey(Zeroizing::new(arr)))
            }
        }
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
