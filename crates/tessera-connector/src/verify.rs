//! Commit verifier (spec: "Commit protocol", step 2).
//!
//! When Tessera writes an object it already holds the bytes, so it records size,
//! SHA-256, MD5 and the hashes of a few sampled ranges. Verification then uses the
//! cheapest method that is still sound for this provider and object:
//!
//! 1. **Provider MD5**: when the provider exposes an MD5 for the stored object
//!    (Content-MD5, or a single-part ETag that is the hex MD5), compare it.
//! 2. **Full read-back**: small objects (manifests, tessera.json) are read back in
//!    full and SHA-256 compared.
//! 3. **Stat + sampled read**: large objects get a size check plus reads of the
//!    recorded sample ranges.
//!
//! A stat is always done first: it also covers the E8 gap where a provider's write
//! call returns no metadata (gdrive).

use base64::Engine;
use bytes::Bytes;
use md5::Md5;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::connection::{Connection, ConnectorError};

/// Objects at or below this size are verified by reading them back in full.
pub const FULL_READBACK_MAX: u64 = 4 * 1024 * 1024;
/// Size of each sampled range for large objects.
pub const SAMPLE_LEN: u64 = 64 * 1024;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Sample {
    pub offset: u64,
    pub len: u64,
    pub sha256: String,
}

/// Everything the verifier needs to know about an object Tessera wrote.
/// The `path`, `size` and `sha256` fields also go into tessera.json / index.json.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ObjectRecord {
    pub path: String,
    pub size: u64,
    pub sha256: String,
    pub md5: String,
    pub samples: Vec<Sample>,
}

pub fn sha256_hex(data: &[u8]) -> String {
    hex::encode(Sha256::digest(data))
}

impl ObjectRecord {
    pub fn from_bytes(path: impl Into<String>, data: &[u8]) -> Self {
        let size = data.len() as u64;
        let samples = sample_offsets(size, data)
            .into_iter()
            .map(|(offset, len)| Sample {
                offset,
                len,
                sha256: sha256_hex(&data[offset as usize..(offset + len) as usize]),
            })
            .collect();
        ObjectRecord {
            path: path.into(),
            size,
            sha256: sha256_hex(data),
            md5: hex::encode(Md5::digest(data)),
            samples,
        }
    }
}

/// Head, tail and one content-derived middle range. The middle offset is derived
/// from the content hash so it is deterministic but not predictable from size alone.
fn sample_offsets(size: u64, data: &[u8]) -> Vec<(u64, u64)> {
    if size <= FULL_READBACK_MAX {
        return vec![];
    }
    let head = (0, SAMPLE_LEN);
    let tail = (size - SAMPLE_LEN, SAMPLE_LEN);
    let seed = Sha256::digest(&data[..SAMPLE_LEN as usize]);
    let r = u64::from_le_bytes(seed[..8].try_into().unwrap());
    let span = size - 3 * SAMPLE_LEN;
    let mid = (SAMPLE_LEN + r % span, SAMPLE_LEN);
    vec![head, mid, tail]
}

#[derive(Debug, Clone, Copy, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum VerifyMethod {
    ProviderMd5,
    FullReadBack,
    StatAndSample,
}

#[derive(Debug, Clone, Serialize)]
pub struct Verification {
    pub path: String,
    pub method: VerifyMethod,
    pub ok: bool,
    pub detail: String,
}

/// Extract an MD5 (hex) for the stored object from provider metadata, if exposed.
pub fn provider_md5(meta: &opendal::Metadata) -> Option<String> {
    if let Some(b64) = meta.content_md5() {
        if let Ok(raw) = base64::engine::general_purpose::STANDARD.decode(b64)
            && raw.len() == 16
        {
            return Some(hex::encode(raw));
        }
        // Some services return hex already.
        if b64.len() == 32 && b64.chars().all(|c| c.is_ascii_hexdigit()) {
            return Some(b64.to_ascii_lowercase());
        }
    }
    None
}

/// An ETag that looks like a plain hex MD5 (single-part S3/GCS/R2 uploads without
/// SSE-KMS). Multipart ETags end in "-N" and are rejected.
pub fn etag_md5(meta: &opendal::Metadata) -> Option<String> {
    let etag = meta
        .etag()?
        .trim_matches('"')
        .trim_start_matches("W/")
        .trim_matches('"');
    (etag.len() == 32 && etag.chars().all(|c| c.is_ascii_hexdigit()))
        .then(|| etag.to_ascii_lowercase())
}

/// Verify that `rec` is what the provider now holds at `rec.path`.
/// `trust_etag_md5` should be true only when the conformance kit verified that this
/// provider's single-part ETag is the content MD5.
pub async fn verify_object(
    conn: &Connection,
    rec: &ObjectRecord,
    trust_etag_md5: bool,
) -> Result<Verification, ConnectorError> {
    let meta = conn.stat(&rec.path).await?;
    let mk = |method, ok, detail: String| Verification {
        path: rec.path.clone(),
        method,
        ok,
        detail,
    };

    if meta.content_length() != rec.size {
        return Ok(mk(
            VerifyMethod::StatAndSample,
            false,
            format!(
                "size mismatch: stored {} expected {}",
                meta.content_length(),
                rec.size
            ),
        ));
    }

    let md5 = provider_md5(&meta).or_else(|| {
        if trust_etag_md5 {
            etag_md5(&meta)
        } else {
            None
        }
    });
    if let Some(md5) = md5 {
        let ok = md5 == rec.md5;
        return Ok(mk(
            VerifyMethod::ProviderMd5,
            ok,
            format!("provider md5 {md5}, expected {}", rec.md5),
        ));
    }

    if rec.size <= FULL_READBACK_MAX {
        let data = conn.read_all(&rec.path).await?;
        let got = sha256_hex(&data);
        return Ok(mk(
            VerifyMethod::FullReadBack,
            got == rec.sha256,
            format!("sha256 {got}"),
        ));
    }

    for s in &rec.samples {
        let data = conn.read_range(&rec.path, s.offset, s.len).await?;
        let got = sha256_hex(&data);
        if got != s.sha256 {
            return Ok(mk(
                VerifyMethod::StatAndSample,
                false,
                format!("sample at {} (+{}) mismatch", s.offset, s.len),
            ));
        }
    }
    Ok(mk(
        VerifyMethod::StatAndSample,
        true,
        format!("size ok, {} samples ok", rec.samples.len()),
    ))
}

/// Write `data` and return its record. Convenience for writers that produce whole
/// objects in memory (segments, manifests, thumbnails).
pub async fn write_recorded(
    conn: &Connection,
    path: &str,
    data: Bytes,
) -> Result<ObjectRecord, ConnectorError> {
    let rec = ObjectRecord::from_bytes(path, &data);
    conn.write(path, data).await?;
    Ok(rec)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn big(n: usize) -> Vec<u8> {
        (0..n).map(|i| (i * 31 % 251) as u8).collect()
    }

    #[tokio::test]
    async fn small_object_full_readback() {
        let c = Connection::memory("t");
        let rec = write_recorded(&c, "x/small", Bytes::from_static(b"hello"))
            .await
            .unwrap();
        let v = verify_object(&c, &rec, false).await.unwrap();
        assert!(v.ok, "{v:?}");
        assert_eq!(v.method, VerifyMethod::FullReadBack);
    }

    #[tokio::test]
    async fn large_object_sampled_and_detects_tamper() {
        let c = Connection::memory("t");
        let data = big(6 * 1024 * 1024);
        let rec = write_recorded(&c, "x/big", Bytes::from(data.clone()))
            .await
            .unwrap();
        assert_eq!(rec.samples.len(), 3);
        let v = verify_object(&c, &rec, false).await.unwrap();
        assert!(v.ok && v.method == VerifyMethod::StatAndSample, "{v:?}");

        // Tamper inside the tail sample: same size, different content.
        let mut bad = data;
        let n = bad.len();
        bad[n - 10] ^= 0xff;
        c.write("x/big", Bytes::from(bad)).await.unwrap();
        let v = verify_object(&c, &rec, false).await.unwrap();
        assert!(!v.ok, "tamper must be detected: {v:?}");
    }

    #[tokio::test]
    async fn size_mismatch_fails() {
        let c = Connection::memory("t");
        let rec = ObjectRecord::from_bytes("x/y", b"abcdef");
        c.write("x/y", Bytes::from_static(b"abc")).await.unwrap();
        let v = verify_object(&c, &rec, false).await.unwrap();
        assert!(!v.ok);
    }

    #[test]
    fn etag_md5_parsing() {
        let with_etag = |etag: &str| {
            let mut b = opendal::MetadataBuilder::file(5);
            b.etag(etag);
            b.build()
        };
        let m = with_etag("\"5d41402abc4b2a76b9719d911017c592\"");
        assert_eq!(
            etag_md5(&m).as_deref(),
            Some("5d41402abc4b2a76b9719d911017c592")
        );
        let m = with_etag("\"5d41402abc4b2a76b9719d911017c592-3\"");
        assert_eq!(etag_md5(&m), None);
    }
}
