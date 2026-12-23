//! Phase 5 DRM in the encode pipeline (design: `tessera_drm`): the asset's content key, opened from D0, and the cbcs
//! encryption of each track's init and media segments before they are written to the customer's bucket.

use std::sync::Arc;

use bytes::Bytes;
use tessera_core::vault;
use tessera_drm::{DrmSignal, Protection};
use tessera_packager::cenc::{ContentKey, TrackEncryptor};
use tessera_packager::segment::Segment;

use crate::steps::{Deps, Loaded, StepError, retry};

/// A DRM revision's key and signalling. The key lives in this process only.
pub struct RevisionDrm {
    key: ContentKey,
    pub protection: Protection,
    pssh: Vec<Vec<u8>>,
}

impl std::fmt::Debug for RevisionDrm {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "RevisionDrm({:?})", self.key)
    }
}

fn fatal(code: &str, detail: impl Into<String>) -> StepError {
    StepError::Fatal { code: code.into(), detail: detail.into() }
}

/// Whether a revision's ladder spec asks for DRM.
pub fn wanted(spec: &serde_json::Value) -> bool {
    spec.get("drm").is_some_and(|d| d.is_object())
}

/// The asset's content key, when the revision is a DRM one.
pub async fn load(deps: &Deps, l: &Loaded) -> Result<Option<Arc<RevisionDrm>>, StepError> {
    if !wanted(&l.rev.ladder_spec.0) {
        return Ok(None);
    }
    // Content keys are opened with the tenant's data key: only control-plane workers hold the master key.
    let (Some(keys), None) = (deps.creds.keys(), l.vpc) else {
        return Err(fatal("drm.worker_unsupported", "DRM assets are encoded by workers that hold the master key; remote and customer-VPC workers get no content keys yet"));
    };
    let t = l.rev.tenant_id;
    let mut tx = deps.db.tenant_tx(t).await.map_err(retry)?;
    let row = tessera_db::drm::get(&mut tx, t, l.asset.id).await.map_err(retry)?;
    let tenant = tessera_db::tenants::get(&mut tx, t).await.map_err(retry)?.ok_or_else(|| retry("tenant row missing"))?;
    tx.commit().await.map_err(retry)?;
    let row = row.ok_or_else(|| fatal("drm.key_missing", "the asset asks for DRM but has no content key"))?;
    let dek = keys.unwrap(&tenant.dek_wrapper, t, &tenant.wrapped_dek).await.map_err(retry)?;
    let plain = vault::open(&dek, &tessera_drm::key_aad(t, l.asset.id, row.kid), &row.sealed_key).map_err(|e| fatal("drm.key_unreadable", e.to_string()))?;
    let key: [u8; 16] = plain.as_slice().try_into().map_err(|_| fatal("drm.key_unreadable", "content key is not 16 bytes"))?;
    let iv: [u8; 16] = row.iv.as_slice().try_into().map_err(|_| fatal("drm.key_unreadable", "IV is not 16 bytes"))?;
    let signals: Vec<DrmSignal> = serde_json::from_value(row.signals.0).map_err(|e| fatal("drm.key_unreadable", e.to_string()))?;
    let kid = *row.kid.as_bytes();
    let protection = tessera_drm::protection(&kid, signals);
    let pssh = tessera_drm::pssh_boxes(&protection);
    Ok(Some(Arc::new(RevisionDrm { key: ContentKey { kid, key, iv }, protection, pssh })))
}

impl RevisionDrm {
    /// One track encrypted: its protected init segment and media segments.
    pub fn track(&self, clear_init: &[u8], segments: Vec<Segment>) -> Result<(Bytes, Vec<Segment>), StepError> {
        let unsupported = |e: tessera_packager::mp4::Mp4Error| fatal("drm.unsupported_media", e.to_string());
        let enc = TrackEncryptor::new(clear_init, &self.key).map_err(unsupported)?;
        let init = enc.init(&self.pssh).map_err(unsupported)?;
        let mut out = Vec::with_capacity(segments.len());
        for s in segments {
            let bytes = enc.segment(&s.bytes).map_err(|e| retry(format!("encrypting segment {}: {e}", s.number)))?;
            out.push(Segment { bytes, ..s });
        }
        Ok((Bytes::from(init), out))
    }
}
