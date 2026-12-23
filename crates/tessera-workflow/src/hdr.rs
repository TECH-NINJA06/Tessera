//! HDR ladder decisions at probe time (Phase 4, `Feature::Hdr`; design in `tessera_encode::hdr`).

use serde_json::Value;
use tessera_core::features::Feature;
use tessera_db::sqlx::{self, PgConnection};
use tessera_encode::probe::{MediaInfo, ProbeCommand};
use uuid::Uuid;

/// HDR10 metadata the stream header lacks, from the first frame (HEVC SEI, AV1 metadata OBUs).
pub async fn complete_metadata(cmd: &ProbeCommand, input: &str, info: &mut MediaInfo) {
    let Some(v) = info.video.as_ref().filter(|v| v.hdr.is_some()) else { return };
    let m = v.hdr_metadata.clone().unwrap_or_default();
    if m.mastering_display.is_some() && m.content_light.is_some() {
        return;
    }
    let side = tessera_encode::hdr::first_frame_side_data(cmd, input, &info.demuxer).await;
    tessera_encode::hdr::merge_frame_side_data(info, &side);
}

/// When the tenant has HDR on and the source is HDR, add the HDR rungs to the revision's spec. Returns the new spec.
pub async fn plan(conn: &mut PgConnection, tenant: Uuid, revision: Uuid, spec: &Value, info: &MediaInfo) -> Result<Option<Value>, sqlx::Error> {
    // DRM assets are H.264 only (cbcs subsamples for HEVC are not made yet).
    if info.video.as_ref().and_then(|v| v.hdr).is_none() || spec.get("hdr").is_some() || crate::drm::wanted(spec) {
        return Ok(None);
    }
    if !tessera_db::features::enabled(conn, tenant, Feature::Hdr).await? {
        return Ok(None);
    }
    let Some(new) = tessera_encode::hdr::with_hdr(spec, info) else { return Ok(None) };
    tessera_db::revisions::set_ladder_spec(conn, tenant, revision, &new).await?;
    Ok(Some(new))
}
