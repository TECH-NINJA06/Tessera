//! D3: Tessera's own storage for pinned Tier B renditions (spec: "D3 (minimal):
//! Tessera-managed bucket per region holding pinned renditions for Tier B assets;
//! shield reads Tier B from D3 only").
//!
//! A drive is an ingest source and an archive, never a delivery origin. Every object
//! a Tier B revision writes goes to the drive (the customer's archive copy) and to D3
//! at `d3/<tenant>/<asset>/<revision>/<same path>`; the edge and the shield read Tier B
//! media only from D3, so playback survives the drive being revoked, offline or
//! emptied.
//!
//! Configuration (`TESSERA_D3`):
//! - `fs:<absolute dir>`: development;
//! - `s3:<bucket>` with `TESSERA_D3_REGION`, optional `TESSERA_D3_ENDPOINT`, and
//!   `TESSERA_D3_ACCESS_KEY_ID` / `TESSERA_D3_SECRET_ACCESS_KEY`.

use std::sync::Arc;

use uuid::Uuid;

use crate::{Connection, ConnectionConfig, Tier};

/// Top-level prefix of every D3 key.
pub const PREFIX: &str = "d3";

#[derive(Clone)]
pub struct D3 {
    pub conn: Arc<Connection>,
}

impl std::fmt::Debug for D3 {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("D3").field("scheme", &self.conn.scheme()).finish()
    }
}

impl D3 {
    pub fn new(conn: Connection) -> Self {
        D3 { conn: Arc::new(conn) }
    }

    /// A D3 in a local directory (development and tests).
    pub fn fs(dir: &std::path::Path) -> Result<Self, crate::ConnectorError> {
        let options = [
            ("root".to_string(), dir.to_string_lossy().into_owned()),
            ("atomic_write_dir".to_string(), dir.join(".tessera-tmp").to_string_lossy().into_owned()),
        ];
        Connection::open(
            "d3",
            ConnectionConfig {
                scheme: "fs".into(),
                tier: Some(Tier::A),
                options: options.into_iter().collect(),
                quota: None,
                outside_probe: None,
            },
        )
        .map(D3::new)
    }

    /// From `TESSERA_D3` (see the module docs); `Ok(None)` when unset.
    pub fn from_env() -> anyhow::Result<Option<Self>> {
        let var = |k: &str| std::env::var(k).ok().filter(|v| !v.is_empty());
        let Some(spec) = var("TESSERA_D3") else { return Ok(None) };
        if let Some(dir) = spec.strip_prefix("fs:") {
            std::fs::create_dir_all(dir)?;
            return Ok(Some(D3::fs(std::path::Path::new(dir))?));
        }
        let Some(bucket) = spec.strip_prefix("s3:") else {
            anyhow::bail!("TESSERA_D3 must be fs:<dir> or s3:<bucket>");
        };
        let mut options = vec![
            ("root".to_string(), "/".to_string()),
            ("bucket".to_string(), bucket.to_string()),
            ("region".to_string(), var("TESSERA_D3_REGION").unwrap_or_else(|| "us-east-1".into())),
            ("disable_config_load".to_string(), "true".to_string()),
            ("disable_ec2_metadata".to_string(), "true".to_string()),
        ];
        for (env, key) in [
            ("TESSERA_D3_ENDPOINT", "endpoint"),
            ("TESSERA_D3_ACCESS_KEY_ID", "access_key_id"),
            ("TESSERA_D3_SECRET_ACCESS_KEY", "secret_access_key"),
        ] {
            if let Some(v) = var(env) {
                options.push((key.to_string(), v));
            }
        }
        let conn = Connection::open(
            "d3",
            ConnectionConfig {
                scheme: "s3".into(),
                tier: Some(Tier::A),
                options: options.into_iter().collect(),
                quota: None,
                outside_probe: None,
            },
        )?;
        Ok(Some(D3::new(conn)))
    }

    /// `d3/<tenant>`: the "root" a Tier B revision's paths hang off in D3.
    pub fn tenant_root(tenant: Uuid) -> String {
        format!("{PREFIX}/{tenant}")
    }

    /// `d3/<tenant>/<asset>/<revision>`.
    pub fn revision_prefix(tenant: Uuid, asset: Uuid, revision: Uuid) -> String {
        format!("{}/{asset}/{revision}", Self::tenant_root(tenant))
    }

    pub fn asset_prefix(tenant: Uuid, asset: Uuid) -> String {
        format!("{}/{asset}", Self::tenant_root(tenant))
    }

    /// Delete everything under a prefix (an asset or a revision).
    pub async fn delete_prefix(&self, prefix: &str) -> Result<(), crate::ConnectorError> {
        self.conn
            .operator()
            .delete_with(&format!("{}/", prefix.trim_end_matches('/')))
            .recursive(true)
            .await
            .map_err(crate::ConnectorError::Storage)
    }
}
