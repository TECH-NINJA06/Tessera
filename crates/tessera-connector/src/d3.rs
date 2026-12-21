//! D3, the delivery store: where the renditions of Tier B (Google Drive) and Tier C
//! (local agent) sources are streamed from.
//!
//! A drive or a NAS is an ingest source and an archive, never a delivery origin. The
//! spec makes D3 a Tessera-managed bucket; Tessera hosts nobody's media, so D3 is **the
//! customer's own bucket**: a Tier A connection of the same tenant, named by the
//! source connection's `streaming_connection_id`. Objects have the layout of any Tier A
//! asset there, `<root>/<asset>/<revision>/<path>`, so the edge, the shield and a CDN
//! read them like one; playback survives the drive being revoked or the agent being off.

use std::sync::Arc;

use uuid::Uuid;

use crate::Connection;

#[derive(Clone)]
pub struct D3 {
    pub conn: Arc<Connection>,
    /// Tessera root prefix of the bucket's connection.
    pub root: String,
}

impl std::fmt::Debug for D3 {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("D3").field("scheme", &self.conn.scheme()).field("root", &self.root).finish()
    }
}

impl D3 {
    pub fn new(conn: Arc<Connection>, root: impl Into<String>) -> Self {
        D3 { conn, root: root.into() }
    }

    pub fn revision_prefix(&self, asset: Uuid, revision: Uuid) -> String {
        format!("{}/{revision}", self.asset_prefix(asset))
    }

    pub fn asset_prefix(&self, asset: Uuid) -> String {
        format!("{}/{asset}", self.root)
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
