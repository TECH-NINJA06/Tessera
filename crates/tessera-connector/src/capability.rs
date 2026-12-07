//! Capability descriptor (spec: "What Tessera builds on top of OpenDAL").
//!
//! Every connection carries a descriptor of what its provider can do. Each capability
//! has two halves: what OpenDAL *declares* for the service, and what the conformance
//! kit *verified* against the real provider. A capability that fails verification is
//! turned off (EC-S07: a provider that claims conditional writes but does not enforce
//! them loses the capability and commits fall back to read-back verification).

use serde::{Deserialize, Serialize};

use crate::config::Tier;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum Verified {
    Untested,
    Pass,
    Fail { reason: String },
    Skipped { reason: String },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Cap {
    pub declared: bool,
    pub verified: Verified,
}

impl Cap {
    pub fn declared(declared: bool) -> Self {
        Cap {
            declared,
            verified: Verified::Untested,
        }
    }

    /// Usable: declared and not disproven. An untested declared capability counts as
    /// usable so a fresh connection works before the kit runs; the kit runs on
    /// `POST /v1/connections` in production, so that window is short.
    pub fn effective(&self) -> bool {
        self.declared && !matches!(self.verified, Verified::Fail { .. })
    }

    pub fn is_verified(&self) -> bool {
        self.declared && self.verified == Verified::Pass
    }
}

/// How much a source's version token can be trusted to detect changes
/// (spec: "Source change detection"). Ordered weakest to strongest.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "snake_case")]
pub enum VersionTokenStrength {
    /// mtime + size only; a change needs a checksum probe before reprocessing.
    Weak,
    /// ETag / content hash: changes when content changes.
    Content,
    /// Provider version id or generation number.
    Strong,
}

/// Change feed the provider offers (spec: "Change feeds"); normalized later into one
/// event stream.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ChangeFeed {
    S3EventNotifications,
    GcsPubSub,
    AzureEventGrid,
    B2EventNotifications,
    DriveChangesWatch,
    GraphDeltaWebhooks,
    DropboxWebhooks,
    AgentInotify,
    None,
}

impl ChangeFeed {
    pub fn for_scheme(scheme: &str) -> ChangeFeed {
        match scheme {
            "s3" => ChangeFeed::S3EventNotifications,
            "gcs" => ChangeFeed::GcsPubSub,
            "azblob" => ChangeFeed::AzureEventGrid,
            "b2" => ChangeFeed::B2EventNotifications,
            "gdrive" => ChangeFeed::DriveChangesWatch,
            "onedrive" => ChangeFeed::GraphDeltaWebhooks,
            "dropbox" => ChangeFeed::DropboxWebhooks,
            "fs" | "sftp" => ChangeFeed::AgentInotify,
            _ => ChangeFeed::None,
        }
    }
}

/// Checksum algorithms. `provider_native` lists what the provider computes server
/// side; `exposed` is what actually reaches Tessera through OpenDAL's metadata.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ChecksumKind {
    Md5,
    Sha1,
    Sha256,
    Crc32,
    Crc32c,
    Crc64Nvme,
    QuickXor,
    DropboxContentHash,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ExposedChecksum {
    /// `Metadata::content_md5()` is populated.
    ContentMd5,
    /// The ETag of a single-part upload equals the hex MD5 of the content.
    EtagIsMd5,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChecksumSupport {
    pub provider_native: Vec<ChecksumKind>,
    /// Filled by the conformance kit.
    pub exposed: Vec<ExposedChecksum>,
    /// Whether multipart objects get a full-object checksum (vs composite "-N" ETags).
    pub full_object_for_multipart: Option<bool>,
}

impl ChecksumSupport {
    fn for_scheme(scheme: &str) -> Self {
        use ChecksumKind::*;
        let provider_native = match scheme {
            "s3" => vec![Md5, Crc32, Crc32c, Crc64Nvme, Sha1, Sha256],
            "gcs" => vec![Md5, Crc32c],
            "azblob" => vec![Md5, Crc64Nvme],
            "b2" => vec![Sha1],
            "gdrive" => vec![Md5, Sha1, Sha256],
            "onedrive" => vec![QuickXor, Sha1],
            "dropbox" => vec![DropboxContentHash],
            _ => vec![],
        };
        ChecksumSupport {
            provider_native,
            exposed: vec![],
            full_object_for_multipart: None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CapabilityDescriptor {
    pub scheme: String,
    pub tier: Tier,
    pub range_reads: Cap,
    pub suffix_range_reads: Cap,
    pub multipart: Cap,
    pub server_side_compose: Cap,
    pub native_append: Cap,
    /// Create-only write (If-None-Match: * / ifGenerationMatch=0). The commit
    /// protocol writes tessera.json with this when it is effective.
    pub conditional_write: Cap,
    pub versioned_reads: Cap,
    pub presign: Cap,
    /// Does a write return the object's size/ETag, or must the verifier stat after?
    /// (E8 gap: gdrive writes return no metadata.)
    pub write_returns_metadata: Cap,
    /// Is a just-written object immediately visible to stat/read?
    pub read_after_write: Cap,
    pub version_token: Option<VersionTokenStrength>,
    pub checksums: ChecksumSupport,
    pub change_feed: ChangeFeed,
    pub multipart_min_size: Option<usize>,
    pub multipart_max_size: Option<usize>,
}

impl CapabilityDescriptor {
    /// Build the declared half from OpenDAL's capability flags.
    pub fn declared(scheme: &str, tier: Tier, c: &opendal::Capability) -> Self {
        CapabilityDescriptor {
            scheme: scheme.to_string(),
            tier,
            range_reads: Cap::declared(c.read),
            suffix_range_reads: Cap::declared(c.read_with_suffix),
            multipart: Cap::declared(c.write_can_multi),
            server_side_compose: Cap::declared(c.compose),
            native_append: Cap::declared(c.write_can_append),
            conditional_write: Cap::declared(c.write_with_if_not_exists),
            versioned_reads: Cap::declared(c.read_with_version && c.stat_with_version),
            presign: Cap::declared(c.presign && c.presign_read),
            // OpenDAL's write API always returns Metadata; whether it is filled in is
            // exactly what the kit checks.
            write_returns_metadata: Cap::declared(c.write),
            read_after_write: Cap::declared(c.stat && c.read),
            version_token: None,
            checksums: ChecksumSupport::for_scheme(scheme),
            change_feed: ChangeFeed::for_scheme(scheme),
            multipart_min_size: c.write_multi_min_size,
            multipart_max_size: c.write_multi_max_size,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn failed_verification_disables_capability() {
        let mut cap = Cap::declared(true);
        assert!(cap.effective());
        cap.verified = Verified::Fail {
            reason: "two writers both succeeded".into(),
        };
        assert!(!cap.effective());
        assert!(!Cap::declared(false).effective());
    }

    #[test]
    fn version_strength_orders() {
        assert!(VersionTokenStrength::Strong > VersionTokenStrength::Content);
        assert!(VersionTokenStrength::Content > VersionTokenStrength::Weak);
    }
}
