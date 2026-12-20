//! States and enums stored in D0 (spec: "Entities (D0)", "Revision states").
//!
//! Each enum is stored as text in Postgres; `as_str` / `FromStr` are the mapping and
//! the migrations' CHECK constraints list the same strings.

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("unknown {kind} {value:?}")]
pub struct UnknownVariant {
    pub kind: &'static str,
    pub value: String,
}

macro_rules! str_enum {
    ($(#[$m:meta])* $name:ident, $kind:literal { $($(#[$vm:meta])* $v:ident = $s:literal),+ $(,)? }) => {
        $(#[$m])*
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
        pub enum $name {
            $($(#[$vm])* #[serde(rename = $s)] $v),+
        }

        impl $name {
            pub const ALL: &'static [$name] = &[$($name::$v),+];

            pub fn as_str(self) -> &'static str {
                match self { $($name::$v => $s),+ }
            }
        }

        impl std::str::FromStr for $name {
            type Err = UnknownVariant;
            fn from_str(s: &str) -> Result<Self, Self::Err> {
                match s {
                    $($s => Ok($name::$v),)+
                    _ => Err(UnknownVariant { kind: $kind, value: s.to_string() }),
                }
            }
        }

        impl std::fmt::Display for $name {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str(self.as_str())
            }
        }
    };
}

str_enum!(
    /// Storage tier (spec: "Storage tiers").
    Tier, "tier" {
        /// Object stores: in-place reads, one object per CMAF segment.
        A = "A",
        /// Cloud drives: read-once ingest, 60 s fMP4 chunks.
        B = "B",
        /// Local disks and NAS through the agent.
        C = "C",
    }
);

str_enum!(
    /// Storage provider of a connection. Several providers share OpenDAL's `s3`
    /// service; they differ in endpoint and defaults.
    Provider, "provider" {
        S3 = "s3",
        R2 = "r2",
        Gcs = "gcs",
        /// Backblaze B2 through its S3-compatible API (spec amendment proposal: the
        /// native service exposes no change token for large objects).
        B2 = "b2",
        /// Any other S3-compatible store (MinIO, RustFS, Ceph, Wasabi...).
        S3Compatible = "s3_compatible",
        /// Local directory on the API host. Development only.
        Fs = "fs",
        /// Google Drive (Tier B): sources picked by file id and read once; the
        /// connection's folder receives an archive copy of the renditions.
        Gdrive = "gdrive",
        /// Customer hardware (NAS, disk) through the local agent (Tier C): sources are
        /// read once over the agent's outbound tunnel; renditions are pinned in D3
        /// (spec: "Local agent (Tier C)").
        Agent = "agent",
    }
);

impl Provider {
    /// The OpenDAL service behind this provider.
    pub fn scheme(self) -> &'static str {
        match self {
            Provider::S3 | Provider::R2 | Provider::B2 | Provider::S3Compatible => "s3",
            Provider::Gcs => "gcs",
            Provider::Fs => "fs",
            Provider::Gdrive => "gdrive",
            Provider::Agent => "agent",
        }
    }

    pub fn tier(self) -> Tier {
        match self {
            Provider::Fs | Provider::Agent => Tier::C,
            Provider::Gdrive => Tier::B,
            _ => Tier::A,
        }
    }
}

/// Is a connection's source read once and its renditions delivered from D3 only?
/// Tier B drives, and Tier C through the agent (spec: "Storage tiers": Tier C is read
/// "Once, streamed by the agent"; until write-back (Phase 3 week 28) D3 holds the
/// only copy). The `fs` development provider is Tier C on paper but stands in for an
/// object store, so it is not.
pub fn read_once(provider: &str, tier: &str) -> bool {
    tier == Tier::B.as_str() || provider == Provider::Agent.as_str()
}

str_enum!(
    ConnectionState, "connection state" {
        /// Created; the conformance check has not finished.
        Verifying = "verifying",
        /// Passed every required conformance check.
        Active = "active",
        /// A required check failed; see `last_error`.
        Failed = "failed",
        Deleted = "deleted",
    }
);

str_enum!(
    /// Asset storage policy (spec: "Storage policies").
    StoragePolicy, "storage policy" {
        /// Every rung at ingest.
        Eager = "eager",
        /// The 360p and 720p anchors at ingest; other rungs on demand.
        Lazy = "lazy",
        /// 360p at ingest; anchors and rungs on first play.
        Archive = "archive",
    }
);

impl StoragePolicy {
    /// Spec default: lazy on object stores (Tier A), eager where the source is read
    /// once (Tiers B and C).
    pub fn default_for(tier: Tier) -> StoragePolicy {
        match tier {
            Tier::A => StoragePolicy::Lazy,
            Tier::B | Tier::C => StoragePolicy::Eager,
        }
    }

    /// The rungs written at ingest; `None` means every requested rung.
    pub fn ingest_rungs(self) -> Option<&'static [&'static str]> {
        match self {
            StoragePolicy::Eager => None,
            StoragePolicy::Lazy => Some(&["360p", "720p"]),
            StoragePolicy::Archive => Some(&["360p"]),
        }
    }

    /// Whether `rung` is written at ingest under this policy.
    pub fn ingests(self, rung: &str) -> bool {
        self.ingest_rungs().is_none_or(|r| r.contains(&rung))
    }

    /// Sessions within 24 h that make every pending rung worth building (spec:
    /// "first session that requests a rung above 720p, or 3 sessions in 24 h";
    /// archive: "on first play"). `None` for eager: nothing is ever pending.
    pub fn session_threshold(self) -> Option<i64> {
        match self {
            StoragePolicy::Eager => None,
            StoragePolicy::Lazy => Some(3),
            StoragePolicy::Archive => Some(1),
        }
    }
}

str_enum!(
    /// Revision lifecycle: pending -> probing -> fast_start_ready -> encoding ->
    /// committed, with failed and superseded as exits.
    RevisionState, "revision state" {
        Pending = "pending",
        Probing = "probing",
        FastStartReady = "fast_start_ready",
        Encoding = "encoding",
        Committed = "committed",
        Failed = "failed",
        Superseded = "superseded",
    }
);

impl RevisionState {
    /// No further transitions except `committed -> superseded`.
    pub fn is_terminal(self) -> bool {
        matches!(self, RevisionState::Failed | RevisionState::Superseded)
    }

    /// Whether a player can be served from this revision.
    pub fn is_playable(self) -> bool {
        matches!(
            self,
            RevisionState::FastStartReady | RevisionState::Encoding | RevisionState::Committed
        )
    }

    /// The transitions the job graph may make.
    pub fn can_transition(self, to: RevisionState) -> bool {
        use RevisionState::*;
        match (self, to) {
            (Pending, Probing)
            | (Probing, FastStartReady)
            // Fast start is skipped for short sources: the full ladder is as quick.
            | (Probing, Encoding)
            | (FastStartReady, Encoding)
            | (Encoding, Committed) => true,
            // A newer revision committed: this one stops serving.
            (Probing | FastStartReady | Encoding | Committed, Superseded) => true,
            (Pending | Probing | FastStartReady | Encoding, Failed) => true,
            _ => false,
        }
    }
}

str_enum!(
    JobState, "job state" {
        Queued = "queued",
        Running = "running",
        Succeeded = "succeeded",
        Failed = "failed",
        Cancelled = "cancelled",
    }
);

str_enum!(
    /// Steps of the job graph: probe -> fast-start -> chunk encodes -> package -> commit.
    JobKind, "job kind" {
        /// Tier B: the source's one full read, into worker scratch (D1).
        Ingest = "ingest",
        Probe = "probe",
        FastStart = "fast_start",
        EncodeChunk = "encode_chunk",
        Package = "package",
        Commit = "commit",
        /// Add rungs to a committed revision (lazy and archive policies).
        Materialize = "materialize",
        /// Remove idle on-demand rungs from a committed revision.
        Demote = "demote",
    }
);

str_enum!(
    PlaybackPolicy, "playback policy" {
        Public = "public",
        Signed = "signed",
    }
);

#[cfg(test)]
mod tests {
    use super::*;
    use std::str::FromStr;

    #[test]
    fn strings_round_trip() {
        for s in RevisionState::ALL {
            assert_eq!(RevisionState::from_str(s.as_str()).unwrap(), *s);
            assert_eq!(serde_json::to_string(s).unwrap(), format!("\"{s}\""));
        }
        for p in Provider::ALL {
            assert_eq!(Provider::from_str(p.as_str()).unwrap(), *p);
        }
        assert!(Provider::from_str("dropbox").is_err());
    }

    #[test]
    fn policies() {
        assert_eq!(StoragePolicy::default_for(Tier::A), StoragePolicy::Lazy);
        assert_eq!(StoragePolicy::default_for(Tier::C), StoragePolicy::Eager);
        assert!(StoragePolicy::Eager.ingests("1080p"));
        assert!(StoragePolicy::Lazy.ingests("720p") && !StoragePolicy::Lazy.ingests("1080p"));
        assert!(StoragePolicy::Archive.ingests("360p") && !StoragePolicy::Archive.ingests("720p"));
        assert_eq!(StoragePolicy::Archive.session_threshold(), Some(1));
    }

    #[test]
    fn happy_path_is_allowed() {
        use RevisionState::*;
        let path = [Pending, Probing, FastStartReady, Encoding, Committed, Superseded];
        for w in path.windows(2) {
            assert!(w[0].can_transition(w[1]), "{} -> {}", w[0], w[1]);
        }
    }

    #[test]
    fn exits_are_final() {
        for from in [RevisionState::Failed, RevisionState::Superseded] {
            for to in RevisionState::ALL {
                assert!(!from.can_transition(*to), "{from} -> {to}");
            }
        }
        // A committed revision never goes back to work or fails.
        for to in [
            RevisionState::Pending,
            RevisionState::Probing,
            RevisionState::Encoding,
            RevisionState::Failed,
        ] {
            assert!(!RevisionState::Committed.can_transition(to));
        }
    }
}
