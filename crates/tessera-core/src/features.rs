//! Per-tenant feature flags: every Phase 4 and 5 track ships behind one (spec: "each ... ships
//! behind a per-tenant feature flag"). Operators turn them on; tenants can read them.

/// A Phase 4 or 5 feature.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Feature {
    VpcWorkers,
    AiIndex,
    SemanticClips,
    P2p,
    Hdr,
    PerTitle,
    /// Phase 5: CENC cbcs packaging and license endpoints.
    Drm,
    /// Phase 5: live streaming.
    Live,
}

impl Feature {
    pub const ALL: &[Feature] = &[Feature::VpcWorkers, Feature::AiIndex, Feature::SemanticClips, Feature::P2p, Feature::Hdr, Feature::PerTitle, Feature::Drm, Feature::Live];

    pub fn as_str(self) -> &'static str {
        match self {
            Feature::VpcWorkers => "vpc_workers",
            Feature::AiIndex => "ai_index",
            Feature::SemanticClips => "semantic_clips",
            Feature::P2p => "p2p",
            Feature::Hdr => "hdr",
            Feature::PerTitle => "per_title",
            Feature::Drm => "drm",
            Feature::Live => "live",
        }
    }

    pub fn parse(s: &str) -> Option<Feature> {
        Feature::ALL.iter().copied().find(|f| f.as_str() == s)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_round_trip() {
        for f in Feature::ALL {
            assert_eq!(Feature::parse(f.as_str()), Some(*f));
        }
        assert_eq!(Feature::parse("nope"), None);
    }
}
