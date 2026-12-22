//! Per-tenant feature flags: every Phase 4 track ships behind one (spec: "each ... ships
//! behind a per-tenant feature flag"). Operators turn them on; tenants can read them.

/// A Phase 4 feature.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Feature {
    VpcWorkers,
    AiIndex,
    SemanticClips,
    P2p,
    Hdr,
    PerTitle,
}

impl Feature {
    pub const ALL: &[Feature] = &[Feature::VpcWorkers, Feature::AiIndex, Feature::SemanticClips, Feature::P2p, Feature::Hdr, Feature::PerTitle];

    pub fn as_str(self) -> &'static str {
        match self {
            Feature::VpcWorkers => "vpc_workers",
            Feature::AiIndex => "ai_index",
            Feature::SemanticClips => "semantic_clips",
            Feature::P2p => "p2p",
            Feature::Hdr => "hdr",
            Feature::PerTitle => "per_title",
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
