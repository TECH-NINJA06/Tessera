//! Regions (spec: "Workers and shields: per region, placed next to the major
//! object-store regions (us-east, eu-west, ap-south first) to keep origin reads
//! in-region"; Compliance: "Region pinning: a tenant can restrict workers, shields
//! and D3 to chosen regions; jobs never leave them"; Phase 3 week 30).
//!
//! A Tessera region (`ap-south`) serves one or more cloud/bucket regions
//! (`ap-south-1`). Every node (API, worker, shield, D3 store) knows the region it
//! runs in. A connection's home region follows its bucket's region; its jobs run
//! there, and a pinned tenant's jobs and cache only ever run in its allowed regions.
//!
//! Configuration: `TESSERA_REGIONS=ap-south=ap-south-1,ap-southeast-1;us-east=us-east-1`
//! and `TESSERA_REGION=<this node's region>`. Both unset: a single unnamed region and
//! no pinning to enforce (development, Phases 0-2).

use serde::Serialize;

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Region {
    pub id: String,
    /// Cloud/bucket regions this region serves (`ap-south-1`).
    pub serves: Vec<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Regions {
    pub list: Vec<Region>,
    /// This node's region (`TESSERA_REGION`); the fallback home of connections
    /// whose bucket region no configured region serves.
    pub local: Option<String>,
}

/// Whether `id` is a well-formed region id: lowercase letters, digits and `-`.
pub fn valid_id(id: &str) -> bool {
    !id.is_empty() && id.len() <= 32 && id.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

/// Whether a tenant with `allowed` regions (empty: not pinned) may use `region`.
pub fn allows(allowed: &[String], region: &str) -> bool {
    allowed.is_empty() || allowed.iter().any(|a| a == region)
}

impl Regions {
    /// `id=serves,serves;id2=...` plus this node's region.
    pub fn parse(spec: &str, local: Option<&str>) -> Result<Self, String> {
        let mut list = Vec::new();
        for part in spec.split(';').map(str::trim).filter(|p| !p.is_empty()) {
            let (id, serves) = part.split_once('=').unwrap_or((part, ""));
            let id = id.trim();
            if !valid_id(id) {
                return Err(format!("invalid region id {id:?}"));
            }
            if list.iter().any(|r: &Region| r.id == id) {
                return Err(format!("region {id:?} listed twice"));
            }
            let serves = serves.split(',').map(str::trim).filter(|s| !s.is_empty()).map(str::to_string).collect();
            list.push(Region { id: id.to_string(), serves });
        }
        let local = local.map(str::trim).filter(|l| !l.is_empty()).map(str::to_string);
        if let Some(l) = &local {
            if !valid_id(l) {
                return Err(format!("invalid region id {l:?}"));
            }
            if !list.is_empty() && !list.iter().any(|r| &r.id == l) {
                return Err(format!("this node's region {l:?} is not in the configured regions"));
            }
            if list.is_empty() {
                list.push(Region { id: l.clone(), serves: vec![] });
            }
        }
        Ok(Regions { list, local })
    }

    /// From `TESSERA_REGIONS` and `TESSERA_REGION`.
    pub fn from_env() -> Result<Self, String> {
        let var = |k: &str| std::env::var(k).ok().filter(|v| !v.trim().is_empty());
        Self::parse(&var("TESSERA_REGIONS").unwrap_or_default(), var("TESSERA_REGION").as_deref())
    }

    /// No regions configured: placement and pinning are off.
    pub fn is_empty(&self) -> bool {
        self.list.is_empty()
    }

    pub fn contains(&self, id: &str) -> bool {
        self.list.iter().any(|r| r.id == id)
    }

    /// The region a bucket in `bucket_region` belongs to: the region serving it (or
    /// named like it), else this node's region, else the first configured one.
    /// `None` when no regions are configured.
    pub fn home_for(&self, bucket_region: Option<&str>) -> Option<String> {
        let b = bucket_region.map(str::trim).filter(|b| !b.is_empty());
        b.and_then(|b| self.list.iter().find(|r| r.id == b || r.serves.iter().any(|s| s == b)))
            .map(|r| r.id.clone())
            .or_else(|| self.local.clone())
            .or_else(|| self.list.first().map(|r| r.id.clone()))
    }
}

impl Regions {
    /// A connection's home region: the one stored when it was created, else (created
    /// before regions were configured) from its bucket region. `None` when no
    /// regions are configured.
    pub fn resolve(&self, stored: Option<&str>, bucket_region: Option<&str>) -> Option<String> {
        if self.is_empty() {
            return None;
        }
        stored.map(str::to_string).or_else(|| self.home_for(bucket_region))
    }
}

/// `<queue>-<region>`: the task queue a region's workers poll (unchanged without a region).
pub fn scoped_queue(queue: &str, region: Option<&str>) -> String {
    match region {
        Some(r) => format!("{queue}-{r}"),
        None => queue.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_and_home() {
        let r = Regions::parse("ap-south=ap-south-1, ap-southeast-1; us-east=us-east-1", Some("us-east")).unwrap();
        assert_eq!(r.list.len(), 2);
        assert_eq!(r.home_for(Some("ap-southeast-1")).as_deref(), Some("ap-south"));
        assert_eq!(r.home_for(Some("ap-south")).as_deref(), Some("ap-south"));
        assert_eq!(r.home_for(Some("eu-west-1")).as_deref(), Some("us-east"));
        assert_eq!(r.home_for(None).as_deref(), Some("us-east"));
        assert!(Regions::parse("a=x;a=y", None).is_err());
        assert!(Regions::parse("Bad=x", None).is_err());
        assert!(Regions::parse("a=x", Some("b")).is_err());
        assert_eq!(Regions::parse("", None).unwrap().home_for(Some("x")), None);
        assert_eq!(Regions::parse("", Some("solo")).unwrap().home_for(Some("x")).as_deref(), Some("solo"));
        assert!(allows(&[], "a") && allows(&["a".into()], "a") && !allows(&["a".into()], "b"));
        assert_eq!(scoped_queue("q", Some("a")), "q-a");
        assert_eq!(r.resolve(None, Some("ap-south-1")).as_deref(), Some("ap-south"));
        assert_eq!(r.resolve(Some("us-east"), Some("ap-south-1")).as_deref(), Some("us-east"));
        assert_eq!(Regions::default().resolve(Some("us-east"), None), None);
    }
}
