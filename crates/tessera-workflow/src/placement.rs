//! Job placement (Phase 3 week 30: "Second region; region pinning"; spec:
//! "Workers and shields: per region, placed next to the major object-store regions
//! to keep origin reads in-region"; Compliance: "jobs never leave them").
//!
//! A job runs in its connection's home region (the region serving the bucket). A
//! pinned tenant (non-empty `regions_allowed`) whose home region is not allowed is
//! refused before anything starts. On Temporal the job's workflow, activities, chunk
//! fan-out and Tier B per-worker queues are all `<queue>-<region>...`, polled only
//! by that region's workers, with no cross-region fallback; workers also refuse
//! tasks of tenants not allowed in their region ([`crate::steps::in_region`]).

use tessera_core::region::Regions;
use tessera_db::Db;
use uuid::Uuid;

/// Where a job may run.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Placement {
    /// The connection's home region (`None`: no regions configured).
    pub region: Option<String>,
    /// The tenant's allowed regions (empty: not pinned).
    pub allowed: Vec<String>,
    /// The region of the node placing the job (its `job.start` span carries it).
    pub placed_from: Option<String>,
}

#[derive(Debug, thiserror::Error)]
pub enum PlaceError {
    /// Stable code `region.not_allowed`.
    #[error("the connection's home region {region} is not one of the tenant's allowed regions ({})", allowed.join(", "))]
    NotAllowed { region: String, allowed: Vec<String> },
    /// The in-process runner is not in the job's region. Stable code `region.no_worker`.
    #[error("jobs in region {region} need a worker there; this node runs jobs in {here}")]
    NoWorker { region: String, here: String },
    #[error("database: {0}")]
    Db(#[from] tessera_db::sqlx::Error),
}

impl Placement {
    pub fn pinned(&self) -> bool {
        !self.allowed.is_empty()
    }

    /// Whether a node in `region` may run the job.
    pub fn allows(&self, region: Option<&str>) -> bool {
        tessera_core::region::allows(&self.allowed, region.unwrap_or(""))
    }

    /// Refuse a pinned tenant's job whose home region is not allowed (or unknown).
    pub fn check(self) -> Result<Self, PlaceError> {
        if self.pinned() && !self.allows(self.region.as_deref()) {
            return Err(PlaceError::NotAllowed { region: self.region.unwrap_or_else(|| "none".into()), allowed: self.allowed });
        }
        Ok(self)
    }
}

/// Place a job on `asset`: its connection's home region and the tenant's pin.
pub async fn place(db: &Db, regions: &Regions, tenant: Uuid, asset: Uuid) -> Result<Placement, PlaceError> {
    let mut tx = db.tenant_read_tx(tenant).await?;
    let row: Option<(Option<String>, Option<String>, Vec<String>)> = tessera_db::sqlx::query_as(
        "SELECT c.region, c.options->>'region', t.regions_allowed
         FROM assets a
         JOIN connections c ON c.id = a.connection_id AND c.tenant_id = a.tenant_id
         JOIN tenants t ON t.id = a.tenant_id
         WHERE a.tenant_id = $1 AND a.id = $2",
    )
    .bind(tenant)
    .bind(asset)
    .fetch_optional(&mut *tx)
    .await?;
    tx.commit().await?;
    let (stored, bucket, allowed) = row.unwrap_or_default();
    let region = regions.resolve(stored.as_deref(), bucket.as_deref());
    Placement { region, allowed, placed_from: regions.local.clone() }.check()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn check() {
        let p = |r: Option<&str>, a: &[&str]| Placement { region: r.map(Into::into), allowed: a.iter().map(|s| s.to_string()).collect(), ..Default::default() };
        assert!(p(Some("a"), &[]).check().is_ok());
        assert!(p(None, &[]).check().is_ok());
        assert!(p(Some("a"), &["a"]).check().is_ok());
        assert!(matches!(p(Some("b"), &["a"]).check(), Err(PlaceError::NotAllowed { .. })));
        assert!(matches!(p(None, &["a"]).check(), Err(PlaceError::NotAllowed { .. })));
        assert!(p(Some("a"), &["a"]).allows(Some("a")) && !p(Some("a"), &["a"]).allows(Some("b")));
    }
}
