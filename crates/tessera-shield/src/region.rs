//! Region pinning at the shield (Phase 3 week 30; spec Compliance: "a tenant can
//! restrict workers, shields and D3 to chosen regions"): a shield node in region
//! `r` refuses (403, before its cache or origin is touched) every request for a
//! tenant whose `regions_allowed` excludes `r`, so such a tenant's media is never
//! read or cached outside its regions. Decisions are cached for a few seconds.

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use tessera_db::{Db, tenants};
use tokio::sync::OnceCell;
use uuid::Uuid;

use crate::origin::FetchError;

const TTL: Duration = Duration::from_secs(5);

pub struct RegionGate {
    pub region: String,
    database_url: String,
    db: OnceCell<Db>,
    decided: Mutex<HashMap<Uuid, (Instant, bool)>>,
}

impl RegionGate {
    /// The database pool is opened lazily on the serving runtime.
    pub fn new(region: &str, database_url: &str) -> Self {
        RegionGate { region: region.to_string(), database_url: database_url.to_string(), db: OnceCell::new(), decided: Mutex::new(HashMap::new()) }
    }

    pub fn with_db(region: &str, db: Db) -> Self {
        let g = Self::new(region, "");
        let _ = g.db.set(db);
        g
    }

    /// The tenant a shield path belongs to (`/t/<tenant>/...`).
    pub fn tenant_of(path: &str) -> Option<Uuid> {
        let rest = path.strip_prefix("/t/")?;
        Uuid::parse_str(rest.split('/').next()?).ok()
    }

    /// Whether `tenant` may be served in this region.
    pub async fn allows(&self, tenant: Uuid) -> Result<bool, FetchError> {
        if let Some((at, ok)) = self.decided.lock().unwrap().get(&tenant)
            && at.elapsed() < TTL
        {
            return Ok(*ok);
        }
        let err = |e: tessera_db::sqlx::Error| FetchError::Origin(format!("database: {e}"));
        let db = self.db.get_or_try_init(|| Db::connect(&self.database_url, 4)).await.map_err(err)?;
        let mut tx = db.replica_read_tx(tenant).await.map_err(err)?;
        let allowed = tenants::get(&mut tx, tenant).await.map_err(err)?.map(|t| t.regions_allowed).unwrap_or_default();
        tx.commit().await.map_err(err)?;
        let ok = tessera_core::region::allows(&allowed, &self.region);
        self.decided.lock().unwrap().insert(tenant, (Instant::now(), ok));
        Ok(ok)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tenant_of() {
        let t = Uuid::now_v7();
        assert_eq!(RegionGate::tenant_of(&format!("/t/{t}/c/root/x")), Some(t));
        assert_eq!(RegionGate::tenant_of("/seg/x"), None);
    }
}
