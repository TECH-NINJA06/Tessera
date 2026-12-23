//! Shared application state.

use std::collections::HashMap;
use std::ops::Deref;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tessera_connector::Connection;
use tessera_core::vault::{DataKey, KeyWrapper};
use tessera_db::{Db, Tx, tenants};
use tokio::sync::Semaphore;
use uuid::Uuid;

use crate::problem::Problem;

#[derive(Debug, Clone)]
pub struct ApiConfig {
    /// Development mode. Allows what a hosted service must refuse: `fs` connections (a directory on the API host);
    /// `http://` and private-address endpoints (local MinIO/RustFS);
    pub dev_mode: bool,
    /// Upper bound on one conformance run.
    pub verify_timeout: Duration,
    /// Conformance runs allowed at once (each one does real provider I/O).
    pub max_concurrent_verifications: usize,
    /// HMAC key for the edge's derived segment tokens (and upload capabilities).
    pub edge_key: Vec<u8>,
    /// Earlier edge keys that still verify during a rotation (week 33): tokens and upload URLs made before the switch
    /// keep working until these are removed (`TESSERA_EDGE_KEYS_PREVIOUS`).
    pub edge_keys_previous: Vec<Vec<u8>>,
    /// Public base URL of the playback edge (for URLs in API responses).
    pub edge_base_url: Option<String>,
    /// CDN in front of one bucket (Phase 1 direct-origin delivery).
    pub cdn: Option<CdnConfig>,
    /// Tessera's own Google OAuth client: Drive's default mode (`drive.file` plus
    /// the Google Picker).
    pub google: Option<GoogleConfig>,
    /// Stripe (test mode during the beta); `None`: billing endpoints answer 503.
    pub stripe: Option<crate::billing::StripeConfig>,
    /// Viewer QoE store (ClickHouse); `None`: beacons go to Postgres (`qoe_beacons`)
    /// and CMCD request logs are not kept.
    pub analytics: Option<Arc<tessera_analytics::Analytics>>,
    /// How long players keep a content steering manifest (`TTL`, seconds): the
    /// longest a CDN failover waits for the steering server (week 31).
    pub steering_ttl_s: u32,
    /// Regions and this API's own (Phase 3 week 30). Empty: one unnamed region.
    pub regions: tessera_core::region::Regions,
    /// Each region's shield cluster: the edge reads media of a connection homed in a region through that region's shield (spec: "shields are
    /// placed in the customer's region by default"). A region without one is read directly.
    pub shields: HashMap<String, ShieldCluster>,
    /// Share of playback sessions traced (spec: "a sampled trace per playback session").
    pub playback_trace_sample: f64,
    /// Bearer key Prometheus sends to `/_metrics` (`TESSERA_METRICS_KEY`; week 35).
    /// `None`: `/_metrics` is off, except in development mode.
    pub metrics_key: Option<tessera_core::SecretString>,
    /// Bearer key for the operators' incident routes (`TESSERA_OPS_KEY`). `None`:
    /// they are off, except in development mode.
    pub ops_key: Option<tessera_core::SecretString>,
    /// Peer-assisted delivery: tracker, STUN and TURN (Phase 4).
    pub p2p: crate::p2p::P2pConfig,
    /// This node's name in status samples (`TESSERA_NODE_ID`, else the host name).
    pub node_id: String,
    /// AI index models for queries (`TESSERA_AI_*`; Phase 4). Inline nodes use their workers' set.
    pub ai: tessera_index::Backends,
    /// Cast receiver origins allowed on playback ids that have an origin list (Phase 5; [`crate::tv`]).
    pub cast_receiver_origins: Vec<String>,
    /// Phase 5 DRM: the key provider and vendor license servers (`TESSERA_DRM_*`).
    pub drm: tessera_drm::DrmConfig,
    /// Phase 5: the live workers' public ingest URLs.
    pub live: crate::live::LiveConfig,
}

/// One region's shield cluster: any node routes a request to its owner.
#[derive(Debug, Clone)]
pub struct ShieldCluster {
    pub urls: Vec<String>,
    /// `x-tessera-shield-key`.
    pub key: Option<String>,
}

impl ShieldCluster {
    /// `TESSERA_SHIELDS=ap-south=http://a1:18080,http://a2:18080;us-east=http://b1:18080`
    /// with the cluster key `TESSERA_SHIELD_KEY`.
    pub fn parse_map(spec: &str, key: Option<String>) -> Result<HashMap<String, ShieldCluster>, String> {
        let mut out = HashMap::new();
        for part in spec.split(';').map(str::trim).filter(|p| !p.is_empty()) {
            let (region, urls) = part.split_once('=').ok_or_else(|| format!("expected region=url,...: {part}"))?;
            let urls: Vec<String> = urls.split(',').map(|u| u.trim().trim_end_matches('/').to_string()).filter(|u| !u.is_empty()).collect();
            if urls.is_empty() {
                return Err(format!("region {region} has no shield urls"));
            }
            out.insert(region.trim().to_string(), ShieldCluster { urls, key: key.clone() });
        }
        Ok(out)
    }
}

/// Tessera's Google OAuth client and Picker settings.
#[derive(Debug, Clone)]
pub struct GoogleConfig {
    pub client_id: String,
    pub client_secret: tessera_core::SecretString,
    /// Browser API key for the Google Picker (`TESSERA_GOOGLE_PICKER_API_KEY`).
    pub picker_api_key: Option<String>,
    /// The Cloud project number: the Picker grants `drive.file` access to it.
    pub app_id: Option<String>,
    /// Public base URL of this API; the OAuth redirect is `<it>/oauth/google/callback`.
    pub public_url: String,
    pub auth_url: String,
    pub token_url: String,
}

impl GoogleConfig {
    pub fn new(client_id: String, client_secret: tessera_core::SecretString, public_url: String) -> Self {
        GoogleConfig {
            client_id,
            client_secret,
            picker_api_key: None,
            app_id: None,
            public_url,
            auth_url: "https://accounts.google.com/o/oauth2/v2/auth".into(),
            token_url: "https://oauth2.googleapis.com/token".into(),
        }
    }
}

/// A CloudFront distribution in front of `bucket` (deploy/cdn): media objects of
/// assets in that bucket are served through it with CDN tokens.
#[derive(Debug, Clone)]
pub struct CdnConfig {
    /// `https://dxxxx.cloudfront.net`
    pub base_url: String,
    pub key: Vec<u8>,
    pub bucket: String,
}

impl ApiConfig {
    /// Keys that verify edge tokens: the signing key first, then the previous ones.
    pub fn edge_keys(&self) -> impl Iterator<Item = &[u8]> {
        std::iter::once(self.edge_key.as_slice()).chain(self.edge_keys_previous.iter().map(Vec::as_slice))
    }

    /// A derived token under any accepted edge key: (revision, expiry).
    pub fn check_derived(&self, pid: &str, token: &str, now: i64) -> Result<(Uuid, i64), tessera_tokens::TokenError> {
        let mut first = None;
        for k in self.edge_keys() {
            match tessera_tokens::check_derived_full(k, pid, token, now) {
                Ok(v) => return Ok(v),
                // The signature matched: the answer is final.
                Err(tessera_tokens::TokenError::Expired) => return Err(tessera_tokens::TokenError::Expired),
                Err(e) => {
                    first.get_or_insert(e);
                }
            }
        }
        Err(first.unwrap_or(tessera_tokens::TokenError::Malformed))
    }

    /// An upload capability under any accepted edge key.
    pub fn check_capability(&self, scope: &str, cap: &str) -> bool {
        self.edge_keys().any(|k| tessera_tokens::check_capability(k, scope, cap))
    }
}

impl Default for ApiConfig {
    fn default() -> Self {
        ApiConfig {
            dev_mode: false,
            verify_timeout: Duration::from_secs(300),
            max_concurrent_verifications: 4,
            edge_key: tessera_core::ids::random_token(32).into_bytes(),
            edge_keys_previous: vec![],
            edge_base_url: None,
            cdn: None,
            google: None,
            stripe: None,
            analytics: None,
            steering_ttl_s: 10,
            regions: Default::default(),
            shields: HashMap::new(),
            playback_trace_sample: 0.01,
            metrics_key: None,
            ops_key: None,
            p2p: Default::default(),
            node_id: std::env::var("TESSERA_NODE_ID")
                .or_else(|_| std::env::var("COMPUTERNAME"))
                .or_else(|_| std::env::var("HOSTNAME"))
                .unwrap_or_else(|_| "api".into()),
            ai: tessera_index::Backends::from_env(),
            cast_receiver_origins: crate::tv::receiver_origins_from_env(),
            drm: Default::default(),
            live: Default::default(),
        }
    }
}

#[derive(Clone)]
pub struct AppState(Arc<Inner>);

pub struct Inner {
    pub db: Db,
    pub keys: KeyWrapper,
    pub config: ApiConfig,
    /// Starts revision job graphs; `None` disables asset processing.
    pub orchestrator: Option<tessera_workflow::Orchestrator>,
    pub(crate) verify_slots: Semaphore,
    /// Opened, verified connections: (tenant, connection) -> connection. Keeps quota
    /// budgets and I/O counters alive between calls.
    pub(crate) connections: Mutex<HashMap<(Uuid, Uuid), Arc<Connection>>>,
    /// When each API key's `last_used_at` was last written.
    pub(crate) key_touched: Mutex<HashMap<String, Instant>>,
    /// Open tus uploads (multipart writers) in this process.
    pub(crate) upload_sessions: crate::uploads::Sessions,
    /// Delivery usage not yet written: (tenant, asset) -> (bytes, requests).
    delivery: Mutex<HashMap<(Uuid, Uuid), (f64, f64)>>,
    pub(crate) edge_cache: crate::edge::EdgeCache,
    /// Tenants' CDNs and their health (content steering).
    pub cdns: crate::cdns::Registry,
    /// Google connect flows waiting for their callback: state nonce -> pending.
    pub(crate) google_pending: Mutex<HashMap<String, crate::oauth::Pending>>,
    /// Sign-up and login rate limits.
    pub signup_limiter: crate::accounts::Limiter,
    /// Free-tier delivery check per tenant: (checked at, over the limit).
    pub(crate) delivery_gate: Mutex<HashMap<Uuid, (Instant, bool)>>,
    /// One D3 eviction or re-materialization at a time per revision.
    d3_locks: Mutex<HashMap<Uuid, Arc<tokio::sync::Mutex<()>>>>,
    /// Customer-origin outages this node has open (week 35).
    pub(crate) origin: crate::origin::Tracker,
    /// The status sampler's previous SLI counters: sli -> (good, total).
    pub(crate) slo_last: Mutex<HashMap<&'static str, (f64, f64)>>,
    /// Parsed AI indexes this node keeps hot (`TESSERA_AI_CACHE_MB`).
    pub(crate) ai_cache: tessera_index::cache::IndexCache,
}

impl Deref for AppState {
    type Target = Inner;
    fn deref(&self) -> &Inner {
        &self.0
    }
}

impl AppState {
    pub fn new(
        db: Db,
        keys: KeyWrapper,
        config: ApiConfig,
        orchestrator: Option<tessera_workflow::Orchestrator>,
    ) -> Self {
        AppState(Arc::new(Inner {
            db,
            keys,
            orchestrator,
            verify_slots: Semaphore::new(config.max_concurrent_verifications.max(1)),
            config,
            connections: Mutex::new(HashMap::new()),
            key_touched: Mutex::new(HashMap::new()),
            upload_sessions: Mutex::new(HashMap::new()),
            delivery: Mutex::new(HashMap::new()),
            edge_cache: Default::default(),
            cdns: Default::default(),
            google_pending: Mutex::new(HashMap::new()),
            signup_limiter: Default::default(),
            delivery_gate: Mutex::new(HashMap::new()),
            d3_locks: Mutex::new(HashMap::new()),
            origin: Default::default(),
            slo_last: Mutex::new(HashMap::new()),
            ai_cache: Default::default(),
        }))
    }

    /// The tenant's data key, unwrapped. Callers keep it only for one operation.
    pub async fn tenant_dek(&self, tx: &mut Tx, tenant: Uuid) -> Result<DataKey, Problem> {
        let row = tenants::get(tx, tenant)
            .await?
            .ok_or_else(|| Problem::internal("authenticated tenant has no row"))?;
        Ok(self
            .keys
            .unwrap(&row.dek_wrapper, tenant, &row.wrapped_dek)
            .await?)
    }

    /// A connection's home region (`None`: no regions configured).
    pub fn home_of(&self, c: &tessera_db::connections::ConnectionRow) -> Option<String> {
        self.config.regions.resolve(c.region.as_deref(), c.options.0.get("region").and_then(|r| r.as_str()))
    }

    /// A connection, opened (once per process).
    pub(crate) async fn open_connection(&self, tx: &mut Tx, row: &tessera_db::connections::ConnectionRow) -> Result<Arc<Connection>, Problem> {
        if let Some(c) = self.cached_connection(row.tenant_id, row.id) {
            return Ok(c);
        }
        let dek = self.tenant_dek(tx, row.tenant_id).await?;
        let (c, _) = crate::verify::open_row(row, &dek, false)?;
        let c = Arc::new(c);
        self.cache_connection(row.tenant_id, row.id, c.clone());
        Ok(c)
    }

    pub(crate) fn cached_connection(&self, tenant: Uuid, id: Uuid) -> Option<Arc<Connection>> {
        self.connections.lock().unwrap().get(&(tenant, id)).cloned()
    }

    pub(crate) fn cache_connection(&self, tenant: Uuid, id: Uuid, conn: Arc<Connection>) {
        self.connections.lock().unwrap().insert((tenant, id), conn);
    }

    pub(crate) fn meter_delivery(&self, tenant: Uuid, asset: Uuid, bytes: usize) {
        let mut m = self.delivery.lock().unwrap();
        let e = m.entry((tenant, asset)).or_default();
        e.0 += bytes as f64;
        e.1 += 1.0;
    }

    pub(crate) fn take_delivery_usage(&self) -> HashMap<(Uuid, Uuid), (f64, f64)> {
        std::mem::take(&mut *self.delivery.lock().unwrap())
    }

    pub(crate) fn d3_lock(&self, revision: Uuid) -> Arc<tokio::sync::Mutex<()>> {
        let mut m = self.d3_locks.lock().unwrap();
        if m.len() > 10_000 {
            m.retain(|_, l| Arc::strong_count(l) > 1);
        }
        m.entry(revision).or_default().clone()
    }

    /// Drop everything this process keeps for a tenant (account deletion): opened
    /// connections (which hold credentials), resolved playback targets, CDNs.
    pub fn forget_tenant(&self, tenant: Uuid) {
        self.connections.lock().unwrap().retain(|(t, _), _| *t != tenant);
        self.edge_cache.invalidate();
        self.cdns.invalidate(tenant);
        self.ai_cache.forget(&tenant.to_string());
    }

    pub(crate) fn forget_connection(&self, tenant: Uuid, id: Uuid) {
        self.connections.lock().unwrap().remove(&(tenant, id));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shield_map() {
        let m = ShieldCluster::parse_map("ap-south=http://a1:1/, http://a2:1; us-east=http://b1:1", Some("k".into())).unwrap();
        assert_eq!(m["ap-south"].urls, ["http://a1:1", "http://a2:1"]);
        assert_eq!((m["us-east"].urls.len(), m["us-east"].key.as_deref()), (1, Some("k")));
        assert!(ShieldCluster::parse_map("", None).unwrap().is_empty());
        assert!(ShieldCluster::parse_map("ap-south", None).is_err() && ShieldCluster::parse_map("ap-south=", None).is_err());
    }
}
