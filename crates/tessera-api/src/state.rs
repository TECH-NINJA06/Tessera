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
    /// Development mode. Allows what a hosted service must refuse:
    /// - `fs` connections (a directory on the API host);
    /// - `http://` and private-address endpoints (local MinIO/RustFS);
    /// - credentials that can write outside the Tessera root (a warning, not a
    ///   failure: local S3 emulators usually run with root credentials).
    pub dev_mode: bool,
    /// Upper bound on one conformance run.
    pub verify_timeout: Duration,
    /// Conformance runs allowed at once (each one does real provider I/O).
    pub max_concurrent_verifications: usize,
    /// HMAC key for the edge's derived segment tokens.
    pub edge_key: Vec<u8>,
    /// Public base URL of the playback edge (for URLs in API responses).
    pub edge_base_url: Option<String>,
    /// CDN in front of one bucket (Phase 1 direct-origin delivery).
    pub cdn: Option<CdnConfig>,
    /// Tessera's own Google OAuth client: Drive's default mode (`drive.file` plus
    /// the Google Picker).
    pub google: Option<GoogleConfig>,
    /// D3: Tier B assets are delivered from here, never from the drive.
    pub d3: Option<tessera_connector::d3::D3>,
    /// Stripe (test mode during the beta); `None`: billing endpoints answer 503.
    pub stripe: Option<crate::billing::StripeConfig>,
    /// Viewer QoE store (ClickHouse); `None`: beacons go to Postgres (`qoe_beacons`)
    /// and CMCD request logs are not kept.
    pub analytics: Option<Arc<tessera_analytics::Analytics>>,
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

impl Default for ApiConfig {
    fn default() -> Self {
        ApiConfig {
            dev_mode: false,
            verify_timeout: Duration::from_secs(300),
            max_concurrent_verifications: 4,
            edge_key: tessera_core::ids::random_token(32).into_bytes(),
            edge_base_url: None,
            cdn: None,
            google: None,
            d3: None,
            stripe: None,
            analytics: None,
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
    /// Google connect flows waiting for their callback: state nonce -> pending.
    pub(crate) google_pending: Mutex<HashMap<String, crate::oauth::Pending>>,
    /// Sign-up and login rate limits.
    pub(crate) signup_limiter: crate::accounts::Limiter,
    /// Free-tier delivery check per tenant: (checked at, over the limit).
    pub(crate) delivery_gate: Mutex<HashMap<Uuid, (Instant, bool)>>,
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
            google_pending: Mutex::new(HashMap::new()),
            signup_limiter: Default::default(),
            delivery_gate: Mutex::new(HashMap::new()),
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

    pub(crate) fn forget_connection(&self, tenant: Uuid, id: Uuid) {
        self.connections.lock().unwrap().remove(&(tenant, id));
    }
}
