//! Tessera control metadata (D0) in Postgres.
//!
//! Every tenant-owned query runs inside a [`Db::tenant_tx`] transaction, which sets
//! `tessera.tenant_id` for row-level security, and also filters by `tenant_id`
//! itself: the policy is the backstop, not the only guard (spec: "Isolation").
//!
//! Queries are checked at run time (`sqlx::query_as`), so building needs no database.
//! Migrations are embedded and reversible (`*.up.sql` / `*.down.sql`).

use std::time::Duration;

use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::{PgPool, Postgres};
use uuid::Uuid;

pub mod accounts;
pub mod agents;
pub mod api_keys;
pub mod assets;
pub mod bootstrap;
pub mod cdns;
pub mod connections;
pub mod d3;
pub mod demand;
pub mod idempotency;
pub mod jobs;
pub mod playback;
pub mod qoe;
pub mod revisions;
pub mod tenants;
pub mod uploads;
pub mod usage;
pub mod watch;
pub mod webhooks;
pub mod writebacks;
#[cfg(feature = "testing")]
pub mod testing;

pub use sqlx;

/// The embedded migrations.
pub static MIGRATOR: sqlx::migrate::Migrator = sqlx::migrate!("./migrations");

/// The role the API and workers connect as. The migrations grant to it by name.
pub const APP_ROLE: &str = "tessera_app";

pub type Tx = sqlx::Transaction<'static, Postgres>;

/// A pool of `tessera_app` connections, and optionally a read replica's.
#[derive(Clone, Debug)]
pub struct Db {
    pool: PgPool,
    replica: Option<PgPool>,
    replica_reads: std::sync::Arc<std::sync::atomic::AtomicU64>,
}

impl Db {
    pub async fn connect(url: &str, max_connections: u32) -> Result<Db, sqlx::Error> {
        let opts: PgConnectOptions = url.parse()?;
        Self::connect_with(opts, max_connections).await
    }

    pub async fn connect_with(
        opts: PgConnectOptions,
        max_connections: u32,
    ) -> Result<Db, sqlx::Error> {
        let pool = PgPoolOptions::new()
            .max_connections(max_connections)
            .acquire_timeout(Duration::from_secs(10))
            .connect_with(opts.application_name("tessera"))
            .await?;
        Ok(Db::from_pool(pool))
    }

    pub fn from_pool(pool: PgPool) -> Db {
        Db { pool, replica: None, replica_reads: Default::default() }
    }

    /// Send read-heavy paths ([`Db::replica_read_tx`]) to a read replica (spec:
    /// "Postgres with a synchronous standby; read replicas per continent"; Phase 3
    /// week 30). Unset, they read the primary.
    pub fn with_replica(mut self, replica: PgPool) -> Db {
        self.replica = Some(replica);
        self
    }

    /// A replica's pool: gives up fast, so reads fall back to the primary.
    pub async fn connect_replica(url: &str, max_connections: u32) -> Result<PgPool, sqlx::Error> {
        let opts: PgConnectOptions = url.parse()?;
        PgPoolOptions::new()
            .max_connections(max_connections)
            .acquire_timeout(Duration::from_secs(2))
            .connect_with(opts.application_name("tessera-replica"))
            .await
    }

    pub fn has_replica(&self) -> bool {
        self.replica.is_some()
    }

    /// Transactions [`Db::replica_read_tx`] opened on the replica.
    pub fn replica_reads(&self) -> u64 {
        self.replica_reads.load(std::sync::atomic::Ordering::Relaxed)
    }

    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    /// A transaction confined to `tenant` by row-level security. The setting is
    /// transaction-local, so it never leaks to the next user of the connection.
    pub async fn tenant_tx(&self, tenant: Uuid) -> Result<Tx, sqlx::Error> {
        let mut tx = self.pool.begin().await?;
        sqlx::query("SELECT set_config('tessera.tenant_id', $1, true)")
            .bind(tenant.to_string())
            .execute(&mut *tx)
            .await?;
        Ok(tx)
    }

    /// A read-only snapshot transaction for views that read several tables: every
    /// statement sees the same committed state (no read skew between, say, a
    /// revision and its jobs while a worker commits).
    pub async fn tenant_read_tx(&self, tenant: Uuid) -> Result<Tx, sqlx::Error> {
        let mut tx = self
            .pool
            .begin_with("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .await?;
        sqlx::query("SELECT set_config('tessera.tenant_id', $1, true)")
            .bind(tenant.to_string())
            .execute(&mut *tx)
            .await?;
        Ok(tx)
    }

    /// Like [`Db::tenant_read_tx`], on the read replica when one is configured. For
    /// read-heavy paths that tolerate replication lag of a second or so (edge
    /// resolution, analytics); a view right after a write uses the primary. An
    /// unreachable replica falls back to the primary.
    pub async fn replica_read_tx(&self, tenant: Uuid) -> Result<Tx, sqlx::Error> {
        let Some(pool) = &self.replica else {
            return self.tenant_read_tx(tenant).await;
        };
        let mut tx = match pool.begin_with("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY").await {
            Ok(tx) => tx,
            Err(e) => {
                tracing::warn!(error = %e, "read replica unavailable; reading the primary");
                return self.tenant_read_tx(tenant).await;
            }
        };
        sqlx::query("SELECT set_config('tessera.tenant_id', $1, true)")
            .bind(tenant.to_string())
            .execute(&mut *tx)
            .await?;
        self.replica_reads.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Ok(tx)
    }

    /// A connection for reads without a tenant: the replica's, else the primary's.
    pub async fn replica_conn(&self) -> Result<sqlx::pool::PoolConnection<Postgres>, sqlx::Error> {
        if let Some(r) = &self.replica
            && let Ok(c) = r.acquire().await
        {
            return Ok(c);
        }
        self.pool.acquire().await
    }

    /// Cheap liveness check for `/readyz`.
    pub async fn ping(&self) -> Result<(), sqlx::Error> {
        sqlx::query("SELECT 1").execute(&self.pool).await.map(|_| ())
    }
}

/// Whether `e` is a unique-constraint violation on `constraint` (index name).
pub fn is_unique_violation(e: &sqlx::Error, constraint: &str) -> bool {
    match e {
        sqlx::Error::Database(d) => {
            d.code().as_deref() == Some("23505") && d.constraint() == Some(constraint)
        }
        _ => false,
    }
}

/// Page size bounds for list endpoints.
pub fn clamp_limit(limit: Option<i64>) -> i64 {
    limit.unwrap_or(50).clamp(1, 100)
}

/// Service-wide health numbers for the status page (aggregates, no tenant data).
#[derive(Debug, Clone, serde::Serialize, sqlx::FromRow)]
pub struct ServiceStatus {
    pub webhooks_pending: i64,
    pub webhook_oldest_seconds: Option<f64>,
    pub watch_folders_stale: i64,
    pub revisions_in_flight: i64,
    pub oldest_in_flight_seconds: Option<f64>,
}

pub async fn service_status(conn: &mut sqlx::PgConnection) -> Result<ServiceStatus, sqlx::Error> {
    sqlx::query_as("SELECT * FROM tessera_status()").fetch_one(conn).await
}
