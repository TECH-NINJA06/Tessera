//! `tessera-api`: the control-plane server and its admin commands.
//!
//! Configuration comes from the environment; `TESSERA_*` keys missing from the
//! environment are also read from `secrets.local.env` in the working directory.
//!
//! Local development (dev cluster from the README):
//! ```text
//! tessera-api admin gen-master-key --save            # TESSERA_MASTER_KEY -> secrets.local.env
//! tessera-api admin bootstrap-db                      # roles, database, migrations
//! tessera-api admin create-tenant --name dev --save   # tenant + API key -> secrets.local.env
//! tessera-api serve --dev
//! ```

use std::net::SocketAddr;
use std::path::PathBuf;

use anyhow::Context;
use clap::{Parser, Subcommand};
use tessera_api::{ApiConfig, AppState, admin, router};
use tessera_connector::config::{SECRETS_FILE, Secrets};
use tessera_core::vault::{KeyWrapper, MasterKey};
use tessera_db::Db;
use tessera_db::bootstrap;
use tessera_db::sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use tessera_encode::probe::ProbeCommand;
use tessera_rangeproxy::ProxyConfig;
use tessera_workflow::{Deps, MediaConfig, Orchestrator};

const DEV_ADMIN_URL: &str = "postgres://postgres@127.0.0.1:55432/postgres";
const DEV_OWNER_URL: &str = "postgres://tessera@127.0.0.1:55432/tessera";
const DEV_APP_URL: &str = "postgres://tessera_app@127.0.0.1:55432/tessera";

#[derive(Parser)]
#[command(name = "tessera-api", about = "Tessera control-plane API")]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Run the HTTP API.
    Serve {
        #[arg(long, env = "TESSERA_LISTEN", default_value = "127.0.0.1:8080")]
        listen: SocketAddr,
        /// Postgres URL for the tessera_app role.
        #[arg(long, env = "TESSERA_DATABASE_URL", default_value = DEV_APP_URL)]
        database_url: String,
        /// Development mode: fs connections, http/private endpoints, unscoped
        /// credentials allowed with a warning. Never in production.
        #[arg(long, env = "TESSERA_DEV")]
        dev: bool,
        #[arg(long, default_value_t = 32)]
        max_db_connections: u32,
        /// Job engine: `temporal` (durable; needs the `temporal` build feature and a
        /// Temporal server), `inline` (in-process, not durable: development), `none`.
        #[arg(long, env = "TESSERA_ENGINE", default_value = "inline")]
        engine: String,
        #[arg(long, env = "TESSERA_TEMPORAL_URL", default_value = "http://127.0.0.1:7233")]
        temporal_url: String,
        #[arg(long, env = "TESSERA_TEMPORAL_TASK_QUEUE", default_value = "tessera-jobs")]
        task_queue: String,
        #[arg(long, env = "TESSERA_FFPROBE", default_value = "ffprobe")]
        ffprobe: String,
        #[arg(long, env = "TESSERA_FFMPEG", default_value = "ffmpeg")]
        ffmpeg: String,
        /// D1 scratch for encodes (in-process engine).
        #[arg(long, env = "TESSERA_SCRATCH_DIR")]
        scratch_dir: Option<PathBuf>,
        #[arg(long, env = "TESSERA_CHUNK_PARALLELISM", default_value_t = 2)]
        chunk_parallelism: usize,
        /// Playback edge listener (serves playback IDs); `none` to disable.
        #[arg(long, env = "TESSERA_EDGE_LISTEN", default_value = "127.0.0.1:8081")]
        edge_listen: String,
        /// Public base URL of the edge, for URLs in API responses.
        #[arg(long, env = "TESSERA_EDGE_URL")]
        edge_url: Option<String>,
    },
    #[command(subcommand)]
    Admin(AdminCmd),
}

#[derive(Subcommand)]
enum AdminCmd {
    /// Generate TESSERA_MASTER_KEY (local key wrapper).
    GenMasterKey {
        /// Write it to secrets.local.env instead of printing it.
        #[arg(long)]
        save: bool,
    },
    /// Create roles and database if missing, then migrate. Needs a superuser URL.
    BootstrapDb {
        #[arg(long, env = "TESSERA_ADMIN_DATABASE_URL", default_value = DEV_ADMIN_URL)]
        admin_url: String,
        #[arg(long, default_value = "tessera")]
        database: String,
        #[arg(long, default_value = "tessera")]
        owner: String,
    },
    /// Apply pending migrations as the owner role.
    Migrate {
        #[arg(long, env = "TESSERA_OWNER_DATABASE_URL", default_value = DEV_OWNER_URL)]
        owner_url: String,
    },
    /// Revert migrations down to `target` (0 = all).
    Undo {
        #[arg(long, env = "TESSERA_OWNER_DATABASE_URL", default_value = DEV_OWNER_URL)]
        owner_url: String,
        #[arg(long)]
        target: i64,
    },
    /// Recreate missing D0 rows from the commit records in a connection's bucket.
    RebuildD0 {
        #[arg(long, env = "TESSERA_DATABASE_URL", default_value = DEV_APP_URL)]
        database_url: String,
        #[arg(long)]
        tenant: uuid::Uuid,
        #[arg(long)]
        connection: uuid::Uuid,
        /// Write the rows (default: report only).
        #[arg(long)]
        apply: bool,
    },
    /// Create a tenant and its first API key.
    CreateTenant {
        #[arg(long, env = "TESSERA_OWNER_DATABASE_URL", default_value = DEV_OWNER_URL)]
        owner_url: String,
        #[arg(long)]
        name: String,
        /// Write the key to secrets.local.env (TESSERA_API_KEY_ID, TESSERA_API_KEY_SECRET)
        /// instead of printing the secret.
        #[arg(long)]
        save: bool,
    },
}

fn main() -> anyhow::Result<()> {
    load_secrets_file()?;
    // Traces over OTLP when OTEL_EXPORTER_OTLP_ENDPOINT is set (feature `otlp`).
    let _telemetry = tessera_telemetry::init(
        "tessera-api",
        tracing_subscriber::EnvFilter::new(tessera_connector::log_filter("info,sqlx=warn")),
    );
    let cli = Cli::parse();
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?
        .block_on(run(cli))
}

/// Tessera's Google OAuth client (`TESSERA_GOOGLE_*`). Development falls back to
/// the Phase 0 test client (`GDRIVE_CLIENT_ID` / `GDRIVE_CLIENT_SECRET`).
fn google_config(dev: bool, listen: SocketAddr) -> Option<tessera_api::GoogleConfig> {
    let var = |k: &str| std::env::var(k).ok().filter(|v| !v.is_empty());
    let dev_secrets = || dev.then(|| Secrets::load(SECRETS_FILE).ok()).flatten();
    let id = var("TESSERA_GOOGLE_CLIENT_ID").or_else(|| dev_secrets()?.get("GDRIVE_CLIENT_ID"))?;
    let secret = var("TESSERA_GOOGLE_CLIENT_SECRET").or_else(|| dev_secrets()?.get("GDRIVE_CLIENT_SECRET"))?;
    let public = var("TESSERA_PUBLIC_URL").unwrap_or_else(|| format!("http://{listen}"));
    let mut g = tessera_api::GoogleConfig::new(id, tessera_core::SecretString::new(secret), public);
    g.picker_api_key = var("TESSERA_GOOGLE_PICKER_API_KEY");
    g.app_id = var("TESSERA_GOOGLE_APP_ID");
    Some(g)
}

/// Copy `TESSERA_*` keys from secrets.local.env into the environment (the
/// environment wins). Runs before any thread starts.
fn load_secrets_file() -> anyhow::Result<()> {
    let secrets = Secrets::load(SECRETS_FILE)?;
    for key in [
        "TESSERA_MASTER_KEY",
        "TESSERA_DATABASE_URL",
        "TESSERA_OWNER_DATABASE_URL",
        "TESSERA_ADMIN_DATABASE_URL",
        "TESSERA_EDGE_KEY",
        "TESSERA_CDN_URL",
        "TESSERA_CDN_KEY",
        "TESSERA_CDN_BUCKET",
        "TESSERA_STEERING_TTL_S",
        "TESSERA_GOOGLE_CLIENT_ID",
        "TESSERA_GOOGLE_CLIENT_SECRET",
        "TESSERA_GOOGLE_PICKER_API_KEY",
        "TESSERA_GOOGLE_APP_ID",
        "TESSERA_PUBLIC_URL",
        "TESSERA_RELAY_URL",
        "TESSERA_RELAY_KEY",
        "TESSERA_STRIPE_SECRET_KEY",
        "TESSERA_STRIPE_WEBHOOK_SECRET",
        "TESSERA_STRIPE_PRICE_PRO",
        "TESSERA_STRIPE_API",
        "TESSERA_CLICKHOUSE_URL",
        "TESSERA_CLICKHOUSE_DATABASE",
        "TESSERA_CLICKHOUSE_USER",
        "TESSERA_CLICKHOUSE_PASSWORD",
        "TESSERA_REGION",
        "TESSERA_REGIONS",
        "TESSERA_SHIELDS",
        "TESSERA_SHIELD_KEY",
        "TESSERA_DATABASE_READ_URL",
    ] {
        if std::env::var_os(key).is_none()
            && let Some(v) = secrets.get(key)
        {
            // SAFETY: called from `main` before the runtime or any other thread exists.
            unsafe { std::env::set_var(key, v) };
        }
    }
    Ok(())
}

/// The edge's HMAC key: `TESSERA_EDGE_KEY`, else derived from the master key so a
/// single-node install needs no extra secret.
fn edge_key() -> anyhow::Result<Vec<u8>> {
    if let Ok(k) = std::env::var("TESSERA_EDGE_KEY") {
        return Ok(k.into_bytes());
    }
    let master = std::env::var("TESSERA_MASTER_KEY").context("TESSERA_MASTER_KEY is not set")?;
    use sha2::Digest;
    Ok(sha2::Sha256::digest(format!("tessera-edge-v1:{master}")).to_vec())
}

fn key_wrapper() -> anyhow::Result<KeyWrapper> {
    let raw = std::env::var("TESSERA_MASTER_KEY").context(
        "TESSERA_MASTER_KEY is not set (run `tessera-api admin gen-master-key --save`)",
    )?;
    Ok(KeyWrapper::Local(MasterKey::from_base64(&raw)?))
}

#[allow(clippy::too_many_arguments)]
async fn orchestrator(
    engine: &str,
    temporal_url: &str,
    task_queue: &str,
    ffprobe: &str,
    media: MediaConfig,
    db: &Db,
    keys: &KeyWrapper,
    region: Option<String>,
) -> anyhow::Result<Option<Orchestrator>> {
    Ok(match engine {
        "none" => None,
        "inline" => {
            tracing::warn!("inline job engine: jobs run in this process and are lost on restart");
            Some(Orchestrator::Inline(std::sync::Arc::new(Deps {
                db: db.clone(),
                keys: keys.clone(),
                probe: ProbeCommand {
                    ffprobe: ffprobe.to_string(),
                    ..Default::default()
                },
                proxy: ProxyConfig::default(),
                worker_id: format!("api-inline-{}", std::process::id()),
                media,
                region,
            })))
        }
        #[cfg(feature = "temporal")]
        "temporal" => Some(Orchestrator::Temporal(
            tessera_workflow::temporal::Starter::connect(temporal_url.parse()?, "default", task_queue)
                .await
                .context("connecting to Temporal")?,
        )),
        other => {
            let _ = (temporal_url, task_queue);
            anyhow::bail!(
                "unknown or unavailable engine {other:?} (temporal needs a build with --features temporal)"
            )
        }
    })
}

async fn owner_pool(url: &str) -> anyhow::Result<tessera_db::sqlx::PgPool> {
    let opts: PgConnectOptions = url.parse()?;
    Ok(PgPoolOptions::new()
        .max_connections(2)
        .connect_with(opts)
        .await
        .with_context(|| "connecting as the owner role")?)
}

async fn run(cli: Cli) -> anyhow::Result<()> {
    match cli.cmd {
        Cmd::Serve {
            listen,
            database_url,
            dev,
            max_db_connections,
            engine,
            temporal_url,
            task_queue,
            ffprobe,
            ffmpeg,
            scratch_dir,
            chunk_parallelism,
            edge_listen,
            edge_url,
        } => {
            let keys = key_wrapper()?;
            let mut db = Db::connect(&database_url, max_db_connections)
                .await
                .context("connecting to Postgres as tessera_app")?;
            // Read-heavy paths (edge resolution, analytics) on a read replica.
            if let Some(url) = std::env::var("TESSERA_DATABASE_READ_URL").ok().filter(|u| !u.is_empty()) {
                let replica = Db::connect_replica(&url, max_db_connections).await.context("connecting to the read replica")?;
                db = db.with_replica(replica);
                tracing::info!("read replica configured");
            }
            let regions = tessera_core::region::Regions::from_env().map_err(anyhow::Error::msg)?;
            let edge_base = edge_url.or_else(|| {
                (edge_listen != "none").then(|| format!("http://{edge_listen}"))
            });
            let cdn = match (
                std::env::var("TESSERA_CDN_URL"),
                std::env::var("TESSERA_CDN_KEY"),
                std::env::var("TESSERA_CDN_BUCKET"),
            ) {
                (Ok(base_url), Ok(key), Ok(bucket)) => {
                    tracing::info!(%base_url, "media delivered through the CDN for its bucket");
                    Some(tessera_api::CdnConfig { base_url, key: key.into_bytes(), bucket })
                }
                _ => None,
            };
            let google = google_config(dev, listen);
            if let Some(g) = &google {
                tracing::info!(picker = g.picker_api_key.is_some(), "Google Drive connect flow enabled");
            }
            let config = ApiConfig {
                dev_mode: dev,
                edge_key: edge_key()?,
                edge_base_url: edge_base,
                cdn,
                google,
                stripe: tessera_api::billing::StripeConfig::from_env(),
                analytics: match tessera_analytics::ClickHouse::from_env()? {
                    Some(ch) => {
                        let a = tessera_analytics::Analytics::start(ch, Default::default()).await?;
                        tracing::info!(clickhouse = ?a.ch, "QoE analytics on ClickHouse");
                        Some(std::sync::Arc::new(a))
                    }
                    None => None,
                },
                // TESSERA_STEERING_TTL_S: content steering manifest TTL (default 10).
                steering_ttl_s: std::env::var("TESSERA_STEERING_TTL_S").ok().and_then(|v| v.parse().ok()).unwrap_or(10).max(1),
                shields: tessera_api::ShieldCluster::parse_map(
                    &std::env::var("TESSERA_SHIELDS").unwrap_or_default(),
                    std::env::var("TESSERA_SHIELD_KEY").ok(),
                )
                .map_err(anyhow::Error::msg)?,
                playback_trace_sample: std::env::var("TESSERA_TRACE_PLAYBACK_SAMPLE")
                    .ok()
                    .and_then(|v| v.parse().ok())
                    .unwrap_or(0.01),
                regions,
                ..Default::default()
            };
            if dev {
                tracing::warn!("development mode: fs connections and unscoped credentials allowed");
            }
            let media = MediaConfig {
                ffmpeg,
                scratch_dir: scratch_dir.unwrap_or_else(|| MediaConfig::default().scratch_dir),
                chunk_parallelism,
                ..Default::default()
            };
            let orchestrator =
                orchestrator(&engine, &temporal_url, &task_queue, &ffprobe, media, &db, &keys, config.regions.local.clone()).await?;
            if let Some(o) = &orchestrator {
                let n = tessera_workflow::resume_in_flight(o, &db, &config.regions).await?;
                if n > 0 {
                    tracing::info!(revisions = n, "resumed revisions left in flight");
                }
            }
            let analytics = config.analytics.clone();
            let state = AppState::new(db, keys, config, orchestrator);
            let resumed = tessera_api::resume_verifications(&state).await?;
            if resumed > 0 {
                tracing::info!(resumed, "resumed interrupted connection verifications");
            }
            if edge_listen != "none" {
                let edge_addr: SocketAddr = edge_listen.parse()?;
                let edge_listener = tokio::net::TcpListener::bind(edge_addr).await?;
                let edge_app = tessera_api::edge::router(state.clone());
                tracing::info!(%edge_addr, "playback edge listening");
                tokio::spawn(async move {
                    if let Err(e) = axum::serve(edge_listener, edge_app).await {
                        tracing::error!(error = %e, "edge server stopped");
                    }
                });
            }
            tokio::spawn(tessera_api::janitor::background(
                state.clone(),
                std::time::Duration::from_secs(3600),
            ));
            // Watch folders: poll each one this often (TESSERA_WATCH_EVERY_S, default 30).
            let watch_every = std::env::var("TESSERA_WATCH_EVERY_S")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(30u64);
            tokio::spawn(tessera_api::watch::background(state.clone(), std::time::Duration::from_secs(watch_every)));
            tokio::spawn(tessera_api::webhooks::background(state.clone(), std::time::Duration::from_secs(1)));
            // Tenants' CDNs: health probes for content steering (week 31).
            tokio::spawn(tessera_api::cdns::health_loop(state.clone(), std::time::Duration::from_secs(5)));
            let listener = tokio::net::TcpListener::bind(listen).await?;
            tracing::info!(%listen, "tessera-api listening");
            axum::serve(listener, router(state))
                .with_graceful_shutdown(async {
                    let _ = tokio::signal::ctrl_c().await;
                })
                .await?;
            if let Some(a) = &analytics
                && let Err(e) = a.flush().await
            {
                tracing::warn!(error = %e, "QoE rows lost at shutdown");
            }
        }
        Cmd::Admin(AdminCmd::GenMasterKey { save }) => {
            let key = MasterKey::generate_base64();
            if save {
                let path = PathBuf::from(SECRETS_FILE);
                if Secrets::load(&path)?.get("TESSERA_MASTER_KEY").is_some() {
                    anyhow::bail!(
                        "TESSERA_MASTER_KEY already set in {SECRETS_FILE}; replacing it would make \
                         every stored credential unreadable"
                    );
                }
                Secrets::upsert_file(&path, "TESSERA_MASTER_KEY", &key)?;
                println!("TESSERA_MASTER_KEY written to {SECRETS_FILE}");
            } else {
                println!("{key}");
            }
        }
        Cmd::Admin(AdminCmd::BootstrapDb {
            admin_url,
            database,
            owner,
        }) => {
            let admin: PgConnectOptions = admin_url.parse()?;
            let pool = bootstrap::bootstrap(&admin, &database, &owner).await?;
            pool.close().await;
            println!("database {database} ready (owner {owner}, app role tessera_app), migrations applied");
        }
        Cmd::Admin(AdminCmd::RebuildD0 {
            database_url,
            tenant,
            connection,
            apply,
        }) => {
            let keys = key_wrapper()?;
            let db = Db::connect(&database_url, 4).await?;
            let report =
                tessera_workflow::recovery::rebuild_d0(&db, &keys, tenant, connection, apply).await?;
            println!("{}", serde_json::to_string_pretty(&report)?);
        }
        Cmd::Admin(AdminCmd::Migrate { owner_url }) => {
            let pool = owner_pool(&owner_url).await?;
            bootstrap::migrate(&pool).await?;
            println!("migrations applied");
        }
        Cmd::Admin(AdminCmd::Undo { owner_url, target }) => {
            let pool = owner_pool(&owner_url).await?;
            bootstrap::undo(&pool, target).await?;
            println!("migrations reverted to {target}");
        }
        Cmd::Admin(AdminCmd::CreateTenant {
            owner_url,
            name,
            save,
        }) => {
            let keys = key_wrapper()?;
            let pool = owner_pool(&owner_url).await?;
            let t = admin::create_tenant(&pool, &keys, &name).await?;
            println!("tenant {} created", t.tenant_id);
            if save {
                Secrets::upsert_file(SECRETS_FILE, "TESSERA_API_KEY_ID", &t.key_id)?;
                Secrets::upsert_file(SECRETS_FILE, "TESSERA_API_KEY_SECRET", t.secret.expose())?;
                println!("API key {} written to {SECRETS_FILE}", t.key_id);
            } else {
                println!("API key id:     {}", t.key_id);
                println!("API key secret: {}  (shown once)", t.secret.expose());
            }
        }
    }
    Ok(())
}
