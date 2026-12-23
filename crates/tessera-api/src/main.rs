//! `tessera-api`: the control-plane server and its admin commands.

use std::net::SocketAddr;
use std::path::PathBuf;

use anyhow::Context;
use clap::{Parser, Subcommand};
use tessera_api::{ApiConfig, AppState, admin, router};
use tessera_connector::config::{SECRETS_FILE, Secrets};
use tessera_core::vault::{KeyWrapper, MasterKey};
use tessera_api::rotation;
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
#[allow(clippy::large_enum_variant)]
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
        /// Customer-VPC gateway (mTLS gRPC job channel workers dial out to); `none` to disable.
        #[arg(long, env = "TESSERA_VPC_LISTEN", default_value = "none")]
        vpc_listen: String,
        /// The gateway's certificate, key and the VPC CA (`admin vpc gateway-cert` writes them).
        #[arg(long, env = "TESSERA_VPC_TLS_CERT")]
        vpc_tls_cert: Option<PathBuf>,
        #[arg(long, env = "TESSERA_VPC_TLS_KEY")]
        vpc_tls_key: Option<PathBuf>,
        #[arg(long, env = "TESSERA_VPC_CLIENT_CA")]
        vpc_client_ca: Option<PathBuf>,
    },
    /// Phase 5: run a dedicated live worker (SRT, RTMP and WHIP ingest; the live ladder; recordings).
    Live {
        #[arg(long, env = "TESSERA_DATABASE_URL", default_value = DEV_APP_URL)]
        database_url: String,
        #[arg(long, env = "TESSERA_DEV")]
        dev: bool,
        /// UDP address for SRT; `none` to disable.
        #[arg(long, env = "TESSERA_LIVE_SRT_LISTEN", default_value = "0.0.0.0:9000")]
        srt_listen: String,
        #[arg(long, env = "TESSERA_LIVE_RTMP_LISTEN", default_value = "0.0.0.0:1935")]
        rtmp_listen: String,
        /// WHIP signalling (media is not available yet: offers get 501).
        #[arg(long, env = "TESSERA_LIVE_WHIP_LISTEN", default_value = "127.0.0.1:8090")]
        whip_listen: String,
        #[arg(long, env = "TESSERA_FFMPEG", default_value = "ffmpeg")]
        ffmpeg: String,
        /// `libx264`, or a hardware H.264 encoder this ffmpeg has (`h264_nvenc`).
        #[arg(long, env = "TESSERA_LIVE_ENCODER", default_value = "libx264")]
        encoder: String,
        #[arg(long, env = "TESSERA_LIVE_PRESET", default_value = "veryfast")]
        preset: String,
        #[arg(long, env = "TESSERA_LIVE_MAX_SESSIONS", default_value_t = 4)]
        max_sessions: usize,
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
    /// Recreate missing D0 rows from the commit records in a tenant's storage (every active connection, or one).
    /// After a total loss: `create-tenant --id <old id>`, the customer reconnects their storage, then this.
    RebuildD0 {
        #[arg(long, env = "TESSERA_DATABASE_URL", default_value = DEV_APP_URL)]
        database_url: String,
        #[arg(long)]
        tenant: uuid::Uuid,
        #[arg(long)]
        connection: Option<uuid::Uuid>,
        /// Write the rows (default: report only).
        #[arg(long)]
        apply: bool,
    },
    /// Rewrap every tenant's data key (and worker grant key) under the active master
    /// key (rotation: TESSERA_MASTER_KEYS plus TESSERA_MASTER_KEY_ID). Idempotent.
    RewrapDeks {
        #[arg(long, env = "TESSERA_OWNER_DATABASE_URL", default_value = DEV_OWNER_URL)]
        owner_url: String,
    },
    /// Give a tenant a new data key and re-seal everything sealed with the old one.
    RotateTenantDek {
        #[arg(long, env = "TESSERA_DATABASE_URL", default_value = DEV_APP_URL)]
        database_url: String,
        #[arg(long)]
        tenant: uuid::Uuid,
    },
    /// Register a job worker; prints its token (TESSERA_WORKER_TOKEN), shown once.
    CreateWorker {
        #[arg(long, env = "TESSERA_OWNER_DATABASE_URL", default_value = DEV_OWNER_URL)]
        owner_url: String,
        #[arg(long)]
        name: String,
        /// The region the worker runs in (tenants' region pinning applies to grants).
        #[arg(long)]
        region: Option<String>,
    },
    /// Revoke a worker's token: its next grant request fails.
    RevokeWorker {
        #[arg(long, env = "TESSERA_OWNER_DATABASE_URL", default_value = DEV_OWNER_URL)]
        owner_url: String,
        #[arg(long)]
        id: uuid::Uuid,
    },
    /// GA readiness review (Phase 3 week 36): check this deployment against the launch requirements; with --sign-off,
    /// record that a person signed it off. Exit code 1 while anything fails.
    GaCheck {
        #[arg(long, env = "TESSERA_OWNER_DATABASE_URL")]
        database_url: String,
        /// Print JSON instead of a table.
        #[arg(long)]
        json: bool,
        /// Record a sign-off by this person (refused while anything fails or a manual
        /// or deferred item is not acknowledged).
        #[arg(long)]
        sign_off: Option<String>,
        /// Acknowledge a manual or deferred item by id (repeatable).
        #[arg(long = "ack")]
        acks: Vec<String>,
    },
    /// Status page incidents (Phase 3 week 35; runbook `incident-process`).
    #[command(subcommand)]
    Incident(IncidentCmd),
    /// Turn a Phase 4 or 5 feature on or off for a tenant.
    Feature {
        #[arg(long, env = "TESSERA_OWNER_DATABASE_URL", default_value = DEV_OWNER_URL)]
        owner_url: String,
        #[arg(long)]
        tenant: uuid::Uuid,
        /// vpc_workers, ai_index, semantic_clips, p2p, hdr, per_title, drm or live.
        #[arg(long)]
        feature: String,
        /// Turn it off instead of on.
        #[arg(long)]
        off: bool,
    },
    /// Customer-VPC worker pools: the gateway certificate, pool certificates, rotation, revocation.
    #[command(subcommand)]
    Vpc(VpcCmd),
    /// Create a tenant and its first API key.
    CreateTenant {
        #[arg(long, env = "TESSERA_OWNER_DATABASE_URL", default_value = DEV_OWNER_URL)]
        owner_url: String,
        #[arg(long)]
        name: String,
        /// Re-create a tenant lost with D0 under its old id.
        #[arg(long)]
        id: Option<uuid::Uuid>,
        /// Write the key to secrets.local.env (TESSERA_API_KEY_ID, TESSERA_API_KEY_SECRET)
        /// instead of printing the secret.
        #[arg(long)]
        save: bool,
    },
}

#[derive(Subcommand)]
enum VpcCmd {
    /// Issue the gateway's server certificate (creating the VPC CA on first use); writes ca.pem, gateway.pem, gateway.key.
    GatewayCert {
        #[arg(long, env = "TESSERA_OWNER_DATABASE_URL", default_value = DEV_OWNER_URL)]
        owner_url: String,
        /// DNS names or addresses workers dial (repeatable).
        #[arg(long = "name", required = true)]
        names: Vec<String>,
        #[arg(long)]
        out: PathBuf,
    },
    /// Register a tenant's pool and issue its first certificate; writes ca.pem, worker.pem, worker.key.
    CreatePool {
        #[arg(long, env = "TESSERA_OWNER_DATABASE_URL", default_value = DEV_OWNER_URL)]
        owner_url: String,
        #[arg(long)]
        tenant: uuid::Uuid,
        #[arg(long)]
        name: String,
        #[arg(long)]
        region: Option<String>,
        #[arg(long, default_value_t = 90)]
        days: i64,
        #[arg(long)]
        out: PathBuf,
    },
    /// Issue a pool a new certificate next to its current ones; `--revoke-others` once workers use it.
    RotateCert {
        #[arg(long, env = "TESSERA_OWNER_DATABASE_URL", default_value = DEV_OWNER_URL)]
        owner_url: String,
        #[arg(long)]
        pool: uuid::Uuid,
        #[arg(long)]
        revoke_others: bool,
        #[arg(long, default_value_t = 90)]
        days: i64,
        #[arg(long)]
        out: PathBuf,
    },
    /// Revoke a pool: its workers' streams close and every certificate of it is refused.
    RevokePool {
        #[arg(long, env = "TESSERA_OWNER_DATABASE_URL", default_value = DEV_OWNER_URL)]
        owner_url: String,
        #[arg(long)]
        pool: uuid::Uuid,
    },
    /// Revoke one pool certificate.
    RevokeCert {
        #[arg(long, env = "TESSERA_OWNER_DATABASE_URL", default_value = DEV_OWNER_URL)]
        owner_url: String,
        #[arg(long)]
        cert: uuid::Uuid,
    },
}

/// Write a pool's or the gateway's PEM files into `out`.
fn write_pems(out: &std::path::Path, ca: &str, name: &str, cert: &tessera_vpc::pki::Issued) -> anyhow::Result<()> {
    std::fs::create_dir_all(out)?;
    std::fs::write(out.join("ca.pem"), ca)?;
    std::fs::write(out.join(format!("{name}.pem")), &cert.cert_pem)?;
    std::fs::write(out.join(format!("{name}.key")), cert.key_pem.as_bytes())?;
    Ok(())
}

async fn run_vpc_admin(cmd: VpcCmd) -> anyhow::Result<()> {
    match cmd {
        VpcCmd::GatewayCert { owner_url, names, out } => {
            let (keys, pool) = (key_wrapper()?, owner_pool(&owner_url).await?);
            let (ca, cert) = tessera_api::vpc::issue_gateway_cert(&pool, &keys, names).await?;
            write_pems(&out, &ca, "gateway", &cert)?;
            println!("gateway certificate {} written to {} (until {})", cert.serial, out.display(), cert.not_after);
        }
        VpcCmd::CreatePool { owner_url, tenant, name, region, days, out } => {
            let (keys, pool) = (key_wrapper()?, owner_pool(&owner_url).await?);
            let p = tessera_api::vpc::create_pool(&pool, &keys, tenant, &name, region.as_deref(), time::Duration::days(days)).await?;
            write_pems(&out, &p.ca_pem, "worker", &p.cert)?;
            println!("VPC pool {} created; certificate {} written to {} (key shown nowhere else)", p.pool.id, p.cert.serial, out.display());
        }
        VpcCmd::RotateCert { owner_url, pool: id, revoke_others, days, out } => {
            let (keys, pool) = (key_wrapper()?, owner_pool(&owner_url).await?);
            let p = tessera_api::vpc::rotate_cert(&pool, &keys, id, revoke_others, time::Duration::days(days)).await?;
            write_pems(&out, &p.ca_pem, "worker", &p.cert)?;
            println!("pool {id}: certificate {} written to {}{}", p.cert.serial, out.display(), if revoke_others { "; older ones revoked" } else { "" });
        }
        VpcCmd::RevokePool { owner_url, pool: id } => {
            let mut c = owner_pool(&owner_url).await?.acquire().await?;
            let done = tessera_db::vpc::revoke_pool(&mut c, id).await?;
            println!("VPC pool {id}: {}", if done { "revoked" } else { "not found or already revoked" });
        }
        VpcCmd::RevokeCert { owner_url, cert } => {
            let mut c = owner_pool(&owner_url).await?.acquire().await?;
            let done = tessera_db::vpc::revoke_cert(&mut c, cert).await?;
            println!("VPC certificate {cert}: {}", if done { "revoked" } else { "not found or already revoked" });
        }
    }
    Ok(())
}

#[derive(Subcommand)]
enum IncidentCmd {
    /// Declare an incident on the status page.
    Create {
        #[arg(long, env = "TESSERA_DATABASE_URL", default_value = DEV_APP_URL)]
        database_url: String,
        #[arg(long)]
        title: String,
        /// none, minor, major or critical.
        #[arg(long)]
        impact: String,
        /// Affected components (api, database, jobs, webhooks, watch_folders).
        #[arg(long = "component")]
        components: Vec<String>,
        #[arg(long, default_value = "investigating")]
        status: String,
        #[arg(long)]
        message: String,
    },
    /// Post an update; `--status resolved` resolves it.
    Update {
        #[arg(long, env = "TESSERA_DATABASE_URL", default_value = DEV_APP_URL)]
        database_url: String,
        #[arg(long)]
        id: uuid::Uuid,
        #[arg(long)]
        status: String,
        #[arg(long)]
        message: String,
        #[arg(long)]
        impact: Option<String>,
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
        "TESSERA_MASTER_KEYS",
        "TESSERA_MASTER_KEY_ID",
        "TESSERA_EDGE_KEYS_PREVIOUS",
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
        "TESSERA_METRICS_KEY",
        "TESSERA_OPS_KEY",
        "TESSERA_NODE_ID",
        // Phase 5: live ingest URLs and workers.
        "TESSERA_LIVE_SRT_URL", "TESSERA_LIVE_RTMP_URL", "TESSERA_LIVE_WHIP_URL", "TESSERA_LIVE_ENCODER",
        // Phase 4: the AI index's local models.
        "TESSERA_AI_WHISPER_URL", "TESSERA_AI_WHISPER_MODEL", "TESSERA_ASR_CMD", "TESSERA_ASR_MODEL", "TESSERA_AI_EMBED_URL", "TESSERA_AI_EMBED_MODEL",
        "TESSERA_AI_EMBED_QUERY_PREFIX", "TESSERA_AI_CLIP_URL", "TESSERA_AI_CLIP_MODEL", "TESSERA_AI_LLM_URL", "TESSERA_AI_LLM_MODEL",
        "TESSERA_AI_FRAME_INTERVAL_S", "TESSERA_AI_CACHE_MB",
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

/// `TESSERA_MASTER_KEY`, or during a rotation the keyring of `TESSERA_MASTER_KEYS`
/// with `TESSERA_MASTER_KEY_ID` active.
fn key_wrapper() -> anyhow::Result<KeyWrapper> {
    KeyWrapper::from_env()?.context("TESSERA_MASTER_KEY is not set (run `tessera-api admin gen-master-key --save`)")
}

/// Earlier edge keys still verifying (`TESSERA_EDGE_KEYS_PREVIOUS`, comma-separated).
fn edge_keys_previous() -> Vec<Vec<u8>> {
    std::env::var("TESSERA_EDGE_KEYS_PREVIOUS")
        .unwrap_or_default()
        .split(',')
        .map(str::trim)
        .filter(|k| !k.is_empty())
        .map(|k| k.as_bytes().to_vec())
        .collect()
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
                // In the API process: the control plane holds the master key anyway.
                creds: keys.clone().into(),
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
            vpc_listen,
            vpc_tls_cert,
            vpc_tls_key,
            vpc_client_ca,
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
            // Tenants' storage endpoints: public addresses only at connect time too
            // (DNS rebinding), except in development.
            tessera_connector::egress::guard_storage(!dev);
            let config = ApiConfig {
                dev_mode: dev,
                edge_key: edge_key()?,
                edge_keys_previous: edge_keys_previous(),
                edge_base_url: edge_base,
                cdn,
                google,
                stripe: tessera_api::billing::StripeConfig::from_env(),
                // ClickHouse down at boot does not keep the API down (week 34 chaos).
                analytics: match tessera_analytics::ClickHouse::from_env()? {
                    Some(ch) => {
                        let a = tessera_analytics::Analytics::start_background(ch, Default::default(), std::time::Duration::from_secs(30));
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
                // Week 35: Prometheus scrapes /_metrics with this key; operators post
                // status page incidents with TESSERA_OPS_KEY.
                metrics_key: std::env::var("TESSERA_METRICS_KEY").ok().filter(|k| !k.is_empty()).map(tessera_core::SecretString::new),
                ops_key: std::env::var("TESSERA_OPS_KEY").ok().filter(|k| !k.is_empty()).map(tessera_core::SecretString::new),
                p2p: tessera_api::p2p::P2pConfig::from_env(),
                // Phase 5: TESSERA_DRM_CPIX_URL (vendor keys; else local) and the vendors' license URLs.
                drm: tessera_drm::DrmConfig::from_env().map_err(anyhow::Error::msg)?,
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
            if vpc_listen != "none" {
                let read = |p: Option<PathBuf>, k: &str| -> anyhow::Result<String> {
                    let p = p.with_context(|| format!("{k} is required with TESSERA_VPC_LISTEN"))?;
                    std::fs::read_to_string(&p).with_context(|| format!("{k} {}", p.display()))
                };
                let tls = tessera_vpc::tls::server_config(
                    &read(vpc_tls_cert, "TESSERA_VPC_TLS_CERT")?,
                    &read(vpc_tls_key, "TESSERA_VPC_TLS_KEY")?,
                    &read(vpc_client_ca, "TESSERA_VPC_CLIENT_CA")?,
                )?;
                let listener = tokio::net::TcpListener::bind(vpc_listen.parse::<SocketAddr>()?).await?;
                tracing::info!(addr = %vpc_listen, "customer-VPC gateway listening (mTLS)");
                let gateway = tessera_vpc::Gateway::new(db.clone());
                tokio::spawn(async move {
                    if let Err(e) = gateway.serve(listener, tls).await {
                        tracing::error!(error = %e, "VPC gateway stopped");
                    }
                });
                // Temporal: this process runs the steps of VPC tenants' workflows (their media goes to the stream).
                #[cfg(feature = "temporal")]
                if engine == "temporal" {
                    let deps = std::sync::Arc::new(Deps {
                        db: db.clone(),
                        creds: keys.clone().into(),
                        probe: ProbeCommand { ffprobe: ffprobe.clone(), ..Default::default() },
                        proxy: ProxyConfig::default(),
                        worker_id: format!("api-vpc-{}", std::process::id()),
                        media: media.clone(),
                        region: None,
                    });
                    let (url, queue) = (temporal_url.parse()?, tessera_workflow::vpc::vpc_queue(&task_queue));
                    // The Temporal worker's future is not Send: it gets its own thread and runtime.
                    std::thread::spawn(move || {
                        let rt = tokio::runtime::Builder::new_multi_thread().enable_all().build().expect("runtime");
                        if let Err(e) = rt.block_on(tessera_workflow::temporal::run_worker(deps, url, "default", &queue)) {
                            tracing::error!(error = %e, "VPC task-queue worker stopped");
                        }
                    });
                }
            }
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
            // Status page: component and SLI samples (TESSERA_STATUS_SAMPLE_EVERY_S, default 60).
            let sample_every = std::env::var("TESSERA_STATUS_SAMPLE_EVERY_S").ok().and_then(|v| v.parse().ok()).unwrap_or(60u64).max(5);
            tokio::spawn(tessera_api::status::background(state.clone(), std::time::Duration::from_secs(sample_every)));
            let listener = tokio::net::TcpListener::bind(listen).await?;
            tracing::info!(%listen, "tessera-api listening");
            // Peer addresses feed the sign-up and login limits.
            axum::serve(listener, router(state).into_make_service_with_connect_info::<SocketAddr>())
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
        Cmd::Live { database_url, dev, srt_listen, rtmp_listen, whip_listen, ffmpeg, encoder, preset, max_sessions } => {
            let keys = key_wrapper()?;
            let db = Db::connect(&database_url, 16).await.context("connecting to Postgres as tessera_app")?;
            tessera_connector::egress::guard_storage(!dev);
            let config = ApiConfig {
                dev_mode: dev,
                edge_key: edge_key()?,
                regions: tessera_core::region::Regions::from_env().map_err(anyhow::Error::msg)?,
                shields: tessera_api::ShieldCluster::parse_map(&std::env::var("TESSERA_SHIELDS").unwrap_or_default(), std::env::var("TESSERA_SHIELD_KEY").ok())
                    .map_err(anyhow::Error::msg)?,
                ..Default::default()
            };
            let node = config.node_id.clone();
            let state = AppState::new(db, keys, config, None);
            let addr = |s: &str| -> anyhow::Result<Option<SocketAddr>> { if s == "none" { Ok(None) } else { Ok(Some(s.parse()?)) } };
            let cfg = tessera_api::live::worker::WorkerConfig {
                srt: addr(&srt_listen)?,
                rtmp: addr(&rtmp_listen)?,
                whip: addr(&whip_listen)?,
                ffmpeg,
                encoder: tessera_live::Encoder { name: encoder, preset },
                max_sessions,
                node,
                ..Default::default()
            };
            let _running = tessera_api::live::worker::start(state, cfg).await?;
            let _ = tokio::signal::ctrl_c().await;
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
            let report = match connection {
                Some(c) => tessera_workflow::recovery::rebuild_d0(&db, &keys, tenant, c, apply).await?,
                None => tessera_workflow::recovery::rebuild_tenant(&db, &keys, tenant, apply).await?,
            };
            println!("{}", serde_json::to_string_pretty(&report)?);
        }
        Cmd::Admin(AdminCmd::GaCheck { database_url, json, sign_off, acks }) => {
            use tessera_db::sqlx::Connection;
            let mut c = tessera_db::sqlx::PgConnection::connect(&database_url).await?;
            let oncall = match std::env::var("TESSERA_ONCALL_FILE") {
                Ok(p) => std::fs::read_to_string(&p).with_context(|| format!("TESSERA_ONCALL_FILE {p}"))?,
                Err(_) => tessera_api::readiness::ONCALL_TEMPLATE.to_string(),
            };
            let env = |k: &str| std::env::var(k).ok();
            let checks = tessera_api::readiness::review(&mut c, &tessera_api::readiness::Inputs { env: &env, oncall }).await;
            if json {
                println!("{}", serde_json::to_string_pretty(&serde_json::json!({"summary": tessera_api::readiness::summary(&checks), "checks": checks}))?);
            } else {
                print!("{}", tessera_api::readiness::render(&checks));
                println!("{}", tessera_api::readiness::summary(&checks));
            }
            if let Some(by) = sign_off {
                let id = tessera_api::readiness::sign_off(&mut c, &checks, &by, &acks).await?;
                println!("GA checklist signed off by {by} ({id})");
            } else if checks.iter().any(|c| c.status == tessera_api::readiness::Status::Fail) {
                std::process::exit(1);
            }
        }
        Cmd::Admin(AdminCmd::Incident(cmd)) => {
            let (database_url, errors) = match &cmd {
                IncidentCmd::Create { database_url, title, impact, components, status, message } => {
                    (database_url, tessera_api::incidents::validate(Some(title), Some(impact), status, components, message))
                }
                IncidentCmd::Update { database_url, status, message, impact, .. } => {
                    (database_url, tessera_api::incidents::validate(None, impact.as_deref(), status, &[], message))
                }
            };
            if let Some(e) = errors.first() {
                anyhow::bail!("{}: {}", e.field, e.message);
            }
            let db = Db::connect(database_url, 2).await?;
            let mut c = db.pool().acquire().await?;
            let row = match cmd {
                IncidentCmd::Create { title, impact, components, status, message, .. } => {
                    tessera_db::status::create_incident(&mut c, tessera_core::ids::new_id(), &title, &impact, &status, &components, &message).await?
                }
                IncidentCmd::Update { id, status, message, impact, .. } => tessera_db::status::update_incident(&mut c, id, &status, impact.as_deref(), &message)
                    .await?
                    .ok_or_else(|| anyhow::anyhow!("no incident {id}"))?,
            };
            println!("incident {} {} ({})", row.id, row.status, row.impact);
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
        Cmd::Admin(AdminCmd::RewrapDeks { owner_url }) => {
            let keys = key_wrapper()?;
            let pool = owner_pool(&owner_url).await?;
            let report = rotation::rewrap_deks(&pool, &keys).await?;
            println!("{}", serde_json::to_string_pretty(&report)?);
            if !report.unreadable.is_empty() {
                anyhow::bail!("{} tenants are wrapped under keys this process does not have", report.unreadable.len());
            }
        }
        Cmd::Admin(AdminCmd::RotateTenantDek { database_url, tenant }) => {
            let keys = key_wrapper()?;
            let db = Db::connect(&database_url, 2).await?;
            let report = rotation::rotate_tenant_dek(&db, &keys, tenant)
                .await
                .map_err(|p| anyhow::anyhow!("{}: {}", p.code, p.detail.unwrap_or_default()))?;
            println!("{}", serde_json::to_string_pretty(&report)?);
        }
        Cmd::Admin(AdminCmd::CreateWorker { owner_url, name, region }) => {
            let keys = key_wrapper()?;
            let pool = owner_pool(&owner_url).await?;
            let (id, token) = rotation::create_worker(&pool, &keys, &name, region.as_deref()).await?;
            println!("worker {id} created");
            println!("TESSERA_WORKER_TOKEN={}  (shown once)", token.expose());
        }
        Cmd::Admin(AdminCmd::RevokeWorker { owner_url, id }) => {
            let pool = owner_pool(&owner_url).await?;
            let mut c = pool.acquire().await?;
            let revoked = tessera_db::workers::revoke(&mut c, id).await?;
            println!("worker {id}: {}", if revoked { "revoked" } else { "not found or already revoked" });
        }
        Cmd::Admin(AdminCmd::Feature { owner_url, tenant, feature, off }) => {
            let f = tessera_core::features::Feature::parse(&feature)
                .ok_or_else(|| anyhow::anyhow!("unknown feature {feature:?}: vpc_workers, ai_index, semantic_clips, p2p, hdr, per_title, drm or live"))?;
            let pool = owner_pool(&owner_url).await?;
            let mut c = pool.acquire().await?;
            tessera_db::features::set(&mut c, tenant, f, !off).await?;
            println!("{} {} for tenant {tenant}", f.as_str(), if off { "off" } else { "on" });
        }
        Cmd::Admin(AdminCmd::Vpc(cmd)) => run_vpc_admin(cmd).await?,
        Cmd::Admin(AdminCmd::CreateTenant {
            owner_url,
            name,
            id,
            save,
        }) => {
            let keys = key_wrapper()?;
            let pool = owner_pool(&owner_url).await?;
            let t = admin::create_tenant_with_id(&pool, &keys, id.unwrap_or_else(tessera_core::ids::new_id), &name).await?;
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
