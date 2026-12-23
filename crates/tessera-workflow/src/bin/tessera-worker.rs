//! `tessera-worker`: a Temporal worker that runs Tessera's job graph.

use std::sync::Arc;

use anyhow::Context;
use clap::Parser;
use tessera_connector::config::{SECRETS_FILE, Secrets};
use tessera_core::vault::KeyWrapper;
use tessera_db::Db;
use tessera_encode::probe::ProbeCommand;
use tessera_rangeproxy::ProxyConfig;
use tessera_workflow::{Deps, temporal};

#[derive(Parser)]
#[command(name = "tessera-worker", about = "Tessera job worker (Temporal)")]
struct Args {
    #[arg(long, env = "TESSERA_TEMPORAL_URL", default_value = "http://127.0.0.1:7233")]
    temporal_url: url::Url,
    #[arg(long, env = "TESSERA_TEMPORAL_NAMESPACE", default_value = "default")]
    namespace: String,
    #[arg(long, env = "TESSERA_TEMPORAL_TASK_QUEUE", default_value = temporal::TASK_QUEUE)]
    task_queue: String,
    /// D1 scratch for encodes.
    #[arg(long, env = "TESSERA_SCRATCH_DIR")]
    scratch_dir: Option<std::path::PathBuf>,
    #[arg(long, env = "TESSERA_FFMPEG", default_value = "ffmpeg")]
    ffmpeg: String,
    #[arg(long, env = "TESSERA_CHUNK_PARALLELISM", default_value_t = 2)]
    chunk_parallelism: usize,
    #[arg(long, env = "TESSERA_DATABASE_URL", default_value = "postgres://tessera_app@127.0.0.1:55432/tessera")]
    database_url: String,
    #[arg(long, env = "TESSERA_FFPROBE", default_value = "ffprobe")]
    ffprobe: String,
    /// Serve Prometheus metrics (`GET /_metrics`) here (Phase 3 week 35). Scrapes
    /// send `Authorization: Bearer <TESSERA_METRICS_KEY>` when that is set.
    #[arg(long, env = "TESSERA_METRICS_LISTEN")]
    metrics_listen: Option<std::net::SocketAddr>,
    /// Customer-VPC mode: run in the customer's account, dial the Tessera gateway; no database, Temporal or master key.
    #[arg(long, env = "TESSERA_VPC")]
    vpc: bool,
    /// `host:port` of the Tessera VPC gateway.
    #[arg(long, env = "TESSERA_VPC_GATEWAY")]
    vpc_gateway: Option<String>,
    /// The name on the gateway's certificate (default: the gateway host).
    #[arg(long, env = "TESSERA_VPC_SERVER_NAME")]
    vpc_server_name: Option<String>,
    #[arg(long, env = "TESSERA_VPC_CA_FILE")]
    vpc_ca_file: Option<std::path::PathBuf>,
    #[arg(long, env = "TESSERA_VPC_CERT_FILE")]
    vpc_cert_file: Option<std::path::PathBuf>,
    #[arg(long, env = "TESSERA_VPC_KEY_FILE")]
    vpc_key_file: Option<std::path::PathBuf>,
    /// Jobs run at once.
    #[arg(long, env = "TESSERA_VPC_SLOTS", default_value_t = 1)]
    vpc_slots: usize,
}

/// Customer-VPC mode: the same image, outbound-only, with storage credentials local to the account.
async fn run_vpc(args: Args, region: Option<String>) -> anyhow::Result<()> {
    let need = |v: Option<std::path::PathBuf>, name: &str| -> anyhow::Result<String> {
        let p = v.with_context(|| format!("{name} is required with --vpc"))?;
        std::fs::read_to_string(&p).with_context(|| format!("{name} {}", p.display()))
    };
    let gateway = args.vpc_gateway.clone().context("TESSERA_VPC_GATEWAY is required with --vpc")?;
    let host = gateway.rsplit_once(':').map(|(h, _)| h.trim_matches(['[', ']']).to_string()).unwrap_or_else(|| gateway.clone());
    let name = format!("{}-{}", std::env::var("HOSTNAME").or_else(|_| std::env::var("COMPUTERNAME")).unwrap_or_else(|_| "vpc-worker".into()), std::process::id());
    let cfg = tessera_vpc::client::ClientConfig {
        server_name: args.vpc_server_name.clone().unwrap_or(host),
        gateway,
        ca_pem: need(args.vpc_ca_file.clone(), "TESSERA_VPC_CA_FILE")?,
        cert_pem: need(args.vpc_cert_file.clone(), "TESSERA_VPC_CERT_FILE")?,
        key_pem: tessera_core::SecretString::new(need(args.vpc_key_file.clone(), "TESSERA_VPC_KEY_FILE")?),
        worker_name: name.clone(),
        slots: args.vpc_slots.max(1),
        connections: vec![],
    };
    let creds = Arc::new(tessera_workflow::vpc::LocalCredentials::from_env());
    let deps = Arc::new(Deps {
        db: tessera_workflow::vpc::detached_db("postgres://no-database@127.0.0.1:9/none")?,
        creds: tessera_workflow::CredentialSource::Customer(creds.clone()),
        probe: ProbeCommand { ffprobe: args.ffprobe, ..Default::default() },
        proxy: ProxyConfig::default(),
        media: tessera_workflow::MediaConfig {
            ffmpeg: args.ffmpeg,
            scratch_dir: args.scratch_dir.unwrap_or_else(|| tessera_workflow::MediaConfig::default().scratch_dir),
            chunk_parallelism: args.chunk_parallelism,
            ..Default::default()
        },
        worker_id: name,
        region,
    });
    let (stop, rx) = tokio::sync::watch::channel(false);
    tokio::spawn(async move {
        let _ = tokio::signal::ctrl_c().await;
        let _ = stop.send(true);
    });
    tracing::info!(gateway = %cfg.gateway, "customer-VPC worker starting: outbound only, no database, no master key");
    tessera_workflow::vpc::run_worker(cfg, deps, creds, Arc::new(tessera_vpc::Tap::default()), rx).await;
    Ok(())
}

fn main() -> anyhow::Result<()> {
    let secrets = Secrets::load(SECRETS_FILE)?;
    for key in [
        "TESSERA_MASTER_KEY",
        "TESSERA_MASTER_KEYS",
        "TESSERA_MASTER_KEY_ID",
        "TESSERA_WORKER_TOKEN",
        "TESSERA_BROKER_URL",
        "TESSERA_DEV",
        "TESSERA_DATABASE_URL",
        "TESSERA_TEMPORAL_URL",
        "TESSERA_RELAY_URL",
        "TESSERA_RELAY_KEY",
        "TESSERA_REGION",
        "TESSERA_REGIONS",
        "TESSERA_METRICS_KEY",
        "TESSERA_METRICS_LISTEN",
    ] {
        if std::env::var_os(key).is_none()
            && let Some(v) = secrets.get(key)
        {
            // SAFETY: before any thread exists.
            unsafe { std::env::set_var(key, v) };
        }
    }
    let _telemetry = tessera_telemetry::init(
        "tessera-worker",
        tracing_subscriber::EnvFilter::new(tessera_connector::log_filter("info,sqlx=warn")),
    );
    let args = Args::parse();
    let regions = tessera_core::region::Regions::from_env().map_err(anyhow::Error::msg)?;
    let region = regions.local.clone();
    if let Some(addr) = args.metrics_listen {
        let key = std::env::var("TESSERA_METRICS_KEY").ok().filter(|k| !k.is_empty());
        if key.is_none() {
            tracing::warn!("TESSERA_METRICS_KEY is not set: /_metrics answers anyone who can reach it");
        }
        tessera_metrics::gauge(&tessera_metrics::catalog::BUILD_INFO, &["worker", env!("CARGO_PKG_VERSION")]).set(1.0);
        let bound = tessera_metrics::serve(addr, key)?;
        tracing::info!(%bound, "metrics listening");
    }
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?
        .block_on(async move {
            if args.vpc {
                return run_vpc(args, region).await;
            }
            let creds = match (std::env::var("TESSERA_WORKER_TOKEN").ok(), std::env::var("TESSERA_BROKER_URL").ok()) {
                (Some(token), Some(broker)) => {
                    let token = tessera_workflow::grants::WorkerToken::parse(&token).context("TESSERA_WORKER_TOKEN is not a worker token (twk_...)")?;
                    tracing::info!(worker = %token.id, "credentials from job-scoped grants; no master key in this process");
                    tessera_workflow::CredentialSource::Grants(Arc::new(tessera_workflow::grants::GrantClient::new(&broker, token)))
                }
                _ => {
                    let keys = KeyWrapper::from_env()?.context("set TESSERA_WORKER_TOKEN and TESSERA_BROKER_URL (or, single-node, TESSERA_MASTER_KEY)")?;
                    tracing::warn!("this worker holds the master key; give it a worker token instead (tessera-api admin create-worker)");
                    tessera_workflow::CredentialSource::Vault(keys)
                }
            };
            let dev = std::env::var("TESSERA_DEV").is_ok_and(|v| v == "1" || v.eq_ignore_ascii_case("true"));
            tessera_connector::egress::guard_storage(!dev);
            let deps = Arc::new(Deps {
                db: Db::connect(&args.database_url, 16).await?,
                creds,
                probe: ProbeCommand {
                    ffprobe: args.ffprobe,
                    ..Default::default()
                },
                proxy: ProxyConfig::default(),
                media: tessera_workflow::MediaConfig {
                    ffmpeg: args.ffmpeg,
                    scratch_dir: args
                        .scratch_dir
                        .unwrap_or_else(|| tessera_workflow::MediaConfig::default().scratch_dir),
                    chunk_parallelism: args.chunk_parallelism,
                    ..Default::default()
                },
                worker_id: format!(
                    "{}-{}",
                    std::env::var("COMPUTERNAME").or_else(|_| std::env::var("HOSTNAME")).unwrap_or_else(|_| "worker".into()),
                    std::process::id()
                ),
                region,
            });
            tracing::info!(temporal = %args.temporal_url, queue = %args.task_queue, region = ?deps.region, "worker starting");
            temporal::run_worker(deps, args.temporal_url, &args.namespace, &args.task_queue).await
        })
}
