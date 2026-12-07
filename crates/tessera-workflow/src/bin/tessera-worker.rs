//! `tessera-worker`: a Temporal worker that runs Tessera's job graph.
//!
//! Reads the same configuration as the API (`TESSERA_DATABASE_URL`,
//! `TESSERA_MASTER_KEY`, also from `secrets.local.env`), plus `TESSERA_TEMPORAL_URL`.

use std::sync::Arc;

use anyhow::Context;
use clap::Parser;
use tessera_connector::config::{SECRETS_FILE, Secrets};
use tessera_core::vault::{KeyWrapper, MasterKey};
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
    #[arg(long, env = "TESSERA_DATABASE_URL", default_value = "postgres://tessera_app@127.0.0.1:55432/tessera")]
    database_url: String,
    #[arg(long, env = "TESSERA_FFPROBE", default_value = "ffprobe")]
    ffprobe: String,
}

fn main() -> anyhow::Result<()> {
    let secrets = Secrets::load(SECRETS_FILE)?;
    for key in ["TESSERA_MASTER_KEY", "TESSERA_DATABASE_URL", "TESSERA_TEMPORAL_URL"] {
        if std::env::var_os(key).is_none()
            && let Some(v) = secrets.get(key)
        {
            // SAFETY: before any thread exists.
            unsafe { std::env::set_var(key, v) };
        }
    }
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info,sqlx=warn".into()),
        )
        .init();
    let args = Args::parse();
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?
        .block_on(async move {
            let key = std::env::var("TESSERA_MASTER_KEY").context("TESSERA_MASTER_KEY is not set")?;
            let deps = Arc::new(Deps {
                db: Db::connect(&args.database_url, 16).await?,
                keys: KeyWrapper::Local(MasterKey::from_base64(&key)?),
                probe: ProbeCommand {
                    ffprobe: args.ffprobe,
                    ..Default::default()
                },
                proxy: ProxyConfig::default(),
                media: tessera_workflow::MediaConfig::default(),
                worker_id: format!(
                    "{}-{}",
                    std::env::var("COMPUTERNAME").or_else(|_| std::env::var("HOSTNAME")).unwrap_or_else(|_| "worker".into()),
                    std::process::id()
                ),
            });
            tracing::info!(temporal = %args.temporal_url, queue = temporal::TASK_QUEUE, "worker starting");
            temporal::run_worker(deps, args.temporal_url, &args.namespace).await
        })
}
