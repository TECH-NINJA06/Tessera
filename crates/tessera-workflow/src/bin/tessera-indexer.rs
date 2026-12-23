//! `tessera-indexer`: the AI index's inference pool. Run it on a GPU machine beside the local model servers
//! (`TESSERA_AI_*`); it claims queued revisions and writes their indexes into the customer's storage.

use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use clap::Parser;
use tessera_connector::config::{SECRETS_FILE, Secrets};
use tessera_core::vault::KeyWrapper;
use tessera_db::Db;
use tessera_workflow::Deps;

#[derive(Parser)]
#[command(name = "tessera-indexer", about = "Tessera AI index worker")]
struct Args {
    #[arg(long, env = "TESSERA_DATABASE_URL", default_value = "postgres://tessera_app@127.0.0.1:55432/tessera")]
    database_url: String,
    #[arg(long, env = "TESSERA_SCRATCH_DIR")]
    scratch_dir: Option<std::path::PathBuf>,
    #[arg(long, env = "TESSERA_FFMPEG", default_value = "ffmpeg")]
    ffmpeg: String,
    /// Seconds between queue polls when idle.
    #[arg(long, default_value_t = 10)]
    poll_s: u64,
    /// Drain the queue once and exit.
    #[arg(long)]
    once: bool,
}

const FROM_SECRETS: &[&str] = &[
    "TESSERA_MASTER_KEY", "TESSERA_MASTER_KEYS", "TESSERA_MASTER_KEY_ID", "TESSERA_WORKER_TOKEN", "TESSERA_BROKER_URL", "TESSERA_DEV",
    "TESSERA_DATABASE_URL", "TESSERA_REGION", "TESSERA_REGIONS", "TESSERA_AI_WHISPER_URL", "TESSERA_AI_WHISPER_MODEL", "TESSERA_ASR_CMD",
    "TESSERA_ASR_MODEL", "TESSERA_AI_EMBED_URL", "TESSERA_AI_EMBED_MODEL", "TESSERA_AI_EMBED_QUERY_PREFIX", "TESSERA_AI_CLIP_URL",
    "TESSERA_AI_CLIP_MODEL", "TESSERA_AI_LLM_URL", "TESSERA_AI_LLM_MODEL", "TESSERA_AI_FRAME_INTERVAL_S",
];

fn main() -> anyhow::Result<()> {
    let secrets = Secrets::load(SECRETS_FILE)?;
    for key in FROM_SECRETS {
        if std::env::var_os(key).is_none()
            && let Some(v) = secrets.get(key)
        {
            // SAFETY: before any thread exists.
            unsafe { std::env::set_var(key, v) };
        }
    }
    let _telemetry = tessera_telemetry::init("tessera-indexer", tracing_subscriber::EnvFilter::new(tessera_connector::log_filter("info,sqlx=warn")));
    let args = Args::parse();
    let region = tessera_core::region::Regions::from_env().map_err(anyhow::Error::msg)?.local;
    tokio::runtime::Builder::new_multi_thread().enable_all().build()?.block_on(async move {
        let creds = match (std::env::var("TESSERA_WORKER_TOKEN").ok(), std::env::var("TESSERA_BROKER_URL").ok()) {
            (Some(token), Some(broker)) => {
                let token = tessera_workflow::grants::WorkerToken::parse(&token).context("TESSERA_WORKER_TOKEN is not a worker token (twk_...)")?;
                tessera_workflow::CredentialSource::Grants(Arc::new(tessera_workflow::grants::GrantClient::new(&broker, token)))
            }
            _ => tessera_workflow::CredentialSource::Vault(KeyWrapper::from_env()?.context("set TESSERA_WORKER_TOKEN and TESSERA_BROKER_URL, or TESSERA_MASTER_KEY")?),
        };
        let dev = std::env::var("TESSERA_DEV").is_ok_and(|v| v == "1" || v.eq_ignore_ascii_case("true"));
        tessera_connector::egress::guard_storage(!dev);
        let mut media = tessera_workflow::MediaConfig { ffmpeg: args.ffmpeg, ..Default::default() };
        if let Some(d) = args.scratch_dir {
            media.scratch_dir = d;
        }
        tracing::info!(models = ?media.ai, "indexer starting");
        let deps = Deps {
            db: Db::connect(&args.database_url, 4).await?,
            creds,
            probe: Default::default(),
            proxy: Default::default(),
            worker_id: format!("indexer-{}", std::process::id()),
            media,
            region,
        };
        loop {
            match tessera_workflow::index::run(&deps, None).await {
                Ok(r) if r.claimed > 0 => {
                    tracing::info!(ready = r.ready, requeued = r.requeued, failed = r.failed, media_s = r.media_s, elapsed_s = r.elapsed_s, "index batch");
                    continue;
                }
                Ok(_) if args.once => return Ok(()),
                Ok(_) => {}
                Err(e) => tracing::warn!(error = %e, "index queue not read"),
            }
            tokio::time::sleep(Duration::from_secs(args.poll_s)).await;
        }
    })
}
