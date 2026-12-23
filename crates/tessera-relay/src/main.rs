//! `tessera-relay`: a regional relay. Accepts local agents' QUIC tunnels on UDP and serves Tessera's workers on an
//! internal HTTP port (keep it on a private network).

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use clap::Parser;
use tessera_agent::tls::{fingerprint, load_certs, load_key, server_config};
use tessera_core::SecretString;
use tessera_relay::tracker::{DbEpochs, Tracker, TrackerConfig};
use tessera_relay::{DbDirectory, Relay, RelayConfig};

#[derive(Parser, Debug)]
#[command(name = "tessera-relay", version, about = "Tessera regional relay for local agents (Tier C)")]
struct Args {
    /// UDP address agents dial (QUIC).
    #[arg(long, env = "TESSERA_RELAY_LISTEN", default_value = "0.0.0.0:4433")]
    listen: SocketAddr,
    /// TCP address of the internal HTTP API for workers.
    #[arg(long, env = "TESSERA_RELAY_HTTP", default_value = "127.0.0.1:7400")]
    http: SocketAddr,
    /// PEM certificate chain the relay presents to agents.
    #[arg(long, env = "TESSERA_RELAY_CERT")]
    cert: PathBuf,
    /// PEM private key of that certificate.
    #[arg(long = "key", env = "TESSERA_RELAY_TLS_KEY")]
    tls_key: PathBuf,
    /// Name of this relay (its region), recorded with each agent session.
    #[arg(long, env = "TESSERA_RELAY_NAME", default_value = "local")]
    name: String,
    /// Heartbeat period asked of agents, in seconds.
    #[arg(long, env = "TESSERA_RELAY_HEARTBEAT_S", default_value_t = 15)]
    heartbeat_s: u64,
    /// D0 (as `tessera_app`).
    #[arg(long, env = "TESSERA_DATABASE_URL", hide_env_values = true)]
    database_url: String,
    /// Public TCP address of the P2P tracker (WebSocket, behind a TLS terminator); needs TESSERA_P2P_KEY.
    #[arg(long, env = "TESSERA_TRACKER_LISTEN")]
    tracker: Option<SocketAddr>,
    /// Trust X-Forwarded-For for the tracker's per-address cap.
    #[arg(long, env = "TESSERA_TRACKER_TRUST_FORWARDED")]
    tracker_trust_forwarded: bool,
    /// Prometheus metrics address (Bearer TESSERA_METRICS_KEY).
    #[arg(long, env = "TESSERA_RELAY_METRICS")]
    metrics: Option<SocketAddr>,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()))
        .init();
    let a = Args::parse();
    let key = std::env::var("TESSERA_RELAY_KEY")
        .ok()
        .filter(|k| k.len() >= 32)
        .ok_or_else(|| anyhow::anyhow!("set TESSERA_RELAY_KEY (32+ characters)"))?;
    let chain = load_certs(&a.cert)?;
    tracing::info!(pin_sha256 = %fingerprint(&chain[0]), "relay certificate");
    let db = tessera_db::Db::connect(&a.database_url, 8).await?;
    let relay = Relay::bind(
        RelayConfig {
            listen: a.listen,
            tls: server_config(chain, load_key(&a.tls_key)?)?,
            name: a.name,
            heartbeat: Duration::from_secs(a.heartbeat_s.max(1)),
            key: SecretString::new(key),
        },
        Arc::new(DbDirectory { db: db.clone() }),
    )?;
    // Rotation: earlier keys still accepted (TESSERA_RELAY_KEYS_PREVIOUS, comma-separated).
    let previous: Vec<SecretString> = std::env::var("TESSERA_RELAY_KEYS_PREVIOUS")
        .unwrap_or_default()
        .split(',')
        .map(str::trim)
        .filter(|k| !k.is_empty())
        .map(SecretString::new)
        .collect();
    if !previous.is_empty() {
        tracing::info!(count = previous.len(), "previous relay keys accepted until removed");
    }
    relay.accept_previous_keys(previous);
    if let Some(addr) = a.metrics {
        let at = tessera_metrics::serve(addr, std::env::var("TESSERA_METRICS_KEY").ok().filter(|k| !k.is_empty()))?;
        tracing::info!(%at, "metrics listening");
    }
    if let Some(addr) = a.tracker {
        let keys: Vec<Vec<u8>> = std::iter::once(std::env::var("TESSERA_P2P_KEY").unwrap_or_default())
            .chain(std::env::var("TESSERA_P2P_KEYS_PREVIOUS").unwrap_or_default().split(',').map(|k| k.trim().to_string()))
            .filter(|k| !k.is_empty())
            .map(String::into_bytes)
            .collect();
        if keys.first().is_none_or(|k| k.len() < 32) {
            anyhow::bail!("the tracker needs TESSERA_P2P_KEY (32+ characters, the API's too)");
        }
        let cfg = TrackerConfig { keys, trust_forwarded: a.tracker_trust_forwarded, ..Default::default() };
        let tracker = Tracker::new(cfg, Arc::new(DbEpochs { db: db.clone() }));
        let listener = tokio::net::TcpListener::bind(addr).await?;
        tracing::info!(%addr, "P2P tracker listening");
        tokio::spawn(async move {
            if let Err(e) = tessera_relay::tracker::serve(listener, tracker).await {
                tracing::error!(error = %e, "tracker stopped");
            }
        });
    }
    tracing::info!(quic = %relay.quic_addr(), http = %a.http, "relay listening");
    let listener = tokio::net::TcpListener::bind(a.http).await?;
    axum::serve(listener, tessera_relay::http::router(relay))
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await?;
    Ok(())
}
