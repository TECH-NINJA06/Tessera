//! `tessera-agent`: serve folders on a NAS, disk or server to Tessera with no inbound
//! ports (spec: "Local agent (Tier C)").
//!
//! The agent dials *out* to a Tessera relay over QUIC (UDP 4433 by default) and keeps
//! that tunnel open; Tessera's workers reach the exported folders through it. Nothing
//! listens on the machine, so there is no port forwarding, firewall rule or public
//! address to set up: if the machine can reach the internet, it works behind NAT.
//!
//! # Setup
//!
//! 1. Create a connection: `POST /v1/connections {"name": "nas", "provider": "agent"}`.
//!    The response carries `enrollment_token` (`tsa_...`), shown once
//!    (`POST /v1/connections/{id}/agent-token` issues a new one and revokes the old).
//! 2. Run the agent with the token, the relay and the folders to export, read-only by
//!    default. Register files as `<root name>/<path inside it>`.
//! 3. Export one writable folder named after the connection's `root` (`tessera` unless
//!    set): finished renditions are written back there, one folder per asset, so the
//!    canonical copy is yours. Without it the only copy of the renditions is in your streaming bucket.
//!
//! # Binary (Linux, macOS, Windows, NAS shells)
//!
//! ```text
//! tessera-agent --relay relay.eu-west.tessera.example:4433 \
//!     --root media=/volume1/video --root-rw tessera=/volume1/tessera \
//!     --token-file /etc/tessera-agent/token
//! ```
//!
//! Or put the same settings in `agent.toml` (see [`tessera_agent::config`]) and run
//! `tessera-agent --config agent.toml`. Run it as a service (systemd, launchd, a
//! Windows service wrapper, Synology Task Scheduler "at boot") as a user that can
//! read the exported folders (and write the writable one) and nothing else.
//!
//! # Docker (Synology, QNAP, Unraid, TrueNAS)
//!
//! ```text
//! docker run -d --restart unless-stopped --name tessera-agent \
//!     -v /volume1/video:/media:ro -v /volume1/tessera:/out \
//!     -e TESSERA_AGENT_RELAY=relay.eu-west.tessera.example:4433 \
//!     -e TESSERA_AGENT_TOKEN=tsa_... \
//!     -e TESSERA_AGENT_ROOT=media=/media -e TESSERA_AGENT_ROOT_RW=tessera=/out \
//!     tessera/agent
//! ```
//!
//! Mount the media read-only; no `-p` flag is needed because nothing listens. The
//! agent reconnects by itself after sleep, network changes and relay restarts.

use std::path::PathBuf;
use std::time::Duration;

use clap::Parser;
use tessera_agent::config::{FileConfig, host_of, parse_root};
use tessera_agent::tls::{Trust, client_config};
use tessera_agent::{Agent, AgentOptions, Roots};
use tessera_core::SecretString;

/// Serve local folders to Tessera over an outbound QUIC tunnel (no inbound ports).
#[derive(Parser, Debug)]
#[command(name = "tessera-agent", version, after_help = "Example: tessera-agent --relay relay.example:4433 --root media=/volume1/video --token-file token")]
struct Args {
    /// TOML configuration file (`relay`, `token`/`token_file`, `pin_sha256`/`ca_cert`, `[[root]]`).
    #[arg(long, env = "TESSERA_AGENT_CONFIG")]
    config: Option<PathBuf>,
    /// Relay address, `host:port`.
    #[arg(long, env = "TESSERA_AGENT_RELAY")]
    relay: Option<String>,
    /// TLS name of the relay (default: the relay's host).
    #[arg(long, env = "TESSERA_AGENT_SERVER_NAME")]
    server_name: Option<String>,
    /// Enrollment token (`tsa_...`). Prefer `--token-file` or the environment.
    #[arg(long, env = "TESSERA_AGENT_TOKEN", hide_env_values = true)]
    token: Option<String>,
    /// File holding the enrollment token.
    #[arg(long, env = "TESSERA_AGENT_TOKEN_FILE")]
    token_file: Option<PathBuf>,
    /// Trust only the relay certificate with this SHA-256 (hex of its DER).
    #[arg(long, env = "TESSERA_AGENT_PIN_SHA256")]
    pin_sha256: Option<String>,
    /// Trust relay certificates signed by the CA(s) in this PEM file.
    #[arg(long, env = "TESSERA_AGENT_CA_CERT")]
    ca_cert: Option<PathBuf>,
    /// Export a folder read-only: `NAME=PATH` (repeatable).
    #[arg(long = "root", env = "TESSERA_AGENT_ROOT", value_name = "NAME=PATH")]
    roots: Vec<String>,
    /// Export a folder that write-back may also write to: `NAME=PATH` (repeatable).
    #[arg(long = "root-rw", env = "TESSERA_AGENT_ROOT_RW", value_name = "NAME=PATH")]
    roots_rw: Vec<String>,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()))
        .init();
    let a = Args::parse();
    let file = match &a.config {
        Some(p) => FileConfig::load(p)?,
        None => FileConfig::default(),
    };
    let relay = a.relay.or(file.relay).ok_or_else(|| anyhow::anyhow!("no relay: pass --relay or set `relay` in the config"))?;
    let token = match (a.token, a.token_file.or(file.token_file), file.token) {
        (Some(t), _, _) => SecretString::new(t),
        (None, Some(p), _) => SecretString::new(std::fs::read_to_string(&p).map_err(|e| anyhow::anyhow!("{}: {e}", p.display()))?.trim()),
        (None, None, Some(t)) => t,
        _ => anyhow::bail!("no enrollment token: pass --token-file or set TESSERA_AGENT_TOKEN"),
    };
    let trust = match (a.pin_sha256.or(file.pin_sha256), a.ca_cert.or(file.ca_cert)) {
        (Some(pin), _) => Trust::Pin(pin),
        (None, Some(ca)) => Trust::Ca(ca),
        (None, None) => Trust::WebPki,
    };
    let mut roots = file.roots;
    for r in &a.roots {
        roots.push(parse_root(r, true).map_err(|e| anyhow::anyhow!("--root {r}: {e}"))?);
    }
    for r in &a.roots_rw {
        roots.push(parse_root(r, false).map_err(|e| anyhow::anyhow!("--root-rw {r}: {e}"))?);
    }
    let roots = Roots::new(&roots).map_err(anyhow::Error::msg)?;
    let server_name = a.server_name.or(file.server_name).unwrap_or_else(|| host_of(&relay));
    let mut opts = AgentOptions::new(relay, server_name, token, client_config(&trust)?, roots);
    opts.backoff_max = Duration::from_secs(60);
    let agent = Agent::new(opts)?;
    tracing::info!(version = env!("CARGO_PKG_VERSION"), "tessera-agent starting");
    tokio::select! {
        _ = agent.run() => {}
        _ = tokio::signal::ctrl_c() => tracing::info!("stopping"),
    }
    Ok(())
}
