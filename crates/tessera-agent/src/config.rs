//! The agent's configuration file (TOML). Every setting can also come from the
//! command line or the environment (see `tessera-agent --help`); those win.
//!
//! ```toml
//! relay = "relay.eu-west.tessera.example:4433"
//! # Trust: pin the relay's certificate, or name a CA file; default: public CAs.
//! pin_sha256 = "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08"
//! # The enrollment token from POST /v1/connections (or token = "tsa_...").
//! token_file = "/etc/tessera-agent/token"
//!
//! [[root]]
//! name = "media"
//! path = "/volume1/video"
//! read_only = true
//!
//! # Finished renditions are written back here (the connection's `root`).
//! [[root]]
//! name = "tessera"
//! path = "/volume1/tessera"
//! read_only = false
//! ```

use std::path::{Path, PathBuf};

use serde::Deserialize;
use tessera_core::SecretString;

use crate::roots::RootConfig;

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FileConfig {
    pub relay: Option<String>,
    pub server_name: Option<String>,
    pub token: Option<SecretString>,
    pub token_file: Option<PathBuf>,
    pub pin_sha256: Option<String>,
    pub ca_cert: Option<PathBuf>,
    #[serde(default, rename = "root")]
    pub roots: Vec<RootConfig>,
}

impl FileConfig {
    pub fn load(path: &Path) -> anyhow::Result<FileConfig> {
        let text = std::fs::read_to_string(path).map_err(|e| anyhow::anyhow!("{}: {e}", path.display()))?;
        Self::parse(&text)
    }

    pub fn parse(text: &str) -> anyhow::Result<FileConfig> {
        Ok(toml::from_str(text)?)
    }
}

/// `NAME=PATH` (command line and `TESSERA_AGENT_ROOT`).
pub fn parse_root(s: &str, read_only: bool) -> Result<RootConfig, String> {
    let (name, path) = s.split_once('=').ok_or("expected NAME=PATH")?;
    Ok(RootConfig { name: name.trim().into(), path: PathBuf::from(path.trim()), read_only })
}

/// The host part of `host:port` (the default TLS server name).
pub fn host_of(relay: &str) -> String {
    let h = relay.rsplit_once(':').map_or(relay, |(h, _)| h);
    h.trim_start_matches('[').trim_end_matches(']').to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn file_and_flags_parse() {
        let c = FileConfig::parse(
            r#"
            relay = "relay.example:4433"
            token = "tsa_abc"
            [[root]]
            name = "media"
            path = "/volume1/video"
            [[root]]
            name = "out"
            path = "/volume1/tessera"
            read_only = false
            "#,
        )
        .unwrap();
        assert_eq!(c.relay.as_deref(), Some("relay.example:4433"));
        assert_eq!(c.token.unwrap().expose(), "tsa_abc");
        assert_eq!((c.roots[0].read_only, c.roots[1].read_only), (true, false));
        assert!(FileConfig::parse("relay = 1").is_err());
        assert!(FileConfig::parse("unknown = true").is_err());
        assert_eq!(parse_root("media=D:\\video", true).unwrap().path, PathBuf::from("D:\\video"));
        assert!(parse_root("nameless", true).is_err());
        assert_eq!(host_of("relay.example:4433"), "relay.example");
        assert_eq!(host_of("[::1]:4433"), "::1");
    }
}
