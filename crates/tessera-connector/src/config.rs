//! Connection configuration.
//!
//! Connections are described in a TOML file (by convention `connections.local.toml`,
//! which is gitignored). Option values may reference environment variables as
//! `${NAME}` so that secrets never live in the file itself.
//!
//! ```toml
//! [connections.r2]
//! scheme = "s3"
//! [connections.r2.options]
//! bucket = "my-bucket"
//! endpoint = "https://<account>.r2.cloudflarestorage.com"
//! region = "auto"
//! access_key_id = "${R2_ACCESS_KEY_ID}"
//! secret_access_key = "${R2_SECRET_ACCESS_KEY}"
//! root = "/tessera"
//! ```

use std::collections::BTreeMap;
use std::path::Path;

use serde::{Deserialize, Serialize};

use crate::quota::QuotaConfig;

/// Storage tier (spec: "Storage tiers").
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Tier {
    /// Object stores: in-place reads, one object per CMAF segment.
    A,
    /// Cloud drives: read-once ingest, one 60 s fMP4 per chunk, never a delivery origin.
    B,
    /// Local disks / NAS via the agent: same layout as Tier B.
    C,
}

impl Tier {
    /// The tier a provider lands in unless the config overrides it.
    pub fn default_for(scheme: &str) -> Tier {
        match scheme {
            "gdrive" | "onedrive" | "dropbox" => Tier::B,
            "fs" | "sftp" => Tier::C,
            _ => Tier::A,
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct ConnectionConfig {
    /// OpenDAL scheme: `s3`, `gcs`, `azblob`, `b2`, `gdrive`, `onedrive`, `fs`, `memory`, ...
    pub scheme: String,
    #[serde(default)]
    pub tier: Option<Tier>,
    /// Passed verbatim (after `${VAR}` interpolation) to OpenDAL's builder.
    #[serde(default)]
    pub options: BTreeMap<String, String>,
    /// Quota budget overrides for this connection.
    #[serde(default)]
    pub quota: Option<QuotaConfig>,
    /// Optional second set of options with the *same credentials* rooted outside the
    /// Tessera prefix. The conformance kit uses it to confirm that writes outside the
    /// prefix are denied (spec: "Credentials", least privilege).
    #[serde(default)]
    pub outside_probe: Option<OutsideProbe>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct OutsideProbe {
    pub options: BTreeMap<String, String>,
    /// Path (relative to the probe's root) that a write must be refused for.
    pub path: String,
}

impl ConnectionConfig {
    pub fn tier(&self) -> Tier {
        self.tier.unwrap_or_else(|| Tier::default_for(&self.scheme))
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct ConnectionsFile {
    /// Connections whose `${NAME}` references all resolved.
    #[serde(default)]
    pub connections: BTreeMap<String, ConnectionConfig>,
    /// Connections skipped because a referenced secret is not set: name -> reason.
    /// Lets the file list every provider before all accounts exist.
    #[serde(skip)]
    pub unavailable: BTreeMap<String, String>,
}

/// Optional secrets file read from the same directory as the connections file.
/// `KEY=VALUE` lines; gitignored. Environment variables take precedence over it.
pub const SECRETS_FILE: &str = "secrets.local.env";

impl ConnectionsFile {
    /// Load a connections file, resolving `${NAME}` from the environment, then from
    /// `secrets.local.env` next to it (if present).
    pub fn load(path: impl AsRef<Path>) -> anyhow::Result<Self> {
        let path = path.as_ref();
        let text = std::fs::read_to_string(path)
            .map_err(|e| anyhow::anyhow!("reading {}: {e}", path.display()))?;
        let dir = path.parent().unwrap_or(Path::new("."));
        let secrets = Secrets::load(dir.join(SECRETS_FILE))?;
        Self::parse_with(&text, &secrets)
    }

    /// Parse, resolving `${NAME}` from the environment only.
    pub fn parse(text: &str) -> anyhow::Result<Self> {
        Self::parse_with(text, &Secrets::default())
    }

    /// Parse and resolve `${NAME}`. A connection with an unresolvable reference is
    /// moved to `unavailable` instead of failing the whole file. An `outside_probe`
    /// that cannot be resolved is dropped (the scope check is then skipped).
    pub fn parse_with(text: &str, secrets: &Secrets) -> anyhow::Result<Self> {
        let parsed: ConnectionsFile = toml::from_str(text)?;
        let mut file = ConnectionsFile {
            connections: BTreeMap::new(),
            unavailable: BTreeMap::new(),
        };
        for (name, mut conn) in parsed.connections {
            if let Err(e) = interpolate_map(&mut conn.options, secrets) {
                file.unavailable.insert(name, e.to_string());
                continue;
            }
            if let Some(probe) = conn.outside_probe.as_mut()
                && interpolate_map(&mut probe.options, secrets).is_err()
            {
                conn.outside_probe = None;
            }
            file.connections.insert(name, conn);
        }
        Ok(file)
    }

    pub fn get(&self, name: &str) -> anyhow::Result<&ConnectionConfig> {
        if let Some(reason) = self.unavailable.get(name) {
            anyhow::bail!("connection {name:?} is not configured yet: {reason}");
        }
        self.connections.get(name).ok_or_else(|| {
            let known: Vec<_> = self
                .connections
                .keys()
                .chain(self.unavailable.keys())
                .cloned()
                .collect();
            anyhow::anyhow!("no connection named {name:?}; known: {known:?}")
        })
    }
}

fn interpolate_map(map: &mut BTreeMap<String, String>, secrets: &Secrets) -> anyhow::Result<()> {
    for (key, value) in map.iter_mut() {
        *value =
            interpolate_with(value, secrets).map_err(|e| anyhow::anyhow!("option {key}: {e}"))?;
    }
    Ok(())
}

/// `KEY=VALUE` secrets, e.g. from `secrets.local.env`. Lookups check the process
/// environment first. `Debug` prints key names only, never values.
#[derive(Clone, Default)]
pub struct Secrets {
    values: BTreeMap<String, String>,
}

impl std::fmt::Debug for Secrets {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Secrets")
            .field("keys", &self.values.keys().collect::<Vec<_>>())
            .finish()
    }
}

impl Secrets {
    /// Load a secrets file; a missing file is an empty set.
    pub fn load(path: impl AsRef<Path>) -> anyhow::Result<Self> {
        let path = path.as_ref();
        match std::fs::read_to_string(path) {
            Ok(text) => Ok(Self::parse(&text)),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Self::default()),
            Err(e) => Err(anyhow::anyhow!("reading {}: {e}", path.display())),
        }
    }

    /// Parse `KEY=VALUE` lines. Blank lines and `#` comments are ignored; values may
    /// be wrapped in single or double quotes.
    pub fn parse(text: &str) -> Self {
        let mut values = BTreeMap::new();
        for line in text.lines() {
            let line = line.trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            if let Some((k, v)) = line.split_once('=') {
                let v = v.trim();
                let v = v
                    .strip_prefix('"')
                    .and_then(|s| s.strip_suffix('"'))
                    .or_else(|| v.strip_prefix('\'').and_then(|s| s.strip_suffix('\'')))
                    .unwrap_or(v);
                values.insert(k.trim().to_string(), v.to_string());
            }
        }
        Secrets { values }
    }

    /// Environment first, then the file. Empty values count as unset, so a template
    /// line like `S3_BUCKET=` does not resolve to an empty string.
    pub fn get(&self, key: &str) -> Option<String> {
        std::env::var(key)
            .ok()
            .filter(|v| !v.is_empty())
            .or_else(|| self.values.get(key).filter(|v| !v.is_empty()).cloned())
    }

    /// Set `key` in the secrets file at `path`, replacing an existing line for it and
    /// keeping every other line (comments included). Creates the file if needed.
    pub fn upsert_file(path: impl AsRef<Path>, key: &str, value: &str) -> anyhow::Result<()> {
        let path = path.as_ref();
        let existing = match std::fs::read_to_string(path) {
            Ok(t) => t,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => String::new(),
            Err(e) => return Err(anyhow::anyhow!("reading {}: {e}", path.display())),
        };
        let mut found = false;
        let mut lines: Vec<String> = existing
            .lines()
            .map(|l| {
                let is_key = l
                    .trim_start()
                    .split_once('=')
                    .is_some_and(|(k, _)| k.trim() == key);
                if is_key && !found {
                    found = true;
                    format!("{key}={value}")
                } else {
                    l.to_string()
                }
            })
            .collect();
        if !found {
            lines.push(format!("{key}={value}"));
        }
        let mut text = lines.join("\n");
        text.push('\n');
        std::fs::write(path, text)
            .map_err(|e| anyhow::anyhow!("writing {}: {e}", path.display()))?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600));
        }
        Ok(())
    }
}

/// Replace every `${NAME}` with the value of environment variable `NAME`.
pub fn interpolate(input: &str) -> anyhow::Result<String> {
    interpolate_with(input, &Secrets::default())
}

/// Replace every `${NAME}` from the environment, then from `secrets`.
pub fn interpolate_with(input: &str, secrets: &Secrets) -> anyhow::Result<String> {
    let mut out = String::with_capacity(input.len());
    let mut rest = input;
    while let Some(start) = rest.find("${") {
        out.push_str(&rest[..start]);
        let after = &rest[start + 2..];
        let end = after
            .find('}')
            .ok_or_else(|| anyhow::anyhow!("unterminated ${{ in {input:?}"))?;
        let var = &after[..end];
        let val = secrets.get(var).ok_or_else(|| {
            anyhow::anyhow!("{var} is not set (neither in the environment nor in {SECRETS_FILE})")
        })?;
        out.push_str(&val);
        rest = &after[end + 1..];
    }
    out.push_str(rest);
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_and_interpolates() {
        // SAFETY: test-only; no other thread reads this variable.
        unsafe { std::env::set_var("TESSERA_TEST_SECRET", "s3cr3t") };
        let file = ConnectionsFile::parse(
            r#"
            [connections.a]
            scheme = "s3"
            [connections.a.options]
            bucket = "b"
            secret_access_key = "pre-${TESSERA_TEST_SECRET}-post"
            "#,
        )
        .unwrap();
        let a = file.get("a").unwrap();
        assert_eq!(a.options["secret_access_key"], "pre-s3cr3t-post");
        assert_eq!(a.tier(), Tier::A);
    }

    #[test]
    fn missing_env_var_is_an_error() {
        let err = interpolate("${TESSERA_DEFINITELY_UNSET_VAR}").unwrap_err();
        assert!(err.to_string().contains("TESSERA_DEFINITELY_UNSET_VAR"));
    }

    #[test]
    fn secrets_file_parsing_and_lookup() {
        let s = Secrets::parse(
            "# comment\n\nR2_KEY=abc\nQUOTED=\"with spaces\"\nSINGLE='x=y'\n  SPACED =  v  \n",
        );
        assert_eq!(s.get("R2_KEY").as_deref(), Some("abc"));
        assert_eq!(s.get("QUOTED").as_deref(), Some("with spaces"));
        assert_eq!(s.get("SINGLE").as_deref(), Some("x=y"));
        assert_eq!(s.get("SPACED").as_deref(), Some("v"));
        assert_eq!(interpolate_with("k=${R2_KEY}", &s).unwrap(), "k=abc");
        // Debug output must not leak values.
        assert!(!format!("{s:?}").contains("abc"));
    }

    #[test]
    fn unset_secrets_make_a_connection_unavailable_not_the_file() {
        let s = Secrets::parse("EMPTY_ONE=\nPRESENT=yes\n");
        let f = ConnectionsFile::parse_with(
            r#"
            [connections.ready]
            scheme = "s3"
            [connections.ready.options]
            k = "${PRESENT}"
            [connections.ready.outside_probe]
            path = "x"
            [connections.ready.outside_probe.options]
            k = "${TESSERA_NOT_SET_ANYWHERE}"

            [connections.pending]
            scheme = "s3"
            [connections.pending.options]
            k = "${EMPTY_ONE}"
            "#,
            &s,
        )
        .unwrap();
        assert_eq!(f.get("ready").unwrap().options["k"], "yes");
        assert!(
            f.get("ready").unwrap().outside_probe.is_none(),
            "unresolvable probe is dropped"
        );
        let err = f.get("pending").unwrap_err().to_string();
        assert!(
            err.contains("not configured yet") && err.contains("EMPTY_ONE"),
            "{err}"
        );
    }

    #[test]
    fn secrets_upsert_replaces_and_appends() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("s.env");
        std::fs::write(&p, "# keep me\nA=1\nB=2\n").unwrap();
        Secrets::upsert_file(&p, "B", "20").unwrap();
        Secrets::upsert_file(&p, "C", "3").unwrap();
        assert_eq!(
            std::fs::read_to_string(&p).unwrap(),
            "# keep me\nA=1\nB=20\nC=3\n"
        );
    }

    #[test]
    fn load_reads_secrets_next_to_connections_file() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join(SECRETS_FILE),
            "TESSERA_TEST_FILE_ONLY=from-file\n",
        )
        .unwrap();
        let conns = dir.path().join("connections.local.toml");
        std::fs::write(
            &conns,
            "[connections.a]\nscheme = \"s3\"\n[connections.a.options]\nk = \"${TESSERA_TEST_FILE_ONLY}\"\n",
        )
        .unwrap();
        let f = ConnectionsFile::load(&conns).unwrap();
        assert_eq!(f.get("a").unwrap().options["k"], "from-file");
    }

    #[test]
    fn default_tiers_follow_spec() {
        assert_eq!(Tier::default_for("gcs"), Tier::A);
        assert_eq!(Tier::default_for("gdrive"), Tier::B);
        assert_eq!(Tier::default_for("fs"), Tier::C);
    }
}
