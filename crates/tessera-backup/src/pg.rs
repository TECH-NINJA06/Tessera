//! The PostgreSQL client and server programs (`TESSERA_PG_BIN`, else `PATH`), and
//! throwaway clusters for verification restores and drills.

use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use anyhow::Context;
use sqlx::Connection;

#[derive(Debug, Clone, Default)]
pub struct PgTools {
    pub bin: Option<PathBuf>,
}

impl PgTools {
    pub fn from_env() -> PgTools {
        PgTools { bin: std::env::var_os("TESSERA_PG_BIN").map(PathBuf::from) }
    }

    pub fn command(&self, program: &str) -> Command {
        let mut c = Command::new(match &self.bin {
            Some(b) => b.join(program),
            None => PathBuf::from(program),
        });
        // Nothing of ours (a test harness's pipes) is handed to the server.
        c.stdin(Stdio::null());
        c
    }

    /// `initdb --version`, when the programs are installed.
    pub fn version(&self) -> Option<String> {
        let out = self.command("initdb").arg("--version").stderr(Stdio::null()).output().ok()?;
        out.status.success().then(|| String::from_utf8_lossy(&out.stdout).trim().to_string())
    }

    /// Run to completion; the error carries its stderr.
    pub fn run(&self, program: &str, args: &[&str]) -> anyhow::Result<String> {
        let out = self
            .command(program)
            .args(args)
            .output()
            .with_context(|| format!("running {program} (set TESSERA_PG_BIN or PATH)"))?;
        if !out.status.success() {
            anyhow::bail!("{program} failed ({}): {}", out.status, String::from_utf8_lossy(&out.stderr).trim());
        }
        Ok(String::from_utf8_lossy(&out.stdout).into_owned())
    }
}

/// A free TCP port on loopback.
pub fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0").and_then(|l| l.local_addr()).map(|a| a.port()).unwrap_or(54329)
}

/// A local cluster this process started: stopped (immediate) when dropped.
pub struct Cluster {
    pub data: PathBuf,
    pub port: u16,
    tools: PgTools,
    running: bool,
}

impl Cluster {
    /// `initdb` a new cluster (superuser `postgres`, trust on loopback) and append
    /// `conf` to its postgresql.conf.
    pub fn init(tools: &PgTools, data: &Path, port: u16, conf: &str) -> anyhow::Result<Cluster> {
        let d = data.to_string_lossy().into_owned();
        tools.run("initdb", &["-D", &d, "-U", "postgres", "-A", "trust", "-E", "UTF8", "--no-sync", "--locale=C"])?;
        let mut c = Cluster::existing(tools, data, port);
        c.append_conf(conf)?;
        Ok(c)
    }

    /// A data directory already in place (a restore).
    pub fn existing(tools: &PgTools, data: &Path, port: u16) -> Cluster {
        Cluster { data: data.to_path_buf(), port, tools: tools.clone(), running: false }
    }

    pub fn append_conf(&mut self, conf: &str) -> anyhow::Result<()> {
        use std::io::Write;
        let mut f = std::fs::OpenOptions::new().append(true).open(self.data.join("postgresql.conf"))?;
        writeln!(f, "\n# tessera-backup\nport = {}\nlisten_addresses = '127.0.0.1'\n{conf}", self.port)?;
        Ok(())
    }

    pub fn log(&self) -> PathBuf {
        self.data.with_extension("log")
    }

    /// Start and wait until it accepts connections.
    pub fn start(&mut self) -> anyhow::Result<()> {
        let (d, l) = (self.data.to_string_lossy().into_owned(), self.log().to_string_lossy().into_owned());
        let status = self
            .tools
            .command("pg_ctl")
            .args(["-D", &d, "-l", &l, "-w", "-t", "300", "start"])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()?;
        self.running = true;
        if !status.success() {
            anyhow::bail!("pg_ctl start failed; server log:\n{}", self.log_tail());
        }
        Ok(())
    }

    pub fn stop(&mut self) -> anyhow::Result<()> {
        self.stop_mode("fast")
    }

    fn stop_mode(&mut self, mode: &str) -> anyhow::Result<()> {
        if !self.running {
            return Ok(());
        }
        let d = self.data.to_string_lossy().into_owned();
        self.tools.run("pg_ctl", &["-D", &d, "-m", mode, "-w", "-t", "120", "stop"])?;
        self.running = false;
        Ok(())
    }

    pub fn url(&self, db: &str) -> String {
        format!("postgres://postgres@127.0.0.1:{}/{db}", self.port)
    }

    pub async fn connect(&self, db: &str) -> anyhow::Result<sqlx::PgConnection> {
        Ok(sqlx::PgConnection::connect(&self.url(db)).await?)
    }

    /// Wait until recovery has finished and the server accepts writes.
    pub async fn wait_promoted(&self, timeout: Duration) -> anyhow::Result<()> {
        let deadline = Instant::now() + timeout;
        loop {
            if let Ok(mut c) = self.connect("postgres").await {
                let r: Result<bool, _> = sqlx::query_scalar("SELECT pg_is_in_recovery()").fetch_one(&mut c).await;
                if r.is_ok_and(|r| !r) {
                    return Ok(());
                }
            }
            if Instant::now() > deadline {
                anyhow::bail!("recovery did not finish in {timeout:?}; server log:\n{}", self.log_tail());
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }

    pub fn log_tail(&self) -> String {
        let s = std::fs::read_to_string(self.log()).unwrap_or_default();
        let lines: Vec<&str> = s.lines().collect();
        lines[lines.len().saturating_sub(40)..].join("\n")
    }
}

impl Drop for Cluster {
    fn drop(&mut self) {
        let _ = self.stop_mode("immediate");
    }
}
