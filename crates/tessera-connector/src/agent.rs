//! Tier C sources through the local agent (spec: "Local agent (Tier C)": "resumable
//! streaming ingest"; EC-S10: "Local agent offline mid-ingest: job paused, not
//! failed; resumes from the last verified chunk when the agent returns").
//!
//! A source on an `agent` connection is addressed `agent:<root>/<path>` and read
//! through the relay's internal HTTP API (`tessera-relay`), which forwards each
//! request into the agent's outbound tunnel. Every call still spends from the
//! connection's budgets and goes through its retry policy ([`crate::Connection`]).
//!
//! - `stat` asks the agent for the file's MD5 too (hashed on the customer's machine,
//!   cached per version), so the D1 copy is verified end to end like a Drive copy.
//! - `read_range` is resumable: bytes are kept as they arrive; if the tunnel drops,
//!   the client waits (bounded by [`AgentClient::offline_wait`]) for the agent to
//!   reconnect and asks for the rest from the last byte it holds, pinned to the
//!   file version of the first response (a file rewritten meanwhile is refused, not
//!   spliced).
//! - An agent that stays away longer fails the call with a message containing
//!   [`AGENT_OFFLINE`], which the connection classifies as
//!   [`crate::ConnectorError::AgentOffline`]: the job pauses instead of failing.
//!
//! - Write-back ([`AgentClient::write_file`]): an output is sent in chunks into a
//!   part file on the agent; every answer carries the part's size and the client
//!   continues from it, so a dropped tunnel or a restarted agent resumes the file.
//!   The agent checks the whole file's MD5 before renaming it into place.
//!
//! The relay is found through `TESSERA_RELAY_URL` and `TESSERA_RELAY_KEY`, or
//! [`set_relay`] (an embedded relay; tests). The offline wait is
//! `TESSERA_AGENT_OFFLINE_WAIT_S` (default 60 s) or [`set_offline_wait`].

use std::sync::RwLock;
use std::sync::atomic::{AtomicU64, Ordering};

use md5::{Digest, Md5};
use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use futures::StreamExt;
use opendal::{Error, ErrorKind, Metadata};
use serde::Deserialize;
use serde_json::Value;
use tessera_core::SecretString;
use uuid::Uuid;

/// Source paths of the form `agent:<root>/<path>`.
pub const ID_PREFIX: &str = "agent:";
/// Marker in an error message: the agent stayed offline.
pub const AGENT_OFFLINE: &str = "agent offline";
/// How long a call waits for an offline agent to come back before giving up.
pub const OFFLINE_WAIT: Duration = Duration::from_secs(60);
/// Write-back chunk per request (under the relay's 32 MiB limit).
pub const WRITE_CHUNK: usize = 8 << 20;

static OFFLINE_WAIT_MS: AtomicU64 = AtomicU64::new(0);

/// The offline wait of clients made from now on in this process.
pub fn set_offline_wait(d: Duration) {
    OFFLINE_WAIT_MS.store(d.as_millis().max(1) as u64, Ordering::Relaxed);
}

/// The offline wait: [`set_offline_wait`], `TESSERA_AGENT_OFFLINE_WAIT_S`, or 60 s.
pub fn offline_wait() -> Duration {
    match OFFLINE_WAIT_MS.load(Ordering::Relaxed) {
        0 => std::env::var("TESSERA_AGENT_OFFLINE_WAIT_S")
            .ok()
            .and_then(|v| v.parse().ok())
            .map(Duration::from_secs)
            .unwrap_or(OFFLINE_WAIT),
        ms => Duration::from_millis(ms),
    }
}
/// Header carrying the file version of a read (same as the relay's).
const VERSION_HEADER: &str = "x-tessera-version";

/// The `<root>/<path>` of an `agent:` source.
pub fn source_path(path: &str) -> Option<&str> {
    path.strip_prefix(ID_PREFIX).filter(|p| valid_path(p))
}

/// `<root>/<path>` with no empty, `.` or `..` segments (the agent checks again).
pub fn valid_path(p: &str) -> bool {
    !p.is_empty()
        && p.len() <= 1024
        && p.split('/').all(|s| !s.is_empty() && s != "." && s != ".." && !s.contains(['\\', ':', '\0']))
}

struct RelayEndpoint {
    url: String,
    key: SecretString,
}

static RELAY: RwLock<Option<RelayEndpoint>> = RwLock::new(None);

/// Use this relay in this process, whatever the environment says.
pub fn set_relay(url: &str, key: SecretString) {
    *RELAY.write().unwrap() = Some(RelayEndpoint { url: url.trim_end_matches('/').to_string(), key });
}

fn relay() -> Option<(String, SecretString)> {
    if let Some(r) = RELAY.read().unwrap().as_ref() {
        return Some((r.url.clone(), r.key.clone()));
    }
    let var = |k: &str| std::env::var(k).ok().filter(|v| !v.is_empty());
    Some((var("TESSERA_RELAY_URL")?.trim_end_matches('/').to_string(), SecretString::new(var("TESSERA_RELAY_KEY")?)))
}

/// What the agent says about a file (`tessera_agent::proto::Entry`).
#[derive(Debug, Clone, Deserialize)]
pub struct RemoteEntry {
    pub path: String,
    pub dir: bool,
    pub size: u64,
    #[serde(default)]
    pub modified_ms: Option<i64>,
    pub version: String,
    #[serde(default)]
    pub md5: Option<String>,
}

impl RemoteEntry {
    /// MD5 as the ETag and content MD5 (a content token, like an S3 single-part
    /// ETag); the agent's size+mtime version is kept for reads.
    pub fn metadata(&self) -> Metadata {
        let mut b = if self.dir { opendal::MetadataBuilder::dir() } else { opendal::MetadataBuilder::file(self.size) };
        if let Some(md5) = &self.md5 {
            b.etag(md5.clone());
            b.content_md5(md5.clone());
        }
        if let Some(t) = self.modified_ms.and_then(|ms| opendal::raw::Timestamp::from_millisecond(ms).ok()) {
            b.last_modified(t);
        }
        b.build()
    }
}

/// Reads through the relay for one agent connection.
pub struct AgentClient {
    http: reqwest::Client,
    base: String,
    key: SecretString,
    pub connection: Uuid,
    /// Bound on waiting for an offline agent, per call.
    pub offline_wait: Duration,
    resumes: AtomicU64,
}

impl std::fmt::Debug for AgentClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AgentClient").field("relay", &self.base).field("connection", &self.connection).finish()
    }
}

fn err(kind: ErrorKind, msg: impl Into<String>) -> Error {
    Error::new(kind, msg.into())
}

fn offline(wait: Duration) -> Error {
    err(ErrorKind::Unexpected, format!("{AGENT_OFFLINE}: the agent did not reconnect within {} s", wait.as_secs()))
}

/// A relay error (problem document with a `code`).
fn problem(status: u16, body: &str) -> Error {
    let v: Value = serde_json::from_str(body).unwrap_or_default();
    let code = v["code"].as_str().unwrap_or("");
    let detail = v["detail"].as_str().unwrap_or(body);
    match code {
        "path.not_found" => err(ErrorKind::NotFound, format!("agent: {detail}")),
        "path.forbidden" | "path.read_only" => err(ErrorKind::PermissionDenied, format!("agent: {detail}")),
        "write.checksum" => err(ErrorKind::Unexpected, format!("agent: {detail}")).set_temporary(),
        "path.invalid" => err(ErrorKind::ConfigInvalid, format!("agent: {detail}")),
        "source.changed" => err(ErrorKind::ConditionNotMatch, format!("agent: the source changed during the read ({detail})")),
        "unsupported" => err(ErrorKind::Unsupported, format!("agent: {detail}")),
        _ => err(ErrorKind::Unexpected, format!("relay: HTTP {status} {code} {detail}")).set_temporary(),
    }
}

/// What [`AgentClient::write_file`] did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct WriteOutcome {
    /// Bytes sent to the agent (more than the file's size when chunks were re-sent).
    pub bytes_sent: u64,
    /// Chunks continued from a part the agent already held (a resumed write).
    pub resumed: u32,
    /// The agent already held the file with this content: nothing was sent.
    pub skipped: bool,
}

/// The agent's answer to a write-back chunk.
#[derive(Debug, Clone, Deserialize)]
struct PutAnswer {
    size: u64,
    done: bool,
    #[serde(default)]
    md5: Option<String>,
}

enum Put {
    Answer(PutAnswer),
    /// The tunnel dropped or the agent is offline.
    Interrupted,
}

enum Part {
    /// Everything asked for (or up to the end of the file) arrived.
    Done,
    /// The tunnel dropped or the agent is offline; some bytes may have arrived.
    Interrupted,
}

impl AgentClient {
    pub fn new(relay_url: &str, key: SecretString, connection: Uuid) -> Self {
        AgentClient {
            http: reqwest::Client::builder().connect_timeout(Duration::from_secs(10)).build().expect("http client"),
            base: relay_url.trim_end_matches('/').to_string(),
            key,
            connection,
            offline_wait: offline_wait(),
            resumes: AtomicU64::new(0),
        }
    }

    /// The relay from [`set_relay`] or the environment; `None` if none is configured.
    pub fn from_env(connection: Uuid) -> Option<Self> {
        let (url, key) = relay()?;
        Some(Self::new(&url, key, connection))
    }

    /// Reads resumed after a dropped tunnel, so far.
    pub fn resumes(&self) -> u64 {
        self.resumes.load(Ordering::Relaxed)
    }

    fn get(&self, what: &str) -> reqwest::RequestBuilder {
        let url = match what {
            "" => format!("{}/internal/v1/agents/{}", self.base, self.connection),
            w => format!("{}/internal/v1/agents/{}/{w}", self.base, self.connection),
        };
        self.http.get(url).bearer_auth(self.key.expose())
    }

    /// The relay's view of the agent (`{online, agent_version, roots, ...}`).
    pub async fn status(&self) -> Result<Value, Error> {
        let r = self.get("").send().await.map_err(|e| err(ErrorKind::Unexpected, format!("relay: {e}")).set_temporary())?;
        let status = r.status().as_u16();
        let body = r.text().await.unwrap_or_default();
        if status != 200 {
            return Err(problem(status, &body));
        }
        serde_json::from_str(&body).map_err(|e| err(ErrorKind::Unexpected, format!("relay: {e}")))
    }

    /// Wait until the agent is online again, at most `offline_wait`.
    async fn wait_online(&self) -> Result<(), Error> {
        let deadline = Instant::now() + self.offline_wait;
        loop {
            if self.status().await.is_ok_and(|s| s["online"] == true) {
                return Ok(());
            }
            if Instant::now() >= deadline {
                return Err(offline(self.offline_wait));
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }

    /// GET `what` with `query`; waits once for an offline agent (or relay).
    async fn call(&self, what: &str, query: &[(&str, &str)]) -> Result<String, Error> {
        for attempt in 0..2 {
            let r = match self.get(what).query(query).send().await {
                Ok(r) => r,
                Err(_) if attempt == 0 => {
                    self.wait_online().await?;
                    continue;
                }
                Err(e) => return Err(err(ErrorKind::Unexpected, format!("relay: {e}")).set_temporary()),
            };
            let status = r.status().as_u16();
            let body = r.text().await.unwrap_or_default();
            if status == 200 {
                return Ok(body);
            }
            if status == 503 && attempt == 0 {
                self.wait_online().await?;
                continue;
            }
            return Err(if status == 503 { offline(self.offline_wait) } else { problem(status, &body) });
        }
        unreachable!("two attempts")
    }

    pub async fn stat(&self, path: &str) -> Result<Metadata, Error> {
        Ok(self.entry(path).await?.metadata())
    }

    pub async fn entry(&self, path: &str) -> Result<RemoteEntry, Error> {
        let body = self.call("stat", &[("path", path), ("checksum", "true")]).await?;
        serde_json::from_str(&body).map_err(|e| err(ErrorKind::Unexpected, format!("relay: {e}")))
    }

    pub async fn list(&self, path: &str) -> Result<Vec<RemoteEntry>, Error> {
        let body = self.call("list", &[("path", path)]).await?;
        let v: Value = serde_json::from_str(&body).map_err(|e| err(ErrorKind::Unexpected, format!("relay: {e}")))?;
        serde_json::from_value(v["entries"].clone()).map_err(|e| err(ErrorKind::Unexpected, format!("relay: {e}")))
    }

    /// Read `len` bytes at `offset` (fewer at end of file), resuming across tunnel
    /// drops from the last byte received.
    pub async fn read_range(&self, path: &str, offset: u64, len: u64) -> Result<Bytes, Error> {
        let mut buf = BytesMut::with_capacity(len.min(64 << 20) as usize);
        let mut version = None;
        // Interruptions that deliver nothing are bounded by `offline_wait` in all.
        let mut stalled_since: Option<Instant> = None;
        loop {
            let held = buf.len() as u64;
            if held == len {
                break;
            }
            match self.read_part(path, offset + held, len - held, &mut version, &mut buf).await? {
                Part::Done => break,
                Part::Interrupted => {
                    if buf.len() as u64 > held {
                        stalled_since = None;
                    }
                    if stalled_since.get_or_insert_with(Instant::now).elapsed() > self.offline_wait {
                        return Err(offline(self.offline_wait));
                    }
                    self.resumes.fetch_add(1, Ordering::Relaxed);
                    tracing::info!(connection = %self.connection, at = offset + buf.len() as u64, "agent read interrupted; resuming");
                    // Give the relay a moment to notice the old tunnel is gone.
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    self.wait_online().await?;
                }
            }
        }
        Ok(buf.freeze())
    }

    /// Is the agent online, and which roots does it export writable?
    pub async fn writable_roots(&self) -> Result<Option<Vec<String>>, Error> {
        let s = self.status().await?;
        if s["online"] != true {
            return Ok(None);
        }
        let roots = s["roots"].as_array().cloned().unwrap_or_default();
        Ok(Some(roots.iter().filter(|r| r["read_only"] == false).filter_map(|r| r["name"].as_str().map(str::to_string)).collect()))
    }

    async fn put(&self, path: &str, offset: u64, last: bool, md5: &str, data: Bytes) -> Result<Put, Error> {
        let url = format!("{}/internal/v1/agents/{}/write", self.base, self.connection);
        let (offset_s, last_s) = (offset.to_string(), last.to_string());
        let q = [("path", path), ("offset", offset_s.as_str()), ("last", last_s.as_str()), ("md5", md5)];
        let resp = match self.http.put(url).bearer_auth(self.key.expose()).query(&q).body(data).send().await {
            Ok(r) => r,
            Err(_) => return Ok(Put::Interrupted),
        };
        let status = resp.status().as_u16();
        let body = resp.text().await.unwrap_or_default();
        match status {
            200 => serde_json::from_str(&body).map(Put::Answer).map_err(|e| err(ErrorKind::Unexpected, format!("relay: {e}"))),
            503 => Ok(Put::Interrupted),
            // The tunnel dropped mid-chunk: the part keeps what arrived.
            502 if body.contains("agent.tunnel") => Ok(Put::Interrupted),
            _ => Err(problem(status, &body)),
        }
    }

    /// Write `data` to `path` on the agent (write-back of an output), resumably.
    /// Skips the transfer when the agent already holds the same content.
    pub async fn write_file(&self, path: &str, data: Bytes) -> Result<WriteOutcome, Error> {
        if !valid_path(path) {
            return Err(err(ErrorKind::ConfigInvalid, format!("agent: invalid path {path:?}")));
        }
        let md5 = hex::encode(Md5::digest(&data));
        let mut out = WriteOutcome::default();
        match self.entry(path).await {
            Ok(e) if !e.dir && e.md5.as_deref() == Some(md5.as_str()) => {
                out.skipped = true;
                return Ok(out);
            }
            Ok(_) => {}
            Err(e) if e.kind() == ErrorKind::NotFound => {}
            Err(e) => return Err(e),
        }
        let len = data.len() as u64;
        let mut stalled_since: Option<Instant> = None;
        // Probe: how much of this content's part the agent already holds.
        let mut pos = None;
        loop {
            let at = match pos {
                Some(p) => p,
                None => match self.put(path, u64::MAX, false, &md5, Bytes::new()).await? {
                    Put::Answer(a) => {
                        if a.size > 0 {
                            out.resumed += 1;
                        }
                        a.size.min(len)
                    }
                    Put::Interrupted => {
                        self.interrupted(&mut stalled_since, false).await?;
                        continue;
                    }
                },
            };
            let end = (at + WRITE_CHUNK as u64).min(len);
            let last = end == len;
            let chunk = data.slice(at as usize..end as usize);
            out.bytes_sent += end - at;
            match self.put(path, at, last, &md5, chunk).await? {
                Put::Answer(a) if a.done => {
                    if a.md5.as_deref() != Some(md5.as_str()) {
                        return Err(err(ErrorKind::Unexpected, format!("agent: wrote MD5 {:?}, expected {md5}", a.md5)));
                    }
                    return Ok(out);
                }
                Put::Answer(a) => {
                    if a.size > at {
                        stalled_since = None;
                        pos = Some(a.size.min(len));
                    } else {
                        // Nothing landed: wait (bounded), then ask where the part stands.
                        self.interrupted(&mut stalled_since, true).await?;
                        pos = None;
                    }
                }
                Put::Interrupted => {
                    self.interrupted(&mut stalled_since, true).await?;
                    pos = None;
                }
            }
        }
    }

    /// A dropped tunnel or an offline agent: wait (bounded) for it, then go on.
    async fn interrupted(&self, stalled_since: &mut Option<Instant>, resume: bool) -> Result<(), Error> {
        if stalled_since.get_or_insert_with(Instant::now).elapsed() > self.offline_wait {
            return Err(offline(self.offline_wait));
        }
        if resume {
            self.resumes.fetch_add(1, Ordering::Relaxed);
            tracing::info!(connection = %self.connection, "agent write interrupted; resuming from the part's size");
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
        self.wait_online().await
    }

    /// Delete a file or folder under a writable root; whether it existed.
    pub async fn delete(&self, path: &str) -> Result<bool, Error> {
        if !valid_path(path) {
            return Err(err(ErrorKind::ConfigInvalid, format!("agent: invalid path {path:?}")));
        }
        let url = format!("{}/internal/v1/agents/{}/file", self.base, self.connection);
        let r = self
            .http
            .delete(url)
            .bearer_auth(self.key.expose())
            .query(&[("path", path)])
            .send()
            .await
            .map_err(|e| err(ErrorKind::Unexpected, format!("relay: {e}")).set_temporary())?;
        let status = r.status().as_u16();
        let body = r.text().await.unwrap_or_default();
        match status {
            200 => Ok(serde_json::from_str::<Value>(&body).ok().and_then(|v| v["existed"].as_bool()).unwrap_or(false)),
            503 => Err(offline(Duration::ZERO)),
            _ => Err(problem(status, &body)),
        }
    }

    /// Every file under a folder, recursively (sizes and relative paths).
    pub async fn walk(&self, path: &str) -> Result<Vec<RemoteEntry>, Error> {
        let mut out = vec![];
        let mut todo = vec![path.trim_end_matches('/').to_string()];
        while let Some(dir) = todo.pop() {
            for e in self.list(&dir).await? {
                if e.dir {
                    todo.push(e.path);
                } else {
                    out.push(e);
                }
            }
        }
        out.sort_by(|a, b| a.path.cmp(&b.path));
        Ok(out)
    }

    async fn read_part(&self, path: &str, at: u64, want: u64, version: &mut Option<String>, buf: &mut BytesMut) -> Result<Part, Error> {
        let (at_s, want_s) = (at.to_string(), want.to_string());
        let mut q = vec![("path", path), ("offset", at_s.as_str()), ("len", want_s.as_str())];
        if let Some(v) = version.as_deref() {
            q.push(("version", v));
        }
        let resp = match self.get("read").query(&q).send().await {
            Ok(r) => r,
            Err(_) => return Ok(Part::Interrupted),
        };
        let status = resp.status().as_u16();
        if status == 503 {
            return Ok(Part::Interrupted);
        }
        if status != 200 {
            return Err(problem(status, &resp.text().await.unwrap_or_default()));
        }
        let n = resp.content_length().unwrap_or(0);
        if version.is_none() {
            *version = resp.headers().get(VERSION_HEADER).and_then(|v| v.to_str().ok()).map(str::to_string);
        }
        let mut got = 0u64;
        let mut body = resp.bytes_stream();
        while let Some(chunk) = body.next().await {
            match chunk {
                Ok(c) => {
                    got += c.len() as u64;
                    buf.extend_from_slice(&c);
                }
                Err(_) => return Ok(Part::Interrupted),
            }
        }
        Ok(if got < n { Part::Interrupted } else { Part::Done })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn source_paths() {
        assert_eq!(source_path("agent:media/clips/a.mp4"), Some("media/clips/a.mp4"));
        for bad in ["media/a.mp4", "agent:", "agent:media/../etc/passwd", "agent:media//a", "agent:/media/a", "agent:media\\a", "agent:c:/x"] {
            assert_eq!(source_path(bad), None, "{bad}");
        }
    }

    #[test]
    fn relay_problems_map_to_storage_errors() {
        let kind = |code: &str| problem(400, &format!(r#"{{"code":"{code}","detail":"x"}}"#)).kind();
        assert_eq!(kind("path.not_found"), ErrorKind::NotFound);
        assert_eq!(kind("path.forbidden"), ErrorKind::PermissionDenied);
        assert_eq!(kind("source.changed"), ErrorKind::ConditionNotMatch);
        assert_eq!(kind("unsupported"), ErrorKind::Unsupported);
        assert!(problem(502, r#"{"code":"agent.tunnel"}"#).is_temporary());
        let e = offline(Duration::from_secs(60));
        assert!(e.to_string().contains(AGENT_OFFLINE) && !e.is_temporary());
    }

    #[test]
    fn entries_become_metadata() {
        let e: RemoteEntry = serde_json::from_str(r#"{"path":"media/a.mp4","dir":false,"size":10,"modified_ms":1766000000000,"version":"10-1","md5":"781e5e245d69b566979b86e28d23f2c7"}"#).unwrap();
        let m = e.metadata();
        assert_eq!((m.content_length(), m.content_md5(), m.etag()), (10, Some("781e5e245d69b566979b86e28d23f2c7"), Some("781e5e245d69b566979b86e28d23f2c7")));
        assert!(m.last_modified().is_some() && m.version().is_none());
    }
}
