//! Tessera's regional relay (spec: "Local agent (Tier C) ... outbound QUIC tunnel to
//! regional relays"; "Tessera runs ... on its relay fleet").
//!
//! - Agents dial in over QUIC ([`tessera_agent::proto`]); the relay checks each
//!   agent's enrollment token (hashed) against a [`Directory`] (D0 in production),
//!   keeps one live session per connection, and records presence (online,
//!   last_seen, version, roots) at connect, every heartbeat and disconnect.
//!   Tokens are re-checked at every heartbeat, so a rotated token or a deleted
//!   connection ends the session within one heartbeat.
//! - Tessera's workers call the relay's internal HTTP API ([`http`]) with the relay
//!   key: agent status, `stat`, `list` and streamed `read` of a byte range. A read
//!   is forwarded as it arrives; if the tunnel drops, the response ends short and
//!   the caller resumes from the bytes it has (see `tessera_connector::agent`).
//! - Write-back (protocol 1.1): `write` forwards a chunk of an output file into the
//!   agent's part file and returns the part's size; `delete` removes a file or folder
//!   under a writable root. Agents that do not announce the feature get `unsupported`.

pub mod directory;
pub mod http;

use std::collections::{HashMap, VecDeque};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use quinn::crypto::rustls::QuicServerConfig;
use serde::Serialize;
use tessera_agent::proto::{self, Entry, Msg, PROTOCOL, RootInfo, code, read_msg, write_msg};
use tessera_core::SecretString;
use uuid::Uuid;

pub use directory::{DbDirectory, Directory, Identity, MemoryDirectory, Presence};

pub struct RelayConfig {
    /// UDP address of the QUIC listener.
    pub listen: SocketAddr,
    pub tls: rustls::ServerConfig,
    /// This relay's name (region), recorded with each session.
    pub name: String,
    /// Heartbeat period asked of agents; three missed beats end a session.
    pub heartbeat: Duration,
    /// Key of the internal HTTP API.
    pub key: SecretString,
}

/// A live agent session.
pub struct Session {
    pub id: Uuid,
    pub who: Identity,
    pub info: AgentInfo,
    pub connected_at: SystemTime,
    last_seen: Mutex<SystemTime>,
    conn: quinn::Connection,
}

#[derive(Debug, Clone, Serialize)]
pub struct AgentInfo {
    pub agent_version: String,
    pub os: String,
    pub protocol: proto::Version,
    pub roots: Vec<RootInfo>,
    pub features: Vec<String>,
}

/// An agent's state as the internal API reports it.
#[derive(Debug, Clone, Serialize)]
pub struct AgentStatus {
    pub online: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub session: Option<Uuid>,
    #[serde(skip_serializing_if = "Option::is_none", flatten)]
    pub info: Option<AgentInfo>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub connected_at_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_seen_ms: Option<u64>,
}

/// A read the relay forwarded (bounded history, for operators and tests).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct ReadRecord {
    pub connection: Uuid,
    pub offset: u64,
    pub len: u64,
}

#[derive(Debug, thiserror::Error)]
pub enum RelayError {
    #[error("the agent is offline")]
    Offline,
    #[error("agent: {code}: {message}")]
    Agent { code: String, message: String },
    #[error("tunnel: {0}")]
    Tunnel(String),
}

#[derive(Default)]
struct Stats {
    reads: Mutex<VecDeque<ReadRecord>>,
    bytes_forwarded: AtomicU64,
    bytes_written: AtomicU64,
    auth_failures: AtomicU64,
}

struct Inner {
    endpoint: quinn::Endpoint,
    sessions: Mutex<HashMap<Uuid, Arc<Session>>>,
    directory: Arc<dyn Directory>,
    name: String,
    heartbeat: Duration,
    key: SecretString,
    stats: Stats,
}

#[derive(Clone)]
pub struct Relay {
    inner: Arc<Inner>,
}

fn ms(t: SystemTime) -> u64 {
    t.duration_since(UNIX_EPOCH).map(|d| d.as_millis() as u64).unwrap_or(0)
}

impl Relay {
    /// Listen for agents and start accepting them.
    pub fn bind(cfg: RelayConfig, directory: Arc<dyn Directory>) -> anyhow::Result<Relay> {
        let mut server = quinn::ServerConfig::with_crypto(Arc::new(QuicServerConfig::try_from(cfg.tls)?));
        let mut transport = quinn::TransportConfig::default();
        transport.max_idle_timeout(Some(Duration::from_secs(30).try_into()?));
        // Agents open only the control stream; requests are streams the relay opens.
        transport.max_concurrent_bidi_streams(2u32.into());
        transport.max_concurrent_uni_streams(0u32.into());
        server.transport_config(Arc::new(transport));
        let endpoint = quinn::Endpoint::server(server, cfg.listen)?;
        let relay = Relay {
            inner: Arc::new(Inner {
                endpoint,
                sessions: Mutex::default(),
                directory,
                name: cfg.name,
                heartbeat: cfg.heartbeat,
                key: cfg.key,
                stats: Stats::default(),
            }),
        };
        let r = relay.clone();
        tokio::spawn(async move {
            while let Some(incoming) = r.inner.endpoint.accept().await {
                let r = r.clone();
                tokio::spawn(async move {
                    match incoming.await {
                        Ok(conn) => r.agent_session(conn).await,
                        Err(e) => tracing::debug!(error = %e, "agent handshake failed"),
                    }
                });
            }
        });
        Ok(relay)
    }

    pub fn quic_addr(&self) -> SocketAddr {
        self.inner.endpoint.local_addr().expect("bound endpoint")
    }

    pub fn key(&self) -> &SecretString {
        &self.inner.key
    }

    pub fn status(&self, connection: Uuid) -> AgentStatus {
        match self.session(connection) {
            Some(s) => AgentStatus {
                online: true,
                session: Some(s.id),
                info: Some(s.info.clone()),
                connected_at_ms: Some(ms(s.connected_at)),
                last_seen_ms: Some(ms(*s.last_seen.lock().unwrap())),
            },
            None => AgentStatus { online: false, session: None, info: None, connected_at_ms: None, last_seen_ms: None },
        }
    }

    pub fn online(&self) -> usize {
        self.inner.sessions.lock().unwrap().len()
    }

    /// Reads forwarded so far (the last 1,000).
    pub fn reads(&self) -> Vec<ReadRecord> {
        self.inner.stats.reads.lock().unwrap().iter().copied().collect()
    }

    pub fn bytes_forwarded(&self) -> u64 {
        self.inner.stats.bytes_forwarded.load(Ordering::Relaxed)
    }

    /// Write-back bytes sent into agents' tunnels.
    pub fn bytes_written(&self) -> u64 {
        self.inner.stats.bytes_written.load(Ordering::Relaxed)
    }

    pub fn auth_failures(&self) -> u64 {
        self.inner.stats.auth_failures.load(Ordering::Relaxed)
    }

    /// Drop an agent's tunnel (operators; tests). The agent reconnects.
    pub fn sever(&self, connection: Uuid) {
        if let Some(s) = self.session(connection) {
            s.conn.close(2u32.into(), b"severed by the relay");
        }
    }

    fn session(&self, connection: Uuid) -> Option<Arc<Session>> {
        self.inner.sessions.lock().unwrap().get(&connection).cloned()
    }

    async fn record(&self, s: &Session, online: bool) {
        let p = Presence {
            session: s.id,
            online,
            relay: self.inner.name.clone(),
            agent_version: s.info.agent_version.clone(),
            os: s.info.os.clone(),
            roots: serde_json::to_value(&s.info.roots).unwrap_or_default(),
        };
        if let Err(e) = self.inner.directory.record(s.who, p).await {
            tracing::warn!(connection = %s.who.connection_id, error = %e, "could not record agent presence");
        }
    }

    async fn refuse(send: &mut quinn::SendStream, conn: &quinn::Connection, code: &str, message: &str) {
        let _ = write_msg(send, &Msg::Refused { code: code.into(), message: message.into() }).await;
        let _ = send.finish();
        // Let the agent read the refusal before the connection goes.
        let _ = tokio::time::timeout(Duration::from_secs(5), conn.closed()).await;
    }

    /// One agent connection: hello, authentication, heartbeats until it ends.
    async fn agent_session(&self, conn: quinn::Connection) {
        let wait = Duration::from_secs(10);
        let Ok(Ok((mut send, mut recv))) = tokio::time::timeout(wait, conn.accept_bi()).await else {
            return conn.close(1u32.into(), b"no hello");
        };
        let (token_sha256, info) = match tokio::time::timeout(wait, read_msg(&mut recv)).await {
            Ok(Ok(Msg::Hello { protocol, token, agent_version, os, roots, features })) => {
                if protocol.major != PROTOCOL.major {
                    let msg = format!("this relay speaks protocol {}.x", PROTOCOL.major);
                    return Self::refuse(&mut send, &conn, code::PROTOCOL, &msg).await;
                }
                let features = features.iter().take(32).map(|f| clip(f)).collect();
                let info = AgentInfo { agent_version: clip(&agent_version), os: clip(&os), protocol, roots: roots.into_iter().take(64).collect(), features };
                (tessera_core::ids::agent_token_sha256(token.expose()), info)
            }
            _ => return conn.close(1u32.into(), b"expected hello"),
        };
        let who = match self.inner.directory.authenticate(token_sha256).await {
            Ok(Some(who)) => who,
            Ok(None) => {
                self.inner.stats.auth_failures.fetch_add(1, Ordering::Relaxed);
                tracing::info!("agent refused: unknown token");
                return Self::refuse(&mut send, &conn, code::AUTH_INVALID, "unknown or revoked enrollment token").await;
            }
            Err(e) => {
                tracing::warn!(error = %e, "token check failed");
                return Self::refuse(&mut send, &conn, "unavailable", "try again later").await;
            }
        };
        let now = SystemTime::now();
        let session = Arc::new(Session { id: Uuid::now_v7(), who, info, connected_at: now, last_seen: Mutex::new(now), conn: conn.clone() });
        let replaced = self.inner.sessions.lock().unwrap().insert(who.connection_id, session.clone());
        if let Some(old) = replaced {
            old.conn.close(3u32.into(), b"replaced by a newer session");
        }
        self.record(&session, true).await;
        tracing::info!(connection = %who.connection_id, session = %session.id, version = %session.info.agent_version, "agent online");
        let welcome = Msg::Welcome { session: session.id.to_string(), heartbeat_s: self.inner.heartbeat.as_secs().max(1) };
        if write_msg(&mut send, &welcome).await.is_ok() {
            self.heartbeats(&session, token_sha256, &mut send, &mut recv).await;
        }
        conn.close(0u32.into(), b"session over");
        let current = {
            let mut m = self.inner.sessions.lock().unwrap();
            let current = m.get(&who.connection_id).is_some_and(|s| s.id == session.id);
            if current {
                m.remove(&who.connection_id);
            }
            current
        };
        if current {
            self.record(&session, false).await;
        }
        tracing::info!(connection = %who.connection_id, session = %session.id, "agent offline");
    }

    async fn heartbeats(&self, s: &Session, token_sha256: [u8; 32], send: &mut quinn::SendStream, recv: &mut quinn::RecvStream) {
        let patience = self.inner.heartbeat.max(Duration::from_secs(1)) * 3;
        loop {
            let seq = match tokio::time::timeout(patience, read_msg(recv)).await {
                Ok(Ok(Msg::Heartbeat { seq })) => seq,
                _ => return,
            };
            *s.last_seen.lock().unwrap() = SystemTime::now();
            // A rotated token or a deleted connection ends the session.
            if let Ok(found) = self.inner.directory.authenticate(token_sha256).await
                && found != Some(s.who)
            {
                let revoked = Msg::Refused { code: code::AUTH_REVOKED.into(), message: "the enrollment token was revoked".into() };
                let _ = write_msg(send, &revoked).await;
                return;
            }
            self.record(s, true).await;
            if write_msg(send, &Msg::HeartbeatAck { seq }).await.is_err() {
                return;
            }
        }
    }

    /// Send one request on a new stream; the answer frame and the rest of the stream.
    async fn request(&self, connection: Uuid, m: &Msg, wait: Duration) -> Result<(Msg, quinn::RecvStream), RelayError> {
        let s = self.session(connection).ok_or(RelayError::Offline)?;
        let (mut send, mut recv) = s.conn.open_bi().await.map_err(|_| RelayError::Offline)?;
        write_msg(&mut send, m).await.map_err(|e| RelayError::Tunnel(e.to_string()))?;
        let _ = send.finish();
        match tokio::time::timeout(wait, proto::read_answer(&mut recv)).await {
            Err(_) => Err(RelayError::Tunnel("the agent did not answer in time".into())),
            Ok(Err(e)) => Err(if s.conn.close_reason().is_some() { RelayError::Offline } else { RelayError::Tunnel(e.to_string()) }),
            Ok(Ok(Msg::Error { code, message })) => Err(RelayError::Agent { code, message }),
            Ok(Ok(answer)) => Ok((answer, recv)),
        }
    }

    /// `checksum`: the agent also hashes the file (MD5), which may take a while.
    pub async fn stat(&self, connection: Uuid, path: &str, checksum: bool) -> Result<Entry, RelayError> {
        let wait = if checksum { Duration::from_secs(3600) } else { Duration::from_secs(60) };
        match self.request(connection, &Msg::Stat { path: path.into(), checksum }, wait).await? {
            (Msg::StatOk { entry }, _) => Ok(entry),
            (other, _) => Err(RelayError::Tunnel(format!("unexpected answer {other:?}"))),
        }
    }

    pub async fn list(&self, connection: Uuid, path: &str) -> Result<Vec<Entry>, RelayError> {
        match self.request(connection, &Msg::List { path: path.into() }, Duration::from_secs(60)).await? {
            (Msg::ListOk { entries }, _) => Ok(entries),
            (other, _) => Err(RelayError::Tunnel(format!("unexpected answer {other:?}"))),
        }
    }

    /// Start a read: the length the agent will send, the file's version, and the
    /// stream carrying the bytes.
    pub async fn read(&self, connection: Uuid, path: &str, offset: u64, len: u64, version: Option<String>) -> Result<(u64, String, ReadStream), RelayError> {
        let m = Msg::Read { path: path.into(), offset, len, version };
        let (n, version, recv) = match self.request(connection, &m, Duration::from_secs(60)).await? {
            (Msg::ReadOk { len, version }, recv) => (len, version, recv),
            (other, _) => return Err(RelayError::Tunnel(format!("unexpected answer {other:?}"))),
        };
        {
            let mut reads = self.inner.stats.reads.lock().unwrap();
            if reads.len() == 1000 {
                reads.pop_front();
            }
            reads.push_back(ReadRecord { connection, offset, len: n });
        }
        Ok((n, version, ReadStream { recv, relay: self.clone() }))
    }
}

impl Relay {
    fn needs(&self, connection: Uuid, feature: &str) -> Result<Arc<Session>, RelayError> {
        let s = self.session(connection).ok_or(RelayError::Offline)?;
        if !s.info.features.iter().any(|f| f == feature) {
            let message = format!("agent {} (protocol {}.{}) does not support {feature}; upgrade it", s.info.agent_version, s.info.protocol.major, s.info.protocol.minor);
            return Err(RelayError::Agent { code: code::UNSUPPORTED.into(), message });
        }
        Ok(s)
    }

    /// Write-back: append `data` at `offset` to the part file of `path` (see
    /// [`tessera_agent::proto`]). Returns the part's size, whether the file is now
    /// complete (renamed into place) and, then, its MD5.
    pub async fn write(&self, connection: Uuid, path: &str, offset: u64, last: bool, md5: Option<String>, data: bytes::Bytes) -> Result<(u64, bool, Option<String>), RelayError> {
        let s = self.needs(connection, proto::feature::WRITE)?;
        let (mut send, mut recv) = s.conn.open_bi().await.map_err(|_| RelayError::Offline)?;
        let tunnel = |e: &dyn std::fmt::Display| if s.conn.close_reason().is_some() { RelayError::Offline } else { RelayError::Tunnel(e.to_string()) };
        let m = Msg::Write { path: path.into(), offset, len: data.len() as u64, last, md5 };
        write_msg(&mut send, &m).await.map_err(|e| tunnel(&e))?;
        let n = data.len() as u64;
        send.write_chunk(data).await.map_err(|e| tunnel(&e))?;
        let _ = send.finish();
        self.inner.stats.bytes_written.fetch_add(n, Ordering::Relaxed);
        // The last write hashes the whole file on the agent.
        match tokio::time::timeout(Duration::from_secs(if last { 3600 } else { 300 }), read_msg(&mut recv)).await {
            Err(_) => Err(RelayError::Tunnel("the agent did not answer in time".into())),
            Ok(Err(e)) => Err(tunnel(&e)),
            Ok(Ok(Msg::WriteOk { size, done, md5 })) => Ok((size, done, md5)),
            Ok(Ok(Msg::Error { code, message })) => Err(RelayError::Agent { code, message }),
            Ok(Ok(other)) => Err(RelayError::Tunnel(format!("unexpected answer {other:?}"))),
        }
    }

    /// Delete a file or folder under a writable root; whether it existed.
    pub async fn delete(&self, connection: Uuid, path: &str) -> Result<bool, RelayError> {
        self.needs(connection, proto::feature::DELETE)?;
        match self.request(connection, &Msg::Delete { path: path.into() }, Duration::from_secs(600)).await? {
            (Msg::DeleteOk { existed }, _) => Ok(existed),
            (other, _) => Err(RelayError::Tunnel(format!("unexpected answer {other:?}"))),
        }
    }
}

/// The bytes of a read, as they arrive from the agent.
pub struct ReadStream {
    recv: quinn::RecvStream,
    relay: Relay,
}

impl ReadStream {
    /// The next chunk; `None` at the end of the stream.
    pub async fn chunk(&mut self) -> Result<Option<bytes::Bytes>, RelayError> {
        match self.recv.read_chunk(256 << 10, true).await {
            Ok(Some(c)) => {
                self.relay.inner.stats.bytes_forwarded.fetch_add(c.bytes.len() as u64, Ordering::Relaxed);
                Ok(Some(c.bytes))
            }
            Ok(None) => Ok(None),
            Err(e) => Err(RelayError::Tunnel(e.to_string())),
        }
    }
}

fn clip(s: &str) -> String {
    s.chars().take(100).collect()
}
