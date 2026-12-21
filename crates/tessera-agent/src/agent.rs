//! The agent's tunnel: dial the relay, authenticate, serve requests, reconnect.
//!
//! The agent never listens. Its only socket is the UDP socket of a client-only QUIC
//! endpoint ([`quinn::Endpoint::client`]: no server configuration, so it refuses
//! every inbound handshake), created per dial and recorded in [`Agent::sockets`].
//! Requests arrive as streams the relay opens inside the tunnel the agent dialed.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use quinn::crypto::rustls::QuicClientConfig;
use serde::Serialize;
use tessera_core::SecretString;
use tokio::io::AsyncReadExt;

use crate::proto::{self, Msg, PROTOCOL, code, read_msg, write_msg};
use crate::roots::Roots;

/// Bytes per read from disk and write into the tunnel.
const CHUNK: usize = 256 << 10;

pub struct AgentOptions {
    /// `host:port` of the relay's QUIC listener.
    pub relay: String,
    /// TLS server name (SNI and certificate name) of the relay.
    pub server_name: String,
    pub token: SecretString,
    pub tls: rustls::ClientConfig,
    pub roots: Roots,
    /// Reconnect backoff: doubles from `min` to `max`, with jitter.
    pub backoff_min: Duration,
    pub backoff_max: Duration,
    /// QUIC keep-alive and idle timeout: a dead path is noticed within `idle_timeout`.
    pub keep_alive: Duration,
    pub idle_timeout: Duration,
}

impl AgentOptions {
    pub fn new(relay: String, server_name: String, token: SecretString, tls: rustls::ClientConfig, roots: Roots) -> Self {
        AgentOptions {
            relay,
            server_name,
            token,
            tls,
            roots,
            backoff_min: Duration::from_millis(500),
            backoff_max: Duration::from_secs(60),
            keep_alive: Duration::from_secs(5),
            idle_timeout: Duration::from_secs(20),
        }
    }
}

/// A socket the agent opened (its own bookkeeping, for operators and tests).
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct SocketRecord {
    pub proto: &'static str,
    pub local: SocketAddr,
    pub role: &'static str,
    /// Whether the socket accepts connections someone else starts. Always false.
    pub accepts_inbound: bool,
}

#[derive(Debug, thiserror::Error)]
enum SessionError {
    #[error("relay refused the agent: {code}: {message}")]
    Refused { code: String, message: String },
    #[error("{0}")]
    Other(String),
}

fn other(e: impl std::fmt::Display) -> SessionError {
    SessionError::Other(e.to_string())
}

pub struct Agent {
    relay: String,
    server_name: String,
    token: SecretString,
    quic: quinn::ClientConfig,
    roots: Arc<Roots>,
    backoff: (Duration, Duration),
    sockets: Mutex<Vec<SocketRecord>>,
    connected: AtomicBool,
    sessions: AtomicU64,
    bytes_served: AtomicU64,
    /// Write-back bytes received into part files so far.
    bytes_received: AtomicU64,
    /// Fault injection: close the tunnel once this many bytes have been served.
    fault_after: AtomicU64,
    /// Fault injection: close the tunnel once this many bytes have been received.
    fault_received_after: AtomicU64,
    last_error: Mutex<Option<String>>,
    /// The live tunnel, and whether the agent was switched off.
    current: Mutex<Option<quinn::Connection>>,
    stopped: AtomicBool,
}

impl Agent {
    pub fn new(o: AgentOptions) -> anyhow::Result<Arc<Agent>> {
        let mut quic = quinn::ClientConfig::new(Arc::new(QuicClientConfig::try_from(o.tls)?));
        let mut transport = quinn::TransportConfig::default();
        transport.keep_alive_interval(Some(o.keep_alive));
        transport.max_idle_timeout(Some(o.idle_timeout.try_into()?));
        quic.transport_config(Arc::new(transport));
        Ok(Arc::new(Agent {
            relay: o.relay,
            server_name: o.server_name,
            token: o.token,
            quic,
            roots: Arc::new(o.roots),
            backoff: (o.backoff_min, o.backoff_max.max(o.backoff_min)),
            sockets: Mutex::default(),
            connected: AtomicBool::new(false),
            sessions: AtomicU64::new(0),
            bytes_served: AtomicU64::new(0),
            bytes_received: AtomicU64::new(0),
            fault_after: AtomicU64::new(u64::MAX),
            fault_received_after: AtomicU64::new(u64::MAX),
            last_error: Mutex::default(),
            current: Mutex::default(),
            stopped: AtomicBool::new(false),
        }))
    }

    /// Every socket the agent has opened.
    pub fn sockets(&self) -> Vec<SocketRecord> {
        self.sockets.lock().unwrap().clone()
    }

    pub fn connected(&self) -> bool {
        self.connected.load(Ordering::SeqCst)
    }

    /// Tunnels established (authenticated) so far.
    pub fn sessions(&self) -> u64 {
        self.sessions.load(Ordering::SeqCst)
    }

    /// File bytes written into the tunnel so far.
    pub fn bytes_served(&self) -> u64 {
        self.bytes_served.load(Ordering::SeqCst)
    }

    /// Write-back bytes received so far.
    pub fn bytes_received(&self) -> u64 {
        self.bytes_received.load(Ordering::SeqCst)
    }

    /// Fault injection: drop the tunnel once `total` write-back bytes have been
    /// received in all.
    pub fn drop_tunnel_after_received(&self, total: u64) {
        self.fault_received_after.store(total, Ordering::SeqCst);
    }

    /// Switch the agent off: close the tunnel and stop redialing ([`Agent::run`]
    /// returns). The relay sees the session end at once.
    pub fn stop(&self) {
        self.stopped.store(true, Ordering::SeqCst);
        if let Some(c) = self.current.lock().unwrap().take() {
            c.close(0u32.into(), b"agent stopped");
        }
    }

    pub fn last_error(&self) -> Option<String> {
        self.last_error.lock().unwrap().clone()
    }

    /// Fault injection (tests, drills): drop the tunnel once `total` bytes have been
    /// served in all, as a network failure would. The agent then reconnects.
    pub fn drop_tunnel_after(&self, total: u64) {
        self.fault_after.store(total, Ordering::SeqCst);
    }

    /// Run until [`Agent::stop`] (or the task is dropped): dial, serve, and redial
    /// with jittered backoff.
    pub async fn run(self: Arc<Self>) {
        let (min, max) = self.backoff;
        let mut delay = min;
        while !self.stopped.load(Ordering::SeqCst) {
            let started = Instant::now();
            let outcome = self.session().await;
            self.connected.store(false, Ordering::SeqCst);
            let refused = matches!(outcome, Err(SessionError::Refused { .. }));
            if self.stopped.load(Ordering::SeqCst) {
                break;
            }
            if let Err(e) = &outcome {
                tracing::warn!(error = %e, "tunnel down");
                *self.last_error.lock().unwrap() = Some(e.to_string());
            }
            // A tunnel that stayed up a while resets the backoff; a refused token
            // waits the longest (the operator has to fix it).
            if started.elapsed() > Duration::from_secs(30) {
                delay = min;
            }
            if refused {
                delay = max;
            }
            let half = delay / 2;
            tokio::time::sleep(half + half.mul_f64(rand::random::<f64>())).await;
            delay = (delay * 2).min(max);
        }
    }

    async fn session(self: &Arc<Self>) -> Result<(), SessionError> {
        let addr = tokio::net::lookup_host(&self.relay)
            .await
            .map_err(|e| other(format!("resolving {}: {e}", self.relay)))?
            .next()
            .ok_or_else(|| other(format!("{} does not resolve", self.relay)))?;
        let bind: SocketAddr = if addr.is_ipv6() { "[::]:0" } else { "0.0.0.0:0" }.parse().unwrap();
        // Client-only endpoint: outbound connections only.
        let endpoint = quinn::Endpoint::client(bind).map_err(other)?;
        self.sockets.lock().unwrap().push(SocketRecord {
            proto: "udp",
            local: endpoint.local_addr().map_err(other)?,
            role: "quic-client",
            accepts_inbound: false,
        });
        let result = self.serve(&endpoint, addr).await;
        endpoint.close(0u32.into(), b"bye");
        result
    }

    async fn serve(self: &Arc<Self>, endpoint: &quinn::Endpoint, addr: SocketAddr) -> Result<(), SessionError> {
        let conn = endpoint
            .connect_with(self.quic.clone(), addr, &self.server_name)
            .map_err(other)?
            .await
            .map_err(other)?;
        let (mut send, mut recv) = conn.open_bi().await.map_err(other)?;
        let hello = Msg::Hello {
            protocol: PROTOCOL,
            token: self.token.clone(),
            agent_version: env!("CARGO_PKG_VERSION").into(),
            os: format!("{}-{}", std::env::consts::OS, std::env::consts::ARCH),
            roots: self.roots.info(),
            features: proto::FEATURES.iter().map(|f| f.to_string()).collect(),
        };
        write_msg(&mut send, &hello).await.map_err(other)?;
        let heartbeat = match tokio::time::timeout(Duration::from_secs(15), read_msg(&mut recv)).await {
            Ok(Ok(Msg::Welcome { session, heartbeat_s })) => {
                tracing::info!(%session, relay = %self.relay, "tunnel up");
                Duration::from_secs(heartbeat_s.max(1))
            }
            Ok(Ok(Msg::Refused { code, message })) => return Err(SessionError::Refused { code, message }),
            Ok(Ok(other_msg)) => return Err(other(format!("unexpected {other_msg:?}"))),
            Ok(Err(e)) => return Err(other(e)),
            Err(_) => return Err(other("relay did not answer the hello")),
        };
        *self.current.lock().unwrap() = Some(conn.clone());
        if self.stopped.load(Ordering::SeqCst) {
            conn.close(0u32.into(), b"agent stopped");
        }
        self.connected.store(true, Ordering::SeqCst);
        self.sessions.fetch_add(1, Ordering::SeqCst);
        let beats = tokio::spawn(heartbeats(send, recv, heartbeat, conn.clone()));
        let end = loop {
            match conn.accept_bi().await {
                Ok((s, r)) => {
                    let (agent, conn) = (self.clone(), conn.clone());
                    tokio::spawn(async move { agent.handle(s, r, conn).await });
                }
                Err(e) => break e,
            }
        };
        beats.abort();
        Err(other(end))
    }

    async fn handle(&self, mut send: quinn::SendStream, mut recv: quinn::RecvStream, conn: quinn::Connection) {
        let req = match read_msg(&mut recv).await {
            Ok(m) => m,
            Err(e) => {
                let _ = reply(&mut send, &Msg::error(code::BAD_REQUEST, e.to_string())).await;
                return;
            }
        };
        let roots = self.roots.clone();
        let blocking = |f: Box<dyn FnOnce() -> Msg + Send>| async move {
            tokio::task::spawn_blocking(f).await.unwrap_or_else(|e| Msg::error(code::IO, e.to_string()))
        };
        let answer = match req {
            Msg::Stat { path, checksum } => {
                blocking(Box::new(move || match roots.stat(&path, checksum) {
                    Ok(entry) => Msg::StatOk { entry },
                    Err(e) => Msg::error(e.code(), e.to_string()),
                }))
                .await
            }
            Msg::List { path } => {
                blocking(Box::new(move || match roots.list(&path) {
                    Ok(entries) => Msg::ListOk { entries },
                    Err(e) => Msg::error(e.code(), e.to_string()),
                }))
                .await
            }
            Msg::Read { path, offset, len, version } => match roots.open_read(&path, offset, len, version.as_deref()).await {
                Ok((file, n, version)) => {
                    if write_msg(&mut send, &Msg::ReadOk { len: n, version }).await.is_ok() {
                        self.stream(file, n, &mut send, &conn).await;
                    }
                    return;
                }
                Err(e) => Msg::error(e.code(), e.to_string()),
            },
            Msg::Write { path, offset, len, last, md5 } => self.receive(&path, offset, len, last, md5, &mut recv, &conn).await,
            Msg::Delete { path } => {
                blocking(Box::new(move || match roots.delete(&path) {
                    Ok(existed) => Msg::DeleteOk { existed },
                    Err(e) => Msg::error(e.code(), e.to_string()),
                }))
                .await
            }
            Msg::Watch { .. } | Msg::Event { .. } => Msg::error(code::UNSUPPORTED, "this agent does not watch folders yet"),
            other_msg => Msg::error(code::BAD_REQUEST, format!("not a request: {other_msg:?}")),
        };
        let _ = reply(&mut send, &answer).await;
    }

    /// A write-back request: append the `len` bytes that follow to the part file,
    /// then answer with its size (see [`crate::proto`]). A stream that ends short
    /// (the tunnel dropped) keeps what arrived; the writer resumes from there.
    #[allow(clippy::too_many_arguments)]
    async fn receive(&self, path: &str, offset: u64, len: u64, last: bool, md5: Option<String>, recv: &mut quinn::RecvStream, conn: &quinn::Connection) -> Msg {
        use std::io::Write;
        let roots = self.roots.clone();
        let (p, md) = (path.to_string(), md5.clone());
        let opened = tokio::task::spawn_blocking(move || roots.open_write(&p, offset, md.as_deref())).await;
        let mut part = match opened {
            Err(e) => return Msg::error(code::IO, e.to_string()),
            Ok(Err(e)) => return Msg::error(e.code(), e.to_string()),
            Ok(Ok(crate::roots::PartOpen::Behind(size))) => return Msg::WriteOk { size, done: false, md5: None },
            Ok(Ok(crate::roots::PartOpen::Ready(part))) => part,
        };
        let mut left = len;
        while left > 0 {
            let chunk = match recv.read_chunk(CHUNK.min(left as usize), true).await {
                Ok(Some(c)) => c.bytes,
                // Short: keep what arrived (flushed below); nobody reads the answer.
                Ok(None) | Err(_) => break,
            };
            if let Err(e) = part.file.write_all(&chunk) {
                return Msg::error(code::IO, e.to_string());
            }
            left -= chunk.len() as u64;
            let got = self.bytes_received.fetch_add(chunk.len() as u64, Ordering::SeqCst) + chunk.len() as u64;
            if got >= self.fault_received_after.load(Ordering::SeqCst) {
                self.fault_received_after.store(u64::MAX, Ordering::SeqCst);
                tracing::warn!(got, "fault injection: dropping the tunnel mid-write");
                let _ = self.roots.finish_write(part, false);
                conn.close(0u32.into(), b"fault injected");
                return Msg::error(code::IO, "tunnel dropped");
            }
        }
        let roots = self.roots.clone();
        let finished = tokio::task::spawn_blocking(move || roots.finish_write(part, last && left == 0)).await;
        match finished {
            Err(e) => Msg::error(code::IO, e.to_string()),
            Ok(Err(e)) => Msg::error(e.code(), e.to_string()),
            Ok(Ok((size, md5))) => Msg::WriteOk { size, done: md5.is_some(), md5 },
        }
    }

    /// Copy `n` bytes of `file` into the stream, then end it.
    async fn stream(&self, mut file: tokio::fs::File, n: u64, send: &mut quinn::SendStream, conn: &quinn::Connection) {
        let mut buf = vec![0u8; CHUNK];
        let mut left = n;
        while left > 0 {
            let want = (left as usize).min(CHUNK);
            let got = match file.read(&mut buf[..want]).await {
                Ok(0) | Err(_) => break, // truncated meanwhile: the reader sees a short stream
                Ok(k) => k,
            };
            if send.write_all(&buf[..got]).await.is_err() {
                return;
            }
            left -= got as u64;
            let served = self.bytes_served.fetch_add(got as u64, Ordering::SeqCst) + got as u64;
            if served >= self.fault_after.load(Ordering::SeqCst) {
                self.fault_after.store(u64::MAX, Ordering::SeqCst);
                tracing::warn!(served, "fault injection: dropping the tunnel");
                conn.close(0u32.into(), b"fault injected");
                return;
            }
        }
        let _ = send.finish();
    }
}

async fn reply(send: &mut quinn::SendStream, m: &Msg) -> Result<(), proto::ProtoError> {
    if let Err(e) = proto::write_answer(send, m).await {
        write_msg(send, &Msg::error(code::IO, e.to_string())).await?;
    }
    let _ = send.finish();
    Ok(())
}

/// Send heartbeats; a relay that stops acknowledging them is gone.
async fn heartbeats(mut send: quinn::SendStream, mut recv: quinn::RecvStream, every: Duration, conn: quinn::Connection) {
    let mut seq = 0;
    loop {
        tokio::time::sleep(every).await;
        seq += 1;
        if write_msg(&mut send, &Msg::Heartbeat { seq }).await.is_err() {
            break;
        }
        match tokio::time::timeout(every * 3, read_msg(&mut recv)).await {
            Ok(Ok(Msg::HeartbeatAck { .. })) => {}
            Ok(Ok(Msg::Refused { code, message })) => {
                tracing::warn!(%code, %message, "relay ended the session");
                break;
            }
            _ => break,
        }
    }
    conn.close(0u32.into(), b"heartbeat lost");
}
