//! Agent <-> relay <-> connector, in process, over real QUIC on loopback: auth,
//! confinement, resumable reads across a dropped tunnel, and the agent's sockets.

use std::sync::Arc;
use std::time::{Duration, Instant};

use rustls::pki_types::{PrivateKeyDer, PrivatePkcs8KeyDer};
use tessera_agent::tls::{Trust, client_config, fingerprint, server_config};
use tessera_agent::{Agent, AgentOptions, RootConfig, Roots};
use tessera_connector::agent::{AGENT_OFFLINE, AgentClient};
use tessera_connector::{Connection, ConnectorError};
use tessera_core::SecretString;
use tessera_relay::{Identity, MemoryDirectory, Relay, RelayConfig};
use uuid::Uuid;

const KEY: &str = "relay-key-0123456789abcdef0123456789";

struct Harness {
    relay: Relay,
    dir: Arc<MemoryDirectory>,
    http: String,
    pin: String,
    nas: tempfile::TempDir,
    conn: Uuid,
}

fn self_signed() -> (rustls::ServerConfig, String) {
    let ck = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let der = ck.cert.der().clone();
    let key = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(ck.signing_key.serialize_der()));
    (server_config(vec![der.clone()], key).unwrap(), fingerprint(&der))
}

async fn start(heartbeat: Duration) -> Harness {
    let (tls, pin) = self_signed();
    let dir = Arc::new(MemoryDirectory::default());
    let relay = Relay::bind(
        RelayConfig { listen: "127.0.0.1:0".parse().unwrap(), tls, name: "test".into(), heartbeat, key: SecretString::new(KEY) },
        dir.clone(),
    )
    .unwrap();
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http = format!("http://{}", l.local_addr().unwrap());
    let router = tessera_relay::http::router(relay.clone());
    tokio::spawn(async move { axum::serve(l, router).await.unwrap() });
    let nas = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(nas.path().join("media/clips")).unwrap();
    Harness { relay, dir, http, pin, nas, conn: Uuid::now_v7() }
}

impl Harness {
    fn enroll(&self, token: &str) {
        self.dir.enroll(token, Identity { tenant_id: Uuid::now_v7(), connection_id: self.conn });
    }

    fn agent(&self, token: &str, trust: Trust) -> Arc<Agent> {
        let a = self.new_agent(token, trust);
        tokio::spawn(a.clone().run());
        a
    }

    /// An agent, not started.
    fn new_agent(&self, token: &str, trust: Trust) -> Arc<Agent> {
        self.new_agent_with(token, trust, false)
    }

    /// With `writable`, also a writable root `tessera` (write-back).
    fn new_agent_with(&self, token: &str, trust: Trust, writable: bool) -> Arc<Agent> {
        let mut cfg = vec![RootConfig { name: "media".into(), path: self.nas.path().join("media"), read_only: true }];
        if writable {
            std::fs::create_dir_all(self.nas.path().join("tessera")).unwrap();
            cfg.push(RootConfig { name: "tessera".into(), path: self.nas.path().join("tessera"), read_only: false });
        }
        let roots = Roots::new(&cfg).unwrap();
        let mut o = AgentOptions::new(
            self.relay.quic_addr().to_string(),
            "localhost".into(),
            SecretString::new(token),
            client_config(&trust).unwrap(),
            roots,
        );
        o.backoff_min = Duration::from_millis(50);
        o.backoff_max = Duration::from_millis(400);
        o.keep_alive = Duration::from_millis(500);
        o.idle_timeout = Duration::from_secs(5);
        Agent::new(o).unwrap()
    }

    fn client(&self) -> AgentClient {
        let mut c = AgentClient::new(&self.http, SecretString::new(KEY), self.conn);
        c.offline_wait = Duration::from_secs(10);
        c
    }
}

async fn until(what: &str, secs: u64, mut f: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(secs);
    while !f() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn md5_hex(b: &[u8]) -> String {
    use md5::{Digest, Md5};
    hex::encode(Md5::digest(b))
}

/// The week 27 tunnel: an agent behind "NAT" (it only dials out) serves stat, list and a resumable read; a tunnel
/// dropped mid-read is resumed from the last byte, not restarted; nothing outside the root is reachable;
#[tokio::test]
async fn tunnel_serves_confined_files_and_resumes_a_dropped_read() {
    let h = start(Duration::from_secs(1)).await;
    let data: Vec<u8> = (0..6u32 << 20).map(|i| (i.wrapping_mul(2654435761) >> 13) as u8).collect();
    std::fs::write(h.nas.path().join("media/clips/big.bin"), &data).unwrap();
    std::fs::write(h.nas.path().join("secret.txt"), b"outside the root").unwrap();
    h.enroll("tsa_good");
    let agent = h.agent("tsa_good", Trust::Pin(h.pin.clone()));
    until("the agent to connect", 10, || agent.connected()).await;
    let client = h.client();
    let status = client.status().await.unwrap();
    assert_eq!((status["online"].as_bool(), status["roots"][0]["name"].as_str()), (Some(true), Some("media")), "{status}");

    // stat (with the agent's MD5) and list.
    let e = client.entry("media/clips/big.bin").await.unwrap();
    assert_eq!((e.size, e.md5.as_deref()), (data.len() as u64, Some(md5_hex(&data).as_str())));
    let listed: Vec<String> = client.list("media/clips").await.unwrap().into_iter().map(|e| e.path).collect();
    assert_eq!(listed, ["media/clips/big.bin"]);

    // Confinement, seen through the whole chain.
    use tessera_connector::opendal::ErrorKind;
    fn kind<T>(r: Result<T, tessera_connector::opendal::Error>) -> Option<ErrorKind> {
        r.err().map(|e| e.kind())
    }
    assert_eq!(kind(client.stat("media/../secret.txt").await), Some(ErrorKind::ConfigInvalid));
    assert_eq!(kind(client.stat("other/secret.txt").await), Some(ErrorKind::NotFound));
    assert_eq!(kind(client.read_range("media/clips/../../secret.txt", 0, 5).await), Some(ErrorKind::ConfigInvalid));
    assert_eq!(kind(client.stat("media/clips/nope.bin").await), Some(ErrorKind::NotFound));

    // A plain ranged read.
    assert_eq!(&client.read_range("media/clips/big.bin", 1000, 10).await.unwrap()[..], &data[1000..1010]);

    // Drop the tunnel once 2 MiB have been served: the read resumes from the bytes
    // the client holds, after the agent reconnects by itself.
    let served_before = agent.bytes_served();
    agent.drop_tunnel_after(served_before + (2 << 20));
    let t0 = Instant::now();
    let got = client.read_range("media/clips/big.bin", 0, data.len() as u64).await.unwrap();
    assert!(got == data, "resumed read returns the exact bytes");
    let served = agent.bytes_served() - served_before;
    let size = data.len() as u64;
    eprintln!(
        "resumed read: {} bytes, agent served {served} ({:.2}x), {} resume(s), {} sessions, {:?}",
        size,
        served as f64 / size as f64,
        client.resumes(),
        agent.sessions(),
        t0.elapsed()
    );
    assert_eq!(agent.sessions(), 2, "the tunnel dropped once and the agent redialed");
    assert!(client.resumes() >= 1);
    assert!(served >= size && served < size + size / 2, "no full restart: served {served} for {size}");
    let reads: Vec<_> = h.relay.reads().into_iter().filter(|r| r.len > 10).collect();
    assert!(reads.len() >= 2 && reads[0].offset == 0 && reads[1].offset > 0, "second read starts where the first stopped: {reads:?}");

    // The agent's sockets: client-only QUIC endpoints, one per dial, none accepting.
    let sockets = agent.sockets();
    assert_eq!(sockets.len(), 2, "{sockets:?}");
    assert!(sockets.iter().all(|s| s.role == "quic-client" && !s.accepts_inbound && s.proto == "udp"));
    // And they really refuse: a QUIC handshake to the live socket fails, and no
    // TCP listener sits on its port.
    let port = sockets.last().unwrap().local.port();
    let mut probe = quinn::Endpoint::client("127.0.0.1:0".parse().unwrap()).unwrap();
    probe.set_default_client_config(quinn::ClientConfig::new(Arc::new(
        quinn::crypto::rustls::QuicClientConfig::try_from(client_config(&Trust::Pin("00".repeat(32))).unwrap()).unwrap(),
    )));
    let dial = probe.connect(format!("127.0.0.1:{port}").parse().unwrap(), "localhost").unwrap();
    let inbound = tokio::time::timeout(Duration::from_secs(3), dial).await;
    assert!(!matches!(inbound, Ok(Ok(_))), "the agent accepted an inbound QUIC connection");
    assert!(tokio::net::TcpStream::connect(("127.0.0.1", port)).await.is_err(), "nothing listens on TCP");
    assert!(agent.connected(), "the probe did not disturb the tunnel");
}

#[tokio::test]
async fn bad_tokens_wrong_pins_and_revoked_tokens_are_refused() {
    let h = start(Duration::from_secs(1)).await;
    // Unknown token: refused at hello, never online.
    let stranger = h.agent("tsa_unknown", Trust::Pin(h.pin.clone()));
    until("a refusal", 10, || stranger.last_error().is_some()).await;
    assert!(stranger.last_error().unwrap().contains("auth.invalid_token"), "{:?}", stranger.last_error());
    assert!(!stranger.connected() && stranger.sessions() == 0 && h.relay.auth_failures() >= 1);
    // Wrong pin: the agent refuses the relay.
    h.enroll("tsa_good");
    let fooled = h.agent("tsa_good", Trust::Pin("ab".repeat(32)));
    until("a TLS failure", 10, || fooled.last_error().is_some()).await;
    assert!(fooled.sessions() == 0, "{:?}", fooled.last_error());
    // A good agent connects; revoking its token ends the session at a heartbeat.
    let good = h.agent("tsa_good", Trust::Pin(h.pin.clone()));
    until("the agent to connect", 10, || good.connected()).await;
    assert_eq!(h.dir.presence.lock().unwrap().last(), Some(&(h.conn, true)));
    h.dir.revoke("tsa_good");
    until("the revoked session to end", 10, || !good.connected()).await;
    until("presence offline", 10, || h.dir.presence.lock().unwrap().last() == Some(&(h.conn, false))).await;
    assert!(!h.relay.status(h.conn).online);
    // The internal API wants the relay key.
    let r = reqwest::get(format!("{}/internal/v1/agents/{}", h.http, h.conn)).await.unwrap();
    assert_eq!(r.status(), 401);
    let bad = AgentClient::new(&h.http, SecretString::new("wrong-key"), h.conn);
    assert!(bad.status().await.is_err());
}

#[tokio::test]
async fn an_agent_that_stays_away_is_agent_offline_not_a_failure() {
    let h = start(Duration::from_secs(1)).await;
    let mut client = h.client();
    client.offline_wait = Duration::from_millis(600);
    let conn = Connection::memory("nas").with_agent(client);
    assert!(conn.read_once());
    let t0 = Instant::now();
    let e = conn.stat("agent:media/clips/a.mp4").await.unwrap_err();
    assert!(matches!(e, ConnectorError::AgentOffline(_)), "{e:?}");
    assert!(e.to_string().contains(AGENT_OFFLINE) && e.type_code() == "agent.offline");
    assert!(t0.elapsed() >= Duration::from_millis(600), "it waited for the agent first");
    let e = conn.read_range("agent:media/clips/a.mp4", 0, 10).await.unwrap_err();
    assert!(matches!(e, ConnectorError::AgentOffline(_)), "{e:?}");

    // The agent comes back within the wait: the same call succeeds.
    std::fs::write(h.nas.path().join("media/clips/a.mp4"), b"0123456789").unwrap();
    h.enroll("tsa_late");
    let mut client = h.client();
    client.offline_wait = Duration::from_secs(15);
    let conn = Connection::memory("nas").with_agent(client);
    let late = h.new_agent("tsa_late", Trust::Pin(h.pin.clone()));
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(500)).await;
        late.run().await
    });
    assert_eq!(&conn.read_range("agent:media/clips/a.mp4", 2, 3).await.unwrap()[..], b"234");
}

/// Week 28 write-back through the whole chain: an output is written in chunks into a part file on the agent; the
/// tunnel is cut after 5 MiB of a 20 MiB file and the write resumes from the part's size (not from zero);
#[tokio::test]
async fn write_back_resumes_a_dropped_tunnel_and_lands_atomically() {
    use tessera_connector::opendal::ErrorKind;
    let h = start(Duration::from_secs(1)).await;
    h.enroll("tsa_write");
    let agent = h.new_agent_with("tsa_write", Trust::Pin(h.pin.clone()), true);
    let run = tokio::spawn(agent.clone().run());
    until("the agent to connect", 10, || agent.connected()).await;
    let client = h.client();
    let status = client.status().await.unwrap();
    assert_eq!(status["features"], serde_json::json!(["write", "delete"]), "{status}");
    assert_eq!(client.writable_roots().await.unwrap(), Some(vec!["tessera".to_string()]));

    let data: Vec<u8> = (0..20u32 << 20).map(|i| (i.wrapping_mul(2654435761) >> 11) as u8).collect();
    let target = h.nas.path().join("tessera/a/r/cmaf/720p/chunk_00001.mp4");
    agent.drop_tunnel_after_received(agent.bytes_received() + (5 << 20));
    let t0 = Instant::now();
    let out = client.write_file("tessera/a/r/cmaf/720p/chunk_00001.mp4", bytes::Bytes::from(data.clone())).await.unwrap();
    let size = data.len() as u64;
    eprintln!(
        "write-back: {size} bytes, sent {} ({:.2}x), agent received {}, resumed {}x, sessions {}, {:?}",
        out.bytes_sent,
        out.bytes_sent as f64 / size as f64,
        agent.bytes_received(),
        out.resumed,
        agent.sessions(),
        t0.elapsed()
    );
    assert!(std::fs::read(&target).unwrap() == data, "the written file is exact");
    assert_eq!(agent.sessions(), 2, "the tunnel dropped once and the agent redialed");
    assert!(out.resumed >= 1 && !out.skipped, "{out:?}");
    assert!(agent.bytes_received() < size + size / 2, "resumed, not restarted: {} received", agent.bytes_received());
    let names: Vec<_> = std::fs::read_dir(target.parent().unwrap()).unwrap().map(|e| e.unwrap().file_name().into_string().unwrap()).collect();
    assert_eq!(names, ["chunk_00001.mp4"], "no part file left");
    let e = client.entry("tessera/a/r/cmaf/720p/chunk_00001.mp4").await.unwrap();
    assert_eq!(e.md5.as_deref(), Some(md5_hex(&data).as_str()));

    // Same content again: nothing is sent.
    let again = client.write_file("tessera/a/r/cmaf/720p/chunk_00001.mp4", bytes::Bytes::from(data.clone())).await.unwrap();
    assert!(again.skipped && again.bytes_sent == 0, "{again:?}");
    // Read-only roots and escapes are refused; nothing lands.
    let ro = client.write_file("media/clips/x.bin", bytes::Bytes::from_static(b"x")).await.unwrap_err();
    assert_eq!(ro.kind(), ErrorKind::PermissionDenied, "{ro}");
    assert!(!h.nas.path().join("media/clips/x.bin").exists());
    assert_eq!(client.write_file("tessera/../x.bin", bytes::Bytes::from_static(b"x")).await.unwrap_err().kind(), ErrorKind::ConfigInvalid);

    // Delete a folder.
    assert!(client.delete("tessera/a").await.unwrap());
    assert!(!h.nas.path().join("tessera/a").exists());
    assert!(!client.delete("tessera/a").await.unwrap());

    // Switched off: the relay sees it go, and it does not redial.
    agent.stop();
    tokio::time::timeout(Duration::from_secs(5), run).await.expect("run returns after stop").unwrap();
    until("the relay to see the agent go", 10, || h.relay.online() == 0).await;
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert_eq!((h.relay.online(), agent.sessions()), (0, 2));
}

/// Week 33: relay key rotation with no failed call. The new key goes live while the
/// old one is still accepted; once the overlap ends the old key is refused.
#[tokio::test]
async fn relay_key_rotation_accepts_the_previous_key_until_removed() {
    let h = start(Duration::from_secs(5)).await;
    let http = reqwest::Client::new();
    let status = |key: &'static str| {
        let (http, url) = (http.clone(), format!("{}/internal/v1/agents/{}", h.http, h.conn));
        async move { http.get(url).bearer_auth(key).send().await.unwrap().status().as_u16() }
    };
    assert_eq!(status(KEY).await, 200);
    assert_eq!(status("relay-key-NEW-0123456789abcdef012345").await, 401);
    // Rotation: a relay started with the new key and the old one as previous.
    let (tls, _) = self_signed();
    let rotated = Relay::bind(
        RelayConfig { listen: "127.0.0.1:0".parse().unwrap(), tls, name: "test".into(), heartbeat: Duration::from_secs(5), key: SecretString::new("relay-key-NEW-0123456789abcdef012345") },
        h.dir.clone(),
    )
    .unwrap();
    rotated.accept_previous_keys(vec![SecretString::new(KEY)]);
    assert!(rotated.key_accepted(KEY) && rotated.key_accepted("relay-key-NEW-0123456789abcdef012345"));
    assert!(!rotated.key_accepted("relay-key-0123456789abcdef012345678X") && !rotated.key_accepted(""));
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/internal/v1/agents/{}", l.local_addr().unwrap(), h.conn);
    let router = tessera_relay::http::router(rotated.clone());
    tokio::spawn(async move { axum::serve(l, router).await.unwrap() });
    let call = |key: &'static str| {
        let (http, url) = (http.clone(), url.clone());
        async move { http.get(url).bearer_auth(key).send().await.unwrap().status().as_u16() }
    };
    // Workers not yet switched keep working; switched ones too.
    assert_eq!(call(KEY).await, 200);
    assert_eq!(call("relay-key-NEW-0123456789abcdef012345").await, 200);
    // The overlap ends.
    rotated.accept_previous_keys(vec![]);
    assert_eq!(call(KEY).await, 401);
    assert_eq!(call("relay-key-NEW-0123456789abcdef012345").await, 200);
}
