//! `tessera-shield`: a regional shield node on Pingora.

// Pingora's C dependencies link against the release CRT; harmless in debug builds.
#![allow(linker_messages)]

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use clap::Parser;
use pingora::http::ResponseHeader;
use pingora::prelude::*;
use pingora::server::configuration::ServerConf;
use tessera_connector::config::{SECRETS_FILE, Secrets};
use tessera_core::vault::KeyWrapper;
use tessera_shield::node::{AUTH_HEADER, FORWARDED_HEADER, PREFETCH_HEADER, health_loop};
use tessera_shield::{ConnectorOrigin, HttpOrigin, Node, NodeRequest, Origin, Peer, Ring, Shield, ShieldConfig};

#[derive(Parser)]
#[command(about = "Tessera regional shield node (Pingora)")]
struct Args {
    #[arg(long, default_value = "127.0.0.1:18080")]
    listen: String,
    #[arg(long, default_value = "s1")]
    node_id: String,
    /// Cluster members `id=url,...` (this node included). Default: a one-node ring.
    #[arg(long, value_delimiter = ',')]
    peers: Vec<String>,
    /// `connector` (tenants' storage via D0) or an HTTP origin base URL.
    #[arg(long, default_value = "http://127.0.0.1:19100")]
    origin: String,
    #[arg(long, env = "TESSERA_DATABASE_URL", default_value = "postgres://tessera_app@127.0.0.1:55432/tessera")]
    database_url: String,
    /// Cluster key; without it the node accepts unauthenticated requests (dev only).
    #[arg(long, env = "TESSERA_SHIELD_KEY")]
    key: Option<String>,
    /// Earlier cluster keys still accepted during a rotation (comma-separated).
    #[arg(long, env = "TESSERA_SHIELD_KEYS_PREVIOUS", value_delimiter = ',', hide_env_values = true)]
    previous_keys: Vec<String>,
    /// CTA-5007 CAT keys accepted instead of the cluster key: `kid=<base64url>,...`.
    #[arg(long, env = "TESSERA_SHIELD_CAT_KEYS", value_delimiter = ',', hide_env_values = true)]
    cat_keys: Vec<String>,
    #[arg(long, default_value_t = 1024)]
    slice_kib: u64,
    #[arg(long, default_value_t = 2048)]
    cache_mib: u64,
    /// Disk (NVMe) tier directory; wiped at start.
    #[arg(long)]
    disk_dir: Option<PathBuf>,
    #[arg(long, default_value_t = 0)]
    disk_mib: u64,
    #[arg(long, default_value_t = 64)]
    origin_concurrency: usize,
    #[arg(long, default_value_t = 2)]
    prefetch: u32,
    /// Origin budget, requests per second (0 = unlimited) and burst.
    #[arg(long, default_value_t = 0.0)]
    origin_rps: f64,
    #[arg(long, default_value_t = 50.0)]
    origin_burst: f64,
    #[arg(long, default_value_t = 2000)]
    budget_wait_ms: u64,
    #[arg(long, default_value_t = 2000)]
    manifest_ttl_ms: u64,
    #[arg(long, default_value_t = 8)]
    threads: usize,
    /// This node's region: region pinning is enforced for it (`--origin connector`).
    #[arg(long, env = "TESSERA_REGION")]
    region: Option<String>,
}

struct ShieldService {
    node: Arc<Node>,
    /// CMCD request logs (ClickHouse), with the runtime its writer tasks run on.
    qoe: Option<(tessera_analytics::Analytics, tokio::runtime::Runtime)>,
}

/// What a request carried for the CMCD log.
struct CmcdContext {
    cmcd: tessera_analytics::cmcd::Cmcd,
    tenant: uuid::Uuid,
    asset: uuid::Uuid,
    user_agent: String,
    country: Option<String>,
}

#[async_trait]
impl ProxyHttp for ShieldService {
    type CTX = ();

    fn new_ctx(&self) {}

    async fn upstream_peer(&self, _session: &mut Session, _ctx: &mut ()) -> Result<Box<HttpPeer>> {
        // Never reached: request_filter answers every request.
        Err(pingora::Error::new_str("the shield answers from its own cache"))
    }

    async fn request_filter(&self, session: &mut Session, _ctx: &mut ()) -> Result<bool> {
        let started = std::time::Instant::now();
        let (method, path, range, auth, fwd, prefetch, cmcd, cat, traceparent) = {
            let h = session.req_header();
            let get = |n: &str| h.headers.get(n).and_then(|v| v.to_str().ok()).map(str::to_string);
            let header = |n: &str| h.headers.get(n).and_then(|v| v.to_str().ok());
            let cmcd = self.qoe.as_ref().and_then(|_| {
                let (tenant, asset) = tessera_shield::qoe::target_of(h.uri.path())?;
                let q = tessera_shield::qoe::cmcd_query(h.uri.query());
                Some(CmcdContext {
                    cmcd: tessera_analytics::cmcd::Cmcd::from_request(q.as_deref(), header)?,
                    tenant,
                    asset,
                    user_agent: get("user-agent").unwrap_or_default(),
                    country: tessera_analytics::client_info::country_from(header),
                })
            });
            (
                h.method.as_str().to_string(),
                h.uri.path().to_string(),
                get("range"),
                // The cluster key, or the same key as a bearer token (Prometheus scrapes).
                get(AUTH_HEADER).or_else(|| {
                    get("authorization").and_then(|v| v.strip_prefix("Bearer ").map(str::to_string))
                }),
                get(FORWARDED_HEADER),
                get(PREFETCH_HEADER).is_some_and(|v| v == "1"),
                cmcd,
                tessera_tokens::cat::from_request(h.uri.query(), header(tessera_tokens::cat::HEADER))
                    .into_iter()
                    .map(str::to_string)
                    .collect::<Vec<_>>(),
                get(tessera_telemetry::TRACEPARENT),
            )
        };
        // Phase 5 live: workers push parts, segments and playlists.
        if method == "PUT" {
            let mut body = bytes::BytesMut::new();
            while let Some(chunk) = session.read_request_body().await? {
                body.extend_from_slice(&chunk);
            }
            let r = self.node.push(&path, auth.as_deref(), fwd.as_deref(), body.freeze()).await;
            let mut h = ResponseHeader::build(r.status, Some(1))?;
            h.insert_header("content-length", r.body.len().to_string())?;
            session.write_response_header(Box::new(h), r.body.is_empty()).await?;
            if !r.body.is_empty() {
                session.write_response_body(Some(r.body), true).await?;
            }
            return Ok(true);
        }
        let r = self
            .node
            .handle(NodeRequest {
                method: &method,
                path: &path,
                range: range.as_deref(),
                auth: auth.as_deref(),
                forwarded_by: fwd.as_deref(),
                prefetch,
                cat: cat.iter().map(String::as_str).collect(),
                traceparent: traceparent.as_deref(),
            })
            .await;
        if let (Some((a, _)), Some(c)) = (&self.qoe, cmcd) {
            let client = tessera_analytics::client_info::classify(&c.user_agent);
            let cache = r.headers.iter().find(|(k, _)| *k == "x-shield").map(|(_, v)| v.clone()).unwrap_or_default();
            let row = tessera_analytics::CmcdRow {
                tenant_id: c.tenant,
                asset_id: c.asset,
                received_at: tessera_analytics::ch_time(time::OffsetDateTime::now_utc()),
                source: "shield".into(),
                node: a.node.clone(),
                region: a.region.clone(),
                path: path.chars().take(256).collect(),
                status: r.status,
                bytes: r.body.len() as u64,
                duration_ms: started.elapsed().as_millis().min(u32::MAX as u128) as u32,
                cache,
                device: client.device.into(),
                os: client.os.into(),
                browser: client.browser.into(),
                country: c.country.unwrap_or_default(),
                retention_days: tessera_analytics::schema::cmcd_retention_days(""),
                ..Default::default()
            }
            .with_cmcd(&c.cmcd);
            a.cmcd.push(&row);
        }
        let mut h = ResponseHeader::build(r.status, Some(r.headers.len() + 1))?;
        h.insert_header("content-length", r.body.len().to_string())?;
        for (k, v) in r.headers {
            h.insert_header(k, v)?;
        }
        session.write_response_header(Box::new(h), r.body.is_empty()).await?;
        if !r.body.is_empty() {
            session.write_response_body(Some(r.body), true).await?;
        }
        Ok(true)
    }
}

fn main() -> anyhow::Result<()> {
    let secrets = Secrets::load(SECRETS_FILE)?;
    for key in [
        "TESSERA_MASTER_KEY",
        "TESSERA_MASTER_KEYS",
        "TESSERA_MASTER_KEY_ID",
        "TESSERA_DATABASE_URL",
        "TESSERA_SHIELD_KEY",
        "TESSERA_SHIELD_KEYS_PREVIOUS",
        "TESSERA_DEV",
        "TESSERA_CLICKHOUSE_URL",
        "TESSERA_CLICKHOUSE_DATABASE",
        "TESSERA_CLICKHOUSE_USER",
        "TESSERA_CLICKHOUSE_PASSWORD",
        "TESSERA_REGION",
        "TESSERA_REGIONS",
    ] {
        if std::env::var_os(key).is_none()
            && let Some(v) = secrets.get(key)
        {
            // SAFETY: before any thread exists.
            unsafe { std::env::set_var(key, v) };
        }
    }
    let _telemetry = tessera_telemetry::init("tessera-shield", tracing_subscriber::EnvFilter::new("warn"));
    let args = Args::parse();
    let regions = tessera_core::region::Regions::parse(&std::env::var("TESSERA_REGIONS").unwrap_or_default(), args.region.as_deref())
        .map_err(anyhow::Error::msg)?;
    let budget_wait = Duration::from_millis(args.budget_wait_ms);
    let origin: Arc<dyn Origin> = if args.origin == "connector" {
        let keys = KeyWrapper::from_env()?.ok_or_else(|| anyhow::anyhow!("--origin connector needs TESSERA_MASTER_KEY (or TESSERA_MASTER_KEYS)"))?;
        // Tenants' storage endpoints: public addresses only (DNS rebinding), except in
        // development (TESSERA_DEV=1) where local MinIO/RustFS is the point.
        let dev = std::env::var("TESSERA_DEV").is_ok_and(|v| v == "1" || v.eq_ignore_ascii_case("true"));
        tessera_connector::egress::guard_storage(!dev);
        Arc::new(ConnectorOrigin::new(&args.database_url, keys, budget_wait))
    } else {
        Arc::new(HttpOrigin::new(&args.origin))
    };
    let shield = Shield::new(
        ShieldConfig {
            slice_size: args.slice_kib << 10,
            ram_bytes: args.cache_mib << 20,
            disk: args.disk_dir.clone().map(|d| (d, args.disk_mib << 20)),
            origin_concurrency: args.origin_concurrency,
            prefetch_segments: args.prefetch,
            mutable_ttl: Duration::from_millis(args.manifest_ttl_ms),
            max_stale: Duration::from_secs(24 * 3600),
            origin_budget: (args.origin_rps > 0.0).then_some((args.origin_rps, args.origin_burst)),
            budget_wait,
        },
        origin,
    )?;
    let self_url = format!("http://{}", args.listen);
    let ring = if args.peers.is_empty() {
        Ring::single(&args.node_id, &self_url)
    } else {
        let peers = args
            .peers
            .iter()
            .map(|p| {
                let (id, url) = p.split_once('=').ok_or_else(|| anyhow::anyhow!("peer must be id=url: {p}"))?;
                Ok(Peer::new(id, url))
            })
            .collect::<anyhow::Result<Vec<_>>>()?;
        anyhow::ensure!(peers.iter().any(|p| p.id == args.node_id), "--peers must include this node ({})", args.node_id);
        Ring::new(&args.node_id, peers)
    };
    let ring = Arc::new(ring);
    if args.key.is_none() {
        eprintln!("warning: no TESSERA_SHIELD_KEY: accepting unauthenticated requests");
    }
    let cat_keys = args
        .cat_keys
        .iter()
        .filter(|kv| !kv.is_empty())
        .map(|kv| {
            use base64::Engine;
            let (kid, k) = kv.split_once('=').ok_or_else(|| anyhow::anyhow!("CAT keys are kid=<base64url>"))?;
            let key = base64::engine::general_purpose::URL_SAFE_NO_PAD.decode(k.trim_end_matches('=')).map_err(|_| anyhow::anyhow!("CAT key {kid} is not base64url"))?;
            Ok((kid.to_string(), key))
        })
        .collect::<anyhow::Result<Vec<_>>>()?;
    let mut node = Node::new(shield, ring.clone(), args.key.clone()).with_cat_keys(cat_keys).with_previous_keys(args.previous_keys.clone());
    if let Some(r) = regions.local.as_deref().filter(|_| args.origin == "connector") {
        node = node.with_region(Arc::new(tessera_shield::RegionGate::new(r, &args.database_url)));
    }
    let node = Arc::new(node);

    // Peer health checks on their own runtime.
    if ring.peers.len() > 1 {
        let r = ring.clone();
        std::thread::spawn(move || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("runtime")
                .block_on(health_loop(r, Duration::from_secs(1)));
        });
    }

    let conf = ServerConf {
        threads: args.threads,
        ..Default::default()
    };
    let mut server = Server::new_with_opt_and_conf(None::<Opt>, conf);
    server.bootstrap();
    let qoe = match tessera_analytics::ClickHouse::from_env()? {
        Some(ch) => {
            // SAFETY: no other thread reads the environment yet.
            if std::env::var_os("TESSERA_NODE_ID").is_none() {
                unsafe { std::env::set_var("TESSERA_NODE_ID", &args.node_id) };
            }
            let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(1).enable_all().build()?;
            let a = rt.block_on(tessera_analytics::Analytics::start(ch, Default::default()))?;
            eprintln!("CMCD request logs to ClickHouse ({})", a.ch.database());
            Some((a, rt))
        }
        None => None,
    };
    let mut svc = http_proxy_service(&server.configuration, ShieldService { node, qoe });
    svc.add_tcp(&args.listen);
    server.add_service(svc);
    eprintln!(
        "tessera-shield {} listening on {} ({} peers, origin {})",
        args.node_id,
        args.listen,
        ring.peers.len(),
        args.origin
    );
    server.run_forever();
}
