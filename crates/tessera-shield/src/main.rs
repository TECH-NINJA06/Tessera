//! `tessera-shield`: the regional shield prototype on Pingora (Phase 0 E5).
//!
//! Every request is answered in `request_filter` from the slice cache
//! ([`tessera_shield::Shield`]); origin reads go through the shield's own budgeted,
//! single-flight fetcher rather than Pingora's upstream proxying, so misses for the
//! same slice coalesce across all connections. `GET /_stats` returns counters as JSON.
//!
//! ```text
//! tessera-shield --listen 127.0.0.1:18080 --origin http://127.0.0.1:19100
//! ```

use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use clap::Parser;
use pingora::http::ResponseHeader;
use pingora::prelude::*;
use pingora::server::configuration::ServerConf;
use tessera_shield::{Shield, ShieldConfig};

#[derive(Parser)]
#[command(about = "Tessera regional shield prototype (Pingora)")]
struct Args {
    #[arg(long, default_value = "127.0.0.1:18080")]
    listen: String,
    #[arg(long, default_value = "http://127.0.0.1:19100")]
    origin: String,
    #[arg(long, default_value_t = 1024)]
    slice_kib: u64,
    #[arg(long, default_value_t = 2048)]
    cache_mib: u64,
    #[arg(long, default_value_t = 64)]
    origin_concurrency: usize,
    #[arg(long, default_value_t = 2)]
    prefetch: u32,
    /// Pingora worker threads.
    #[arg(long, default_value_t = 8)]
    threads: usize,
}

struct ShieldProxy {
    shield: Arc<Shield>,
}

#[async_trait]
impl ProxyHttp for ShieldProxy {
    type CTX = ();

    fn new_ctx(&self) {}

    async fn upstream_peer(&self, _session: &mut Session, _ctx: &mut ()) -> Result<Box<HttpPeer>> {
        // Never reached: request_filter answers every request.
        Err(pingora::Error::new_str("shield answers from its own cache"))
    }

    async fn request_filter(&self, session: &mut Session, _ctx: &mut ()) -> Result<bool> {
        let path = session.req_header().uri.path().to_string();
        if path == "/_stats" {
            let body = Bytes::from(serde_json::to_vec(&self.shield.stats()).unwrap_or_default());
            let mut h = ResponseHeader::build(200, Some(2))?;
            h.insert_header("content-type", "application/json")?;
            h.insert_header("content-length", body.len().to_string())?;
            session.write_response_header(Box::new(h), false).await?;
            session.write_response_body(Some(body), true).await?;
            return Ok(true);
        }
        let range = session
            .req_header()
            .headers
            .get("range")
            .and_then(|v| v.to_str().ok())
            .map(str::to_string);
        match self.shield.serve(&path, range.as_deref()).await {
            Ok(r) => {
                let mut h = ResponseHeader::build(r.status, Some(5))?;
                h.insert_header("content-length", r.body.len().to_string())?;
                h.insert_header("accept-ranges", "bytes")?;
                h.insert_header("x-shield", if r.hit { "HIT" } else { "MISS" })?;
                if let Some(cr) = r.content_range {
                    h.insert_header("content-range", cr)?;
                }
                session.write_response_header(Box::new(h), false).await?;
                session.write_response_body(Some(r.body), true).await?;
            }
            Err(e) => {
                session.respond_error(e.status()).await?;
            }
        }
        Ok(true)
    }
}

fn main() {
    let args = Args::parse();
    let shield = Shield::new(ShieldConfig {
        origin: args.origin.trim_end_matches('/').to_string(),
        slice_size: args.slice_kib << 10,
        cache_bytes: args.cache_mib << 20,
        origin_concurrency: args.origin_concurrency,
        prefetch_segments: args.prefetch,
    });
    let conf = ServerConf {
        threads: args.threads,
        ..Default::default()
    };
    let mut server = Server::new_with_opt_and_conf(None::<Opt>, conf);
    server.bootstrap();
    let mut svc = http_proxy_service(&server.configuration, ShieldProxy { shield });
    svc.add_tcp(&args.listen);
    server.add_service(svc);
    eprintln!(
        "tessera-shield listening on {} (origin {})",
        args.listen, args.origin
    );
    server.run_forever();
}
