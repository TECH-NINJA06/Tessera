//! The worker end of the job channel: dial out over mutual TLS, take jobs, report back, reconnect on any loss.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use futures::future::BoxFuture;
use prost::Message;
use tokio::sync::{Semaphore, mpsc, watch};
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::{Endpoint, Uri};
use uuid::Uuid;

use crate::proto::{self, WorkerMessage, control_message, worker_message};
use crate::tap::Tap;
use crate::tls::Counting;

/// How a worker reaches the gateway. The key is the pool certificate's.
#[derive(Clone)]
pub struct ClientConfig {
    /// `host:port` of the gateway.
    pub gateway: String,
    /// The name the gateway's certificate carries.
    pub server_name: String,
    pub ca_pem: String,
    pub cert_pem: String,
    pub key_pem: tessera_core::SecretString,
    pub worker_name: String,
    pub slots: usize,
    pub connections: Vec<Uuid>,
}

impl std::fmt::Debug for ClientConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClientConfig").field("gateway", &self.gateway).field("worker", &self.worker_name).finish()
    }
}

/// What a job used, reported back for metering.
#[derive(Debug, Clone, Default)]
pub struct UsageReport {
    pub worker_seconds: f64,
    pub source_bytes_read: u64,
    pub bytes_written: u64,
}

pub struct JobReport {
    pub result: Result<Vec<u8>, proto::StepFailure>,
    pub usage: UsageReport,
}

/// Runs the jobs the gateway sends (the worker's steps, in the customer's account).
pub trait JobHandler: Send + Sync + 'static {
    fn run(&self, job: proto::Job) -> BoxFuture<'static, JobReport>;
}

type Out = mpsc::Sender<WorkerMessage>;

async fn send(out: &Out, tap: &Tap, msg: worker_message::Msg) -> bool {
    let m = WorkerMessage { msg: Some(msg) };
    tap.record(&format!("out.{}", crate::gateway::worker_kind(&m)), &m.encode_to_vec());
    out.send(m).await.is_ok()
}

/// One session: connect, say hello, run jobs until the stream ends. Returns why it ended.
pub async fn session(cfg: &ClientConfig, handler: Arc<dyn JobHandler>, tap: Arc<Tap>) -> anyhow::Result<()> {
    let tls = tokio_rustls::TlsConnector::from(crate::tls::client_config(&cfg.ca_pem, &cfg.cert_pem, cfg.key_pem.expose())?);
    let name = rustls::pki_types::ServerName::try_from(cfg.server_name.clone())?;
    let (addr, ctap) = (cfg.gateway.clone(), tap.clone());
    let connector = tower::service_fn(move |_: Uri| {
        let (tls, name, addr, tap) = (tls.clone(), name.clone(), addr.clone(), ctap.clone());
        async move {
            let tcp = tokio::net::TcpStream::connect(&addr).await?;
            let s = tls.connect(name, Counting::new(tcp, tap)).await?;
            Ok::<_, std::io::Error>(hyper_util::rt::TokioIo::new(s))
        }
    });
    let channel = Endpoint::from_shared(format!("http://{}", cfg.gateway))?
        .connect_timeout(Duration::from_secs(10))
        .http2_keep_alive_interval(Duration::from_secs(20))
        .keep_alive_while_idle(true)
        .connect_with_connector(connector)
        .await?;
    let mut client = proto::job_channel_client::JobChannelClient::new(channel);
    let (out, rx) = mpsc::channel::<WorkerMessage>(64);
    let hello = proto::Hello {
        worker_name: cfg.worker_name.clone(),
        version: env!("CARGO_PKG_VERSION").into(),
        connections: cfg.connections.iter().map(|c| c.to_string()).collect(),
        slots: cfg.slots as u32,
    };
    send(&out, &tap, worker_message::Msg::Hello(hello)).await;
    let mut inbound = client.open(ReceiverStream::new(rx)).await?.into_inner();
    let slots = Arc::new(Semaphore::new(cfg.slots.max(1)));
    let mut running: HashMap<String, tokio::task::AbortHandle> = HashMap::new();
    let mut tick = tokio::time::interval(Duration::from_secs(15));
    let ended = loop {
        let m = tokio::select! {
            m = inbound.message() => m,
            _ = tick.tick() => {
                let at = time::OffsetDateTime::now_utc().unix_timestamp() as u64 * 1000;
                send(&out, &tap, worker_message::Msg::Heartbeat(proto::Heartbeat { at_ms: at })).await;
                continue;
            }
        };
        let m = match m {
            Ok(Some(m)) => m,
            Ok(None) => break Ok(()),
            Err(e) => break Err(anyhow::anyhow!("{}: {}", e.code(), e.message())),
        };
        tap.record(&format!("in.{}", match &m.msg {
            Some(control_message::Msg::Welcome(_)) => "welcome",
            Some(control_message::Msg::Job(_)) => "job",
            Some(control_message::Msg::Cancel(_)) => "cancel",
            None => "empty",
        }), &m.encode_to_vec());
        running.retain(|_, h| !h.is_finished());
        match m.msg {
            Some(control_message::Msg::Welcome(w)) => {
                tap.welcomes.fetch_add(1, Ordering::Relaxed);
                tracing::info!(pool = %w.pool_id, session = %w.session_id, "connected to the Tessera control plane");
            }
            Some(control_message::Msg::Job(job)) => {
                let (out, tap, handler, slots) = (out.clone(), tap.clone(), handler.clone(), slots.clone());
                let id = job.job_id.clone();
                let task = tokio::spawn(async move {
                    let Ok(_permit) = slots.acquire_owned().await else { return };
                    let started = Instant::now();
                    let job_id = job.job_id.clone();
                    let mut report = handler.run(job).await;
                    if report.usage.worker_seconds == 0.0 {
                        report.usage.worker_seconds = started.elapsed().as_secs_f64();
                    }
                    let u = proto::Usage {
                        job_id: job_id.clone(),
                        worker_seconds: report.usage.worker_seconds,
                        source_bytes_read: report.usage.source_bytes_read,
                        bytes_written: report.usage.bytes_written,
                    };
                    send(&out, &tap, worker_message::Msg::Usage(u)).await;
                    let outcome = match report.result {
                        Ok(b) => proto::job_result::Outcome::OkJson(b),
                        Err(f) => proto::job_result::Outcome::Failure(f),
                    };
                    send(&out, &tap, worker_message::Msg::Result(proto::JobResult { job_id, outcome: Some(outcome) })).await;
                });
                running.insert(id, task.abort_handle());
            }
            Some(control_message::Msg::Cancel(c)) => {
                if let Some(h) = running.remove(&c.job_id) {
                    h.abort();
                }
            }
            None => {}
        }
    };
    for h in running.values() {
        h.abort();
    }
    ended
}

/// Keep a session open until `stop` turns true: reconnect after any loss, backing off up to 30 s.
pub async fn run(cfg: ClientConfig, handler: Arc<dyn JobHandler>, tap: Arc<Tap>, mut stop: watch::Receiver<bool>) {
    let mut backoff = Duration::from_millis(250);
    loop {
        let started = Instant::now();
        let r = tokio::select! {
            r = session(&cfg, handler.clone(), tap.clone()) => r,
            _ = stop.wait_for(|s| *s) => return,
        };
        match r {
            Ok(()) => tracing::info!("job channel closed by the control plane; reconnecting"),
            Err(e) => {
                tracing::warn!(error = %e, "job channel lost; reconnecting");
                tap.set_error(&e);
            }
        }
        if started.elapsed() > Duration::from_secs(60) {
            backoff = Duration::from_millis(250);
        }
        tokio::select! {
            _ = tokio::time::sleep(backoff) => {}
            _ = stop.wait_for(|s| *s) => return,
        }
        backoff = (backoff * 2).min(Duration::from_secs(30));
    }
}
