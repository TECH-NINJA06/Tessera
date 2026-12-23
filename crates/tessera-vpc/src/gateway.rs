//! The control-plane end of the job channel: authenticates pool certificates, holds each worker's stream, and
//! dispatches jobs to a pool's connected workers.

use std::collections::HashMap;
use std::pin::Pin;
use std::sync::atomic::Ordering;
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant};

use futures::Stream;
use prost::Message;
use serde_json::json;
use tokio::sync::{mpsc, oneshot, watch};
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status, Streaming};
use uuid::Uuid;

use crate::proto::{self, ControlMessage, WorkerMessage, control_message, worker_message};
use crate::tap::Tap;
use crate::tls::{Counting, PeerInfo, TlsConn};

/// What a worker reported for a job.
#[derive(Debug, Clone, PartialEq)]
pub enum Outcome {
    Ok(Vec<u8>),
    Failed { kind: String, code: String, detail: String, retry_after_s: u64 },
}

#[derive(Debug, thiserror::Error)]
pub enum DispatchError {
    #[error("no worker of VPC pool {0} is connected")]
    NoWorker(Uuid),
    #[error("the VPC worker's stream closed before the job finished")]
    Lost,
    #[error("the VPC job did not finish within {0:?}")]
    Timeout(Duration),
}

#[derive(Debug, Clone, Default)]
pub struct JobMeta {
    pub asset: Option<Uuid>,
    pub revision: Option<Uuid>,
}

struct Pending {
    done: oneshot::Sender<Outcome>,
    kind: String,
    meta: JobMeta,
}

struct Session {
    id: Uuid,
    pool: Uuid,
    tenant: Uuid,
    name: String,
    tx: mpsc::Sender<Result<ControlMessage, Status>>,
    pending: Mutex<HashMap<String, Pending>>,
    closed: watch::Sender<bool>,
    tap: Arc<Tap>,
}

impl Session {
    async fn send(&self, msg: ControlMessage) -> bool {
        self.tap.record(&format!("out.{}", control_kind(&msg)), &msg.encode_to_vec());
        self.tx.send(Ok(msg)).await.is_ok()
    }

    fn is_closed(&self) -> bool {
        *self.closed.borrow()
    }
}

fn control_kind(m: &ControlMessage) -> &'static str {
    match &m.msg {
        Some(control_message::Msg::Welcome(_)) => "welcome",
        Some(control_message::Msg::Job(_)) => "job",
        Some(control_message::Msg::Cancel(_)) => "cancel",
        None => "empty",
    }
}

pub(crate) fn worker_kind(m: &WorkerMessage) -> &'static str {
    match &m.msg {
        Some(worker_message::Msg::Hello(_)) => "hello",
        Some(worker_message::Msg::Progress(_)) => "progress",
        Some(worker_message::Msg::Result(_)) => "result",
        Some(worker_message::Msg::Usage(_)) => "usage",
        Some(worker_message::Msg::Heartbeat(_)) => "heartbeat",
        None => "empty",
    }
}

/// This process's connected VPC workers, by pool.
static POOLS: LazyLock<Mutex<HashMap<Uuid, Vec<Arc<Session>>>>> = LazyLock::new(Default::default);

fn register(s: Arc<Session>) {
    POOLS.lock().unwrap().entry(s.pool).or_default().push(s);
}

fn close(s: &Arc<Session>) {
    s.closed.send_replace(true);
    let mut m = POOLS.lock().unwrap();
    if let Some(v) = m.get_mut(&s.pool) {
        v.retain(|o| o.id != s.id);
        if v.is_empty() {
            m.remove(&s.pool);
        }
    }
    drop(m);
    s.pending.lock().unwrap().clear();
}

/// Workers of `pool` connected to this process.
pub fn connected(pool: Uuid) -> usize {
    POOLS.lock().unwrap().get(&pool).map(|v| v.iter().filter(|s| !s.is_closed()).count()).unwrap_or(0)
}

fn pick(pool: Uuid) -> Option<Arc<Session>> {
    let m = POOLS.lock().unwrap();
    m.get(&pool)?.iter().filter(|s| !s.is_closed()).min_by_key(|s| s.pending.lock().unwrap().len()).cloned()
}

/// Send `job` to a worker of `pool` (waiting up to `wait` for one to connect) and wait up to `timeout` for its result.
pub async fn dispatch(pool: Uuid, mut job: proto::Job, meta: JobMeta, wait: Duration, timeout: Duration) -> Result<Outcome, DispatchError> {
    let deadline = Instant::now() + wait;
    let session = loop {
        if let Some(s) = pick(pool) {
            break s;
        }
        if Instant::now() >= deadline {
            return Err(DispatchError::NoWorker(pool));
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    if job.job_id.is_empty() {
        job.job_id = Uuid::now_v7().to_string();
    }
    let id = job.job_id.clone();
    let (done, rx) = oneshot::channel();
    session.pending.lock().unwrap().insert(id.clone(), Pending { done, kind: job.kind.clone(), meta });
    if !session.send(ControlMessage { msg: Some(control_message::Msg::Job(job)) }).await {
        session.pending.lock().unwrap().remove(&id);
        return Err(DispatchError::Lost);
    }
    match tokio::time::timeout(timeout, rx).await {
        Ok(Ok(o)) => Ok(o),
        Ok(Err(_)) => Err(DispatchError::Lost),
        Err(_) => {
            session.pending.lock().unwrap().remove(&id);
            let _ = session.send(ControlMessage { msg: Some(control_message::Msg::Cancel(proto::Cancel { job_id: id })) }).await;
            Err(DispatchError::Timeout(timeout))
        }
    }
}

/// The gateway service. Cheap to clone.
#[derive(Clone)]
pub struct Gateway {
    db: tessera_db::Db,
    tap: Arc<Tap>,
    recheck: Duration,
}

impl Gateway {
    pub fn new(db: tessera_db::Db) -> Self {
        Gateway { db, tap: Arc::new(Tap::default()), recheck: Duration::from_secs(10) }
    }

    pub fn with_tap(mut self, tap: Arc<Tap>) -> Self {
        self.tap = tap;
        self
    }

    /// How often open streams re-check their certificate (revocation takes effect within this).
    pub fn recheck_every(mut self, d: Duration) -> Self {
        self.recheck = d;
        self
    }

    pub fn tap(&self) -> Arc<Tap> {
        self.tap.clone()
    }

    async fn authorize(&self, fingerprint: &[u8]) -> Result<tessera_db::vpc::CertAuth, Status> {
        let mut c = self.db.pool().acquire().await.map_err(|_| Status::unavailable("database unavailable"))?;
        let auth = tessera_db::vpc::lookup_cert(&mut c, fingerprint)
            .await
            .map_err(|_| Status::unavailable("database unavailable"))?
            .ok_or_else(|| Status::permission_denied("vpc.cert_unknown"))?;
        match auth.refusal(time::OffsetDateTime::now_utc()) {
            Some(code) => Err(Status::permission_denied(code)),
            None => Ok(auth),
        }
    }

    /// Serve mutual-TLS connections from `listener` until the process stops.
    pub async fn serve(self, listener: tokio::net::TcpListener, tls: Arc<rustls::ServerConfig>) -> anyhow::Result<()> {
        let acceptor = tokio_rustls::TlsAcceptor::from(tls);
        let (tx, rx) = mpsc::channel::<Result<TlsConn, std::io::Error>>(16);
        let tap = self.tap.clone();
        tokio::spawn(async move {
            loop {
                let (tcp, addr) = match listener.accept().await {
                    Ok(x) => x,
                    Err(e) => {
                        tracing::warn!(error = %e, "vpc gateway accept failed");
                        tokio::time::sleep(Duration::from_millis(100)).await;
                        continue;
                    }
                };
                let (acceptor, tx, tap) = (acceptor.clone(), tx.clone(), tap.clone());
                tokio::spawn(async move {
                    match tokio::time::timeout(Duration::from_secs(10), acceptor.accept(Counting::new(tcp, tap))).await {
                        Ok(Ok(s)) => {
                            let _ = tx.send(Ok(TlsConn::new(s))).await;
                        }
                        Ok(Err(e)) => tracing::info!(%addr, error = %e, "vpc handshake refused"),
                        Err(_) => tracing::info!(%addr, "vpc handshake timed out"),
                    }
                });
            }
        });
        tonic::transport::Server::builder()
            .http2_keepalive_interval(Some(Duration::from_secs(20)))
            .add_service(proto::job_channel_server::JobChannelServer::new(self))
            .serve_with_incoming(ReceiverStream::new(rx))
            .await?;
        Ok(())
    }
}

async fn record_usage(db: &tessera_db::Db, s: &Session, kind: &str, meta: &JobMeta, u: &proto::Usage) -> Result<(), tessera_db::sqlx::Error> {
    use tessera_db::usage;
    let detail = json!({"pool_id": s.pool, "worker": s.name, "job_kind": kind, "job_id": u.job_id});
    let secs = if u.worker_seconds.is_finite() { u.worker_seconds.max(0.0) } else { 0.0 };
    let mut tx = db.tenant_tx(s.tenant).await?;
    for (k, q) in [
        (usage::VPC_JOBS, 1.0),
        (usage::VPC_WORKER_SECONDS, secs),
        (usage::VPC_SOURCE_BYTES_READ, u.source_bytes_read as f64),
        (usage::VPC_BYTES_WRITTEN, u.bytes_written as f64),
    ] {
        usage::record(&mut tx, s.tenant, k, q, meta.asset, meta.revision, Some(&detail)).await?;
    }
    tx.commit().await
}

async fn read_loop(db: tessera_db::Db, s: Arc<Session>, mut inbound: Streaming<WorkerMessage>) {
    let mut closed = s.closed.subscribe();
    loop {
        let m = tokio::select! {
            m = inbound.message() => m,
            _ = closed.changed() => break,
        };
        let m = match m {
            Ok(Some(m)) => m,
            Ok(None) => break,
            Err(e) => {
                tracing::info!(pool = %s.pool, worker = %s.name, error = %e.message(), "vpc stream ended");
                break;
            }
        };
        s.tap.record(&format!("in.{}", worker_kind(&m)), &m.encode_to_vec());
        match m.msg {
            Some(worker_message::Msg::Usage(u)) => {
                let meta = s.pending.lock().unwrap().get(&u.job_id).map(|p| (p.kind.clone(), p.meta.clone()));
                if let Some((kind, meta)) = meta
                    && let Err(e) = record_usage(&db, &s, &kind, &meta, &u).await
                {
                    tracing::warn!(pool = %s.pool, error = %e, "vpc usage not recorded");
                }
            }
            Some(worker_message::Msg::Result(r)) => {
                let Some(p) = s.pending.lock().unwrap().remove(&r.job_id) else { continue };
                let outcome = match r.outcome {
                    Some(proto::job_result::Outcome::OkJson(b)) => Outcome::Ok(b),
                    Some(proto::job_result::Outcome::Failure(f)) => Outcome::Failed { kind: f.kind, code: f.code, detail: f.detail, retry_after_s: f.retry_after_s },
                    None => Outcome::Failed { kind: crate::failure::RETRY.into(), code: "vpc.empty_result".into(), detail: String::new(), retry_after_s: 0 },
                };
                let _ = p.done.send(outcome);
            }
            Some(worker_message::Msg::Progress(p)) => tracing::debug!(job = %p.job_id, stage = %p.stage, fraction = p.fraction, "vpc progress"),
            _ => {}
        }
    }
    close(&s);
}

async fn recheck_loop(db: tessera_db::Db, s: Arc<Session>, fingerprint: [u8; 32], every: Duration) {
    let mut closed = s.closed.subscribe();
    loop {
        tokio::select! {
            _ = tokio::time::sleep(every) => {}
            _ = closed.changed() => return,
        }
        let Ok(mut c) = db.pool().acquire().await else { continue };
        let refusal = match tessera_db::vpc::lookup_cert(&mut c, &fingerprint).await {
            Ok(Some(a)) => a.refusal(time::OffsetDateTime::now_utc()),
            Ok(None) => Some("vpc.cert_unknown"),
            Err(_) => continue,
        };
        if let Some(code) = refusal {
            tracing::warn!(pool = %s.pool, worker = %s.name, code, "vpc stream closed: certificate no longer valid");
            let _ = s.tx.send(Err(Status::permission_denied(code))).await;
            close(&s);
            return;
        }
    }
}

type ControlStream = Pin<Box<dyn Stream<Item = Result<ControlMessage, Status>> + Send + 'static>>;

#[tonic::async_trait]
impl proto::job_channel_server::JobChannel for Gateway {
    type OpenStream = ControlStream;

    async fn open(&self, req: Request<Streaming<WorkerMessage>>) -> Result<Response<ControlStream>, Status> {
        let fingerprint = req
            .extensions()
            .get::<PeerInfo>()
            .and_then(|p| p.fingerprint)
            .ok_or_else(|| Status::unauthenticated("vpc.no_client_certificate"))?;
        let auth = self.authorize(&fingerprint).await?;
        let mut inbound = req.into_inner();
        let hello = match tokio::time::timeout(Duration::from_secs(10), inbound.message()).await {
            Ok(Ok(Some(m))) => m,
            _ => return Err(Status::invalid_argument("vpc.hello_expected")),
        };
        self.tap.record("in.hello", &hello.encode_to_vec());
        let Some(worker_message::Msg::Hello(h)) = hello.msg else {
            return Err(Status::invalid_argument("vpc.hello_expected"));
        };
        let (tx, rx) = mpsc::channel(64);
        let (closed, _) = watch::channel(false);
        let s = Arc::new(Session {
            id: Uuid::now_v7(),
            pool: auth.pool_id,
            tenant: auth.tenant_id,
            name: h.worker_name.chars().take(100).collect(),
            tx,
            pending: Mutex::new(HashMap::new()),
            closed,
            tap: self.tap.clone(),
        });
        if let Ok(mut tx) = self.db.tenant_tx(auth.tenant_id).await
            && tessera_db::vpc::touch_pool(&mut tx, auth.tenant_id, auth.pool_id).await.is_ok()
        {
            let _ = tx.commit().await;
        }
        let welcome = proto::Welcome { pool_id: auth.pool_id.to_string(), tenant_id: auth.tenant_id.to_string(), session_id: s.id.to_string() };
        s.send(ControlMessage { msg: Some(control_message::Msg::Welcome(welcome)) }).await;
        register(s.clone());
        self.tap.welcomes.fetch_add(1, Ordering::Relaxed);
        tracing::info!(pool = %auth.pool_id, pool_name = %auth.pool_name, worker = %s.name, "vpc worker connected");
        tokio::spawn(read_loop(self.db.clone(), s.clone(), inbound));
        tokio::spawn(recheck_loop(self.db.clone(), s, fingerprint, self.recheck));
        Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
    }
}
