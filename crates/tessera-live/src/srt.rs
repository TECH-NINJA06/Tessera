//! SRT ingest (`srt://host:9000?streamid=#!::r=<stream key>,m=publish`): the stream id is checked during the
//! handshake, so a wrong key is refused before any media flows. The payload is MPEG-TS.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures::StreamExt;
use srt_protocol::packet::ServerRejectReason;
use srt_tokio::SrtListener;
use srt_tokio::access::RejectReason;
use tokio::sync::mpsc;

use crate::ffmpeg::InputFormat;
use crate::ingest::{CHANNEL_DEPTH, Handler, IngestStream, Protocol, Refusal};

/// Give up waiting for a PMT (and assume no audio) after this long.
const PROBE_FOR: Duration = Duration::from_secs(3);

/// The stream key in an SRT stream id: the access-control form `#!::r=<key>,m=publish` or the bare key.
pub fn stream_key(stream_id: &str) -> Option<&str> {
    let Some(kv) = stream_id.strip_prefix("#!::") else {
        return Some(stream_id).filter(|s| !s.is_empty() && !s.contains(['=', ',']));
    };
    let mut key = None;
    for (k, v) in kv.split(',').filter_map(|p| p.split_once('=')) {
        match (k, v) {
            ("r", v) => key = Some(v),
            ("m", m) if m != "publish" => return None,
            _ => {}
        }
    }
    key.filter(|k| !k.is_empty())
}

/// Bind the listener; serves until the returned task is dropped. Returns the bound address.
pub async fn bind<H: Handler>(addr: SocketAddr, handler: Arc<H>) -> std::io::Result<(SocketAddr, tokio::task::JoinHandle<()>)> {
    let sock = tokio::net::UdpSocket::bind(addr).await?;
    let local = sock.local_addr()?;
    let (listener, mut incoming) = SrtListener::builder().latency(Duration::from_millis(120)).socket(sock).bind(local).await?;
    let task = tokio::spawn(async move {
        let _keep = listener;
        while let Some(req) = incoming.incoming().next().await {
            let h = handler.clone();
            tokio::spawn(async move {
                let remote = req.remote();
                let Some(key) = req.stream_id().and_then(|s| stream_key(s)).map(str::to_string) else {
                    let _ = req.reject(RejectReason::Server(ServerRejectReason::BadRequest)).await;
                    return;
                };
                let ticket = match h.authorize(&key, Protocol::Srt, remote).await {
                    Ok(t) => t,
                    Err(r) => {
                        let reason = match r {
                            Refusal::BadKey | Refusal::Forbidden(_) => ServerRejectReason::Forbidden,
                            Refusal::Busy => ServerRejectReason::Conflict,
                            Refusal::Unavailable => ServerRejectReason::Overload,
                        };
                        tracing::info!(%remote, ?reason, "srt publish refused");
                        let _ = req.reject(RejectReason::Server(reason)).await;
                        return;
                    }
                };
                let mut socket = match req.accept(None).await {
                    Ok(s) => s,
                    Err(e) => {
                        tracing::info!(%remote, error = %e, "srt accept failed");
                        return;
                    }
                };
                // Read until the PMT says whether there is audio, then start the encode with what was buffered.
                let mut probe = crate::ts::Probe::default();
                let mut buffered: Vec<Bytes> = vec![];
                let started = Instant::now();
                let mut audio = false;
                loop {
                    let next = tokio::time::timeout(PROBE_FOR.saturating_sub(started.elapsed()), socket.next()).await;
                    match next {
                        Ok(Some(Ok((_, b)))) => {
                            let found = probe.push(&b);
                            buffered.push(b);
                            if let Some(info) = found {
                                audio = info.audio;
                                break;
                            }
                        }
                        Ok(_) => return,
                        Err(_) => break,
                    }
                }
                let (tx, rx) = mpsc::channel(CHANNEL_DEPTH);
                let stream = IngestStream { protocol: Protocol::Srt, format: InputFormat::MpegTs, remote, audio, height: None, data: rx };
                let h2 = h.clone();
                tokio::spawn(async move { h2.publish(ticket, stream).await });
                for b in buffered {
                    if tx.send(b).await.is_err() {
                        return;
                    }
                }
                while let Some(Ok((_, b))) = socket.next().await {
                    if tx.send(b).await.is_err() {
                        break;
                    }
                }
                let _ = futures::SinkExt::close(&mut socket).await;
            });
        }
    });
    Ok((local, task))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stream_ids() {
        assert_eq!(stream_key("#!::r=lk_abc,m=publish"), Some("lk_abc"));
        assert_eq!(stream_key("#!::m=publish,r=lk_abc"), Some("lk_abc"));
        assert_eq!(stream_key("lk_abc"), Some("lk_abc"));
        assert_eq!(stream_key("#!::r=lk_abc,m=request"), None);
        assert_eq!(stream_key("#!::u=x"), None);
        assert_eq!(stream_key(""), None);
    }
}
