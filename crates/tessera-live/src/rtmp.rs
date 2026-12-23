//! RTMP ingest (`rtmp://host:1935/live/<stream key>`): the handshake and session come from `rml_rtmp`; the published
//! audio and video messages are re-wrapped as an FLV byte stream for ffmpeg.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use rml_rtmp::handshake::{Handshake, HandshakeProcessResult, PeerType};
use rml_rtmp::sessions::{ServerSession, ServerSessionConfig, ServerSessionEvent, ServerSessionResult};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;

use crate::ffmpeg::InputFormat;
use crate::ingest::{CHANNEL_DEPTH, Handler, IngestStream, Protocol, Refusal};

/// The RTMP application name in ingest URLs.
pub const APP: &str = "live";
/// Without `onMetaData`, wait this long after the first video for audio to show up.
const AUDIO_WAIT_MS: u32 = 700;

/// Accept encoders until the listener fails.
pub async fn serve<H: Handler>(listener: TcpListener, handler: Arc<H>) {
    loop {
        match listener.accept().await {
            Ok((sock, remote)) => {
                let h = handler.clone();
                tokio::spawn(async move {
                    if let Err(e) = connection(sock, remote, h).await {
                        tracing::info!(%remote, error = %e, "rtmp connection closed");
                    }
                });
            }
            Err(e) => {
                tracing::warn!(error = %e, "rtmp accept failed");
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
    }
}

/// One FLV tag (type 8 audio, 9 video) with its trailing PreviousTagSize.
pub fn flv_tag(kind: u8, ts: u32, data: &[u8]) -> Bytes {
    let mut b = BytesMut::with_capacity(data.len() + 15);
    let len = data.len() as u32;
    b.extend_from_slice(&[kind, (len >> 16) as u8, (len >> 8) as u8, len as u8]);
    b.extend_from_slice(&[(ts >> 16) as u8, (ts >> 8) as u8, ts as u8, (ts >> 24) as u8, 0, 0, 0]);
    b.extend_from_slice(data);
    b.extend_from_slice(&(len + 11).to_be_bytes());
    b.freeze()
}

/// FLV file header (with PreviousTagSize0).
pub fn flv_header(audio: bool) -> Bytes {
    Bytes::from(vec![b'F', b'L', b'V', 1, if audio { 0x05 } else { 0x01 }, 0, 0, 0, 9, 0, 0, 0, 0])
}

struct Publishing<T> {
    ticket: Option<T>,
    buffered: Vec<Bytes>,
    tx: Option<mpsc::Sender<Bytes>>,
    audio: Option<bool>,
    saw_audio: bool,
    first_video_ts: Option<u32>,
    height: Option<u32>,
}

async fn send(sock: &mut TcpStream, results: Vec<ServerSessionResult>, events: &mut Vec<ServerSessionEvent>) -> std::io::Result<()> {
    for r in results {
        match r {
            ServerSessionResult::OutboundResponse(p) => sock.write_all(&p.bytes).await?,
            ServerSessionResult::RaisedEvent(e) => events.push(e),
            ServerSessionResult::UnhandleableMessageReceived(_) => {}
        }
    }
    Ok(())
}

fn err(e: impl std::fmt::Debug) -> std::io::Error {
    std::io::Error::other(format!("{e:?}"))
}

async fn connection<H: Handler>(mut sock: TcpStream, remote: SocketAddr, handler: Arc<H>) -> std::io::Result<()> {
    sock.set_nodelay(true)?;
    let mut buf = vec![0u8; 64 * 1024];
    let mut hs = Handshake::new(PeerType::Server);
    let leftover = loop {
        let n = tokio::time::timeout(Duration::from_secs(10), sock.read(&mut buf)).await.map_err(err)??;
        if n == 0 {
            return Ok(());
        }
        match hs.process_bytes(&buf[..n]).map_err(err)? {
            HandshakeProcessResult::InProgress { response_bytes } => sock.write_all(&response_bytes).await?,
            HandshakeProcessResult::Completed { response_bytes, remaining_bytes } => {
                sock.write_all(&response_bytes).await?;
                break remaining_bytes;
            }
        }
    };
    let (mut session, initial) = ServerSession::new(ServerSessionConfig::new()).map_err(err)?;
    let mut events = vec![];
    send(&mut sock, initial, &mut events).await?;
    let mut p: Publishing<H::Ticket> = Publishing { ticket: None, buffered: vec![], tx: None, audio: None, saw_audio: false, first_video_ts: None, height: None };
    let mut input = leftover;
    loop {
        if !input.is_empty() {
            let r = session.handle_input(&input).map_err(err)?;
            send(&mut sock, r, &mut events).await?;
        }
        for e in std::mem::take(&mut events) {
            match e {
                ServerSessionEvent::ConnectionRequested { request_id, app_name } => {
                    let r = if app_name == APP {
                        session.accept_request(request_id)
                    } else {
                        session.reject_request(request_id, "NetConnection.Connect.Rejected", "unknown application")
                    };
                    send(&mut sock, r.map_err(err)?, &mut events).await?;
                    if app_name != APP {
                        return Ok(());
                    }
                }
                ServerSessionEvent::PublishStreamRequested { request_id, stream_key, .. } => {
                    if p.ticket.is_some() || p.tx.is_some() {
                        continue;
                    }
                    match handler.authorize(&stream_key, Protocol::Rtmp, remote).await {
                        Ok(t) => {
                            p.ticket = Some(t);
                            let r = session.accept_request(request_id).map_err(err)?;
                            send(&mut sock, r, &mut events).await?;
                        }
                        Err(why) => {
                            let (code, text) = match why {
                                Refusal::BadKey => ("NetStream.Publish.BadName", "unknown stream key".to_string()),
                                Refusal::Busy => ("NetStream.Publish.BadName", "the stream is already live".to_string()),
                                Refusal::Forbidden(m) => ("NetStream.Publish.Rejected", m),
                                Refusal::Unavailable => ("NetStream.Publish.Failed", "ingest unavailable".to_string()),
                            };
                            let r = session.reject_request(request_id, code, &text).map_err(err)?;
                            send(&mut sock, r, &mut events).await?;
                            sock.flush().await?;
                            tracing::info!(%remote, code, "rtmp publish refused");
                            return Ok(());
                        }
                    }
                }
                ServerSessionEvent::StreamMetadataChanged { metadata, .. } => {
                    p.audio = Some(metadata.audio_codec_id.is_some() || metadata.audio_sample_rate.is_some());
                    p.height = metadata.video_height;
                }
                ServerSessionEvent::AudioDataReceived { data, timestamp, .. } if p.ticket.is_some() || p.tx.is_some() => {
                    p.saw_audio = true;
                    forward(&mut p, flv_tag(8, timestamp.value, &data)).await?;
                }
                ServerSessionEvent::VideoDataReceived { data, timestamp, .. } if p.ticket.is_some() || p.tx.is_some() => {
                    p.first_video_ts.get_or_insert(timestamp.value);
                    forward(&mut p, flv_tag(9, timestamp.value, &data)).await?;
                    let waited = timestamp.value.saturating_sub(p.first_video_ts.unwrap_or(0)) >= AUDIO_WAIT_MS;
                    let ready = p.audio.is_some() || p.saw_audio || waited;
                    if ready && let Some(t) = p.ticket.take() {
                        let audio = p.audio.unwrap_or(false) || p.saw_audio;
                        let (tx, rx) = mpsc::channel(CHANNEL_DEPTH);
                        let stream = IngestStream { protocol: Protocol::Rtmp, format: InputFormat::Flv, remote, audio, height: p.height, data: rx };
                        let h = handler.clone();
                        tokio::spawn(async move { h.publish(t, stream).await });
                        tx.send(flv_header(audio)).await.map_err(err)?;
                        for b in p.buffered.drain(..) {
                            tx.send(b).await.map_err(err)?;
                        }
                        p.tx = Some(tx);
                    }
                }
                ServerSessionEvent::PublishStreamFinished { .. } => return Ok(()),
                _ => {}
            }
        }
        let n = sock.read(&mut buf).await?;
        if n == 0 {
            return Ok(());
        }
        input = buf[..n].to_vec();
    }
}

/// Buffered until the stream starts (audio known), then sent; a closed channel means the worker stopped it.
async fn forward<T>(p: &mut Publishing<T>, tag: Bytes) -> std::io::Result<()> {
    match &p.tx {
        Some(tx) => tx.send(tag).await.map_err(|_| std::io::Error::other("stream stopped by the worker")),
        None => {
            p.buffered.push(tag);
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn flv_framing() {
        let t = flv_tag(9, 0x01020304, b"abc");
        assert_eq!(&t[..], &[9, 0, 0, 3, 0x02, 0x03, 0x04, 0x01, 0, 0, 0, b'a', b'b', b'c', 0, 0, 0, 14]);
        assert_eq!(&flv_header(false)[..5], b"FLV\x01\x01");
    }
}
