//! What the ingest servers hand the worker: an authenticated, probed stream of FLV or MPEG-TS bytes.

use std::future::Future;
use std::net::SocketAddr;

use bytes::Bytes;
use tokio::sync::mpsc;

use crate::ffmpeg::InputFormat;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Protocol {
    Srt,
    Rtmp,
    Whip,
}

impl Protocol {
    pub fn as_str(self) -> &'static str {
        match self {
            Protocol::Srt => "srt",
            Protocol::Rtmp => "rtmp",
            Protocol::Whip => "whip",
        }
    }
}

/// Why a connection was turned away (each protocol signals it its own way).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Refusal {
    /// Unknown or rotated stream key.
    BadKey,
    /// Known key, but the account may not stream (feature off, storage unusable).
    Forbidden(String),
    /// The stream already has an encoder connected.
    Busy,
    /// This worker is full or failing.
    Unavailable,
}

/// An accepted stream. `data` ends when the encoder disconnects; dropping it disconnects the encoder.
pub struct IngestStream {
    pub protocol: Protocol,
    pub format: InputFormat,
    pub remote: SocketAddr,
    pub audio: bool,
    /// Source height when the protocol announced it (RTMP metadata).
    pub height: Option<u32>,
    pub data: mpsc::Receiver<Bytes>,
}

/// The worker side of ingest: check a stream key, then run an accepted stream to its end.
pub trait Handler: Send + Sync + 'static {
    type Ticket: Send + 'static;
    fn authorize(&self, key: &str, protocol: Protocol, remote: SocketAddr) -> impl Future<Output = Result<Self::Ticket, Refusal>> + Send;
    fn publish(&self, ticket: Self::Ticket, stream: IngestStream) -> impl Future<Output = ()> + Send;
}

/// Bytes buffered per stream before the reader stalls the encoder's connection.
pub const CHANNEL_DEPTH: usize = 1024;
