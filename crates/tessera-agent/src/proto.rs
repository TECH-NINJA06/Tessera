//! The agent-relay protocol (spec: "Local agent (Tier C)": "outbound QUIC tunnel to
//! regional relays; resumable streaming ingest").
//!
//! One QUIC connection per agent, always dialed by the agent; the ALPN
//! [`ALPN`] carries the protocol's major version, so a relay can serve two majors
//! side by side during an upgrade.
//!
//! - Control stream: the first bidirectional stream, opened by the agent. The agent
//!   sends [`Msg::Hello`] (token, version, exported roots); the relay answers
//!   [`Msg::Welcome`] or [`Msg::Refused`] and closes. Then the agent sends
//!   [`Msg::Heartbeat`] every `heartbeat_s` and the relay acknowledges each.
//! - Request streams: the relay opens one bidirectional stream per request
//!   ([`Msg::Stat`], [`Msg::List`], [`Msg::Read`]) and the agent answers with one
//!   frame. [`Msg::ReadOk`] is followed by exactly `len` raw bytes and the end of the
//!   stream; a short stream means the tunnel dropped, and the reader resumes from the
//!   bytes it has with a new `Read` carrying the same `version`.
//! - Reserved for write-back and the change feed (week 28): [`Msg::Write`],
//!   [`Msg::Delete`], [`Msg::Watch`] and [`Msg::Event`]. Agents of protocol 1.0 answer
//!   them with `Error { code: "unsupported" }`; a relay learns what an agent supports
//!   from `Hello.protocol` (minor version) and `Hello.features`.
//!
//! Frames: a 4-byte big-endian length, then that many bytes of JSON (at most
//! [`MAX_FRAME`]). Unknown fields are ignored, so minor versions can add fields.

use serde::{Deserialize, Serialize, Serializer};
use tessera_core::SecretString;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

/// ALPN of protocol major version 1.
pub const ALPN: &[u8] = b"tessera-agent/1";
/// `major.minor` of this implementation; the relay refuses another major.
pub const PROTOCOL: Version = Version { major: 1, minor: 0 };
pub const MAX_FRAME: usize = 64 << 10;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Version {
    pub major: u16,
    pub minor: u16,
}

/// An exported folder as the agent announces it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RootInfo {
    pub name: String,
    pub read_only: bool,
}

/// A file or folder under an exported root. `path` is `<root>/<relative path>`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Entry {
    pub path: String,
    pub dir: bool,
    pub size: u64,
    /// Milliseconds since the Unix epoch.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub modified_ms: Option<i64>,
    /// Weak version token (size and mtime): a read with a different one is refused.
    pub version: String,
    /// Hex MD5 of the content, when asked for (`Stat { checksum: true }`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub md5: Option<String>,
}

fn expose<S: Serializer>(s: &SecretString, ser: S) -> Result<S::Ok, S::Error> {
    ser.serialize_str(s.expose())
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Msg {
    // Control stream.
    Hello {
        protocol: Version,
        #[serde(serialize_with = "expose")]
        token: SecretString,
        agent_version: String,
        os: String,
        roots: Vec<RootInfo>,
        #[serde(default)]
        features: Vec<String>,
    },
    Welcome {
        session: String,
        heartbeat_s: u64,
    },
    Refused {
        code: String,
        message: String,
    },
    Heartbeat {
        seq: u64,
    },
    HeartbeatAck {
        seq: u64,
    },
    // Requests (relay to agent).
    Stat {
        path: String,
        #[serde(default)]
        checksum: bool,
    },
    List {
        path: String,
    },
    Read {
        path: String,
        offset: u64,
        len: u64,
        /// Refuse the read if the file's version is not this one.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        version: Option<String>,
    },
    // Responses.
    StatOk {
        entry: Entry,
    },
    ListOk {
        entries: Vec<Entry>,
    },
    /// Followed by `len` raw bytes (fewer than asked only at end of file).
    ReadOk {
        len: u64,
        version: String,
    },
    Error {
        code: String,
        message: String,
    },
    // Reserved (week 28: write-back of outputs and the local change feed).
    Write {
        path: String,
        offset: u64,
        len: u64,
        #[serde(default)]
        last: bool,
    },
    Delete {
        path: String,
    },
    Watch {
        path: String,
    },
    Event {
        path: String,
        kind: String,
    },
}

/// Stable error codes of [`Msg::Error`] and [`Msg::Refused`].
pub mod code {
    pub const UNSUPPORTED: &str = "unsupported";
    pub const BAD_REQUEST: &str = "bad_request";
    pub const PATH_INVALID: &str = "path.invalid";
    pub const PATH_FORBIDDEN: &str = "path.forbidden";
    pub const NOT_FOUND: &str = "path.not_found";
    pub const CHANGED: &str = "source.changed";
    pub const IO: &str = "io";
    pub const AUTH_INVALID: &str = "auth.invalid_token";
    pub const AUTH_REVOKED: &str = "auth.revoked";
    pub const PROTOCOL: &str = "protocol.unsupported_version";
}

impl Msg {
    pub fn error(code: &str, message: impl Into<String>) -> Msg {
        Msg::Error { code: code.into(), message: message.into() }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ProtoError {
    #[error("i/o: {0}")]
    Io(#[from] std::io::Error),
    #[error("frame of {0} bytes is over the {MAX_FRAME} byte limit")]
    TooLarge(usize),
    #[error("malformed frame: {0}")]
    Malformed(#[from] serde_json::Error),
    #[error("stream closed")]
    Closed,
}

pub fn encode(m: &Msg) -> Result<Vec<u8>, ProtoError> {
    let body = serde_json::to_vec(m)?;
    if body.len() > MAX_FRAME {
        return Err(ProtoError::TooLarge(body.len()));
    }
    let mut out = Vec::with_capacity(body.len() + 4);
    out.extend_from_slice(&(body.len() as u32).to_be_bytes());
    out.extend_from_slice(&body);
    Ok(out)
}

pub fn decode(body: &[u8]) -> Result<Msg, ProtoError> {
    if body.len() > MAX_FRAME {
        return Err(ProtoError::TooLarge(body.len()));
    }
    Ok(serde_json::from_slice(body)?)
}

pub async fn write_msg<W: AsyncWrite + Unpin>(w: &mut W, m: &Msg) -> Result<(), ProtoError> {
    w.write_all(&encode(m)?).await?;
    Ok(())
}

pub async fn read_msg<R: AsyncRead + Unpin>(r: &mut R) -> Result<Msg, ProtoError> {
    let mut len = [0u8; 4];
    match r.read_exact(&mut len).await {
        Ok(_) => {}
        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Err(ProtoError::Closed),
        Err(e) => return Err(e.into()),
    }
    let n = u32::from_be_bytes(len) as usize;
    if n > MAX_FRAME {
        return Err(ProtoError::TooLarge(n));
    }
    let mut body = vec![0u8; n];
    r.read_exact(&mut body).await?;
    decode(&body)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hello() -> Msg {
        Msg::Hello {
            protocol: PROTOCOL,
            token: SecretString::new("tsa_secret"),
            agent_version: "0.0.1".into(),
            os: "linux".into(),
            roots: vec![RootInfo { name: "media".into(), read_only: true }],
            features: vec![],
        }
    }

    #[tokio::test]
    async fn frames_round_trip() {
        let msgs = vec![
            hello(),
            Msg::Read { path: "media/a.mp4".into(), offset: 7, len: 9, version: Some("10-1".into()) },
            Msg::ReadOk { len: 9, version: "10-1".into() },
            Msg::StatOk {
                entry: Entry { path: "media/a.mp4".into(), dir: false, size: 10, modified_ms: Some(1), version: "10-1".into(), md5: None },
            },
            Msg::error(code::NOT_FOUND, "no such file"),
            Msg::Write { path: "media/out".into(), offset: 0, len: 1, last: true },
        ];
        let mut wire = vec![];
        for m in &msgs {
            write_msg(&mut wire, m).await.unwrap();
        }
        let mut r = &wire[..];
        for m in &msgs {
            assert_eq!(&read_msg(&mut r).await.unwrap(), m);
        }
        assert!(matches!(read_msg(&mut r).await, Err(ProtoError::Closed)));
    }

    #[test]
    fn wire_format_is_tagged_json_and_the_token_never_prints() {
        let bytes = encode(&hello()).unwrap();
        let len = u32::from_be_bytes(bytes[..4].try_into().unwrap()) as usize;
        assert_eq!(len, bytes.len() - 4);
        let v: serde_json::Value = serde_json::from_slice(&bytes[4..]).unwrap();
        assert_eq!((v["type"].as_str(), v["token"].as_str()), (Some("hello"), Some("tsa_secret")));
        assert!(!format!("{:?}", hello()).contains("tsa_secret"));
        // Minor versions may add fields: unknown ones are ignored.
        let m = decode(br#"{"type":"heartbeat","seq":3,"future":"field"}"#).unwrap();
        assert_eq!(m, Msg::Heartbeat { seq: 3 });
    }

    #[tokio::test]
    async fn oversized_and_malformed_frames_are_refused() {
        let mut wire = ((MAX_FRAME + 1) as u32).to_be_bytes().to_vec();
        wire.extend(vec![b' '; 16]);
        assert!(matches!(read_msg(&mut &wire[..]).await, Err(ProtoError::TooLarge(_))));
        let mut wire = 5u32.to_be_bytes().to_vec();
        wire.extend_from_slice(b"{nope");
        assert!(matches!(read_msg(&mut &wire[..]).await, Err(ProtoError::Malformed(_))));
        assert!(matches!(decode(br#"{"type":"teleport"}"#), Err(ProtoError::Malformed(_))));
        let big = Msg::error(code::IO, "x".repeat(MAX_FRAME));
        assert!(matches!(encode(&big), Err(ProtoError::TooLarge(_))));
    }
}
