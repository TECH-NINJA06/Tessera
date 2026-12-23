//! Live streaming core (Phase 5): SRT and RTMP ingest servers, the live ladder on one ffmpeg per stream, LL-HLS and
//! low-latency DASH packaging, and the recording's renditions. Storage, keys and the database are the caller's
//! (`tessera-api`'s live worker); the design review is at the top of `tessera_api::live`.

pub mod ffmpeg;
pub mod fmp4;
pub mod ingest;
pub mod manifest;
pub mod pipeline;
pub mod rtmp;
pub mod srt;
pub mod timeline;
pub mod ts;
pub mod whip;

pub use ffmpeg::{Encoder, InputFormat, LiveRung};
pub use ingest::{Handler, IngestStream, Protocol, Refusal};
pub use pipeline::{Config, Kind, Progress, Recording, Sink};
pub use timeline::{PlaylistState, Timing};
