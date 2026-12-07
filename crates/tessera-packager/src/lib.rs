//! Packaging (spec: "Packaging: CMAF fMP4 segments, HLS master and media playlists,
//! DASH MPD, index.json with SHA-256 per segment").
//!
//! - [`mp4`]: parse ffmpeg's fragmented MP4 and re-time fragments in place.
//! - [`segment`]: cut fragments into segments on the global grid, dropping warm-up
//!   and warm-down GOPs without re-encoding.
//! - [`manifest`]: HLS, DASH and index.json with relative URIs.

pub mod manifest;
pub mod mp4;
pub mod segment;

use sha2::{Digest, Sha256};

pub fn sha256_hex(data: &[u8]) -> String {
    hex::encode(Sha256::digest(data))
}
