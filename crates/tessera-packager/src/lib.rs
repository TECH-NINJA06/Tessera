//! Packaging (spec: "Packaging: CMAF fMP4 segments, HLS master and media playlists, DASH MPD, index.json with SHA-256
//! per segment").

pub mod avc;
pub mod cenc;
pub mod clip;
pub mod manifest;
pub mod mp4;
pub mod segment;

use sha2::{Digest, Sha256};

pub fn sha256_hex(data: &[u8]) -> String {
    hex::encode(Sha256::digest(data))
}
