//! Splits ffmpeg's streamed fragmented MP4 (`empty_moov`) into its init segment and `moof`+`mdat` fragments.

use bytes::{Bytes, BytesMut};
use tessera_packager::mp4::{Fmp4, Fragment, Mp4Error, TrackInfo};

#[derive(Debug, Clone, PartialEq)]
pub enum Item {
    /// `ftyp` + `moov`.
    Init(Bytes),
    /// One `moof` + `mdat` pair.
    Fragment(Bytes),
}

/// Incremental top-level box reader.
#[derive(Default)]
pub struct Splitter {
    buf: BytesMut,
    init: BytesMut,
    init_done: bool,
    frag: BytesMut,
}

/// A box's size and type, if its header is complete.
fn header(b: &[u8]) -> Option<Result<(usize, [u8; 4]), Mp4Error>> {
    if b.len() < 8 {
        return None;
    }
    let size32 = u32::from_be_bytes([b[0], b[1], b[2], b[3]]) as u64;
    let kind: [u8; 4] = b[4..8].try_into().unwrap();
    let size = match size32 {
        1 if b.len() < 16 => return None,
        1 => u64::from_be_bytes(b[8..16].try_into().unwrap()),
        // A box running to the end of the stream cannot be split.
        0 => return Some(Err(Mp4Error::Unsupported("box without a size".into()))),
        s => s,
    };
    if !(8..=512 << 20).contains(&size) {
        return Some(Err(Mp4Error::Malformed(0)));
    }
    Some(Ok((size as usize, kind)))
}

impl Splitter {
    pub fn push(&mut self, data: &[u8]) -> Result<Vec<Item>, Mp4Error> {
        self.buf.extend_from_slice(data);
        let mut out = vec![];
        while let Some(h) = header(&self.buf) {
            let (size, kind) = h?;
            if self.buf.len() < size {
                break;
            }
            let b = self.buf.split_to(size);
            match &kind {
                b"ftyp" | b"moov" if !self.init_done => {
                    self.init.extend_from_slice(&b);
                    if &kind == b"moov" {
                        self.init_done = true;
                        out.push(Item::Init(std::mem::take(&mut self.init).freeze()));
                    }
                }
                b"moof" => {
                    self.frag.clear();
                    self.frag.extend_from_slice(&b);
                }
                b"mdat" if !self.frag.is_empty() => {
                    self.frag.extend_from_slice(&b);
                    out.push(Item::Fragment(std::mem::take(&mut self.frag).freeze()));
                }
                // styp, sidx, prft, free, mfra: not media.
                _ => {}
            }
        }
        Ok(out)
    }
}

/// A fragment's timing and the track it belongs to (parsed against the init segment).
pub fn describe(init: &[u8], fragment: &[u8]) -> Result<(TrackInfo, Fragment), Mp4Error> {
    let mut whole = Vec::with_capacity(init.len() + fragment.len());
    whole.extend_from_slice(init);
    whole.extend_from_slice(fragment);
    let f = Fmp4::parse(Bytes::from(whole))?;
    let frag = f.fragments.into_iter().next().ok_or(Mp4Error::Missing("moof"))?;
    Ok((f.track, frag))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mp4box(kind: &[u8; 4], body: &[u8]) -> Vec<u8> {
        [&((body.len() + 8) as u32).to_be_bytes()[..], kind, body].concat()
    }

    #[test]
    fn splits_at_any_chunking() {
        let init = [mp4box(b"ftyp", &[0; 8]), mp4box(b"moov", &[1; 20])].concat();
        let f1 = [mp4box(b"moof", &[2; 12]), mp4box(b"mdat", &[3; 40])].concat();
        let f2 = [mp4box(b"styp", &[0; 4]), mp4box(b"moof", &[4; 12]), mp4box(b"mdat", &[5; 7])].concat();
        let stream = [init.clone(), f1.clone(), f2.clone()].concat();
        for chunk in [1, 3, 7, 1000] {
            let mut s = Splitter::default();
            let mut items = vec![];
            for c in stream.chunks(chunk) {
                items.extend(s.push(c).unwrap());
            }
            let f2_media = f2[12..].to_vec();
            assert_eq!(items, vec![Item::Init(init.clone().into()), Item::Fragment(f1.clone().into()), Item::Fragment(f2_media.into())], "chunk {chunk}");
        }
        assert!(Splitter::default().push(&[0, 0, 0, 3, b'b', b'a', b'd', b'!']).is_err());
    }
}
