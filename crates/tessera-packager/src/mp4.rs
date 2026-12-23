//! Just enough ISO BMFF to re-cut ffmpeg's fragmented MP4 into CMAF segments.

use bytes::Bytes;

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum Mp4Error {
    #[error("truncated or malformed box at offset {0}")]
    Malformed(usize),
    #[error("missing {0}")]
    Missing(&'static str),
    #[error("unsupported: {0}")]
    Unsupported(String),
}

type Result<T> = std::result::Result<T, Mp4Error>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BoxRef {
    pub kind: [u8; 4],
    pub start: usize,
    /// Start of the payload.
    pub body: usize,
    pub end: usize,
}

fn be_u16(d: &[u8], at: usize) -> Result<u16> {
    d.get(at..at + 2)
        .map(|b| u16::from_be_bytes([b[0], b[1]]))
        .ok_or(Mp4Error::Malformed(at))
}

fn be_u32(d: &[u8], at: usize) -> Result<u32> {
    d.get(at..at + 4)
        .map(|b| u32::from_be_bytes([b[0], b[1], b[2], b[3]]))
        .ok_or(Mp4Error::Malformed(at))
}

fn be_u64(d: &[u8], at: usize) -> Result<u64> {
    d.get(at..at + 8)
        .map(|b| u64::from_be_bytes(b.try_into().unwrap()))
        .ok_or(Mp4Error::Malformed(at))
}

/// The boxes directly inside `[start, end)`.
pub fn children(d: &[u8], start: usize, end: usize) -> Result<Vec<BoxRef>> {
    let mut out = vec![];
    let mut p = start;
    while p < end {
        if p + 8 > end {
            return Err(Mp4Error::Malformed(p));
        }
        let size32 = be_u32(d, p)? as u64;
        let kind: [u8; 4] = d[p + 4..p + 8].try_into().unwrap();
        let (size, header) = match size32 {
            1 => (be_u64(d, p + 8)?, 16),
            0 => ((end - p) as u64, 8),
            s => (s, 8),
        };
        let box_end = p
            .checked_add(usize::try_from(size).map_err(|_| Mp4Error::Malformed(p))?)
            .ok_or(Mp4Error::Malformed(p))?;
        if size < header as u64 || box_end > end {
            return Err(Mp4Error::Malformed(p));
        }
        out.push(BoxRef {
            kind,
            start: p,
            body: p + header,
            end: box_end,
        });
        p = box_end;
    }
    Ok(out)
}

fn child(d: &[u8], parent: &BoxRef, kind: &[u8; 4]) -> Result<Option<BoxRef>> {
    Ok(children(d, parent.body, parent.end)?
        .into_iter()
        .find(|b| &b.kind == kind))
}

fn need(d: &[u8], parent: &BoxRef, kind: &'static [u8; 4], name: &'static str) -> Result<BoxRef> {
    child(d, parent, kind)?.ok_or(Mp4Error::Missing(name))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TrackKind {
    Video,
    Audio,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct TrackInfo {
    pub kind: TrackKind,
    pub track_id: u32,
    pub timescale: u32,
    /// RFC 6381 codec string (`avc1.64001f`, `mp4a.40.2`).
    pub codec: String,
    pub width: u32,
    pub height: u32,
    pub channels: u32,
    pub sample_rate: u32,
    /// Video: the sample entry's `colr` (nclx) box, when it has one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub color: Option<ColorInfo>,
}

/// ISO/IEC 23091-2 (CICP) colour description of a video track.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ColorInfo {
    pub primaries: u16,
    pub transfer: u16,
    pub matrix: u16,
    pub full_range: bool,
}

/// HLS `VIDEO-RANGE` of a video track.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VideoRange {
    Sdr,
    Pq,
    Hlg,
}

impl VideoRange {
    pub fn as_str(self) -> &'static str {
        match self {
            VideoRange::Sdr => "SDR",
            VideoRange::Pq => "PQ",
            VideoRange::Hlg => "HLG",
        }
    }
}

impl TrackInfo {
    /// PQ (transfer 16) or HLG (18) from `colr`; anything else is SDR.
    pub fn video_range(&self) -> VideoRange {
        match self.color.map(|c| c.transfer) {
            Some(16) => VideoRange::Pq,
            Some(18) => VideoRange::Hlg,
            _ => VideoRange::Sdr,
        }
    }
}

/// One `moof` + `mdat` pair.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Fragment {
    pub start: usize,
    pub end: usize,
    /// `tfdt` value (track timescale).
    pub decode_time: u64,
    /// Sum of sample durations (track timescale).
    pub duration: u64,
    pub samples: u32,
    pub starts_with_sync: bool,
    /// Offsets of the fields [`retime`] patches, relative to `start`.
    seq_at: usize,
    tfdt_at: usize,
    tfdt_v1: bool,
}

/// A parsed single-track fragmented MP4.
#[derive(Debug, Clone)]
pub struct Fmp4 {
    pub data: Bytes,
    pub init: Bytes,
    pub track: TrackInfo,
    pub fragments: Vec<Fragment>,
}

#[derive(Debug, Clone, Copy, Default)]
struct TrexDefaults {
    duration: u32,
    flags: u32,
}

fn is_sync(flags: u32) -> bool {
    // sample_is_non_sync_sample is bit 16.
    flags & 0x0001_0000 == 0
}

impl Fmp4 {
    pub fn parse(data: Bytes) -> Result<Fmp4> {
        let d = &data[..];
        let top = children(d, 0, d.len())?;
        let moov = top
            .iter()
            .find(|b| &b.kind == b"moov")
            .ok_or(Mp4Error::Missing("moov"))?;
        let first_moof = top
            .iter()
            .position(|b| &b.kind == b"moof")
            .ok_or(Mp4Error::Missing("moof (not a fragmented MP4)"))?;
        let init_end = top[first_moof].start;
        if moov.end > init_end {
            return Err(Mp4Error::Unsupported("moov after the first fragment".into()));
        }
        let traks: Vec<BoxRef> = children(d, moov.body, moov.end)?
            .into_iter()
            .filter(|b| &b.kind == b"trak")
            .collect();
        if traks.len() != 1 {
            return Err(Mp4Error::Unsupported(format!("{} tracks (want 1)", traks.len())));
        }
        let track = track_info(d, &traks[0])?;
        let trex = match child(d, moov, b"mvex")? {
            Some(mvex) => match child(d, &mvex, b"trex")? {
                Some(t) => TrexDefaults {
                    duration: be_u32(d, t.body + 12)?,
                    flags: be_u32(d, t.body + 20)?,
                },
                None => TrexDefaults::default(),
            },
            None => TrexDefaults::default(),
        };

        let mut fragments = vec![];
        let mut i = first_moof;
        while i < top.len() {
            let b = top[i];
            match &b.kind {
                b"moof" => {
                    let mdat = top
                        .get(i + 1)
                        .filter(|m| &m.kind == b"mdat")
                        .ok_or(Mp4Error::Missing("mdat after moof"))?;
                    fragments.push(fragment(d, &b, mdat.end, trex)?);
                    i += 2;
                }
                // Trailing index boxes are not media.
                b"mfra" | b"sidx" | b"free" | b"skip" | b"styp" => i += 1,
                _ => {
                    return Err(Mp4Error::Unsupported(format!(
                        "box {:?} between fragments",
                        String::from_utf8_lossy(&b.kind)
                    )));
                }
            }
        }
        Ok(Fmp4 {
            init: data.slice(0..init_end),
            data,
            track,
            fragments,
        })
    }

    /// The bytes of a fragment, re-timed to `decode_time` with sequence number `seq`.
    pub fn retime(&self, f: &Fragment, decode_time: u64, seq: u32) -> Result<Vec<u8>> {
        let mut out = self.data[f.start..f.end].to_vec();
        out[f.seq_at..f.seq_at + 4].copy_from_slice(&seq.to_be_bytes());
        if f.tfdt_v1 {
            out[f.tfdt_at..f.tfdt_at + 8].copy_from_slice(&decode_time.to_be_bytes());
        } else {
            let t = u32::try_from(decode_time)
                .map_err(|_| Mp4Error::Unsupported("32-bit tfdt overflow".into()))?;
            out[f.tfdt_at..f.tfdt_at + 4].copy_from_slice(&t.to_be_bytes());
        }
        Ok(out)
    }
}

fn fragment(d: &[u8], moof: &BoxRef, end: usize, trex: TrexDefaults) -> Result<Fragment> {
    let mfhd = need(d, moof, b"mfhd", "mfhd")?;
    let trafs: Vec<BoxRef> = children(d, moof.body, moof.end)?
        .into_iter()
        .filter(|b| &b.kind == b"traf")
        .collect();
    if trafs.len() != 1 {
        return Err(Mp4Error::Unsupported(format!("{} trafs in a moof", trafs.len())));
    }
    let traf = trafs[0];
    let tfhd = need(d, &traf, b"tfhd", "tfhd")?;
    let tf_flags = be_u32(d, tfhd.body)? & 0x00ff_ffff;
    let mut q = tfhd.body + 8; // version/flags + track_ID
    if tf_flags & 0x01 != 0 {
        q += 8; // base_data_offset
    }
    if tf_flags & 0x02 != 0 {
        q += 4; // sample_description_index
    }
    let mut default_duration = trex.duration;
    if tf_flags & 0x08 != 0 {
        default_duration = be_u32(d, q)?;
        q += 4;
    }
    if tf_flags & 0x10 != 0 {
        q += 4;
    }
    let mut default_flags = trex.flags;
    if tf_flags & 0x20 != 0 {
        default_flags = be_u32(d, q)?;
    }

    let tfdt = need(d, &traf, b"tfdt", "tfdt")?;
    let tfdt_v1 = d[tfdt.body] == 1;
    let decode_time = if tfdt_v1 {
        be_u64(d, tfdt.body + 4)?
    } else {
        be_u32(d, tfdt.body + 4)? as u64
    };

    let mut samples = 0u32;
    let mut duration = 0u64;
    let mut first_flags = None;
    for trun in children(d, traf.body, traf.end)?
        .into_iter()
        .filter(|b| &b.kind == b"trun")
    {
        let flags = be_u32(d, trun.body)? & 0x00ff_ffff;
        let n = be_u32(d, trun.body + 4)?;
        let mut q = trun.body + 8;
        if flags & 0x001 != 0 {
            q += 4;
        }
        let mut trun_first = None;
        if flags & 0x004 != 0 {
            trun_first = Some(be_u32(d, q)?);
            q += 4;
        }
        for i in 0..n {
            let dur = if flags & 0x100 != 0 {
                let v = be_u32(d, q)?;
                q += 4;
                v
            } else {
                default_duration
            };
            if flags & 0x200 != 0 {
                q += 4;
            }
            let sflags = if flags & 0x400 != 0 {
                let v = be_u32(d, q)?;
                q += 4;
                Some(v)
            } else {
                None
            };
            if flags & 0x800 != 0 {
                q += 4;
            }
            if samples == 0 && i == 0 {
                first_flags = Some(trun_first.or(sflags).unwrap_or(default_flags));
            }
            duration += dur as u64;
        }
        if q > trun.end {
            return Err(Mp4Error::Malformed(trun.start));
        }
        samples += n;
    }
    if samples == 0 {
        return Err(Mp4Error::Missing("samples in fragment"));
    }
    Ok(Fragment {
        start: moof.start,
        end,
        decode_time,
        duration,
        samples,
        starts_with_sync: first_flags.is_some_and(is_sync),
        seq_at: mfhd.body + 4 - moof.start,
        tfdt_at: tfdt.body + 4 - moof.start,
        tfdt_v1,
    })
}

fn track_info(d: &[u8], trak: &BoxRef) -> Result<TrackInfo> {
    let tkhd = need(d, trak, b"tkhd", "tkhd")?;
    let track_id = if d[tkhd.body] == 1 {
        be_u32(d, tkhd.body + 20)?
    } else {
        be_u32(d, tkhd.body + 12)?
    };
    let mdia = need(d, trak, b"mdia", "mdia")?;
    let mdhd = need(d, &mdia, b"mdhd", "mdhd")?;
    let timescale = if d[mdhd.body] == 1 {
        be_u32(d, mdhd.body + 20)?
    } else {
        be_u32(d, mdhd.body + 12)?
    };
    let hdlr = need(d, &mdia, b"hdlr", "hdlr")?;
    let handler = &d[hdlr.body + 8..hdlr.body + 12];
    let minf = need(d, &mdia, b"minf", "minf")?;
    let stbl = need(d, &minf, b"stbl", "stbl")?;
    let stsd = need(d, &stbl, b"stsd", "stsd")?;
    // stsd: version/flags (4) + entry_count (4), then sample entries.
    let entries = children(d, stsd.body + 8, stsd.end)?;
    let entry = entries.first().ok_or(Mp4Error::Missing("sample entry"))?;
    // CENC: the original format is in sinf/frma.
    let skip = if handler == b"vide" { 78 } else { 28 };
    let tag: [u8; 4] = match &entry.kind {
        b"encv" | b"enca" => children(d, entry.body + skip, entry.end)?
            .into_iter()
            .find(|b| &b.kind == b"sinf")
            .and_then(|s| children(d, s.body, s.end).ok()?.into_iter().find(|b| &b.kind == b"frma"))
            .and_then(|f| d.get(f.body..f.body + 4)?.try_into().ok())
            .ok_or(Mp4Error::Missing("sinf/frma"))?,
        k => *k,
    };
    match handler {
        b"vide" => {
            let width = be_u16(d, entry.start + 32)? as u32;
            let height = be_u16(d, entry.start + 34)? as u32;
            // VisualSampleEntry is 78 bytes of payload before its child boxes.
            let boxes = children(d, entry.body + 78, entry.end)?;
            let color = boxes.iter().find(|b| &b.kind == b"colr").and_then(|c| nclx(&d[c.body..c.end]));
            let codec = match &tag {
                b"avc1" | b"avc3" => {
                    let avcc = children(d, entry.body + 78, entry.end)?
                        .into_iter()
                        .find(|b| &b.kind == b"avcC")
                        .ok_or(Mp4Error::Missing("avcC"))?;
                    let p = &d[avcc.body..avcc.end];
                    if p.len() < 4 {
                        return Err(Mp4Error::Malformed(avcc.start));
                    }
                    format!(
                        "{}.{:02x}{:02x}{:02x}",
                        String::from_utf8_lossy(&tag),
                        p[1],
                        p[2],
                        p[3]
                    )
                }
                b"av01" => {
                    let av1c = children(d, entry.body + 78, entry.end)?
                        .into_iter()
                        .find(|b| &b.kind == b"av1C")
                        .ok_or(Mp4Error::Missing("av1C"))?;
                    av1_codec(&d[av1c.body..av1c.end]).ok_or(Mp4Error::Malformed(av1c.start))?
                }
                b"hvc1" | b"hev1" => {
                    let hvcc = boxes.iter().find(|b| &b.kind == b"hvcC").ok_or(Mp4Error::Missing("hvcC"))?;
                    let tag = String::from_utf8_lossy(&tag).into_owned();
                    hevc_codec(&tag, &d[hvcc.body..hvcc.end]).ok_or(Mp4Error::Malformed(hvcc.start))?
                }
                other => {
                    return Err(Mp4Error::Unsupported(format!(
                        "video sample entry {:?}",
                        String::from_utf8_lossy(other)
                    )));
                }
            };
            Ok(TrackInfo {
                kind: TrackKind::Video,
                track_id,
                timescale,
                codec,
                width,
                height,
                channels: 0,
                sample_rate: 0,
                color,
            })
        }
        b"soun" => {
            if &tag != b"mp4a" {
                return Err(Mp4Error::Unsupported(format!(
                    "audio sample entry {:?}",
                    String::from_utf8_lossy(&tag)
                )));
            }
            let channels = be_u16(d, entry.start + 24)? as u32;
            let sample_rate = be_u32(d, entry.start + 32)? >> 16;
            // AudioSampleEntry: 28 bytes before child boxes.
            let aot = children(d, entry.body + 28, entry.end)?
                .into_iter()
                .find(|b| &b.kind == b"esds")
                .and_then(|esds| audio_object_type(&d[esds.body + 4..esds.end]))
                .unwrap_or(2);
            Ok(TrackInfo {
                kind: TrackKind::Audio,
                track_id,
                timescale,
                codec: format!("mp4a.40.{aot}"),
                width: 0,
                height: 0,
                channels,
                sample_rate,
                color: None,
            })
        }
        other => Err(Mp4Error::Unsupported(format!(
            "handler {:?}",
            String::from_utf8_lossy(other)
        ))),
    }
}

/// An init segment made comparable across chunk encodes: `btrt` (bitrate box) `bufferSizeDB` and `maxBitrate` zeroed.
/// With `delay_moov` (AV1) ffmpeg fills them from the first fragment it buffered, which differs from chunk to chunk;
pub fn stable_init(init: &[u8]) -> Vec<u8> {
    let mut out = init.to_vec();
    let mut i = 4;
    while i + 16 <= out.len() {
        if &out[i..i + 4] == b"btrt" && out[i - 4..i] == [0, 0, 0, 20] {
            out[i + 4..i + 12].fill(0);
            i += 16;
        } else {
            i += 1;
        }
    }
    out
}

/// RFC 6381 codec string for AV1 from an `av1C` body (AV1-ISOBMFF section 5, "Codecs Parameter String"):
/// `av01.<profile>.<level><tier>.<bit depth>`, e.g. `av01.0.04M.08`.
pub fn av1_codec(c: &[u8]) -> Option<String> {
    if c.len() < 4 || c[0] != 0x81 {
        return None;
    }
    let profile = c[1] >> 5;
    let level = c[1] & 0x1f;
    let tier = if c[2] & 0x80 != 0 { 'H' } else { 'M' };
    let (high, twelve) = (c[2] & 0x40 != 0, c[2] & 0x20 != 0);
    let depth = match (high, twelve) {
        (true, true) if profile == 2 => 12,
        (true, _) => 10,
        _ => 8,
    };
    Some(format!("av01.{profile}.{level:02}{tier}.{depth:02}"))
}

/// RFC 6381 codec string for HEVC from an `hvcC` body (ISO/IEC 14496-15 annex E): `hvc1.2.4.L120.B0` is Main10,
/// main tier, level 4, with the constraint bytes after the level (trailing zero bytes dropped).
pub fn hevc_codec(tag: &str, c: &[u8]) -> Option<String> {
    if c.len() < 13 || c[0] != 1 {
        return None;
    }
    let space = ["", "A", "B", "C"][(c[1] >> 6) as usize];
    let tier = if c[1] & 0x20 != 0 { 'H' } else { 'L' };
    let compat = u32::from_be_bytes([c[2], c[3], c[4], c[5]]).reverse_bits();
    let mut s = format!("{tag}.{space}{}.{compat:X}.{tier}{}", c[1] & 0x1f, c[12]);
    let constraints = &c[6..12];
    let n = constraints.iter().rposition(|b| *b != 0).map_or(0, |i| i + 1);
    for b in &constraints[..n] {
        s.push_str(&format!(".{b:X}"));
    }
    Some(s)
}

/// A `colr` body of type `nclx`; `nclc` (QuickTime) has no range flag; ICC profiles are not CICP.
fn nclx(c: &[u8]) -> Option<ColorInfo> {
    let kind = c.get(..4)?;
    if kind != b"nclx" && kind != b"nclc" {
        return None;
    }
    let u = |i: usize| Some(u16::from_be_bytes([*c.get(i)?, *c.get(i + 1)?]));
    Some(ColorInfo { primaries: u(4)?, transfer: u(6)?, matrix: u(8)?, full_range: c.get(10).is_some_and(|b| b & 0x80 != 0) })
}

/// AAC audio object type from an ES descriptor (ES_Descr > DecoderConfigDescr >
/// DecoderSpecificInfo: the first 5 bits).
fn audio_object_type(mut p: &[u8]) -> Option<u8> {
    fn descr(p: &[u8]) -> Option<(u8, usize, usize)> {
        let tag = *p.first()?;
        let mut len = 0usize;
        let mut i = 1;
        loop {
            let b = *p.get(i)?;
            len = (len << 7) | (b & 0x7f) as usize;
            i += 1;
            if b & 0x80 == 0 || i > 4 {
                break;
            }
        }
        Some((tag, i, len))
    }
    // ES_Descriptor (0x03): ES_ID (2) + flags (1), optional fields by flags.
    let (tag, h, _) = descr(p)?;
    if tag != 0x03 {
        return None;
    }
    let flags = *p.get(h + 2)?;
    let mut skip = h + 3;
    if flags & 0x80 != 0 {
        skip += 2;
    }
    if flags & 0x40 != 0 {
        skip += 1 + *p.get(skip)? as usize;
    }
    if flags & 0x20 != 0 {
        skip += 2;
    }
    p = p.get(skip..)?;
    // DecoderConfigDescriptor (0x04): 13 bytes, then DecoderSpecificInfo (0x05).
    let (tag, h, _) = descr(p)?;
    if tag != 0x04 {
        return None;
    }
    p = p.get(h + 13..)?;
    let (tag, h, _) = descr(p)?;
    if tag != 0x05 {
        return None;
    }
    let aot = p.get(h)? >> 3;
    Some(if aot == 31 { 32 + ((p.get(h)? & 0x07) << 3 | p.get(h + 1)? >> 5) } else { aot })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bx(kind: &[u8; 4], body: &[u8]) -> Vec<u8> {
        let mut v = ((body.len() + 8) as u32).to_be_bytes().to_vec();
        v.extend_from_slice(kind);
        v.extend_from_slice(body);
        v
    }

    #[test]
    fn children_and_malformed_sizes() {
        let mut d = bx(b"free", b"abc");
        d.extend(bx(b"skip", b""));
        let c = children(&d, 0, d.len()).unwrap();
        assert_eq!(c.len(), 2);
        assert_eq!((&c[0].kind, c[0].body, c[0].end), (b"free", 8, 11));
        let mut bad = d.clone();
        bad[3] = 200; // size past the end
        assert!(children(&bad, 0, bad.len()).is_err());
        assert!(children(&d[..5], 0, 5).is_err());
    }

    #[test]
    fn stable_init_zeroes_btrt_peaks() {
        let mut b = bx(b"btrt", &[0, 0, 0, 9, 0, 1, 0xd4, 0xc0, 0, 7, 0x53, 0]);
        b.splice(0..0, bx(b"free", &[]));
        let s = stable_init(&b);
        assert_eq!(&s[16..], &[0, 0, 0, 0, 0, 0, 0, 0, 0, 7, 0x53, 0]);
    }

    #[test]
    fn av1_codec_strings() {
        // libaom 640x360: profile 0, level 2.1 (idx 1), main tier, 8-bit 4:2:0.
        assert_eq!(av1_codec(&[0x81, 0x01, 0x0c, 0x00]).as_deref(), Some("av01.0.01M.08"));
        // Profile 0, level 4.0 (idx 8), high tier, 10-bit.
        assert_eq!(av1_codec(&[0x81, 0x08, 0xcc, 0x00]).as_deref(), Some("av01.0.08H.10"));
        // Profile 2, 12-bit.
        assert_eq!(av1_codec(&[0x81, 0x4d, 0x60, 0x00]).as_deref(), Some("av01.2.13M.12"));
        assert_eq!(av1_codec(&[]), None, "empty av1C");
    }

    #[test]
    fn hevc_codec_strings_and_colr() {
        // x265 Main10 640x360: profile 2, compat 0x20000000, constraints 0x90, level 63.
        let hvcc = [0x01, 0x02, 0x20, 0, 0, 0, 0x90, 0, 0, 0, 0, 0, 63, 0xf0];
        assert_eq!(hevc_codec("hvc1", &hvcc).as_deref(), Some("hvc1.2.4.L63.90"));
        let main = [0x01, 0x21, 0x60, 0, 0, 0, 0xb0, 0, 0, 0, 0, 0, 120, 0xf0];
        assert_eq!(hevc_codec("hev1", &main).as_deref(), Some("hev1.1.6.H120.B0"));
        assert_eq!(hevc_codec("hvc1", &[1, 2]), None);
        let pq = nclx(&[b'n', b'c', b'l', b'x', 0, 9, 0, 16, 0, 9, 0]).unwrap();
        assert_eq!((pq.primaries, pq.transfer, pq.matrix, pq.full_range), (9, 16, 9, false));
        assert_eq!(nclx(b"prof\0\0\0\0\0\0\0"), None);
    }

    #[test]
    fn esds_audio_object_type() {
        // ES_Descr(ES_ID=1, flags=0) > DecoderConfig(13 bytes) > DSI(AAC-LC 48k stereo: 0x11 0x90)
        let dsi = [0x05, 0x02, 0x11, 0x90];
        let mut dcd = vec![0x04, (13 + dsi.len()) as u8, 0x40, 0x15];
        dcd.extend([0u8; 11]);
        dcd.extend(dsi);
        let mut es = vec![0x03, (3 + dcd.len()) as u8, 0x00, 0x01, 0x00];
        es.extend(dcd);
        assert_eq!(audio_object_type(&es), Some(2));
        assert_eq!(audio_object_type(&[0x09, 0x00]), None);
    }
}
