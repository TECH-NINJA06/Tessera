//! CENC `cbcs` (ISO/IEC 23001-7) for CMAF tracks: one encrypted segment set every DRM system can play.
//!
//! Video (H.264): subsample encryption, AES-128-CBC with a 1:9 pattern over each NAL unit's slice data (NAL and slice
//! headers stay clear). Audio: full-sample AES-128-CBC. Both use a constant IV from `tenc` (FairPlay requires it), so
//! segments need no per-sample IVs and every chunk encrypts independently and deterministically.

use aes::Aes128;
use aes::cipher::{BlockDecrypt, BlockEncrypt, KeyInit, generic_array::GenericArray};

use crate::avc::AvcConfig;
use crate::mp4::{BoxRef, Mp4Error, TrackKind, children};

type Result<T> = std::result::Result<T, Mp4Error>;

/// `cbcs` video pattern: encrypt 1 block of every 10.
pub const CRYPT_BLOCKS: u8 = 1;
pub const SKIP_BLOCKS: u8 = 9;

/// The common system id (W3C "cenc" init data: ClearKey reads key ids from it).
pub const SYSTEM_COMMON: [u8; 16] = hex16("1077efecc0b24d02ace33c1e52e2fb4b");
pub const SYSTEM_WIDEVINE: [u8; 16] = hex16("edef8ba979d64acea3c827dcd51d21ed");
pub const SYSTEM_PLAYREADY: [u8; 16] = hex16("9a04f07998404286ab92e65be0885f95");
pub const SYSTEM_FAIRPLAY: [u8; 16] = hex16("94ce86fb07ff4f43adb893d2fa968ca2");
/// DASH-IF ClearKey (`urn:uuid:e2719d58-...` in MPDs).
pub const SYSTEM_CLEARKEY: [u8; 16] = hex16("e2719d58a985b3c9781ab030af78d30e");

const fn hex16(s: &str) -> [u8; 16] {
    let b = s.as_bytes();
    let mut out = [0u8; 16];
    let mut i = 0;
    while i < 16 {
        out[i] = (nib(b[2 * i]) << 4) | nib(b[2 * i + 1]);
        i += 1;
    }
    out
}

const fn nib(c: u8) -> u8 {
    match c {
        b'0'..=b'9' => c - b'0',
        b'a'..=b'f' => c - b'a' + 10,
        _ => panic!("not lowercase hex"),
    }
}

/// `8-4-4-4-12` lowercase form of a 16-byte id.
pub fn uuid_string(id: &[u8; 16]) -> String {
    let h = hex::encode(id);
    format!("{}-{}-{}-{}-{}", &h[..8], &h[8..12], &h[12..16], &h[16..20], &h[20..])
}

/// A content key: key id, AES-128 key and the constant IV.
#[derive(Clone)]
pub struct ContentKey {
    pub kid: [u8; 16],
    pub key: [u8; 16],
    pub iv: [u8; 16],
}

impl std::fmt::Debug for ContentKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "ContentKey(kid={}, key=[redacted])", uuid_string(&self.kid))
    }
}

fn bx(kind: &[u8; 4], body: &[u8]) -> Vec<u8> {
    let mut v = ((body.len() + 8) as u32).to_be_bytes().to_vec();
    v.extend_from_slice(kind);
    v.extend_from_slice(body);
    v
}

fn full_box(kind: &[u8; 4], version: u8, flags: u32, body: &[u8]) -> Vec<u8> {
    let mut b = (flags & 0x00ff_ffff).to_be_bytes().to_vec();
    b[0] = version;
    b.extend_from_slice(body);
    bx(kind, &b)
}

fn u32_at(d: &[u8], at: usize) -> Result<u32> {
    d.get(at..at + 4).map(|b| u32::from_be_bytes([b[0], b[1], b[2], b[3]])).ok_or(Mp4Error::Malformed(at))
}

fn set_u32(d: &mut [u8], at: usize, v: u32) {
    d[at..at + 4].copy_from_slice(&v.to_be_bytes());
}

/// A `pssh` box: version 1 with key ids when `kids` is non-empty, else version 0.
pub fn pssh(system_id: &[u8; 16], kids: &[[u8; 16]], data: &[u8]) -> Vec<u8> {
    let mut body = system_id.to_vec();
    if !kids.is_empty() {
        body.extend_from_slice(&(kids.len() as u32).to_be_bytes());
        for k in kids {
            body.extend_from_slice(k);
        }
    }
    body.extend_from_slice(&(data.len() as u32).to_be_bytes());
    body.extend_from_slice(data);
    full_box(b"pssh", u8::from(!kids.is_empty()), 0, &body)
}

/// `(system id, key ids, data)` of a `pssh` box.
pub type Pssh = ([u8; 16], Vec<[u8; 16]>, Vec<u8>);

pub fn parse_pssh(b: &[u8]) -> Result<Pssh> {
    if b.len() < 32 || &b[4..8] != b"pssh" {
        return Err(Mp4Error::Malformed(0));
    }
    let version = b[8];
    let system: [u8; 16] = b[12..28].try_into().unwrap();
    let mut p = 28;
    let mut kids = vec![];
    if version > 0 {
        let n = u32_at(b, p)? as usize;
        p += 4;
        for _ in 0..n {
            kids.push(b.get(p..p + 16).ok_or(Mp4Error::Malformed(p))?.try_into().unwrap());
            p += 16;
        }
    }
    let len = u32_at(b, p)? as usize;
    let data = b.get(p + 4..p + 4 + len).ok_or(Mp4Error::Malformed(p))?.to_vec();
    Ok((system, kids, data))
}

fn tenc(key: &ContentKey, video: bool) -> Vec<u8> {
    let pattern = if video { (CRYPT_BLOCKS << 4) | SKIP_BLOCKS } else { 0 };
    let mut body = vec![0, pattern, 1, 0];
    body.extend_from_slice(&key.kid);
    body.push(16);
    body.extend_from_slice(&key.iv);
    full_box(b"tenc", 1, 0, &body)
}

fn sinf(original: [u8; 4], key: &ContentKey, video: bool) -> Vec<u8> {
    let mut body = bx(b"frma", &original);
    body.extend(full_box(b"schm", 0, 0, &[b'c', b'b', b'c', b's', 0, 1, 0, 0]));
    body.extend(bx(b"schi", &tenc(key, video)));
    bx(b"sinf", &body)
}

fn find(d: &[u8], parent: &BoxRef, kind: &'static [u8; 4]) -> Result<BoxRef> {
    children(d, parent.body, parent.end)?
        .into_iter()
        .find(|b| &b.kind == kind)
        .ok_or(Mp4Error::Missing(std::str::from_utf8(kind).unwrap_or("box")))
}

/// Where an init segment's track lives: `moov` down to the sample entry.
struct Init {
    kind: TrackKind,
    /// moov, trak, mdia, minf, stbl, stsd.
    chain: Vec<BoxRef>,
    entry: BoxRef,
    avc: Option<AvcConfig>,
    trex_size: u32,
}

fn sample_entry_children(kind: TrackKind) -> usize {
    match kind {
        TrackKind::Video => 78,
        TrackKind::Audio => 28,
    }
}

fn locate(d: &[u8]) -> Result<Init> {
    let top = children(d, 0, d.len())?;
    let moov = *top.iter().find(|b| &b.kind == b"moov").ok_or(Mp4Error::Missing("moov"))?;
    let trak = find(d, &moov, b"trak")?;
    let mdia = find(d, &trak, b"mdia")?;
    let hdlr = find(d, &mdia, b"hdlr")?;
    let kind = match d.get(hdlr.body + 8..hdlr.body + 12) {
        Some(b"vide") => TrackKind::Video,
        Some(b"soun") => TrackKind::Audio,
        _ => return Err(Mp4Error::Unsupported("track is neither video nor audio".into())),
    };
    let minf = find(d, &mdia, b"minf")?;
    let stbl = find(d, &minf, b"stbl")?;
    let stsd = find(d, &stbl, b"stsd")?;
    let entry = *children(d, stsd.body + 8, stsd.end)?.first().ok_or(Mp4Error::Missing("sample entry"))?;
    let chain = vec![moov, trak, mdia, minf, stbl, stsd];
    if chain.iter().chain([&entry]).any(|b| b.body != b.start + 8) {
        return Err(Mp4Error::Unsupported("64-bit box sizes in the init segment".into()));
    }
    let avc = match (&kind, &entry.kind) {
        (TrackKind::Video, b"avc1" | b"avc3") => {
            let c = children(d, entry.body + 78, entry.end)?.into_iter().find(|b| &b.kind == b"avcC").ok_or(Mp4Error::Missing("avcC"))?;
            Some(AvcConfig::from_avcc(&d[c.body..c.end]).map_err(|e| Mp4Error::Unsupported(e.to_string()))?)
        }
        (TrackKind::Video, other) => {
            return Err(Mp4Error::Unsupported(format!("cbcs for {:?} video (H.264 only)", String::from_utf8_lossy(other))));
        }
        (TrackKind::Audio, b"mp4a") => None,
        (TrackKind::Audio, other) => return Err(Mp4Error::Unsupported(format!("cbcs for {:?} audio", String::from_utf8_lossy(other)))),
    };
    let trex_size = match children(d, moov.body, moov.end)?.into_iter().find(|b| &b.kind == b"mvex") {
        Some(mvex) => match children(d, mvex.body, mvex.end)?.into_iter().find(|b| &b.kind == b"trex") {
            Some(t) => u32_at(d, t.body + 16)?,
            None => 0,
        },
        None => 0,
    };
    Ok(Init { kind, chain, entry, avc, trex_size })
}

/// Encrypts one track's init segment and media segments.
pub struct TrackEncryptor {
    cipher: Aes128,
    key: ContentKey,
    init: Init,
    clear_init: Vec<u8>,
}

impl std::fmt::Debug for TrackEncryptor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "TrackEncryptor({:?}, {:?})", self.init.kind, self.key)
    }
}

impl TrackEncryptor {
    /// For the track of `clear_init` (H.264 video or AAC audio).
    pub fn new(clear_init: &[u8], key: &ContentKey) -> Result<Self> {
        Ok(TrackEncryptor { cipher: Aes128::new(GenericArray::from_slice(&key.key)), key: key.clone(), init: locate(clear_init)?, clear_init: clear_init.to_vec() })
    }

    pub fn kind(&self) -> TrackKind {
        self.init.kind
    }

    /// The protected init segment: `encv`/`enca` with `sinf` (`frma`, `schm` = cbcs, `tenc`), and `pssh_boxes` in `moov`.
    pub fn init(&self, pssh_boxes: &[Vec<u8>]) -> Result<Vec<u8>> {
        let (i, clear_init) = (&self.init, &self.clear_init);
        let video = i.kind == TrackKind::Video;
        let s = sinf(i.entry.kind, &self.key, video);
        let mut out = clear_init.to_vec();
        out.splice(i.entry.end..i.entry.end, s.iter().copied());
        for b in i.chain.iter().chain([&i.entry]) {
            let size = u32_at(&out, b.start)? + s.len() as u32;
            set_u32(&mut out, b.start, size);
        }
        out[i.entry.start + 4..i.entry.start + 8].copy_from_slice(if video { b"encv" } else { b"enca" });
        let moov = i.chain[0];
        let all: Vec<u8> = pssh_boxes.concat();
        let at = moov.end + s.len();
        out.splice(at..at, all.iter().copied());
        let size = u32_at(&out, moov.start)? + all.len() as u32;
        set_u32(&mut out, moov.start, size);
        Ok(out)
    }

    /// A media segment (one or more `moof`+`mdat` pairs) with its samples encrypted and `senc`/`saiz`/`saio` added.
    pub fn segment(&self, seg: &[u8]) -> Result<Vec<u8>> {
        let mut out = Vec::with_capacity(seg.len() + 1024);
        let top = children(seg, 0, seg.len())?;
        let mut i = 0;
        while i < top.len() {
            let b = top[i];
            if &b.kind == b"moof" {
                let mdat = top.get(i + 1).filter(|m| &m.kind == b"mdat").ok_or(Mp4Error::Missing("mdat after moof"))?;
                out.extend(self.fragment(&seg[b.start..mdat.end], b.end - b.start)?);
                i += 2;
            } else {
                out.extend_from_slice(&seg[b.start..b.end]);
                i += 1;
            }
        }
        Ok(out)
    }

    fn fragment(&self, frag: &[u8], moof_len: usize) -> Result<Vec<u8>> {
        let mut data = frag.to_vec();
        let layout = samples(frag, moof_len, self.init.trex_size)?;
        let video = self.init.kind == TrackKind::Video;
        let mut infos: Vec<Vec<(u16, u32)>> = vec![];
        let mut avc = self.init.avc.clone();
        for (start, size) in &layout.samples {
            let sample = &mut data[*start..*start + *size];
            if video {
                let subs = subsamples(avc.as_mut().ok_or(Mp4Error::Missing("avcC"))?, sample)?;
                let mut p = 0;
                for (clear, protected) in &subs {
                    p += *clear as usize;
                    cbc_pattern(&self.cipher, &self.key.iv, &mut sample[p..p + *protected as usize], true);
                    p += *protected as usize;
                }
                infos.push(subs);
            } else {
                cbc_pattern(&self.cipher, &self.key.iv, sample, false);
            }
        }
        if !video {
            // Constant IV, no subsamples: no auxiliary information at all.
            return Ok(data);
        }
        let n = infos.len() as u32;
        let sizes: Vec<u8> = infos.iter().map(|s| (2 + 6 * s.len()) as u8).collect();
        let mut saiz_body = vec![0u8];
        saiz_body.extend_from_slice(&n.to_be_bytes());
        saiz_body.extend_from_slice(&sizes);
        let saiz = full_box(b"saiz", 0, 0, &saiz_body);
        let mut senc_body = n.to_be_bytes().to_vec();
        for s in &infos {
            senc_body.extend_from_slice(&(s.len() as u16).to_be_bytes());
            for (c, p) in s {
                senc_body.extend_from_slice(&c.to_be_bytes());
                senc_body.extend_from_slice(&p.to_be_bytes());
            }
        }
        let senc = full_box(b"senc", 0, 0x2, &senc_body);
        let saio_len = 20;
        let added = saiz.len() + saio_len + senc.len();
        // saio: from the moof (default-base-is-moof) to the first sample's entry in senc.
        let first_entry = layout.traf.end + saiz.len() + saio_len + 16;
        let saio = full_box(b"saio", 0, 0, &[0, 0, 0, 1, (first_entry >> 24) as u8, (first_entry >> 16) as u8, (first_entry >> 8) as u8, first_entry as u8]);
        debug_assert_eq!(saio.len(), saio_len);
        for at in &layout.data_offsets {
            let v = u32_at(&data, *at)?.wrapping_add(added as u32);
            set_u32(&mut data, *at, v);
        }
        for at in [layout.moof_start, layout.traf.start] {
            let v = u32_at(&data, at)? + added as u32;
            set_u32(&mut data, at, v);
        }
        let mut aux = saiz;
        aux.extend(saio);
        aux.extend(senc);
        data.splice(layout.traf.end..layout.traf.end, aux);
        Ok(data)
    }
}

/// Sample positions of one fragment (bytes relative to the `moof` start).
struct Layout {
    moof_start: usize,
    traf: BoxRef,
    samples: Vec<(usize, usize)>,
    /// Offsets of the `trun` data_offset fields.
    data_offsets: Vec<usize>,
}

fn samples(frag: &[u8], moof_len: usize, trex_size: u32) -> Result<Layout> {
    let moof = children(frag, 0, moof_len)?.into_iter().next().ok_or(Mp4Error::Missing("moof"))?;
    let trafs: Vec<BoxRef> = children(frag, moof.body, moof.end)?.into_iter().filter(|b| &b.kind == b"traf").collect();
    let [traf] = trafs[..] else {
        return Err(Mp4Error::Unsupported(format!("{} trafs in a moof", trafs.len())));
    };
    let tfhd = find(frag, &traf, b"tfhd")?;
    let flags = u32_at(frag, tfhd.body)? & 0x00ff_ffff;
    if flags & 0x01 != 0 || flags & 0x02_0000 == 0 {
        return Err(Mp4Error::Unsupported("fragments must use default-base-is-moof".into()));
    }
    let mut q = tfhd.body + 8 + if flags & 0x02 != 0 { 4 } else { 0 } + if flags & 0x08 != 0 { 4 } else { 0 };
    let mut default_size = trex_size;
    if flags & 0x10 != 0 {
        default_size = u32_at(frag, q)?;
        q += 4;
    }
    let _ = q;
    let (mut out, mut offsets) = (vec![], vec![]);
    for trun in children(frag, traf.body, traf.end)?.into_iter().filter(|b| &b.kind == b"trun") {
        let f = u32_at(frag, trun.body)? & 0x00ff_ffff;
        let n = u32_at(frag, trun.body + 4)?;
        if f & 0x01 == 0 {
            return Err(Mp4Error::Unsupported("trun without data_offset".into()));
        }
        offsets.push(trun.body + 8);
        let mut pos = u32_at(frag, trun.body + 8)? as i32 as i64;
        let mut q = trun.body + 12 + if f & 0x04 != 0 { 4 } else { 0 };
        for _ in 0..n {
            if f & 0x100 != 0 {
                q += 4;
            }
            let size = if f & 0x200 != 0 {
                q += 4;
                u32_at(frag, q - 4)?
            } else {
                default_size
            };
            q += if f & 0x400 != 0 { 4 } else { 0 } + if f & 0x800 != 0 { 4 } else { 0 };
            let start = usize::try_from(pos).map_err(|_| Mp4Error::Malformed(trun.start))?;
            if start < moof.end || start + size as usize > frag.len() {
                return Err(Mp4Error::Malformed(trun.start));
            }
            out.push((start, size as usize));
            pos += size as i64;
        }
    }
    Ok(Layout { moof_start: moof.start, traf, samples: out, data_offsets: offsets })
}

/// `(clear, protected)` byte ranges of an H.264 sample: each VCL NAL unit's slice data is protected.
fn subsamples(avc: &mut AvcConfig, sample: &[u8]) -> Result<Vec<(u16, u32)>> {
    let l = avc.length_size;
    let (mut p, mut clear, mut out) = (0usize, 0usize, vec![]);
    let push = |out: &mut Vec<(u16, u32)>, mut clear: usize, protected: usize| {
        while clear > 0xffff {
            out.push((0xffff, 0));
            clear -= 0xffff;
        }
        out.push((clear as u16, protected as u32));
    };
    while p < sample.len() {
        let len = sample.get(p..p + l).ok_or(Mp4Error::Malformed(p))?.iter().fold(0usize, |a, b| (a << 8) | *b as usize);
        let nal = sample.get(p + l..p + l + len).ok_or(Mp4Error::Malformed(p))?;
        let kind = nal.first().map_or(0, |h| h & 0x1f);
        if kind == 7 || kind == 8 {
            avc.add(nal).map_err(|e| Mp4Error::Unsupported(e.to_string()))?;
        }
        let head = if (1..=5).contains(&kind) { avc.slice_header_len(nal).map_err(|e| Mp4Error::Unsupported(e.to_string()))? } else { len };
        let protected = len - head.min(len);
        if protected >= 16 {
            push(&mut out, clear + l + head, protected);
            clear = 0;
        } else {
            clear += l + len;
        }
        p += l + len;
    }
    if clear > 0 || out.is_empty() {
        push(&mut out, clear, 0);
    }
    Ok(out)
}

/// AES-128-CBC from `iv` over whole blocks of `data`: every 10th-block pattern (1:9) for video, all blocks for audio.
fn cbc_pattern(cipher: &Aes128, iv: &[u8; 16], data: &mut [u8], pattern: bool) {
    let mut chain = *iv;
    let step = if pattern { 16 * (CRYPT_BLOCKS + SKIP_BLOCKS) as usize } else { 16 };
    let mut p = 0;
    while p + 16 <= data.len() {
        let block = &mut data[p..p + 16];
        for (b, c) in block.iter_mut().zip(chain) {
            *b ^= c;
        }
        cipher.encrypt_block(GenericArray::from_mut_slice(block));
        chain.copy_from_slice(block);
        p += step;
    }
}

fn cbc_pattern_decrypt(cipher: &Aes128, iv: &[u8; 16], data: &mut [u8], crypt: usize, skip: usize) {
    let mut chain = *iv;
    let mut p = 0;
    let crypt = crypt.max(1);
    'outer: loop {
        for _ in 0..crypt {
            if p + 16 > data.len() {
                break 'outer;
            }
            let block = &mut data[p..p + 16];
            let next: [u8; 16] = (&*block).try_into().unwrap();
            cipher.decrypt_block(GenericArray::from_mut_slice(block));
            for (b, c) in block.iter_mut().zip(chain) {
                *b ^= c;
            }
            chain = next;
            p += 16;
        }
        p += 16 * skip;
    }
}

/// Decrypt a protected media segment with `key` and the `tenc` of `protected_init` (verification and tests).
pub fn decrypt_segment(protected_init: &[u8], seg: &[u8], key: &[u8; 16]) -> Result<Vec<u8>> {
    let i = locate_protected(protected_init)?;
    let cipher = Aes128::new(GenericArray::from_slice(key));
    let top = children(seg, 0, seg.len())?;
    let mut out = seg.to_vec();
    for (n, b) in top.iter().enumerate() {
        if &b.kind != b"moof" {
            continue;
        }
        let mdat = top.get(n + 1).ok_or(Mp4Error::Missing("mdat"))?;
        let frag = &seg[b.start..mdat.end];
        let layout = samples(frag, b.end - b.start, i.trex_size)?;
        let senc = children(frag, layout.traf.body, layout.traf.end)?.into_iter().find(|x| &x.kind == b"senc");
        let mut q = senc.map(|s| s.body + 8);
        let subs_flag = senc.is_some_and(|s| frag[s.body + 3] & 0x2 != 0);
        for (start, size) in layout.samples {
            let sample = &mut out[b.start + start..b.start + start + size];
            match q.as_mut().filter(|_| subs_flag) {
                Some(q) => {
                    let count = u16::from_be_bytes([frag[*q], frag[*q + 1]]) as usize;
                    *q += 2;
                    let mut p = 0;
                    for _ in 0..count {
                        let clear = u16::from_be_bytes([frag[*q], frag[*q + 1]]) as usize;
                        let protected = u32_at(frag, *q + 2)? as usize;
                        *q += 6;
                        p += clear;
                        let range = sample.get_mut(p..p + protected).ok_or(Mp4Error::Malformed(start))?;
                        cbc_pattern_decrypt(&cipher, &i.iv, range, i.crypt, i.skip);
                        p += protected;
                    }
                }
                None => cbc_pattern_decrypt(&cipher, &i.iv, sample, 1, 0),
            }
        }
    }
    Ok(out)
}

/// What `tenc` says about a protected track.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Tenc {
    pub scheme: [u8; 4],
    pub original_format: [u8; 4],
    pub kid: [u8; 16],
    pub iv: [u8; 16],
    pub crypt: usize,
    pub skip: usize,
    trex_size: u32,
}

fn locate_protected(d: &[u8]) -> Result<Tenc> {
    let top = children(d, 0, d.len())?;
    let moov = *top.iter().find(|b| &b.kind == b"moov").ok_or(Mp4Error::Missing("moov"))?;
    let trak = find(d, &moov, b"trak")?;
    let mdia = find(d, &trak, b"mdia")?;
    let stsd = find(d, &find(d, &find(d, &mdia, b"minf")?, b"stbl")?, b"stsd")?;
    let entry = *children(d, stsd.body + 8, stsd.end)?.first().ok_or(Mp4Error::Missing("sample entry"))?;
    let skip = match &entry.kind {
        b"encv" => sample_entry_children(TrackKind::Video),
        b"enca" => sample_entry_children(TrackKind::Audio),
        _ => return Err(Mp4Error::Unsupported("track is not encrypted".into())),
    };
    let sinf = children(d, entry.body + skip, entry.end)?.into_iter().find(|b| &b.kind == b"sinf").ok_or(Mp4Error::Missing("sinf"))?;
    let frma = find(d, &sinf, b"frma")?;
    let schm = find(d, &sinf, b"schm")?;
    let tenc = find(d, &find(d, &sinf, b"schi")?, b"tenc")?;
    let t = &d[tenc.body..tenc.end];
    if t.len() < 41 || t[7] != 0 || t[24] != 16 {
        return Err(Mp4Error::Unsupported("tenc without a 16-byte constant IV".into()));
    }
    let trex_size = match children(d, moov.body, moov.end)?.into_iter().find(|b| &b.kind == b"mvex") {
        Some(mvex) => children(d, mvex.body, mvex.end)?.into_iter().find(|b| &b.kind == b"trex").map_or(Ok(0), |t| u32_at(d, t.body + 16))?,
        None => 0,
    };
    Ok(Tenc {
        scheme: d[schm.body + 4..schm.body + 8].try_into().unwrap(),
        original_format: d[frma.body..frma.body + 4].try_into().unwrap(),
        kid: t[8..24].try_into().unwrap(),
        iv: t[25..41].try_into().unwrap(),
        crypt: (t[5] >> 4) as usize,
        skip: (t[5] & 0x0f) as usize,
        trex_size,
    })
}

/// The `tenc` of a protected init segment.
pub fn read_tenc(protected_init: &[u8]) -> Result<Tenc> {
    locate_protected(protected_init)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn system_ids_and_pssh() {
        assert_eq!(uuid_string(&SYSTEM_WIDEVINE), "edef8ba9-79d6-4ace-a3c8-27dcd51d21ed");
        assert_eq!(uuid_string(&SYSTEM_PLAYREADY), "9a04f079-9840-4286-ab92-e65be0885f95");
        let kid = [7u8; 16];
        let b = pssh(&SYSTEM_COMMON, &[kid], &[]);
        assert_eq!((b.len(), b[8]), (52, 1), "v1 with one KID");
        assert_eq!(parse_pssh(&b).unwrap(), (SYSTEM_COMMON, vec![kid], vec![]));
        let w = pssh(&SYSTEM_WIDEVINE, &[], b"abc");
        assert_eq!(parse_pssh(&w).unwrap(), (SYSTEM_WIDEVINE, vec![], b"abc".to_vec()));
    }

    #[test]
    fn cbc_pattern_round_trips_and_leaves_partial_blocks_clear() {
        let cipher = Aes128::new(GenericArray::from_slice(&[1u8; 16]));
        let iv = [9u8; 16];
        let clear: Vec<u8> = (0..410u32).map(|i| i as u8).collect();
        let mut v = clear.clone();
        cbc_pattern(&cipher, &iv, &mut v, true);
        assert_ne!(v[..16], clear[..16]);
        assert_eq!(v[16..160], clear[16..160], "nine blocks skipped");
        assert_ne!(v[160..176], clear[160..176]);
        assert_eq!(v[336..], clear[336..], "after the last pattern block, and the partial block, stay clear");
        cbc_pattern_decrypt(&cipher, &iv, &mut v, 1, 9);
        assert_eq!(v, clear);
        let mut a = clear.clone();
        cbc_pattern(&cipher, &iv, &mut a, false);
        assert_ne!(a[16..32], clear[16..32]);
        assert_ne!(a[384..400], clear[384..400]);
        assert_eq!(a[400..], clear[400..], "trailing partial block stays clear");
        cbc_pattern_decrypt(&cipher, &iv, &mut a, 1, 0);
        assert_eq!(a, clear);
    }
}
