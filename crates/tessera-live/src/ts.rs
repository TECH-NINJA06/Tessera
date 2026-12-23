//! Just enough MPEG-TS (PAT and PMT) to know whether an SRT stream carries audio before the encode starts.

const PACKET: usize = 188;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TsInfo {
    pub video: bool,
    pub audio: bool,
}

#[derive(Default)]
pub struct Probe {
    carry: Vec<u8>,
    pmt_pids: Vec<u16>,
}

/// Audio stream types: MPEG audio, AAC (ADTS, LATM), AC-3/E-AC-3 (ATSC).
fn is_audio(stream_type: u8, descriptors: &[u8]) -> bool {
    match stream_type {
        0x03 | 0x04 | 0x0F | 0x11 | 0x81 | 0x87 => true,
        // PES private data: AC-3 / E-AC-3 descriptors, or an Opus registration.
        0x06 => {
            let mut d = descriptors;
            while d.len() >= 2 {
                let (tag, len) = (d[0], d[1] as usize);
                let body = d.get(2..2 + len).unwrap_or_default();
                if tag == 0x6A || tag == 0x7A || (tag == 0x05 && body == b"Opus") {
                    return true;
                }
                d = d.get(2 + len..).unwrap_or_default();
            }
            false
        }
        _ => false,
    }
}

impl Probe {
    /// Feed bytes; `Some` once a PMT has been read.
    pub fn push(&mut self, data: &[u8]) -> Option<TsInfo> {
        self.carry.extend_from_slice(data);
        let mut found = None;
        let mut i = 0;
        while i + PACKET <= self.carry.len() {
            if self.carry[i] != 0x47 {
                i += 1;
                continue;
            }
            if found.is_none() {
                let p: [u8; PACKET] = self.carry[i..i + PACKET].try_into().unwrap();
                found = self.packet(&p);
            }
            i += PACKET;
        }
        self.carry.drain(..i);
        found
    }

    fn packet(&mut self, p: &[u8]) -> Option<TsInfo> {
        let start = p[1] & 0x40 != 0;
        let pid = u16::from_be_bytes([p[1] & 0x1F, p[2]]);
        let afc = (p[3] >> 4) & 0x3;
        let mut off = 4;
        if afc == 2 || afc == 0 {
            return None;
        }
        if afc == 3 {
            off += 1 + p[4] as usize;
        }
        if !start || off >= PACKET {
            return None;
        }
        off += 1 + p[off] as usize;
        let sec = p.get(off..)?;
        if sec.len() < 8 {
            return None;
        }
        let len = (u16::from_be_bytes([sec[1] & 0x0F, sec[2]]) as usize).min(sec.len() - 3);
        let body = &sec[8..(3 + len).saturating_sub(4).max(8)];
        match (pid, sec[0]) {
            (0, 0x00) => {
                for prog in body.as_chunks::<4>().0 {
                    let number = u16::from_be_bytes([prog[0], prog[1]]);
                    let pmt = u16::from_be_bytes([prog[2] & 0x1F, prog[3]]);
                    if number != 0 && !self.pmt_pids.contains(&pmt) {
                        self.pmt_pids.push(pmt);
                    }
                }
                None
            }
            (pid, 0x02) if self.pmt_pids.contains(&pid) && body.len() >= 4 => {
                let info_len = (u16::from_be_bytes([body[2] & 0x0F, body[3]]) as usize).min(body.len() - 4);
                let mut es = &body[4 + info_len..];
                let mut info = TsInfo { video: false, audio: false };
                while es.len() >= 5 {
                    let st = es[0];
                    let dl = (u16::from_be_bytes([es[3] & 0x0F, es[4]]) as usize).min(es.len() - 5);
                    info.audio |= is_audio(st, &es[5..5 + dl]);
                    info.video |= matches!(st, 0x01 | 0x02 | 0x1B | 0x24 | 0x33);
                    es = &es[5 + dl..];
                }
                Some(info)
            }
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn packet(pid: u16, section: &[u8]) -> Vec<u8> {
        let mut p = vec![0x47, 0x40 | (pid >> 8) as u8, pid as u8, 0x10, 0x00];
        p.extend_from_slice(section);
        p.resize(PACKET, 0xFF);
        p
    }

    fn section(table: u8, body: &[u8]) -> Vec<u8> {
        let len = body.len() + 5 + 4;
        let mut s = vec![table, 0xB0 | (len >> 8) as u8, len as u8, 0, 1, 0xC1, 0, 0];
        s.extend_from_slice(body);
        s.extend_from_slice(&[0, 0, 0, 0]);
        s
    }

    #[test]
    fn finds_audio_in_the_pmt() {
        let pat = packet(0, &section(0x00, &[0, 1, 0xF0, 0x00]));
        // H.264 on 0x100, AAC on 0x101.
        let pmt = packet(0x1000, &section(0x02, &[0xE1, 0x00, 0xF0, 0x00, 0x1B, 0xE1, 0x00, 0xF0, 0x00, 0x0F, 0xE1, 0x01, 0xF0, 0x00]));
        let mut p = Probe::default();
        let stream = [pat, pmt].concat();
        assert_eq!(p.push(&stream[..100]), None);
        assert_eq!(p.push(&stream[100..]), Some(TsInfo { video: true, audio: true }));
        let pmt_v = packet(0x1000, &section(0x02, &[0xE1, 0x00, 0xF0, 0x00, 0x1B, 0xE1, 0x00, 0xF0, 0x00]));
        let mut p = Probe::default();
        assert_eq!(p.push(&[packet(0, &section(0x00, &[0, 1, 0xF0, 0x00])), pmt_v].concat()), Some(TsInfo { video: true, audio: false }));
    }
}
