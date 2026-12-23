//! H.264 parameter sets and slice headers, as far as CENC subsample encryption needs them: the byte length of each
//! slice header (ISO/IEC 23001-7: the NAL and slice headers stay in the clear).

use std::collections::HashMap;

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum AvcError {
    #[error("H.264 bitstream ended early")]
    Truncated,
    #[error("unsupported H.264 stream: {0}")]
    Unsupported(String),
}

type Result<T> = std::result::Result<T, AvcError>;

/// Bits of an RBSP read from a NAL unit, skipping emulation-prevention bytes.
struct Bits<'a> {
    nal: &'a [u8],
    /// Byte index into `nal` and bit index (0 = MSB) within it.
    byte: usize,
    bit: u8,
    zeros: u8,
}

impl<'a> Bits<'a> {
    fn new(nal: &'a [u8], from: usize) -> Self {
        Bits { nal, byte: from, bit: 0, zeros: 0 }
    }

    fn u1(&mut self) -> Result<u32> {
        if self.bit == 0 {
            // 0x000003 inside a NAL: the 03 is not RBSP.
            if self.zeros >= 2 && self.nal.get(self.byte) == Some(&3) {
                self.byte += 1;
                self.zeros = 0;
            }
            let b = *self.nal.get(self.byte).ok_or(AvcError::Truncated)?;
            self.zeros = if b == 0 { self.zeros + 1 } else { 0 };
        }
        let b = self.nal[self.byte];
        let v = (b >> (7 - self.bit)) & 1;
        self.bit += 1;
        if self.bit == 8 {
            self.bit = 0;
            self.byte += 1;
        }
        Ok(v as u32)
    }

    fn u(&mut self, n: u32) -> Result<u32> {
        let mut v = 0;
        for _ in 0..n {
            v = (v << 1) | self.u1()?;
        }
        Ok(v)
    }

    fn ue(&mut self) -> Result<u32> {
        let mut zeros = 0;
        while self.u1()? == 0 {
            zeros += 1;
            if zeros > 31 {
                return Err(AvcError::Unsupported("Exp-Golomb code longer than 32 bits".into()));
            }
        }
        Ok(((1u64 << zeros) - 1 + self.u(zeros)? as u64) as u32)
    }

    fn se(&mut self) -> Result<i32> {
        let k = self.ue()? as i64;
        Ok(if k % 2 == 1 { ((k + 1) / 2) as i32 } else { -(k / 2) as i32 })
    }

    /// Bytes of the NAL unit up to and including the current (partial) byte.
    fn bytes_used(&self) -> usize {
        self.byte + usize::from(self.bit > 0)
    }
}

#[derive(Debug, Clone)]
struct Sps {
    chroma_array_type: u32,
    separate_colour_plane: bool,
    log2_max_frame_num: u32,
    poc_type: u32,
    log2_max_poc_lsb: u32,
    delta_pic_order_always_zero: bool,
    frame_mbs_only: bool,
}

#[derive(Debug, Clone)]
struct Pps {
    sps_id: u32,
    entropy_coding_mode: bool,
    bottom_field_pic_order_in_frame_present: bool,
    num_ref_idx_l0_default: u32,
    num_ref_idx_l1_default: u32,
    weighted_pred: bool,
    weighted_bipred_idc: u32,
    deblocking_filter_control_present: bool,
    redundant_pic_cnt_present: bool,
}

/// The parameter sets of an `avcC` box and its NAL length size.
#[derive(Debug, Clone, Default)]
pub struct AvcConfig {
    pub length_size: usize,
    sps: HashMap<u32, Sps>,
    pps: HashMap<u32, Pps>,
}

fn skip_scaling_list(b: &mut Bits, size: u32) -> Result<()> {
    let (mut last, mut next) = (8i32, 8i32);
    for _ in 0..size {
        if next != 0 {
            next = (last + b.se()? + 256) % 256;
        }
        if next != 0 {
            last = next;
        }
    }
    Ok(())
}

fn parse_sps(nal: &[u8]) -> Result<(u32, Sps)> {
    let mut b = Bits::new(nal, 1);
    let profile = b.u(8)?;
    b.u(16)?; // constraint flags, level
    let id = b.ue()?;
    let (mut chroma_format, mut separate) = (1, false);
    if [100, 110, 122, 244, 44, 83, 86, 118, 128, 138, 139, 134, 135].contains(&profile) {
        chroma_format = b.ue()?;
        if chroma_format == 3 {
            separate = b.u1()? == 1;
        }
        b.ue()?;
        b.ue()?;
        b.u1()?;
        if b.u1()? == 1 {
            for i in 0..if chroma_format != 3 { 8 } else { 12 } {
                if b.u1()? == 1 {
                    skip_scaling_list(&mut b, if i < 6 { 16 } else { 64 })?;
                }
            }
        }
    }
    let log2_max_frame_num = b.ue()? + 4;
    let poc_type = b.ue()?;
    let (mut log2_max_poc_lsb, mut always_zero) = (0, false);
    match poc_type {
        0 => log2_max_poc_lsb = b.ue()? + 4,
        1 => {
            always_zero = b.u1()? == 1;
            b.se()?;
            b.se()?;
            for _ in 0..b.ue()? {
                b.se()?;
            }
        }
        _ => {}
    }
    b.ue()?; // max_num_ref_frames
    b.u1()?;
    b.ue()?;
    b.ue()?;
    let frame_mbs_only = b.u1()? == 1;
    Ok((
        id,
        Sps {
            chroma_array_type: if separate { 0 } else { chroma_format },
            separate_colour_plane: separate,
            log2_max_frame_num,
            poc_type,
            log2_max_poc_lsb,
            delta_pic_order_always_zero: always_zero,
            frame_mbs_only,
        },
    ))
}

fn parse_pps(nal: &[u8]) -> Result<(u32, Pps)> {
    let mut b = Bits::new(nal, 1);
    let id = b.ue()?;
    let sps_id = b.ue()?;
    let entropy = b.u1()? == 1;
    let bottom = b.u1()? == 1;
    if b.ue()? != 0 {
        return Err(AvcError::Unsupported("slice groups (FMO)".into()));
    }
    let l0 = b.ue()? + 1;
    let l1 = b.ue()? + 1;
    let weighted_pred = b.u1()? == 1;
    let weighted_bipred_idc = b.u(2)?;
    b.se()?;
    b.se()?;
    b.se()?;
    let deblocking = b.u1()? == 1;
    b.u1()?;
    let redundant = b.u1()? == 1;
    Ok((
        id,
        Pps {
            sps_id,
            entropy_coding_mode: entropy,
            bottom_field_pic_order_in_frame_present: bottom,
            num_ref_idx_l0_default: l0,
            num_ref_idx_l1_default: l1,
            weighted_pred,
            weighted_bipred_idc,
            deblocking_filter_control_present: deblocking,
            redundant_pic_cnt_present: redundant,
        },
    ))
}

impl AvcConfig {
    /// From an `avcC` box body.
    pub fn from_avcc(c: &[u8]) -> Result<AvcConfig> {
        let mut cfg = AvcConfig { length_size: (*c.get(4).ok_or(AvcError::Truncated)? as usize & 3) + 1, ..Default::default() };
        let mut p = 5;
        for pass in 0..2 {
            let n = *c.get(p).ok_or(AvcError::Truncated)? as usize & if pass == 0 { 0x1f } else { 0xff };
            p += 1;
            for _ in 0..n {
                let len = u16::from_be_bytes([*c.get(p).ok_or(AvcError::Truncated)?, *c.get(p + 1).ok_or(AvcError::Truncated)?]) as usize;
                let nal = c.get(p + 2..p + 2 + len).ok_or(AvcError::Truncated)?;
                cfg.add(nal)?;
                p += 2 + len;
            }
        }
        Ok(cfg)
    }

    /// Learn an in-band SPS or PPS (`avc3`).
    pub fn add(&mut self, nal: &[u8]) -> Result<()> {
        match nal.first().map(|h| h & 0x1f) {
            Some(7) => {
                let (id, s) = parse_sps(nal)?;
                self.sps.insert(id, s);
            }
            Some(8) => {
                let (id, p) = parse_pps(nal)?;
                self.pps.insert(id, p);
            }
            _ => {}
        }
        Ok(())
    }

    /// Bytes of `nal` (a VCL NAL unit, types 1-5) before its slice data: the NAL header and the slice header.
    pub fn slice_header_len(&self, nal: &[u8]) -> Result<usize> {
        let header = *nal.first().ok_or(AvcError::Truncated)?;
        let (nal_type, ref_idc) = (header & 0x1f, (header >> 5) & 3);
        let mut b = Bits::new(nal, 1);
        b.ue()?; // first_mb_in_slice
        let slice_type = b.ue()? % 5;
        let pps = self.pps.get(&b.ue()?).ok_or_else(|| AvcError::Unsupported("slice names an unknown PPS".into()))?;
        let sps = self.sps.get(&pps.sps_id).ok_or_else(|| AvcError::Unsupported("PPS names an unknown SPS".into()))?;
        let (p, bslice, i, sp, si) = (slice_type == 0, slice_type == 1, slice_type == 2, slice_type == 3, slice_type == 4);
        if sps.separate_colour_plane {
            b.u(2)?;
        }
        b.u(sps.log2_max_frame_num)?;
        let mut field = false;
        if !sps.frame_mbs_only {
            field = b.u1()? == 1;
            if field {
                b.u1()?;
            }
        }
        if nal_type == 5 {
            b.ue()?;
        }
        if sps.poc_type == 0 {
            b.u(sps.log2_max_poc_lsb)?;
            if pps.bottom_field_pic_order_in_frame_present && !field {
                b.se()?;
            }
        }
        if sps.poc_type == 1 && !sps.delta_pic_order_always_zero {
            b.se()?;
            if pps.bottom_field_pic_order_in_frame_present && !field {
                b.se()?;
            }
        }
        if pps.redundant_pic_cnt_present {
            b.ue()?;
        }
        if bslice {
            b.u1()?;
        }
        let (mut l0, mut l1) = (pps.num_ref_idx_l0_default, pps.num_ref_idx_l1_default);
        if (p || sp || bslice) && b.u1()? == 1 {
            l0 = b.ue()? + 1;
            if bslice {
                l1 = b.ue()? + 1;
            }
        }
        // ref_pic_list_modification
        for list in 0..2 {
            let applies = if list == 0 { !i && !si } else { bslice };
            if applies && b.u1()? == 1 {
                loop {
                    let idc = b.ue()?;
                    match idc {
                        0..=2 => {
                            b.ue()?;
                        }
                        3 => break,
                        _ => return Err(AvcError::Unsupported(format!("modification_of_pic_nums_idc {idc}"))),
                    }
                }
            }
        }
        if (pps.weighted_pred && (p || sp)) || (pps.weighted_bipred_idc == 1 && bslice) {
            b.ue()?;
            if sps.chroma_array_type != 0 {
                b.ue()?;
            }
            for (list, n) in [(0, l0), (1, l1)] {
                if list == 1 && !bslice {
                    break;
                }
                for _ in 0..n {
                    if b.u1()? == 1 {
                        b.se()?;
                        b.se()?;
                    }
                    if sps.chroma_array_type != 0 && b.u1()? == 1 {
                        for _ in 0..4 {
                            b.se()?;
                        }
                    }
                }
            }
        }
        if ref_idc != 0 {
            if nal_type == 5 {
                b.u(2)?;
            } else if b.u1()? == 1 {
                loop {
                    match b.ue()? {
                        0 => break,
                        1 | 2 | 6 => {
                            b.ue()?;
                        }
                        3 => {
                            b.ue()?;
                            b.ue()?;
                        }
                        4 => {
                            b.ue()?;
                        }
                        5 => {}
                        op => return Err(AvcError::Unsupported(format!("memory_management_control_operation {op}"))),
                    }
                }
            }
        }
        if pps.entropy_coding_mode && !i && !si {
            b.ue()?;
        }
        b.se()?; // slice_qp_delta
        if sp || si {
            if sp {
                b.u1()?;
            }
            b.se()?;
        }
        if pps.deblocking_filter_control_present && b.ue()? != 1 {
            b.se()?;
            b.se()?;
        }
        Ok(b.bytes_used())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exp_golomb_and_emulation_prevention() {
        // 1 (ue 0), 010 (ue 1), 011 (ue 2), 00100 (ue 3) | se: 010 (+1), 011 (-1)
        let nal = [0x00, 0b1010_0110, 0b0100_0100, 0b1100_0000];
        let mut b = Bits::new(&nal, 1);
        assert_eq!((b.ue().unwrap(), b.ue().unwrap(), b.ue().unwrap(), b.ue().unwrap()), (0, 1, 2, 3));
        assert_eq!((b.se().unwrap(), b.se().unwrap()), (1, -1));
        // 00 00 03 01: the 03 is skipped, so 24 bits read are 00 00 01.
        let esc = [0x00, 0x00, 0x00, 0x03, 0x01];
        let mut b = Bits::new(&esc, 1);
        assert_eq!(b.u(24).unwrap(), 1);
        assert_eq!(b.bytes_used(), 5);
        assert!(b.u1().is_err());
    }
}
