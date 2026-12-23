//! Per-system signalling data made without a vendor: Widevine and PlayReady `pssh` payloads (public formats), the
//! FairPlay `skd://` key URI and the common-system `pssh` ClearKey reads.

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use tessera_packager::cenc;

use crate::{DrmSignal, DrmSystem};

fn varint(mut v: u64, out: &mut Vec<u8>) {
    while v >= 0x80 {
        out.push((v as u8 & 0x7f) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

/// `WidevinePsshData` (protobuf): `key_ids` (2) and `protection_scheme` (9) = `cbcs`, in that order (hls.js reads
/// the key id from the end of this layout).
pub fn widevine_pssh_data(kid: &[u8; 16]) -> Vec<u8> {
    let mut out = vec![0x12, 16];
    out.extend_from_slice(kid);
    out.push(0x48);
    varint(u32::from_be_bytes(*b"cbcs") as u64, &mut out);
    out
}

/// A PlayReady KID: the UUID as a little-endian GUID, base64.
pub fn playready_kid(kid: &[u8; 16]) -> String {
    let mut g = *kid;
    g[0..4].reverse();
    g[4..6].reverse();
    g[6..8].reverse();
    STANDARD.encode(g)
}

/// A PlayReady Object holding one v4.3 `WRMHEADER` (AESCBC, as cbcs needs) for `kid`.
pub fn playready_object(kid: &[u8; 16], la_url: Option<&str>) -> Vec<u8> {
    let la = la_url.map(|u| format!("<LA_URL>{}</LA_URL>", u.replace('&', "&amp;"))).unwrap_or_default();
    let xml = format!(
        "<WRMHEADER xmlns=\"http://schemas.microsoft.com/DRM/2007/03/PlayReadyHeader\" version=\"4.3.0.0\"><DATA><PROTECTINFO><KIDS><KID ALGID=\"AESCBC\" VALUE=\"{}\"></KID></KIDS></PROTECTINFO>{la}</DATA></WRMHEADER>",
        playready_kid(kid)
    );
    let utf16: Vec<u8> = xml.encode_utf16().flat_map(u16::to_le_bytes).collect();
    let mut out = ((utf16.len() + 10) as u32).to_le_bytes().to_vec();
    out.extend_from_slice(&1u16.to_le_bytes());
    out.extend_from_slice(&1u16.to_le_bytes());
    out.extend_from_slice(&(utf16.len() as u16).to_le_bytes());
    out.extend(utf16);
    out
}

/// The `WRMHEADER` XML of a PlayReady Object.
pub fn playready_header(pro: &[u8]) -> Option<String> {
    let len = u16::from_le_bytes([*pro.get(8)?, *pro.get(9)?]) as usize;
    let units: Vec<u16> = pro.get(10..10 + len)?.chunks(2).map(|c| u16::from_le_bytes([c[0], *c.get(1).unwrap_or(&0)])).collect();
    String::from_utf16(&units).ok()
}

/// Signalling for one system, from the vendor's `pssh` (and key URI) when it gave one, else made here.
pub fn signal(system: DrmSystem, kid: &[u8; 16], vendor_pssh: Option<Vec<u8>>, vendor_uri: Option<String>) -> DrmSignal {
    let b64 = |b: &[u8]| STANDARD.encode(b);
    let id = cenc::uuid_string(&system.system_id());
    let mut s = DrmSignal { system: system.as_str().into(), system_id: id, pssh: None, pro: None, uri: None };
    match system {
        DrmSystem::ClearKey => s.pssh = Some(b64(&cenc::pssh(&cenc::SYSTEM_COMMON, &[*kid], &[]))),
        DrmSystem::Widevine => s.pssh = Some(b64(&vendor_pssh.unwrap_or_else(|| cenc::pssh(&cenc::SYSTEM_WIDEVINE, &[], &widevine_pssh_data(kid))))),
        DrmSystem::PlayReady => {
            let pssh = vendor_pssh.unwrap_or_else(|| cenc::pssh(&cenc::SYSTEM_PLAYREADY, &[], &playready_object(kid, None)));
            // A PlayReady pssh's data is the PlayReady Object.
            s.pro = cenc::parse_pssh(&pssh).ok().map(|(_, _, data)| b64(&data));
            s.pssh = Some(b64(&pssh));
        }
        DrmSystem::FairPlay => s.uri = Some(vendor_uri.unwrap_or_else(|| format!("skd://{}", hex::encode(kid)))),
    }
    s
}

#[cfg(test)]
mod tests {
    use super::*;

    const KID: [u8; 16] = [0x0d, 0xc3, 0xec, 0x4f, 0x76, 0x83, 0x54, 0x8b, 0x81, 0xe7, 0x3c, 0x64, 0xe5, 0x82, 0xe1, 0x36];

    #[test]
    fn widevine_payload_ends_with_kid_then_scheme() {
        let d = widevine_pssh_data(&KID);
        assert_eq!(&d[..2], &[0x12, 16]);
        assert_eq!(&d[2..18], &KID);
        // 'cbcs' = 0x63626373 as a protobuf varint.
        assert_eq!(&d[18..], &[0x48, 0xf3, 0xc6, 0x89, 0x9b, 0x06]);
        assert_eq!(&d[d.len() - 22..d.len() - 6], &KID, "hls.js reads bytes len-22..len-6 of the pssh box");
    }

    #[test]
    fn playready_header_has_the_guid_kid() {
        // 0dc3ec4f-7683-548b-... as a little-endian GUID: 4f ec c3 0d 83 76 8b 54 81 e7 ...
        assert_eq!(playready_kid(&KID), "T+zDDYN2i1SB5zxk5YLhNg==");
        let pro = playready_object(&KID, Some("https://lic.example/pr?a=1&b=2"));
        assert_eq!(u32::from_le_bytes(pro[..4].try_into().unwrap()) as usize, pro.len());
        let xml = playready_header(&pro).unwrap();
        assert!(xml.contains("version=\"4.3.0.0\"") && xml.contains("ALGID=\"AESCBC\" VALUE=\"T+zDDYN2i1SB5zxk5YLhNg==\""), "{xml}");
        assert!(xml.contains("<LA_URL>https://lic.example/pr?a=1&amp;b=2</LA_URL>"));
        let s = signal(DrmSystem::PlayReady, &KID, None, None);
        assert_eq!(s.pro.as_deref(), Some(STANDARD.encode(playready_object(&KID, None)).as_str()));
        assert_eq!(signal(DrmSystem::FairPlay, &KID, None, None).uri.as_deref(), Some("skd://0dc3ec4f7683548b81e73c64e582e136"));
    }
}
