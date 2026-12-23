//! DASH-IF CPIX 2.3 (Content Protection Information Exchange): the XML document an encryptor sends a multi-DRM key
//! server with the key ids and DRM systems it wants, and gets back with the content keys and per-system signalling.

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use quick_xml::events::{BytesStart, Event};
use zeroize::Zeroizing;

use crate::{DrmError, DrmSystem};

pub const NS_CPIX: &str = "urn:dashif:org:cpix";
pub const NS_PSKC: &str = "urn:ietf:params:xml:ns:keyprov:pskc";

fn esc(s: &str) -> String {
    s.replace('&', "&amp;").replace('<', "&lt;").replace('>', "&gt;").replace('"', "&quot;")
}

fn kid_attr(kid: &[u8; 16]) -> String {
    tessera_packager::cenc::uuid_string(kid)
}

/// A request for one `cbcs` content key `kid` and the signalling of `systems`.
pub fn request_document(content_id: &str, kid: &[u8; 16], systems: &[DrmSystem]) -> String {
    let k = kid_attr(kid);
    let mut drm = String::new();
    for s in systems {
        drm.push_str(&format!("    <cpix:DRMSystem kid=\"{k}\" systemId=\"{}\"/>\n", kid_attr(&s.system_id())));
    }
    format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<cpix:CPIX xmlns:cpix=\"{NS_CPIX}\" xmlns:pskc=\"{NS_PSKC}\" contentId=\"{}\" version=\"2.3\">\n  <cpix:ContentKeyList>\n    <cpix:ContentKey kid=\"{k}\" commonEncryptionScheme=\"cbcs\"/>\n  </cpix:ContentKeyList>\n  <cpix:DRMSystemList>\n{drm}  </cpix:DRMSystemList>\n  <cpix:ContentKeyUsageRuleList>\n    <cpix:ContentKeyUsageRule kid=\"{k}\" intendedTrackType=\"ALL\"/>\n  </cpix:ContentKeyUsageRuleList>\n</cpix:CPIX>\n",
        esc(content_id)
    )
}

#[derive(Debug, Default)]
pub struct Document {
    pub content_id: Option<String>,
    pub keys: Vec<ContentKey>,
    pub drm_systems: Vec<DrmSystemData>,
}

#[derive(Default)]
pub struct ContentKey {
    pub kid: [u8; 16],
    pub scheme: Option<String>,
    pub explicit_iv: Option<[u8; 16]>,
    /// `pskc:PlainValue`.
    pub key: Option<Zeroizing<[u8; 16]>>,
    /// The key came encrypted with a document key (not supported yet).
    pub encrypted: bool,
}

impl std::fmt::Debug for ContentKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ContentKey").field("kid", &kid_attr(&self.kid)).field("scheme", &self.scheme).field("has_key", &self.key.is_some()).field("encrypted", &self.encrypted).finish()
    }
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct DrmSystemData {
    pub kid: [u8; 16],
    pub system_id: [u8; 16],
    /// The whole `pssh` box.
    pub pssh: Option<Vec<u8>>,
    /// XML children for the DASH `ContentProtection` element.
    pub content_protection_data: Option<String>,
    /// The HLS `EXT-X-KEY` URI (FairPlay `skd://`).
    pub uri_ext_x_key: Option<String>,
    pub hls_media: Option<String>,
    pub hls_master: Option<String>,
}

fn uuid_attr(v: &str) -> Result<[u8; 16], DrmError> {
    uuid::Uuid::parse_str(v.trim()).map(|u| *u.as_bytes()).map_err(|_| DrmError::Invalid(format!("CPIX: {v:?} is not a UUID")))
}

fn b64(v: &str) -> Result<Vec<u8>, DrmError> {
    let clean: String = v.chars().filter(|c| !c.is_whitespace()).collect();
    STANDARD.decode(clean).map_err(|_| DrmError::Invalid("CPIX: bad base64".into()))
}

fn b64_text(v: &str) -> Result<String, DrmError> {
    String::from_utf8(b64(v)?).map_err(|_| DrmError::Invalid("CPIX: signalling data is not UTF-8".into()))
}

fn attrs(e: &BytesStart) -> Result<Vec<(String, String)>, DrmError> {
    let mut out = vec![];
    for a in e.attributes() {
        let a = a.map_err(|e| DrmError::Invalid(format!("CPIX: {e}")))?;
        let v = a.normalized_value(quick_xml::XmlVersion::Implicit1_0).map_err(|e| DrmError::Invalid(format!("CPIX: {e}")))?.into_owned();
        out.push((a.key.local_name().as_ref().to_string(), v));
    }
    Ok(out)
}

fn attr<'a>(a: &'a [(String, String)], name: &str) -> Option<&'a str> {
    a.iter().find(|(k, _)| k == name).map(|(_, v)| v.as_str())
}

/// Parse a CPIX document (namespace prefixes ignored: elements match by local name).
pub fn parse(xml: &str) -> Result<Document, DrmError> {
    let mut r = quick_xml::Reader::from_str(xml);
    r.config_mut().trim_text(true);
    let mut doc = Document::default();
    let mut stack: Vec<String> = vec![];
    let mut text = String::new();
    let mut playlist: Option<String> = None;
    loop {
        let ev = r.read_event().map_err(|e| DrmError::Invalid(format!("CPIX is not XML: {e}")))?;
        let (start, empty) = match &ev {
            Event::Start(e) => (Some(e), false),
            Event::Empty(e) => (Some(e), true),
            _ => (None, false),
        };
        if let Some(e) = start {
            let name = e.local_name().as_ref().to_string();
            let a = attrs(e)?;
            match name.as_str() {
                "CPIX" => doc.content_id = attr(&a, "contentId").map(str::to_string),
                "ContentKey" if stack.last().map(String::as_str) == Some("ContentKeyList") => {
                    let kid = uuid_attr(attr(&a, "kid").ok_or_else(|| DrmError::Invalid("CPIX: ContentKey without kid".into()))?)?;
                    let explicit_iv = match attr(&a, "explicitIV") {
                        Some(v) => Some(<[u8; 16]>::try_from(b64(v)?).map_err(|_| DrmError::Invalid("CPIX: explicitIV is not 16 bytes".into()))?),
                        None => None,
                    };
                    doc.keys.push(ContentKey { kid, scheme: attr(&a, "commonEncryptionScheme").map(str::to_string), explicit_iv, ..Default::default() });
                }
                "DRMSystem" => {
                    let kid = uuid_attr(attr(&a, "kid").unwrap_or_default())?;
                    let system_id = uuid_attr(attr(&a, "systemId").unwrap_or_default())?;
                    doc.drm_systems.push(DrmSystemData { kid, system_id, ..Default::default() });
                }
                "HLSSignalingData" => playlist = attr(&a, "playlist").map(str::to_string),
                "EncryptedValue" if stack.iter().any(|s| s == "ContentKey") => {
                    if let Some(k) = doc.keys.last_mut() {
                        k.encrypted = true;
                    }
                }
                _ => {}
            }
            if !empty {
                stack.push(name);
                text.clear();
            }
            continue;
        }
        match ev {
            Event::Text(t) => text.push_str(&t.into_inner()),
            Event::CData(t) => text.push_str(&t.into_inner()),
            Event::GeneralRef(g) => match g.resolve_char_ref().ok().flatten() {
                Some(c) => text.push(c),
                None => text.push_str(match g.as_ref() {
                    "amp" => "&",
                    "lt" => "<",
                    "gt" => ">",
                    "quot" => "\"",
                    "apos" => "'",
                    _ => "",
                }),
            },
            Event::End(_) => {
                let name = stack.pop().unwrap_or_default();
                let in_key = stack.iter().any(|s| s == "ContentKey");
                let value = std::mem::take(&mut text);
                match name.as_str() {
                    "PlainValue" if in_key => {
                        let k = <[u8; 16]>::try_from(b64(&value)?).map_err(|_| DrmError::Invalid("CPIX: content key is not 16 bytes".into()))?;
                        if let Some(last) = doc.keys.last_mut() {
                            last.key = Some(Zeroizing::new(k));
                        }
                    }
                    "PSSH" | "ContentProtectionData" | "URIExtXKey" | "HLSSignalingData" => {
                        let Some(d) = doc.drm_systems.last_mut() else { continue };
                        match name.as_str() {
                            "PSSH" => d.pssh = Some(b64(&value)?),
                            "ContentProtectionData" => d.content_protection_data = Some(b64_text(&value)?),
                            "URIExtXKey" => d.uri_ext_x_key = Some(b64_text(&value)?),
                            _ if playlist.as_deref() == Some("master") => d.hls_master = Some(b64_text(&value)?),
                            _ => d.hls_media = Some(b64_text(&value)?),
                        }
                    }
                    _ => {}
                }
            }
            Event::Eof => break,
            _ => {}
        }
    }
    if !stack.is_empty() {
        return Err(DrmError::Invalid("CPIX: document ends inside an element".into()));
    }
    Ok(doc)
}

#[cfg(test)]
mod tests {
    use super::*;

    const KID: [u8; 16] = [0x0d, 0xc3, 0xec, 0x4f, 0x76, 0x83, 0x54, 0x8b, 0x81, 0xe7, 0x3c, 0x64, 0xe5, 0x82, 0xe1, 0x36];

    /// The shape of the DASH-IF CPIX 2.3 examples (clause 5 and annex: a content key with a plain PSKC secret, then
    /// one DRMSystem per system with PSSH, ContentProtectionData, URIExtXKey and HLSSignalingData).
    const DASHIF_RESPONSE: &str = r#"<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<cpix:CPIX contentId="urn:assetid:1234" version="2.3" xmlns:cpix="urn:dashif:org:cpix" xmlns:pskc="urn:ietf:params:xml:ns:keyprov:pskc" xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance">
  <cpix:ContentKeyList>
    <cpix:ContentKey kid="0DC3EC4F-7683-548B-81E7-3C64E582E136" commonEncryptionScheme="cbcs" explicitIV="ESIzRFVmd4iZqrvM3e7/AA==">
      <cpix:Data>
        <pskc:Secret>
          <pskc:PlainValue>WADwG2qCqkq5TVml+U5PXw==</pskc:PlainValue>
        </pskc:Secret>
      </cpix:Data>
    </cpix:ContentKey>
  </cpix:ContentKeyList>
  <cpix:DRMSystemList>
    <!-- Widevine -->
    <cpix:DRMSystem kid="0DC3EC4F-7683-548B-81E7-3C64E582E136" systemId="EDEF8BA9-79D6-4ACE-A3C8-27DCD51D21ED">
      <cpix:PSSH>AAAAOHBzc2gAAAAA7e+LqXnWSs6jyCfc1R0h7QAAABgSEA3D7E92g1SLgec8ZOWC4TZI88aJmwY=</cpix:PSSH>
      <cpix:ContentProtectionData>PGNlbmM6cHNzaD5BQUFBT0hCemMyZ0FBQUFBN2UrTHFYbldTczZqeUNmYzFSMGg3UUFBQUJnU0VBM0Q3RTkyZzFTTGdlYzhaT1dDNFRaSTg4YUptd1k9PC9jZW5jOnBzc2g+</cpix:ContentProtectionData>
      <cpix:HLSSignalingData playlist="media">I0VYVC1YLUtFWTpNRVRIT0Q9U0FNUExFLUFFUyxVUkk9ImRhdGE6dGV4dC9wbGFpbjtiYXNlNjQsQUFBQU9IQnpjMmciCg==</cpix:HLSSignalingData>
    </cpix:DRMSystem>
    <!-- FairPlay -->
    <cpix:DRMSystem kid="0DC3EC4F-7683-548B-81E7-3C64E582E136" systemId="94CE86FB-07FF-4F43-ADB8-93D2FA968CA2">
      <cpix:URIExtXKey>c2tkOi8vZnBzLmV4YW1wbGUuY29tLzBkYzNlYzRmNzY4MzU0OGI4MWU3M2M2NGU1ODJlMTM2</cpix:URIExtXKey>
      <cpix:HLSSignalingData playlist="master">I0VYVC1YLVNFU1NJT04tS0VZOk1FVEhPRD1TQU1QTEUtQUVTCg==</cpix:HLSSignalingData>
    </cpix:DRMSystem>
  </cpix:DRMSystemList>
</cpix:CPIX>"#;

    #[test]
    fn request_names_the_key_and_systems() {
        let doc = request_document("asset & co", &KID, &[DrmSystem::Widevine, DrmSystem::FairPlay]);
        assert!(doc.contains(r#"<cpix:CPIX xmlns:cpix="urn:dashif:org:cpix" xmlns:pskc="urn:ietf:params:xml:ns:keyprov:pskc" contentId="asset &amp; co" version="2.3">"#), "{doc}");
        assert!(doc.contains(r#"<cpix:ContentKey kid="0dc3ec4f-7683-548b-81e7-3c64e582e136" commonEncryptionScheme="cbcs"/>"#));
        assert!(doc.contains(r#"<cpix:DRMSystem kid="0dc3ec4f-7683-548b-81e7-3c64e582e136" systemId="edef8ba9-79d6-4ace-a3c8-27dcd51d21ed"/>"#));
        assert!(doc.contains(r#"systemId="94ce86fb-07ff-4f43-adb8-93d2fa968ca2""#));
        // Our own request parses back: the key list has no secret yet.
        let back = parse(&doc).unwrap();
        assert_eq!((back.content_id.as_deref(), back.keys.len(), back.drm_systems.len()), (Some("asset & co"), 1, 2));
        assert!(back.keys[0].key.is_none() && back.keys[0].scheme.as_deref() == Some("cbcs"));
    }

    #[test]
    fn dashif_response_parses() {
        let d = parse(DASHIF_RESPONSE).unwrap();
        assert_eq!(d.content_id.as_deref(), Some("urn:assetid:1234"));
        let k = &d.keys[0];
        assert_eq!((k.kid, k.scheme.as_deref(), k.encrypted), (KID, Some("cbcs"), false));
        assert_eq!(k.key.as_deref().map(hex::encode).as_deref(), Some("5800f01b6a82aa4ab94d59a5f94e4f5f"));
        assert_eq!(k.explicit_iv.map(hex::encode).as_deref(), Some("112233445566778899aabbccddeeff00"));
        let wv = &d.drm_systems[0];
        assert_eq!(DrmSystem::from_system_id(&wv.system_id), Some(DrmSystem::Widevine));
        let (sys, _, data) = tessera_packager::cenc::parse_pssh(wv.pssh.as_ref().unwrap()).unwrap();
        assert_eq!((sys, data), (tessera_packager::cenc::SYSTEM_WIDEVINE, crate::systems::widevine_pssh_data(&KID)));
        assert!(wv.content_protection_data.as_deref().unwrap().starts_with("<cenc:pssh>"));
        assert!(wv.hls_media.as_deref().unwrap().starts_with("#EXT-X-KEY:METHOD=SAMPLE-AES"));
        let fp = &d.drm_systems[1];
        assert_eq!(fp.uri_ext_x_key.as_deref(), Some("skd://fps.example.com/0dc3ec4f7683548b81e73c64e582e136"));
        assert!(fp.hls_master.as_deref().unwrap().starts_with("#EXT-X-SESSION-KEY"));
    }

    #[test]
    fn encrypted_keys_and_bad_documents() {
        let enc = DASHIF_RESPONSE.replace("<pskc:PlainValue>WADwG2qCqkq5TVml+U5PXw==</pskc:PlainValue>", "<pskc:EncryptedValue><enc:CipherData xmlns:enc=\"http://www.w3.org/2001/04/xmlenc#\"><enc:CipherValue>AAAA</enc:CipherValue></enc:CipherData></pskc:EncryptedValue>");
        let d = parse(&enc).unwrap();
        assert!(d.keys[0].encrypted && d.keys[0].key.is_none());
        assert!(parse("<cpix:CPIX xmlns:cpix=\"urn:dashif:org:cpix\"><cpix:ContentKeyList>").is_err());
        assert!(parse(&DASHIF_RESPONSE.replace("WADwG2qCqkq5TVml+U5PXw==", "AAAA")).is_err(), "short key");
        assert!(parse(&DASHIF_RESPONSE.replacen("0DC3EC4F-7683-548B-81E7-3C64E582E136", "not-a-uuid", 1)).is_err());
    }
}
