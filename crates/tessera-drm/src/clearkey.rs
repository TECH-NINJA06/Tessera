//! W3C EME ClearKey licenses (Encrypted Media Extensions, "Clear Key"): a JSON request of key ids and a JSON Web Key
//! set in reply. Free and built into Chrome, Edge and Firefox; for testing, since the key reaches page script.

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD as B64URL;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct LicenseRequest {
    /// base64url key ids.
    pub kids: Vec<String>,
    #[serde(default = "temporary", rename = "type")]
    pub kind: String,
}

fn temporary() -> String {
    "temporary".into()
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Jwk {
    pub kty: String,
    pub kid: String,
    pub k: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct License {
    pub keys: Vec<Jwk>,
    #[serde(rename = "type")]
    pub kind: String,
}

/// Parse a license request; its key ids as bytes.
pub fn parse_request(body: &[u8]) -> Result<Vec<[u8; 16]>, String> {
    let r: LicenseRequest = serde_json::from_slice(body).map_err(|e| format!("not a ClearKey license request: {e}"))?;
    if r.kind != "temporary" {
        return Err(format!("session type {:?} is not offered (temporary only)", r.kind));
    }
    if r.kids.is_empty() || r.kids.len() > 16 {
        return Err("name 1-16 key ids".into());
    }
    r.kids
        .iter()
        .map(|k| B64URL.decode(k.trim_end_matches('=')).ok().and_then(|b| <[u8; 16]>::try_from(b).ok()).ok_or_else(|| format!("key id {k:?} is not 16 bytes of base64url")))
        .collect()
}

/// The license for one key.
pub fn license(kid: &[u8; 16], key: &[u8; 16]) -> License {
    License { keys: vec![Jwk { kty: "oct".into(), kid: B64URL.encode(kid), k: B64URL.encode(key) }], kind: "temporary".into() }
}

/// A license request for `kids` (players build these; tests too).
pub fn request(kids: &[[u8; 16]]) -> Vec<u8> {
    serde_json::to_vec(&LicenseRequest { kids: kids.iter().map(|k| B64URL.encode(k)).collect(), kind: temporary() }).expect("serializes")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn request_and_license_round_trip() {
        let kid = [0x0d; 16];
        let body = request(&[kid]);
        assert_eq!(String::from_utf8_lossy(&body), r#"{"kids":["DQ0NDQ0NDQ0NDQ0NDQ0NDQ"],"type":"temporary"}"#);
        assert_eq!(parse_request(&body).unwrap(), vec![kid]);
        // Padded base64url, as some CDMs send.
        assert_eq!(parse_request(br#"{"kids":["DQ0NDQ0NDQ0NDQ0NDQ0NDQ=="]}"#).unwrap(), vec![kid]);
        assert!(parse_request(br#"{"kids":["DQ0N"],"type":"temporary"}"#).is_err());
        assert!(parse_request(br#"{"kids":["DQ0NDQ0NDQ0NDQ0NDQ0NDQ"],"type":"persistent-license"}"#).is_err());
        let l = license(&kid, &[1; 16]);
        assert_eq!(serde_json::to_value(&l).unwrap(), serde_json::json!({"keys": [{"kty": "oct", "kid": "DQ0NDQ0NDQ0NDQ0NDQ0NDQ", "k": "AQEBAQEBAQEBAQEBAQEBAQ"}], "type": "temporary"}));
    }
}
