//! Device tokens (Phase 5, smart TV and casting): Tessera-minted, short-lived URL tokens for receivers that cannot
//! send headers or cookies (Chromecast, AirPlay, Roku, Tizen, webOS). Scoped to one playback id; `dv1.<device>.<exp>.<mac>`.

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD as B64;
use hmac::{Hmac, Mac};
use sha2::Sha256;

use crate::TokenError;

pub const PREFIX: &str = "dv1.";

/// Device kinds a token may name (analytics and P2P policy); anything else is `other`.
pub const DEVICES: &[&str] = &["cast", "airplay", "roku", "tizen", "webos", "other"];

fn mac(key: &[u8], playback_id: &str, device: &str, exp: i64) -> Vec<u8> {
    let mut m = Hmac::<Sha256>::new_from_slice(key).expect("HMAC takes any key length");
    m.update(format!("device|{playback_id}|{device}|{exp}").as_bytes());
    m.finalize().into_bytes()[..16].to_vec()
}

pub fn is_device_token(token: &str) -> bool {
    token.starts_with(PREFIX)
}

/// A device token for `playback_id`, valid until `exp` (unix seconds).
pub fn mint(key: &[u8], playback_id: &str, device: &str, exp: i64) -> String {
    format!("{PREFIX}{device}.{exp}.{}", B64.encode(mac(key, playback_id, device, exp)))
}

/// Check a device token for `playback_id`; returns (device, expiry).
pub fn check(key: &[u8], playback_id: &str, token: &str, now: i64) -> Result<(String, i64), TokenError> {
    let rest = token.strip_prefix(PREFIX).ok_or(TokenError::Malformed)?;
    let mut parts = rest.split('.');
    let (Some(device), Some(e), Some(m), None) = (parts.next(), parts.next(), parts.next(), parts.next()) else {
        return Err(TokenError::Malformed);
    };
    if !DEVICES.contains(&device) {
        return Err(TokenError::Malformed);
    }
    let exp: i64 = e.parse().map_err(|_| TokenError::Malformed)?;
    let got = B64.decode(m).map_err(|_| TokenError::Malformed)?;
    let want = mac(key, playback_id, device, exp);
    let equal = got.len() == want.len() && got.iter().zip(&want).fold(0u8, |a, (x, y)| a | (x ^ y)) == 0;
    if !equal {
        // Another playback id's token has a valid shape but a different MAC.
        return Err(TokenError::BadSignature);
    }
    if exp <= now {
        return Err(TokenError::Expired);
    }
    Ok((device.to_string(), exp))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn device_tokens() {
        let k = b"edge-key";
        let t = mint(k, "pid1", "roku", 2_000);
        assert!(is_device_token(&t) && t.starts_with("dv1.roku.2000."), "{t}");
        assert_eq!(check(k, "pid1", &t, 1_000), Ok(("roku".into(), 2_000)));
        assert_eq!(check(k, "pid1", &t, 2_000), Err(TokenError::Expired));
        assert_eq!(check(k, "pid2", &t, 1_000), Err(TokenError::BadSignature), "scoped to one playback id");
        assert_eq!(check(b"other", "pid1", &t, 1_000), Err(TokenError::BadSignature));
        let longer = t.replace(".2000.", ".9999.");
        assert_eq!(check(k, "pid1", &longer, 1_000), Err(TokenError::BadSignature), "expiry is MACed");
        let other = t.replace("roku", "cast");
        assert_eq!(check(k, "pid1", &other, 1_000), Err(TokenError::BadSignature), "device is MACed");
        assert_eq!(check(k, "pid1", "dv1.toaster.2000.AAAA", 1_000), Err(TokenError::Malformed));
        assert_eq!(check(k, "pid1", "eyJ.x.y", 1_000), Err(TokenError::Malformed));
        // URL-safe as is: no escaping needed in a query string.
        assert!(t.bytes().all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b)), "{t}");
    }
}
