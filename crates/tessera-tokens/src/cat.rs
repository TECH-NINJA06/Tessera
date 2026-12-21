//! CTA-5007 Common Access Tokens (spec: "For multi-CDN setups, Tessera also issues
//! CTA-5007 Common Access Tokens, which several CDNs validate at the edge
//! natively"; Phase 3 week 31).
//!
//! A CAT is a CWT (RFC 8392): a CBOR claims map in a COSE_Mac0 (RFC 9052) under
//! HMAC 256/256 with a per-CDN key, named by `kid` in the unprotected header, tagged
//! `61(17([...]))` and sent base64url (no padding) in the `CTA-Common-Access-Token`
//! header or the `cat` query parameter.
//!
//! Claims Tessera issues: `iss`, `sub` (playback id), `iat`, `nbf`, `exp`, `catv`
//! (1), `catu` (path prefix of one playback id under the CDN), `catreplay` 0
//! (segments are fetched many times). Validators also enforce `catnip` (client IP
//! prefixes), `catreplay` 1 (with a [`ReplayGuard`]) and offer `catr` renewal
//! ([`renew`]). Claims that restrict a request in ways this validator cannot check
//! (methods, headers, geography, TLS...) fail closed: `token.unsupported_claim`.

use std::net::IpAddr;

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD as B64;
use hmac::{Hmac, Mac};
use sha2::{Digest, Sha256};

use crate::TokenError;
use crate::cbor::Value;

/// The CTA-5007 token header.
pub const HEADER: &str = "CTA-Common-Access-Token";
/// The query parameter Tessera puts tokens in (configure the CDN to read it).
pub const QUERY: &str = "cat";
/// Encoded tokens larger than this are refused unread.
pub const MAX_LEN: usize = 4096;

// CWT (RFC 8392) and CAT (CTA-5007) claim labels.
const ISS: i64 = 1;
const SUB: i64 = 2;
const AUD: i64 = 3;
const EXP: i64 = 4;
const NBF: i64 = 5;
const IAT: i64 = 6;
const CTI: i64 = 7;
const GEOHASH: i64 = 282;
const CATREPLAY: i64 = 308;
const CATV: i64 = 310;
const CATNIP: i64 = 311;
const CATU: i64 = 312;
const CATR: i64 = 323;
/// CAT claims this validator cannot enforce (catpor, catm, catalpn, cath, geo,
/// cattpk, catifdata, catdpop, catif).
const UNSUPPORTED: &[i64] = &[GEOHASH, 309, 313, 314, 315, 316, 317, 318, 319, 320, 321, 322];

const CWT_TAG: u64 = 61;
const COSE_MAC0_TAG: u64 = 17;
const HDR_ALG: i64 = 1;
const HDR_KID: i64 = 4;
/// COSE algorithms: HMAC 256/64 (RFC 8392's example) and HMAC 256/256 (issued).
const ALG_HMAC_256_64: i64 = 4;
const ALG_HMAC_256_256: i64 = 5;

/// `catu` URI components.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UriPart {
    Scheme = 0,
    Host = 1,
    Port = 2,
    Path = 3,
    Query = 4,
    ParentPath = 5,
    Filename = 6,
    Stem = 7,
    Extension = 8,
}

impl UriPart {
    fn from_label(l: i64) -> Option<Self> {
        use UriPart::*;
        [Scheme, Host, Port, Path, Query, ParentPath, Filename, Stem, Extension].into_iter().find(|p| *p as i64 == l)
    }
}

/// `catu` match objects. Regex and SHA-512/256 matches parse as `Unsupported` and
/// never match (fail closed).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Match {
    Exact(String),
    Prefix(String),
    Suffix(String),
    Contains(String),
    Sha256(Vec<u8>),
    Unsupported(i64),
}

impl Match {
    fn to_cbor(&self) -> (i64, Value) {
        match self {
            Match::Exact(s) => (0, Value::Text(s.clone())),
            Match::Prefix(s) => (1, Value::Text(s.clone())),
            Match::Suffix(s) => (2, Value::Text(s.clone())),
            Match::Contains(s) => (3, Value::Text(s.clone())),
            Match::Sha256(h) => (-1, Value::Bytes(h.clone())),
            Match::Unsupported(l) => (*l, Value::Null),
        }
    }

    fn from_cbor(label: i64, v: &Value) -> Option<Self> {
        let text = || v.as_text().map(str::to_string);
        Some(match label {
            0 => Match::Exact(text()?),
            1 => Match::Prefix(text()?),
            2 => Match::Suffix(text()?),
            3 => Match::Contains(text()?),
            -1 => Match::Sha256(v.as_bytes()?.to_vec()),
            l => Match::Unsupported(l),
        })
    }

    fn matches(&self, s: &str) -> bool {
        match self {
            Match::Exact(x) => s == x,
            Match::Prefix(x) => s.starts_with(x.as_str()),
            Match::Suffix(x) => s.ends_with(x.as_str()),
            Match::Contains(x) => s.contains(x.as_str()),
            Match::Sha256(h) => Sha256::digest(s.as_bytes()).as_slice() == h.as_slice(),
            Match::Unsupported(_) => false,
        }
    }
}

/// `catreplay`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Replay {
    Permitted = 0,
    Prohibited = 1,
    Detect = 2,
}

/// `catr` renewal types.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RenewalKind {
    Automatic = 0,
    Cookie = 1,
    Header = 2,
    Redirect = 3,
}

/// `catr`: how and when a validator hands out a renewed token.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Renewal {
    pub kind: RenewalKind,
    /// The renewed token expires this many seconds after the renewal.
    pub expadd: i64,
    /// Renew once the token is within this many seconds of expiry.
    pub deadline: Option<i64>,
    /// Header (type header) the renewed token is returned in; default [`HEADER`].
    pub header_name: Option<String>,
}

/// One `catnip` entry: an address prefix.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IpPrefix {
    pub addr: IpAddr,
    pub len: u8,
}

impl IpPrefix {
    fn octets(&self) -> Vec<u8> {
        match self.addr {
            IpAddr::V4(a) => a.octets().to_vec(),
            IpAddr::V6(a) => a.octets().to_vec(),
        }
    }

    pub fn contains(&self, ip: IpAddr) -> bool {
        let other = IpPrefix { addr: ip, len: 0 };
        if self.addr.is_ipv4() != ip.is_ipv4() {
            return false;
        }
        let (a, b) = (self.octets(), other.octets());
        let full = self.len as usize / 8;
        let rest = self.len % 8;
        a[..full] == b[..full] && (rest == 0 || (a[full] ^ b[full]) >> (8 - rest) == 0)
    }

    /// RFC 9164: tag 52 (IPv4) or 54 (IPv6) over `[prefix length, address bytes
    /// without trailing zeros]`.
    fn to_cbor(self) -> Value {
        let mut bytes = self.octets();
        bytes.truncate((self.len as usize).div_ceil(8));
        while bytes.last() == Some(&0) {
            bytes.pop();
        }
        let tag = if self.addr.is_ipv4() { 52 } else { 54 };
        Value::Tag(tag, Box::new(Value::Array(vec![Value::Int(self.len as i64), Value::Bytes(bytes)])))
    }

    fn from_cbor(v: &Value) -> Option<Self> {
        let Value::Tag(tag @ (52 | 54), inner) = v else { return None };
        let size = if *tag == 52 { 4 } else { 16 };
        let (len, bytes) = match inner.as_ref() {
            Value::Bytes(b) => (size as i64 * 8, b.as_slice()),
            Value::Array(a) if a.len() == 2 => (a[0].as_int()?, a[1].as_bytes()?),
            _ => return None,
        };
        if !(0..=size as i64 * 8).contains(&len) || bytes.len() > size {
            return None;
        }
        let mut full = bytes.to_vec();
        full.resize(size, 0);
        let addr = if size == 4 {
            IpAddr::from(<[u8; 4]>::try_from(full).ok()?)
        } else {
            IpAddr::from(<[u8; 16]>::try_from(full).ok()?)
        };
        Some(IpPrefix { addr, len: len as u8 })
    }
}

/// The claims of a CAT. `exp` is required by validators.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Claims {
    pub iss: Option<String>,
    pub sub: Option<String>,
    pub aud: Option<String>,
    pub exp: Option<i64>,
    pub nbf: Option<i64>,
    pub iat: Option<i64>,
    pub cti: Option<Vec<u8>>,
    /// `catv`: the CAT version (1).
    pub version: Option<i64>,
    /// `catu`: every listed component must match.
    pub uri: Vec<(UriPart, Match)>,
    pub replay: Option<Replay>,
    /// `catnip`: the client address must be in one of these.
    pub nip: Vec<IpPrefix>,
    pub renewal: Option<Renewal>,
}

impl Claims {
    /// What Tessera issues for one CDN: `sub` the playback id, `catu` a path prefix.
    pub fn delivery(sub: &str, path_prefix: &str, now: i64, exp: i64) -> Self {
        Claims {
            iss: Some("tessera".into()),
            sub: Some(sub.into()),
            iat: Some(now),
            // A little clock skew between Tessera and CDN nodes.
            nbf: Some(now - 60),
            exp: Some(exp),
            version: Some(1),
            uri: vec![(UriPart::Path, Match::Prefix(path_prefix.into()))],
            replay: Some(Replay::Permitted),
            ..Default::default()
        }
    }

    fn to_cbor(&self) -> Value {
        let mut m = vec![];
        let mut put = |k: i64, v: Value| m.push((Value::Int(k), v));
        for (k, v) in [(ISS, &self.iss), (SUB, &self.sub), (AUD, &self.aud)] {
            if let Some(s) = v {
                put(k, Value::Text(s.clone()));
            }
        }
        for (k, v) in [(EXP, self.exp), (NBF, self.nbf), (IAT, self.iat)] {
            if let Some(t) = v {
                put(k, Value::Int(t));
            }
        }
        if let Some(c) = &self.cti {
            put(CTI, Value::Bytes(c.clone()));
        }
        if let Some(r) = self.replay {
            put(CATREPLAY, Value::Int(r as i64));
        }
        if let Some(v) = self.version {
            put(CATV, Value::Int(v));
        }
        if !self.nip.is_empty() {
            put(CATNIP, Value::Array(self.nip.iter().map(|p| p.to_cbor()).collect()));
        }
        if !self.uri.is_empty() {
            let parts = self
                .uri
                .iter()
                .map(|(part, m)| {
                    let (label, v) = m.to_cbor();
                    (Value::Int(*part as i64), Value::Map(vec![(Value::Int(label), v)]))
                })
                .collect();
            put(CATU, Value::Map(parts));
        }
        if let Some(r) = &self.renewal {
            let mut rm = vec![(Value::Int(0), Value::Int(r.kind as i64)), (Value::Int(1), Value::Int(r.expadd))];
            if let Some(d) = r.deadline {
                rm.push((Value::Int(2), Value::Int(d)));
            }
            if let Some(h) = &r.header_name {
                rm.push((Value::Int(4), Value::Text(h.clone())));
            }
            put(CATR, Value::Map(rm));
        }
        Value::Map(m)
    }

    fn from_cbor(v: &Value) -> Result<Self, TokenError> {
        let bad = TokenError::Malformed;
        let Value::Map(entries) = v else { return Err(bad) };
        let mut c = Claims::default();
        for (k, val) in entries {
            let Value::Int(label) = k else { continue };
            let text = || val.as_text().map(str::to_string).ok_or(TokenError::Malformed);
            let int = || val.as_int().ok_or(TokenError::Malformed);
            match *label {
                ISS => c.iss = Some(text()?),
                SUB => c.sub = Some(text()?),
                AUD => c.aud = Some(text()?),
                EXP => c.exp = Some(int()?),
                NBF => c.nbf = Some(int()?),
                IAT => c.iat = Some(int()?),
                CTI => c.cti = Some(val.as_bytes().ok_or(bad.clone())?.to_vec()),
                CATV => c.version = Some(int()?),
                CATREPLAY => {
                    c.replay = Some(match int()? {
                        0 => Replay::Permitted,
                        1 => Replay::Prohibited,
                        2 => Replay::Detect,
                        _ => return Err(TokenError::UnsupportedClaim),
                    })
                }
                CATNIP => {
                    let items = match val {
                        Value::Array(a) => a.iter().collect::<Vec<_>>(),
                        one => vec![one],
                    };
                    for i in items {
                        // Integers are autonomous system numbers: not checkable here.
                        c.nip.push(IpPrefix::from_cbor(i).ok_or(TokenError::UnsupportedClaim)?);
                    }
                }
                CATU => {
                    let Value::Map(parts) = val else { return Err(bad) };
                    for (pk, pv) in parts {
                        let part = pk.as_int().and_then(UriPart::from_label).ok_or(TokenError::UnsupportedClaim)?;
                        let Value::Map(ms) = pv else { return Err(bad) };
                        for (mk, mv) in ms {
                            let m = mk.as_int().and_then(|l| Match::from_cbor(l, mv)).ok_or(bad.clone())?;
                            c.uri.push((part, m));
                        }
                    }
                }
                CATR => {
                    let kind = match val.get(0).and_then(Value::as_int) {
                        Some(0) => RenewalKind::Automatic,
                        Some(1) => RenewalKind::Cookie,
                        Some(2) => RenewalKind::Header,
                        Some(3) => RenewalKind::Redirect,
                        _ => return Err(bad),
                    };
                    c.renewal = Some(Renewal {
                        kind,
                        expadd: val.get(1).and_then(Value::as_int).ok_or(bad.clone())?,
                        deadline: val.get(2).and_then(Value::as_int),
                        header_name: val.get(4).and_then(Value::as_text).map(str::to_string),
                    });
                }
                l if UNSUPPORTED.contains(&l) => return Err(TokenError::UnsupportedClaim),
                _ => {}
            }
        }
        Ok(c)
    }
}

type HmacSha256 = Hmac<Sha256>;

fn mac0(key: &[u8], protected: &[u8], payload: &[u8]) -> Vec<u8> {
    let structure = Value::Array(vec![
        Value::Text("MAC0".into()),
        Value::Bytes(protected.to_vec()),
        Value::Bytes(vec![]),
        Value::Bytes(payload.to_vec()),
    ]);
    let mut m = HmacSha256::new_from_slice(key).expect("HMAC takes any key length");
    m.update(&structure.encode());
    m.finalize().into_bytes().to_vec()
}

/// Sign `claims` with the CDN key `kid`.
pub fn issue(claims: &Claims, kid: &str, key: &[u8]) -> String {
    let protected = Value::Map(vec![(Value::Int(HDR_ALG), Value::Int(ALG_HMAC_256_256))]).encode();
    let payload = claims.to_cbor().encode();
    let tag = mac0(key, &protected, &payload);
    let mac0 = Value::Array(vec![
        Value::Bytes(protected),
        Value::Map(vec![(Value::Int(HDR_KID), Value::Bytes(kid.as_bytes().to_vec()))]),
        Value::Bytes(payload),
        Value::Bytes(tag),
    ]);
    B64.encode(Value::Tag(CWT_TAG, Box::new(Value::Tag(COSE_MAC0_TAG, Box::new(mac0)))).encode())
}

/// A parsed, unverified COSE_Mac0.
struct Parsed {
    alg: i64,
    kid: Option<String>,
    protected: Vec<u8>,
    payload: Vec<u8>,
    tag: Vec<u8>,
}

fn parse_bytes(raw: &[u8]) -> Result<Parsed, TokenError> {
    let v = Value::decode(raw).ok_or(TokenError::Malformed)?;
    let Value::Array(a) = v.untagged() else { return Err(TokenError::Malformed) };
    let [Value::Bytes(protected), unprotected, Value::Bytes(payload), Value::Bytes(tag)] = a.as_slice() else {
        return Err(TokenError::Malformed);
    };
    let ph = if protected.is_empty() { Value::Map(vec![]) } else { Value::decode(protected).ok_or(TokenError::Malformed)? };
    let alg = ph.get(HDR_ALG).and_then(Value::as_int).ok_or(TokenError::Malformed)?;
    let kid = ph
        .get(HDR_KID)
        .or_else(|| unprotected.get(HDR_KID))
        .and_then(Value::as_bytes)
        .map(|b| String::from_utf8_lossy(b).into_owned());
    Ok(Parsed { alg, kid, protected: protected.clone(), payload: payload.clone(), tag: tag.clone() })
}

fn parse(token: &str) -> Result<Parsed, TokenError> {
    if token.len() > MAX_LEN {
        return Err(TokenError::Malformed);
    }
    parse_bytes(&B64.decode(token.trim_end_matches('=')).map_err(|_| TokenError::Malformed)?)
}

/// The `kid` of a token, to look its key up before [`validate`].
pub fn key_id(token: &str) -> Result<String, TokenError> {
    parse(token)?.kid.ok_or(TokenError::Malformed)
}

fn verify_parsed(p: &Parsed, key: &[u8], strict: bool) -> Result<Claims, TokenError> {
    let want = mac0(key, &p.protected, &p.payload);
    let want = match p.alg {
        ALG_HMAC_256_256 => &want[..],
        ALG_HMAC_256_64 if !strict => &want[..8],
        _ => return Err(TokenError::Malformed),
    };
    let equal = want.len() == p.tag.len() && want.iter().zip(&p.tag).fold(0u8, |a, (x, y)| a | (x ^ y)) == 0;
    if !equal {
        return Err(TokenError::BadSignature);
    }
    Claims::from_cbor(&Value::decode(&p.payload).ok_or(TokenError::Malformed)?)
}

/// The request a token is checked against.
#[derive(Debug, Clone, Copy)]
pub struct Request<'a> {
    pub scheme: &'a str,
    pub host: &'a str,
    pub port: Option<u16>,
    pub path: &'a str,
    pub query: &'a str,
    pub client_ip: Option<IpAddr>,
}

impl<'a> Request<'a> {
    /// A request known by its path only (origins behind the CDN).
    pub fn path(path: &'a str) -> Self {
        Request { scheme: "https", host: "", port: None, path, query: "", client_ip: None }
    }

    fn part(&self, p: UriPart) -> String {
        let file = self.path.rsplit('/').next().unwrap_or("");
        match p {
            UriPart::Scheme => self.scheme.into(),
            UriPart::Host => self.host.into(),
            UriPart::Port => self.port.unwrap_or(if self.scheme == "http" { 80 } else { 443 }).to_string(),
            UriPart::Path => self.path.into(),
            UriPart::Query => self.query.into(),
            UriPart::ParentPath => self.path.rsplit_once('/').map(|(d, _)| format!("{d}/")).unwrap_or_default(),
            UriPart::Filename => file.into(),
            UriPart::Stem => file.rsplit_once('.').map(|(s, _)| s).unwrap_or(file).into(),
            UriPart::Extension => file.rsplit_once('.').map(|(_, e)| format!(".{e}")).unwrap_or_default(),
        }
    }
}

/// Tokens of `catreplay` 1 seen so far (until they expire).
#[derive(Default)]
pub struct ReplayGuard(std::sync::Mutex<std::collections::HashMap<Vec<u8>, i64>>);

impl ReplayGuard {
    /// `true` the first time `cti` is presented.
    pub fn first_use(&self, cti: &[u8], exp: i64, now: i64) -> bool {
        let mut m = self.0.lock().unwrap();
        if m.len() > 100_000 {
            m.retain(|_, e| *e > now);
        }
        m.insert(cti.to_vec(), exp).is_none()
    }
}

/// Validate a token signed with `key` (HMAC 256/256 only) for `req` at `now`.
pub fn validate(token: &str, key: &[u8], req: &Request<'_>, now: i64, replay: Option<&ReplayGuard>) -> Result<Claims, TokenError> {
    let c = verify_parsed(&parse(token)?, key, true)?;
    if c.version.is_some_and(|v| v != 1) {
        return Err(TokenError::UnsupportedClaim);
    }
    let exp = c.exp.ok_or(TokenError::Malformed)?;
    if exp <= now {
        return Err(TokenError::Expired);
    }
    if c.nbf.is_some_and(|n| n > now) {
        return Err(TokenError::NotYetValid);
    }
    if !c.uri.iter().all(|(part, m)| m.matches(&req.part(*part))) {
        return Err(TokenError::WrongSubject);
    }
    if !c.nip.is_empty() && !req.client_ip.is_some_and(|ip| c.nip.iter().any(|p| p.contains(ip))) {
        return Err(TokenError::WrongSubject);
    }
    if c.replay == Some(Replay::Prohibited) {
        let (Some(guard), Some(cti)) = (replay, c.cti.as_deref()) else { return Err(TokenError::UnsupportedClaim) };
        if !guard.first_use(cti, exp, now) {
            return Err(TokenError::Replayed);
        }
    }
    Ok(c)
}

/// `catr`: a renewed token when the validated `claims` ask for one and it is due
/// (within `deadline` seconds of expiry): same claims, new `iat`/`nbf`, `exp` =
/// now + `expadd`. Returns (header name, token) for header renewal; cookie and
/// redirect renewal are the CDN's to implement.
pub fn renew(claims: &Claims, kid: &str, key: &[u8], now: i64) -> Option<(String, String)> {
    let r = claims.renewal.as_ref()?;
    if !matches!(r.kind, RenewalKind::Header | RenewalKind::Automatic) || r.expadd <= 0 {
        return None;
    }
    if r.deadline.is_some_and(|d| claims.exp.unwrap_or(0) - now > d) {
        return None;
    }
    let mut next = claims.clone();
    next.iat = Some(now);
    next.nbf = Some(now - 60);
    next.exp = Some(now + r.expadd);
    Some((r.header_name.clone().unwrap_or_else(|| HEADER.into()), issue(&next, kid, key)))
}

/// Every token a request carries: the header first, then each `cat` query
/// parameter (a DASH template carries one per CDN; each CDN picks its own by
/// `kid`). Tokens are base64url, so the raw query needs no decoding.
pub fn from_request<'a>(query: Option<&'a str>, header: Option<&'a str>) -> Vec<&'a str> {
    let q = query.unwrap_or("").split('&').filter_map(|kv| kv.strip_prefix("cat=")).filter(|t| !t.is_empty());
    header.into_iter().map(str::trim).chain(q).collect()
}

/// The first token whose `kid` `lookup` knows, with its key.
pub fn pick<'a, K>(tokens: &[&'a str], mut lookup: impl FnMut(&str) -> Option<K>) -> Option<(&'a str, String, K)> {
    tokens.iter().find_map(|t| {
        let kid = key_id(t).ok()?;
        lookup(&kid).map(|k| (*t, kid, k))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cbor::tests::hex_bytes;

    /// RFC 8392 Appendix A.4: the example MACed CWT (HMAC 256/64, key A.2.2).
    #[test]
    fn rfc8392_maced_cwt_vector() {
        let key = hex_bytes("403697de87af64611c1d32a05dab0fe1fcb715a86ab435f1ec99192d79569388");
        let token = hex_bytes(concat!(
            "d83dd18443a10104a1044c53796d6d65747269633235365850a70175636f61703a2f2f61732e6578616d706c652e636f6d",
            "02656572696b77037818636f61703a2f2f6c696768742e6578616d706c652e636f6d041a5612aeb0051a5610d9f0061a56",
            "10d9f007420b7148093101ef6d789200"
        ));
        let p = parse_bytes(&token).unwrap();
        assert_eq!((p.alg, p.kid.as_deref()), (ALG_HMAC_256_64, Some("Symmetric256")));
        let c = verify_parsed(&p, &key, false).unwrap();
        assert_eq!(c.iss.as_deref(), Some("coap://as.example.com"));
        assert_eq!(c.sub.as_deref(), Some("erikw"));
        assert_eq!(c.aud.as_deref(), Some("coap://light.example.com"));
        assert_eq!((c.exp, c.nbf, c.iat), (Some(1444064944), Some(1443944944), Some(1443944944)));
        assert_eq!(c.cti, Some(vec![0x0b, 0x71]));
        // Re-encoding the claims gives the same payload bytes.
        assert_eq!(c.to_cbor().encode(), p.payload);
        // Truncated MACs are not accepted by `validate` (issued tokens are 256/256).
        assert_eq!(verify_parsed(&p, &key, true).unwrap_err(), TokenError::Malformed);
        let mut bad = key.clone();
        bad[0] ^= 1;
        assert_eq!(verify_parsed(&p, &bad, false).unwrap_err(), TokenError::BadSignature);
    }

    /// Interop: an HMAC 256/256 CAT made by another implementation (the Akamai token
    /// in the README of Eyevinn's `node-cat`, with its published test key).
    #[test]
    fn third_party_hs256_token() {
        let key = hex_bytes("403697de87af64611c1d32a05dab0fe1fcb715a86ab435f1ec99192d79569388");
        let t = "2D3RhEOhAQWhBFBha2FtYWlfa2V5X2hzMjU2U6MEGmfXP_YGGmfXQAsFGmfXQAtYINTT_KlOyhaV6NaSxFXkqJWfBagSkPkem10dysoA-C0w";
        assert_eq!(key_id(t).unwrap(), "akamai_key_hs256");
        let c = verify_parsed(&parse(t).unwrap(), &key, true).unwrap();
        assert_eq!((c.exp, c.nbf, c.iat), (Some(0x67d7_3ff6), Some(0x67d7_400b), Some(0x67d7_400b)));
        assert_eq!(validate(t, &key, &Request::path("/x"), 1_900_000_000, None), Err(TokenError::Expired));
    }

    const KEY: &[u8] = b"0123456789abcdef0123456789abcdef";

    #[test]
    fn delivery_tokens_round_trip_and_fail_closed() {
        let now = 1_900_000_000;
        let t = issue(&Claims::delivery("pid1", "/pid1/", now, now + 600), "ck_a.1", KEY);
        assert!(t.len() < 300, "{} bytes", t.len());
        assert_eq!(key_id(&t).unwrap(), "ck_a.1");
        let seg = Request::path("/pid1/cmaf/720p/seg_00001.m4s");
        let c = validate(&t, KEY, &seg, now, None).unwrap();
        assert_eq!((c.sub.as_deref(), c.version, c.replay), (Some("pid1"), Some(1), Some(Replay::Permitted)));
        // Wrong path, expired, not yet valid, wrong key, tampered.
        assert_eq!(validate(&t, KEY, &Request::path("/pid2/cmaf/720p/seg_00001.m4s"), now, None), Err(TokenError::WrongSubject));
        assert_eq!(validate(&t, KEY, &seg, now + 600, None), Err(TokenError::Expired));
        assert_eq!(validate(&t, KEY, &seg, now - 120, None), Err(TokenError::NotYetValid));
        assert_eq!(validate(&t, b"another key", &seg, now, None), Err(TokenError::BadSignature));
        let mut raw = B64.decode(&t).unwrap();
        let i = raw.windows(4).position(|w| w == b"pid1").unwrap();
        raw[i + 3] = b'2';
        assert_eq!(validate(&B64.encode(&raw), KEY, &seg, now, None), Err(TokenError::BadSignature));
        assert_eq!(validate("not a token", KEY, &seg, now, None), Err(TokenError::Malformed));
        assert_eq!(validate(&"A".repeat(5000), KEY, &seg, now, None), Err(TokenError::Malformed));
        // A restriction this validator cannot check (catm: methods) fails closed.
        let mut m = match Value::decode(&Claims::delivery("p", "/p/", now, now + 60).to_cbor().encode()).unwrap() {
            Value::Map(m) => m,
            _ => unreachable!(),
        };
        m.push((Value::Int(313), Value::Text("GET".into())));
        let protected = Value::Map(vec![(Value::Int(1), Value::Int(5))]).encode();
        let payload = Value::Map(m).encode();
        let tag = mac0(KEY, &protected, &payload);
        let raw = Value::Array(vec![Value::Bytes(protected), Value::Map(vec![]), Value::Bytes(payload), Value::Bytes(tag)]).encode();
        assert_eq!(validate(&B64.encode(raw), KEY, &Request::path("/p/x"), now, None), Err(TokenError::UnsupportedClaim));
    }

    #[test]
    fn uri_nip_replay_and_renewal() {
        let now = 1_900_000_000;
        let mut c = Claims::delivery("p", "/p/", now, now + 100);
        c.uri.push((UriPart::Host, Match::Suffix(".cdn-a.example".into())));
        c.uri.push((UriPart::Extension, Match::Exact(".m4s".into())));
        c.nip = vec![IpPrefix { addr: "203.0.113.0".parse().unwrap(), len: 24 }, IpPrefix { addr: "2001:db8::".parse().unwrap(), len: 32 }];
        c.replay = Some(Replay::Prohibited);
        c.cti = Some(vec![7; 8]);
        c.renewal = Some(Renewal { kind: RenewalKind::Header, expadd: 300, deadline: Some(30), header_name: None });
        let t = issue(&c, "k", KEY);
        let req = |host, path, ip: &str| Request { scheme: "https", host, port: None, path, query: "", client_ip: ip.parse().ok() };
        let guard = ReplayGuard::default();
        assert_eq!(validate(&t, KEY, &req("e1.cdn-a.example", "/p/seg.m4s", "203.0.113.9"), now, None), Err(TokenError::UnsupportedClaim), "replay rules need a guard");
        let ok = validate(&t, KEY, &req("e1.cdn-a.example", "/p/seg.m4s", "203.0.113.9"), now, Some(&guard)).unwrap();
        assert_eq!(ok, c);
        assert_eq!(validate(&t, KEY, &req("e1.cdn-a.example", "/p/seg.m4s", "203.0.113.9"), now, Some(&guard)), Err(TokenError::Replayed));
        let fresh = ReplayGuard::default();
        for (host, path, ip) in [
            ("e1.cdn-b.example", "/p/seg.m4s", "203.0.113.9"),
            ("e1.cdn-a.example", "/p/seg.mp4", "203.0.113.9"),
            ("e1.cdn-a.example", "/p/seg.m4s", "198.51.100.1"),
            ("e1.cdn-a.example", "/p/seg.m4s", ""),
        ] {
            assert_eq!(validate(&t, KEY, &req(host, path, ip), now, Some(&fresh)), Err(TokenError::WrongSubject), "{host}{path} {ip}");
        }
        assert!(validate(&t, KEY, &req("x.cdn-a.example", "/p/s.m4s", "2001:db8:1::5"), now, Some(&fresh)).is_ok());
        // Renewal: not before the deadline; then a token valid for expadd seconds.
        assert_eq!(renew(&ok, "k", KEY, now), None);
        let (h, renewed) = renew(&ok, "k", KEY, now + 80).unwrap();
        assert_eq!(h, HEADER);
        let r = verify_parsed(&parse(&renewed).unwrap(), KEY, true).unwrap();
        assert_eq!((r.exp, r.iat, r.sub.as_deref()), (Some(now + 380), Some(now + 80), Some("p")));
    }

    #[test]
    fn tokens_from_requests() {
        let a = issue(&Claims::delivery("p", "/p/", 0, 10), "ka", KEY);
        let b = issue(&Claims::delivery("p", "/p/", 0, 10), "kb", KEY);
        let q = format!("t=x&cat={a}&cat={b}");
        let all = from_request(Some(&q), None);
        assert_eq!(all, [a.as_str(), b.as_str()]);
        let (tok, kid, key) = pick(&all, |kid| (kid == "kb").then_some(7)).unwrap();
        assert_eq!((tok, kid.as_str(), key), (b.as_str(), "kb", 7));
        assert_eq!(from_request(None, Some(" hdr ")), ["hdr"]);
    }
}
