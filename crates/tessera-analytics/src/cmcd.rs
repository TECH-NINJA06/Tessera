//! Common Media Client Data (CTA-5004): the `CMCD=` query argument or the
//! `CMCD-Object`, `CMCD-Request`, `CMCD-Session` and `CMCD-Status` headers that
//! players (hls.js, Shaka, dash.js, AVPlayer, ExoPlayer) attach to media requests.
//!
//! Syntax: comma-separated `key=value` pairs; a key alone means `true`; strings are
//! double-quoted with `\"` and `\\` escapes; tokens (`ot=v`) are bare.

#[derive(Debug, Clone, Default, PartialEq)]
pub struct Cmcd {
    /// `br`: encoded bitrate of the object, kbps.
    pub br: Option<u32>,
    /// `bl`: buffer length, ms.
    pub bl: Option<u32>,
    /// `bs`: the buffer ran empty since the last request.
    pub bs: bool,
    /// `cid`: content id.
    pub cid: Option<String>,
    /// `d`: object duration, ms.
    pub d: Option<u32>,
    /// `dl`: deadline, ms.
    pub dl: Option<u32>,
    /// `mtp`: measured throughput, kbps.
    pub mtp: Option<u32>,
    /// `nor`: next object request (relative URL).
    pub nor: Option<String>,
    /// `ot`: object type (m manifest, a audio, v video, av muxed, i init, c caption,
    /// tt timed text, k key, o other).
    pub ot: Option<String>,
    /// `pr`: playback rate.
    pub pr: Option<f32>,
    /// `rtp`: requested maximum throughput, kbps.
    pub rtp: Option<u32>,
    /// `sf`: streaming format (d DASH, h HLS, s Smooth, o other).
    pub sf: Option<String>,
    /// `sid`: session id.
    pub sid: Option<String>,
    /// `st`: stream type (v VOD, l live).
    pub st: Option<String>,
    /// `su`: startup (the object is needed urgently to start or resume).
    pub su: bool,
    /// `tb`: top bitrate the client can play, kbps.
    pub tb: Option<u32>,
    /// `v`: CMCD version (absent means 1).
    pub v: Option<u8>,
}

const MAX_STR: usize = 128;

impl Cmcd {
    /// Parse one or more CMCD payloads (the query argument, or every CMCD header
    /// joined). Unknown keys and malformed pairs are skipped.
    pub fn parse(s: &str) -> Cmcd {
        let mut c = Cmcd::default();
        for (k, v) in pairs(s) {
            let int = || match &v {
                Value::Num(n) if *n >= 0.0 && *n <= u32::MAX as f64 => Some(n.round() as u32),
                _ => None,
            };
            let text = || match &v {
                Value::Str(s) | Value::Token(s) => Some(s.chars().take(MAX_STR).collect::<String>()),
                _ => None,
            };
            match k.as_str() {
                "br" => c.br = int(),
                "bl" => c.bl = int(),
                "bs" => c.bs = matches!(v, Value::Bool(true)),
                "cid" => c.cid = text(),
                "d" => c.d = int(),
                "dl" => c.dl = int(),
                "mtp" => c.mtp = int(),
                "nor" => c.nor = text(),
                "ot" => c.ot = text(),
                "pr" => c.pr = if let Value::Num(n) = v { Some(n as f32) } else { None },
                "rtp" => c.rtp = int(),
                "sf" => c.sf = text(),
                "sid" => c.sid = text(),
                "st" => c.st = text(),
                "su" => c.su = matches!(v, Value::Bool(true)),
                "tb" => c.tb = int(),
                "v" => c.v = int().and_then(|n| u8::try_from(n).ok()),
                _ => {}
            }
        }
        c
    }

    /// From a request: the `CMCD` query value, else the four CMCD headers.
    /// `None` when the request carries no CMCD at all.
    pub fn from_request<'a>(query: Option<&str>, header: impl Fn(&str) -> Option<&'a str>) -> Option<Cmcd> {
        if let Some(q) = query.filter(|q| !q.is_empty()) {
            return Some(Cmcd::parse(q));
        }
        let joined: Vec<&str> = ["cmcd-object", "cmcd-request", "cmcd-session", "cmcd-status"]
            .iter()
            .filter_map(|h| header(h))
            .filter(|v| !v.is_empty())
            .collect();
        (!joined.is_empty()).then(|| Cmcd::parse(&joined.join(",")))
    }
}

#[derive(Debug, Clone, PartialEq)]
enum Value {
    Bool(bool),
    Num(f64),
    Str(String),
    Token(String),
}

fn pairs(s: &str) -> Vec<(String, Value)> {
    let b: Vec<char> = s.chars().collect();
    let mut out = Vec::new();
    let mut i = 0;
    while i < b.len() && out.len() < 64 {
        while i < b.len() && (b[i] == ',' || b[i] == ' ') {
            i += 1;
        }
        let start = i;
        while i < b.len() && b[i] != '=' && b[i] != ',' {
            i += 1;
        }
        let key: String = b[start..i].iter().collect::<String>().trim().to_string();
        let value = if i < b.len() && b[i] == '=' {
            i += 1;
            if i < b.len() && b[i] == '"' {
                i += 1;
                let mut s = String::new();
                while i < b.len() && b[i] != '"' {
                    if b[i] == '\\' && i + 1 < b.len() {
                        i += 1;
                    }
                    s.push(b[i]);
                    i += 1;
                }
                i += 1; // closing quote
                while i < b.len() && b[i] != ',' {
                    i += 1;
                }
                Value::Str(s)
            } else {
                let vs = i;
                while i < b.len() && b[i] != ',' {
                    i += 1;
                }
                let raw: String = b[vs..i].iter().collect::<String>().trim().to_string();
                match raw.as_str() {
                    "true" => Value::Bool(true),
                    "false" => Value::Bool(false),
                    _ => raw.parse::<f64>().ok().filter(|n| n.is_finite()).map(Value::Num).unwrap_or(Value::Token(raw)),
                }
            }
        } else {
            Value::Bool(true)
        };
        if !key.is_empty() && key.len() <= 16 {
            out.push((key, value));
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_cta_5004_examples() {
        let c = Cmcd::parse(r#"br=3200,bs,cid="faec5fc2-ac30-11ea-bb37-0242ac130002",d=4004,mtp=25400,ot=v,rtp=15000,sid="6e2fb550-c457-11e9-bb97-0800200c9a66",tb=6000"#);
        assert_eq!(c.br, Some(3200));
        assert!(c.bs);
        assert_eq!(c.cid.as_deref(), Some("faec5fc2-ac30-11ea-bb37-0242ac130002"));
        assert_eq!(c.d, Some(4004));
        assert_eq!(c.mtp, Some(25400));
        assert_eq!(c.ot.as_deref(), Some("v"));
        assert_eq!(c.rtp, Some(15000));
        assert_eq!(c.sid.as_deref(), Some("6e2fb550-c457-11e9-bb97-0800200c9a66"));
        assert_eq!(c.tb, Some(6000));
        assert!(!c.su);
        let c = Cmcd::parse(r#"bl=21300,dl=18500,nor="..%2F300kbps%2Fsegment36.m4v",pr=1.08,sf=d,st=v,su,v=1"#);
        assert_eq!((c.bl, c.dl, c.sf.as_deref(), c.st.as_deref(), c.su, c.v), (Some(21300), Some(18500), Some("d"), Some("v"), true, Some(1)));
        assert_eq!(c.pr, Some(1.08));
        assert_eq!(c.nor.as_deref(), Some("..%2F300kbps%2Fsegment36.m4v"));
    }

    #[test]
    fn tolerates_junk_and_escapes() {
        let c = Cmcd::parse(r#",,sid="a\"b\\c,d",br=-5,tb=abc,zz=1,=3,ot=v,"#);
        assert_eq!(c.sid.as_deref(), Some(r#"a"b\c,d"#));
        assert_eq!(c.br, None, "negative bitrate ignored");
        assert_eq!(c.tb, None);
        assert_eq!(c.ot.as_deref(), Some("v"));
        assert_eq!(Cmcd::parse(""), Cmcd::default());
        let long = format!("sid=\"{}\"", "x".repeat(1000));
        assert_eq!(Cmcd::parse(&long).sid.unwrap().len(), MAX_STR);
    }

    #[test]
    fn from_headers_or_query() {
        let h = |name: &str| match name {
            "cmcd-object" => Some("br=800,d=4000,ot=v"),
            "cmcd-session" => Some(r#"sid="abc12345",sf=h"#),
            _ => None,
        };
        let c = Cmcd::from_request(None, h).unwrap();
        assert_eq!((c.br, c.sid.as_deref(), c.sf.as_deref()), (Some(800), Some("abc12345"), Some("h")));
        let q = Cmcd::from_request(Some(r#"sid="q1234567""#), h).unwrap();
        assert_eq!(q.sid.as_deref(), Some("q1234567"), "the query argument wins");
        assert!(Cmcd::from_request(None, |_| None).is_none());
    }
}
