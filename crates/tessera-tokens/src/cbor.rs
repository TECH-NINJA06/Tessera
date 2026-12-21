//! The CBOR (RFC 8949) subset Common Access Tokens use: integers, byte and text
//! strings, arrays, maps, tags, booleans and null. Definite lengths only; floats,
//! indefinite lengths and nesting deeper than [`MAX_DEPTH`] are rejected.

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Value {
    Int(i64),
    Bytes(Vec<u8>),
    Text(String),
    Array(Vec<Value>),
    Map(Vec<(Value, Value)>),
    Tag(u64, Box<Value>),
    Bool(bool),
    Null,
}

const MAX_DEPTH: usize = 16;

fn head(out: &mut Vec<u8>, major: u8, n: u64) {
    let m = major << 5;
    match n {
        0..=23 => out.push(m | n as u8),
        24..=0xff => out.extend([m | 24, n as u8]),
        0x100..=0xffff => {
            out.push(m | 25);
            out.extend((n as u16).to_be_bytes());
        }
        0x1_0000..=0xffff_ffff => {
            out.push(m | 26);
            out.extend((n as u32).to_be_bytes());
        }
        _ => {
            out.push(m | 27);
            out.extend(n.to_be_bytes());
        }
    }
}

impl Value {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        self.write(&mut out);
        out
    }

    fn write(&self, out: &mut Vec<u8>) {
        match self {
            Value::Int(i) if *i >= 0 => head(out, 0, *i as u64),
            Value::Int(i) => head(out, 1, (-1 - *i) as u64),
            Value::Bytes(b) => {
                head(out, 2, b.len() as u64);
                out.extend(b);
            }
            Value::Text(s) => {
                head(out, 3, s.len() as u64);
                out.extend(s.as_bytes());
            }
            Value::Array(a) => {
                head(out, 4, a.len() as u64);
                a.iter().for_each(|v| v.write(out));
            }
            Value::Map(m) => {
                head(out, 5, m.len() as u64);
                for (k, v) in m {
                    k.write(out);
                    v.write(out);
                }
            }
            Value::Tag(t, v) => {
                head(out, 6, *t);
                v.write(out);
            }
            Value::Bool(b) => out.push(if *b { 0xf5 } else { 0xf4 }),
            Value::Null => out.push(0xf6),
        }
    }

    /// Decode exactly one item spanning all of `bytes`.
    pub fn decode(bytes: &[u8]) -> Option<Value> {
        let mut r = Reader { b: bytes, at: 0 };
        let v = r.item(0)?;
        (r.at == bytes.len()).then_some(v)
    }

    /// Map lookup by integer label.
    pub fn get(&self, label: i64) -> Option<&Value> {
        match self {
            Value::Map(m) => m.iter().find(|(k, _)| *k == Value::Int(label)).map(|(_, v)| v),
            _ => None,
        }
    }

    pub fn as_int(&self) -> Option<i64> {
        if let Value::Int(i) = self { Some(*i) } else { None }
    }

    pub fn as_text(&self) -> Option<&str> {
        if let Value::Text(s) = self { Some(s) } else { None }
    }

    pub fn as_bytes(&self) -> Option<&[u8]> {
        if let Value::Bytes(b) = self { Some(b) } else { None }
    }

    /// The value inside any number of tags.
    pub fn untagged(&self) -> &Value {
        match self {
            Value::Tag(_, v) => v.untagged(),
            v => v,
        }
    }
}

struct Reader<'a> {
    b: &'a [u8],
    at: usize,
}

impl Reader<'_> {
    fn take(&mut self, n: usize) -> Option<&[u8]> {
        let end = self.at.checked_add(n).filter(|e| *e <= self.b.len())?;
        let s = &self.b[self.at..end];
        self.at = end;
        Some(s)
    }

    fn arg(&mut self, ai: u8) -> Option<u64> {
        Some(match ai {
            0..=23 => ai as u64,
            24 => self.take(1)?[0] as u64,
            25 => u16::from_be_bytes(self.take(2)?.try_into().ok()?) as u64,
            26 => u32::from_be_bytes(self.take(4)?.try_into().ok()?) as u64,
            27 => u64::from_be_bytes(self.take(8)?.try_into().ok()?),
            _ => return None,
        })
    }

    /// A length that cannot exceed what is left (each element takes a byte at least).
    fn len(&mut self, ai: u8) -> Option<usize> {
        let n = usize::try_from(self.arg(ai)?).ok()?;
        (n <= self.b.len() - self.at).then_some(n)
    }

    fn item(&mut self, depth: usize) -> Option<Value> {
        if depth > MAX_DEPTH {
            return None;
        }
        let ib = self.take(1)?[0];
        let (major, ai) = (ib >> 5, ib & 0x1f);
        Some(match major {
            0 => Value::Int(i64::try_from(self.arg(ai)?).ok()?),
            1 => Value::Int(-1 - i64::try_from(self.arg(ai)?).ok()?),
            2 => {
                let n = self.len(ai)?;
                Value::Bytes(self.take(n)?.to_vec())
            }
            3 => {
                let n = self.len(ai)?;
                Value::Text(String::from_utf8(self.take(n)?.to_vec()).ok()?)
            }
            4 => {
                let n = self.len(ai)?;
                Value::Array((0..n).map(|_| self.item(depth + 1)).collect::<Option<_>>()?)
            }
            5 => {
                let n = self.len(ai)?;
                Value::Map((0..n).map(|_| Some((self.item(depth + 1)?, self.item(depth + 1)?))).collect::<Option<_>>()?)
            }
            6 => {
                let tag = self.arg(ai)?;
                Value::Tag(tag, Box::new(self.item(depth + 1)?))
            }
            7 => match ai {
                20 => Value::Bool(false),
                21 => Value::Bool(true),
                22 => Value::Null,
                _ => return None,
            },
            _ => return None,
        })
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    #[test]
    fn round_trips_and_rejects_junk() {
        let v = Value::Tag(61, Box::new(Value::Map(vec![
            (Value::Int(4), Value::Int(1_444_064_944)),
            (Value::Int(-1), Value::Bytes(vec![1, 2, 3])),
            (Value::Text("t".into()), Value::Array(vec![Value::Bool(true), Value::Null, Value::Int(-500)])),
            (Value::Int(312), Value::Int(i64::MAX)),
        ])));
        let b = v.encode();
        assert_eq!(Value::decode(&b), Some(v));
        // RFC 8949 Appendix A encodings.
        assert_eq!(Value::Int(1_000_000).encode(), hex_bytes("1a000f4240"));
        assert_eq!(Value::Int(-1000).encode(), hex_bytes("3903e7"));
        assert_eq!(Value::Text("IETF".into()).encode(), hex_bytes("6449455446"));
        assert_eq!(Value::decode(&b[..b.len() - 1]), None, "truncated");
        assert_eq!(Value::decode(&[0x9f, 0x01, 0xff]), None, "indefinite length");
        assert_eq!(Value::decode(&[0xfb, 0, 0, 0, 0, 0, 0, 0, 0]), None, "float");
        assert_eq!(Value::decode(&[0x5b, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff]), None, "huge length");
        let mut deep = vec![0x81u8; 40];
        deep.push(0);
        assert_eq!(Value::decode(&deep), None, "too deep");
        assert_eq!(Value::decode(&[0x01, 0x01]), None, "trailing bytes");
    }

    pub fn hex_bytes(s: &str) -> Vec<u8> {
        (0..s.len()).step_by(2).map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap()).collect()
    }
}
