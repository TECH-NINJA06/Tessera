//! WHIP (RFC 9725) signalling: what a publisher's SDP offer must carry. The WebRTC media path is not built yet
//! (see the design review in `tessera-api`'s `live` module); the worker answers offers with 501.

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Offer {
    pub audio: bool,
    pub video: bool,
    /// `H264`, `VP8`, `opus`...: from the `a=rtpmap` lines.
    pub codecs: Vec<String>,
}

/// Check an `application/sdp` offer: a session with ICE credentials, a DTLS fingerprint and sendonly media.
pub fn parse_offer(sdp: &str) -> Result<Offer, String> {
    if !sdp.trim_start().starts_with("v=0") {
        return Err("not an SDP offer (no v=0)".into());
    }
    let mut o = Offer { audio: false, video: false, codecs: vec![] };
    let (mut ufrag, mut fingerprint) = (false, false);
    for l in sdp.lines().map(str::trim) {
        if let Some(m) = l.strip_prefix("m=") {
            match m.split(' ').next() {
                Some("audio") => o.audio = true,
                Some("video") => o.video = true,
                _ => {}
            }
        } else if l.starts_with("a=ice-ufrag:") {
            ufrag = true;
        } else if l.starts_with("a=fingerprint:") {
            fingerprint = true;
        } else if l == "a=recvonly" {
            return Err("WHIP offers send media (a=recvonly found)".into());
        } else if let Some(r) = l.strip_prefix("a=rtpmap:")
            && let Some(codec) = r.split_whitespace().nth(1).and_then(|c| c.split('/').next())
            && !o.codecs.iter().any(|c| c.eq_ignore_ascii_case(codec))
        {
            o.codecs.push(codec.to_string());
        }
    }
    if !o.audio && !o.video {
        return Err("no audio or video media section".into());
    }
    if !ufrag || !fingerprint {
        return Err("missing ICE credentials or DTLS fingerprint".into());
    }
    Ok(o)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn offers() {
        let sdp = "v=0\r\no=- 1 2 IN IP4 127.0.0.1\r\ns=-\r\nt=0 0\r\na=ice-ufrag:abcd\r\na=fingerprint:sha-256 AA:BB\r\nm=audio 9 UDP/TLS/RTP/SAVPF 111\r\na=rtpmap:111 opus/48000/2\r\na=sendonly\r\nm=video 9 UDP/TLS/RTP/SAVPF 96\r\na=rtpmap:96 H264/90000\r\na=sendonly\r\n";
        assert_eq!(parse_offer(sdp).unwrap(), Offer { audio: true, video: true, codecs: vec!["opus".into(), "H264".into()] });
        assert!(parse_offer("hello").is_err());
        assert!(parse_offer(&sdp.replace("a=fingerprint:sha-256 AA:BB\r\n", "")).is_err());
        assert!(parse_offer(&sdp.replace("a=sendonly", "a=recvonly")).is_err());
    }
}
