//! Content steering across CDNs (spec: "second CDN behind content steering for
//! failover"; Phase 3 week 31: "Disabling the primary CDN shifts traffic with no
//! playback failure"). Pure functions; the edge ([`crate::edge`]) and the CDN
//! registry ([`crate::cdns`]) feed them.
//!
//! - **HLS** (RFC 8216bis content steering): the master playlist carries
//!   `#EXT-X-CONTENT-STEERING:SERVER-URI=...,PATHWAY-ID=<default>` and one copy of
//!   every variant per CDN, tagged `PATHWAY-ID`, with rendition groups renamed per
//!   pathway (`128k` becomes `128k-cdn-a`) so each pathway's audio and subtitles
//!   come from its own CDN.
//! - **DASH** (DASH-IF content steering): one MPD-level
//!   `<BaseURL serviceLocation=...>` per CDN, `<ContentSteering>` naming the
//!   steering server, and segment templates relative to the BaseURL.
//! - **Steering manifest**: `{"VERSION":1,"TTL":..,"PATHWAY-PRIORITY":[..]}` (DASH
//!   clients also get `SERVICE-LOCATION-PRIORITY`), ordered by [`order`].

use serde_json::{Value, json};
use sha2::Digest;

/// One CDN as a pathway in a master playlist.
pub struct Pathway<'a> {
    pub id: &'a str,
    /// URL prefix of the playback id on this CDN: `https://cdn-a.example/<pid>`.
    pub prefix: String,
    /// What follows `?t=` on every URI (the derived token, then `&cdn=..&cat=..`).
    pub token: String,
}

/// Add `-<suffix>` to the quoted value of `attr` in an attribute-list line.
fn suffix_attr(line: &str, attr: &str, suffix: &str) -> String {
    for sep in [':', ','] {
        let pat = format!("{sep}{attr}=\"");
        if let Some(i) = line.find(&pat) {
            let v = i + pat.len();
            if let Some(len) = line[v..].find('"') {
                return format!("{}-{suffix}{}", &line[..v + len], &line[v + len..]);
            }
        }
    }
    line.to_string()
}

/// A master playlist with every variant and rendition once per pathway.
pub fn hls_master(master: &str, playlist_path: &str, pathways: &[Pathway<'_>], server_uri: &str, default: &str) -> String {
    let is_body = |l: &str| l.starts_with("#EXT-X-MEDIA:") || l.starts_with("#EXT-X-STREAM-INF:");
    let mut out = String::with_capacity(master.len() * (pathways.len() + 1));
    for l in master.lines().map(str::trim).take_while(|l| !is_body(l)) {
        if !l.is_empty() && !l.starts_with("#EXT-X-CONTENT-STEERING") {
            out.push_str(l);
            out.push('\n');
        }
    }
    out.push_str(&format!("#EXT-X-CONTENT-STEERING:SERVER-URI=\"{server_uri}\",PATHWAY-ID=\"{default}\"\n"));
    for p in pathways {
        let text = tessera_tokens::rewrite_playlist(master, playlist_path, &p.prefix, &p.token);
        let mut in_body = false;
        let mut variant_uri = false;
        for l in text.lines() {
            in_body |= is_body(l);
            if !in_body || l.is_empty() {
                continue;
            }
            if l.starts_with("#EXT-X-MEDIA:") {
                out.push_str(&suffix_attr(l, "GROUP-ID", p.id));
            } else if l.starts_with("#EXT-X-STREAM-INF:") {
                let l = suffix_attr(&suffix_attr(l, "AUDIO", p.id), "SUBTITLES", p.id);
                out.push_str(&format!("{l},PATHWAY-ID=\"{}\"", p.id));
                variant_uri = true;
            } else if variant_uri && !l.starts_with('#') {
                out.push_str(l);
                variant_uri = false;
            } else if l.starts_with('#') {
                out.push_str(l);
            } else {
                continue;
            }
            out.push('\n');
        }
    }
    out
}

fn xml_escape(s: &str) -> String {
    s.replace('&', "&amp;").replace('<', "&lt;").replace('"', "&quot;")
}

/// An MPD (segment URLs already relative to the playback id) with one BaseURL per
/// service location and the steering server.
pub fn dash_mpd(mpd: &str, locations: &[(&str, String)], server_uri: &str, default: &str) -> String {
    let Some(open) = mpd.find("<MPD").and_then(|i| mpd[i..].find('>').map(|j| i + j + 1)) else {
        return mpd.to_string();
    };
    let mut insert = String::new();
    for (id, base) in locations {
        insert.push_str(&format!("\n  <BaseURL serviceLocation=\"{}\">{}</BaseURL>", xml_escape(id), xml_escape(base)));
    }
    insert.push_str(&format!(
        "\n  <ContentSteering defaultServiceLocation=\"{}\" queryBeforeStart=\"false\">{}</ContentSteering>",
        xml_escape(default),
        xml_escape(server_uri)
    ));
    format!("{}{insert}{}", &mpd[..open], &mpd[open..])
}

/// A CDN as steering sees it.
#[derive(Debug, Clone)]
pub struct Candidate<'a> {
    pub name: &'a str,
    pub priority: i32,
    pub weight: i32,
    pub enabled: bool,
    pub healthy: bool,
}

/// Weighted rendezvous score of a CDN for a session: lower wins; weight 0 never
/// wins while another CDN of its priority can.
fn score(session: &str, name: &str, weight: i32) -> f64 {
    if weight <= 0 {
        return f64::INFINITY;
    }
    let h = sha2::Sha256::new().chain_update(session.as_bytes()).chain_update([0]).chain_update(name.as_bytes()).finalize();
    let u = (u64::from_be_bytes(h[..8].try_into().unwrap()) as f64 + 1.0) / (u64::MAX as f64 + 2.0);
    -u.ln() / weight as f64
}

/// Pathway priority for one session: healthy enabled CDNs by priority, then by
/// weight (a stable weighted choice per session); the client's current pathway
/// stays first while it is healthy and among the best priority (no needless
/// switches). Unhealthy CDNs follow as a last resort; disabled ones are left out
/// unless nothing else is left.
pub fn order(cands: &[Candidate<'_>], current: Option<&str>, session: &str) -> Vec<String> {
    let key = |c: &Candidate<'_>| (c.priority, score(session, c.name, c.weight));
    let mut usable: Vec<&Candidate<'_>> = cands.iter().filter(|c| c.enabled && c.healthy).collect();
    usable.sort_by(|a, b| key(a).partial_cmp(&key(b)).unwrap_or(std::cmp::Ordering::Equal));
    if let (Some(cur), Some(best)) = (current, usable.first().map(|c| c.priority))
        && let Some(i) = usable.iter().position(|c| c.name == cur && c.priority == best)
    {
        let c = usable.remove(i);
        usable.insert(0, c);
    }
    let mut rest: Vec<&Candidate<'_>> = cands.iter().filter(|c| c.enabled && !c.healthy).collect();
    if usable.is_empty() && rest.is_empty() {
        rest = cands.iter().collect();
    }
    rest.sort_by(|a, b| key(a).partial_cmp(&key(b)).unwrap_or(std::cmp::Ordering::Equal));
    usable.into_iter().chain(rest).map(|c| c.name.to_string()).collect()
}

/// The steering manifest.
pub fn manifest(ttl_s: u32, priority: &[String], reload_uri: &str, dash: bool) -> Value {
    let mut v = json!({"VERSION": 1, "TTL": ttl_s, "RELOAD-URI": reload_uri, "PATHWAY-PRIORITY": priority});
    if dash {
        v["SERVICE-LOCATION-PRIORITY"] = json!(priority);
    }
    v
}

#[cfg(test)]
mod tests {
    use super::*;

    const MASTER: &str = "#EXTM3U\n#EXT-X-VERSION:7\n#EXT-X-INDEPENDENT-SEGMENTS\n#EXT-X-MEDIA:TYPE=AUDIO,GROUP-ID=\"128k\",NAME=\"English\",DEFAULT=YES,URI=\"audio_128k/media.m3u8\"\n#EXT-X-MEDIA:TYPE=SUBTITLES,GROUP-ID=\"subs\",NAME=\"English\",URI=\"subs_eng/media.m3u8\"\n#EXT-X-STREAM-INF:BANDWIDTH=900000,CODECS=\"avc1.64001e,mp4a.40.2\",RESOLUTION=640x360,AUDIO=\"128k\",SUBTITLES=\"subs\"\n360p/media.m3u8\n#EXT-X-STREAM-INF:BANDWIDTH=500000,CODECS=\"avc1.640015,mp4a.40.2\",AUDIO=\"128k\"\n240p/media.m3u8\n";

    #[test]
    fn hls_master_duplicates_variants_per_pathway() {
        let p = |id, host: &str| Pathway { id, prefix: format!("https://{host}/PID"), token: format!("D&cdn={id}&cat=C{id}") };
        let out = hls_master(MASTER, "hls/master.m3u8", &[p("cdn-a", "a.example"), p("cdn-b", "b.example")], "/PID/steering?t=D", "cdn-a");
        assert!(out.starts_with("#EXTM3U\n#EXT-X-VERSION:7\n#EXT-X-INDEPENDENT-SEGMENTS\n#EXT-X-CONTENT-STEERING:SERVER-URI=\"/PID/steering?t=D\",PATHWAY-ID=\"cdn-a\"\n"), "{out}");
        assert_eq!(out.matches("#EXT-X-STREAM-INF").count(), 4);
        assert_eq!(out.matches("#EXTM3U").count(), 1);
        assert!(out.contains("#EXT-X-STREAM-INF:BANDWIDTH=900000,CODECS=\"avc1.64001e,mp4a.40.2\",RESOLUTION=640x360,AUDIO=\"128k-cdn-b\",SUBTITLES=\"subs-cdn-b\",PATHWAY-ID=\"cdn-b\"\nhttps://b.example/PID/hls/360p/media.m3u8?t=D&cdn=cdn-b&cat=Ccdn-b\n"), "{out}");
        assert!(out.contains("#EXT-X-MEDIA:TYPE=AUDIO,GROUP-ID=\"128k-cdn-a\",NAME=\"English\",DEFAULT=YES,URI=\"https://a.example/PID/hls/audio_128k/media.m3u8?t=D&cdn=cdn-a&cat=Ccdn-a\""), "{out}");
        assert!(out.contains("GROUP-ID=\"subs-cdn-b\""), "{out}");
        // Every variant URI belongs to its own pathway's CDN.
        let lines: Vec<&str> = out.lines().collect();
        for (i, l) in lines.iter().enumerate().filter(|(_, l)| l.starts_with("#EXT-X-STREAM-INF")) {
            let id = l.rsplit("PATHWAY-ID=\"").next().unwrap().trim_end_matches('"');
            assert!(lines[i + 1].contains(&format!("cdn={id}")), "{l} -> {}", lines[i + 1]);
        }
    }

    #[test]
    fn dash_locations_and_steering() {
        let mpd = "<?xml version=\"1.0\"?>\n<MPD xmlns=\"urn:mpeg:dash:schema:mpd:2011\" type=\"static\">\n  <Period id=\"0\">";
        let out = dash_mpd(mpd, &[("cdn-a", "https://a.example/PID/".into()), ("cdn-b", "https://b.example/PID/".into())], "/PID/steering?t=D&format=dash", "cdn-b");
        assert!(out.contains("type=\"static\">\n  <BaseURL serviceLocation=\"cdn-a\">https://a.example/PID/</BaseURL>\n  <BaseURL serviceLocation=\"cdn-b\">https://b.example/PID/</BaseURL>\n  <ContentSteering defaultServiceLocation=\"cdn-b\" queryBeforeStart=\"false\">/PID/steering?t=D&amp;format=dash</ContentSteering>\n  <Period"), "{out}");
    }

    #[test]
    fn priority_health_weight_and_stickiness() {
        let c = |name, priority, weight, enabled, healthy| Candidate { name, priority, weight, enabled, healthy };
        let all = [c("a", 1, 100, true, true), c("b", 2, 100, true, true)];
        assert_eq!(order(&all, None, "s"), ["a", "b"]);
        // Unhealthy primary goes last; disabled is left out; nothing usable: all.
        assert_eq!(order(&[c("a", 1, 100, true, false), c("b", 2, 100, true, true)], Some("a"), "s"), ["b", "a"]);
        assert_eq!(order(&[c("a", 1, 100, false, true), c("b", 2, 100, true, true)], Some("a"), "s"), ["b"]);
        assert_eq!(order(&[c("a", 1, 100, false, true), c("b", 2, 100, false, false)], None, "s"), ["a", "b"]);
        // A recovered primary wins again (different priorities: no stickiness).
        assert_eq!(order(&all, Some("b"), "s"), ["a", "b"]);
        // Equal priority: weights split sessions about 3:1; the current pathway sticks.
        let even = [c("a", 1, 300, true, true), c("b", 1, 100, true, true)];
        let first_a = (0..4000).filter(|i| order(&even, None, &format!("session-{i}"))[0] == "a").count();
        assert!((2800..3200).contains(&first_a), "{first_a}");
        for i in 0..50 {
            assert_eq!(order(&even, Some("b"), &format!("session-{i}"))[0], "b");
        }
        let zero = [c("a", 1, 0, true, true), c("b", 1, 1, true, true)];
        assert_eq!(order(&zero, None, "x"), ["b", "a"]);
        let m = manifest(5, &["b".into(), "a".into()], "/p/steering?t=D", true);
        assert_eq!(m, json!({"VERSION": 1, "TTL": 5, "RELOAD-URI": "/p/steering?t=D", "PATHWAY-PRIORITY": ["b", "a"], "SERVICE-LOCATION-PRIORITY": ["b", "a"]}));
    }
}
