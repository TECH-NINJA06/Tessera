//! Transcript cues, WebVTT in and out, and the tokenizer keyword search and the hash embedder share.

use serde::{Deserialize, Serialize};

/// One timed line of a transcript.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Cue {
    pub start_s: f64,
    pub end_s: f64,
    pub text: String,
}

/// `HH:MM:SS.mmm`, `MM:SS.mmm` (also SRT's comma).
fn parse_ts(t: &str) -> Option<f64> {
    let t = t.trim().replace(',', ".");
    let (hms, frac) = t.split_once('.').unwrap_or((&t, "0"));
    let parts: Vec<&str> = hms.split(':').collect();
    let (h, m, s) = match parts[..] {
        [h, m, s] => (h.parse::<f64>().ok()?, m.parse::<f64>().ok()?, s.parse::<f64>().ok()?),
        [m, s] => (0.0, m.parse::<f64>().ok()?, s.parse::<f64>().ok()?),
        _ => return None,
    };
    let frac: f64 = format!("0.{frac}").parse().ok()?;
    Some(h * 3600.0 + m * 60.0 + s + frac)
}

/// Remove `<c>`, `<v Speaker>` and other cue tags.
fn strip_tags(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut depth = 0;
    for c in s.chars() {
        match c {
            '<' => depth += 1,
            '>' if depth > 0 => depth -= 1,
            c if depth == 0 => out.push(c),
            _ => {}
        }
    }
    out
}

/// The cues of a WebVTT (or SRT) document; malformed cues are skipped.
pub fn parse_vtt(doc: &str) -> Vec<Cue> {
    let doc = doc.trim_start_matches('\u{feff}').replace("\r\n", "\n");
    let mut cues = vec![];
    let mut lines = doc.lines().peekable();
    while let Some(line) = lines.next() {
        let Some((a, b)) = line.split_once("-->") else { continue };
        let b = b.split_whitespace().next().unwrap_or_default();
        let (Some(start_s), Some(end_s)) = (parse_ts(a), parse_ts(b)) else { continue };
        let mut text = vec![];
        while let Some(l) = lines.peek() {
            if l.trim().is_empty() {
                break;
            }
            text.push(strip_tags(l.trim()));
            lines.next();
        }
        let text = text.join(" ").trim().to_string();
        if end_s > start_s && !text.is_empty() {
            cues.push(Cue { start_s, end_s, text });
        }
    }
    cues
}

fn fmt_ts(t: f64) -> String {
    let ms = (t.max(0.0) * 1000.0).round() as u64;
    format!("{:02}:{:02}:{:02}.{:03}", ms / 3_600_000, ms / 60_000 % 60, ms / 1000 % 60, ms % 1000)
}

/// A WebVTT document of `cues`.
pub fn to_vtt(cues: &[Cue]) -> String {
    let mut out = String::from("WEBVTT\n\nNOTE transcript of the Tessera AI index\n");
    for c in cues {
        out.push_str(&format!("\n{} --> {}\n{}\n", fmt_ts(c.start_s), fmt_ts(c.end_s), c.text.replace('\n', " ")));
    }
    out
}

const STOPWORDS: &[&str] = &[
    "a", "an", "and", "are", "as", "at", "be", "but", "by", "for", "from", "has", "have", "he", "her", "his", "i", "in",
    "is", "it", "its", "me", "my", "of", "on", "or", "our", "she", "so", "that", "the", "their", "them", "then", "there",
    "they", "this", "to", "us", "was", "we", "were", "what", "when", "which", "who", "will", "with", "you", "your",
];

/// A light suffix stemmer (plural, -ing, -ed), enough that "slicing" finds "slices".
fn stem(w: &str) -> String {
    let n = w.chars().count();
    let cut = |s: &str| w[..w.len() - s.len()].to_string();
    for (suffix, min) in [("ies", 5), ("ing", 6), ("ed", 5), ("es", 5), ("s", 4)] {
        if n >= min && w.ends_with(suffix) && !w.ends_with("ss") {
            let base = cut(suffix);
            return match suffix {
                "ies" => format!("{base}y"),
                _ => base.trim_end_matches('e').to_string(),
            };
        }
    }
    w.trim_end_matches('e').to_string()
}

/// Lowercased, stemmed words without stopwords.
pub fn tokens(text: &str) -> Vec<String> {
    text.split(|c: char| !c.is_alphanumeric())
        .filter(|w| !w.is_empty())
        .map(str::to_lowercase)
        .filter(|w| !STOPWORDS.contains(&w.as_str()))
        .map(|w| stem(&w))
        .filter(|w| !w.is_empty())
        .collect()
}

/// At most `max` characters of `text`, starting a little before the first word that matches `terms`.
pub fn snippet(text: &str, terms: &[String], max: usize) -> String {
    let words: Vec<&str> = text.split_whitespace().collect();
    let first = words.iter().position(|w| tokens(w).iter().any(|t| terms.contains(t))).unwrap_or(0);
    let start = first.saturating_sub(4);
    let mut out = String::new();
    for w in &words[start..] {
        if out.chars().count() + w.chars().count() + 1 > max {
            out.push('…');
            break;
        }
        if !out.is_empty() {
            out.push(' ');
        }
        out.push_str(w);
    }
    if start > 0 { format!("…{out}") } else { out }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn vtt_round_trip_and_srt() {
        let doc = "\u{feff}WEBVTT\r\n\r\nNOTE x\r\n\r\n1\r\n00:00:01.000 --> 00:00:04.500 align:start\r\n<v Ann>Hello</v> there\r\nworld\r\n\r\n00:05.000 --> 00:06.000\r\nagain\r\n";
        let cues = parse_vtt(doc);
        assert_eq!(cues, vec![
            Cue { start_s: 1.0, end_s: 4.5, text: "Hello there world".into() },
            Cue { start_s: 5.0, end_s: 6.0, text: "again".into() },
        ]);
        assert_eq!(parse_vtt(&to_vtt(&cues)), cues);
        let srt = parse_vtt("1\n00:00:01,250 --> 00:00:02,000\nhi\n");
        assert_eq!(srt[0].start_s, 1.25);
        assert!(parse_vtt("WEBVTT\n\n00:00:02.000 --> 00:00:01.000\nbackwards\n").is_empty());
    }

    #[test]
    fn tokenizer_stems_and_drops_stopwords() {
        assert_eq!(tokens("The chef is slicing fresh basil"), ["chef", "slic", "fresh", "basil"]);
        assert_eq!(tokens("slices"), tokens("slicing"));
        assert_eq!(tokens("Rockets launched"), tokens("rocket launches"));
        assert_eq!(tokens("batteries"), tokens("battery"));
    }

    #[test]
    fn snippets_start_near_the_match() {
        let t = "one two three four five six seven eight nine sourdough bread rises slowly";
        let s = snippet(t, &tokens("bread"), 40);
        assert!(s.starts_with('…') && s.contains("sourdough bread"), "{s}");
        assert_eq!(snippet("short text", &[], 100), "short text");
    }
}
