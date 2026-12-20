//! Speech-to-text captions (spec: "Extras. ... captions (Whisper ..., opt-in)").
//!
//! The spec names ffmpeg's `whisper` filter (ffmpeg 8). Builds without it (and
//! workers that keep the model elsewhere) use an external command instead: any
//! whisper.cpp `whisper-cli`-style program that reads a 16 kHz mono WAV and writes
//! WebVTT. `TESSERA_ASR_CMD` is the command template, split on whitespace (double
//! quotes group), with placeholders:
//! - `{input}`: the WAV; `{output}`: the output path without extension (the
//!   command writes `{output}.vtt`, as `whisper-cli -ovtt -of` does);
//! - `{model}`: `TESSERA_ASR_MODEL`; `{language}`: the track's ISO 639 language
//!   or `auto`.
//!
//! E.g. `whisper-cli -m {model} -f {input} -l {language} -ovtt -of {output}`.
//! The command runs like ffmpeg: in the job's scratch directory, stdin closed,
//! killed on timeout. Its output is validated ([`validate_vtt`]) before use.

use std::path::Path;
use std::time::Duration;

use crate::run::RunError;

#[derive(Debug, Clone)]
pub struct AsrConfig {
    pub command: String,
    pub model: Option<String>,
    pub timeout: Duration,
}

impl AsrConfig {
    /// `TESSERA_ASR_CMD` (required) and `TESSERA_ASR_MODEL`.
    pub fn from_env() -> Option<AsrConfig> {
        let command = std::env::var("TESSERA_ASR_CMD").ok().filter(|c| !c.trim().is_empty())?;
        Some(AsrConfig {
            command,
            model: std::env::var("TESSERA_ASR_MODEL").ok(),
            timeout: Duration::from_secs(3600),
        })
    }

    /// Program and arguments for one run.
    pub fn argv(&self, input: &str, output: &str, language: Option<&str>) -> Vec<String> {
        let model = self.model.as_deref().unwrap_or("");
        let language = language.unwrap_or("auto");
        split_template(&self.command)
            .into_iter()
            .map(|t| {
                t.replace("{input}", input)
                    .replace("{output}", output)
                    .replace("{model}", model)
                    .replace("{language}", language)
            })
            .collect()
    }
}

/// Split on whitespace; `"..."` groups (quotes removed).
fn split_template(t: &str) -> Vec<String> {
    let mut out = vec![];
    let mut cur = String::new();
    let mut quoted = false;
    let mut any = false;
    for c in t.chars() {
        match c {
            '"' => {
                quoted = !quoted;
                any = true;
            }
            c if c.is_whitespace() && !quoted => {
                if any {
                    out.push(std::mem::take(&mut cur));
                    any = false;
                }
            }
            c => {
                cur.push(c);
                any = true;
            }
        }
    }
    if any {
        out.push(cur);
    }
    out
}

/// Run the ASR command; returns the WebVTT it wrote, validated.
pub async fn transcribe(cfg: &AsrConfig, wav: &Path, dir: &Path, language: Option<&str>) -> Result<String, RunError> {
    let base = dir.join("asr");
    let argv = cfg.argv(&wav.to_string_lossy(), &base.to_string_lossy(), language);
    let Some((bin, args)) = argv.split_first() else {
        return Err(RunError::Failed { code: None, stderr: "TESSERA_ASR_CMD is empty".into() });
    };
    let out = base.with_extension("vtt");
    let _ = std::fs::remove_file(&out);
    crate::run::run_ffmpeg(bin, args, dir, cfg.timeout).await?;
    let text = std::fs::read_to_string(&out).map_err(|e| RunError::Failed {
        code: None,
        stderr: format!("the ASR command wrote no {}: {e}", out.display()),
    })?;
    validate_vtt(&text).map_err(|e| RunError::Failed { code: None, stderr: format!("ASR output rejected: {e}") })
}

/// Largest caption file accepted from a command.
pub const MAX_VTT_BYTES: usize = 8 << 20;

fn parse_ts(t: &str) -> Option<f64> {
    let (hms, ms) = t.trim().split_once('.')?;
    if ms.len() != 3 || !ms.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let parts: Vec<&str> = hms.split(':').collect();
    let (h, m, s) = match parts[..] {
        [h, m, s] => (h.parse::<u64>().ok()?, m, s),
        [m, s] => (0, m, s),
        _ => return None,
    };
    let (m, s): (u64, u64) = (m.parse().ok()?, s.parse().ok()?);
    if m > 59 || s > 59 {
        return None;
    }
    Some((h * 3600 + m * 60 + s) as f64 + ms.parse::<f64>().ok()? / 1000.0)
}

/// Check that `text` is WebVTT with at least one well-formed cue (`start --> end`,
/// end after start) and return it normalized: no BOM, `\n` line ends, and a NOTE
/// marking it machine-generated.
pub fn validate_vtt(text: &str) -> Result<String, String> {
    if text.len() > MAX_VTT_BYTES {
        return Err(format!("larger than {MAX_VTT_BYTES} bytes"));
    }
    let text = text.trim_start_matches('\u{feff}').replace("\r\n", "\n");
    let mut lines = text.lines();
    let header = lines.next().unwrap_or_default();
    if !(header == "WEBVTT" || header.starts_with("WEBVTT ") || header.starts_with("WEBVTT\t")) {
        return Err("does not start with WEBVTT".into());
    }
    let mut cues = 0;
    for (n, line) in text.lines().enumerate() {
        if let Some((a, b)) = line.split_once("-->") {
            let b = b.split_whitespace().next().unwrap_or_default();
            match (parse_ts(a), parse_ts(b)) {
                (Some(s), Some(e)) if e > s => cues += 1,
                _ => return Err(format!("line {}: bad cue timing {line:?}", n + 1)),
            }
        }
    }
    if cues == 0 {
        return Err("no cues".into());
    }
    let rest = text.split_once('\n').map(|x| x.1).unwrap_or_default();
    Ok(format!("{header}\n\nNOTE auto-generated by speech recognition (Tessera ASR)\n{rest}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn template_placeholders() {
        let c = AsrConfig {
            command: r#"whisper-cli -m {model} -f "{input}" -l {language} -ovtt -of {output}"#.into(),
            model: Some("ggml-base.bin".into()),
            timeout: Duration::from_secs(1),
        };
        assert_eq!(
            c.argv("C:/a b/in.wav", "out/asr", None),
            ["whisper-cli", "-m", "ggml-base.bin", "-f", "C:/a b/in.wav", "-l", "auto", "-ovtt", "-of", "out/asr"]
        );
        assert_eq!(c.argv("i", "o", Some("fra"))[6], "fra");
    }

    /// A stand-in for whisper-cli: ffmpeg reads the WAV (so a bad input fails) and
    /// writes a canned transcript as `{output}.vtt`.
    #[tokio::test]
    async fn fake_command_end_to_end() {
        let dir = tempfile::tempdir().unwrap();
        let srt = dir.path().join("said.srt");
        std::fs::write(&srt, "1\n00:00:00,500 --> 00:00:01,500\nhello world\n").unwrap();
        let wav = dir.path().join("in.wav");
        let ok = tokio::process::Command::new("ffmpeg")
            .args(["-v", "error", "-y", "-f", "lavfi", "-i", "sine=duration=2", "-ar", "16000", "-ac", "1"])
            .arg(&wav)
            .status()
            .await;
        if !matches!(ok, Ok(s) if s.success()) {
            eprintln!("SKIPPED: ffmpeg not available");
            return;
        }
        let cfg = AsrConfig {
            command: format!(r#"ffmpeg -v error -y -i {{input}} -i "{}" -map 1 -c:s webvtt {{output}}.vtt"#, srt.display()),
            model: None,
            timeout: Duration::from_secs(60),
        };
        let vtt = transcribe(&cfg, &wav, dir.path(), Some("en")).await.unwrap();
        assert!(vtt.contains("NOTE auto-generated") && vtt.contains("00:00.500 --> 00:01.500\nhello world"), "{vtt}");
        // A command that writes nothing usable is an error, not an empty track.
        let bad = AsrConfig { command: "ffmpeg -v error -y -i {input} -f null -".into(), ..cfg };
        assert!(transcribe(&bad, &wav, dir.path(), None).await.unwrap_err().to_string().contains("ASR"));
    }

    #[test]
    fn vtt_validation() {
        let ok = "\u{feff}WEBVTT\r\n\r\n00:00:01.000 --> 00:00:02.500\r\nhello\r\n\r\n00:03.000 --> 00:04.000 align:start\nworld\n";
        let v = validate_vtt(ok).unwrap();
        assert!(v.starts_with("WEBVTT\n\nNOTE auto-generated") && v.contains("00:03.000 --> 00:04.000 align:start\nworld"), "{v}");
        assert!(validate_vtt("hello").is_err());
        assert!(validate_vtt("WEBVTT\n\n").unwrap_err().contains("no cues"));
        assert!(validate_vtt("WEBVTT\n\n00:00:02.000 --> 00:00:01.000\nx\n").is_err(), "end before start");
        assert!(validate_vtt("WEBVTT\n\n00:00:61.000 --> 00:01:02.000\nx\n").is_err());
        assert!(validate_vtt("WEBVTT\n\n0:00:01,000 --> 0:00:02,000\nx\n").is_err(), "SRT commas");
    }
}
