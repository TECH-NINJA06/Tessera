//! The live master playlist and the low-latency DASH MPD (number-based template, chunked CMAF).

use tessera_packager::mp4::TrackInfo;

use crate::timeline::Timing;

/// One rendition as the manifests list it.
#[derive(Debug, Clone)]
pub struct Entry {
    pub id: String,
    pub info: TrackInfo,
    pub frame_rate: Option<(u64, u64)>,
    /// Encoder target (manifests are written before any segment exists).
    pub kbps: u32,
}

const AUDIO_GROUP: &str = "audio";

fn bandwidth(kbps: u32) -> u64 {
    // 10% over the target for container overhead and rate-control peaks.
    kbps as u64 * 1100
}

/// `live/master.m3u8`: one variant per video rung (with the audio group when there is audio).
pub fn master_playlist(video: &[Entry], audio: Option<&Entry>) -> String {
    let mut out = String::from("#EXTM3U\n#EXT-X-VERSION:9\n#EXT-X-INDEPENDENT-SEGMENTS\n");
    if let Some(a) = audio {
        out.push_str(&format!(
            "#EXT-X-MEDIA:TYPE=AUDIO,GROUP-ID=\"{AUDIO_GROUP}\",NAME=\"Audio\",DEFAULT=YES,AUTOSELECT=YES,CHANNELS=\"{}\",URI=\"{}.m3u8\"\n",
            a.info.channels.max(1),
            a.id
        ));
    }
    let mut sorted: Vec<&Entry> = video.iter().collect();
    sorted.sort_by_key(|v| std::cmp::Reverse(v.info.height));
    for v in sorted {
        let (bw, codecs) = match audio {
            Some(a) => (bandwidth(v.kbps + a.kbps), format!("{},{}", v.info.codec, a.info.codec)),
            None => (bandwidth(v.kbps), v.info.codec.clone()),
        };
        let mut line = format!("#EXT-X-STREAM-INF:BANDWIDTH={bw},CODECS=\"{codecs}\",RESOLUTION={}x{}", v.info.width, v.info.height);
        if let Some((n, d)) = v.frame_rate {
            line.push_str(&format!(",FRAME-RATE={:.3}", n as f64 / d as f64));
        }
        if audio.is_some() {
            line.push_str(&format!(",AUDIO=\"{AUDIO_GROUP}\""));
        }
        out.push_str(&format!("{line}\n{}.m3u8\n", v.id));
    }
    if video.is_empty()
        && let Some(a) = audio
    {
        out.push_str(&format!("#EXT-X-STREAM-INF:BANDWIDTH={},CODECS=\"{}\"\n{}.m3u8\n", bandwidth(a.kbps), a.info.codec, a.id));
    }
    out
}

pub fn iso_time(ms: i64) -> String {
    let t = time::OffsetDateTime::from_unix_timestamp_nanos(ms as i128 * 1_000_000).unwrap_or(time::OffsetDateTime::UNIX_EPOCH);
    let f = time::macros::format_description!("[year]-[month]-[day]T[hour]:[minute]:[second].[subsecond digits:3]Z");
    t.format(&f).unwrap_or_default()
}

fn iso_duration(s: f64) -> String {
    format!("PT{s:.3}S")
}

/// Where the edge writes the current time when it serves the MPD (`urn:mpeg:dash:utc:direct:2014`).
pub const UTC_PLACEHOLDER: &str = "1970-01-01T00:00:00.000Z";

/// A dynamic MPD whose segments are announced `availabilityTimeOffset` early: the edge streams a segment's chunks
/// (its parts) as they are produced. `ast_ms` is the wall clock of media time 0.
pub fn live_mpd(video: &[Entry], audio: Option<&Entry>, timing: Timing, start_number: u32, ast_ms: i64, dvr_window_s: f64) -> String {
    let seg = timing.segment_s;
    let ato = timing.part_s.map(|p| seg - p);
    let target_ms = ((timing.part_hold_back().unwrap_or(seg * 1.5) + timing.part_s.unwrap_or(seg)) * 1000.0).round() as u64;
    let mut out = format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<MPD xmlns=\"urn:mpeg:dash:schema:mpd:2011\" profiles=\"urn:mpeg:dash:profile:isoff-live:2011,http://dashif.org/guidelines/dash-if-low-latency\" type=\"dynamic\" availabilityStartTime=\"{}\" publishTime=\"{}\" minimumUpdatePeriod=\"PT10S\" timeShiftBufferDepth=\"{}\" maxSegmentDuration=\"{}\" minBufferTime=\"PT1S\">\n",
        iso_time(ast_ms),
        iso_time(ast_ms),
        iso_duration(dvr_window_s),
        iso_duration(seg),
    );
    out.push_str(&format!(
        "  <ServiceDescription id=\"0\">\n    <Latency referenceId=\"0\" target=\"{target_ms}\" min=\"{}\" max=\"{}\"/>\n    <PlaybackRate min=\"0.96\" max=\"1.04\"/>\n  </ServiceDescription>\n",
        target_ms / 2,
        target_ms * 2
    ));
    out.push_str("  <Period id=\"0\" start=\"PT0S\">\n");
    let template = |e: &Entry| {
        let mut t = format!(
            "        <SegmentTemplate timescale=\"{ts}\" duration=\"{}\" startNumber=\"{start_number}\" initialization=\"../cmaf/{id}/init.mp4\" media=\"../cmaf/{id}/seg_$Number%05d$.m4s\"",
            (seg * e.info.timescale as f64).round() as u64,
            ts = e.info.timescale,
            id = e.id,
        );
        if let Some(a) = ato {
            t.push_str(&format!(" availabilityTimeOffset=\"{a:.3}\" availabilityTimeComplete=\"false\""));
        }
        t.push_str("/>\n");
        t
    };
    if !video.is_empty() {
        out.push_str("    <AdaptationSet id=\"0\" contentType=\"video\" mimeType=\"video/mp4\" segmentAlignment=\"true\" startWithSAP=\"1\">\n");
        for v in video {
            let fr = v.frame_rate.map(|(n, d)| format!(" frameRate=\"{n}/{d}\"")).unwrap_or_default();
            out.push_str(&format!(
                "      <Representation id=\"{}\" bandwidth=\"{}\" codecs=\"{}\" width=\"{}\" height=\"{}\"{fr}>\n{}      </Representation>\n",
                v.id,
                bandwidth(v.kbps),
                v.info.codec,
                v.info.width,
                v.info.height,
                template(v)
            ));
        }
        out.push_str("    </AdaptationSet>\n");
    }
    if let Some(a) = audio {
        out.push_str(&format!(
            "    <AdaptationSet id=\"1\" contentType=\"audio\" mimeType=\"audio/mp4\" segmentAlignment=\"true\" startWithSAP=\"1\">\n      <Representation id=\"{}\" bandwidth=\"{}\" codecs=\"{}\" audioSamplingRate=\"{}\">\n        <AudioChannelConfiguration schemeIdUri=\"urn:mpeg:dash:23003:3:audio_channel_configuration:2011\" value=\"{}\"/>\n{}      </Representation>\n    </AdaptationSet>\n",
            a.id,
            bandwidth(a.kbps),
            a.info.codec,
            a.info.sample_rate,
            a.info.channels,
            template(a)
        ));
    }
    out.push_str(&format!("  </Period>\n  <UTCTiming schemeIdUri=\"urn:mpeg:dash:utc:direct:2014\" value=\"{UTC_PLACEHOLDER}\"/>\n</MPD>\n"));
    out
}

/// The MPD with the edge's clock in `UTCTiming` (players sync segment availability to it).
pub fn with_utc(mpd: &str, now_ms: i64) -> String {
    mpd.replace(&format!("value=\"{UTC_PLACEHOLDER}\""), &format!("value=\"{}\"", iso_time(now_ms)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use tessera_packager::mp4::TrackKind;

    fn entry(id: &str, kind: TrackKind, h: u32) -> Entry {
        let audio = kind == TrackKind::Audio;
        Entry {
            id: id.into(),
            info: TrackInfo {
                kind,
                track_id: 1,
                timescale: if audio { 48000 } else { 90000 },
                codec: if audio { "mp4a.40.2".into() } else { "avc1.64002a".into() },
                width: h * 16 / 9,
                height: h,
                channels: if audio { 2 } else { 0 },
                sample_rate: if audio { 48000 } else { 0 },
                color: None,
            },
            frame_rate: (!audio).then_some((30, 1)),
            kbps: if audio { 128 } else { h * 5 },
        }
    }

    #[test]
    fn master_and_mpd() {
        let v = [entry("720p", TrackKind::Video, 720), entry("1080p", TrackKind::Video, 1080)];
        let a = entry("audio_128k", TrackKind::Audio, 0);
        let m = master_playlist(&v, Some(&a));
        assert!(m.contains("URI=\"audio_128k.m3u8\""), "{m}");
        let first = m.find("1080p.m3u8").unwrap();
        assert!(first < m.find("720p.m3u8").unwrap(), "highest first: {m}");
        assert!(m.contains("BANDWIDTH=6080800,CODECS=\"avc1.64002a,mp4a.40.2\",RESOLUTION=1920x1080,FRAME-RATE=30.000,AUDIO=\"audio\"\n1080p.m3u8"), "{m}");
        let mpd = live_mpd(&v, Some(&a), Timing::LOW, 0, 1_500, 600.0);
        assert!(mpd.contains("type=\"dynamic\" availabilityStartTime=\"1970-01-01T00:00:01.500Z\""), "{mpd}");
        assert!(mpd.contains("duration=\"180000\" startNumber=\"0\" initialization=\"../cmaf/720p/init.mp4\" media=\"../cmaf/720p/seg_$Number%05d$.m4s\" availabilityTimeOffset=\"1.500\" availabilityTimeComplete=\"false\""), "{mpd}");
        assert!(mpd.contains("timescale=\"48000\" duration=\"96000\""), "{mpd}");
        assert!(mpd.contains("<Latency referenceId=\"0\" target=\"2000\""), "{mpd}");
        assert!(with_utc(&mpd, 2_000).contains("value=\"1970-01-01T00:00:02.000Z\""));
        assert!(!live_mpd(&v, None, Timing::STANDARD, 0, 0, 60.0).contains("availabilityTimeOffset"));
    }
}
