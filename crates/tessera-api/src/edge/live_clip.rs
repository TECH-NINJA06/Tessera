//! Live clipping's storage side (design: `crate::live::clips`): a session's DVR window from its live playlists, and a
//! clip's segment table built from the segments already in the bucket.

use tessera_live::timeline::{LIVE_MASTER, live_playlist_path};
use tessera_packager::manifest::{Index, ObjectRef, Rendition, SegmentRef, audio_group_id, init_path, segment_path};
use tessera_packager::mp4::TrackKind;
use time::format_description::well_known::Rfc3339;

use super::*;

/// A complete segment of a live media playlist: number, wall clock start (PDT, ms) and duration.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct LiveSeg {
    pub n: u32,
    pub start_ms: f64,
    pub dur_s: f64,
}

impl LiveSeg {
    pub fn end_ms(&self) -> f64 {
        self.start_ms + self.dur_s * 1000.0
    }

    pub fn mid_ms(&self) -> f64 {
        self.start_ms + self.dur_s * 500.0
    }
}

/// A clip's segments per rendition: (rendition id, segments).
pub(crate) type Picks = Vec<(String, Vec<LiveSeg>)>;

#[derive(Debug, Clone)]
pub(crate) struct LiveRendition {
    pub id: String,
    /// Listed as a variant (`EXT-X-STREAM-INF`), not as an audio group member.
    pub variant: bool,
    pub segments: Vec<LiveSeg>,
    pub ended: bool,
}

/// The session's DVR window: every rendition's complete segments.
#[derive(Debug, Clone)]
pub(crate) struct Dvr {
    pub renditions: Vec<LiveRendition>,
}

impl Dvr {
    /// The rendition clips snap to: the first variant (video rungs share boundaries).
    pub fn reference(&self) -> Option<&LiveRendition> {
        self.renditions.iter().find(|r| r.variant).or(self.renditions.first())
    }

    pub fn ended(&self) -> bool {
        !self.renditions.is_empty() && self.renditions.iter().all(|r| r.ended)
    }

    /// Wall clock (ms) up to which every rendition has complete segments: the live edge.
    pub fn edge_ms(&self) -> Option<f64> {
        self.renditions.iter().map(|r| r.segments.last().map(LiveSeg::end_ms)).collect::<Option<Vec<f64>>>()?.into_iter().reduce(f64::min)
    }

    /// Wall clock (ms) of the oldest segment still in the window.
    pub fn window_start_ms(&self) -> Option<f64> {
        self.reference()?.segments.first().map(|s| s.start_ms)
    }
}

/// Renditions of the live master playlist: (id, variant).
pub(crate) fn master_renditions(text: &str) -> Vec<(String, bool)> {
    let mut out: Vec<(String, bool)> = vec![];
    let mut variant_next = false;
    for l in text.lines() {
        if let Some(attrs) = l.strip_prefix("#EXT-X-MEDIA:") {
            if let Some(uri) = attrs.split("URI=\"").nth(1).and_then(|u| u.split('"').next()) {
                out.push((uri.trim_end_matches(".m3u8").to_string(), false));
            }
        } else if l.starts_with("#EXT-X-STREAM-INF:") {
            variant_next = true;
        } else if !l.starts_with('#') && !l.trim().is_empty() && variant_next {
            variant_next = false;
            let id = l.trim().trim_end_matches(".m3u8").to_string();
            if !out.iter().any(|(i, _)| *i == id) {
                out.push((id, true));
            }
        }
    }
    out
}

fn pdt_ms(v: &str) -> Option<f64> {
    time::OffsetDateTime::parse(v.trim(), &Rfc3339).ok().map(|t| (t.unix_timestamp_nanos() / 1_000_000) as f64)
}

/// A live media playlist's complete segments (parts and the preload hint are skipped) and whether it has ENDLIST.
pub(crate) fn media_segments(text: &str) -> (Vec<LiveSeg>, bool) {
    let (mut out, mut pdt, mut dur): (Vec<LiveSeg>, Option<f64>, Option<f64>) = (vec![], None, None);
    for l in text.lines() {
        if let Some(v) = l.strip_prefix("#EXT-X-PROGRAM-DATE-TIME:") {
            pdt = pdt_ms(v);
        } else if let Some(v) = l.strip_prefix("#EXTINF:") {
            dur = v.trim_end_matches(',').split(',').next().and_then(|d| d.trim().parse().ok());
        } else if !l.starts_with('#') && !l.trim().is_empty() {
            let n = l.rsplit("/seg_").next().and_then(|f| f.strip_suffix(".m4s")).and_then(|n| n.parse().ok());
            if let (Some(n), Some(d)) = (n, dur.take()) {
                let start_ms = pdt.take().or_else(|| out.last().map(LiveSeg::end_ms)).unwrap_or(0.0);
                out.push(LiveSeg { n, start_ms, dur_s: d });
            }
        }
    }
    (out, text.contains("#EXT-X-ENDLIST"))
}

/// A session's revision folder, read like the edge reads it (the shield first when there is one).
pub(crate) struct LiveStore {
    t: Target,
    rev: Uuid,
    span: tracing::Span,
}

pub(crate) async fn open(state: &AppState, tenant: Uuid, asset: Uuid, rev: Uuid) -> Result<LiveStore, Problem> {
    let t = open_target(state, tenant, asset, false, vec![], None).await?;
    let span = edge_span(state, &t, "live-clip");
    Ok(LiveStore { t, rev, span })
}

impl LiveStore {
    async fn get(&self, state: &AppState, path: &str) -> Result<Vec<u8>, Problem> {
        read(state, &self.t, self.rev, path, &self.span).await
    }

    /// The DVR window now; `404` until the first media is out.
    pub async fn dvr(&self, state: &AppState) -> Result<Dvr, Problem> {
        let master = String::from_utf8_lossy(&self.get(state, LIVE_MASTER).await?).into_owned();
        let ids = master_renditions(&master);
        let paths: Vec<String> = ids.iter().map(|(id, _)| live_playlist_path(id)).collect();
        let reads = paths.iter().map(|p| self.get(state, p));
        let mut renditions = vec![];
        for ((id, variant), r) in ids.iter().zip(futures::future::join_all(reads).await) {
            let (segments, ended) = media_segments(&String::from_utf8_lossy(&r?));
            renditions.push(LiveRendition { id: id.clone(), variant: *variant, segments, ended });
        }
        Ok(Dvr { renditions })
    }

    async fn size(&self, state: &AppState, path: &str) -> Result<u64, Problem> {
        let full = format!("{}/{}/{}/{path}", self.t.root, self.t.asset, self.rev);
        match self.t.conn.stat(&full).await {
            Ok(m) => Ok(m.content_length()),
            Err(ConnectorError::NotFound(_)) => Err(Problem::not_found("segment")),
            Err(e) => Err(origin_failed(state, &self.t, e).await),
        }
    }

    /// The segment table of `picks` (rendition, its clipped segments): exact times from the first segment's `tfdt`
    /// plus the playlists' durations; sizes from the bucket.
    pub async fn table(&self, state: &AppState, picks: &Picks) -> Result<Index, Problem> {
        let mut renditions = vec![];
        for (id, segs) in picks.iter().filter(|(_, s)| !s.is_empty()) {
            let init = self.get(state, &init_path(id)).await?;
            let first = self.get(state, &segment_path(id, segs[0].n)).await?;
            let (info, frag) = tessera_live::fmp4::describe(&init, &first).map_err(|e| Problem::internal(format!("{id}: {e}")))?;
            let ts = info.timescale.max(1) as f64;
            let frame_rate = (info.kind == TrackKind::Video).then(|| tessera_live::timeline::frame_rate(frag.samples, frag.duration, info.timescale)).flatten();
            let mut sizes = vec![first.len() as u64];
            let paths: Vec<String> = segs[1..].iter().map(|s| segment_path(id, s.n)).collect();
            for chunk in paths.chunks(16) {
                for s in futures::future::join_all(chunk.iter().map(|p| self.size(state, p))).await {
                    sizes.push(s?);
                }
            }
            let mut t = frag.decode_time;
            let segments = segs
                .iter()
                .zip(sizes)
                .map(|(s, size)| {
                    let d = (s.dur_s * ts).round() as u64;
                    let r = SegmentRef { n: s.n, path: segment_path(id, s.n), t, d, size, sha256: String::new(), offset: None };
                    t += d;
                    r
                })
                .collect();
            let audio = info.kind == TrackKind::Audio;
            renditions.push(Rendition {
                id: id.clone(),
                frame_rate,
                audio_group: None,
                language: None,
                default_track: audio,
                init: ObjectRef { path: init_path(id), size: init.len() as u64, sha256: tessera_packager::sha256_hex(&init) },
                segments,
                protection: None,
                track: info,
            });
        }
        let group = renditions.iter().find(|r| r.track.kind == TrackKind::Audio).map(|a| audio_group_id(&a.id));
        for r in renditions.iter_mut().filter(|r| r.track.kind == TrackKind::Video) {
            r.audio_group = group.clone();
        }
        let duration_s = renditions.first().map_or(0.0, Rendition::duration_s);
        Ok(Index { version: 1, asset_id: self.t.asset.to_string(), revision_id: self.rev.to_string(), duration_s, renditions, captions: vec![] })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn live_playlists_parse() {
        let master = "#EXTM3U\n#EXT-X-MEDIA:TYPE=AUDIO,GROUP-ID=\"audio\",NAME=\"Audio\",DEFAULT=YES,AUTOSELECT=YES,CHANNELS=\"2\",URI=\"audio_128k.m3u8\"\n#EXT-X-STREAM-INF:BANDWIDTH=1,CODECS=\"avc1,mp4a\",RESOLUTION=640x360,AUDIO=\"audio\"\n480p.m3u8\n";
        assert_eq!(master_renditions(master), [("audio_128k".to_string(), false), ("480p".to_string(), true)]);
        let media = "#EXTM3U\n#EXT-X-MEDIA-SEQUENCE:4\n#EXT-X-PROGRAM-DATE-TIME:2026-12-23T10:00:08.000Z\n#EXTINF:2.00000,\n../cmaf/480p/seg_00004.m4s\n#EXT-X-PROGRAM-DATE-TIME:2026-12-23T10:00:10.000Z\n#EXT-X-PART:DURATION=0.50000,URI=\"../cmaf/480p/part_00005.0.m4s\",INDEPENDENT=YES\n#EXTINF:2.00000,\n../cmaf/480p/seg_00005.m4s\n#EXT-X-PROGRAM-DATE-TIME:2026-12-23T10:00:12.000Z\n#EXT-X-PART:DURATION=0.50000,URI=\"../cmaf/480p/part_00006.0.m4s\"\n#EXT-X-PRELOAD-HINT:TYPE=PART,URI=\"../cmaf/480p/part_00006.1.m4s\"\n";
        let (segs, ended) = media_segments(media);
        assert!(!ended);
        assert_eq!(segs.iter().map(|s| s.n).collect::<Vec<_>>(), [4, 5]);
        assert_eq!(segs[1].start_ms - segs[0].start_ms, 2000.0);
        let dvr = Dvr { renditions: vec![LiveRendition { id: "480p".into(), variant: true, segments: segs, ended: false }] };
        assert_eq!(dvr.edge_ms().unwrap() - dvr.window_start_ms().unwrap(), 4000.0);
    }
}
