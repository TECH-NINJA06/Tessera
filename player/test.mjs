// The player's QoE logic, without a browser: `node player/test.mjs`.
import assert from "node:assert/strict";
import { QoeTracker } from "./tessera-player.js";

let t = 1_000;
const q = new QoeTracker("sess-0123456789", () => t);
q.requested();
t += 850;
assert.equal(q.playing(), "start", "first frames start the session");
assert.equal(q.startupMs, 850);
assert.equal(q.switched(800_000, "360p"), null, "the first rung is not a switch");
t += 10_000;
assert.equal(q.waiting(), "rebuffer");
t += 1_500;
assert.equal(q.playing(), null);
assert.equal(q.switched(3_000_000, "720p"), "bitrate");
t += 5_000;
let b = q.beacon("heartbeat");
assert.deepEqual(
  [b.startup_ms, b.watch_ms, b.rebuffer_count, b.rebuffer_ms, b.bitrate, b.rung, b.bitrate_switches],
  [850, 15_000, 1, 1_500, 3_000_000, "720p", 1],
);
q.paused();
t += 60_000; // paused time is not watch time
b = q.beacon("heartbeat");
assert.equal(b.watch_ms, 15_000);
assert.equal(q.waiting(), "rebuffer", "a stall after a pause still counts");
assert.equal(q.failed("network"), "error");
assert.equal(q.beacon("error").error, "network");
assert.equal(new QoeTracker("x").waiting(), null, "no rebuffer before startup");
console.log("player QoE tests passed");

// Week 29: codec families and the H.264 fallback.
import { codecFamily, parseMasterVariants, selectVariants, DecodeHealth } from "./tessera-player.js";

const master = `#EXTM3U
#EXT-X-STREAM-INF:BANDWIDTH=450000,AVERAGE-BANDWIDTH=300000,CODECS="av01.0.01M.08,mp4a.40.2",RESOLUTION=640x360,FRAME-RATE=25.000,AUDIO="128k"
av1_360p/media.m3u8
#EXT-X-STREAM-INF:BANDWIDTH=900000,AVERAGE-BANDWIDTH=600000,CODECS="avc1.64001e,mp4a.40.2",RESOLUTION=640x360,FRAME-RATE=25.000,AUDIO="128k"
360p/media.m3u8
#EXT-X-STREAM-INF:BANDWIDTH=500000,AVERAGE-BANDWIDTH=400000,CODECS="avc1.640015,mp4a.40.2",RESOLUTION=426x240,FRAME-RATE=25.000,AUDIO="64k"
240p/media.m3u8
`;
const variants = parseMasterVariants(master);
assert.deepEqual(variants.map((v) => [v.uri, codecFamily(v.codecs), v.height]), [["av1_360p/media.m3u8", "av1", 360], ["360p/media.m3u8", "h264", 360], ["240p/media.m3u8", "h264", 240]]);
const modern = (t) => /avc1|av01|mp4a/.test(t);
const legacy = (t) => !t.includes("av01"); // a browser without AV1 decode
assert.equal(selectVariants(variants, modern).family, "av1", "AV1 where it decodes");
const old = selectVariants(variants, legacy);
assert.deepEqual([old.family, old.variants.map((v) => v.uri)], ["h264", ["360p/media.m3u8", "240p/media.m3u8"]], "H.264 elsewhere");
assert.equal(selectVariants(variants, modern, ["av1"]).family, "h264", "EC-M09: the session gave up on AV1");
assert.equal(selectVariants(variants, () => false).family, null);
const h = new DecodeHealth(0.1, 120);
assert.equal(h.sample(0, 0), null);
assert.equal(h.sample(250, 5), null, "2% dropped is fine");
assert.equal(h.sample(500, 70), "fallback", "26% dropped is not");
console.log("player codec tests passed");

// Week 31: content steering. The CDN in beacons, and one codec family per pathway.
import { cdnOf, levelsToDrop, parseDashLocations } from "./tessera-player.js";

const edge = "https://edge.example";
assert.equal(cdnOf("https://a.example/PID/cmaf/360p/seg_00001.m4s?t=D&cdn=cdn-a&cat=X", edge), "cdn-a");
assert.equal(cdnOf("/PID/cmaf/360p/seg_00001.m4s?t=D", edge), "edge", "no CDN: the edge itself");
assert.equal(cdnOf("https://d111.cloudfront.net/tessera/A/R/cmaf/x.m4s?t=D", edge), "d111.cloudfront.net", "a bucket CDN");
const locations = parseDashLocations(`<MPD type="static">
  <BaseURL serviceLocation="cdn-a">https://a.example/PID/</BaseURL>
  <BaseURL serviceLocation="cdn-b">https://b.example/PID/</BaseURL>
  <Period><Representation><BaseURL>captions/cc.vtt?t=D</BaseURL></Representation></Period></MPD>`);
assert.deepEqual(locations.map((l) => l.id), ["cdn-a", "cdn-b"]);
assert.equal(cdnOf("https://b.example/PID/cmaf/720p/seg_00002.m4s?t=D&cat=X&cat=Y", edge, locations), "cdn-b");
assert.equal(cdnOf("http://[", edge), null);

t = 0;
const s = new QoeTracker("sess-0123456789", () => t);
assert.equal(s.beacon("start").cdn, undefined, "unknown until a segment arrives");
s.requested();
assert.equal(s.served("cdn-a"), null);
s.playing();
assert.equal(s.beacon("start").cdn, "cdn-a");
assert.equal(s.served("cdn-a"), null);
assert.equal(s.served("cdn-b"), "heartbeat", "a pathway switch is reported at once");
assert.equal(s.beacon("heartbeat").cdn, "cdn-b");

const ladder = ["av01.0.04M.08", "avc1.64001e", "av01.0.01M.08", "avc1.640015"];
assert.deepEqual(levelsToDrop(ladder, "h264"), [2, 0], "highest index first");
assert.deepEqual(levelsToDrop(ladder, "hevc"), [], "never drops every level");
assert.deepEqual(levelsToDrop(ladder, null), []);
console.log("player steering tests passed");
// Phase 4: P2P delivery. Consent, stream ids, hash checks (corrupt, swapped, stale, unlisted) and byte shares.
import { consentGiven, segmentRef, rungOfPlaylist, SegmentVerifier, sha256Hex, p2pCoreConfig, hashesUrl } from "./tessera-player.js";

assert.equal(await consentGiven(null, undefined), false, "off by default");
assert.equal(await consentGiven("", undefined), true, "a bare p2p-consent attribute consents");
assert.equal(await consentGiven("denied", undefined), false);
assert.equal(await consentGiven("granted", () => false), false, "the callback wins");
assert.equal(await consentGiven(null, async () => true), true);
assert.equal(await consentGiven(null, () => { throw new Error("cmp down"); }), false);

assert.deepEqual(segmentRef("https://edge.example/PID/cmaf/720p/seg_00003.m4s?t=D&cdn=a"), { rung: "720p", path: "cmaf/720p/seg_00003.m4s", offset: 0 });
assert.deepEqual(segmentRef("https://d1.cloudfront.net/tessera/A/R/cmaf/360p/chunk_00001.mp4?t=X", { start: 4096, end: 8191 }), { rung: "360p", path: "cmaf/360p/chunk_00001.mp4", offset: 4096 });
assert.equal(segmentRef("https://edge.example/PID/hls/720p/media.m3u8"), null);
assert.equal(rungOfPlaylist("https://cdn-b.example/PID/hls/audio_128k/media.m3u8?t=D&cdn=cdn-b"), "audio_128k", "same id on every CDN pathway");
assert.equal(rungOfPlaylist("/PID/hls/master.m3u8"), null);

const { createHash } = await import("node:crypto");
const enc = (s) => new TextEncoder().encode(s).buffer;
const hex = (b) => createHash("sha256").update(Buffer.from(b)).digest("hex");
const seg = (rev, rung, n) => enc(`${rev}|${rung}|${n}`.repeat(8));
assert.equal(await sha256Hex(seg("r1", "720p", 1)), hex(seg("r1", "720p", 1)));
const list = (rung) => ({ revision: "r1", rung, init: { path: `cmaf/${rung}/init.mp4`, size: 4, sha256: hex(enc("init")) },
  segments: [1, 2].map((n) => ({ path: `cmaf/${rung}/seg_0000${n}.m4s`, size: seg("r1", rung, n).byteLength, sha256: hex(seg("r1", rung, n)) })) });
let loads = 0;
const v = new SegmentVerifier(async (rung) => { loads += 1; return list(rung); });
const url = (rung, n) => `https://edge.example/PID/cmaf/${rung}/seg_0000${n}.m4s?t=D`;
assert.equal(await v.verify(url("720p", 1), undefined, seg("r1", "720p", 1)), true, "the committed bytes");
const corrupt = new Uint8Array(seg("r1", "720p", 1).slice(0));
corrupt[3] ^= 1;
assert.equal(await v.verify(url("720p", 1), undefined, corrupt.buffer), false, "corrupted");
assert.equal(await v.verify(url("720p", 1), undefined, seg("r1", "720p", 2)), false, "swapped");
assert.equal(await v.verify(url("720p", 2), undefined, seg("r0", "720p", 2)), false, "an older revision's segment");
assert.equal(await v.verify(url("720p", 2), undefined, seg("r1", "360p", 2)), false, "another rung's");
assert.equal(await v.verify(url("720p", 9), undefined, seg("r1", "720p", 9)), false, "not in the list");
assert.equal(await v.verify("https://evil.example/x.m4s", undefined, seg("r1", "720p", 1)), false, "not a media path");
assert.deepEqual([v.verified, v.rejected, loads], [1, 6, 1], "one hash list fetch per rung");
const failing = new SegmentVerifier(async () => { throw new Error("edge down"); });
assert.equal(await failing.verify(url("720p", 1), undefined, seg("r1", "720p", 1)), false, "no list, no peer bytes");

const cfg = { enabled: true, swarm_id: "tsX", trackers: ["wss://relay.example/tracker?token=T"], ice_servers: [{ urls: ["stun:relay.example:3478"] }],
  streams: [{ rung: "720p", info_hash: "h", hashes: "/PID/p2p/720p?t=D" }] };
let rejectedUrls = [];
const core = p2pCoreConfig(cfg, v, (u) => rejectedUrls.push(u));
assert.deepEqual([core.announceTrackers, core.swarmId, core.rtcConfig.iceServers.length], [cfg.trackers, "tsX", 1]);
assert.equal(core.streamIdBuilder({ runtimeId: "https://edge.example/PID/hls/720p/media.m3u8?t=D", defaultStreamId: "main0" }), "720p");
assert.equal(core.streamIdBuilder({ runtimeId: "blob:x", defaultStreamId: "main0" }), "main0");
assert.equal(await core.validateP2PSegment(url("720p", 2), undefined, seg("r1", "720p", 1)), false);
assert.deepEqual(rejectedUrls, [url("720p", 2)]);
assert.equal(hashesUrl(cfg, "720p", "https://edge.example"), "https://edge.example/PID/p2p/720p?t=D");
assert.equal(hashesUrl(cfg, "1080p", "https://edge.example"), null);

const share = new QoeTracker("sess-0123456789", () => 0);
assert.equal(share.beacon("heartbeat").p2p_bytes, undefined, "no byte counts before any segment");
share.delivered(3_000, "http");
share.delivered(7_000, "p2p");
share.delivered(-1, "p2p");
share.p2pRejected = 2;
const sb = share.beacon("heartbeat");
assert.deepEqual([sb.p2p_bytes, sb.cdn_bytes, sb.p2p_rejected], [7_000, 3_000, 2]);
console.log("player P2P tests passed");

// Phase 4: clips start at 0; clip-offset maps back to the parent's timeline.
import { parentTime } from "./tessera-player.js";
assert.equal(parentTime(null, 2.5), 2.5, "not a clip");
assert.equal(parentTime("40", 2.5), 42.5);
assert.equal(parentTime("nope", 1), 1);
assert.equal(parentTime("-3", 1), 1);
console.log("player clip tests passed");

// Phase 4: HDR. HDR variants only on HDR displays; SDR (tone-mapped) everywhere else.
import { isHdrRange, hdrDisplay, rungLabel } from "./tessera-player.js";

const hdrMaster = `#EXTM3U
#EXT-X-STREAM-INF:BANDWIDTH=450000,CODECS="av01.0.01M.08,mp4a.40.2",RESOLUTION=640x360,VIDEO-RANGE=SDR,AUDIO="128k"
av1_360p/media.m3u8
#EXT-X-STREAM-INF:BANDWIDTH=520000,CODECS="av01.0.01M.10,mp4a.40.2",RESOLUTION=640x360,VIDEO-RANGE=PQ,AUDIO="128k"
hdr_av1_360p/media.m3u8
#EXT-X-STREAM-INF:BANDWIDTH=700000,CODECS="hvc1.2.4.L63.90,mp4a.40.2",RESOLUTION=640x360,VIDEO-RANGE=PQ,AUDIO="128k"
hdr_hevc_360p/media.m3u8
#EXT-X-STREAM-INF:BANDWIDTH=900000,CODECS="avc1.64001e,mp4a.40.2",RESOLUTION=640x360,VIDEO-RANGE=SDR,AUDIO="128k"
360p/media.m3u8
`;
const hv = parseMasterVariants(hdrMaster);
assert.deepEqual(hv.map((v) => v.range), ["SDR", "PQ", "PQ", "SDR"]);
assert.equal(parseMasterVariants(master)[0].range, "SDR", "no VIDEO-RANGE means SDR");
const appleTv = (t) => /avc1|hvc1|mp4a/.test(t); // HEVC, no AV1
const chrome = (t) => /avc1|av01|mp4a/.test(t); // AV1, no HEVC
const pick = (dec, hdr, avoid = []) => {
  const s = selectVariants(hv, dec, avoid, hdr);
  return [s.family, s.range, s.variants.map((v) => v.uri)];
};
assert.deepEqual(pick(appleTv, true), ["hevc", "PQ", ["hdr_hevc_360p/media.m3u8"]], "Apple TV on an HDR screen: HEVC PQ");
assert.deepEqual(pick(appleTv, false), ["h264", "SDR", ["360p/media.m3u8"]], "same device, SDR screen: tone-mapped H.264");
assert.deepEqual(pick(chrome, true), ["av1", "PQ", ["hdr_av1_360p/media.m3u8"]], "HDR browser with AV1");
assert.deepEqual(pick(chrome, false), ["av1", "SDR", ["av1_360p/media.m3u8"]], "SDR browser never gets PQ");
assert.deepEqual(pick(chrome, true, ["av1"]), ["h264", "SDR", ["360p/media.m3u8"]], "no HEVC and AV1 given up: SDR H.264");
assert.equal(selectVariants(hv, (t) => /avc1|mp4a/.test(t), [], true).range, "SDR", "an HDR screen without HDR codecs falls back");
assert.deepEqual([isHdrRange("PQ"), isHdrRange("HLG"), isHdrRange("SDR"), isHdrRange(undefined)], [true, true, false, false]);
assert.equal(hdrDisplay({ matchMedia: (q) => ({ matches: q === "(dynamic-range: high)" }) }), true);
assert.equal(hdrDisplay({ matchMedia: () => ({ matches: false }) }), false);
assert.equal(hdrDisplay({}), false, "no matchMedia: assume SDR");
assert.equal(hdrDisplay({ matchMedia: () => { throw new Error("x"); } }), false);
const hdrLevels = hv.map((v) => v.codecs.split(",")[0]);
assert.deepEqual(levelsToDrop(hdrLevels, "av1", hv.map((v) => v.range), "SDR"), [3, 2, 1], "keep SDR AV1 only");
assert.deepEqual(levelsToDrop(hdrLevels, "hevc", hv.map((v) => v.range), "PQ"), [3, 1, 0]);
assert.deepEqual(levelsToDrop(hdrLevels, "av1"), [3, 2], "no range: family only, as before");
assert.deepEqual([rungLabel("hevc", "PQ", 720), rungLabel("av1", "HLG", 360), rungLabel("av1", "SDR", 360), rungLabel("h264", null, 240)], ["hdr_hevc_720p", "hdr_av1_360p", "av1_360p", "240p"]);
console.log("player HDR tests passed");
