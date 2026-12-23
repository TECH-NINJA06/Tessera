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

// Phase 5: smart TV and casting.
import { isTvDevice, tvKeyAction, tvCommand, engineFor, castLoadRequest, receiverMedia, castBeaconTarget, CastState } from "./tessera-player.js";

const uas = {
  chromecast: "Mozilla/5.0 (X11; Linux armv7l) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/114.0.0.0 Safari/537.36 CrKey/1.56.500000 DeviceType/AndroidTV",
  tizen: "Mozilla/5.0 (SMART-TV; LINUX; Tizen 6.5) AppleWebKit/537.36 (KHTML, like Gecko) 85.0.4183.93/6.5 TV Safari/537.36",
  webos: "Mozilla/5.0 (Web0S; Linux/SmartTV) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/94.0.4606.128 Safari/537.36 WebAppManager",
  firetv: "Mozilla/5.0 (Linux; Android 9; AFTMM Build/PS7233) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/96.0 Mobile Safari/537.36",
};
for (const [name, ua] of Object.entries(uas)) assert.equal(isTvDevice(ua), true, name);
assert.equal(isTvDevice("Mozilla/5.0 (Macintosh; Intel Mac OS X 14_0) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.0 Safari/605.1.15"), false);
assert.equal(isTvDevice(undefined), false);

// Remote keys: Tizen and webOS send keyCodes (back is 10009 and 461), browsers send names.
assert.deepEqual([37, 39, 38, 40, 13, 10009, 461, 415, 19, 10252, 413, 417, 412].map((keyCode) => tvKeyAction({ keyCode })),
  ["left", "right", "up", "down", "ok", "back", "back", "play", "pause", "playpause", "stop", "ff", "rw"]);
assert.equal(tvKeyAction({ key: "MediaPlayPause", keyCode: 0 }), "playpause");
assert.equal(tvKeyAction({ key: "XF86Back" }), "back");
assert.equal(tvKeyAction({ key: "a", keyCode: 65 }), null);
assert.deepEqual(tvCommand("left", 5, 100), { seek: 0 }, "never before 0");
assert.deepEqual(tvCommand("right", 95, 100), { seek: 99.5 }, "never past the end");
assert.deepEqual(tvCommand("ff", 10, 100), { seek: 40 });
assert.deepEqual(tvCommand("rw", 50, NaN), { seek: 20 }, "unknown duration");
assert.deepEqual(tvCommand("right", 10, Infinity, 5), { seek: 15 });
assert.deepEqual([tvCommand("ok"), tvCommand("stop"), tvCommand("back"), tvCommand("up"), tvCommand(null)],
  [{ toggle: true }, { pause: true, seek: 0 }, { back: true }, { controls: true }, null]);

// AirPlay needs native HLS on Safari; TVs without MSE play natively; elsewhere hls.js.
assert.equal(engineFor({ format: "hls", nativeHls: true, mse: true, airplay: true }), "native", "Safari with AirPlay");
assert.equal(engineFor({ format: "hls", nativeHls: true, mse: false, airplay: false }), "native", "iOS");
assert.equal(engineFor({ format: "hls", nativeHls: true, mse: true, airplay: false }), "hlsjs", "airplay=off");
assert.equal(engineFor({ format: "hls", nativeHls: false, mse: true, airplay: false }), "hlsjs");
assert.equal(engineFor({ format: "dash", nativeHls: true, mse: true, airplay: true }), "shaka");

// Cast LOAD: the token rides in the URL (receivers send no headers), CMAF segment formats are set.
const load = castLoadRequest({ edge: "https://edge.example", playbackId: "Pid123", token: "dv1.cast.99.x+y", title: "Intro", position: 12.5 });
assert.equal(load.media.contentUrl, "https://edge.example/Pid123.m3u8?token=dv1.cast.99.x%2By");
assert.deepEqual([load.media.contentType, load.media.hlsSegmentFormat, load.media.hlsVideoSegmentFormat, load.media.streamType], ["application/vnd.apple.mpegurl", "fmp4", "fmp4", "BUFFERED"]);
assert.deepEqual([load.currentTime, load.autoplay, load.media.metadata.title, load.media.customData.playbackId], [12.5, true, "Intro", "Pid123"]);
const dashLoad = castLoadRequest({ edge: "https://edge.example", playbackId: "Pid123", format: "dash" });
assert.deepEqual([dashLoad.media.contentUrl, dashLoad.media.contentType, dashLoad.media.hlsSegmentFormat], ["https://edge.example/Pid123.mpd", "application/dash+xml", undefined]);
assert.equal(castLoadRequest({ edge: "e", playbackId: "p", position: -3 }).currentTime, 0);

// The receiver accepts a full LOAD, or one with only customData (e.g. from a Roku-style or custom sender).
assert.equal(receiverMedia(load.media).contentUrl, load.media.contentUrl);
const bare = receiverMedia({ contentId: "Pid123", customData: { playbackId: "Pid123", edge: "https://edge.example", token: "dv1.cast.99.m", format: "hls" } });
assert.deepEqual([bare.contentUrl, bare.hlsSegmentFormat], ["https://edge.example/Pid123.m3u8?token=dv1.cast.99.m", "fmp4"]);
assert.equal(receiverMedia({ contentId: "https://edge.example/X.mpd?token=t" }).contentType, "application/dash+xml");
assert.throws(() => receiverMedia({ contentId: "javascript:alert(1)" }), /http\(s\)/);
assert.deepEqual(castBeaconTarget("https://cdn.example/base/Pid123.m3u8?token=x"), { edge: "https://cdn.example/base", playbackId: "Pid123" });
assert.equal(castBeaconTarget("not a url"), null);

// Sender cast state: connecting loads at the local position; disconnecting resumes locally at the remote one.
const cs = new CastState();
assert.equal(cs.buttonVisible, false);
assert.equal(cs.update("NOT_CONNECTED"), null);
assert.equal(cs.buttonVisible, true);
assert.equal(cs.update("CONNECTING"), null);
assert.deepEqual(cs.update("CONNECTED", { localTime: 42, localPlaying: true }), { load: true, position: 42, playing: true });
assert.equal(cs.update("CONNECTED", { localTime: 50 }), null, "already connected");
assert.deepEqual(cs.update("NOT_CONNECTED", { remoteTime: 97 }), { resume: true, position: 97 });
assert.equal(cs.update("NO_DEVICES_AVAILABLE"), null);
assert.equal(cs.buttonVisible, false);
assert.equal(cs.update("SOMETHING_NEW"), null, "unknown states keep the current one");
console.log("player TV and casting tests passed");

// Phase 5: DRM. License URLs from the edge become hls.js and Shaka EME settings; FairPlay on Safari reads skd:// URIs.
import { drmConfigUrl, drmKeySystems, hlsDrmConfig, shakaDrmConfig, skdUri, fairplayAccessConfig } from "./tessera-player.js";
assert.equal(drmConfigUrl("https://e.example", "P1", "a b"), "https://e.example/P1/drm?token=a%20b");
assert.equal(drmConfigUrl("https://e.example", "P1", null), "https://e.example/P1/drm");
const drm = {
  kid: "0dc3ec4f-7683-548b-81e7-3c64e582e136",
  license_token: "LT",
  key_systems: {
    "org.w3.clearkey": { system: "clearkey", license_url: "https://e/P1/drm/clearkey?lt=LT", available: true },
    "com.widevine.alpha": { system: "widevine", license_url: "https://e/P1/drm/widevine?lt=LT", available: true },
    "com.microsoft.playready": { system: "playready", license_url: "https://e/P1/drm/playready?lt=LT", available: false },
    "com.apple.fps": { system: "fairplay", license_url: "https://e/P1/drm/fairplay?lt=LT", certificate_url: "https://e/P1/drm/fairplay/certificate?lt=LT", available: true },
  },
};
assert.deepEqual(drmKeySystems(drm).map(([k]) => k), ["com.apple.fps", "com.widevine.alpha", "org.w3.clearkey"], "unavailable systems are skipped; FairPlay first, ClearKey last");
assert.deepEqual(hlsDrmConfig(drm), {
  emeEnabled: true,
  drmSystems: {
    "com.apple.fps": { licenseUrl: "https://e/P1/drm/fairplay?lt=LT", serverCertificateUrl: "https://e/P1/drm/fairplay/certificate?lt=LT" },
    "com.widevine.alpha": { licenseUrl: "https://e/P1/drm/widevine?lt=LT" },
    "org.w3.clearkey": { licenseUrl: "https://e/P1/drm/clearkey?lt=LT" },
  },
});
assert.deepEqual(shakaDrmConfig(drm), {
  servers: { "com.apple.fps": "https://e/P1/drm/fairplay?lt=LT", "com.widevine.alpha": "https://e/P1/drm/widevine?lt=LT", "org.w3.clearkey": "https://e/P1/drm/clearkey?lt=LT" },
  advanced: { "com.apple.fps": { serverCertificateUri: "https://e/P1/drm/fairplay/certificate?lt=LT" } },
});
assert.deepEqual(hlsDrmConfig(null), {}, "no DRM: hls.js unchanged");
assert.equal(shakaDrmConfig({ key_systems: {} }), null);
const skd = "skd://0dc3ec4f7683548b81e73c64e582e136";
assert.equal(skdUri(new TextEncoder().encode(skd)), skd, "UTF-8 init data");
const u16 = new Uint8Array(skd.length * 2);
[...skd].forEach((c, i) => (u16[2 * i] = c.charCodeAt(0)));
assert.equal(skdUri(u16.buffer), skd, "UTF-16LE init data");
assert.equal(skdUri(new Uint8Array([1, 2, 3])), null);
assert.equal(fairplayAccessConfig("skd")[0].initDataTypes[0], "skd");
console.log("player DRM tests passed");

// Phase 5: one beacon spec for the web player and the native SDKs (player/fixtures/beacons.json).
import { beaconBody } from "./tessera-player.js";
import { readFileSync } from "node:fs";

const spec = JSON.parse(readFileSync(new URL("./fixtures/beacons.json", import.meta.url), "utf8"));
for (const s of spec.sessions) {
  let clock = s.clock;
  const tracker = new QoeTracker(s.session_id, () => clock);
  const ctx = { format: s.context.format, viewerId: s.context.viewer_id };
  const expected = (step) => ({ ...step.body, player: spec.players.web });
  s.steps.forEach((step, i) => {
    const at = `${s.name}, step ${i}`;
    clock += step.wait || 0;
    if (step.do) {
      const event = tracker[step.do](...(step.args || [])) ?? null;
      assert.equal(event, step.emits, at);
      if (event) assert.deepEqual(beaconBody(tracker, event, ctx), expected(step), at);
    } else if (step.set) {
      tracker[{ dropped_frames: "droppedFrames", p2p_rejected: "p2pRejected" }[step.set]] = step.value;
    } else if (step.send) {
      assert.deepEqual(beaconBody(tracker, step.send, ctx, step.extra), expected(step), at);
    }
  });
}
for (const [c, family] of spec.codec_family) assert.equal(codecFamily(c), family, c);
for (const [family, range, height, label] of spec.rung_label) assert.equal(rungLabel(family, range, height), label);
for (const [u, cdn] of spec.cdn_of.cases) assert.equal(cdnOf(u, spec.cdn_of.edge), cdn, u);
assert.deepEqual(parseMasterVariants(spec.master_variants.text), spec.master_variants.variants);
const dh = new DecodeHealth(spec.decode_health.max_ratio, spec.decode_health.min_frames);
for (const [total, dropped, verdict] of spec.decode_health.samples) assert.equal(dh.sample(total, dropped), verdict, `${total}/${dropped}`);
console.log(`player beacon spec passed (${spec.sessions.length} sessions)`);

// Phase 5: live playback (LL-HLS detection, latency, the live edge indicator, DVR seek).
import { liveInfo, liveLatencyMs, liveEdge, dvrTarget } from "./tessera-player.js";

const ll = `#EXTM3U
#EXT-X-TARGETDURATION:2
#EXT-X-SERVER-CONTROL:CAN-BLOCK-RELOAD=YES,PART-HOLD-BACK=1.500
#EXT-X-PART-INF:PART-TARGET=0.500
#EXT-X-MEDIA-SEQUENCE:4
#EXTINF:2.00000,
seg_00004.m4s
#EXT-X-PART:DURATION=0.50000,URI="part_00005.0.m4s",INDEPENDENT=YES
#EXT-X-PRELOAD-HINT:TYPE=PART,URI="part_00005.1.m4s"
`;
assert.deepEqual(liveInfo(ll), { live: true, lowLatency: true, partTarget: 0.5, holdBackS: 1.5 });
assert.deepEqual(liveInfo(ll + "#EXT-X-ENDLIST\n"), { live: false, lowLatency: false, partTarget: 0.5, holdBackS: 1.5 }, "ended: plays as VOD");
assert.equal(liveInfo("#EXTM3U\n#EXTINF:4,\nseg.m4s\n").lowLatency, false, "standard live: no parts");
assert.equal(liveLatencyMs(10_000, 12_345), 2_345);
assert.equal(liveLatencyMs(undefined, 1), null);
assert.equal(liveLatencyMs(20_000, 10_000), 0, "clock skew never reports negative latency");
assert.deepEqual(liveEdge(98, 100), { atEdge: true, behindS: 2 });
assert.deepEqual(liveEdge(40, 100), { atEdge: false, behindS: 60 });
assert.deepEqual(liveEdge(10, NaN), { atEdge: false, behindS: null });
assert.equal(dvrTarget(10, 100, 30), 70);
assert.equal(dvrTarget(10, 100, 500), 10, "not before the DVR window");
assert.equal(dvrTarget(10, 100, -5), 100, "not past the live edge");
assert.equal(dvrTarget(NaN, 100, 5), null);
console.log("player live tests passed");
