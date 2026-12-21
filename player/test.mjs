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
