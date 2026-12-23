// TV packages and receiver flows, without devices: `node tv/test.mjs`.
import assert from "node:assert/strict";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { register } from "node:module";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { pathToFileURL } from "node:url";
import { gunzipSync } from "node:zlib";
import * as pkg from "./package.mjs";

const PLAYER = join(pkg.TV, "..", "player", "tessera-player.js");
const out = mkdtempSync(join(tmpdir(), "tessera-tv-test-"));
const opts = { edge: "https://edge.example", backendUrl: "https://app.example/tv/device-url", playbackId: "Xb3kT9qLmN2pR7sV4wY6zA1c" };
const names = (files) => files.map((f) => f.name);
const file = (files, n) => files.find((f) => f.name === n)?.data;

// ---- Roku: the sideload zip ----
const roku = pkg.readZip(readFileSync(pkg.buildRoku(out, opts)));
assert.equal(roku[0].name, "manifest", "manifest first, at the zip root (no enclosing folder)");
for (const n of ["source/main.brs", "components/MainScene.xml", "components/MainScene.brs", "components/HttpTask.xml", "components/HttpTask.brs", "images/splash_fhd.png"]) assert.ok(names(roku).includes(n), n);
assert.ok(roku.every((f) => !f.name.startsWith("/") && !f.name.includes("\\")), "relative, forward-slash paths");
const manifest = file(roku, "manifest").toString();
assert.match(manifest, /^tessera_backend_url=https:\/\/app\.example\/tv\/device-url$/m);
assert.match(manifest, /^tessera_playback_id=Xb3kT9qLmN2pR7sV4wY6zA1c$/m);
assert.match(manifest, /^ui_resolutions=fhd$/m);
assert.deepEqual(pkg.pngSize(file(roku, "images/splash_fhd.png")), [1920, 1080]);
assert.deepEqual(pkg.pngSize(file(roku, "images/icon_focus_hd.png")), [290, 218]);
assert.deepEqual(pkg.lintRoku(roku), []);
const main = file(roku, "components/MainScene.brs").toString();
assert.match(main, /streamFormat = "hls"/, "HLS through a Video node");
assert.match(main, /sendBeacon\("start"/, "QoE beacons");
const code = roku.filter((f) => !f.name.endsWith(".png")).map((f) => f.data.toString()).join("\n");
assert.doesNotMatch(code, /AddHeader\("(Authorization|Cookie)|EnableCookies|ak_[0-9a-f]{8}/i, "no API keys, auth headers or cookies on the device");

// The linter catches what would break a sideload.
const broken = (name, edit) => roku.map((f) => (f.name === name ? { name, data: Buffer.from(edit(f.data.toString())) } : f));
assert.ok(pkg.lintRoku(broken("components/MainScene.brs", (s) => s.replace("    end if\nend sub\n\nsub onDeviceUrl", "end sub\n\nsub onDeviceUrl"))).some((e) => /end sub closes if/.test(e)));
assert.ok(pkg.lintRoku(broken("components/MainScene.brs", (s) => s.replace('"onHeartbeat"', '"onHeartbeets"'))).some((e) => /callback onHeartbeets/.test(e)));
assert.ok(pkg.lintRoku(broken("components/MainScene.brs", (s) => s.replace('findNode("status")', 'findNode("satus")'))).some((e) => /no such id/.test(e)));
assert.ok(pkg.lintRoku(broken("components/MainScene.xml", (s) => s.replace("</children>", ""))).some((e) => /closes|unclosed/.test(e)));
assert.ok(pkg.lintRoku(broken("manifest", (s) => s.replace(/^title=.*\n/m, ""))).includes("manifest: no title"));
assert.ok(pkg.lintRoku(broken("source/main.brs", (s) => s.replace('"MainScene"', '"MainScreen"'))).some((e) => /no component MainScreen/.test(e)));
assert.deepEqual(pkg.lintRoku(roku.map((f) => ({ ...f, name: `tessera/${f.name}` }))), ["no manifest at the package root"]);
assert.deepEqual(pkg.lintBrightScript("if a then b = 1\nif c\n  d()\nelse if e then\nend if\nfor each x in y\nend for\n").errors, [], "single-line and block ifs");
console.log("roku package tests passed");

// ---- Tizen: .wgt (a zip with config.xml at its root) ----
const wgt = pkg.readZip(readFileSync(pkg.buildTizen(out, opts)));
for (const n of ["config.xml", "index.html", "app.js", "app.css", "config.js", "tessera-player.js", "icon.png"]) assert.ok(names(wgt).includes(n), n);
assert.deepEqual(file(wgt, "tessera-player.js"), readFileSync(PLAYER), "wraps the same tessera-player.js");
assert.match(file(wgt, "config.js").toString(), /"backendUrl":"https:\/\/app\.example\/tv\/device-url"/);
assert.deepEqual(pkg.lintTizen(wgt), []);
const tz = (edit) => wgt.map((f) => (f.name === "config.xml" ? { name: f.name, data: Buffer.from(edit(f.data.toString())) } : f));
assert.ok(pkg.lintTizen(tz((s) => s.replaceAll("TssraTV001", "short"))).some((e) => /10 letters/.test(e)));
assert.ok(pkg.lintTizen(tz((s) => s.replace(/.*tv\.inputdevice.*\n/, ""))).some((e) => /tv\.inputdevice/.test(e)), "remote keys need the privilege");
assert.ok(pkg.lintTizen(wgt.filter((f) => f.name !== "app.css")).some((e) => /app\.css is missing/.test(e)));
console.log("tizen package tests passed");

// ---- webOS: .ipk (ar: debian-binary, control.tar.gz, data.tar.gz) ----
const ipk = pkg.readAr(readFileSync(pkg.buildWebos(out, opts)));
assert.deepEqual(ipk.map((m) => m.name), ["debian-binary", "control.tar.gz", "data.tar.gz"]);
assert.equal(ipk[0].data.toString(), "2.0\n");
const control = pkg.readTar(gunzipSync(ipk[1].data)).find((e) => e.name === "./control").data.toString();
assert.match(control, /^Package: com\.tessera\.tv$/m);
assert.match(control, /^Architecture: all$/m);
const data = pkg.readTar(gunzipSync(ipk[2].data));
const app = "./usr/palm/applications/com.tessera.tv/";
for (const n of ["appinfo.json", "index.html", "app.js", "tessera-player.js", "icon.png", "largeIcon.png"]) assert.ok(data.some((e) => e.name === app + n), n);
assert.ok(data.some((e) => e.name === "./usr/palm/packages/com.tessera.tv/packageinfo.json"));
const webos = data.filter((e) => e.name.startsWith(app) && e.type === "0").map((e) => ({ name: e.name.slice(app.length), data: Buffer.from(e.data) }));
assert.deepEqual(pkg.lintWebos(webos), []);
const info = JSON.parse(file(webos, "appinfo.json"));
assert.deepEqual([info.type, info.main, info.disableBackHistoryAPI], ["web", "index.html", true]);
const wo = (edit) => webos.map((f) => (f.name === "appinfo.json" ? { name: f.name, data: Buffer.from(JSON.stringify(edit(JSON.parse(f.data)))) } : f));
assert.ok(pkg.lintWebos(wo((i) => ({ ...i, disableBackHistoryAPI: false }))).some((e) => /461/.test(e)));
assert.ok(pkg.lintWebos(wo((i) => ({ ...i, id: "com.webos.mine" }))).some((e) => /reserved/.test(e)));
console.log("webos package tests passed");

// Archives round-trip (and a CRC check catches corruption).
const z = pkg.zip([{ name: "a/b.txt", data: Buffer.from("hello") }]);
assert.equal(pkg.readZip(z)[0].data.toString(), "hello");
const bad = Buffer.from(z);
bad[bad.indexOf(Buffer.from("a/b.txt")) + 8] ^= 0xff;
assert.throws(() => pkg.readZip(bad), /corrupt|invalid|incorrect/i);
const long = `${"d".repeat(120)}/f.txt`;
assert.equal(pkg.readTar(pkg.tar([{ name: long, data: "x" }])).find((e) => e.type === "0").name, long, "ustar prefix for long paths");
rmSync(out, { recursive: true, force: true });

// ---- Simulated receivers (module hooks map the apps' player imports to player/tessera-player.js) ----
const playerUrl = pathToFileURL(PLAYER).href;
register(`data:text/javascript,${encodeURIComponent(`export async function resolve(s, c, next) {
  if (s === "/player.js" || (s === "./tessera-player.js" && String(c.parentURL).includes("/tv/web/"))) return { url: ${JSON.stringify(playerUrl)}, shortCircuit: true };
  return next(s, c);
}`)}`);

// Cast Web Receiver against a fake CAF: a LOAD with only customData plays the token URL with fMP4 HLS; beacons flow.
const beacons = [];
const handlers = {};
let interceptor;
let started;
let clock = 1_000;
const pm = {
  setMessageInterceptor: (type, fn) => type === "LOAD" && (interceptor = fn),
  addEventListener: (type, fn) => (handlers[type] = fn),
  getCurrentTimeSec: () => 7.4,
};
class ErrorData {
  constructor(type) {
    this.type = type;
  }
}
globalThis.cast = {
  framework: {
    CastReceiverContext: { getInstance: () => ({ getPlayerManager: () => pm, start: (o) => (started = o) }) },
    CastReceiverOptions: class {},
    messages: { MessageType: { LOAD: "LOAD" }, ErrorData, ErrorType: { LOAD_FAILED: "LOAD_FAILED" } },
    events: { EventType: { PLAYING: "PLAYING", BUFFERING: "BUFFERING", PAUSE: "PAUSE", BITRATE_CHANGED: "BITRATE_CHANGED", ERROR: "ERROR", MEDIA_FINISHED: "MEDIA_FINISHED" } },
  },
};
Object.defineProperty(globalThis, "navigator", { configurable: true, value: { sendBeacon: (url, blob) => (beacons.push({ url, blob }), true) } });
const realInterval = globalThis.setInterval;
let heartbeat;
globalThis.setInterval = (fn) => (heartbeat = fn);
const realNow = Date.now;
Date.now = () => clock;
await import(pathToFileURL(join(pkg.TV, "cast", "receiver.js")).href);
globalThis.setInterval = realInterval;
assert.equal(started.useShakaForHls, true, "Shaka for CMAF HLS");
const req = interceptor({ media: { contentId: "Pid123", customData: { tessera: 1, playbackId: "Pid123", edge: "https://edge.example", token: "dv1.cast.9.m", format: "hls" } } });
assert.deepEqual([req.media.contentUrl, req.media.contentType, req.media.hlsSegmentFormat, req.media.hlsVideoSegmentFormat],
  ["https://edge.example/Pid123.m3u8?token=dv1.cast.9.m", "application/vnd.apple.mpegurl", "fmp4", "fmp4"]);
clock += 1_200;
handlers.PLAYING();
handlers.BUFFERING({ isBuffering: true });
clock += 500;
handlers.BUFFERING({ isBuffering: false });
heartbeat();
handlers.MEDIA_FINISHED();
const sent = await Promise.all(beacons.map(async (b) => ({ url: b.url, type: b.blob.type, body: JSON.parse(await b.blob.text()) })));
assert.deepEqual(sent.map((b) => b.body.event), ["start", "rebuffer", "heartbeat", "end"]);
assert.ok(sent.every((b) => b.url === "https://edge.example/Pid123/beacon" && b.type === "text/plain"), "text/plain: no preflight, no credentials");
assert.deepEqual([sent[0].body.startup_ms, sent[0].body.player, sent[0].body.format, sent[0].body.position_s, sent[3].body.rebuffer_ms], [1_200, "tessera-cast/0.1", "hls", 7, 500]);
const warn = console.warn;
console.warn = () => {};
assert.ok(interceptor({ media: { contentId: "file:///etc/passwd" } }) instanceof ErrorData, "refuses non-http media");
console.warn = warn;
Date.now = realNow;
console.log("cast receiver flow tests passed");

// The Tizen/webOS app: deep link, device URL from the customer's backend without cookies, a TV-mode player.
const tv = await import(pathToFileURL(join(pkg.TV, "web", "app.js")).href);
const device = { playback_id: "Pid123", token: "dv1.webos.9.m", hls_url: "https://edge.example/Pid123.m3u8?token=dv1.webos.9.m", beacon_url: "https://edge.example/Pid123/beacon" };
assert.deepEqual(tv.playerAttributes({ edge: "https://edge.example/" }, "Pub1", null), { edge: "https://edge.example", "playback-id": "Pub1" });
assert.deepEqual(tv.playerAttributes({}, "Pid123", device), { edge: "https://edge.example", "playback-id": "Pid123", token: "dv1.webos.9.m" });
assert.throws(() => tv.playerAttributes({}, "x", { token: "t" }), /hls_url/);
assert.equal(tv.deviceUrlRequest({ backendUrl: "https://app.example/tv?k=1" }, "P 1", "tizen"), "https://app.example/tv?k=1&playback_id=P+1&device=tizen");
assert.equal(tv.launchPlaybackId({ webOSSystem: { launchParams: '{"contentId":"Deep1"}' } }), "Deep1");
const tizenWin = (data) => ({ tizen: { tvinputdevice: { registerKey() {} }, application: { getCurrentApplication: () => ({ getRequestedAppControl: () => ({ appControl: { data } }), exit: () => "exited" }) } } });
assert.equal(tv.launchPlaybackId(tizenWin([{ key: "PAYLOAD", value: ['{"contentId":"Deep2"}'] }])), "Deep2");
assert.equal(tv.launchPlaybackId({}), null);
assert.deepEqual([tv.platformOf(tizenWin([])), tv.platformOf({ PalmSystem: {} }), tv.platformOf({})], ["tizen", "webos", "browser"]);
assert.equal(tv.exitApp(tizenWin([])), "exited");

const registered = [];
const created = [];
const fetched = [];
const win = {
  ...tizenWin([{ key: "contentId", value: ["Pid123"] }]),
  TESSERA_CONFIG: { backendUrl: "https://app.example/tv/device-url", edge: "https://edge.example" },
  fetch: async (url, init) => (fetched.push({ url, init }), { ok: true, json: async () => device }),
  document: {
    getElementById: (id) => (id === "stage" ? { prepend: (el) => created.push(el) } : { textContent: "" }),
    createElement: (tag) => ({ tag, attrs: {}, setAttribute(k, v) { this.attrs[k] = v; }, addEventListener() {} }),
  },
};
win.tizen.tvinputdevice.registerKey = (k) => registered.push(k);
await tv.main(win);
assert.deepEqual(registered, tv.TIZEN_MEDIA_KEYS, "Tizen media keys registered");
assert.deepEqual(fetched, [{ url: "https://app.example/tv/device-url?playback_id=Pid123&device=tizen", init: { credentials: "omit" } }]);
assert.equal(created[0].tag, "tessera-player");
assert.deepEqual(created[0].attrs, { tv: "", autoplay: "", label: "Video", edge: "https://edge.example", "playback-id": "Pid123", token: "dv1.webos.9.m" });
console.log("tv app flow tests passed");
