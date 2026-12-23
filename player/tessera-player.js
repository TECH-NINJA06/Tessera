// <tessera-player>: Tessera's web player (spec: "web player wrapping hls.js and Shaka, with token refresh, QoE
// beacons, CMCD, captions and accessible controls").

const HLS_JS = "https://cdn.jsdelivr.net/npm/hls.js@1/dist/hls.min.js";
const SHAKA_JS = "https://cdn.jsdelivr.net/npm/shaka-player@4/dist/shaka-player.compiled.js";
const BEACON_EVERY_MS = 10_000;
// p2p-media-loader 5.1.0, hls.js integration (IIFE build with its core), pinned by SRI.
const P2P_HLSJS = "https://cdn.jsdelivr.net/npm/p2p-media-loader-hlsjs@5.1.0/dist/p2p-media-loader-hlsjs.iife.min.js";
const P2P_HLSJS_SRI = "sha384-FCmsn4dtrXY+iO7mSyq6DAhDTUPyBNo7WfAxdpZZWlsZ59gcTqvirpiNi9SotX4m";
const P2P_RESTART_MS = 60_000;
/** hls.js segment retries when another CDN can take over (its default is 6, backing off to 8 s). */
const STEERED_FRAG_POLICY = {
  default: {
    maxTimeToFirstByteMs: 5_000,
    maxLoadTimeMs: 20_000,
    timeoutRetry: { maxNumRetry: 1, retryDelayMs: 0, maxRetryDelayMs: 0 },
    errorRetry: { maxNumRetry: 1, retryDelayMs: 500, maxRetryDelayMs: 1_000 },
  },
};

/** Running QoE totals for one session; pure, so it can be tested without a browser. */
export class QoeTracker {
  constructor(sessionId, now = () => Date.now()) {
    this.sessionId = sessionId;
    this.now = now;
    this.requestedAt = null;
    this.startupMs = null;
    this.playingSince = null;
    this.watchMs = 0;
    this.stalledSince = null;
    this.rebufferCount = 0;
    this.rebufferMs = 0;
    this.bitrate = null;
    this.rung = null;
    this.bitrateSwitches = 0;
    this.droppedFrames = 0;
    this.error = null;
    this.cdn = null;
    this.p2pBytes = 0;
    this.cdnBytes = 0;
    this.p2pRejected = 0;
  }
  /** Bytes of media that arrived from `source` ("p2p" or "http"). */
  delivered(bytes, source) {
    if (!(bytes > 0)) return;
    if (source === "p2p") this.p2pBytes += bytes;
    else this.cdnBytes += bytes;
  }
  /** The viewer pressed play (or autoplay began). */
  requested() {
    if (this.requestedAt === null) this.requestedAt = this.now();
  }
  /** Frames are moving. Returns "start" on the first one. */
  playing() {
    const t = this.now();
    if (this.stalledSince !== null) {
      this.rebufferMs += t - this.stalledSince;
      this.stalledSince = null;
    }
    if (this.playingSince === null) this.playingSince = t;
    if (this.startupMs === null && this.requestedAt !== null) {
      this.startupMs = t - this.requestedAt;
      return "start";
    }
    return null;
  }
  /** Playback stopped for data after it had started. Returns "rebuffer". */
  waiting() {
    if (this.startupMs === null || this.stalledSince !== null) return null;
    this.pauseClock();
    this.stalledSince = this.now();
    this.rebufferCount += 1;
    return "rebuffer";
  }
  paused() {
    this.pauseClock();
  }
  pauseClock() {
    if (this.playingSince !== null) {
      this.watchMs += this.now() - this.playingSince;
      this.playingSince = null;
    }
  }
  /** A rendition switch (bits/s, rung name such as "720p"). Returns "bitrate". */
  switched(bitrate, rung) {
    const changed = this.bitrate !== null && bitrate !== this.bitrate;
    this.bitrate = bitrate;
    this.rung = rung;
    if (changed) {
      this.bitrateSwitches += 1;
      return "bitrate";
    }
    return null;
  }
  /** The CDN that served the last segment. Returns "heartbeat" when it changed, so
   * watch time and errors are attributed to the right CDN. */
  served(cdn) {
    if (!cdn || cdn === this.cdn) return null;
    const switched = this.cdn !== null;
    this.cdn = cdn;
    return switched && this.startupMs !== null ? "heartbeat" : null;
  }
  failed(message) {
    this.error = String(message).slice(0, 200);
    return "error";
  }
  /** The beacon body for `event` (running totals). */
  beacon(event, extra = {}) {
    const t = this.now();
    const watch = this.watchMs + (this.playingSince !== null ? t - this.playingSince : 0);
    const rebuffer = this.rebufferMs + (this.stalledSince !== null ? t - this.stalledSince : 0);
    const b = { session_id: this.sessionId, event, watch_ms: watch, rebuffer_count: this.rebufferCount, rebuffer_ms: rebuffer, bitrate_switches: this.bitrateSwitches, dropped_frames: this.droppedFrames, player: "tessera-player/0.1", ...extra };
    if (this.startupMs !== null) b.startup_ms = this.startupMs;
    if (this.bitrate !== null) b.bitrate = this.bitrate;
    if (this.rung !== null) b.rung = this.rung;
    if (this.cdn !== null) b.cdn = String(this.cdn).slice(0, 64);
    if (event === "error" && this.error) b.error = this.error;
    if (this.p2pBytes || this.cdnBytes || this.p2pRejected) Object.assign(b, { p2p_bytes: this.p2pBytes, cdn_bytes: this.cdnBytes, p2p_rejected: this.p2pRejected });
    return b;
  }
}

/** What `send` posts: the tracker's totals plus the player's format and viewer id. Native SDKs match it field for field
 * (`player/fixtures/beacons.json`). */
export function beaconBody(qoe, event, { format, viewerId } = {}, extra = {}) {
  return qoe.beacon(event, { format, ...(viewerId ? { viewer_id: String(viewerId).slice(0, 128) } : {}), ...extra });
}

/** The codec family of an HLS CODECS attribute or a DASH codecs string. */
export function codecFamily(codecs) {
  const c = String(codecs || "").toLowerCase();
  if (c.includes("av01")) return "av1";
  if (c.includes("hvc1") || c.includes("hev1")) return "hevc";
  return "h264";
}

/** The variants of an HLS master playlist: `{uri, bandwidth, codecs, width, height, range}`. */
export function parseMasterVariants(text) {
  const out = [];
  const lines = String(text).split(/\r?\n/);
  for (let i = 0; i < lines.length; i++) {
    if (!lines[i].startsWith("#EXT-X-STREAM-INF:")) continue;
    const attrs = {};
    for (const m of lines[i].slice(18).matchAll(/([A-Z0-9-]+)=("[^"]*"|[^,]*)/g)) attrs[m[1]] = m[2].replace(/^"|"$/g, "");
    const [w, h] = (attrs.RESOLUTION || "0x0").split("x").map(Number);
    out.push({ uri: (lines[i + 1] || "").trim(), bandwidth: Number(attrs.BANDWIDTH || 0), codecs: attrs.CODECS || "", width: w, height: h, range: attrs["VIDEO-RANGE"] || "SDR" });
  }
  return out;
}

/** The service locations of a steered MPD: `{id, base}` per MPD-level BaseURL. */
export function parseDashLocations(mpd) {
  return Array.from(String(mpd).matchAll(/<BaseURL serviceLocation="([^"]*)">([^<]*)<\/BaseURL>/g), (m) => ({ id: m[1], base: m[2].trim() }));
}

/**
 * The CDN a media URL was served by, as beacons report it: the steering pathway
 * (`cdn=` in HLS URLs, the matching service location in DASH), `edge` for the
 * playback edge itself, else the host name.
 */
export function cdnOf(url, edge, locations = []) {
  let u;
  try {
    u = new URL(url, edge);
  } catch {
    return null;
  }
  const named = u.searchParams.get("cdn");
  if (named) return named;
  const at = locations.find((l) => l.base && u.href.startsWith(l.base));
  if (at) return at.id;
  return u.origin === new URL(edge).origin ? "edge" : u.hostname;
}

/** Which levels (indices, highest first) to drop so one codec `family` (and, given `ranges`, one video `range`)
 * remains; none if that would drop them all. */
export function levelsToDrop(codecs, family, ranges = [], range = null) {
  const keep = (c, i) => codecFamily(c) === family && (!range || (ranges[i] || "SDR") === range);
  const drop = codecs.map((c, i) => (keep(c, i) ? -1 : i)).filter((i) => i >= 0);
  return family && drop.length < codecs.length ? drop.reverse() : [];
}

/** Whether an HLS VIDEO-RANGE (or DASH transfer) is HDR: PQ or HLG. */
export function isHdrRange(range) {
  return range === "PQ" || range === "HLG";
}

/** Whether the display shows HDR: `(dynamic-range: high)` (Safari, Chrome, Edge); false where unknown. */
export function hdrDisplay(win = globalThis) {
  try {
    return Boolean(win.matchMedia?.("(dynamic-range: high)")?.matches);
  } catch {
    return false;
  }
}

/** The video `codecs` of a variant (`av01.0.04M.08,mp4a.40.2` -> `av01.0.04M.08`). */
function videoCodecs(codecs) {
  return String(codecs).split(",").map((c) => c.trim()).filter((c) => !c.startsWith("mp4a") && !c.startsWith("ac-3") && !c.startsWith("ec-3") && !c.startsWith("opus"));
}

/**
 * Pick the session's codec family, video range and variants. `isTypeSupported` is
 * `MediaSource.isTypeSupported` (or a stand-in); `avoid` lists families this
 * session has given up on (EC-M09); `hdr` says the display shows HDR. HDR wins on an HDR display, SDR everywhere
 * else; within a range AV1 wins when supported: same quality, fewer bits.
 */
export function selectVariants(variants, isTypeSupported, avoid = [], hdr = false) {
  const ok = (v) => videoCodecs(v.codecs).every((c) => isTypeSupported(`video/mp4; codecs="${c}"`));
  const usable = variants.filter((v) => ok(v) && !avoid.includes(codecFamily(v.codecs)));
  const ranges = hdr ? ["PQ", "HLG", "SDR"] : ["SDR"];
  for (const range of ranges) {
    for (const family of ["av1", "hevc", "h264"]) {
      const picked = usable.filter((v) => codecFamily(v.codecs) === family && (v.range || "SDR") === range);
      if (picked.length) return { family, range, variants: picked };
    }
  }
  return { family: null, range: null, variants: [] };
}

/**
 * EC-M09: "Device reports AV1 but decodes poorly". Fed the running totals of
 * `getVideoPlaybackQuality()`; says "fallback" once more than `maxRatio` of the
 * frames in a window of at least `minFrames` were dropped.
 */
export class DecodeHealth {
  constructor(maxRatio = 0.1, minFrames = 120) {
    this.maxRatio = maxRatio;
    this.minFrames = minFrames;
    this.base = null;
  }
  sample(totalFrames, droppedFrames) {
    if (this.base === null || totalFrames < this.base.total) this.base = { total: totalFrames, dropped: droppedFrames };
    const frames = totalFrames - this.base.total;
    if (frames < this.minFrames) return null;
    const ratio = (droppedFrames - this.base.dropped) / frames;
    this.base = { total: totalFrames, dropped: droppedFrames };
    return ratio > this.maxRatio ? "fallback" : null;
  }
}

/** The page's P2P consent: a `p2pConsent` callback (sync or async) wins over the `p2p-consent` attribute; default off. */
export async function consentGiven(attr, callback) {
  if (typeof callback === "function") {
    try {
      return (await callback()) === true;
    } catch {
      return false;
    }
  }
  return attr !== null && attr !== undefined && !["false", "denied", "off", "no", "0"].includes(String(attr).toLowerCase());
}

/** `{rung, path, offset}` of a segment URL: its path from `cmaf/`, as the edge's hash lists name it. */
export function segmentRef(url, byteRange) {
  let path;
  try {
    path = decodeURIComponent(new URL(url, "https://edge.invalid").pathname);
  } catch {
    return null;
  }
  const i = path.indexOf("/cmaf/");
  if (i < 0) return null;
  const rel = path.slice(i + 1);
  return { rung: rel.split("/")[1], path: rel, offset: byteRange ? byteRange.start : 0 };
}

/** The rung of an HLS media playlist URL (`…/hls/720p/media.m3u8`): the P2P stream id. */
export function rungOfPlaylist(url) {
  try {
    const m = new URL(url, "https://edge.invalid").pathname.match(/\/hls\/([^/]+)\/media\.m3u8$/);
    return m ? decodeURIComponent(m[1]) : null;
  } catch {
    return null;
  }
}

export async function sha256Hex(data) {
  const d = new Uint8Array(await crypto.subtle.digest("SHA-256", data));
  return Array.from(d, (x) => x.toString(16).padStart(2, "0")).join("");
}

/** Checks peer-delivered segments against the edge's per-rung hash lists; only exact matches pass. */
export class SegmentVerifier {
  constructor(load, digest = sha256Hex) {
    this.load = load;
    this.digest = digest;
    this.lists = new Map();
    this.verified = 0;
    this.rejected = 0;
  }
  list(rung) {
    if (!this.lists.has(rung)) {
      const p = Promise.resolve()
        .then(() => this.load(rung))
        .then((l) => new Map([l.init, ...(l.segments || [])].filter(Boolean).map((e) => [`${e.path}@${e.offset ?? 0}`, e])));
      p.catch(() => this.lists.delete(rung));
      this.lists.set(rung, p);
    }
    return this.lists.get(rung);
  }
  /** True only if the bytes are exactly the listed segment's (size and SHA-256); unlisted segments fail. */
  async verify(url, byteRange, data) {
    let ok = false;
    try {
      const ref = segmentRef(url, byteRange);
      const e = ref && (await this.list(ref.rung)).get(`${ref.path}@${ref.offset}`);
      ok = !!e && e.size === data.byteLength && (await this.digest(data)) === e.sha256;
    } catch {
      ok = false;
    }
    if (ok) this.verified += 1;
    else this.rejected += 1;
    return ok;
  }
}

/** p2p-media-loader core settings from the edge's P2P config: its trackers, ICE servers, swarm and hash checks. */
export function p2pCoreConfig(cfg, verifier, onReject = () => {}) {
  return {
    announceTrackers: cfg.trackers || [],
    rtcConfig: { iceServers: cfg.ice_servers || [] },
    swarmId: cfg.swarm_id,
    streamIdBuilder: ({ runtimeId, defaultStreamId }) => rungOfPlaylist(runtimeId) ?? defaultStreamId,
    validateP2PSegment: async (url, byteRange, data) => {
      const ok = await verifier.verify(url, byteRange, data);
      if (!ok) onReject(url);
      return ok;
    },
  };
}

/** The URL of a rung's hash list in the edge's P2P config (`null`: not offered). */
export function hashesUrl(cfg, rung, edge) {
  const s = (cfg.streams || []).find((x) => x.rung === rung);
  return s ? new URL(s.hashes, edge).href : null;
}

function newSessionId() {
  const a = new Uint8Array(12);
  crypto.getRandomValues(a);
  return Array.from(a, (x) => x.toString(16).padStart(2, "0")).join("");
}

const scripts = new Map();
function loadScript(src, integrity) {
  if (!scripts.has(src)) {
    scripts.set(src, new Promise((ok, fail) => {
      const s = document.createElement("script");
      s.src = src;
      if (integrity) {
        s.integrity = integrity;
        s.crossOrigin = "anonymous";
      }
      s.async = true;
      s.onload = ok;
      s.onerror = () => fail(new Error(`could not load ${src}`));
      document.head.appendChild(s);
    }));
  }
  return scripts.get(src);
}

/**
 * Clips play from 0: a saved clip's playback ID serves virtual manifests whose timeline starts at the clip's first
 * segment. `clip-offset` (the API's `timeline.parent_offset_s`) maps clip time back to the parent's.
 */
export function parentTime(clipOffset, t) {
  const off = Number(clipOffset);
  return Number.isFinite(off) && off > 0 ? t + off : t;
}

// ---- Phase 5: smart TV and casting ----
const CAST_SENDER_JS = "https://www.gstatic.com/cv/js/sender/v1/cast_sender.js?loadCastFramework=1";

/** Whether `ua` is a TV, set-top box or casting receiver: P2P stays off there and remote keys are on. */
export function isTvDevice(ua) {
  return /CrKey|SMART-TV|SmartTV|Tizen|Web0S|webOS|NetCast|HbbTV|Roku|AppleTV|GoogleTV|Android TV|AFT[A-Z]|BRAVIA|Viera|Hisense|VIDAA/i.test(String(ua || ""));
}

/** Remote-control keys by `keyCode` (Tizen, webOS and browsers), for TVs that send no `key` name. */
export const TV_KEY_CODES = {
  37: "left", 38: "up", 39: "right", 40: "down", 13: "ok",
  8: "back", 27: "back", 461: "back", 10009: "back",
  415: "play", 19: "pause", 10252: "playpause", 179: "playpause", 413: "stop", 417: "ff", 412: "rw",
};
const TV_KEY_NAMES = {
  ArrowLeft: "left", ArrowUp: "up", ArrowRight: "right", ArrowDown: "down", Enter: "ok", " ": "playpause",
  Backspace: "back", Escape: "back", GoBack: "back", BrowserBack: "back", XF86Back: "back",
  MediaPlay: "play", MediaPause: "pause", MediaPlayPause: "playpause", MediaStop: "stop", MediaFastForward: "ff", MediaRewind: "rw",
};

/** The action of a keydown: `left`, `ok`, `back`, `playpause`, ... or null. */
export function tvKeyAction(e) {
  return TV_KEY_NAMES[e?.key] || TV_KEY_CODES[e?.keyCode] || null;
}

/** What a TV action does to playback: `{seek}` (seconds), `{play}`, `{pause}`, `{toggle}`, `{controls}` or `{back}`. */
export function tvCommand(action, current, duration, step = 10) {
  const clamp = (t) => Math.max(0, Number.isFinite(duration) && duration > 0 ? Math.min(t, duration - 0.5) : t);
  switch (action) {
    case "left": return { seek: clamp(current - step) };
    case "right": return { seek: clamp(current + step) };
    case "rw": return { seek: clamp(current - 3 * step) };
    case "ff": return { seek: clamp(current + 3 * step) };
    case "ok": case "playpause": return { toggle: true };
    case "play": return { play: true };
    case "pause": return { pause: true };
    case "stop": return { pause: true, seek: 0 };
    case "up": case "down": return { controls: true };
    case "back": return { back: true };
    default: return null;
  }
}

/** The HLS engine: native where AirPlay or no MSE needs it (Safari, Apple TV, TVs' own HLS), else hls.js. */
export function engineFor({ format, nativeHls, mse, airplay }) {
  if (format === "dash") return "shaka";
  return nativeHls && (!mse || airplay) ? "native" : "hlsjs";
}

/** A Cast LOAD request for a playback ID: plain JSON the sender copies into `chrome.cast.media` objects. */
export function castLoadRequest({ edge, playbackId, token, format = "hls", title, poster, position = 0 }) {
  const dash = format === "dash";
  const q = token ? `?token=${encodeURIComponent(token)}` : "";
  const url = `${edge}/${playbackId}.${dash ? "mpd" : "m3u8"}${q}`;
  const media = {
    contentId: url,
    contentUrl: url,
    contentType: dash ? "application/dash+xml" : "application/vnd.apple.mpegurl",
    streamType: "BUFFERED",
    customData: { tessera: 1, playbackId, edge, format: dash ? "dash" : "hls", ...(token ? { token } : {}) },
    metadata: { metadataType: 0, title: title || "", images: poster ? [{ url: poster }] : [] },
  };
  // Tessera's HLS is CMAF (fMP4); CAF assumes MPEG-TS unless told.
  if (!dash) Object.assign(media, { hlsSegmentFormat: "fmp4", hlsVideoSegmentFormat: "fmp4" });
  return { media, currentTime: Math.max(0, Number(position) || 0), autoplay: true };
}

/** The receiver's view of a LOAD: a full URL built from `customData` when the sender sent only the playback ID. */
export function receiverMedia(media) {
  const m = { ...(media || {}) };
  const c = m.customData || {};
  if (!m.contentUrl && c.playbackId && c.edge) {
    m.contentUrl = castLoadRequest({ edge: c.edge, playbackId: c.playbackId, token: c.token, format: c.format }).media.contentUrl;
  }
  m.contentUrl = m.contentUrl || m.contentId;
  if (!/^https?:\/\//.test(String(m.contentUrl || ""))) throw new Error("LOAD needs an http(s) contentUrl or customData.playbackId and edge");
  const dash = new URL(m.contentUrl).pathname.endsWith(".mpd") || c.format === "dash";
  m.contentType = dash ? "application/dash+xml" : "application/vnd.apple.mpegurl";
  if (!dash) Object.assign(m, { hlsSegmentFormat: "fmp4", hlsVideoSegmentFormat: "fmp4" });
  return m;
}

/** The playback ID and edge of a receiver's content URL (`https://edge/<id>.m3u8?token=`), for its beacons. */
export function castBeaconTarget(contentUrl) {
  try {
    const u = new URL(contentUrl);
    const m = u.pathname.match(/\/([A-Za-z0-9]+)\.(m3u8|mpd)$/);
    return m ? { edge: u.origin + u.pathname.slice(0, m.index), playbackId: m[1] } : null;
  } catch {
    return null;
  }
}

/**
 * The sender's cast state, from Cast's `CastState` (NO_DEVICES_AVAILABLE, NOT_CONNECTED, CONNECTING, CONNECTED).
 * `update` returns what to do: `{load, position, playing}` on connecting, `{resume, position}` on leaving.
 */
export class CastState {
  constructor() {
    this.state = "unavailable";
  }
  update(castState, { localTime = 0, localPlaying = false, remoteTime = 0 } = {}) {
    const next = { NO_DEVICES_AVAILABLE: "unavailable", NOT_CONNECTED: "available", CONNECTING: "connecting", CONNECTED: "connected" }[castState] || this.state;
    const was = this.state;
    this.state = next;
    if (next === "connected" && was !== "connected") return { load: true, position: localTime, playing: localPlaying };
    if (was === "connected" && next !== "connected") return { resume: true, position: remoteTime };
    return null;
  }
  get buttonVisible() {
    return this.state !== "unavailable";
  }
}

const Base = typeof HTMLElement === "undefined" ? class {} : HTMLElement;

/** The VIDEO-RANGE of an hls.js level (`SDR` when the playlist does not say). */
function levelRange(l) {
  return l.videoRange || l.attrs?.["VIDEO-RANGE"] || "SDR";
}

/** The rung name Tessera gives a height in a codec family and range (QoE beacons). */
export function rungLabel(family, range, height) {
  if (isHdrRange(range)) return `hdr_${family}_${height}p`;
  return `${family === "av1" ? "av1_" : ""}${height}p`;
}

/** Phase 5 DRM: the edge's per-session key systems and license URLs (`/{playback_id}/drm`). */
export function drmConfigUrl(edge, playbackId, token) {
  return `${edge}/${playbackId}/drm${token ? `?token=${encodeURIComponent(token)}` : ""}`;
}

/** Key systems the edge can license, in the order players should try them (FairPlay, Widevine, PlayReady, ClearKey). */
export function drmKeySystems(drm) {
  const order = ["com.apple.fps", "com.widevine.alpha", "com.microsoft.playready", "org.w3.clearkey"];
  const ks = Object.entries(drm?.key_systems ?? {}).filter(([, s]) => s.available && s.license_url);
  return ks.sort(([a], [b]) => order.indexOf(a) - order.indexOf(b));
}

/** hls.js EME settings (`emeEnabled`, `drmSystems`); `{}` without DRM. */
export function hlsDrmConfig(drm) {
  const drmSystems = {};
  for (const [ks, s] of drmKeySystems(drm)) {
    drmSystems[ks] = { licenseUrl: s.license_url };
    if (s.certificate_url) drmSystems[ks].serverCertificateUrl = s.certificate_url;
  }
  return Object.keys(drmSystems).length ? { emeEnabled: true, drmSystems } : {};
}

/** Shaka `drm` settings (`servers`, and FairPlay's certificate); `null` without DRM. */
export function shakaDrmConfig(drm) {
  const ks = drmKeySystems(drm);
  if (!ks.length) return null;
  const out = { servers: {}, advanced: {} };
  for (const [k, s] of ks) {
    out.servers[k] = s.license_url;
    if (s.certificate_url) out.advanced[k] = { serverCertificateUri: s.certificate_url };
  }
  return out;
}

/** FairPlay on Safari's own player: the `skd://` URI in an `encrypted` event's init data (UTF-8 or UTF-16LE). */
export function skdUri(initData) {
  const b = new Uint8Array(initData instanceof ArrayBuffer ? initData : initData.buffer ?? initData);
  const utf16 = b.length > 1 && b[1] === 0;
  const text = new TextDecoder(utf16 ? "utf-16le" : "utf-8").decode(b);
  const at = text.indexOf("skd://");
  return at < 0 ? null : text.slice(at).replace(/\0+$/, "");
}

/** The EME configuration Safari is asked for when its own player meets FairPlay content. */
export function fairplayAccessConfig(initDataType) {
  return [{ initDataTypes: [initDataType], videoCapabilities: [{ contentType: "application/vnd.apple.mpegurl", robustness: "" }], distinctiveIdentifier: "not-allowed", persistentState: "not-allowed", sessionTypes: ["temporary"] }];
}

/** Phase 5: what a media playlist says about live playback (no ENDLIST: live; PART-INF: low latency). */
export function liveInfo(playlist) {
  const live = !/#EXT-X-ENDLIST/.test(playlist) && !/#EXT-X-PLAYLIST-TYPE:VOD/.test(playlist);
  const part = playlist.match(/#EXT-X-PART-INF:PART-TARGET=([\d.]+)/);
  const hold = playlist.match(/PART-HOLD-BACK=([\d.]+)/);
  return { live, lowLatency: live && !!part, partTarget: part ? Number(part[1]) : null, holdBackS: hold ? Number(hold[1]) : null };
}

/** How far behind the encoder the picture is: now minus the program date of the frame on screen. */
export function liveLatencyMs(playingDateMs, nowMs = Date.now()) {
  if (!Number.isFinite(playingDateMs) || playingDateMs <= 0) return null;
  return Math.max(0, Math.round(nowMs - playingDateMs));
}

/** The live edge indicator: at the edge while within `slackS` of where the player would sync to. */
export function liveEdge(currentTime, syncPosition, slackS = 3) {
  if (!Number.isFinite(syncPosition)) return { atEdge: false, behindS: null };
  const behind = Math.max(0, syncPosition - currentTime);
  return { atEdge: behind <= slackS, behindS: Math.round(behind * 10) / 10 };
}

/** DVR seek: `secondsBehind` the live edge, kept inside the window (never past the sync position). */
export function dvrTarget(seekableStart, syncPosition, secondsBehind) {
  if (!Number.isFinite(seekableStart) || !Number.isFinite(syncPosition)) return null;
  return Math.min(syncPosition, Math.max(seekableStart, syncPosition - Math.max(0, secondsBehind)));
}

export class TesseraPlayer extends Base {
  static get observedAttributes() {
    return ["playback-id", "token", "edge", "format", "p2p-consent", "device-token", "drm"];
  }

  connectedCallback() {
    if (this.video) return;
    this.session = newSessionId();
    this.qoe = new QoeTracker(this.session);
    this.avoid = [];
    this.health = new DecodeHealth();
    this.video = document.createElement("video");
    this.video.controls = true;
    this.video.playsInline = true;
    // AirPlay: Safari offers the route; Apple TV then fetches every URL itself (tokens are in them).
    this.video.setAttribute("x-webkit-airplay", "allow");
    this.video.disableRemotePlayback = false;
    this.video.style.width = "100%";
    this.video.setAttribute("aria-label", this.getAttribute("label") || "Video player");
    for (const a of ["autoplay", "muted", "loop"]) if (this.hasAttribute(a)) this.video[a] = true;
    this.appendChild(this.video);
    this.wireQoe();
    if (this.tvMode) this.wireTvKeys();
    if (this.getAttribute("cast-app-id")) this.wireCast().catch(() => {});
    this.load().catch((e) => this.fail(e));
  }

  disconnectedCallback() {
    this.send("end");
    clearInterval(this.timer);
    if (this.onTvKey) document.removeEventListener("keydown", this.onTvKey);
    clearInterval(this.liveTimer);
    this.engine?.destroy?.();
  }

  attributeChangedCallback(name, old, value) {
    const p2p = name === "p2p-consent" && old !== value;
    if (this.video && (p2p || (old !== null && old !== value && name !== "token" && name !== "device-token"))) this.load(this.video.currentTime).catch((e) => this.fail(e));
  }

  get edge() {
    return (this.getAttribute("edge") || location.origin).replace(/\/$/, "");
  }
  get playbackId() {
    return this.getAttribute("playback-id");
  }
  /** The position in the parent asset (equals `currentTime` unless this is a clip with `clip-offset`). */
  get parentTime() {
    return parentTime(this.getAttribute("clip-offset"), this.video?.currentTime ?? 0);
  }
  /** TVs and set-top boxes (`tv` attribute or the user agent): remote keys on, P2P off. */
  get tvMode() {
    return this.hasAttribute("tv") || (typeof navigator !== "undefined" && isTvDevice(navigator.userAgent));
  }
  get format() {
    return this.getAttribute("format") === "dash" ? "dash" : "hls";
  }

  url() {
    const token = this.getAttribute("token");
    const ext = this.format === "dash" ? "mpd" : "m3u8";
    return `${this.edge}/${this.playbackId}.${ext}${token ? `?token=${encodeURIComponent(token)}` : ""}`;
  }

  async load(position = 0) {
    this.engine?.destroy?.();
    this.engine = null;
    const v = this.video;
    if (!this.hasAttribute("poster") && this.playbackId) {
      const token = this.getAttribute("token");
      v.poster = `${this.edge}/${this.playbackId}/thumbnail.jpg${token ? `?token=${encodeURIComponent(token)}` : ""}`;
    }
    const cmcd = { sessionId: this.session, contentId: this.playbackId };
    // DRM assets (`drm` attribute): this session's license URLs from the edge.
    const drm = this.hasAttribute("drm") ? await this.drmConfig() : null;
    if (this.format === "dash") {
      await loadScript(SHAKA_JS);
      const player = new window.shaka.Player();
      await player.attach(v);
      // Shaka drops variants the browser cannot decode and keeps one codec family;
      // the preference picks AV1 first unless this session fell back from it.
      // HDR adaptation sets carry an EssentialProperty for the transfer; Shaka keeps them only for HDR screens.
      const hdr = hdrDisplay();
      const preferred = this.avoid.includes("av1") ? ["avc1"] : ["av01", "avc1"];
      if (hdr) preferred.splice(-1, 0, "hvc1");
      this.range = hdr ? null : "SDR";
      player.configure({ cmcd: { enabled: true, ...cmcd }, preferredVideoCodecs: preferred, preferredVideoHdrLevel: hdr ? "AUTO" : "SDR" });
      const shakaDrm = shakaDrmConfig(drm);
      if (shakaDrm) player.configure({ drm: shakaDrm });
      player.addEventListener("adaptation", () => {
        const t = player.getVariantTracks().find((x) => x.active);
        if (t) {
          this.family = codecFamily(t.videoCodec);
          this.range = t.hdr || "SDR";
          this.track(this.qoe.switched(t.bandwidth, this.rungName(t.height)));
        }
      });
      player.addEventListener("error", (e) => this.onFatal(e.detail));
      // Shaka follows <ContentSteering> itself; the response URIs tell which CDN
      // answered.
      const { RequestType } = window.shaka.net.NetworkingEngine;
      let locations = [];
      player.getNetworkingEngine().registerResponseFilter((type, response) => {
        if (type === RequestType.MANIFEST) {
          const found = parseDashLocations(new TextDecoder().decode(response.data));
          if (found.length) locations = found;
        } else if (type === RequestType.SEGMENT) {
          this.track(this.qoe.served(cdnOf(response.uri, this.edge, locations)));
        }
      });
      this.engine = player;
      await player.load(this.url(), position);
    } else if (engineFor({ format: "hls", nativeHls: !!v.canPlayType("application/vnd.apple.mpegurl"), mse: !!window.MediaSource, airplay: this.airplay }) === "native") {
      if (drm) this.fairplay(v, drm);
      v.src = this.url();
      if (position) v.currentTime = position;
    } else {
      await loadScript(HLS_JS);
      const Hls = window.Hls;
      const p2p = await this.p2pSetup().catch(() => null);
      // hls.js reads VIDEO-RANGE too: HDR levels only for HDR screens.
      const videoPreference = hdrDisplay() ? { preferHDR: true } : { allowedVideoRanges: ["SDR"] };
      // LL-HLS when the playlists have parts (blocking reload, preload hints); no effect on VOD.
      const config = { cmcd, startPosition: position || -1, videoPreference, lowLatencyMode: true, backBufferLength: 90, ...hlsDrmConfig(drm) };
      const HlsClass = p2p ? window.p2pml.hlsjs.HlsJsP2PEngine.injectMixin(Hls) : Hls;
      if (p2p) config.p2p = { core: p2p.core, onHlsJsCreated: (h) => this.wireP2p(h.p2pEngine) };
      const hls = new HlsClass(config);
      hls.on(Hls.Events.MANIFEST_LOADED, (_, d) => {
        if (d.contentSteering) hls.config.fragLoadPolicy = STEERED_FRAG_POLICY;
      });
      // One codec family per session (hls.js already drops what MSE cannot play). A
      // pathway switch brings the new CDN's full level list, so filter that too.
      let filtering = false; // removeLevel emits LEVELS_UPDATED itself
      const keepFamily = () => {
        if (filtering) return;
        filtering = true;
        const ranges = hls.levels.map(levelRange);
        for (const i of levelsToDrop(hls.levels.map((l) => l.videoCodec), this.family, ranges, this.range)) hls.removeLevel(i);
        filtering = false;
      };
      hls.on(Hls.Events.LEVELS_UPDATED, () => keepFamily());
      hls.on(Hls.Events.FRAG_LOADED, (_, d) => {
        this.track(this.qoe.served(cdnOf(d.frag.url, this.edge)));
        // With P2P on, onChunkDownloaded counts both sources.
        if (!p2p) this.qoe.delivered(d.payload?.byteLength ?? d.frag.stats?.loaded ?? 0, "http");
      });
      hls.on(Hls.Events.MANIFEST_PARSED, () => {
        const levels = hls.levels.map((l) => ({ codecs: [l.videoCodec, l.audioCodec].filter(Boolean).join(","), bandwidth: l.bitrate, range: levelRange(l) }));
        const { family, range } = selectVariants(levels, (t) => window.MediaSource.isTypeSupported(t), this.avoid, hdrDisplay());
        this.family = family;
        this.range = range;
        keepFamily();
      });
      hls.on(Hls.Events.LEVEL_SWITCHED, (_, d) => {
        const l = hls.levels[d.level];
        if (l) this.track(this.qoe.switched(l.bitrate, l.height ? this.rungName(l.height) : null));
      });
      hls.on(Hls.Events.ERROR, (_, d) => {
        if (d.fatal) this.onFatal(d);
      });
      hls.on(Hls.Events.LEVEL_LOADED, (_, d) => this.setLive(!!d.details?.live));
      hls.loadSource(this.url());
      hls.attachMedia(v);
      this.engine = hls;
    }
  }

  /** The edge's DRM config for this session, or null (no DRM, or the edge refused). */
  async drmConfig() {
    const r = await fetch(drmConfigUrl(this.edge, this.playbackId, this.getAttribute("token")));
    return r.ok ? r.json() : null;
  }

  /** FairPlay through WebKit's EME on Safari's own player: certificate, then one license per key request. */
  fairplay(v, drm) {
    const fp = drm?.key_systems?.["com.apple.fps"];
    if (!fp?.available || v.tesseraFairplay) return;
    v.tesseraFairplay = true;
    v.addEventListener("encrypted", async (e) => {
      try {
        if (!v.mediaKeys) {
          const access = await navigator.requestMediaKeySystemAccess("com.apple.fps", fairplayAccessConfig(e.initDataType));
          const keys = await access.createMediaKeys();
          const cert = await fetch(fp.certificate_url);
          if (!cert.ok) throw new Error(`FairPlay certificate: HTTP ${cert.status}`);
          await keys.setServerCertificate(await cert.arrayBuffer());
          await v.setMediaKeys(keys);
        }
        const session = v.mediaKeys.createSession();
        session.addEventListener("message", async (m) => {
          const r = await fetch(fp.license_url, { method: "POST", headers: { "content-type": "application/octet-stream" }, body: m.message });
          if (!r.ok) return this.fail(new Error(`FairPlay license: HTTP ${r.status}`));
          await session.update(await r.arrayBuffer());
        });
        await session.generateRequest(e.initDataType, e.initData);
      } catch (err) {
        this.fail(err);
      }
    });
  }

  /** Live: show the edge indicator (click to go back to the live edge). */
  setLive(live) {
    this.live = live;
    if (!live || this.liveBadge) return;
    const b = document.createElement("button");
    b.type = "button";
    b.className = "tessera-live";
    b.textContent = "● LIVE";
    b.setAttribute("aria-label", "Go to the live edge");
    b.style.cssText = "border:0;border-radius:3px;padding:2px 8px;margin:4px 0;font:600 12px system-ui;color:#fff;cursor:pointer";
    b.addEventListener("click", () => this.goLive());
    this.appendChild(b);
    this.liveBadge = b;
    this.liveTimer = setInterval(() => this.updateLiveBadge(), 1000);
  }

  get syncPosition() {
    return this.engine?.liveSyncPosition ?? this.video?.seekable?.end?.(this.video.seekable.length - 1);
  }

  updateLiveBadge() {
    const { atEdge, behindS } = liveEdge(this.video.currentTime, this.syncPosition);
    this.liveBadge.style.background = atEdge ? "#d00" : "#666";
    this.liveBadge.title = atEdge ? "Live" : `${behindS}s behind live`;
  }

  goLive() {
    const t = this.syncPosition;
    if (Number.isFinite(t)) this.video.currentTime = t;
  }

  /** DVR: play from `secondsBehind` the live edge (within the stream's window). */
  seekLive(secondsBehind) {
    const s = this.video.seekable;
    const t = dvrTarget(s.length ? s.start(0) : NaN, this.syncPosition, secondsBehind);
    if (t !== null) this.video.currentTime = t;
  }

  /** The live latency for beacons (hls.js knows the program date of the frame on screen). */
  liveLatency() {
    return this.live ? liveLatencyMs(this.engine?.playingDate?.getTime?.()) : null;
  }

  /** The edge's P2P config if the page consents, WebRTC exists and the edge says P2P is on; else null. */
  async p2pSetup() {
    if (this.tvMode || typeof RTCPeerConnection === "undefined" || !(await consentGiven(this.getAttribute("p2p-consent"), this.p2pConsent))) return null;
    const token = this.getAttribute("token");
    const r = await fetch(`${this.edge}/${this.playbackId}/p2p${token ? `?token=${encodeURIComponent(token)}` : ""}`);
    const cfg = r.ok ? await r.json() : null;
    if (!cfg?.enabled || !cfg.trackers?.length) return null;
    await loadScript(P2P_HLSJS, P2P_HLSJS_SRI);
    const verifier = new SegmentVerifier(async (rung) => {
      const url = hashesUrl(cfg, rung, this.edge);
      if (!url) throw new Error(`no hash list for ${rung}`);
      const h = await fetch(url);
      if (!h.ok) throw new Error(`hash list: HTTP ${h.status}`);
      return h.json();
    });
    this.verifier = verifier;
    return { cfg, core: p2pCoreConfig(cfg, verifier, () => (this.qoe.p2pRejected += 1)) };
  }

  /** Byte counts by source; a revoked epoch or token restarts P2P with a fresh config (at most once a minute). */
  wireP2p(engine) {
    engine.addEventListener("onChunkDownloaded", (bytes, source) => this.qoe.delivered(bytes, source));
    engine.addEventListener("onTrackerError", (d) => {
      const m = String(d?.error?.message || "");
      if (!/epoch revoked|token/.test(m) || Date.now() - (this.p2pRestarted || 0) < P2P_RESTART_MS) return;
      this.p2pRestarted = Date.now();
      const playing = !this.video.paused;
      this.load(this.video.currentTime).then(() => playing && this.video.play().catch(() => {}), (e) => this.fail(e));
    });
  }

  /** Safari with AirPlay (unless `airplay="off"`): native HLS, since an MSE stream cannot be handed to an Apple TV. */
  get airplay() {
    return this.getAttribute("airplay") !== "off" && typeof window !== "undefined" && "WebKitPlaybackTargetAvailabilityEvent" in window;
  }

  /** Remote-control keys (arrows seek, OK toggles, back raises `tessera-back` for the app). */
  wireTvKeys() {
    const v = this.video;
    const step = Number(this.getAttribute("seek-step")) || 10;
    this.onTvKey = (e) => {
      const c = tvCommand(tvKeyAction(e), v.currentTime, v.duration, step);
      if (!c) return;
      e.preventDefault?.();
      if (c.back) return this.dispatchEvent(new CustomEvent("tessera-back", { cancelable: true }));
      if (c.controls) v.controls = true;
      if (c.seek !== undefined) v.currentTime = c.seek;
      if (c.pause) v.pause();
      if (c.play || (c.toggle && v.paused)) v.play().catch(() => {});
      else if (c.toggle) v.pause();
    };
    document.addEventListener("keydown", this.onTvKey);
  }

  /** Chromecast sender: a cast button; connecting loads this playback ID on the receiver with a URL token. */
  async wireCast() {
    if (!window.chrome) return;
    await new Promise((ok, fail) => {
      if (window.cast?.framework) return ok();
      const prev = window.__onGCastApiAvailable;
      window.__onGCastApiAvailable = (available) => {
        prev?.(available);
        if (available) ok(); else fail(new Error("Cast unavailable"));
      };
      loadScript(CAST_SENDER_JS).catch(fail);
    });
    const { framework } = window.cast;
    const ctx = framework.CastContext.getInstance();
    ctx.setOptions({ receiverApplicationId: this.getAttribute("cast-app-id"), autoJoinPolicy: window.chrome.cast.AutoJoinPolicy.ORIGIN_SCOPED });
    const button = document.createElement("google-cast-launcher");
    button.setAttribute("aria-label", "Cast");
    button.style.cssText = "display:none;width:32px;height:32px;cursor:pointer";
    this.appendChild(button);
    const remote = new framework.RemotePlayer();
    new framework.RemotePlayerController(remote);
    this.cast = new CastState();
    ctx.addEventListener(framework.CastContextEventType.CAST_STATE_CHANGED, (e) => {
      const v = this.video;
      const act = this.cast.update(e.castState, { localTime: v.currentTime, localPlaying: !v.paused, remoteTime: remote.currentTime });
      button.style.display = this.cast.buttonVisible ? "inline-block" : "none";
      if (act?.load) this.castLoad(ctx.getCurrentSession(), act).catch((err) => this.fail(err));
      if (act?.resume) {
        v.currentTime = act.position;
        v.play().catch(() => {});
      }
    });
  }

  async castLoad(session, { position }) {
    const { media: m, currentTime, autoplay } = castLoadRequest({
      edge: this.edge, playbackId: this.playbackId, token: this.getAttribute("device-token") || this.getAttribute("token"),
      format: this.format, title: this.getAttribute("label") || "", poster: this.getAttribute("poster") || undefined, position,
    });
    const info = Object.assign(new window.chrome.cast.media.MediaInfo(m.contentId, m.contentType), m);
    const req = Object.assign(new window.chrome.cast.media.LoadRequest(info), { currentTime, autoplay });
    this.video.pause();
    this.send("heartbeat", { position_s: Math.round(position) });
    await session.loadMedia(req);
  }

  /** A rung label for QoE: `720p`, `av1_720p` on the AV1 ladder, `hdr_hevc_720p` on an HDR one. */
  rungName(height) {
    return rungLabel(this.family, this.range, height);
  }

  /** EC-M09: AV1 decodes poorly here; finish the session on H.264. */
  async codecFallback() {
    if (this.family !== "av1" || this.avoid.includes("av1")) return;
    this.avoid.push("av1");
    const at = this.video.currentTime;
    const playing = !this.video.paused;
    await this.load(at);
    if (playing) this.video.play().catch(() => {});
  }

  /** An expired token: ask the customer's endpoint for a new one and resume. */
  async onFatal(detail) {
    const status = detail?.response?.code ?? detail?.data?.status ?? detail?.code;
    const tokenUrl = this.getAttribute("token-url");
    if ((status === 403 || status === 401) && tokenUrl && !this.refreshing) {
      this.refreshing = true;
      try {
        const r = await fetch(tokenUrl, { credentials: "same-origin" });
        const { token } = await r.json();
        this.setAttribute("token", token);
        await this.load(this.video.currentTime);
        this.video.play().catch(() => {});
        return;
      } catch (e) {
        this.fail(e);
      } finally {
        this.refreshing = false;
      }
      return;
    }
    this.fail(detail?.details || detail?.message || detail);
  }

  fail(e) {
    this.track(this.qoe.failed(e?.message ?? e));
    this.dispatchEvent(new CustomEvent("tessera-error", { detail: e }));
  }

  wireQoe() {
    const v = this.video;
    v.addEventListener("play", () => this.qoe.requested());
    v.addEventListener("playing", () => this.track(this.qoe.playing()));
    v.addEventListener("waiting", () => this.track(this.qoe.waiting()));
    v.addEventListener("pause", () => this.qoe.paused());
    v.addEventListener("ended", () => {
      this.qoe.paused();
      this.send("end");
    });
    window.addEventListener("pagehide", () => this.send("end"));
    this.timer = setInterval(() => {
      if (this.qoe.startupMs === null) return;
      const q = v.getVideoPlaybackQuality?.();
      if (q) {
        this.qoe.droppedFrames = q.droppedVideoFrames;
        if (this.health.sample(q.totalVideoFrames, q.droppedVideoFrames) === "fallback") this.codecFallback().catch((e) => this.fail(e));
      }
      const latency = this.liveLatency();
      this.send("heartbeat", { position_s: Math.round(v.currentTime), ...(latency !== null ? { live_latency_ms: latency } : {}) });
    }, BEACON_EVERY_MS);
  }

  track(event) {
    if (event) this.send(event);
  }

  send(event, extra) {
    if (this.getAttribute("beacons") === "off" || !this.playbackId) return;
    const body = JSON.stringify(beaconBody(this.qoe, event, { format: this.format, viewerId: this.getAttribute("viewer-id") }, extra));
    const url = `${this.edge}/${this.playbackId}/beacon`;
    // text/plain: no CORS preflight; sendBeacon survives page unload.
    if (!(navigator.sendBeacon && navigator.sendBeacon(url, new Blob([body], { type: "text/plain" })))) {
      fetch(url, { method: "POST", body, keepalive: true, headers: { "content-type": "text/plain" } }).catch(() => {});
    }
  }
}

if (typeof customElements !== "undefined" && !customElements.get("tessera-player")) {
  customElements.define("tessera-player", TesseraPlayer);
}
