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

export class TesseraPlayer extends Base {
  static get observedAttributes() {
    return ["playback-id", "token", "edge", "format", "p2p-consent"];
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
    this.video.style.width = "100%";
    this.video.setAttribute("aria-label", this.getAttribute("label") || "Video player");
    for (const a of ["autoplay", "muted", "loop"]) if (this.hasAttribute(a)) this.video[a] = true;
    this.appendChild(this.video);
    this.wireQoe();
    this.load().catch((e) => this.fail(e));
  }

  disconnectedCallback() {
    this.send("end");
    clearInterval(this.timer);
    this.engine?.destroy?.();
  }

  attributeChangedCallback(name, old, value) {
    const p2p = name === "p2p-consent" && old !== value;
    if (this.video && (p2p || (old !== null && old !== value && name !== "token"))) this.load(this.video.currentTime).catch((e) => this.fail(e));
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
    } else if (v.canPlayType("application/vnd.apple.mpegurl") && !window.MediaSource) {
      v.src = this.url();
      if (position) v.currentTime = position;
    } else {
      await loadScript(HLS_JS);
      const Hls = window.Hls;
      const p2p = await this.p2pSetup().catch(() => null);
      // hls.js reads VIDEO-RANGE too: HDR levels only for HDR screens.
      const videoPreference = hdrDisplay() ? { preferHDR: true } : { allowedVideoRanges: ["SDR"] };
      const config = { cmcd, startPosition: position || -1, videoPreference };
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
      hls.loadSource(this.url());
      hls.attachMedia(v);
      this.engine = hls;
    }
  }

  /** The edge's P2P config if the page consents, WebRTC exists and the edge says P2P is on; else null. */
  async p2pSetup() {
    if (typeof RTCPeerConnection === "undefined" || !(await consentGiven(this.getAttribute("p2p-consent"), this.p2pConsent))) return null;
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
      this.send("heartbeat", { position_s: Math.round(v.currentTime) });
    }, BEACON_EVERY_MS);
  }

  track(event) {
    if (event) this.send(event);
  }

  send(event, extra) {
    if (this.getAttribute("beacons") === "off" || !this.playbackId) return;
    const viewer = this.getAttribute("viewer-id");
    const body = JSON.stringify(this.qoe.beacon(event, { format: this.format, ...(viewer ? { viewer_id: viewer.slice(0, 128) } : {}), ...extra }));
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
