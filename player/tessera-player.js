// <tessera-player>: Tessera's web player (spec: "web player wrapping hls.js and
// Shaka, with token refresh, QoE beacons, CMCD, captions and accessible controls").
//
//   <script type="module" src="/tessera-player.js"></script>
//   <tessera-player edge="https://edge.example" playback-id="AbC…" token="eyJ…"
//                   token-url="/api/viewer-token?playback_id=AbC…"></tessera-player>
//
// Attributes:
// - `edge`, `playback-id`: the edge base URL and the playback ID;
// - `token`: a viewer token (signed playback IDs); `token-url`: your endpoint that
//   returns `{"token": "…"}`, called when the edge refuses an expired token;
// - `format`: `hls` (default) or `dash`; `autoplay`, `muted`, `loop`;
// - `beacons="off"` disables QoE beacons;
// - `viewer-id`: your id for the viewer (unique-viewer counts). The edge hashes it
//   with your tenant id before storing it; still, prefer an opaque id to an email.
//
// Playback: Safari plays HLS natively; elsewhere hls.js (HLS) or Shaka (DASH),
// loaded from jsDelivr on first use. Captions come from the manifest (WebVTT) and
// show in the native controls, which are keyboard and screen-reader accessible.
// CMCD (session id, content id) rides on every request. Beacons go to
// `<edge>/<playback-id>/beacon` every 10 s and on events.
//
// Codecs (week 29): assets may carry an AV1 ladder next to the H.264 one. The
// player keeps one codec family per session: AV1 where `MediaSource.isTypeSupported`
// says it decodes, else H.264. If AV1 then decodes poorly (EC-M09: over 10% of
// frames dropped), the session falls back to H.264 and reloads in place; QoE
// beacons name the rung with its family (`av1_720p`), so the fallback shows there.
//
// Content steering (week 31): with several CDNs the manifests list one pathway per
// CDN. hls.js and Shaka poll the edge's steering server and fail over on errors by
// themselves; the player keeps segment retries short so a dead CDN is left before
// the buffer runs out, and names the CDN that served the last segment in beacons.

const HLS_JS = "https://cdn.jsdelivr.net/npm/hls.js@1/dist/hls.min.js";
const SHAKA_JS = "https://cdn.jsdelivr.net/npm/shaka-player@4/dist/shaka-player.compiled.js";
const BEACON_EVERY_MS = 10_000;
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

/** The variants of an HLS master playlist: `{uri, bandwidth, codecs, width, height}`. */
export function parseMasterVariants(text) {
  const out = [];
  const lines = String(text).split(/\r?\n/);
  for (let i = 0; i < lines.length; i++) {
    if (!lines[i].startsWith("#EXT-X-STREAM-INF:")) continue;
    const attrs = {};
    for (const m of lines[i].slice(18).matchAll(/([A-Z0-9-]+)=("[^"]*"|[^,]*)/g)) attrs[m[1]] = m[2].replace(/^"|"$/g, "");
    const [w, h] = (attrs.RESOLUTION || "0x0").split("x").map(Number);
    out.push({ uri: (lines[i + 1] || "").trim(), bandwidth: Number(attrs.BANDWIDTH || 0), codecs: attrs.CODECS || "", width: w, height: h });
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

/** Which levels (indices, highest first) to drop so one codec `family` remains;
 * none if that would drop them all. */
export function levelsToDrop(codecs, family) {
  const drop = codecs.map((c, i) => (codecFamily(c) === family ? -1 : i)).filter((i) => i >= 0);
  return family && drop.length < codecs.length ? drop.reverse() : [];
}

/** The video `codecs` of a variant (`av01.0.04M.08,mp4a.40.2` -> `av01.0.04M.08`). */
function videoCodecs(codecs) {
  return String(codecs).split(",").map((c) => c.trim()).filter((c) => !c.startsWith("mp4a") && !c.startsWith("ac-3") && !c.startsWith("ec-3") && !c.startsWith("opus"));
}

/**
 * Pick the session's codec family and its variants. `isTypeSupported` is
 * `MediaSource.isTypeSupported` (or a stand-in); `avoid` lists families this
 * session has given up on (EC-M09). AV1 wins when supported: same quality, fewer bits.
 */
export function selectVariants(variants, isTypeSupported, avoid = []) {
  const ok = (v) => videoCodecs(v.codecs).every((c) => isTypeSupported(`video/mp4; codecs="${c}"`));
  const usable = variants.filter((v) => ok(v) && !avoid.includes(codecFamily(v.codecs)));
  for (const family of ["av1", "hevc", "h264"]) {
    const picked = usable.filter((v) => codecFamily(v.codecs) === family);
    if (picked.length) return { family, variants: picked };
  }
  return { family: null, variants: [] };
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

function newSessionId() {
  const a = new Uint8Array(12);
  crypto.getRandomValues(a);
  return Array.from(a, (x) => x.toString(16).padStart(2, "0")).join("");
}

const scripts = new Map();
function loadScript(src) {
  if (!scripts.has(src)) {
    scripts.set(src, new Promise((ok, fail) => {
      const s = document.createElement("script");
      s.src = src;
      s.async = true;
      s.onload = ok;
      s.onerror = () => fail(new Error(`could not load ${src}`));
      document.head.appendChild(s);
    }));
  }
  return scripts.get(src);
}

const Base = typeof HTMLElement === "undefined" ? class {} : HTMLElement;

export class TesseraPlayer extends Base {
  static get observedAttributes() {
    return ["playback-id", "token", "edge", "format"];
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
    if (this.video && old !== null && old !== value && name !== "token") this.load().catch((e) => this.fail(e));
  }

  get edge() {
    return (this.getAttribute("edge") || location.origin).replace(/\/$/, "");
  }
  get playbackId() {
    return this.getAttribute("playback-id");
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
      const preferred = this.avoid.includes("av1") ? ["avc1"] : ["av01", "avc1"];
      player.configure({ cmcd: { enabled: true, ...cmcd }, preferredVideoCodecs: preferred });
      player.addEventListener("adaptation", () => {
        const t = player.getVariantTracks().find((x) => x.active);
        if (t) {
          this.family = codecFamily(t.videoCodec);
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
      const hls = new Hls({ cmcd, startPosition: position || -1 });
      hls.on(Hls.Events.MANIFEST_LOADED, (_, d) => {
        if (d.contentSteering) hls.config.fragLoadPolicy = STEERED_FRAG_POLICY;
      });
      // One codec family per session (hls.js already drops what MSE cannot play). A
      // pathway switch brings the new CDN's full level list, so filter that too.
      let filtering = false; // removeLevel emits LEVELS_UPDATED itself
      const keepFamily = () => {
        if (filtering) return;
        filtering = true;
        for (const i of levelsToDrop(hls.levels.map((l) => l.videoCodec), this.family)) hls.removeLevel(i);
        filtering = false;
      };
      hls.on(Hls.Events.LEVELS_UPDATED, () => keepFamily());
      hls.on(Hls.Events.FRAG_LOADED, (_, d) => this.track(this.qoe.served(cdnOf(d.frag.url, this.edge))));
      hls.on(Hls.Events.MANIFEST_PARSED, () => {
        const levels = hls.levels.map((l) => ({ codecs: [l.videoCodec, l.audioCodec].filter(Boolean).join(","), bandwidth: l.bitrate }));
        const { family } = selectVariants(levels, (t) => window.MediaSource.isTypeSupported(t), this.avoid);
        this.family = family;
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

  /** A rung label for QoE: `720p`, or `av1_720p` on the AV1 ladder. */
  rungName(height) {
    return `${this.family === "av1" ? "av1_" : ""}${height}p`;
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
