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
// - `beacons="off"` disables QoE beacons.
//
// Playback: Safari plays HLS natively; elsewhere hls.js (HLS) or Shaka (DASH),
// loaded from jsDelivr on first use. Captions come from the manifest (WebVTT) and
// show in the native controls, which are keyboard and screen-reader accessible.
// CMCD (session id, content id) rides on every request. Beacons go to
// `<edge>/<playback-id>/beacon` every 10 s and on events.

const HLS_JS = "https://cdn.jsdelivr.net/npm/hls.js@1/dist/hls.min.js";
const SHAKA_JS = "https://cdn.jsdelivr.net/npm/shaka-player@4/dist/shaka-player.compiled.js";
const BEACON_EVERY_MS = 10_000;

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
    if (event === "error" && this.error) b.error = this.error;
    return b;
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
      player.configure({ cmcd: { enabled: true, ...cmcd } });
      player.addEventListener("adaptation", () => {
        const t = player.getVariantTracks().find((x) => x.active);
        if (t) this.track(this.qoe.switched(t.bandwidth, `${t.height}p`));
      });
      player.addEventListener("error", (e) => this.onFatal(e.detail));
      this.engine = player;
      await player.load(this.url(), position);
    } else if (v.canPlayType("application/vnd.apple.mpegurl") && !window.MediaSource) {
      v.src = this.url();
      if (position) v.currentTime = position;
    } else {
      await loadScript(HLS_JS);
      const Hls = window.Hls;
      const hls = new Hls({ cmcd, startPosition: position || -1 });
      hls.on(Hls.Events.LEVEL_SWITCHED, (_, d) => {
        const l = hls.levels[d.level];
        if (l) this.track(this.qoe.switched(l.bitrate, l.height ? `${l.height}p` : null));
      });
      hls.on(Hls.Events.ERROR, (_, d) => {
        if (d.fatal) this.onFatal(d);
      });
      hls.loadSource(this.url());
      hls.attachMedia(v);
      this.engine = hls;
    }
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
      if (q) this.qoe.droppedFrames = q.droppedVideoFrames;
      this.send("heartbeat", { position_s: Math.round(v.currentTime) });
    }, BEACON_EVERY_MS);
  }

  track(event) {
    if (event) this.send(event);
  }

  send(event, extra) {
    if (this.getAttribute("beacons") === "off" || !this.playbackId) return;
    const body = JSON.stringify(this.qoe.beacon(event, { format: this.format, ...extra }));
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
