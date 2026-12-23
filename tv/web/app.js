// Tessera TV app for Tizen and webOS: gets a device URL (token in the URL), plays it, maps the remote, exits on back.
import { castBeaconTarget } from "./tessera-player.js";

/** Media keys Tizen delivers only after `tizen.tvinputdevice.registerKey` (arrows, OK and back always arrive). */
export const TIZEN_MEDIA_KEYS = ["MediaPlayPause", "MediaPlay", "MediaPause", "MediaStop", "MediaFastForward", "MediaRewind"];

export function platformOf(win) {
  if (win.tizen?.tvinputdevice) return "tizen";
  if (win.webOS || win.webOSSystem || win.PalmSystem) return "webos";
  return "browser";
}

/** The customer's backend endpoint for a device URL; it calls Tessera with its API key, which never reaches the TV. */
export function deviceUrlRequest(cfg, playbackId, platform) {
  const u = new URL(cfg.backendUrl);
  u.searchParams.set("playback_id", playbackId);
  u.searchParams.set("device", platform === "browser" ? "other" : platform);
  return u.href;
}

/** `<tessera-player>` attributes from a device-url answer (`hls_url` carries the token), else a public playback ID. */
export function playerAttributes(cfg, playbackId, device) {
  if (!device) return { edge: cfg.edge.replace(/\/$/, ""), "playback-id": playbackId };
  const target = device.hls_url && castBeaconTarget(device.hls_url);
  if (!target) throw new Error("the backend's answer has no hls_url");
  const token = new URL(device.hls_url).searchParams.get("token") || device.token;
  return { edge: target.edge, "playback-id": target.playbackId, ...(token ? { token } : {}) };
}

/** A deep-linked playback ID: webOS launch params or a Tizen app-control `contentId`/`PAYLOAD`. */
export function launchPlaybackId(win) {
  try {
    const raw = win.webOSSystem?.launchParams ?? win.PalmSystem?.launchParams;
    const p = typeof raw === "string" && raw ? JSON.parse(raw) : raw;
    if (p?.contentId) return String(p.contentId);
    const data = win.tizen?.application?.getCurrentApplication().getRequestedAppControl()?.appControl?.data || [];
    const d = data.find((x) => x.key === "contentId" || x.key === "PAYLOAD");
    const v = d?.value?.[0];
    if (v) return String(v.startsWith("{") ? JSON.parse(v).contentId ?? v : v);
  } catch {
    // No deep link.
  }
  return null;
}

export function exitApp(win) {
  if (win.tizen?.application) return win.tizen.application.getCurrentApplication().exit();
  if (win.webOS?.platformBack) return win.webOS.platformBack();
  win.close?.();
}

/** The app: deep link or configured ID -> device URL from the backend (no cookies) -> a TV-mode player. */
export async function main(win) {
  const doc = win.document;
  const cfg = win.TESSERA_CONFIG || {};
  const platform = platformOf(win);
  const status = doc.getElementById("status");
  if (platform === "tizen") {
    for (const k of TIZEN_MEDIA_KEYS) {
      try {
        win.tizen.tvinputdevice.registerKey(k);
      } catch {
        // Older models lack some keys.
      }
    }
  }
  const pid = launchPlaybackId(win) || cfg.playbackId;
  if (!pid) {
    status.textContent = "No playback ID configured";
    return;
  }
  let device = null;
  if (cfg.backendUrl) {
    const r = await win.fetch(deviceUrlRequest(cfg, pid, platform), { credentials: "omit" });
    if (!r.ok) throw new Error(`device URL: HTTP ${r.status}`);
    device = await r.json();
  }
  // Created once its attributes are known: the element loads as soon as it is connected.
  const player = doc.createElement("tessera-player");
  for (const [k, v] of Object.entries({ tv: "", autoplay: "", label: cfg.title || "Video", ...playerAttributes(cfg, pid, device) })) player.setAttribute(k, v);
  player.addEventListener("tessera-back", () => exitApp(win));
  player.addEventListener("tessera-error", (e) => (status.textContent = `Playback error: ${e.detail?.message ?? e.detail}`));
  player.addEventListener("playing", () => (status.textContent = ""), true);
  doc.getElementById("stage").prepend(player);
}

if (typeof window !== "undefined" && window.document) {
  main(window).catch((e) => {
    const s = window.document.getElementById("status");
    if (s) s.textContent = String(e?.message ?? e);
  });
}
