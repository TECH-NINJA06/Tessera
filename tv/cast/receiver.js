// Tessera's Cast Web Receiver: plays a playback ID's HLS (CMAF) or DASH with the token in the URL, sends QoE beacons.
import { QoeTracker, receiverMedia, castBeaconTarget } from "/player.js";

const BEACON_EVERY_MS = 10_000;
const { framework } = globalThis.cast;
const context = framework.CastReceiverContext.getInstance();
const player = context.getPlayerManager();
const Events = framework.events.EventType;

let session = null; // { qoe, url } for the media now loaded

function newSessionId() {
  const a = new Uint8Array(12);
  crypto.getRandomValues(a);
  return Array.from(a, (x) => x.toString(16).padStart(2, "0")).join("");
}

function send(event, extra = {}) {
  if (!session?.url) return;
  const body = JSON.stringify(session.qoe.beacon(event, { player: "tessera-cast/0.1", format: session.format, position_s: Math.round(player.getCurrentTimeSec() || 0), ...extra }));
  // text/plain: no CORS preflight; the receiver sends no cookies or auth headers anywhere.
  if (!navigator.sendBeacon?.(session.url, new Blob([body], { type: "text/plain" }))) {
    fetch(session.url, { method: "POST", body, keepalive: true, headers: { "content-type": "text/plain" } }).catch(() => {});
  }
}

player.setMessageInterceptor(framework.messages.MessageType.LOAD, (request) => {
  try {
    request.media = Object.assign(request.media || {}, receiverMedia(request.media));
  } catch (e) {
    console.warn("tessera: refusing LOAD", e);
    return new framework.messages.ErrorData(framework.messages.ErrorType.LOAD_FAILED);
  }
  if (session) send("end");
  const target = castBeaconTarget(request.media.contentUrl);
  session = { qoe: new QoeTracker(newSessionId()), url: target ? `${target.edge}/${target.playbackId}/beacon` : null, format: request.media.contentType.includes("dash") ? "dash" : "hls" };
  session.qoe.requested();
  return request;
});

player.addEventListener(Events.PLAYING, () => {
  const ev = session?.qoe.playing();
  if (ev) send(ev);
});
player.addEventListener(Events.BUFFERING, (e) => {
  if (!session) return;
  if (e.isBuffering) {
    const ev = session.qoe.waiting();
    if (ev) send(ev);
  } else {
    session.qoe.playing();
  }
});
player.addEventListener(Events.PAUSE, () => session?.qoe.paused());
player.addEventListener(Events.BITRATE_CHANGED, (e) => {
  const ev = session?.qoe.switched(e.totalBitrate, null);
  if (ev) send(ev);
});
player.addEventListener(Events.ERROR, (e) => {
  if (session) send(session.qoe.failed(e.detailedErrorCode ?? e.error ?? "error"));
});
player.addEventListener(Events.MEDIA_FINISHED, () => {
  if (!session) return;
  session.qoe.paused();
  send("end");
  session = null;
});
setInterval(() => {
  if (session && session.qoe.startupMs !== null) send("heartbeat");
}, BEACON_EVERY_MS);

const options = new framework.CastReceiverOptions();
// Shaka handles fMP4 HLS (Tessera's CMAF segments) on every Cast generation.
options.useShakaForHls = true;
context.start(options);
