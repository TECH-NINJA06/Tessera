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
