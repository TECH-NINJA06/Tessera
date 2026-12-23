// End-to-end check of the SDK against a running Tessera (dev mode).

import { Tessera, TesseraError, signViewerToken, verifyWebhook } from "../src/index.ts";

const env = (k: string) => {
  const v = process.env[k];
  if (!v) throw new Error(`${k} is not set`);
  return v;
};

const tessera = new Tessera({ apiKey: env("TESSERA_API_KEY"), baseUrl: env("TESSERA_BASE_URL") });

// Errors are typed problems.
try {
  await tessera.assets.get("00000000-0000-0000-0000-000000000000");
  throw new Error("expected a 404");
} catch (e) {
  if (!(e instanceof TesseraError) || e.status !== 404) throw e;
}

const conn = await tessera.connections.create({ name: "ts-smoke", provider: "fs", path: env("TESSERA_FS_DIR") });
const verified = await tessera.connections.waitUntilVerified(conn.id);
if (verified.state !== "active") throw new Error(`connection ${verified.state}`);

const created = await tessera.assets.create({ connection_id: conn.id, path: env("TESSERA_SOURCE"), storage_policy: "eager" });
const asset = await tessera.assets.waitFor(created.id);
if (asset.state !== "committed") throw new Error(`asset ${asset.state}`);

const key = await tessera.signingKeys.create();
const pb = await tessera.playbackIds.create({ asset_id: asset.id, policy: "signed" });
const token = signViewerToken({ privateKey: key.private_key, keyId: key.id, playbackId: pb.id, expiresIn: 600 });
const r = await fetch(`${env("TESSERA_EDGE_URL")}/${pb.id}.m3u8?token=${token}`);
const master = await r.text();
if (r.status !== 200 || !master.startsWith("#EXTM3U")) throw new Error(`edge said ${r.status}: ${master}`);
const unsigned = await fetch(`${env("TESSERA_EDGE_URL")}/${pb.id}.m3u8`);
if (unsigned.status !== 403) throw new Error("signed playback without a token must be refused");

// Clips: a snapped range with its own playback ID, played through the edge.
const clip = await tessera.clips.create(asset.id, { start_s: 0.5, end_s: 1.5, title: "smoke" });
if (clip.start_s !== 0 || !(clip.end_s > 1.5) || !clip.playback_id) throw new Error(`clip: ${JSON.stringify(clip)}`);
const clips = await tessera.clips.list({ asset_id: asset.id });
if (clips.data.length !== 1 || (await tessera.clips.get(clip.id)).title !== "smoke") throw new Error(`clips: ${JSON.stringify(clips)}`);
const cr = await fetch(`${env("TESSERA_EDGE_URL")}/${clip.playback_id}.m3u8`);
if (cr.status !== 200 || !(await cr.text()).startsWith("#EXTM3U")) throw new Error(`clip edge said ${cr.status}`);
await tessera.clips.delete(clip.id);

const headers = { "webhook-id": env("WEBHOOK_ID"), "webhook-timestamp": env("WEBHOOK_TS"), "webhook-signature": env("WEBHOOK_SIG") };
const event = verifyWebhook(env("WEBHOOK_SECRET"), headers, env("WEBHOOK_BODY"), { now: Number(env("WEBHOOK_TS")) });
if (event.type !== "asset.ready") throw new Error(`webhook type ${event.type}`);
let tamperedOk = false;
try {
  verifyWebhook(env("WEBHOOK_SECRET"), headers, env("WEBHOOK_BODY") + " ", { now: Number(env("WEBHOOK_TS")) });
  tamperedOk = true;
} catch {}
if (tamperedOk) throw new Error("a tampered webhook verified");

const views = await tessera.analytics.views({ asset_id: asset.id });
if (typeof views.views?.sessions !== "number") throw new Error(`views: ${JSON.stringify(views)}`);
try {
  const rows = await tessera.analytics.export({ table: "sessions", format: "csv" });
  if (!new TextDecoder().decode(rows).startsWith('"asset_id"')) throw new Error("export: no CSV header");
} catch (e: any) {
  if (e.code !== "analytics.unavailable") throw e; // no ClickHouse behind this API
}

console.log(`OK typescript asset=${asset.id} rungs=${JSON.stringify(asset.rungs_materialized)}`);
