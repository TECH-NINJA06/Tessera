// Tessera sample app: a video site in one file, built from the TypeScript SDK and
// <tessera-player>. Run: `node examples/sample-app/server.ts` (Node 22.6+).
//
// Environment:
//   TESSERA_API_KEY     an API key (ak_….secret)
//   TESSERA_BASE_URL    the API (default http://127.0.0.1:8080)
//   TESSERA_EDGE_URL    the playback edge (default http://127.0.0.1:8081)
//   WEBHOOK_SECRET      the whsec_… of a webhook endpoint pointing at /webhooks
//   PORT                default 3000
//
// What it shows:
//   /                    your assets, with links to watch them
//   /watch/<asset id>    a signed playback ID, a viewer token, and the player
//   /token/<playback id> fresh viewer tokens (the player calls it when one expires)
//   POST /webhooks       Tessera events, signature-checked, logged to the console
//
// The signing key is created on first run and kept in .sample-app-state.json; in
// production keep it in your secret store.

import { createServer, type IncomingMessage, type ServerResponse } from "node:http";
import { readFileSync, writeFileSync, existsSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { dirname, join } from "node:path";
import { Tessera, signViewerToken, verifyWebhook } from "../../sdks/typescript/src/index.ts";

const here = dirname(fileURLToPath(import.meta.url));
const apiKey = process.env.TESSERA_API_KEY;
if (!apiKey) throw new Error("set TESSERA_API_KEY");
const edge = (process.env.TESSERA_EDGE_URL ?? "http://127.0.0.1:8081").replace(/\/$/, "");
const tessera = new Tessera({ apiKey, baseUrl: process.env.TESSERA_BASE_URL });
const stateFile = process.env.SAMPLE_STATE ?? join(here, ".sample-app-state.json");

type State = { key?: { id: string; private_key: string }; playback: Record<string, string> };
const state: State = existsSync(stateFile) ? JSON.parse(readFileSync(stateFile, "utf8")) : { playback: {} };
const save = () => writeFileSync(stateFile, JSON.stringify(state, null, 2));

async function signingKey() {
  if (!state.key) {
    const k = await tessera.signingKeys.create();
    state.key = { id: k.id, private_key: k.private_key };
    save();
  }
  return state.key;
}

async function playbackFor(assetId: string) {
  if (!state.playback[assetId]) {
    const pb = await tessera.playbackIds.create({ asset_id: assetId, policy: "signed" });
    state.playback[assetId] = pb.id;
    save();
  }
  return state.playback[assetId];
}

async function token(playbackId: string) {
  const k = await signingKey();
  return signViewerToken({ privateKey: k.private_key, keyId: k.id, playbackId, expiresIn: 3600 });
}

const esc = (s: string) => String(s).replace(/[&<>"]/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" })[c]!);
const page = (title: string, body: string) =>
  `<!doctype html><meta charset=utf-8><meta name=viewport content="width=device-width,initial-scale=1"><title>${esc(title)}</title>
<style>body{font:16px system-ui;max-width:52em;margin:2em auto;padding:0 1em}li{margin:.4em 0}code{background:#f2f2f4;padding:0 .3em}</style>
<h1>${esc(title)}</h1>${body}`;

function send(res: ServerResponse, status: number, type: string, body: string | Buffer) {
  res.writeHead(status, { "content-type": type });
  res.end(body);
}

async function readBody(req: IncomingMessage) {
  const chunks: Buffer[] = [];
  for await (const c of req) chunks.push(c as Buffer);
  return Buffer.concat(chunks);
}

const server = createServer(async (req, res) => {
  try {
    const url = new URL(req.url ?? "/", "http://localhost");
    if (req.method === "GET" && url.pathname === "/") {
      const { data } = await tessera.assets.list();
      const items = data
        .map((a: any) => `<li><code>${esc(a.path)}</code> ${esc(a.state)} ${a.state === "committed" ? `<a href="/watch/${a.id}">watch</a>` : ""}</li>`)
        .join("");
      return send(res, 200, "text/html", page("Videos", `<ul>${items || "<li>No assets yet: register one with the API.</li>"}</ul>`));
    }
    const watch = url.pathname.match(/^\/watch\/([0-9a-f-]{36})$/);
    if (req.method === "GET" && watch) {
      const asset = await tessera.assets.get(watch[1]);
      const pid = await playbackFor(asset.id);
      const t = await token(pid);
      return send(res, 200, "text/html", page(asset.path, `
<script type="module" src="/tessera-player.js"></script>
<tessera-player edge="${esc(edge)}" playback-id="${esc(pid)}" token="${esc(t)}" token-url="/token/${esc(pid)}" label="${esc(asset.path)}"></tessera-player>
<p><a href="/">All videos</a></p>`));
    }
    const tok = url.pathname.match(/^\/token\/([A-Za-z0-9]{16,64})$/);
    if (req.method === "GET" && tok) {
      // Check here that the viewer may watch this video (your sessions, entitlements…).
      return send(res, 200, "application/json", JSON.stringify({ token: await token(tok[1]) }));
    }
    if (req.method === "GET" && url.pathname === "/tessera-player.js") {
      return send(res, 200, "text/javascript", readFileSync(join(here, "../../player/tessera-player.js")));
    }
    if (req.method === "POST" && url.pathname === "/webhooks") {
      const body = await readBody(req);
      try {
        const event = verifyWebhook(process.env.WEBHOOK_SECRET ?? "", req.headers as Record<string, string>, body);
        console.log(`webhook ${event.type}`, JSON.stringify(event.data));
        return send(res, 204, "text/plain", "");
      } catch (e) {
        console.warn(`webhook refused: ${(e as Error).message}`);
        return send(res, 400, "text/plain", "bad signature");
      }
    }
    send(res, 404, "text/plain", "not found");
  } catch (e) {
    console.error(e);
    send(res, 500, "text/plain", String((e as Error).message));
  }
});

const port = Number(process.env.PORT ?? 3000);
server.listen(port, "127.0.0.1", () => console.log(`sample app on http://127.0.0.1:${port}`));
