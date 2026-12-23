// Tessera server SDK for TypeScript / JavaScript (Node 18+, Deno, Bun).

import { createHmac, createPrivateKey, randomUUID, sign as edSign, timingSafeEqual } from "node:crypto";

export type Json = null | boolean | number | string | Json[] | { [k: string]: Json };
export type Obj = Record<string, any>;

/** An RFC 9457 problem returned by the API. */
export class TesseraError extends Error {
  status: number;
  code: string;
  detail?: string;
  errors?: { field: string; message: string }[];
  constructor(status: number, body: Obj) {
    super(`${body.code ?? "http." + status}: ${body.detail ?? body.title ?? "request failed"}`);
    this.status = status;
    this.code = body.code ?? `http.${status}`;
    this.detail = body.detail;
    this.errors = body.errors;
  }
}

export interface TesseraOptions {
  /** `ak_…id.secret` as returned when the key was created. */
  apiKey: string;
  /** Default `http://127.0.0.1:8080`. */
  baseUrl?: string;
  fetch?: typeof fetch;
}

export class Tessera {
  private apiKey: string;
  private baseUrl: string;
  private fetchImpl: typeof fetch;

  constructor(opts: TesseraOptions) {
    this.apiKey = opts.apiKey.replace(/^Bearer\s+/i, "");
    this.baseUrl = (opts.baseUrl ?? "http://127.0.0.1:8080").replace(/\/$/, "");
    this.fetchImpl = opts.fetch ?? fetch;
  }

  /** Any API call. POSTs carry an Idempotency-Key, so a retried call is safe. */
  async request<T = Obj>(method: string, path: string, body?: Obj, idempotencyKey?: string): Promise<T> {
    const headers: Record<string, string> = { authorization: `Bearer ${this.apiKey}` };
    if (body !== undefined) headers["content-type"] = "application/json";
    if (method === "POST") headers["idempotency-key"] = idempotencyKey ?? randomUUID();
    const r = await this.fetchImpl(this.baseUrl + path, {
      method,
      headers,
      body: body === undefined ? undefined : JSON.stringify(body),
    });
    const text = await r.text();
    const parsed = text ? JSON.parse(text) : {};
    if (!r.ok) throw new TesseraError(r.status, parsed);
    return parsed as T;
  }

  connections = {
    create: (body: Obj) => this.request("POST", "/v1/connections", body),
    get: (id: string) => this.request("GET", `/v1/connections/${id}`),
    list: () => this.request("GET", "/v1/connections"),
    health: (id: string) => this.request("GET", `/v1/connections/${id}/health`),
    delete: (id: string) => this.request("DELETE", `/v1/connections/${id}`),
    /** Resolve once the conformance check has finished (`active` or `failed`). */
    waitUntilVerified: async (id: string, timeoutMs = 300_000) => {
      const end = Date.now() + timeoutMs;
      for (;;) {
        const c = await this.connections.get(id);
        if (c.state !== "verifying") return c;
        if (Date.now() > end) throw new Error(`connection ${id} still verifying`);
        await sleep(500);
      }
    },
  };

  assets = {
    /** `{connection_id, path}` (object stores) or `{connection_id, drive_file_id}` (Drive). */
    create: (body: Obj) => this.request("POST", "/v1/assets", body),
    get: (id: string) => this.request("GET", `/v1/assets/${id}`),
    list: (cursor?: string) => this.request("GET", `/v1/assets${cursor ? `?cursor=${cursor}` : ""}`),
    delete: (id: string) => this.request("DELETE", `/v1/assets/${id}`),
    checkSource: (id: string) => this.request("POST", `/v1/assets/${id}/check-source`),
    addRungs: (id: string, rungs: string[]) => this.request("POST", `/v1/assets/${id}/rungs`, { rungs }),
    /** Poll until the asset reaches one of `states` (default: playable or failed). */
    waitFor: async (id: string, states = ["committed", "failed"], timeoutMs = 3_600_000) => {
      const end = Date.now() + timeoutMs;
      for (;;) {
        const a = await this.assets.get(id);
        if (states.includes(a.state)) return a;
        if (Date.now() > end) throw new Error(`asset ${id} is still ${a.state}`);
        await sleep(1000);
      }
    },
  };

  playbackIds = {
    /** `{asset_id, policy: "public" | "signed", allowed_origins?}` */
    create: (body: Obj) => this.request("POST", "/v1/playback-ids", body),
    get: (id: string) => this.request("GET", `/v1/playback-ids/${id}`),
    disable: (id: string) => this.request("DELETE", `/v1/playback-ids/${id}`),
    /** URLs with a short-lived device token, for TVs and casting receivers that cannot send headers (`ttl` in seconds). */
    deviceUrl: (id: string, params: { ttl?: number; device?: "cast" | "airplay" | "roku" | "tizen" | "webos" | "other" } = {}) =>
      this.request("GET", `/v1/playback-ids/${id}/device-url${query(params)}`),
  };

  /** Saved clips (semantic_clips feature): a snapped range of a revision with its own playback ID; no media is written. */
  clips = {
    /** `{start_s, end_s}` or `{query}` (the best search hit), plus `padding_s`, `title`, `policy`, `revision_id`. */
    create: (assetId: string, body: Obj) => this.request("POST", `/v1/assets/${assetId}/clips`, body),
    list: (params: { asset_id?: string; cursor?: string; limit?: number } = {}) => this.request("GET", `/v1/clips${query(params)}`),
    get: (id: string) => this.request("GET", `/v1/clips/${id}`),
    delete: (id: string) => this.request("DELETE", `/v1/clips/${id}`),
  };

  signingKeys = {
    /** The private key is returned once; keep it on your server. */
    create: () => this.request("POST", "/v1/signing-keys"),
    list: () => this.request("GET", "/v1/signing-keys"),
    revoke: (id: string) => this.request("DELETE", `/v1/signing-keys/${id}`),
  };

  watchFolders = {
    create: (body: Obj) => this.request("POST", "/v1/watch-folders", body),
    get: (id: string) => this.request("GET", `/v1/watch-folders/${id}`),
    list: () => this.request("GET", "/v1/watch-folders"),
    delete: (id: string) => this.request("DELETE", `/v1/watch-folders/${id}`),
  };

  webhookEndpoints = {
    /** The `whsec_…` secret is returned once. */
    create: (body: { url: string; event_types?: string[] }) => this.request("POST", "/v1/webhook-endpoints", body),
    list: () => this.request("GET", "/v1/webhook-endpoints"),
    delete: (id: string) => this.request("DELETE", `/v1/webhook-endpoints/${id}`),
    test: (id: string) => this.request("POST", `/v1/webhook-endpoints/${id}/test`),
    deliveries: (state?: "pending" | "succeeded" | "failed") =>
      this.request("GET", `/v1/webhook-deliveries${state ? `?state=${state}` : ""}`),
    replay: (eventId: string, endpointId: string) =>
      this.request("POST", `/v1/webhook-deliveries/${eventId}/${endpointId}/replay`),
  };

  usage = (query = "") => this.request("GET", `/v1/usage${query}`);
  views = (query = "") => this.request("GET", `/v1/analytics/views${query}`);

  analytics = {
    /** QoE totals and breakdowns: `{asset_id, from, to, device, country, cdn, group_by, source, limit}`. */
    views: (params: Obj = {}) => this.request("GET", `/v1/analytics/views${query(params)}`),
    /**
     * Raw rows for your warehouse: `{table: "sessions" | "beacons" | "cmcd", format: "ndjson" | "csv" | "parquet", from, to, asset_id}`.
     * Returns the file's bytes (at most 31 days per call).
     */
    export: async (params: Obj = {}): Promise<Uint8Array> => {
      const r = await this.fetchImpl(`${this.baseUrl}/v1/analytics/export${query(params)}`, {
        headers: { authorization: `Bearer ${this.apiKey}` },
      });
      if (!r.ok) throw new TesseraError(r.status, await r.json().catch(() => ({})));
      return new Uint8Array(await r.arrayBuffer());
    },
  };
}

/** `?k=v&…` from the defined values of `params` (empty when none). */
function query(params: Obj): string {
  const q = new URLSearchParams();
  for (const [k, v] of Object.entries(params)) if (v !== undefined && v !== null) q.set(k, String(v));
  const s = q.toString();
  return s ? `?${s}` : "";
}

function sleep(ms: number) {
  return new Promise((r) => setTimeout(r, ms));
}

const b64url = (b: Buffer | string) => Buffer.from(b).toString("base64url");

export interface ViewerTokenOptions {
  /** The signing key's private seed (`private_key` from `signingKeys.create()`). */
  privateKey: string;
  /** The signing key's id (`sk_…`). */
  keyId: string;
  playbackId: string;
  /** `v` (video, default) or `t` (thumbnails and storyboards). */
  audience?: "v" | "t";
  /** Lifetime in seconds (default 3600). */
  expiresIn?: number;
  /** Unix seconds; for tests. */
  now?: number;
}

/** A viewer token for a signed playback ID: append `?token=` to the HLS/DASH URL. */
export function signViewerToken(o: ViewerTokenOptions): string {
  const seed = Buffer.from(o.privateKey, "base64url");
  if (seed.length !== 32) throw new Error("privateKey must be the 32-byte seed (base64url)");
  // PKCS#8 wrapper for a raw Ed25519 seed.
  const der = Buffer.concat([Buffer.from("302e020100300506032b657004220420", "hex"), seed]);
  const key = createPrivateKey({ key: der, format: "der", type: "pkcs8" });
  const now = o.now ?? Math.floor(Date.now() / 1000);
  const header = b64url(JSON.stringify({ alg: "EdDSA", typ: "JWT", kid: o.keyId }));
  const claims = b64url(JSON.stringify({ sub: o.playbackId, aud: o.audience ?? "v", exp: now + (o.expiresIn ?? 3600) }));
  const input = `${header}.${claims}`;
  return `${input}.${b64url(edSign(null, Buffer.from(input), key))}`;
}

export interface WebhookEvent {
  type: string;
  timestamp: string;
  data: Obj;
}

export class WebhookVerificationError extends Error {}

/**
 * Check a Standard Webhooks signature and return the event. `headers` may be a
 * `Headers` object or a plain record; `body` must be the raw request body.
 */
export function verifyWebhook(
  secret: string,
  headers: Headers | Record<string, string | string[] | undefined>,
  body: string | Buffer,
  opts: { toleranceSeconds?: number; now?: number } = {},
): WebhookEvent {
  const get = (k: string): string | undefined => {
    if (typeof (headers as Headers).get === "function") return (headers as Headers).get(k) ?? undefined;
    const v = (headers as Record<string, string | string[] | undefined>)[k];
    return Array.isArray(v) ? v[0] : v;
  };
  const id = get("webhook-id");
  const ts = get("webhook-timestamp");
  const sigs = get("webhook-signature");
  if (!id || !ts || !sigs) throw new WebhookVerificationError("missing webhook-id, webhook-timestamp or webhook-signature");
  const now = opts.now ?? Math.floor(Date.now() / 1000);
  if (Math.abs(now - Number(ts)) > (opts.toleranceSeconds ?? 300)) throw new WebhookVerificationError("timestamp outside tolerance");
  const raw = typeof body === "string" ? Buffer.from(body) : body;
  const key = Buffer.from(secret.replace(/^whsec_/, ""), "base64");
  const expected = createHmac("sha256", key).update(`${id}.${ts}.`).update(raw).digest();
  const ok = sigs.split(" ").some((s) => {
    const [version, value] = s.split(",");
    if (version !== "v1" || !value) return false;
    const got = Buffer.from(value, "base64");
    return got.length === expected.length && timingSafeEqual(got, expected);
  });
  if (!ok) throw new WebhookVerificationError("no matching signature");
  return JSON.parse(raw.toString("utf8"));
}
