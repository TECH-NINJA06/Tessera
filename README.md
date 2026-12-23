# Tessera

**Video infrastructure that never takes custody of your video.**

Tessera is a video API (upload, encode, stream, analyse, search, go live) built on bring-your-own-storage. Every
source file, rendition, manifest, caption and AI index is written to storage the customer owns: their S3 bucket,
their Google Drive, their NAS. Tessera runs the pipeline and the delivery edge; it stores no customer media.

## Why

Hosted video platforms copy your library into their storage and bill you for it every month, forever. Tessera
inverts that: the encoded output lands next to your sources, in a self-describing layout (`tessera.json`, CMAF
segments, HLS and DASH manifests) that stays playable and portable even without Tessera. Leave, and you keep
everything.

## Features

**Storage**
- Connections to S3, Cloudflare R2, Google Cloud Storage, Backblaze B2 and any S3-compatible store (MinIO, RustFS,
  Ceph, Wasabi), built on Apache OpenDAL.
- Google Drive: pick files and stream them, with the streaming copy written to a bucket you own.
- NAS and local disks through a small agent that opens an outbound QUIC tunnel to a regional relay (no inbound
  ports).
- Each connection runs a conformance check that compares the provider's declared capabilities with what it actually
  does. It also has quota budgets, bounded retries and health checks.
- Watch folders: new files in a connected folder become assets automatically.

**Encoding**
- tus resumable uploads, or ingest straight from a connected path.
- Fast-start: a first playable rendition in seconds, while the full ladder encodes in parallel chunks.
- H.264 and AV1 ladders, HDR (HDR10, HLG, tone-mapped SDR fallback), per-title ladders, alternate audio, WebVTT
  captions.
- Edge cases are handled: VFR, rotation, audio-only and truncated sources.
- Storage policies per asset:
  - **eager:** the full ladder at ingest;
  - **lazy:** two anchor rungs, the rest built on first demand;
  - **archive.**
- Every output generation is sealed by a commit record, so a crash mid-write never leaves a half-published asset.
  The metadata database can be rebuilt from storage alone.
- Jobs run on Temporal (durable, with retries and crash recovery) or in-process for development.
- Customer-VPC workers: encode inside your own network over an outbound-only mTLS gRPC channel.

**Delivery**
- Playback IDs, public or signed with Ed25519 JWS viewer tokens. Segment URLs carry derived tokens.
- A regional shield cache on Pingora: a consistent-hash cluster with slice caching, single-flight, prefetch and
  per-origin request budgets.
- Multi-CDN steering with signed CDN URLs, and origin outage detection with failover.
- Optional peer-to-peer delivery (WebRTC, with TURN) for large audiences.
- DRM: CENC `cbcs` packaging, so one set of segments serves Widevine, PlayReady and FairPlay. Keys come from a CPIX
  key provider (or a local one), and content keys are never stored in the customer's bucket. ClearKey is available
  for testing.

**Live**
- SRT and RTMP ingest, a live ABR ladder, LL-HLS and low-latency DASH. Sub-second glass-to-glass latency on a LAN.
- DVR windows, stream keys with rotation, and automatic recording to a normal asset when the stream ends.
- Live clipping: cut "the last 30 seconds" and get a playable clip within seconds of the moment.

**AI (runs locally, no paid APIs)**
- An AI index per asset: a transcript (whisper.cpp), text and frame embeddings (fastembed / CLIP) per 4-second
  segment. It is stored as Arrow files in the customer's storage.
- Hybrid search across a library ("the moment someone mentions the launch date").
- Semantic clips: virtual clips cut from search hits, each with its own playback ID. No media is re-encoded.
- Highlights: turn the best hits for a set of queries into clips.
- Optional query expansion through a self-hosted LLM server.

**Analytics and operations**
- Viewer QoE on ClickHouse, fed by player beacons and CMCD: views, startup time, rebuffer ratio, bitrate, errors
  and live latency, broken down by asset, device, country and CDN.
- Delivery and usage reports, and a per-viewer data export.
- Prometheus metrics with Grafana dashboards and SLO alerts, OpenTelemetry traces (one per job, sampled per playback
  session) and a status page.
- Postgres with row-level security per tenant, encrypted credentials (per-tenant data keys under a rotating master
  key), backups with point-in-time restore, and account deletion.
- Webhooks with signed deliveries, retries and replay.

**Players and SDKs**
- `<tessera-player>`: a web component wrapping hls.js and Shaka. It handles token refresh, QoE beacons, CMCD, P2P,
  DRM, low-latency live and AV1 fallback.
- Smart TV apps (Samsung Tizen, LG webOS, Roku) and a Chromecast receiver, using short-lived device URLs.
- Native SDKs: Android (Media3/ExoPlayer) and iOS (AVPlayer, Swift package).
- Server SDKs for TypeScript, Python and Go. Every endpoint is described in the OpenAPI document at
  `/openapi.json`.

## Architecture

```
            your storage (S3 / R2 / GCS / B2 / Drive / NAS)
                 ▲  sources, renditions, manifests, AI index
                 │
 ┌───────────────┴──────────────┐        ┌───────────────────────────┐
 │ control plane   tessera-api  │◀──────▶│ Postgres (metadata, RLS)  │
 │ REST API, auth, webhooks     │        └───────────────────────────┘
 └───────┬──────────────┬───────┘        ┌───────────────────────────┐
         │ jobs         │ live           │ ClickHouse (viewer QoE)   │
 ┌───────▼──────┐  ┌────▼─────────┐      └───────────────────────────┘
 │ Temporal +   │  │ live worker  │  SRT / RTMP in
 │ workers      │  │ LL-HLS/DASH  │
 │ (or your VPC)│  └────┬─────────┘
 └──────────────┘       │
            ┌───────────▼───────────┐     ┌──────────────┐
            │ playback edge         │────▶│ shield / CDN │────▶ players, TVs, apps
            │ tokens, manifests     │     │ (Pingora)    │      (+ optional P2P)
            └───────────────────────┘     └──────────────┘
```

## Repository layout

| Path | What it is |
|---|---|
| `crates/tessera-api` | Control-plane API and playback edge (axum). The `tessera-api` binary: `serve`, `live`, `admin …`. |
| `crates/tessera-core` | Domain types, state machines, credentials vault, feature flags. |
| `crates/tessera-db` | Postgres schema (reversible migrations), row-level security, queries. |
| `crates/tessera-workflow` | Job graph: probe → fast-start → chunked ladder → package → commit. `tessera-worker` and `tessera-indexer` binaries. |
| `crates/tessera-encode` | ffprobe analysis, ladders, frame-exact chunk plans, ffmpeg command building. |
| `crates/tessera-packager` | CMAF segmenting, HLS/DASH manifests, `index.json`, CENC encryption, virtual clips. |
| `crates/tessera-connector` | Layer above OpenDAL: capabilities, quota budgets, retries, the sealed commit protocol. |
| `crates/tessera-conformance` | Provider conformance kit. |
| `crates/tessera-shield` | Regional shield cluster on Pingora. |
| `crates/tessera-tokens` | Viewer JWS, segment tokens, Common Access Tokens, device tokens. |
| `crates/tessera-live` | SRT/RTMP ingest, the live ladder, LL-HLS and LL-DASH packaging. |
| `crates/tessera-drm` | CPIX key providers, DRM system signalling, ClearKey licences. |
| `crates/tessera-index` | AI index: transcripts, embeddings, Arrow files, hybrid search. |
| `crates/tessera-analytics` | ClickHouse ingest and queries for beacons and CMCD. |
| `crates/tessera-agent`, `crates/tessera-relay` | Local agent for NAS/disks and the regional relay it tunnels to. |
| `crates/tessera-vpc` | Customer-VPC worker channel (mTLS gRPC). |
| `crates/tessera-rangeproxy` | Range proxy that streams sources to ffmpeg without downloading them. |
| `crates/tessera-backup` | Base backups, WAL archive, point-in-time restore. |
| `crates/tessera-metrics`, `crates/tessera-telemetry` | Prometheus metrics and OpenTelemetry traces. |
| `crates/tessera-devtools` | OAuth helper and other developer tools. |
| `player/` | `<tessera-player>` web component and its tests. |
| `tv/` | Tizen, webOS, Roku and Chromecast apps. |
| `sdks/` | TypeScript, Python, Go, Android and iOS SDKs. |
| `examples/sample-app` | A small app built on the TypeScript SDK. |
| `deploy/` | Helm chart and Terraform for VPC workers, CDN config, Grafana, Prometheus rules, Alertmanager, TURN, backup units. |

## Requirements

- Rust 1.98+ (edition 2024)
- ffmpeg and ffprobe 7.1+ (with SRT for live)
- Postgres 16
- Optional:
  - Temporal (durable jobs; building with it needs `protoc`)
  - ClickHouse (analytics)
  - Node 22+ (player, TV apps and TypeScript SDK tests)
  - JDK 21 (Android SDK)

## Quick start

```sh
cargo build --workspace

tessera-api admin gen-master-key --save              # TESSERA_MASTER_KEY -> secrets.local.env
tessera-api admin bootstrap-db --admin-url postgres://postgres@127.0.0.1:5432/postgres
tessera-api admin create-tenant --name dev --save    # first API key -> secrets.local.env
tessera-api serve --dev                              # API on :8080, playback edge on :8081
```

Then open `http://127.0.0.1:8080/dashboard` and paste the API key, or use the API directly:

```sh
curl -H "Authorization: Bearer $TESSERA_API_KEY" -X POST http://127.0.0.1:8080/v1/connections \
     -d '{"name":"media","provider":"s3_compatible","bucket":"videos","endpoint":"http://127.0.0.1:9000", ...}'
curl -H "Authorization: Bearer $TESSERA_API_KEY" -X POST http://127.0.0.1:8080/v1/assets \
     -d '{"connection_id":"<id>","path":"talks/keynote.mp4"}'
```

`--dev` allows local `fs` connections and plain-http endpoints. Never use it in production.

Optional features are turned on per tenant:

```sh
tessera-api admin feature --tenant <id> --feature live      # also: drm, ai_index, semantic_clips, p2p, hdr, per_title, vpc_workers
```

### Playback

```html
<script type="module" src="tessera-player.js"></script>
<tessera-player playback-id="pb_..." token="<viewer JWS>" edge="https://edge.example.com"></tessera-player>
```

### TypeScript SDK

```ts
import { Tessera } from "@tessera/sdk";

const tessera = new Tessera({ apiKey: process.env.TESSERA_API_KEY, baseUrl: "https://api.example.com" });
const asset = await tessera.assets.create({ connection_id, path: "talks/keynote.mp4" });
await tessera.assets.waitFor(asset.id);
const pb = await tessera.playbackIds.create({ asset_id: asset.id, policy: "signed" });
const clip = await tessera.clips.create(asset.id, { start_s: 42, end_s: 72, title: "the good part" });
```

### Durable jobs and live

```sh
# Temporal-backed jobs
cargo build --features tessera-api/temporal,tessera-workflow/temporal
temporal server start-dev
tessera-api serve --engine temporal &
tessera-worker

# A dedicated live worker (SRT on :9000/udp, RTMP on :1935)
tessera-api live
ffmpeg -re -i input.mp4 -c copy -f mpegts "srt://127.0.0.1:9000?streamid=#!::r=<stream key>,m=publish"
```

## Configuration

Settings come from environment variables or `secrets.local.env` (gitignored). The common ones:

| Variable | Purpose |
|---|---|
| `TESSERA_DATABASE_URL`, `TESSERA_OWNER_DATABASE_URL` | Postgres (app role, owner role for migrations). |
| `TESSERA_MASTER_KEY` / `TESSERA_MASTER_KEYS`, `TESSERA_MASTER_KEY_ID` | Key wrapping for tenant data keys, with rotation. |
| `TESSERA_PUBLIC_URL`, `TESSERA_EDGE_URL`, `TESSERA_EDGE_KEY` | Public API and edge URLs, edge signing key. |
| `TESSERA_ENGINE`, `TESSERA_TEMPORAL_URL` | Job engine (`temporal`, `inline`, `none`). |
| `TESSERA_SHIELDS`, `TESSERA_SHIELD_KEY`, `TESSERA_CDN_*` | Shield cluster and CDN. |
| `TESSERA_CLICKHOUSE_*` | Analytics store. |
| `TESSERA_LIVE_*` | Live ingest listeners, encoder and limits. |
| `TESSERA_DRM_CPIX_URL` | Multi-DRM key provider. |
| `TESSERA_AI_*` | Local whisper, embedding, CLIP and LLM servers. |
| `TESSERA_P2P_*`, `TESSERA_TURN_*`, `TESSERA_STUN_URLS` | Peer-to-peer delivery. |
| `TESSERA_GOOGLE_*` | Google Drive OAuth client (customer-owned). |

Storage connections for the conformance kit and tests live in `connections.local.toml` (see
`connections.example.toml`). Secrets are referenced as `${NAME}`.

## Testing

```sh
cargo test --workspace                 # unit, integration and media tests
node player/test.mjs                   # web player
node tv/test.mjs                       # TV apps and cast receiver
cd sdks/android && ./gradlew :tessera-player:testDebugUnitTest
```

Integration tests create throwaway Postgres databases (`TESSERA_TEST_ADMIN_URL`) and skip themselves when
Postgres, ClickHouse or Temporal is not running. Media tests generate their own sources with ffmpeg.
