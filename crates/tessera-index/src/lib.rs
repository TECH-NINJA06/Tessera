//! # AI index (Phase 4 track; design review)
//!
//! **Scope** (spec: "GPU inference pool; Whisper-class transcripts; text and frame embeddings; Lance writer in the
//! encode job; tenant library table; POST /v1/assets/search"). Off by default: `Feature::AiIndex` per tenant, and an
//! asset can opt out with `"ai_index": false`.
//!
//! **What is indexed.** One row per 4 s segment of the revision's segment grid (rung-independent): transcript text,
//! a text embedding of it, the embeddings of frames sampled every `TESSERA_AI_FRAME_INTERVAL_S` (default 1 s) and
//! their normalized mean (the keyframe vector), and a sprite thumbnail reference. Scene-cut frames are deferred.
//!
//! **Where it lives (BYOS).** The index is derived from customer media, so it is written into the customer's
//! storage beside the renditions: `<root>/<asset>/<revision>/ai/v<N>/segments.arrow`, `transcript.vtt`, and a
//! sealed `ai/index.json` naming the current version, the models and checksums. Tier B copies also go to the
//! streaming bucket. Tessera's database keeps only the tenant library table (`ai_library`: asset, title, duration,
//! revision, index version, models, state, sizes): no transcript text and no vectors. Deleting the asset deletes
//! the revision folders and so the index; it follows the asset's region like the renditions do.
//!
//! **Format.** Arrow IPC (Feather v2) via `arrow-ipc` only. The `lance` crate was evaluated: it pulls DataFusion,
//! object_store and protobuf code generation, too heavy for this build; Arrow is the format Lance is built on, so
//! `lance.write_dataset(pyarrow.ipc.open_file(f).read_all(), "index.lance")` migrates a file in one call, and
//! DuckDB, Polars and pyarrow read it as is. Vectors are `FixedSizeList<Float32, d>`, Lance's vector type.
//!
//! **Generations.** Each write for an asset gets the next index version; models (name, version, width) are
//! recorded in the file and in D0, so a model change is a new version, never a silent overwrite.
//!
//! **Pipeline.** The ladder commit (the encode job) queues the revision in `ai_library` when the flag is on; an
//! indexer (inline after the ladder, the API janitor in development, or `tessera-indexer` on a GPU machine: the
//! inference pool) claims it with a lease. It reads the committed lowest H.264 rung and main audio rendition from
//! storage (no second source read, so Drive's read-once rule holds), takes the transcript from a sidecar next to
//! the source (`<source>.vtt`), else the revision's caption tracks (auto captions first), else the transcriber;
//! samples frames with ffmpeg; embeds; writes the files; verifies them; then points the library row at them. A
//! failure never touches the revision: the row retries with backoff. `POST /v1/index/backfill` queues older assets.
//!
//! **Query path.** `POST /v1/assets/search` runs on the API node (the query node): it picks the tenant's ready
//! library rows (filters: asset ids, created range), loads each index from the customer's storage through the
//! connection (parsed files kept in an in-memory LRU, `TESSERA_AI_CACHE_MB`), embeds the query with the same
//! models, and ranks segments by hybrid score: transcript-vector cosine, BM25 over transcripts, frame-vector
//! cosine, weighted and renormalized over the signals the index has. Results carry asset, revision, segment-snapped
//! times (ready to become clip ranges), snippet and scores. Running it here rather than in the customer's account
//! keeps one implementation and no copy at rest; the bytes read are the customer's own files, cached only in memory.
//!
//! **Models (free, local).** Traits [`backends::Transcriber`], [`backends::TextEmbedder`],
//! [`backends::FrameEmbedder`] and [`backends::Summarizer`]: whisper.cpp (`whisper-server` or `whisper-cli`),
//! an OpenAI-compatible embeddings server (llama.cpp `llama-server --embedding` with BGE-small or MiniLM), a CLIP
//! server, and llama.cpp chat for optional query expansion and summaries. Defaults need no model: a hashed
//! bag-of-words text embedder, so search works (lexically) out of the box. No paid API is called anywhere.
//!
//! **E10.** [`e10`] and `tessera-e10` measure indexing seconds per media hour, index bytes per hour, cold and warm
//! query p50/p95, and MRR and recall@k on a labeled set. Billing comes last: indexed media minutes are metered on
//! the library row only.

pub mod backends;
pub mod build;
pub mod cache;
pub mod e10;
pub mod format;
pub mod search;
pub mod text;

pub use backends::{Backends, ModelInfo};
pub use format::{IndexMeta, Segment, SegmentIndex};
