//! Model backends: traits, deterministic fakes for tests, and free local servers over HTTP (whisper.cpp, llama.cpp,
//! a CLIP server). Nothing here downloads a model or calls a paid API.

use std::fmt;
use std::future::Future;
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, bail};
use base64::Engine;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::text::{self, Cue};

pub type BoxFut<'a, T> = Pin<Box<dyn Future<Output = anyhow::Result<T>> + Send + 'a>>;

/// A model as recorded in the index; a different `id()` means a new index generation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModelInfo {
    pub name: String,
    pub version: String,
    /// Embedding width (0: unknown until the first call, or not an embedder).
    #[serde(default)]
    pub dim: usize,
}

impl ModelInfo {
    pub fn new(name: impl Into<String>, version: impl Into<String>, dim: usize) -> Self {
        ModelInfo { name: name.into(), version: version.into(), dim }
    }

    pub fn id(&self) -> String {
        format!("{}@{}", self.name, self.version)
    }
}

pub trait Transcriber: Send + Sync {
    fn model(&self) -> ModelInfo;
    /// Speech in a 16 kHz mono WAV, as timed cues.
    fn transcribe<'a>(&'a self, wav: &'a Path, language: Option<&'a str>) -> BoxFut<'a, Vec<Cue>>;
}

pub trait TextEmbedder: Send + Sync {
    fn model(&self) -> ModelInfo;
    /// One L2-normalized vector per passage.
    fn embed<'a>(&'a self, texts: &'a [String]) -> BoxFut<'a, Vec<Vec<f32>>>;
    /// A search query (models such as BGE want an instruction prefix on queries only).
    fn embed_query<'a>(&'a self, query: &'a str) -> BoxFut<'a, Vec<f32>>;
}

pub trait FrameEmbedder: Send + Sync {
    fn model(&self) -> ModelInfo;
    /// One vector per JPEG frame.
    fn embed_images<'a>(&'a self, jpegs: &'a [Vec<u8>]) -> BoxFut<'a, Vec<Vec<f32>>>;
    /// A text query in the same space as the frames (CLIP's text tower).
    fn embed_text<'a>(&'a self, query: &'a str) -> BoxFut<'a, Vec<f32>>;
}

/// An optional local LLM: query understanding and summaries. Search never needs it.
pub trait Summarizer: Send + Sync {
    fn model(&self) -> ModelInfo;
    fn complete<'a>(&'a self, system: &'a str, user: &'a str) -> BoxFut<'a, String>;
}

pub fn normalize(mut v: Vec<f32>) -> Vec<f32> {
    let n = v.iter().map(|x| x * x).sum::<f32>().sqrt();
    if n > 0.0 {
        v.iter_mut().for_each(|x| *x /= n);
    }
    v
}

pub fn cosine(a: &[f32], b: &[f32]) -> f32 {
    if a.len() != b.len() || a.is_empty() {
        return 0.0;
    }
    let (mut d, mut na, mut nb) = (0.0f32, 0.0f32, 0.0f32);
    for (x, y) in a.iter().zip(b) {
        d += x * y;
        na += x * x;
        nb += y * y;
    }
    if na == 0.0 || nb == 0.0 { 0.0 } else { d / (na.sqrt() * nb.sqrt()) }
}

fn fnv1a(bytes: &[u8]) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in bytes {
        h ^= u64::from(*b);
        h = h.wrapping_mul(0x0100_0000_01b3);
    }
    h
}

/// Feature-hashed bag of stemmed words: deterministic, model-free and lexical. The default when no
/// embedding server is configured, and the tests' text embedder.
#[derive(Debug, Clone)]
pub struct HashEmbedder {
    pub dim: usize,
}

impl Default for HashEmbedder {
    fn default() -> Self {
        HashEmbedder { dim: 256 }
    }
}

impl HashEmbedder {
    pub fn vector(&self, text: &str) -> Vec<f32> {
        let mut v = vec![0.0f32; self.dim];
        for t in text::tokens(text) {
            let h = fnv1a(t.as_bytes());
            let sign = if h >> 63 == 1 { -1.0 } else { 1.0 };
            v[(h % self.dim as u64) as usize] += sign;
        }
        normalize(v)
    }
}

impl TextEmbedder for HashEmbedder {
    fn model(&self) -> ModelInfo {
        ModelInfo::new("tessera-hash-bow", "1", self.dim)
    }
    fn embed<'a>(&'a self, texts: &'a [String]) -> BoxFut<'a, Vec<Vec<f32>>> {
        Box::pin(async move { Ok(texts.iter().map(|t| self.vector(t)).collect()) })
    }
    fn embed_query<'a>(&'a self, query: &'a str) -> BoxFut<'a, Vec<f32>> {
        Box::pin(async move { Ok(self.vector(query)) })
    }
}

/// Test frames: image vectors fill the first half, query vectors the second, so frames score exactly zero against any query.
#[derive(Debug, Clone)]
pub struct FakeFrameEmbedder {
    pub dim: usize,
}

fn pseudo_vector(seed: &[u8], dim: usize) -> Vec<f32> {
    let mut out = Vec::with_capacity(dim);
    let mut block = Sha256::digest(seed).to_vec();
    while out.len() < dim {
        for b in &block {
            if out.len() < dim {
                out.push(f32::from(*b) / 255.0 - 0.5);
            }
        }
        block = Sha256::digest(&block).to_vec();
    }
    normalize(out)
}

fn half(v: Vec<f32>, dim: usize, second: bool) -> Vec<f32> {
    let mut out = vec![0.0; dim];
    let at = if second { dim - v.len() } else { 0 };
    out[at..at + v.len()].copy_from_slice(&v);
    out
}

impl FrameEmbedder for FakeFrameEmbedder {
    fn model(&self) -> ModelInfo {
        ModelInfo::new("tessera-fake-frames", "1", self.dim)
    }
    fn embed_images<'a>(&'a self, jpegs: &'a [Vec<u8>]) -> BoxFut<'a, Vec<Vec<f32>>> {
        Box::pin(async move { Ok(jpegs.iter().map(|j| half(pseudo_vector(j, self.dim / 2), self.dim, false)).collect()) })
    }
    fn embed_text<'a>(&'a self, query: &'a str) -> BoxFut<'a, Vec<f32>> {
        Box::pin(async move { Ok(half(pseudo_vector(query.as_bytes(), self.dim / 2), self.dim, true)) })
    }
}

/// A transcriber that returns fixed cues (tests).
#[derive(Debug, Clone, Default)]
pub struct FakeTranscriber {
    pub cues: Vec<Cue>,
}

impl Transcriber for FakeTranscriber {
    fn model(&self) -> ModelInfo {
        ModelInfo::new("tessera-fake-asr", "1", 0)
    }
    fn transcribe<'a>(&'a self, _wav: &'a Path, _language: Option<&'a str>) -> BoxFut<'a, Vec<Cue>> {
        Box::pin(async move { Ok(self.cues.clone()) })
    }
}

/// whisper-cli (or any command) through the week 29 ASR template (`TESSERA_ASR_CMD`).
pub struct CommandTranscriber {
    pub cfg: tessera_encode::asr::AsrConfig,
}

impl Transcriber for CommandTranscriber {
    fn model(&self) -> ModelInfo {
        let model = self.cfg.model.as_deref().unwrap_or("whisper");
        let name = Path::new(model).file_stem().map(|s| s.to_string_lossy().into_owned()).unwrap_or_else(|| model.into());
        ModelInfo::new(name, "cli", 0)
    }
    fn transcribe<'a>(&'a self, wav: &'a Path, language: Option<&'a str>) -> BoxFut<'a, Vec<Cue>> {
        Box::pin(async move {
            let dir = wav.parent().context("the WAV has no directory")?;
            let vtt = tessera_encode::asr::transcribe(&self.cfg, wav, dir, language).await?;
            Ok(text::parse_vtt(&vtt))
        })
    }
}

fn http(timeout: Duration) -> reqwest::Client {
    reqwest::Client::builder().timeout(timeout).build().expect("an HTTP client builds")
}

fn endpoint(base: &str, path: &str) -> String {
    let base = base.trim_end_matches('/');
    if base.ends_with(path) { base.to_string() } else { format!("{base}{path}") }
}

/// whisper.cpp's `whisper-server` (`POST /inference`, multipart), local and free; GPU when built with CUDA.
pub struct WhisperServer {
    pub url: String,
    pub model: String,
    client: reqwest::Client,
}

impl WhisperServer {
    pub fn new(url: &str, model: &str) -> Self {
        WhisperServer { url: endpoint(url, "/inference"), model: model.into(), client: http(Duration::from_secs(3600)) }
    }
}

impl Transcriber for WhisperServer {
    fn model(&self) -> ModelInfo {
        ModelInfo::new(self.model.clone(), "whisper.cpp", 0)
    }
    fn transcribe<'a>(&'a self, wav: &'a Path, language: Option<&'a str>) -> BoxFut<'a, Vec<Cue>> {
        Box::pin(async move {
            let bytes = tokio::fs::read(wav).await?;
            let part = reqwest::multipart::Part::bytes(bytes).file_name("audio.wav").mime_str("audio/wav")?;
            let form = reqwest::multipart::Form::new()
                .part("file", part)
                .text("response_format", "vtt")
                .text("temperature", "0.0")
                .text("language", language.unwrap_or("auto").to_string());
            let r = self.client.post(&self.url).multipart(form).send().await?;
            let status = r.status();
            let body = r.text().await?;
            if !status.is_success() {
                bail!("whisper-server answered {status}: {}", body.chars().take(200).collect::<String>());
            }
            let vtt = tessera_encode::asr::validate_vtt(&body).map_err(|e| anyhow::anyhow!("whisper-server output rejected: {e}"))?;
            Ok(text::parse_vtt(&vtt))
        })
    }
}

/// An OpenAI-compatible `/v1/embeddings` server on this machine: llama.cpp's `llama-server --embedding` (BGE,
/// MiniLM, nomic GGUFs), Ollama, LM Studio or infinity.
pub struct OpenAiEmbedder {
    pub url: String,
    pub model: String,
    pub query_prefix: String,
    pub dim: usize,
    client: reqwest::Client,
}

impl OpenAiEmbedder {
    pub fn new(url: &str, model: &str, query_prefix: &str, dim: usize) -> Self {
        OpenAiEmbedder {
            url: endpoint(url, "/v1/embeddings"),
            model: model.into(),
            query_prefix: query_prefix.into(),
            dim,
            client: http(Duration::from_secs(300)),
        }
    }
}

/// `{"data": [{"index": i, "embedding": [...]}, ...]}` in input order.
async fn openai_embeddings(client: &reqwest::Client, url: &str, body: Value, n: usize) -> anyhow::Result<Vec<Vec<f32>>> {
    let r = client.post(url).json(&body).send().await?;
    let status = r.status();
    let v: Value = r.json().await.with_context(|| format!("{url} answered {status} without JSON"))?;
    if !status.is_success() {
        bail!("{url} answered {status}: {v}");
    }
    let mut rows: Vec<(usize, Vec<f32>)> = v["data"]
        .as_array()
        .context("no data array")?
        .iter()
        .enumerate()
        .map(|(i, d)| {
            let e = d["embedding"].as_array().map(|a| a.iter().filter_map(|x| x.as_f64()).map(|x| x as f32).collect()).unwrap_or_default();
            (d["index"].as_u64().map(|x| x as usize).unwrap_or(i), normalize(e))
        })
        .collect();
    rows.sort_by_key(|r| r.0);
    if rows.len() != n || rows.iter().any(|r| r.1.is_empty()) {
        bail!("{url} returned {} embeddings for {n} inputs", rows.len());
    }
    Ok(rows.into_iter().map(|r| r.1).collect())
}

impl TextEmbedder for OpenAiEmbedder {
    fn model(&self) -> ModelInfo {
        ModelInfo::new(self.model.clone(), "openai-embeddings", self.dim)
    }
    fn embed<'a>(&'a self, texts: &'a [String]) -> BoxFut<'a, Vec<Vec<f32>>> {
        Box::pin(async move {
            if texts.is_empty() {
                return Ok(vec![]);
            }
            openai_embeddings(&self.client, &self.url, json!({"model": self.model, "input": texts}), texts.len()).await
        })
    }
    fn embed_query<'a>(&'a self, query: &'a str) -> BoxFut<'a, Vec<f32>> {
        Box::pin(async move {
            let input = format!("{}{query}", self.query_prefix);
            let mut v = openai_embeddings(&self.client, &self.url, json!({"model": self.model, "input": [input]}), 1).await?;
            Ok(v.remove(0))
        })
    }
}

/// CLIP behind an OpenAI-style `/embeddings` server that takes `"modality": "image"` with data-URI inputs
/// (infinity: `infinity_emb v2 --model-id openai/clip-vit-base-patch32`).
pub struct ClipServer {
    pub url: String,
    pub model: String,
    pub dim: usize,
    client: reqwest::Client,
}

impl ClipServer {
    pub fn new(url: &str, model: &str, dim: usize) -> Self {
        ClipServer { url: endpoint(url, "/embeddings"), model: model.into(), dim, client: http(Duration::from_secs(300)) }
    }
}

impl FrameEmbedder for ClipServer {
    fn model(&self) -> ModelInfo {
        ModelInfo::new(self.model.clone(), "clip-server", self.dim)
    }
    fn embed_images<'a>(&'a self, jpegs: &'a [Vec<u8>]) -> BoxFut<'a, Vec<Vec<f32>>> {
        Box::pin(async move {
            if jpegs.is_empty() {
                return Ok(vec![]);
            }
            let b64 = base64::engine::general_purpose::STANDARD;
            let input: Vec<String> = jpegs.iter().map(|j| format!("data:image/jpeg;base64,{}", b64.encode(j))).collect();
            openai_embeddings(&self.client, &self.url, json!({"model": self.model, "input": input, "modality": "image"}), jpegs.len()).await
        })
    }
    fn embed_text<'a>(&'a self, query: &'a str) -> BoxFut<'a, Vec<f32>> {
        Box::pin(async move {
            let mut v = openai_embeddings(&self.client, &self.url, json!({"model": self.model, "input": [query], "modality": "text"}), 1).await?;
            Ok(v.remove(0))
        })
    }
}

/// llama.cpp's `llama-server` (OpenAI-compatible `/v1/chat/completions`) with a free local model.
pub struct LlamaChat {
    pub url: String,
    pub model: String,
    client: reqwest::Client,
}

impl LlamaChat {
    pub fn new(url: &str, model: &str) -> Self {
        LlamaChat { url: endpoint(url, "/v1/chat/completions"), model: model.into(), client: http(Duration::from_secs(120)) }
    }
}

impl Summarizer for LlamaChat {
    fn model(&self) -> ModelInfo {
        ModelInfo::new(self.model.clone(), "llama.cpp", 0)
    }
    fn complete<'a>(&'a self, system: &'a str, user: &'a str) -> BoxFut<'a, String> {
        Box::pin(async move {
            let body = json!({"model": self.model, "temperature": 0.2, "max_tokens": 256,
                "messages": [{"role": "system", "content": system}, {"role": "user", "content": user}]});
            let r = self.client.post(&self.url).json(&body).send().await?;
            let status = r.status();
            let v: Value = r.json().await?;
            if !status.is_success() {
                bail!("llama-server answered {status}: {v}");
            }
            Ok(v["choices"][0]["message"]["content"].as_str().context("no completion")?.trim().to_string())
        })
    }
}

/// Extra search words from the LLM; the original query always stays.
pub async fn expand_query(llm: &dyn Summarizer, query: &str) -> anyhow::Result<String> {
    let out = llm
        .complete(
            "You rewrite video search queries. Reply with at most 8 extra keywords or synonyms, space separated, nothing else.",
            query,
        )
        .await?;
    let extra: String = out.chars().filter(|c| c.is_alphanumeric() || c.is_whitespace()).take(200).collect();
    Ok(format!("{query} {extra}").trim().to_string())
}

/// One or two sentences about a transcript (asset summaries).
pub async fn summarize(llm: &dyn Summarizer, transcript: &str) -> anyhow::Result<String> {
    let text: String = transcript.chars().take(12_000).collect();
    llm.complete("Summarize this video transcript in at most two sentences.", &text).await
}

/// The models one node uses. Cheap to clone.
#[derive(Clone)]
pub struct Backends {
    pub transcriber: Option<Arc<dyn Transcriber>>,
    pub text: Arc<dyn TextEmbedder>,
    pub frames: Option<Arc<dyn FrameEmbedder>>,
    pub summarizer: Option<Arc<dyn Summarizer>>,
    /// Seconds between sampled frames.
    pub frame_interval_s: f64,
}

impl fmt::Debug for Backends {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Backends")
            .field("transcriber", &self.transcriber.as_ref().map(|t| t.model().id()))
            .field("text", &self.text.model().id())
            .field("frames", &self.frames.as_ref().map(|t| t.model().id()))
            .field("summarizer", &self.summarizer.as_ref().map(|t| t.model().id()))
            .field("frame_interval_s", &self.frame_interval_s)
            .finish()
    }
}

impl Default for Backends {
    fn default() -> Self {
        Backends::from_env()
    }
}

fn env(name: &str) -> Option<String> {
    std::env::var(name).ok().map(|v| v.trim().to_string()).filter(|v| !v.is_empty())
}

impl Backends {
    /// Fakes only: hash text embedder, fake frames, no transcriber or LLM.
    pub fn fakes() -> Self {
        Backends {
            transcriber: None,
            text: Arc::new(HashEmbedder::default()),
            frames: Some(Arc::new(FakeFrameEmbedder { dim: 32 })),
            summarizer: None,
            frame_interval_s: 1.0,
        }
    }

    /// From `TESSERA_AI_*` (see secrets.example.env); unset, text uses the hash embedder and nothing else runs.
    pub fn from_env() -> Self {
        let dim = |n: &str| env(n).and_then(|d| d.parse().ok()).unwrap_or(0);
        let transcriber: Option<Arc<dyn Transcriber>> = match env("TESSERA_AI_WHISPER_URL") {
            Some(url) => Some(Arc::new(WhisperServer::new(&url, &env("TESSERA_AI_WHISPER_MODEL").unwrap_or_else(|| "whisper".into())))),
            None => tessera_encode::asr::AsrConfig::from_env().map(|cfg| Arc::new(CommandTranscriber { cfg }) as Arc<dyn Transcriber>),
        };
        let text: Arc<dyn TextEmbedder> = match env("TESSERA_AI_EMBED_URL") {
            Some(url) => Arc::new(OpenAiEmbedder::new(
                &url,
                &env("TESSERA_AI_EMBED_MODEL").unwrap_or_else(|| "bge-small-en-v1.5".into()),
                &std::env::var("TESSERA_AI_EMBED_QUERY_PREFIX").unwrap_or_default(),
                dim("TESSERA_AI_EMBED_DIM"),
            )),
            None => Arc::new(HashEmbedder::default()),
        };
        let frames = env("TESSERA_AI_CLIP_URL").map(|url| {
            Arc::new(ClipServer::new(&url, &env("TESSERA_AI_CLIP_MODEL").unwrap_or_else(|| "openai/clip-vit-base-patch32".into()), dim("TESSERA_AI_CLIP_DIM")))
                as Arc<dyn FrameEmbedder>
        });
        let summarizer = env("TESSERA_AI_LLM_URL")
            .map(|url| Arc::new(LlamaChat::new(&url, &env("TESSERA_AI_LLM_MODEL").unwrap_or_else(|| "local".into()))) as Arc<dyn Summarizer>);
        let frame_interval_s = env("TESSERA_AI_FRAME_INTERVAL_S").and_then(|v| v.parse().ok()).filter(|v: &f64| *v >= 0.25).unwrap_or(1.0);
        Backends { transcriber, text, frames, summarizer, frame_interval_s }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::Json;
    use axum::routing::post;

    #[tokio::test]
    async fn hash_embedder_is_lexical_and_deterministic() {
        let e = HashEmbedder::default();
        let v = e.embed(&["sourdough bread with rye".into(), "rocket launch".into()]).await.unwrap();
        let q = e.embed_query("baking sourdough bread").await.unwrap();
        assert!(cosine(&q, &v[0]) > 0.4 && cosine(&q, &v[1]).abs() < 0.2, "{} {}", cosine(&q, &v[0]), cosine(&q, &v[1]));
        assert_eq!(e.vector("x y z"), HashEmbedder::default().vector("x y z"));
        let f = FakeFrameEmbedder { dim: 8 };
        assert_eq!(f.embed_images(&[b"a".to_vec()]).await.unwrap()[0].len(), 8);
        assert_eq!(cosine(&f.embed_images(&[b"a".to_vec()]).await.unwrap()[0], &f.embed_text("a").await.unwrap()), 0.0);
    }

    /// The HTTP backends against fakes of the local servers' wire formats.
    #[tokio::test]
    async fn local_server_wire_formats() {
        let app = axum::Router::new()
            .route("/v1/embeddings", post(|Json(b): Json<Value>| async move {
                let n = b["input"].as_array().unwrap().len();
                Json(json!({"data": (0..n).rev().map(|i| json!({"index": i, "embedding": [i as f64 + 1.0, 0.0]})).collect::<Vec<_>>()}))
            }))
            .route("/embeddings", post(|Json(b): Json<Value>| async move {
                assert!(b["modality"] == "image" || b["modality"] == "text");
                if b["modality"] == "image" {
                    assert!(b["input"][0].as_str().unwrap().starts_with("data:image/jpeg;base64,"));
                }
                Json(json!({"data": [{"index": 0, "embedding": [0.0, 3.0]}]}))
            }))
            .route("/v1/chat/completions", post(|Json(b): Json<Value>| async move {
                assert_eq!(b["messages"][1]["content"], "dog park");
                Json(json!({"choices": [{"message": {"content": "puppy, grass!"}}]}))
            }))
            .route("/inference", post(|body: axum::body::Bytes| async move {
                let s = String::from_utf8_lossy(&body);
                assert!(s.contains("name=\"response_format\"") && s.contains("vtt") && s.contains("RIFF"));
                "WEBVTT\n\n00:00:00.000 --> 00:00:02.000\n hello from whisper\n".to_string()
            }));
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", l.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(l, app).await.unwrap() });

        let e = OpenAiEmbedder::new(&base, "bge-small", "query: ", 2);
        let v = e.embed(&["a".into(), "b".into()]).await.unwrap();
        assert_eq!(v, vec![vec![1.0, 0.0], vec![1.0, 0.0]]);
        assert_eq!(e.embed_query("q").await.unwrap(), vec![1.0, 0.0]);
        let c = ClipServer::new(&base, "clip", 2);
        assert_eq!(c.embed_images(&[vec![0xff, 0xd8]]).await.unwrap(), vec![vec![0.0, 1.0]]);
        assert_eq!(c.embed_text("cat").await.unwrap(), vec![0.0, 1.0]);
        let llm = LlamaChat::new(&base, "qwen");
        assert_eq!(expand_query(&llm, "dog park").await.unwrap(), "dog park puppy grass");
        let dir = tempfile::tempdir().unwrap();
        let wav = dir.path().join("a.wav");
        std::fs::write(&wav, b"RIFF....WAVE").unwrap();
        let w = WhisperServer::new(&base, "ggml-base.en");
        assert_eq!(w.transcribe(&wav, Some("en")).await.unwrap()[0].text, "hello from whisper");
        assert_eq!(w.model().id(), "ggml-base.en@whisper.cpp");
    }
}
