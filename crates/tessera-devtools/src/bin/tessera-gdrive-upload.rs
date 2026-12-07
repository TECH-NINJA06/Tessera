//! `tessera-gdrive-upload`: resumable upload of one large file to Google Drive, for
//! test fixtures such as E7's 10 GB file. OpenDAL's gdrive writer uses a single-request
//! upload, which does not suit multi-GB files.
//!
//! ```text
//! cargo run -p tessera-devtools --bin tessera-gdrive-upload -- --file D:/tessera-media/e4/moov_end_10g.mp4
//! ```
//!
//! - Uses `GDRIVE_CLIENT_ID` / `GDRIVE_CLIENT_SECRET` / `GDRIVE_REFRESH_TOKEN` from
//!   `secrets.local.env`; never prints tokens.
//! - Uploads in chunks (multiples of 256 KiB) to a resumable session. The session URI
//!   is kept next to the file (`<file>.gdrive-upload.json`), so a rerun resumes.
//! - Refreshes the access token before it expires (uploads can outlast one hour).
//! - At the end, compares Drive's `md5Checksum` with the local file.

use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use clap::Parser;
use reqwest::StatusCode;
use tessera_connector::config::{SECRETS_FILE, Secrets};
use tessera_devtools::gdrive::{Auth, find_files, find_or_create_folder};

#[derive(Parser)]
#[command(about = "Resumable upload of a large file into a Google Drive folder")]
struct Cli {
    #[arg(long)]
    file: PathBuf,
    /// Folder (in My Drive's root) to upload into; created if missing.
    #[arg(long, default_value = "tessera")]
    folder: String,
    #[arg(long, default_value_t = 32)]
    chunk_mib: u64,
    #[arg(long, default_value = SECRETS_FILE)]
    secrets: PathBuf,
}

/// An existing file of this name and size in the folder: (id, md5).
async fn existing(
    http: &reqwest::Client,
    auth: &mut Auth,
    folder: &str,
    name: &str,
    size: u64,
) -> anyhow::Result<Option<(String, String)>> {
    Ok(find_files(http, auth, folder, name)
        .await?
        .into_iter()
        .find(|f| f.size == size)
        .map(|f| (f.id, f.md5)))
}

fn state_path(file: &Path) -> PathBuf {
    let mut p = file.as_os_str().to_owned();
    p.push(".gdrive-upload.json");
    PathBuf::from(p)
}

/// Ask the session how many bytes it has (resumable-upload status query).
async fn session_offset(
    http: &reqwest::Client,
    auth: &mut Auth,
    uri: &str,
    size: u64,
) -> anyhow::Result<Option<u64>> {
    let r = http
        .put(uri)
        .bearer_auth(auth.bearer(http).await?)
        .header("Content-Length", "0")
        .header("Content-Range", format!("bytes */{size}"))
        .send()
        .await?;
    match r.status().as_u16() {
        200 | 201 => Ok(Some(size)),
        308 => Ok(Some(next_offset(&r))),
        404 | 410 => Ok(None), // session expired
        s => anyhow::bail!("status query HTTP {s}"),
    }
}

/// From a 308's `Range: bytes=0-N`, the next byte to send.
fn next_offset(r: &reqwest::Response) -> u64 {
    r.headers()
        .get("range")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.rsplit('-').next())
        .and_then(|n| n.parse::<u64>().ok())
        .map(|n| n + 1)
        .unwrap_or(0)
}

fn md5_file(path: &Path) -> anyhow::Result<String> {
    use md5::{Digest, Md5};
    let mut f = std::fs::File::open(path)?;
    let mut h = Md5::new();
    let mut buf = vec![0u8; 8 << 20];
    loop {
        let n = f.read(&mut buf)?;
        if n == 0 {
            break;
        }
        h.update(&buf[..n]);
    }
    Ok(hex::encode(h.finalize()))
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    let size = std::fs::metadata(&cli.file)?.len();
    let name = cli.file.file_name().unwrap().to_string_lossy().into_owned();
    let http = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none()) // 308 means "resume incomplete" here
        .timeout(Duration::from_secs(600))
        .build()?;
    let secrets = Secrets::load(&cli.secrets)?;
    let mut auth = Auth::new(&http, &secrets).await?;

    let folder = find_or_create_folder(&http, &mut auth, &cli.folder).await?;
    if let Some((id, _)) = existing(&http, &mut auth, &folder, &name, size).await? {
        println!(
            "already on Drive: {}/{name} ({} bytes), id {id}",
            cli.folder, size
        );
        return Ok(());
    }

    // Resume a saved session or start one.
    let state = state_path(&cli.file);
    let mut uri: Option<String> = std::fs::read_to_string(&state)
        .ok()
        .and_then(|t| serde_json::from_str::<serde_json::Value>(&t).ok())
        .and_then(|v| {
            (v["size"].as_u64() == Some(size))
                .then(|| v["session"].as_str().map(str::to_string))
                .flatten()
        });
    let mut offset = 0;
    if let Some(u) = &uri {
        match session_offset(&http, &mut auth, u, size).await? {
            Some(o) => {
                offset = o;
                println!(
                    "resuming at {:.2} GB of {:.2} GB",
                    o as f64 / 1e9,
                    size as f64 / 1e9
                );
            }
            None => uri = None,
        }
    }
    let uri = match uri {
        Some(u) => u,
        None => {
            let meta = serde_json::json!({ "name": name, "parents": [folder] });
            let r = http
                .post("https://www.googleapis.com/upload/drive/v3/files?uploadType=resumable")
                .bearer_auth(auth.bearer(&http).await?)
                .header("Content-Type", "application/json; charset=UTF-8")
                .header("X-Upload-Content-Type", "video/mp4")
                .header("X-Upload-Content-Length", size.to_string())
                .body(meta.to_string())
                .send()
                .await?;
            anyhow::ensure!(
                r.status().is_success(),
                "could not start upload: HTTP {}",
                r.status()
            );
            let u = r
                .headers()
                .get("location")
                .and_then(|v| v.to_str().ok())
                .ok_or_else(|| anyhow::anyhow!("no session URI"))?
                .to_string();
            std::fs::write(
                &state,
                serde_json::json!({ "session": u, "size": size }).to_string(),
            )?;
            u
        }
    };

    let chunk = (cli.chunk_mib.max(1) << 20) / (256 << 10) * (256 << 10);
    let mut f = std::fs::File::open(&cli.file)?;
    let started = Instant::now();
    let start_offset = offset;
    let mut failures = 0u32;
    let mut file_id = None;
    while offset < size {
        let end = (offset + chunk).min(size);
        let mut buf = vec![0u8; (end - offset) as usize];
        f.seek(SeekFrom::Start(offset))?;
        f.read_exact(&mut buf)?;
        let token = auth.bearer(&http).await?;
        let r = http
            .put(&uri)
            .bearer_auth(token)
            .header(
                "Content-Range",
                format!("bytes {offset}-{}/{size}", end - 1),
            )
            .body(buf)
            .send()
            .await;
        match r {
            Ok(r) if r.status().as_u16() == 308 => {
                offset = next_offset(&r);
                failures = 0;
            }
            Ok(r) if r.status() == StatusCode::OK || r.status() == StatusCode::CREATED => {
                let v: serde_json::Value =
                    serde_json::from_str(&r.text().await?).unwrap_or_default();
                file_id = v["id"].as_str().map(str::to_string);
                offset = size;
            }
            Ok(r) if r.status() == StatusCode::UNAUTHORIZED => auth.renew(&http).await?,
            other => {
                failures += 1;
                let why = match other {
                    Ok(r) => format!("HTTP {}", r.status()),
                    Err(e) => e.to_string(),
                };
                anyhow::ensure!(
                    failures <= 8,
                    "giving up after repeated failures; last: {why} (rerun to resume)"
                );
                let wait = Duration::from_secs(2u64.pow(failures.min(6)));
                eprintln!("chunk at {offset} failed ({why}); retrying in {wait:?}");
                tokio::time::sleep(wait).await;
                if let Some(o) = session_offset(&http, &mut auth, &uri, size).await? {
                    offset = o;
                }
            }
        }
        let done = offset - start_offset;
        let secs = started.elapsed().as_secs_f64().max(0.001);
        let rate = done as f64 / secs / (1 << 20) as f64;
        let eta = if rate > 0.0 {
            (size - offset) as f64 / (1 << 20) as f64 / rate / 60.0
        } else {
            f64::NAN
        };
        println!(
            "{:5.1}%  {:.2} / {:.2} GB  {:.2} MiB/s  ETA {:.0} min",
            100.0 * offset as f64 / size as f64,
            offset as f64 / 1e9,
            size as f64 / 1e9,
            rate,
            eta
        );
    }
    let _ = std::fs::remove_file(&state);

    // Verify against Drive's checksum.
    let found = existing(&http, &mut auth, &folder, &name, size).await?;
    let (id, remote_md5) =
        found.ok_or_else(|| anyhow::anyhow!("upload finished but file not found"))?;
    print!("verifying MD5 of the local file... ");
    let local = md5_file(&cli.file)?;
    anyhow::ensure!(
        local == remote_md5,
        "MD5 mismatch: local {local}, Drive {remote_md5}"
    );
    println!("ok ({local})");
    println!(
        "uploaded {}/{name}, id {}",
        cli.folder,
        file_id.unwrap_or(id)
    );
    Ok(())
}
