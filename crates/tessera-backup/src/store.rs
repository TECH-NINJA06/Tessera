//! Where backups go: a directory (`file:///D:/backups/d0`, or a plain path) or an S3-compatible bucket
//! (`s3://bucket/prefix?region=..&endpoint=..`), through OpenDAL.

use std::path::Path;

use anyhow::Context;
use bytes::Bytes;
use futures::{StreamExt, TryStreamExt};
use opendal::{ErrorKind, Operator};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const PART: usize = 8 << 20;

#[derive(Clone)]
pub struct Store {
    op: Operator,
    /// The URL without query parameters, for logs and reports.
    pub display: String,
}

impl std::fmt::Debug for Store {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.display)
    }
}

impl Store {
    pub fn open(target: &str) -> anyhow::Result<Store> {
        let (op, display) = match url::Url::parse(target) {
            Ok(u) if u.scheme() == "s3" => {
                let bucket = u.host_str().context("s3 URL without a bucket")?.to_string();
                let mut opts = vec![
                    ("bucket".to_string(), bucket.clone()),
                    ("root".to_string(), format!("/{}", u.path().trim_matches('/'))),
                ];
                for (k, v) in u.query_pairs() {
                    match k.as_ref() {
                        "region" | "endpoint" | "enable_virtual_host_style" => opts.push((k.into_owned(), v.into_owned())),
                        other => anyhow::bail!("unknown s3 option {other:?} (credentials come from AWS_* variables)"),
                    }
                }
                (Operator::via_iter("s3", opts)?, format!("s3://{bucket}{}", u.path()))
            }
            Ok(u) if u.scheme() == "file" => {
                let p = u.to_file_path().map_err(|_| anyhow::anyhow!("bad file URL {target}"))?;
                fs_op(&p)?
            }
            // A Windows drive letter parses as a one-letter scheme.
            Ok(u) if u.scheme().len() > 1 => anyhow::bail!("unsupported backup target scheme {:?}", u.scheme()),
            _ => fs_op(Path::new(target))?,
        };
        Ok(Store { op, display })
    }

    pub async fn exists(&self, path: &str) -> anyhow::Result<bool> {
        Ok(self.op.exists(path).await?)
    }

    pub async fn read(&self, path: &str) -> anyhow::Result<Option<Bytes>> {
        match self.op.read(path).await {
            Ok(b) => Ok(Some(b.to_bytes())),
            Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e).with_context(|| format!("reading {path}")),
        }
    }

    pub async fn write(&self, path: &str, data: Bytes) -> anyhow::Result<()> {
        self.op.write(path, data).await.with_context(|| format!("writing {path}"))?;
        Ok(())
    }

    /// Upload a local file in parts; returns (size, SHA-256 hex).
    pub async fn upload(&self, local: &Path, path: &str) -> anyhow::Result<(u64, String)> {
        let mut f = tokio::fs::File::open(local).await.with_context(|| format!("opening {}", local.display()))?;
        let mut w = self.op.writer_with(path).chunk(PART).await?;
        let (mut hash, mut size, mut buf) = (Sha256::new(), 0u64, vec![0u8; PART]);
        loop {
            let n = f.read(&mut buf).await?;
            if n == 0 {
                break;
            }
            hash.update(&buf[..n]);
            size += n as u64;
            w.write(Bytes::copy_from_slice(&buf[..n])).await?;
        }
        w.close().await.with_context(|| format!("writing {path}"))?;
        Ok((size, hex::encode(hash.finalize())))
    }

    /// Download to a local file; returns (size, SHA-256 hex). `None`: not there.
    pub async fn download(&self, path: &str, local: &Path) -> anyhow::Result<Option<(u64, String)>> {
        let r = match self.op.reader(path).await {
            Ok(r) => r,
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        let mut stream = match r.into_bytes_stream(..).await {
            Ok(s) => s,
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        let tmp = local.with_extension("partial");
        let mut f = tokio::fs::File::create(&tmp).await?;
        let (mut hash, mut size) = (Sha256::new(), 0u64);
        while let Some(chunk) = stream.next().await {
            let chunk = chunk?;
            hash.update(&chunk);
            size += chunk.len() as u64;
            f.write_all(&chunk).await?;
        }
        f.sync_all().await?;
        drop(f);
        tokio::fs::rename(&tmp, local).await?;
        Ok(Some((size, hex::encode(hash.finalize()))))
    }

    /// Names directly under `dir` (`dir/`), directories with a trailing `/`.
    pub async fn list(&self, dir: &str) -> anyhow::Result<Vec<String>> {
        let base = format!("{}/", dir.trim_end_matches('/'));
        let entries = match self.op.lister(&base).await {
            Ok(l) => l.try_collect::<Vec<_>>().await?,
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(vec![]),
            Err(e) => return Err(e.into()),
        };
        let mut out: Vec<String> = entries
            .into_iter()
            .filter_map(|e| e.path().strip_prefix(&base).map(str::to_string))
            .filter(|n| !n.is_empty())
            .collect();
        out.sort();
        Ok(out)
    }

    pub async fn delete(&self, path: &str) -> anyhow::Result<()> {
        Ok(self.op.delete(path).await?)
    }

    pub async fn delete_dir(&self, dir: &str) -> anyhow::Result<()> {
        Ok(self.op.delete_with(&format!("{}/", dir.trim_end_matches('/'))).recursive(true).await?)
    }
}

fn fs_op(p: &Path) -> anyhow::Result<(Operator, String)> {
    std::fs::create_dir_all(p).with_context(|| format!("creating {}", p.display()))?;
    let root = p.to_string_lossy().replace('\\', "/");
    // Writes land under a temporary name and are renamed into place: an archived WAL
    // segment or a backup file is either complete or absent.
    let tmp = format!("{root}/.tmp");
    let op = Operator::via_iter("fs", [("root".to_string(), root.clone()), ("atomic_write_dir".to_string(), tmp)])?;
    Ok((op, format!("file://{root}")))
}
