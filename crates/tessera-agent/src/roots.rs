//! Exported roots and path confinement.
//!
//! The relay names files as `<root name>/<relative path>`. Every request is resolved
//! here before any file is opened:
//! - the relative path is split on `/` and each segment checked: no empty, `.` or
//!   `..` segments, no `\`, `:` (Windows drive letters and alternate data streams) or
//!   NUL, so the path cannot leave the root lexically;
//! - the joined path is then canonicalized (symlinks resolved) and must still lie
//!   inside the root's canonical directory, so a symlink cannot lead out of it.
//!
//! Nothing outside the exported roots is ever stat'ed, listed or read.

use std::collections::HashMap;
use std::io::{Read, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::UNIX_EPOCH;

use serde::Deserialize;

use crate::proto::{Entry, RootInfo, code};

/// One exported folder, as configured.
#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct RootConfig {
    pub name: String,
    pub path: PathBuf,
    /// Write-back (week 28) needs `read_only = false`; reads work either way.
    #[serde(default = "yes")]
    pub read_only: bool,
}

fn yes() -> bool {
    true
}

#[derive(Debug)]
struct Root {
    name: String,
    dir: PathBuf,
    read_only: bool,
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum PathError {
    #[error("invalid path: {0}")]
    Invalid(String),
    #[error("no exported root named {0:?}")]
    UnknownRoot(String),
    #[error("path leaves its root")]
    Escapes,
    #[error("not found")]
    NotFound,
    #[error("version changed (have {have}, asked {want})")]
    Changed { have: String, want: String },
    #[error("i/o error: {0}")]
    Io(String),
}

impl PathError {
    pub fn code(&self) -> &'static str {
        match self {
            PathError::Invalid(_) => code::PATH_INVALID,
            PathError::UnknownRoot(_) | PathError::NotFound => code::NOT_FOUND,
            PathError::Escapes => code::PATH_FORBIDDEN,
            PathError::Changed { .. } => code::CHANGED,
            PathError::Io(_) => code::IO,
        }
    }
}

fn io(e: std::io::Error) -> PathError {
    if e.kind() == std::io::ErrorKind::NotFound {
        PathError::NotFound
    } else {
        PathError::Io(e.to_string())
    }
}

fn valid_name(n: &str) -> bool {
    !n.is_empty() && n.len() <= 64 && n.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.')) && n != "." && n != ".."
}

/// The exported roots, canonicalized at start.
#[derive(Debug)]
pub struct Roots {
    roots: Vec<Root>,
    /// (canonical path, version) -> MD5, so repeated stats do not re-hash.
    md5_cache: Mutex<HashMap<(PathBuf, String), String>>,
}

impl Roots {
    pub fn new(cfg: &[RootConfig]) -> Result<Roots, String> {
        let mut roots = vec![];
        for r in cfg {
            if !valid_name(&r.name) {
                return Err(format!("root name {:?}: use letters, digits, '-', '_' and '.'", r.name));
            }
            if roots.iter().any(|x: &Root| x.name == r.name) {
                return Err(format!("root {:?} is listed twice", r.name));
            }
            let dir = std::fs::canonicalize(&r.path).map_err(|e| format!("root {:?} ({}): {e}", r.name, r.path.display()))?;
            if !dir.is_dir() {
                return Err(format!("root {:?}: {} is not a directory", r.name, dir.display()));
            }
            roots.push(Root { name: r.name.clone(), dir, read_only: r.read_only });
        }
        if roots.is_empty() {
            return Err("no roots exported: add at least one [[root]]".into());
        }
        Ok(Roots { roots, md5_cache: Mutex::default() })
    }

    pub fn info(&self) -> Vec<RootInfo> {
        self.roots.iter().map(|r| RootInfo { name: r.name.clone(), read_only: r.read_only }).collect()
    }

    /// The canonical file system path of `<root>/<relative>`, inside the root.
    pub fn resolve(&self, path: &str) -> Result<PathBuf, PathError> {
        let path = path.trim_start_matches('/');
        let (name, rel) = path.split_once('/').unwrap_or((path, ""));
        let root = self.roots.iter().find(|r| r.name == name).ok_or_else(|| PathError::UnknownRoot(name.into()))?;
        let rel = rel.strip_suffix('/').unwrap_or(rel);
        let mut joined = root.dir.clone();
        if !rel.is_empty() {
            for seg in rel.split('/') {
                if seg.is_empty() || seg == "." || seg == ".." || seg.contains(['\\', ':', '\0']) {
                    return Err(PathError::Invalid(format!("segment {seg:?}")));
                }
                joined.push(seg);
            }
        }
        let canonical = std::fs::canonicalize(&joined).map_err(io)?;
        if !canonical.starts_with(&root.dir) {
            return Err(PathError::Escapes);
        }
        Ok(canonical)
    }

    /// The entry as the relay sees it: the relative path only, never the host path.
    fn entry(rel: &str, md: &std::fs::Metadata) -> Entry {
        let modified = md.modified().ok().and_then(|t| t.duration_since(UNIX_EPOCH).ok());
        Entry {
            path: rel.to_string(),
            dir: md.is_dir(),
            size: if md.is_dir() { 0 } else { md.len() },
            modified_ms: modified.map(|d| d.as_millis() as i64),
            version: version_of(md),
            md5: None,
        }
    }

    pub fn stat(&self, path: &str, checksum: bool) -> Result<Entry, PathError> {
        let p = self.resolve(path)?;
        let md = std::fs::metadata(&p).map_err(io)?;
        let mut e = Self::entry(path, &md);
        if checksum && !e.dir {
            let key = (p.clone(), e.version.clone());
            let cached = self.md5_cache.lock().unwrap().get(&key).cloned();
            let md5 = match cached {
                Some(m) => m,
                None => {
                    let m = md5_file(&p).map_err(io)?;
                    let mut c = self.md5_cache.lock().unwrap();
                    if c.len() > 10_000 {
                        c.clear();
                    }
                    c.insert(key, m.clone());
                    m
                }
            };
            e.md5 = Some(md5);
        }
        Ok(e)
    }

    /// Entries of a folder that resolve inside the root (symlinks out are skipped).
    pub fn list(&self, path: &str) -> Result<Vec<Entry>, PathError> {
        let dir = self.resolve(path)?;
        let base = path.trim_matches('/');
        let mut out = vec![];
        for e in std::fs::read_dir(&dir).map_err(io)? {
            let e = e.map_err(io)?;
            let Some(name) = e.file_name().to_str().map(str::to_string) else { continue };
            let rel = format!("{base}/{name}");
            let Ok(p) = self.resolve(&rel) else { continue };
            let Ok(md) = std::fs::metadata(&p) else { continue };
            out.push(Self::entry(&rel, &md));
        }
        out.sort_by(|a, b| a.path.cmp(&b.path));
        Ok(out)
    }

    /// Open `path` for a read at `offset`, checking its version. Returns the file
    /// (positioned), the bytes available from `offset` (at most `len`) and the version.
    pub async fn open_read(
        &self,
        path: &str,
        offset: u64,
        len: u64,
        want_version: Option<&str>,
    ) -> Result<(tokio::fs::File, u64, String), PathError> {
        use tokio::io::AsyncSeekExt;
        let p = self.resolve(path)?;
        let mut f = tokio::fs::File::open(&p).await.map_err(io)?;
        let md = f.metadata().await.map_err(io)?;
        if md.is_dir() {
            return Err(PathError::Invalid("is a folder".into()));
        }
        let version = version_of(&md);
        if let Some(w) = want_version
            && w != version
        {
            return Err(PathError::Changed { have: version, want: w.into() });
        }
        let n = md.len().saturating_sub(offset).min(len);
        f.seek(SeekFrom::Start(offset.min(md.len()))).await.map_err(io)?;
        Ok((f, n, version))
    }
}

/// Size and modification time in nanoseconds: changes when the file is rewritten.
fn version_of(md: &std::fs::Metadata) -> String {
    let ns = md.modified().ok().and_then(|t| t.duration_since(UNIX_EPOCH).ok()).map(|d| d.as_nanos()).unwrap_or(0);
    format!("{}-{ns}", md.len())
}

fn md5_file(p: &Path) -> std::io::Result<String> {
    use md5::{Digest, Md5};
    let mut f = std::fs::File::open(p)?;
    let mut h = Md5::new();
    let mut buf = vec![0u8; 1 << 20];
    loop {
        let n = f.read(&mut buf)?;
        if n == 0 {
            return Ok(hex::encode(h.finalize()));
        }
        h.update(&buf[..n]);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn setup() -> (tempfile::TempDir, Roots) {
        let d = tempfile::tempdir().unwrap();
        let media = d.path().join("media");
        std::fs::create_dir_all(media.join("clips")).unwrap();
        std::fs::write(media.join("clips/a.mp4"), b"0123456789").unwrap();
        std::fs::write(d.path().join("secret.txt"), b"outside").unwrap();
        let roots = Roots::new(&[RootConfig { name: "media".into(), path: media, read_only: true }]).unwrap();
        (d, roots)
    }

    #[test]
    fn paths_stay_inside_their_root() {
        let (_d, r) = setup();
        assert!(r.resolve("media/clips/a.mp4").is_ok());
        assert!(r.resolve("media").is_ok());
        assert!(r.resolve("/media/clips/").is_ok());
        for bad in [
            "media/../secret.txt",
            "media/clips/../../secret.txt",
            "media/./clips/a.mp4",
            "media/clips\\..\\..\\secret.txt",
            "media/C:/Windows",
            "media/clips//a.mp4",
            "media/a\0b",
        ] {
            assert!(matches!(r.resolve(bad), Err(PathError::Invalid(_))), "{bad:?}: {:?}", r.resolve(bad));
        }
        assert_eq!(r.resolve("other/x"), Err(PathError::UnknownRoot("other".into())));
        assert_eq!(r.resolve("media/nope.mp4"), Err(PathError::NotFound));
        assert_eq!(PathError::Escapes.code(), code::PATH_FORBIDDEN);
    }

    #[test]
    fn symlinks_cannot_escape() {
        let (d, r) = setup();
        let media = d.path().join("media");
        #[cfg(unix)]
        let made = std::os::unix::fs::symlink(d.path().join("secret.txt"), media.join("link.txt")).is_ok()
            && std::os::unix::fs::symlink(d.path(), media.join("up")).is_ok();
        #[cfg(windows)]
        let made = std::os::windows::fs::symlink_file(d.path().join("secret.txt"), media.join("link.txt")).is_ok()
            && std::os::windows::fs::symlink_dir(d.path(), media.join("up")).is_ok();
        if !made {
            eprintln!("SKIPPED: this account cannot create symlinks");
            return;
        }
        assert_eq!(r.resolve("media/link.txt"), Err(PathError::Escapes));
        assert_eq!(r.resolve("media/up/secret.txt"), Err(PathError::Escapes));
        let listed: Vec<_> = r.list("media").unwrap().into_iter().map(|e| e.path).collect();
        assert_eq!(listed, ["media/clips"], "links out of the root are not listed");
    }

    #[tokio::test]
    async fn stat_list_and_versioned_reads() {
        use tokio::io::AsyncReadExt;
        let (d, r) = setup();
        let e = r.stat("media/clips/a.mp4", true).unwrap();
        assert_eq!((e.size, e.dir, e.md5.as_deref()), (10, false, Some("781e5e245d69b566979b86e28d23f2c7")));
        assert!(!serde_json::to_string(&e).unwrap().contains(&d.path().to_string_lossy().to_string()), "no host paths leak");
        assert_eq!(r.list("media/clips").unwrap().len(), 1);
        let (mut f, n, v) = r.open_read("media/clips/a.mp4", 7, 100, Some(&e.version)).await.unwrap();
        let mut s = String::new();
        f.read_to_string(&mut s).await.unwrap();
        assert_eq!((n, s.as_str(), v.as_str()), (3, "789", e.version.as_str()));
        assert!(matches!(r.open_read("media/clips/a.mp4", 0, 1, Some("1-1")).await, Err(PathError::Changed { .. })));
        assert!(r.open_read("media/clips", 0, 1, None).await.is_err());
    }

    #[test]
    fn root_names_are_checked() {
        let d = tempfile::tempdir().unwrap();
        for bad in ["", "..", "a/b", "c:"] {
            assert!(Roots::new(&[RootConfig { name: bad.into(), path: d.path().into(), read_only: true }]).is_err(), "{bad:?}");
        }
        assert!(Roots::new(&[]).is_err());
        assert!(Roots::new(&[RootConfig { name: "m".into(), path: d.path().join("missing"), read_only: true }]).is_err());
    }
}
