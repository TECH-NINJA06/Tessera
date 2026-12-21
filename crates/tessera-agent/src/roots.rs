//! Exported roots and path confinement.
//!
//! The relay names files as `<root name>/<relative path>`. Every request is resolved
//! here before any file is opened:
//! - the relative path is split on `/` and each segment checked: no empty, `.` or
//!   `..` segments, no `\`, `:` (Windows drive letters and alternate data streams) or
//!   NUL, so the path cannot leave the root lexically;
//! - the joined path is then canonicalized (symlinks resolved) and must still lie
//!   inside the root's canonical directory, so a symlink cannot lead out of it;
//! - a file is opened by that canonical path and the *opened handle's* own path is
//!   checked again ([`handle_path`]), which closes the race where a folder is swapped
//!   for a symlink between the check and the open.
//!
//! Writes (write-back, protocol 1.1) go only to roots exported with
//! `read_only = false`. Missing folders are created one at a time, refusing any
//! existing component that is a symlink; a file is assembled in a hidden part file
//! next to its target and renamed over it once complete and checksummed, so the
//! target is either the old file or the whole new one.
//!
//! Nothing outside the exported roots is ever stat'ed, listed, read or written.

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
    #[error("root {0:?} is exported read-only")]
    ReadOnly(String),
    #[error("checksum mismatch: wrote {got}, expected {want}")]
    Checksum { got: String, want: String },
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
            PathError::ReadOnly(_) => code::READ_ONLY,
            PathError::Checksum { .. } => code::CHECKSUM,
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

    /// The root and the lexically checked relative segments of `<root>/<relative>`.
    fn split<'a>(&self, path: &'a str) -> Result<(&Root, Vec<&'a str>), PathError> {
        let path = path.trim_start_matches('/');
        let (name, rel) = path.split_once('/').unwrap_or((path, ""));
        let root = self.roots.iter().find(|r| r.name == name).ok_or_else(|| PathError::UnknownRoot(name.into()))?;
        let rel = rel.strip_suffix('/').unwrap_or(rel);
        let mut segs = vec![];
        if !rel.is_empty() {
            for seg in rel.split('/') {
                if seg.is_empty() || seg == "." || seg == ".." || seg.contains(['\\', ':', '\0']) {
                    return Err(PathError::Invalid(format!("segment {seg:?}")));
                }
                segs.push(seg);
            }
        }
        Ok((root, segs))
    }

    /// The canonical file system path of `<root>/<relative>`, inside the root.
    pub fn resolve(&self, path: &str) -> Result<PathBuf, PathError> {
        let (root, segs) = self.split(path)?;
        let joined = segs.iter().fold(root.dir.clone(), |p, s| p.join(s));
        let canonical = std::fs::canonicalize(&joined).map_err(io)?;
        if !canonical.starts_with(&root.dir) {
            return Err(PathError::Escapes);
        }
        Ok(canonical)
    }

    /// The root `path` names, if it is one.
    fn root_of(&self, path: &str) -> Option<&Root> {
        self.split(path).ok().map(|(r, _)| r)
    }

    /// After an open: the file the handle refers to must still be inside the root.
    fn check_opened(&self, path: &str, f: &std::fs::File) -> Result<(), PathError> {
        let root = self.root_of(path).ok_or_else(|| PathError::UnknownRoot(path.into()))?;
        match handle_path(f) {
            Some(real) if real.starts_with(&root.dir) => Ok(()),
            Some(_) => Err(PathError::Escapes),
            // No handle path on this platform: the file at the (re-checked) path
            // must be the very file that was opened.
            None => {
                let again = self.resolve(path)?;
                let (a, b) = (f.metadata().map_err(io)?, std::fs::metadata(&again).map_err(io)?);
                if same_file(&a, &b) { Ok(()) } else { Err(PathError::Escapes) }
            }
        }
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
            if name.starts_with(PART_PREFIX) {
                continue;
            }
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
        let std_file = std::fs::File::open(&p).map_err(io)?;
        self.check_opened(path, &std_file)?;
        let mut f = tokio::fs::File::from_std(std_file);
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

    /// Folder and file name of a write target under a writable root. Missing folders
    /// are created; an existing component that is a symlink (or junction) is refused.
    fn resolve_write(&self, path: &str) -> Result<(PathBuf, String), PathError> {
        let (root, segs) = self.split(path)?;
        if root.read_only {
            return Err(PathError::ReadOnly(root.name.clone()));
        }
        let Some((name, parents)) = segs.split_last() else {
            return Err(PathError::Invalid("a write needs a file name under the root".into()));
        };
        if name.starts_with(PART_PREFIX) {
            return Err(PathError::Invalid("reserved file name".into()));
        }
        let mut dir = root.dir.clone();
        for seg in parents {
            dir.push(seg);
            match std::fs::symlink_metadata(&dir) {
                Ok(md) if md.file_type().is_symlink() => return Err(PathError::Escapes),
                Ok(md) if md.is_dir() => {}
                Ok(_) => return Err(PathError::Invalid(format!("{seg:?} is a file"))),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => match std::fs::create_dir(&dir) {
                    Ok(()) => {}
                    Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
                    Err(e) => return Err(io(e)),
                },
                Err(e) => return Err(io(e)),
            }
        }
        let canonical = std::fs::canonicalize(&dir).map_err(io)?;
        if !canonical.starts_with(&root.dir) {
            return Err(PathError::Escapes);
        }
        match std::fs::symlink_metadata(canonical.join(name)) {
            Ok(md) if md.file_type().is_symlink() => return Err(PathError::Escapes),
            Ok(md) if md.is_dir() => return Err(PathError::Invalid("the target is a folder".into())),
            _ => {}
        }
        Ok((canonical, name.to_string()))
    }

    /// Open the part file of a write at `offset`. A part shorter than `offset` is
    /// left alone and its size returned ([`PartOpen::Behind`]): the writer resumes
    /// from there. Otherwise the part is cut at `offset` and positioned there.
    pub fn open_write(&self, path: &str, offset: u64, md5: Option<&str>) -> Result<PartOpen, PathError> {
        use std::io::Seek;
        if md5.is_some_and(|m| m.len() != 32 || !m.bytes().all(|b| b.is_ascii_hexdigit())) {
            return Err(PathError::Invalid("md5 must be 32 hex digits".into()));
        }
        let (dir, name) = self.resolve_write(path)?;
        let tag = md5.map_or("x".to_string(), |m| m[..16].to_ascii_lowercase());
        let part = dir.join(format!("{PART_PREFIX}{tag}.{name}"));
        let mut f = std::fs::OpenOptions::new().read(true).write(true).create(true).truncate(false).open(&part).map_err(io)?;
        self.check_opened(path, &f)?;
        let size = f.metadata().map_err(io)?.len();
        if offset > size {
            return Ok(PartOpen::Behind(size));
        }
        f.set_len(offset).map_err(io)?;
        f.seek(SeekFrom::Start(offset)).map_err(io)?;
        Ok(PartOpen::Ready(Part { file: f, part, target: dir.join(name), md5: md5.map(str::to_ascii_lowercase), path: path.to_string() }))
    }

    /// Finish a write: flush the part; with `last`, verify, sync and rename it over
    /// the target. Returns the size and (when done) the MD5.
    pub fn finish_write(&self, mut p: Part, last: bool) -> Result<(u64, Option<String>), PathError> {
        use std::io::Write;
        p.file.flush().map_err(io)?;
        let size = p.file.metadata().map_err(io)?.len();
        if !last {
            return Ok((size, None));
        }
        let got = md5_file(&p.part).map_err(io)?;
        if let Some(want) = &p.md5
            && *want != got
        {
            drop(p.file);
            let _ = std::fs::remove_file(&p.part);
            return Err(PathError::Checksum { got, want: want.clone() });
        }
        p.file.sync_all().map_err(io)?;
        // The folder may have been swapped since the part was opened: check again.
        let (dir, _) = self.resolve_write(&p.path)?;
        if Some(dir.as_path()) != p.target.parent() {
            return Err(PathError::Escapes);
        }
        std::fs::rename(&p.part, &p.target).map_err(io)?;
        self.check_opened(&p.path, &p.file)?;
        // Parts of other contents of this file (an older generation) are obsolete.
        let suffix = format!(".{}", p.target.file_name().and_then(|n| n.to_str()).unwrap_or_default());
        for e in std::fs::read_dir(&dir).map_err(io)?.flatten() {
            let name = e.file_name();
            let tag = name.to_str().and_then(|n| n.strip_prefix(PART_PREFIX)).and_then(|n| n.strip_suffix(&suffix));
            if tag.is_some_and(|t| t == "x" || (t.len() == 16 && t.bytes().all(|b| b.is_ascii_hexdigit()))) {
                let _ = std::fs::remove_file(e.path());
            }
        }
        Ok((size, Some(got)))
    }

    /// Delete a file or folder under a writable root (never the root itself).
    /// Returns whether it existed. A symlink is removed, never followed.
    pub fn delete(&self, path: &str) -> Result<bool, PathError> {
        let (root, segs) = self.split(path)?;
        if root.read_only {
            return Err(PathError::ReadOnly(root.name.clone()));
        }
        if segs.is_empty() {
            return Err(PathError::Invalid("cannot delete a root".into()));
        }
        let (name, parents) = segs.split_last().expect("not empty");
        let parent = match self.resolve(format!("{}/{}", root.name, parents.join("/")).trim_end_matches('/')) {
            Ok(p) => p,
            Err(PathError::NotFound) => return Ok(false),
            Err(e) => return Err(e),
        };
        let target = parent.join(name);
        let md = match std::fs::symlink_metadata(&target) {
            Ok(md) => md,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(false),
            Err(e) => return Err(io(e)),
        };
        // remove_dir_all does not follow symlinks inside the folder.
        if md.is_dir() && !md.file_type().is_symlink() {
            std::fs::remove_dir_all(&target).map_err(io)?;
        } else {
            std::fs::remove_file(&target).or_else(|e| if md.file_type().is_symlink() { std::fs::remove_dir(&target) } else { Err(e) }).map_err(io)?;
        }
        Ok(true)
    }
}

/// Prefix of hidden part files (never listed, never a write target).
pub const PART_PREFIX: &str = ".tessera-part.";

/// A write in progress (see [`Roots::open_write`]).
#[derive(Debug)]
pub struct Part {
    pub file: std::fs::File,
    part: PathBuf,
    target: PathBuf,
    md5: Option<String>,
    path: String,
}

#[derive(Debug)]
pub enum PartOpen {
    /// The part holds fewer bytes than the write's offset: resume from this size.
    Behind(u64),
    Ready(Part),
}

/// The path an open handle refers to (Windows: `GetFinalPathNameByHandleW`; Linux:
/// `/proc/self/fd`), with symlinks resolved; `None` elsewhere.
#[cfg(windows)]
fn handle_path(f: &std::fs::File) -> Option<PathBuf> {
    use std::os::windows::ffi::OsStringExt;
    use std::os::windows::io::AsRawHandle;
    use windows_sys::Win32::Storage::FileSystem::GetFinalPathNameByHandleW;
    let mut buf = vec![0u16; 1024];
    loop {
        // SAFETY: the handle is open for the call; the buffer holds `len` u16s.
        let n = unsafe { GetFinalPathNameByHandleW(f.as_raw_handle() as _, buf.as_mut_ptr(), buf.len() as u32, 0) } as usize;
        if n == 0 {
            return None;
        }
        if n < buf.len() {
            return Some(PathBuf::from(std::ffi::OsString::from_wide(&buf[..n])));
        }
        buf.resize(n + 1, 0);
    }
}

#[cfg(target_os = "linux")]
fn handle_path(f: &std::fs::File) -> Option<PathBuf> {
    use std::os::fd::AsRawFd;
    std::fs::read_link(format!("/proc/self/fd/{}", f.as_raw_fd())).ok()
}

#[cfg(not(any(windows, target_os = "linux")))]
fn handle_path(_: &std::fs::File) -> Option<PathBuf> {
    None
}

#[cfg(unix)]
fn same_file(a: &std::fs::Metadata, b: &std::fs::Metadata) -> bool {
    use std::os::unix::fs::MetadataExt;
    (a.dev(), a.ino()) == (b.dev(), b.ino())
}

#[cfg(not(unix))]
fn same_file(a: &std::fs::Metadata, b: &std::fs::Metadata) -> bool {
    a.len() == b.len() && a.modified().ok() == b.modified().ok()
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

    fn writable() -> (tempfile::TempDir, Roots) {
        let d = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(d.path().join("media")).unwrap();
        std::fs::create_dir_all(d.path().join("out")).unwrap();
        let roots = Roots::new(&[
            RootConfig { name: "media".into(), path: d.path().join("media"), read_only: true },
            RootConfig { name: "out".into(), path: d.path().join("out"), read_only: false },
        ])
        .unwrap();
        (d, roots)
    }

    fn md5_hex(b: &[u8]) -> String {
        use md5::{Digest, Md5};
        hex::encode(Md5::digest(b))
    }

    fn put(r: &Roots, path: &str, offset: u64, data: &[u8], last: bool, md5: &str) -> Result<(u64, Option<String>), PathError> {
        use std::io::Write;
        match r.open_write(path, offset, Some(md5))? {
            PartOpen::Behind(n) => Ok((n, None)),
            PartOpen::Ready(mut p) => {
                p.file.write_all(data).unwrap();
                r.finish_write(p, last)
            }
        }
    }

    /// Write-back is atomic (the target appears only whole), resumable from the
    /// part's size (also across an agent restart: the part is on disk), checksummed,
    /// and confined to writable roots.
    #[test]
    fn writes_are_atomic_resumable_and_checksummed() {
        let (d, r) = writable();
        let data: Vec<u8> = (0..300_000u32).map(|i| (i * 7 % 251) as u8).collect();
        let md5 = md5_hex(&data);
        let target = d.path().join("out/a/r1/cmaf/720p/chunk_00001.mp4");

        // 100 kB, then the "tunnel drops": the target does not exist, the part does,
        // and it is not listed.
        assert_eq!(put(&r, "out/a/r1/cmaf/720p/chunk_00001.mp4", 0, &data[..100_000], false, &md5).unwrap(), (100_000, None));
        assert!(!target.exists());
        assert!(r.list("out/a/r1/cmaf/720p").unwrap().is_empty(), "part files are hidden");

        // A new process (the agent restarted) probes with an offset past the end:
        // nothing is written, the part's size comes back.
        let r = Roots::new(&[RootConfig { name: "out".into(), path: d.path().join("out"), read_only: false }]).unwrap();
        assert_eq!(put(&r, "out/a/r1/cmaf/720p/chunk_00001.mp4", u64::MAX, b"", false, &md5).unwrap(), (100_000, None));
        // Resume from there; the last write verifies and renames.
        let (n, got) = put(&r, "out/a/r1/cmaf/720p/chunk_00001.mp4", 100_000, &data[100_000..], true, &md5).unwrap();
        assert_eq!((n, got.as_deref()), (data.len() as u64, Some(md5.as_str())));
        assert_eq!(std::fs::read(&target).unwrap(), data);
        assert_eq!(walk_names(&d.path().join("out/a/r1/cmaf/720p")), ["chunk_00001.mp4"], "no part left behind");

        // A rewrite replaces the file atomically (an abandoned part of another version
        // goes too); a wrong checksum leaves the old one.
        let bad = put(&r, "out/a/r1/cmaf/720p/chunk_00001.mp4", 0, b"garbage", true, &md5_hex(b"other"));
        assert!(matches!(bad, Err(PathError::Checksum { .. })), "{bad:?}");
        assert_eq!(bad.unwrap_err().code(), code::CHECKSUM);
        assert_eq!(std::fs::read(&target).unwrap(), data, "the old file survives a failed write");
        assert_eq!(walk_names(&d.path().join("out/a/r1/cmaf/720p")), ["chunk_00001.mp4"]);
        put(&r, "out/a/r1/cmaf/720p/chunk_00001.mp4", 0, b"half", false, &md5_hex(b"never finished")).unwrap();
        put(&r, "out/a/r1/cmaf/720p/chunk_00001.mp4", 0, b"v2", true, &md5_hex(b"v2")).unwrap();
        assert_eq!(std::fs::read(&target).unwrap(), b"v2");
        assert_eq!(walk_names(&d.path().join("out/a/r1/cmaf/720p")), ["chunk_00001.mp4"]);

        // Confinement: read-only roots, reserved names, escapes.
        let (_d2, ro) = writable();
        assert_eq!(put(&ro, "media/x.bin", 0, b"x", true, &md5_hex(b"x")).unwrap_err(), PathError::ReadOnly("media".into()));
        assert_eq!(PathError::ReadOnly("m".into()).code(), code::READ_ONLY);
        for bad in ["out", "out/../x", "out/a/.tessera-part.x.y", "out/a//b"] {
            assert!(matches!(put(&ro, bad, 0, b"x", true, &md5_hex(b"x")), Err(PathError::Invalid(_))), "{bad}");
        }
        assert!(matches!(ro.open_write("out/a", 0, Some("nothex")), Err(PathError::Invalid(_))));

        // Delete: files and folders under writable roots only, never a root.
        assert!(r.delete("out/a/r1").unwrap());
        assert!(!d.path().join("out/a/r1").exists());
        assert!(!r.delete("out/a/r1").unwrap());
        assert!(matches!(r.delete("out"), Err(PathError::Invalid(_))));
        assert!(matches!(ro.delete("media/x"), Err(PathError::ReadOnly(_))));
    }

    fn walk_names(dir: &Path) -> Vec<String> {
        let mut v: Vec<String> = std::fs::read_dir(dir).unwrap().map(|e| e.unwrap().file_name().to_string_lossy().into_owned()).collect();
        v.sort();
        v
    }

    /// A folder swapped for a symlink to outside the root is refused for writes, and
    /// an opened handle that ended up outside the root is caught.
    #[test]
    fn writes_and_opened_handles_cannot_escape() {
        let (d, r) = writable();
        let outside = d.path().join("elsewhere");
        std::fs::create_dir_all(&outside).unwrap();
        std::fs::write(outside.join("secret.txt"), b"outside").unwrap();
        #[cfg(unix)]
        let made = std::os::unix::fs::symlink(&outside, d.path().join("out/link")).is_ok();
        #[cfg(windows)]
        let made = std::os::windows::fs::symlink_dir(&outside, d.path().join("out/link")).is_ok();
        if !made {
            eprintln!("SKIPPED: this account cannot create symlinks");
            return;
        }
        let md5 = md5_hex(b"x");
        assert_eq!(put(&r, "out/link/new.bin", 0, b"x", true, &md5).unwrap_err(), PathError::Escapes);
        assert!(!outside.join("new.bin").exists());
        assert!(r.delete("out/link").unwrap(), "the link itself is removed");
        assert!(outside.join("secret.txt").exists(), "never what it points to");
        // The race the handle check closes: a handle to a file outside the root
        // fails the check whatever path it was opened by.
        let f = std::fs::File::open(outside.join("secret.txt")).unwrap();
        assert_eq!(r.check_opened("out/x", &f), Err(PathError::Escapes));
        let inside = d.path().join("out/in.txt");
        std::fs::write(&inside, b"in").unwrap();
        assert_eq!(r.check_opened("out/in.txt", &std::fs::File::open(&inside).unwrap()), Ok(()));
    }
}
