//! Which files make up which stream.

use crate::settings::{uncompressed, Find};
use elver_sdk::{Error, ErrorClass, Result};
use std::collections::BTreeMap;
use std::fs::{File, Metadata};
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};

/// A file as it was when listed. If any of this changes, so did the file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entry {
    pub path: PathBuf,
    /// Relative to the fixed part of the configured path, so that it stays the same however the
    /// path is written.
    pub name: String,
    pub size: u64,
    pub modified: i64,
    /// Device and number. Replacing a file by renaming changes only this and maybe the time.
    pub id: (u64, u64),
}

pub fn modified(m: &Metadata) -> i64 {
    m.mtime().saturating_mul(1_000_000_000).saturating_add(m.mtime_nsec())
}

impl Entry {
    fn new(path: PathBuf, root: &Path, m: &Metadata) -> Result<Self> {
        let name = path.strip_prefix(root).unwrap_or(&path);
        let name = match name.to_str() {
            // The root is the file itself.
            Some("") => path.file_name().and_then(|n| n.to_str()),
            other => other,
        };
        let name = name.map(String::from).ok_or_else(|| {
            Error::config(format!("{}: the file name is not valid UTF-8", path.display()))
        })?;
        Ok(Self { name, size: m.len(), modified: modified(m), id: (m.dev(), m.ino()), path })
    }

    /// Opens it, if it is still the same file.
    pub fn open(&self) -> Result<File> {
        let file = File::open(&self.path).map_err(|e| self.failed(e))?;
        self.verify(&file)?;
        Ok(file)
    }

    /// Fails if the content may have changed since the file was listed.
    pub fn verify(&self, file: &File) -> Result<()> {
        let m = file.metadata().map_err(|e| self.failed(e))?;
        if (m.len(), modified(&m), (m.dev(), m.ino())) == (self.size, self.modified, self.id) {
            return Ok(());
        }
        let why = format!("{} changed while it was read; nothing from it is loaded", self.name);
        Err(Error::new(ErrorClass::Transient, why))
    }

    fn failed(&self, e: std::io::Error) -> Error {
        Error::from(e).context(self.path.display())
    }
}

/// By name. Files are in the order of their names too.
pub type Streams = BTreeMap<String, Vec<Entry>>;

/// The name without its ending, if that is one of `endings`.
fn stem<'a>(name: &'a str, endings: &[&str]) -> Option<&'a str> {
    let plain = uncompressed(name);
    endings.iter().find_map(|e| plain.strip_suffix(e))
}

/// Hidden files are never data: editors and programs, this one included, keep unfinished work there.
fn hidden(name: &str) -> bool {
    name.starts_with('.')
}

fn metadata(path: &Path) -> Result<Metadata> {
    std::fs::metadata(path).map_err(|e| Error::from(e).context(path.display()))
}

/// Everything directly in a folder, sorted, without hidden files.
fn children(folder: &Path) -> Result<Vec<(String, PathBuf, Metadata)>> {
    let failed = |e| Error::from(e).context(folder.display());
    let mut out = vec![];
    for entry in std::fs::read_dir(folder).map_err(failed)? {
        let entry = entry.map_err(failed)?;
        let name = entry.file_name().to_string_lossy().into_owned();
        if hidden(&name) {
            continue;
        }
        match std::fs::metadata(entry.path()) {
            Ok(m) => out.push((name, entry.path(), m)),
            // Gone between the two calls, or a link to nothing.
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(Error::from(e).context(entry.path().display())),
        }
    }
    out.sort_by(|a, b| a.0.cmp(&b.0));
    Ok(out)
}

/// All files with one of these endings in a folder, however deep.
fn within(folder: &Path, root: &Path, endings: &[&str], out: &mut Vec<Entry>) -> Result<()> {
    for (name, path, m) in children(folder)? {
        if m.is_dir() {
            within(&path, root, endings, out)?;
        } else if stem(&name, endings).is_some() {
            out.push(Entry::new(path, root, &m)?);
        }
    }
    Ok(())
}

fn is_pattern(path: &str) -> bool {
    path.contains(['*', '?', '['])
}

/// The part of a pattern before its first wildcard.
fn fixed(pattern: &str) -> PathBuf {
    let parts = Path::new(pattern).components();
    parts.take_while(|c| !is_pattern(&c.as_os_str().to_string_lossy())).collect()
}

/// What `path` finds: files, and folders to look into.
fn found(config: &Find, endings: &[&str]) -> Result<(PathBuf, Vec<(PathBuf, Metadata)>)> {
    let path = match config.path.trim_start_matches("./") {
        "" => ".",
        rest => rest,
    };
    let pattern = path;
    let path = Path::new(path);
    // A file may really be called `a[1].csv`.
    if !is_pattern(pattern) || path.exists() {
        let m = metadata(path)?;
        if !m.is_dir() {
            return Ok((path.parent().unwrap_or(path).into(), vec![(path.into(), m)]));
        }
        if config.stream.is_some() {
            return Ok((path.into(), vec![(path.into(), m)]));
        }
        let mine =
            |(name, _, m): &(String, _, Metadata)| m.is_dir() || stem(name, endings).is_some();
        let mine = children(path)?.into_iter().filter(mine).map(|(_, p, m)| (p, m)).collect();
        return Ok((path.into(), mine));
    }
    let options = glob::MatchOptions { require_literal_leading_dot: true, ..Default::default() };
    let paths = glob::glob_with(pattern, options)
        .map_err(|e| Error::config(format!("path is not a valid pattern: {}", e.msg)))?;
    let mut out = vec![];
    for path in paths {
        let path = path.map_err(|e| {
            Error::fatal(format!("cannot look into {}: {}", e.path().display(), e.error()))
        })?;
        let m = metadata(&path)?;
        out.push((path, m));
    }
    Ok((fixed(pattern), out))
}

/// Finds all streams, looking in folders for files with one of `endings` such as `.csv`. There may be none, and a stream may be without files if its folder is empty.
pub fn list(config: &Find, endings: &[&str]) -> Result<Streams> {
    let (root, found) = found(config, endings)?;
    let mut out = Streams::new();
    for (path, m) in found {
        let name = path.file_name().unwrap_or_default().to_string_lossy().into_owned();
        let mut files = vec![];
        if m.is_dir() {
            within(&path, &root, endings, &mut files)?;
        } else {
            files.push(Entry::new(path.clone(), &root, &m)?);
        }
        if let Some(stream) = &config.stream {
            out.entry(stream.clone()).or_default().extend(files);
            continue;
        }
        let name = if m.is_dir() { &name } else { stem(&name, endings).unwrap_or(&name) };
        if let Some(other) = out.insert(name.into(), files) {
            let other = other.first().map_or(String::new(), |f| format!(" and {}", f.name));
            return Err(Error::config(format!(
                "two streams would be called {name:?}: {}{other}; set stream to load them as one, \
                 or use a path that finds only one of them",
                path.display()
            )));
        }
    }
    for files in out.values_mut() {
        // A pattern like `data/**` finds both a folder and what is in it.
        files.sort_by(|a, b| a.name.cmp(&b.name));
        files.dedup_by(|a, b| a.path == b.path);
    }
    Ok(out)
}
