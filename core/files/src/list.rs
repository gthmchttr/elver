//! Which files make up which stream.

use crate::handle::Handle;
use crate::layout::unfold;
use crate::run::OUTPUT;
use crate::settings::{uncompressed, Find};
use crate::store::{Listing, Origin};
use crate::value::{date, integer};
use elver_sdk::protocol::ColumnType;
use elver_sdk::{Cancel, Error, ErrorClass, Result};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs::{File, Metadata};
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};

/// A file as it was when listed. If any of this changes, so did the file.
#[derive(Debug, Clone, PartialEq)]
pub struct Entry {
    /// In a store the name of the object.
    pub path: PathBuf,
    /// Relative to the fixed part of the configured path, so that it stays the same however the
    /// path is written.
    pub name: String,
    /// 0 if a web server does not say it.
    pub size: u64,
    pub(crate) origin: Origin,
    /// What the folders it is in say about its rows, like `country=IN`. Empty unless wanted.
    pub folders: Vec<(String, Option<String>)>,
}

/// Tells one content of a file from another, in the position of a resumed read.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum Stamp {
    /// When it was changed.
    Time(i64),
    /// The version a store or a web server has given it.
    Version(String),
}

impl Entry {
    /// What the folders say about a column. `None` if that is null, or nothing.
    pub fn given(&self, column: &str) -> Option<String> {
        self.folders.iter().find(|(name, _)| name == column)?.1.clone()
    }
}

/// The columns that folders give to these files, with the types that all their values fit.
pub fn given_columns(entries: &[Entry], infer: bool) -> Vec<(String, ColumnType)> {
    let mut out: Vec<(String, ColumnType)> = vec![];
    for (name, _) in entries.iter().flat_map(|e| &e.folders) {
        if out.iter().any(|(known, _)| known == name) {
            continue;
        }
        let values = || {
            let all = entries.iter().flat_map(|e| &e.folders).filter(|(n, _)| n == name);
            all.filter_map(|(_, value)| value.as_ref()).map(|v| v.as_bytes())
        };
        let ty = if !infer || values().next().is_none() {
            ColumnType::Text
        } else if values().all(|v| integer(v, true).is_ok()) {
            ColumnType::Int64
        } else if values().all(|v| date(v).is_ok()) {
            ColumnType::Date
        } else {
            ColumnType::Text
        };
        out.push((name.clone(), ty));
    }
    out
}

/// Those directly around `path`, without a gap. A folder further up has nothing to do with it.
fn folders(path: &Path) -> Vec<(String, Option<String>)> {
    let around = path.ancestors().skip(1).map_while(|f| unfold(f.file_name()?.to_str()?));
    let mut out: Vec<_> = around.collect();
    out.reverse();
    out
}

pub fn modified(m: &Metadata) -> i64 {
    m.mtime().saturating_mul(1_000_000_000).saturating_add(m.mtime_nsec())
}

impl Entry {
    fn new(path: PathBuf, root: &Path, m: Meta) -> Result<Self> {
        let name = path.strip_prefix(root).unwrap_or(&path);
        let name = match name.to_str() {
            // The root is the file itself.
            Some("") => path.file_name().and_then(|n| n.to_str()),
            other => other,
        };
        let name = name.map(String::from).ok_or_else(|| {
            Error::config(format!("{}: the file name is not valid UTF-8", path.display()))
        })?;
        let Meta::File(size, origin) = m else {
            return Err(Error::fatal(format!("{name} is a folder")));
        };
        Ok(Self { name, size, origin, path, folders: vec![] })
    }

    /// Opens it, if it is still the same file.
    pub fn open(&self, cancel: &Cancel) -> Result<Handle> {
        match &self.origin {
            Origin::Disk { open, .. } => {
                let file = match open {
                    Some(file) => Handle::Disk(file.clone()),
                    None => File::open(&self.path).map_err(|e| self.failed(e))?.into(),
                };
                self.verify(&file)?;
                Ok(file)
            }
            Origin::Object(object, bucket) => {
                let address = bucket.address.at(&object.key);
                Ok(Handle::object(bucket.store.clone(), object.clone(), address, cancel))
            }
            Origin::Web(page, web) => Handle::web(&web.0, page, &web.1, cancel),
        }
    }

    /// Whether it can be read at all.
    pub fn check(&self, cancel: &Cancel) -> Result<()> {
        if matches!(self.origin, Origin::Disk { open: Some(_), .. }) {
            return Ok(());
        }
        let file = self.open(cancel)?;
        if !matches!(file, Handle::Disk(_)) {
            file.read_at(&mut [0], 0)?;
        }
        Ok(())
    }

    pub(crate) fn stamp(&self) -> Stamp {
        match &self.origin {
            Origin::Disk { modified, .. } => Stamp::Time(*modified),
            Origin::Object(object, _) => Stamp::Version(object.version.tag.clone()),
            Origin::Web(page, _) => Stamp::Version(page.version.clone().unwrap_or_default()),
        }
    }

    /// Fails if the content may have changed since the file was listed. A store does not even
    /// answer then, so there is nothing to do for one.
    pub fn verify(&self, file: &Handle) -> Result<()> {
        let (Origin::Disk { modified: time, id, .. }, Handle::Disk(file)) = (&self.origin, file)
        else {
            return Ok(());
        };
        let m = file.metadata().map_err(|e| self.failed(e))?;
        if (m.len(), modified(&m), (m.dev(), m.ino())) == (self.size, *time, *id) {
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
pub(crate) fn stem<'a>(name: &'a str, endings: &[&str]) -> Option<&'a str> {
    let plain = uncompressed(name);
    endings.iter().find_map(|e| plain.strip_suffix(e))
}

/// Hidden files are never data: editors and programs, this one included, keep unfinished work there.
pub(crate) fn hidden(name: &str) -> bool {
    name.starts_with('.')
}

/// What is at a path.
#[derive(Clone)]
pub(crate) enum Meta {
    Folder,
    File(u64, Origin),
}

impl Meta {
    fn is_dir(&self) -> bool {
        matches!(self, Self::Folder)
    }
}

impl From<Metadata> for Meta {
    fn from(m: Metadata) -> Self {
        if m.is_dir() {
            return Self::Folder;
        }
        let (modified, id) = (modified(&m), (m.dev(), m.ino()));
        Self::File(m.len(), Origin::Disk { modified, id, open: None })
    }
}

/// Where to look for files.
enum Place {
    Disk,
    Store(Listing),
}

impl Place {
    fn meta(&self, path: &Path) -> Result<Meta> {
        match self {
            Self::Disk => std::fs::metadata(path).map(Meta::from),
            Self::Store(listing) => return Ok(listing.meta(path)),
        }
        .map_err(|e| Error::from(e).context(path.display()))
    }

    /// Everything directly in a folder, sorted, without hidden files.
    fn children(&self, folder: &Path) -> Result<Vec<(String, PathBuf, Meta)>> {
        let mut out = match self {
            Self::Disk => on_disk(folder)?,
            Self::Store(listing) => listing.children(folder),
        };
        out.retain(|(name, ..)| !hidden(name));
        out.sort_by(|a, b| a.0.cmp(&b.0));
        Ok(out)
    }

    /// All files with one of these endings in a folder, however deep.
    fn within(
        &self,
        folder: &Path,
        root: &Path,
        endings: &[&str],
        out: &mut Vec<Entry>,
    ) -> Result<()> {
        for (name, path, m) in self.children(folder)? {
            if m.is_dir() {
                self.within(&path, root, endings, out)?;
            } else if stem(&name, endings).is_some() {
                out.push(Entry::new(path, root, m)?);
            }
        }
        Ok(())
    }

    /// Everything that a pattern finds.
    fn matching(&self, pattern: &str) -> Result<Vec<(PathBuf, Meta)>> {
        let wrong = |e: glob::PatternError| {
            Error::config(format!("path is not a valid pattern: {}", e.msg))
        };
        let options = glob::MatchOptions {
            require_literal_leading_dot: true,
            // On disk each folder is looked into by itself, so this makes no difference.
            require_literal_separator: true,
            ..Default::default()
        };
        if let Self::Store(listing) = self {
            return listing.matching(pattern, options).map_err(wrong);
        }
        let paths = glob::glob_with(pattern, options).map_err(wrong)?;
        let mut out = vec![];
        for path in paths {
            let path = path.map_err(|e| {
                Error::fatal(format!("cannot look into {}: {}", e.path().display(), e.error()))
            })?;
            let m = self.meta(&path)?;
            out.push((path, m));
        }
        Ok(out)
    }
}

fn on_disk(folder: &Path) -> Result<Vec<(String, PathBuf, Meta)>> {
    let failed = |e| Error::from(e).context(folder.display());
    let mut out = vec![];
    for entry in std::fs::read_dir(folder).map_err(failed)? {
        let entry = entry.map_err(failed)?;
        let name = entry.file_name().to_string_lossy().into_owned();
        if hidden(&name) {
            continue;
        }
        match std::fs::metadata(entry.path()) {
            Ok(m) => out.push((name, entry.path(), m.into())),
            // Gone between the two calls, or a link to nothing.
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(Error::from(e).context(entry.path().display())),
        }
    }
    Ok(out)
}

pub(crate) fn is_pattern(path: &str) -> bool {
    path.contains(['*', '?', '['])
}

/// The part of a pattern before its first wildcard.
fn fixed(pattern: &str) -> PathBuf {
    let parts = Path::new(pattern).components();
    parts.take_while(|c| !is_pattern(&c.as_os_str().to_string_lossy())).collect()
}

/// Whether this is a folder like `country=IN`.
fn is_part(name: &str) -> bool {
    unfold(name).is_some()
}

/// The folder that `path` is a part of: `orders` for `orders/country=IN/year=2026`.
pub(crate) fn whole(path: &Path) -> &Path {
    let part = |p: &&Path| p.file_name().is_some_and(|n| is_part(&n.to_string_lossy()));
    path.ancestors().find(|p| !part(p)).unwrap_or(path)
}

/// A folder's own name, also if it is given as `.` or `..`.
fn own_name(folder: &Path) -> Result<String> {
    let name = |p: &Path| p.file_name().map(|n| n.to_string_lossy().into_owned());
    if let Some(name) = name(folder) {
        return Ok(name);
    }
    let folder = if folder.as_os_str().is_empty() { Path::new(".") } else { folder };
    let full = folder.canonicalize().map_err(|e| Error::from(e).context(folder.display()))?;
    name(&full).ok_or_else(|| Error::config("path has no name; set stream to give it one"))
}

/// What `path` finds: files, and folders to look into.
fn found(
    config: &Find,
    endings: &[&str],
    place: &Place,
) -> Result<(PathBuf, Vec<(PathBuf, Meta)>)> {
    let (path, exists) = match place {
        Place::Disk => {
            let path = match config.path.trim_start_matches("./") {
                "" => ".",
                rest => rest,
            };
            (path, Path::new(path).exists())
        }
        Place::Store(listing) => (listing.path(), listing.exact()),
    };
    let pattern = path;
    let path = Path::new(path);
    // A file may really be called `a[1].csv`.
    if !is_pattern(pattern) || exists {
        let m = place.meta(path)?;
        if !m.is_dir() {
            return Ok((path.parent().unwrap_or(path).into(), vec![(path.into(), m)]));
        }
        if config.stream.is_some() {
            return Ok((path.into(), vec![(path.into(), m)]));
        }
        let children = place.children(path)?;
        if config.partitions && children.iter().any(|(name, _, m)| m.is_dir() && is_part(name)) {
            // The folder itself is the stream, or it would be cut into one for each part.
            let other = |(name, _, m): &&(String, _, Meta)| m.is_dir() && !is_part(name);
            if let Some((other, ..)) = children.iter().find(other) {
                return Err(Error::config(format!(
                    "{} has folders like country=IN and also {other:?}, so what is one stream \
                     cannot be told; use a path that finds only one kind, or set stream",
                    path.display()
                )));
            }
            return Ok((path.into(), vec![(path.into(), m)]));
        }
        let mine = |(name, _, m): &(String, _, Meta)| m.is_dir() || stem(name, endings).is_some();
        let mine = children.into_iter().filter(mine).map(|(_, p, m)| (p, m)).collect();
        return Ok((path.into(), mine));
    }
    Ok((fixed(pattern), place.matching(pattern)?))
}

/// Finds all streams, looking in folders for files with one of `endings` such as `.csv`. There may be none, and a stream may be without files if its folder is empty.
pub fn list(config: &Find, endings: &[&str], cancel: &Cancel) -> Result<Streams> {
    if let Some(file) = &config.stdin {
        if let Some(run) = &config.run {
            run.output(file, cancel)?;
        }
        let m = file.metadata()?;
        let (name, stream) = match config.run {
            Some(_) => (OUTPUT, "output"),
            None => ("standard input", "stdin"),
        };
        let entry = Entry {
            path: name.into(),
            name: name.into(),
            size: m.len(),
            origin: Origin::Disk {
                modified: modified(&m),
                id: (m.dev(), m.ino()),
                open: Some(file.clone()),
            },
            folders: vec![],
        };
        let stream = config.stream.as_deref().unwrap_or(stream);
        return Ok([(stream.to_string(), vec![entry])].into());
    }
    let place = match &config.address {
        None => Place::Disk,
        Some(address) => {
            Place::Store(Listing::new(&config.stores, address, config, endings, cancel)?)
        }
    };
    let (root, found) = found(config, endings, &place)?;
    let mut out = Streams::new();
    // Streams that are made of parts, which a pattern may find one by one.
    let mut parted = BTreeMap::new();
    let single = found.len() == 1;
    for (path, m) in found {
        let name = path.file_name().unwrap_or_default().to_string_lossy().into_owned();
        let mut files = vec![];
        if m.is_dir() {
            place.within(&path, &root, endings, &mut files)?;
        } else {
            files.push(Entry::new(path.clone(), &root, m.clone())?);
        }
        if let Some(stream) = &config.stream {
            out.entry(stream.clone()).or_default().extend(files);
            continue;
        }
        let folder = if m.is_dir() { &path } else { path.parent().unwrap_or(&path) };
        let part = |f: &Path| f.file_name().is_some_and(|n| is_part(&n.to_string_lossy()));
        // One file that is asked for by its name keeps that.
        if config.partitions
            && (path == root && m.is_dir() || part(folder) && !(single && !m.is_dir()))
        {
            let whole = whole(folder);
            let name = match &config.address {
                // The whole bucket is one stream.
                Some(address) if whole.as_os_str().is_empty() => address.bucket.clone(),
                _ => own_name(whole)?,
            };
            let first = parted.entry(name.clone()).or_insert_with(|| whole.to_path_buf());
            if first == whole {
                out.entry(name).or_default().extend(files);
                continue;
            }
            return Err(Error::config(format!(
                "two streams would be called {name:?}: {} and {}; set stream to load them as one",
                first.display(),
                whole.display()
            )));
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
        if config.partitions {
            files.iter_mut().for_each(|f| f.folders = folders(&f.path));
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::fs;

    fn found(
        root: &Path,
        path: &str,
        more: serde_json::Value,
    ) -> Result<Vec<(String, Vec<String>)>> {
        let mut config = json!({ "path": root.join(path) });
        config.as_object_mut().unwrap().extend(more.as_object().unwrap().clone());
        let streams = list(&Find::new(&config)?, &[".csv"], &Cancel::default())?;
        let values = |f: &Entry| {
            let each =
                f.folders.iter().map(|(n, v)| format!("{n}={}", v.as_deref().unwrap_or("-")));
            each.collect::<Vec<_>>().join(",")
        };
        Ok(streams.into_iter().map(|(n, f)| (n, f.iter().map(values).collect())).collect())
    }

    #[test]
    fn folders_with_values_are_one_stream() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        for file in [
            "lake/orders/country=IN/y=1/a.csv",
            "lake/orders/country=US/y=1/a.csv",
            "lake/orders/country=__HIVE_DEFAULT_PARTITION__/y=2/a.csv",
            "lake/plain/a.csv",
        ] {
            let path = root.join(file);
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(path, "a\n1\n").unwrap();
        }
        let orders = ["country=IN,y=1", "country=US,y=1", "country=-,y=2"].map(String::from);
        let sorted = |mut v: Vec<String>| {
            v.sort();
            v
        };
        let orders = sorted(orders.to_vec());
        let none = json!({});
        for path in ["lake/orders", "lake/orders/", "lake/orders/*", "lake/orders/*/*/*.csv"] {
            let mut all = found(root, path, none.clone()).unwrap();
            assert_eq!(all.len(), 1, "{path}: {all:?}");
            let (name, files) = all.remove(0);
            assert_eq!((name.as_str(), sorted(files)), ("orders", orders.clone()), "{path}");
        }
        let all = found(root, "lake", none.clone()).unwrap();
        assert_eq!(all.iter().map(|(n, _)| n.as_str()).collect::<Vec<_>>(), ["orders", "plain"]);
        assert_eq!(all[1].1, [""]);
        let part = found(root, "lake/orders/country=IN", none.clone()).unwrap();
        assert_eq!(part, [("orders".to_string(), vec!["country=IN,y=1".to_string()])]);
        let one = found(root, "lake/orders/country=IN/y=1/a.csv", none).unwrap();
        assert_eq!(one, [("a".to_string(), vec!["country=IN,y=1".to_string()])]);

        let off = found(root, "lake/orders", json!({ "partitions": false })).unwrap();
        assert_eq!(off.len(), 3);
        assert!(off.iter().all(|(_, files)| files == &[""]));

        fs::create_dir(root.join("lake/orders/other")).unwrap();
        let e = found(root, "lake/orders", json!({})).unwrap_err();
        assert!(e.message.contains("what is one stream cannot be told"), "{e}");
        assert_eq!(found(root, "lake/orders", json!({ "stream": "s" })).unwrap()[0].1.len(), 3);
    }
}
