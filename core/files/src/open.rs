//! One consistent view of many files, and which of them a resumed read still has to load.

use crate::cursor::Filter;
use crate::handle::Handle;
use crate::list::{list, Entry, Stamp, Streams};
use crate::settings::{Find, Reading};
use crate::value::Reader;
use elver_cloud::parallel::{self, AT_ONCE};
use elver_sdk::arrow::datatypes::SchemaRef;
use elver_sdk::convert::to_arrow;
use elver_sdk::protocol::*;
use elver_sdk::{ByStream, Cancel};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::time::Duration;

/// Files kept open for a view. The rest are opened when their turn comes, and must not have
/// changed by then. Systems commonly allow 1024 open files.
pub const HELD: usize = 500;

/// Where a resumed read continues: the files that are done, and the columns they had.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct Done {
    columns: Vec<Field>,
    /// With their sizes.
    files: Vec<(String, u64, Stamp)>,
}
type Position = BTreeMap<String, Done>;

/// Calls `look` for every file, in order: one after the other on disk, but far away each takes a
/// while, so there many at a time.
pub fn each<T: Sync, R: Send>(
    find: &Find,
    files: &[T],
    look: impl Fn(&T) -> Result<R> + Sync,
) -> Result<Vec<R>> {
    let at_once = if find.address.is_some() { AT_ONCE } else { 1 };
    parallel::each(files, at_once, look)
}

/// A stream to look at.
pub struct Wanted<'a> {
    pub name: &'a str,
    pub entries: Vec<Entry>,
    /// Columns of earlier reads, which come first and keep their types.
    pub known: &'a [Field],
    /// Settings for all are for this one: no other is found, or it has its own.
    pub only: bool,
    /// Of this attempt. Nothing from the last one is still needed.
    pub first: bool,
}

pub fn id(name: &str) -> StreamId {
    StreamId { namespace: None, name: name.into() }
}

/// A file that was looked at and opened, and has columns.
pub trait Looked {
    fn entry(&self) -> &Entry;
    /// It may be an estimate.
    fn rows(&self) -> u64;
    /// If it is kept open.
    fn held(&self) -> Option<&Handle>;
    fn open(&self, cancel: &Cancel) -> Result<Handle> {
        match self.held() {
            Some(file) => Ok(file.clone()),
            None => self.entry().open(cancel),
        }
    }
}

/// A stream whose files were looked at and opened.
pub struct Stream<F> {
    pub id: StreamId,
    pub files: Vec<F>,
    pub schema: Schema,
    /// What the lanes carry of each column.
    pub lane: SchemaRef,
    pub readers: Vec<Reader>,
    pub key: Vec<String>,
    pub bounds: Option<CursorBounds>,
}

impl<F: Looked> Stream<F> {
    pub fn new(
        name: &str,
        files: Vec<F>,
        columns: Vec<(String, Reader)>,
        key: Vec<String>,
    ) -> Self {
        let field = |(n, r): &(String, Reader)| Field::new(n, r.ty.clone(), r.nullable);
        let schema = Schema { fields: columns.iter().map(field).collect() };
        Self {
            id: id(name),
            files,
            lane: to_arrow(&schema),
            schema,
            readers: columns.into_iter().map(|(_, reader)| reader).collect(),
            key,
            bounds: None,
        }
    }

    pub fn column(&self, name: &str) -> Result<usize> {
        let at = self.schema.fields.iter().position(|f| f.name == name);
        at.ok_or_else(|| Error::new(ErrorClass::Schema, format!("there is no column {name:?}")))
    }

    pub fn filter<'a>(&'a self, window: Option<&'a Window>) -> Result<Option<Filter<'a>>> {
        let Some(window) = window else { return Ok(None) };
        let column = self.column(&window.cursor)?;
        Filter::new(window, column, &self.readers[column]).map(Some)
    }

    /// The columns a read asks for.
    pub fn chosen(&self, spec: &ReadSpec) -> Result<Vec<usize>> {
        match &spec.columns {
            Some(names) => names.iter().map(|n| self.column(n)).collect(),
            None => Ok((0..self.schema.fields.len()).collect()),
        }
    }

    /// A plan with one partition for each of `descriptors`.
    pub fn plan(
        &self,
        columns: &[usize],
        descriptors: impl IntoIterator<Item = Value>,
    ) -> StreamPlan {
        let partitions = (0..).zip(descriptors);
        let partitions = partitions.map(|(index, descriptor)| Partition { index, descriptor });
        let fields: Vec<_> = columns.iter().map(|c| self.schema.fields[*c].clone()).collect();
        StreamPlan {
            partitions: partitions.collect(),
            key: self.key.clone(),
            schema: Schema { fields },
            changes: false,
        }
    }
}

/// The columns that the settings name for a stream: its key, and whether any other is missing.
/// `types` are those with a type set for this stream.
pub fn key<'a>(
    find: &'a Find,
    stream: &Wanted<'_>,
    types: impl Iterator<Item = &'a String>,
    columns: &[&str],
) -> Result<Vec<String>> {
    let name = stream.name;
    let own = find.key.one.get(name);
    let key: Vec<_> = own.unwrap_or(&find.key.all).iter().map(|(k, ())| k).collect();
    let missing = |c: &&String| !columns.contains(&c.as_str());
    // Settings for all streams may name columns that only some have.
    let must = key.iter().copied().filter(|_| stream.only || find.own_key || own.is_some());
    if let Some(c) = types.chain(must).find(missing) {
        let names = columns[..columns.len().min(20)].join(", ");
        return Err(Error::config(format!("stream {name:?} has no column {c:?}; it has {names}")));
    }
    let whole = !key.iter().any(missing);
    Ok(if whole { key.into_iter().cloned().collect() } else { vec![] })
}

/// Whether the files can be read. A program is only looked for, as running it may cost something.
pub fn check<R>(
    reads: &ByStream<Reading<R>>,
    format: &str,
    endings: &[&str],
    cancel: &Cancel,
) -> Result<()> {
    if let Some(run) = reads.iter().find_map(|(_, read)| read.find.run.as_ref()) {
        return run.check();
    }
    let streams = streams(reads, format, endings, cancel)?;
    streams.values().flatten().take(1).try_for_each(|f| f.check(cancel))
}

/// Looks at every stream. `view` also gets how it is read.
pub fn discover<F: Looked, R>(
    reads: &ByStream<Reading<R>>,
    format: &str,
    endings: &[&str],
    cancel: &Cancel,
    mut view: impl FnMut(Wanted<'_>, &Reading<R>) -> Result<Stream<F>>,
) -> Result<Vec<StreamInfo>> {
    let streams = streams(reads, format, endings, cancel)?;
    let only = streams.len() == 1;
    let mut out: Vec<StreamInfo> = vec![];
    // An empty folder has no columns, so there is nothing to say about it.
    for (name, entries) in streams.into_iter().filter(|(_, files)| !files.is_empty()) {
        let est_bytes = Some(entries.iter().map(|f| f.size).sum());
        let read = reads.of(&id(&name))?;
        // As if it was the first each time, since nothing is kept.
        let view = view(Wanted { name: &name, entries, known: &[], only, first: true }, read)?;
        let what = if read.find.run.is_some() { "a program" } else { "standard input" };
        let nowhere = format!(
            "{what} has no place to continue from, as whatever comes in is new; set `read: full`, \
             which with `write: append` adds all of it with every run"
        );
        let refused = read.find.stdin.is_some().then_some(nowhere);
        out.push(StreamInfo {
            id: view.id,
            schema: view.schema,
            primary_key: view.key,
            est_rows: Some(view.files.iter().map(Looked::rows).sum()),
            est_bytes,
            filter: None,
            resume: Resume { refused, note: None },
            loses: None,
        });
    }
    if out.is_empty() {
        return Err(nothing(reads, format));
    }
    let known: HashSet<_> =
        out.iter().flat_map(|s| &s.schema.fields).map(|f| f.name.as_str()).collect();
    for (_, Reading { find, .. }) in reads.iter() {
        let set = find.types.all.iter().map(|(c, _)| ("types", c));
        let mut set = set.chain(find.key.all.iter().map(|(c, ())| ("key", c)));
        if let Some((setting, c)) = set.find(|(_, c)| !known.contains(c.as_str())) {
            return Err(Error::config(format!("{setting} names {c:?}, which no stream has")));
        }
    }
    Ok(out)
}

fn nothing<R>(reads: &ByStream<Reading<R>>, format: &str) -> Error {
    let mut paths: Vec<_> = reads.iter().map(|(_, read)| read.find.shown()).collect();
    paths.dedup();
    Error::config(format!("no {format} files found at {}", paths.join(", ")))
}

/// The files of every stream, each found the way that stream is read.
/// Or only of those in `wanted`, which saves looking where none of them can be.
fn list_all<R>(
    reads: &ByStream<Reading<R>>,
    endings: &[&str],
    wanted: Option<&[StreamOpen]>,
    cancel: &Cancel,
) -> Result<Streams> {
    let mut out = Streams::new();
    // Many streams may differ in other settings only, and folders can be big.
    let mut listed: Vec<&Find> = vec![];
    let same = |a: &Find, b: &Find| {
        (&a.path, &a.run, &a.stream, a.partitions) == (&b.path, &b.run, &b.stream, b.partitions)
    };
    let finds: Vec<&Find> = match wanted {
        Some(streams) => {
            let reads = streams.iter().map(|s| Ok(&reads.of(&id(&s.stream.name))?.find));
            reads.collect::<Result<_>>()?
        }
        None => reads.iter().map(|(_, read)| &read.find).collect(),
    };
    for find in finds {
        if listed.iter().any(|other| same(other, find)) {
            continue;
        }
        listed.push(find);
        for (name, files) in list(find, endings, cancel)? {
            if reads.of(&id(&name)).is_ok_and(|read| same(&read.find, find)) {
                out.insert(name, files);
            }
        }
    }
    Ok(out)
}

/// All streams, of which there is at least one.
pub fn streams<R>(
    reads: &ByStream<Reading<R>>,
    format: &str,
    endings: &[&str],
    cancel: &Cancel,
) -> Result<Streams> {
    let streams = list_all(reads, endings, None, cancel)?;
    if streams.is_empty() {
        return Err(nothing(reads, format));
    }
    let finds = reads.iter().map(|(_, read)| &read.find);
    let mut named = finds.flat_map(|f| f.types.one.keys().chain(f.key.one.keys()));
    if let Some(name) = named.find(|n| !streams.contains_key(*n)) {
        let known: Vec<_> = streams.keys().take(10).map(String::as_str).collect();
        let known = known.join(", ");
        let why = format!("types or key is set for {name:?}, but the streams are {known}");
        return Err(Error::config(why));
    }
    Ok(streams)
}

/// Calls `view` for each stream asked for, with the files it has to read.
pub fn open<F: Looked, R>(
    reads: &ByStream<Reading<R>>,
    format: &str,
    endings: &[&str],
    spec: &OpenSpec,
    cancel: &Cancel,
    mut view: impl FnMut(Wanted<'_>, &Reading<R>) -> Result<Stream<F>>,
) -> Result<(Vec<Stream<F>>, ReadEnd)> {
    for _ in 0..10 {
        if let Some(found) = attempt(reads, format, endings, spec, cancel, &mut view)? {
            return Ok(found);
        }
        cancel.check()?;
        std::thread::sleep(Duration::from_millis(50));
    }
    let why = "the files keep changing; wait until whatever writes them is done";
    Err(Error::new(ErrorClass::Transient, why))
}

/// One attempt at a view. Listing twice, with everything opened in between, proves that all files
/// were in this state at one moment.
fn attempt<F: Looked, R>(
    reads: &ByStream<Reading<R>>,
    format: &str,
    endings: &[&str],
    spec: &OpenSpec,
    cancel: &Cancel,
    view: &mut impl FnMut(Wanted<'_>, &Reading<R>) -> Result<Stream<F>>,
) -> Result<Option<(Vec<Stream<F>>, ReadEnd)>> {
    let (position, max_rows) = match &spec.mode {
        ReadMode::Table => (None, None),
        ReadMode::Resume { position, max_rows } => {
            let position = match position {
                None => Position::new(),
                Some(p) => serde_json::from_value(p.clone()).map_err(|_| {
                    let why = "the saved position was not made by this connector";
                    Error::new(ErrorClass::PositionLost, why)
                })?,
            };
            (Some(position), *max_rows)
        }
    };
    // Files that were loaded may have been moved away since, even all of them.
    let resumed = position.as_ref().is_some_and(|p| !p.is_empty());
    let listing = || {
        let found = list_all(reads, endings, Some(&spec.streams), cancel)?;
        if found.is_empty() && !resumed {
            return Err(nothing(reads, format));
        }
        Ok(found)
    };
    let before = listing()?;
    let mut views = vec![];
    for (i, open) in spec.streams.iter().enumerate() {
        let name = &open.stream.name;
        let done = position.as_ref().and_then(|p| p.get(name));
        let mut entries = match (before.get(name), done) {
            (Some(entries), _) => entries.clone(),
            (None, Some(_)) => vec![],
            (None, None) => {
                let known: Vec<_> = before.keys().take(10).map(String::as_str).collect();
                let known = known.join(", ");
                let why = format!("there is no stream {name:?}; there are {known}");
                return Err(Error::config(why));
            }
        };
        if let Some(done) = done {
            entries = new_files(entries, done)?;
        }
        let known = done.map_or(&[][..], |d| &d.columns);
        let read = reads.of(&id(name))?;
        // The others may just not have been looked for.
        let only = before.len() == 1 && reads.iter().count() == 1;
        views.push(view(Wanted { name, entries, known, only, first: i == 0 }, read)?);
    }
    if listing()? != before {
        return Ok(None);
    }

    let mut end = ReadEnd::default();
    if let Some(mut position) = position {
        let mut left = max_rows.unwrap_or(u64::MAX);
        for (open, stream) in spec.streams.iter().zip(&mut views) {
            // Whole files only, and always at least one, or it would never get further.
            let (mut take, mut all) = (0, 0);
            for file in &stream.files {
                if left > 0 {
                    left = left.saturating_sub(file.rows().max(1));
                    take += 1;
                }
                all += 1;
            }
            end.more |= take < all;
            stream.files.truncate(take);
            let done = position.entry(open.stream.name.clone()).or_default();
            done.columns = stream.schema.fields.clone();
            let files = stream.files.iter().map(Looked::entry);
            done.files.extend(files.map(|e| (e.name.clone(), e.size, e.stamp())));
        }
        end.position = Some(json!(position));
    }
    Ok(Some((views, end)))
}

fn new_files(entries: Vec<Entry>, done: &Done) -> Result<Vec<Entry>> {
    let loaded: HashMap<&str, (u64, &Stamp)> =
        done.files.iter().map(|(n, size, stamp)| (n.as_str(), (*size, stamp))).collect();
    let mut new = vec![];
    for entry in entries {
        match loaded.get(entry.name.as_str()) {
            None => new.push(entry),
            Some((size, stamp)) if (*size, *stamp) == (entry.size, &entry.stamp()) => {}
            Some(_) => {
                let why = format!(
                    "{} changed after it was loaded, and which of its rows are new cannot be told; \
                     put new rows in new files, or load everything again",
                    entry.name
                );
                return Err(Error::new(ErrorClass::PositionLost, why));
            }
        }
    }
    Ok(new)
}

/// Divides pieces, each with its size, into at most `lanes` lists of similar size. There is always
/// one.
pub fn share<T: Clone>(mut pieces: Vec<(u64, T)>, lanes: usize) -> Vec<Vec<T>> {
    // The largest first, each to whoever has least so far.
    pieces.sort_by_key(|(size, _)| std::cmp::Reverse(*size));
    let count = pieces.len().clamp(1, lanes.max(1));
    let mut out = vec![(0u64, vec![]); count];
    for (size, piece) in pieces {
        if let Some(least) = out.iter_mut().min_by_key(|(sum, _)| *sum) {
            least.0 += size;
            least.1.push(piece);
        }
    }
    out.into_iter().map(|(_, pieces)| pieces).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::path::Path;

    impl Looked for Entry {
        fn entry(&self) -> &Entry {
            self
        }
        fn rows(&self) -> u64 {
            1
        }
        fn held(&self) -> Option<&Handle> {
            None
        }
    }

    /// Opens the stream `t` of a folder, and calls `meanwhile` while its files are looked at.
    fn look(
        folder: &Path,
        mode: ReadMode,
        mut meanwhile: impl FnMut(),
    ) -> Result<(Vec<String>, ReadEnd)> {
        let find = Find::new(&json!({ "path": folder }))?;
        let reads = Reading { find, format: () }.into();
        let stream = StreamId { namespace: None, name: "t".into() };
        let spec =
            OpenSpec { streams: vec![StreamOpen { stream, cursor: None, repeats: false }], mode };
        let (views, end) =
            open(&reads, "CSV", &[".csv"], &spec, &Cancel::default(), |wanted, _| {
                meanwhile();
                Ok(Stream::new("t", wanted.entries, vec![], vec![]))
            })?;
        let names = views[0].files.iter().map(|e| e.name.clone()).collect();
        Ok((names, end))
    }

    /// What is read was all there at one moment, or it is not read.
    #[test]
    fn files_that_change_while_they_are_opened() {
        let dir = tempfile::tempdir().unwrap();
        let add = |name: &str| {
            fs::create_dir_all(dir.path().join("t")).unwrap();
            fs::write(dir.path().join("t").join(name), "a\n1\n").unwrap();
        };
        add("0.csv");
        let mut attempts = 0;
        let once = || {
            attempts += 1;
            if attempts == 1 {
                add("1.csv");
            }
        };
        let (names, _) = look(dir.path(), ReadMode::Table, once).unwrap();
        assert_eq!(names, ["t/0.csv", "t/1.csv"]);
        assert_eq!(attempts, 2);

        let mut n = 1;
        let always = || {
            n += 1;
            add(&format!("{n}.csv"));
        };
        let e = look(dir.path(), ReadMode::Table, always).unwrap_err();
        assert_eq!(e.class, ErrorClass::Transient);
        assert!(e.message.contains("the files keep changing"), "{e}");
    }

    /// Files may be moved away once they are loaded.
    #[test]
    fn a_stream_without_files_is_only_fine_after_a_load() {
        let dir = tempfile::tempdir().unwrap();
        for name in ["t.csv", "u.csv"] {
            fs::write(dir.path().join(name), "a\n1\n").unwrap();
        }
        let resume = |position| ReadMode::Resume { position, max_rows: None };
        let (names, end) = look(dir.path(), resume(None), || ()).unwrap();
        assert_eq!(names, ["t.csv"]);
        fs::remove_file(dir.path().join("t.csv")).unwrap();
        let (names, end) = look(dir.path(), resume(end.position), || ()).unwrap();
        assert!(names.is_empty());
        fs::remove_file(dir.path().join("u.csv")).unwrap();
        assert!(look(dir.path(), resume(end.position), || ()).unwrap().0.is_empty());

        fs::write(dir.path().join("u.csv"), "a\n1\n").unwrap();
        for mode in [ReadMode::Table, resume(None)] {
            let e = look(dir.path(), mode, || ()).unwrap_err();
            assert_eq!(e.class, ErrorClass::Config);
            assert!(e.message.contains("there is no stream \"t\"; there are u"), "{e}");
        }
    }

    #[test]
    fn paths_that_cannot_work_are_explained() {
        let dir = tempfile::tempdir().unwrap();
        let refused = |path: &Path| look(path, ReadMode::Table, || ()).unwrap_err();
        let e = refused(&dir.path().join("[a-.csv"));
        assert_eq!(e.class, ErrorClass::Config);
        assert!(e.message.contains("path is not a valid pattern"), "{e}");

        use std::os::unix::ffi::OsStrExt;
        let name = std::ffi::OsStr::from_bytes(b"\xff.csv");
        // Some file systems have no such names.
        if fs::write(dir.path().join(name), "a\n1\n").is_ok() {
            let e = refused(dir.path());
            assert_eq!(e.class, ErrorClass::Config);
            assert!(e.message.contains("the file name is not valid UTF-8"), "{e}");
        }
    }
}
