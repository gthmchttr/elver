//! One consistent view of many files, and which of them a resumed read still has to load.

use crate::list::{list, Entry, Streams};
use crate::settings::Find;
use elver_sdk::protocol::*;
use elver_sdk::Cancel;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::{BTreeMap, HashMap};
use std::time::Duration;

/// Files kept open for a view. The rest are opened when their turn comes, and must not have
/// changed by then. Systems commonly allow 1024 open files.
pub const HELD: usize = 500;

/// Where a resumed read continues: the files that are done, and the columns they had.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct Done {
    columns: Vec<Field>,
    /// Name, size and time of last change.
    files: Vec<(String, u64, i64)>,
}
type Position = BTreeMap<String, Done>;

/// A stream to look at.
pub struct Wanted<'a> {
    pub name: &'a str,
    pub entries: Vec<Entry>,
    /// Columns of earlier reads, which come first and keep their types.
    pub known: &'a [Field],
    /// `path` finds no other stream, so settings for all are for this one.
    pub only: bool,
    /// Of this attempt. Nothing from the last one is still needed.
    pub first: bool,
}

/// A stream whose files were looked at and opened.
pub trait Opening {
    fn fields(&self) -> &[Field];
    /// Those that have columns, with the number of their rows, which may be an estimate.
    fn files(&self) -> impl Iterator<Item = (&Entry, u64)>;
    /// Keeps only the first files.
    fn truncate(&mut self, files: usize);
}

pub fn nothing(find: &Find, format: &str) -> Error {
    Error::config(format!("no {format} files found at {}", find.path))
}

/// All streams, of which there is at least one.
pub fn streams(find: &Find, format: &str, endings: &[&str]) -> Result<Streams> {
    let streams = list(find, endings)?;
    if streams.is_empty() {
        return Err(nothing(find, format));
    }
    let named = find.types.one.keys().chain(find.key.one.keys());
    if let Some(name) = named.into_iter().find(|n| !streams.contains_key(*n)) {
        let known: Vec<_> = streams.keys().take(10).map(String::as_str).collect();
        let known = known.join(", ");
        let why = format!("types or key is set for {name:?}, but the streams are {known}");
        return Err(Error::config(why));
    }
    Ok(streams)
}

/// Calls `view` for each stream asked for, with the files it has to read.
pub fn open<V: Opening>(
    find: &Find,
    format: &str,
    endings: &[&str],
    spec: &OpenSpec,
    cancel: &Cancel,
    mut view: impl FnMut(Wanted<'_>) -> Result<V>,
) -> Result<(Vec<V>, ReadEnd)> {
    for _ in 0..10 {
        if let Some(found) = attempt(find, format, endings, spec, &mut view)? {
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
fn attempt<V: Opening>(
    find: &Find,
    format: &str,
    endings: &[&str],
    spec: &OpenSpec,
    view: &mut impl FnMut(Wanted<'_>) -> Result<V>,
) -> Result<Option<(Vec<V>, ReadEnd)>> {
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
    let listing = || match &position {
        Some(p) if !p.is_empty() => list(find, endings),
        _ => streams(find, format, endings),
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
        views.push(view(Wanted { name, entries, known, only: before.len() == 1, first: i == 0 })?);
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
            for (_, rows) in stream.files() {
                if left > 0 {
                    left = left.saturating_sub(rows.max(1));
                    take += 1;
                }
                all += 1;
            }
            end.more |= take < all;
            stream.truncate(take);
            let done = position.entry(open.stream.name.clone()).or_default();
            done.columns = stream.fields().to_vec();
            done.files.extend(stream.files().map(|(e, _)| (e.name.clone(), e.size, e.modified)));
        }
        end.position = Some(json!(position));
    }
    Ok(Some((views, end)))
}

fn new_files(entries: Vec<Entry>, done: &Done) -> Result<Vec<Entry>> {
    let loaded: HashMap<&str, (u64, i64)> =
        done.files.iter().map(|(n, size, time)| (n.as_str(), (*size, *time))).collect();
    let mut new = vec![];
    for entry in entries {
        match loaded.get(entry.name.as_str()) {
            None => new.push(entry),
            Some(then) if *then == (entry.size, entry.modified) => {}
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

    struct Looked(Vec<Entry>);

    impl Opening for Looked {
        fn fields(&self) -> &[Field] {
            &[]
        }
        fn files(&self) -> impl Iterator<Item = (&Entry, u64)> {
            self.0.iter().map(|e| (e, 1))
        }
        fn truncate(&mut self, files: usize) {
            self.0.truncate(files);
        }
    }

    /// Opens the stream `t` of a folder, and calls `meanwhile` while its files are looked at.
    fn look(
        folder: &Path,
        mode: ReadMode,
        mut meanwhile: impl FnMut(),
    ) -> Result<(Vec<String>, ReadEnd)> {
        let find = Find::new(&json!({ "path": folder }))?;
        let stream = StreamId { namespace: None, name: "t".into() };
        let spec = OpenSpec { streams: vec![StreamOpen { stream, cursor: None }], mode };
        let (views, end) = open(&find, "CSV", &[".csv"], &spec, &Cancel::default(), |wanted| {
            meanwhile();
            Ok(Looked(wanted.entries))
        })?;
        let names = views[0].0.iter().map(|e| e.name.clone()).collect();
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
