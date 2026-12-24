//! Reading: which columns there are, one consistent view of the files, and their rows.

use crate::config::Read;
use crate::cursor::{self, Filter, Key};
use crate::files::{list, Entry, Streams};
use crate::input::{preamble, rows, Compression, Head, Part, Row};
use crate::split::split;
use crate::value::{self, Guess, Reader};
use elver_sdk::arrow::datatypes::SchemaRef;
use elver_sdk::protocol::*;
use elver_sdk::{Cancel, LaneWriter, Snapshot, Source};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::File;
use std::ops::ControlFlow::{Break, Continue};
use std::sync::Arc;
use std::time::Duration;

/// Smaller pieces are not worth a lane.
const MIN_PIECE: u64 = 1 << 20;
/// Files kept open for a view. The rest are opened when their turn comes, and must not have
/// changed by then. Systems commonly allow 1024 open files.
const HELD: usize = 500;
/// Looked at in every file, however many there are.
const MIN_SAMPLE: u64 = 100;

pub struct Csv {
    pub config: Read,
}

/// What the start of a file tells.
struct Looked {
    compression: Compression,
    head: Head,
    /// `None` if the file is empty.
    names: Option<Vec<String>>,
    guesses: Vec<Guess>,
    rows: u64,
    /// Rows were counted, not estimated from a sample.
    counted: bool,
}

/// A file of an open view.
struct ViewFile {
    entry: Entry,
    held: Option<Arc<File>>,
    compression: Compression,
    head: Head,
    /// Fields in every row.
    width: usize,
    /// For each column of the stream, which field it is here, if any.
    fields: Vec<Option<usize>>,
    rows: u64,
}

struct ViewStream {
    id: StreamId,
    files: Vec<ViewFile>,
    schema: Schema,
    readers: Vec<Reader>,
    key: Vec<String>,
    bounds: Option<CursorBounds>,
}

struct View {
    config: Read,
    cancel: Cancel,
    streams: Vec<ViewStream>,
    end: ReadEnd,
}

/// Where a resumed read continues: the files that are done, and the columns they had.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct Done {
    columns: Vec<Field>,
    /// Name, size and time of last change.
    files: Vec<(String, u64, i64)>,
}
type Position = BTreeMap<String, Done>;

fn schema_error(why: String) -> Error {
    Error::new(ErrorClass::Schema, why)
}

impl Csv {
    fn list(&self) -> Result<Streams> {
        let streams = list(&self.config)?;
        if streams.is_empty() {
            return Err(Error::config(format!("no CSV files found at {}", self.config.path)));
        }
        let named = self.config.types.one.keys().chain(self.config.key.one.keys());
        if let Some(name) = named.into_iter().find(|n| !streams.contains_key(*n)) {
            let known: Vec<_> = streams.keys().take(10).map(String::as_str).collect();
            let known = known.join(", ");
            let why = format!("types or key is set for {name:?}, but the streams are {known}");
            return Err(Error::config(why));
        }
        Ok(streams)
    }

    /// Reads the header and `sample` rows.
    fn look(
        &self,
        entry: &Entry,
        file: &Arc<File>,
        sample: u64,
        cancel: &Cancel,
    ) -> Result<Looked> {
        let named = |e: Error| e.context(&entry.name);
        let config = &self.config;
        let compression = Compression::of(file).map_err(named)?;
        let part = |head: Head| {
            let end = if compression == Compression::None { entry.size } else { u64::MAX };
            let range = head.bytes.min(end)..end;
            Part::new(&entry.name, file.clone(), compression, range, entry.size, head)
        };
        let skipped = preamble(&part(Head::default()), config.skip_rows).map_err(named)?;
        let mut out = Looked {
            compression,
            head: skipped,
            names: config.columns.clone(),
            guesses: vec![],
            rows: 0,
            counted: true,
        };
        let dialect = config.dialect(&entry.name);
        let mut scratch = vec![];
        let mut last = 0;
        rows(&part(skipped), dialect, cancel, |row| {
            let first = last == 0;
            last = row.until.bytes;
            if first && config.header {
                out.names = Some(self.header(entry, row)?);
                out.head = Head {
                    bytes: skipped.bytes + row.until.bytes,
                    lines: skipped.lines + row.until.lines,
                };
                return Ok(Continue(()));
            }
            let width = row.fields.len();
            let names = out
                .names
                .get_or_insert_with(|| (1..=width).map(|i| format!("column{i}")).collect());
            out.guesses.resize_with(names.len(), Guess::default);
            if out.rows >= sample {
                out.counted = false;
                return Ok(Break(()));
            }
            // Wrong rows are reported when they are read, with their line.
            if !row.torn && width == names.len() && !(width > 1 && row.blank()) {
                for (field, guess) in row.fields.iter().zip(&mut out.guesses) {
                    if !config.nulls.matches(row.bytes(field), field.quoted) {
                        value::unescape(row, field, &mut scratch);
                        guess.add(&scratch);
                    }
                }
            }
            out.rows += 1;
            Ok(Continue(()))
        })?;
        out.guesses.resize_with(out.names.as_ref().map_or(0, Vec::len), Guess::default);
        if !out.counted {
            let data = (skipped.bytes + last - out.head.bytes).max(1);
            // Compressed text is about a quarter of its size.
            let factor = if compression == Compression::None { 1 } else { 4 };
            out.rows = (out.rows as f64 * (entry.size * factor) as f64 / data as f64) as u64;
        }
        Ok(out)
    }

    fn header(&self, entry: &Entry, row: &Row) -> Result<Vec<String>> {
        let failed = |why: String| Err(schema_error(format!("{}: {why}", entry.name)));
        if row.torn {
            return failed("the header has text after a closing quote".into());
        }
        let mut names: Vec<String> = vec![];
        let mut scratch = vec![];
        for (i, field) in row.fields.iter().enumerate() {
            value::unescape(row, field, &mut scratch);
            let Ok(name) = std::str::from_utf8(&scratch) else {
                return failed("the header is not valid UTF-8".into());
            };
            if name.contains('\r') && !field.quoted {
                return failed("lines end with CR only, as on very old Macs; convert them".into());
            }
            let name = if name.is_empty() { format!("column{}", i + 1) } else { name.into() };
            if let Some(other) = names.iter().position(|n| *n == name) {
                let (a, b) = (other + 1, i + 1);
                return failed(format!(
                    "columns {a} and {b} are both called {name:?}; name them yourself with \
                     header: false, skip_rows: {} and columns",
                    self.config.skip_rows + row.until.lines
                ));
            }
            names.push(name);
        }
        let single = names.len() == 1 && self.config.delimiter.is_none();
        if let Some(other) = [';', '\t', '|'].into_iter().find(|c| single && names[0].contains(*c))
        {
            return failed(format!(
                "there seems to be one column, but its name contains {other:?}; set \
                 delimiter: {other:?}, or delimiter: \",\" if this is right"
            ));
        }
        Ok(names)
    }

    /// Looks at all files of a stream and works out its columns. `known` are columns of earlier
    /// reads, which come first and keep their types.
    fn view(
        &self,
        name: &str,
        entries: Vec<Entry>,
        known: &[Field],
        only_stream: bool,
        held: &mut usize,
        cancel: &Cancel,
    ) -> Result<ViewStream> {
        let config = &self.config;
        let sample = (config.sample_rows / entries.len().max(1) as u64)
            .max(MIN_SAMPLE.min(config.sample_rows));
        let mut columns: Vec<(String, Guess)> =
            known.iter().map(|f| (f.name.clone(), Guess::default())).collect();
        let mut at: HashMap<String, usize> =
            columns.iter().enumerate().map(|(i, (n, _))| (n.clone(), i)).collect();
        let mut files = vec![];
        let mut found = vec![];
        for entry in entries {
            let file = Arc::new(entry.open()?);
            let looked = self.look(&entry, &file, sample, cancel)?;
            let Some(names) = looked.names else { continue };
            for (name, guess) in names.iter().zip(&looked.guesses) {
                let i = *at.entry(name.clone()).or_insert_with(|| {
                    columns.push((name.clone(), Guess::default()));
                    columns.len() - 1
                });
                columns[i].1.join(guess);
            }
            *held += 1;
            files.push(ViewFile {
                entry,
                held: (*held <= HELD).then_some(file),
                compression: looked.compression,
                head: looked.head,
                width: names.len(),
                fields: vec![],
                rows: looked.rows,
            });
            found.push(names);
        }
        if columns.is_empty() {
            let why =
                format!("stream {name:?} has no columns: its files are empty, or there are none");
            return Err(schema_error(why));
        }

        let key: Vec<&String> = match config.key.one.get(name) {
            Some(key) => key.iter().map(|(k, ())| k).collect(),
            None => config.key.all.iter().map(|(k, ())| k).collect(),
        };
        // Settings for all streams may name columns that only some have.
        let own_key = only_stream || config.key.one.contains_key(name);
        let missing = |c: &String| !at.contains_key(c);
        let mine = config.types.one.get(name).into_iter().flatten();
        let mine = mine.chain(config.types.all.iter().filter(|_| only_stream)).map(|(c, _)| c);
        if let Some(c) = mine.chain(key.iter().copied().filter(|_| own_key)).find(|c| missing(c)) {
            let names: Vec<_> = columns.iter().take(20).map(|(n, _)| n.as_str()).collect();
            let why = format!("stream {name:?} has no column {c:?}; it has {}", names.join(", "));
            return Err(Error::config(why));
        }
        let key: Vec<String> = if key.iter().any(|c| missing(c)) {
            vec![]
        } else {
            key.into_iter().cloned().collect()
        };

        for (file, names) in files.iter_mut().zip(&found) {
            let mut mine: HashMap<_, _> = names.iter().zip(0..).collect();
            file.fields = columns.iter().map(|(n, _)| mine.remove(n)).collect();
            if let Some(k) = key.iter().find(|k| !names.contains(k)) {
                return Err(schema_error(format!("{}: no key column {k:?}", file.entry.name)));
            }
        }
        let mut readers = vec![];
        for (i, (column, guess)) in columns.iter().enumerate() {
            let set = config.types.of(name).find(|(c, _)| c == column);
            let ty = match (set, known.get(i)) {
                (Some((_, ty)), _) => ty.clone(),
                (None, Some(known)) => known.ty.clone(),
                (None, None) if config.infer_types => guess.ty(),
                (None, None) => ColumnType::Text,
            };
            readers.push(Reader { ty, strict: set.is_none(), nullable: !key.contains(column) });
        }
        let fields = columns.into_iter().zip(&readers);
        let fields = fields.map(|((n, _), r)| Field::new(n, r.ty.clone(), r.nullable)).collect();
        Ok(ViewStream {
            id: StreamId { namespace: None, name: name.into() },
            files,
            schema: Schema { fields },
            readers,
            key,
            bounds: None,
        })
    }

    /// One attempt at a view. Listing twice, with everything opened in between, proves that all
    /// files were in this state at one moment.
    fn attempt(&self, spec: &OpenSpec, cancel: &Cancel) -> Result<Option<View>> {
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
            Some(p) if !p.is_empty() => list(&self.config),
            _ => self.list(),
        };
        let before = listing()?;
        let mut held = 0;
        let mut streams = vec![];
        for open in &spec.streams {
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
            let only = before.len() == 1;
            streams.push(self.view(name, entries, known, only, &mut held, cancel)?);
        }
        if listing()? != before {
            return Ok(None);
        }

        let mut end = ReadEnd::default();
        if let Some(mut position) = position {
            let mut left = max_rows.unwrap_or(u64::MAX);
            for stream in &mut streams {
                // Whole files only, and always at least one, or it would never get further.
                let mut take = 0;
                while take < stream.files.len() && left > 0 {
                    left = left.saturating_sub(stream.files[take].rows.max(1));
                    take += 1;
                }
                end.more |= take < stream.files.len();
                stream.files.truncate(take);
                let done = position.entry(stream.id.name.clone()).or_default();
                done.columns = stream.schema.fields.clone();
                let entries = stream.files.iter().map(|f| &f.entry);
                done.files.extend(entries.map(|e| (e.name.clone(), e.size, e.modified)));
            }
            end.position = Some(json!(position));
        }
        let (config, cancel) = (self.config.clone(), cancel.clone());
        Ok(Some(View { config, cancel, streams, end }))
    }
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

impl Source for Csv {
    fn check(&self, _: &Cancel) -> Result<()> {
        let streams = self.list()?;
        streams.values().flatten().take(1).try_for_each(|f| f.open().map(drop))
    }

    fn discover(&self, cancel: &Cancel) -> Result<Vec<StreamInfo>> {
        let streams = self.list()?;
        let only = streams.len() == 1;
        let mut out: Vec<StreamInfo> = vec![];
        // An empty folder has no columns, so there is nothing to say about it.
        for (name, entries) in streams.into_iter().filter(|(_, files)| !files.is_empty()) {
            let est_bytes = Some(entries.iter().map(|f| f.size).sum());
            // Nothing is kept open here.
            let view = self.view(&name, entries, &[], only, &mut HELD.clone(), cancel)?;
            out.push(StreamInfo {
                id: view.id,
                schema: view.schema,
                primary_key: view.key,
                est_rows: Some(view.files.iter().map(|f| f.rows).sum()),
                est_bytes,
            });
        }
        if out.is_empty() {
            return Err(Error::config(format!("no CSV files found at {}", self.config.path)));
        }
        let set = self.config.types.all.iter().map(|(c, _)| c);
        let mut set = set.chain(self.config.key.all.iter().map(|(c, ())| c));
        let known: HashSet<_> =
            out.iter().flat_map(|s| &s.schema.fields).map(|f| f.name.as_str()).collect();
        if let Some(c) = set.find(|c| !known.contains(c.as_str())) {
            return Err(Error::config(format!("types or key names {c:?}, which no stream has")));
        }
        Ok(out)
    }

    fn open(&self, spec: &OpenSpec, cancel: &Cancel) -> Result<Box<dyn Snapshot>> {
        for _ in 0..10 {
            let Some(mut view) = self.attempt(spec, cancel)? else {
                cancel.check()?;
                std::thread::sleep(Duration::from_millis(50));
                continue;
            };
            for (i, open) in spec.streams.iter().enumerate() {
                if let Some(cursor) = &open.cursor {
                    view.streams[i].bounds = Some(view.find_bounds(i, cursor)?);
                }
            }
            return Ok(Box::new(view));
        }
        let why = "the files keep changing; wait until whatever writes them is done";
        Err(Error::new(ErrorClass::Transient, why))
    }
}

/// Part of a file.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
struct Piece(usize, u64, u64);

#[derive(Serialize, Deserialize)]
struct Descriptor {
    pieces: Vec<Piece>,
    columns: Vec<usize>,
    window: Option<Window>,
}

/// Everything needed to read rows of one stream in one lane.
struct Work<'a> {
    stream: &'a ViewStream,
    config: &'a Read,
    cancel: &'a Cancel,
}

impl Work<'_> {
    /// Calls `each` for every row in the pieces. A row that is broken as such comes with a reason.
    fn rows(
        &self,
        pieces: &[Piece],
        mut each: impl FnMut(&ViewFile, &Part, &Row, Option<String>) -> Result<()>,
    ) -> Result<()> {
        for Piece(file, start, end) in pieces {
            let file = &self.stream.files[*file];
            let handle = file.open()?;
            let ViewFile { entry, compression, head, width, .. } = file;
            let range = *start..*end;
            let part =
                Part::new(&entry.name, handle.clone(), *compression, range, entry.size, *head);
            rows(&part, self.config.dialect(&entry.name), self.cancel, |row| {
                let found = row.fields.len();
                let wrong = if row.torn {
                    Some("text after a closing quote".into())
                } else if found == *width {
                    None
                } else if row.blank() {
                    // An empty line is no row, unless a row is one column that may be null.
                    return Ok(Continue(()));
                } else {
                    Some(format!("{found} fields, but the other rows have {width}"))
                };
                each(file, &part, row, wrong)?;
                Ok(Continue(()))
            })?;
            entry.verify(&handle)?;
        }
        Ok(())
    }

    fn at(&self, file: &ViewFile, part: &Part, row: &Row) -> Result<String> {
        Ok(format!("{}, line {}", file.entry.name, part.line(row.line)?))
    }

    /// The message for a value that was refused.
    fn refused(
        &self,
        file: &ViewFile,
        part: &Part,
        row: &Row,
        column: usize,
        why: &str,
    ) -> Result<String> {
        let (name, reader) =
            (&self.stream.schema.fields[column].name, &self.stream.readers[column]);
        let at = self.at(file, part, row)?;
        let hint = if reader.strict && reader.ty != ColumnType::Text {
            "; its type was worked out from the first rows, use types to set another"
        } else {
            ""
        };
        Ok(format!("{at}, column {name:?}: {why}{hint}"))
    }
}

impl ViewFile {
    fn open(&self) -> Result<Arc<File>> {
        match &self.held {
            Some(file) => Ok(file.clone()),
            None => Ok(Arc::new(self.entry.open()?)),
        }
    }
}

impl View {
    fn work(&self, stream: usize) -> Work<'_> {
        Work { stream: &self.streams[stream], config: &self.config, cancel: &self.cancel }
    }

    /// Divides all rows of a stream into at most `lanes` lists of similar size.
    fn pieces(&self, stream: usize, lanes: u32) -> Result<Vec<Vec<Piece>>> {
        let lanes = u64::from(lanes.max(1));
        let files = &self.streams[stream].files;
        let total: u64 = files.iter().map(|f| f.entry.size).sum();
        let size = total.div_ceil(lanes).max(MIN_PIECE);
        let mut pieces = vec![];
        for (i, file) in files.iter().enumerate() {
            let entry = &file.entry;
            if file.compression != Compression::None {
                pieces.push((entry.size, Piece(i, file.head.bytes, u64::MAX)));
                continue;
            }
            let range = file.head.bytes.min(entry.size)..entry.size;
            let n = (range.end - range.start).div_ceil(size).min(lanes);
            let handle = file.open()?;
            let dialect = self.config.dialect(&entry.name);
            let cuts = split(&handle, range, dialect, n, &self.cancel)
                .map_err(|e| e.context(&entry.name))?;
            pieces.extend(cuts.into_iter().map(|r| (r.end - r.start, Piece(i, r.start, r.end))));
        }
        // The largest first, each to whoever has least so far.
        pieces.sort_by_key(|(size, _)| std::cmp::Reverse(*size));
        let count = pieces.len().clamp(1, lanes as usize);
        let mut out = vec![(0u64, vec![]); count];
        for (size, piece) in pieces {
            if let Some(least) = out.iter_mut().min_by_key(|(sum, _)| *sum) {
                least.0 += size;
                least.1.push(piece);
            }
        }
        Ok(out.into_iter().map(|(_, pieces)| pieces).collect())
    }

    fn column(&self, stream: usize, name: &str) -> Result<usize> {
        let fields = &self.streams[stream].schema.fields;
        let at = fields.iter().position(|f| f.name == name);
        at.ok_or_else(|| schema_error(format!("there is no column {name:?}")))
    }

    /// Files keep no statistics, so this reads all of the cursor column.
    fn find_bounds(&self, stream: usize, cursor: &str) -> Result<CursorBounds> {
        let column = self.column(stream, cursor)?;
        let threads = std::thread::available_parallelism().map_or(2, usize::from);
        let parts = self.pieces(stream, threads as u32)?;
        let work = self.work(stream);
        let reader = &work.stream.readers[column];
        cursor::usable(&reader.ty).map_err(|e| e.context(format!("column {cursor:?}")))?;
        let find = |pieces: &[Piece]| -> Result<(Option<CursorValue>, bool)> {
            let (mut max, mut nulls, mut scratch) = (None, false, vec![]);
            work.rows(pieces, |file, _, row, wrong| {
                if wrong.is_some() {
                    return Ok(()); // rejected when it is read
                }
                match cursor::of(file.fields[column], row, reader, &self.config.nulls, &mut scratch)
                {
                    Ok(None) => nulls = true,
                    Ok(Some(key)) => key.raise(&mut max, &reader.ty),
                    Err(_) => {}
                }
                Ok(())
            })?;
            Ok((max, nulls))
        };
        let found: Vec<_> = std::thread::scope(|scope| {
            let running: Vec<_> = parts.iter().map(|p| scope.spawn(|| find(p))).collect();
            running.into_iter().map(|t| t.join().expect("finding the highest cursor")).collect()
        });
        let mut out = CursorBounds { max: None, unique: false, has_nulls: false };
        for part in found {
            let (max, nulls) = part?;
            out.has_nulls |= nulls;
            if let Some(key) = max.as_ref().and_then(Key::from_value) {
                key.raise(&mut out.max, &reader.ty);
            }
        }
        Ok(out)
    }
}

impl Snapshot for View {
    fn bounds(&self, stream: usize) -> Option<CursorBounds> {
        self.streams[stream].bounds.clone()
    }

    fn plan(&self, stream: usize, spec: &ReadSpec) -> Result<StreamPlan> {
        let s = &self.streams[stream];
        let columns: Vec<usize> = match &spec.columns {
            Some(names) => names.iter().map(|n| self.column(stream, n)).collect::<Result<_>>()?,
            None => (0..s.schema.fields.len()).collect(),
        };
        if let Some(window) = &spec.window {
            let column = self.column(stream, &window.cursor)?;
            Filter::new(window, column, &s.readers[column])?;
        }
        let partitions =
            (0..).zip(self.pieces(stream, spec.target_partitions)?).map(|(index, p)| {
                let window = spec.window.clone();
                let descriptor = json!(Descriptor { pieces: p, columns: columns.clone(), window });
                Partition { index, descriptor }
            });
        let fields: Vec<_> = columns.iter().map(|c| s.schema.fields[*c].clone()).collect();
        // A key only identifies rows if all of it is there.
        let whole = s.key.iter().all(|k| fields.iter().any(|f| f.name == *k));
        Ok(StreamPlan {
            partitions: partitions.collect(),
            key: if whole { s.key.clone() } else { vec![] },
            schema: Schema { fields },
            changes: false,
        })
    }

    fn read(
        &self,
        stream: usize,
        partition: &Partition,
        _: SchemaRef,
        out: &mut LaneWriter,
        cancel: &Cancel,
    ) -> Result<()> {
        let Descriptor { pieces, columns, window } =
            serde_json::from_value(partition.descriptor.clone())
                .map_err(|_| Error::fatal("not a partition of this connector"))?;
        let work = Work { cancel, ..self.work(stream) };
        let readers = &work.stream.readers;
        let filter = match &window {
            Some(window) => {
                let column = self.column(stream, &window.cursor)?;
                Some(Filter::new(window, column, &readers[column])?)
            }
            None => None,
        };
        let nulls = &self.config.nulls;
        let mut scratch = vec![];
        let mut built = out.rows();
        work.rows(&pieces, |file, part, row, wrong| {
            if let Some(wrong) = wrong {
                return built.reject_row(format!("{}: {wrong}", work.at(file, part, row)?));
            }
            if let Some(filter) = &filter {
                match filter.keeps(file.fields[filter.column], row, nulls, &mut scratch) {
                    Ok(true) => {}
                    Ok(false) => return Ok(()),
                    Err(why) => {
                        let why = work.refused(file, part, row, filter.column, why)?;
                        return built.reject_row(why);
                    }
                }
            }
            for (column, builder) in columns.iter().zip(built.columns()) {
                let Some(field) = file.fields[*column] else {
                    builder.append_null();
                    continue;
                };
                let field = &row.fields[field];
                if let Err(why) = readers[*column].read(row, field, nulls, &mut scratch, builder) {
                    return built.reject_row(work.refused(file, part, row, *column, why)?);
                }
            }
            built.end_row()
        })?;
        built.finish()
    }

    fn finish(&self) -> Result<ReadEnd> {
        Ok(self.end.clone())
    }
}
