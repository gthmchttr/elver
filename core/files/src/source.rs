//! Reading: which columns there are, one consistent view of the files, and their rows.

use crate::cursor::{self, Filter, Key};
use crate::input::{Compression, Head, Part};
use crate::list::{list, Entry, Streams};
use crate::settings::Find;
use crate::value::{Bad, Reader, NULL_KEY, UTF8};
use elver_sdk::arrow::datatypes::SchemaRef;
use elver_sdk::protocol::*;
use elver_sdk::rows::Column;
use elver_sdk::{Cancel, LaneWriter, Snapshot, Source};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::File;
use std::ops::Range;
use std::sync::Arc;
use std::time::Duration;

/// Smaller pieces are not worth a lane.
const MIN_PIECE: u64 = 1 << 20;
/// Files kept open for a view. The rest are opened when their turn comes, and must not have
/// changed by then. Systems commonly allow 1024 open files.
const HELD: usize = 500;
/// Looked at in every file, however many there are.
const MIN_SAMPLE: u64 = 100;

/// How rows are read in one format.
pub trait Format: Clone + Send + Sync + 'static {
    /// For messages, like `CSV`.
    const NAME: &'static str;
    /// Files with these endings, like `.csv`, are found in folders.
    const ENDINGS: &'static [&'static str];
    /// A file says once which columns all its rows have, and [`Row::read`] counts those. Otherwise
    /// every row says it for itself, and `Row::read` counts the columns of the stream. Then a
    /// column may be missing in the sample, and types can be set for it all the same.
    const HEADER: bool;
    type Guess: Guess;
    type Row<'a>: Row;

    /// Finds the first row, the columns and what `sample` rows say about their types.
    fn look(&self, file: &Opened, sample: u64, cancel: &Cancel) -> Result<Looked<Self::Guess>>;

    /// At most `pieces` ranges that together cover `range` exactly. Each begins where a row does,
    /// without any doubt. `range` begins at one.
    fn split(
        &self,
        file: &Opened,
        range: Range<u64>,
        pieces: u64,
        cancel: &Cancel,
    ) -> Result<Vec<Range<u64>>>;

    /// Calls `each` for all rows of a part. `width` is the number of columns of the file, and
    /// `columns` are those of the stream. Errors name the file.
    fn rows(
        &self,
        part: &Part,
        width: usize,
        columns: &[Field],
        cancel: &Cancel,
        each: impl FnMut(&Self::Row<'_>) -> Result<()>,
    ) -> Result<()>;
}

/// A row, valid only while its buffer is.
pub trait Row {
    /// Why the row is broken as such, whatever the values of its columns are. With `all`, whatever
    /// the row contains is wanted, so a column that the stream does not have is wrong too.
    fn wrong(&self, all: bool) -> Option<String>;
    /// Where it is in the file, like `line 7`.
    fn place(&self, part: &Part) -> Result<String>;
    /// Appends a value to its column, or nothing at all if it does not fit.
    fn read(
        &self,
        column: usize,
        reader: &Reader,
        scratch: &mut Vec<u8>,
        out: &mut Column,
    ) -> Result<(), Bad>;
    /// The value of a cursor column, `None` if it is null.
    fn key<'a>(
        &'a self,
        column: usize,
        reader: &Reader,
        scratch: &'a mut Vec<u8>,
    ) -> Result<Option<Key<'a>>, Bad>;
}

/// What is known about the type of a column.
pub trait Guess: Default {
    /// Keeps only what fits the values of both.
    fn join(&mut self, other: &Self);
    fn ty(&self) -> ColumnType;
}

/// A file that was just opened.
pub struct Opened {
    pub entry: Entry,
    pub file: Arc<File>,
    pub compression: Compression,
}

impl Opened {
    fn new(entry: Entry) -> Result<Self> {
        let file = Arc::new(entry.open()?);
        let compression = Compression::of(&file).map_err(|e| e.context(&entry.name))?;
        Ok(Self { entry, file, compression })
    }

    /// Everything after `head`.
    pub fn after(&self, head: Head) -> Part {
        let size = self.entry.size;
        let end = if self.compression == Compression::None { size } else { u64::MAX };
        let range = head.bytes.min(end)..end;
        Part::new(&self.entry.name, self.file.clone(), self.compression, range, size, head)
    }

    /// How many rows the file may have, if there are `rows` in the first `bytes`.
    pub fn estimate(&self, rows: u64, bytes: u64) -> u64 {
        // Compressed text is about a quarter of its size.
        let factor = if self.compression == Compression::None { 1 } else { 4 };
        (rows as f64 * (self.entry.size * factor) as f64 / bytes.max(1) as f64) as u64
    }
}

/// What the start of a file tells.
pub struct Looked<G> {
    pub head: Head,
    /// `None` if the file is empty.
    pub columns: Option<Vec<(String, G)>>,
    /// Counted or estimated.
    pub rows: u64,
    /// It must be read from start to end.
    pub whole: bool,
}

/// A source that reads files of one format.
pub struct Files<F> {
    pub find: Find,
    pub format: F,
}

/// A file of an open view.
struct ViewFile {
    entry: Entry,
    held: Option<Arc<File>>,
    compression: Compression,
    head: Head,
    /// Cannot be split.
    whole: bool,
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

struct View<F> {
    format: F,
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

impl<F: Format> Files<F> {
    fn nothing(&self) -> Error {
        Error::config(format!("no {} files found at {}", F::NAME, self.find.path))
    }

    fn list(&self) -> Result<Streams> {
        let streams = list(&self.find, F::ENDINGS)?;
        if streams.is_empty() {
            return Err(self.nothing());
        }
        let named = self.find.types.one.keys().chain(self.find.key.one.keys());
        if let Some(name) = named.into_iter().find(|n| !streams.contains_key(*n)) {
            let known: Vec<_> = streams.keys().take(10).map(String::as_str).collect();
            let known = known.join(", ");
            let why = format!("types or key is set for {name:?}, but the streams are {known}");
            return Err(Error::config(why));
        }
        Ok(streams)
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
        let config = &self.find;
        let sample = (config.sample_rows / entries.len().max(1) as u64)
            .max(MIN_SAMPLE.min(config.sample_rows));
        let mut columns: Vec<(String, F::Guess)> =
            known.iter().map(|f| (f.name.clone(), F::Guess::default())).collect();
        let mut at: HashMap<String, usize> =
            columns.iter().enumerate().map(|(i, (n, _))| (n.clone(), i)).collect();
        let mut files = vec![];
        let mut found = vec![];
        for entry in entries {
            let opened = Opened::new(entry)?;
            let looked = self.format.look(&opened, sample, cancel)?;
            let Some(names) = looked.columns else { continue };
            let mut mine = vec![];
            for (name, guess) in names {
                let i = *at.entry(name.clone()).or_insert_with(|| {
                    columns.push((name.clone(), F::Guess::default()));
                    columns.len() - 1
                });
                columns[i].1.join(&guess);
                mine.push(name);
            }
            *held += 1;
            let Opened { entry, file, compression } = opened;
            files.push(ViewFile {
                entry,
                held: (*held <= HELD).then_some(file),
                compression,
                head: looked.head,
                whole: looked.whole || compression != Compression::None,
                width: mine.len(),
                fields: vec![],
                rows: looked.rows,
            });
            found.push(mine);
        }
        let own_types = config.types.one.get(name).into_iter().flatten();
        let own_types = own_types.chain(config.types.all.iter().filter(|_| only_stream));
        if !F::HEADER {
            for (name, _) in own_types.clone() {
                at.entry(name.clone()).or_insert_with(|| {
                    columns.push((name.clone(), F::Guess::default()));
                    columns.len() - 1
                });
            }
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
        let mine = own_types.map(|(c, _)| c);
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
            if !F::HEADER {
                file.fields = (0..columns.len()).map(Some).collect();
                continue;
            }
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
    fn attempt(&self, spec: &OpenSpec, cancel: &Cancel) -> Result<Option<View<F>>> {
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
            Some(p) if !p.is_empty() => list(&self.find, F::ENDINGS),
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
        let (format, cancel) = (self.format.clone(), cancel.clone());
        Ok(Some(View { format, cancel, streams, end }))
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

impl<F: Format> Source for Files<F> {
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
            return Err(self.nothing());
        }
        let set = self.find.types.all.iter().map(|(c, _)| c);
        let mut set = set.chain(self.find.key.all.iter().map(|(c, ())| c));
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
    /// No columns were chosen.
    all: bool,
    window: Option<Window>,
}

/// Everything needed to read rows of one stream in one lane.
struct Work<'a, F> {
    stream: &'a ViewStream,
    format: &'a F,
    cancel: &'a Cancel,
}

impl<F: Format> Work<'_, F> {
    /// Calls `each` for every row in the pieces.
    fn rows(
        &self,
        pieces: &[Piece],
        mut each: impl FnMut(&ViewFile, &Part, &F::Row<'_>) -> Result<()>,
    ) -> Result<()> {
        let columns = &self.stream.schema.fields;
        for Piece(file, start, end) in pieces {
            let file = &self.stream.files[*file];
            let handle = file.open()?;
            let ViewFile { entry, compression, head, width, .. } = file;
            let range = *start..*end;
            let part =
                Part::new(&entry.name, handle.clone(), *compression, range, entry.size, *head);
            self.format.rows(&part, *width, columns, self.cancel, |row| each(file, &part, row))?;
            entry.verify(&handle)?;
        }
        Ok(())
    }

    fn at(&self, file: &ViewFile, part: &Part, row: &F::Row<'_>) -> Result<String> {
        Ok(format!("{}, {}", file.entry.name, row.place(part)?))
    }

    /// The message for a value that was refused.
    fn refused(
        &self,
        file: &ViewFile,
        part: &Part,
        row: &F::Row<'_>,
        column: usize,
        why: &str,
    ) -> Result<String> {
        let (name, reader) =
            (&self.stream.schema.fields[column].name, &self.stream.readers[column]);
        let at = self.at(file, part, row)?;
        let hint = if reader.strict && why != UTF8 && why != NULL_KEY {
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

impl<F: Format> View<F> {
    fn work(&self, stream: usize) -> Work<'_, F> {
        Work { stream: &self.streams[stream], format: &self.format, cancel: &self.cancel }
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
            if file.whole {
                // A compressed file has more in it than its size.
                let plain = file.compression == Compression::None;
                let end = if plain { entry.size } else { u64::MAX };
                pieces.push((entry.size, Piece(i, file.head.bytes, end)));
                continue;
            }
            let range = file.head.bytes.min(entry.size)..entry.size;
            let n = (range.end - range.start).div_ceil(size).min(lanes);
            let (entry, compression) = (entry.clone(), file.compression);
            let opened = Opened { entry, file: file.open()?, compression };
            let cuts = self.format.split(&opened, range, n, &self.cancel);
            let cuts = cuts.map_err(|e| e.context(&file.entry.name))?;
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
            work.rows(pieces, |file, _, row| {
                if row.wrong(false).is_some() {
                    return Ok(()); // rejected when it is read
                }
                match key(file, row, column, reader, &mut scratch) {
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

/// The cursor of a row, `None` if it is null.
fn key<'a>(
    file: &ViewFile,
    row: &'a impl Row,
    column: usize,
    reader: &Reader,
    scratch: &'a mut Vec<u8>,
) -> Result<Option<Key<'a>>, Bad> {
    match file.fields[column] {
        Some(field) => row.key(field, reader, scratch),
        None => Ok(None),
    }
}

impl<F: Format> Snapshot for View<F> {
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
        let all = spec.columns.is_none();
        let partitions =
            (0..).zip(self.pieces(stream, spec.target_partitions)?).map(|(index, p)| {
                let window = spec.window.clone();
                let descriptor =
                    json!(Descriptor { pieces: p, columns: columns.clone(), all, window });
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
        let Descriptor { pieces, columns, all, window } =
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
        let mut scratch = vec![];
        let mut built = out.rows();
        work.rows(&pieces, |file, part, row| {
            if let Some(wrong) = row.wrong(all) {
                return built.reject_row(format!("{}: {wrong}", work.at(file, part, row)?));
            }
            if let Some(filter) = &filter {
                match key(file, row, filter.column, filter.reader, &mut scratch) {
                    Ok(key) if filter.keeps(key) => {}
                    Ok(_) => return Ok(()),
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
                if let Err(why) = row.read(field, &readers[*column], &mut scratch, builder) {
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
