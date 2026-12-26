//! Reading: which columns there are, one consistent view of the files, and their rows.

use crate::cursor::{self, Filter, Key};
use crate::input::{Compression, Head, Part};
use crate::list::{given_columns, Entry};
use crate::open::{self, Opening, HELD};
use crate::settings::Find;
use crate::value::{Bad, Reader, NULL_KEY, REQUIRED, UTF8};
use elver_sdk::arrow::datatypes::SchemaRef;
use elver_sdk::protocol::*;
use elver_sdk::rows::Column;
use elver_sdk::{Cancel, LaneWriter, Raw, Reject, Snapshot, Source};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::ops::Range;
use std::sync::Arc;

/// Smaller pieces are not worth a lane.
const MIN_PIECE: u64 = 1 << 20;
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
    /// What rows are written in, like `csv`.
    const RAW: &'static str;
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

    /// The first line of a file with just these columns, if it needs one.
    fn header(&self, _file: &str, _columns: &[(usize, &str)]) -> Option<Vec<u8>> {
        None
    }
}

/// Where a row is in its file.
pub struct At {
    /// What is counted, like `line`.
    pub unit: &'static str,
    /// From 1.
    pub first: u64,
    pub last: u64,
}

/// A row, valid only while its buffer is.
pub trait Row {
    /// Why the row is broken as such, whatever the values of its columns are. With `all`, whatever
    /// the row contains is wanted, so a column that the stream does not have is wrong too.
    fn wrong(&self, all: bool) -> Option<String>;
    fn place(&self, part: &Part) -> Result<At>;
    /// The row as it is in the file, without the end of its line.
    fn raw(&self) -> &[u8];
    /// The same with only these columns, given with their names. The row is not [`wrong`].
    ///
    /// [`wrong`]: Self::wrong
    fn pick(&self, columns: &[(usize, &str)]) -> Vec<u8>;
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
    /// For those it does not have, what its folders say.
    given: Vec<Option<String>>,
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

fn schema_error(why: String) -> Error {
    Error::new(ErrorClass::Schema, why)
}

impl<F: Format> Files<F> {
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
        let given = given_columns(&entries, config.infer_types);
        let mut inside = HashSet::new();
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
                inside.insert(name.clone());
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
                given: vec![],
                rows: looked.rows,
            });
            found.push(mine);
        }
        for (name, _) in &given {
            at.entry(name.clone()).or_insert_with(|| {
                columns.push((name.clone(), F::Guess::default()));
                columns.len() - 1
            });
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
            file.given = columns.iter().map(|(n, _)| file.entry.given(n)).collect();
            if !F::HEADER {
                // A row may have any column but those that only folders have.
                let only = |n: &String| !inside.contains(n) && given.iter().any(|(g, _)| g == n);
                let columns = columns.iter().enumerate();
                file.fields = columns.map(|(i, (n, _))| (!only(n)).then_some(i)).collect();
                continue;
            }
            let mut mine: HashMap<_, _> = names.iter().zip(0..).collect();
            file.fields = columns.iter().map(|(n, _)| mine.remove(n)).collect();
            if let Some(k) =
                key.iter().find(|k| !names.contains(k) && file.entry.given(k).is_none())
            {
                return Err(schema_error(format!("{}: no key column {k:?}", file.entry.name)));
            }
        }
        let mut readers = vec![];
        for (i, (column, guess)) in columns.iter().enumerate() {
            let set = config.types.of(name).find(|(c, _)| c == column);
            let outside = given.iter().find(|(n, _)| n == column && !inside.contains(n));
            let ty = match (set, known.get(i), outside) {
                (Some((_, ty)), ..) => ty.clone(),
                (None, Some(known), _) => known.ty.clone(),
                (None, None, Some((_, ty))) => ty.clone(),
                (None, None, None) if config.infer_types => guess.ty(),
                (None, None, None) => ColumnType::Text,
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
}

impl Opening for ViewStream {
    fn fields(&self) -> &[Field] {
        &self.schema.fields
    }
    fn files(&self) -> impl Iterator<Item = (&Entry, u64)> {
        self.files.iter().map(|f| (&f.entry, f.rows))
    }
    fn truncate(&mut self, files: usize) {
        self.files.truncate(files);
    }
}

impl<F: Format> Source for Files<F> {
    fn check(&self, _: &Cancel) -> Result<()> {
        let streams = open::streams(&self.find, F::NAME, F::ENDINGS)?;
        streams.values().flatten().take(1).try_for_each(|f| f.open().map(drop))
    }

    fn discover(&self, cancel: &Cancel) -> Result<Vec<StreamInfo>> {
        let streams = open::streams(&self.find, F::NAME, F::ENDINGS)?;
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
            return Err(open::nothing(&self.find, F::NAME));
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
        let mut held = 0;
        let (streams, end) = open::open(&self.find, F::NAME, F::ENDINGS, spec, cancel, |stream| {
            if stream.first {
                held = 0;
            }
            self.view(stream.name, stream.entries, stream.known, stream.only, &mut held, cancel)
        })?;
        let mut view = View { format: self.format.clone(), cancel: cancel.clone(), streams, end };
        for (i, open) in spec.streams.iter().enumerate() {
            if let Some(cursor) = &open.cursor {
                view.streams[i].bounds = Some(view.find_bounds(i, cursor)?);
            }
        }
        Ok(Box::new(view))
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

    /// Why a row cannot be loaded, and with `keep` also what it was. `chosen` are the columns that
    /// are loaded, if the user said so. The others may be nobody's business, so they are not kept.
    fn reject<'r>(
        &self,
        (file, part, row): (&ViewFile, &Part, &'r F::Row<'_>),
        why: String,
        chosen: Option<&[usize]>,
        keep: Option<&'r mut Headers>,
    ) -> Result<Reject<'r>> {
        let At { unit, first, last } = row.place(part)?;
        let reject = |why| Reject::new(why).of(&file.entry.name).at(unit, first).until(last);
        let Some(headers) = keep else { return Ok(reject(why)) };
        let Some(chosen) = chosen else {
            let header = headers.of(&file.entry.name, || part.header())?;
            let raw = Raw { format: F::RAW, bytes: row.raw().into(), header };
            return Ok(reject(why).raw(raw));
        };
        if row.wrong(false).is_some() {
            let why = format!("{why} (its content is not saved, as only some columns are loaded)");
            return Ok(reject(why));
        }
        let name = |c: &usize| Some((file.fields[*c]?, &*self.stream.schema.fields[*c].name));
        let columns: Vec<_> = chosen.iter().filter_map(name).collect();
        let header =
            headers.of(&file.entry.name, || Ok(self.format.header(&file.entry.name, &columns)))?;
        Ok(reject(why).raw(Raw { format: F::RAW, bytes: row.pick(&columns).into(), header }))
    }

    /// Why a value was refused.
    fn refused(&self, column: usize, why: &str) -> String {
        let reader = &self.stream.readers[column];
        if reader.strict && ![UTF8, NULL_KEY, REQUIRED].contains(&why) {
            format!("{why}; its type was worked out from the first rows, use types to set another")
        } else {
            why.into()
        }
    }

    fn name(&self, column: usize) -> &str {
        &self.stream.schema.fields[column].name
    }
}

/// The header of the file that is being read.
#[derive(Default)]
struct Headers(Option<(String, Option<Vec<u8>>)>);

impl Headers {
    fn of(
        &mut self,
        file: &str,
        find: impl FnOnce() -> Result<Option<Vec<u8>>>,
    ) -> Result<Option<&[u8]>> {
        if self.0.as_ref().is_none_or(|(name, _)| name != file) {
            self.0 = Some((file.into(), find()?));
        }
        Ok(self.0.as_ref().and_then(|(_, header)| header.as_deref()))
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
        Ok(open::share(pieces, lanes as usize))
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
    file: &'a ViewFile,
    row: &'a impl Row,
    column: usize,
    reader: &Reader,
    scratch: &'a mut Vec<u8>,
) -> Result<Option<Key<'a>>, Bad> {
    match file.fields[column] {
        Some(field) => row.key(field, reader, scratch),
        None => file.given[column].as_ref().map(|v| Key::parse(reader, v.as_bytes())).transpose(),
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
        let (mut scratch, mut headers) = (vec![], Headers::default());
        let mut built = out.rows();
        let keeps = built.keeps_rejected();
        work.rows(&pieces, |file, part, row| {
            let chosen = (!all).then_some(&columns[..]);
            let this = (file, part, row);
            if let Some(wrong) = row.wrong(all) {
                let keep = keeps.then_some(&mut headers);
                return built.reject_row(work.reject(this, wrong, chosen, keep)?);
            }
            let mut bad = None;
            if let Some(filter) = &filter {
                match key(file, row, filter.column, filter.reader, &mut scratch) {
                    Ok(key) if filter.keeps(key) => {}
                    Ok(_) => return Ok(()),
                    Err(why) => bad = Some((filter.column, why)),
                }
            }
            if bad.is_none() {
                for (column, builder) in columns.iter().zip(built.columns()) {
                    let reader = &readers[*column];
                    let done = match (file.fields[*column], &file.given[*column]) {
                        (Some(field), _) => row.read(field, reader, &mut scratch, builder),
                        (None, Some(v)) => reader.read(v.as_bytes(), &mut scratch, builder),
                        (None, None) if !reader.nullable => Err(NULL_KEY),
                        (None, None) => {
                            builder.append_null();
                            Ok(())
                        }
                    };
                    if let Err(why) = done {
                        bad = Some((*column, why));
                        break;
                    }
                }
            }
            if bad.is_none() {
                bad = built.missing().map(|c| (columns[c], REQUIRED));
            }
            if let Some((column, why)) = bad {
                let keep = keeps.then_some(&mut headers);
                let why = work.refused(column, why);
                let reject = work.reject(this, why, chosen, keep)?;
                return built.reject_row(reject.column(work.name(column)));
            }
            built.end_row()
        })?;
        built.finish()
    }

    fn finish(&self) -> Result<ReadEnd> {
        Ok(self.end.clone())
    }
}
