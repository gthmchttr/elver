//! Reading: which columns there are, one consistent view of the files, and their rows.

use crate::cursor::{self, Key};
use crate::handle::Handle;
use crate::input::{Compression, Head, Part};
use crate::list::{given_columns, Entry};
use crate::open::{self, Looked as _, HELD};
use crate::settings::Reading;
use crate::value::{Bad, Reader, NULL_KEY, REQUIRED, UTF8};
use elver_sdk::arrow::datatypes::SchemaRef;
use elver_sdk::protocol::*;
use elver_sdk::rows::Column;
use elver_sdk::{ByStream, Cancel, LaneWriter, Raw, Reject, Snapshot, Source};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::{HashMap, HashSet};
use std::ops::Range;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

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
    /// Whether a file says once which columns all its rows have. A method, as one connector
    /// may read several formats chosen by a setting.
    fn has_header(&self) -> bool;
    /// What rows are written in, like `csv`.
    fn raw(&self) -> &'static str;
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
pub trait Guess: Default + Send {
    /// Keeps only what fits the values of both.
    fn join(&mut self, other: &Self);
    fn ty(&self) -> ColumnType;
}

/// A file that was just opened.
pub struct Opened {
    pub entry: Entry,
    pub file: Handle,
    pub compression: Compression,
    /// 0 if it is not known.
    size: u64,
}

impl Opened {
    fn new(entry: Entry, cancel: &Cancel) -> Result<Self> {
        let file = entry.open(cancel)?;
        let size = file.size(entry.size);
        let compression = Compression::of(&file).map_err(|e| e.context(&entry.name))?;
        Ok(Self { entry, file, compression, size })
    }

    /// Where the content ends, if that is known.
    fn end(&self) -> u64 {
        let known = self.compression == Compression::None && self.file.knows_size();
        if known {
            self.size
        } else {
            u64::MAX
        }
    }

    /// Everything after `head`.
    pub fn after(&self, head: Head) -> Part {
        let (size, end) = (self.size, self.end());
        let range = head.bytes.min(end)..end;
        Part::new(&self.entry.name, self.file.clone(), self.compression, range, size, head)
    }

    /// How many rows the file may have, if there are `rows` in the first `bytes`. Never less.
    pub fn estimate(&self, rows: u64, bytes: u64) -> u64 {
        // Compressed text is about a quarter of its size.
        let factor = if self.compression == Compression::None { 1 } else { 4 };
        let all = rows as f64 * (self.size * factor) as f64 / bytes.max(1) as f64;
        rows.max(all as u64)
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
pub struct Files<F>(pub ByStream<Reading<F>>);

/// A file of an open view.
struct ViewFile {
    entry: Entry,
    size: u64,
    held: Option<Handle>,
    compression: Compression,
    head: Head,
    /// Cannot be split.
    whole: bool,
    /// Where it ends, if that is known.
    end: u64,
    /// Fields in every row.
    width: usize,
    /// For each column of the stream, which field it is here, if any.
    fields: Vec<Option<usize>>,
    /// For those it does not have, what its folders say.
    given: Vec<Option<String>>,
    rows: u64,
}

type ViewStream = open::Stream<ViewFile>;

struct View<F> {
    /// Of each stream.
    formats: Vec<F>,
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
        Reading { find: config, format }: &Reading<F>,
        mut stream: open::Wanted<'_>,
        held: &AtomicUsize,
        cancel: &Cancel,
    ) -> Result<ViewStream> {
        let entries = std::mem::take(&mut stream.entries);
        let (name, known) = (stream.name, stream.known);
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
        let looked = open::each(config, &entries, |entry| {
            cancel.check()?;
            let opened = Opened::new(entry.clone(), cancel)?;
            let looked = format.look(&opened, sample, cancel)?;
            let Some(columns) = looked.columns else { return Ok(None) };
            let (end, only_whole) = (opened.end(), opened.file.only_whole());
            let Opened { entry, file, compression, size } = opened;
            let open = held.fetch_add(1, Relaxed) + 1;
            let file = ViewFile {
                entry,
                size,
                held: file.worth_keeping(open, HELD).then_some(file),
                compression,
                head: looked.head,
                whole: looked.whole || compression != Compression::None || only_whole,
                end,
                width: columns.len(),
                fields: vec![],
                given: vec![],
                rows: looked.rows,
            };
            Ok(Some((file, columns)))
        })?;
        for (file, names) in looked.into_iter().flatten() {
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
            files.push(file);
            found.push(mine);
        }
        for (name, _) in &given {
            at.entry(name.clone()).or_insert_with(|| {
                columns.push((name.clone(), F::Guess::default()));
                columns.len() - 1
            });
        }
        let own_types = config.types.one.get(name).into_iter().flatten();
        let own_types =
            own_types.chain(config.types.all.iter().filter(|_| stream.only || config.own_types));
        if !format.has_header() {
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

        let names: Vec<_> = columns.iter().map(|(n, _)| n.as_str()).collect();
        let key = open::key(config, &stream, own_types.map(|(c, _)| c), &names)?;

        for (file, names) in files.iter_mut().zip(&found) {
            file.given = columns.iter().map(|(n, _)| file.entry.given(n)).collect();
            if !format.has_header() {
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
        let columns = columns.into_iter().map(|(name, _)| name).zip(readers).collect();
        Ok(open::Stream::new(name, files, columns, key))
    }
}

impl open::Looked for ViewFile {
    fn entry(&self) -> &Entry {
        &self.entry
    }
    fn rows(&self) -> u64 {
        self.rows
    }
    fn held(&self) -> Option<&Handle> {
        self.held.as_ref()
    }
}

impl<F: Format> Source for Files<F> {
    fn check(&self, cancel: &Cancel) -> Result<()> {
        let streams = open::streams(&self.0, F::NAME, F::ENDINGS, cancel)?;
        streams.values().flatten().take(1).try_for_each(|f| f.check(cancel))
    }

    fn discover(&self, cancel: &Cancel) -> Result<Vec<StreamInfo>> {
        open::discover(&self.0, F::NAME, F::ENDINGS, cancel, |stream, read| {
            Self::view(read, stream, &HELD.into(), cancel)
        })
    }

    fn open(&self, spec: &OpenSpec, cancel: &Cancel) -> Result<Box<dyn Snapshot>> {
        let held = AtomicUsize::new(0);
        let (streams, end) =
            open::open(&self.0, F::NAME, F::ENDINGS, spec, cancel, |stream, read| {
                if stream.first {
                    held.store(0, Relaxed);
                }
                Self::view(read, stream, &held, cancel)
            })?;
        let format = |s: &ViewStream| Ok(self.0.of(&s.id)?.format.clone());
        let formats = streams.iter().map(format).collect::<Result<_>>()?;
        let mut view = View { formats, cancel: cancel.clone(), streams, end };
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
            let handle = file.open(self.cancel)?;
            let ViewFile { entry, compression, head, width, .. } = file;
            let range = *start..*end;
            let part =
                Part::new(&entry.name, handle.clone(), *compression, range, file.size, *head);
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
            let raw = Raw { format: self.format.raw(), bytes: row.raw().into(), header };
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
        Ok(reject(why).raw(Raw {
            format: self.format.raw(),
            bytes: row.pick(&columns).into(),
            header,
        }))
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

impl<F: Format> View<F> {
    fn work(&self, stream: usize) -> Work<'_, F> {
        Work { stream: &self.streams[stream], format: &self.formats[stream], cancel: &self.cancel }
    }

    /// Divides all rows of a stream into at most `lanes` lists of similar size.
    fn pieces(&self, stream: usize, lanes: u32) -> Result<Vec<Vec<Piece>>> {
        let lanes = u64::from(lanes.max(1));
        let files = &self.streams[stream].files;
        let total: u64 = files.iter().map(|f| f.size).sum();
        let size = total.div_ceil(lanes).max(MIN_PIECE);
        let mut pieces = vec![];
        for (i, file) in files.iter().enumerate() {
            if file.whole {
                // A compressed file has more in it than its size.
                pieces.push((file.size, Piece(i, file.head.bytes, file.end)));
                continue;
            }
            let range = file.head.bytes.min(file.size)..file.size;
            let n = (range.end - range.start).div_ceil(size).min(lanes);
            let (entry, compression, size) = (file.entry.clone(), file.compression, file.size);
            let opened = Opened { entry, file: file.open(&self.cancel)?, compression, size };
            let cuts = self.formats[stream].split(&opened, range, n, &self.cancel);
            let cuts = cuts.map_err(|e| e.context(&file.entry.name))?;
            pieces.extend(cuts.into_iter().map(|r| (r.end - r.start, Piece(i, r.start, r.end))));
        }
        Ok(open::share(pieces, lanes as usize))
    }

    /// Files keep no statistics, so this reads all of the cursor column.
    fn find_bounds(&self, stream: usize, cursor: &str) -> Result<CursorBounds> {
        let column = self.streams[stream].column(cursor)?;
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
        cursor::highest(&parts, &reader.ty, |p| find(p))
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
        let columns = s.chosen(spec)?;
        s.filter(spec.window.as_ref())?;
        let all = spec.columns.is_none();
        let descriptor = |pieces| {
            let (columns, window) = (columns.clone(), spec.window.clone());
            json!(Descriptor { pieces, columns, all, window })
        };
        Ok(s.plan(
            &columns,
            self.pieces(stream, spec.target_partitions)?.into_iter().map(descriptor),
        ))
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
        let filter = work.stream.filter(window.as_ref())?;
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
