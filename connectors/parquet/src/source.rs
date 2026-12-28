//! Reading. The end of a file says what is in it, so only the rows that are wanted are read.

use crate::config::{Nanoseconds, ENDINGS};
use crate::convert::{column_type, common, convert, Converted};
use crate::input::Input;
use elver_files::cursor::{self, Key};
use elver_files::handle::Handle;
use elver_files::list::{given_columns, Entry};
use elver_files::open::{self, Looked as _, HELD};
use elver_files::settings::Reading;
use elver_files::value::{Number, Reader, NULL_KEY};
use elver_sdk::arrow::array::*;
use elver_sdk::arrow::compute::{cast, filter_record_batch};
use elver_sdk::arrow::datatypes::*;
use elver_sdk::arrow::record_batch::{RecordBatch, RecordBatchOptions};
use elver_sdk::protocol::{self, *};
use elver_sdk::reject::{json_object, json_value};
use elver_sdk::{ByStream, Cancel, LaneWriter, Reject, Snapshot, Source};
use parquet::arrow::arrow_reader::statistics::StatisticsConverter;
use parquet::arrow::arrow_reader::{
    ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReaderBuilder,
};
use parquet::arrow::ProjectionMask;
use parquet::basic::Type as Physical;
use parquet::errors::ParquetError;
use parquet::file::metadata::PageIndexPolicy;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashSet};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::Arc;

const NAME: &str = "Parquet";
/// Smaller pieces are not worth a lane.
const MIN_PIECE: u64 = 1 << 20;
/// About what one batch holds, before anything is known about its compression.
const BATCH_BYTES: u64 = 4 << 20;
const BATCH_ROWS: u64 = 64 << 10;

pub struct Parquet(pub ByStream<Reading<Nanoseconds>>);

/// What the library cannot read is not a good Parquet file, unless the system says otherwise.
fn broken(e: ParquetError) -> Error {
    match e {
        ParquetError::External(_) => crate::failed(e),
        other => Error::new(ErrorClass::BadData, other.to_string()),
    }
}

fn arrow_failed(e: impl std::fmt::Display) -> Error {
    Error::fatal(e.to_string())
}

fn schema_error(why: String) -> Error {
    Error::new(ErrorClass::Schema, why)
}

fn look(entry: &Entry, file: &Handle) -> Result<ArrowReaderMetadata> {
    file.in_parts("Parquet")?;
    let input = Input::look(file.clone(), file.size(entry.size));
    input.fetch()?;
    let options = || ArrowReaderOptions::new().with_page_index_policy(PageIndexPolicy::Optional);
    let load = |options| ArrowReaderMetadata::load(&input, options);
    let found = load(options()).map_err(|e| broken(e).context(&entry.name))?;
    // Old programs have times that nanoseconds cannot hold in this type.
    let roots = found.parquet_schema().root_schema().get_fields();
    let old = |i: usize| roots[i].is_primitive() && roots[i].get_physical_type() == Physical::INT96;
    if !(0..roots.len()).any(old) {
        return Ok(found);
    }
    let fields = found.schema().fields().iter().enumerate().map(|(i, f)| match f.data_type() {
        DataType::Timestamp(_, zone) if old(i) => {
            let ty = DataType::Timestamp(TimeUnit::Microsecond, zone.clone());
            f.as_ref().clone().with_data_type(ty)
        }
        _ => f.as_ref().clone(),
    });
    let schema = Arc::new(elver_sdk::arrow::datatypes::Schema::new(fields.collect::<Vec<_>>()));
    load(options().with_schema(schema)).map_err(|e| broken(e).context(&entry.name))
}

/// A file of an open view.
struct ViewFile {
    entry: Entry,
    held: Option<Handle>,
    metadata: ArrowReaderMetadata,
    /// For each column of the stream, which one it is here, if any.
    roots: Vec<Option<usize>>,
    /// For those it does not have, what its folders say.
    given: Vec<Option<String>>,
    rows: u64,
}

type ViewStream = open::Stream<ViewFile>;

struct View {
    /// Of each stream.
    nanoseconds: Vec<Nanoseconds>,
    cancel: Cancel,
    streams: Vec<ViewStream>,
    end: ReadEnd,
}

impl Parquet {
    /// Looks at all files of a stream and works out its columns. `known` are columns of earlier
    /// reads, which come first.
    fn view(
        Reading { find, format: nanoseconds }: &Reading<Nanoseconds>,
        mut stream: open::Wanted<'_>,
        held: &AtomicUsize,
        cancel: &Cancel,
    ) -> Result<ViewStream> {
        let entries = std::mem::take(&mut stream.entries);
        let (name, known) = (stream.name, stream.known);
        let mut fields = known.to_vec();
        let given = given_columns(&entries, true);
        let mut files = vec![];
        let looked = open::each(find, &entries, |entry| {
            cancel.check()?;
            let file = entry.open(cancel)?;
            let metadata = look(entry, &file)?;
            let open = held.fetch_add(1, Relaxed) + 1;
            Ok((file.worth_keeping(open, HELD).then_some(file), metadata))
        })?;
        for (entry, (held, metadata)) in entries.into_iter().zip(looked) {
            // GeoParquet files say which column holds geometries. They load as binary all the
            // same, but what the file claims is checked, so a broken claim is not passed on.
            if let Some(geo) = metadata
                .metadata()
                .file_metadata()
                .key_value_metadata()
                .into_iter()
                .flatten()
                .find(|held| held.key == "geo")
                .and_then(|held| held.value.as_deref())
            {
                let binary = |ty: &DataType| {
                    matches!(
                        ty,
                        DataType::Binary
                            | DataType::LargeBinary
                            | DataType::BinaryView
                            | DataType::FixedSizeBinary(_)
                    )
                };
                let columns: Vec<(&str, bool)> = metadata
                    .schema()
                    .fields()
                    .iter()
                    .map(|f| (f.name().as_str(), binary(f.data_type())))
                    .collect();
                crate::geo::check(geo, &columns)
                    .map_err(|why| schema_error(why).context(&entry.name))?;
            }
            let mut mine = HashSet::new();
            for f in metadata.schema().fields() {
                let at = |e: Error| e.context(&entry.name);
                if !mine.insert(f.name().clone()) {
                    let why = format!("{}: two columns are named {:?}", entry.name, f.name());
                    return Err(schema_error(why));
                }
                let ty = column_type(f, *nanoseconds).map_err(at)?;
                let Some(old) = fields.iter_mut().find(|o| o.name == *f.name()) else {
                    // Rows of the files before this one have no value for it.
                    let nullable = f.is_nullable() || !files.is_empty() || !known.is_empty();
                    fields.push(protocol::Field::new(f.name(), ty, nullable));
                    continue;
                };
                old.nullable |= f.is_nullable();
                old.ty = match common(&old.ty, &ty) {
                    Some(ty) => ty,
                    None if both_times(*nanoseconds, &old.ty, &ty) => ColumnType::Text,
                    None => {
                        let why = format!(
                            "{}: column {:?} is {ty:?}, but {:?} in the files before it",
                            entry.name, old.name, old.ty
                        );
                        return Err(schema_error(why));
                    }
                };
            }
            fields.iter_mut().filter(|f| !mine.contains(&f.name)).for_each(|f| f.nullable = true);
            files.push(ViewFile {
                rows: metadata.metadata().file_metadata().num_rows().max(0) as u64,
                held,
                entry,
                metadata,
                roots: vec![],
                given: vec![],
            });
        }
        for (name, ty) in given {
            if fields.iter().all(|f| f.name != name) {
                fields.push(protocol::Field::new(name, ty, true));
            }
        }
        if fields.is_empty() {
            let why = format!("stream {name:?} has no columns, or there are no files");
            return Err(schema_error(why));
        }

        let names: Vec<_> = fields.iter().map(|f| f.name.as_str()).collect();
        let key = open::key(find, &stream, std::iter::empty(), &names)?;
        for file in &mut files {
            let here = file.metadata.schema().fields();
            let find = |name: &str| here.iter().position(|f| f.name() == name);
            file.roots = fields.iter().map(|f| find(&f.name)).collect();
            file.given = fields.iter().map(|f| file.entry.given(&f.name)).collect();
            let missing = |k: &&String| find(k).is_none() && file.entry.given(k).is_none();
            if let Some(k) = key.iter().find(missing) {
                return Err(schema_error(format!("{}: no key column {k:?}", file.entry.name)));
            }
        }
        let columns = fields.into_iter().map(|f| {
            let nullable = f.nullable && !key.contains(&f.name);
            (f.name, Reader { ty: f.ty, strict: true, nullable })
        });
        Ok(open::Stream::new(name, files, columns.collect(), key))
    }
}

/// Times that are text only because some files have finer ones.
fn both_times(nanoseconds: Nanoseconds, a: &ColumnType, b: &ColumnType) -> bool {
    use ColumnType::{Text, Time, Timestamp};
    nanoseconds == Nanoseconds::Text
        && matches!((a, b), (Text, Time | Timestamp { .. }) | (Time | Timestamp { .. }, Text))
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

impl Source for Parquet {
    fn check(&self, cancel: &Cancel) -> Result<()> {
        let streams = open::streams(&self.0, NAME, &ENDINGS, cancel)?;
        streams.values().flatten().take(1).try_for_each(|f| f.check(cancel))
    }

    fn discover(&self, cancel: &Cancel) -> Result<Vec<StreamInfo>> {
        open::discover(&self.0, NAME, &ENDINGS, cancel, |stream, read| {
            Self::view(read, stream, &HELD.into(), cancel)
        })
    }

    fn open(&self, spec: &OpenSpec, cancel: &Cancel) -> Result<Box<dyn Snapshot>> {
        let held = AtomicUsize::new(0);
        let (streams, end) = open::open(&self.0, NAME, &ENDINGS, spec, cancel, |stream, read| {
            if stream.first {
                held.store(0, Relaxed);
            }
            Self::view(read, stream, &held, cancel)
        })?;
        let format = |s: &ViewStream| Ok(self.0.of(&s.id)?.format);
        let nanoseconds = streams.iter().map(format).collect::<Result<_>>()?;
        let cancel = cancel.clone();
        let mut view = View { nanoseconds, cancel, streams, end };
        for (i, open) in spec.streams.iter().enumerate() {
            if let Some(cursor) = &open.cursor {
                view.streams[i].bounds = Some(view.find_bounds(i, cursor)?);
            }
        }
        Ok(Box::new(view))
    }
}

/// Rows of a row group: file, group, first row, how many.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
struct Piece(usize, usize, u64, u64);

#[derive(Serialize, Deserialize)]
struct Descriptor {
    pieces: Vec<Piece>,
    columns: Vec<usize>,
    window: Option<Window>,
}

/// The values of a cursor column.
struct Keys {
    ty: ColumnType,
    array: ArrayRef,
}

impl Keys {
    /// `array` is what the lane carries.
    fn new(ty: &ColumnType, array: &ArrayRef) -> Result<Self> {
        let array = match ty {
            ColumnType::Decimal { .. } => cast(array, &DataType::Utf8).map_err(arrow_failed)?,
            ColumnType::Int16 | ColumnType::Int32 => {
                cast(array, &DataType::Int64).map_err(arrow_failed)?
            }
            _ => array.clone(),
        };
        Ok(Self { ty: ty.clone(), array })
    }

    /// `None` if it is null.
    fn get(&self, i: usize) -> Result<Option<Key<'_>>> {
        let a = &self.array;
        if a.is_null(i) {
            return Ok(None);
        }
        Ok(Some(match &self.ty {
            ColumnType::Date => Key::Int(a.as_primitive::<Date32Type>().value(i).into()),
            ColumnType::Timestamp { .. } => {
                Key::Int(a.as_primitive::<TimestampMicrosecondType>().value(i))
            }
            ColumnType::Text => Key::Text(a.as_string::<i32>().value(i)),
            ColumnType::Decimal { .. } | ColumnType::NumericText => {
                let text = a.as_string::<i32>().value(i);
                let number = Number::parse(text.as_bytes());
                Key::Number(number.ok_or_else(|| {
                    let why = "a value is not a number, so this column cannot be a cursor";
                    Error::new(ErrorClass::BadData, why)
                })?)
            }
            _ => Key::Int(a.as_primitive::<Int64Type>().value(i)),
        }))
    }
}

/// What a file says about one column in each row group.
struct Statistics {
    /// Null where nothing is known, or no value is there.
    min: Keys,
    max: Keys,
    /// The highest value itself, not only something above it.
    exact: Vec<bool>,
    nulls: Vec<Option<u64>>,
}

/// How rows of one stream are read.
struct Work<'a> {
    stream: &'a ViewStream,
    nanoseconds: Nanoseconds,
    cancel: &'a Cancel,
}

/// Rows as the lanes carry them, before any are left out.
struct Found<'a> {
    file: &'a ViewFile,
    /// The number of the first row in its file, from 0.
    first: u64,
    rows: usize,
    columns: Vec<ArrayRef>,
    /// What the file has for each of them, if it has the column.
    raw: Vec<Option<ArrayRef>>,
    /// By row: the column, and why its value cannot be loaded.
    bad: BTreeMap<usize, (usize, &'static str)>,
}

impl Found<'_> {
    /// One row, with the file's own value where it has none that a lane can carry.
    fn values(&self, row: usize) -> impl Iterator<Item = Value> + '_ {
        self.columns.iter().zip(&self.raw).map(move |(array, raw)| match raw {
            Some(raw) if array.is_null(row) => json_value(raw, row),
            _ => json_value(array, row),
        })
    }
}

impl Work<'_> {
    /// Calls `each` for all rows of the pieces, with the values of `columns`.
    fn rows(
        &self,
        pieces: &[Piece],
        columns: &[usize],
        mut each: impl FnMut(Found) -> Result<()>,
    ) -> Result<()> {
        for Piece(file, group, start, rows) in pieces {
            let file = &self.stream.files[*file];
            let handle = file.open(self.cancel)?;
            self.piece(file, &handle, (*group, *start, *rows), columns, &mut each)?;
            file.entry.verify(&handle)?;
        }
        Ok(())
    }

    fn piece(
        &self,
        file: &ViewFile,
        handle: &Handle,
        (group, start, rows): (usize, u64, u64),
        columns: &[usize],
        each: &mut impl FnMut(Found) -> Result<()>,
    ) -> Result<()> {
        let named = |e: Error| e.context(&file.entry.name);
        let mut roots: Vec<usize> = columns.iter().filter_map(|c| file.roots[*c]).collect();
        roots.sort_unstable();
        roots.dedup();
        let groups = file.metadata.metadata().row_groups();
        let before: i64 = groups[..group].iter().map(|g| g.num_rows()).sum();
        let mut first = before as u64 + start;

        let mask = ProjectionMask::roots(file.metadata.parquet_schema(), roots.iter().copied());
        let bytes: i64 = groups[group].columns().iter().map(|c| c.uncompressed_size()).sum();
        let per_row = (bytes.max(0) as u64 / (groups[group].num_rows().max(1) as u64)).max(1);
        let batch = (BATCH_BYTES / per_row).clamp(1, BATCH_ROWS);
        let schema = file.metadata.parquet_schema();
        let leaves = (0..schema.num_columns())
            .filter(|leaf| roots.contains(&schema.get_column_root_idx(*leaf)));
        let metadata = file.metadata.metadata();
        let size = handle.size(file.entry.size);
        let input = Input::rows(handle.clone(), size, metadata, group, leaves, start..start + rows);
        input.fetch().map_err(named)?;
        let reader = ParquetRecordBatchReaderBuilder::new_with_metadata(
            input.clone(),
            file.metadata.clone(),
        )
        .with_projection(mask)
        .with_row_groups(vec![group])
        .with_offset(start as usize)
        .with_limit(rows as usize)
        .with_batch_size(batch as usize)
        .build()
        .map_err(|e| named(broken(e)))?;
        let mut left = rows;
        for batch in reader {
            self.cancel.check()?;
            let batch = batch.map_err(|e| {
                let bad = || Error::new(ErrorClass::BadData, e.to_string());
                named(input.failed().unwrap_or_else(bad))
            })?;
            let mut out = Found {
                file,
                first,
                rows: batch.num_rows(),
                columns: Vec::with_capacity(columns.len()),
                raw: Vec::with_capacity(columns.len()),
                bad: BTreeMap::new(),
            };
            for &column in columns {
                let to = self.stream.lane.field(column);
                let Some(root) = file.roots[column] else {
                    let (rows, ty) = (out.rows, to.data_type());
                    let value = file.given[column].as_ref();
                    let reader = &self.stream.readers[column];
                    let array = match value.map(|v| reader.repeat(v, rows, ty)) {
                        Some(Ok(array)) => array,
                        Some(Err(why)) => {
                            (0..rows).for_each(|r| _ = out.bad.entry(r).or_insert((column, why)));
                            new_null_array(ty, rows)
                        }
                        None => new_null_array(ty, rows),
                    };
                    out.columns.push(array);
                    out.raw.push(None);
                    continue;
                };
                let at = roots.partition_point(|r| *r < root);
                let from = file.metadata.schema().field(root);
                let Converted { array, bad } =
                    convert(batch.column(at), from, to.data_type(), self.nanoseconds)
                        .map_err(named)?;
                for (row, why) in bad {
                    out.bad.entry(row).or_insert((column, why));
                }
                if !to.is_nullable() && array.null_count() > 0 {
                    for row in (0..out.rows).filter(|i| array.is_null(*i)) {
                        out.bad.entry(row).or_insert((column, NULL_KEY));
                    }
                }
                out.columns.push(array);
                out.raw.push(Some(batch.column(at).clone()));
            }
            first += out.rows as u64;
            left = left.saturating_sub(out.rows as u64);
            each(out)?;
        }
        if left > 0 {
            let why = format!("{left} rows are missing in row group {group}");
            return Err(named(Error::new(ErrorClass::BadData, why)));
        }
        Ok(())
    }

    /// All rows have the value that the folder of the file is named after.
    fn told(&self, file: &ViewFile, column: usize) -> Result<Option<Statistics>> {
        let Some(value) = &file.given[column] else { return Ok(None) };
        let groups = file.metadata.metadata().num_row_groups();
        let (reader, lane) = (&self.stream.readers[column], self.stream.lane.field(column));
        // One that does not fit is reported when it is read.
        let Ok(array) = reader.repeat(value, groups, lane.data_type()) else { return Ok(None) };
        let keys = || Keys::new(&reader.ty, &array);
        let (exact, nulls) = (vec![true; groups], vec![Some(0); groups]);
        Ok(Some(Statistics { min: keys()?, max: keys()?, exact, nulls }))
    }

    /// `None` if they cannot be trusted or compared.
    fn statistics(&self, file: &ViewFile, column: usize) -> Result<Option<Statistics>> {
        let Some(root) = file.roots[column] else { return self.told(file, column) };
        let field = file.metadata.schema().field(root);
        let plain = match field.data_type() {
            DataType::Dictionary(_, values) => values.as_ref(),
            other => other,
        };
        let ty = &self.stream.readers[column].ty;
        let text = matches!(plain, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View);
        // Text is not in the order of the numbers in it, nor are times in that of their text.
        let ordered = match ty {
            ColumnType::Text => text,
            _ => !text,
        };
        let descr = file.metadata.parquet_schema();
        if !ordered || !descr.root_schema().get_fields()[root].is_primitive() {
            return Ok(None);
        }
        let leaf = (0..descr.num_columns()).find(|i| descr.get_column_root_idx(*i) == root);
        let Some(leaf) = leaf else { return Ok(None) };
        let groups = file.metadata.metadata().row_groups();
        let of = |g: usize| groups[g].column(leaf).statistics();
        // Those of old programs may be in the wrong order. Without any value, all look like that.
        let old = |s: &parquet::file::statistics::Statistics| {
            s.is_min_max_deprecated()
                && (s.min_bytes_opt().is_some() || s.max_bytes_opt().is_some())
        };
        if descr.column(leaf).physical_type() == Physical::INT96
            || (0..groups.len()).any(|g| of(g).is_some_and(old))
        {
            return Ok(None);
        }
        let converter = StatisticsConverter::try_new(field.name(), file.metadata.schema(), descr);
        let lane = self.stream.lane.field(column).data_type();
        let keys = |array: ArrayRef| {
            // One that cannot be loaded is null, which is no statement.
            Keys::new(ty, &convert(&array, field, lane, self.nanoseconds)?.array)
        };
        let Ok(converter) = converter else { return Ok(None) };
        let (Ok(min), Ok(max)) =
            (converter.row_group_mins(groups), converter.row_group_maxes(groups))
        else {
            return Ok(None);
        };
        Ok(Some(Statistics {
            min: keys(min)?,
            max: keys(max)?,
            exact: (0..groups.len())
                .map(|g| !text || of(g).is_some_and(|s| s.max_is_exact()))
                .collect(),
            nulls: (0..groups.len()).map(|g| of(g).and_then(|s| s.null_count_opt())).collect(),
        }))
    }
}

impl View {
    fn work(&self, stream: usize) -> Work<'_> {
        let (nanoseconds, cancel) = (self.nanoseconds[stream], &self.cancel);
        Work { stream: &self.streams[stream], nanoseconds, cancel }
    }

    /// Divides row groups into at most `lanes` lists of similar size.
    fn share(&self, stream: usize, groups: &[(usize, usize)], lanes: u32) -> Vec<Vec<Piece>> {
        let files = &self.streams[stream].files;
        let lanes = u64::from(lanes.max(1));
        let group = |f: usize, g: usize| {
            let group = files[f].metadata.metadata().row_group(g);
            (group.compressed_size().max(0) as u64, group.num_rows().max(0) as u64)
        };
        let total: u64 = groups.iter().map(|(f, g)| group(*f, *g).0).sum();
        let size = total.div_ceil(lanes).max(MIN_PIECE);
        let mut pieces = vec![];
        for (f, g) in groups {
            let (bytes, rows) = group(*f, *g);
            // A row group larger than the share of a lane is cut between rows.
            let n = bytes.div_ceil(size).clamp(1, lanes).min(rows.max(1));
            for i in 0..n {
                let (start, end) = (rows * i / n, rows * (i + 1) / n);
                pieces.push((bytes / n, Piece(*f, *g, start, end - start)));
            }
        }
        open::share(pieces, lanes as usize)
    }

    /// Reads only those row groups whose statistics do not tell.
    fn find_bounds(&self, stream: usize, cursor: &str) -> Result<CursorBounds> {
        let column = self.streams[stream].column(cursor)?;
        let work = self.work(stream);
        let ty = &work.stream.readers[column].ty;
        cursor::usable(ty).map_err(|e| e.context(format!("column {cursor:?}")))?;
        let mut out = CursorBounds { max: None, unique: false, has_nulls: false };
        let mut unknown = vec![];
        for (f, file) in work.stream.files.iter().enumerate() {
            let groups = file.metadata.metadata().row_groups();
            if file.roots[column].is_none() && file.given[column].is_none() {
                out.has_nulls |= file.rows > 0;
                continue;
            }
            let statistics = work.statistics(file, column)?;
            for (g, group) in groups.iter().enumerate() {
                let rows = group.num_rows().max(0) as u64;
                let told = match &statistics {
                    _ if rows == 0 => true,
                    None => false,
                    Some(s) => match (s.max.get(g)?, s.nulls[g]) {
                        (Some(max), Some(nulls)) if s.exact[g] => {
                            max.raise(&mut out.max, ty);
                            out.has_nulls |= nulls > 0;
                            true
                        }
                        (None, Some(nulls)) if nulls == rows => {
                            out.has_nulls = true;
                            true
                        }
                        _ => false,
                    },
                };
                if !told {
                    unknown.push((f, g));
                }
            }
        }
        if unknown.is_empty() {
            return Ok(out);
        }
        let threads = std::thread::available_parallelism().map_or(2, usize::from);
        let parts = self.share(stream, &unknown, threads as u32);
        let find = |pieces: &[Piece]| -> Result<(Option<CursorValue>, bool)> {
            let (mut max, mut nulls) = (None, false);
            work.rows(pieces, &[column], |found| {
                let keys = Keys::new(ty, &found.columns[0])?;
                for i in (0..found.rows).filter(|i| !found.bad.contains_key(i)) {
                    match keys.get(i)? {
                        None => nulls = true,
                        Some(key) => key.raise(&mut max, ty),
                    }
                }
                Ok(())
            })?;
            Ok((max, nulls))
        };
        let read = cursor::highest(&parts, ty, |p| find(p))?;
        out.has_nulls |= read.has_nulls;
        if let Some(key) = read.max.as_ref().and_then(Key::from_value) {
            key.raise(&mut out.max, ty);
        }
        Ok(out)
    }

    /// The row groups that may have rows inside the window.
    fn groups(&self, stream: usize, window: Option<&Window>) -> Result<Vec<(usize, usize)>> {
        let s = &self.streams[stream];
        let filter = s.filter(window)?;
        let mut out = vec![];
        for (f, file) in s.files.iter().enumerate() {
            let groups = file.metadata.metadata().row_groups();
            let statistics = match &filter {
                Some(filter) => self.work(stream).statistics(file, filter.column)?,
                None => None,
            };
            for (g, group) in groups.iter().enumerate() {
                let inside = match (&filter, &statistics) {
                    (Some(filter), Some(s)) => match (s.min.get(g)?, s.max.get(g)?) {
                        (Some(min), Some(max)) => {
                            filter.reaches(min, max)
                                || (filter.keeps_nulls() && s.nulls[g] != Some(0))
                        }
                        _ => true,
                    },
                    _ => true,
                };
                if inside && group.num_rows() > 0 {
                    out.push((f, g));
                }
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
        let columns = s.chosen(spec)?;
        let groups = self.groups(stream, spec.window.as_ref())?;
        let parts = self.share(stream, &groups, spec.target_partitions);
        let descriptor = |pieces| {
            let (columns, window) = (columns.clone(), spec.window.clone());
            json!(Descriptor { pieces, columns, window })
        };
        Ok(s.plan(&columns, parts.into_iter().map(descriptor)))
    }

    fn read(
        &self,
        stream: usize,
        partition: &Partition,
        schema: SchemaRef,
        out: &mut LaneWriter,
        cancel: &Cancel,
    ) -> Result<()> {
        let Descriptor { pieces, columns, window } =
            serde_json::from_value(partition.descriptor.clone())
                .map_err(|_| Error::fatal("not a partition of this connector"))?;
        let work = Work { cancel, ..self.work(stream) };
        let filter = work.stream.filter(window.as_ref())?;
        // The cursor may not be one of the columns asked for. Then it comes last, and is dropped.
        let mut wanted = columns.clone();
        let cursor = filter.as_ref().map(|filter| {
            wanted.iter().position(|c| *c == filter.column).unwrap_or_else(|| {
                wanted.push(filter.column);
                wanted.len() - 1
            })
        });
        work.rows(&pieces, &wanted, |mut found| {
            let mut keep = vec![true; found.rows];
            if let (Some(filter), Some(cursor)) = (&filter, cursor) {
                let keys = Keys::new(&filter.reader.ty, &found.columns[cursor])?;
                for (i, keep) in keep.iter_mut().enumerate() {
                    // Whether a row with a bad cursor is inside cannot be told.
                    let bad = found.bad.get(&i).is_some_and(|(c, _)| *c == filter.column);
                    *keep = bad || filter.keeps(keys.get(i)?);
                }
            }
            let mut bad: BTreeMap<_, _> = found
                .bad
                .iter()
                .map(|(row, (column, why))| (*row, (*column, Some(*why))))
                .collect();
            // Only now, because a null alone does not hide whether the row is inside the window.
            for i in out.required() {
                if found.columns[*i].null_count() > 0 {
                    let nulls = (0..found.rows).filter(|row| found.columns[*i].is_null(*row));
                    for row in nulls {
                        bad.entry(row).or_insert((wanted[*i], None));
                    }
                }
            }
            for (row, (column, why)) in bad {
                if !std::mem::replace(&mut keep[row], false) {
                    continue;
                }
                let name = |column: usize| work.stream.schema.fields[column].name.as_str();
                let reject = Reject::value(out, name(column), why, || {
                    json_object(wanted.iter().map(|c| name(*c)).zip(found.values(row)))
                });
                let at = found.first + row as u64 + 1;
                out.reject(reject.of(&found.file.entry.name).at("row", at))?;
            }
            found.columns.truncate(columns.len());
            let all = keep.iter().all(|k| *k);
            let options = RecordBatchOptions::new().with_row_count(Some(found.rows));
            let batch = if all {
                RecordBatch::try_new_with_options(schema.clone(), found.columns, &options)
            } else {
                // Until the bad rows are gone, there may be nulls where none are allowed.
                let loose = schema.fields().iter().map(|f| f.as_ref().clone().with_nullable(true));
                let loose = elver_sdk::arrow::datatypes::Schema::new(loose.collect::<Vec<_>>());
                RecordBatch::try_new_with_options(Arc::new(loose), found.columns, &options)
                    .and_then(|b| filter_record_batch(&b, &BooleanArray::from(keep)))
                    .and_then(|b| {
                        let options = RecordBatchOptions::new().with_row_count(Some(b.num_rows()));
                        let columns = b.columns().to_vec();
                        RecordBatch::try_new_with_options(schema.clone(), columns, &options)
                    })
            };
            let batch = batch.map_err(arrow_failed)?;
            if batch.num_rows() > 0 {
                out.send(&batch)?;
            }
            Ok(())
        })
    }

    fn finish(&self) -> Result<ReadEnd> {
        Ok(self.end.clone())
    }
}
