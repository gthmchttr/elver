//! Reading. The end of a file says what is in it, so only the rows that are wanted are read.

use crate::config::{Nanoseconds, ENDINGS};
use crate::convert::{column_type, common, convert, Converted};
use elver_files::cursor::{self, Filter, Key};
use elver_files::list::{given_columns, Entry};
use elver_files::open::{self, Opening, HELD};
use elver_files::settings::Find;
use elver_files::value::{Number, Reader, NULL_KEY};
use elver_sdk::arrow::array::*;
use elver_sdk::arrow::compute::{cast, filter_record_batch};
use elver_sdk::arrow::datatypes::*;
use elver_sdk::arrow::record_batch::{RecordBatch, RecordBatchOptions};
use elver_sdk::convert::to_arrow;
use elver_sdk::protocol::{self, *};
use elver_sdk::reject::{json_object, json_value};
use elver_sdk::{Cancel, LaneWriter, Raw, Reject, Snapshot, Source};
use parquet::arrow::arrow_reader::statistics::StatisticsConverter;
use parquet::arrow::arrow_reader::{
    ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReaderBuilder,
};
use parquet::arrow::ProjectionMask;
use parquet::basic::Type as Physical;
use parquet::errors::ParquetError;
use parquet::file::metadata::PageIndexPolicy;
use parquet::file::reader::{ChunkReader, Length};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashSet};
use std::fs::File;
use std::io::{BufReader, Read};
use std::os::unix::fs::FileExt;
use std::sync::Arc;

const NAME: &str = "Parquet";
/// Smaller pieces are not worth a lane.
const MIN_PIECE: u64 = 1 << 20;
/// About what one batch holds, before anything is known about its compression.
const BATCH_BYTES: u64 = 4 << 20;
const BATCH_ROWS: u64 = 64 << 10;

pub struct Parquet {
    pub find: Find,
    pub nanoseconds: Nanoseconds,
}

/// A file that several lanes read at once. They cannot share a position in it.
struct Shared(Arc<File>, u64);

struct From(Arc<File>, u64);

impl Read for From {
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        let n = self.0.read_at(out, self.1)?;
        self.1 += n as u64;
        Ok(n)
    }
}

impl Length for Shared {
    fn len(&self) -> u64 {
        self.1
    }
}

impl ChunkReader for Shared {
    type T = BufReader<From>;

    fn get_read(&self, start: u64) -> parquet::errors::Result<Self::T> {
        Ok(BufReader::new(From(self.0.clone(), start)))
    }

    fn get_bytes(&self, start: u64, length: usize) -> parquet::errors::Result<bytes::Bytes> {
        let inside = start.checked_add(length as u64).is_some_and(|end| end <= self.1);
        if !inside {
            return Err(ParquetError::EOF("it ends too early".into()));
        }
        let mut out = vec![0; length];
        self.0.read_exact_at(&mut out, start)?;
        Ok(out.into())
    }
}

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

fn look(entry: &Entry, file: &Arc<File>) -> Result<ArrowReaderMetadata> {
    let options = || ArrowReaderOptions::new().with_page_index_policy(PageIndexPolicy::Optional);
    let load = |options| ArrowReaderMetadata::load(&Shared(file.clone(), entry.size), options);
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
    held: Option<Arc<File>>,
    metadata: ArrowReaderMetadata,
    /// For each column of the stream, which one it is here, if any.
    roots: Vec<Option<usize>>,
    /// For those it does not have, what its folders say.
    given: Vec<Option<String>>,
    rows: u64,
}

impl ViewFile {
    fn open(&self) -> Result<Arc<File>> {
        match &self.held {
            Some(file) => Ok(file.clone()),
            None => Ok(Arc::new(self.entry.open()?)),
        }
    }
}

struct ViewStream {
    id: StreamId,
    files: Vec<ViewFile>,
    schema: protocol::Schema,
    /// What the lanes carry of each column.
    lane: SchemaRef,
    readers: Vec<Reader>,
    key: Vec<String>,
    bounds: Option<CursorBounds>,
}

struct View {
    nanoseconds: Nanoseconds,
    cancel: Cancel,
    streams: Vec<ViewStream>,
    end: ReadEnd,
}

impl Parquet {
    /// Looks at all files of a stream and works out its columns. `known` are columns of earlier
    /// reads, which come first.
    fn view(
        &self,
        name: &str,
        entries: Vec<Entry>,
        known: &[protocol::Field],
        only_stream: bool,
        held: &mut usize,
        cancel: &Cancel,
    ) -> Result<ViewStream> {
        let mut fields = known.to_vec();
        let given = given_columns(&entries, true);
        let mut files = vec![];
        for entry in entries {
            cancel.check()?;
            let file = Arc::new(entry.open()?);
            let metadata = look(&entry, &file)?;
            let mut mine = HashSet::new();
            for f in metadata.schema().fields() {
                let at = |e: Error| e.context(&entry.name);
                if !mine.insert(f.name().clone()) {
                    let why = format!("{}: two columns are named {:?}", entry.name, f.name());
                    return Err(schema_error(why));
                }
                let ty = column_type(f, self.nanoseconds).map_err(at)?;
                let Some(old) = fields.iter_mut().find(|o| o.name == *f.name()) else {
                    // Rows of the files before this one have no value for it.
                    let nullable = f.is_nullable() || !files.is_empty() || !known.is_empty();
                    fields.push(protocol::Field::new(f.name(), ty, nullable));
                    continue;
                };
                old.nullable |= f.is_nullable();
                old.ty = match common(&old.ty, &ty) {
                    Some(ty) => ty,
                    None if self.both_times(&old.ty, &ty) => ColumnType::Text,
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
            *held += 1;
            files.push(ViewFile {
                rows: metadata.metadata().file_metadata().num_rows().max(0) as u64,
                held: (*held <= HELD).then_some(file),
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

        let own = self.find.key.one.get(name);
        let key = own.unwrap_or(&self.find.key.all).iter().map(|(k, ())| k.clone());
        let mut key: Vec<String> = key.collect();
        if let Some(k) = key.iter().find(|k| fields.iter().all(|f| f.name != **k)) {
            // Settings for all streams may name columns that only some have.
            if only_stream || own.is_some() {
                let names: Vec<_> = fields.iter().take(20).map(|f| f.name.as_str()).collect();
                let why =
                    format!("stream {name:?} has no column {k:?}; it has {}", names.join(", "));
                return Err(Error::config(why));
            }
            key.clear();
        }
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
        for f in &mut fields {
            f.nullable &= !key.contains(&f.name);
        }
        let reader =
            |f: &protocol::Field| Reader { ty: f.ty.clone(), strict: true, nullable: f.nullable };
        let readers = fields.iter().map(reader).collect();
        let schema = protocol::Schema { fields };
        let id = StreamId { namespace: None, name: name.into() };
        Ok(ViewStream { id, files, lane: to_arrow(&schema), schema, readers, key, bounds: None })
    }

    /// Times that are text only because some files have finer ones.
    fn both_times(&self, a: &ColumnType, b: &ColumnType) -> bool {
        use ColumnType::{Text, Time, Timestamp};
        self.nanoseconds == Nanoseconds::Text
            && matches!((a, b), (Text, Time | Timestamp { .. }) | (Time | Timestamp { .. }, Text))
    }
}

impl Opening for ViewStream {
    fn fields(&self) -> &[protocol::Field] {
        &self.schema.fields
    }
    fn files(&self) -> impl Iterator<Item = (&Entry, u64)> {
        self.files.iter().map(|f| (&f.entry, f.rows))
    }
    fn truncate(&mut self, files: usize) {
        self.files.truncate(files);
    }
}

impl Source for Parquet {
    fn check(&self, _: &Cancel) -> Result<()> {
        let streams = open::streams(&self.find, NAME, &ENDINGS)?;
        streams.values().flatten().take(1).try_for_each(|f| f.open().map(drop))
    }

    fn discover(&self, cancel: &Cancel) -> Result<Vec<StreamInfo>> {
        let streams = open::streams(&self.find, NAME, &ENDINGS)?;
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
            return Err(open::nothing(&self.find, NAME));
        }
        let known: HashSet<_> =
            out.iter().flat_map(|s| &s.schema.fields).map(|f| f.name.as_str()).collect();
        if let Some((c, ())) = self.find.key.all.iter().find(|(c, ())| !known.contains(c.as_str()))
        {
            return Err(Error::config(format!("key names {c:?}, which no stream has")));
        }
        Ok(out)
    }

    fn open(&self, spec: &OpenSpec, cancel: &Cancel) -> Result<Box<dyn Snapshot>> {
        let mut held = 0;
        let (streams, end) = open::open(&self.find, NAME, &ENDINGS, spec, cancel, |stream| {
            if stream.first {
                held = 0;
            }
            self.view(stream.name, stream.entries, stream.known, stream.only, &mut held, cancel)
        })?;
        let (nanoseconds, cancel) = (self.nanoseconds, cancel.clone());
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
            let handle = file.open()?;
            self.piece(file, &handle, (*group, *start, *rows), columns, &mut each)?;
            file.entry.verify(&handle)?;
        }
        Ok(())
    }

    fn piece(
        &self,
        file: &ViewFile,
        handle: &Arc<File>,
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
        let input = Shared(handle.clone(), file.entry.size);
        let reader =
            ParquetRecordBatchReaderBuilder::new_with_metadata(input, file.metadata.clone())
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
            let batch = batch.map_err(|e| named(Error::new(ErrorClass::BadData, e.to_string())))?;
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
        let (nanoseconds, cancel) = (self.nanoseconds, &self.cancel);
        Work { stream: &self.streams[stream], nanoseconds, cancel }
    }

    fn column(&self, stream: usize, name: &str) -> Result<usize> {
        let fields = &self.streams[stream].schema.fields;
        let at = fields.iter().position(|f| f.name == name);
        at.ok_or_else(|| schema_error(format!("there is no column {name:?}")))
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
        let column = self.column(stream, cursor)?;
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
        let found: Vec<_> = std::thread::scope(|scope| {
            let running: Vec<_> = parts.iter().map(|p| scope.spawn(|| find(p))).collect();
            running.into_iter().map(|t| t.join().expect("finding the highest cursor")).collect()
        });
        for part in found {
            let (max, nulls) = part?;
            out.has_nulls |= nulls;
            if let Some(key) = max.as_ref().and_then(Key::from_value) {
                key.raise(&mut out.max, ty);
            }
        }
        Ok(out)
    }

    /// The row groups that may have rows inside the window.
    fn groups(&self, stream: usize, window: Option<&Window>) -> Result<Vec<(usize, usize)>> {
        let s = &self.streams[stream];
        let filter = match window {
            Some(window) => {
                let column = self.column(stream, &window.cursor)?;
                Some(Filter::new(window, column, &s.readers[column])?)
            }
            None => None,
        };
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
        let columns: Vec<usize> = match &spec.columns {
            Some(names) => names.iter().map(|n| self.column(stream, n)).collect::<Result<_>>()?,
            None => (0..s.schema.fields.len()).collect(),
        };
        let groups = self.groups(stream, spec.window.as_ref())?;
        let parts = self.share(stream, &groups, spec.target_partitions);
        let partitions = (0..).zip(parts).map(|(index, pieces)| {
            let (columns, window) = (columns.clone(), spec.window.clone());
            Partition { index, descriptor: json!(Descriptor { pieces, columns, window }) }
        });
        let fields: Vec<_> = columns.iter().map(|c| s.schema.fields[*c].clone()).collect();
        // A key only identifies rows if all of it is there.
        let whole = s.key.iter().all(|k| fields.iter().any(|f| f.name == *k));
        Ok(StreamPlan {
            partitions: partitions.collect(),
            key: if whole { s.key.clone() } else { vec![] },
            schema: protocol::Schema { fields },
            changes: false,
        })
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
        let filter = match &window {
            Some(window) => {
                let column = self.column(stream, &window.cursor)?;
                Some(Filter::new(window, column, &work.stream.readers[column])?)
            }
            None => None,
        };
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
                let mut reject = match why {
                    Some(why) => Reject::new(why).column(name(column)),
                    None => Reject::missing(name(column)),
                };
                if out.keeps_rejected() {
                    let names = wanted.iter().map(|c| name(*c));
                    let bytes = json_object(names.zip(found.values(row))).into();
                    reject = reject.raw(Raw { format: "json", bytes, header: None });
                }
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
