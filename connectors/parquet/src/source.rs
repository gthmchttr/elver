//! Reading. The end of a file says what is in it, so only the rows that are wanted are read.

use crate::config::ENDINGS;
use crate::input::Input;
use elver_files::cursor::{self, Key};
use elver_files::handle::Handle;
use elver_files::list::Entry;
use elver_files::open::{self, Looked as _};
use elver_files::typed::{
    self, column_type, convert, send, File, Found, Keys, Nanoseconds, MIN_PIECE,
};
use elver_sdk::arrow::array::*;
use elver_sdk::arrow::datatypes::*;
use elver_sdk::protocol::{self, *};
use elver_sdk::{Cancel, Error, ErrorClass, LaneWriter, Result};
use parquet::arrow::arrow_reader::statistics::StatisticsConverter;
use parquet::arrow::arrow_reader::{
    ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReaderBuilder,
};
use parquet::arrow::ProjectionMask;
use parquet::basic::Type as Physical;
use parquet::errors::ParquetError;
use parquet::file::metadata::PageIndexPolicy;
use serde::{Deserialize, Serialize};
use std::sync::Arc;

/// About what one batch holds, before anything is known about its compression.
const BATCH_BYTES: u64 = 4 << 20;
const BATCH_ROWS: u64 = 64 << 10;

pub struct Parquet;

type Work<'a> = typed::Work<'a, ArrowReaderMetadata>;
type ViewFile = File<ArrowReaderMetadata>;

/// What the library cannot read is not a good Parquet file, unless the system says otherwise.
fn broken(e: ParquetError) -> Error {
    match e {
        ParquetError::External(_) => crate::failed(e),
        other => Error::new(ErrorClass::BadData, other.to_string()),
    }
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

/// Rows of a row group: file, group, first row, how many.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct Piece(usize, usize, u64, u64);

impl typed::Format for Parquet {
    const NAME: &'static str = "Parquet";
    const ENDINGS: &'static [&'static str] = &ENDINGS;
    type Meta = ArrowReaderMetadata;
    type Piece = Piece;

    fn look(
        entry: &Entry,
        file: &Handle,
        _: Nanoseconds,
        _: &Cancel,
    ) -> Result<(ArrowReaderMetadata, u64)> {
        let metadata = look(entry, file)?;
        let rows = metadata.metadata().file_metadata().num_rows().max(0) as u64;
        Ok((metadata, rows))
    }

    fn fields(
        metadata: &ArrowReaderMetadata,
        nanoseconds: Nanoseconds,
    ) -> Result<Vec<protocol::Field>> {
        let fields = metadata.schema().fields().iter().map(|f| {
            let ty = column_type(f, nanoseconds)?;
            Ok(protocol::Field::new(f.name(), ty, f.is_nullable()))
        });
        fields.collect()
    }

    /// Reads only those row groups whose statistics do not tell.
    fn bounds(work: &Work, column: usize) -> Result<CursorBounds> {
        let ty = &work.stream.readers[column].ty;
        let mut out = CursorBounds { max: None, unique: false, has_nulls: false };
        let mut unknown = vec![];
        for (f, file) in work.stream.files.iter().enumerate() {
            let groups = file.meta.metadata().row_groups();
            if file.roots[column].is_none() && file.given[column].is_none() {
                out.has_nulls |= file.rows > 0;
                continue;
            }
            let statistics = statistics(work, file, column)?;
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
        let parts = share(work, &unknown, threads as u32);
        let find = |pieces: &[Piece]| -> Result<(Option<CursorValue>, bool)> {
            let (mut max, mut nulls) = (None, false);
            rows(work, pieces, &[column], |found| found.highest(ty, &mut max, &mut nulls))?;
            Ok((max, nulls))
        };
        let read = cursor::highest(&parts, ty, |p| find(p))?;
        out.has_nulls |= read.has_nulls;
        if let Some(key) = read.max.as_ref().and_then(Key::from_value) {
            key.raise(&mut out.max, ty);
        }
        Ok(out)
    }

    fn pieces(work: &Work, window: Option<&Window>, lanes: u32) -> Result<Vec<Vec<Piece>>> {
        let groups = groups(work, window)?;
        Ok(share(work, &groups, lanes))
    }

    fn read(
        work: &Work,
        pieces: &[Piece],
        columns: Vec<usize>,
        window: Option<&Window>,
        schema: SchemaRef,
        out: &mut LaneWriter,
    ) -> Result<()> {
        send(work.stream, columns, window, schema, out, |wanted, each| {
            rows(work, pieces, wanted, each)
        })
    }
}

/// Calls `each` for all rows of the pieces, with the values of `columns`.
fn rows(
    work: &Work,
    pieces: &[Piece],
    columns: &[usize],
    mut each: impl FnMut(Found) -> Result<()>,
) -> Result<()> {
    for Piece(file, group, start, rows) in pieces {
        let file = &work.stream.files[*file];
        let handle = file.open(work.cancel)?;
        piece(work, file, &handle, (*group, *start, *rows), columns, &mut each)?;
        file.entry.verify(&handle)?;
    }
    Ok(())
}

fn piece(
    work: &Work,
    file: &ViewFile,
    handle: &Handle,
    (group, start, rows): (usize, u64, u64),
    columns: &[usize],
    each: &mut impl FnMut(Found) -> Result<()>,
) -> Result<()> {
    let named = |e: Error| e.context(&file.entry.name);
    let roots = file.wanted(columns);
    let groups = file.meta.metadata().row_groups();
    let before: i64 = groups[..group].iter().map(|g| g.num_rows()).sum();
    let mut first = before as u64 + start;

    let mask = ProjectionMask::roots(file.meta.parquet_schema(), roots.iter().copied());
    let bytes: i64 = groups[group].columns().iter().map(|c| c.uncompressed_size()).sum();
    let per_row = (bytes.max(0) as u64 / (groups[group].num_rows().max(1) as u64)).max(1);
    let batch = (BATCH_BYTES / per_row).clamp(1, BATCH_ROWS);
    let schema = file.meta.parquet_schema();
    let leaves =
        (0..schema.num_columns()).filter(|leaf| roots.contains(&schema.get_column_root_idx(*leaf)));
    let metadata = file.meta.metadata();
    let size = handle.size(file.entry.size);
    let input = Input::rows(handle.clone(), size, metadata, group, leaves, start..start + rows);
    input.fetch().map_err(named)?;
    let reader =
        ParquetRecordBatchReaderBuilder::new_with_metadata(input.clone(), file.meta.clone())
            .with_projection(mask)
            .with_row_groups(vec![group])
            .with_offset(start as usize)
            .with_limit(rows as usize)
            .with_batch_size(batch as usize)
            .build()
            .map_err(|e| named(broken(e)))?;
    let mut left = rows;
    for batch in reader {
        work.cancel.check()?;
        let batch = batch.map_err(|e| {
            let bad = || Error::new(ErrorClass::BadData, e.to_string());
            named(input.failed().unwrap_or_else(bad))
        })?;
        let from = file.meta.schema();
        let out =
            file.found(work.stream, columns, &roots, &batch, from, first, work.nanoseconds)?;
        first += out.rows() as u64;
        left = left.saturating_sub(out.rows() as u64);
        each(out)?;
    }
    if left > 0 {
        let why = format!("{left} rows are missing in row group {group}");
        return Err(named(Error::new(ErrorClass::BadData, why)));
    }
    Ok(())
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

/// All rows have the value that the folder of the file is named after.
fn told(work: &Work, file: &ViewFile, column: usize) -> Result<Option<Statistics>> {
    let Some(value) = &file.given[column] else { return Ok(None) };
    let groups = file.meta.metadata().num_row_groups();
    let (reader, lane) = (&work.stream.readers[column], work.stream.lane.field(column));
    // One that does not fit is reported when it is read.
    let Ok(array) = reader.repeat(value, groups, lane.data_type()) else { return Ok(None) };
    let keys = || Keys::new(&reader.ty, &array);
    let (exact, nulls) = (vec![true; groups], vec![Some(0); groups]);
    Ok(Some(Statistics { min: keys()?, max: keys()?, exact, nulls }))
}

/// `None` if they cannot be trusted or compared.
fn statistics(work: &Work, file: &ViewFile, column: usize) -> Result<Option<Statistics>> {
    let Some(root) = file.roots[column] else { return told(work, file, column) };
    let field = file.meta.schema().field(root);
    let plain = match field.data_type() {
        DataType::Dictionary(_, values) => values.as_ref(),
        other => other,
    };
    let ty = &work.stream.readers[column].ty;
    let text = matches!(plain, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View);
    // Text is not in the order of the numbers in it, nor are times in that of their text.
    let ordered = match ty {
        ColumnType::Text => text,
        _ => !text,
    };
    let descr = file.meta.parquet_schema();
    if !ordered || !descr.root_schema().get_fields()[root].is_primitive() {
        return Ok(None);
    }
    let leaf = (0..descr.num_columns()).find(|i| descr.get_column_root_idx(*i) == root);
    let Some(leaf) = leaf else { return Ok(None) };
    let groups = file.meta.metadata().row_groups();
    let of = |g: usize| groups[g].column(leaf).statistics();
    // Those of old programs may be in the wrong order. Without any value, all look like that.
    let old = |s: &parquet::file::statistics::Statistics| {
        s.is_min_max_deprecated() && (s.min_bytes_opt().is_some() || s.max_bytes_opt().is_some())
    };
    if descr.column(leaf).physical_type() == Physical::INT96
        || (0..groups.len()).any(|g| of(g).is_some_and(old))
    {
        return Ok(None);
    }
    let converter = StatisticsConverter::try_new(field.name(), file.meta.schema(), descr);
    let lane = work.stream.lane.field(column).data_type();
    let keys = |array: ArrayRef| {
        // One that cannot be loaded is null, which is no statement.
        Keys::new(ty, &convert(&array, field, lane, work.nanoseconds)?.array)
    };
    let Ok(converter) = converter else { return Ok(None) };
    let (Ok(min), Ok(max)) = (converter.row_group_mins(groups), converter.row_group_maxes(groups))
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

/// Divides row groups into at most `lanes` lists of similar size.
fn share(work: &Work, groups: &[(usize, usize)], lanes: u32) -> Vec<Vec<Piece>> {
    let files = &work.stream.files;
    let lanes = u64::from(lanes.max(1));
    let group = |f: usize, g: usize| {
        let group = files[f].meta.metadata().row_group(g);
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

/// The row groups that may have rows inside the window.
fn groups(work: &Work, window: Option<&Window>) -> Result<Vec<(usize, usize)>> {
    let s = work.stream;
    let filter = s.filter(window)?;
    let mut out = vec![];
    for (f, file) in s.files.iter().enumerate() {
        let groups = file.meta.metadata().row_groups();
        let statistics = match &filter {
            Some(filter) => statistics(work, file, filter.column)?,
            None => None,
        };
        for (g, group) in groups.iter().enumerate() {
            let inside = match (&filter, &statistics) {
                (Some(filter), Some(s)) => match (s.min.get(g)?, s.max.get(g)?) {
                    (Some(min), Some(max)) => {
                        filter.reaches(min, max) || (filter.keeps_nulls() && s.nulls[g] != Some(0))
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
