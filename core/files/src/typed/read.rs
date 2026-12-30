//! Rows that arrived as Arrow data, on their way to a lane.

use super::{convert, Converted, File, Nanoseconds, Stream};
use crate::cursor::Key;
use crate::open;
use crate::value::{Number, NULL_KEY};
use elver_sdk::arrow::array::*;
use elver_sdk::arrow::compute::{cast, filter_record_batch};
use elver_sdk::arrow::datatypes::*;
use elver_sdk::arrow::record_batch::{RecordBatch, RecordBatchOptions};
use elver_sdk::protocol::{ColumnType, CursorValue, Window};
use elver_sdk::reject::{json_object, json_value};
use elver_sdk::{Error, ErrorClass, LaneWriter, Reject, Result};
use serde_json::Value;
use std::collections::BTreeMap;
use std::sync::Arc;

fn failed(e: impl std::fmt::Display) -> Error {
    Error::fatal(e.to_string())
}

/// The values of a cursor column.
pub struct Keys {
    ty: ColumnType,
    array: ArrayRef,
}

impl Keys {
    /// `array` is what the lane carries.
    pub fn new(ty: &ColumnType, array: &ArrayRef) -> Result<Self> {
        let array = match ty {
            ColumnType::Decimal { .. } => cast(array, &DataType::Utf8).map_err(failed)?,
            ColumnType::Int16 | ColumnType::Int32 => {
                cast(array, &DataType::Int64).map_err(failed)?
            }
            _ => array.clone(),
        };
        Ok(Self { ty: ty.clone(), array })
    }

    /// `None` if it is null.
    pub fn get(&self, i: usize) -> Result<Option<Key<'_>>> {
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

/// Rows as the lanes carry them, before any are left out.
pub struct Found<'a> {
    /// Of the file.
    name: &'a str,
    /// The number of the first row in its file, from 0.
    first: u64,
    /// Of every row, if some between them are left out.
    numbers: Option<Vec<u64>>,
    rows: usize,
    columns: Vec<ArrayRef>,
    /// What the file has for each of them, if it has the column.
    raw: Vec<Option<ArrayRef>>,
    /// By row: the column, and why its value cannot be loaded.
    bad: BTreeMap<usize, (usize, &'static str)>,
    /// Columns of the lane that are not of the stream.
    more: Vec<ArrayRef>,
}

impl<M> File<M> {
    /// The columns to decode for `columns` of the stream, in the order of the file.
    pub fn wanted(&self, columns: &[usize]) -> Vec<usize> {
        let mut roots: Vec<usize> = columns.iter().filter_map(|c| self.roots[*c]).collect();
        roots.sort_unstable();
        roots.dedup();
        roots
    }

    /// `batch` has the columns `roots` of this file, whose schema is `from`, and `first` is the
    /// number of its first row. Converts them to `columns` of the stream.
    #[allow(clippy::too_many_arguments)]
    pub fn found<'a>(
        &'a self,
        stream: &Stream<M>,
        columns: &[usize],
        roots: &[usize],
        batch: &RecordBatch,
        from: &Schema,
        first: u64,
        nanoseconds: Nanoseconds,
    ) -> Result<Found<'a>> {
        let mut out = Found {
            name: &self.entry.name,
            first,
            numbers: None,
            rows: batch.num_rows(),
            columns: Vec::with_capacity(columns.len()),
            raw: Vec::with_capacity(columns.len()),
            bad: BTreeMap::new(),
            more: vec![],
        };
        for &column in columns {
            let to = stream.lane.field(column);
            let Some(root) = self.roots[column] else {
                let (rows, ty) = (out.rows, to.data_type());
                let value = self.given[column].as_ref();
                let reader = &stream.readers[column];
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
            let Converted { array, bad } =
                convert(batch.column(at), from.field(root), to.data_type(), nanoseconds)
                    .map_err(|e| e.context(&self.entry.name))?;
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
        Ok(out)
    }
}

impl<'a> Found<'a> {
    /// Rows of a table with `wanted` columns of the stream, as the lanes carry them. `numbers` are
    /// those of the rows in the file `name`, and `more` columns that come after those of the stream.
    pub fn table<F>(
        stream: &open::Stream<F>,
        name: &'a str,
        numbers: Vec<u64>,
        wanted: &[usize],
        columns: Vec<ArrayRef>,
        more: Vec<ArrayRef>,
    ) -> Self {
        let (rows, raw) = (numbers.len(), vec![None; columns.len()]);
        let mut bad = BTreeMap::new();
        for (column, array) in wanted.iter().zip(&columns) {
            let field = stream.lane.field(*column);
            let why = match stream.key.contains(field.name()) {
                true => NULL_KEY,
                // A deleted row has nothing but its key.
                false if field.is_nullable() || !more.is_empty() => continue,
                false => "null, though the table forbids it",
            };
            for row in (0..rows).filter(|i| array.is_null(*i)) {
                bad.entry(row).or_insert((*column, why));
            }
        }
        let numbers = Some(numbers);
        Self { name, first: 0, numbers, rows, columns, raw, bad, more }
    }
}

impl Found<'_> {
    pub fn rows(&self) -> usize {
        self.rows
    }

    /// Raises `max` to the highest value of the first column, whose type is `ty`.
    pub fn highest(
        &self,
        ty: &ColumnType,
        max: &mut Option<CursorValue>,
        nulls: &mut bool,
    ) -> Result<()> {
        let keys = Keys::new(ty, &self.columns[0])?;
        for i in (0..self.rows).filter(|i| !self.bad.contains_key(i)) {
            match keys.get(i)? {
                None => *nulls = true,
                Some(key) => key.raise(max, ty),
            }
        }
        Ok(())
    }

    /// One row, with the file's own value where it has none that a lane can carry.
    fn values(&self, row: usize) -> impl Iterator<Item = Value> + '_ {
        self.columns.iter().zip(&self.raw).map(move |(array, raw)| match raw {
            Some(raw) if array.is_null(row) => json_value(raw, row),
            _ => json_value(array, row),
        })
    }
}

/// Sends the rows that are in the window, with `columns` of the stream, and rejects those that
/// cannot be loaded. `rows` reads the rows, with the columns it is given.
pub fn send<F>(
    stream: &open::Stream<F>,
    columns: Vec<usize>,
    window: Option<&Window>,
    schema: SchemaRef,
    out: &mut LaneWriter,
    rows: impl FnOnce(&[usize], &mut dyn FnMut(Found) -> Result<()>) -> Result<()>,
) -> Result<()> {
    let filter = stream.filter(window)?;
    // The cursor may not be one of the columns asked for. Then it comes last, and is dropped.
    let mut wanted = columns.clone();
    let cursor = filter.as_ref().map(|filter| {
        wanted.iter().position(|c| *c == filter.column).unwrap_or_else(|| {
            wanted.push(filter.column);
            wanted.len() - 1
        })
    });
    rows(&wanted, &mut |mut found| {
        let mut keep = vec![true; found.rows];
        if let (Some(filter), Some(cursor)) = (&filter, cursor) {
            let keys = Keys::new(&filter.reader.ty, &found.columns[cursor])?;
            for (i, keep) in keep.iter_mut().enumerate() {
                // Whether a row with a bad cursor is inside cannot be told.
                let bad = found.bad.get(&i).is_some_and(|(c, _)| *c == filter.column);
                *keep = bad || filter.keeps(keys.get(i)?);
            }
        }
        let mut bad: BTreeMap<_, _> =
            found.bad.iter().map(|(row, (column, why))| (*row, (*column, Some(*why)))).collect();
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
            let name = |column: usize| stream.schema.fields[column].name.as_str();
            let reject = Reject::value(out, name(column), why, || {
                json_object(wanted.iter().map(|c| name(*c)).zip(found.values(row)))
            });
            let at = found.numbers.as_ref().map_or(found.first + row as u64, |n| n[row]) + 1;
            out.reject(reject.of(found.name).at("row", at))?;
        }
        found.columns.truncate(columns.len());
        found.columns.append(&mut found.more);
        let all = keep.iter().all(|k| *k);
        let options = RecordBatchOptions::new().with_row_count(Some(found.rows));
        let batch = if all {
            RecordBatch::try_new_with_options(schema.clone(), found.columns, &options)
        } else {
            // Until the bad rows are gone, there may be nulls where none are allowed.
            let loose = schema.fields().iter().map(|f| f.as_ref().clone().with_nullable(true));
            let loose = Schema::new(loose.collect::<Vec<_>>());
            RecordBatch::try_new_with_options(Arc::new(loose), found.columns, &options)
                .and_then(|b| filter_record_batch(&b, &BooleanArray::from(keep)))
                .and_then(|b| {
                    let options = RecordBatchOptions::new().with_row_count(Some(b.num_rows()));
                    let columns = b.columns().to_vec();
                    RecordBatch::try_new_with_options(schema.clone(), columns, &options)
                })
        };
        let batch = batch.map_err(failed)?;
        if batch.num_rows() > 0 {
            out.send(&batch)?;
        }
        Ok(())
    })
}
