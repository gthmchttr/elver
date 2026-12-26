//! Building batches row by row.
//!
//! Arrow's typed builders are already the fast path, so this adds only what every row-based source
//! would otherwise repeat: making the right builder for each column, sending a batch once it is
//! large enough, and taking back a row that turned out to be bad halfway.
//!
//! ```no_run
//! # use elver_sdk::{rows::Column, LaneWriter, Result};
//! # fn read(out: &mut LaneWriter, records: Vec<(i64, Option<String>)>) -> Result<()> {
//! let mut rows = out.rows();
//! for (id, name) in records {
//!     let [Column::Int64(ids), Column::Text(names)] = rows.columns() else { unreachable!() };
//!     ids.append_value(id);
//!     names.append_option(name);
//!     rows.end_row()?;
//! }
//! rows.finish()
//! # }
//! ```

use crate::{Error, LaneWriter, Reject, Result};
use arrow::array::*;
use arrow::compute::filter;
use arrow::datatypes::{DataType, SchemaRef};
use std::io::Write;
use std::os::unix::net::UnixStream;
use std::sync::Arc;

const MAX_ROWS: usize = 32_768;
const MAX_BYTES: usize = 4 << 20;

/// One builder per lane type. Matching on it costs a predictable branch, not a virtual call.
pub enum Column {
    Bool(BooleanBuilder),
    Int16(Int16Builder),
    Int32(Int32Builder),
    Int64(Int64Builder),
    Float32(Float32Builder),
    Float64(Float64Builder),
    /// Unscaled values. The scale is in the schema.
    Decimal(Decimal128Builder),
    /// Also numeric text and JSON.
    Text(StringBuilder),
    Binary(BinaryBuilder),
    Date(Date32Builder),
    Time(Time64MicrosecondBuilder),
    Timestamp(TimestampMicrosecondBuilder),
    Uuid(FixedSizeBinaryBuilder),
}

macro_rules! each {
    ($column:expr, $b:ident => $do:expr) => {
        match $column {
            Column::Bool($b) => $do,
            Column::Int16($b) => $do,
            Column::Int32($b) => $do,
            Column::Int64($b) => $do,
            Column::Float32($b) => $do,
            Column::Float64($b) => $do,
            Column::Decimal($b) => $do,
            Column::Text($b) => $do,
            Column::Binary($b) => $do,
            Column::Date($b) => $do,
            Column::Time($b) => $do,
            Column::Timestamp($b) => $do,
            Column::Uuid($b) => $do,
        }
    };
}

impl Column {
    /// An empty one. `ty` must come from a lane schema.
    pub fn of(ty: &DataType) -> Self {
        Self::new(ty, 0, 0)
    }

    /// `ty` comes from a lane schema, so it is always one of these.
    fn new(ty: &DataType, rows: usize, bytes: usize) -> Self {
        match ty {
            DataType::Boolean => Self::Bool(BooleanBuilder::with_capacity(rows)),
            DataType::Int16 => Self::Int16(Int16Builder::with_capacity(rows)),
            DataType::Int32 => Self::Int32(Int32Builder::with_capacity(rows)),
            DataType::Int64 => Self::Int64(Int64Builder::with_capacity(rows)),
            DataType::Float32 => Self::Float32(Float32Builder::with_capacity(rows)),
            DataType::Float64 => Self::Float64(Float64Builder::with_capacity(rows)),
            DataType::Decimal128(..) => {
                Self::Decimal(Decimal128Builder::with_capacity(rows).with_data_type(ty.clone()))
            }
            DataType::Utf8 => Self::Text(StringBuilder::with_capacity(rows, bytes)),
            DataType::Binary => Self::Binary(BinaryBuilder::with_capacity(rows, bytes)),
            DataType::Date32 => Self::Date(Date32Builder::with_capacity(rows)),
            DataType::Time64(_) => Self::Time(Time64MicrosecondBuilder::with_capacity(rows)),
            DataType::Timestamp(..) => Self::Timestamp(
                TimestampMicrosecondBuilder::with_capacity(rows).with_data_type(ty.clone()),
            ),
            DataType::FixedSizeBinary(n) => {
                Self::Uuid(FixedSizeBinaryBuilder::with_capacity(rows, *n))
            }
            other => unreachable!("{other} is not a lane type"),
        }
    }

    pub fn append_null(&mut self) {
        each!(self, b => b.append_null())
    }

    /// The last value appended was a null.
    pub fn ends_in_null(&self) -> bool {
        let last = |valid: Option<&[u8]>, len: usize| {
            valid.is_some_and(|v| len > 0 && v[(len - 1) / 8] >> ((len - 1) % 8) & 1 == 0)
        };
        each!(self, b => last(b.validity_slice(), b.len()))
    }

    fn len(&self) -> usize {
        each!(self, b => b.len())
    }

    /// Only text and binary vary in size.
    fn bytes(&self) -> usize {
        match self {
            Self::Text(b) => b.values_slice().len(),
            Self::Binary(b) => b.values_slice().len(),
            _ => 0,
        }
    }

    /// What was appended so far, which is then gone from here.
    pub fn finish(&mut self) -> ArrayRef {
        each!(self, b => Arc::new(b.finish()))
    }
}

/// Made by [`LaneWriter::rows`]. End with [`finish`](Self::finish): if rows are left unsent, the
/// lane fails rather than lose them.
pub struct Rows<'a, W: Write = UnixStream> {
    out: &'a mut LaneWriter<W>,
    schema: SchemaRef,
    columns: Vec<Column>,
    /// Columns that vary in size.
    varying: Vec<usize>,
    /// Bytes per row of all others.
    fixed: usize,
    rows: usize,
    /// Rejected rows, left out when sending.
    bad: Vec<usize>,
    max_rows: usize,
    max_bytes: usize,
}

impl<'a, W: Write> Rows<'a, W> {
    pub(crate) fn new(schema: SchemaRef, out: &'a mut LaneWriter<W>) -> Self {
        let types = || schema.fields().iter().map(|f| f.data_type());
        let varies = |t: &DataType| matches!(t, DataType::Utf8 | DataType::Binary);
        Self {
            columns: types().map(|t| Column::new(t, 0, 0)).collect(),
            varying: (0..).zip(types()).filter(|(_, t)| varies(t)).map(|(i, _)| i).collect(),
            // Validity bits are ignored. Text has a 4 byte offset.
            fixed: types()
                .map(|t| match t {
                    DataType::FixedSizeBinary(n) => *n as usize,
                    other => other.primitive_width().unwrap_or(4),
                })
                .sum(),
            schema,
            out,
            rows: 0,
            bad: vec![],
            max_rows: MAX_ROWS,
            max_bytes: MAX_BYTES,
        }
    }

    /// Sends a batch when either limit is reached. The last row may go over `bytes`.
    pub fn limits(mut self, rows: usize, bytes: usize) -> Self {
        (self.max_rows, self.max_bytes) = (rows, bytes);
        self
    }

    /// In schema order. Append exactly one value or null to each, then call
    /// [`end_row`](Self::end_row). Check a value before appending it: a builder cannot forget one.
    pub fn columns(&mut self) -> &mut [Column] {
        &mut self.columns
    }

    pub fn end_row(&mut self) -> Result<()> {
        if let Some(column) = self.missing() {
            let reject = Reject::missing(self.schema.field(column).name());
            return self.reject_row(reject);
        }
        self.next_row()
    }

    /// The first column of the current row that needs a value but has none.
    /// [`end_row`](Self::end_row) rejects such a row, but cannot say where it is.
    pub fn missing(&self) -> Option<usize> {
        self.out.required.iter().copied().find(|c| self.columns[*c].ends_in_null())
    }

    /// Whether a rejected row is saved, so that [`Reject::raw`] is of use.
    pub fn keeps_rejected(&self) -> bool {
        self.out.keeps_rejected()
    }

    fn next_row(&mut self) -> Result<()> {
        self.rows += 1;
        let varying: usize = self.varying.iter().map(|i| self.columns[*i].bytes()).sum();
        if self.rows >= self.max_rows || varying + self.rows * self.fixed >= self.max_bytes {
            self.flush()?;
        }
        Ok(())
    }

    /// Drops the current row, whichever of its columns were already appended. Fails if more rows
    /// were rejected than allowed, see [`LaneWriter::reject`].
    pub fn reject_row<'r>(&mut self, why: impl Into<Reject<'r>>) -> Result<()> {
        self.out.reject(why)?;
        for c in &mut self.columns {
            if c.len() == self.rows {
                c.append_null();
            }
        }
        self.bad.push(self.rows);
        self.next_row()
    }

    /// Sends what is left.
    pub fn finish(mut self) -> Result<()> {
        self.flush()
    }

    fn flush(&mut self) -> Result<()> {
        for (c, f) in self.columns.iter().zip(self.schema.fields()) {
            if c.len() != self.rows {
                let (name, got, rows) = (f.name(), c.len(), self.rows);
                return Err(Error::fatal(format!("column {name:?}: {got} values, {rows} rows")));
            }
        }
        let kept = self.rows - self.bad.len();
        if kept > 0 {
            let mut arrays: Vec<ArrayRef> = Vec::with_capacity(self.columns.len());
            for c in &mut self.columns {
                let bytes = c.bytes();
                arrays.push(c.finish());
                // Assume the next batch looks like this one.
                *c = Column::new(arrays[arrays.len() - 1].data_type(), self.rows, bytes);
            }
            let failed = |e| Error::fatal(format!("building a batch: {e}"));
            if !self.bad.is_empty() {
                let mut keep = vec![true; self.rows];
                self.bad.iter().for_each(|i| keep[*i] = false);
                let keep = BooleanArray::from(keep);
                for a in &mut arrays {
                    *a = filter(a, &keep).map_err(failed)?;
                }
            }
            let batch = RecordBatch::try_new(self.schema.clone(), arrays).map_err(failed)?;
            self.out.send(&batch)?;
        } else {
            self.columns.iter_mut().for_each(|c| drop(c.finish()));
        }
        self.rows = 0;
        self.bad.clear();
        Ok(())
    }
}

impl<W: Write> Drop for Rows<'_, W> {
    fn drop(&mut self) {
        // Set back only by success, because after an error the lane is over anyway.
        self.out.lost_rows |= self.rows > 0 || self.columns.iter().any(|c| c.len() > 0);
    }
}

/// Whether a text is one JSON value, for sources that do not check it.
pub fn is_json(text: &str) -> bool {
    serde_json::from_str::<serde::de::IgnoredAny>(text).is_ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::convert::to_arrow;
    use crate::protocol::{lane, ColumnType, Field, Schema};
    use arrow::ipc::reader::StreamReader;

    fn schema() -> SchemaRef {
        let id = Field::new("id", ColumnType::Int64, false);
        to_arrow(&Schema { fields: vec![id, Field::new("v", ColumnType::Text, true)] })
    }

    fn start(bytes: &mut Vec<u8>, max_rejected: u64) -> LaneWriter<&mut Vec<u8>> {
        LaneWriter::start(bytes, "t", schema(), max_rejected, vec![], None).unwrap()
    }

    fn put(rows: &mut Rows<&mut Vec<u8>>, id: i64, v: &str) -> Result<()> {
        let [Column::Int64(ids), Column::Text(vs)] = rows.columns() else { unreachable!() };
        ids.append_value(id);
        vs.append_value(v);
        rows.end_row()
    }

    /// The ids in each batch.
    fn sent(mut bytes: &[u8]) -> Vec<Vec<i64>> {
        lane::read_header(&mut bytes, "t").unwrap();
        let ids = |b: RecordBatch| {
            let ids = b.column(0).as_primitive::<arrow::datatypes::Int64Type>();
            ids.values().to_vec()
        };
        StreamReader::try_new(bytes, None).unwrap().map(|b| ids(b.unwrap())).collect()
    }

    #[test]
    fn batches_end_at_either_limit_and_nothing_is_lost() {
        let mut bytes = vec![];
        let mut out = start(&mut bytes, 0);
        let mut rows = out.rows().limits(3, 100);
        for (id, v) in (0..).zip(["", "", "", "", &"x".repeat(100), "", ""]) {
            put(&mut rows, id, v).unwrap();
        }
        rows.finish().unwrap();
        assert_eq!(out.finish().unwrap().0, 7);
        assert_eq!(sent(&bytes), [vec![0, 1, 2], vec![3, 4], vec![5, 6]]);
    }

    #[test]
    fn a_row_rejected_halfway_disappears() {
        let mut bytes = vec![];
        let mut out = start(&mut bytes, 2);
        let mut rows = out.rows();
        for id in 0..4 {
            if id % 2 == 0 {
                put(&mut rows, id, "good").unwrap();
                continue;
            }
            if id == 3 {
                let Column::Text(v) = &mut rows.columns()[1] else { unreachable!() };
                v.append_value("the id is missing");
            }
            rows.reject_row("bad").unwrap();
        }
        assert!(rows.reject_row("one too many").is_err());
        rows.finish().unwrap();
        assert_eq!(out.finish().unwrap().0, 2);
        assert_eq!(sent(&bytes), [[0, 2]]);
    }

    #[test]
    fn forgotten_rows_and_uneven_columns_fail_the_lane() {
        let mut bytes = vec![];
        let mut out = start(&mut bytes, 0);
        put(&mut out.rows(), 1, "never sent").unwrap();
        assert!(out.finish().is_err());

        let mut bytes = vec![];
        let mut out = start(&mut bytes, 0);
        let mut rows = out.rows();
        rows.columns()[0].append_null();
        assert!(rows.finish().is_err());
        assert!(out.finish().is_err());
    }

    #[test]
    fn every_lane_type_has_a_builder() {
        use ColumnType::*;
        let decimal = Decimal { precision: 12, scale: 2 };
        let utc = |utc| Timestamp { utc };
        let types = [
            Bool,
            Int16,
            Int32,
            Int64,
            Float32,
            Float64,
            decimal,
            NumericText,
            Text,
            Binary,
            Date,
            Time,
            utc(true),
            utc(false),
            Uuid,
            Json,
        ];
        let fields = types.into_iter().enumerate();
        let fields = fields.map(|(i, t)| Field::new(format!("c{i}"), t, true)).collect();
        let mut bytes = vec![];
        let mut out =
            LaneWriter::start(&mut bytes, "t", to_arrow(&Schema { fields }), 0, vec![], None)
                .unwrap();
        // Two batches, because builders are remade after the first.
        let mut rows = out.rows().limits(1, 1 << 20);
        for _ in 0..2 {
            rows.columns().iter_mut().for_each(Column::append_null);
            rows.end_row().unwrap();
        }
        rows.finish().unwrap();
        assert_eq!(out.finish().unwrap().0, 2);
    }
}
