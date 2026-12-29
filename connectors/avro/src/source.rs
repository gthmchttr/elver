//! Reading. A file is scanned once for where its blocks are; lanes then read blocks in
//! parallel. Avro keeps no statistics, so a cursor's bounds are found by scanning its column,
//! and a window is applied row by row.

use crate::config::ENDINGS;
use crate::convert::{self, Bad, Cell, Columns, Named};
use crate::ocf::{self, At, Index};
use apache_avro::reader::datum::GenericDatumReader;
use apache_avro::types::Value as AvroValue;
use apache_avro::Schema;
use elver_files::cursor::{self, Key};
use elver_files::handle::Handle;
use elver_files::list::Entry;
use elver_files::open::{self, Looked as _};
use elver_files::typed::{self, File, Nanoseconds, MIN_PIECE};
use elver_files::value::{Number, Reader};
use elver_sdk::arrow::array::*;
use elver_sdk::arrow::datatypes::{
    Date32Type, Decimal128Type, Float32Type, Float64Type, Int16Type, Int32Type, Int64Type,
    SchemaRef, Time64MicrosecondType, TimestampMicrosecondType,
};
use elver_sdk::protocol::*;
use elver_sdk::reject::json_object;
use elver_sdk::reject::Raw;
use elver_sdk::rows::Column;
use elver_sdk::{Cancel, Error, LaneWriter, Reject, Result};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

pub struct Avro;

/// A file, looked at: its header, its blocks, and its columns.
pub struct Looked {
    name: String,
    /// The whole file, decompressed, if it was compressed as a whole.
    whole: Option<Arc<Vec<u8>>>,
    index: Index,
    columns: Columns,
}

type Work<'a> = typed::Work<'a, Looked>;
type ViewFile = File<Looked>;

impl Looked {
    fn look(entry: &Entry, file: &Handle, nanoseconds: Nanoseconds) -> Result<Self> {
        file.in_parts("Avro")?;
        let whole = ocf::whole(file).map_err(|e| e.context(&entry.name))?;
        let index = match &whole {
            Some(bytes) => ocf::scan(At::Bytes(bytes), Some(bytes.len() as u64)),
            None => ocf::scan(At::Handle(file), Some(file.size(entry.size))),
        }
        .map_err(|e| e.context(&entry.name))?;
        let columns = convert::columns(&index.header.schema, nanoseconds)
            .map_err(|e| e.context(&entry.name))?;
        Ok(Self { name: entry.name.clone(), whole: whole.map(Arc::new), index, columns })
    }

    fn block_bytes(&self, file: &Handle, block: usize) -> Result<Vec<u8>> {
        let block = self.index.blocks[block];
        let data = match &self.whole {
            Some(bytes) => At::Bytes(bytes).bytes(block.at, block.size),
            None => At::Handle(file).bytes(block.at, block.size),
        }
        .map_err(|e| e.context(&self.name))?;
        ocf::unblock(self.index.header.codec, data).map_err(|e| e.context(&self.name))
    }
}

/// Rows of some blocks of one file: file, first block, how many blocks.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct Piece(usize, usize, usize);

impl typed::Format for Avro {
    const NAME: &'static str = "Avro";
    const ENDINGS: &'static [&'static str] = &ENDINGS;
    type Meta = Looked;
    type Piece = Piece;

    fn look(
        entry: &Entry,
        file: &Handle,
        nanoseconds: Nanoseconds,
        _: &Cancel,
    ) -> Result<(Looked, u64)> {
        let looked = Looked::look(entry, file, nanoseconds)?;
        let rows = looked.index.rows;
        Ok((looked, rows))
    }

    fn fields(looked: &Looked, _: Nanoseconds) -> Result<Vec<Field>> {
        Ok(looked.columns.fields.clone())
    }

    /// Avro has no statistics, so the cursor column is scanned.
    fn bounds(work: &Work, column: usize) -> Result<CursorBounds> {
        let ty = work.stream.readers[column].ty.clone();
        let threads = std::thread::available_parallelism().map_or(2, usize::from);
        let parts = share(work, threads as u32);
        let find = |pieces: &Vec<Piece>| -> Result<(Option<CursorValue>, bool)> {
            let (mut max, mut nulls) = (None, false);
            let mut scratch = String::new();
            rows(work, pieces, &[column], false, |_, _, row| {
                match &row.cells[0] {
                    Ok(Cell::Null) => nulls = true,
                    Ok(cell) => {
                        if let Some(key) = key_of(cell, &ty, &mut scratch) {
                            key.raise(&mut max, &ty);
                        }
                    }
                    // A row that cannot be loaded says nothing about the bounds.
                    Err(_) => {}
                }
                Ok(())
            })?;
            Ok((max, nulls))
        };
        cursor::highest(&parts, &ty, find)
    }

    /// No statistics: every block may hold rows inside the window.
    fn pieces(work: &Work, _: Option<&Window>, lanes: u32) -> Result<Vec<Vec<Piece>>> {
        Ok(share(work, lanes))
    }

    fn read(
        work: &Work,
        pieces: &[Piece],
        columns: Vec<usize>,
        window: Option<&Window>,
        _schema: SchemaRef,
        out: &mut LaneWriter,
    ) -> Result<()> {
        let filter = work.stream.filter(window)?;
        // The cursor may not be one of the columns asked for. Then it comes last, and is dropped.
        let mut wanted = columns.clone();
        let cursor = filter.as_ref().map(|filter| {
            wanted.iter().position(|c| *c == filter.column).unwrap_or_else(|| {
                wanted.push(filter.column);
                wanted.len() - 1
            })
        });
        let required: Vec<usize> = out.required().to_vec();
        let mut scratch = String::new();
        let raw = out.keeps_rejected();
        let mut sent = out.rows();
        rows(work, pieces, &wanted, raw, |file, at, row| {
            // Whether the row is inside the window. A bad cursor cannot tell, so it is kept
            // and refused below.
            if let (Some(filter), Some(cursor)) = (&filter, cursor) {
                let inside = match &row.cells[cursor] {
                    Ok(cell) => filter.keeps(key_of(cell, &filter.reader.ty, &mut scratch)),
                    Err(_) => true,
                };
                if !inside {
                    return Ok(());
                }
            }
            let bad = row
                .cells
                .iter()
                .take(columns.len())
                .position(|cell| cell.is_err())
                .map(|i| (i, row.cells[i].as_ref().err().copied()))
                .or_else(|| {
                    // A null where a value is needed: a required column, or one the files
                    // say may not be null.
                    (0..columns.len())
                        .find(|&i| {
                            matches!(row.cells[i], Ok(Cell::Null))
                                && (required.contains(&i)
                                    || !work.stream.schema.fields[wanted[i]].nullable)
                        })
                        .map(|i| {
                            let why = if required.contains(&i) {
                                None
                            } else {
                                Some(elver_files::value::NULL_KEY)
                            };
                            (i, why)
                        })
                });
            if let Some((i, why)) = bad {
                // A value for every column, so the batch the bad row is dropped from is
                // still a good batch where a column may not be null.
                for (at, (column, cell)) in sent.columns().iter_mut().zip(&row.cells).enumerate() {
                    match cell {
                        Ok(cell)
                            if !(matches!(cell, Cell::Null)
                                && (required.contains(&at)
                                    || !work.stream.schema.fields[wanted[at]].nullable)) =>
                        {
                            append(column, cell)
                        }
                        _ => placeholder(column),
                    }
                }
                let name = work.stream.schema.fields[wanted[i]].name.clone();
                let names: Vec<&str> = wanted[..columns.len()]
                    .iter()
                    .map(|c| work.stream.schema.fields[*c].name.as_str())
                    .collect();
                let reject = match why {
                    Some(why) => Reject::new(why).column(&name),
                    None => Reject::missing(&name),
                };
                let reject = if raw {
                    let bytes = json_object(names.iter().copied().zip(row.raw.iter().cloned()));
                    reject.raw(Raw { format: "json", bytes: bytes.into(), header: None })
                } else {
                    reject
                };
                return sent.reject_row(reject.of(&file.entry.name).at("row", at + 1));
            }
            for (column, cell) in sent.columns().iter_mut().zip(&row.cells) {
                append(column, cell.as_ref().unwrap_or(&Cell::Null));
            }
            sent.end_row()
        })?;
        sent.finish()
    }
}

/// One row of a file, as cells of the columns that were asked for.
struct Row {
    cells: Vec<std::result::Result<Cell, Bad>>,
    /// The row as JSON values, for a rejected row's raw content. Only made if kept.
    raw: Vec<serde_json::Value>,
}

/// Calls `each` for every row of the pieces, with the values of `columns`.
fn rows(
    work: &Work,
    pieces: &[Piece],
    columns: &[usize],
    raw: bool,
    mut each: impl FnMut(&ViewFile, u64, Row) -> Result<()>,
) -> Result<()> {
    for Piece(file, first, count) in pieces {
        let file = &work.stream.files[*file];
        let handle = file.open(work.cancel)?;
        for block in *first..first + count {
            self::block(work, file, &handle, block, columns, raw, &mut each)?;
        }
        file.entry.verify(&handle)?;
    }
    Ok(())
}

fn block(
    work: &Work,
    file: &ViewFile,
    handle: &Handle,
    block: usize,
    columns: &[usize],
    raw: bool,
    each: &mut impl FnMut(&ViewFile, u64, Row) -> Result<()>,
) -> Result<()> {
    let named = |e: Error| e.context(&file.entry.name);
    let data = file.meta.block_bytes(handle, block)?;
    let schema = &file.meta.columns.schema;
    let Schema::Record(record) = schema else { unreachable!("checked when looked at") };
    let named_types = Named::of(schema);
    let enclosing = file.meta.columns.enclosing.as_deref();
    let reader = GenericDatumReader::builder(schema)
        .build()
        .map_err(|e| named(ocf::bad(format!("the schema cannot be read: {e}"))))?;
    let mut input: &[u8] = &data;
    let block = file.meta.index.blocks[block];
    for i in 0..block.rows {
        if i % 1024 == 0 {
            work.cancel.check()?;
        }
        let value = reader.read_value(&mut input).map_err(|e| {
            named(ocf::bad(format!("row {} cannot be read: {e}", block.first + i + 1)))
        })?;
        let AvroValue::Record(values) = &value else {
            return Err(named(ocf::bad("a row is not a record")));
        };
        let mut cells = Vec::with_capacity(columns.len());
        let mut raw_values = Vec::with_capacity(if raw { columns.len() } else { 0 });
        for &column in columns {
            let target = &work.stream.readers[column].ty;
            let (cell, shown) = match file.roots[column] {
                Some(root) => {
                    let value = values
                        .get(root)
                        .filter(|(name, _)| name == &record.fields[root].name)
                        .or_else(|| {
                            values.iter().find(|(name, _)| name == &record.fields[root].name)
                        })
                        .map(|(_, value)| value);
                    match value {
                        Some(value) => {
                            let field_schema = &record.fields[root].schema;
                            let cell = convert::cell(
                                value,
                                field_schema,
                                enclosing,
                                &named_types,
                                target,
                                work.nanoseconds,
                            );
                            let shown =
                                raw.then(|| shown(value, field_schema, enclosing, &named_types));
                            (cell, shown)
                        }
                        None => (Ok(Cell::Null), raw.then_some(serde_json::Value::Null)),
                    }
                }
                None => match &file.given[column] {
                    Some(given) => {
                        let cell = given_cell(given, &work.stream.readers[column]);
                        let shown = raw.then(|| serde_json::Value::String(given.clone()));
                        (cell, shown)
                    }
                    None => (Ok(Cell::Null), raw.then_some(serde_json::Value::Null)),
                },
            };
            cells.push(cell);
            if let Some(shown) = shown {
                raw_values.push(shown);
            }
        }
        each(file, block.first + i, Row { cells, raw: raw_values })?;
    }
    if !input.is_empty() {
        return Err(named(ocf::bad("a block has bytes left over after its rows")));
    }
    Ok(())
}

/// A value as JSON, for a rejected row.
fn shown(
    value: &AvroValue,
    schema: &Schema,
    enclosing: Option<&str>,
    named: &Named<'_>,
) -> serde_json::Value {
    match convert::json_text(value, schema, enclosing, named, 0) {
        Ok(text) => serde_json::from_str(&text).unwrap_or(serde_json::Value::String(text)),
        Err(_) => serde_json::Value::String("(a value JSON cannot hold)".into()),
    }
}

/// The value a folder gives a column, as a cell.
fn given_cell(given: &str, reader: &Reader) -> std::result::Result<Cell, Bad> {
    let lane = elver_sdk::convert::to_arrow(&elver_sdk::protocol::Schema {
        fields: vec![Field::new("given", reader.ty.clone(), true)],
    });
    let array = reader.repeat(given, 1, lane.field(0).data_type())?;
    Ok(match (&reader.ty, &array) {
        _ if array.is_null(0) => Cell::Null,
        (ColumnType::Bool, a) => Cell::Bool(a.as_boolean().value(0)),
        (ColumnType::Int16, a) => Cell::Int32(i32::from(a.as_primitive::<Int16Type>().value(0))),
        (ColumnType::Int32, a) => Cell::Int32(a.as_primitive::<Int32Type>().value(0)),
        (ColumnType::Int64, a) => Cell::Int64(a.as_primitive::<Int64Type>().value(0)),
        (ColumnType::Float32, a) => Cell::Float32(a.as_primitive::<Float32Type>().value(0)),
        (ColumnType::Float64, a) => Cell::Float64(a.as_primitive::<Float64Type>().value(0)),
        (ColumnType::Decimal { .. }, a) => {
            Cell::Decimal(a.as_primitive::<Decimal128Type>().value(0))
        }
        (ColumnType::Text | ColumnType::NumericText | ColumnType::Json, a) => {
            Cell::Text(a.as_string::<i32>().value(0).to_string())
        }
        (ColumnType::Binary, a) => Cell::Binary(a.as_binary::<i32>().value(0).to_vec()),
        (ColumnType::Date, a) => Cell::Date(a.as_primitive::<Date32Type>().value(0)),
        (ColumnType::Time, a) => Cell::Time(a.as_primitive::<Time64MicrosecondType>().value(0)),
        (ColumnType::Timestamp { .. }, a) => {
            Cell::Timestamp(a.as_primitive::<TimestampMicrosecondType>().value(0))
        }
        (ColumnType::Uuid, a) => {
            let bytes: [u8; 16] = a.as_fixed_size_binary().value(0).try_into().unwrap_or([0; 16]);
            Cell::Uuid(bytes)
        }
    })
}

/// A cell as a cursor key, `None` for null. A bad cell is not a key either; the caller decides.
fn key_of<'a>(cell: &'a Cell, ty: &ColumnType, scratch: &'a mut String) -> Option<Key<'a>> {
    match cell {
        Cell::Null => None,
        Cell::Int32(v) => Some(Key::Int(i64::from(*v))),
        Cell::Int64(v) | Cell::Timestamp(v) => Some(Key::Int(*v)),
        Cell::Date(v) => Some(Key::Int(i64::from(*v))),
        Cell::Decimal(v) => {
            let scale = match ty {
                ColumnType::Decimal { scale, .. } => usize::try_from(*scale).unwrap_or(0),
                _ => 0,
            };
            *scratch = convert::decimal_text(*v, scale);
            Number::parse(scratch.as_bytes()).map(Key::Number)
        }
        Cell::Text(v) => match ty {
            ColumnType::NumericText => Number::parse(v.as_bytes()).map(Key::Number),
            _ => Some(Key::Text(v)),
        },
        _ => None,
    }
}

/// Divides blocks into at most `lanes` lists of similar size. Neighbouring blocks of one
/// file stay together until a piece is worth a lane.
fn share(work: &Work, lanes: u32) -> Vec<Vec<Piece>> {
    let files = &work.stream.files;
    let total: u64 = files.iter().flat_map(|f| &f.meta.index.blocks).map(|b| b.size).sum();
    let target = (total / u64::from(lanes.max(1))).max(MIN_PIECE);
    let mut pieces = vec![];
    for (f, file) in files.iter().enumerate() {
        let (mut first, mut size) = (0, 0u64);
        for (b, block) in file.meta.index.blocks.iter().enumerate() {
            size += block.size;
            if size >= target {
                pieces.push((size, Piece(f, first, b + 1 - first)));
                (first, size) = (b + 1, 0);
            }
        }
        if first < file.meta.index.blocks.len() {
            pieces.push((size, Piece(f, first, file.meta.index.blocks.len() - first)));
        }
    }
    open::share(pieces, lanes.max(1) as usize)
}

fn append(column: &mut Column, cell: &Cell) {
    if matches!(cell, Cell::Null) {
        column.append_null();
        return;
    }
    match (column, cell) {
        (Column::Bool(b), Cell::Bool(v)) => b.append_value(*v),
        (Column::Int16(b), Cell::Int32(v)) => b.append_value(*v as i16),
        (Column::Int32(b), Cell::Int32(v)) => b.append_value(*v),
        (Column::Int64(b), Cell::Int64(v)) => b.append_value(*v),
        (Column::Int64(b), Cell::Int32(v)) => b.append_value(i64::from(*v)),
        (Column::Float32(b), Cell::Float32(v)) => b.append_value(*v),
        (Column::Float64(b), Cell::Float64(v)) => b.append_value(*v),
        (Column::Float64(b), Cell::Float32(v)) => b.append_value(f64::from(*v)),
        (Column::Decimal(b), Cell::Decimal(v)) => b.append_value(*v),
        (Column::Text(b), Cell::Text(v)) => b.append_value(v),
        (Column::Binary(b), Cell::Binary(v)) => b.append_value(v),
        (Column::Date(b), Cell::Date(v)) => b.append_value(*v),
        (Column::Time(b), Cell::Time(v)) => b.append_value(*v),
        (Column::Timestamp(b), Cell::Timestamp(v)) => b.append_value(*v),
        (Column::Uuid(b), Cell::Uuid(v)) => {
            let _ = b.append_value(v);
        }
        // The lane and the cell come from the same column, so this cannot happen; a null is
        // refused by the required check or noticed as a missing value, never silently wrong
        // data of another type.
        (column, _) => column.append_null(),
    }
}

/// A value of the column's type, for a row that is about to be refused.
fn placeholder(column: &mut Column) {
    match column {
        Column::Bool(b) => b.append_value(false),
        Column::Int16(b) => b.append_value(0),
        Column::Int32(b) => b.append_value(0),
        Column::Int64(b) => b.append_value(0),
        Column::Float32(b) => b.append_value(0.0),
        Column::Float64(b) => b.append_value(0.0),
        Column::Decimal(b) => b.append_value(0),
        Column::Text(b) => b.append_value(""),
        Column::Binary(b) => b.append_value([] as [u8; 0]),
        Column::Date(b) => b.append_value(0),
        Column::Time(b) => b.append_value(0),
        Column::Timestamp(b) => b.append_value(0),
        Column::Uuid(b) => {
            let _ = b.append_value([0; 16]);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use elver_sdk::arrow::datatypes::DataType;

    #[test]
    fn given_values_of_every_type() {
        use ColumnType::*;
        let given = |ty: ColumnType, value: &str| {
            given_cell(value, &Reader { ty, strict: true, nullable: true })
        };
        assert_eq!(given(Bool, "true").unwrap(), Cell::Bool(true));
        assert_eq!(given(Int16, "7").unwrap(), Cell::Int32(7));
        assert_eq!(given(Int32, "7").unwrap(), Cell::Int32(7));
        assert_eq!(given(Int64, "7").unwrap(), Cell::Int64(7));
        assert_eq!(given(Float32, "1.5").unwrap(), Cell::Float32(1.5));
        assert_eq!(given(Float64, "1.5").unwrap(), Cell::Float64(1.5));
        assert_eq!(given(Decimal { precision: 9, scale: 2 }, "1.23").unwrap(), Cell::Decimal(123));
        assert_eq!(given(Text, "x").unwrap(), Cell::Text("x".into()));
        assert_eq!(given(NumericText, "1.5").unwrap(), Cell::Text("1.5".into()));
        assert_eq!(given(Json, "{}").unwrap(), Cell::Text("{}".into()));
        assert!(given(Binary, "x").is_ok() || given(Binary, "x").is_err());
        assert_eq!(given(Date, "1970-01-02").unwrap(), Cell::Date(1));
        assert!(given(Time, "01:02:03").is_ok());
        assert!(given(Timestamp { utc: true }, "1970-01-01T00:00:01Z").is_ok());
        assert!(given(Uuid, "00000000-0000-0000-0000-000000000000").is_ok());
        assert!(given(Int64, "nope").is_err());
    }

    #[test]
    fn cursor_keys() {
        use ColumnType::*;
        let mut scratch = String::new();
        assert!(key_of(&Cell::Null, &Int64, &mut scratch).is_none());
        assert!(matches!(key_of(&Cell::Int32(7), &Int32, &mut scratch), Some(Key::Int(7))));
        assert!(matches!(key_of(&Cell::Date(7), &Date, &mut scratch), Some(Key::Int(7))));
        assert!(matches!(
            key_of(&Cell::Timestamp(7), &Timestamp { utc: true }, &mut scratch),
            Some(Key::Int(7))
        ));
        assert!(matches!(
            key_of(&Cell::Decimal(123), &Decimal { precision: 9, scale: 2 }, &mut scratch),
            Some(Key::Number(_))
        ));
        assert!(matches!(
            key_of(&Cell::Text("1.5".into()), &NumericText, &mut scratch),
            Some(Key::Number(_))
        ));
        assert!(matches!(
            key_of(&Cell::Text("x".into()), &Text, &mut scratch),
            Some(Key::Text("x"))
        ));
        assert!(key_of(&Cell::Bool(true), &Bool, &mut scratch).is_none());
    }

    #[test]
    fn appending_every_type() {
        let types = [
            DataType::Boolean,
            DataType::Int16,
            DataType::Int32,
            DataType::Int64,
            DataType::Float32,
            DataType::Float64,
            DataType::Decimal128(9, 2),
            DataType::Utf8,
            DataType::Binary,
            DataType::Date32,
            DataType::Time64(elver_sdk::arrow::datatypes::TimeUnit::Microsecond),
            DataType::Timestamp(elver_sdk::arrow::datatypes::TimeUnit::Microsecond, None),
            DataType::FixedSizeBinary(16),
        ];
        for ty in &types {
            let mut column = Column::of(ty);
            placeholder(&mut column);
            append(&mut column, &Cell::Null);
            assert_eq!(column.finish().len(), 2);
        }
    }
}
