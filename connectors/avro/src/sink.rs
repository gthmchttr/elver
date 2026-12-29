//! Writing. Each lane encodes its own blocks, and all lanes put theirs into one file. The
//! schema a file carries is flat and known, so rows are encoded directly; the tests read the
//! result back with the library and with an independent implementation.

use crate::config::{Codec, ENDINGS};
use crate::convert::{self, Cell, Named};
use crate::ocf::{self, At};
use apache_avro::reader::datum::GenericDatumReader;
use apache_avro::types::Value as AvroValue;
use apache_avro::Schema;
use elver_files::handle::Handle;
use elver_files::out::Out;
use elver_files::sink::{self, Input as From, Part};
use elver_files::write::{Cells, Target};
use elver_sdk::arrow::record_batch::RecordBatch;
use elver_sdk::protocol::{ColumnType, Field};
use elver_sdk::{Error, Result};
use std::io::Write;
use std::sync::{Arc, Mutex};

/// A lane flushes a block at this size even if it has fewer rows than `block_rows`.
const BLOCK_BYTES: usize = 16 << 20;
const DAY_MICROS: i64 = 86_400_000_000;

#[derive(Debug, Clone)]
pub struct Format {
    pub codec: Codec,
    pub block_rows: usize,
}

impl sink::Format for Format {
    const ENDINGS: &'static [&'static str] = &ENDINGS;
    const HEADER: bool = true;
    type Body = Body;

    fn ending(&self) -> &'static str {
        ".avro"
    }

    fn begin(&self, out: Out, part: Part) -> Result<Body> {
        let (schema_text, schema) = convert::schema_for(&part.fields)?;
        let sync = ocf::sync();
        let mut out = Counting { out, bytes: 0 };
        out.write_all(&ocf::header(&schema_text, self.codec, &sync))?;
        let _ = schema;
        Ok(Body {
            fields: part.fields,
            columns: part.columns,
            codec: self.codec,
            block_rows: self.block_rows,
            file: Mutex::new(Shared { out, sync, ended: false }),
        })
    }

    /// Copies the blocks as they are where the parts agree on schema and codec, which is the
    /// usual case; otherwise rows are decoded and written again under the newest schema.
    fn join(&self, parts: &[From], whole: Out) -> Result<()> {
        if parts.is_empty() {
            return Ok(());
        }
        let mut looked = vec![];
        for From { name, file, size } in parts {
            looked.push(PartFile::look(name, file, *size)?);
        }
        let first = &looked[0];
        let same = looked.iter().all(|part| {
            part.index.header.codec == first.index.header.codec && part.canonical == first.canonical
        });
        let mut out = Counting { out: whole, bytes: 0 };
        let sync = ocf::sync();
        if same {
            let header = &first.index.header;
            out.write_all(&ocf::header(&header.schema, header.codec, &sync))?;
            for part in &looked {
                for block in &part.index.blocks {
                    let data = part.bytes(block.at, block.size)?;
                    ocf::raw_block(&mut out, &sync, block.rows, &data)?;
                }
            }
            return Ok(());
        }
        // The newest part says what the columns are now.
        let fields = looked.last().expect("not empty").columns.fields.clone();
        let (schema_text, _) = convert::schema_for(&fields)?;
        out.write_all(&ocf::header(&schema_text, self.codec, &sync))?;
        let mut lane = Encoder { data: vec![], rows: 0 };
        for part in &looked {
            part.rows(|values, record, named, enclosing| {
                for field in &fields {
                    let cell = match part.columns.fields.iter().position(|f| f.name == field.name) {
                        Some(root) => {
                            let value = values
                                .get(root)
                                .filter(|(name, _)| name == &record.fields[root].name)
                                .or_else(|| {
                                    values
                                        .iter()
                                        .find(|(name, _)| name == &record.fields[root].name)
                                })
                                .map(|(_, value)| value);
                            match value {
                                Some(value) => convert::cell(
                                    value,
                                    &record.fields[root].schema,
                                    enclosing,
                                    named,
                                    &field.ty,
                                    elver_files::typed::Nanoseconds::Error,
                                )
                                .map_err(|why| {
                                    ocf::bad(format!(
                                        "column {:?}: {why}, so the files cannot be joined",
                                        field.name
                                    ))
                                })?,
                                None => Cell::Null,
                            }
                        }
                        None => Cell::Null,
                    };
                    encode(&mut lane.data, &cell, field)?;
                }
                lane.rows += 1;
                if lane.rows >= self.block_rows || lane.data.len() >= BLOCK_BYTES {
                    lane.flush(&mut out, self.codec, &sync)?;
                }
                Ok(())
            })?;
        }
        lane.flush(&mut out, self.codec, &sync)
    }
}

/// A part to join, looked at.
struct PartFile {
    name: String,
    file: Handle,
    whole: Option<Arc<Vec<u8>>>,
    index: ocf::Index,
    columns: convert::Columns,
    canonical: String,
}

impl PartFile {
    fn look(name: &str, file: &Handle, size: u64) -> Result<Self> {
        let at = |e: Error| e.context(name);
        let whole = ocf::whole(file).map_err(at)?;
        let index = match &whole {
            Some(bytes) => ocf::scan(At::Bytes(bytes), Some(bytes.len() as u64)),
            None => ocf::scan(At::Handle(file), Some(file.size(size))),
        }
        .map_err(at)?;
        let columns =
            convert::columns(&index.header.schema, elver_files::typed::Nanoseconds::Error)
                .map_err(at)?;
        let canonical = columns.schema.canonical_form();
        Ok(Self {
            name: name.to_string(),
            file: file.clone(),
            whole: whole.map(Arc::new),
            index,
            columns,
            canonical,
        })
    }

    fn bytes(&self, at: u64, size: u64) -> Result<Vec<u8>> {
        match &self.whole {
            Some(bytes) => At::Bytes(bytes).bytes(at, size),
            None => At::Handle(&self.file).bytes(at, size),
        }
        .map_err(|e| e.context(&self.name))
    }

    fn rows(
        &self,
        mut each: impl FnMut(
            &[(String, AvroValue)],
            &apache_avro::schema::RecordSchema,
            &Named<'_>,
            Option<&str>,
        ) -> Result<()>,
    ) -> Result<()> {
        let at = |e: Error| e.context(&self.name);
        let Schema::Record(record) = &self.columns.schema else {
            unreachable!("checked when looked at")
        };
        let named = Named::of(&self.columns.schema);
        let reader = GenericDatumReader::builder(&self.columns.schema)
            .build()
            .map_err(|e| at(ocf::bad(format!("the schema cannot be read: {e}"))))?;
        for block in &self.index.blocks {
            let data = ocf::unblock(self.index.header.codec, self.bytes(block.at, block.size)?)
                .map_err(at)?;
            let mut input: &[u8] = &data;
            for _ in 0..block.rows {
                let value = reader
                    .read_value(&mut input)
                    .map_err(|e| at(ocf::bad(format!("a row cannot be read: {e}"))))?;
                let AvroValue::Record(values) = &value else {
                    return Err(at(ocf::bad("a row is not a record")));
                };
                each(values, record, &named, self.columns.enclosing.as_deref())?;
            }
            if !input.is_empty() {
                return Err(at(ocf::bad("a block has bytes left over after its rows")));
            }
        }
        Ok(())
    }
}

struct Counting {
    out: Out,
    bytes: u64,
}

impl Write for Counting {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let n = self.out.write(buf)?;
        self.bytes += n as u64;
        Ok(n)
    }
    fn flush(&mut self) -> std::io::Result<()> {
        self.out.flush()
    }
}

struct Shared {
    out: Counting,
    sync: [u8; 16],
    ended: bool,
}

pub struct Body {
    fields: Vec<Field>,
    columns: Vec<Target>,
    codec: Codec,
    block_rows: usize,
    file: Mutex<Shared>,
}

impl sink::Body for Body {
    type Lane = Lane;

    fn lane(self: &Arc<Self>) -> Result<Lane> {
        Ok(Lane { body: self.clone(), encoder: Encoder { data: vec![], rows: 0 } })
    }

    /// Every part is a complete file, or it could not be read to join it.
    fn end(&self, _: bool) -> Result<u64> {
        let mut file = self.file.lock().unwrap();
        if !file.ended {
            file.out.flush()?;
            file.ended = true;
        }
        Ok(file.out.bytes)
    }

    fn size(&self) -> u64 {
        self.file.lock().unwrap().out.bytes
    }
}

struct Encoder {
    data: Vec<u8>,
    rows: usize,
}

impl Encoder {
    fn flush(&mut self, out: &mut impl Write, codec: Codec, sync: &[u8; 16]) -> Result<()> {
        if self.rows == 0 {
            return Ok(());
        }
        ocf::block(out, codec, sync, self.rows as u64, &self.data)?;
        self.data.clear();
        self.rows = 0;
        Ok(())
    }
}

pub struct Lane {
    body: Arc<Body>,
    encoder: Encoder,
}

impl Lane {
    fn flush(&mut self) -> Result<()> {
        if self.encoder.rows == 0 {
            return Ok(());
        }
        let mut file = self.body.file.lock().unwrap();
        let (codec, sync) = (self.body.codec, file.sync);
        self.encoder.flush(&mut file.out, codec, &sync)
    }
}

impl sink::Lane for Lane {
    fn write(&mut self, batch: &RecordBatch) -> Result<()> {
        let body = self.body.clone();
        let cells: Vec<Cells<'_>> =
            body.columns.iter().map(|target| Cells::of(target, batch)).collect();
        for row in 0..batch.num_rows() {
            for (field, cells) in body.fields.iter().zip(&cells) {
                let cell = batch_cell(cells, row, field)?;
                encode(&mut self.encoder.data, &cell, field)?;
            }
            self.encoder.rows += 1;
            if self.encoder.rows >= body.block_rows || self.encoder.data.len() >= BLOCK_BYTES {
                self.flush()?;
            }
        }
        Ok(())
    }

    fn finish(&mut self) -> Result<()> {
        self.flush()
    }
}

/// One cell of a batch. A value Avro cannot hold fails the load: a sink cannot refuse one
/// row and keep the rest.
fn batch_cell(cells: &Cells<'_>, row: usize, field: &Field) -> Result<Cell> {
    if cells.is_null(row) {
        return Ok(Cell::Null);
    }
    let bad = |why: String| ocf::bad(format!("column {:?}: {why}", field.name));
    Ok(match cells {
        Cells::Missing => unreachable!("null, handled above"),
        Cells::Bool(a) => Cell::Bool(a.value(row)),
        Cells::Int16(a) => Cell::Int32(i32::from(a.value(row))),
        Cells::Int32(a) => Cell::Int32(a.value(row)),
        Cells::Int64(a) => Cell::Int64(a.value(row)),
        Cells::Float32(a) => Cell::Float32(a.value(row)),
        Cells::Widened(a) => Cell::Float64(f64::from(a.value(row))),
        Cells::Float64(a) => Cell::Float64(a.value(row)),
        Cells::Decimal(a, scale) => {
            let (precision, to) = match field.ty {
                ColumnType::Decimal { precision, scale } => (precision, i32::from(scale)),
                _ => return Err(Error::fatal("a decimal cell in a column that is not decimal")),
            };
            let shift = to - i32::from(*scale);
            let unscaled = if shift >= 0 {
                a.value(row)
                    .checked_mul(10i128.pow(shift as u32))
                    .ok_or_else(|| bad("a decimal too large for its column".into()))?
            } else {
                let divisor = 10i128.pow((-shift) as u32);
                if a.value(row) % divisor != 0 {
                    return Err(bad(
                        "a decimal with more decimal places than its column allows".into()
                    ));
                }
                a.value(row) / divisor
            };
            if convert::digits(unscaled) > usize::from(precision) {
                return Err(bad("a decimal with more digits than its precision allows".into()));
            }
            Cell::Decimal(unscaled)
        }
        Cells::Text(a) => {
            let text = a.value(row);
            match field.ty {
                ColumnType::Json => {
                    serde_json::from_str::<serde_json::Value>(text)
                        .map_err(|_| bad("text that is not JSON".into()))?;
                }
                ColumnType::NumericText if !convert::numeric(text) => {
                    return Err(bad("text that is not a number".into()));
                }
                _ => {}
            }
            Cell::Text(text.to_string())
        }
        Cells::Binary(a) => Cell::Binary(a.value(row).to_vec()),
        Cells::Date(a) => Cell::Date(a.value(row)),
        Cells::Time(a) => {
            let micros = a.value(row);
            if !(0..DAY_MICROS).contains(&micros) {
                return Err(bad("a time of day outside the day".into()));
            }
            Cell::Time(micros)
        }
        Cells::Timestamp(a, _) => Cell::Timestamp(a.value(row)),
        Cells::Uuid(a) => {
            let bytes: [u8; 16] =
                a.value(row).try_into().map_err(|_| Error::fatal("a uuid that is not 16 bytes"))?;
            Cell::Uuid(bytes)
        }
    })
}

fn put_long(out: &mut Vec<u8>, value: i64) {
    let mut value = ((value << 1) ^ (value >> 63)) as u64;
    loop {
        let byte = (value & 0x7f) as u8;
        value >>= 7;
        if value == 0 {
            out.push(byte);
            return;
        }
        out.push(byte | 0x80);
    }
}

fn put_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    put_long(out, bytes.len() as i64);
    out.extend_from_slice(bytes);
}

/// One cell, encoded as the field's type in the schema `convert::schema_for` makes.
fn encode(out: &mut Vec<u8>, cell: &Cell, field: &Field) -> Result<()> {
    if field.nullable {
        match cell {
            Cell::Null => {
                put_long(out, 0);
                return Ok(());
            }
            _ => put_long(out, 1),
        }
    } else if matches!(cell, Cell::Null) {
        return Err(ocf::bad(format!(
            "column {:?} is null, but the column does not allow nulls",
            field.name
        )));
    }
    let wrong = || Error::fatal(format!("column {:?}: a value of the wrong type", field.name));
    match (&field.ty, cell) {
        (ColumnType::Bool, Cell::Bool(v)) => out.push(u8::from(*v)),
        (ColumnType::Int16 | ColumnType::Int32, Cell::Int32(v)) => put_long(out, i64::from(*v)),
        (ColumnType::Int64, Cell::Int64(v)) => put_long(out, *v),
        (ColumnType::Int64, Cell::Int32(v)) => put_long(out, i64::from(*v)),
        (ColumnType::Float32, Cell::Float32(v)) => out.extend_from_slice(&v.to_le_bytes()),
        (ColumnType::Float64, Cell::Float64(v)) => out.extend_from_slice(&v.to_le_bytes()),
        (ColumnType::Float64, Cell::Float32(v)) => {
            out.extend_from_slice(&f64::from(*v).to_le_bytes())
        }
        (ColumnType::Decimal { .. }, Cell::Decimal(v)) => {
            put_bytes(out, &convert::minimal_bytes(*v))
        }
        (ColumnType::NumericText | ColumnType::Text | ColumnType::Json, Cell::Text(v)) => {
            put_bytes(out, v.as_bytes())
        }
        (ColumnType::Binary, Cell::Binary(v)) => put_bytes(out, v),
        (ColumnType::Date, Cell::Date(v)) => put_long(out, i64::from(*v)),
        (ColumnType::Time, Cell::Time(v)) => put_long(out, *v),
        (ColumnType::Timestamp { .. }, Cell::Timestamp(v)) => put_long(out, *v),
        (ColumnType::Uuid, Cell::Uuid(v)) => {
            put_bytes(out, apache_avro::Uuid::from_bytes(*v).to_string().as_bytes())
        }
        _ => return Err(wrong()),
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Codec;
    use apache_avro::types::Value;
    use elver_sdk::arrow::array::*;
    use elver_sdk::arrow::datatypes::{DataType, Field as ArrowField, Schema as ArrowSchema};
    use std::path::PathBuf;

    fn temp(name: &str) -> PathBuf {
        std::env::temp_dir().join(format!("elver-avro-{}-{name}", std::process::id()))
    }

    fn part(name: &str, schema: &str, codec: Codec, rows: &[Value]) -> From {
        let parsed = Schema::parse_str(schema).unwrap();
        let mut writer = apache_avro::Writer::with_codec(&parsed, vec![], codec.library()).unwrap();
        for row in rows {
            writer.append_value_ref(row).unwrap();
        }
        writer.flush().unwrap();
        let data = writer.into_inner().unwrap();
        let path = temp(name);
        std::fs::write(&path, &data).unwrap();
        From {
            name: name.into(),
            file: std::fs::File::open(&path).unwrap().into(),
            size: data.len() as u64,
        }
    }

    fn record(fields: Vec<(&str, Value)>) -> Value {
        Value::Record(fields.into_iter().map(|(n, v)| (n.into(), v)).collect())
    }

    fn joined(parts: &[From], name: &str) -> Vec<Value> {
        let format = Format { codec: Codec::Zstd, block_rows: 2 };
        let path = temp(name);
        let out = Out::Disk(std::fs::File::create(&path).unwrap());
        sink::Format::join(&format, parts, out).unwrap();
        let data = std::fs::read(&path).unwrap();
        apache_avro::Reader::new(&data[..]).unwrap().collect::<std::result::Result<_, _>>().unwrap()
    }

    #[test]
    fn join_copies_blocks() {
        let schema = r#"{"type":"record","name":"r","fields":[{"name":"id","type":"long"}]}"#;
        let a = part("a.avro", schema, Codec::Snappy, &[record(vec![("id", Value::Long(1))])]);
        let b = part("b.avro", schema, Codec::Snappy, &[record(vec![("id", Value::Long(2))])]);
        let rows = joined(&[a, b], "joined.avro");
        assert_eq!(rows.len(), 2);
        // No parts: an empty file.
        let rows = {
            let format = Format { codec: Codec::Zstd, block_rows: 2 };
            let path = temp("empty.avro");
            let out = Out::Disk(std::fs::File::create(&path).unwrap());
            sink::Format::join(&format, &[], out).unwrap();
            std::fs::read(&path).unwrap()
        };
        assert!(rows.is_empty());
    }

    #[test]
    fn join_transcodes_when_schemas_differ() {
        let before = r#"{"type":"record","name":"row","namespace":"elver","fields":[
            {"name":"id","type":"int"}]}"#;
        let after = r#"{"type":"record","name":"row","namespace":"elver","fields":[
            {"name":"id","type":"long"},
            {"name":"v","type":["null","string"],"default":null}]}"#;
        let a = part("old.avro", before, Codec::None, &[record(vec![("id", Value::Int(1))])]);
        let b = part(
            "new.avro",
            after,
            Codec::Deflate,
            &[
                record(vec![
                    ("id", Value::Long(2)),
                    ("v", Value::Union(1, Box::new(Value::String("x".into())))),
                ]),
                record(vec![("id", Value::Long(3)), ("v", Value::Union(0, Box::new(Value::Null)))]),
                record(vec![("id", Value::Long(4)), ("v", Value::Union(0, Box::new(Value::Null)))]),
            ],
        );
        let rows = joined(&[a, b], "transcoded.avro");
        assert_eq!(rows.len(), 4);
        let Value::Record(first) = &rows[0] else { panic!() };
        assert_eq!(first[0].1, Value::Long(1));
        assert_eq!(first[1].1, Value::Union(0, Box::new(Value::Null)));
    }

    #[test]
    fn cells_that_do_not_fit() {
        let batch = |ty: DataType, array: ArrayRef| {
            RecordBatch::try_new(
                Arc::new(ArrowSchema::new(vec![ArrowField::new("c", ty, true)])),
                vec![array],
            )
            .unwrap()
        };
        let field = |ty: ColumnType| Field::new("c", ty, true);
        // JSON that is not JSON, a number that is not, a decimal with too many digits, a
        // time outside the day.
        let b = batch(DataType::Utf8, Arc::new(StringArray::from(vec!["nope"])));
        let cells = Cells::of(&Target { from: Some(0), ty: ColumnType::Json }, &b);
        assert!(batch_cell(&cells, 0, &field(ColumnType::Json)).is_err());
        let cells = Cells::of(&Target { from: Some(0), ty: ColumnType::NumericText }, &b);
        assert!(batch_cell(&cells, 0, &field(ColumnType::NumericText)).is_err());
        let b = batch(
            DataType::Decimal128(10, 2),
            Arc::new(Decimal128Array::from(vec![12345]).with_precision_and_scale(10, 2).unwrap()),
        );
        let cells = Cells::of(
            &Target { from: Some(0), ty: ColumnType::Decimal { precision: 3, scale: 2 } },
            &b,
        );
        assert!(
            batch_cell(&cells, 0, &field(ColumnType::Decimal { precision: 3, scale: 2 })).is_err()
        );
        // A scale that would lose digits.
        let cells = Cells::of(
            &Target { from: Some(0), ty: ColumnType::Decimal { precision: 10, scale: 1 } },
            &b,
        );
        assert!(
            batch_cell(&cells, 0, &field(ColumnType::Decimal { precision: 10, scale: 1 })).is_err()
        );
        let b = batch(
            DataType::Time64(elver_sdk::arrow::datatypes::TimeUnit::Microsecond),
            Arc::new(Time64MicrosecondArray::from(vec![86_400_000_000])),
        );
        let cells = Cells::of(&Target { from: Some(0), ty: ColumnType::Time }, &b);
        assert!(batch_cell(&cells, 0, &field(ColumnType::Time)).is_err());
    }

    #[test]
    fn encoding() {
        let mut out = vec![];
        let field = Field::new("c", ColumnType::Int64, false);
        assert!(encode(&mut out, &Cell::Null, &field).is_err());
        assert!(encode(&mut out, &Cell::Text("x".into()), &field).is_err());
        encode(&mut out, &Cell::Int32(7), &field).unwrap();
        let field = Field::new("c", ColumnType::Float64, true);
        encode(&mut out, &Cell::Float32(1.5), &field).unwrap();
        encode(&mut out, &Cell::Null, &field).unwrap();
        assert!(!out.is_empty());
    }
}
