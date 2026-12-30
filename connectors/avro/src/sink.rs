//! Writing. Each lane encodes its own blocks, and all lanes put theirs into one file. The
//! schema a file carries is flat and known, so rows are encoded directly; the tests read the
//! result back with the library and with an independent implementation.

use crate::config::{Codec, ENDINGS};
use crate::ocf;
use elver_avro::convert::{self, Cell};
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
        let (schema_text, _) = convert::schema_for(&part.fields)?;
        let sync = ocf::sync();
        let mut out = Counting { out, bytes: 0 };
        out.write_all(&ocf::header(&schema_text, self.codec, &sync))?;
        Ok(Body {
            fields: part.fields,
            columns: part.columns,
            codec: self.codec,
            block_rows: self.block_rows,
            sync,
            file: Mutex::new(Shared { out, ended: false }),
        })
    }

    /// Copies the blocks of the parts. The parts of one load have the same columns; their codec
    /// differs where a load was resumed with another setting, and those blocks are made anew.
    fn join(&self, parts: &[From], whole: Out) -> Result<()> {
        let mut out = Counting { out: whole, bytes: 0 };
        let sync = ocf::sync();
        let mut first: Option<ocf::Header> = None;
        for From { name, file, size } in parts {
            let at = |e: Error| e.context(name);
            let index = ocf::scan(file, *size).map_err(at)?;
            let header = match &first {
                Some(header) => header,
                None => {
                    let header = index.header.clone();
                    out.write_all(&ocf::header(&header.schema, header.codec, &sync))?;
                    first.insert(header)
                }
            };
            if index.header.schema != header.schema {
                return Err(at(Error::fatal("the parts do not have the same columns")));
            }
            let (from, to) = (index.header.codec, header.codec);
            for block in &index.blocks {
                let mut data = file.bytes(block.at..block.at + block.size)?.to_vec();
                if from != to {
                    data = ocf::unblock(from, data).map_err(at)?;
                    ocf::compress(to, &mut data)?;
                }
                ocf::block(&mut out, &sync, block.rows, &data)?;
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
    ended: bool,
}

pub struct Body {
    fields: Vec<Field>,
    columns: Vec<Target>,
    codec: Codec,
    block_rows: usize,
    /// The marker after each block.
    sync: [u8; 16],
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

pub struct Lane {
    body: Arc<Body>,
    encoder: Encoder,
}

impl Lane {
    /// Compresses the block while other lanes write, and puts it into the file in turn.
    fn flush(&mut self) -> Result<()> {
        let Encoder { data, rows } = &mut self.encoder;
        if *rows == 0 {
            return Ok(());
        }
        let size = data.len();
        ocf::compress(self.body.codec, data)?;
        fits(data)?;
        ocf::block(&mut self.body.file.lock().unwrap().out, &self.body.sync, *rows as u64, data)?;
        data.clear();
        // Compressing may have left a small buffer.
        data.reserve(size);
        *rows = 0;
        Ok(())
    }
}

impl sink::Lane for Lane {
    fn write(&mut self, batch: &RecordBatch) -> Result<()> {
        let body = self.body.clone();
        let cells: Vec<Cells<'_>> =
            body.columns.iter().map(|target| Cells::of(target, batch)).collect();
        for row in 0..batch.num_rows() {
            let start = self.encoder.data.len();
            for (field, cells) in body.fields.iter().zip(&cells) {
                let cell = batch_cell(cells, row, field)?;
                encode(&mut self.encoder.data, &cell, field)?;
            }
            if self.encoder.data.len() as u64 > ocf::MAX_BLOCK {
                // Alone in a block it may fit.
                let last = self.encoder.data.split_off(start);
                self.flush()?;
                fits(&last)?;
                self.encoder.data = last;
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

/// Nobody could read a larger block again, this connector included.
fn fits(block: &[u8]) -> Result<()> {
    match block.len() as u64 > ocf::MAX_BLOCK {
        true => Err(ocf::bad(format!("a row is larger than {} MB", ocf::MAX_BLOCK >> 20))),
        false => Ok(()),
    }
}

/// One cell of a batch. A value Avro cannot hold fails the load: a sink cannot refuse one
/// row and keep the rest.
fn batch_cell<'a>(cells: &Cells<'a>, row: usize, field: &Field) -> Result<Cell<'a>> {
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
                    if !convert::json(text) {
                        return Err(bad("text that is not JSON".into()));
                    }
                }
                ColumnType::NumericText if !convert::numeric(text) => {
                    return Err(bad("text that is not a number".into()));
                }
                _ => {}
            }
            Cell::Text(text.into())
        }
        Cells::Binary(a) => Cell::Binary(a.value(row).into()),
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
            let (bytes, start) = convert::minimal_bytes(*v);
            put_bytes(out, &bytes[start..])
        }
        (ColumnType::NumericText | ColumnType::Text | ColumnType::Json, Cell::Text(v)) => {
            put_bytes(out, v.as_bytes())
        }
        (ColumnType::Binary, Cell::Binary(v)) => put_bytes(out, v),
        (ColumnType::Date, Cell::Date(v)) => put_long(out, i64::from(*v)),
        (ColumnType::Time, Cell::Time(v)) => put_long(out, *v),
        (ColumnType::Timestamp { .. }, Cell::Timestamp(v)) => put_long(out, *v),
        (ColumnType::Uuid, Cell::Uuid(v)) => {
            let mut text = [0; 36];
            let uuid = apache_avro::Uuid::from_bytes(*v);
            put_bytes(out, uuid.hyphenated().encode_lower(&mut text).as_bytes())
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
    use apache_avro::Schema;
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
    fn join_of_parts_that_differ() {
        let before = r#"{"type":"record","name":"r","fields":[{"name":"id","type":"long"}]}"#;
        let after = r#"{"type":"record","name":"r","fields":[{"name":"id","type":"int"}]}"#;
        let row = record(vec![("id", Value::Long(1))]);
        // Another codec, as where a load was resumed with another setting.
        let a = part("first.avro", before, Codec::None, std::slice::from_ref(&row));
        let b = part("second.avro", before, Codec::Deflate, &[row]);
        assert_eq!(joined(&[a, b], "codecs.avro").len(), 2);
        let a = part("old.avro", before, Codec::None, &[record(vec![("id", Value::Long(1))])]);
        let b = part("new.avro", after, Codec::None, &[record(vec![("id", Value::Int(2))])]);
        let format = Format { codec: Codec::Zstd, block_rows: 2 };
        let out = Out::Disk(std::fs::File::create(temp("differ.avro")).unwrap());
        let refused = sink::Format::join(&format, &[a, b], out).unwrap_err();
        assert!(refused.message.contains("same columns"), "{refused}");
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
