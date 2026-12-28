//! Writing. Lanes share one writer, as a batch is encoded whole or not at all; each part is a
//! complete file, so parts can be joined by reading their batches and writing them as one.

use crate::config::ENDINGS;
use crate::input::{broken, Input};
use elver_files::out::Out;
use elver_files::sink::{self, Input as From, Part};
use elver_files::write::Target;
use elver_sdk::arrow::array::{new_null_array, ArrayRef};
use elver_sdk::arrow::compute::{cast_with_options, CastOptions};
use elver_sdk::arrow::datatypes::{DataType, Schema as ArrowSchema, SchemaRef};
use elver_sdk::arrow::record_batch::RecordBatch;
use elver_sdk::convert::to_arrow;
use elver_sdk::protocol::Schema;
use elver_sdk::{Error, Result};
use serde::Deserialize;
use std::io::Write;
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, Mutex};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Kind {
    File,
    Stream,
}

#[derive(Debug, Clone)]
pub struct Format {
    pub kind: Kind,
    pub compression: Option<arrow::ipc::CompressionType>,
    pub batch_rows: usize,
}

impl Format {
    fn options(&self) -> Result<arrow::ipc::writer::IpcWriteOptions> {
        arrow::ipc::writer::IpcWriteOptions::default()
            .try_with_compression(self.compression)
            .map_err(broken)
    }

    fn writer(&self, out: Counting, schema: &SchemaRef) -> Result<Writer> {
        Ok(match self.kind {
            Kind::File => Writer::File(
                arrow::ipc::writer::FileWriter::try_new_with_options(out, schema, self.options()?)
                    .map_err(broken)?,
            ),
            Kind::Stream => Writer::Stream(
                arrow::ipc::writer::StreamWriter::try_new_with_options(
                    out,
                    schema,
                    self.options()?,
                )
                .map_err(broken)?,
            ),
        })
    }
}

/// The types as Arrow has them. The library makes a JSON column of one that says so completely.
fn arrow(fields: Vec<elver_sdk::protocol::Field>) -> SchemaRef {
    let schema = to_arrow(&Schema { fields });
    let fields = schema.fields().iter().map(|f| {
        let mut metadata = f.metadata().clone();
        if f.extension_type_name() == Some("arrow.json") {
            metadata.insert("ARROW:extension:metadata".to_string(), String::new());
        }
        f.as_ref().clone().with_metadata(metadata)
    });
    Arc::new(ArrowSchema::new(fields.collect::<Vec<_>>()))
}

/// Counts what goes through it, as the size of a file in a store is not asked of the store.
struct Counting {
    out: Out,
    bytes: Arc<AtomicU64>,
}

impl Write for Counting {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let n = self.out.write(buf)?;
        self.bytes.fetch_add(n as u64, SeqCst);
        Ok(n)
    }
    fn flush(&mut self) -> std::io::Result<()> {
        self.out.flush()
    }
}

enum Writer {
    File(arrow::ipc::writer::FileWriter<Counting>),
    Stream(arrow::ipc::writer::StreamWriter<Counting>),
}

impl Writer {
    fn write(&mut self, batch: &RecordBatch) -> Result<()> {
        match self {
            Self::File(w) => w.write(batch),
            Self::Stream(w) => w.write(batch),
        }
        .map_err(broken)
    }
    fn finish(&mut self) -> Result<()> {
        match self {
            Self::File(w) => w.finish(),
            Self::Stream(w) => w.finish(),
        }
        .map_err(broken)
    }
}

impl sink::Format for Format {
    const ENDINGS: &'static [&'static str] = &ENDINGS;
    const HEADER: bool = true;
    type Body = Body;

    fn ending(&self) -> &'static str {
        match self.kind {
            Kind::File => ".arrow",
            Kind::Stream => ".ipc",
        }
    }

    fn begin(&self, out: Out, part: Part) -> Result<Body> {
        let schema = arrow(part.fields);
        let bytes = Arc::new(AtomicU64::new(0));
        let counting = Counting { out, bytes: bytes.clone() };
        let writer = self.writer(counting, &schema)?;
        Ok(Body {
            format: self.clone(),
            schema,
            columns: part.columns,
            writer: Mutex::new((writer, false)),
            bytes,
        })
    }

    /// The batches of the parts, written as one file. They are decoded and encoded again, as
    /// the footer of the whole cannot be made from the footers of the parts without that, and
    /// dictionaries may differ between parts.
    fn join(&self, parts: &[From], whole: Out) -> Result<()> {
        let (mut writer, mut whole, mut schema) = (None, Some(whole), None);
        for From { name, file, size } in parts {
            let at = |e: Error| e.context(name);
            let input = Input::look(file, *size).map_err(at)?;
            match &schema {
                None => schema = Some(input.schema.clone()),
                Some(old) if **old != *input.schema => {
                    return Err(at(Error::fatal("the parts do not have the same columns")));
                }
                Some(_) => {}
            }
            if writer.is_none() {
                let out = whole.take().ok_or_else(|| Error::fatal("lost the file"))?;
                let counting = Counting { out, bytes: Arc::new(AtomicU64::new(0)) };
                writer = Some(self.writer(counting, &input.schema)?);
            }
            let writer = writer.as_mut().unwrap();
            let batches = input.batches();
            let range = match (batches.first(), batches.last()) {
                (Some(first), Some(last)) => first.0..last.0 + 1,
                _ => 0..0,
            };
            input
                .read(file, range, None, |batch| write_batches(writer, &batch, self.batch_rows))
                .map_err(at)?;
        }
        if let Some(writer) = &mut writer {
            writer.finish()?;
        }
        Ok(())
    }
}

/// Writes a batch in pieces of at most `rows`, so no batch in a file is larger than asked for.
fn write_batches(writer: &mut Writer, batch: &RecordBatch, rows: usize) -> Result<()> {
    if batch.num_rows() == 0 {
        return writer.write(batch);
    }
    let mut at = 0;
    while at < batch.num_rows() {
        let n = rows.min(batch.num_rows() - at);
        writer.write(&batch.slice(at, n))?;
        at += n;
    }
    Ok(())
}

pub struct Body {
    format: Format,
    schema: SchemaRef,
    columns: Vec<Target>,
    /// And whether its end is written.
    writer: Mutex<(Writer, bool)>,
    bytes: Arc<AtomicU64>,
}

impl sink::Body for Body {
    type Lane = Lane;

    fn lane(self: &Arc<Self>) -> Result<Lane> {
        Ok(Lane { body: self.clone() })
    }

    /// Every part is a complete file, or it could not be read to join it.
    fn end(&self, _: bool) -> Result<u64> {
        let mut writer = self.writer.lock().unwrap();
        if !writer.1 {
            writer.0.finish()?;
            writer.1 = true;
        }
        Ok(self.bytes.load(SeqCst))
    }

    fn size(&self) -> u64 {
        self.bytes.load(SeqCst)
    }
}

pub struct Lane {
    body: Arc<Body>,
}

/// A column as the file has it, which may be wider than what arrives, or not arrive at all.
fn fill(target: &Target, to: &DataType, batch: &RecordBatch) -> Result<ArrayRef> {
    let Some(i) = target.from else { return Ok(new_null_array(to, batch.num_rows())) };
    let column = batch.column(i);
    if column.data_type() == to {
        return Ok(column.clone());
    }
    let options = CastOptions { safe: false, ..CastOptions::default() };
    cast_with_options(column, to, &options).map_err(|e| Error::fatal(e.to_string()))
}

impl sink::Lane for Lane {
    fn write(&mut self, batch: &RecordBatch) -> Result<()> {
        let body = self.body.clone();
        let fields = body.schema.fields();
        let columns = body.columns.iter().zip(fields);
        let columns: Vec<_> =
            columns.map(|(c, f)| fill(c, f.data_type(), batch)).collect::<Result<_>>()?;
        let options = elver_sdk::arrow::array::RecordBatchOptions::new()
            .with_row_count(Some(batch.num_rows()));
        let batch = RecordBatch::try_new_with_options(body.schema.clone(), columns, &options)
            .map_err(|e| Error::fatal(e.to_string()))?;
        let mut writer = body.writer.lock().unwrap();
        write_batches(&mut writer.0, &batch, body.format.batch_rows)
    }

    fn finish(&mut self) -> Result<()> {
        Ok(())
    }
}
