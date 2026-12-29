//! Arrow IPC as the tests read and write it, without any code of the connector.

// Each test program uses its own part of this.
#![allow(dead_code)]

use arrow::ipc::reader::{FileReader, StreamReader};
use arrow::ipc::writer::{FileWriter, IpcWriteOptions, StreamWriter};
use elver_sdk::arrow::array::{new_null_array, ArrayRef, RecordBatchOptions};
use elver_sdk::arrow::compute::cast;
use elver_sdk::arrow::record_batch::RecordBatch;
use elver_sdk::convert::to_arrow;
use elver_sdk::protocol::{Error, Result};
use elver_testkit::data::{from_batch, to_batch, Cell, Row, TableDef};
use elver_testkit::files::Format;
use std::collections::HashSet;
use std::fs;
use std::io::Cursor;
use std::path::PathBuf;

fn fatal(e: impl std::fmt::Display) -> Error {
    Error::fatal(e.to_string())
}

/// A file of these batches, as other programs write it, in pieces of `batch` rows.
pub fn encode(batches: &[RecordBatch], batch: usize) -> Result<Vec<u8>> {
    encode_as(batches, batch, true, None)
}

pub fn encode_as(
    batches: &[RecordBatch],
    batch: usize,
    file: bool,
    compression: Option<arrow::ipc::CompressionType>,
) -> Result<Vec<u8>> {
    let mut out = vec![];
    let options = IpcWriteOptions::default().try_with_compression(compression).map_err(fatal)?;
    let schema = batches[0].schema();
    let pieces = batches.iter().flat_map(|b| {
        let mut pieces = vec![];
        let mut at = 0;
        while at < b.num_rows() {
            let n = batch.min(b.num_rows() - at);
            pieces.push(b.slice(at, n));
            at += n;
        }
        if b.num_rows() == 0 {
            pieces.push(b.clone());
        }
        pieces
    });
    if file {
        let mut writer =
            FileWriter::try_new_with_options(&mut out, &schema, options).map_err(fatal)?;
        for piece in pieces {
            writer.write(&piece).map_err(fatal)?;
        }
        writer.finish().map_err(fatal)?;
    } else {
        let mut writer =
            StreamWriter::try_new_with_options(&mut out, &schema, options).map_err(fatal)?;
        for piece in pieces {
            writer.write(&piece).map_err(fatal)?;
        }
        writer.finish().map_err(fatal)?;
    }
    Ok(out)
}

pub fn encode_rows(table: &TableDef, rows: &[Row], batch: usize) -> Result<Vec<u8>> {
    encode(&[to_batch(&table.schema, rows)?], batch)
}

/// The batches of one file, whichever of the two formats it is, read with the library's own
/// readers and not the connector's.
pub fn batches(bytes: Vec<u8>) -> Result<Vec<RecordBatch>> {
    if bytes.starts_with(b"ARROW1") {
        let reader = FileReader::try_new(Cursor::new(bytes), None).map_err(fatal)?;
        reader.collect::<std::result::Result<_, _>>().map_err(fatal)
    } else {
        let reader = StreamReader::try_new(Cursor::new(bytes), None).map_err(fatal)?;
        reader.collect::<std::result::Result<_, _>>().map_err(fatal)
    }
}

/// The rows of several files, as cells of `table`. A column that a file lacks is null there, but
/// some file must have it, and none may have others.
pub fn read_files(table: &TableDef, files: &[PathBuf]) -> Result<Vec<Row>> {
    let (mut rows, mut seen) = (vec![], HashSet::new());
    let schema = to_arrow(&table.schema);
    for path in files {
        let at = |e: Error| e.context(path.display());
        let bytes = fs::read(path)?;
        for batch in batches(bytes).map_err(at)? {
            for f in batch.schema().fields() {
                if table.column(f.name()).is_none() {
                    return Err(fatal(format!("unexpected column {:?}", f.name())));
                }
                seen.insert(f.name().clone());
            }
            let column = |f: &elver_sdk::arrow::datatypes::Field| -> Result<ArrayRef> {
                match batch.column_by_name(f.name()) {
                    Some(a) => cast(a, f.data_type()).map_err(fatal),
                    None => Ok(new_null_array(f.data_type(), batch.num_rows())),
                }
            };
            let columns = schema.fields().iter().map(|f| column(f)).collect::<Result<_>>()?;
            let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
            let batch = RecordBatch::try_new_with_options(schema.clone(), columns, &options);
            rows.extend(from_batch(&table.schema, &batch.map_err(fatal)?));
        }
        // A file of no batches still says which columns it has.
        if rows.is_empty() {
            let bytes = fs::read(path)?;
            let schema = if bytes.starts_with(b"ARROW1") {
                FileReader::try_new(Cursor::new(bytes), None).map_err(fatal)?.schema()
            } else {
                StreamReader::try_new(Cursor::new(bytes), None).map_err(fatal)?.schema()
            };
            for f in schema.fields() {
                seen.insert(f.name().clone());
            }
        }
    }
    match table.schema.fields.iter().find(|f| !files.is_empty() && !seen.contains(&f.name)) {
        Some(f) => Err(fatal(format!("column {:?} is missing", f.name))),
        None => Ok(rows),
    }
}

/// Files with this many rows in each batch, which also is how many a file of the sink gets.
#[derive(Clone)]
pub struct Arrow {
    pub batch: usize,
}

impl Format for Arrow {
    fn extension(&self) -> &'static str {
        "arrow"
    }
    fn encode(&self, table: &TableDef, rows: &[Row]) -> Result<Vec<u8>> {
        encode_rows(table, rows, self.batch)
    }
    fn read(&self, table: &TableDef, files: &[PathBuf]) -> Result<Vec<Row>> {
        read_files(table, files)
    }
    fn corrupt(&self, table: &TableDef) -> Result<Vec<u8>> {
        // A file has types, so a value can only be wrong in a way they do not say: a key of null.
        let mut loose = table.clone();
        loose.schema.fields.iter_mut().for_each(|f| f.nullable = true);
        self.encode(&loose, &[vec![Cell::Null; table.schema.fields.len()]])
    }
    fn sink_settings(&self) -> serde_json::Value {
        serde_json::json!({"batch_rows": self.batch, "max_file_rows": self.batch})
    }
}
