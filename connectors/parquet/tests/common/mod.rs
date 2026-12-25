//! Parquet as the tests read and write it, without any code of the connector.

// Each test program uses its own part of this.
#![allow(dead_code)]

use elver_sdk::arrow::array::{new_null_array, ArrayRef, RecordBatchOptions};
use elver_sdk::arrow::compute::cast;
use elver_sdk::arrow::record_batch::RecordBatch;
use elver_sdk::convert::to_arrow;
use elver_sdk::protocol::{Error, Result};
use elver_testkit::data::{from_batch, to_batch, Row, TableDef};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::ArrowWriter;
use parquet::file::properties::WriterProperties;
use std::collections::HashSet;
use std::fs;
use std::path::{Path, PathBuf};

fn fatal(e: impl std::fmt::Display) -> Error {
    Error::fatal(e.to_string())
}

/// A file of these batches, as other programs write it.
pub fn encode(batches: &[RecordBatch], group: usize) -> Result<Vec<u8>> {
    let mut out = vec![];
    let properties = WriterProperties::builder().set_max_row_group_row_count(Some(group)).build();
    let mut writer =
        ArrowWriter::try_new(&mut out, batches[0].schema(), Some(properties)).map_err(fatal)?;
    batches.iter().try_for_each(|b| writer.write(b)).map_err(fatal)?;
    writer.close().map_err(fatal)?;
    Ok(out)
}

pub fn encode_rows(table: &TableDef, rows: &[Row], group: usize) -> Result<Vec<u8>> {
    encode(&[to_batch(&table.schema, rows)?], group)
}

/// Writes a whole file and makes it visible at once, as a careful program does.
pub fn put(path: &Path, content: &[u8]) -> Result<()> {
    let new = path.with_file_name(".unfinished");
    fs::create_dir_all(path.parent().unwrap())?;
    fs::write(&new, content)?;
    Ok(fs::rename(new, path)?)
}

/// The visible files in a folder, by name.
pub fn visible(folder: &Path) -> std::io::Result<Vec<PathBuf>> {
    let mut out = vec![];
    for entry in fs::read_dir(folder)? {
        let path = entry?.path();
        if !path.file_name().unwrap().to_string_lossy().starts_with('.') {
            out.push(path);
        }
    }
    out.sort();
    Ok(out)
}

/// The rows of several files, as cells of `table`. A column that a file lacks is null there, but
/// some file must have it, and none may have others.
pub fn read_files(table: &TableDef, files: &[PathBuf]) -> Result<Vec<Row>> {
    let (mut rows, mut seen) = (vec![], HashSet::new());
    let schema = to_arrow(&table.schema);
    for path in files {
        let at = |e: Error| e.context(path.display());
        let file = fs::File::open(path)?;
        let reader = ParquetRecordBatchReaderBuilder::try_new(file).map_err(|e| at(fatal(e)))?;
        for f in reader.schema().fields() {
            if table.column(f.name()).is_none() {
                return Err(fatal(format!("unexpected column {:?}", f.name())));
            }
            seen.insert(f.name().clone());
        }
        for batch in reader.build().map_err(fatal)? {
            let batch = batch.map_err(fatal)?;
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
    }
    match table.schema.fields.iter().find(|f| !files.is_empty() && !seen.contains(&f.name)) {
        Some(f) => Err(fatal(format!("column {:?} is missing", f.name))),
        None => Ok(rows),
    }
}
