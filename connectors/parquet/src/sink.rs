//! Writing. Each lane encodes whole row groups by itself, and all lanes put theirs into one file.

use crate::config::ENDINGS;
use crate::failed;
use crate::geo::{self, Geometry, Seen};
use crate::input::Input;
use elver_files::out::Out;
use elver_files::sink::{self, Input as From, Part};
use elver_files::write::Target;
use elver_sdk::arrow::array::{new_null_array, Array, ArrayRef, AsArray};
use elver_sdk::arrow::compute::{cast_with_options, CastOptions};
use elver_sdk::arrow::datatypes::{DataType, Schema as ArrowSchema, SchemaRef};
use elver_sdk::arrow::record_batch::RecordBatch;
use elver_sdk::convert::to_arrow;
use elver_sdk::protocol::{ColumnType, ErrorClass, Schema};
use elver_sdk::{Error, Result};
use parquet::arrow::arrow_writer::{
    compute_leaves, ArrowColumnWriter, ArrowRowGroupWriterFactory, ArrowWriter,
};
use parquet::basic::Compression;
use parquet::column::writer::ColumnCloseResult;
use parquet::file::metadata::{KeyValue, PageIndexPolicy, ParquetMetaDataReader};
use parquet::file::properties::WriterProperties;
use parquet::file::writer::SerializedFileWriter;
use std::sync::{Arc, Mutex};

/// A lane holds an encoded row group in memory until it is complete.
const GROUP_BYTES: usize = 128 << 20;
const PROGRAM: &str = concat!("elver-connector-parquet ", env!("CARGO_PKG_VERSION"));

#[derive(Debug, Clone)]
pub struct Format {
    pub compression: Compression,
    pub row_group_rows: usize,
    /// The column that holds WKB geometries, if files are to say so. Bad rows have no such
    /// column, so the errors sink clears this.
    pub geometry: Option<Geometry>,
}

/// The types as Arrow has them. The library makes a JSON column of one that says so completely.
fn arrow(fields: Vec<elver_sdk::protocol::Field>) -> SchemaRef {
    let schema = to_arrow(&Schema { fields });
    let fields = schema.fields().iter().map(|f| {
        let mut metadata = f.metadata().clone();
        if f.extension_type_name() == Some("arrow.json") {
            metadata.insert("ARROW:extension:metadata", String::new());
        }
        f.as_ref().clone().with_metadata(metadata)
    });
    Arc::new(ArrowSchema::new(fields.collect::<Vec<_>>()))
}

impl sink::Format for Format {
    const ENDINGS: &'static [&'static str] = &ENDINGS;
    const HEADER: bool = true;
    type Body = Body;

    fn ending(&self) -> &'static str {
        ".parquet"
    }

    fn begin(&self, out: Out, part: Part) -> Result<Body> {
        // The geometry column, where the lanes have it. It may not arrive, and then it is null.
        let geometry = match &self.geometry {
            None => None,
            Some(geometry) => {
                let at = part.fields.iter().position(|f| f.name == geometry.column);
                let Some(at) = at else {
                    let why =
                        format!("geometry names column {:?}, which is not loaded", geometry.column);
                    return Err(Error::config(why));
                };
                if part.fields[at].ty != ColumnType::Binary {
                    let why = format!(
                        "geometry column {:?} is {:?}, and WKB geometries are binary",
                        geometry.column, part.fields[at].ty
                    );
                    return Err(Error::config(why));
                }
                Some(Geo {
                    geometry: geometry.clone(),
                    from: part.columns[at].from,
                    seen: Mutex::new(Seen::default()),
                })
            }
        };
        let schema = arrow(part.fields);
        let properties = WriterProperties::builder()
            .set_compression(self.compression)
            .set_created_by(PROGRAM.into())
            .build();
        let writer = ArrowWriter::try_new(out, schema.clone(), Some(properties)).map_err(failed)?;
        let (file, groups) = writer.into_serialized_writer().map_err(failed)?;
        let file = Mutex::new((file, false));
        // Every lane may still have a group when the file is full, so they are small.
        let bytes = usize::try_from(part.max_bytes / 16).unwrap_or(GROUP_BYTES).min(GROUP_BYTES);
        let limits = (self.row_group_rows, bytes);
        Ok(Body { schema, columns: part.columns, limits, groups, file, geometry })
    }

    /// Copies the row groups as they are.
    fn join(&self, parts: &[From], whole: Out) -> Result<()> {
        // All the metadata first: what the whole file says about itself, such as the box around
        // its geometries, is worked out from every part, not only the first.
        let mut looked = vec![];
        for From { name, file, size } in parts {
            let at = |e: Error| e.context(name);
            let part = Input::look(file.clone(), *size);
            part.fetch().map_err(at)?;
            let metadata = ParquetMetaDataReader::new()
                .with_page_index_policy(PageIndexPolicy::Optional)
                .parse_and_finish(&part)
                .map_err(|e| at(part.failed().unwrap_or_else(|| failed(e))))?;
            looked.push((name, file, size, metadata));
        }
        let (mut out, mut whole) = (None, Some(whole));
        for (name, file, size, metadata) in &looked {
            let at = |e: Error| e.context(name);
            let part = Input::all((*file).clone(), **size);
            let file = metadata.file_metadata();
            let out = match &mut out {
                Some(out) => out,
                none => {
                    let properties = WriterProperties::builder()
                        .set_created_by(PROGRAM.into())
                        .set_key_value_metadata(joined_metadata(
                            &looked
                                .iter()
                                .map(|part| part.3.file_metadata().key_value_metadata())
                                .collect::<Vec<_>>(),
                        ))
                        .build();
                    let schema = file.schema_descr().root_schema_ptr();
                    let to = whole.take().ok_or_else(|| Error::fatal("lost the file"))?;
                    let new = SerializedFileWriter::new(to, schema, Arc::new(properties));
                    none.insert(new.map_err(failed)?)
                }
            };
            for (i, group) in metadata.row_groups().iter().enumerate() {
                let mut to = out.next_row_group().map_err(failed)?;
                for (c, column) in group.columns().iter().enumerate() {
                    let index = metadata.page_index();
                    let close = ColumnCloseResult {
                        bytes_written: column.compressed_size() as u64,
                        rows_written: group.num_rows() as u64,
                        metadata: column.clone(),
                        bloom_filter: None,
                        column_index: index.and_then(|p| p.column_index(i, c)).cloned(),
                        offset_index: index.and_then(|p| p.offset_index(i, c)).cloned(),
                    };
                    let added = to.append_column(&part, close);
                    added.map_err(|e| at(part.failed().unwrap_or_else(|| failed(e))))?;
                }
                to.close().map_err(failed)?;
            }
        }
        if let Some(out) = out {
            out.close().map_err(failed)?;
        }
        Ok(())
    }
}

/// The key-value metadata of the whole file: the first part's, with the `geo` of all parts
/// joined into one statement about all their geometries.
fn joined_metadata(parts: &[Option<&Vec<KeyValue>>]) -> Option<Vec<KeyValue>> {
    let first = (*parts.first()?)?;
    let geo: Vec<serde_json::Value> = parts
        .iter()
        .filter_map(|part| *part)
        .flatten()
        .filter(|held| held.key == "geo")
        .filter_map(|held| held.value.as_deref())
        .filter_map(|held| serde_json::from_str(held).ok())
        .collect();
    let mut held = first.clone();
    if geo.len() > 1 {
        if let Some(joined) = geo::joined(&geo) {
            if let Some(at) = held.iter_mut().find(|held| held.key == "geo") {
                at.value = Some(joined.to_string());
            }
        }
    }
    Some(held)
}

/// The geometry column of a file being written, and what has been seen in it.
struct Geo {
    geometry: Geometry,
    /// Where the lanes have it, if it arrives at all.
    from: Option<usize>,
    seen: Mutex<Seen>,
}

pub struct Body {
    schema: SchemaRef,
    columns: Vec<Target>,
    /// Rows and bytes of one row group.
    limits: (usize, usize),
    groups: ArrowRowGroupWriterFactory,
    /// And whether its end is written.
    file: Mutex<(SerializedFileWriter<Out>, bool)>,
    geometry: Option<Geo>,
}

impl sink::Body for Body {
    type Lane = Lane;

    fn lane(self: &Arc<Self>) -> Result<Lane> {
        Ok(Lane { body: self.clone(), group: vec![], rows: 0 })
    }

    /// Every part is a complete file, or it could not be read to join it.
    fn end(&self, _: bool) -> Result<u64> {
        let mut file = self.file.lock().unwrap();
        if !file.1 {
            // Only now are all the geometries known, and the metadata is at the end of the file.
            if let Some(geo) = &self.geometry {
                let held = geo.seen.lock().unwrap().metadata(&geo.geometry);
                file.0.append_key_value_metadata(KeyValue::new("geo".into(), held.to_string()));
            }
            file.0.finish().map_err(failed)?;
            file.1 = true;
        }
        Ok(file.0.bytes_written() as u64)
    }

    fn size(&self) -> u64 {
        self.file.lock().unwrap().0.bytes_written() as u64
    }
}

pub struct Lane {
    body: Arc<Body>,
    /// The writers of the current row group, if it has rows.
    group: Vec<ArrowColumnWriter>,
    rows: usize,
}

impl Lane {
    fn flush(&mut self) -> Result<()> {
        if self.rows == 0 {
            return Ok(());
        }
        self.rows = 0;
        let columns = std::mem::take(&mut self.group);
        let columns: Vec<_> =
            columns.into_iter().map(|c| c.close()).collect::<Result<_, _>>().map_err(failed)?;
        let mut file = self.body.file.lock().unwrap();
        let mut group = file.0.next_row_group().map_err(failed)?;
        for column in columns {
            column.append_to_row_group(&mut group).map_err(failed)?;
        }
        group.close().map_err(failed)?;
        Ok(())
    }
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
        if let Some(geo) = &body.geometry {
            if let Some(from) = geo.from {
                let column = batch.column(from);
                let mut seen = Seen::default();
                let mut add = |value: Option<&[u8]>| -> Result<()> {
                    if let Some(value) = value {
                        seen.add(value).map_err(|why| {
                            let why = format!(
                                "column {:?}: a value is not a WKB geometry: {why}",
                                geo.geometry.column
                            );
                            Error::new(ErrorClass::BadData, why)
                        })?;
                    }
                    Ok(())
                };
                // The column is binary, as begin checked. Lanes may carry it either way.
                match column.data_type() {
                    DataType::Binary => {
                        let held = column.as_binary::<i32>();
                        (0..held.len())
                            .try_for_each(|i| add(held.is_valid(i).then(|| held.value(i))))?;
                    }
                    DataType::LargeBinary => {
                        let held = column.as_binary::<i64>();
                        (0..held.len())
                            .try_for_each(|i| add(held.is_valid(i).then(|| held.value(i))))?;
                    }
                    other => {
                        let why = format!(
                            "geometry column {:?} arrives as {other}, not binary",
                            geo.geometry.column
                        );
                        return Err(Error::fatal(why));
                    }
                }
                geo.seen.lock().unwrap().merge(seen);
            }
        }
        let fields = body.schema.fields();
        let columns = body.columns.iter().zip(fields);
        let columns: Vec<_> =
            columns.map(|(c, f)| fill(c, f.data_type(), batch)).collect::<Result<_>>()?;
        let mut at = 0;
        while at < batch.num_rows() {
            if self.rows == 0 {
                self.group = body.groups.create_column_writers(0).map_err(failed)?;
            }
            let rows = (batch.num_rows() - at).min(body.limits.0 - self.rows);
            let mut writers = self.group.iter_mut();
            for (column, field) in columns.iter().zip(fields) {
                for leaf in compute_leaves(field, &column.slice(at, rows)).map_err(failed)? {
                    let writer = writers.next().ok_or_else(|| Error::fatal("lost a column"))?;
                    writer.write(&leaf).map_err(failed)?;
                }
            }
            at += rows;
            self.rows += rows;
            let bytes: usize = self.group.iter().map(|c| c.get_estimated_total_bytes()).sum();
            if self.rows >= body.limits.0 || bytes >= body.limits.1 {
                self.flush()?;
            }
        }
        Ok(())
    }

    fn finish(&mut self) -> Result<()> {
        self.flush()
    }
}
