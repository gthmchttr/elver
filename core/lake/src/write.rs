//! Writing data files. They get their final names at once, and nobody sees them before a commit
//! names them.

use crate::folder::Out;
use crate::input::Input;
use crate::{broken, failed, fatal};
use elver_files::handle::Handle;
use elver_sdk::arrow::array::*;
use elver_sdk::arrow::compute::{cast_with_options, take_record_batch, CastOptions};
use elver_sdk::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use elver_sdk::arrow::record_batch::{RecordBatch, RecordBatchOptions};
use elver_sdk::arrow::row::{OwnedRow, RowConverter, SortField};
use elver_sdk::protocol::ErrorClass;
use elver_sdk::reject::json_value;
use elver_sdk::{Error, Result};
use parquet::arrow::arrow_reader::{
    ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReaderBuilder,
};
use parquet::arrow::arrow_writer::ArrowWriterOptions;
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression;
use parquet::file::metadata::ParquetMetaData;
use parquet::file::properties::WriterProperties;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::io::Write;
use std::sync::{Arc, Mutex};

/// A lane holds an encoded row group in memory until it is complete.
const GROUP_BYTES: usize = 128 << 20;
const GROUP_ROWS: usize = 1 << 20;
/// Of one lane. More would need too much memory.
const OPEN: usize = 32;

/// What a kind of table says about its files.
pub trait Layout: Send + Sync + 'static {
    /// The program that writes them.
    const PROGRAM: &'static str;
    /// What all rows of a file have in common.
    type Part: Send + Sync;
    /// What the metadata of the table will say about a file.
    type Action: Clone + Serialize + DeserializeOwned + Send + Sync;

    /// Values that say which rows belong together, for rows with all columns of the table.
    fn by(&self, rows: &RecordBatch) -> Result<Vec<ArrayRef>>;
    fn part(&self, rows: &RecordBatch, row: usize) -> Result<Self::Part>;
    /// A new file, with its name. `most` is about how large it may get.
    fn create(&self, part: &Self::Part, codec: &str, most: u64) -> Result<(String, Out)>;
    /// The columns of a file.
    fn schema(&self, part: &Self::Part) -> SchemaRef;
    fn options(&self, part: &Self::Part) -> Result<ArrowWriterOptions>;
    /// Rows as a file has them.
    fn physical(&self, part: &Self::Part, rows: RecordBatch) -> Result<RecordBatch>;
    /// Which column of a file a column of the table is.
    fn column(&self, part: &Self::Part, column: usize) -> Result<usize>;
    fn action(
        &self,
        part: &Self::Part,
        name: &str,
        size: u64,
        rows: u64,
        meta: ParquetMetaData,
    ) -> Result<Self::Action>;
    fn open(&self, name: &str) -> Result<Option<(Handle, u64)>>;
    fn shown(&self, name: &str) -> String;
}

/// How the files of a load look.
pub struct Shape<L> {
    pub layout: L,
    /// All columns of the table.
    pub schema: SchemaRef,
    /// The same, but any column can be null.
    pub loose: SchemaRef,
    /// Where the lanes have each of them, if they do.
    pub from: Vec<Option<usize>>,
    pub compression: Compression,
    pub max_rows: u64,
    pub max_bytes: u64,
}

/// A file that is complete.
#[derive(Clone, Serialize, Deserialize)]
pub struct Added<A> {
    pub name: String,
    pub rows: u64,
    pub action: A,
}

/// The file being written, which the Parquet library takes but does not give back.
#[derive(Clone)]
struct Shared(Arc<Mutex<Option<Out>>>);

impl Write for Shared {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        match &mut *self.0.lock().unwrap() {
            Some(out) => out.write(bytes),
            None => Err(std::io::ErrorKind::BrokenPipe.into()),
        }
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// A Parquet file that is being written.
pub struct ParquetFile {
    out: Shared,
    writer: ArrowWriter<Shared>,
    rows: u64,
}

impl ParquetFile {
    pub fn new(
        out: Out,
        schema: SchemaRef,
        options: ArrowWriterOptions,
        (compression, program): (Compression, &str),
    ) -> Result<Self> {
        let out = Shared(Arc::new(Mutex::new(Some(out))));
        let properties = WriterProperties::builder()
            .set_compression(compression)
            .set_created_by(program.into())
            .set_max_row_group_row_count(Some(GROUP_ROWS))
            .build();
        let options = options.with_properties(properties);
        let writer = ArrowWriter::try_new_with_options(out.clone(), schema, options);
        Ok(Self { writer: writer.map_err(failed)?, out, rows: 0 })
    }

    pub fn write(&mut self, batch: &RecordBatch) -> Result<()> {
        self.writer.write(batch).map_err(failed)?;
        self.rows += batch.num_rows() as u64;
        if self.writer.in_progress_size() >= GROUP_BYTES {
            self.writer.flush().map_err(failed)?;
        }
        Ok(())
    }

    fn size(&self) -> u64 {
        (self.writer.bytes_written() + self.writer.in_progress_size()) as u64
    }

    /// What it says about itself, and its size.
    pub fn finish(mut self) -> Result<(ParquetMetaData, u64)> {
        let meta = self.writer.finish().map_err(failed)?;
        let out = self.out.0.lock().unwrap().take().ok_or_else(|| fatal("lost the file"))?;
        Ok((meta, out.finish()?))
    }
}

/// A file with rows of one part.
pub struct DataWriter<L: Layout> {
    shape: Arc<Shape<L>>,
    part: Arc<L::Part>,
    name: String,
    file: ParquetFile,
}

/// The values of a lane as the table has them.
fn convert(array: &ArrayRef, to: &Field) -> Result<ArrayRef> {
    let ty = to.data_type();
    if array.data_type() == ty {
        return Ok(array.clone());
    }
    if matches!((array.data_type(), ty), (DataType::FixedSizeBinary(_), DataType::Utf8)) {
        // A UUID, as text.
        let text = |i| (!array.is_null(i)).then(|| json_value(array, i));
        let text = (0..array.len()).map(|i| text(i).and_then(|v| v.as_str().map(String::from)));
        return Ok(Arc::new(text.collect::<StringArray>()));
    }
    let options = CastOptions { safe: false, ..CastOptions::default() };
    cast_with_options(array, ty, &options)
        .map_err(|e| Error::new(ErrorClass::BadData, format!("column {:?}: {e}", to.name())))
}

impl<L: Layout> Shape<L> {
    pub fn new(layout: L, schema: SchemaRef, from: Vec<Option<usize>>) -> Self {
        let loose = schema.fields().iter().map(|f| f.as_ref().clone().with_nullable(true));
        Self {
            layout,
            loose: Arc::new(Schema::new(loose.collect::<Vec<_>>())),
            schema,
            from,
            compression: Compression::UNCOMPRESSED,
            max_rows: u64::MAX,
            max_bytes: u64::MAX,
        }
    }

    /// The rows of a lane with all columns of the table. Those of `deleted` ones may be null
    /// whatever the table says, as they have only their key.
    pub fn whole(
        &self,
        batch: &RecordBatch,
        deleted: Option<&BooleanArray>,
    ) -> Result<RecordBatch> {
        let rows = batch.num_rows();
        let one = |(field, from): (&Arc<Field>, &Option<usize>)| match from {
            Some(from) => convert(batch.column(*from), field),
            None => Ok(new_null_array(field.data_type(), rows)),
        };
        let columns = self.schema.fields().iter().zip(&self.from).map(one);
        let columns = columns.collect::<Result<Vec<_>>>()?;
        let gone = |i: usize| deleted.is_some_and(|d| d.value(i));
        let missing = |a: &ArrayRef| (0..rows).any(|i| a.is_null(i) && !gone(i));
        for (field, column) in self.schema.fields().iter().zip(&columns) {
            if !field.is_nullable() && column.null_count() > 0 && missing(column) {
                let why = format!("column {:?} has a null, which the table forbids", field.name());
                return Err(Error::new(ErrorClass::BadData, why));
            }
        }
        batch_of(self.loose.clone(), columns, rows)
    }

    pub fn begin(self: &Arc<Self>, part: Arc<L::Part>) -> Result<DataWriter<L>> {
        let codec = match self.compression {
            Compression::ZSTD(_) => "zstd",
            Compression::SNAPPY => "snappy",
            Compression::GZIP(_) => "gz",
            Compression::LZ4_RAW => "lz4raw",
            _ => "uncompressed",
        };
        let options = self.layout.options(&part)?;
        let (name, out) = self.layout.create(&part, codec, self.max_bytes)?;
        let how = (self.compression, L::PROGRAM);
        let file = ParquetFile::new(out, self.layout.schema(&part), options, how)?;
        Ok(DataWriter { shape: self.clone(), part, name, file })
    }
}

pub fn batch_of(schema: SchemaRef, columns: Vec<ArrayRef>, rows: usize) -> Result<RecordBatch> {
    let options = RecordBatchOptions::new().with_row_count(Some(rows));
    RecordBatch::try_new_with_options(schema, columns, &options).map_err(fatal)
}

impl<L: Layout> DataWriter<L> {
    /// Rows with all columns of the table.
    fn write(&mut self, batch: RecordBatch) -> Result<()> {
        let batch = self.shape.layout.physical(&self.part, batch)?;
        self.put(&batch)
    }

    /// Rows as they are in the file.
    pub fn put(&mut self, batch: &RecordBatch) -> Result<()> {
        // The names within nested columns may differ in what nobody reads.
        let schema = self.shape.layout.schema(&self.part);
        self.file.write(&batch_of(schema, batch.columns().to_vec(), batch.num_rows())?)
    }

    fn is_full(&self) -> bool {
        self.file.rows >= self.shape.max_rows || self.file.size() >= self.shape.max_bytes
    }

    pub fn finish(self) -> Result<Added<L::Action>> {
        let rows = self.file.rows;
        let (meta, size) = self.file.finish()?;
        let action = self.shape.layout.action(&self.part, &self.name, size, rows, meta)?;
        Ok(Added { name: self.name, rows, action })
    }
}

/// The numbers of rows in the load: their block, and the place in it.
pub type Origin = Vec<(u32, u32)>;

/// A file, and which row of the load each of its rows is, if that will be needed.
pub struct Written<L: Layout> {
    pub added: Added<L::Action>,
    pub part: Arc<L::Part>,
    pub origin: Origin,
}

/// Gives rows to the files of their parts.
pub struct Split<L: Layout> {
    shape: Arc<Shape<L>>,
    /// Of the values that say which rows belong together, if there are any.
    converter: Option<RowConverter>,
    /// By those values. There is just one if there are none.
    open: HashMap<Option<OwnedRow>, (DataWriter<L>, Origin)>,
    done: Vec<Written<L>>,
}

impl<L: Layout> Split<L> {
    pub fn new(shape: Arc<Shape<L>>) -> Self {
        Self { shape, converter: None, open: HashMap::new(), done: vec![] }
    }

    fn close(&mut self, (writer, origin): (DataWriter<L>, Origin)) -> Result<()> {
        let part = writer.part.clone();
        self.done.push(Written { added: writer.finish()?, part, origin });
        Ok(())
    }

    fn close_all(&mut self) -> Result<()> {
        let all: Vec<_> = self.open.drain().map(|(_, open)| open).collect();
        all.into_iter().try_for_each(|open| self.close(open))
    }

    /// Writes rows of one part. `origin` is empty if nobody will ask.
    fn put(
        &mut self,
        to: Option<OwnedRow>,
        batch: &RecordBatch,
        origin: &[(u32, u32)],
    ) -> Result<()> {
        let mut at = 0;
        while at < batch.num_rows() {
            let (mut writer, mut all) = match self.open.remove(&to) {
                Some(open) => open,
                None => {
                    if self.open.len() >= OPEN {
                        self.close_all()?;
                    }
                    let part = self.shape.layout.part(batch, at)?;
                    (self.shape.begin(Arc::new(part))?, vec![])
                }
            };
            let room = usize::try_from(self.shape.max_rows - writer.file.rows);
            let end = batch.num_rows().min(at.saturating_add(room.unwrap_or(usize::MAX)));
            writer.write(batch.slice(at, end - at))?;
            if !origin.is_empty() {
                all.extend_from_slice(&origin[at..end]);
            }
            at = end;
            match writer.is_full() {
                true => self.close((writer, all))?,
                false => drop(self.open.insert(to.clone(), (writer, all))),
            }
        }
        Ok(())
    }

    pub fn write(&mut self, batch: &RecordBatch, origin: &[(u32, u32)]) -> Result<()> {
        let by = self.shape.layout.by(batch)?;
        if by.is_empty() {
            return self.put(None, batch, origin);
        }
        let converter = match &self.converter {
            Some(converter) => converter,
            None => {
                let sort = by.iter().map(|a| SortField::new(a.data_type().clone())).collect();
                self.converter.insert(RowConverter::new(sort).map_err(fatal)?)
            }
        };
        let values = converter.convert_columns(&by).map_err(fatal)?;
        let mut parts: HashMap<_, Vec<u32>> = HashMap::new();
        for (i, value) in values.iter().enumerate() {
            parts.entry(value).or_default().push(i as u32);
        }
        for (value, rows) in parts {
            let some: Origin = match origin.is_empty() {
                true => vec![],
                false => rows.iter().map(|r| origin[*r as usize]).collect(),
            };
            let part = take_record_batch(batch, &UInt32Array::from(rows)).map_err(fatal)?;
            self.put(Some(value.owned()), &part, &some)?;
        }
        Ok(())
    }

    pub fn finish(mut self) -> Result<Vec<Written<L>>> {
        self.close_all()?;
        Ok(self.done)
    }
}

/// Reads a file that was just written, as it is.
pub fn again<L: Layout>(
    shape: &Shape<L>,
    written: &Written<L>,
    mut each: impl FnMut(RecordBatch) -> Result<()>,
) -> Result<()> {
    let name = &written.added.name;
    let gone = || fatal(format!("{} is gone", shape.layout.shown(name)));
    let (file, size) = shape.layout.open(name)?.ok_or_else(gone)?;
    let input = Input::all(file, size);
    let options = ArrowReaderOptions::new().with_skip_arrow_metadata(true);
    let options = options.with_schema(shape.layout.schema(&written.part));
    let meta = ArrowReaderMetadata::load(&input, options).map_err(broken)?;
    let reader = ParquetRecordBatchReaderBuilder::new_with_metadata(input.clone(), meta)
        .with_batch_size(16 << 10)
        .build()
        .map_err(broken)?;
    for batch in reader {
        let batch = batch.map_err(|e| input.failed().unwrap_or_else(|| fatal(e)))?;
        each(batch)?;
    }
    Ok(())
}
