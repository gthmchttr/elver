//! Writing data files. They get their final names at once, and nobody sees them before a commit
//! names them.

use crate::engine::{arrow, Files};
use crate::table::fatal;
use crate::types;
use delta_kernel::engine::arrow_data::ArrowEngineData;
use delta_kernel::engine::{data_file_writer_options, reader_options};
use delta_kernel::expressions::Scalar;
use delta_kernel::file_namer::FileNamer;
use delta_kernel::schema::{DataType as Type, PrimitiveType, StructField};
use delta_kernel::transaction::{BoundWriteContext, WriteState};
use delta_kernel::{Engine, ExpressionEvaluator};
use elver_lake::folder::{Lock, Out};
use elver_lake::statistics::bounds;
use elver_lake::{broken, failed};
use elver_sdk::arrow::array::*;
use elver_sdk::arrow::compute::{cast_with_options, take_record_batch, CastOptions};
use elver_sdk::arrow::datatypes::*;
use elver_sdk::arrow::json::LineDelimitedWriter;
use elver_sdk::arrow::record_batch::{RecordBatch, RecordBatchOptions};
use elver_sdk::arrow::row::{OwnedRow, RowConverter, SortField};
use elver_sdk::protocol::ErrorClass;
use elver_sdk::reject::json_value;
use elver_sdk::{Error, Result};
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ParquetRecordBatchReaderBuilder};
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression;
use parquet::file::metadata::ParquetMetaData;
use parquet::file::properties::WriterProperties;
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use std::collections::HashMap;
use std::io::Write;
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

pub const PROGRAM: &str = concat!("elver-connector-delta ", env!("CARGO_PKG_VERSION"));

/// A lane holds an encoded row group in memory until it is complete.
const GROUP_BYTES: usize = 128 << 20;
const GROUP_ROWS: usize = 1 << 20;
/// Of one lane. More would need too much memory.
const OPEN: usize = 32;

/// How the files of a load look.
pub struct Shape {
    pub files: Files,
    pub lock: Arc<Lock>,
    pub state: Arc<WriteState>,
    /// All columns of the table.
    pub fields: Vec<StructField>,
    pub schema: SchemaRef,
    /// The same, but any column can be null.
    pub loose: SchemaRef,
    /// Where the lanes have each of them, if they do.
    pub from: Vec<Option<usize>>,
    pub partition_by: Vec<usize>,
    pub compression: Compression,
    pub max_rows: u64,
    pub max_bytes: u64,
}

/// A file that is complete.
#[derive(Clone, Serialize, Deserialize)]
pub struct Added {
    pub name: String,
    pub rows: u64,
    /// What the log will say about it.
    pub action: Value,
}

/// Where files with the same values of `partition_by` go.
pub struct Context {
    bound: BoundWriteContext,
    evaluator: Arc<dyn ExpressionEvaluator>,
    physical: SchemaRef,
}

impl Context {
    /// Which column of the files a column of the table is.
    pub fn place(&self, field: &StructField) -> Result<usize> {
        let name = field.physical_name(self.bound.column_mapping_mode());
        self.physical.index_of(name).map_err(fatal)
    }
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

/// A file with rows of one partition.
pub struct DataWriter {
    shape: Arc<Shape>,
    context: Arc<Context>,
    name: String,
    out: Shared,
    writer: ArrowWriter<Shared>,
    rows: u64,
}

/// The value of a column in one row.
pub fn scalar(ty: &Type, array: &dyn Array, i: usize) -> Result<Scalar> {
    use PrimitiveType as P;
    let Type::Primitive(plain) = ty else {
        return Err(fatal("only a plain value can be compared or name a folder"));
    };
    if array.is_null(i) {
        return Ok(Scalar::Null(ty.clone()));
    }
    let micros = || array.as_primitive::<TimestampMicrosecondType>().value(i);
    Ok(match plain {
        P::Boolean => Scalar::Boolean(array.as_boolean().value(i)),
        P::Byte => Scalar::Byte(array.as_primitive::<Int8Type>().value(i)),
        P::Short => Scalar::Short(array.as_primitive::<Int16Type>().value(i)),
        P::Integer => Scalar::Integer(array.as_primitive::<Int32Type>().value(i)),
        P::Long => Scalar::Long(array.as_primitive::<Int64Type>().value(i)),
        P::Float => Scalar::Float(array.as_primitive::<Float32Type>().value(i)),
        P::Double => Scalar::Double(array.as_primitive::<Float64Type>().value(i)),
        P::String => Scalar::String(array.as_string::<i32>().value(i).into()),
        P::Binary => Scalar::Binary(array.as_binary::<i32>().value(i).into()),
        P::Date => Scalar::Date(array.as_primitive::<Date32Type>().value(i)),
        P::Timestamp => Scalar::Timestamp(micros()),
        P::TimestampNtz => Scalar::TimestampNtz(micros()),
        P::Decimal(d) => {
            let bits = array.as_primitive::<Decimal128Type>().value(i);
            Scalar::decimal(bits, d.precision(), d.scale()).map_err(fatal)?
        }
        _ => return Err(fatal(format!("a value of {ty} cannot be compared"))),
    })
}

/// The values of a lane as the table has them.
fn convert(array: &ArrayRef, to: &Field) -> Result<ArrayRef> {
    let ty = to.data_type();
    if array.data_type() == ty {
        return Ok(array.clone());
    }
    if matches!(array.data_type(), DataType::FixedSizeBinary(_)) {
        // A UUID, as text.
        let text = |i| (!array.is_null(i)).then(|| json_value(array, i));
        let text = (0..array.len()).map(|i| text(i).and_then(|v| v.as_str().map(String::from)));
        return Ok(Arc::new(text.collect::<StringArray>()));
    }
    let options = CastOptions { safe: false, ..CastOptions::default() };
    cast_with_options(array, ty, &options)
        .map_err(|e| Error::new(ErrorClass::BadData, format!("column {:?}: {e}", to.name())))
}

impl Shape {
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

    /// Where rows with these values go.
    fn context(&self, batch: &RecordBatch, row: usize) -> Result<Context> {
        let mut builder = self.state.write_context_builder();
        if !self.partition_by.is_empty() {
            let one = |c: &usize| {
                let (field, column) = (&self.fields[*c], batch.column(*c));
                let value = scalar(field.data_type(), column, row)?;
                if value == Scalar::String(String::new()) {
                    let why = format!(
                        "column {:?} is in partition_by and has an empty text, which Delta cannot \
                         tell from null",
                        field.name()
                    );
                    return Err(Error::new(ErrorClass::BadData, why));
                }
                Ok((field.name().clone(), value))
            };
            let values = self.partition_by.iter().map(one).collect::<Result<HashMap<_, _>>>()?;
            builder = builder.with_partition_values(values);
        }
        let bound = builder.build().map_err(|e| self.files.explain(e))?;
        let evaluator = self.files.evaluation_handler().new_expression_evaluator(
            bound.logical_data_schema().clone(),
            bound.logical_to_physical(),
            Type::from(bound.physical_data_schema().as_ref().clone()),
        );
        let physical = arrow(bound.physical_data_schema()).map_err(fatal)?;
        Ok(Context { bound, evaluator: evaluator.map_err(fatal)?, physical })
    }

    pub fn begin(self: &Arc<Self>, context: Arc<Context>) -> Result<DataWriter> {
        let codec = match self.compression {
            Compression::ZSTD(_) => "zstd",
            Compression::SNAPPY => "snappy",
            Compression::GZIP(_) => "gz",
            Compression::LZ4_RAW => "lz4raw",
            _ => "uncompressed",
        };
        let folder = self.files.name(&context.bound.write_dir()).map_err(fatal)?;
        let unique = FileNamer::UuidParquet { prefix: None }.next_path().map_err(fatal)?;
        let unique = unique.trim_end_matches(".parquet");
        let name = format!("{folder}part-{unique}.{codec}.parquet");
        let out = self.files.folder().create(&self.lock, &name, self.max_bytes)?;
        let out = Shared(Arc::new(Mutex::new(Some(out))));
        let schema = context.physical.clone();
        let properties = WriterProperties::builder()
            .set_compression(self.compression)
            .set_created_by(PROGRAM.into())
            .set_max_row_group_row_count(Some(GROUP_ROWS))
            .build();
        let options = data_file_writer_options(&schema, context.bound.physical_data_schema());
        let options = options.map_err(fatal)?.with_properties(properties);
        let writer = ArrowWriter::try_new_with_options(out.clone(), schema, options);
        let writer = writer.map_err(failed)?;
        Ok(DataWriter { shape: self.clone(), context, name, out, writer, rows: 0 })
    }
}

fn batch_of(schema: SchemaRef, columns: Vec<ArrayRef>, rows: usize) -> Result<RecordBatch> {
    let options = RecordBatchOptions::new().with_row_count(Some(rows));
    RecordBatch::try_new_with_options(schema, columns, &options).map_err(fatal)
}

impl DataWriter {
    /// Rows with all columns of the table.
    fn write(&mut self, batch: &RecordBatch) -> Result<()> {
        let by = &self.shape.partition_by;
        let keep: Vec<_> = (0..batch.num_columns()).filter(|c| !by.contains(c)).collect();
        let batch = batch.project(&keep).map_err(fatal)?;
        let batch = self.context.evaluator.evaluate(&ArrowEngineData::new(batch));
        let batch = batch.and_then(ArrowEngineData::try_from_engine_data).map_err(fatal)?;
        self.put(&(*batch).into())
    }

    /// Rows as they are in the file.
    pub fn put(&mut self, batch: &RecordBatch) -> Result<()> {
        // The names within nested columns may differ in what nobody reads.
        let schema = self.context.physical.clone();
        let batch = batch_of(schema, batch.columns().to_vec(), batch.num_rows())?;
        self.writer.write(&batch).map_err(failed)?;
        self.rows += batch.num_rows() as u64;
        if self.writer.in_progress_size() >= GROUP_BYTES {
            self.writer.flush().map_err(failed)?;
        }
        Ok(())
    }

    fn is_full(&self) -> bool {
        let bytes = self.writer.bytes_written() + self.writer.in_progress_size();
        self.rows >= self.shape.max_rows || bytes as u64 >= self.shape.max_bytes
    }

    pub fn finish(mut self) -> Result<Added> {
        let meta = self.writer.finish().map_err(failed)?;
        let out = self.out.0.lock().unwrap().take().ok_or_else(|| fatal("lost the file"))?;
        let size = out.finish()?;
        let (files, bound) = (&self.shape.files, &self.context.bound);
        let path = bound.resolve_file_path(&files.url(&self.name)).map_err(fatal)?;
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default();
        let names = bound.stats_columns().iter().filter_map(|c| match c.path() {
            [name] => Some(name.as_str()),
            _ => None,
        });
        let action = json!({
            "path": path,
            "partitionValues": bound.physical_partition_values(),
            "size": size,
            "modificationTime": now.as_millis() as u64,
            "stats": statistics(meta, self.rows, names)?,
        });
        Ok(Added { name: self.name, rows: self.rows, action })
    }
}

/// What the log says about the values in a file.
fn statistics<'a>(
    meta: ParquetMetaData,
    rows: u64,
    names: impl Iterator<Item = &'a str>,
) -> Result<Value> {
    let meta = ArrowReaderMetadata::try_new(Arc::new(meta), reader_options()).map_err(broken)?;
    let (mut nulls, mut fields, mut min, mut max) = (Map::new(), vec![], vec![], vec![]);
    for name in names {
        let Some((root, field)) = meta.schema().column_with_name(name) else { continue };
        let Some(found) = bounds(&meta, root) else { continue };
        if let Some(sum) = found.nulls.iter().copied().sum::<Option<u64>>() {
            nulls.insert(name.into(), sum.into());
        }
        // Parquet leaves out NaN, and Delta counts it as the highest.
        let ordered = match field.data_type() {
            DataType::Utf8 | DataType::Date32 | DataType::Timestamp(..) => true,
            DataType::Decimal128(..) => true,
            other => other.is_integer(),
        };
        if ordered && !found.rows.is_empty() {
            let (low, high) = found.whole()?;
            fields.push(Field::new(name, low.data_type().clone(), true));
            min.push(low);
            max.push(high);
        }
    }
    let schema = Arc::new(Schema::new(fields));
    let write = |columns| -> Result<Value> {
        let mut out = vec![];
        let mut writer = LineDelimitedWriter::new(&mut out);
        writer.write(&batch_of(schema.clone(), columns, 1)?).map_err(fatal)?;
        writer.finish().map_err(fatal)?;
        serde_json::from_slice(&out).map_err(fatal)
    };
    let (min, max) = (write(min)?, write(max)?);
    Ok(json!({
        "numRecords": rows, "minValues": min, "maxValues": max, "nullCount": nulls,
        "tightBounds": true,
    }))
}

/// A file, and which row of the load each of its rows is, if that will be needed.
pub struct Written {
    pub added: Added,
    pub context: Arc<Context>,
    pub origin: Origin,
}

/// The numbers of rows in the load: their block, and the place in it.
type Origin = Vec<(u32, u32)>;

/// Gives rows to the files of their partitions.
pub struct Split {
    shape: Arc<Shape>,
    /// Of the columns of `partition_by`.
    converter: Option<RowConverter>,
    /// By the values of those. There is just one if there are none.
    open: HashMap<Option<OwnedRow>, (DataWriter, Origin)>,
    done: Vec<Written>,
}

impl Split {
    pub fn new(shape: Arc<Shape>) -> Result<Self> {
        let sort = |c: &usize| SortField::new(shape.schema.field(*c).data_type().clone());
        let by: Vec<_> = shape.partition_by.iter().map(sort).collect();
        let converter = match by.is_empty() {
            true => None,
            false => Some(RowConverter::new(by).map_err(fatal)?),
        };
        Ok(Self { shape, converter, open: HashMap::new(), done: vec![] })
    }

    fn close(&mut self, (writer, origin): (DataWriter, Origin)) -> Result<()> {
        let context = writer.context.clone();
        self.done.push(Written { added: writer.finish()?, context, origin });
        Ok(())
    }

    fn close_all(&mut self) -> Result<()> {
        let all: Vec<_> = self.open.drain().map(|(_, open)| open).collect();
        all.into_iter().try_for_each(|open| self.close(open))
    }

    /// Writes rows of one partition. `origin` is empty if nobody will ask.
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
                    (self.shape.begin(Arc::new(self.shape.context(batch, at)?))?, vec![])
                }
            };
            let room = usize::try_from(self.shape.max_rows - writer.rows).unwrap_or(usize::MAX);
            let end = batch.num_rows().min(at.saturating_add(room));
            writer.write(&batch.slice(at, end - at))?;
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
        let Some(converter) = &self.converter else { return self.put(None, batch, origin) };
        let by: Vec<_> = self.shape.partition_by.iter().map(|c| batch.column(*c).clone()).collect();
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

    pub fn finish(mut self) -> Result<Vec<Written>> {
        self.close_all()?;
        Ok(self.done)
    }
}

/// Reads a file that was just written, as it is.
pub fn again(
    shape: &Shape,
    written: &Written,
    mut each: impl FnMut(RecordBatch) -> Result<()>,
) -> Result<()> {
    let name = &written.added.name;
    let gone = || fatal(format!("{} is gone", shape.files.folder().shown(name)));
    let (file, size) = shape.files.folder().open(name)?.ok_or_else(gone)?;
    let input = elver_lake::input::Input::all(file, size);
    let options = reader_options().with_schema(written.context.physical.clone());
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

/// Where the lanes have the columns of the table. Refuses what cannot be written there.
pub fn find(
    fields: &[StructField],
    lane: &[elver_sdk::protocol::Field],
) -> Result<Vec<Option<usize>>> {
    let at = |field: &StructField| -> Result<Option<usize>> {
        let Some(i) = lane.iter().position(|l| l.name == *field.name()) else { return Ok(None) };
        if types::holds(field, &lane[i]) {
            return Ok(Some(i));
        }
        let why = format!(
            "column {:?} is {} in the table, which cannot hold the {:?} of the load; the Delta \
             library changes no types, so change it with another program, or load to a new table",
            field.name(),
            field.data_type(),
            lane[i].ty
        );
        Err(Error::new(ErrorClass::Schema, why))
    };
    fields.iter().map(at).collect()
}
