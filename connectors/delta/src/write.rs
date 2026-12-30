//! How the data files of a Delta table look, and what the log says about them.

use crate::engine::{arrow, Files};
use crate::types;
use delta_kernel::engine::arrow_data::ArrowEngineData;
use delta_kernel::engine::{data_file_writer_options, reader_options};
use delta_kernel::expressions::Scalar;
use delta_kernel::file_namer::FileNamer;
use delta_kernel::schema::{DataType as Type, PrimitiveType, StructField};
use delta_kernel::transaction::{BoundWriteContext, WriteState};
use delta_kernel::{Engine, ExpressionEvaluator};
use elver_files::handle::Handle;
use elver_lake::folder::{Lock, Out};
use elver_lake::statistics::bounds;
use elver_lake::write::{self, batch_of};
use elver_lake::{broken, fatal};
use elver_sdk::arrow::array::*;
use elver_sdk::arrow::datatypes::*;
use elver_sdk::arrow::json::LineDelimitedWriter;
use elver_sdk::arrow::record_batch::RecordBatch;
use elver_sdk::protocol::ErrorClass;
use elver_sdk::{Error, Result};
use parquet::arrow::arrow_reader::ArrowReaderMetadata;
use parquet::arrow::arrow_writer::ArrowWriterOptions;
use parquet::file::metadata::ParquetMetaData;
use serde_json::{json, Map, Value};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

pub const PROGRAM: &str = concat!("elver-connector-delta ", env!("CARGO_PKG_VERSION"));

pub struct Layout {
    pub files: Files,
    pub lock: Arc<Lock>,
    pub state: Arc<WriteState>,
    /// All columns of the table.
    pub fields: Vec<StructField>,
    pub partition_by: Vec<usize>,
}

/// Where files with the same values of `partition_by` go.
pub struct Context {
    bound: BoundWriteContext,
    evaluator: Arc<dyn ExpressionEvaluator>,
    physical: SchemaRef,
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

impl write::Layout for Layout {
    const PROGRAM: &'static str = PROGRAM;
    type Part = Context;
    type Action = Value;

    fn by(&self, rows: &RecordBatch) -> Result<Vec<ArrayRef>> {
        Ok(self.partition_by.iter().map(|c| rows.column(*c).clone()).collect())
    }

    /// Where rows with these values go.
    fn part(&self, batch: &RecordBatch, row: usize) -> Result<Context> {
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

    fn create(&self, context: &Context, codec: &str, most: u64) -> Result<(String, Out)> {
        let folder = self.files.name(&context.bound.write_dir()).map_err(fatal)?;
        let unique = FileNamer::UuidParquet { prefix: None }.next_path().map_err(fatal)?;
        let unique = unique.trim_end_matches(".parquet");
        let name = format!("{folder}part-{unique}.{codec}.parquet");
        let out = self.files.folder().create(&self.lock, &name, most)?;
        Ok((name, out))
    }

    fn schema(&self, context: &Context) -> SchemaRef {
        context.physical.clone()
    }

    fn options(&self, context: &Context) -> Result<ArrowWriterOptions> {
        data_file_writer_options(&context.physical, context.bound.physical_data_schema())
            .map_err(fatal)
    }

    fn physical(&self, context: &Context, rows: RecordBatch) -> Result<RecordBatch> {
        let by = &self.partition_by;
        let keep: Vec<_> = (0..rows.num_columns()).filter(|c| !by.contains(c)).collect();
        let batch = rows.project(&keep).map_err(fatal)?;
        let batch = context.evaluator.evaluate(&ArrowEngineData::new(batch));
        let batch = batch.and_then(ArrowEngineData::try_from_engine_data).map_err(fatal)?;
        Ok((*batch).into())
    }

    fn column(&self, context: &Context, column: usize) -> Result<usize> {
        let name = self.fields[column].physical_name(context.bound.column_mapping_mode());
        context.physical.index_of(name).map_err(fatal)
    }

    fn action(
        &self,
        context: &Context,
        name: &str,
        size: u64,
        rows: u64,
        meta: ParquetMetaData,
    ) -> Result<Value> {
        let bound = &context.bound;
        let path = bound.resolve_file_path(&self.files.url(name)).map_err(fatal)?;
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default();
        let names = bound.stats_columns().iter().filter_map(|c| match c.path() {
            [name] => Some(name.as_str()),
            _ => None,
        });
        Ok(json!({
            "path": path,
            "partitionValues": bound.physical_partition_values(),
            "size": size,
            "modificationTime": now.as_millis() as u64,
            "stats": statistics(meta, rows, names)?,
        }))
    }

    fn open(&self, name: &str) -> Result<Option<(Handle, u64)>> {
        self.files.folder().open(name)
    }

    fn shown(&self, name: &str) -> String {
        self.files.folder().shown(name)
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
