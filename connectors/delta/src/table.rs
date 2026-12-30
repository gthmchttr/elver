//! One version of a table: its columns, its files, and the rows in them.

use crate::engine::{arrow, Files};
use crate::types;
use delta_kernel::engine::arrow_data::ArrowEngineData;
use delta_kernel::engine::arrow_utils::{fixup_parquet_read, parquet_read_plan};
use delta_kernel::engine::reader_options;
use delta_kernel::engine_data::FilteredEngineData;
use delta_kernel::expressions::{Expression, PredicateRef};
use delta_kernel::scan::state::{DvInfo, ScanFile};
use delta_kernel::schema::{DataType as Type, SchemaRef, StructField, StructType};
use delta_kernel::snapshot::{Snapshot, SnapshotRef};
use delta_kernel::table_features::{ColumnMappingMode, TableFeature};
use delta_kernel::Engine;
use elver_files::handle::Handle;
use elver_lake::broken;
use elver_lake::folder::Folder;
use elver_lake::input::Input;
use elver_sdk::arrow::record_batch::RecordBatch;
use elver_sdk::protocol::{ErrorClass, Field};
use elver_sdk::{Cancel, Error, Result};
use parquet::arrow::arrow_reader::{
    ArrowReaderMetadata, ParquetRecordBatchReaderBuilder, RowSelection, RowSelector,
};
use parquet::arrow::ProjectionMask;
use std::collections::HashMap;
use std::ops::Range;
use std::sync::{Arc, OnceLock};

pub const LOG: &str = "_delta_log";

/// About what one batch holds, before anything is known about its compression.
const BATCH_BYTES: u64 = 4 << 20;
const BATCH_ROWS: u64 = 64 << 10;

#[derive(Clone)]
pub struct Table {
    pub files: Files,
    pub snapshot: SnapshotRef,
}

/// A file with rows of the table.
pub struct DataFile {
    /// As the log has it.
    pub path: String,
    pub name: String,
    pub size: u64,
    /// Without those that were deleted, if that is known.
    pub rows: Option<u64>,
    values: HashMap<String, String>,
    deleted: DvInfo,
    look: OnceLock<Look>,
}

/// What a file has, found out only if its rows are needed.
#[derive(Clone)]
pub struct Look {
    pub handle: Handle,
    pub meta: ArrowReaderMetadata,
    /// The numbers of deleted rows, in order.
    pub deleted: Arc<Vec<u64>>,
    size: u64,
}

/// Columns to read, which are the same for all files.
pub struct Columns {
    pub fields: Vec<StructField>,
    pub physical: SchemaRef,
    /// The name in the files, and whether the value belongs to a file as a whole.
    names: Vec<(String, bool)>,
    /// What the rows come out as.
    out: StructType,
}

impl Columns {
    /// The name of a column in the files, if they have it.
    pub fn name(&self, column: usize) -> Option<&str> {
        let (name, whole) = &self.names[column];
        (!whole).then_some(name)
    }
}

pub fn fatal(e: impl std::fmt::Display) -> Error {
    Error::fatal(e.to_string())
}

impl Table {
    /// The newest version, or a certain one. `None` if there is no table.
    pub fn open(folder: &Folder, version: Option<u64>) -> Result<Option<Self>> {
        let files = Files::new(folder.clone());
        let log = |name: &str| name.ends_with(".json") || name.contains(".checkpoint.");
        if !folder.list(LOG)?.iter().any(|item| log(&item.name)) {
            return Ok(None);
        }
        let mut builder = Snapshot::builder_for(files.root());
        if let Some(version) = version {
            builder = builder.at_version(version);
        }
        let snapshot = builder.build(&files).map_err(|e| files.explain(e))?;
        Ok(Some(Self { files, snapshot }))
    }

    pub fn version(&self) -> u64 {
        self.snapshot.version()
    }

    /// Different for every table, also for one that took the place of another.
    pub fn id(&self) -> &str {
        self.snapshot.table_configuration().metadata().id()
    }

    pub fn schema(&self) -> SchemaRef {
        self.snapshot.schema()
    }

    pub fn partition_by(&self) -> &[String] {
        self.snapshot.table_configuration().logical_partition_columns()
    }

    pub fn property(&self, name: &str) -> Option<&str> {
        let all = self.snapshot.table_configuration().metadata().configuration();
        all.get(name).map(String::as_str)
    }

    pub fn is_on(&self, name: &str) -> bool {
        self.property(name).is_some_and(|v| v.eq_ignore_ascii_case("true"))
    }

    pub fn supports(&self, feature: &TableFeature) -> bool {
        self.snapshot.table_configuration().is_feature_supported(feature)
    }

    fn mapping(&self) -> ColumnMappingMode {
        self.snapshot.table_configuration().column_mapping_mode()
    }

    /// The columns as Elver has them. `sink`: for one that writes them.
    pub fn columns(&self, sink: bool) -> Result<Vec<Field>> {
        let field = |f: &StructField| {
            let ty = types::from_delta(f, sink).ok_or_else(|| {
                let why = format!(
                    "column {:?} is {}, which Elver has no type for; leave it out with a view or \
                     another tool",
                    f.name(),
                    f.data_type()
                );
                Error::new(ErrorClass::Schema, why)
            })?;
            Ok(Field::new(f.name(), ty, f.is_nullable()))
        };
        self.schema().fields().map(field).collect()
    }

    /// The files that may have rows for which this is true, and what the log says about them.
    pub fn list(
        &self,
        predicate: Option<PredicateRef>,
    ) -> Result<(Vec<DataFile>, Vec<FilteredEngineData>)> {
        let files = &self.files;
        let explain = |e: delta_kernel::Error| files.explain(e);
        let scan = self.snapshot.clone().scan_builder().with_predicate(predicate).build();
        let scan = scan.map_err(explain)?;
        let (mut out, mut data) = (vec![], vec![]);
        for found in scan.scan_metadata(files).map_err(explain)? {
            let found = found.map_err(explain)?;
            out = found.visit_scan_files(out, Vec::push).map_err(|e| files.explain(e))?;
            data.push(found.scan_files);
        }
        let file = |f: ScanFile| -> Result<DataFile> {
            let url = files.root().join(&f.path).map_err(|e| files.explain(e))?;
            let gone = f.dv_info.cardinality().map_err(|e| files.explain(e))?.unwrap_or(0);
            Ok(DataFile {
                name: files.name(&url).map_err(|e| files.explain(e))?,
                path: f.path,
                size: f.size.max(0) as u64,
                rows: f.stats.map(|s| s.num_records.saturating_sub(gone)),
                values: f.partition_values,
                deleted: f.dv_info,
                look: OnceLock::new(),
            })
        };
        Ok((out.into_iter().map(file).collect::<Result<_>>()?, data))
    }

    /// The file by itself, for one that the log only adds.
    pub fn file(&self, path: &str, size: u64, values: HashMap<String, String>) -> Result<DataFile> {
        let files = &self.files;
        let url = files.root().join(path).map_err(|e| files.explain(e))?;
        Ok(DataFile {
            path: path.into(),
            name: files.name(&url).map_err(|e| files.explain(e))?,
            size,
            rows: None,
            values,
            deleted: DvInfo::default(),
            look: OnceLock::new(),
        })
    }

    pub fn wanted(&self, mut fields: Vec<StructField>) -> Result<Columns> {
        let mode = self.mapping();
        // Files may have nulls where the table forbids them, which is for the reader to say.
        fields.iter_mut().for_each(|f| f.nullable = true);
        let whole = |f: &StructField| self.partition_by().contains(f.name());
        let names = fields.iter().map(|f| (f.physical_name(mode).to_string(), whole(f))).collect();
        let physical = fields.iter().filter(|f| !whole(f)).map(|f| f.make_physical(mode));
        let physical = physical.collect::<delta_kernel::KernelResult<Vec<_>>>().map_err(fatal)?;
        let physical = Arc::new(StructType::try_new(physical).map_err(fatal)?);
        let out = StructType::try_new(fields.iter().cloned()).map_err(fatal)?;
        Ok(Columns { fields, physical, names, out })
    }

    /// The same, but named as in the files.
    pub fn unnamed(&self, fields: Vec<StructField>) -> Result<Columns> {
        let columns = self.wanted(fields)?;
        Ok(Columns { out: columns.physical.as_ref().clone(), ..columns })
    }

    /// Opens a file and looks at its end. It stays open for as long as `file` is there.
    pub fn look<'a>(&self, file: &'a DataFile) -> Result<&'a Look> {
        if let Some(look) = file.look.get() {
            return Ok(look);
        }
        let (folder, files) = (self.files.folder(), &self.files);
        let gone = || {
            let why = format!(
                "{} is gone, though version {} of the table has it; it was removed by VACUUM",
                folder.shown(&file.name),
                self.version()
            );
            Error::new(ErrorClass::Transient, why)
        };
        let (handle, size) = folder.open(&file.name)?.ok_or_else(gone)?;
        let input = Input::look(handle.clone(), size);
        let meta = input.metadata(reader_options);
        let meta = meta.map_err(|e| e.context(folder.shown(&file.name)))?;
        let deleted = file.deleted.get_row_indexes(files, files.root());
        let mut deleted = deleted.map_err(|e| files.explain(e))?.unwrap_or_default();
        deleted.sort_unstable();
        let look = Look { handle, meta, deleted: Arc::new(deleted), size };
        Ok(file.look.get_or_init(|| look))
    }

    /// Calls `each` with the rows of a part of a row group that were not deleted, and the number of
    /// each in its file.
    pub fn rows(
        &self,
        file: &DataFile,
        columns: &Columns,
        (group, range): (usize, Range<u64>),
        cancel: &Cancel,
        mut each: impl FnMut(RecordBatch, Vec<u64>) -> Result<()>,
    ) -> Result<()> {
        let folder = self.files.folder().with(cancel);
        let named = |e: Error| e.context(folder.shown(&file.name));
        let look = self.look(file)?;
        let groups = look.meta.metadata().row_groups();
        let first = groups[..group].iter().map(|g| g.num_rows().max(0) as u64).sum::<u64>();
        let within = first + range.start..first + range.end;
        let (selection, numbers) = kept(&look.deleted, within, range.start);

        let plan = parquet_read_plan(&columns.physical, &look.meta).map_err(|e| named(fatal(e)))?;
        let (order, mask) = plan;
        let mask = mask.unwrap_or_else(ProjectionMask::all);
        let leaves = 0..look.meta.parquet_schema().num_columns();
        let leaves = leaves.filter(|leaf| mask.leaf_included(*leaf));
        let input = Input::rows(
            look.handle.clone(),
            look.size,
            look.meta.metadata(),
            group,
            leaves.clone(),
            range,
        );
        input.fetch().map_err(named)?;
        let bytes: i64 = leaves.map(|l| groups[group].column(l).uncompressed_size()).sum();
        let per_row = (bytes.max(0) as u64 / (groups[group].num_rows().max(1) as u64)).max(1);
        let batch = (BATCH_BYTES / per_row).clamp(1, BATCH_ROWS);
        let reader =
            ParquetRecordBatchReaderBuilder::new_with_metadata(input.clone(), look.meta.clone())
                .with_projection(mask)
                .with_row_groups(vec![group])
                .with_row_selection(selection)
                .with_batch_size(batch as usize)
                .build()
                .map_err(|e| named(broken(e)))?;

        let evaluator = self.files.evaluation_handler().new_expression_evaluator(
            columns.physical.clone(),
            Arc::new(self.values(file, columns)?),
            Type::from(columns.out.clone()),
        );
        let evaluator = evaluator.map_err(|e| self.files.explain(e))?;
        let mut numbers = numbers.into_iter();
        for batch in reader {
            cancel.check()?;
            let batch = batch.map_err(|e| {
                let bad = || Error::new(ErrorClass::BadData, e.to_string());
                named(input.failed().unwrap_or_else(bad))
            })?;
            let numbers: Vec<_> = numbers.by_ref().take(batch.num_rows()).collect();
            let batch = fixup_parquet_read(batch, &order, None, None, Some(&columns.physical))
                .and_then(|batch| evaluator.evaluate(&batch))
                .and_then(ArrowEngineData::try_from_engine_data)
                .map_err(|e| named(Error::new(ErrorClass::BadData, e.to_string())))?;
            each((*batch).into(), numbers)?;
        }
        match numbers.len() {
            0 => Ok(()),
            left => {
                let why = format!("{left} rows are missing in row group {group}");
                Err(named(Error::new(ErrorClass::BadData, why)))
            }
        }
    }

    /// What makes the columns of the table out of those of a file.
    fn values(&self, file: &DataFile, columns: &Columns) -> Result<Expression> {
        let one = |(field, (name, whole)): (&StructField, &(String, bool))| {
            if !whole {
                return Ok(Expression::column([name.as_str()]));
            }
            let Type::Primitive(ty) = field.data_type() else {
                return Err(fatal("a folder can only have a plain value"));
            };
            let value = file.values.get(name).map_or("", String::as_str);
            let value = ty.parse_scalar(value).map_err(|e| self.files.explain(e))?;
            Ok(Expression::literal(value))
        };
        let all = columns.fields.iter().zip(&columns.names).map(one);
        Ok(Expression::struct_from(all.collect::<Result<Vec<_>>>()?))
    }

    /// The columns with these names as Arrow has them.
    pub fn arrow(&self, fields: &[StructField]) -> Result<elver_sdk::arrow::datatypes::SchemaRef> {
        arrow(&StructType::try_new(fields.iter().cloned()).map_err(fatal)?).map_err(fatal)
    }
}

/// Which rows of a row group are left, where the group begins `skip` rows before `rows`.
fn kept(deleted: &[u64], rows: Range<u64>, skip: u64) -> (RowSelection, Vec<u64>) {
    let from = deleted.partition_point(|d| *d < rows.start);
    let to = deleted.partition_point(|d| *d < rows.end);
    let mut selectors = vec![RowSelector::skip(skip as usize)];
    let mut numbers = Vec::with_capacity((rows.end - rows.start) as usize);
    let mut at = rows.start;
    for gone in deleted[from..to].iter().copied().chain([rows.end]) {
        selectors.push(RowSelector::select((gone - at) as usize));
        numbers.extend(at..gone);
        if gone < rows.end {
            selectors.push(RowSelector::skip(1));
        }
        at = gone + 1;
    }
    (selectors.into(), numbers)
}
