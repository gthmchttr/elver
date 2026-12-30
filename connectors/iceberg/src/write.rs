//! How the data files of an Iceberg table look, and what a manifest says about them.

use crate::files::Files;
use crate::manifest::{self, File, Part, DATA};
use crate::spec::{Column, Plain, Spec};
use crate::table::options;
use crate::transform::Transform;
use crate::values::Datum;
use elver_files::handle::Handle;
use elver_lake::folder::{Lock, Out};
use elver_lake::merge::ordered;
use elver_lake::statistics::bounds;
use elver_lake::write;
use elver_lake::{broken, fatal};
use elver_sdk::arrow::array::*;
use elver_sdk::arrow::datatypes::SchemaRef;
use elver_sdk::arrow::record_batch::RecordBatch;
use elver_sdk::Result;
use parquet::arrow::arrow_reader::ArrowReaderMetadata;
use parquet::arrow::arrow_writer::ArrowWriterOptions;
use parquet::file::metadata::ParquetMetaData;
use std::collections::BTreeMap;
use std::sync::Arc;
use uuid::Uuid;

pub const PROGRAM: &str = concat!("elver-connector-iceberg ", env!("CARGO_PKG_VERSION"));

pub struct Layout {
    pub files: Files,
    pub lock: Arc<Lock>,
    /// All columns of the table, with their ids.
    pub schema: SchemaRef,
    pub columns: Vec<Column>,
    pub spec: Spec,
    /// The types of its fields.
    pub types: Vec<Plain>,
    /// The column of each.
    pub sources: Vec<Option<usize>>,
}

pub fn writer_options() -> ArrowWriterOptions {
    ArrowWriterOptions::new().with_skip_arrow_metadata(true)
}

impl Layout {
    /// The value of each field for these rows. `None` for one that is not used any more.
    fn values(&self, rows: &RecordBatch) -> Result<Vec<Option<ArrayRef>>> {
        let one = |(field, source): (&crate::spec::PartField, &Option<usize>)| {
            if field.transform == Transform::Void {
                return Ok(None);
            }
            let source = source.ok_or_else(|| fatal("the table is divided by a missing column"))?;
            field.transform.apply(rows.column(source)).map(Some)
        };
        self.spec.fields.iter().zip(&self.sources).map(one).collect()
    }
}

impl write::Layout for Layout {
    const PROGRAM: &'static str = PROGRAM;
    type Part = Part;
    type Action = File;

    fn by(&self, rows: &RecordBatch) -> Result<Vec<ArrayRef>> {
        Ok(self.values(rows)?.into_iter().flatten().collect())
    }

    fn part(&self, rows: &RecordBatch, row: usize) -> Result<Part> {
        let values = self.values(&rows.slice(row, 1))?.into_iter();
        values.map(|v| v.map_or(Ok(None), |v| Datum::at(&v, 0))).collect()
    }

    fn create(&self, _: &Part, codec: &str, most: u64) -> Result<(String, Out)> {
        let name = format!("data/{}.{codec}.parquet", Uuid::new_v4());
        let out = self.files.folder().create(&self.lock, &name, most)?;
        Ok((name, out))
    }

    fn schema(&self, _: &Part) -> SchemaRef {
        self.schema.clone()
    }

    fn options(&self, _: &Part) -> Result<ArrowWriterOptions> {
        Ok(writer_options())
    }

    fn physical(&self, _: &Part, rows: RecordBatch) -> Result<RecordBatch> {
        Ok(rows)
    }

    fn column(&self, _: &Part, column: usize) -> Result<usize> {
        Ok(column)
    }

    fn action(
        &self,
        part: &Part,
        name: &str,
        size: u64,
        rows: u64,
        meta: ParquetMetaData,
    ) -> Result<File> {
        let mut file = File {
            content: DATA,
            path: self.files.path(name),
            format: "PARQUET".into(),
            part: part.clone(),
            rows: rows as i64,
            size: size as i64,
            order: Some(0),
            ..manifest::File::default()
        };
        let begins = meta.row_groups().iter().filter_map(|g| {
            let first = g.columns().first()?;
            Some(first.dictionary_page_offset().unwrap_or(first.data_page_offset()))
        });
        file.splits = begins.collect();
        let meta = ArrowReaderMetadata::try_new(Arc::new(meta), options()).map_err(broken)?;
        let mut sizes = BTreeMap::new();
        for leaf in 0..meta.parquet_schema().num_columns() {
            let about = meta.parquet_schema().column(leaf);
            let info = about.self_type().get_basic_info();
            if info.has_id() {
                let groups = meta.metadata().row_groups().iter();
                let size = groups.map(|g| g.column(leaf).compressed_size()).sum::<i64>();
                sizes.insert(info.id(), size);
            }
        }
        file.sizes = sizes;
        for (root, column) in self.columns.iter().enumerate() {
            if column.plain().is_none() {
                continue;
            }
            file.values.insert(column.id, rows as i64);
            let Some(found) = bounds(&meta, root) else { continue };
            if let Some(sum) = found.nulls.iter().copied().sum::<Option<u64>>() {
                file.nulls.insert(column.id, sum as i64);
            }
            if !ordered(self.schema.field(root).data_type()) || found.rows.is_empty() {
                continue;
            }
            let (low, high) = found.whole()?;
            for (end, map) in [(low, &mut file.lower), (high, &mut file.upper)] {
                if let Some(value) = Datum::at(&end, 0)? {
                    map.insert(column.id, value.to_bytes());
                }
            }
        }
        Ok(file)
    }

    fn open(&self, name: &str) -> Result<Option<(Handle, u64)>> {
        self.files.folder().open(name)
    }

    fn shown(&self, name: &str) -> String {
        self.files.folder().shown(name)
    }
}
