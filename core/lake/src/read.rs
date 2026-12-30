//! The rows of a table: those in its Parquet files, without the ones that were deleted.

use crate::broken;
use crate::input::Input;
use elver_files::handle::Handle;
use elver_sdk::arrow::record_batch::RecordBatch;
use elver_sdk::{Cancel, Error, ErrorClass, Result};
use parquet::arrow::arrow_reader::{
    ArrowReaderMetadata, ParquetRecordBatchReaderBuilder, RowSelection, RowSelector,
};
use parquet::arrow::ProjectionMask;
use std::ops::Range;
use std::sync::Arc;

/// About what one batch holds, before anything is known about its compression.
const BATCH_BYTES: u64 = 4 << 20;
const BATCH_ROWS: u64 = 64 << 10;

/// A part of a file: a row group, and rows in it.
pub type Part = (usize, Range<u64>);

/// One version of a table. Columns are counted as it has them.
pub trait Table: Send + Sync {
    /// A file with rows of the table.
    type File: Send + Sync;
    /// Columns to read, which are the same for all files.
    type Columns: Send + Sync;

    /// What the metadata of the table calls a file.
    fn path<'a>(&self, file: &'a Self::File) -> &'a str;
    /// What messages and saved rows call it.
    fn name<'a>(&self, file: &'a Self::File) -> &'a str {
        self.path(file)
    }
    /// Whether to go on with a null where a value within a nested one has no JSON.
    fn forgives(&self) -> bool {
        false
    }
    /// Opens a file and looks at its end. It stays open for as long as `file` is there.
    fn look<'a>(&self, file: &'a Self::File) -> Result<&'a Look>;
    /// `raw`: for rows that go into a file again.
    fn choose(&self, columns: &[usize], raw: bool) -> Result<Self::Columns>;
    /// Which column of the file the `i`th of `columns` is, if the file has it.
    fn root(&self, look: &Look, columns: &Self::Columns, i: usize) -> Option<usize>;
    /// Calls `each` with the rows that were not deleted, and the number of each in its file.
    fn rows(
        &self,
        file: &Self::File,
        columns: &Self::Columns,
        part: Part,
        cancel: &Cancel,
        each: &mut dyn FnMut(RecordBatch, Vec<u64>) -> Result<()>,
    ) -> Result<()>;
    /// Whether a request takes a while.
    fn is_far(&self) -> bool;
}

/// What a file has, found out only if its rows are needed.
#[derive(Clone)]
pub struct Look {
    pub handle: Handle,
    pub meta: ArrowReaderMetadata,
    /// The numbers of deleted rows, in order.
    pub deleted: Arc<Vec<u64>>,
    pub size: u64,
    /// The file as messages show it.
    pub shown: String,
}

impl Look {
    /// How many rows a row group has.
    pub fn count(&self, group: usize) -> u64 {
        self.meta.metadata().row_group(group).num_rows().max(0) as u64
    }

    /// Of all row groups.
    pub fn total(&self) -> u64 {
        (0..self.meta.metadata().num_row_groups()).map(|g| self.count(g)).sum()
    }

    /// Calls `each` with the rows of a part that were not deleted, with the columns of the file in
    /// `mask`, and the number of each row in the file.
    pub fn rows(
        &self,
        (group, range): Part,
        mask: ProjectionMask,
        cancel: &Cancel,
        mut each: impl FnMut(RecordBatch, Vec<u64>) -> Result<()>,
    ) -> Result<()> {
        let groups = self.meta.metadata().row_groups();
        let first = (0..group).map(|g| self.count(g)).sum::<u64>();
        let within = first + range.start..first + range.end;
        let (selection, numbers) = kept(&self.deleted, within, range.start);
        let leaves = 0..self.meta.parquet_schema().num_columns();
        let leaves = leaves.filter(|leaf| mask.leaf_included(*leaf));
        let input = Input::rows(
            self.handle.clone(),
            self.size,
            self.meta.metadata(),
            group,
            leaves.clone(),
            range,
        );
        let named = |e: Error| e.context(&self.shown);
        input.fetch().map_err(named)?;
        let bytes: i64 = leaves.map(|l| groups[group].column(l).uncompressed_size()).sum();
        let per_row = (bytes.max(0) as u64 / self.count(group).max(1)).max(1);
        let batch = (BATCH_BYTES / per_row).clamp(1, BATCH_ROWS);
        let reader =
            ParquetRecordBatchReaderBuilder::new_with_metadata(input.clone(), self.meta.clone())
                .with_projection(mask)
                .with_row_groups(vec![group])
                .with_row_selection(selection)
                .with_batch_size(batch as usize)
                .build()
                .map_err(|e| named(broken(e)))?;
        let mut numbers = numbers.into_iter();
        for batch in reader {
            cancel.check()?;
            let batch = batch.map_err(|e| {
                let bad = || Error::new(ErrorClass::BadData, e.to_string());
                named(input.failed().unwrap_or_else(bad))
            })?;
            let numbers: Vec<_> = numbers.by_ref().take(batch.num_rows()).collect();
            each(batch, numbers)?;
        }
        match numbers.len() {
            0 => Ok(()),
            left => {
                let why = format!("{left} rows are missing in row group {group}");
                Err(named(Error::new(ErrorClass::BadData, why)))
            }
        }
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
