//! What a Parquet file says about the values in it.

use elver_sdk::arrow::array::{new_null_array, Array, ArrayRef};
use elver_sdk::arrow::compute::{sort_to_indices, take, SortOptions};
use elver_sdk::arrow::datatypes::DataType;
use elver_sdk::Result;
use parquet::arrow::arrow_reader::statistics::StatisticsConverter;
use parquet::arrow::arrow_reader::ArrowReaderMetadata;
use parquet::basic::Type as Physical;

/// Of one column in each row group.
pub struct Bounds {
    /// Null where nothing is known, or no value is there.
    pub min: ArrayRef,
    pub max: ArrayRef,
    /// The highest value itself, not only something above it.
    pub exact: Vec<bool>,
    pub nulls: Vec<Option<u64>>,
    pub rows: Vec<u64>,
}

/// Those of a column of the file. `None` if they cannot be trusted or compared.
pub fn bounds(meta: &ArrowReaderMetadata, root: usize) -> Option<Bounds> {
    let (field, descr) = (meta.schema().field(root), meta.parquet_schema());
    if !descr.root_schema().get_fields()[root].is_primitive() {
        return None;
    }
    let leaf = (0..descr.num_columns()).find(|i| descr.get_column_root_idx(*i) == root)?;
    let groups = meta.metadata().row_groups();
    let of = |g: usize| groups[g].column(leaf).statistics();
    // Those of old programs may be in the wrong order. Without any value, all look like that.
    let old = |s: &parquet::file::statistics::Statistics| {
        s.is_min_max_deprecated() && (s.min_bytes_opt().is_some() || s.max_bytes_opt().is_some())
    };
    if descr.column(leaf).physical_type() == Physical::INT96
        || (0..groups.len()).any(|g| of(g).is_some_and(old))
    {
        return None;
    }
    let text = matches!(
        field.data_type(),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View | DataType::Dictionary(..)
    );
    let converter = StatisticsConverter::try_new(field.name(), meta.schema(), descr).ok()?;
    Some(Bounds {
        min: converter.row_group_mins(groups).ok()?,
        max: converter.row_group_maxes(groups).ok()?,
        exact: (0..groups.len())
            .map(|g| !text || of(g).is_some_and(|s| s.max_is_exact()))
            .collect(),
        nulls: (0..groups.len()).map(|g| of(g).and_then(|s| s.null_count_opt())).collect(),
        rows: groups.iter().map(|g| g.num_rows().max(0) as u64).collect(),
    })
}

impl Bounds {
    /// Of the whole file, in arrays of one value. Null if they are not known.
    pub fn whole(&self) -> Result<(ArrayRef, ArrayRef)> {
        let known = |g: usize| {
            (self.min.is_valid(g) && self.max.is_valid(g)) || self.nulls[g] == Some(self.rows[g])
        };
        if !(0..self.rows.len()).all(known) {
            let null = new_null_array(self.min.data_type(), 1);
            return Ok((null.clone(), null));
        }
        let end = |array: &ArrayRef, descending| {
            let options = SortOptions { descending, nulls_first: false };
            let first = sort_to_indices(array, Some(options), Some(1))?;
            take(array, &first, None)
        };
        let ends = end(&self.min, false).and_then(|min| Ok((min, end(&self.max, true)?)));
        ends.map_err(|e| elver_sdk::Error::fatal(e.to_string()))
    }
}
