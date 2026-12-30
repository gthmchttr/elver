//! What a merge tells the log about files that lost rows, and which files it has to look at.

use crate::table::{DataFile, Table};
use crate::write::{scalar, Layout};
use delta_kernel::actions::deletion_vector::DeletionVectorDescriptor;
use delta_kernel::actions::deletion_vector_writer::{
    KernelDeletionVector, StreamingDeletionVectorWriter,
};
use delta_kernel::engine::arrow_data::ArrowEngineData;
use delta_kernel::engine_data::FilteredEngineData;
use delta_kernel::expressions::{Expression, Predicate, Scalar};
use delta_kernel::schema::StructField;
use elver_lake::fatal;
use elver_lake::keys::Span;
use elver_lake::merge::{ordered, Gone};
use elver_sdk::arrow::array::*;
use elver_sdk::Result;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

/// The files with rows between the lowest and the highest key.
pub fn near(table: &Table, key: &[StructField], spans: &[Span]) -> Result<Vec<DataFile>> {
    let mut all = vec![];
    let schema = table.arrow(key)?;
    for ((field, span), arrow) in key.iter().zip(spans).zip(schema.fields()) {
        if !ordered(arrow.data_type()) {
            continue;
        }
        let ends = span.ends()?;
        let end = |i| -> Result<Scalar> { scalar(field.data_type(), &ends, i) };
        let column = || Expression::column([field.name().as_str()]);
        all.push(column().ge(Expression::literal(end(0)?)));
        all.push(column().le(Expression::literal(end(1)?)));
    }
    let predicate = (!all.is_empty()).then(|| Arc::new(Predicate::and_from(all)));
    Ok(table.list(predicate)?.0)
}

/// What to tell the log about files that lost rows.
pub type Vectors = HashMap<String, DeletionVectorDescriptor>;

/// Writes down which rows are gone, in one file for all, whose name is the second result.
pub fn vectors(deleted: &[Gone], layout: &Layout) -> Result<(Vectors, Option<String>)> {
    if deleted.is_empty() {
        return Ok((HashMap::new(), None));
    }
    let mut builder = layout.state.write_context_builder();
    if !layout.partition_by.is_empty() {
        let null = |c: &usize| {
            let field = &layout.fields[*c];
            (field.name().clone(), Scalar::Null(field.data_type().clone()))
        };
        builder = builder.with_partition_values(layout.partition_by.iter().map(null).collect());
    }
    let context = builder.build().map_err(|e| layout.files.explain(e))?;
    let path = context.new_deletion_vector_path(String::new());
    let mut bytes = vec![];
    let mut writer = StreamingDeletionVectorWriter::new(&mut bytes);
    let mut out = HashMap::new();
    for gone in deleted {
        let mut vector = KernelDeletionVector::new();
        vector.add_deleted_row_indexes(gone.rows.iter().chain(&*gone.before));
        let written = writer.write_deletion_vector(vector).map_err(fatal)?;
        out.insert(gone.path.clone(), written.to_descriptor(&path));
    }
    writer.finalize().map_err(fatal)?;
    let name = layout.files.name(&path.absolute_path().map_err(fatal)?).map_err(fatal)?;
    layout.files.folder().put(&name, &bytes, true)?;
    Ok((out, Some(name)))
}

/// Of the files the log has, those that are gone.
pub fn removed(
    removed: &HashSet<String>,
    data: Vec<FilteredEngineData>,
) -> Result<Vec<FilteredEngineData>> {
    let some = |data: FilteredEngineData| {
        let (data, mut chosen) = data.into_parts();
        let data = ArrowEngineData::try_from_engine_data(data).map_err(fatal)?;
        let paths = data.record_batch().column_by_name("path");
        let paths = paths.and_then(|p| p.as_string_opt::<i32>());
        let paths = paths.ok_or_else(|| fatal("the log has files without a path"))?;
        chosen.resize(paths.len(), true);
        for (i, chosen) in chosen.iter_mut().enumerate() {
            *chosen &= paths.is_valid(i) && removed.contains(paths.value(i));
        }
        FilteredEngineData::try_new(data, chosen).map_err(fatal)
    };
    data.into_iter().map(some).collect()
}
