//! Finding the rows of a table that a load replaces or deletes. Files are skipped by what the log
//! and their row groups say about the key, and of the others only the key is read.

use crate::table::{fatal, Columns, DataFile, Table};
use crate::write::{again, scalar, Added, Shape, Written};
use delta_kernel::actions::deletion_vector::DeletionVectorDescriptor;
use delta_kernel::actions::deletion_vector_writer::{
    KernelDeletionVector, StreamingDeletionVectorWriter,
};
use delta_kernel::engine::arrow_data::ArrowEngineData;
use delta_kernel::engine_data::FilteredEngineData;
use delta_kernel::expressions::{Expression, Predicate, Scalar};
use delta_kernel::schema::{DataType as Type, PrimitiveType, StructField};
use elver_lake::keys::{Keys, Span};
use elver_lake::statistics::bounds;
use elver_sdk::arrow::array::*;
use elver_sdk::arrow::compute::{cast, concat, filter_record_batch, take};
use elver_sdk::arrow::datatypes::DataType;
use elver_sdk::arrow::record_batch::RecordBatch;
use elver_sdk::{Cancel, Result};
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Mutex};

/// Whether statistics about such a column can be trusted: those about floats leave out NaN.
fn ordered(ty: &Type) -> bool {
    use PrimitiveType as P;
    let Type::Primitive(ty) = ty else { return false };
    !matches!(ty, P::Float | P::Double | P::Binary | P::Boolean)
}

/// Columns that the table has and the load does not, which keep their values.
#[derive(Default)]
struct Kept {
    /// Where the new row is: its block, and its number there.
    rows: HashMap<(u32, u32), u32>,
    values: Vec<RecordBatch>,
    count: u32,
}

/// What a merge does to the files a table already has.
#[derive(Default)]
pub struct Found {
    /// All rows of these are gone, by path.
    removed: HashSet<String>,
    /// The rows that are gone in the others, with those that were before.
    deleted: Vec<(String, Vec<u64>)>,
    kept: Kept,
}

/// The columns of a key, and what is known about the values to look for.
struct Search<'a> {
    table: &'a Table,
    keys: &'a Keys,
    key: Columns,
    spans: Vec<Span>,
    types: Vec<DataType>,
    /// Those to keep.
    others: Option<Columns>,
    cancel: &'a Cancel,
}

/// Only rows between the lowest and the highest key are of interest.
fn between(fields: &[StructField], spans: &[Span]) -> Result<Option<Predicate>> {
    let mut all = vec![];
    for (field, span) in fields.iter().zip(spans).filter(|(f, _)| ordered(f.data_type())) {
        let ends = span.ends()?;
        let end = |i| -> Result<Scalar> { scalar(field.data_type(), &ends, i) };
        let column = || Expression::column([field.name().as_str()]);
        all.push(column().ge(Expression::literal(end(0)?)));
        all.push(column().le(Expression::literal(end(1)?)));
    }
    Ok((!all.is_empty()).then(|| Predicate::and_from(all)))
}

/// Looks for the keys of a load. `key` and `others` are columns of the table.
pub fn search(
    table: &Table,
    keys: &Keys,
    key: Vec<StructField>,
    others: Vec<StructField>,
    cancel: &Cancel,
) -> Result<Found> {
    if keys.is_empty() {
        return Ok(Found::default());
    }
    let spans = keys.spans()?;
    let predicate = between(&key, &spans)?;
    let (files, _) = table.list(predicate.map(Arc::new))?;
    let types = table.arrow(&key)?.fields().iter().map(|f| f.data_type().clone()).collect();
    let others = match others.is_empty() {
        true => None,
        false => Some(table.unnamed(others)?),
    };
    let search = Search { table, keys, key: table.wanted(key)?, spans, types, others, cancel };
    let out = Mutex::new(Found::default());
    let next = AtomicUsize::new(0);
    let work = || -> Result<()> {
        while let Some(file) = files.get(next.fetch_add(1, Relaxed)) {
            cancel.check()?;
            search.file(file, &out)?;
        }
        Ok(())
    };
    let cores = std::thread::available_parallelism().map_or(2, usize::from);
    // Far away, most of the time is spent waiting.
    let threads = if table.files.folder().is_far() { cores * 4 } else { cores };
    std::thread::scope(|s| {
        let all: Vec<_> = (0..threads.min(files.len())).map(|_| s.spawn(work)).collect();
        let ends = all.into_iter().map(|t| t.join().map_err(|_| fatal("a thread failed"))?);
        ends.collect::<Vec<_>>().into_iter().collect::<Result<()>>()
    })?;
    Ok(out.into_inner().unwrap())
}

impl Search<'_> {
    /// The row groups that may have one of the keys.
    fn groups(&self, file: &DataFile) -> Result<Vec<usize>> {
        let meta = &self.table.look(file)?.meta;
        let mut may = vec![true; meta.metadata().num_row_groups()];
        for (i, field) in self.key.fields.iter().enumerate() {
            let name = self.key.name(i);
            let known = name.and_then(|name| meta.schema().index_of(name).ok());
            let known = known.filter(|_| ordered(field.data_type()));
            let Some(found) = known.and_then(|root| bounds(meta, root)) else { continue };
            // The file may have a narrower type. A bound that does not fit is null, which is no
            // statement.
            let as_key = |a: &ArrayRef| cast(a, &self.types[i]);
            let (Ok(min), Ok(max)) = (as_key(&found.min), as_key(&found.max)) else { continue };
            let met = self.spans[i].meets(&min, &max)?;
            may.iter_mut().zip(met).for_each(|(may, met)| *may &= met);
        }
        Ok((0..may.len()).filter(|g| may[*g]).collect())
    }

    fn file(&self, file: &DataFile, out: &Mutex<Found>) -> Result<()> {
        let groups = self.groups(file)?;
        let look = self.table.look(file)?;
        let rows = |g: usize| look.meta.metadata().row_group(g).num_rows().max(0) as u64;
        let mut gone = vec![];
        for g in groups {
            // The numbers of the rows that others replace, and which.
            let mut met = vec![];
            self.table.rows(file, &self.key, (g, 0..rows(g)), self.cancel, |batch, numbers| {
                self.keys.find(batch.columns(), |i, row| {
                    gone.push(numbers[i]);
                    if self.others.is_some() && !row.deleted {
                        met.push((numbers[i], (row.block, row.row)));
                    }
                })
            })?;
            let Some(others) = self.others.as_ref().filter(|_| !met.is_empty()) else { continue };
            self.table.rows(file, others, (g, 0..rows(g)), self.cancel, |batch, numbers| {
                let first = met.partition_point(|(n, _)| *n < numbers[0]);
                let here = |n: &u64| numbers.binary_search(n).ok();
                let some: Vec<_> = met[first..]
                    .iter()
                    .map_while(|(n, row)| Some((here(n)? as u32, *row)))
                    .collect();
                let take_rows = UInt32Array::from_iter_values(some.iter().map(|(i, _)| *i));
                let values = elver_sdk::arrow::compute::take_record_batch(&batch, &take_rows);
                let kept = &mut out.lock().unwrap().kept;
                for (_, row) in some {
                    kept.rows.insert(row, kept.count);
                    kept.count += 1;
                }
                kept.values.push(values.map_err(fatal)?);
                Ok(())
            })?;
        }
        if gone.is_empty() {
            return Ok(());
        }
        let all: u64 = (0..look.meta.metadata().num_row_groups()).map(rows).sum();
        let mut out = out.lock().unwrap();
        if (gone.len() + look.deleted.len()) as u64 == all {
            out.removed.insert(file.path.clone());
        } else {
            gone.extend(look.deleted.iter());
            out.deleted.push((file.path.clone(), gone));
        }
        Ok(())
    }
}

/// What to tell the log about files that lost rows.
pub type Vectors = HashMap<String, DeletionVectorDescriptor>;

impl Found {
    /// Writes down which rows are gone, in one file for all, whose name is the second result.
    pub fn vectors(&self, shape: &Shape) -> Result<(Vectors, Option<String>)> {
        if self.deleted.is_empty() {
            return Ok((HashMap::new(), None));
        }
        let mut builder = shape.state.write_context_builder();
        if !shape.partition_by.is_empty() {
            let null = |c: &usize| {
                let field = &shape.fields[*c];
                (field.name().clone(), Scalar::Null(field.data_type().clone()))
            };
            builder = builder.with_partition_values(shape.partition_by.iter().map(null).collect());
        }
        let context = builder.build().map_err(|e| shape.files.explain(e))?;
        let path = context.new_deletion_vector_path(String::new());
        let mut bytes = vec![];
        let mut writer = StreamingDeletionVectorWriter::new(&mut bytes);
        let mut out = HashMap::new();
        for (file, rows) in &self.deleted {
            let mut vector = KernelDeletionVector::new();
            vector.add_deleted_row_indexes(rows);
            let written = writer.write_deletion_vector(vector).map_err(fatal)?;
            out.insert(file.clone(), written.to_descriptor(&path));
        }
        writer.finalize().map_err(fatal)?;
        let name = shape.files.name(&path.absolute_path().map_err(fatal)?).map_err(fatal)?;
        shape.files.folder().put(&name, &bytes, true)?;
        Ok((out, Some(name)))
    }

    pub fn removes(&self) -> bool {
        !self.removed.is_empty()
    }

    /// Of the files the log has, those that are gone.
    pub fn removed(&self, data: Vec<FilteredEngineData>) -> Result<Vec<FilteredEngineData>> {
        if self.removed.is_empty() {
            return Ok(vec![]);
        }
        let some = |data: FilteredEngineData| {
            let (data, mut chosen) = data.into_parts();
            let data = ArrowEngineData::try_from_engine_data(data).map_err(fatal)?;
            let paths = data.record_batch().column_by_name("path");
            let paths = paths.and_then(|p| p.as_string_opt::<i32>());
            let paths = paths.ok_or_else(|| fatal("the log has files without a path"))?;
            chosen.resize(paths.len(), true);
            for (i, chosen) in chosen.iter_mut().enumerate() {
                *chosen &= paths.is_valid(i) && self.removed.contains(paths.value(i));
            }
            FilteredEngineData::try_new(data, chosen).map_err(fatal)
        };
        data.into_iter().map(some).collect()
    }

    /// Writes a file again if it has rows that lost to later ones of the same load, or that take
    /// values over from the table. `None` if it can stay as it is.
    pub fn rewrite(
        &self,
        shape: &Arc<Shape>,
        written: &Written,
        lost: &HashSet<(u32, u32)>,
        others: &[usize],
    ) -> Result<Option<Option<Added>>> {
        let loses = written.origin.iter().any(|row| lost.contains(row));
        let keeps = written.origin.iter().any(|row| self.kept.rows.contains_key(row));
        if !loses && !keeps {
            return Ok(None);
        }
        // By column of the file.
        let mut old: Vec<(usize, ArrayRef)> = vec![];
        for (i, c) in others.iter().enumerate().filter(|_| keeps) {
            let parts: Vec<_> =
                self.kept.values.iter().map(|b| b.column(i).as_ref() as &dyn Array).collect();
            old.push((written.context.place(&shape.fields[*c])?, concat(&parts).map_err(fatal)?));
        }
        let mut writer = None;
        let mut at = 0;
        again(shape, written, |batch| {
            let origin = &written.origin[at..at + batch.num_rows()];
            at += batch.num_rows();
            let mut columns = batch.columns().to_vec();
            if !old.is_empty() {
                let from = origin.iter().map(|row| self.kept.rows.get(row).copied());
                let from = from.collect::<UInt32Array>();
                for (c, values) in &old {
                    columns[*c] = take(values, &from, None).map_err(fatal)?;
                }
            }
            let batch = RecordBatch::try_new(batch.schema(), columns).map_err(fatal)?;
            let stays = origin.iter().map(|row| Some(!lost.contains(row)));
            let batch = filter_record_batch(&batch, &stays.collect()).map_err(fatal)?;
            if batch.num_rows() == 0 {
                return Ok(());
            }
            let writer = match &mut writer {
                Some(writer) => writer,
                none => none.insert(shape.begin(written.context.clone())?),
            };
            writer.put(&batch)
        })?;
        Ok(Some(writer.map(|w| w.finish()).transpose()?))
    }
}
