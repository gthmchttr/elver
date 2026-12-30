//! Finding the rows of a table that a load replaces or deletes. Files are skipped by what the
//! metadata and their row groups say about the key, and of the others only the key is read.

use crate::fatal;
use crate::keys::{Keys, Span};
use crate::read::Table;
use crate::statistics::bounds;
use crate::write::{again, Added, Layout, Shape, Written};
use elver_cloud::parallel::each;
use elver_sdk::arrow::array::*;
use elver_sdk::arrow::compute::{cast, concat, filter_record_batch, take, take_record_batch};
use elver_sdk::arrow::datatypes::DataType;
use elver_sdk::arrow::record_batch::RecordBatch;
use elver_sdk::{Cancel, Result};
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

/// Whether statistics about such a column can be trusted: those about floats leave out NaN, and
/// not all programs agree on the order of bytes.
pub fn ordered(ty: &DataType) -> bool {
    use DataType as D;
    !ty.is_nested()
        && !matches!(ty, D::Float32 | D::Float64 | D::Binary | D::FixedSizeBinary(_) | D::Boolean)
}

/// Columns that the table has and the load does not, which keep their values.
#[derive(Default)]
struct Kept {
    /// Where the new row is: its block, and its number there.
    rows: HashMap<(u32, u32), u32>,
    values: Vec<RecordBatch>,
    count: u32,
}

/// A file of which some rows are gone.
pub struct Gone {
    pub path: String,
    /// The numbers of the rows that this load takes away.
    pub rows: Vec<u64>,
    /// Those that were gone before.
    pub before: Arc<Vec<u64>>,
}

/// What a merge does to the files a table already has.
#[derive(Default)]
pub struct Found {
    /// All rows of these are gone, by path.
    pub removed: HashSet<String>,
    pub deleted: Vec<Gone>,
    kept: Kept,
}

/// The columns of a key, and what is known about the values to look for.
struct Search<'a, T: Table> {
    table: &'a T,
    keys: &'a Keys,
    key: T::Columns,
    spans: &'a [Span],
    types: &'a [DataType],
    /// Those to keep.
    others: Option<T::Columns>,
    cancel: &'a Cancel,
}

/// Looks for the keys of a load in `files`. `key`, whose types are `types`, and `others` are
/// columns of the table.
pub fn search<T: Table>(
    table: &T,
    files: &[T::File],
    (keys, spans): (&Keys, &[Span]),
    (key, types): (&[usize], &[DataType]),
    others: &[usize],
    cancel: &Cancel,
) -> Result<Found> {
    let others = match others.is_empty() {
        true => None,
        false => Some(table.choose(others, true)?),
    };
    let key = table.choose(key, false)?;
    let search = Search { table, keys, key, spans, types, others, cancel };
    let out = Mutex::new(Found::default());
    let cores = std::thread::available_parallelism().map_or(2, usize::from);
    // Far away, most of the time is spent waiting.
    let threads = if table.is_far() { cores * 4 } else { cores };
    each(files, threads, |file| {
        cancel.check()?;
        search.file(file, &out)
    })?;
    Ok(out.into_inner().unwrap())
}

impl<T: Table> Search<'_, T> {
    /// The row groups that may have one of the keys.
    fn groups(&self, file: &T::File) -> Result<Vec<usize>> {
        let look = self.table.look(file)?;
        let mut may = vec![true; look.meta.metadata().num_row_groups()];
        for (i, ty) in self.types.iter().enumerate().filter(|(_, ty)| ordered(ty)) {
            let known = self.table.root(look, &self.key, i);
            let Some(found) = known.and_then(|root| bounds(&look.meta, root)) else { continue };
            // The file may have a narrower type. A bound that does not fit is null, which is no
            // statement.
            let as_key = |a: &ArrayRef| cast(a, ty);
            let (Ok(min), Ok(max)) = (as_key(&found.min), as_key(&found.max)) else { continue };
            let met = self.spans[i].meets(&min, &max)?;
            may.iter_mut().zip(met).for_each(|(may, met)| *may &= met);
        }
        Ok((0..may.len()).filter(|g| may[*g]).collect())
    }

    fn file(&self, file: &T::File, out: &Mutex<Found>) -> Result<()> {
        let groups = self.groups(file)?;
        let look = self.table.look(file)?;
        let mut gone = vec![];
        for g in groups {
            // The numbers of the rows that others replace, and which.
            let mut met = vec![];
            let all = (g, 0..look.count(g));
            let key = all.clone();
            self.table.rows(file, &self.key, key, self.cancel, &mut |batch, numbers| {
                // The load may make a column wider.
                let columns = batch.columns().iter().zip(self.types).map(|(a, ty)| cast(a, ty));
                let columns = columns.collect::<Result<Vec<_>, _>>().map_err(fatal)?;
                self.keys.find(&columns, |i, row| {
                    gone.push(numbers[i]);
                    if self.others.is_some() && !row.deleted {
                        met.push((numbers[i], (row.block, row.row)));
                    }
                })
            })?;
            let Some(others) = self.others.as_ref().filter(|_| !met.is_empty()) else { continue };
            self.table.rows(file, others, all, self.cancel, &mut |batch, numbers| {
                let first = met.partition_point(|(n, _)| *n < numbers[0]);
                let here = |n: &u64| numbers.binary_search(n).ok();
                let some: Vec<_> = met[first..]
                    .iter()
                    .map_while(|(n, row)| Some((here(n)? as u32, *row)))
                    .collect();
                let take_rows = UInt32Array::from_iter_values(some.iter().map(|(i, _)| *i));
                let values = take_record_batch(&batch, &take_rows);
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
        let mut out = out.lock().unwrap();
        let path = self.table.path(file).to_string();
        if (gone.len() + look.deleted.len()) as u64 == look.total() {
            out.removed.insert(path);
        } else {
            out.deleted.push(Gone { path, rows: gone, before: look.deleted.clone() });
        }
        Ok(())
    }
}

impl Found {
    /// Writes a file again if it has rows that lost to later ones of the same load, or that take
    /// values over from the table. `None` if it can stay as it is.
    pub fn rewrite<L: Layout>(
        &self,
        shape: &Arc<Shape<L>>,
        written: &Written<L>,
        lost: &HashSet<(u32, u32)>,
        others: &[usize],
    ) -> Result<Option<Option<Added<L::Action>>>> {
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
            let column = shape.layout.column(&written.part, *c)?;
            old.push((column, concat(&parts).map_err(fatal)?));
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
                none => none.insert(shape.begin(written.part.clone())?),
            };
            writer.put(&batch)
        })?;
        Ok(Some(writer.map(|w| w.finish()).transpose()?))
    }
}
