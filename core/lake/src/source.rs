//! Reading one version of a table by several lanes, which get row groups or parts of them.

use crate::read::{Look, Table};
use crate::statistics::bounds;
use elver_files::cursor::{self, usable, Key};
use elver_files::open::Stream;
use elver_files::typed::{convert, send, Found, Keys, Nanoseconds};
use elver_files::value::Reader;
use elver_sdk::arrow::array::*;
use elver_sdk::arrow::datatypes::{Field as ArrowField, SchemaRef};
use elver_sdk::protocol::*;
use elver_sdk::{Cancel, Error, LaneWriter, Result};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::HashSet;

/// Smaller pieces of a file are not worth a lane of their own.
const MIN_PIECE: u64 = 8 << 20;

/// Rows of a row group: file, group, the first and how many.
pub type Piece = (usize, usize, u64, u64);

#[derive(Serialize, Deserialize)]
struct Descriptor {
    pieces: Vec<Piece>,
    columns: Vec<usize>,
    window: Option<Window>,
}

/// `shown` is a table that cannot be followed from where a load has ended.
pub fn lost(shown: &str, why: impl std::fmt::Display) -> Error {
    Error::new(ErrorClass::PositionLost, format!("{shown}: {why}; read in full again"))
}

/// Files of a table that are read together.
pub struct Opened<T: Table> {
    pub table: T,
    pub stream: Stream<T::File>,
    /// The columns as [`Table::rows`] gives them.
    fields: Vec<ArrowField>,
}

/// What a file says about one column in each row group.
struct Statistics {
    min: Keys,
    max: Keys,
    exact: Vec<bool>,
    nulls: Vec<Option<u64>>,
}

/// Takes rows as the lanes carry them.
pub type Each<'a> = dyn FnMut(Found) -> Result<()> + 'a;

impl<T: Table> Opened<T> {
    pub fn new(
        name: &str,
        table: T,
        files: Vec<T::File>,
        (columns, fields): (Vec<Field>, Vec<ArrowField>),
        key: Vec<String>,
    ) -> Self {
        let reader = |f: Field| (f.name, Reader { ty: f.ty, strict: true, nullable: f.nullable });
        let stream = Stream::new(name, files, columns.into_iter().map(reader).collect(), key);
        Self { table, stream, fields }
    }

    /// Finds out what the cursor of a read is up to.
    pub fn set_cursor(&mut self, cursor: &str, cancel: &Cancel) -> Result<()> {
        let column = self.stream.column(cursor)?;
        usable(&self.stream.readers[column].ty)
            .map_err(|e| e.context(format!("column {cursor:?}")))?;
        self.stream.bounds = Some(self.bounds(column, cancel)?);
        Ok(())
    }

    /// A column of [`Table::rows`] as the lanes carry it.
    pub fn lane(&self, column: usize, array: &ArrayRef, name: &str) -> Result<ArrayRef> {
        let to = self.stream.lane.field(column).data_type();
        let done = convert(array, &self.fields[column], to, Nanoseconds::Error);
        let done = done.map_err(|e| e.context(name))?;
        match done.bad.first() {
            None => Ok(done.array),
            Some(_) if self.table.forgives() => Ok(done.array),
            Some((_, why)) => {
                let column = self.fields[column].name();
                Err(Error::new(ErrorClass::BadData, format!("{name}: column {column:?}: {why}")))
            }
        }
    }

    fn statistics(&self, look: &Look, column: usize) -> Result<Option<Statistics>> {
        let ty = &self.stream.readers[column].ty;
        let columns = self.table.choose(&[column], false)?;
        // Text is not in the order of the numbers in it.
        let root = self.table.root(look, &columns, 0);
        let Some(root) = root.filter(|_| *ty != ColumnType::NumericText) else { return Ok(None) };
        let Some(found) = bounds(&look.meta, root) else { return Ok(None) };
        let field = look.meta.schema().field(root);
        let to = self.stream.lane.field(column).data_type();
        let keys = |a: &ArrayRef| Keys::new(ty, &convert(a, field, to, Nanoseconds::Error)?.array);
        let (min, max) = (keys(&found.min)?, keys(&found.max)?);
        Ok(Some(Statistics { min, max, exact: found.exact, nulls: found.nulls }))
    }

    /// Reads only those row groups whose statistics do not tell.
    fn bounds(&self, column: usize, cancel: &Cancel) -> Result<CursorBounds> {
        let ty = &self.stream.readers[column].ty;
        let mut out = CursorBounds { max: None, unique: false, has_nulls: false };
        let mut unknown = vec![];
        for (f, file) in self.stream.files.iter().enumerate() {
            let look = self.table.look(file)?;
            let known = self.statistics(look, column)?;
            for g in 0..look.meta.metadata().num_row_groups() {
                if let Some(s) = known.as_ref().filter(|_| look.deleted.is_empty()) {
                    if let (Some(max), Some(nulls), true) = (s.max.get(g)?, s.nulls[g], s.exact[g])
                    {
                        max.raise(&mut out.max, ty);
                        out.has_nulls |= nulls > 0;
                        continue;
                    }
                }
                unknown.push((f, g));
            }
        }
        let threads = std::thread::available_parallelism().map_or(2, usize::from);
        let read = cursor::highest(&self.share(&unknown, threads as u32)?, ty, |pieces| {
            let (mut max, mut nulls) = (None, false);
            self.rows(pieces, &[column], cancel, &|_| vec![], &mut |found| {
                found.highest(ty, &mut max, &mut nulls)
            })?;
            Ok((max, nulls))
        })?;
        out.has_nulls |= read.has_nulls;
        if let Some(key) = read.max.as_ref().and_then(Key::from_value) {
            key.raise(&mut out.max, ty);
        }
        Ok(out)
    }

    /// The row groups that may have rows in the window. `near` are the only files with any, by
    /// path, if the metadata says so. Others are not opened.
    fn groups(
        &self,
        window: Option<&Window>,
        near: Option<&HashSet<String>>,
    ) -> Result<Vec<(usize, usize)>> {
        let filter = self.stream.filter(window)?;
        let mut out = vec![];
        for (f, file) in self.stream.files.iter().enumerate() {
            if near.is_some_and(|near| !near.contains(self.table.path(file))) {
                continue;
            }
            let look = self.table.look(file)?;
            let known = match &filter {
                Some(filter) => self.statistics(look, filter.column)?,
                None => None,
            };
            for g in 0..look.meta.metadata().num_row_groups() {
                let inside = match (&filter, &known) {
                    (Some(filter), Some(s)) => match (s.min.get(g)?, s.max.get(g)?) {
                        (Some(min), Some(max)) => {
                            filter.reaches(min, max)
                                || (filter.keeps_nulls() && s.nulls[g] != Some(0))
                        }
                        _ => true,
                    },
                    _ => true,
                };
                if inside && look.count(g) > 0 {
                    out.push((f, g));
                }
            }
        }
        Ok(out)
    }

    fn share(&self, groups: &[(usize, usize)], lanes: u32) -> Result<Vec<Vec<Piece>>> {
        let mut sizes = vec![];
        for (f, g) in groups {
            let look = self.table.look(&self.stream.files[*f])?;
            let bytes = look.meta.metadata().row_group(*g).compressed_size();
            sizes.push((bytes.max(1) as u64, look.count(*g)));
        }
        let piece = |(i, start, rows): (usize, u64, u64)| (groups[i].0, groups[i].1, start, rows);
        let out = divide(&sizes, lanes.into()).into_iter();
        Ok(out.map(|pieces| pieces.into_iter().map(piece).collect()).collect())
    }

    /// Calls `each` for all rows of the pieces, with the values of `wanted` and those that `more`
    /// has for this many rows.
    pub fn rows(
        &self,
        pieces: &[Piece],
        wanted: &[usize],
        cancel: &Cancel,
        more: &dyn Fn(usize) -> Vec<ArrayRef>,
        each: &mut Each,
    ) -> Result<()> {
        let columns = self.table.choose(wanted, false)?;
        for (file, group, start, rows) in pieces {
            let file = &self.stream.files[*file];
            let part = (*group, *start..*start + *rows);
            let name = self.table.name(file);
            self.table.rows(file, &columns, part, cancel, &mut |batch, numbers| {
                let arrays = wanted.iter().zip(batch.columns());
                let arrays = arrays.map(|(c, a)| self.lane(*c, a, name)).collect::<Result<_>>()?;
                let more = more(numbers.len());
                each(Found::table(&self.stream, name, numbers, wanted, arrays, more))
            })?;
        }
        Ok(())
    }

    /// A plan in which several lanes read the rows of the files. `near` as in the metadata.
    pub fn plan(&self, spec: &ReadSpec, near: Option<&HashSet<String>>) -> Result<StreamPlan> {
        let groups = self.groups(spec.window.as_ref(), near)?;
        self.plan_of(spec, self.share(&groups, spec.target_partitions)?)
    }

    /// The same with one lane, which gets no pieces.
    pub fn plan_alone(&self, spec: &ReadSpec) -> Result<StreamPlan> {
        self.plan_of(spec, vec![vec![]])
    }

    fn plan_of(&self, spec: &ReadSpec, parts: Vec<Vec<Piece>>) -> Result<StreamPlan> {
        let columns = self.stream.chosen(spec)?;
        let descriptor = |pieces| {
            json!(Descriptor { pieces, columns: columns.clone(), window: spec.window.clone() })
        };
        Ok(self.stream.plan(&columns, parts.into_iter().map(descriptor)))
    }

    /// Sends the rows of a partition. `rows` reads its pieces.
    pub fn read(
        &self,
        partition: &Partition,
        schema: SchemaRef,
        out: &mut LaneWriter,
        rows: impl FnOnce(&[Piece], &[usize], &mut Each) -> Result<()>,
    ) -> Result<()> {
        let Descriptor { pieces, columns, window } =
            serde_json::from_value(partition.descriptor.clone())
                .map_err(|_| Error::fatal("not a partition of this connector"))?;
        send(&self.stream, columns, window.as_ref(), schema, out, |wanted, each| {
            rows(&pieces, wanted, each)
        })
    }
}

/// Divides row groups, each with its bytes and rows, into at most `lanes` lists of about the same
/// size: the number of a group, its first row and how many. They keep their order, so only those at
/// the end of a list are cut.
fn divide(groups: &[(u64, u64)], lanes: u64) -> Vec<Vec<(usize, u64, u64)>> {
    let total: u64 = groups.iter().map(|g| g.0).sum();
    let lanes = total.div_ceil(MIN_PIECE).clamp(1, lanes.max(1));
    let mut out = vec![vec![]];
    let mut before = 0;
    for (i, (bytes, rows)) in groups.iter().copied().enumerate() {
        let mut start = 0;
        while start < rows {
            let last = out.len() as u64 == lanes;
            // The list is full there.
            let edge = (total * out.len() as u64 / lanes).saturating_sub(before);
            let mut end = if last { rows } else { rows.min(rows * edge / bytes) };
            // A few rows are not worth a cut.
            if (rows - end) * 10 < rows {
                end = rows;
            } else if end.saturating_sub(start) * 10 < rows {
                end = start;
            }
            if end > start {
                out.last_mut().expect("there is one").push((i, start, end - start));
                start = end;
            }
            if start < rows {
                out.push(vec![]);
            }
        }
        before += bytes;
    }
    out.retain(|pieces| !pieces.is_empty());
    if out.is_empty() {
        out.push(vec![]);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lanes_get_about_the_same() {
        const MB: u64 = 1 << 20;
        type Groups = Vec<(u64, u64)>;
        let cases: [(Groups, u64, usize); 6] = [
            (vec![], 4, 1),
            (vec![(MB, 100); 5], 4, 1),
            (vec![(300 * MB, 1000)], 4, 4),
            (vec![(33 * MB, 1000); 6], 4, 4),
            (vec![(100 * MB, 10), (MB, 1), (MB, 0), (100 * MB, 7), (3, 5)], 3, 3),
            ((1..100).map(|i| (i * MB / 3, i * 7 % 50)).collect(), 7, 7),
        ];
        for (groups, lanes, expected) in cases {
            let out = divide(&groups, lanes);
            assert_eq!(out.len(), expected, "{groups:?}");
            // Every row once, in order.
            let mut next: Vec<u64> = vec![0; groups.len()];
            let share = groups.iter().map(|g| g.0).sum::<u64>() / expected as u64;
            for pieces in &out {
                let mut bytes = 0;
                for (i, start, rows) in pieces {
                    assert_eq!(next[*i], *start);
                    next[*i] += rows;
                    bytes += groups[*i].0 * rows / groups[*i].1;
                }
                let most = groups.iter().map(|g| g.0).max().unwrap_or(0);
                assert!(bytes <= share + most / 5 + 1, "{bytes} of {share}: {groups:?}");
            }
            assert!(next.iter().zip(&groups).all(|(n, g)| *n == g.1));
        }
    }
}
