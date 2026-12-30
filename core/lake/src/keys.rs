//! Which rows of a load are the last of their key, and which rows of a table have one of these
//! keys. Only keys are in memory, never whole rows.

use elver_sdk::arrow::array::{Array, ArrayRef, BooleanArray};
use elver_sdk::arrow::datatypes::DataType;
use elver_sdk::arrow::error::ArrowError;
use elver_sdk::arrow::row::{RowConverter, Rows, SortField};
use elver_sdk::{Error, ErrorClass, Result};
use hashbrown::{DefaultHashBuilder, HashTable};
use std::hash::BuildHasher;
use std::sync::RwLock;

fn failed(e: ArrowError) -> Error {
    Error::fatal(e.to_string())
}

fn converter(types: &[DataType]) -> Result<RowConverter> {
    RowConverter::new(types.iter().map(|t| SortField::new(t.clone())).collect()).map_err(failed)
}

/// Bytes in the arena.
#[derive(Clone, Copy)]
struct Text(u64, u32);

/// A row of the load. Rows are counted within the block they arrived in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Row {
    pub block: u32,
    pub row: u32,
    /// The key is to be deleted.
    pub deleted: bool,
}

struct Entry {
    key: Text,
    rank: Text,
    row: Row,
}

#[derive(Default)]
struct Block {
    partition: u32,
    /// Rows that are not to be written.
    lost: Vec<u32>,
}

#[derive(Default)]
struct Inner {
    /// Of keys and ranks, in a form that can be compared.
    arena: Vec<u8>,
    table: HashTable<Entry>,
    blocks: Vec<Block>,
}

fn text(arena: &[u8], Text(at, len): Text) -> &[u8] {
    &arena[at as usize..][..len as usize]
}

fn push(arena: &mut Vec<u8>, bytes: &[u8]) -> Text {
    let at = arena.len() as u64;
    arena.extend_from_slice(bytes);
    Text(at, bytes.len() as u32)
}

/// The last row of each key in a load that arrives in several lanes.
pub struct Keys {
    keys: RowConverter,
    ranks: Option<RowConverter>,
    hasher: DefaultHashBuilder,
    inner: RwLock<Inner>,
}

impl Keys {
    /// `rank` is the type of what says which row of a key wins. Among equals, and without it, the
    /// later one does.
    pub fn new(key: &[DataType], rank: Option<&DataType>) -> Result<Self> {
        Ok(Self {
            keys: converter(key)?,
            ranks: rank.map(|r| converter(std::slice::from_ref(r))).transpose()?,
            hasher: DefaultHashBuilder::default(),
            inner: RwLock::default(),
        })
    }

    /// Begins a block of rows that will be written together. Blocks of one partition are in order.
    pub fn block(&self, partition: u32) -> u32 {
        let blocks = &mut self.inner.write().unwrap().blocks;
        blocks.push(Block { partition, lost: vec![] });
        blocks.len() as u32 - 1
    }

    /// Adds rows to a block, of which the first has the number `first`.
    pub fn add(
        &self,
        block: u32,
        first: u32,
        key: &[ArrayRef],
        rank: Option<&ArrayRef>,
        deleted: Option<&BooleanArray>,
    ) -> Result<()> {
        if key.iter().any(|k| k.null_count() > 0) {
            let why = "a key is null, so its row could never be found again";
            return Err(Error::new(ErrorClass::BadData, why));
        }
        let keys = self.keys.convert_columns(key).map_err(failed)?;
        let ranks = match (&self.ranks, rank) {
            (Some(ranks), Some(rank)) => {
                Some(ranks.convert_columns(std::slice::from_ref(rank)).map_err(failed)?)
            }
            _ => None,
        };
        let Inner { arena, table, blocks } = &mut *self.inner.write().unwrap();
        for i in 0..keys.num_rows() {
            let key = keys.row(i);
            let key = key.data();
            let rank = ranks.as_ref().map(|r| r.row(i));
            let rank = rank.as_ref().map_or(&[][..], |r| r.data());
            let deleted = deleted.is_some_and(|d| d.value(i));
            let row = Row { block, row: first + i as u32, deleted };
            if deleted {
                blocks[block as usize].lost.push(row.row);
            }
            let hash = self.hasher.hash_one(key);
            match table.find_mut(hash, |e| text(arena, e.key) == key) {
                None => {
                    let key = push(arena, key);
                    let rank = push(arena, rank);
                    let arena = &*arena;
                    table.insert_unique(hash, Entry { key, rank, row }, |e| {
                        self.hasher.hash_one(text(arena, e.key))
                    });
                }
                Some(old) => {
                    let place = |row: &Row| (blocks[row.block as usize].partition, row.block);
                    let wins = rank
                        .cmp(text(arena, old.rank))
                        .then_with(|| place(&row).cmp(&place(&old.row)))
                        .is_ge();
                    let loser = if wins { old.row } else { row };
                    if !loser.deleted {
                        blocks[loser.block as usize].lost.push(loser.row);
                    }
                    if wins {
                        if rank != text(arena, old.rank) {
                            old.rank = push(arena, rank);
                        }
                        old.row = row;
                    }
                }
            }
        }
        Ok(())
    }

    /// The rows of a block that are not to be written, in order, as far as is known. Later calls
    /// only return more of them.
    pub fn lost(&self, block: u32) -> Vec<u32> {
        let mut lost = std::mem::take(&mut self.inner.write().unwrap().blocks[block as usize].lost);
        lost.sort_unstable();
        lost
    }

    pub fn is_empty(&self) -> bool {
        self.inner.read().unwrap().table.is_empty()
    }

    /// Calls `each` with every row of the table that has a key of the load, and the row that has it
    /// there.
    pub fn find(&self, key: &[ArrayRef], mut each: impl FnMut(usize, Row)) -> Result<()> {
        let keys = self.keys.convert_columns(key).map_err(failed)?;
        let Inner { arena, table, .. } = &*self.inner.read().unwrap();
        for (i, key) in keys.iter().enumerate() {
            let key = key.data();
            if let Some(e) = table.find(self.hasher.hash_one(key), |e| text(arena, e.key) == key) {
                each(i, e.row);
            }
        }
        Ok(())
    }

    /// The values of each column of the key, to tell which files cannot have any.
    pub fn spans(&self) -> Result<Vec<Span>> {
        let Inner { arena, table, .. } = &*self.inner.read().unwrap();
        let parser = self.keys.parser();
        let keys = table.iter().map(|e| parser.parse(text(arena, e.key)));
        let columns = self.keys.convert_rows(keys).map_err(failed)?;
        columns.iter().map(Span::new).collect()
    }
}

/// Values of a column, sorted.
pub struct Span {
    converter: RowConverter,
    rows: Rows,
    order: Vec<u32>,
}

impl Span {
    fn new(column: &ArrayRef) -> Result<Self> {
        let converter = converter(&[column.data_type().clone()])?;
        let rows = converter.convert_columns(std::slice::from_ref(column)).map_err(failed)?;
        let mut order: Vec<u32> = (0..rows.num_rows() as u32).collect();
        order.sort_unstable_by(|a, b| rows.row(*a as usize).cmp(&rows.row(*b as usize)));
        Ok(Self { converter, rows, order })
    }

    /// The lowest and the highest, in an array. There must be a value.
    pub fn ends(&self) -> Result<ArrayRef> {
        let ends = [self.order[0], self.order[self.order.len() - 1]];
        let ends = ends.map(|i| self.rows.row(i as usize));
        Ok(self.converter.convert_rows(ends).map_err(failed)?.remove(0))
    }

    /// For each pair of bounds, whether a value may be between them. Null is an unknown bound.
    pub fn meets(&self, min: &ArrayRef, max: &ArrayRef) -> Result<Vec<bool>> {
        let bounds = |a: &ArrayRef| self.converter.convert_columns(std::slice::from_ref(a));
        let (low, high) = (bounds(min).map_err(failed)?, bounds(max).map_err(failed)?);
        let one = |i: usize| {
            let at = self.order.partition_point(|o| self.rows.row(*o as usize) < low.row(i));
            let first = self.order.get(at).map(|o| self.rows.row(*o as usize));
            min.is_null(i) || max.is_null(i) || first.is_some_and(|f| f <= high.row(i))
        };
        Ok((0..min.len()).map(one).collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use elver_sdk::arrow::array::{AsArray, Int64Array, StringArray};
    use elver_sdk::arrow::datatypes::Int64Type;
    use std::sync::Arc;

    fn ints(values: &[i64]) -> ArrayRef {
        Arc::new(Int64Array::from(values.to_vec()))
    }

    #[test]
    fn the_last_row_of_a_key_wins() {
        let keys = Keys::new(&[DataType::Int64], Some(&DataType::Int64)).unwrap();
        let (a, b) = (keys.block(1), keys.block(0));
        let gone = BooleanArray::from(vec![false, false, false, true]);
        keys.add(a, 0, &[ints(&[1, 2, 1, 3])], Some(&ints(&[5, 5, 4, 1])), Some(&gone)).unwrap();
        // The third is older, and the fourth is deleted.
        assert_eq!(keys.lost(a), [2, 3]);
        // The same rank in an earlier partition loses, a higher one wins, also over a delete.
        keys.add(b, 0, &[ints(&[1, 2, 3])], Some(&ints(&[5, 6, 2])), None).unwrap();
        assert_eq!((keys.lost(a), keys.lost(b)), (vec![1], vec![0]));
        let mut found = vec![];
        keys.find(&[ints(&[9, 3, 1])], |i, row| found.push((i, row.block, row.row))).unwrap();
        assert_eq!(found, [(1, b, 2), (2, a, 0)]);
    }

    #[test]
    fn a_null_key_is_refused() {
        let keys = Keys::new(&[DataType::Utf8], None).unwrap();
        let block = keys.block(0);
        let null: ArrayRef = Arc::new(StringArray::from(vec![Some("a"), None]));
        let e = keys.add(block, 0, &[null], None, None).unwrap_err();
        assert_eq!(e.class, ErrorClass::BadData);
        assert!(keys.is_empty());
    }

    #[test]
    fn spans_know_the_gaps_between_keys() {
        let keys = Keys::new(&[DataType::Int64], None).unwrap();
        keys.add(keys.block(0), 0, &[ints(&[70, -5, 10])], None, None).unwrap();
        let span = keys.spans().unwrap().remove(0);
        assert_eq!(span.ends().unwrap().as_primitive::<Int64Type>().values(), &[-5, 70]);
        let max: ArrayRef = Arc::new(Int64Array::from(vec![Some(69), Some(10), Some(99), None]));
        let met = span.meets(&ints(&[11, 10, 71, 200]), &max).unwrap();
        assert_eq!(met, [false, true, false, true]);
    }
}
