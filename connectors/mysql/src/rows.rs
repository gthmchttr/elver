//! Rows as the binary log holds them.

use crate::binlog::{damaged, kind, Event};
use crate::wire::{garbled, Values};
use elver_sdk::Result;

/// How the values of a column are written, by the numbers that the log has for it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Stored {
    pub ty: u8,
    pub meta: u16,
}

pub mod ty {
    pub const TINY: u8 = 1;
    pub const SHORT: u8 = 2;
    pub const LONG: u8 = 3;
    pub const FLOAT: u8 = 4;
    pub const DOUBLE: u8 = 5;
    pub const OLD_TIMESTAMP: u8 = 7;
    pub const LONGLONG: u8 = 8;
    pub const INT24: u8 = 9;
    pub const DATE: u8 = 10;
    pub const OLD_TIME: u8 = 11;
    pub const OLD_DATETIME: u8 = 12;
    pub const YEAR: u8 = 13;
    pub const VARCHAR: u8 = 15;
    pub const BIT: u8 = 16;
    pub const TIMESTAMP: u8 = 17;
    pub const DATETIME: u8 = 18;
    pub const TIME: u8 = 19;
    /// Of MariaDB, for columns that it compresses.
    pub const BLOB_COMPRESSED: u8 = 140;
    pub const VARCHAR_COMPRESSED: u8 = 141;
    pub const VECTOR: u8 = 242;
    pub const JSON: u8 = 245;
    pub const DECIMAL: u8 = 246;
    pub const ENUM: u8 = 247;
    pub const SET: u8 = 248;
    pub const BLOB: u8 = 252;
    pub const STRING: u8 = 254;
    pub const GEOMETRY: u8 = 255;
}

/// Bytes that this many digits of a decimal take.
const DIGITS: [usize; 10] = [0, 1, 1, 2, 2, 3, 3, 4, 4, 4];

/// Bytes before and behind the point.
pub fn decimal_size(precision: usize, scale: usize) -> (usize, usize) {
    let size = |digits: usize| digits / 9 * 4 + DIGITS[digits % 9];
    (size(precision.saturating_sub(scale)), size(scale))
}

impl Stored {
    /// Of a fixed length, or how many bytes say the length.
    fn length(self) -> Result<std::result::Result<usize, usize>> {
        let fraction = || usize::from(self.meta).div_ceil(2);
        let [low, high] = self.meta.to_le_bytes().map(usize::from);
        Ok(match self.ty {
            ty::TINY | ty::YEAR => Ok(1),
            ty::SHORT => Ok(2),
            ty::INT24 | ty::DATE | ty::OLD_TIME => Ok(3),
            ty::LONG | ty::FLOAT | ty::OLD_TIMESTAMP => Ok(4),
            ty::LONGLONG | ty::DOUBLE | ty::OLD_DATETIME => Ok(8),
            ty::TIME if self.meta <= 6 => Ok(3 + fraction()),
            ty::TIMESTAMP if self.meta <= 6 => Ok(4 + fraction()),
            ty::DATETIME if self.meta <= 6 => Ok(5 + fraction()),
            ty::BIT if low < 8 && high <= 8 => Ok(high + usize::from(low > 0)),
            ty::DECIMAL if low <= 65 && high <= low => {
                let (before, behind) = decimal_size(low, high);
                Ok(before + behind)
            }
            ty::ENUM if matches!(high, 1 | 2) => Ok(high),
            ty::SET if (1..=8).contains(&high) => Ok(high),
            ty::VARCHAR | ty::VARCHAR_COMPRESSED | ty::STRING => {
                Err(1 + usize::from(self.meta > 255))
            }
            ty::BLOB | ty::BLOB_COMPRESSED | ty::JSON | ty::GEOMETRY | ty::VECTOR
                if (1..=4).contains(&self.meta) =>
            {
                Err(low)
            }
            other => return Err(damaged(&format!("a column has the unknown type {other}"))),
        })
    }

    /// The bytes of a value, without its length.
    #[inline]
    fn take<'a>(self, values: &mut Values<'a>) -> Result<&'a [u8]> {
        match self.length()? {
            Ok(length) => values.take(length),
            Err(bytes) => {
                let length = values.take(bytes)?;
                values.take(length.iter().rev().fold(0, |all, b| all << 8 | usize::from(*b)))
            }
        }
    }
}

/// What the log says about a table before its rows. The number is only good for a short while.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Map {
    pub database: String,
    pub table: String,
    pub columns: Vec<Stored>,
    /// Only if the server has `binlog_row_metadata = FULL`.
    pub names: Option<Vec<String>>,
}

fn table_number(values: &mut Values) -> Result<u64> {
    let mut number = [0; 8];
    number[..6].copy_from_slice(values.take(6)?);
    Ok(u64::from_le_bytes(number))
}

fn count(values: &mut Values) -> Result<usize> {
    let count = values.length()?.ok_or_else(garbled)?;
    // Both servers have 4096 columns at most.
    usize::try_from(count).ok().filter(|c| *c <= 4096 + 16).ok_or_else(garbled)
}

impl Map {
    /// Returns the number of the table too.
    pub fn read(body: &[u8]) -> Result<(u64, Self)> {
        let mut values = Values(body);
        let number = table_number(&mut values)?;
        values.take(2)?;
        let mut name = || {
            let text = values.bytes()?.ok_or_else(garbled)?;
            values.take(1)?;
            String::from_utf8(text.to_vec()).map_err(|_| garbled())
        };
        let (database, table) = (name()?, name()?);
        let count = count(&mut values)?;
        let types = values.take(count)?;
        let mut metas = Values(values.bytes()?.ok_or_else(garbled)?);
        let column = |of: &u8| {
            let mut stored = Stored { ty: *of, meta: 0 };
            match *of {
                ty::FLOAT
                | ty::DOUBLE
                | ty::BLOB
                | ty::BLOB_COMPRESSED
                | ty::JSON
                | ty::GEOMETRY
                | ty::VECTOR
                | ty::TIME
                | ty::DATETIME
                | ty::TIMESTAMP => {
                    stored.meta = metas.array::<1>()?[0].into();
                }
                ty::VARCHAR | ty::VARCHAR_COMPRESSED | ty::BIT | ty::DECIMAL => {
                    stored.meta = u16::from_le_bytes(metas.array()?);
                }
                ty::STRING => {
                    let [real, length] = metas.array()?;
                    stored = match real {
                        ty::ENUM | ty::SET => Stored { ty: real, meta: u16::from(length) << 8 },
                        // Two bits of the length are in the type, turned around.
                        _ => {
                            let more = u16::from(real & 0x30 ^ 0x30) << 4;
                            Stored { ty: real | 0x30, meta: more | u16::from(length) }
                        }
                    };
                }
                _ => {}
            }
            _ = stored.length()?;
            Ok(stored)
        };
        let columns = types.iter().map(column).collect::<Result<Vec<_>>>()?;
        values.take(count.div_ceil(8))?;
        let mut names = None;
        while let Ok([field]) = values.array() {
            let mut value = Values(values.bytes()?.ok_or_else(garbled)?);
            if field == 4 {
                let mut all = vec![];
                while !value.0.is_empty() {
                    let name = value.bytes()?.ok_or_else(garbled)?;
                    all.push(String::from_utf8(name.to_vec()).map_err(|_| garbled())?);
                }
                if all.len() != count {
                    return Err(garbled());
                }
                names = Some(all);
            }
        }
        Ok((number, Self { database, table, columns, names }))
    }
}

/// A value in the log.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Cell<'a> {
    /// The server left it out.
    Missing,
    Null,
    Value(&'a [u8]),
    /// What to change in the JSON document that was there before.
    Changes(&'a [u8]),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Change {
    Insert,
    Update,
    Delete,
}

/// The rows that one event has for a table.
pub struct Rows<'a> {
    change: Change,
    /// JSON documents may be there as changes only.
    partial: bool,
    count: usize,
    /// Which columns are there before and after the change.
    before: &'a [u8],
    after: &'a [u8],
    values: Values<'a>,
}

/// Row events differ in what comes before the rows. Nothing after them looks at it any more.
pub struct Header<'a> {
    pub table: u64,
    pub change: Change,
    pub partial: bool,
    /// The number of columns, the two sets of those that are there, and the rows.
    pub rest: &'a [u8],
}

/// What a kind of event does, if it has rows. The second value says whether it has more in front,
/// the third whether the rows are compressed.
pub fn change(event: u8) -> Option<(Change, bool, bool)> {
    let of = |i: u8| [Change::Insert, Change::Update, Change::Delete][usize::from(i % 3)];
    Some(match event {
        kind::WRITE_V1..=kind::DELETE_V1 => (of(event - kind::WRITE_V1), false, false),
        kind::WRITE..=kind::DELETE => (of(event - kind::WRITE), true, false),
        kind::PARTIAL_UPDATE => (Change::Update, true, false),
        _ if kind::ROWS_COMPRESSED.contains(&event) => {
            let i = event - kind::ROWS_COMPRESSED.start();
            (of(i), i >= 3, true)
        }
        _ => return None,
    })
}

impl<'a> Header<'a> {
    pub fn read(event: &Event<'a>) -> Result<Self> {
        let (change, long, _) = change(event.kind).ok_or_else(garbled)?;
        let mut values = Values(event.body);
        let table = table_number(&mut values)?;
        values.take(2)?;
        if long {
            // Counts itself.
            let length = u16::from_le_bytes(values.array()?);
            values.take(usize::from(length).checked_sub(2).ok_or_else(garbled)?)?;
        }
        Ok(Self { table, change, partial: event.kind == kind::PARTIAL_UPDATE, rest: values.0 })
    }

    /// Where the rows start in `rest`.
    pub fn rows_at(&self) -> Result<usize> {
        let mut values = Values(self.rest);
        let sets = if self.change == Change::Update { 2 } else { 1 };
        let count = count(&mut values)?;
        values.take(count.div_ceil(8) * sets)?;
        Ok(self.rest.len() - values.0.len())
    }
}

impl<'a> Rows<'a> {
    pub fn new(change: Change, partial: bool, rest: &'a [u8]) -> Result<Self> {
        let mut values = Values(rest);
        let count = count(&mut values)?;
        let set = count.div_ceil(8);
        let before = values.take(set)?;
        let after = if change == Change::Update { values.take(set)? } else { before };
        Ok(Self { change, partial, count, before, after, values })
    }

    /// The next row before and after the change, of which an insert or delete has only one. `false`
    /// if there is none.
    pub fn next(
        &mut self,
        columns: &[Stored],
        before: &mut Vec<Cell<'a>>,
        after: &mut Vec<Cell<'a>>,
    ) -> Result<bool> {
        if self.values.0.is_empty() {
            return Ok(false);
        }
        if columns.len() != self.count {
            return Err(garbled());
        }
        let left = self.values.0.len();
        before.clear();
        after.clear();
        if self.change != Change::Insert {
            self.image(columns, self.before, None, before)?;
        }
        if self.change != Change::Delete {
            let mut partial = None;
            if self.partial {
                let options = self.values.length()?.ok_or_else(garbled)?;
                if options & 1 != 0 {
                    let documents = columns.iter().filter(|c| c.ty == ty::JSON).count();
                    partial = Some(self.values.take(documents.div_ceil(8))?);
                }
            }
            self.image(columns, self.after, partial, after)?;
        }
        // Rows without a single byte would never end.
        if self.values.0.len() == left {
            return Err(garbled());
        }
        Ok(true)
    }

    fn image(
        &mut self,
        columns: &[Stored],
        present: &[u8],
        partial: Option<&[u8]>,
        cells: &mut Vec<Cell<'a>>,
    ) -> Result<()> {
        let bit = |set: &[u8], i: usize| set[i / 8] >> (i % 8) & 1 == 1;
        // Behind the last column the bits mean nothing.
        let there = (0..columns.len()).filter(|i| bit(present, *i)).count();
        let nulls = self.values.take(there.div_ceil(8))?;
        let (mut at, mut document) = (0, 0);
        for (i, column) in columns.iter().enumerate() {
            let changes = match (column.ty, partial) {
                (ty::JSON, Some(partial)) => {
                    document += 1;
                    bit(partial, document - 1)
                }
                _ => false,
            };
            if !bit(present, i) {
                cells.push(Cell::Missing);
                continue;
            }
            at += 1;
            cells.push(match bit(nulls, at - 1) {
                true => Cell::Null,
                false if changes => Cell::Changes(column.take(&mut self.values)?),
                false => Cell::Value(column.take(&mut self.values)?),
            });
        }
        Ok(())
    }
}
