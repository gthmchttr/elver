//! From the fields of a binary `COPY` to Arrow, without text in between.

use crate::numeric;
use crate::types::Shape;
use crate::wire::garbled;
use elver_sdk::protocol::ColumnType as T;
use elver_sdk::rows::Column;
use elver_sdk::{Error, Result};

/// Days and microseconds from 1970 to 2000, where Postgres starts counting.
pub const EPOCH_DAYS: i32 = 10_957;
pub const EPOCH_MICROS: i64 = EPOCH_DAYS as i64 * 86_400_000_000;
pub const DAY_MICROS: i64 = 86_400_000_000;

/// What a value is that cannot leave Postgres, or a failure that ends the read.
pub enum Bad {
    Value(&'static str),
    Read(Error),
}

impl From<Error> for Bad {
    fn from(e: Error) -> Self {
        Self::Read(e)
    }
}

pub type Decoded = Result<(), Bad>;

/// What `infinite_dates` and `infinite_timestamps` may turn into an empty value.
pub const ENDLESS: [&str; 2] = ["an infinite date", "an infinite timestamp"];
pub const INFINITE_DATE: Bad = Bad::Value(ENDLESS[0]);
pub const INFINITE_TIMESTAMP: Bad = Bad::Value(ENDLESS[1]);
pub const LATE_DATE: Bad = Bad::Value("a date later than Elver can carry");
pub const LATE_TIMESTAMP: Bad = Bad::Value("a timestamp later than Elver can carry");
pub const MIDNIGHT: Bad = Bad::Value("the time 24:00:00, which most systems lack");
pub const NOT_FINITE: Bad = Bad::Value("NaN or infinite, which decimals elsewhere cannot be");
pub const NOT_UTF8: Bad = Bad::Value("not valid UTF-8 text");
pub const ODD_ARRAY: Bad = Bad::Value("an array whose indexes do not start at one");

/// How to read one column.
#[derive(Debug, Clone, Copy)]
pub struct Reader {
    /// Of decimals only.
    scale: i8,
    shape: Shape,
    numeric: bool,
}

impl Reader {
    pub fn new(ty: &T, shape: Shape) -> Self {
        let scale = if let T::Decimal { scale, .. } = ty { *scale } else { 0 };
        Self { scale, shape, numeric: *ty == T::NumericText }
    }

    /// Appends one value, or nothing if it is bad.
    pub fn read(&self, value: &[u8], to: &mut Column) -> Decoded {
        fn fixed<const N: usize>(value: &[u8]) -> Result<[u8; N]> {
            value.try_into().map_err(|_| garbled())
        }
        match to {
            Column::Bool(b) => b.append_value(fixed::<1>(value)?[0] != 0),
            Column::Int16(b) => b.append_value(i16::from_be_bytes(fixed(value)?)),
            Column::Int32(b) => b.append_value(i32::from_be_bytes(fixed(value)?)),
            Column::Int64(b) => b.append_value(i64::from_be_bytes(fixed(value)?)),
            Column::Float32(b) => b.append_value(f32::from_be_bytes(fixed(value)?)),
            Column::Float64(b) => b.append_value(f64::from_be_bytes(fixed(value)?)),
            Column::Decimal(b) => {
                b.append_value(numeric::to_unscaled(value, self.scale)?.ok_or(NOT_FINITE)?);
            }
            Column::Text(b) if self.numeric => {
                let mut text = String::with_capacity(32);
                numeric::to_text(value, &mut text)?;
                b.append_value(text);
            }
            Column::Text(b) => {
                let value = match self.shape {
                    Shape::Jsonb => value.split_first().ok_or_else(garbled)?.1,
                    _ => value,
                };
                let text = std::str::from_utf8(value).map_err(|_| NOT_UTF8)?;
                if self.shape == Shape::Array && !is_json_array(text) {
                    return Err(ODD_ARRAY);
                }
                b.append_value(text);
            }
            Column::Binary(b) => b.append_value(value),
            Column::Date(b) => b.append_value(date(i32::from_be_bytes(fixed(value)?))?),
            Column::Time(b) => b.append_value(time(i64::from_be_bytes(fixed(value)?))?),
            Column::Timestamp(b) => b.append_value(timestamp(i64::from_be_bytes(fixed(value)?))?),
            Column::Uuid(b) => {
                b.append_value(fixed::<16>(value)?).map_err(|e| Error::fatal(e.to_string()))?;
            }
        }
        Ok(())
    }
}

/// `[0:1]={1,2}` starts like JSON, but no JSON array has a colon after its first number.
pub fn is_json_array(text: &str) -> bool {
    let inside = text.trim_start_matches('[').trim_start_matches('-');
    !inside.trim_start_matches(|c: char| c.is_ascii_digit()).starts_with(':')
}

/// From days since 2000.
pub fn date(days: i32) -> Result<i32, Bad> {
    match days {
        i32::MAX | i32::MIN => Err(INFINITE_DATE),
        days => days.checked_add(EPOCH_DAYS).ok_or(LATE_DATE),
    }
}

/// From microseconds since 2000.
pub fn timestamp(micros: i64) -> Result<i64, Bad> {
    match micros {
        i64::MAX | i64::MIN => Err(INFINITE_TIMESTAMP),
        micros => micros.checked_add(EPOCH_MICROS).ok_or(LATE_TIMESTAMP),
    }
}

pub fn time(micros: i64) -> Result<i64, Bad> {
    if micros < DAY_MICROS {
        Ok(micros)
    } else {
        Err(MIDNIGHT)
    }
}

/// The fields of one row: a count, then for each its length and bytes.
pub struct Fields<'a>(&'a [u8]);

impl<'a> Fields<'a> {
    pub fn new(row: &'a [u8], columns: usize) -> Result<Self> {
        let (count, rest) = row.split_first_chunk::<2>().ok_or_else(garbled)?;
        if usize::from(u16::from_be_bytes(*count)) != columns {
            return Err(garbled());
        }
        Ok(Self(rest))
    }

    /// `None` for null.
    #[inline]
    pub fn next(&mut self) -> Result<Option<&'a [u8]>> {
        let (length, rest) = self.0.split_first_chunk::<4>().ok_or_else(garbled)?;
        let length = i32::from_be_bytes(*length);
        if length < 0 {
            self.0 = rest;
            return Ok(None);
        }
        let (value, rest) = rest.split_at_checked(length as usize).ok_or_else(garbled)?;
        self.0 = rest;
        Ok(Some(value))
    }
}

/// What a binary `COPY` starts with, once per stream. It is followed by flags and an empty header
/// extension.
pub const SIGNATURE: &[u8; 11] = b"PGCOPY\n\xff\r\n\0";

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn arrays_with_odd_indexes_are_told_from_json() {
        for json in ["[]", "[1,2]", "[-1.5]", "[[1],[2]]", r#"["a:b"]"#, "[null]", r#"[{"1":2}]"#] {
            assert!(is_json_array(json), "{json}");
        }
        for odd in ["[0:1]={1,2}", "[-3:-2]={a,b}", "[0:1][1:2]={{1,2},{3,4}}"] {
            assert!(!is_json_array(odd), "{odd}");
        }
    }
}
