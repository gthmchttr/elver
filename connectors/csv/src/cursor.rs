//! The values of a cursor column: finding the highest, and filtering by a window.

use crate::input::Row;
use crate::token::Field;
use crate::value::{date, decimal, integer, timestamp, unescape, Bad, Nulls, Number, Reader};
use elver_sdk::protocol::{Bound, ColumnType, CursorValue, Window};
use elver_sdk::{Error, Result};
use std::cmp::Ordering;

#[derive(Debug, Clone, Copy)]
pub enum Key<'a> {
    /// Whole numbers, days and microseconds.
    Int(i64),
    Number(Number<'a>),
    Text(&'a str),
}

pub fn usable(ty: &ColumnType) -> Result<()> {
    use ColumnType::*;
    match ty {
        Int16 | Int32 | Int64 | Date | Timestamp { .. } | Decimal { .. } | NumericText | Text => {
            Ok(())
        }
        Float32 | Float64 => Err(Error::config(
            "a double cannot be a cursor, as it is not exact; set its type to decimal in types",
        )),
        _ => Err(Error::config(
            "a cursor must be a whole number, a decimal, a date, a timestamp or text",
        )),
    }
}

impl<'a> Key<'a> {
    fn parse(ty: &ColumnType, bytes: &'a [u8], strict: bool) -> Result<Self, Bad> {
        const NOT: Bad = "not a number";
        let text = || std::str::from_utf8(bytes).map_err(|_| "not valid UTF-8");
        if *ty == ColumnType::Text {
            return text().map(Self::Text);
        }
        let bytes = if strict { bytes } else { bytes.trim_ascii() };
        Ok(match ty {
            ColumnType::Date => Self::Int(date(bytes)?.into()),
            ColumnType::Timestamp { utc } => Self::Int(timestamp(bytes, *utc, strict)?),
            ColumnType::Decimal { precision, scale } => {
                decimal(bytes, *precision, *scale)?;
                Self::Number(Number::parse(bytes).ok_or(NOT)?)
            }
            ColumnType::NumericText => Self::Number(Number::parse(bytes).ok_or(NOT)?),
            _ => Self::Int(integer(bytes, strict)?),
        })
    }

    pub fn from_value(value: &'a CursorValue) -> Option<Self> {
        Some(match value {
            CursorValue::Int(v) => Self::Int(*v),
            CursorValue::Date(v) => Self::Int((*v).into()),
            CursorValue::TimestampMicros { micros, .. } => Self::Int(*micros),
            CursorValue::Decimal(v) => Self::Number(Number::parse(v.as_bytes())?),
            CursorValue::Text(v) => Self::Text(v),
        })
    }

    fn to_value(self, ty: &ColumnType) -> CursorValue {
        match (self, ty) {
            (Self::Int(v), ColumnType::Date) => CursorValue::Date(v as i32),
            (Self::Int(micros), ColumnType::Timestamp { utc }) => {
                CursorValue::TimestampMicros { micros, utc: *utc }
            }
            (Self::Int(v), _) => CursorValue::Int(v),
            (Self::Number(v), _) => CursorValue::Decimal(v.plain()),
            (Self::Text(v), _) => CursorValue::Text(v.into()),
        }
    }

    /// `None` if they are not of the same kind.
    fn compare(&self, other: &Self) -> Option<Ordering> {
        Some(match (self, other) {
            (Self::Int(a), Self::Int(b)) => a.cmp(b),
            (Self::Number(a), Self::Number(b)) => a.compare(b),
            (Self::Text(a), Self::Text(b)) => a.cmp(b),
            _ => return None,
        })
    }

    /// Keeps the higher of the two in `max`.
    pub fn raise(self, max: &mut Option<CursorValue>, ty: &ColumnType) {
        let old = max.as_ref().and_then(Key::from_value);
        if old.is_none_or(|old| self.compare(&old) == Some(Ordering::Greater)) {
            *max = Some(self.to_value(ty));
        }
    }
}

/// The cursor of a row, `None` if it is null.
pub fn of<'a>(
    field: Option<usize>,
    row: &Row<'a>,
    reader: &Reader,
    nulls: &Nulls,
    scratch: &'a mut Vec<u8>,
) -> Result<Option<Key<'a>>, Bad> {
    let Some(field) = field.map(|f: usize| -> &Field { &row.fields[f] }) else { return Ok(None) };
    let bytes = row.bytes(field);
    if nulls.matches(bytes, field.quoted) {
        return Ok(None);
    }
    let bytes = if field.doubled {
        unescape(row, field, scratch);
        scratch
    } else {
        bytes
    };
    Key::parse(&reader.ty, bytes, reader.strict).map(Some)
}

/// Decides which rows are inside a window.
pub struct Filter<'a> {
    pub column: usize,
    reader: &'a Reader,
    lower: Option<(Key<'a>, bool)>,
    upper: Option<(Key<'a>, bool)>,
    nulls: bool,
}

impl<'a> Filter<'a> {
    pub fn new(window: &'a Window, column: usize, reader: &'a Reader) -> Result<Self> {
        usable(&reader.ty)?;
        let edge = |bound: &'a Option<Bound>| {
            let Some(bound) = bound else { return Ok(None) };
            let key = Key::from_value(&bound.value);
            let expected = match reader.ty {
                ColumnType::Text => matches!(key, Some(Key::Text(_))),
                ColumnType::Decimal { .. } | ColumnType::NumericText => {
                    matches!(key, Some(Key::Number(_)))
                }
                _ => matches!(key, Some(Key::Int(_))),
            };
            match key.filter(|_| expected) {
                Some(key) => Ok(Some((key, bound.inclusive))),
                None => {
                    let why = format!(
                        "the saved cursor does not match column {:?}, which is {:?} now; load \
                         everything again",
                        window.cursor, reader.ty
                    );
                    Err(Error::config(why))
                }
            }
        };
        let (lower, upper) = (edge(&window.lower)?, edge(&window.upper)?);
        Ok(Self { column, reader, lower, upper, nulls: window.include_nulls })
    }

    pub fn keeps(
        &self,
        field: Option<usize>,
        row: &Row,
        nulls: &Nulls,
        scratch: &mut Vec<u8>,
    ) -> Result<bool, Bad> {
        let Some(key) = of(field, row, self.reader, nulls, scratch)? else { return Ok(self.nulls) };
        let inside = |edge: &Option<(Key, bool)>, side: Ordering| {
            edge.as_ref().is_none_or(|(edge, inclusive)| match key.compare(edge) {
                Some(Ordering::Equal) => *inclusive,
                order => order == Some(side),
            })
        };
        Ok(inside(&self.lower, Ordering::Greater) && inside(&self.upper, Ordering::Less))
    }
}
