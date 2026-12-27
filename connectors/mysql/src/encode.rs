//! From Arrow to what the server reads: the lines of a `LOAD DATA`, or the values of an `INSERT`.

use crate::time;
use elver_sdk::arrow::array::*;
use elver_sdk::arrow::datatypes::*;
use elver_sdk::arrow::record_batch::RecordBatch;
use elver_sdk::protocol::{ColumnType as T, Schema};
use elver_sdk::{Error, ErrorClass, Result};
use std::io::Write;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Form {
    /// Fields end with a tab and rows with a new line.
    Lines,
    /// As in `VALUES (1, 'a'), (2, NULL)`, for a session without escapes in texts.
    Values,
}

/// The values of one column.
enum Values<'a> {
    Bool(&'a BooleanArray),
    Int16(&'a [i16]),
    Int32(&'a [i32]),
    Int64(&'a [i64]),
    Float32(&'a [f32]),
    Float64(&'a [f64]),
    Decimal(&'a [i128], i8),
    Numeric(&'a StringArray),
    Text(&'a StringArray),
    Binary(&'a BinaryArray),
    Date(&'a [i32]),
    Time(&'a [i64]),
    Timestamp(&'a [i64]),
    Uuid(&'a FixedSizeBinaryArray),
}

pub struct Rows<'a> {
    columns: Vec<(Values<'a>, &'a dyn Array, &'a str)>,
    form: Form,
}

impl<'a> Rows<'a> {
    pub fn new(batch: &'a RecordBatch, schema: &'a Schema, form: Form) -> Self {
        let columns = schema.fields.iter().zip(batch.columns()).map(|(f, array)| {
            let a = array.as_ref();
            let values = match &f.ty {
                T::Bool => Values::Bool(a.as_boolean()),
                T::Int16 => Values::Int16(a.as_primitive::<Int16Type>().values()),
                T::Int32 => Values::Int32(a.as_primitive::<Int32Type>().values()),
                T::Int64 => Values::Int64(a.as_primitive::<Int64Type>().values()),
                T::Float32 => Values::Float32(a.as_primitive::<Float32Type>().values()),
                T::Float64 => Values::Float64(a.as_primitive::<Float64Type>().values()),
                T::Decimal { scale, .. } => {
                    Values::Decimal(a.as_primitive::<Decimal128Type>().values(), *scale)
                }
                T::NumericText => Values::Numeric(a.as_string()),
                T::Text | T::Json => Values::Text(a.as_string()),
                T::Binary => Values::Binary(a.as_binary()),
                T::Date => Values::Date(a.as_primitive::<Date32Type>().values()),
                T::Time => Values::Time(a.as_primitive::<Time64MicrosecondType>().values()),
                T::Timestamp { .. } => {
                    Values::Timestamp(a.as_primitive::<TimestampMicrosecondType>().values())
                }
                T::Uuid => Values::Uuid(a.as_fixed_size_binary()),
            };
            (values, a, f.name.as_str())
        });
        Self { columns: columns.collect(), form }
    }

    /// Appends one row. `number` comes before its first column.
    #[inline]
    pub fn write(&self, row: usize, number: Option<i64>, out: &mut Vec<u8>) -> Result<()> {
        let lines = self.form == Form::Lines;
        if !lines {
            out.push(b'(');
        }
        let between = if lines { b'\t' } else { b',' };
        if let Some(number) = number {
            out.extend(itoa::Buffer::new().format(number).as_bytes());
            out.push(between);
        }
        for (values, array, name) in &self.columns {
            if array.is_null(row) {
                out.extend(if lines { &b"\\N"[..] } else { b"NULL" });
            } else {
                values.write(row, self.form, out).map_err(|why| {
                    Error::new(ErrorClass::BadData, format!("column {name:?}: {why}"))
                })?;
            }
            out.push(between);
        }
        // Takes the place of what would come before the next column.
        out.pop();
        out.push(if lines { b'\n' } else { b')' });
        Ok(())
    }
}

type Refused = std::result::Result<(), &'static str>;

impl Values<'_> {
    #[inline]
    fn write(&self, i: usize, form: Form, out: &mut Vec<u8>) -> Refused {
        let int = |out: &mut Vec<u8>, v: i64| {
            out.extend(itoa::Buffer::new().format(v).as_bytes());
        };
        // Numbers need no quotes.
        match self {
            Self::Bool(v) => out.push(b'0' + u8::from(v.value(i))),
            Self::Int16(v) => int(out, v[i].into()),
            Self::Int32(v) => int(out, v[i].into()),
            Self::Int64(v) => int(out, v[i]),
            Self::Float32(v) => float(out, v[i].into())?,
            Self::Float64(v) => float(out, v[i])?,
            Self::Decimal(v, scale) => decimal(out, v[i], *scale),
            Self::Numeric(v) => numeric(out, v.value(i))?,
            Self::Text(v) => text(out, v.value(i).as_bytes(), form),
            Self::Binary(v) => match form {
                Form::Lines => text(out, v.value(i), form),
                Form::Values => {
                    out.extend(b"X'");
                    hex(out, v.value(i));
                    out.push(b'\'');
                }
            },
            Self::Date(v) => quoted(out, form, |out| match time::put_date(out, v[i].into()) {
                true => Ok(()),
                false => Err(YEAR),
            })?,
            Self::Timestamp(v) => quoted(out, form, |out| match time::put_moment(out, v[i]) {
                true => Ok(()),
                false => Err(YEAR),
            })?,
            Self::Time(v) => quoted(out, form, |out| {
                time::put_clock(out, v[i]);
                Ok(())
            })?,
            Self::Uuid(v) => quoted(out, form, |out| {
                let bytes = v.value(i);
                for (part, range) in [0..4, 4..6, 6..8, 8..10, 10..16].into_iter().enumerate() {
                    if part > 0 {
                        out.push(b'-');
                    }
                    hex(out, &bytes[range]);
                }
                Ok(())
            })?,
        }
        Ok(())
    }
}

const YEAR: &str = "MySQL keeps dates of the years 1000 to 9999 only";

#[inline]
fn quoted(out: &mut Vec<u8>, form: Form, put: impl FnOnce(&mut Vec<u8>) -> Refused) -> Refused {
    if form == Form::Lines {
        return put(out);
    }
    out.push(b'\'');
    put(out)?;
    out.push(b'\'');
    Ok(())
}

fn hex(out: &mut Vec<u8>, bytes: &[u8]) {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    out.extend(bytes.iter().flat_map(|b| [b >> 4, b & 15]).map(|d| DIGITS[usize::from(d)]));
}

fn float(out: &mut Vec<u8>, v: f64) -> Refused {
    if !v.is_finite() {
        return Err("MySQL has no NaN and no infinity");
    }
    // The shortest digits that give the number back. Writing into memory cannot fail.
    let _ = write!(out, "{v:e}");
    Ok(())
}

fn decimal(out: &mut Vec<u8>, v: i128, scale: i8) {
    if v < 0 {
        out.push(b'-');
    }
    let v = v.unsigned_abs();
    let mut buffer = itoa::Buffer::new();
    // 64 bits at a time are much faster than 128.
    let digits = match u64::try_from(v) {
        Ok(v) => buffer.format(v),
        Err(_) => buffer.format(v),
    };
    let digits = digits.as_bytes();
    match usize::try_from(scale) {
        Ok(0) => out.extend(digits),
        Ok(scale) => {
            let whole = digits.len().saturating_sub(scale);
            out.extend(if whole == 0 { b"0" } else { &digits[..whole] });
            out.push(b'.');
            out.extend(std::iter::repeat_n(b'0', scale.saturating_sub(digits.len())));
            out.extend(&digits[whole..]);
        }
        Err(_) => {
            out.extend(digits);
            out.extend(std::iter::repeat_n(b'0', scale.unsigned_abs().into()));
        }
    }
}

/// The server would round what does not fit.
fn numeric(out: &mut Vec<u8>, v: &str) -> Refused {
    let digits = v.strip_prefix(['-', '+']).unwrap_or(v);
    let (whole, fraction) = digits.split_once('.').unwrap_or((digits, ""));
    let only_digits = |v: &str| v.bytes().all(|b| b.is_ascii_digit());
    if !only_digits(whole) || !only_digits(fraction) || whole.len() + fraction.len() == 0 {
        return Err("a number that is not written in plain digits, such as NaN");
    }
    if whole.trim_start_matches('0').len() > 35 || fraction.trim_end_matches('0').len() > 30 {
        return Err(
            "a number with more than 35 digits before or 30 after the point, which is all \
                    that MySQL keeps",
        );
    }
    out.extend(v.trim_start_matches('+').as_bytes());
    Ok(())
}

#[inline]
fn text(out: &mut Vec<u8>, mut rest: &[u8], form: Form) {
    match form {
        Form::Lines => {
            while let Some(at) = memchr::memchr3(b'\t', b'\n', b'\\', rest) {
                out.extend(&rest[..at]);
                let escaped = match rest[at] {
                    b'\t' => b't',
                    b'\n' => b'n',
                    _ => b'\\',
                };
                out.extend([b'\\', escaped]);
                rest = &rest[at + 1..];
            }
            out.extend(rest);
        }
        Form::Values => {
            out.push(b'\'');
            while let Some(at) = memchr::memchr(b'\'', rest) {
                out.extend(&rest[..=at]);
                out.push(b'\'');
                rest = &rest[at + 1..];
            }
            out.extend(rest);
            out.push(b'\'');
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn written(put: impl FnOnce(&mut Vec<u8>)) -> String {
        let mut out = vec![];
        put(&mut out);
        String::from_utf8(out).unwrap()
    }

    #[test]
    fn numbers() {
        let dec = |v, scale| written(|out| decimal(out, v, scale));
        assert_eq!(dec(-5, 2), "-0.05");
        assert_eq!(dec(12345, 2), "123.45");
        assert_eq!(dec(0, 3), "0.000");
        assert_eq!(dec(7, 0), "7");
        assert_eq!(dec(-7, -2), "-700");
        assert_eq!(dec(10i128.pow(38) - 1, 38), format!("0.{}", "9".repeat(38)));
        assert_eq!(written(|out| float(out, -0.0).unwrap()), "-0e0");
        assert_eq!(written(|out| float(out, f64::MAX).unwrap()), "1.7976931348623157e308");
        float(&mut vec![], f64::NAN).unwrap_err();
        assert_eq!(written(|out| numeric(out, "+01.50").unwrap()), "01.50");
        for bad in ["NaN", "1e5", "", ".", "-", "1.2.3"] {
            numeric(&mut vec![], bad).unwrap_err();
        }
        numeric(&mut vec![], &"9".repeat(36)).unwrap_err();
        numeric(&mut vec![], &format!("0.{}", "1".repeat(31))).unwrap_err();
        numeric(&mut vec![], &format!("0{}.{}0", "9".repeat(35), "1".repeat(30))).unwrap();
    }

    #[test]
    fn nothing_in_a_text_ends_it() {
        let lines = |v: &str| written(|out| text(out, v.as_bytes(), Form::Lines));
        assert_eq!(lines("a\tb\\N\n\0'"), "a\\tb\\\\N\\n\0'");
        let values = |v: &str| written(|out| text(out, v.as_bytes(), Form::Values));
        assert_eq!(values("it's \\'"), "'it''s \\'''");
    }
}
