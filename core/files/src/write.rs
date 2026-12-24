//! Values as text that reads back to exactly the same values, see [`crate::value`].

use crate::input::bad;
use crate::settings::Compress;
use crate::value::{civil, DAY};
use elver_sdk::arrow::array::*;
use elver_sdk::arrow::datatypes::*;
use elver_sdk::arrow::record_batch::RecordBatch;
use elver_sdk::protocol::ColumnType;
use elver_sdk::{Error, Result};
use std::io::Write;

/// A column of the file: which column of the lane fills it, if any.
#[derive(Debug, Clone)]
pub struct Target {
    pub from: Option<usize>,
    /// What the file's column holds, which may be wider than what arrives.
    pub ty: ColumnType,
}

/// The values that fill a column of the file.
pub enum Cells<'a> {
    Missing,
    Bool(&'a BooleanArray),
    Int16(&'a Int16Array),
    Int32(&'a Int32Array),
    Int64(&'a Int64Array),
    Float32(&'a Float32Array),
    /// A `real` in a file whose column is `double` by now.
    Widened(&'a Float32Array),
    Float64(&'a Float64Array),
    Decimal(&'a Decimal128Array, i8),
    Text(&'a StringArray),
    Binary(&'a BinaryArray),
    Date(&'a Date32Array),
    Time(&'a Time64MicrosecondArray),
    Timestamp(&'a TimestampMicrosecondArray, bool),
    Uuid(&'a FixedSizeBinaryArray),
}

impl<'a> Cells<'a> {
    #[inline]
    pub fn of(target: &Target, batch: &'a RecordBatch) -> Self {
        let Some(i) = target.from else { return Self::Missing };
        let a = batch.column(i);
        match a.data_type() {
            DataType::Boolean => Self::Bool(a.as_boolean()),
            DataType::Int16 => Self::Int16(a.as_primitive()),
            DataType::Int32 => Self::Int32(a.as_primitive()),
            DataType::Int64 => Self::Int64(a.as_primitive()),
            DataType::Float32 if target.ty == ColumnType::Float64 => {
                Self::Widened(a.as_primitive())
            }
            DataType::Float32 => Self::Float32(a.as_primitive()),
            DataType::Float64 => Self::Float64(a.as_primitive()),
            DataType::Decimal128(_, scale) => Self::Decimal(a.as_primitive(), *scale),
            DataType::Utf8 => Self::Text(a.as_string()),
            DataType::Binary => Self::Binary(a.as_binary()),
            DataType::Date32 => Self::Date(a.as_primitive()),
            DataType::Time64(_) => Self::Time(a.as_primitive()),
            DataType::Timestamp(_, zone) => Self::Timestamp(a.as_primitive(), zone.is_some()),
            DataType::FixedSizeBinary(_) => Self::Uuid(a.as_fixed_size_binary()),
            other => unreachable!("{other} is not a lane type"),
        }
    }

    #[inline]
    pub fn is_null(&self, i: usize) -> bool {
        match self {
            Self::Missing => true,
            Self::Bool(a) => a.is_null(i),
            Self::Int16(a) => a.is_null(i),
            Self::Int32(a) => a.is_null(i),
            Self::Int64(a) => a.is_null(i),
            Self::Float32(a) | Self::Widened(a) => a.is_null(i),
            Self::Float64(a) => a.is_null(i),
            Self::Decimal(a, _) => a.is_null(i),
            Self::Text(a) => a.is_null(i),
            Self::Binary(a) => a.is_null(i),
            Self::Date(a) => a.is_null(i),
            Self::Time(a) => a.is_null(i),
            Self::Timestamp(a, _) => a.is_null(i),
            Self::Uuid(a) => a.is_null(i),
        }
    }
    /// Appends a value that is not null as text, without quotes. `between` stands between date and
    /// time.
    pub fn show(&self, i: usize, between: u8, out: &mut Vec<u8>) -> Result<()> {
        let mut int = itoa::Buffer::new();
        match self {
            Self::Missing => {}
            Self::Text(a) => out.extend(a.value(i).as_bytes()),
            Self::Bool(a) => out.extend(if a.value(i) { &b"true"[..] } else { b"false" }),
            Self::Int16(a) => out.extend(int.format(a.value(i)).as_bytes()),
            Self::Int32(a) => out.extend(int.format(a.value(i)).as_bytes()),
            Self::Int64(a) => out.extend(int.format(a.value(i)).as_bytes()),
            Self::Float32(a) => {
                let v = a.value(i);
                float(v.into(), ryu::Buffer::new().format(v), out);
            }
            Self::Widened(a) => {
                let v = f64::from(a.value(i));
                float(v, ryu::Buffer::new().format(v), out);
            }
            Self::Float64(a) => {
                let v = a.value(i);
                float(v, ryu::Buffer::new().format(v), out);
            }
            Self::Decimal(a, scale) => decimal(a.value(i), *scale, out),
            Self::Binary(a) => {
                out.extend(b"\\x");
                for b in a.value(i) {
                    out.extend([HEX[usize::from(b >> 4)], HEX[usize::from(b & 15)]]);
                }
            }
            Self::Uuid(a) => {
                for (n, b) in a.value(i).iter().enumerate() {
                    if [4, 6, 8, 10].contains(&n) {
                        out.push(b'-');
                    }
                    out.extend([HEX[usize::from(b >> 4)], HEX[usize::from(b & 15)]]);
                }
            }
            Self::Date(a) => date(a.value(i).into(), out),
            Self::Time(a) => {
                let v = a.value(i);
                if !(0..=DAY).contains(&v) {
                    return Err(bad("a time of day is not between 00:00 and 24:00"));
                }
                time(v, out);
            }
            Self::Timestamp(a, utc) => {
                let v = a.value(i);
                date(v.div_euclid(DAY), out);
                out.push(between);
                time(v.rem_euclid(DAY), out);
                if *utc {
                    out.push(b'Z');
                }
            }
        }
        Ok(())
    }
}

const HEX: &[u8; 16] = b"0123456789abcdef";

/// `shown` has the fewest digits that read back to the same value.
fn float(v: f64, shown: &str, out: &mut Vec<u8>) {
    if v.is_nan() {
        out.extend(b"NaN");
    } else if v.is_infinite() {
        out.extend(if v > 0.0 { &b"inf"[..] } else { b"-inf" });
    } else {
        // 1e+300 cannot be taken for a code, as 1e300 can.
        match shown.split_once('e') {
            Some((digits, e)) if !e.starts_with('-') => {
                out.extend(digits.as_bytes());
                out.extend(b"e+");
                out.extend(e.as_bytes());
            }
            _ => out.extend(shown.as_bytes()),
        }
    }
}

fn decimal(v: i128, scale: i8, out: &mut Vec<u8>) {
    let mut buffer = itoa::Buffer::new();
    let digits = buffer.format(v.unsigned_abs()).as_bytes();
    if v < 0 {
        out.push(b'-');
    }
    let places = usize::from(scale.max(0).unsigned_abs());
    let whole = digits.len().saturating_sub(places);
    out.extend(if whole == 0 { &b"0"[..] } else { &digits[..whole] });
    if places > 0 {
        out.push(b'.');
        out.extend(std::iter::repeat_n(b'0', places.saturating_sub(digits.len())));
        out.extend(&digits[whole..]);
    }
    if scale < 0 && v != 0 {
        out.extend(std::iter::repeat_n(b'0', usize::from(scale.unsigned_abs())));
    }
}

fn two(v: u32, out: &mut Vec<u8>) {
    out.extend([b'0' + (v / 10) as u8, b'0' + (v % 10) as u8]);
}

fn date(days: i64, out: &mut Vec<u8>) {
    let (year, month, day) = civil(days);
    if (0..=9999).contains(&year) {
        two(year as u32 / 100, out);
        two(year as u32 % 100, out);
    } else {
        // ISO 8601 asks for a sign on longer years and on those before 0000.
        out.extend(format!("{year:+05}").as_bytes());
    }
    out.push(b'-');
    two(month, out);
    out.push(b'-');
    two(day, out);
}

fn time(micros: i64, out: &mut Vec<u8>) {
    let seconds = (micros / 1_000_000) as u32;
    two(seconds / 3600, out);
    out.push(b':');
    two(seconds / 60 % 60, out);
    out.push(b':');
    two(seconds % 60, out);
    let part = micros % 1_000_000;
    if part > 0 {
        out.extend(format!(".{part:06}").as_bytes());
    }
}

/// Both formats allow pieces to follow each other in one file, so every lane compresses its own.
pub fn compress(how: Compress, bytes: &[u8]) -> Result<Vec<u8>> {
    let failed = |e: std::io::Error| Error::from(e).context("compressing");
    match how {
        Compress::None => Ok(bytes.to_vec()),
        Compress::Gzip => {
            let level = flate2::Compression::default();
            let mut out = flate2::write::GzEncoder::new(Vec::with_capacity(bytes.len() / 3), level);
            out.write_all(bytes).map_err(failed)?;
            out.finish().map_err(failed)
        }
        Compress::Zstd => zstd::bulk::compress(bytes, 3).map_err(failed),
    }
}
