//! From Arrow to the rows of a binary `COPY`.

use crate::decode::{EPOCH_DAYS, EPOCH_MICROS, SIGNATURE};
use crate::numeric;
use elver_sdk::arrow::array::*;
use elver_sdk::arrow::datatypes::*;
use elver_sdk::arrow::record_batch::RecordBatch;
use elver_sdk::protocol::{ColumnType, Schema};
use elver_sdk::{Error, ErrorClass, Result};

/// What every such `COPY` starts with: no flags, and nothing added.
pub fn header() -> Vec<u8> {
    [&SIGNATURE[..], &[0; 8]].concat()
}

/// And what it ends with.
pub const END: [u8; 2] = [0xff, 0xff];

/// One column with its type already known, so that no row looks it up again.
enum Values<'a> {
    Bool(&'a BooleanArray),
    Int16(&'a Int16Array),
    Int32(&'a Int32Array),
    Int64(&'a Int64Array),
    Float32(&'a Float32Array),
    Float64(&'a Float64Array),
    Decimal(&'a Decimal128Array, i8),
    Numeric(&'a StringArray),
    Text(&'a StringArray),
    Jsonb(&'a StringArray),
    Binary(&'a BinaryArray),
    Date(&'a Date32Array),
    Time(&'a Time64MicrosecondArray),
    Timestamp(&'a TimestampMicrosecondArray),
    Uuid(&'a FixedSizeBinaryArray),
}

impl<'a> Values<'a> {
    /// `ty` comes from the schema that the batch was made with.
    fn new(ty: &ColumnType, jsonb: bool, array: &'a dyn Array) -> Self {
        use ColumnType as T;
        match ty {
            T::Bool => Self::Bool(array.as_boolean()),
            T::Int16 => Self::Int16(array.as_primitive()),
            T::Int32 => Self::Int32(array.as_primitive()),
            T::Int64 => Self::Int64(array.as_primitive()),
            T::Float32 => Self::Float32(array.as_primitive()),
            T::Float64 => Self::Float64(array.as_primitive()),
            T::Decimal { scale, .. } => Self::Decimal(array.as_primitive(), *scale),
            T::NumericText => Self::Numeric(array.as_string()),
            T::Json if jsonb => Self::Jsonb(array.as_string()),
            T::Text | T::Json => Self::Text(array.as_string()),
            T::Binary => Self::Binary(array.as_binary()),
            T::Date => Self::Date(array.as_primitive()),
            T::Time => Self::Time(array.as_primitive()),
            T::Timestamp { .. } => Self::Timestamp(array.as_primitive()),
            T::Uuid => Self::Uuid(array.as_fixed_size_binary()),
        }
    }

    /// Appends the value at `i`, which is not null, with its length.
    #[inline]
    fn put(&self, i: usize, out: &mut Vec<u8>) -> Result<(), &'static str> {
        fn fixed<const N: usize>(out: &mut Vec<u8>, value: [u8; N]) {
            out.extend((N as u32).to_be_bytes());
            out.extend(value);
        }
        fn bytes(out: &mut Vec<u8>, value: &[u8]) {
            // Arrow's own offsets do not reach further than this length does.
            out.extend((value.len() as u32).to_be_bytes());
            out.extend(value);
        }
        match self {
            Self::Bool(a) => fixed(out, [u8::from(a.value(i))]),
            Self::Int16(a) => fixed(out, a.value(i).to_be_bytes()),
            Self::Int32(a) => fixed(out, a.value(i).to_be_bytes()),
            Self::Int64(a) => fixed(out, a.value(i).to_be_bytes()),
            Self::Float32(a) => fixed(out, a.value(i).to_be_bytes()),
            Self::Float64(a) => fixed(out, a.value(i).to_be_bytes()),
            Self::Decimal(a, scale) => numeric::from_unscaled(a.value(i), *scale, out),
            Self::Numeric(a) => numeric::from_text(a.value(i), out)?,
            Self::Text(a) => bytes(out, a.value(i).as_bytes()),
            Self::Jsonb(a) => {
                let value = a.value(i).as_bytes();
                out.extend((value.len() as u32 + 1).to_be_bytes());
                out.push(1);
                out.extend(value);
            }
            Self::Binary(a) => bytes(out, a.value(i)),
            // The lowest value of each means "infinity" to Postgres. It checks the rest itself.
            Self::Date(a) => match a.value(i).checked_sub(EPOCH_DAYS) {
                None | Some(i32::MIN) => return Err("is a date earlier than Postgres can store"),
                Some(days) => fixed(out, days.to_be_bytes()),
            },
            Self::Time(a) => fixed(out, a.value(i).to_be_bytes()),
            Self::Timestamp(a) => match a.value(i).checked_sub(EPOCH_MICROS) {
                None | Some(i64::MIN) => {
                    return Err("is a timestamp earlier than Postgres can store")
                }
                Some(micros) => fixed(out, micros.to_be_bytes()),
            },
            Self::Uuid(a) => bytes(out, a.value(i)),
        }
        Ok(())
    }
}

/// Appends all rows of a batch. `jsonb` says which columns are of that type.
pub fn rows(batch: &RecordBatch, schema: &Schema, jsonb: &[bool], out: &mut Vec<u8>) -> Result<()> {
    let fields = schema.fields.iter().zip(jsonb).zip(batch.columns());
    let columns: Vec<_> =
        fields.map(|((f, jsonb), a)| (Values::new(&f.ty, *jsonb, a), a.nulls())).collect();
    let count = (columns.len() as u16).to_be_bytes();
    for i in 0..batch.num_rows() {
        out.extend(count);
        for (c, (values, nulls)) in columns.iter().enumerate() {
            if nulls.is_some_and(|n| n.is_null(i)) {
                out.extend((-1i32).to_be_bytes());
                continue;
            }
            values.put(i, out).map_err(|why| {
                let name = &schema.fields[c].name;
                Error::new(ErrorClass::BadData, format!("a value in column {name:?} {why}"))
            })?;
        }
    }
    Ok(())
}
