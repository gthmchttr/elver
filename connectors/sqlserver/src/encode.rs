//! From Arrow to the rows of a bulk load.

use crate::decode::{DAY_MICROS, EPOCH};
use crate::types::is_long_number;
use elver_sdk::arrow::array::*;
use elver_sdk::arrow::datatypes::*;
use elver_sdk::arrow::record_batch::RecordBatch;
use elver_sdk::protocol::{ColumnType as T, Schema};
use elver_sdk::{Error, ErrorClass, Result};
use tiberius::numeric::Numeric;
use tiberius::time::{Date, DateTime2, DateTimeOffset, Time};
use tiberius::{ColumnData, TokenRow, Uuid};

/// The values of one column.
enum Values<'a> {
    Bool(&'a BooleanArray),
    Int16(&'a [i16]),
    Int32(&'a [i32]),
    Int64(&'a [i64]),
    Float32(&'a [f32]),
    Float64(&'a [f64]),
    Decimal(&'a [i128], u8),
    /// Those with this many zeros before the point, which the server has none of.
    Zeros(&'a [i128], u32),
    /// As text.
    LongZeros(&'a [i128], usize),
    Text(&'a StringArray),
    Binary(&'a BinaryArray),
    Date(&'a [i32]),
    Time(&'a [i64]),
    Timestamp(&'a [i64]),
    TimestampUtc(&'a [i64]),
    Uuid(&'a FixedSizeBinaryArray),
}

pub struct Rows<'a> {
    columns: Vec<(Values<'a>, &'a dyn Array, &'a str)>,
    rows: usize,
}

impl<'a> Rows<'a> {
    pub fn new(batch: &'a RecordBatch, schema: &'a Schema) -> Self {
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
                    let v = a.as_primitive::<Decimal128Type>().values();
                    match u8::try_from(*scale) {
                        Ok(scale) => Values::Decimal(v, scale),
                        Err(_) if is_long_number(&f.ty) => {
                            Values::LongZeros(v, scale.unsigned_abs().into())
                        }
                        Err(_) => Values::Zeros(v, scale.unsigned_abs().into()),
                    }
                }
                T::NumericText | T::Text | T::Json => Values::Text(a.as_string()),
                T::Binary => Values::Binary(a.as_binary()),
                T::Date => Values::Date(a.as_primitive::<Date32Type>().values()),
                T::Time => Values::Time(a.as_primitive::<Time64MicrosecondType>().values()),
                T::Timestamp { utc } => {
                    let v = a.as_primitive::<TimestampMicrosecondType>().values();
                    if *utc {
                        Values::TimestampUtc(v)
                    } else {
                        Values::Timestamp(v)
                    }
                }
                T::Uuid => Values::Uuid(a.as_fixed_size_binary()),
            };
            (values, a, f.name.as_str())
        });
        Self { columns: columns.collect(), rows: batch.num_rows() }
    }

    pub fn len(&self) -> usize {
        self.rows
    }

    pub fn is_null(&self, column: usize, row: usize) -> bool {
        self.columns[column].1.is_null(row)
    }

    /// Rows with a value that is too long for the library's bulk load.
    pub fn long(&self) -> Vec<usize> {
        let mut long = vec![];
        for (values, ..) in &self.columns {
            match values {
                Values::Text(v) if v.value_data().len() > MOST / 2 => {
                    long.extend((0..self.rows).filter(|&i| {
                        v.value_length(i) as usize > MOST / 2
                            && v.value(i).encode_utf16().count() > MOST / 2
                    }));
                }
                Values::Binary(v) if v.value_data().len() > MOST => {
                    long.extend((0..self.rows).filter(|&i| v.value_length(i) as usize > MOST));
                }
                _ => {}
            }
        }
        long.sort_unstable();
        long.dedup();
        long
    }

    pub fn row(&self, i: usize) -> Result<TokenRow<'a>> {
        let mut row = TokenRow::with_capacity(self.columns.len());
        for (values, array, name) in &self.columns {
            row.push(values.get(i, array.is_null(i)).map_err(|why| {
                Error::new(ErrorClass::BadData, format!("column {name:?}: {why}"))
            })?);
        }
        Ok(row)
    }
}

const NOT_FINITE: &str = "SQL Server has no NaN and no infinity";
const YEAR: &str = "SQL Server has the years 1 to 9999";
const TOO_LONG: &str = "one value may have at most 2 GB";

/// The most bytes of a value in a bulk load.
const MOST: usize = 65_535;
/// Texts have two bytes for most characters.
const LONGEST: usize = (1 << 30) - 1;

impl<'a> Values<'a> {
    #[inline]
    fn get(&self, i: usize, null: bool) -> std::result::Result<ColumnData<'a>, &'static str> {
        use ColumnData as D;
        Ok(match self {
            Self::Bool(v) => D::Bit((!null).then(|| v.value(i))),
            Self::Int16(v) => D::I16((!null).then(|| v[i])),
            Self::Int32(v) => D::I32((!null).then(|| v[i])),
            Self::Int64(v) => D::I64((!null).then(|| v[i])),
            Self::Float32(v) if null || v[i].is_finite() => D::F32((!null).then(|| v[i])),
            Self::Float64(v) if null || v[i].is_finite() => D::F64((!null).then(|| v[i])),
            Self::Float32(_) | Self::Float64(_) => return Err(NOT_FINITE),
            Self::Decimal(v, scale) => {
                D::Numeric((!null).then(|| Numeric::new_with_scale(v[i], *scale)))
            }
            Self::Zeros(v, zeros) => {
                D::Numeric((!null).then(|| Numeric::new_with_scale(v[i] * 10i128.pow(*zeros), 0)))
            }
            Self::LongZeros(v, zeros) => D::String((!null).then(|| match v[i] {
                0 => "0".into(),
                v => format!("{v}{}", "0".repeat(*zeros)).into(),
            })),
            Self::Text(_) if null => D::String(None),
            Self::Text(v) if v.value_length(i) as usize <= LONGEST => {
                D::String(Some(v.value(i).into()))
            }
            Self::Binary(_) if null => D::Binary(None),
            Self::Binary(v) if v.value_length(i) as usize <= 2 * LONGEST => {
                D::Binary(Some(v.value(i).into()))
            }
            Self::Text(_) | Self::Binary(_) => return Err(TOO_LONG),
            Self::Date(_) if null => D::Date(None),
            Self::Date(v) => D::Date(Some(date(v[i].into())?)),
            Self::Time(v) => D::Time((!null).then(|| Time::new(v[i] as u64 * 10, 7))),
            Self::Timestamp(_) if null => D::DateTime2(None),
            Self::Timestamp(v) => D::DateTime2(Some(moment(v[i], 6)?)),
            Self::TimestampUtc(_) if null => D::DateTimeOffset(None),
            Self::TimestampUtc(v) => {
                D::DateTimeOffset(Some(DateTimeOffset::new(moment(v[i], 7)?, 0)))
            }
            Self::Uuid(v) => {
                let bytes = (!null).then(|| Uuid::from_slice(v.value(i)));
                D::Guid(bytes.transpose().map_err(|_| "not a UUID")?)
            }
        })
    }
}

fn date(days: i64) -> std::result::Result<Date, &'static str> {
    let days = u32::try_from(days + EPOCH).ok().filter(|d| *d < 3_652_059);
    days.map(Date::new).ok_or(YEAR)
}

/// With 6 or 7 digits of a second.
fn moment(micros: i64, digits: u8) -> std::result::Result<DateTime2, &'static str> {
    let of_day = micros.rem_euclid(DAY_MICROS) as u64;
    let time = Time::new(if digits == 7 { of_day * 10 } else { of_day }, digits);
    Ok(DateTime2::new(date(micros.div_euclid(DAY_MICROS))?, time))
}
