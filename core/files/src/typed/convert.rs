//! From the types a file may have to those of Elver.

use super::{nested, Nanoseconds};
use elver_sdk::arrow::array::*;
use elver_sdk::arrow::compute::{cast_with_options, take, CastOptions};
use elver_sdk::arrow::datatypes::*;
use elver_sdk::protocol::ColumnType;
use elver_sdk::{Error, ErrorClass, Result};
use std::sync::Arc;

const UUID: &str = "arrow.uuid";
const JSON: &str = "arrow.json";
/// What Elver itself says about a column of exact numbers without a fixed size.
const NUMERIC: &str = "elver.numeric";

const FINER: &str = "a time finer than a microsecond; set nanoseconds to cut or text to load it";
const RANGE: &str = "a value that is too large";

/// What a column of a file is loaded as.
pub fn column_type(field: &Field, nanoseconds: Nanoseconds) -> Result<ColumnType> {
    use DataType as D;
    let as_text = nanoseconds == Nanoseconds::Text;
    let decimal = |p: u8, s: i8| match p <= 38 && s >= 0 && s <= p as i8 {
        true => ColumnType::Decimal { precision: p, scale: s },
        false => ColumnType::NumericText,
    };
    Ok(match field.data_type() {
        D::Boolean => ColumnType::Bool,
        D::Int8 | D::Int16 | D::UInt8 => ColumnType::Int16,
        D::Int32 | D::UInt16 => ColumnType::Int32,
        D::Int64 | D::UInt32 => ColumnType::Int64,
        D::UInt64 => ColumnType::Decimal { precision: 20, scale: 0 },
        D::Float16 | D::Float32 => ColumnType::Float32,
        D::Float64 => ColumnType::Float64,
        D::Decimal32(p, s) | D::Decimal64(p, s) | D::Decimal128(p, s) | D::Decimal256(p, s) => {
            decimal(*p, *s)
        }
        D::Utf8 | D::LargeUtf8 | D::Utf8View => match field.extension_type_name() {
            Some(JSON) => ColumnType::Json,
            Some(NUMERIC) => ColumnType::NumericText,
            _ => ColumnType::Text,
        },
        D::FixedSizeBinary(16) if field.extension_type_name() == Some(UUID) => ColumnType::Uuid,
        D::Binary | D::LargeBinary | D::BinaryView | D::FixedSizeBinary(_) => ColumnType::Binary,
        D::Date32 | D::Date64 => ColumnType::Date,
        D::Time64(TimeUnit::Nanosecond) | D::Timestamp(TimeUnit::Nanosecond, _) if as_text => {
            ColumnType::Text
        }
        D::Time32(_) | D::Time64(_) => ColumnType::Time,
        D::Timestamp(_, zone) => ColumnType::Timestamp { utc: zone.is_some() },
        D::Interval(_) | D::Duration(_) | D::Null => ColumnType::Text,
        D::Dictionary(_, values) => {
            let values = Field::new(field.name(), values.as_ref().clone(), true);
            column_type(&values.with_metadata(field.metadata().clone()), nanoseconds)?
        }
        D::RunEndEncoded(_, values) => {
            let values = values.as_ref().clone().with_name(field.name());
            column_type(&values.with_metadata(field.metadata().clone()), nanoseconds)?
        }
        D::List(_)
        | D::LargeList(_)
        | D::ListView(_)
        | D::LargeListView(_)
        | D::FixedSizeList(..)
        | D::Struct(_)
        | D::Map(..) => ColumnType::Json,
        other => {
            let why = format!("column {:?}: {other} cannot be loaded", field.name());
            return Err(Error::new(ErrorClass::Schema, why));
        }
    })
}

/// A converted column. Values that did not fit are null in it.
pub struct Converted {
    pub array: ArrayRef,
    /// The rows of those values, and why.
    pub bad: Vec<(usize, &'static str)>,
}

fn arrow_failed(e: impl std::fmt::Display) -> Error {
    Error::fatal(e.to_string())
}

/// `to` is the lane's type of a column that [`column_type`] gave this type, or one that holds it.
pub fn convert(
    array: &ArrayRef,
    field: &Field,
    to: &DataType,
    nanoseconds: Nanoseconds,
) -> Result<Converted> {
    let fine = |array: ArrayRef| Ok(Converted { array, bad: vec![] });
    if array.data_type() == to {
        return fine(array.clone());
    }
    // Dictionaries and runs are ways to write values, which are converted like any others.
    let decoded = match array.data_type() {
        DataType::Dictionary(..) => {
            let dictionary = array.as_any_dictionary();
            Some(take(dictionary.values(), dictionary.keys(), None).map_err(arrow_failed)?)
        }
        DataType::RunEndEncoded(_, values) => Some(
            cast_with_options(array, values.data_type(), &CastOptions::default())
                .map_err(arrow_failed)?,
        ),
        _ => None,
    };
    if let Some(decoded) = decoded {
        return convert(&decoded, field, to, nanoseconds);
    }
    if array.data_type().is_nested() {
        return nested::to_json(array, field, nanoseconds);
    }
    let cut = nanoseconds == Nanoseconds::Cut;
    let micros = |v: i64| match cut || v % 1000 == 0 {
        true => Some(v.div_euclid(1000)),
        false => None,
    };
    let mut why = RANGE;
    let converted: ArrayRef = match (array.data_type(), to) {
        (DataType::Timestamp(unit, _), DataType::Timestamp(_, zone)) => {
            // The instants are in UTC, whatever the zone they are shown in.
            let values: TimestampMicrosecondArray = match unit {
                TimeUnit::Second => array
                    .as_primitive::<TimestampSecondType>()
                    .unary_opt(|v: i64| v.checked_mul(1_000_000)),
                TimeUnit::Millisecond => array
                    .as_primitive::<TimestampMillisecondType>()
                    .unary_opt(|v: i64| v.checked_mul(1000)),
                TimeUnit::Microsecond => array.as_primitive::<TimestampMicrosecondType>().clone(),
                TimeUnit::Nanosecond => {
                    why = FINER;
                    array.as_primitive::<TimestampNanosecondType>().unary_opt(micros)
                }
            };
            Arc::new(values.with_timezone_opt(zone.clone()))
        }
        // The library would drop the time of day, and wrap days that do not fit.
        (DataType::Date64, DataType::Date32) => {
            why = "a date in milliseconds that is not a day, or is too far from 1970";
            const DAY: i64 = 86_400_000;
            let day = |v: i64| (v % DAY == 0).then(|| i32::try_from(v / DAY).ok()).flatten();
            let values: Date32Array = array.as_primitive::<Date64Type>().unary_opt(day);
            Arc::new(values)
        }
        (DataType::Time64(TimeUnit::Nanosecond), DataType::Time64(_)) => {
            why = FINER;
            let values: Time64MicrosecondArray =
                array.as_primitive::<Time64NanosecondType>().unary_opt(micros);
            Arc::new(values)
        }
        (DataType::Timestamp(unit, Some(_)), DataType::Utf8) => {
            // Shown in UTC, whatever zone the file prefers.
            let utc = DataType::Timestamp(*unit, Some("+00:00".into()));
            let utc = cast_with_options(array, &utc, &CastOptions::default());
            cast_with_options(&utc.map_err(arrow_failed)?, to, &CastOptions::default())
                .map_err(arrow_failed)?
        }
        _ => {
            let options = CastOptions { safe: true, ..CastOptions::default() };
            cast_with_options(array, to, &options).map_err(arrow_failed)?
        }
    };
    if converted.null_count() == array.logical_null_count() {
        return fine(converted);
    }
    let was = array.logical_nulls();
    let bad = (0..array.len())
        .filter(|i| converted.is_null(*i) && was.as_ref().is_none_or(|n| n.is_valid(*i)));
    Ok(Converted { bad: bad.map(|i| (i, why)).collect(), array: converted })
}
