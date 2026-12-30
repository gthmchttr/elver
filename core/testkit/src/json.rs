//! Rows as JSON objects, written and read without any code of a connector.

use crate::data::{Cell, Row, TableDef};
use crate::text;
use elver_protocol::{ColumnType as T, Error, Field, Result};
use serde_json::json;

/// A value as JSON text.
pub fn write_cell(ty: &T, cell: &Cell) -> String {
    let quoted = |s: String| json!(s).to_string();
    match (ty, cell) {
        (_, Cell::Null) => "null".into(),
        (T::Bool, Cell::Bool(v)) => v.to_string(),
        (T::Date, Cell::Int(v)) => quoted(text::date(*v)),
        (T::Time, Cell::Int(v)) => quoted(text::time(*v)),
        (T::Timestamp { utc }, Cell::Int(v)) => quoted(text::timestamp(*v, ' ', *utc)),
        (_, Cell::Int(v)) => v.to_string(),
        (_, Cell::Float(v)) if !f64::from_bits(*v).is_finite() => {
            quoted(f64::from_bits(*v).to_string().replace("inf", "Infinity"))
        }
        (T::Float32, Cell::Float(v)) => (f64::from_bits(*v) as f32).to_string(),
        (_, Cell::Float(v)) => f64::from_bits(*v).to_string(),
        (T::Decimal { scale, .. }, Cell::Decimal(v)) => text::decimal(v, *scale),
        (T::Uuid, Cell::Bytes(b)) => quoted(text::hex(b)),
        (_, Cell::Bytes(b)) => quoted(format!("\\x{}", text::hex(b))),
        (T::NumericText | T::Json, Cell::Text(v)) => v.clone(),
        (_, Cell::Text(v)) => quoted(v.clone()),
        other => panic!("{other:?}"),
    }
}

fn read_text(ty: &T, raw: &str) -> Option<Cell> {
    let text = serde_json::from_str::<String>(raw).ok();
    let text = text.as_deref();
    Some(match ty {
        T::Bool => Cell::Bool(raw.parse().ok()?),
        T::Int16 | T::Int32 | T::Int64 => Cell::Int(raw.parse().ok()?),
        T::Float32 => Cell::float(text.unwrap_or(raw).parse::<f32>().ok()?.into()),
        T::Float64 => Cell::float(text.unwrap_or(raw).parse().ok()?),
        T::Decimal { scale, .. } => text::parse_decimal(raw, *scale)?,
        T::NumericText => Cell::text(text.unwrap_or(raw)),
        T::Json => Cell::text(raw),
        T::Text => Cell::text(text?),
        T::Binary => Cell::Bytes(text::unhex(text?.strip_prefix("\\x")?)?),
        T::Uuid => Cell::Bytes(text::unhex(&text?.replace('-', ""))?),
        T::Date => text::parse_date(text?)?,
        T::Time => text::parse_time(text?)?,
        T::Timestamp { utc } => text::parse_timestamp(text?, 'T', *utc)?,
    })
}

pub fn read_cell(ty: &T, raw: &str) -> Result<Cell> {
    // A json column has no key where there is no value.
    if raw == "null" && *ty != T::Json {
        return Ok(Cell::Null);
    }
    // The value itself would make the message useless when it is large.
    read_text(ty, raw).ok_or_else(|| Error::fatal(format!("there is a bad {ty:?}")))
}

pub fn to_line(table: &TableDef, row: &Row) -> String {
    let pair = |(f, c): (&Field, &Cell)| {
        format!("{}: {}", json!(f.name), write_cell(&f.ty, c))
    };
    let there =
        |(f, c): &(&Field, &Cell)| f.ty != T::Json || **c != Cell::Null;
    let pairs: Vec<_> = table.schema.fields.iter().zip(row).filter(there).map(pair).collect();
    format!("{{{}}}\n", pairs.join(", "))
}
