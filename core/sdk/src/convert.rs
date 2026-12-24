//! Protocol column types to and from Arrow. Logical types travel as Arrow extension names.

use crate::{protocol, Error, ErrorClass, Result};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use protocol::ColumnType as C;
use std::collections::HashMap;
use std::sync::Arc;

const EXTENSION: &str = "ARROW:extension:name";
const UUID: &str = "arrow.uuid";
const JSON: &str = "arrow.json";
const NUMERIC: &str = "elver.numeric";

pub fn to_arrow(schema: &protocol::Schema) -> SchemaRef {
    Arc::new(Schema::new(schema.fields.iter().map(field_to_arrow).collect::<Vec<_>>()))
}

pub fn from_arrow(schema: &Schema) -> Result<protocol::Schema> {
    let fields = schema.fields().iter().map(|f| field_from_arrow(f)).collect::<Result<_>>()?;
    Ok(protocol::Schema { fields })
}

fn field_to_arrow(f: &protocol::Field) -> Field {
    let (ty, extension) = match &f.ty {
        C::Bool => (DataType::Boolean, None),
        C::Int16 => (DataType::Int16, None),
        C::Int32 => (DataType::Int32, None),
        C::Int64 => (DataType::Int64, None),
        C::Float32 => (DataType::Float32, None),
        C::Float64 => (DataType::Float64, None),
        C::Decimal { precision, scale } => (DataType::Decimal128(*precision, *scale), None),
        C::NumericText => (DataType::Utf8, Some(NUMERIC)),
        C::Text => (DataType::Utf8, None),
        C::Binary => (DataType::Binary, None),
        C::Date => (DataType::Date32, None),
        C::Time => (DataType::Time64(TimeUnit::Microsecond), None),
        C::Timestamp { utc } => {
            (DataType::Timestamp(TimeUnit::Microsecond, utc.then(|| "UTC".into())), None)
        }
        C::Uuid => (DataType::FixedSizeBinary(16), Some(UUID)),
        C::Json => (DataType::Utf8, Some(JSON)),
    };
    let out = Field::new(&f.name, ty, f.nullable);
    match extension {
        Some(name) => out.with_metadata(HashMap::from([(EXTENSION.into(), name.into())])),
        None => out,
    }
}

fn field_from_arrow(f: &Field) -> Result<protocol::Field> {
    let extension = f.metadata().get(EXTENSION).map(String::as_str);
    let ty = match (f.data_type(), extension) {
        (DataType::Boolean, None) => C::Bool,
        (DataType::Int16, None) => C::Int16,
        (DataType::Int32, None) => C::Int32,
        (DataType::Int64, None) => C::Int64,
        (DataType::Float32, None) => C::Float32,
        (DataType::Float64, None) => C::Float64,
        (DataType::Decimal128(p, s), None) => C::Decimal { precision: *p, scale: *s },
        (DataType::Utf8, None) => C::Text,
        (DataType::Utf8, Some(NUMERIC)) => C::NumericText,
        (DataType::Utf8, Some(JSON)) => C::Json,
        (DataType::Binary, None) => C::Binary,
        (DataType::Date32, None) => C::Date,
        (DataType::Time64(TimeUnit::Microsecond), None) => C::Time,
        (DataType::Timestamp(TimeUnit::Microsecond, None), None) => C::Timestamp { utc: false },
        (DataType::Timestamp(TimeUnit::Microsecond, Some(z)), None) if &**z == "UTC" => {
            C::Timestamp { utc: true }
        }
        (DataType::FixedSizeBinary(16), Some(UUID)) => C::Uuid,
        (other, _) => {
            let why = format!("column {:?}: {other} is not an Elver type; cast it first", f.name());
            return Err(Error::new(ErrorClass::Schema, why));
        }
    };
    Ok(protocol::Field::new(f.name(), ty, f.is_nullable()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_type_round_trips() {
        let types = vec![
            C::Bool,
            C::Int16,
            C::Int32,
            C::Int64,
            C::Float32,
            C::Float64,
            C::Decimal { precision: 38, scale: 9 },
            C::NumericText,
            C::Text,
            C::Binary,
            C::Date,
            C::Time,
            C::Timestamp { utc: true },
            C::Timestamp { utc: false },
            C::Uuid,
            C::Json,
        ];
        let fields = types.into_iter().enumerate();
        let fields = fields.map(|(i, t)| protocol::Field::new(format!("c{i}"), t, i % 2 == 0));
        let schema = protocol::Schema { fields: fields.collect() };
        assert_eq!(from_arrow(&to_arrow(&schema)).unwrap(), schema);
    }

    #[test]
    fn unsupported_types_are_refused_not_guessed() {
        for ty in [
            DataType::UInt64,
            DataType::Timestamp(TimeUnit::Nanosecond, None),
            DataType::Timestamp(TimeUnit::Microsecond, Some("Asia/Kolkata".into())),
        ] {
            let e = from_arrow(&Schema::new(vec![Field::new("x", ty, true)])).unwrap_err();
            assert_eq!(e.class, ErrorClass::Schema);
        }
    }
}
