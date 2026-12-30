//! Which columns of Delta hold which of Elver. Delta has no column for a time of day, a UUID, JSON or
//! a number of any size. They become text, and the metadata of the column says what they were.

use delta_kernel::schema::{
    ColumnMetadataKey, DataType, MetadataValue, PrimitiveType, StructField,
};
use elver_sdk::protocol::{ColumnType, ErrorClass, Field};
use elver_sdk::{Error, Result};

const TYPE: &str = "elver.type";

fn name(ty: &ColumnType) -> Option<&'static str> {
    Some(match ty {
        ColumnType::NumericText => "numeric",
        ColumnType::Time => "time",
        ColumnType::Uuid => "uuid",
        ColumnType::Json => "json",
        _ => return None,
    })
}

/// The column of a table for one of a load.
pub fn to_delta(field: &Field) -> Result<StructField> {
    use PrimitiveType as P;
    let ty = match field.ty {
        ColumnType::Bool => P::Boolean,
        ColumnType::Int16 => P::Short,
        ColumnType::Int32 => P::Integer,
        ColumnType::Int64 => P::Long,
        ColumnType::Float32 => P::Float,
        ColumnType::Float64 => P::Double,
        ColumnType::Decimal { precision, scale } => {
            // Delta has no negative scale. More digits in front say the same.
            let digits = i16::from(precision) - i16::from(scale.min(0));
            let digits = u8::try_from(digits).unwrap_or(u8::MAX);
            P::decimal(digits, scale.max(0) as u8).map_err(|_| {
                let why = format!(
                    "column {:?} is decimal({precision},{scale}), which Delta cannot hold; load it \
                     as text",
                    field.name
                );
                Error::new(ErrorClass::Schema, why)
            })?
        }
        ColumnType::Binary => P::Binary,
        ColumnType::Date => P::Date,
        ColumnType::Timestamp { utc: true } => P::Timestamp,
        ColumnType::Timestamp { utc: false } => P::TimestampNtz,
        ColumnType::Text
        | ColumnType::NumericText
        | ColumnType::Time
        | ColumnType::Uuid
        | ColumnType::Json => P::String,
    };
    let out = StructField::new(&field.name, DataType::Primitive(ty), field.nullable);
    Ok(match name(&field.ty) {
        Some(name) => out.add_metadata([(TYPE, name)]),
        None => out,
    })
}

/// What a column of a table is loaded as. `None` for what Elver has no type for.
pub fn from_delta(field: &StructField, sink: bool) -> Option<ColumnType> {
    use PrimitiveType as P;
    let DataType::Primitive(ty) = field.data_type() else {
        return match field.data_type() {
            DataType::Array(_) | DataType::Map(_) | DataType::Struct(_) => Some(ColumnType::Json),
            _ => None,
        };
    };
    let said = match field.metadata.get(TYPE) {
        Some(MetadataValue::String(said)) => said.as_str(),
        _ => "",
    };
    Some(match ty {
        P::Boolean => ColumnType::Bool,
        P::Byte | P::Short => ColumnType::Int16,
        P::Integer => ColumnType::Int32,
        P::Long => ColumnType::Int64,
        P::Float => ColumnType::Float32,
        P::Double => ColumnType::Float64,
        P::Decimal(d) => ColumnType::Decimal { precision: d.precision(), scale: d.scale() as i8 },
        P::Binary => ColumnType::Binary,
        P::Date => ColumnType::Date,
        P::Timestamp => ColumnType::Timestamp { utc: true },
        P::TimestampNtz => ColumnType::Timestamp { utc: false },
        P::String => match said {
            "json" => ColumnType::Json,
            "numeric" => ColumnType::NumericText,
            // Other programs may have written something else, and a reader would have to check it.
            "time" if sink => ColumnType::Time,
            "uuid" if sink => ColumnType::Uuid,
            _ => ColumnType::Text,
        },
        _ => return None,
    })
}

/// Whether the values of a load fit into a column of a table.
pub fn holds(column: &StructField, load: &Field) -> bool {
    let nested = !matches!(column.data_type(), DataType::Primitive(_));
    let ty = from_delta(column, true).filter(|_| !nested);
    let text = |t: &ColumnType| *t == ColumnType::Text || name(t).is_some();
    ty.is_some_and(|ty| {
        let same = match (&ty, &load.ty) {
            // One with a negative scale is stored without.
            (ColumnType::Decimal { .. }, ColumnType::Decimal { scale, .. }) if *scale < 0 => {
                to_delta(load).is_ok_and(|d| from_delta(&d, true).is_some_and(|d| ty.holds(&d)))
            }
            _ => ty.holds(&load.ty),
        };
        same || (text(&ty) && ty == ColumnType::Text && text(&load.ty))
    })
}

/// Whether a table must give its columns names of its own to have this one.
pub fn is_odd(name: &str) -> bool {
    name.contains([' ', ',', ';', '{', '}', '(', ')', '\n', '\t', '='])
}

/// Whether the table works out values of this column by itself.
pub fn is_default(field: &StructField) -> bool {
    field.get_config_value(&ColumnMetadataKey::CurrentDefault).is_some()
}
