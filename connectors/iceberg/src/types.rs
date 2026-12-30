//! Which columns of Iceberg hold which of Elver. Iceberg has no column for JSON or a number of any
//! size. They become text, and a property of the table says what they were.

use crate::spec::{schema_error, Column, Metadata, Plain, Type};
use elver_sdk::protocol::{ColumnType, Field};
use elver_sdk::Result;

fn property(id: i32) -> String {
    format!("elver-type.{id}")
}

/// The type of a column for one of a load, and the property that says what it was.
pub fn to_iceberg(field: &Field, id: i32) -> Result<(Plain, Option<(String, String)>)> {
    let said = |name: &str| Some((property(id), name.into()));
    let mut more = None;
    let ty = match field.ty {
        ColumnType::Bool => Plain::Bool,
        ColumnType::Int16 | ColumnType::Int32 => Plain::Int,
        ColumnType::Int64 => Plain::Long,
        ColumnType::Float32 => Plain::Float,
        ColumnType::Float64 => Plain::Double,
        ColumnType::Decimal { precision, scale } => {
            // Iceberg has no negative scale. More digits in front say the same.
            let digits = i16::from(precision) - i16::from(scale.min(0));
            if digits > 38 || i16::from(scale) > digits {
                return Err(schema_error(format!(
                    "column {:?} is decimal({precision},{scale}), which Iceberg cannot hold; load \
                     it as text",
                    field.name
                )));
            }
            Plain::Decimal(digits as u8, scale.max(0))
        }
        ColumnType::Binary => Plain::Binary,
        ColumnType::Date => Plain::Date,
        ColumnType::Time => Plain::Time,
        ColumnType::Timestamp { utc } => Plain::Timestamp { utc, nanos: false },
        ColumnType::Uuid => Plain::Uuid,
        ColumnType::Text => Plain::Text,
        ColumnType::NumericText => {
            more = said("numeric");
            Plain::Text
        }
        ColumnType::Json => {
            more = said("json");
            Plain::Text
        }
    };
    Ok((ty, more))
}

/// What a column of a table is loaded as. `None` for what Elver has no type for.
pub fn from_iceberg(column: &Column, table: &Metadata) -> Option<ColumnType> {
    Some(match &column.ty {
        Type::Struct(_) | Type::List(_) | Type::Map(..) => {
            // Something within may be unknown.
            column.arrow()?;
            ColumnType::Json
        }
        Type::Other(_) => return None,
        Type::Plain(ty) => match ty {
            Plain::Bool => ColumnType::Bool,
            Plain::Int => ColumnType::Int32,
            Plain::Long => ColumnType::Int64,
            Plain::Float => ColumnType::Float32,
            Plain::Double => ColumnType::Float64,
            Plain::Decimal(precision, scale) => {
                ColumnType::Decimal { precision: *precision, scale: *scale }
            }
            Plain::Date => ColumnType::Date,
            Plain::Time => ColumnType::Time,
            Plain::Timestamp { utc, .. } => ColumnType::Timestamp { utc: *utc },
            Plain::Uuid => ColumnType::Uuid,
            Plain::Fixed(_) | Plain::Binary => ColumnType::Binary,
            Plain::Text => match table.properties.get(&property(column.id)).map(String::as_str) {
                Some("json") => ColumnType::Json,
                Some("numeric") => ColumnType::NumericText,
                _ => ColumnType::Text,
            },
        },
    })
}

/// The type a column needs so that it holds the values of a load, which may be the one it has.
/// `None` if there is none that Iceberg can change it to.
pub fn widened(column: &Column, table: &Metadata, load: &Field) -> Option<Plain> {
    let old = column.plain()?;
    let said = from_iceberg(column, table)?;
    let text = matches!(said, ColumnType::Text);
    let texts = [ColumnType::Text, ColumnType::NumericText, ColumnType::Json];
    if text && texts.contains(&load.ty) || said.holds(&load.ty) && !matches!(old, Plain::Fixed(_)) {
        // A decimal with a negative scale is looked at below, as it is stored without.
        if !matches!(load.ty, ColumnType::Decimal { scale, .. } if scale < 0) {
            return Some(old);
        }
    }
    let (new, _) = to_iceberg(load, column.id).ok()?;
    match (old, new) {
        (Plain::Int, Plain::Long) | (Plain::Float, Plain::Double) => Some(new),
        (Plain::Decimal(p, s), Plain::Decimal(q, t)) if s == t => Some(Plain::Decimal(p.max(q), s)),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn columns_become_wider_only_as_iceberg_allows() {
        let table: Metadata = serde_json::from_value(json!({
            "format-version": 2, "location": "", "last-column-id": 9,
            "properties": {"elver-type.2": "json"},
        }))
        .unwrap();
        let fit = |old: Plain, id, ty: ColumnType| {
            let name = "a".to_string();
            let (plain, defaults) = (Type::Plain(old), Default::default());
            let old = Column { id, name, required: false, ty: plain, defaults };
            widened(&old, &table, &Field::new("a", ty, true))
        };
        let decimal = |precision, scale| ColumnType::Decimal { precision, scale };
        assert_eq!(fit(Plain::Int, 1, ColumnType::Int16), Some(Plain::Int));
        assert_eq!(fit(Plain::Int, 1, ColumnType::Int64), Some(Plain::Long));
        assert_eq!(fit(Plain::Long, 1, ColumnType::Int32), Some(Plain::Long));
        assert_eq!(fit(Plain::Float, 1, ColumnType::Float64), Some(Plain::Double));
        assert_eq!(fit(Plain::Float, 1, ColumnType::Text), None);
        assert_eq!(fit(Plain::Decimal(9, 2), 1, decimal(12, 2)), Some(Plain::Decimal(12, 2)));
        assert_eq!(fit(Plain::Decimal(9, 2), 1, decimal(12, 3)), None);
        assert_eq!(fit(Plain::Decimal(4, 0), 1, decimal(3, -2)), Some(Plain::Decimal(5, 0)));
        assert_eq!(fit(Plain::Text, 1, ColumnType::Json), Some(Plain::Text));
        assert_eq!(fit(Plain::Text, 2, ColumnType::Text), None);
        assert_eq!(fit(Plain::Fixed(3), 1, ColumnType::Binary), None);
        assert_eq!(fit(Plain::Uuid, 1, ColumnType::Uuid), Some(Plain::Uuid));
        assert!(to_iceberg(&Field::new("a", decimal(38, -1), true), 1).is_err());
        assert!(to_iceberg(&Field::new("a", decimal(2, 5), true), 1).is_err());
    }
}
