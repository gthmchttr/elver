//! Which type of Elver a column has, and which column each type of Elver gets.

use crate::catalog::Column;
use crate::wire::Version;
use elver_sdk::protocol::ColumnType as T;
use elver_sdk::sql::quote;
use elver_sdk::{Error, Result};
use serde_json::Value;
use std::collections::HashMap;

/// Comments that say what a column holds, where the server has no type for it.
const UTC: &str = "UTC";
const UUID: &str = "UUID";
const JSON: &str = "JSON";

/// More than 38 digits only fit into text here, and this is the widest type there is.
const NUMERIC: (u32, u32) = (65, 30);

/// The bytes that the columns of an index may have together.
const INDEXED: usize = 3072;

/// What the setting `types` says, by the name of the column in lower case.
pub type Chosen = HashMap<String, T>;

pub fn chosen(config: &Value) -> Result<Chosen> {
    let given = match &config["types"] {
        Value::Null => return Ok(Chosen::new()),
        Value::Object(given) => given,
        _ => return Err(Error::config("types must map columns to types")),
    };
    let named = |(column, ty): (&String, &Value)| {
        let ty = T::parse(ty.as_str().unwrap_or_default())
            .map_err(|e| Error::config(format!("types: {column:?}: {}", e.message)))?;
        Ok((column.to_lowercase(), ty))
    };
    given.iter().map(named).collect()
}

/// The type of the values of a column.
pub fn read(c: &Column, chosen: &Chosen) -> Result<T> {
    let own = own(c);
    let Some(ty) = chosen.get(&c.name.to_lowercase()) else { return Ok(own) };
    let number = matches!(own, T::Bool | T::Int16 | T::Int32 | T::Int64) && c.kind != "bit";
    let fits = match ty {
        T::Text => true,
        T::Bool => c.kind == "tinyint",
        T::Int16 | T::Int32 | T::Int64 => number && (own == T::Bool || ty.holds(&own)),
        T::Timestamp { .. } => c.kind == "datetime",
        _ => *ty == own,
    };
    if fits {
        return Ok(ty.clone());
    }
    Err(Error::config(format!(
        "types: column {:?} of type {} cannot be read as that; any column can be read as text, \
         whole numbers as a wider whole number, TINYINT as bool, and DATETIME as timestamptz",
        c.name, c.ty
    )))
}

fn own(c: &Column) -> T {
    let unsigned = c.ty.contains("unsigned");
    let marked = |mark: &str| c.comment == mark;
    match &*c.kind {
        "tinyint" if c.ty.starts_with("tinyint(1)") && !unsigned => T::Bool,
        "tinyint" | "year" => T::Int16,
        "smallint" if !unsigned => T::Int16,
        "smallint" | "mediumint" => T::Int32,
        "int" if !unsigned => T::Int32,
        "int" => T::Int64,
        "bigint" if !unsigned => T::Int64,
        "bigint" => T::Decimal { precision: 20, scale: 0 },
        "decimal" => match (c.precision, c.scale.unwrap_or(0)) {
            (Some(precision @ 1..=38), scale) => {
                T::Decimal { precision: precision as u8, scale: scale as i8 }
            }
            _ => T::NumericText,
        },
        "float" => T::Float32,
        "double" => T::Float64,
        "bit" if c.precision == Some(1) => T::Bool,
        "bit" => T::Binary,
        "date" => T::Date,
        "time" => T::Time,
        "datetime" => T::Timestamp { utc: marked(UTC) },
        "timestamp" => T::Timestamp { utc: true },
        "uuid" => T::Uuid,
        "char" if marked(UUID) && c.ty == "char(36)" => T::Uuid,
        "json" => T::Json,
        "longtext" if c.is_json || marked(JSON) => T::Json,
        "binary" | "varbinary" | "tinyblob" | "blob" | "mediumblob" | "longblob" => T::Binary,
        kind if is_geometry(kind) => T::Binary,
        // Also what was added to the server since: everything has a text.
        _ => T::Text,
    }
}

pub fn is_geometry(kind: &str) -> bool {
    matches!(
        kind,
        "geometry"
            | "point"
            | "linestring"
            | "polygon"
            | "multipoint"
            | "multilinestring"
            | "multipolygon"
            | "geometrycollection"
            | "geomcollection"
    )
}

/// The expression that reads a column as this type.
pub fn select(c: &Column, ty: &T, version: Version) -> String {
    let name = quote(&c.name);
    let maria = version.is_maria();
    match &*c.kind {
        // Longitude first, as everybody else has it.
        kind if is_geometry(kind) && *ty == T::Binary => match maria {
            true => format!("ST_AsBinary({name})"),
            false => format!("ST_AsBinary({name}, 'axis-order=long-lat')"),
        },
        kind if is_geometry(kind) => format!("ST_AsText({name})"),
        "vector" if maria => format!("VEC_ToText({name})"),
        "vector" => format!("VECTOR_TO_STRING({name})"),
        "bit" if *ty == T::Text => format!("CAST({name} + 0 AS CHAR)"),
        _ if *ty != T::Text => name,
        "char" | "varchar" | "tinytext" | "text" | "mediumtext" | "longtext" | "enum" | "set" => {
            name
        }
        // Bytes that are no text would become something else.
        "binary" | "varbinary" | "tinyblob" | "blob" | "mediumblob" | "longblob" => {
            format!("HEX({name})")
        }
        _ => format!("CAST({name} AS CHAR)"),
    }
}

/// The type of a new column.
pub fn name(ty: &T, version: Version, json_as_text: bool) -> String {
    let maria = version.is_maria();
    match ty {
        T::Bool => "TINYINT(1)".into(),
        T::Int16 => "SMALLINT".into(),
        T::Int32 => "INT".into(),
        T::Int64 => "BIGINT".into(),
        T::Float32 => "FLOAT".into(),
        T::Float64 => "DOUBLE".into(),
        T::Decimal { precision, scale: scale @ 0.. } => format!("DECIMAL({precision},{scale})"),
        // Zeros before the point. This many digits hold every value.
        T::Decimal { precision, scale } => format!("DECIMAL({})", precision + scale.unsigned_abs()),
        T::NumericText => format!("DECIMAL({},{})", NUMERIC.0, NUMERIC.1),
        T::Text => "LONGTEXT".into(),
        T::Binary => "LONGBLOB".into(),
        T::Date => "DATE".into(),
        T::Time => "TIME(6)".into(),
        T::Timestamp { utc: false } => "DATETIME(6)".into(),
        T::Timestamp { utc: true } => format!("DATETIME(6) COMMENT '{UTC}'"),
        T::Uuid if maria => "UUID".into(),
        T::Uuid => format!("CHAR(36) CHARACTER SET ascii COLLATE ascii_bin COMMENT '{UUID}'"),
        T::Json if json_as_text => format!("LONGTEXT COMMENT '{JSON}'"),
        T::Json => "JSON".into(),
    }
}

/// Whether it is the type that stands for numbers of any size.
pub fn is_widest(c: &Column) -> bool {
    c.kind == "decimal" && (c.precision, c.scale) == (Some(NUMERIC.0), Some(NUMERIC.1))
}

/// Whether its columns need a length of their own to be in an index.
pub fn is_long(ty: &T) -> bool {
    matches!(ty, T::Text | T::Binary | T::Json)
}

/// The type of a new column that is part of an index with these others. Long text cannot be.
pub fn key_name(ty: &T, others: &[&T], version: Version) -> String {
    let long = |ty: &T| is_long(ty);
    if !long(ty) {
        return name(ty, version, false);
    }
    // More than any of these takes.
    let short = others.iter().filter(|o| !long(o)).count() * 40;
    let bytes = INDEXED.saturating_sub(short) / (1 + others.iter().filter(|o| long(o)).count());
    match ty {
        T::Binary => format!("VARBINARY({bytes})"),
        _ => format!("VARCHAR({})", bytes / 4),
    }
}

/// The collation of new tables. It tells apart all texts that differ, also in spaces at the end.
pub fn exact(version: Version) -> &'static str {
    if version.is_maria() {
        "utf8mb4_nopad_bin"
    } else {
        "utf8mb4_0900_bin"
    }
}

/// Whether two texts are the same for this collation only if they have the same bytes.
pub fn is_exact(collation: &str) -> bool {
    collation == "binary" || collation == "utf8mb4_0900_bin" || collation.ends_with("_nopad_bin")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wire::Flavour;
    use serde_json::json;

    const MYSQL: Version = Version { flavour: Flavour::MySql, number: (8, 4, 0) };
    const MARIA: Version = Version { flavour: Flavour::MariaDb, number: (11, 4, 0) };

    fn column(ty: &str) -> Column {
        let kind = ty.split(['(', ' ']).next().unwrap().into();
        Column { name: "C".into(), kind, ty: ty.into(), ..Column::default() }
    }

    #[test]
    fn numbers_get_the_narrowest_type_that_holds_them_all() {
        for (ty, expected) in [
            ("tinyint(1)", T::Bool),
            ("tinyint", T::Int16),
            ("tinyint(1) unsigned", T::Int16),
            ("smallint", T::Int16),
            ("smallint(5) unsigned", T::Int32),
            ("mediumint unsigned", T::Int32),
            ("int(11)", T::Int32),
            ("int(10) unsigned zerofill", T::Int64),
            ("bigint", T::Int64),
            ("bigint unsigned", T::Decimal { precision: 20, scale: 0 }),
            ("year", T::Int16),
            ("inet6", T::Text),
            ("point", T::Binary),
        ] {
            assert_eq!(own(&column(ty)), expected, "{ty}");
        }
        let decimal = |p, s| Column { precision: Some(p), scale: Some(s), ..column("decimal") };
        assert_eq!(own(&decimal(38, 30)), T::Decimal { precision: 38, scale: 30 });
        assert_eq!(own(&decimal(39, 0)), T::NumericText);
    }

    #[test]
    fn users_choose_what_loses_nothing() {
        let chosen = |ty: &str| chosen(&json!({"types": {"c": ty}})).unwrap();
        let read = |c: &str, ty: &str| super::read(&column(c), &chosen(ty)).ok();
        assert_eq!(read("tinyint(1)", "smallint"), Some(T::Int16));
        assert_eq!(read("tinyint", "bool"), Some(T::Bool));
        assert_eq!(read("int", "bigint"), Some(T::Int64));
        assert_eq!(read("int", "smallint"), None);
        assert_eq!(read("datetime(6)", "timestamptz"), Some(T::Timestamp { utc: true }));
        assert_eq!(read("time", "text"), Some(T::Text));
        assert_eq!(read("text", "uuid"), None);
        super::chosen(&json!({"types": {"c": "colour"}})).unwrap_err();
        super::chosen(&json!({"types": ["c"]})).unwrap_err();
    }

    #[test]
    fn keys_fit_into_an_index() {
        let text = "VARCHAR(768)";
        assert_eq!(key_name(&T::Text, &[], MYSQL), text);
        assert_eq!(key_name(&T::Text, &[&T::Text], MARIA), "VARCHAR(384)");
        assert_eq!(key_name(&T::Text, &[&T::Int64], MARIA), "VARCHAR(758)");
        assert_eq!(key_name(&T::Binary, &[], MARIA), "VARBINARY(3072)");
        assert_eq!(key_name(&T::Int64, &[&T::Text], MARIA), "BIGINT");
    }

    #[test]
    fn numbers_with_zeros_before_the_point() {
        let tens = T::Decimal { precision: 5, scale: -2 };
        assert_eq!(name(&tens, MYSQL, false), "DECIMAL(7)");
    }
}
