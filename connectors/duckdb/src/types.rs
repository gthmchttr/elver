//! DuckDB's types and Elver's.

use elver_sdk::protocol::ColumnType as T;

/// Marks a text column that holds exact decimal numbers. DuckDB has no type for decimals of any
/// size, and a plain VARCHAR would read back as ordinary text.
pub const NUMERIC_COMMENT: &str = "elver:numeric";

/// The type of a column in `CREATE TABLE`. [`of`] reads it back.
pub fn name(ty: &T) -> String {
    match ty {
        T::Bool => "BOOLEAN",
        T::Int16 => "SMALLINT",
        T::Int32 => "INTEGER",
        T::Int64 => "BIGINT",
        T::Float32 => "FLOAT",
        T::Float64 => "DOUBLE",
        T::Decimal { precision, scale } => {
            let (precision, scale) = decimal(*precision, *scale);
            return format!("DECIMAL({precision},{scale})");
        }
        T::NumericText | T::Text => "VARCHAR",
        T::Binary => "BLOB",
        T::Date => "DATE",
        T::Time => "TIME",
        T::Timestamp { utc: false } => "TIMESTAMP",
        T::Timestamp { utc: true } => "TIMESTAMP WITH TIME ZONE",
        T::Uuid => "UUID",
        T::Json => "JSON",
    }
    .into()
}

/// DuckDB wants `0 <= scale <= precision`. Widening to that keeps every value.
pub fn decimal(precision: u8, scale: i8) -> (u8, u8) {
    let whole = i16::from(precision) - i16::from(scale);
    let scale = scale.max(0) as u8;
    ((whole.max(0) as u8).saturating_add(scale), scale)
}

/// How a column is read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Read {
    pub ty: T,
    /// The DuckDB type it is converted to before it is exported, if not exported as it is.
    pub cast: Option<&'static str>,
    pub shape: Shape,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Shape {
    Plain,
    /// Nested, so read as JSON text.
    Nested,
    Json,
}

/// The Elver type of a DuckDB type name, as the catalog writes it. `None` if Elver has no exact
/// form for it.
pub fn of(duck: &str, comment: Option<&str>) -> Option<Read> {
    let read = |ty, cast, shape| Some(Read { ty, cast, shape });
    let plain = |ty| read(ty, None, Shape::Plain);
    let cast = |ty, to| read(ty, Some(to), Shape::Plain);
    // Arrays, lists, structs, maps and unions.
    let nested = ["STRUCT(", "MAP(", "UNION("];
    if duck.ends_with(']') || nested.iter().any(|n| duck.starts_with(n)) {
        return read(T::Json, None, Shape::Nested);
    }
    if let Some(parts) = duck.strip_prefix("DECIMAL(").and_then(|d| d.strip_suffix(')')) {
        let (precision, scale) = parts.split_once(',')?;
        let (precision, scale) = (precision.parse().ok()?, scale.parse().ok()?);
        return plain(T::Decimal { precision, scale });
    }
    if duck.starts_with("ENUM(") {
        return cast(T::Text, "VARCHAR");
    }
    match duck {
        "BOOLEAN" => plain(T::Bool),
        "TINYINT" | "UTINYINT" => cast(T::Int16, "SMALLINT"),
        "SMALLINT" => plain(T::Int16),
        "USMALLINT" => cast(T::Int32, "INTEGER"),
        "INTEGER" => plain(T::Int32),
        "UINTEGER" => cast(T::Int64, "BIGINT"),
        "BIGINT" => plain(T::Int64),
        "UBIGINT" => cast(T::Decimal { precision: 20, scale: 0 }, "DECIMAL(20,0)"),
        // Up to 39 digits, one more than a decimal has.
        "HUGEINT" | "UHUGEINT" | "BIGNUM" => cast(T::NumericText, "VARCHAR"),
        "FLOAT" => plain(T::Float32),
        "DOUBLE" => plain(T::Float64),
        "VARCHAR" if comment == Some(NUMERIC_COMMENT) => plain(T::NumericText),
        "VARCHAR" => plain(T::Text),
        "JSON" => read(T::Json, None, Shape::Json),
        "BLOB" => plain(T::Binary),
        "UUID" => cast(T::Uuid, "BLOB"),
        "DATE" => plain(T::Date),
        "TIME" => plain(T::Time),
        "TIMESTAMP" => plain(T::Timestamp { utc: false }),
        "TIMESTAMP_S" | "TIMESTAMP_MS" => cast(T::Timestamp { utc: false }, "TIMESTAMP"),
        "TIMESTAMP WITH TIME ZONE" => plain(T::Timestamp { utc: true }),
        // Nanoseconds, offsets and calendar intervals are exact only as text.
        "TIMESTAMP_NS"
        | "TIMESTAMP WITH TIME ZONE_NS"
        | "TIMESTAMPTZ_NS"
        | "TIME_NS"
        | "TIME WITH TIME ZONE"
        | "INTERVAL"
        | "BIT" => cast(T::Text, "VARCHAR"),
        _ => None,
    }
}

/// The type a sink reports for an existing column. It decides whether a load fits and how values
/// are cast on the way in, where DuckDB refuses what the column cannot hold.
pub fn target(duck: &str, comment: Option<&str>) -> T {
    match of(duck, comment) {
        // Written from text, which DuckDB parses or refuses.
        Some(read) if read.shape != Shape::Nested => read.ty,
        _ => T::Text,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_type_written_is_read_back() {
        let types = [
            T::Bool,
            T::Int16,
            T::Int32,
            T::Int64,
            T::Float32,
            T::Float64,
            T::Decimal { precision: 38, scale: 9 },
            T::Text,
            T::Binary,
            T::Date,
            T::Time,
            T::Timestamp { utc: false },
            T::Timestamp { utc: true },
            T::Uuid,
            T::Json,
        ];
        for ty in types {
            assert_eq!(of(&name(&ty), None).unwrap().ty, ty);
        }
        let numeric = of(&name(&T::NumericText), Some(NUMERIC_COMMENT)).unwrap();
        assert_eq!(numeric.ty, T::NumericText);
    }

    #[test]
    fn odd_decimals_are_widened_to_ones_duckdb_has() {
        assert_eq!(decimal(10, 2), (10, 2));
        assert_eq!(decimal(5, -2), (7, 0));
        assert_eq!(decimal(2, 5), (5, 5));
    }
}
