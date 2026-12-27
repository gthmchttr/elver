//! Which type of Elver a column has, and which column each type of Elver gets.

use crate::catalog::{Column, JSON, NUMERIC};
use elver_sdk::protocol::ColumnType as T;
use elver_sdk::{Error, Result};
use serde_json::Value;
use std::collections::HashMap;

/// Compares texts by their code points, so that all that differ do, except in spaces at the end.
pub const EXACT: &str = "Latin1_General_100_BIN2";

/// The bytes that the columns of a key may have together, if the rows of the table are not in its
/// order. If they are, it is 900.
const INDEXED: usize = 1700;
pub const CLUSTERED: usize = 900;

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
    let fits = match ty {
        T::Text => true,
        T::Int16 | T::Int32 | T::Int64 => {
            matches!(own, T::Int16 | T::Int32 | T::Int64) && ty.holds(&own)
        }
        T::Timestamp { utc: true } => matches!(own, T::Timestamp { .. }),
        T::Json => is_text(&c.kind),
        _ => *ty == own,
    };
    if fits {
        return Ok(ty.clone());
    }
    Err(Error::config(format!(
        "types: column {:?} of type {} cannot be read as that; any column can be read as text, \
         whole numbers as wider whole numbers, text as json, and dates with a time as timestamptz",
        c.name,
        c.ty()
    )))
}

pub fn own(c: &Column) -> T {
    let marked = |mark: &str| c.mark.as_deref() == Some(mark);
    match &*c.kind {
        "bit" => T::Bool,
        "tinyint" | "smallint" => T::Int16,
        "int" => T::Int32,
        "bigint" => T::Int64,
        "decimal" | "numeric" => T::Decimal { precision: c.precision, scale: c.scale as i8 },
        "money" => T::Decimal { precision: 19, scale: 4 },
        "smallmoney" => T::Decimal { precision: 10, scale: 4 },
        "real" => T::Float32,
        "float" => T::Float64,
        "date" => T::Date,
        "time" => T::Time,
        "datetime2" | "datetime" | "smalldatetime" => T::Timestamp { utc: false },
        "datetimeoffset" => T::Timestamp { utc: true },
        "uniqueidentifier" => T::Uuid,
        "json" => T::Json,
        "varchar" if marked(NUMERIC) => T::NumericText,
        kind if is_text(kind) && (c.is_json || marked(JSON)) => T::Json,
        "binary" | "varbinary" | "image" | "timestamp" | "geometry" | "geography" => T::Binary,
        // Also what was added to the server since: everything has a text.
        _ => T::Text,
    }
}

pub fn is_text(kind: &str) -> bool {
    matches!(kind, "char" | "varchar" | "nchar" | "nvarchar" | "text" | "ntext")
}

/// Values that differ may be the same for the server.
pub fn is_vague(kind: &str) -> bool {
    is_text(kind) || matches!(kind, "binary" | "varbinary" | "sql_variant")
}

/// Has more digits of a second than Elver keeps.
pub fn is_cut(c: &Column, ty: &T) -> bool {
    let finer = matches!(&*c.kind, "time" | "datetime2" | "datetimeoffset") && c.scale > 6;
    finer && *ty != T::Text
}

/// The expression that reads a column as this type. Text is read as the bytes of UTF-16, because
/// one half of a pair that stands alone would otherwise end the whole read. `name` is the column.
pub fn select(c: &Column, ty: &T, name: &str) -> String {
    let unicode = |text: String, length: Option<i32>| match length {
        Some(length @ ..=4000) => {
            format!("CAST(CAST({text} AS nvarchar({length})) AS varbinary({}))", length * 2)
        }
        _ => format!("CAST(CAST({text} AS nvarchar(max)) AS varbinary(max))"),
    };
    let printed = |style: u8| unicode(format!("CONVERT(nvarchar(50), {name}, {style})"), Some(50));
    match (&*c.kind, ty) {
        ("nchar" | "nvarchar", _) => match c.limit() {
            Some(length) => format!("CAST({name} AS varbinary({}))", length * 2),
            None => format!("CAST({name} AS varbinary(max))"),
        },
        ("char" | "varchar" | "text" | "ntext", _) => unicode(name.into(), c.limit()),
        ("json" | "vector" | "xml", _) => unicode(name.into(), None),
        ("money" | "smallmoney", T::Decimal { precision, scale }) => {
            format!("CAST({name} AS decimal({precision},{scale}))")
        }
        // As it is shown. Its exact values are thirds of a hundredth.
        ("datetime", T::Timestamp { .. }) => format!("CAST({name} AS datetime2(3))"),
        ("smalldatetime", T::Timestamp { .. }) => format!("CAST({name} AS datetime2(0))"),
        ("geometry" | "geography", T::Binary) => format!("{name}.AsBinaryZM()"),
        ("geometry" | "geography", _) => unicode(format!("{name}.AsTextZM()"), None),
        ("hierarchyid", _) => unicode(format!("{name}.ToString()"), Some(4000)),
        ("sql_variant", _) => variant(name),
        (_, ty) if *ty != T::Text => name.into(),
        // With all digits, whatever else.
        ("real" | "float", _) => printed(3),
        ("money" | "smallmoney", _) => printed(2),
        ("date" | "time" | "datetime" | "smalldatetime" | "datetime2" | "datetimeoffset", _) => {
            printed(121)
        }
        ("binary" | "varbinary" | "image" | "timestamp", _) => {
            unicode(format!("CONVERT(varchar(max), CAST({name} AS varbinary(max)), 2)"), None)
        }
        ("uniqueidentifier", _) => unicode(format!("LOWER(CAST({name} AS char(36)))"), Some(36)),
        ("bit" | "tinyint" | "smallint" | "int" | "bigint" | "decimal" | "numeric", _) => {
            unicode(name.into(), Some(50))
        }
        // Types that users made themselves in .NET, and those of servers yet to come.
        _ => unicode(name.into(), None),
    }
}

/// Values of any type, each printed as its own type would be.
fn variant(name: &str) -> String {
    let is = |types: &[&str]| {
        let types: Vec<_> = types.iter().map(|t| format!("'{t}'")).collect();
        format!("SQL_VARIANT_PROPERTY({name}, 'BaseType') IN ({})", types.join(", "))
    };
    let print =
        |style: u8, ty: &str| format!("CONVERT(nvarchar(4000), CAST({name} AS {ty}), {style})");
    let cases = [
        (is(&["real"]), print(3, "real")),
        (is(&["float"]), print(3, "float")),
        (is(&["money", "smallmoney"]), print(2, "money")),
        (is(&["binary", "varbinary"]), print(2, "varbinary(8000)")),
        (is(&["date"]), print(121, "date")),
        (is(&["time"]), print(121, "time")),
        (is(&["datetimeoffset"]), print(121, "datetimeoffset")),
        (is(&["datetime"]), print(121, "datetime")),
        (is(&["smalldatetime", "datetime2"]), print(121, "datetime2")),
        (is(&["uniqueidentifier"]), format!("LOWER(CAST({name} AS char(36)))")),
    ];
    let cases = cases.map(|(is, print)| format!("WHEN {is} THEN {print}")).join(" ");
    format!("CAST(CASE {cases} ELSE CAST({name} AS nvarchar(4000)) END AS varbinary(8000))")
}

/// The type of a new column.
pub fn name(ty: &T) -> String {
    match ty {
        T::Bool => "bit".into(),
        T::Int16 => "smallint".into(),
        T::Int32 => "int".into(),
        T::Int64 => "bigint".into(),
        T::Float32 => "real".into(),
        T::Float64 => "float".into(),
        _ if is_long_number(ty) => format!("varchar(max) COLLATE {EXACT}"),
        T::Decimal { precision, scale: scale @ 0.. } => format!("decimal({precision},{scale})"),
        // Zeros before the point.
        T::Decimal { precision, scale } => format!("decimal({})", precision + scale.unsigned_abs()),
        T::Text | T::Json => "nvarchar(max)".into(),
        T::Binary => "varbinary(max)".into(),
        T::Date => "date".into(),
        // The library declares both with seven digits in a bulk load. They take no more space.
        T::Time => "time(7)".into(),
        T::Timestamp { utc: false } => "datetime2(6)".into(),
        T::Timestamp { utc: true } => "datetimeoffset(7)".into(),
        T::Uuid => "uniqueidentifier".into(),
        T::NumericText => unreachable!("a long number"),
    }
}

/// May have more than the 38 digits that a number has here, so it is kept as text.
pub fn is_long_number(ty: &T) -> bool {
    match ty {
        T::NumericText => true,
        T::Decimal { precision, scale } => *scale < 0 && precision + scale.unsigned_abs() > 38,
        _ => false,
    }
}

/// See [`MARK`](crate::catalog::MARK).
pub fn mark(ty: &T) -> Option<&'static str> {
    match ty {
        T::Json => Some(JSON),
        ty if is_long_number(ty) => Some(NUMERIC),
        _ => None,
    }
}

/// Whether its columns need a length of their own to be in an index.
pub fn is_long(ty: &T) -> bool {
    matches!(ty, T::Text | T::Binary | T::Json) || is_long_number(ty)
}

/// The most bytes that a value of a type without a length takes in an index.
fn width(ty: &T) -> usize {
    match ty {
        T::Decimal { .. } => 17,
        T::Uuid => 16,
        T::Timestamp { .. } => 10,
        _ => 8,
    }
}

/// The type of a new column that is part of an index with these others, and the most bytes that it
/// has there.
pub fn key_name(ty: &T, others: &[&T]) -> (String, usize) {
    if !is_long(ty) {
        return (name(ty), width(ty));
    }
    let short: usize = others.iter().filter(|o| !is_long(o)).map(|o| width(o)).sum();
    let bytes = INDEXED.saturating_sub(short) / (1 + others.iter().filter(|o| is_long(o)).count());
    let name = match ty {
        T::Binary => format!("varbinary({bytes})"),
        T::Text | T::Json => format!("nvarchar({}) COLLATE {EXACT}", bytes / 2),
        _ => format!("varchar({bytes}) COLLATE {EXACT}"),
    };
    (name, bytes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn column(kind: &str) -> Column {
        Column { name: "C".into(), kind: kind.into(), length: -1, ..Column::default() }
    }

    #[test]
    fn users_choose_what_loses_nothing() {
        let chosen = |ty: &str| chosen(&json!({"types": {"c": ty}})).unwrap();
        let read = |c: &str, ty: &str| super::read(&column(c), &chosen(ty)).ok();
        assert_eq!(read("tinyint", "int"), Some(T::Int32));
        assert_eq!(read("int", "smallint"), None);
        assert_eq!(read("bit", "int"), None);
        assert_eq!(read("datetime", "timestamptz"), Some(T::Timestamp { utc: true }));
        assert_eq!(read("datetimeoffset", "timestamp"), None);
        assert_eq!(read("varchar", "json"), Some(T::Json));
        assert_eq!(read("varchar", "uuid"), None);
        assert_eq!(read("time", "text"), Some(T::Text));
        super::chosen(&json!({"types": {"c": "colour"}})).unwrap_err();
        super::chosen(&json!({"types": ["c"]})).unwrap_err();
    }

    #[test]
    fn marks_say_more_than_the_type() {
        let marked = |kind: &str, mark: &str| Column { mark: Some(mark.into()), ..column(kind) };
        assert_eq!(own(&marked("varchar", NUMERIC)), T::NumericText);
        assert_eq!(own(&marked("nvarchar", NUMERIC)), T::Text);
        assert_eq!(own(&marked("nvarchar", JSON)), T::Json);
        assert_eq!(own(&Column { is_json: true, ..column("varchar") }), T::Json);
        assert_eq!(own(&column("a_type_of_the_future")), T::Text);
    }

    #[test]
    fn keys_fit_into_an_index() {
        let exact = |ty: &str| format!("{ty} COLLATE {EXACT}");
        assert_eq!(key_name(&T::Text, &[]), (exact("nvarchar(850)"), 1700));
        assert_eq!(key_name(&T::Text, &[&T::Text]).0, exact("nvarchar(425)"));
        assert_eq!(key_name(&T::Text, &[&T::Int64]).0, exact("nvarchar(846)"));
        assert_eq!(key_name(&T::Binary, &[]).0, "varbinary(1700)");
        assert_eq!(key_name(&T::NumericText, &[]).0, exact("varchar(1700)"));
        assert_eq!(key_name(&T::Int64, &[&T::Text]), ("bigint".into(), 8));
    }

    #[test]
    fn numbers_with_zeros_before_the_point() {
        let zeros = |precision, scale| T::Decimal { precision, scale };
        assert_eq!(name(&zeros(5, -2)), "decimal(7)");
        assert_eq!(mark(&zeros(5, -2)), None);
        assert_eq!(name(&zeros(38, -2)), exact_text());
        assert_eq!(mark(&zeros(38, -2)), Some(NUMERIC));
        fn exact_text() -> String {
            format!("varchar(max) COLLATE {EXACT}")
        }
    }
}
