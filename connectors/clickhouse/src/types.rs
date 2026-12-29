//! ClickHouse types to Elver types and back, and the Arrow batches between them.
//! Rows travel as Arrow IPC with String read as bytes, so text that is not UTF-8 is
//! found here and rejected row by row, never silently altered.

use crate::client::{literal, quote};
use elver_sdk::arrow::array::{
    Array, ArrayRef, BinaryArray, BooleanArray, Decimal128Array, StringArray,
    Time64MicrosecondArray, Time64NanosecondArray, TimestampMicrosecondArray,
    TimestampNanosecondArray,
};
use elver_sdk::arrow::compute::filter_record_batch;
use elver_sdk::arrow::datatypes::{
    DataType, Field as ArrowField, Schema as ArrowSchema, SchemaRef, TimeUnit,
};
use elver_sdk::arrow::record_batch::RecordBatch;
use elver_sdk::convert::to_arrow;
use elver_sdk::protocol::{ColumnType as T, Error, ErrorClass, Field, Schema};
use elver_sdk::{LaneWriter, Reject, Result};
use std::sync::Arc;

/// How a column is selected so that Arrow carries it exactly.
#[derive(Debug, Clone, PartialEq)]
pub enum Read {
    /// As it is.
    Direct,
    /// Cast in the SELECT to this ClickHouse type.
    Cast(String),
    /// `toJSONString`, for nested and JSON values.
    Json,
}

#[derive(Debug, Clone)]
pub struct Column {
    pub field: Field,
    /// The type as ClickHouse names it, for messages.
    pub named: String,
    /// The type without Nullable and LowCardinality, for comparisons.
    pub base: String,
    pub read: Read,
    /// `DEFAULT`, `MATERIALIZED`, `ALIAS`, `EPHEMERAL` or nothing.
    pub kind: String,
    /// Part of the sorting, primary, partition or sampling key, so that no ALTER can change it.
    pub key: bool,
}

impl Column {
    /// The SELECT expression for this column, aliased to its name.
    pub fn expr(&self) -> String {
        let name = quote(&self.field.name);
        let value = match &self.read {
            Read::Direct => name.clone(),
            Read::Cast(to) => {
                let to = if self.field.nullable { format!("Nullable({to})") } else { to.clone() };
                format!("CAST({name} AS {to})")
            }
            Read::Json => format!("toJSONString({name})"),
        };
        format!("{value} AS {name}")
    }

    /// Whether an INSERT may give it a value.
    pub fn is_written(&self) -> bool {
        !matches!(&*self.kind, "MATERIALIZED" | "ALIAS" | "EPHEMERAL")
    }

    /// Whether it takes up space in the table.
    pub fn is_stored(&self) -> bool {
        !matches!(&*self.kind, "ALIAS" | "EPHEMERAL")
    }

    /// Whether every value of this Elver type fits as it is.
    pub fn is_native(&self, ty: &T) -> bool {
        self.base == type_name(ty) && !self.named.starts_with("LowCardinality(")
    }

    /// What a load may bring. The whole numbers that Elver has no type for take any number, because
    /// [`carry`] looks at each value.
    pub fn target_field(&self) -> Field {
        let whole = self.base.starts_with("UInt") || self.base == "Int8";
        let ty = if whole { T::NumericText } else { self.field.ty.clone() };
        Field { ty, ..self.field.clone() }
    }

    /// Its type once it holds `after`, or why that cannot be.
    pub fn altered(&self, after: &Field) -> Result<String> {
        let name = &self.field.name;
        let refuse = |why: &str| {
            let why = format!("column {name:?} of type {} {why}", self.named);
            Err(Error::new(ErrorClass::Schema, why))
        };
        if after.ty != self.target_field().ty {
            if !self.is_native(&self.field.ty) {
                return refuse("is too narrow for this load; change it by hand first");
            }
            return Ok(nullable(type_name(&after.ty), after.nullable));
        }
        if !after.nullable || self.field.nullable {
            return Ok(self.named.clone());
        }
        if self.read == Read::Json {
            return refuse("cannot hold null, and the load has no value for it; give it a DEFAULT");
        }
        Ok(match wrapped(&self.named, "LowCardinality") {
            Some(inner) => format!("LowCardinality(Nullable({inner}))"),
            None => nullable(self.named.clone(), true),
        })
    }
}

fn nullable(named: String, nullable: bool) -> String {
    if nullable {
        format!("Nullable({named})")
    } else {
        named
    }
}

/// `value`, which holds a `field` of a load, as an expression of the type `to` has, and a condition
/// that is only true if it is still the same value: ClickHouse cuts and wraps silently.
pub fn carry(value: &str, field: &Field, to: &Column) -> (String, Option<String>) {
    if to.is_native(&field.ty) && (to.field.nullable || !field.nullable) {
        return (value.into(), None);
    }
    let cast = format!("accurateCast({value}, {})", literal(&to.named));
    let back = literal(&nullable(type_name(&field.ty), field.nullable));
    let same = match field.ty {
        // As ClickHouse writes numbers: 1.50 is 1.5.
        T::NumericText => format!(
            "if(position({value}, '.') > 0, replaceRegexpOne({value}, '\\\\.?0*$', ''), {value})"
        ),
        _ => value.into(),
    };
    (cast.clone(), Some(format!("CAST({cast}, {back}) IS NOT DISTINCT FROM {same}")))
}

/// `INSERT ... SELECT` conditions that stop at the first value a column cannot hold.
pub fn checked<N: std::fmt::Debug>(checks: impl IntoIterator<Item = (N, String)>) -> String {
    let check = |(name, same): (N, String)| {
        let why = format!("column {name:?} of the target cannot hold a value of the load exactly");
        format!("NOT throwIf(NOT ({same}), {})", literal(&why))
    };
    let all: Vec<_> = checks.into_iter().map(check).collect();
    if all.is_empty() {
        "1".into()
    } else {
        all.join(" AND ")
    }
}

/// One column of a table, from `system.columns`.
pub fn column(name: &str, named: &str, comment: &str) -> Result<Column> {
    let (ty, nullable, read) = lane_type(named, comment).map_err(|why| {
        Error::new(ErrorClass::Schema, format!("column {name:?} of type {named}: {why}"))
    })?;
    let mut base = named.trim();
    while let Some(inner) = wrapped(base, "Nullable").or_else(|| wrapped(base, "LowCardinality")) {
        base = inner;
    }
    Ok(Column {
        field: Field::new(name, ty, nullable),
        named: named.to_string(),
        base: base.to_string(),
        read,
        kind: String::new(),
        key: false,
    })
}

fn lane_type(named: &str, comment: &str) -> std::result::Result<(T, bool, Read), String> {
    let mut rest = named.trim();
    let mut nullable = false;
    loop {
        if let Some(inner) = wrapped(rest, "Nullable") {
            nullable = true;
            rest = inner;
        } else if let Some(inner) = wrapped(rest, "LowCardinality") {
            rest = inner;
        } else {
            break;
        }
    }
    let cast = |to: &str| Read::Cast(to.to_string());
    let (ty, read) = match rest {
        "Bool" => (T::Bool, Read::Direct),
        "Int8" | "UInt8" => (T::Int16, cast("Int16")),
        "Int16" => (T::Int16, Read::Direct),
        "UInt16" => (T::Int32, cast("Int32")),
        "Int32" => (T::Int32, Read::Direct),
        "UInt32" => (T::Int64, cast("Int64")),
        "Int64" => (T::Int64, Read::Direct),
        // Every UInt64 is an exact decimal(20,0).
        "UInt64" => (T::Decimal { precision: 20, scale: 0 }, cast("Decimal(20, 0)")),
        "Int128" | "Int256" | "UInt128" | "UInt256" => (T::NumericText, cast("String")),
        "Float32" | "BFloat16" => (T::Float32, cast("Float32")),
        "Float64" => (T::Float64, Read::Direct),
        "String" => {
            let ty = match comment {
                "elver:binary" => T::Binary,
                "elver:json" => T::Json,
                "elver:numeric" => T::NumericText,
                _ => T::Text,
            };
            (ty, Read::Direct)
        }
        "Date" | "Date32" => (T::Date, Read::Direct),
        "DateTime" => (T::Timestamp { utc: false }, cast("DateTime64(6)")),
        "Time" => (T::Time, cast("Time64(6)")),
        "UUID" => (T::Uuid, Read::Direct),
        "IPv4" | "IPv6" => (T::Text, cast("String")),
        "JSON" | "Dynamic" | "Variant" | "Point" | "Ring" | "Polygon" | "MultiPolygon" => {
            (T::Json, Read::Json)
        }
        _ if rest.starts_with("FixedString(") => (T::Binary, Read::Direct),
        _ if rest.starts_with("Enum8(") || rest.starts_with("Enum16(") => (T::Text, cast("String")),
        _ if rest.starts_with("Array(")
            || rest.starts_with("Map(")
            || rest.starts_with("Tuple(")
            || rest.starts_with("Nested(") =>
        {
            (T::Json, Read::Json)
        }
        _ if rest.starts_with("AggregateFunction(")
            || rest.starts_with("SimpleAggregateFunction(") =>
        {
            return Err("an aggregate state is not a value; read it through a view that applies \
                 finalizeAggregation or a -Merge function"
                .into())
        }
        _ => {
            if let Some((precision, scale)) = decimal(rest) {
                if precision <= 38 {
                    (T::Decimal { precision: precision as u8, scale }, Read::Direct)
                } else {
                    (T::NumericText, cast("String"))
                }
            } else if let Some((precision, zone)) = datetime64(rest) {
                let utc = zone.is_some();
                let read = if precision <= 6 {
                    cast(&match &zone {
                        Some(zone) => format!("DateTime64(6, {})", literal(zone)),
                        None => "DateTime64(6)".into(),
                    })
                } else {
                    Read::Direct
                };
                (T::Timestamp { utc }, read)
            } else if let Some(zone) = datetime(rest) {
                let read = cast(&format!("DateTime64(6, {})", literal(&zone)));
                (T::Timestamp { utc: true }, read)
            } else if let Some(precision) = time64(rest) {
                let read = if precision <= 6 { cast("Time64(6)") } else { Read::Direct };
                (T::Time, read)
            } else {
                return Err(
                    "Elver cannot read this type; cast it in a view to a type it can".into()
                );
            }
        }
    };
    Ok((ty, nullable, read))
}

/// The inside of `Name(...)`, when the whole type is that.
fn wrapped<'a>(named: &'a str, outer: &str) -> Option<&'a str> {
    named.strip_prefix(outer)?.strip_prefix('(')?.strip_suffix(')').map(str::trim)
}

/// `Decimal(p, s)` and the sized spellings, as precision and scale.
fn decimal(named: &str) -> Option<(u32, i8)> {
    for (spelling, precision) in
        [("Decimal32", 9), ("Decimal64", 18), ("Decimal128", 38), ("Decimal256", 76)]
    {
        if let Some(scale) = wrapped(named, spelling) {
            return Some((precision, scale.parse().ok()?));
        }
    }
    let args = wrapped(named, "Decimal")?;
    let (precision, scale) = args.split_once(',')?;
    Some((precision.trim().parse().ok()?, scale.trim().parse().ok()?))
}

/// `DateTime64(p)` or `DateTime64(p, 'zone')`.
fn datetime64(named: &str) -> Option<(u32, Option<String>)> {
    let args = wrapped(named, "DateTime64")?;
    let (precision, zone) = match args.split_once(',') {
        Some((precision, zone)) => (precision, Some(unquote(zone.trim())?)),
        None => (args, None),
    };
    Some((precision.trim().parse().ok()?, zone))
}

/// `DateTime('zone')`.
fn datetime(named: &str) -> Option<String> {
    unquote(wrapped(named, "DateTime")?)
}

fn time64(named: &str) -> Option<u32> {
    wrapped(named, "Time64")?.parse().ok()
}

fn unquote(text: &str) -> Option<String> {
    text.strip_prefix('\'')?.strip_suffix('\'').map(|s| s.replace("\\'", "'"))
}

/// The ClickHouse type a new column of this Elver type gets.
pub fn type_name(ty: &T) -> String {
    match ty {
        T::Bool => "Bool".into(),
        T::Int16 => "Int16".into(),
        T::Int32 => "Int32".into(),
        T::Int64 => "Int64".into(),
        T::Float32 => "Float32".into(),
        T::Float64 => "Float64".into(),
        T::Decimal { precision, scale } => format!("Decimal({precision}, {scale})"),
        T::NumericText | T::Text | T::Binary | T::Json => "String".into(),
        T::Date => "Date32".into(),
        T::Time => "Time64(6)".into(),
        T::Timestamp { utc: true } => "DateTime64(6, 'UTC')".into(),
        T::Timestamp { utc: false } => "DateTime64(6)".into(),
        T::Uuid => "UUID".into(),
    }
}

/// Binary, JSON and exact numbers live in String columns that say so in their comment, because
/// ClickHouse's JSON type holds only objects and a plain String reads as text.
pub fn comment(ty: &T) -> Option<&'static str> {
    match ty {
        T::NumericText => Some("elver:numeric"),
        T::Binary => Some("elver:binary"),
        T::Json => Some("elver:json"),
        _ => None,
    }
}

/// The type of a new column for `field`.
pub fn column_type(field: &Field) -> String {
    nullable(type_name(&field.ty), field.nullable)
}

/// A new column in `CREATE TABLE` or `ADD COLUMN`.
pub fn definition(field: &Field) -> String {
    let comment = comment(&field.ty).map_or(String::new(), |c| format!(" COMMENT '{c}'"));
    format!("{} {}{comment}", quote(&field.name), column_type(field))
}

/// The days and microseconds ClickHouse's Date32 and DateTime64 hold: 1900 to 2299.
pub const FIRST_DAY: i32 = -25_567;
pub const LAST_DAY: i32 = 120_529;
const DAY_MICROS: i64 = 86_400_000_000;

/// What a sink must refuse rather than let ClickHouse clamp or wrap.
pub fn check_values(schema: &Schema, batch: &RecordBatch) -> Result<()> {
    for (field, array) in schema.fields.iter().zip(batch.columns()) {
        let refuse = |what: &str| {
            Error::new(
                ErrorClass::BadData,
                format!(
                    "column {:?}: {what}; ClickHouse holds dates and timestamps from \
                     1900-01-01 to 2299-12-31",
                    field.name
                ),
            )
        };
        match &field.ty {
            T::Date => {
                let days = array
                    .as_any()
                    .downcast_ref::<elver_sdk::arrow::array::Date32Array>()
                    .ok_or_else(|| Error::fatal("a date column that is not dates"))?;
                if days.iter().flatten().any(|d| !(FIRST_DAY..=LAST_DAY).contains(&d)) {
                    return Err(refuse("a date outside that range"));
                }
            }
            T::Timestamp { .. } => {
                let micros = array
                    .as_any()
                    .downcast_ref::<TimestampMicrosecondArray>()
                    .ok_or_else(|| Error::fatal("a timestamp column that is not timestamps"))?;
                let range =
                    i64::from(FIRST_DAY) * DAY_MICROS..(i64::from(LAST_DAY) + 1) * DAY_MICROS;
                if micros.iter().flatten().any(|v| !range.contains(&v)) {
                    return Err(refuse("a timestamp outside that range"));
                }
            }
            T::Time => {
                let micros = array
                    .as_any()
                    .downcast_ref::<Time64MicrosecondArray>()
                    .ok_or_else(|| Error::fatal("a time column that is not times"))?;
                // Time64 holds about 999 hours either way.
                let limit = 999 * 3600 * 1_000_000i64;
                if micros.iter().flatten().any(|v| v.abs() > limit) {
                    return Err(Error::new(
                        ErrorClass::BadData,
                        format!("column {:?}: a time ClickHouse cannot hold", field.name),
                    ));
                }
            }
            T::Json => {
                let texts = array
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .ok_or_else(|| Error::fatal("a json column that is not text"))?;
                if texts.iter().flatten().any(|v| !elver_sdk::rows::is_json(v)) {
                    return Err(Error::new(
                        ErrorClass::BadData,
                        format!("column {:?}: a value that is not JSON", field.name),
                    ));
                }
            }
            _ => {}
        }
    }
    Ok(())
}

/// A batch as ClickHouse read it, made into the lane's batch. Rows that cannot be
/// represented exactly are rejected with the reason; the rest are sent.
pub fn send(
    batch: RecordBatch,
    columns: &[Column],
    schema: &Schema,
    out: &mut LaneWriter,
) -> Result<()> {
    let mut bad: Vec<(usize, String, String)> = vec![];
    let mut arrays: Vec<ArrayRef> = vec![];
    for (i, column) in columns.iter().enumerate() {
        let array = batch.column(i);
        arrays.push(convert(array, column, &mut bad)?);
    }
    let lane = to_arrow(schema);
    let converted = RecordBatch::try_new(lane, arrays)
        .map_err(|e| Error::fatal(format!("building a batch: {e}")))?;
    if bad.is_empty() {
        return out.send(&converted);
    }
    let mut keep = vec![true; converted.num_rows()];
    for (row, name, why) in &bad {
        if std::mem::take(&mut keep[*row]) {
            let reject = Reject::new(why.clone()).column(name.clone());
            out.reject(out.with_row(reject, &converted, *row))?;
        }
    }
    let kept = filter_record_batch(&converted, &BooleanArray::from(keep))
        .map_err(|e| Error::fatal(format!("building a batch: {e}")))?;
    if kept.num_rows() > 0 {
        out.send(&kept)?;
    }
    Ok(())
}

fn convert(
    array: &ArrayRef,
    column: &Column,
    bad: &mut Vec<(usize, String, String)>,
) -> Result<ArrayRef> {
    let name = &column.field.name;
    let wrong = || {
        Error::new(
            ErrorClass::Schema,
            format!(
                "column {name:?} of type {} arrived as {}; the table changed while reading",
                column.named,
                array.data_type()
            ),
        )
    };
    match &column.field.ty {
        T::Text | T::Json | T::NumericText => {
            let bytes = array.as_any().downcast_ref::<BinaryArray>().ok_or_else(wrong)?;
            let mut texts: Vec<Option<&str>> = Vec::with_capacity(bytes.len());
            for (row, value) in bytes.iter().enumerate() {
                match value {
                    None => texts.push(None),
                    Some(bytes) => match std::str::from_utf8(bytes) {
                        Ok(text)
                            if column.field.ty != T::Json || elver_sdk::rows::is_json(text) =>
                        {
                            texts.push(Some(text))
                        }
                        Ok(_) => {
                            bad.push((row, name.clone(), "not valid JSON".into()));
                            texts.push(Some(""));
                        }
                        Err(_) => {
                            bad.push((row, name.clone(), "not valid UTF-8 text".into()));
                            texts.push(Some(""));
                        }
                    },
                }
            }
            Ok(Arc::new(StringArray::from(texts)))
        }
        T::Timestamp { utc } => {
            let micros: Vec<Option<i64>> = match array.data_type() {
                DataType::Timestamp(TimeUnit::Microsecond, _) => array
                    .as_any()
                    .downcast_ref::<TimestampMicrosecondArray>()
                    .ok_or_else(wrong)?
                    .iter()
                    .collect(),
                DataType::Timestamp(TimeUnit::Nanosecond, _) => {
                    let nanos = array
                        .as_any()
                        .downcast_ref::<TimestampNanosecondArray>()
                        .ok_or_else(wrong)?;
                    nanos
                        .iter()
                        .enumerate()
                        .map(|(row, value)| match value {
                            Some(v) if v % 1000 != 0 => {
                                bad.push((
                                    row,
                                    name.clone(),
                                    "a timestamp finer than a microsecond".into(),
                                ));
                                Some(v / 1000)
                            }
                            other => other.map(|v| v / 1000),
                        })
                        .collect()
                }
                _ => return Err(wrong()),
            };
            let array = TimestampMicrosecondArray::from(micros);
            Ok(Arc::new(if *utc { array.with_timezone("UTC") } else { array }))
        }
        T::Time => {
            let micros: Vec<Option<i64>> = match array.data_type() {
                DataType::Time64(TimeUnit::Microsecond) => array
                    .as_any()
                    .downcast_ref::<Time64MicrosecondArray>()
                    .ok_or_else(wrong)?
                    .iter()
                    .collect(),
                DataType::Time64(TimeUnit::Nanosecond) => {
                    let nanos =
                        array.as_any().downcast_ref::<Time64NanosecondArray>().ok_or_else(wrong)?;
                    nanos
                        .iter()
                        .enumerate()
                        .map(|(row, value)| match value {
                            Some(v) if v % 1000 != 0 => {
                                bad.push((
                                    row,
                                    name.clone(),
                                    "a time finer than a microsecond".into(),
                                ));
                                Some(v / 1000)
                            }
                            other => other.map(|v| v / 1000),
                        })
                        .collect()
                }
                _ => return Err(wrong()),
            };
            Ok(Arc::new(Time64MicrosecondArray::from(micros)))
        }
        T::Decimal { precision, scale } => {
            let decimals = array.as_any().downcast_ref::<Decimal128Array>().ok_or_else(wrong)?;
            let rebuilt: Decimal128Array = decimals.iter().collect();
            let rebuilt =
                rebuilt.with_precision_and_scale(*precision, *scale).map_err(|_| wrong())?;
            Ok(Arc::new(rebuilt))
        }
        _ => Ok(array.clone()),
    }
}

/// The columns of an insert have names of our own, because ClickHouse gives a meaning to some, such
/// as those with a dot.
pub fn lane_column(index: usize) -> String {
    format!("_elver_{index}")
}

/// What `input()` or a staging table needs to know about the columns of [`insert_schema`].
pub fn lane_columns(schema: &Schema) -> String {
    let columns = schema.fields.iter().enumerate();
    let columns = columns.map(|(i, f)| format!("{} {}", lane_column(i), column_type(f)));
    columns.collect::<Vec<_>>().join(", ")
}

/// The batches of a lane without the names of Elver's own types, which ClickHouse does not know. It
/// knows that of UUIDs, and needs it.
pub fn insert_schema(schema: &Schema) -> SchemaRef {
    let lane = to_arrow(schema);
    let fields = lane.fields().iter().enumerate().map(|(i, f)| {
        let field = ArrowField::new(lane_column(i), f.data_type().clone(), f.is_nullable());
        match f.metadata().get("ARROW:extension:name").map(String::as_str) {
            Some("arrow.uuid") => field.with_metadata(f.metadata().clone()),
            _ => field,
        }
    });
    Arc::new(ArrowSchema::new(fields.collect::<Vec<_>>()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn types_map_both_ways() {
        let read = |named, comment| {
            let c = column("v", named, comment).unwrap();
            (c.field.ty, c.field.nullable)
        };
        assert_eq!(read("Nullable(LowCardinality(String))", ""), (T::Text, true));
        assert_eq!(read("LowCardinality(Nullable(String))", ""), (T::Text, true));
        assert_eq!(read("UInt64", ""), (T::Decimal { precision: 20, scale: 0 }, false));
        assert_eq!(read("Decimal(50, 10)", ""), (T::NumericText, false));
        assert_eq!(read("Decimal64(2)", ""), (T::Decimal { precision: 18, scale: 2 }, false));
        assert_eq!(read("DateTime64(6, 'Europe/London')", ""), (T::Timestamp { utc: true }, false));
        assert_eq!(read("DateTime64(9)", ""), (T::Timestamp { utc: false }, false));
        assert_eq!(read("Array(Tuple(a Int32))", ""), (T::Json, false));
        assert_eq!(read("String", "elver:binary"), (T::Binary, false));
        assert!(column("v", "AggregateFunction(sum, Int64)", "").is_err());
        let field = Field::new("v", T::Json, true);
        assert_eq!(definition(&field), "\"v\" Nullable(String) COMMENT 'elver:json'");
        let field = Field::new("at", T::Timestamp { utc: true }, false);
        assert_eq!(definition(&field), "\"at\" DateTime64(6, 'UTC')");
    }

    #[test]
    fn unknown_types_are_refused_with_a_way_out() {
        let e = column("v", "NestedTuple(a Int32)", "").err().unwrap();
        assert!(e.message.contains("cast it in a view"), "{e}");
        assert_eq!(e.class, ErrorClass::Schema);
        // Geo and JSON-ish types load as JSON; comments name Elver's own kinds.
        assert_eq!(column("v", "Polygon", "").unwrap().field.ty, T::Json);
        assert_eq!(column("v", "String", "elver:numeric").unwrap().field.ty, T::NumericText);
        assert_eq!(
            column("v", "Nullable(DateTime64(3, 'UTC'))", "").unwrap().field.ty,
            T::Timestamp { utc: true }
        );
        assert_eq!(column("v", "Time64(3)", "").unwrap().field.ty, T::Time);
    }

    #[test]
    fn expressions_cast_what_arrow_would_lose() {
        let expr = |named| column("v", named, "").unwrap().expr();
        assert_eq!(expr("Enum8('a' = 1)"), "CAST(\"v\" AS String) AS \"v\"");
        assert_eq!(expr("Nullable(UInt32)"), "CAST(\"v\" AS Nullable(Int64)) AS \"v\"");
        assert_eq!(expr("Map(String, Int32)"), "toJSONString(\"v\") AS \"v\"");
        assert_eq!(expr("Int64"), "\"v\" AS \"v\"");
    }
}
