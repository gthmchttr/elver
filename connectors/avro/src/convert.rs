//! Avro types as Elver columns, and values both ways. The schema in the file is exact, so
//! nothing is guessed: what a column holds is what the writer said it holds.

use crate::config::Nanoseconds;
use crate::ocf::bad;
use apache_avro::schema::{InnerDecimalSchema, RecordSchema};
use apache_avro::types::Value;
use apache_avro::Schema;
use elver_sdk::protocol::{ColumnType, Field};
use elver_sdk::{Error, ErrorClass, Result};
use std::collections::HashMap;

/// How deep a nested value may be before the row is refused. Recursive records are fine;
/// a value nested deeper than this is not a row anybody meant to load.
const MAX_DEPTH: usize = 512;

/// The named types of a schema, by full name, so references can be followed.
pub struct Named<'a> {
    all: HashMap<String, &'a Schema>,
}

impl<'a> Named<'a> {
    pub fn of(schema: &'a Schema) -> Self {
        let mut all = HashMap::new();
        collect(schema, None, &mut all);
        Self { all }
    }

    fn get(&self, name: &apache_avro::schema::Name, enclosing: Option<&str>) -> Option<&'a Schema> {
        self.all.get(&name.fullname(enclosing)).copied()
    }
}

fn namespace_of(fullname: &str) -> Option<&str> {
    fullname.rsplit_once('.').map(|(ns, _)| ns)
}

fn collect<'a>(schema: &'a Schema, enclosing: Option<&str>, all: &mut HashMap<String, &'a Schema>) {
    match schema {
        Schema::Record(record) => {
            let fullname = record.name.fullname(enclosing);
            let inside = namespace_of(&fullname).map(str::to_string);
            all.entry(fullname).or_insert(schema);
            for field in &record.fields {
                collect(&field.schema, inside.as_deref(), all);
            }
        }
        Schema::Enum(e) => {
            all.entry(e.name.fullname(enclosing)).or_insert(schema);
        }
        Schema::Fixed(f) => {
            all.entry(f.name.fullname(enclosing)).or_insert(schema);
        }
        Schema::Decimal(d) => {
            if let InnerDecimalSchema::Fixed(f) = &d.inner {
                all.entry(f.name.fullname(enclosing)).or_insert(schema);
            }
        }
        Schema::Array(items) => collect(&items.items, enclosing, all),
        Schema::Map(values) => collect(&values.types, enclosing, all),
        Schema::Union(union) => {
            for variant in union.variants() {
                collect(variant, enclosing, all);
            }
        }
        _ => {}
    }
}

/// A file's schema, parsed, and the columns it makes.
pub struct Columns {
    pub schema: Schema,
    pub fields: Vec<Field>,
    /// The namespace the fields are in, for following references.
    pub enclosing: Option<String>,
}

pub fn columns(schema_text: &str, nanoseconds: Nanoseconds) -> Result<Columns> {
    let schema = Schema::parse_str(schema_text)
        .map_err(|e| bad(format!("the schema in the header cannot be read: {e}")))?;
    let Schema::Record(record) = &schema else {
        return Err(Error::new(
            ErrorClass::Schema,
            "the top level of the schema is not a record, so the file has no columns",
        ));
    };
    let named = Named::of(&schema);
    let enclosing = namespace_of(&record.name.fullname(None)).map(str::to_string);
    let mut fields = vec![];
    for field in &record.fields {
        let name = field
            .custom_attributes
            .get("elver.name")
            .and_then(|v| match v {
                serde_json::Value::String(name) => Some(name.clone()),
                _ => None,
            })
            .unwrap_or_else(|| field.name.clone());
        if fields.iter().any(|f: &Field| f.name == name) {
            return Err(Error::new(
                ErrorClass::Schema,
                format!("the schema has two fields called {name:?}"),
            ));
        }
        let marker = field.custom_attributes.get("elver.type").and_then(|v| match v {
            serde_json::Value::String(kind) => Some(kind.as_str()),
            _ => None,
        });
        let (ty, nullable) =
            column_type(&field.schema, enclosing.as_deref(), &named, marker, nanoseconds, 0);
        fields.push(Field::new(name, ty, nullable));
    }
    Ok(Columns { schema, fields, enclosing })
}

/// The column one field makes, and whether it may be null.
fn column_type(
    schema: &Schema,
    enclosing: Option<&str>,
    named: &Named<'_>,
    marker: Option<&str>,
    nanoseconds: Nanoseconds,
    depth: usize,
) -> (ColumnType, bool) {
    use ColumnType::*;
    if depth > MAX_DEPTH {
        return (Json, true);
    }
    let again = |schema: &Schema, marker| {
        column_type(schema, enclosing, named, marker, nanoseconds, depth + 1)
    };
    match schema {
        Schema::Null => (Text, true),
        Schema::Boolean => (Bool, false),
        Schema::Int => match marker {
            Some("smallint") => (Int16, false),
            _ => (Int32, false),
        },
        Schema::Long => (Int64, false),
        Schema::Float => (Float32, false),
        Schema::Double => (Float64, false),
        Schema::Bytes | Schema::Fixed(_) => (Binary, false),
        Schema::String => match marker {
            Some("json") => (Json, false),
            Some("numeric") => (NumericText, false),
            _ => (Text, false),
        },
        Schema::Enum(_) => (Text, false),
        Schema::Uuid(_) => (Uuid, false),
        Schema::Date => (Date, false),
        Schema::TimeMillis | Schema::TimeMicros => (Time, false),
        Schema::TimestampMillis | Schema::TimestampMicros => (Timestamp { utc: true }, false),
        Schema::LocalTimestampMillis | Schema::LocalTimestampMicros => {
            (Timestamp { utc: false }, false)
        }
        Schema::TimestampNanos => match nanoseconds {
            Nanoseconds::Text => (Text, false),
            _ => (Timestamp { utc: true }, false),
        },
        Schema::LocalTimestampNanos => match nanoseconds {
            Nanoseconds::Text => (Text, false),
            _ => (Timestamp { utc: false }, false),
        },
        Schema::Decimal(d) => {
            let (precision, scale) = (d.precision.get(), d.scale);
            match (u8::try_from(precision), i8::try_from(scale)) {
                (Ok(p), Ok(s)) if precision <= 38 && scale <= precision => {
                    (Decimal { precision: p, scale: s }, false)
                }
                _ => (NumericText, false),
            }
        }
        Schema::BigDecimal => (NumericText, false),
        Schema::Duration(_) => (Text, false),
        Schema::Array(_) | Schema::Map(_) | Schema::Record(_) => (Json, false),
        Schema::Union(union) => {
            let variants = union.variants();
            let rest: Vec<&Schema> =
                variants.iter().filter(|v| !matches!(v, Schema::Null)).collect();
            let nullable = rest.len() != variants.len();
            match rest[..] {
                [] => (Text, true),
                [one] => {
                    let (ty, _) = again(one, marker);
                    (ty, nullable)
                }
                _ => (Json, nullable),
            }
        }
        Schema::Ref { name } => match named.get(name, enclosing) {
            Some(target) => again(target, marker),
            // The library refuses a schema whose references it cannot follow, so this is a
            // name it knows and we do not; JSON holds whatever it is.
            None => (Json, false),
        },
    }
}

/// The type both fit into, if there is one.
pub fn common(a: &ColumnType, b: &ColumnType) -> Option<ColumnType> {
    if a.holds(b) {
        Some(a.clone())
    } else if b.holds(a) {
        Some(b.clone())
    } else {
        None
    }
}

/// One value, ready to append to a column.
#[derive(Debug, PartialEq)]
pub enum Cell {
    Null,
    Bool(bool),
    Int32(i32),
    Int64(i64),
    Float32(f32),
    Float64(f64),
    /// Unscaled, at the column's scale.
    Decimal(i128),
    Text(String),
    Binary(Vec<u8>),
    Date(i32),
    /// Microseconds since midnight.
    Time(i64),
    /// Microseconds since the epoch.
    Timestamp(i64),
    Uuid([u8; 16]),
}

/// Why a value does not fit its column.
pub type Bad = &'static str;

const DAY_MICROS: i64 = 86_400_000_000;

/// One Avro value as a cell of `target`. `target` is the column's type, which may be wider
/// than this file's field where files have evolved.
pub fn cell(
    value: &Value,
    schema: &Schema,
    enclosing: Option<&str>,
    named: &Named<'_>,
    target: &ColumnType,
    nanoseconds: Nanoseconds,
) -> std::result::Result<Cell, Bad> {
    cell_at(value, schema, enclosing, named, target, nanoseconds, (0, true))
}

fn cell_at(
    value: &Value,
    schema: &Schema,
    enclosing: Option<&str>,
    named: &Named<'_>,
    target: &ColumnType,
    nanoseconds: Nanoseconds,
    // How deep, and whether the value is the field itself rather than one variant of a union
    // of several types: a string field that loads as JSON already holds JSON text, a string
    // variant does not.
    (depth, plain): (usize, bool),
) -> std::result::Result<Cell, Bad> {
    if depth > MAX_DEPTH {
        return Err("nested deeper than 512 levels");
    }
    if matches!(value, Value::Null) {
        return Ok(Cell::Null);
    }
    if let Value::Union(_, inner) = value {
        let inner_schema = match schema {
            Schema::Union(union) => {
                let index = match value {
                    Value::Union(index, _) => *index as usize,
                    _ => unreachable!(),
                };
                union.variants().get(index).unwrap_or(schema)
            }
            other => other,
        };
        let plain = plain
            && match schema {
                Schema::Union(union) => {
                    union.variants().iter().filter(|v| !matches!(v, Schema::Null)).count() <= 1
                }
                _ => true,
            };
        return cell_at(
            inner,
            inner_schema,
            enclosing,
            named,
            target,
            nanoseconds,
            (depth + 1, plain),
        );
    }
    if let Schema::Ref { name } = schema {
        if let Some(target_schema) = named.get(name, enclosing) {
            return cell_at(
                value,
                target_schema,
                enclosing,
                named,
                target,
                nanoseconds,
                (depth + 1, plain),
            );
        }
    }
    if *target == ColumnType::Json {
        // A string column this connector wrote as JSON already holds JSON text.
        if plain {
            if let (Value::String(text), Schema::String) = (value, schema) {
                serde_json::from_str::<serde_json::Value>(text)
                    .map_err(|_| "text that is not JSON, in a JSON column")?;
                return Ok(Cell::Text(text.clone()));
            }
        }
        return Ok(Cell::Text(json_text(value, schema, enclosing, named, 0)?));
    }
    let decimal = |bytes: &[u8], scale: usize| -> std::result::Result<Cell, Bad> {
        let Some(unscaled) = unscaled(bytes) else {
            // Wider than an i128: only numeric text can hold it, and it holds it exactly.
            return match target {
                ColumnType::NumericText => Ok(Cell::Text(big_decimal_text(bytes, scale))),
                _ => Err("a decimal too large for its column"),
            };
        };
        match target {
            ColumnType::Decimal { precision, scale: to } => {
                let digits = digits(unscaled);
                if digits > usize::from(*precision) {
                    return Err("a decimal with more digits than its column allows");
                }
                let shift = i32::from(*to) - scale as i32;
                let scaled = if shift >= 0 {
                    unscaled
                        .checked_mul(10i128.pow(shift as u32))
                        .ok_or("a decimal too large for its column")?
                } else {
                    return Err("a decimal with more decimal places than its column allows");
                };
                Ok(Cell::Decimal(scaled))
            }
            ColumnType::NumericText => Ok(Cell::Text(decimal_text(unscaled, scale))),
            _ => Err("a decimal where another type was expected"),
        }
    };
    Ok(match (value, target) {
        (Value::Boolean(v), ColumnType::Bool) => Cell::Bool(*v),
        (Value::Int(v), ColumnType::Int16) => {
            if i16::try_from(*v).is_err() {
                return Err("a whole number too large for its column");
            }
            Cell::Int32(*v)
        }
        (Value::Int(v), ColumnType::Int32) => Cell::Int32(*v),
        (Value::Int(v), ColumnType::Int64) => Cell::Int64(i64::from(*v)),
        (Value::Int(v), ColumnType::NumericText) => Cell::Text(v.to_string()),
        (Value::Long(v), ColumnType::Int64) => Cell::Int64(*v),
        (Value::Long(v), ColumnType::NumericText) => Cell::Text(v.to_string()),
        (Value::Float(v), ColumnType::Float32) => Cell::Float32(*v),
        (Value::Float(v), ColumnType::Float64) => Cell::Float64(f64::from(*v)),
        (Value::Double(v), ColumnType::Float64) => Cell::Float64(*v),
        (Value::Bytes(v), ColumnType::Binary) => Cell::Binary(v.clone()),
        (Value::Fixed(_, v), ColumnType::Binary) => Cell::Binary(v.clone()),
        (Value::String(v), ColumnType::Text) => Cell::Text(v.clone()),
        (Value::String(v), ColumnType::NumericText) => {
            if !numeric(v) {
                return Err("text that is not a number, in a numeric column");
            }
            Cell::Text(v.clone())
        }
        (Value::String(_), ColumnType::Json) => unreachable!("handled above"),
        (Value::Enum(_, symbol), ColumnType::Text) => Cell::Text(symbol.clone()),
        (Value::Uuid(v), ColumnType::Uuid) => Cell::Uuid(*v.as_bytes()),
        (Value::Date(v), ColumnType::Date) => Cell::Date(*v),
        (Value::TimeMillis(v), ColumnType::Time) => {
            let micros = i64::from(*v) * 1_000;
            if !(0..DAY_MICROS).contains(&micros) {
                return Err("a time of day outside the day");
            }
            Cell::Time(micros)
        }
        (Value::TimeMicros(v), ColumnType::Time) => {
            if !(0..DAY_MICROS).contains(v) {
                return Err("a time of day outside the day");
            }
            Cell::Time(*v)
        }
        (Value::TimestampMillis(v), ColumnType::Timestamp { .. }) => {
            Cell::Timestamp(v.checked_mul(1_000).ok_or("a timestamp too large for its column")?)
        }
        (Value::TimestampMicros(v), ColumnType::Timestamp { .. }) => Cell::Timestamp(*v),
        (Value::LocalTimestampMillis(v), ColumnType::Timestamp { .. }) => {
            Cell::Timestamp(v.checked_mul(1_000).ok_or("a timestamp too large for its column")?)
        }
        (Value::LocalTimestampMicros(v), ColumnType::Timestamp { .. }) => Cell::Timestamp(*v),
        (Value::TimestampNanos(v), ColumnType::Timestamp { .. })
        | (Value::LocalTimestampNanos(v), ColumnType::Timestamp { .. }) => {
            if v % 1_000 != 0 && nanoseconds == Nanoseconds::Error {
                return Err("a time finer than a microsecond; see the nanoseconds setting");
            }
            Cell::Timestamp(v.div_euclid(1_000))
        }
        (Value::TimestampNanos(v), ColumnType::Text) => Cell::Text(timestamp_text(*v, 9, true)),
        (Value::LocalTimestampNanos(v), ColumnType::Text) => {
            Cell::Text(timestamp_text(*v, 9, false))
        }
        (Value::Decimal(d), _) => {
            let Schema::Decimal(schema) = schema else {
                return Err("a decimal where another type was expected");
            };
            let bytes: Vec<u8> = Vec::try_from(d).map_err(|_| "a decimal that cannot be read")?;
            if let Some(unscaled) = unscaled(&bytes) {
                if digits(unscaled) > schema.precision.get() {
                    return Err("a decimal with more digits than its schema allows");
                }
            }
            return decimal(&bytes, schema.scale);
        }
        (Value::BigDecimal(v), ColumnType::NumericText) => Cell::Text(v.to_string()),
        (Value::Duration(d), ColumnType::Text) => Cell::Text(duration_text(d)),
        _ => return Err("a value of a different type than its column"),
    })
}

fn unscaled(bytes: &[u8]) -> Option<i128> {
    if bytes.is_empty() || bytes.len() > 16 {
        // Wider than an i128 can be, unless the extra bytes are only the sign.
        let (sign, rest) = bytes.split_first()?;
        let filler = if *sign & 0x80 == 0 { 0 } else { 0xff };
        if bytes.len() <= 16 || !bytes[..bytes.len() - 16].iter().all(|b| *b == filler) {
            return None;
        }
        let _ = rest;
        return unscaled(&bytes[bytes.len() - 16..]);
    }
    let mut value: i128 = if bytes[0] & 0x80 == 0 { 0 } else { -1 };
    for byte in bytes {
        value = (value << 8) | i128::from(*byte);
    }
    Some(value)
}

pub fn digits(value: i128) -> usize {
    let mut value = value.unsigned_abs();
    let mut digits = 1;
    while value >= 10 {
        value /= 10;
        digits += 1;
    }
    digits
}

pub fn decimal_text(unscaled: i128, scale: usize) -> String {
    let sign = if unscaled < 0 { "-" } else { "" };
    let digits = unscaled.unsigned_abs().to_string();
    if scale == 0 {
        return format!("{sign}{digits}");
    }
    let padded = format!("{:0>width$}", digits, width = scale + 1);
    let (whole, part) = padded.split_at(padded.len() - scale);
    format!("{sign}{whole}.{part}")
}

pub fn numeric(text: &str) -> bool {
    // What a numeric column holds: an optional sign, digits, an optional fraction and exponent.
    let text = text.strip_prefix(['-', '+']).unwrap_or(text);
    let (mantissa, exponent) = match text.split_once(['e', 'E']) {
        Some((m, e)) => (m, Some(e)),
        None => (text, None),
    };
    let digits = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
    let mantissa_ok = match mantissa.split_once('.') {
        Some((whole, part)) => {
            (whole.is_empty() || digits(whole)) && digits(part) || digits(whole) && part.is_empty()
        }
        None => digits(mantissa),
    };
    let exponent_ok = exponent.is_none_or(|e| digits(e.strip_prefix(['-', '+']).unwrap_or(e)));
    mantissa_ok && exponent_ok
}

fn duration_text(duration: &apache_avro::Duration) -> String {
    let (months, days, millis) =
        (u32::from(duration.months()), u32::from(duration.days()), u32::from(duration.millis()));
    let mut out = String::from("P");
    if months > 0 {
        out += &format!("{months}M");
    }
    if days > 0 {
        out += &format!("{days}D");
    }
    if millis > 0 || out == "P" {
        let (seconds, millis) = (millis / 1_000, millis % 1_000);
        out += "T";
        if millis == 0 {
            out += &format!("{seconds}S");
        } else {
            out += &format!("{seconds}.{millis:03}S");
        }
    }
    out
}

/// Days since the epoch as a calendar date.
pub fn date_text(days: i64) -> String {
    // Howard Hinnant's civil_from_days.
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = if month <= 2 { y + 1 } else { y };
    format!("{year:04}-{month:02}-{day:02}")
}

pub fn time_text(micros: i64) -> String {
    let (seconds, micros) = (micros.div_euclid(1_000_000), micros.rem_euclid(1_000_000));
    let (h, m, s) = (seconds / 3_600, seconds % 3_600 / 60, seconds % 60);
    if micros == 0 {
        format!("{h:02}:{m:02}:{s:02}")
    } else {
        format!("{h:02}:{m:02}:{s:02}.{micros:06}")
    }
}

/// A timestamp counted in units of 10^-`digits` seconds, as ISO text.
pub fn timestamp_text(value: i64, digits: u32, utc: bool) -> String {
    let per_day = 86_400i64 * 10i64.pow(digits);
    let (days, rest) = (value.div_euclid(per_day), value.rem_euclid(per_day));
    let per_second = 10i64.pow(digits);
    let (seconds, fraction) = (rest / per_second, rest % per_second);
    let (h, m, s) = (seconds / 3_600, seconds % 3_600 / 60, seconds % 60);
    let mut out = format!("{}T{h:02}:{m:02}:{s:02}", date_text(days));
    if fraction != 0 {
        out += &format!(".{fraction:0width$}", width = digits as usize);
        while out.ends_with('0') {
            out.pop();
        }
    }
    if utc {
        out.push('Z');
    }
    out
}

pub fn base64(bytes: &[u8]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::new();
    for chunk in bytes.chunks(3) {
        let n = chunk.iter().fold(0u32, |n, b| (n << 8) | u32::from(*b)) << (8 * (3 - chunk.len()));
        for i in 0..4 {
            if i <= chunk.len() {
                out.push(ALPHABET[(n >> (18 - 6 * i)) as usize & 63] as char);
            } else {
                out.push('=');
            }
        }
    }
    out
}

fn quoted(text: &str) -> String {
    serde_json::to_string(text).unwrap_or_else(|_| "\"\"".into())
}

/// A nested value as JSON text: records and maps as objects, arrays as lists, bytes and fixed
/// as base64 text, decimals as numbers, dates, times, timestamps, uuids, enums and durations
/// as text, unions as the value they hold.
pub fn json_text(
    value: &Value,
    schema: &Schema,
    enclosing: Option<&str>,
    named: &Named<'_>,
    depth: usize,
) -> std::result::Result<String, Bad> {
    if depth > MAX_DEPTH {
        return Err("nested deeper than 512 levels");
    }
    let again = |value: &Value, schema: &Schema, enclosing: Option<&str>| {
        json_text(value, schema, enclosing, named, depth + 1)
    };
    Ok(match value {
        Value::Null => "null".into(),
        Value::Boolean(v) => v.to_string(),
        Value::Int(v) => v.to_string(),
        Value::Long(v) => v.to_string(),
        Value::Float(v) if v.is_finite() => serde_json::to_string(v).unwrap_or_default(),
        Value::Double(v) if v.is_finite() => serde_json::to_string(v).unwrap_or_default(),
        Value::Float(_) | Value::Double(_) => {
            return Err("NaN or infinity inside a nested value, which JSON lacks")
        }
        Value::Bytes(v) => quoted(&base64(v)),
        Value::Fixed(_, v) => quoted(&base64(v)),
        Value::String(v) => quoted(v),
        Value::Enum(_, symbol) => quoted(symbol),
        Value::Uuid(v) => quoted(&v.to_string()),
        Value::Date(v) => quoted(&date_text(i64::from(*v))),
        Value::TimeMillis(v) => quoted(&time_text(i64::from(*v) * 1_000)),
        Value::TimeMicros(v) => quoted(&time_text(*v)),
        Value::TimestampMillis(v) => quoted(&timestamp_text(*v, 3, true)),
        Value::TimestampMicros(v) => quoted(&timestamp_text(*v, 6, true)),
        Value::TimestampNanos(v) => quoted(&timestamp_text(*v, 9, true)),
        Value::LocalTimestampMillis(v) => quoted(&timestamp_text(*v, 3, false)),
        Value::LocalTimestampMicros(v) => quoted(&timestamp_text(*v, 6, false)),
        Value::LocalTimestampNanos(v) => quoted(&timestamp_text(*v, 9, false)),
        Value::Decimal(d) => {
            let scale = match schema {
                Schema::Decimal(d) => d.scale,
                _ => 0,
            };
            let bytes: Vec<u8> = Vec::try_from(d).map_err(|_| "a decimal that cannot be read")?;
            match unscaled(&bytes) {
                Some(value) => decimal_text(value, scale),
                // More digits than an i128: the text is still exact, made from the bytes.
                None => big_decimal_text(&bytes, scale),
            }
        }
        Value::BigDecimal(v) => v.to_string(),
        Value::Duration(d) => quoted(&duration_text(d)),
        Value::Union(index, inner) => {
            let inner_schema = match schema {
                Schema::Union(union) => union.variants().get(*index as usize).unwrap_or(schema),
                other => other,
            };
            again(inner, inner_schema, enclosing)?
        }
        Value::Array(items) => {
            let item_schema = match schema {
                Schema::Array(items) => &*items.items,
                other => other,
            };
            let mut out = String::from("[");
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                out += &again(item, item_schema, enclosing)?;
            }
            out.push(']');
            out
        }
        Value::Map(entries) => {
            let value_schema = match schema {
                Schema::Map(values) => &*values.types,
                other => other,
            };
            let mut out = String::from("{");
            for (i, (key, entry)) in entries.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                out += &quoted(key);
                out.push(':');
                out += &again(entry, value_schema, enclosing)?;
            }
            out.push('}');
            out
        }
        Value::Record(fields) => {
            let (record, inside) = record_of(schema, enclosing, named);
            let mut out = String::from("{");
            for (i, (name, entry)) in fields.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                out += &quoted(name);
                out.push(':');
                let field_schema = record
                    .and_then(|r| r.fields.iter().find(|f| &f.name == name))
                    .map(|f| &f.schema)
                    .unwrap_or(schema);
                out += &again(entry, field_schema, inside.as_deref())?;
            }
            out.push('}');
            out
        }
    })
}

fn record_of<'a>(
    schema: &'a Schema,
    enclosing: Option<&str>,
    named: &Named<'a>,
) -> (Option<&'a RecordSchema>, Option<String>) {
    match schema {
        Schema::Record(record) => {
            let fullname = record.name.fullname(enclosing);
            (Some(record), namespace_of(&fullname).map(str::to_string))
        }
        Schema::Ref { name } => match named.get(name, enclosing) {
            Some(target) => record_of(target, enclosing, named),
            None => (None, enclosing.map(str::to_string)),
        },
        Schema::Union(union) => {
            let rest: Vec<&Schema> =
                union.variants().iter().filter(|v| !matches!(v, Schema::Null)).collect();
            match rest[..] {
                [one] => record_of(one, enclosing, named),
                _ => (None, enclosing.map(str::to_string)),
            }
        }
        _ => (None, enclosing.map(str::to_string)),
    }
}

/// A decimal wider than an i128, as exact text, by long division of the bytes.
fn big_decimal_text(bytes: &[u8], scale: usize) -> String {
    let negative = bytes.first().is_some_and(|b| b & 0x80 != 0);
    // The magnitude, big-endian.
    let mut magnitude: Vec<u8> = if negative {
        let mut out: Vec<u8> = bytes.iter().map(|b| !b).collect();
        for byte in out.iter_mut().rev() {
            *byte = byte.wrapping_add(1);
            if *byte != 0 {
                break;
            }
        }
        out
    } else {
        bytes.to_vec()
    };
    let mut digits = String::new();
    while magnitude.iter().any(|b| *b != 0) {
        let mut rest = 0u32;
        for byte in &mut magnitude {
            let now = (rest << 8) | u32::from(*byte);
            *byte = (now / 10) as u8;
            rest = now % 10;
        }
        digits.push(char::from_digit(rest, 10).unwrap_or('0'));
    }
    if digits.is_empty() {
        digits.push('0');
    }
    let digits: String = digits.chars().rev().collect();
    let sign = if negative && digits != "0" { "-" } else { "" };
    if scale == 0 {
        return format!("{sign}{digits}");
    }
    let padded = format!("{:0>width$}", digits, width = scale + 1);
    let (whole, part) = padded.split_at(padded.len() - scale);
    format!("{sign}{whole}.{part}")
}

/// Whether Avro allows this field name as it is.
fn plain_name(name: &str) -> bool {
    let mut chars = name.chars();
    chars.next().is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// The schema written into a new file for these columns, as JSON text and parsed.
pub fn schema_for(fields: &[Field]) -> Result<(String, Schema)> {
    let mut out = Vec::with_capacity(fields.len());
    for field in fields {
        let (name, original) = if plain_name(&field.name) {
            (field.name.clone(), None)
        } else {
            // Every character Avro forbids becomes _xHHHH_ of its code point; the original
            // travels beside it, and reading prefers the original.
            let mut escaped = String::new();
            for c in field.name.chars() {
                if c.is_ascii_alphanumeric() || c == '_' {
                    escaped.push(c);
                } else {
                    escaped += &format!("_x{:x}_", c as u32);
                }
            }
            if !escaped.chars().next().is_some_and(|c| c.is_ascii_alphabetic() || c == '_') {
                escaped.insert(0, '_');
            }
            (escaped, Some(field.name.clone()))
        };
        let mut one = serde_json::Map::new();
        one.insert("name".into(), name.into());
        one.insert("type".into(), type_for(&field.ty, field.nullable));
        if field.nullable {
            one.insert("default".into(), serde_json::Value::Null);
        }
        if let Some(original) = original {
            one.insert("elver.name".into(), original.into());
        }
        match field.ty {
            ColumnType::Json => {
                one.insert("elver.type".into(), "json".into());
            }
            ColumnType::NumericText => {
                one.insert("elver.type".into(), "numeric".into());
            }
            ColumnType::Int16 => {
                one.insert("elver.type".into(), "smallint".into());
            }
            _ => {}
        }
        out.push(serde_json::Value::Object(one));
    }
    let schema = serde_json::json!({
        "type": "record",
        "name": "row",
        "namespace": "elver",
        "fields": out,
    });
    let text = schema.to_string();
    let parsed = Schema::parse_str(&text).map_err(crate::failed)?;
    Ok((text, parsed))
}

fn type_for(ty: &ColumnType, nullable: bool) -> serde_json::Value {
    use ColumnType::*;
    let one = match ty {
        Bool => serde_json::json!("boolean"),
        Int16 | Int32 => serde_json::json!("int"),
        Int64 => serde_json::json!("long"),
        Float32 => serde_json::json!("float"),
        Float64 => serde_json::json!("double"),
        Decimal { precision, scale } => serde_json::json!({
            "type": "bytes",
            "logicalType": "decimal",
            "precision": precision,
            "scale": scale,
        }),
        NumericText | Text | Json => serde_json::json!("string"),
        Binary => serde_json::json!("bytes"),
        Date => serde_json::json!({"type": "int", "logicalType": "date"}),
        Time => serde_json::json!({"type": "long", "logicalType": "time-micros"}),
        Timestamp { utc: true } => {
            serde_json::json!({"type": "long", "logicalType": "timestamp-micros"})
        }
        Timestamp { utc: false } => {
            serde_json::json!({"type": "long", "logicalType": "local-timestamp-micros"})
        }
        Uuid => serde_json::json!({"type": "string", "logicalType": "uuid"}),
    };
    if nullable {
        serde_json::json!(["null", one])
    } else {
        one
    }
}

pub fn minimal_bytes(value: i128) -> Vec<u8> {
    let bytes = value.to_be_bytes();
    let mut start = 0;
    while start + 1 < bytes.len() {
        let (here, next) = (bytes[start], bytes[start + 1]);
        let sign = if value < 0 { 0xff } else { 0 };
        if here == sign && (next & 0x80 != 0) == (value < 0) {
            start += 1;
        } else {
            break;
        }
    }
    bytes[start..].to_vec()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Nanoseconds::Error as NoNanos;

    fn one(schema: &str) -> (ColumnType, bool) {
        let text =
            format!(r#"{{"type":"record","name":"r","fields":[{{"name":"f","type":{schema}}}]}}"#);
        let columns = super::columns(&text, NoNanos).unwrap();
        (columns.fields[0].ty.clone(), columns.fields[0].nullable)
    }

    #[test]
    fn every_type_maps() {
        use ColumnType::*;
        assert_eq!(one(r#""null""#), (Text, true));
        assert_eq!(one(r#""boolean""#), (Bool, false));
        assert_eq!(one(r#""int""#), (Int32, false));
        assert_eq!(one(r#""long""#), (Int64, false));
        assert_eq!(one(r#""float""#), (Float32, false));
        assert_eq!(one(r#""double""#), (Float64, false));
        assert_eq!(one(r#""bytes""#), (Binary, false));
        assert_eq!(one(r#""string""#), (Text, false));
        assert_eq!(one(r#"{"type":"enum","name":"e","symbols":["A"]}"#), (Text, false));
        assert_eq!(one(r#"{"type":"fixed","name":"x","size":4}"#), (Binary, false));
        assert_eq!(one(r#"{"type":"string","logicalType":"uuid"}"#), (Uuid, false));
        assert_eq!(one(r#"{"type":"bytes","logicalType":"uuid"}"#), (Uuid, false));
        assert_eq!(one(r#"{"type":"int","logicalType":"date"}"#), (Date, false));
        assert_eq!(one(r#"{"type":"int","logicalType":"time-millis"}"#), (Time, false));
        assert_eq!(one(r#"{"type":"long","logicalType":"time-micros"}"#), (Time, false));
        assert_eq!(
            one(r#"{"type":"long","logicalType":"timestamp-millis"}"#),
            (Timestamp { utc: true }, false)
        );
        assert_eq!(
            one(r#"{"type":"long","logicalType":"local-timestamp-micros"}"#),
            (Timestamp { utc: false }, false)
        );
        assert_eq!(
            one(r#"{"type":"long","logicalType":"timestamp-nanos"}"#),
            (Timestamp { utc: true }, false)
        );
        assert_eq!(
            one(r#"{"type":"long","logicalType":"local-timestamp-nanos"}"#),
            (Timestamp { utc: false }, false)
        );
        assert_eq!(
            one(r#"{"type":"bytes","logicalType":"decimal","precision":9,"scale":2}"#),
            (Decimal { precision: 9, scale: 2 }, false)
        );
        assert_eq!(
            one(r#"{"type":"bytes","logicalType":"decimal","precision":39,"scale":2}"#),
            (NumericText, false)
        );
        assert_eq!(one(r#"{"type":"bytes","logicalType":"big-decimal"}"#), (NumericText, false));
        assert_eq!(
            one(r#"{"type":"fixed","name":"d","size":12,"logicalType":"duration"}"#),
            (Text, false)
        );
        assert_eq!(one(r#"{"type":"array","items":"int"}"#), (Json, false));
        assert_eq!(one(r#"{"type":"map","values":"int"}"#), (Json, false));
        assert_eq!(one(r#"{"type":"record","name":"inner","fields":[]}"#), (Json, false));
        assert_eq!(one(r#"["null","int"]"#), (Int32, true));
        assert_eq!(one(r#"["int","null"]"#), (Int32, true));
        assert_eq!(one(r#"["int"]"#), (Int32, false));
        assert_eq!(one(r#"["null","int","string"]"#), (Json, true));
        assert_eq!(one(r#"["int","string"]"#), (Json, false));
    }

    #[test]
    fn references_and_bad_schemas() {
        // A named type used again, in another namespace.
        let text = r#"{"type":"record","name":"r","namespace":"a","fields":[
            {"name":"one","type":{"type":"enum","name":"e","namespace":"b","symbols":["A"]}},
            {"name":"two","type":"b.e"},
            {"name":"three","type":{"type":"record","name":"inner","fields":[
                {"name":"again","type":"b.e"}]}}]}"#;
        let columns = super::columns(text, NoNanos).unwrap();
        assert_eq!(columns.fields[1].ty, ColumnType::Text);
        assert!(super::columns(r#""long""#, NoNanos).is_err());
        assert!(super::columns("not json", NoNanos).is_err());
        let dup = r#"{"type":"record","name":"r","fields":[
            {"name":"a","type":"int"},{"name":"b","type":"int","elver.name":"a"}]}"#;
        assert!(super::columns(dup, NoNanos).is_err());
    }

    fn cell_of(value: Value, schema: &str, target: ColumnType) -> std::result::Result<Cell, Bad> {
        let schema = Schema::parse_str(schema).unwrap();
        let named = Named::of(&schema);
        cell(&value, &schema, None, &named, &target, NoNanos)
    }

    #[test]
    fn values_that_do_not_fit() {
        use ColumnType::*;
        assert!(cell_of(Value::Int(40_000), r#""int""#, Int16).is_err());
        assert_eq!(cell_of(Value::Int(7), r#""int""#, Int64).unwrap(), Cell::Int64(7));
        assert_eq!(
            cell_of(Value::Int(7), r#""int""#, NumericText).unwrap(),
            Cell::Text("7".into())
        );
        assert_eq!(
            cell_of(Value::Long(7), r#""long""#, NumericText).unwrap(),
            Cell::Text("7".into())
        );
        assert_eq!(cell_of(Value::Float(1.5), r#""float""#, Float64).unwrap(), Cell::Float64(1.5));
        assert!(cell_of(Value::String("x".into()), r#""string""#, NumericText).is_err());
        assert_eq!(
            cell_of(Value::String("1.5".into()), r#""string""#, NumericText).unwrap(),
            Cell::Text("1.5".into())
        );
        assert!(cell_of(
            Value::TimeMillis(-1),
            r#"{"type":"int","logicalType":"time-millis"}"#,
            Time
        )
        .is_err());
        assert!(cell_of(
            Value::TimeMicros(86_400_000_000),
            r#"{"type":"long","logicalType":"time-micros"}"#,
            Time
        )
        .is_err());
        assert!(cell_of(
            Value::TimestampMillis(i64::MAX),
            r#"{"type":"long","logicalType":"timestamp-millis"}"#,
            Timestamp { utc: true }
        )
        .is_err());
        assert!(cell_of(
            Value::LocalTimestampMillis(i64::MAX),
            r#"{"type":"long","logicalType":"local-timestamp-millis"}"#,
            Timestamp { utc: false }
        )
        .is_err());
        assert_eq!(
            cell_of(
                Value::LocalTimestampNanos(-1),
                r#"{"type":"long","logicalType":"local-timestamp-nanos"}"#,
                Text
            )
            .unwrap(),
            Cell::Text("1969-12-31T23:59:59.999999999".into())
        );
        assert!(cell_of(Value::Boolean(true), r#""boolean""#, Text).is_err());
        assert_eq!(cell_of(Value::Null, r#""null""#, Text).unwrap(), Cell::Null);
    }

    #[test]
    fn decimals() {
        let schema = r#"{"type":"bytes","logicalType":"decimal","precision":5,"scale":2}"#;
        let value = |unscaled: i128| {
            Value::Decimal(apache_avro::Decimal::new(minimal_bytes(unscaled)).unwrap())
        };
        assert_eq!(
            cell_of(value(12345), schema, ColumnType::Decimal { precision: 7, scale: 4 }).unwrap(),
            Cell::Decimal(1_234_500)
        );
        assert!(
            cell_of(value(123456), schema, ColumnType::Decimal { precision: 7, scale: 4 }).is_err()
        );
        assert!(
            cell_of(value(123), schema, ColumnType::Decimal { precision: 5, scale: 1 }).is_err()
        );
        assert_eq!(
            cell_of(value(-123), schema, ColumnType::NumericText).unwrap(),
            Cell::Text("-1.23".into())
        );
        assert!(cell_of(value(1), schema, ColumnType::Text).is_err());
        assert_eq!(decimal_text(0, 2), "0.00");
        assert_eq!(decimal_text(-5, 0), "-5");
        assert_eq!(big_decimal_text(&[0xff], 2), "-0.01");
        assert_eq!(big_decimal_text(&[0], 0), "0");
        assert_eq!(unscaled(&[0xff, 0xff, 0x80]), Some(-128));
        assert_eq!(unscaled(&[]), None);
        assert_eq!(digits(0), 1);
        assert_eq!(minimal_bytes(0), [0]);
        assert_eq!(minimal_bytes(-128), [0x80]);
        assert_eq!(minimal_bytes(128), [0, 0x80]);
    }

    #[test]
    fn json_of_everything() {
        let schema = Schema::parse_str(
            r#"{"type":"record","name":"r","fields":[
                {"name":"a","type":{"type":"array","items":"int"}}]}"#,
        )
        .unwrap();
        let named = Named::of(&schema);
        let json = |value: Value, schema: &str| {
            let schema = Schema::parse_str(schema).unwrap();
            json_text(&value, &schema, None, &named, 0)
        };
        assert_eq!(json(Value::Null, r#""null""#).unwrap(), "null");
        assert_eq!(json(Value::Boolean(true), r#""boolean""#).unwrap(), "true");
        assert_eq!(json(Value::Float(1.5), r#""float""#).unwrap(), "1.5");
        assert!(json(Value::Double(f64::INFINITY), r#""double""#).is_err());
        assert_eq!(
            json(Value::Fixed(2, vec![1, 2]), r#"{"type":"fixed","name":"f","size":2}"#).unwrap(),
            "\"AQI=\""
        );
        assert_eq!(
            json(Value::Enum(0, "A".into()), r#"{"type":"enum","name":"e","symbols":["A"]}"#)
                .unwrap(),
            "\"A\""
        );
        assert_eq!(
            json(
                Value::Uuid(apache_avro::Uuid::from_bytes([0; 16])),
                r#"{"type":"string","logicalType":"uuid"}"#
            )
            .unwrap(),
            "\"00000000-0000-0000-0000-000000000000\""
        );
        assert_eq!(
            json(Value::TimeMillis(1000), r#"{"type":"int","logicalType":"time-millis"}"#).unwrap(),
            "\"00:00:01\""
        );
        assert_eq!(
            json(Value::TimeMicros(1), r#"{"type":"long","logicalType":"time-micros"}"#).unwrap(),
            "\"00:00:00.000001\""
        );
        assert_eq!(
            json(Value::TimestampMillis(0), r#"{"type":"long","logicalType":"timestamp-millis"}"#)
                .unwrap(),
            "\"1970-01-01T00:00:00Z\""
        );
        assert_eq!(
            json(
                Value::LocalTimestampMicros(0),
                r#"{"type":"long","logicalType":"local-timestamp-micros"}"#
            )
            .unwrap(),
            "\"1970-01-01T00:00:00\""
        );
        assert_eq!(
            json(Value::TimestampNanos(1), r#"{"type":"long","logicalType":"timestamp-nanos"}"#)
                .unwrap(),
            "\"1970-01-01T00:00:00.000000001Z\""
        );
        assert_eq!(
            json(
                Value::LocalTimestampNanos(0),
                r#"{"type":"long","logicalType":"local-timestamp-nanos"}"#
            )
            .unwrap(),
            "\"1970-01-01T00:00:00\""
        );
        assert_eq!(base64(&[]), "");
        assert_eq!(base64(&[1]), "AQ==");
        assert_eq!(base64(&[1, 2]), "AQI=");
        assert_eq!(date_text(-1), "1969-12-31");
        assert_eq!(time_text(3_723_004_005), "01:02:03.004005");
    }

    #[test]
    fn numbers_as_text() {
        for good in ["0", "-1", "+1.5", ".5", "1.", "1e10", "1.5E-3"] {
            assert!(numeric(good), "{good}");
        }
        for bad in ["", "-", ".", "1e", "1.2.3", "a", "1a", "--1"] {
            assert!(!numeric(bad), "{bad}");
        }
    }

    #[test]
    fn schemas_for_every_column() {
        use ColumnType::*;
        let fields: Vec<Field> = [
            Bool,
            Int16,
            Int32,
            Int64,
            Float32,
            Float64,
            Decimal { precision: 9, scale: 2 },
            NumericText,
            Text,
            Json,
            Binary,
            Date,
            Time,
            Timestamp { utc: true },
            Timestamp { utc: false },
            Uuid,
        ]
        .into_iter()
        .enumerate()
        .map(|(i, ty)| Field::new(format!("c{i}"), ty, i % 2 == 0))
        .collect();
        let (text, schema) = schema_for(&fields).unwrap();
        let back = super::columns(&text, NoNanos).unwrap();
        assert_eq!(back.fields.len(), fields.len());
        for (a, b) in fields.iter().zip(&back.fields) {
            assert_eq!((&a.ty, a.nullable), (&b.ty, b.nullable));
        }
        assert!(matches!(schema, Schema::Record(_)));
        assert_eq!(common(&Int32, &Int64), Some(Int64));
        assert_eq!(common(&Int32, &Text), None);
    }
}
