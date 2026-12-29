//! Avro types as Elver columns, names and values as text, and the schema of new files. The
//! schema in a file is exact, so nothing is guessed: what a column holds is what the writer
//! said it holds.

use crate::decode::{Compile, Node, Types};
use crate::ocf::bad;
use apache_avro::Schema;
use elver_files::typed::Nanoseconds;
use elver_sdk::protocol::{ColumnType, Field};
use elver_sdk::{Error, ErrorClass, Result};
use std::borrow::Cow;
use std::collections::HashSet;

/// A file's schema and the columns it makes.
pub struct Columns {
    pub types: Types,
    pub fields: Vec<Field>,
    /// The place of the rows' record in `types`.
    root: usize,
}

impl Columns {
    /// The fields of the rows as the file writes them, one for each column.
    pub fn record(&self) -> &[(String, Node)] {
        &self.types.records[self.root].fields
    }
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
    let mut compile = Compile::default();
    let Node::Record(root) = compile.node(&schema, None) else {
        return Err(Error::fatal("a record did not compile to one"));
    };
    let types = compile.types;
    let mut fields: Vec<Field> = vec![];
    for (field, (_, node)) in record.fields.iter().zip(&types.records[root].fields) {
        let attribute = |key: &str| field.custom_attributes.get(key).and_then(|v| v.as_str());
        let name = attribute("elver.name").unwrap_or(&field.name);
        if fields.iter().any(|f| f.name == name) {
            return Err(Error::new(
                ErrorClass::Schema,
                format!("the schema has two fields called {name:?}"),
            ));
        }
        let (ty, nullable) = column_type(node, attribute("elver.type"), nanoseconds);
        fields.push(Field::new(name, ty, nullable));
    }
    Ok(Columns { types, fields, root })
}

/// The column one field makes, and whether it may be null.
fn column_type(node: &Node, marker: Option<&str>, nanoseconds: Nanoseconds) -> (ColumnType, bool) {
    use ColumnType::*;
    let ty = match node {
        Node::Null => return (Text, true),
        Node::Bool => Bool,
        Node::Int if marker == Some("smallint") => Int16,
        Node::Int => Int32,
        Node::Long => Int64,
        Node::Float => Float32,
        Node::Double => Float64,
        Node::Bytes | Node::Fixed(_) => Binary,
        Node::String => match marker {
            Some("json") => Json,
            Some("numeric") => NumericText,
            _ => Text,
        },
        Node::Enum(_) | Node::Duration => Text,
        Node::UuidText | Node::UuidBytes { .. } => Uuid,
        Node::Date => Date,
        Node::TimeMillis | Node::TimeMicros => Time,
        Node::Timestamp { digits: 9, .. } if nanoseconds == Nanoseconds::Text => Text,
        Node::Timestamp { utc, .. } => Timestamp { utc: *utc },
        Node::Decimal { precision, scale, .. } => {
            match (u8::try_from(*precision), i8::try_from(*scale)) {
                (Ok(p), Ok(s)) if *precision <= 38 && scale <= precision => {
                    Decimal { precision: p, scale: s }
                }
                _ => NumericText,
            }
        }
        Node::BigDecimal => NumericText,
        Node::Array(_) | Node::Map(_) | Node::Record(_) => Json,
        Node::Union(variants) => {
            let rest: Vec<&Node> = variants.iter().filter(|v| !matches!(v, Node::Null)).collect();
            let nullable = rest.len() != variants.len();
            return match rest[..] {
                [] => (Text, true),
                [one] => (column_type(one, marker, nanoseconds).0, nullable),
                _ => (Json, nullable),
            };
        }
    };
    (ty, false)
}

/// One value, ready to append to a column.
#[derive(Debug, Clone, PartialEq)]
pub enum Cell<'a> {
    Null,
    Bool(bool),
    Int32(i32),
    Int64(i64),
    Float32(f32),
    Float64(f64),
    /// Unscaled, at the column's scale.
    Decimal(i128),
    Text(Cow<'a, str>),
    Binary(Cow<'a, [u8]>),
    Date(i32),
    /// Microseconds since midnight.
    Time(i64),
    /// Microseconds since the epoch.
    Timestamp(i64),
    Uuid([u8; 16]),
}

/// The number in these bytes, big-endian two's complement, if 128 bits hold it.
pub fn unscaled(bytes: &[u8]) -> Option<i128> {
    let negative = *bytes.first()? >= 0x80;
    let (above, low) = bytes.split_at(bytes.len().saturating_sub(16));
    // Bytes above the last 16 may only repeat the sign, which those must then agree on.
    let filler = if negative { 0xff } else { 0 };
    if !above.is_empty() && (above.iter().any(|b| *b != filler) || (low[0] >= 0x80) != negative) {
        return None;
    }
    let start = if negative { -1 } else { 0 };
    Some(low.iter().fold(start, |value: i128, b| (value << 8) | i128::from(*b)))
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

/// A decimal of any width as exact text, by long division of the bytes.
pub fn big_decimal_text(bytes: &[u8], scale: usize) -> String {
    let negative = bytes.first().is_some_and(|b| *b >= 0x80);
    let mut magnitude = bytes.to_vec();
    if negative {
        magnitude.iter_mut().for_each(|b| *b = !*b);
        for byte in magnitude.iter_mut().rev() {
            *byte = byte.wrapping_add(1);
            if *byte != 0 {
                break;
            }
        }
    }
    // Nine digits at a time, the last ones first.
    const BILLION: u64 = 1_000_000_000;
    let mut groups = vec![];
    let mut start = 0;
    loop {
        while magnitude.get(start) == Some(&0) {
            start += 1;
        }
        if start == magnitude.len() {
            break;
        }
        let mut rest = 0u64;
        for byte in &mut magnitude[start..] {
            let now = (rest << 8) | u64::from(*byte);
            *byte = (now / BILLION) as u8;
            rest = now % BILLION;
        }
        groups.push(rest);
    }
    let mut digits = groups.pop().unwrap_or(0).to_string();
    for group in groups.iter().rev() {
        digits += &format!("{group:09}");
    }
    let sign = if negative && digits != "0" { "-" } else { "" };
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

/// Whether text is JSON. Its values are not made, so they have no limits of depth or size.
pub fn json(text: &str) -> bool {
    serde_json::from_str::<serde::de::IgnoredAny>(text).is_ok()
}

/// Months, days and milliseconds, as ISO 8601 writes a duration.
pub fn duration_text(duration: [u8; 12]) -> String {
    let [months, days, millis] =
        [0, 4, 8].map(|at| u32::from_le_bytes(std::array::from_fn(|i| duration[at + i])));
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

/// Whether Avro allows this field name as it is.
fn plain_name(name: &str) -> bool {
    let mut chars = name.chars();
    chars.next().is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// The schema written into a new file for these columns, as JSON text and parsed.
pub fn schema_for(fields: &[Field]) -> Result<(String, Schema)> {
    let mut out = Vec::with_capacity(fields.len());
    // Names that are fine as they are keep them; an escaped one must not take one of those.
    let mut taken: HashSet<String> =
        fields.iter().filter(|f| plain_name(&f.name)).map(|f| f.name.clone()).collect();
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
            let mut free = escaped.clone();
            for i in 2.. {
                if taken.insert(free.clone()) {
                    break;
                }
                free = format!("{escaped}_{i}");
            }
            (free, Some(field.name.clone()))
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

/// The shortest two's complement of a number: the bytes of it from this place on.
pub fn minimal_bytes(value: i128) -> ([u8; 16], usize) {
    let bytes = value.to_be_bytes();
    let sign = if value < 0 { 0xff } else { 0 };
    let mut start = 0;
    while start < 15 && bytes[start] == sign && (bytes[start + 1] >= 0x80) == (value < 0) {
        start += 1;
    }
    (bytes, start)
}

#[cfg(test)]
mod tests {
    use super::*;
    use apache_avro::types::Value;
    use apache_avro::writer::datum::GenericDatumWriter;
    const NO_NANOS: Nanoseconds = Nanoseconds::Error;

    fn one(schema: &str) -> (ColumnType, bool) {
        let text =
            format!(r#"{{"type":"record","name":"r","fields":[{{"name":"f","type":{schema}}}]}}"#);
        let columns = super::columns(&text, NO_NANOS).unwrap();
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
        let columns = super::columns(text, NO_NANOS).unwrap();
        assert_eq!(columns.fields[1].ty, ColumnType::Text);
        assert!(super::columns(r#""long""#, NO_NANOS).is_err());
        assert!(super::columns("not json", NO_NANOS).is_err());
        let dup = r#"{"type":"record","name":"r","fields":[
            {"name":"a","type":"int"},{"name":"b","type":"int","elver.name":"a"}]}"#;
        assert!(super::columns(dup, NO_NANOS).is_err());
    }

    /// The bytes of a value, as the library writes it.
    fn written(value: Value, schema: &str) -> Vec<u8> {
        let schema = Schema::parse_str(schema).unwrap();
        let writer = GenericDatumWriter::builder(&schema).build().unwrap();
        writer.write_value_to_vec(value).unwrap()
    }

    fn compiled(schema: &str) -> (Node, Types) {
        let mut compile = Compile::default();
        let node = compile.node(&Schema::parse_str(schema).unwrap(), None);
        (node, compile.types)
    }

    fn cell_of(
        value: Value,
        schema: &str,
        target: ColumnType,
    ) -> std::result::Result<Cell<'static>, &'static str> {
        let (node, types) = compiled(schema);
        let bytes = written(value, schema);
        let mut input = &bytes[..];
        let got = types.cell(&node, &mut input, &target, NO_NANOS).unwrap();
        // All of a value is read, also of one that does not fit.
        assert!(input.is_empty());
        got.map(|cell| match cell {
            Cell::Text(text) => Cell::Text(text.into_owned().into()),
            Cell::Binary(bytes) => Cell::Binary(bytes.into_owned().into()),
            Cell::Null => Cell::Null,
            Cell::Bool(v) => Cell::Bool(v),
            Cell::Int32(v) => Cell::Int32(v),
            Cell::Int64(v) => Cell::Int64(v),
            Cell::Float32(v) => Cell::Float32(v),
            Cell::Float64(v) => Cell::Float64(v),
            Cell::Decimal(v) => Cell::Decimal(v),
            Cell::Date(v) => Cell::Date(v),
            Cell::Time(v) => Cell::Time(v),
            Cell::Timestamp(v) => Cell::Timestamp(v),
            Cell::Uuid(v) => Cell::Uuid(v),
        })
    }

    fn text(value: &'static str) -> Cell<'static> {
        Cell::Text(value.into())
    }

    #[test]
    fn values_that_do_not_fit() {
        use ColumnType::*;
        assert!(cell_of(Value::Int(40_000), r#""int""#, Int16).is_err());
        assert_eq!(cell_of(Value::Int(7), r#""int""#, Int16), Ok(Cell::Int32(7)));
        assert_eq!(cell_of(Value::Int(7), r#""int""#, Int64), Ok(Cell::Int64(7)));
        assert_eq!(cell_of(Value::Int(7), r#""int""#, NumericText), Ok(text("7")));
        assert_eq!(cell_of(Value::Long(7), r#""long""#, NumericText), Ok(text("7")));
        assert_eq!(cell_of(Value::Float(1.5), r#""float""#, Float64), Ok(Cell::Float64(1.5)));
        assert!(cell_of(Value::String("x".into()), r#""string""#, NumericText).is_err());
        assert_eq!(
            cell_of(Value::String("1.5".into()), r#""string""#, NumericText),
            Ok(text("1.5"))
        );
        assert!(cell_of(Value::String("x".into()), r#""string""#, Json).is_err());
        let millis = r#"{"type":"int","logicalType":"time-millis"}"#;
        assert!(cell_of(Value::TimeMillis(-1), millis, Time).is_err());
        assert_eq!(cell_of(Value::TimeMillis(1000), millis, Text), Ok(text("00:00:01")));
        let micros = r#"{"type":"long","logicalType":"time-micros"}"#;
        assert!(cell_of(Value::TimeMicros(86_400_000_000), micros, Time).is_err());
        let at = r#"{"type":"long","logicalType":"timestamp-millis"}"#;
        assert!(cell_of(Value::TimestampMillis(i64::MAX), at, Timestamp { utc: true }).is_err());
        let at = r#"{"type":"long","logicalType":"local-timestamp-nanos"}"#;
        assert_eq!(
            cell_of(Value::LocalTimestampNanos(-1), at, Text),
            Ok(text("1969-12-31T23:59:59.999999999"))
        );
        assert!(cell_of(Value::Boolean(true), r#""boolean""#, Text).is_err());
        assert_eq!(cell_of(Value::Null, r#""null""#, Text), Ok(Cell::Null));
    }

    #[test]
    fn decimals() {
        let schema = r#"{"type":"bytes","logicalType":"decimal","precision":5,"scale":2}"#;
        let value = |unscaled: i128| {
            let (bytes, start) = minimal_bytes(unscaled);
            Value::Decimal(apache_avro::Decimal::new(&bytes[start..]).unwrap())
        };
        let to = |precision, scale| ColumnType::Decimal { precision, scale };
        assert_eq!(cell_of(value(12345), schema, to(7, 4)), Ok(Cell::Decimal(1_234_500)));
        assert!(cell_of(value(123456), schema, to(7, 4)).is_err());
        assert!(cell_of(value(123), schema, to(5, 1)).is_err());
        assert_eq!(cell_of(value(-123), schema, ColumnType::NumericText), Ok(text("-1.23")));
        assert!(cell_of(value(1), schema, ColumnType::Text).is_err());
        assert_eq!(decimal_text(0, 2), "0.00");
        assert_eq!(decimal_text(-5, 0), "-5");
        assert_eq!(big_decimal_text(&[0xff], 2), "-0.01");
        assert_eq!(big_decimal_text(&[0], 0), "0");
        assert_eq!(big_decimal_text(&i128::MIN.to_be_bytes(), 0), i128::MIN.to_string());
        assert_eq!(big_decimal_text(&1_000_000_000i64.to_be_bytes(), 0), "1000000000");
        assert_eq!(unscaled(&[0xff, 0xff, 0x80]), Some(-128));
        assert_eq!(unscaled(&[]), None);
        for value in [0, -1, 127, 128, -128, -129, i128::MAX, i128::MIN] {
            let mut long = vec![if value < 0 { 0xff } else { 0 }; 3];
            long.extend(value.to_be_bytes());
            assert_eq!(unscaled(&long), Some(value));
            let (bytes, start) = minimal_bytes(value);
            assert_eq!(unscaled(&bytes[start..]), Some(value));
        }
        assert_eq!(digits(0), 1);
        let short = |v: i128| {
            let (bytes, start) = minimal_bytes(v);
            bytes[start..].to_vec()
        };
        assert_eq!(short(0), [0]);
        assert_eq!(short(-128), [0x80]);
        assert_eq!(short(128), [0, 0x80]);
    }

    #[test]
    fn json_of_everything() {
        let json = |value: Value, schema: &str| {
            let (node, types) = compiled(schema);
            let bytes = written(value, schema);
            let mut out = vec![];
            types
                .json(&node, &mut &bytes[..], &mut out, 0)
                .map(|()| String::from_utf8(out).unwrap())
        };
        let gives = |value: Value, schema: &str, expected: &str| {
            assert_eq!(json(value, schema).unwrap(), expected);
        };
        let logical = |ty: &str, name: &str| format!(r#"{{"type":"{ty}","logicalType":"{name}"}}"#);
        gives(Value::Null, r#""null""#, "null");
        gives(Value::Boolean(true), r#""boolean""#, "true");
        gives(Value::Float(1.5), r#""float""#, "1.5");
        assert!(json(Value::Double(f64::INFINITY), r#""double""#).is_err());
        gives(Value::Fixed(2, vec![1, 2]), r#"{"type":"fixed","name":"f","size":2}"#, "\"AQI=\"");
        gives(Value::Enum(0, "A".into()), r#"{"type":"enum","name":"e","symbols":["A"]}"#, "\"A\"");
        gives(
            Value::Uuid(apache_avro::Uuid::from_bytes([0; 16])),
            &logical("string", "uuid"),
            "\"00000000-0000-0000-0000-000000000000\"",
        );
        gives(Value::TimeMillis(1000), &logical("int", "time-millis"), "\"00:00:01\"");
        gives(Value::TimeMicros(1), &logical("long", "time-micros"), "\"00:00:00.000001\"");
        gives(
            Value::TimestampMillis(0),
            &logical("long", "timestamp-millis"),
            "\"1970-01-01T00:00:00Z\"",
        );
        gives(
            Value::LocalTimestampMicros(0),
            &logical("long", "local-timestamp-micros"),
            "\"1970-01-01T00:00:00\"",
        );
        gives(
            Value::TimestampNanos(1),
            &logical("long", "timestamp-nanos"),
            "\"1970-01-01T00:00:00.000000001Z\"",
        );
        gives(
            Value::Map([("k".to_string(), Value::Long(-3))].into()),
            r#"{"type":"map","values":"long"}"#,
            "{\"k\":-3}",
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
        let back = super::columns(&text, NO_NANOS).unwrap();
        assert_eq!(back.fields.len(), fields.len());
        for (a, b) in fields.iter().zip(&back.fields) {
            assert_eq!((&a.ty, a.nullable), (&b.ty, b.nullable));
        }
        assert!(matches!(schema, Schema::Record(_)));
    }
}
