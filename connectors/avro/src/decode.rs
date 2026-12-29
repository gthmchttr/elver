//! Rows as Avro writes them, read straight into values, one field after the other. Text and bytes
//! are borrowed from the block, and fields that are not asked for are only stepped over.

use crate::convert::{self, Cell};
use apache_avro::schema::{InnerDecimalSchema, Name, UuidSchema};
use apache_avro::Schema;
use elver_files::typed::Nanoseconds;
use elver_sdk::protocol::ColumnType;
use std::borrow::Cow;
use std::collections::HashMap;

/// How deep a nested value may be before the row is refused. Recursive records are fine;
/// a value nested deeper than this is not a row anybody meant to load.
const MAX_DEPTH: usize = 512;
/// Deeper than this, the value is not even stepped over.
const MAX_SKIPPED: usize = 4096;
/// Values such as nulls take no bytes, so a few bytes could claim any number of them.
const MAX_EMPTY: usize = 16 << 20;
/// More bytes of a decimal than this would take forever to write out as digits.
const MAX_DECIMAL: usize = 64 << 10;
const DAY_MICROS: i64 = 86_400_000_000;

/// One type of a schema, with references followed.
#[derive(Debug, Clone)]
pub enum Node {
    Null,
    Bool,
    Int,
    Long,
    Float,
    Double,
    Bytes,
    String,
    Fixed(usize),
    Enum(std::sync::Arc<[String]>),
    /// Written as text.
    UuidText,
    /// Written as 16 bytes: after their length, or alone.
    UuidBytes {
        fixed: bool,
    },
    Date,
    TimeMillis,
    TimeMicros,
    /// Counted in units of 10^-digits seconds.
    Timestamp {
        digits: u32,
        utc: bool,
    },
    Decimal {
        precision: usize,
        scale: usize,
        fixed: Option<usize>,
    },
    BigDecimal,
    Duration,
    Array(Box<Node>),
    Map(Box<Node>),
    /// By its place in [`Types::records`].
    Record(usize),
    Union(Vec<Node>),
}

#[derive(Debug, Default)]
pub struct Record {
    pub fields: Vec<(String, Node)>,
}

/// The records of a schema. Nodes point into them, so that a record can hold itself.
#[derive(Debug, Default)]
pub struct Types {
    pub records: Vec<Record>,
}

#[derive(Default)]
pub struct Compile {
    pub types: Types,
    named: HashMap<String, Node>,
}

fn namespace_of(fullname: &str) -> Option<&str> {
    fullname.rsplit_once('.').map(|(namespace, _)| namespace)
}

impl Compile {
    fn name(&mut self, name: &Name, enclosing: Option<&str>, node: Node) -> Node {
        self.named.insert(name.fullname(enclosing), node.clone());
        node
    }

    pub fn node(&mut self, schema: &Schema, enclosing: Option<&str>) -> Node {
        match schema {
            Schema::Null => Node::Null,
            Schema::Boolean => Node::Bool,
            Schema::Int => Node::Int,
            Schema::Long => Node::Long,
            Schema::Float => Node::Float,
            Schema::Double => Node::Double,
            Schema::Bytes => Node::Bytes,
            Schema::String => Node::String,
            Schema::Fixed(f) => self.name(&f.name, enclosing, Node::Fixed(f.size)),
            Schema::Enum(e) => {
                let symbols = e.symbols.clone().into();
                self.name(&e.name, enclosing, Node::Enum(symbols))
            }
            Schema::Uuid(UuidSchema::String) => Node::UuidText,
            Schema::Uuid(UuidSchema::Bytes) => Node::UuidBytes { fixed: false },
            Schema::Uuid(UuidSchema::Fixed(f)) => {
                self.name(&f.name, enclosing, Node::UuidBytes { fixed: true })
            }
            Schema::Date => Node::Date,
            Schema::TimeMillis => Node::TimeMillis,
            Schema::TimeMicros => Node::TimeMicros,
            Schema::TimestampMillis => Node::Timestamp { digits: 3, utc: true },
            Schema::TimestampMicros => Node::Timestamp { digits: 6, utc: true },
            Schema::TimestampNanos => Node::Timestamp { digits: 9, utc: true },
            Schema::LocalTimestampMillis => Node::Timestamp { digits: 3, utc: false },
            Schema::LocalTimestampMicros => Node::Timestamp { digits: 6, utc: false },
            Schema::LocalTimestampNanos => Node::Timestamp { digits: 9, utc: false },
            Schema::Decimal(d) => {
                let (precision, scale) = (d.precision.get(), d.scale);
                match &d.inner {
                    InnerDecimalSchema::Fixed(f) => {
                        let node = Node::Decimal { precision, scale, fixed: Some(f.size) };
                        self.name(&f.name, enclosing, node)
                    }
                    InnerDecimalSchema::Bytes => Node::Decimal { precision, scale, fixed: None },
                }
            }
            Schema::BigDecimal => Node::BigDecimal,
            Schema::Duration(f) => self.name(&f.name, enclosing, Node::Duration),
            Schema::Array(a) => Node::Array(Box::new(self.node(&a.items, enclosing))),
            Schema::Map(m) => Node::Map(Box::new(self.node(&m.types, enclosing))),
            Schema::Union(u) => {
                Node::Union(u.variants().iter().map(|v| self.node(v, enclosing)).collect())
            }
            Schema::Record(record) => {
                let fullname = record.name.fullname(enclosing);
                let at = self.types.records.len();
                self.types.records.push(Record::default());
                self.named.insert(fullname.clone(), Node::Record(at));
                let inside = namespace_of(&fullname);
                let fields = record
                    .fields
                    .iter()
                    .map(|f| (f.name.clone(), self.node(&f.schema, inside)))
                    .collect();
                self.types.records[at].fields = fields;
                Node::Record(at)
            }
            // The library refuses a schema whose references it cannot follow.
            Schema::Ref { name } => {
                self.named.get(&name.fullname(enclosing)).cloned().unwrap_or(Node::Null)
            }
        }
    }
}

/// Why a value was not read.
#[derive(Debug)]
pub enum Stop {
    /// The value does not fit its column: the row is refused.
    Bad(&'static str),
    /// The data is not what the schema says: the file is not loaded.
    Corrupt(&'static str),
}

pub type Read<T> = std::result::Result<T, Stop>;

const SHORT: Stop = Stop::Corrupt("a row ends before all its values");
const DIFFERENT: Stop = Stop::Bad("a value of a different type than its column");

fn take<'a>(input: &mut &'a [u8], n: usize) -> Read<&'a [u8]> {
    let (taken, rest) = input.split_at_checked(n).ok_or(SHORT)?;
    *input = rest;
    Ok(taken)
}

fn array<const N: usize>(input: &mut &[u8]) -> Read<[u8; N]> {
    let (taken, rest) = input.split_first_chunk::<N>().ok_or(SHORT)?;
    *input = rest;
    Ok(*taken)
}

/// A zigzag varint.
#[inline]
pub fn long(input: &mut &[u8]) -> Read<i64> {
    let mut value = 0u64;
    for (i, byte) in input.iter().enumerate().take(10) {
        value |= u64::from(byte & 0x7f) << (7 * i);
        if byte & 0x80 == 0 {
            if i == 9 && *byte > 1 {
                break;
            }
            *input = &input[i + 1..];
            return Ok(((value >> 1) as i64) ^ -((value & 1) as i64));
        }
    }
    Err(Stop::Corrupt("a number is cut off or too long"))
}

fn int(input: &mut &[u8]) -> Read<i32> {
    i32::try_from(long(input)?).map_err(|_| Stop::Corrupt("a whole number is too large"))
}

fn bytes<'a>(input: &mut &'a [u8]) -> Read<&'a [u8]> {
    let size = long(input)?;
    take(input, usize::try_from(size).map_err(|_| Stop::Corrupt("a negative length"))?)
}

fn text<'a>(input: &mut &'a [u8]) -> Read<&'a str> {
    std::str::from_utf8(bytes(input)?).map_err(|_| Stop::Corrupt("text is not valid UTF-8"))
}

fn boolean(input: &mut &[u8]) -> Read<bool> {
    match array::<1>(input)?[0] {
        0 => Ok(false),
        1 => Ok(true),
        _ => Err(Stop::Corrupt("a boolean is neither true nor false")),
    }
}

fn chosen<'a, T>(input: &mut &[u8], from: &'a [T]) -> Read<&'a T> {
    let index = long(input)?;
    usize::try_from(index)
        .ok()
        .and_then(|i| from.get(i))
        .ok_or(Stop::Corrupt("a union or enum has a choice its schema lacks"))
}

fn uuid(input: &mut &[u8], node: &Node) -> Read<[u8; 16]> {
    let wrong = Stop::Corrupt("a uuid is not one");
    match node {
        Node::UuidText => {
            apache_avro::Uuid::parse_str(text(input)?).map(|u| u.into_bytes()).map_err(|_| wrong)
        }
        Node::UuidBytes { fixed: true } => array(input),
        _ => bytes(input)?.try_into().map_err(|_| wrong),
    }
}

fn big_decimal(input: &mut &[u8]) -> Read<String> {
    let mut inner = bytes(input)?;
    let unscaled = bytes(&mut inner)?;
    let scale = long(&mut inner)?;
    if unscaled.len() > MAX_DECIMAL {
        return Err(Stop::Bad("a decimal with too many digits"));
    }
    // A very large or small one is written with an exponent.
    Ok(match usize::try_from(scale) {
        Ok(scale) if scale <= MAX_DECIMAL => convert::big_decimal_text(unscaled, scale),
        _ => format!(
            "{}e{}",
            convert::big_decimal_text(unscaled, 0),
            scale.checked_neg().ok_or(Stop::Bad("a decimal with too many digits"))?
        ),
    })
}

/// The number of items of the next block of an array or a map, 0 after the last one. `seen`
/// counts them all.
fn block(input: &mut &[u8], seen: &mut usize) -> Read<usize> {
    let mut count = long(input)?;
    if count < 0 {
        // The size in bytes follows.
        long(input)?;
        count = count.checked_neg().ok_or(SHORT)?;
    }
    let count = usize::try_from(count).map_err(|_| SHORT)?;
    *seen = seen.saturating_add(count);
    if *seen > input.len().saturating_add(MAX_EMPTY) {
        return Err(Stop::Corrupt("an array or map claims more items than it holds"));
    }
    Ok(count)
}

fn json_string(out: &mut Vec<u8>, text: &str) {
    // Writing into memory does not fail.
    let _ = serde_json::to_writer(out, text);
}

impl Types {
    pub fn skip(&self, node: &Node, input: &mut &[u8], depth: usize) -> Read<()> {
        if depth > MAX_SKIPPED {
            return Err(Stop::Corrupt("a value is nested too deeply"));
        }
        match node {
            Node::Null => {}
            Node::Bool => {
                boolean(input)?;
            }
            Node::Int
            | Node::Long
            | Node::Date
            | Node::TimeMillis
            | Node::TimeMicros
            | Node::Timestamp { .. }
            | Node::Enum(_) => {
                long(input)?;
            }
            Node::Float => {
                array::<4>(input)?;
            }
            Node::Double => {
                array::<8>(input)?;
            }
            Node::Bytes | Node::String | Node::UuidText | Node::BigDecimal => {
                bytes(input)?;
            }
            Node::Fixed(size) | Node::Decimal { fixed: Some(size), .. } => {
                take(input, *size)?;
            }
            Node::Decimal { fixed: None, .. } | Node::UuidBytes { fixed: false } => {
                bytes(input)?;
            }
            Node::UuidBytes { fixed: true } => {
                take(input, 16)?;
            }
            Node::Duration => {
                take(input, 12)?;
            }
            Node::Array(items) => {
                let mut seen = 0;
                loop {
                    let count = block(input, &mut seen)?;
                    if count == 0 {
                        break;
                    }
                    for _ in 0..count {
                        self.skip(items, input, depth + 1)?;
                    }
                }
            }
            Node::Map(values) => {
                let mut seen = 0;
                loop {
                    let count = block(input, &mut seen)?;
                    if count == 0 {
                        break;
                    }
                    for _ in 0..count {
                        bytes(input)?;
                        self.skip(values, input, depth + 1)?;
                    }
                }
            }
            Node::Record(at) => {
                for (_, field) in &self.records[*at].fields {
                    self.skip(field, input, depth + 1)?;
                }
            }
            Node::Union(variants) => {
                let variant = chosen(input, variants)?;
                self.skip(variant, input, depth + 1)?;
            }
        }
        Ok(())
    }

    /// The next value as JSON text: records and maps as objects, arrays as lists, bytes and
    /// fixed as base64 text, decimals as numbers, dates, times, timestamps, uuids, enums and
    /// durations as text, unions as the value they hold.
    pub fn json(
        &self,
        node: &Node,
        input: &mut &[u8],
        out: &mut Vec<u8>,
        depth: usize,
    ) -> Read<()> {
        if depth > MAX_DEPTH {
            return Err(Stop::Bad("nested deeper than 512 levels"));
        }
        let finite = |finite: bool| match finite {
            true => Ok(()),
            false => Err(Stop::Bad("NaN or infinity inside a nested value, which JSON lacks")),
        };
        let number = |out: &mut Vec<u8>, text: &str| out.extend_from_slice(text.as_bytes());
        match node {
            Node::Null => number(out, "null"),
            Node::Bool => number(out, if boolean(input)? { "true" } else { "false" }),
            Node::Int | Node::Long => number(out, &long(input)?.to_string()),
            Node::Float => {
                let v = f32::from_le_bytes(array(input)?);
                finite(v.is_finite())?;
                let _ = serde_json::to_writer(out, &v);
            }
            Node::Double => {
                let v = f64::from_le_bytes(array(input)?);
                finite(v.is_finite())?;
                let _ = serde_json::to_writer(out, &v);
            }
            Node::Bytes => json_string(out, &convert::base64(bytes(input)?)),
            Node::Fixed(size) => json_string(out, &convert::base64(take(input, *size)?)),
            Node::String => json_string(out, text(input)?),
            Node::Enum(symbols) => json_string(out, chosen(input, symbols)?),
            Node::UuidText | Node::UuidBytes { .. } => {
                let uuid = apache_avro::Uuid::from_bytes(uuid(input, node)?);
                json_string(out, &uuid.to_string());
            }
            Node::Date => json_string(out, &convert::date_text(i64::from(int(input)?))),
            Node::TimeMillis => {
                json_string(out, &convert::time_text(i64::from(int(input)?) * 1_000))
            }
            Node::TimeMicros => json_string(out, &convert::time_text(long(input)?)),
            Node::Timestamp { digits, utc } => {
                json_string(out, &convert::timestamp_text(long(input)?, *digits, *utc))
            }
            Node::Decimal { scale, fixed, .. } => {
                let raw = match fixed {
                    Some(size) => take(input, *size)?,
                    None => bytes(input)?,
                };
                if raw.len() > MAX_DECIMAL {
                    return Err(Stop::Bad("a decimal with too many digits"));
                }
                number(out, &convert::big_decimal_text(raw, *scale));
            }
            Node::BigDecimal => number(out, &big_decimal(input)?),
            Node::Duration => json_string(out, &convert::duration_text(array(input)?)),
            Node::Array(items) => {
                out.push(b'[');
                let (mut seen, mut first) = (0, true);
                loop {
                    let count = block(input, &mut seen)?;
                    if count == 0 {
                        break;
                    }
                    for _ in 0..count {
                        if !std::mem::take(&mut first) {
                            out.push(b',');
                        }
                        self.json(items, input, out, depth + 1)?;
                    }
                }
                out.push(b']');
            }
            Node::Map(values) => {
                out.push(b'{');
                let (mut seen, mut first) = (0, true);
                loop {
                    let count = block(input, &mut seen)?;
                    if count == 0 {
                        break;
                    }
                    for _ in 0..count {
                        if !std::mem::take(&mut first) {
                            out.push(b',');
                        }
                        json_string(out, text(input)?);
                        out.push(b':');
                        self.json(values, input, out, depth + 1)?;
                    }
                }
                out.push(b'}');
            }
            Node::Record(at) => {
                out.push(b'{');
                for (i, (name, field)) in self.records[*at].fields.iter().enumerate() {
                    if i > 0 {
                        out.push(b',');
                    }
                    json_string(out, name);
                    out.push(b':');
                    self.json(field, input, out, depth + 1)?;
                }
                out.push(b'}');
            }
            Node::Union(variants) => {
                let variant = chosen(input, variants)?;
                self.json(variant, input, out, depth + 1)?;
            }
        }
        Ok(())
    }

    /// The next value of a field as a cell of `target`, which may be wider than this file's
    /// field where files have evolved. A value that does not fit is stepped over.
    pub fn cell<'a>(
        &self,
        node: &Node,
        input: &mut &'a [u8],
        target: &ColumnType,
        nanoseconds: Nanoseconds,
    ) -> Read<std::result::Result<Cell<'a>, &'static str>> {
        let start = *input;
        match self.value(node, input, target, nanoseconds, true) {
            Ok(cell) => Ok(Ok(cell)),
            Err(Stop::Bad(why)) => {
                *input = start;
                self.skip(node, input, 0)?;
                Ok(Err(why))
            }
            Err(corrupt) => Err(corrupt),
        }
    }

    /// `plain`: the value is the field itself rather than one variant of a union of several
    /// types. A string field that loads as JSON already holds JSON text, a string variant does
    /// not.
    fn value<'a>(
        &self,
        node: &Node,
        input: &mut &'a [u8],
        target: &ColumnType,
        nanoseconds: Nanoseconds,
        plain: bool,
    ) -> Read<Cell<'a>> {
        use ColumnType as T;
        let text_cell = |text: String| Cell::Text(Cow::Owned(text));
        match node {
            Node::Union(variants) => {
                let single = variants.iter().filter(|v| !matches!(v, Node::Null)).count() <= 1;
                let variant = chosen(input, variants)?;
                return self.value(variant, input, target, nanoseconds, plain && single);
            }
            Node::Null => return Ok(Cell::Null),
            _ => {}
        }
        if *target == T::Json {
            if plain && matches!(node, Node::String) {
                let text = text(input)?;
                if !convert::json(text) {
                    return Err(Stop::Bad("text that is not JSON, in a JSON column"));
                }
                return Ok(Cell::Text(Cow::Borrowed(text)));
            }
            let mut out = vec![];
            self.json(node, input, &mut out, 0)?;
            let out = String::from_utf8(out).map_err(|_| SHORT)?;
            return Ok(text_cell(out));
        }
        Ok(match (node, target) {
            (Node::Bool, T::Bool) => Cell::Bool(boolean(input)?),
            (Node::Int, T::Int16) => {
                let v = int(input)?;
                if i16::try_from(v).is_err() {
                    return Err(Stop::Bad("a whole number too large for its column"));
                }
                Cell::Int32(v)
            }
            (Node::Int, T::Int32) => Cell::Int32(int(input)?),
            (Node::Int, T::Int64) => Cell::Int64(i64::from(int(input)?)),
            (Node::Long, T::Int64) => Cell::Int64(long(input)?),
            (Node::Int | Node::Long, T::NumericText) => text_cell(long(input)?.to_string()),
            (Node::Float, T::Float32) => Cell::Float32(f32::from_le_bytes(array(input)?)),
            (Node::Float, T::Float64) => {
                Cell::Float64(f64::from(f32::from_le_bytes(array(input)?)))
            }
            (Node::Double, T::Float64) => Cell::Float64(f64::from_le_bytes(array(input)?)),
            (Node::Bytes, T::Binary) => Cell::Binary(Cow::Borrowed(bytes(input)?)),
            (Node::Fixed(size), T::Binary) => Cell::Binary(Cow::Borrowed(take(input, *size)?)),
            (Node::String, T::Text) => Cell::Text(Cow::Borrowed(text(input)?)),
            (Node::String, T::NumericText) => {
                let text = text(input)?;
                if !convert::numeric(text) {
                    return Err(Stop::Bad("text that is not a number, in a numeric column"));
                }
                Cell::Text(Cow::Borrowed(text))
            }
            (Node::Enum(symbols), T::Text) => text_cell(chosen(input, symbols)?.clone()),
            (Node::UuidText | Node::UuidBytes { .. }, T::Uuid) => Cell::Uuid(uuid(input, node)?),
            (Node::Date, T::Date) => Cell::Date(int(input)?),
            (Node::TimeMillis | Node::TimeMicros, T::Time | T::Text) => {
                let micros = match node {
                    Node::TimeMillis => i64::from(int(input)?) * 1_000,
                    _ => long(input)?,
                };
                if !(0..DAY_MICROS).contains(&micros) {
                    return Err(Stop::Bad("a time of day outside the day"));
                }
                match target {
                    T::Time => Cell::Time(micros),
                    _ => text_cell(convert::time_text(micros)),
                }
            }
            (Node::Timestamp { digits, .. }, T::Timestamp { .. }) => {
                let v = long(input)?;
                Cell::Timestamp(match digits {
                    3 => v
                        .checked_mul(1_000)
                        .ok_or(Stop::Bad("a timestamp too large for its column"))?,
                    6 => v,
                    _ if v % 1_000 != 0 && nanoseconds == Nanoseconds::Error => {
                        return Err(Stop::Bad(
                            "a time finer than a microsecond; see the nanoseconds setting",
                        ))
                    }
                    _ => v.div_euclid(1_000),
                })
            }
            (Node::Timestamp { digits, utc }, T::Text) => {
                text_cell(convert::timestamp_text(long(input)?, *digits, *utc))
            }
            (Node::Decimal { precision, scale, fixed }, _) => {
                let raw = match fixed {
                    Some(size) => take(input, *size)?,
                    None => bytes(input)?,
                };
                decimal(raw, *precision, *scale, target)?
            }
            (Node::BigDecimal, T::NumericText) => text_cell(big_decimal(input)?),
            (Node::Duration, T::Text) => text_cell(convert::duration_text(array(input)?)),
            _ => return Err(DIFFERENT),
        })
    }
}

fn decimal<'a>(raw: &[u8], most: usize, scale: usize, target: &ColumnType) -> Read<Cell<'a>> {
    const WIDE: Stop = Stop::Bad("a decimal too large for its column");
    const DIGITS: Stop = Stop::Bad("a decimal with more digits than its schema allows");
    if raw.is_empty() {
        return Err(Stop::Bad("a decimal that cannot be read"));
    }
    let Some(unscaled) = convert::unscaled(raw) else {
        // Wider than an i128: only numeric text can hold it, and it holds it exactly.
        return match target {
            ColumnType::NumericText if raw.len() <= MAX_DECIMAL => {
                let text = convert::big_decimal_text(raw, scale);
                if text.bytes().filter(u8::is_ascii_digit).count() > most.max(scale + 1) {
                    return Err(DIGITS);
                }
                Ok(Cell::Text(Cow::Owned(text)))
            }
            _ => Err(WIDE),
        };
    };
    if convert::digits(unscaled) > most {
        return Err(DIGITS);
    }
    match target {
        ColumnType::Decimal { precision, scale: to } => {
            if convert::digits(unscaled) > usize::from(*precision) {
                return Err(Stop::Bad("a decimal with more digits than its column allows"));
            }
            let shift = usize::try_from(*to)
                .ok()
                .and_then(|to| to.checked_sub(scale))
                .ok_or(Stop::Bad("a decimal with more decimal places than its column allows"))?;
            let factor =
                u32::try_from(shift).ok().and_then(|s| 10i128.checked_pow(s)).ok_or(WIDE)?;
            Ok(Cell::Decimal(unscaled.checked_mul(factor).ok_or(WIDE)?))
        }
        ColumnType::NumericText => {
            Ok(Cell::Text(Cow::Owned(convert::decimal_text(unscaled, scale))))
        }
        _ => Err(Stop::Bad("a decimal where another type was expected")),
    }
}
