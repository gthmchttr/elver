//! Settings of the synthetic source, and what a generated column means.
//!
//! The sink has one setting (`state`), read in `sink.rs`. Everything here is checked when the
//! connector is configured, so a mistake in `columns` is reported before any row moves, with the
//! column named.

use crate::generate::hash64;
use elver_sdk::protocol::{ColumnType, Field, Schema};
use elver_sdk::{Error, Result};
use serde_json::Value as Json;

/// One generated value, before it is put in an Arrow builder. `Text` also carries numeric text
/// and JSON, which travel as text.
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    Null,
    Bool(bool),
    Int(i128),
    Float(f64),
    Decimal(i128),
    Text(String),
    Binary(Vec<u8>),
    Date(i32),
    Time(i64),
    Timestamp(i64),
    Uuid([u8; 16]),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Faker {
    Name,
    FirstName,
    LastName,
    Email,
    Username,
    City,
    Country,
    Company,
    Address,
    Postcode,
    Phone,
    Job,
    Words,
    Sentence,
}

impl Faker {
    fn parse(name: &str) -> Option<Self> {
        Some(match name {
            "name" => Self::Name,
            "first_name" => Self::FirstName,
            "last_name" => Self::LastName,
            "email" => Self::Email,
            "username" => Self::Username,
            "city" => Self::City,
            "country" => Self::Country,
            "company" => Self::Company,
            "address" => Self::Address,
            "postcode" | "zip_code" => Self::Postcode,
            "phone" => Self::Phone,
            "job" => Self::Job,
            "words" => Self::Words,
            "sentence" => Self::Sentence,
            _ => return None,
        })
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum Gen {
    /// `start + step * row`, in the column's own units (days, microseconds, scaled decimal).
    Sequence {
        start: i128,
        step: i128,
    },
    /// Inclusive both ends. Decimals are scaled integers, so no float ever rounds one.
    UniformInt {
        lo: i128,
        hi: i128,
    },
    UniformFloat {
        lo: f64,
        hi: f64,
    },
    Choice {
        values: Vec<Value>,
        weights: Vec<u64>,
    },
    Constant(Value),
    Probability(f64),
    Faker(Faker),
    Uuid,
    Binary {
        len: usize,
    },
    Json,
}

#[derive(Debug, Clone)]
pub struct Column {
    pub name: String,
    pub ty: ColumnType,
    pub nullable: bool,
    pub null_rate: f64,
    pub gen: Gen,
}

#[derive(Debug, Clone)]
pub struct SourceConfig {
    pub rows: u64,
    pub seed: i64,
    pub columns: Vec<Column>,
    pub key: Vec<String>,
    pub update_rate: f64,
    pub delete_rate: f64,
}

impl SourceConfig {
    pub fn schema(&self) -> Schema {
        let fields =
            self.columns.iter().map(|c| Field::new(&c.name, c.ty.clone(), c.nullable)).collect();
        Schema { fields }
    }

    /// What a resume position was made under. Changing the seed, the columns or the change rates
    /// makes an old position meaningless, so they are all in here. `rows` is not: it is only the
    /// size of the next batch.
    pub fn fingerprint(&self) -> String {
        let mut text = format!("seed={};key={:?};", self.seed, self.key);
        text += &format!("rates={}/{};", self.update_rate, self.delete_rate);
        for c in &self.columns {
            text += &format!("{}:{:?}:{}:{}:{:?};", c.name, c.ty, c.nullable, c.null_rate, c.gen);
        }
        format!("{:016x}", hash64(text.as_bytes(), 0x5eed))
    }

    pub fn column(&self, name: &str) -> Option<usize> {
        self.columns.iter().position(|c| c.name == name)
    }
}

fn bad(why: impl Into<String>) -> Error {
    Error::config(why)
}

fn rate(v: Option<&Json>, name: &str) -> Result<f64> {
    let Some(v) = v else { return Ok(0.0) };
    let Some(n) = v.as_f64() else {
        return Err(bad(format!("setting {name:?} must be a number from 0 to 1")));
    };
    if !(0.0..=1.0).contains(&n) {
        return Err(bad(format!("setting {name:?} must be from 0 to 1, not {n}")));
    }
    Ok(n)
}

pub fn parse_source(config: &Json) -> Result<SourceConfig> {
    let get = |name: &str| config.get(name).filter(|v| !v.is_null());
    let rows = match get("rows") {
        Some(v) => v.as_i64().filter(|n| *n >= 0).ok_or_else(|| bad("rows must be 0 or more"))?,
        None => 1000,
    } as u64;
    let seed = match get("seed") {
        Some(v) => v.as_i64().ok_or_else(|| bad("seed must be a whole number"))?,
        None => 1,
    };
    let update_rate = rate(get("update_rate"), "update_rate")?;
    let delete_rate = rate(get("delete_rate"), "delete_rate")?;
    if update_rate + delete_rate > 1.0 {
        return Err(bad("update_rate and delete_rate add up to more than 1"));
    }
    let columns = match get("columns") {
        Some(v) => parse_columns(v, rows)?,
        None => default_columns(),
    };
    let key = match get("key") {
        Some(v) => {
            let list = v.as_array().ok_or_else(|| bad("key must be a list of column names"))?;
            let mut key = Vec::new();
            for name in list {
                let name =
                    name.as_str().ok_or_else(|| bad("key must be a list of column names"))?;
                if columns.iter().all(|c| c.name != name) {
                    return Err(bad(format!("key column {name:?} is not one of the columns")));
                }
                if key.iter().any(|k: &String| k == name) {
                    return Err(bad(format!("key column {name:?} appears twice")));
                }
                key.push(name.to_string());
            }
            key
        }
        None if columns.iter().any(|c| c.name == "id") => vec!["id".into()],
        None => columns
            .iter()
            .find(|c| matches!(c.gen, Gen::Sequence { .. }))
            .map(|c| vec![c.name.clone()])
            .unwrap_or_default(),
    };
    for name in &key {
        let column = columns.iter().find(|c| &c.name == name).expect("checked above");
        if column.null_rate > 0.0 {
            return Err(bad(format!("key column {name:?} cannot have a null_rate")));
        }
    }
    Ok(SourceConfig { rows, seed, columns, key, update_rate, delete_rate })
}

/// The schema a benchmark gets for three lines of YAML.
fn default_columns() -> Vec<Column> {
    let column = |name: &str, ty: ColumnType, gen: Gen| Column {
        name: name.into(),
        ty,
        nullable: false,
        null_rate: 0.0,
        gen,
    };
    vec![
        column("id", ColumnType::Int64, Gen::Sequence { start: 1, step: 1 }),
        column("name", ColumnType::Text, Gen::Faker(Faker::Name)),
        column("email", ColumnType::Text, Gen::Faker(Faker::Email)),
        column(
            "amount",
            ColumnType::Decimal { precision: 12, scale: 2 },
            Gen::UniformInt { lo: 0, hi: 100_000 },
        ),
        column(
            "created_at",
            ColumnType::Timestamp { utc: false },
            Gen::UniformInt { lo: micros(2020, 1, 1), hi: micros(2026, 1, 1) },
        ),
        column("active", ColumnType::Bool, Gen::Probability(0.5)),
    ]
}

fn micros(year: i64, month: u32, day: u32) -> i128 {
    i128::from(days_from_civil(year, month, day)) * 86_400_000_000
}

/// Days since 1970-01-01, by Howard Hinnant's civil calendar arithmetic.
pub fn days_from_civil(year: i64, month: u32, day: u32) -> i64 {
    let y = if month <= 2 { year - 1 } else { year };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let mp = i64::from((month + 9) % 12);
    let doy = (153 * mp + 2) / 5 + i64::from(day) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

pub fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let month = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (if month <= 2 { y + 1 } else { y }, month, day)
}

fn parse_columns(v: &Json, rows: u64) -> Result<Vec<Column>> {
    let list = v.as_array().ok_or_else(|| bad("columns must be a list"))?;
    if list.is_empty() {
        return Err(bad("columns must name at least one column"));
    }
    let mut columns: Vec<Column> = Vec::new();
    for entry in list {
        let obj = entry.as_object().ok_or_else(|| bad("each column must be a mapping"))?;
        for name in obj.keys() {
            if !["name", "type", "generate", "nullable", "null_rate"].contains(&name.as_str()) {
                return Err(bad(format!("a column has no setting {name:?}")));
            }
        }
        let name = obj
            .get("name")
            .and_then(Json::as_str)
            .filter(|n| !n.is_empty())
            .ok_or_else(|| bad("each column needs a name"))?
            .to_string();
        if name.starts_with("_elver_") {
            return Err(bad(format!("column {name:?}: names starting with _elver_ are reserved")));
        }
        if columns.iter().any(|c| c.name == name) {
            return Err(bad(format!("column {name:?} appears twice")));
        }
        let ty_name = obj
            .get("type")
            .and_then(Json::as_str)
            .ok_or_else(|| bad(format!("column {name:?} needs a type")))?;
        let ty = ColumnType::parse(ty_name)
            .map_err(|e| bad(format!("column {name:?}: {}", e.message)))?;
        let null_rate = rate(obj.get("null_rate"), "null_rate")
            .map_err(|e| bad(format!("column {name:?}: {}", e.message)))?;
        let nullable = match obj.get("nullable") {
            Some(v) => v
                .as_bool()
                .ok_or_else(|| bad(format!("column {name:?}: nullable must be true or false")))?,
            None => null_rate > 0.0,
        };
        if null_rate > 0.0 && !nullable {
            return Err(bad(format!("column {name:?} has a null_rate but is not nullable")));
        }
        let gen = parse_gen(obj.get("generate"), &name, &ty, rows)?;
        columns.push(Column { name, ty, nullable, null_rate, gen });
    }
    Ok(columns)
}

/// The range a whole-number type holds, in its own units.
fn int_range(ty: &ColumnType) -> Option<(i128, i128)> {
    Some(match ty {
        ColumnType::Int16 => (i128::from(i16::MIN), i128::from(i16::MAX)),
        ColumnType::Int32 => (i128::from(i32::MIN), i128::from(i32::MAX)),
        ColumnType::Int64 => (i128::from(i64::MIN), i128::from(i64::MAX)),
        ColumnType::Date => (i128::from(i32::MIN), i128::from(i32::MAX)),
        ColumnType::Time => (0, 86_400_000_000 - 1),
        ColumnType::Timestamp { .. } => (i128::from(i64::MIN), i128::from(i64::MAX)),
        ColumnType::Decimal { precision, .. } => {
            let most = 10i128.pow(u32::from(*precision)) - 1;
            (-most, most)
        }
        _ => return None,
    })
}

fn fits(name: &str, ty: &ColumnType, value: i128) -> Result<i128> {
    match int_range(ty) {
        Some((lo, hi)) if !(lo..=hi).contains(&value) => {
            Err(bad(format!("column {name:?}: {value} does not fit {ty:?}")))
        }
        _ => Ok(value),
    }
}

/// A number as written, exactly: JSON numbers that are whole, and text for the rest.
fn whole(v: &Json) -> Option<i128> {
    match v {
        Json::Number(n) => n.as_i64().map(i128::from).or_else(|| n.as_u64().map(i128::from)),
        Json::String(s) => s.trim().parse().ok(),
        _ => None,
    }
}

fn decimal_scaled(v: &Json, scale: i8) -> Option<i128> {
    let text = match v {
        Json::Number(n) => n.to_string(),
        Json::String(s) => s.trim().to_string(),
        _ => return None,
    };
    parse_decimal(&text, scale)
}

/// `123.45` at scale 2 is 12345. More digits after the point than the scale holds is refused,
/// never rounded.
pub fn parse_decimal(text: &str, scale: i8) -> Option<i128> {
    let (sign, text) = match text.strip_prefix('-') {
        Some(rest) => (-1i128, rest),
        None => (1, text.strip_prefix('+').unwrap_or(text)),
    };
    let (whole, part) = text.split_once('.').unwrap_or((text, ""));
    if whole.is_empty() && part.is_empty() {
        return None;
    }
    if !whole.bytes().all(|b| b.is_ascii_digit()) || !part.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    // Digits beyond the scale must all be zero, and a negative scale needs trailing zeros.
    let scale = i32::from(scale);
    let digits = format!("{whole}{part}");
    let shift = scale - part.len() as i32;
    let scaled = if shift >= 0 {
        digits.parse::<i128>().ok()?.checked_mul(10i128.checked_pow(shift as u32)?)?
    } else {
        let cut = digits.len().checked_sub((-shift) as usize)?;
        if digits[cut..].bytes().any(|b| b != b'0') {
            return None;
        }
        if cut == 0 {
            0
        } else {
            digits[..cut].parse::<i128>().ok()?
        }
    };
    Some(sign * scaled)
}

pub fn parse_date(text: &str) -> Option<i32> {
    let mut parts = text.trim().split('-');
    let (year, month, day) = (parts.next()?, parts.next()?, parts.next()?);
    if parts.next().is_some() {
        return None;
    }
    let (year, month, day): (i64, u32, u32) =
        (year.parse().ok()?, month.parse().ok()?, day.parse().ok()?);
    if !(1..=12).contains(&month) || !(1..=31).contains(&day) {
        return None;
    }
    let days = days_from_civil(year, month, day);
    // Round-trip, so 2025-02-31 is refused rather than moved.
    (civil_from_days(days) == (year, month, day)).then(|| i32::try_from(days).ok())?
}

pub fn parse_time(text: &str) -> Option<i64> {
    let text = text.trim();
    let (hms, fraction) = text.split_once('.').unwrap_or((text, ""));
    let mut parts = hms.split(':');
    let (h, m, s): (i64, i64, i64) =
        (parts.next()?.parse().ok()?, parts.next()?.parse().ok()?, parts.next()?.parse().ok()?);
    if parts.next().is_some()
        || !(0..24).contains(&h)
        || !(0..60).contains(&m)
        || !(0..60).contains(&s)
    {
        return None;
    }
    if fraction.len() > 6 || !fraction.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let micros: i64 = format!("{fraction:0<6}").parse().ok()?;
    Some(((h * 60 + m) * 60 + s) * 1_000_000 + micros)
}

pub fn parse_timestamp(text: &str) -> Option<i64> {
    let text = text.trim().trim_end_matches(['Z', 'z']);
    let (date, time) = match text.split_once(['T', ' ']) {
        Some((date, time)) => (date, Some(time)),
        None => (text, None),
    };
    let days = i64::from(parse_date(date)?);
    let micros = time.map_or(Some(0), parse_time)?;
    days.checked_mul(86_400_000_000)?.checked_add(micros)
}

fn parse_uuid(text: &str) -> Option<[u8; 16]> {
    let hex: String = text.trim().chars().filter(|c| *c != '-').collect();
    if hex.len() != 32 {
        return None;
    }
    let mut out = [0u8; 16];
    for (i, byte) in out.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&hex[i * 2..i * 2 + 2], 16).ok()?;
    }
    Some(out)
}

/// A constant of this column's type, as written in `constant:` or in a `choice:` list.
fn constant(name: &str, ty: &ColumnType, v: &Json) -> Result<Value> {
    let wrong = || bad(format!("column {name:?}: {v} is not a {ty:?} value"));
    if v.is_null() {
        return Ok(Value::Null);
    }
    Ok(match ty {
        ColumnType::Bool => Value::Bool(v.as_bool().ok_or_else(wrong)?),
        ColumnType::Int16 | ColumnType::Int32 | ColumnType::Int64 => {
            Value::Int(fits(name, ty, whole(v).ok_or_else(wrong)?)?)
        }
        ColumnType::Float32 | ColumnType::Float64 => {
            let n = v.as_f64().ok_or_else(wrong)?;
            if !n.is_finite() {
                return Err(bad(format!("column {name:?}: a constant must be finite")));
            }
            Value::Float(n)
        }
        ColumnType::Decimal { scale, .. } => {
            Value::Decimal(fits(name, ty, decimal_scaled(v, *scale).ok_or_else(wrong)?)?)
        }
        ColumnType::NumericText => {
            let text = match v {
                Json::Number(n) => n.to_string(),
                Json::String(s) if parse_decimal(s, 38).is_some() || s.parse::<f64>().is_ok() => {
                    s.clone()
                }
                _ => return Err(wrong()),
            };
            Value::Text(text)
        }
        ColumnType::Text => Value::Text(v.as_str().ok_or_else(wrong)?.to_string()),
        ColumnType::Json => Value::Text(v.to_string()),
        ColumnType::Binary => match v {
            Json::String(s) => Value::Binary(s.clone().into_bytes()),
            Json::Array(bytes) => {
                let mut out = Vec::new();
                for b in bytes {
                    out.push(u8::try_from(b.as_u64().ok_or_else(wrong)?).map_err(|_| wrong())?);
                }
                Value::Binary(out)
            }
            _ => return Err(wrong()),
        },
        ColumnType::Date => Value::Date(
            v.as_str()
                .and_then(parse_date)
                .ok_or_else(|| bad(format!("column {name:?}: write a date as 2025-01-31")))?,
        ),
        ColumnType::Time => Value::Time(
            v.as_str()
                .and_then(parse_time)
                .ok_or_else(|| bad(format!("column {name:?}: write a time as 12:30:00")))?,
        ),
        ColumnType::Timestamp { .. } => {
            Value::Timestamp(v.as_str().and_then(parse_timestamp).ok_or_else(|| {
                bad(format!("column {name:?}: write a timestamp as 2025-01-31T12:30:00"))
            })?)
        }
        ColumnType::Uuid => Value::Uuid(v.as_str().and_then(parse_uuid).ok_or_else(wrong)?),
    })
}

/// A bound of a range, in the column's own units.
fn bound(name: &str, ty: &ColumnType, v: &Json) -> Result<i128> {
    let value = match ty {
        ColumnType::Decimal { scale, .. } => decimal_scaled(v, *scale),
        ColumnType::NumericText => decimal_scaled(v, 6),
        ColumnType::Date => v.as_str().and_then(parse_date).map(i128::from).or_else(|| whole(v)),
        ColumnType::Time => v.as_str().and_then(parse_time).map(i128::from).or_else(|| whole(v)),
        ColumnType::Timestamp { .. } => {
            v.as_str().and_then(parse_timestamp).map(i128::from).or_else(|| whole(v))
        }
        _ => whole(v),
    };
    fits(name, ty, value.ok_or_else(|| bad(format!("column {name:?}: bad range bound {v}")))?)
}

fn pair<'a>(name: &str, what: &str, v: &'a Json) -> Result<(&'a Json, &'a Json)> {
    match v.as_array().map(Vec::as_slice) {
        Some([lo, hi]) => Ok((lo, hi)),
        _ => Err(bad(format!("column {name:?}: {what} takes [from, to]"))),
    }
}

fn default_gen(name: &str, ty: &ColumnType) -> Gen {
    match ty {
        ColumnType::Bool => Gen::Probability(0.5),
        ColumnType::Int16 | ColumnType::Int32 | ColumnType::Int64 if name == "id" => {
            Gen::Sequence { start: 1, step: 1 }
        }
        ColumnType::Int16 | ColumnType::Int32 | ColumnType::Int64 => {
            Gen::UniformInt { lo: 0, hi: 1000 }
        }
        ColumnType::Float32 | ColumnType::Float64 => Gen::UniformFloat { lo: 0.0, hi: 1.0 },
        ColumnType::Decimal { scale, .. } => {
            let unit = 10i128.pow(u32::try_from(*scale).unwrap_or(0));
            Gen::UniformInt { lo: 0, hi: 1000 * unit }
        }
        ColumnType::NumericText => Gen::UniformInt { lo: 0, hi: 1_000_000 },
        ColumnType::Text => Gen::Faker(Faker::Words),
        ColumnType::Binary => Gen::Binary { len: 16 },
        ColumnType::Date => Gen::UniformInt {
            lo: i128::from(days_from_civil(2020, 1, 1)),
            hi: i128::from(days_from_civil(2026, 1, 1)),
        },
        ColumnType::Time => Gen::UniformInt { lo: 0, hi: 86_400_000_000 - 1 },
        ColumnType::Timestamp { .. } => {
            Gen::UniformInt { lo: micros(2020, 1, 1), hi: micros(2026, 1, 1) }
        }
        ColumnType::Uuid => Gen::Uuid,
        ColumnType::Json => Gen::Json,
    }
}

fn parse_gen(v: Option<&Json>, name: &str, ty: &ColumnType, rows: u64) -> Result<Gen> {
    let Some(v) = v.filter(|v| !v.is_null()) else {
        return Ok(default_gen(name, ty));
    };
    // A bare word: sequence, uuid, json, binary, bool, or a faker kind.
    if let Some(word) = v.as_str() {
        return match word {
            "sequence" => sequence(name, ty, rows, None, None),
            "uuid" if matches!(ty, ColumnType::Uuid | ColumnType::Text) => Ok(Gen::Uuid),
            "json" if matches!(ty, ColumnType::Json | ColumnType::Text) => Ok(Gen::Json),
            "binary" if *ty == ColumnType::Binary => Ok(Gen::Binary { len: 16 }),
            "bool" if *ty == ColumnType::Bool => Ok(Gen::Probability(0.5)),
            _ => match Faker::parse(word) {
                Some(faker) if *ty == ColumnType::Text => Ok(Gen::Faker(faker)),
                Some(_) => {
                    Err(bad(format!("column {name:?}: generate {word:?} makes text, not {ty:?}")))
                }
                None => Err(bad(format!(
                    "column {name:?}: unknown generator {word:?}; use sequence, uniform, \
                     between, choice, constant, probability, uuid, binary, json, or a faker \
                     kind such as name, email, city, company, address, phone, words, sentence"
                ))),
            },
        };
    }
    let obj = v
        .as_object()
        .filter(|o| o.len() == 1)
        .ok_or_else(|| bad(format!("column {name:?}: generate takes a word or one mapping")))?;
    let (what, arg) = obj.iter().next().expect("one entry");
    match what.as_str() {
        "sequence" => {
            let (start, step) = match arg {
                Json::Object(o) => (o.get("start"), o.get("step")),
                Json::Array(_) => {
                    let (a, b) = pair(name, "sequence", arg)?;
                    (Some(a), Some(b))
                }
                _ => return Err(bad(format!("column {name:?}: sequence takes start and step"))),
            };
            sequence(name, ty, rows, start, step)
        }
        "uniform" | "between" => {
            let (lo, hi) = pair(name, what, arg)?;
            match ty {
                ColumnType::Float32 | ColumnType::Float64 => {
                    let (lo, hi) = (lo.as_f64(), hi.as_f64());
                    match (lo, hi) {
                        (Some(lo), Some(hi)) if lo.is_finite() && hi.is_finite() && lo < hi => {
                            Ok(Gen::UniformFloat { lo, hi })
                        }
                        _ => Err(bad(format!(
                            "column {name:?}: {what} takes [from, to] with from below to"
                        ))),
                    }
                }
                _ if int_range(ty).is_some() || *ty == ColumnType::NumericText => {
                    let (lo, hi) = (bound(name, ty, lo)?, bound(name, ty, hi)?);
                    if lo > hi {
                        return Err(bad(format!("column {name:?}: {what} starts after it ends")));
                    }
                    Ok(Gen::UniformInt { lo, hi })
                }
                _ => Err(bad(format!("column {name:?}: {what} does not make {ty:?} values"))),
            }
        }
        "choice" => {
            let (values, weights) = match arg {
                Json::Array(values) => (values.clone(), vec![1; values.len()]),
                Json::Object(o) => {
                    let values = o
                        .get("values")
                        .and_then(Json::as_array)
                        .ok_or_else(|| bad(format!("column {name:?}: choice needs values")))?
                        .clone();
                    let weights = match o.get("weights") {
                        Some(w) => w
                            .as_array()
                            .ok_or_else(|| bad(format!("column {name:?}: weights is a list")))?
                            .iter()
                            .map(|w| w.as_u64().filter(|w| *w > 0))
                            .collect::<Option<Vec<_>>>()
                            .ok_or_else(|| {
                                bad(format!("column {name:?}: weights are whole numbers above 0"))
                            })?,
                        None => vec![1; values.len()],
                    };
                    (values, weights)
                }
                _ => return Err(bad(format!("column {name:?}: choice takes a list of values"))),
            };
            if values.is_empty() || values.len() != weights.len() {
                return Err(bad(format!(
                    "column {name:?}: choice needs one weight per value, and at least one value"
                )));
            }
            let values =
                values.iter().map(|v| constant(name, ty, v)).collect::<Result<Vec<_>>>()?;
            Ok(Gen::Choice { values, weights })
        }
        "constant" => Ok(Gen::Constant(constant(name, ty, arg)?)),
        "probability" => {
            if *ty != ColumnType::Bool {
                return Err(bad(format!("column {name:?}: probability makes bool values")));
            }
            let p = arg.as_f64().filter(|p| (0.0..=1.0).contains(p));
            p.map(Gen::Probability)
                .ok_or_else(|| bad(format!("column {name:?}: probability is from 0 to 1")))
        }
        "binary" => {
            if *ty != ColumnType::Binary {
                return Err(bad(format!("column {name:?}: binary makes binary values")));
            }
            let len = match arg {
                Json::Number(n) => n.as_u64(),
                Json::Object(o) => o.get("length").and_then(Json::as_u64),
                _ => None,
            };
            match len {
                Some(len) if len <= 1_000_000 => Ok(Gen::Binary { len: len as usize }),
                _ => Err(bad(format!("column {name:?}: binary takes a length up to 1000000"))),
            }
        }
        other => Err(bad(format!("column {name:?}: unknown generator {other:?}"))),
    }
}

fn sequence(
    name: &str,
    ty: &ColumnType,
    rows: u64,
    start: Option<&Json>,
    step: Option<&Json>,
) -> Result<Gen> {
    if int_range(ty).is_none() && *ty != ColumnType::NumericText {
        return Err(bad(format!("column {name:?}: sequence does not make {ty:?} values")));
    }
    let start = match start {
        Some(v) => bound(name, ty, v)?,
        None => fits(name, ty, 1)?,
    };
    let step = match step {
        Some(v) => {
            whole(v).ok_or_else(|| bad(format!("column {name:?}: step is a whole number")))?
        }
        None => 1,
    };
    if step == 0 {
        return Err(bad(format!("column {name:?}: sequence step cannot be 0")));
    }
    if rows > 0 {
        let last = start + step * i128::from(rows - 1);
        fits(name, ty, last)?;
    }
    Ok(Gen::Sequence { start, step })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn parse(v: Json) -> Result<SourceConfig> {
        parse_source(&v)
    }

    #[test]
    fn defaults_are_a_benchmark_schema() {
        let cfg = parse(json!({})).unwrap();
        assert_eq!((cfg.rows, cfg.seed), (1000, 1));
        assert_eq!(cfg.key, ["id"]);
        let names: Vec<_> = cfg.columns.iter().map(|c| &*c.name).collect();
        assert_eq!(names, ["id", "name", "email", "amount", "created_at", "active"]);
    }

    #[test]
    fn the_documented_example_parses() {
        let cfg = parse(json!({
            "rows": 10, "seed": 42,
            "columns": [
                {"name": "id", "type": "int64", "generate": "sequence"},
                {"name": "email", "type": "text", "generate": "email"},
                {"name": "amount", "type": "decimal(12,2)", "generate": {"uniform": [0, 1000]}},
                {"name": "status", "type": "text", "generate": {"choice": ["new", "paid"]}},
                {"name": "created_at", "type": "timestamp",
                 "generate": {"between": ["2025-01-01", "2026-01-01"]}},
                {"name": "note", "type": "text", "generate": "words", "null_rate": 0.1}
            ]
        }))
        .unwrap();
        assert_eq!(cfg.columns[2].gen, Gen::UniformInt { lo: 0, hi: 100_000 });
        assert!(cfg.columns[5].nullable);
    }

    #[test]
    fn bad_columns_are_refused_with_the_column_named() {
        for (columns, why) in [
            (json!([{"name": "_elver_x", "type": "int"}]), "reserved"),
            (json!([{"name": "a", "type": "int"}, {"name": "a", "type": "int"}]), "twice"),
            (json!([{"name": "a", "type": "nope"}]), "types are"),
            (json!([{"name": "a", "type": "int", "generate": "email"}]), "makes text"),
            (json!([{"name": "a", "type": "int", "generate": "wat"}]), "unknown generator"),
            (
                json!([{"name": "a", "type": "int", "generate": {"uniform": [5, 1]}}]),
                "starts after",
            ),
            (
                json!([{"name": "a", "type": "smallint", "generate": {"uniform": [0, 99999]}}]),
                "does not fit",
            ),
            (
                json!([{"name": "a", "type": "decimal(5,2)", "generate": {"constant": "1.234"}}]),
                "not a",
            ),
            (
                json!([{"name": "a", "type": "date", "generate": {"constant": "2025-02-31"}}]),
                "2025-01-31",
            ),
            (json!([{"name": "a", "type": "text", "null_rate": 2}]), "0 to 1"),
            (
                json!([{"name": "a", "type": "text", "nullable": false, "null_rate": 0.5}]),
                "not nullable",
            ),
            (json!([{"name": "a", "type": "int", "generate": {"sequence": {"step": 0}}}]), "step"),
            (json!([{"name": "a", "type": "text", "generate": {"choice": []}}]), "at least one"),
            (json!([]), "at least one column"),
        ] {
            let e = parse(json!({"columns": columns})).unwrap_err();
            assert!(e.message.contains(why), "{why} not in {}", e.message);
        }
        assert!(parse(json!({"update_rate": 0.8, "delete_rate": 0.5})).is_err());
        assert!(parse(json!({"key": ["nope"]})).is_err());
    }

    #[test]
    fn dates_and_decimals_are_exact() {
        assert_eq!(parse_date("1970-01-01"), Some(0));
        assert_eq!(parse_date("2024-02-29"), Some(19_782));
        assert_eq!(parse_date("2023-02-29"), None);
        assert_eq!(civil_from_days(19_782), (2024, 2, 29));
        assert_eq!(parse_time("01:02:03.5"), Some(3_723_500_000));
        assert_eq!(parse_timestamp("1970-01-02"), Some(86_400_000_000));
        assert_eq!(parse_decimal("123.45", 2), Some(12_345));
        assert_eq!(parse_decimal("123.450", 2), Some(12_345));
        assert_eq!(parse_decimal("123.451", 2), None);
        assert_eq!(parse_decimal("-1.5", 2), Some(-150));
        assert_eq!(parse_decimal("1200", -2), Some(12));
        assert_eq!(parse_decimal("1234", -2), None);
    }
}

#[cfg(test)]
mod more_tests {
    use super::*;
    use serde_json::json;

    fn one(column: Json) -> Result<Column> {
        Ok(parse_source(&json!({"columns": [column]}))?.columns.remove(0))
    }

    #[test]
    fn every_generator_form_parses() {
        for (column, gen) in [
            (
                json!({"name": "a", "type": "int", "generate": {"sequence": [10, 5]}}),
                Gen::Sequence { start: 10, step: 5 },
            ),
            (
                json!({"name": "a", "type": "date", "generate": {"sequence": {"start": "2025-01-01", "step": 7}}}),
                Gen::Sequence { start: i128::from(parse_date("2025-01-01").unwrap()), step: 7 },
            ),
            (
                json!({"name": "a", "type": "float", "generate": {"uniform": [1.5, 2.5]}}),
                Gen::UniformFloat { lo: 1.5, hi: 2.5 },
            ),
            (json!({"name": "a", "type": "bool", "generate": "bool"}), Gen::Probability(0.5)),
            (json!({"name": "a", "type": "uuid"}), Gen::Uuid),
            (json!({"name": "a", "type": "text", "generate": "uuid"}), Gen::Uuid),
            (json!({"name": "a", "type": "json"}), Gen::Json),
            (
                json!({"name": "a", "type": "binary", "generate": {"binary": 4}}),
                Gen::Binary { len: 4 },
            ),
            (
                json!({"name": "a", "type": "numeric", "generate": {"constant": "1.25"}}),
                Gen::Constant(Value::Text("1.25".into())),
            ),
            (
                json!({"name": "a", "type": "binary", "generate": {"constant": [1, 2]}}),
                Gen::Constant(Value::Binary(vec![1, 2])),
            ),
            (
                json!({"name": "a", "type": "time", "generate": {"constant": "01:02:03"}}),
                Gen::Constant(Value::Time(3_723_000_000)),
            ),
            (
                json!({"name": "a", "type": "uuid",
                    "generate": {"constant": "00112233-4455-6677-8899-aabbccddeeff"}}),
                Gen::Constant(Value::Uuid([
                    0, 17, 34, 51, 68, 85, 102, 119, 136, 153, 170, 187, 204, 221, 238, 255,
                ])),
            ),
            (
                json!({"name": "a", "type": "json", "generate": {"constant": {"x": 1}}}),
                Gen::Constant(Value::Text("{\"x\":1}".into())),
            ),
            (
                json!({"name": "a", "type": "int", "generate": {"choice": [1, null]}}),
                Gen::Choice { values: vec![Value::Int(1), Value::Null], weights: vec![1, 1] },
            ),
        ] {
            assert_eq!(one(column).unwrap().gen, gen);
        }
        for kind in [
            "name",
            "first_name",
            "last_name",
            "email",
            "username",
            "city",
            "country",
            "company",
            "address",
            "postcode",
            "zip_code",
            "phone",
            "job",
            "words",
            "sentence",
        ] {
            let column = one(json!({"name": "a", "type": "text", "generate": kind})).unwrap();
            assert!(matches!(column.gen, Gen::Faker(_)), "{kind}");
        }
    }

    #[test]
    fn more_bad_configs_are_refused() {
        for config in [
            json!({"rows": "many"}),
            json!({"seed": 1.5}),
            json!({"update_rate": "half"}),
            json!({"columns": "id"}),
            json!({"columns": [42]}),
            json!({"columns": [{"name": "a", "type": "int", "wat": 1}]}),
            json!({"columns": [{"type": "int"}]}),
            json!({"columns": [{"name": "a"}]}),
            json!({"columns": [{"name": "a", "type": "int", "nullable": "yes"}]}),
            json!({"columns": [{"name": "a", "type": "text", "generate": {"uniform": [0, 1]}}]}),
            json!({"columns": [{"name": "a", "type": "float", "generate": {"uniform": [2, 1]}}]}),
            json!({"columns": [{"name": "a", "type": "int", "generate": {"choice": {"values": [1], "weights": [0]}}}]}),
            json!({"columns": [{"name": "a", "type": "int", "generate": {"choice": {"weights": [1]}}}]}),
            json!({"columns": [{"name": "a", "type": "int", "generate": {"probability": 0.5}}]}),
            json!({"columns": [{"name": "a", "type": "bool", "generate": {"probability": 2}}]}),
            json!({"columns": [{"name": "a", "type": "int", "generate": {"binary": 4}}]}),
            json!({"columns": [{"name": "a", "type": "binary", "generate": {"binary": -1}}]}),
            json!({"columns": [{"name": "a", "type": "text", "generate": {"sequence": 1}}]}),
            json!({"columns": [{"name": "a", "type": "int", "generate": {"wat": 1}}]}),
            json!({"columns": [{"name": "a", "type": "int", "generate": 42}]}),
            json!({"key": "id"}),
            json!({"key": [42]}),
            json!({"key": ["id", "id"]}),
            json!({"columns": [{"name": "id", "type": "int", "null_rate": 0.5}]}),
        ] {
            assert!(parse_source(&config).is_err(), "{config}");
        }
    }

    #[test]
    fn key_defaults_and_fingerprint() {
        let cfg = parse_source(&json!({"columns": [
            {"name": "n", "type": "int", "generate": "sequence"},
            {"name": "v", "type": "text"}
        ]}))
        .unwrap();
        assert_eq!(cfg.key, ["n"]);
        let no_key = parse_source(&json!({"columns": [{"name": "v", "type": "text"}]})).unwrap();
        assert!(no_key.key.is_empty());
        assert_ne!(cfg.fingerprint(), no_key.fingerprint());
        assert_eq!(cfg.column("v"), Some(1));
        assert_eq!(cfg.column("nope"), None);
        assert_eq!(cfg.schema().fields.len(), 2);
    }

    #[test]
    fn parsing_edges() {
        assert_eq!(parse_decimal("", 2), None);
        assert_eq!(parse_decimal("1.2.3", 2), None);
        assert_eq!(parse_decimal(".5", 2), Some(50));
        assert_eq!(parse_decimal("+3", 0), Some(3));
        assert_eq!(parse_date("2025-13-01"), None);
        assert_eq!(parse_date("2025/01/01"), None);
        assert_eq!(parse_time("24:00:00"), None);
        assert_eq!(parse_time("12:00"), None);
        assert_eq!(parse_timestamp("2025-01-01 12:00:00Z"), parse_timestamp("2025-01-01T12:00:00"));
        assert_eq!(parse_uuid("xyz"), None);
    }
}
