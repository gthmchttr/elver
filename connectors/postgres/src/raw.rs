//! Rejected rows as JSON, with every value as Postgres prints it.

use crate::catalog::Relation;
use crate::decode::{Fields, DAY_MICROS, EPOCH_DAYS};
use crate::numeric;
use crate::types::Shape;
use crate::wire::garbled;
use elver_sdk::arrow::datatypes::FieldRef;
use elver_sdk::protocol::ColumnType as T;
use elver_sdk::reject::json_object;
use elver_sdk::{Raw, Result};
use serde_json::Value;
use std::fmt::Write;

fn json(bytes: Vec<u8>) -> Raw<'static> {
    Raw { format: "json", bytes: bytes.into(), header: None }
}

/// A row of a binary `COPY`, which may have more fields than these.
pub fn copied(relation: &Relation, fields: &[FieldRef], row: &[u8]) -> Result<Raw<'static>> {
    let (count, _) = row.split_first_chunk::<2>().ok_or_else(garbled)?;
    let mut values = Fields::new(row, u16::from_be_bytes(*count).into())?;
    let mut all = vec![];
    for field in fields {
        let (ty, shape) = relation.column(field.name())?.ty.read();
        let value = match values.next()? {
            Some(value) => decoded(&ty, shape, value)?,
            None => Value::Null,
        };
        all.push((field.name().as_str(), value));
    }
    Ok(json(json_object(all)))
}

/// A row from the log, whose values are text already.
pub fn printed<'a>(
    relation: &Relation,
    values: impl Iterator<Item = (&'a str, Option<&'a [u8]>)>,
) -> Result<Raw<'static>> {
    let mut all = vec![];
    for (name, value) in values {
        let value = match (relation.column(name)?.ty.read().0, value) {
            (_, None) => Value::Null,
            (T::Bool, Some(value)) => (value == b"t").into(),
            (T::Int16 | T::Int32 | T::Int64, Some(value)) => {
                serde_json::from_slice(value).map_err(|_| garbled())?
            }
            (_, Some(value)) => text(value),
        };
        all.push((name, value));
    }
    Ok(json(json_object(all)))
}

fn text(value: &[u8]) -> Value {
    std::str::from_utf8(value).map_or_else(|_| hex(value), Value::from)
}

fn hex(value: &[u8]) -> Value {
    let mut out = String::from("\\x");
    for b in value {
        let _ = write!(out, "{b:02x}");
    }
    out.into()
}

fn decoded(ty: &T, shape: Shape, value: &[u8]) -> Result<Value> {
    fn fixed<const N: usize>(value: &[u8]) -> Result<[u8; N]> {
        value.try_into().map_err(|_| garbled())
    }
    Ok(match ty {
        T::Bool => (fixed::<1>(value)? != [0]).into(),
        T::Int16 => i16::from_be_bytes(fixed(value)?).into(),
        T::Int32 => i32::from_be_bytes(fixed(value)?).into(),
        T::Int64 => i64::from_be_bytes(fixed(value)?).into(),
        T::Float32 => float(f32::from_be_bytes(fixed(value)?)).into(),
        T::Float64 => float(f64::from_be_bytes(fixed(value)?)).into(),
        T::Decimal { .. } | T::NumericText => {
            let mut out = String::new();
            numeric::to_text(value, &mut out)?;
            out.into()
        }
        T::Json if shape == Shape::Jsonb => text(value.get(1..).ok_or_else(garbled)?),
        T::Text | T::Json => text(value),
        T::Binary => hex(value),
        T::Date => match i32::from_be_bytes(fixed(value)?) {
            i32::MAX => "infinity".into(),
            i32::MIN => "-infinity".into(),
            days => {
                let (date, era) = date(days.into());
                format!("{date}{era}").into()
            }
        },
        T::Time => clock(i64::from_be_bytes(fixed(value)?)).into(),
        T::Timestamp { utc } => match i64::from_be_bytes(fixed(value)?) {
            i64::MAX => "infinity".into(),
            i64::MIN => "-infinity".into(),
            micros => {
                let (date, era) = date(micros.div_euclid(DAY_MICROS));
                let zone = if *utc { "+00" } else { "" };
                format!("{date} {}{zone}{era}", clock(micros.rem_euclid(DAY_MICROS))).into()
            }
        },
        T::Uuid => {
            let n = u128::from_be_bytes(fixed(value)?);
            let part = |from: u32, digits: u32| (n >> from) & ((1 << (digits * 4)) - 1);
            format!(
                "{:08x}-{:04x}-{:04x}-{:04x}-{:012x}",
                part(96, 8),
                part(80, 4),
                part(64, 4),
                part(48, 4),
                part(0, 12)
            )
            .into()
        }
    })
}

/// The shortest digits that give the number back.
fn float<F: Into<f64> + Copy + std::fmt::Display>(value: F) -> String {
    match value.into() {
        v if v.is_infinite() => if v > 0.0 { "Infinity" } else { "-Infinity" }.into(),
        _ => value.to_string(),
    }
}

/// A date from days since 2000, and what follows it and the time for years before the first.
fn date(days: i64) -> (String, &'static str) {
    // Counts from March of year 0, so that a leap day is the last day of a year.
    let days = days + i64::from(EPOCH_DAYS) + 719_468;
    let (era, of_era) = (days.div_euclid(146_097), days.rem_euclid(146_097));
    let of_400 = (of_era - of_era / 1460 + of_era / 36_524 - of_era / 146_096) / 365;
    let of_year = of_era - (365 * of_400 + of_400 / 4 - of_400 / 100);
    let shifted = (5 * of_year + 2) / 153;
    let day = of_year - (153 * shifted + 2) / 5 + 1;
    let month = if shifted < 10 { shifted + 3 } else { shifted - 9 };
    let year = of_400 + era * 400 + i64::from(month <= 2);
    let (year, era) = if year > 0 { (year, "") } else { (1 - year, " BC") };
    (format!("{year:04}-{month:02}-{day:02}"), era)
}

fn clock(micros: i64) -> String {
    let seconds = micros / 1_000_000;
    let mut out = format!("{:02}:{:02}:{:02}", seconds / 3600, seconds / 60 % 60, seconds % 60);
    if micros % 1_000_000 != 0 {
        let _ = write!(out, ".{:06}", micros % 1_000_000);
        out.truncate(out.trim_end_matches('0').len());
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dates_and_times_look_as_postgres_prints_them() {
        let date = |days| {
            let (date, era) = date(days);
            date + era
        };
        assert_eq!(date(0), "2000-01-01");
        assert_eq!(date(59), "2000-02-29");
        assert_eq!(date(-10_957), "1970-01-01");
        assert_eq!(date(-2_451_507), "4713-01-01 BC");
        assert_eq!(date(106_751_982), "294276-12-31");
        assert_eq!(clock(DAY_MICROS), "24:00:00");
        assert_eq!(clock(50_000), "00:00:00.05");
        assert_eq!(clock(10_000_000), "00:00:10");
    }

    #[test]
    fn what_is_not_text_loses_no_byte() {
        assert_eq!(text(b"a\xff"), "\\x61ff");
        assert_eq!(text(b"a\"b"), "a\"b");
        assert_eq!(float(f32::MIN), "-340282350000000000000000000000000000000");
        assert_eq!((float(0.1f32), float(f64::NAN)), ("0.1".into(), "NaN".into()));
    }
}
