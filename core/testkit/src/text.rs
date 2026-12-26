//! Values as text, the way systems write them, so that a test does not need the connector's own.

use crate::data::Cell;
use chrono::{DateTime, NaiveDate, NaiveDateTime, NaiveTime, TimeDelta};
use elver_protocol::{Error, Result};

fn epoch() -> NaiveDate {
    NaiveDate::from_ymd_opt(1970, 1, 1).expect("a date")
}

/// `2024-02-29`, from days since 1970.
pub fn date(days: i64) -> String {
    (epoch() + TimeDelta::days(days)).format("%Y-%m-%d").to_string()
}

/// `10:30:00.000000`, from microseconds since midnight.
pub fn time(micros: i64) -> String {
    let time = NaiveTime::MIN.overflowing_add_signed(TimeDelta::microseconds(micros)).0;
    time.format("%H:%M:%S%.6f").to_string()
}

/// From microseconds since 1970, with `+00:00` for UTC. `between` comes between date and time.
pub fn timestamp(micros: i64, between: char, utc: bool) -> String {
    let at = DateTime::from_timestamp_micros(micros).expect("a timestamp").naive_utc();
    let zone = if utc { "+00:00" } else { "" };
    format!("{}{between}{}{zone}", at.format("%Y-%m-%d"), at.format("%H:%M:%S%.6f"))
}

pub fn parse_date(text: &str) -> Option<Cell> {
    let date = NaiveDate::parse_from_str(text, "%Y-%m-%d").ok()?;
    Some(Cell::Int((date - epoch()).num_days()))
}

pub fn parse_time(text: &str) -> Option<Cell> {
    let time = NaiveTime::parse_from_str(text, "%H:%M:%S%.f").ok()?;
    Some(Cell::Int((time - NaiveTime::MIN).num_microseconds()?))
}

/// A UTC timestamp must end in `Z`, and another must have no zone.
pub fn parse_timestamp(text: &str, between: char, utc: bool) -> Option<Cell> {
    let text = if utc { text.strip_suffix('Z')? } else { text };
    let format = format!("%Y-%m-%d{between}%H:%M:%S%.f");
    let at = NaiveDateTime::parse_from_str(text, &format).ok()?;
    Some(Cell::Int(at.and_utc().timestamp_micros()))
}

/// The digits of an unscaled integer, with `scale` of them behind a point.
pub fn decimal(unscaled: &str, scale: i8) -> String {
    let scale = usize::from(scale.max(0) as u8);
    let (sign, digits) = unscaled.strip_prefix('-').map_or(("", unscaled), |d| ("-", d));
    let digits = format!("{digits:0>width$}", width = scale + 1);
    let (whole, part) = digits.split_at(digits.len() - scale);
    let point = if part.is_empty() { "" } else { "." };
    format!("{sign}{whole}{point}{part}")
}

/// Fewer digits behind the point than `scale` are filled up with zeros. More are not a value.
pub fn parse_decimal(text: &str, scale: i8) -> Option<Cell> {
    let (whole, part) = text.split_once('.').unwrap_or((text, ""));
    let scale = usize::from(scale.max(0) as u8);
    if part.len() > scale {
        return None;
    }
    Some(Cell::decimal(format!("{whole}{part:0<scale$}").parse().ok()?))
}

pub fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

pub fn unhex(text: &str) -> Option<Vec<u8>> {
    let byte = |i| u8::from_str_radix(text.get(i..i + 2)?, 16).ok();
    (0..text.len()).step_by(2).map(byte).collect()
}

/// `8-4-4-4-12`, from 16 bytes.
pub fn uuid(bytes: &[u8]) -> String {
    let hex = hex(bytes);
    [&hex[..8], &hex[8..12], &hex[12..16], &hex[16..20], &hex[20..]].join("-")
}

/// A decimal that must be written with exactly `scale` digits behind the point.
pub fn exact_decimal(text: &str, scale: i8) -> Result<Cell> {
    let behind = text.split_once('.').map_or(0, |(_, part)| part.len());
    if behind != usize::from(scale.max(0) as u8) {
        return Err(Error::fatal(format!("decimal {text} does not have scale {scale}")));
    }
    let unscaled = text.replace('.', "").parse().map_err(|_| Error::fatal("decimal"))?;
    Ok(Cell::decimal(unscaled))
}
