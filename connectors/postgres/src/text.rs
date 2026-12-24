//! From Postgres' text output to Arrow. Logical replication sends values as text, because its binary
//! form would lose what most types can only say in text. The session fixes how the server writes.

use crate::decode::{
    date, is_json_array, time, timestamp, Bad, Decoded, DAY_MICROS, EPOCH_DAYS, EPOCH_MICROS,
    INFINITE_DATE, INFINITE_TIMESTAMP, NOT_FINITE, NOT_UTF8, ODD_ARRAY,
};
use crate::types::Shape;
use elver_sdk::rows::Column;
use elver_sdk::{Error, Result};

/// Appends one value, or nothing if it is bad. `scale` is that of a decimal column.
pub fn read(value: &[u8], scale: i8, shape: Shape, to: &mut Column) -> Decoded {
    let text = std::str::from_utf8(value).map_err(|_| NOT_UTF8)?;
    fn parse<N: std::str::FromStr>(text: &str) -> Result<N> {
        text.parse().map_err(|_| unreadable())
    }
    match to {
        Column::Bool(b) => b.append_value(match text {
            "t" => true,
            "f" => false,
            _ => return Err(unreadable().into()),
        }),
        Column::Int16(b) => b.append_value(parse(text)?),
        Column::Int32(b) => b.append_value(parse(text)?),
        Column::Int64(b) => b.append_value(parse(text)?),
        Column::Float32(b) => b.append_value(parse(text)?),
        Column::Float64(b) => b.append_value(parse(text)?),
        Column::Decimal(b) => b.append_value(unscaled(text, scale)?),
        Column::Text(b) => {
            if shape == Shape::Array && !is_json_array(text) {
                return Err(ODD_ARRAY);
            }
            b.append_value(text);
        }
        Column::Binary(b) => {
            b.append_value(hex(text.strip_prefix("\\x").ok_or_else(unreadable)?)?)
        }
        Column::Date(b) => {
            let (days, rest) = match text {
                "infinity" | "-infinity" => return Err(INFINITE_DATE),
                _ => calendar(text)?,
            };
            if !rest.is_empty() {
                return Err(unreadable().into());
            }
            b.append_value(date(i32::try_from(days).map_err(|_| unreadable())?)?);
        }
        Column::Time(b) => b.append_value(time(clock(text)?)?),
        Column::Timestamp(b) => {
            let (days, rest) = match text {
                "infinity" | "-infinity" => return Err(INFINITE_TIMESTAMP),
                _ => calendar(text)?,
            };
            // The session's time zone is UTC, so every offset is zero.
            let rest = rest.strip_suffix("+00").unwrap_or(rest);
            let micros = clock(rest.strip_prefix(' ').ok_or_else(unreadable)?)?;
            b.append_value(timestamp(days * DAY_MICROS + micros)?);
        }
        Column::Uuid(b) => {
            b.append_value(hex(&text.replace('-', ""))?).map_err(|_| unreadable())?;
        }
    }
    Ok(())
}

fn unreadable() -> Error {
    Error::fatal("the server sent a value in a form it should not have")
}

fn unscaled(text: &str, scale: i8) -> Result<i128, Bad> {
    if matches!(text, "NaN" | "Infinity" | "-Infinity") {
        return Err(NOT_FINITE);
    }
    let (whole, fraction) = text.split_once('.').unwrap_or((text, ""));
    let fraction = fraction.trim_end_matches('0');
    let zeros = usize::from(scale.max(0) as u8).checked_sub(fraction.len());
    let zeros = zeros.ok_or_else(unreadable)?;
    let digits = format!("{whole}{fraction}{}", "0".repeat(zeros));
    Ok(digits.parse().map_err(|_| unreadable())?)
}

fn hex(text: &str) -> Result<Vec<u8>> {
    let digit = |b: u8| (b as char).to_digit(16).map(|d| d as u8).ok_or_else(unreadable);
    if !text.len().is_multiple_of(2) {
        return Err(unreadable());
    }
    text.as_bytes()
        .as_chunks::<2>()
        .0
        .iter()
        .map(|p| Ok(digit(p[0])? << 4 | digit(p[1])?))
        .collect()
}

/// Days since 2000 of `2024-02-29`, with what follows it. Years may have more than four digits, and
/// ` BC` comes at the very end.
fn calendar(text: &str) -> Result<(i64, &str)> {
    let (text, before) = match text.strip_suffix(" BC") {
        Some(text) => (text, true),
        None => (text, false),
    };
    let mut parts = text.splitn(3, '-');
    let mut next = || parts.next().ok_or_else(unreadable);
    let (year, month, rest) = (next()?, next()?, next()?);
    let (day, rest) = rest.split_at_checked(2).ok_or_else(unreadable)?;
    let number = |s: &str| s.parse::<i64>().map_err(|_| unreadable());
    let (mut year, month, day) = (number(year)?, number(month)?, number(day)?);
    if before {
        year = 1 - year;
    }
    // Counts from March, so that a leap day is the last day of a year.
    let y = if month <= 2 { year - 1 } else { year };
    let (era, month) = (y.div_euclid(400), (month + 9) % 12);
    let of_era = y.rem_euclid(400);
    let of_year = (153 * month + 2) / 5 + day - 1;
    let days = era * 146_097 + of_era * 365 + of_era / 4 - of_era / 100 + of_year;
    Ok((days - 719_468 - i64::from(EPOCH_DAYS), rest))
}

/// Microseconds of `04:05:06.789`.
fn clock(text: &str) -> Result<i64> {
    let (whole, fraction) = text.split_once('.').unwrap_or((text, ""));
    let mut seconds = 0;
    for part in whole.split(':') {
        seconds = seconds * 60 + part.parse::<i64>().map_err(|_| unreadable())?;
    }
    let micros = match fraction.len() {
        0 => 0,
        n @ 1..=6 => {
            let digits: i64 = fraction.parse().map_err(|_| unreadable())?;
            digits * 10i64.pow(6 - n as u32)
        }
        _ => return Err(unreadable()),
    };
    Ok(seconds * 1_000_000 + micros)
}

const _: () = assert!(EPOCH_MICROS == EPOCH_DAYS as i64 * DAY_MICROS);

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dates_and_times() {
        let days = |s| calendar(s).unwrap();
        assert_eq!(days("2000-01-01"), (0, ""));
        assert_eq!(days("1970-01-01"), (-10_957, ""));
        assert_eq!(days("2000-02-29 01:02:03"), (59, " 01:02:03"));
        assert_eq!(days("2001-03-01").0, 425);
        // As the server counts them.
        assert_eq!(days("4713-01-01 BC").0, -2_451_507);
        assert_eq!(days("0001-01-01").0 - days("0001-12-31 BC").0, 1);
        assert_eq!(days("294276-12-31").0, 106_751_982);
        assert_eq!(clock("23:59:59.999999").unwrap(), DAY_MICROS - 1);
        assert_eq!(clock("00:00:00.05").unwrap(), 50_000);
    }

    #[test]
    fn decimals_keep_every_digit() {
        let read = |s, scale| unscaled(s, scale).ok();
        assert_eq!(read("-1.50", 2), Some(-150));
        assert_eq!(read("7", 3), Some(7000));
        assert_eq!(read("1.234", 2), None);
        assert_eq!(read("-0.05", 2), Some(-5));
    }
}
