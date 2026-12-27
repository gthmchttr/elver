//! From the values of SQL Server to Arrow, and to JSON for rows that are rejected.

use crate::connection::garbled;
use elver_sdk::rows::{is_json, Column};
use elver_sdk::{Error, ErrorClass};
use serde_json::Value as Json;
use std::fmt::Write;
use tiberius::time::{DateTime2, Time};
use tiberius::ColumnData;

pub const DAY_MICROS: i64 = 86_400_000_000;
/// Days from the first of January of the year 1 to that of 1970.
pub const EPOCH: i64 = 719_162;

const HALF: Bad = Bad::Value("text with one half of a character, which no other system can keep");
const NOT_JSON: Bad = Bad::Value("text that is not JSON");

pub enum Bad {
    /// Nobody can make sense of the row, nor of those after it.
    Read(Error),
    /// The value cannot be loaded as it is, for this reason.
    Value(&'static str),
}

impl From<Error> for Bad {
    fn from(e: Error) -> Self {
        Self::Read(e)
    }
}

/// How to read the values of one column.
#[derive(Debug, Clone, Default)]
pub struct Reader {
    /// The server has not made sure that it is JSON.
    pub check_json: bool,
    /// Only for text.
    text: String,
}

impl Reader {
    pub fn new(check_json: bool) -> Self {
        Self { check_json, text: String::new() }
    }

    /// Appends one value, or nothing if it is bad.
    #[inline]
    pub fn read(&mut self, value: &ColumnData, to: &mut Column) -> Result<(), Bad> {
        use ColumnData as D;
        match (to, value) {
            // Of any type, where a statement selects nothing but that.
            (to, D::I32(None)) => to.append_null(),
            (Column::Int64(b), v) => b.append_option(whole(v)?),
            (Column::Int32(b), D::I32(v)) => b.append_option(*v),
            (Column::Int32(b), v) => b.append_option(whole(v)?.map(|v| v as i32)),
            (Column::Int16(b), D::I16(v)) => b.append_option(*v),
            (Column::Int16(b), D::U8(v)) => b.append_option(v.map(i16::from)),
            (Column::Bool(b), D::Bit(v)) => b.append_option(*v),
            (Column::Float32(b), D::F32(v)) => b.append_option(*v),
            (Column::Float64(b), D::F64(v)) => b.append_option(*v),
            (Column::Decimal(b), D::Numeric(v)) => b.append_option(v.map(|v| v.value())),
            (Column::Text(b), D::Binary(Some(v))) => {
                decode(v, &mut self.text)?;
                if self.check_json && !is_json(&self.text) {
                    return Err(NOT_JSON);
                }
                b.append_value(&self.text);
            }
            (Column::Text(b), D::Binary(None)) => b.append_null(),
            (Column::Binary(b), D::Binary(v)) => b.append_option(v.as_deref()),
            (Column::Date(b), D::Date(v)) => {
                b.append_option(v.map(|v| (i64::from(v.days()) - EPOCH) as i32));
            }
            (Column::Time(b), D::Time(v)) => b.append_option(v.map(micros)),
            (Column::Timestamp(b), D::DateTime2(v)) => b.append_option(v.map(moment)),
            // Both are of the time in Greenwich.
            (Column::Timestamp(b), D::DateTimeOffset(v)) => {
                b.append_option(v.map(|v| moment(v.datetime2())));
            }
            (Column::Uuid(b), D::Guid(Some(v))) => {
                b.append_value(v.as_bytes()).map_err(|_| garbled())?;
            }
            (Column::Uuid(b), D::Guid(None)) => b.append_null(),
            _ => return Err(garbled().into()),
        }
        Ok(())
    }
}

fn whole(value: &ColumnData) -> Result<Option<i64>, Bad> {
    Ok(match value {
        ColumnData::U8(v) => v.map(i64::from),
        ColumnData::I16(v) => v.map(i64::from),
        ColumnData::I32(v) => v.map(i64::from),
        ColumnData::I64(v) => *v,
        _ => return Err(garbled().into()),
    })
}

/// Digits finer than a microsecond are cut, never rounded, or a time could be of the next day.
fn micros(time: Time) -> i64 {
    let (value, scale) = (time.increments() as i64, u32::from(time.scale()));
    match scale {
        0..=6 => value * 10i64.pow(6 - scale),
        _ => value / 10i64.pow(scale - 6),
    }
}

fn moment(value: DateTime2) -> i64 {
    (i64::from(value.date().days()) - EPOCH) * DAY_MICROS + micros(value.time())
}

/// The bytes of UTF-16 as text, instead of what `out` held.
fn decode(bytes: &[u8], out: &mut String) -> Result<(), Bad> {
    out.clear();
    let (units, []) = bytes.as_chunks::<2>() else { return Err(garbled().into()) };
    out.reserve(units.len());
    let plain = units.iter().take_while(|u| u[1] == 0 && u[0] < 0x80).count();
    out.extend(units[..plain].iter().map(|u| u[0] as char));
    if plain < units.len() {
        for c in char::decode_utf16(units[plain..].iter().map(|u| u16::from_le_bytes(*u))) {
            out.push(c.map_err(|_| HALF)?);
        }
    }
    Ok(())
}

/// The same, where there is no row that could be bad.
pub fn utf16(bytes: &[u8]) -> elver_sdk::Result<String> {
    let mut out = String::new();
    decode(bytes, &mut out).map(|()| out).map_err(|e| match e {
        Bad::Read(e) => e,
        Bad::Value(why) => Error::new(ErrorClass::BadData, why),
    })
}

/// A value for people, in a row that could not be loaded. `is_text` says that bytes are UTF-16.
pub fn printed(value: &ColumnData, is_text: bool) -> Json {
    use ColumnData as D;
    let shown = match value {
        D::Bit(v) => return (*v).into(),
        D::U8(v) => return (*v).into(),
        D::I16(v) => return (*v).into(),
        D::I32(v) => return (*v).into(),
        D::I64(v) => return (*v).into(),
        D::F32(v) => v.map(|v| v.to_string()),
        D::F64(v) => v.map(|v| v.to_string()),
        D::Numeric(v) => v.map(|v| decimal(v.value(), v.scale())),
        D::Guid(v) => v.map(|v| v.to_string()),
        D::Date(v) => v.map(|v| date(i64::from(v.days()) - EPOCH)),
        D::Time(v) => v.map(|v| clock(micros(v))),
        D::DateTime2(v) => v.map(|v| timestamp(moment(v))),
        D::DateTimeOffset(v) => v.map(|v| timestamp(moment(v.datetime2())) + "Z"),
        D::Binary(v) => v.as_deref().map(|v| {
            let mut text = String::new();
            if is_text && decode(v, &mut text).is_ok() {
                return text;
            }
            v.iter().fold("0x".into(), |mut out, b| {
                let _ = write!(out, "{b:02x}");
                out
            })
        }),
        _ => None,
    };
    shown.map_or(Json::Null, Json::from)
}

fn decimal(value: i128, scale: u8) -> String {
    let scale = usize::from(scale);
    let sign = if value < 0 { "-" } else { "" };
    let digits = format!("{:0>width$}", value.unsigned_abs(), width = scale + 1);
    let (whole, rest) = digits.split_at(digits.len() - scale);
    let point = if scale > 0 { "." } else { "" };
    format!("{sign}{whole}{point}{rest}")
}

/// A day counted from 1970, as `2024-05-06`.
pub fn date(days: i64) -> String {
    // Counted from March of the year 0, so that a leap day is the last of its year, in eras of 400
    // years with 146,097 days.
    let days = days + 719_468;
    let (era, day) = (days.div_euclid(146_097), days.rem_euclid(146_097));
    let year = (day - day / 1460 + day / 36_524 - day / 146_096) / 365;
    let day = day - (365 * year + year / 4 - year / 100);
    let month = (5 * day + 2) / 153;
    let day = day - (153 * month + 2) / 5 + 1;
    let month = if month < 10 { month + 3 } else { month - 9 };
    let year = year + era * 400 + i64::from(month <= 2);
    format!("{year:04}-{month:02}-{day:02}")
}

pub fn clock(micros: i64) -> String {
    let seconds = micros / 1_000_000;
    let (h, m, s) = (seconds / 3600, seconds / 60 % 60, seconds % 60);
    format!("{h:02}:{m:02}:{s:02}.{:06}", micros % 1_000_000)
}

/// Microseconds since 1970, as `2024-05-06T01:02:03.000004`.
pub fn timestamp(micros: i64) -> String {
    let (day, time) = (micros.div_euclid(DAY_MICROS), micros.rem_euclid(DAY_MICROS));
    format!("{}T{}", date(day), clock(time))
}

#[cfg(test)]
mod tests {
    use super::*;
    use tiberius::numeric::Numeric;
    use tiberius::time::Date;

    #[test]
    fn times_are_cut_and_never_rounded() {
        assert_eq!(micros(Time::new(863_999_999_999, 7)), DAY_MICROS - 1);
        assert_eq!(micros(Time::new(86_399, 0)), DAY_MICROS - 1_000_000);
        let last = DateTime2::new(Date::new(EPOCH as u32), Time::new(19, 7));
        assert_eq!(moment(last), 1);
        let first = DateTime2::new(Date::new(0), Time::new(9, 7));
        assert_eq!(timestamp(moment(first)), "0001-01-01T00:00:00.000000");
    }

    #[test]
    fn days_of_leap_years() {
        for (days, expected) in [
            (0, "1970-01-01"),
            (-1, "1969-12-31"),
            (11_016, "2000-02-29"),
            (11_017, "2000-03-01"),
            (2_932_896, "9999-12-31"),
            (-EPOCH, "0001-01-01"),
        ] {
            assert_eq!(date(days), expected);
        }
    }

    #[test]
    fn half_a_character_is_none() {
        let units = |units: &[u16]| units.iter().flat_map(|u| u.to_le_bytes()).collect::<Vec<_>>();
        let read = |bytes: &[u8]| {
            let mut out = "old".to_string();
            decode(bytes, &mut out).map(|()| out).ok()
        };
        assert_eq!(read(&units(&[0x61, 0xe9, 0xd83d, 0xde00])).unwrap(), "a\u{e9}\u{1f600}");
        assert_eq!(read(&[]).unwrap(), "");
        assert_eq!(read(&units(&[0x61, 0xd83d])), None);
        assert_eq!(read(&units(&[0xde00, 0x61])), None);
        assert_eq!(read(b"a"), None);
    }

    #[test]
    fn rejected_rows_show_what_they_held() {
        let show = |value| printed(&value, true);
        let number =
            |value, scale| ColumnData::Numeric(Some(Numeric::new_with_scale(value, scale)));
        assert_eq!(show(number(-5, 2)), "-0.05");
        assert_eq!(show(number(1200, 2)), "12.00");
        assert_eq!(show(number(7, 0)), "7");
        assert_eq!(show(ColumnData::Binary(Some(vec![0x61, 0].into()))), "a");
        assert_eq!(show(ColumnData::Binary(Some(vec![0, 0xd8].into()))), "0x00d8");
        assert_eq!(show(ColumnData::I64(Some(i64::MAX))), i64::MAX);
        assert_eq!(show(ColumnData::I64(None)), Json::Null);
        assert_eq!(show(ColumnData::F32(Some(0.1))), "0.1");
        let time = ColumnData::Time(Some(Time::new(36_610_000_010, 7)));
        assert_eq!(show(time), "01:01:01.000001");
    }
}
