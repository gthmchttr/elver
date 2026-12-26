//! Column types, and how each reads from text.

use elver_sdk::arrow::array::{ArrayRef, UInt32Array};
use elver_sdk::arrow::compute::take;
use elver_sdk::arrow::datatypes::DataType;
use elver_sdk::protocol::ColumnType;
use elver_sdk::rows::Column;
use elver_sdk::{Error, Result};
use std::cmp::Ordering;

pub const DAY: i64 = 86_400_000_000;

/// Type names people know from SQL.
pub fn parse_type(name: &str) -> Result<ColumnType> {
    use ColumnType::*;
    let lower = name.trim().to_ascii_lowercase();
    if let Some(args) = lower.strip_prefix("decimal(").and_then(|a| a.strip_suffix(')')) {
        let (p, s) = args.split_once(',').unwrap_or((args, "0"));
        if let (Ok(precision @ 1..=38), Ok(scale @ 0..=38)) = (p.trim().parse(), s.trim().parse()) {
            if scale <= precision as i8 {
                return Ok(Decimal { precision, scale });
            }
        }
        return Err(Error::config(
            "write decimal(12,2): up to 38 digits, 2 of them after the point",
        ));
    }
    Ok(match lower.as_str() {
        "bool" | "boolean" => Bool,
        "int16" | "smallint" => Int16,
        "int32" | "int" | "integer" => Int32,
        "int64" | "bigint" => Int64,
        "float32" | "real" => Float32,
        "float64" | "double" | "float" => Float64,
        "numeric" | "decimal" => NumericText,
        "text" | "string" | "varchar" => Text,
        "binary" => Binary,
        "date" => Date,
        "time" => Time,
        "timestamp" => Timestamp { utc: false },
        "timestamptz" => Timestamp { utc: true },
        "uuid" => Uuid,
        "json" => Json,
        _ => {
            return Err(Error::config(
                "the types are text, bool, smallint, int, bigint, real, double, decimal(12,2), \
                 numeric, date, time, timestamp, timestamptz, uuid, json and binary",
            ))
        }
    })
}

/// Why a field was refused. Never contains the value.
pub type Bad = &'static str;

pub const UTF8: Bad = "not valid UTF-8";
pub const REQUIRED: Bad = "null, but this column needs a value";
pub const NULL_KEY: Bad = "null, but it is part of the key";

/// How one column is read.
#[derive(Debug, Clone)]
pub struct Reader {
    pub ty: ColumnType,
    /// The type was worked out from a sample, so nothing may be changed to make a value fit: not
    /// even the leading zeros of a number.
    pub strict: bool,
    pub nullable: bool,
}

impl Reader {
    /// The same value for a number of rows.
    pub fn repeat(&self, value: &str, rows: usize, lane: &DataType) -> Result<ArrayRef, Bad> {
        let mut one = Column::of(lane);
        self.read(value.as_bytes(), &mut vec![], &mut one)?;
        let first = UInt32Array::from(vec![0; rows]);
        take(&one.finish(), &first, None).map_err(|_| "a value that cannot be repeated")
    }

    /// Appends a value written as text, or nothing at all if it does not fit.
    #[inline]
    pub fn read(
        &self,
        mut bytes: &[u8],
        scratch: &mut Vec<u8>,
        out: &mut Column,
    ) -> Result<(), Bad> {
        let as_is = matches!(self.ty, ColumnType::Text | ColumnType::Json | ColumnType::Binary);
        if !self.strict && !as_is {
            bytes = bytes.trim_ascii();
        }
        match (out, &self.ty) {
            (Column::Bool(out), _) => out.append_value(boolean(bytes, self.strict)?),
            (Column::Int16(out), _) => out.append_value(
                i16::try_from(integer(bytes, self.strict)?)
                    .map_err(|_| "too large for smallint")?,
            ),
            (Column::Int32(out), _) => out.append_value(
                i32::try_from(integer(bytes, self.strict)?).map_err(|_| "too large for int")?,
            ),
            (Column::Int64(out), _) => out.append_value(integer(bytes, self.strict)?),
            (Column::Float32(out), _) => out.append_value(float32(bytes)?),
            (Column::Float64(out), _) => out.append_value(float(bytes, self.strict)?),
            (Column::Decimal(out), ColumnType::Decimal { precision, scale }) => {
                out.append_value(decimal(bytes, *precision, *scale)?)
            }
            (Column::Date(out), _) => out.append_value(date(bytes)?),
            (Column::Time(out), _) => out.append_value(time(bytes)?),
            (Column::Timestamp(out), ColumnType::Timestamp { utc }) => {
                out.append_value(timestamp(bytes, *utc, self.strict)?)
            }
            (Column::Uuid(out), _) => {
                out.append_value(uuid(bytes)?).map_err(|_| "not a UUID")?;
            }
            (Column::Text(out), ColumnType::NumericText) => {
                if !matches!(bytes, b"NaN" | b"Infinity" | b"-Infinity") {
                    Number::parse(bytes).ok_or("not a number")?;
                }
                out.append_value(std::str::from_utf8(bytes).map_err(|_| UTF8)?);
            }
            (Column::Binary(out), _) => {
                unhex(bytes, scratch)?;
                out.append_value(scratch);
            }
            (Column::Text(out), ColumnType::Text) => {
                out.append_value(std::str::from_utf8(bytes).map_err(|_| UTF8)?);
            }
            (Column::Text(out), _) => {
                serde_json::from_slice::<serde::de::IgnoredAny>(bytes).map_err(|_| "not JSON")?;
                out.append_value(std::str::from_utf8(bytes).map_err(|_| UTF8)?);
            }
            _ => unreachable!("the lane schema is made from the same types"),
        }
        Ok(())
    }
}

fn boolean(b: &[u8], strict: bool) -> Result<bool, Bad> {
    let is = |names: &[&str]| names.iter().any(|n| b.eq_ignore_ascii_case(n.as_bytes()));
    match b {
        b"true" | b"TRUE" | b"True" => Ok(true),
        b"false" | b"FALSE" | b"False" => Ok(false),
        _ if !strict && is(&["true", "t", "yes", "y", "on", "1"]) => Ok(true),
        _ if !strict && is(&["false", "f", "no", "n", "off", "0"]) => Ok(false),
        _ => Err("not true or false"),
    }
}

#[inline]
pub fn integer(b: &[u8], strict: bool) -> Result<i64, Bad> {
    const NOT: Bad = "not a whole number";
    let (negative, digits) = match b {
        [b'-', rest @ ..] => (true, rest),
        [b'+', rest @ ..] if !strict => (false, rest),
        _ => (false, b),
    };
    if digits.is_empty() {
        return Err(NOT);
    }
    if strict && digits[0] == b'0' && (digits.len() > 1 || negative) {
        return Err("a leading zero, which a number would lose");
    }
    let mut value = 0i64;
    // Eighteen digits always fit.
    if digits.len() <= 18 {
        for d in digits {
            let d = d.wrapping_sub(b'0');
            if d > 9 {
                return Err(NOT);
            }
            value = value * 10 + i64::from(d);
        }
        return Ok(if negative { -value } else { value });
    }
    if !digits.iter().all(u8::is_ascii_digit) {
        return Err(NOT);
    }
    for d in digits {
        // Counting down reaches the lowest number too.
        value = (value.checked_mul(10))
            .and_then(|v| v.checked_sub(i64::from(d - b'0')))
            .ok_or("too large for bigint")?;
    }
    if negative {
        Ok(value)
    } else {
        value.checked_neg().ok_or("too large for bigint")
    }
}

/// A decimal number taken apart: `whole.part` times ten to the `exponent`.
#[derive(Debug, Clone, Copy)]
pub struct Number<'a> {
    pub negative: bool,
    pub whole: &'a [u8],
    pub part: &'a [u8],
    pub exponent: i32,
}

impl<'a> Number<'a> {
    pub fn parse(b: &'a [u8]) -> Option<Self> {
        let (negative, b) = match b {
            [b'-', rest @ ..] => (true, rest),
            [b'+', rest @ ..] => (false, rest),
            _ => (false, b),
        };
        let digits = |b: &[u8]| b.iter().take_while(|c| c.is_ascii_digit()).count();
        let (whole, mut rest) = b.split_at(digits(b));
        let mut part = &b[..0];
        if let [b'.', after @ ..] = rest {
            (part, rest) = after.split_at(digits(after));
        }
        if whole.is_empty() && part.is_empty() {
            return None;
        }
        let exponent = match rest {
            [] => 0,
            // Longer ones are out of reach of every type.
            [b'e' | b'E', e @ ..] if e.len() <= 6 => {
                let digits = e.strip_prefix(b"-").or(e.strip_prefix(b"+")).unwrap_or(e);
                let all = !digits.is_empty() && digits.iter().all(u8::is_ascii_digit);
                std::str::from_utf8(e).ok().filter(|_| all)?.parse().ok()?
            }
            _ => return None,
        };
        Some(Self { negative, whole, part, exponent })
    }

    /// The digits that matter, and where the point is: 0.00120 is 12 and -2, 120 is 12 and 3.
    fn significant(&self) -> (impl Iterator<Item = u8> + Clone + 'a, usize, i64) {
        let (whole, part) = (self.whole, self.part);
        let all = whole.iter().chain(part).copied();
        let leading = all.clone().take_while(|d| *d == b'0').count();
        let trailing = all.clone().rev().take_while(|d| *d == b'0').count();
        let total = whole.len() + part.len();
        let count = total.saturating_sub(leading + trailing);
        let point = whole.len() as i64 - leading as i64 + i64::from(self.exponent);
        (all.skip(leading).take(count), count, if count == 0 { 0 } else { point })
    }

    pub fn compare(&self, other: &Self) -> Ordering {
        let ((a, n, a_point), (b, m, b_point)) = (self.significant(), other.significant());
        let sign = |n: usize, negative: bool| match (n, negative) {
            (0, _) => 0,
            (_, true) => -1,
            _ => 1,
        };
        let (s, t) = (sign(n, self.negative), sign(m, other.negative));
        if s != t || s == 0 {
            return s.cmp(&t);
        }
        let size = a_point.cmp(&b_point).then_with(|| a.cmp(b));
        if s < 0 {
            size.reverse()
        } else {
            size
        }
    }

    /// Written out without an exponent.
    pub fn plain(&self) -> String {
        let (digits, count, point) = self.significant();
        let digits: String = digits.map(char::from).collect();
        let sign = if self.negative && count > 0 { "-" } else { "" };
        let zeros = |n: i64| "0".repeat(usize::try_from(n).unwrap_or(0));
        let count = count as i64;
        if count == 0 {
            "0".into()
        } else if point <= 0 {
            format!("{sign}0.{}{digits}", zeros(-point))
        } else if point >= count {
            format!("{sign}{digits}{}", zeros(point - count))
        } else {
            let (whole, part) = digits.split_at(point as usize);
            format!("{sign}{whole}.{part}")
        }
    }
}

const POWERS: [f64; 23] = [
    1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11, 1e12, 1e13, 1e14, 1e15, 1e16,
    1e17, 1e18, 1e19, 1e20, 1e21, 1e22,
];

const NOT_NUMBER: Bad = "not a number";

/// Numbers written the ordinary way, `-123.45`, with up to 15 digits: then both the digits and the
/// power of ten are exact, and one division rounds correctly. `None` if it is anything else.
#[inline]
fn short_float(b: &[u8], strict: bool) -> Option<f64> {
    let (negative, digits) = match b {
        [b'-', rest @ ..] => (true, rest),
        _ => (false, b),
    };
    if digits.len() > 16 {
        return None;
    }
    let (mut mantissa, mut point) = (0u64, digits.len());
    for (i, d) in digits.iter().enumerate() {
        let v = d.wrapping_sub(b'0');
        if v <= 9 {
            mantissa = mantissa * 10 + u64::from(v);
        } else if *d == b'.' && point == digits.len() {
            point = i;
        } else {
            return None;
        }
    }
    let places = digits.len().saturating_sub(point + 1);
    let no_point = point == digits.len();
    if point == 0 || (places == 0 && !no_point) || (no_point && digits.len() == 16) {
        return None;
    }
    if strict && point > 1 && digits[0] == b'0' {
        return None;
    }
    let value = mantissa as f64 / POWERS[places];
    Some(if negative { -value } else { value })
}

pub fn float(b: &[u8], strict: bool) -> Result<f64, Bad> {
    if let Some(value) = short_float(b, strict) {
        return Ok(value);
    }
    if let Some(value) = special_float(b, strict) {
        return Ok(value);
    }
    if !strict {
        return Ok(long_float(b)?.0);
    }
    // Codes like 1E5, labels like 5. and numbers with leading zeros are left as text.
    let number = Number::parse(b).ok_or(NOT_NUMBER)?;
    let point = b.contains(&b'.');
    let sign = b.iter().skip(1).any(|c| matches!(c, b'+' | b'-'));
    let ordinary = !number.whole.is_empty()
        && (number.whole.len() == 1 || number.whole[0] != b'0')
        && point != number.part.is_empty()
        && (number.exponent == 0 || point || sign)
        && b[0] != b'+';
    if !ordinary {
        return Err("a number written in an unusual way");
    }
    exact_float(b)
}

fn long_float(b: &[u8]) -> Result<(f64, Number<'_>), Bad> {
    let number = Number::parse(b).ok_or(NOT_NUMBER)?;
    let value: f64 = std::str::from_utf8(b).ok().and_then(|t| t.parse().ok()).ok_or(NOT_NUMBER)?;
    if value.is_infinite() {
        return Err("too large for double");
    }
    Ok((value, number))
}

/// A number that a double can hold with all the digits it has here.
#[inline]
pub fn exact_float(b: &[u8]) -> Result<f64, Bad> {
    if let Some(value) = short_float(b, false) {
        return Ok(value);
    }
    let (value, number) = long_float(b)?;
    // An identifier may happen to be a power of two, which a double holds exactly.
    let whole = b.iter().all(|c| c.is_ascii_digit() || *c == b'-');
    if (whole && integer(b, false).is_err()) || !exact(&number, value) {
        return Err("more digits than double can hold");
    }
    Ok(value)
}

/// Parsed on its own, since rounding twice can give a different result.
fn float32(b: &[u8]) -> Result<f32, Bad> {
    if let Some(value) = special_float(b, false) {
        return Ok(value as f32);
    }
    Number::parse(b).ok_or(NOT_NUMBER)?;
    let value: f32 = std::str::from_utf8(b).ok().and_then(|t| t.parse().ok()).ok_or(NOT_NUMBER)?;
    if value.is_infinite() {
        return Err("too large for real");
    }
    Ok(value)
}

/// NaN and the infinities. `strict` wants them written one way.
pub fn special_float(b: &[u8], strict: bool) -> Option<f64> {
    let named = match b {
        b"NaN" => Some(f64::NAN),
        b"inf" | b"Infinity" => Some(f64::INFINITY),
        b"-inf" | b"-Infinity" => Some(f64::NEG_INFINITY),
        _ => None,
    };
    if strict || named.is_some() {
        return named;
    }
    let (negative, b) = b.strip_prefix(b"-").map_or((false, b), |b| (true, b));
    if b.eq_ignore_ascii_case(b"nan") {
        return Some(f64::NAN);
    }
    let infinite = b.eq_ignore_ascii_case(b"inf") || b.eq_ignore_ascii_case(b"infinity");
    infinite.then_some(if negative { f64::NEG_INFINITY } else { f64::INFINITY })
}

/// Is `value`, written with as many digits as the text has, that same text? Then nothing was lost.
fn exact(number: &Number, value: f64) -> bool {
    let (digits, count, _) = number.significant();
    if count == 0 {
        return value == 0.0;
    }
    if value == 0.0 {
        return false;
    }
    if count <= 15 && value.is_normal() {
        return true;
    }
    if count > 800 {
        return false; // no double has more
    }
    let shown = format!("{:.*e}", count - 1, value.abs());
    let shown = shown.bytes().take_while(|c| *c != b'e').filter(u8::is_ascii_digit);
    shown.eq(digits)
}

pub fn decimal(b: &[u8], precision: u8, scale: i8) -> Result<i128, Bad> {
    let number = Number::parse(b).ok_or(NOT_NUMBER)?;
    let (digits, count, point) = number.significant();
    if count == 0 {
        return Ok(0);
    }
    let zeros = i64::from(scale) + point - count as i64;
    if zeros < 0 {
        return Err("more decimal places than its type has");
    }
    if point + i64::from(scale) > i64::from(precision) {
        return Err("too large for its type");
    }
    let mut value = digits.fold(0i128, |v, d| v * 10 + i128::from(d - b'0'));
    value *= 10i128.pow(zeros as u32);
    Ok(if number.negative { -value } else { value })
}

/// Days since 1970-01-01 in the calendar used today, extended to all years up to seven digits.
fn days(year: i64, month: u32, day: u32) -> Option<i64> {
    let leap = || year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
    let length = match month {
        4 | 6 | 9 | 11 => 30,
        2 if leap() => 29,
        2 => 28,
        1..=12 => 31,
        _ => return None,
    };
    if day == 0 || day > length {
        return None;
    }
    // Years start in March here, so that the leap day comes last. The calendar repeats every 400
    // years, so counting from far back changes nothing and leaves only positive numbers, which
    // divide faster.
    const BACK: i64 = 10_000_000;
    let y = (year + BACK - i64::from(month <= 2)) as u64;
    let of_year = (153 * ((month + 9) % 12) + 2) / 5 + day - 1;
    let total = y * 365 + y / 4 - y / 100 + y / 400 + u64::from(of_year);
    Some(total as i64 - (BACK / 400 * 146_097 + 719_468))
}

/// The opposite of [`days`].
pub fn civil(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let of_era = z.rem_euclid(146_097);
    let y = (of_era - of_era / 1460 + of_era / 36_524 - of_era / 146_096) / 365;
    let of_year = of_era - (365 * y + y / 4 - y / 100);
    let m = (5 * of_year + 2) / 153;
    let day = (of_year - (153 * m + 2) / 5 + 1) as u32;
    let month = if m < 10 { m + 3 } else { m - 9 } as u32;
    (y + era * 400 + i64::from(month <= 2), month, day)
}

fn number(b: &[u8]) -> Option<u32> {
    b.iter().try_fold(0u32, |v, c| {
        let d = c.wrapping_sub(b'0');
        (d <= 9).then(|| v * 10 + u32::from(d))
    })
}

const NOT_DATE: Bad = "not a date like 2024-12-31";

#[inline]
fn date_days(b: &[u8]) -> Option<i64> {
    // Years beyond four digits, or before 0000, carry a sign, as ISO 8601 asks for.
    let (sign, b) = match b {
        [b'+', rest @ ..] => (1, rest),
        [b'-', rest @ ..] => (-1, rest),
        _ if b.len() == 10 => (1, b),
        _ => return None,
    };
    let (year, rest) = b.split_at_checked(b.len().checked_sub(6)?)?;
    let [b'-', m1, m2, b'-', d1, d2] = rest else { return None };
    if !(4..=7).contains(&year.len()) {
        return None;
    }
    days(sign * i64::from(number(year)?), number(&[*m1, *m2])?, number(&[*d1, *d2])?)
}

pub fn date(b: &[u8]) -> Result<i32, Bad> {
    date_days(b).and_then(|d| i32::try_from(d).ok()).ok_or(NOT_DATE)
}

const NOT_TIME: Bad = "not a time like 23:59:59.123456";
const TOO_FINE: Bad = "finer than microseconds";

fn time(b: &[u8]) -> Result<i64, Bad> {
    let [h1, h2, b':', m1, m2, rest @ ..] = b else { return Err(NOT_TIME) };
    let two = |a: &u8, b: &u8| number(&[*a, *b]).ok_or(NOT_TIME);
    let (hour, minute) = (two(h1, h2)?, two(m1, m2)?);
    let (second, rest) = match rest {
        [b':', s1, s2, rest @ ..] => (two(s1, s2)?, rest),
        [] => (0, rest),
        _ => return Err(NOT_TIME),
    };
    let micros = match rest {
        [] => 0,
        [b'.', part @ ..] if !part.is_empty() && part.iter().all(u8::is_ascii_digit) => {
            let (kept, lost) = part.split_at(part.len().min(6));
            if lost.iter().any(|d| *d != b'0') {
                return Err(TOO_FINE);
            }
            number(kept).ok_or(NOT_TIME)? * 10u32.pow(6 - kept.len() as u32)
        }
        _ => return Err(NOT_TIME),
    };
    let total = (i64::from(hour) * 3600 + i64::from(minute) * 60 + i64::from(second)) * 1_000_000
        + i64::from(micros);
    if minute > 59 || second > 59 || total > DAY {
        return Err(NOT_TIME);
    }
    Ok(total)
}

/// Splits a UTC offset off the end, in seconds.
fn offset(b: &[u8]) -> (&[u8], Option<i64>) {
    if let [rest @ .., b'Z'] = b {
        return (rest.trim_ascii_end(), Some(0));
    }
    // After the time's first colon, so that the date's dashes are not taken for a sign.
    let Some(at) = b.iter().rposition(|c| matches!(c, b'+' | b'-')) else { return (b, None) };
    let (rest, zone) = b.split_at(at);
    if !rest.contains(&b':') {
        return (b, None);
    }
    let (hours, minutes) = match &zone[1..] {
        [a, b] => (number(&[*a, *b]), Some(0)),
        [a, b, b':', c, d] | [a, b, c, d] => (number(&[*a, *b]), number(&[*c, *d])),
        _ => (None, None),
    };
    match (hours, minutes) {
        (Some(h @ 0..=15), Some(m @ 0..=59)) => {
            let seconds = i64::from(h) * 3600 + i64::from(m) * 60;
            (rest.trim_ascii_end(), Some(if zone[0] == b'-' { -seconds } else { seconds }))
        }
        _ => (b, None),
    }
}

pub fn timestamp(b: &[u8], utc: bool, strict: bool) -> Result<i64, Bad> {
    const NOT: Bad = "not a timestamp like 2024-12-31 23:59:59";
    let (b, zone) = offset(b);
    match (utc, zone) {
        (true, None) => return Err("not a timestamp with a time zone, like 2024-12-31T23:59:59Z"),
        (false, Some(_)) => return Err("a time zone, which a timestamp without one would lose"),
        _ => {}
    }
    let day_end = b.iter().position(|c| matches!(c, b'T' | b' ')).unwrap_or(b.len());
    let (day, clock) = b.split_at(day_end);
    let day = date_days(day).ok_or(NOT)?;
    let clock = match clock {
        [_, clock @ ..] => match time(clock) {
            Ok(DAY) | Err(NOT_TIME) => return Err(NOT),
            other => other?,
        },
        [] if !strict => 0,
        [] => return Err(NOT),
    };
    // Together, as the first day that fits begins before the first moment that does.
    let micros = i128::from(day) * i128::from(DAY) + i128::from(clock)
        - i128::from(zone.unwrap_or(0)) * 1_000_000;
    i64::try_from(micros).map_err(|_| NOT)
}

fn nibble(c: u8) -> Option<u8> {
    char::from(c).to_digit(16).map(|d| d as u8)
}

/// `\x` and two hexadecimal digits for each byte, as Postgres writes it.
fn unhex(b: &[u8], out: &mut Vec<u8>) -> Result<(), Bad> {
    const NOT: Bad = "not binary data like \\x00ff";
    out.clear();
    let (pairs, rest) = b.strip_prefix(b"\\x").ok_or(NOT)?.as_chunks::<2>();
    for [a, b] in pairs {
        out.push(nibble(*a).ok_or(NOT)? << 4 | nibble(*b).ok_or(NOT)?);
    }
    if rest.is_empty() {
        Ok(())
    } else {
        Err(NOT)
    }
}

fn uuid(b: &[u8]) -> Result<[u8; 16], Bad> {
    let mut out = [0; 16];
    let mut n = 0;
    let dashed = b.len() == 36 && [8, 13, 18, 23].iter().all(|i| b[*i] == b'-');
    if dashed || b.len() == 32 {
        for c in b.iter().enumerate().filter(|(i, _)| !dashed || ![8, 13, 18, 23].contains(i)) {
            let Some(d) = nibble(*c.1) else { return Err("not a UUID") };
            out[n / 2] = out[n / 2] << 4 | d;
            n += 1;
        }
        return Ok(out);
    }
    Err("not a UUID")
}

/// What fits every text of a sample. Starts with everything and only ever shrinks.
#[derive(Debug, Clone)]
pub struct TextGuess {
    fits: u8,
    any: bool,
    /// A plain number, not just NaN.
    number: bool,
    /// Fewest and most decimal places.
    places: (usize, usize),
    /// Something like 1.10, which a double writes as 1.1.
    trailing_zero: bool,
}

const BOOL: u8 = 1;
const INT: u8 = 2;
const FLOAT: u8 = 4;
const DATE: u8 = 8;
const NAIVE: u8 = 16;
const ZONED: u8 = 32;

impl Default for TextGuess {
    fn default() -> Self {
        let fits = BOOL | INT | FLOAT | DATE | NAIVE | ZONED;
        Self { fits, any: false, number: false, places: (usize::MAX, 0), trailing_zero: false }
    }
}

impl TextGuess {
    /// Only dates and times will do, as numbers were not written as text by accident.
    pub fn dates() -> Self {
        Self { fits: DATE | NAIVE | ZONED, ..Self::default() }
    }

    /// What fits the values of both.
    pub fn join(&mut self, other: &Self) {
        self.fits &= other.fits;
        self.any |= other.any;
        self.number |= other.number;
        self.places = (self.places.0.min(other.places.0), self.places.1.max(other.places.1));
        self.trailing_zero |= other.trailing_zero;
    }

    pub fn add(&mut self, b: &[u8]) {
        self.any = true;
        if self.fits == 0 {
            return;
        }
        let mut fits = 0;
        if self.fits & BOOL != 0 && boolean(b, true).is_ok() {
            fits |= BOOL;
        }
        if self.fits & INT != 0 && integer(b, true).is_ok() {
            fits |= INT;
        }
        if self.fits & FLOAT != 0 && float(b, true).is_ok() {
            fits |= FLOAT;
            if let Some(n) = Number::parse(b) {
                self.number = true;
                let places = n.part.len();
                self.places = (self.places.0.min(places), self.places.1.max(places));
                self.trailing_zero |= n.part.ends_with(b"0") && n.part != b"0";
            }
        }
        if self.fits & DATE != 0 && b.len() == 10 && date(b).is_ok() {
            fits |= DATE;
        }
        // Four digits for the year, as signs mean something else in most files.
        let plain = b.first().is_some_and(u8::is_ascii_digit);
        if self.fits & NAIVE != 0 && plain && timestamp(b, false, true).is_ok() {
            fits |= NAIVE;
        }
        if self.fits & ZONED != 0 && plain && timestamp(b, true, true).is_ok() {
            fits |= ZONED;
        }
        self.fits &= fits;
    }

    pub fn ty(&self) -> ColumnType {
        let has = |kind| self.any && self.fits & kind != 0;
        // 1.9, 1.10 and 1.11 are versions. 0.90, 1.10 and 1.11 are amounts.
        let versions = self.trailing_zero && self.places.0 != self.places.1;
        if has(BOOL) {
            ColumnType::Bool
        } else if has(INT) {
            ColumnType::Int64
        } else if has(FLOAT) && self.number && !versions {
            ColumnType::Float64
        } else if has(DATE) {
            ColumnType::Date
        } else if has(NAIVE) {
            ColumnType::Timestamp { utc: false }
        } else if has(ZONED) {
            ColumnType::Timestamp { utc: true }
        } else {
            ColumnType::Text
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn days_are_the_opposite_of_civil_in_every_year() {
        assert_eq!(days(1970, 1, 1), Some(0));
        assert_eq!(days(2000, 2, 29), Some(11_016));
        assert_eq!(days(-1, 12, 31), Some(-719_529));
        for wrong in [(1900, 2, 29), (2023, 2, 29), (2024, 4, 31), (2024, 13, 1), (2024, 1, 0)] {
            assert_eq!(days(wrong.0, wrong.1, wrong.2), None);
        }
        // Whole cycles of 400 years, at both ends and in the middle, and then one day a decade.
        let near = [-9_999_999, -400, 1600, 9_999_600].map(|y| days(y, 3, 1).unwrap());
        let near = near.into_iter().flat_map(|d| d..d + 146_097);
        for day in near.chain((-3_600_000_000..3_600_000_000).step_by(3659)) {
            let (year, month, of_month) = civil(day);
            if year.abs() <= 9_999_999 {
                assert_eq!(days(year, month, of_month), Some(day), "{year}-{month}-{of_month}");
            }
        }
    }
}
