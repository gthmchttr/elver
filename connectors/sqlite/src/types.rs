//! SQLite's types belong to values, not columns. A column's Elver type comes from how it is
//! declared, and every value is then checked against that type. This module holds both rules, and
//! the text forms of what SQLite has no type for.

use elver_sdk::protocol::ColumnType as T;
use rusqlite::types::{Value as Sql, ValueRef};
use std::cmp::Ordering;

const DAY: i64 = 86_400_000_000;

/// The type of a column in `CREATE TABLE`. [`of`] reads it back. Decimals, numbers of any size,
/// UUIDs and JSON are declared as `..._TEXT`: any other name would let SQLite turn them into
/// floating point numbers.
pub fn name(ty: &T) -> String {
    match ty {
        T::Bool => "BOOLEAN",
        T::Int16 => "SMALLINT",
        T::Int32 => "INT4",
        T::Int64 => "INTEGER",
        T::Float32 => "FLOAT4",
        T::Float64 => "DOUBLE",
        T::Decimal { precision, scale } => return format!("DECIMAL_TEXT({precision},{scale})"),
        T::NumericText => "NUMERIC_TEXT",
        T::Text => "TEXT",
        T::Binary => "BLOB",
        T::Date => "DATE",
        T::Time => "TIME",
        T::Timestamp { utc: false } => "DATETIME",
        T::Timestamp { utc: true } => "TIMESTAMPTZ",
        T::Uuid => "UUID_TEXT",
        T::Json => "JSON_TEXT",
    }
    .into()
}

/// The upper-case words of a declared type, and what is in its parentheses.
fn words(declared: &str) -> (String, Option<&str>) {
    let (name, rest) = match declared.split_once('(') {
        Some((name, rest)) => (name, rest.split_once(')')),
        None => (declared, None),
    };
    let mut all = name.to_ascii_uppercase();
    if let Some((_, after)) = rest {
        all = format!("{all} {}", after.to_ascii_uppercase());
    }
    let all = all.split_whitespace().collect::<Vec<_>>().join(" ");
    (all, rest.map(|(arguments, _)| arguments))
}

/// What SQLite converts stored values to, by its own rules for declared types.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Affinity {
    Integer,
    Text,
    Blob,
    Real,
    Numeric,
}

pub fn affinity(declared: &str) -> Affinity {
    let d = declared.to_ascii_uppercase();
    let has = |w: &str| d.contains(w);
    if has("INT") {
        Affinity::Integer
    } else if has("CHAR") || has("CLOB") || has("TEXT") {
        Affinity::Text
    } else if has("BLOB") || d.trim().is_empty() {
        Affinity::Blob
    } else if has("REAL") || has("FLOA") || has("DOUB") {
        Affinity::Real
    } else {
        Affinity::Numeric
    }
}

/// The type a declaration stands for. `None` if it says nothing, so the values must be looked at.
pub fn of(declared: &str) -> Option<T> {
    let (words, arguments) = words(declared);
    let decimal = || {
        let Some(arguments) = arguments else { return T::NumericText };
        let mut parts = arguments.split(',').map(|a| a.trim().parse::<i16>().ok());
        match (parts.next().flatten(), parts.next().unwrap_or(Some(0))) {
            (Some(p @ 1..=38), Some(s @ -38..=38)) => {
                T::Decimal { precision: p as u8, scale: s as i8 }
            }
            // More digits than a decimal holds.
            _ => T::NumericText,
        }
    };
    Some(match words.as_str() {
        "BOOLEAN" | "BOOL" => T::Bool,
        "SMALLINT" | "INT2" | "TINYINT" => T::Int16,
        "INT4" | "MEDIUMINT" => T::Int32,
        "REAL" | "DOUBLE" | "DOUBLE PRECISION" | "FLOAT" | "FLOAT8" => T::Float64,
        "FLOAT4" => T::Float32,
        "DECIMAL" | "NUMERIC" | "DECIMAL_TEXT" => decimal(),
        "NUMERIC_TEXT" => T::NumericText,
        "DATE" => T::Date,
        "TIME" => T::Time,
        "DATETIME" | "TIMESTAMP" | "TIMESTAMP WITHOUT TIME ZONE" => T::Timestamp { utc: false },
        "TIMESTAMPTZ" | "TIMESTAMP WITH TIME ZONE" => T::Timestamp { utc: true },
        "UUID" | "UUID_TEXT" | "GUID" => T::Uuid,
        "JSON" | "JSONB" | "JSON_TEXT" => T::Json,
        "BLOB" | "BINARY" | "VARBINARY" => T::Binary,
        "" | "ANY" => return None,
        // Contain "INT", but hold something else.
        w if w.contains("INTERVAL") || w.contains("POINT") => return None,
        _ => match affinity(declared) {
            Affinity::Integer => T::Int64,
            Affinity::Text => T::Text,
            Affinity::Real => T::Float64,
            Affinity::Blob => T::Binary,
            // A name such as STRING or NUMBER says nothing certain.
            Affinity::Numeric => return None,
        },
    })
}

/// How dates and times are stored.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Form {
    /// ISO 8601 text without a zone.
    #[default]
    Local,
    /// ISO 8601 text, in UTC unless it names an offset.
    Utc,
    UnixSeconds,
    UnixMillis,
    UnixMicros,
    JulianDay,
}

impl Form {
    const ALL: [Self; 6] = [
        Self::Local,
        Self::Utc,
        Self::UnixSeconds,
        Self::UnixMillis,
        Self::UnixMicros,
        Self::JulianDay,
    ];

    pub fn code(self) -> i64 {
        self as i64
    }

    pub fn from_code(code: i64) -> Option<Self> {
        Self::ALL.get(usize::try_from(code).ok()?).copied()
    }
}

/// A type given in the `types` setting.
pub fn named(text: &str) -> Option<(T, Form)> {
    let utc = T::Timestamp { utc: true };
    let number = |form| Some((utc.clone(), form));
    let ty = match text.trim().to_ascii_lowercase().as_str() {
        "unix_seconds" => return number(Form::UnixSeconds),
        "unix_millis" => return number(Form::UnixMillis),
        "unix_micros" => return number(Form::UnixMicros),
        "julian_day" => return number(Form::JulianDay),
        "bool" => T::Bool,
        "int16" => T::Int16,
        "int32" => T::Int32,
        "int64" => T::Int64,
        "float32" => T::Float32,
        "float64" => T::Float64,
        "numeric" => T::NumericText,
        "text" => T::Text,
        "binary" => T::Binary,
        "date" => T::Date,
        "time" => T::Time,
        "timestamp" => T::Timestamp { utc: false },
        "timestamptz" => utc.clone(),
        "uuid" => T::Uuid,
        "json" => T::Json,
        other if other.starts_with("decimal(") => match of(other)? {
            ty @ T::Decimal { .. } => ty,
            _ => return None,
        },
        _ => return None,
    };
    let form = if ty == utc { Form::Utc } else { Form::Local };
    Some((ty, form))
}

// Exact decimals.

/// `[-]digits[.digits]`, split into sign, whole and fraction without the zeros that say nothing.
fn parts(text: &str) -> Option<(bool, &str, &str)> {
    let (negative, digits) = match text.strip_prefix('-') {
        Some(digits) => (true, digits),
        None => (false, text.strip_prefix('+').unwrap_or(text)),
    };
    let (whole, fraction) = match digits.split_once('.') {
        Some((w, f)) if !f.is_empty() => (w, f),
        Some(_) => return None,
        None => (digits, ""),
    };
    let numbers = |s: &str| s.bytes().all(|b| b.is_ascii_digit());
    if whole.is_empty() || !numbers(whole) || !numbers(fraction) {
        return None;
    }
    let (whole, fraction) = (whole.trim_start_matches('0'), fraction.trim_end_matches('0'));
    let zero = whole.is_empty() && fraction.is_empty();
    Some((negative && !zero, whole, fraction))
}

pub fn is_decimal(text: &str) -> bool {
    parts(text).is_some()
}

/// Numbers in order of value. Anything else comes after them, by its bytes.
pub fn decimal_order(a: &str, b: &str) -> Ordering {
    match (parts(a), parts(b)) {
        (Some((na, wa, fa)), Some((nb, wb, fb))) => {
            let size = (wa.len(), wa, fa).cmp(&(wb.len(), wb, fb));
            match (na, nb) {
                (false, false) => size,
                (true, true) => size.reverse(),
                (true, false) => Ordering::Less,
                (false, true) => Ordering::Greater,
            }
        }
        (Some(_), None) => Ordering::Less,
        (None, Some(_)) => Ordering::Greater,
        (None, None) => a.cmp(b),
    }
}

/// The unscaled value, if the text is a number with no more digits than the type has.
pub fn parse_decimal(text: &str, precision: u8, scale: i8) -> Option<i128> {
    let (negative, whole, fraction) = parts(text)?;
    let digits = if scale >= 0 {
        let zeros = (scale as usize).checked_sub(fraction.len())?;
        format!("{whole}{fraction}{}", "0".repeat(zeros))
    } else {
        // A negative scale counts whole tens, which must be all zero.
        let cut = whole.len().checked_sub(usize::from(scale.unsigned_abs()));
        match cut {
            _ if !fraction.is_empty() => return None,
            Some(cut) if whole[cut..].bytes().all(|b| b == b'0') => whole[..cut].into(),
            None if whole.is_empty() => String::new(),
            _ => return None,
        }
    };
    let digits = digits.trim_start_matches('0');
    if digits.len() > usize::from(precision) {
        return None;
    }
    let value: i128 = if digits.is_empty() { 0 } else { digits.parse().ok()? };
    Some(if negative { -value } else { value })
}

/// The unscaled value of a number with few digits, which is most of them, without writing it out.
/// `None` also for numbers that only the text can decide.
pub fn short_decimal(value: f64, precision: u8, scale: i8) -> Option<i128> {
    // Up to here there is one number of this scale for each float.
    const EXACT: f64 = 1e15;
    let power = 10f64.powi(i32::from(scale.clamp(0, 15)));
    let unscaled = (value * power).round();
    let kept = scale <= 15 && unscaled.abs() < EXACT && unscaled / power == value;
    let unscaled = unscaled as i128;
    (kept && unscaled.unsigned_abs() < 10u128.pow(precision.into())).then_some(unscaled)
}

// Values are written digit by digit: `write!` was a quarter of the writing thread's work.

/// Appends a number with at least `width` digits.
fn push_digits(out: &mut String, mut value: u128, width: usize) {
    let mut digits = [b'0'; 40];
    let mut at = digits.len();
    // Dividing 64 bits is much faster than 128.
    while value > u128::from(u64::MAX) {
        at -= 1;
        digits[at] = b'0' + (value % 10) as u8;
        value /= 10;
    }
    let mut value = value as u64;
    while value > 0 {
        at -= 1;
        digits[at] = b'0' + (value % 10) as u8;
        value /= 10;
    }
    let at = at.min(digits.len().saturating_sub(width));
    // Digits are ASCII.
    out.push_str(std::str::from_utf8(&digits[at..]).unwrap_or_default());
}

pub fn write_decimal(out: &mut String, unscaled: i128, scale: i8) {
    if unscaled < 0 {
        out.push('-');
    }
    let magnitude = unscaled.unsigned_abs();
    let places = usize::from(scale.unsigned_abs());
    if scale <= 0 {
        push_digits(out, magnitude, 1);
        if unscaled != 0 {
            out.extend(std::iter::repeat_n('0', places));
        }
        return;
    }
    push_digits(out, magnitude, places + 1);
    out.insert(out.len() - places, '.');
}

/// Would a column that stores numbers keep exactly this number? It keeps 64-bit integers, and
/// floating point numbers that give back 15 significant digits.
pub fn number_keeps(text: &str) -> bool {
    let Some((_, whole, fraction)) = parts(text) else { return false };
    if fraction.is_empty() && text.parse::<i64>().is_ok() {
        return true;
    }
    let digits = format!("{whole}{fraction}");
    digits.trim_matches('0').len() <= 15 && whole.len() <= 300 && fraction.len() <= 300
}

/// Would a column that stores numbers leave this text as it is? SQLite turns text that looks like
/// a number into one.
pub fn text_keeps(text: &str) -> bool {
    let trimmed = text.trim_matches(|c: char| c.is_ascii_whitespace() || c == '\x0b');
    let numeric =
        trimmed.bytes().all(|b| b"0123456789+-.eE".contains(&b)) && trimmed.parse::<f64>().is_ok();
    !numeric || text.parse::<i64>().is_ok_and(|n| n.to_string() == text)
}

/// Text as this connector writes values of a type, so that equal values are the same text.
/// Anything it cannot read, and anything that is not text, stays as it is.
pub fn canonical(value: ValueRef, ty: &T) -> Sql {
    let written = |text: &str| -> Option<String> {
        let mut out = String::new();
        match *ty {
            T::Decimal { precision, scale } => {
                write_decimal(&mut out, parse_decimal(text, precision, scale)?, scale)
            }
            T::Date => write_date(&mut out, parse_date(text)?.into()).then_some(())?,
            T::Time => write_time(&mut out, parse_time(text)?),
            T::Timestamp { utc } => {
                let (micros, offset) = parse_timestamp(text)?;
                (utc || offset.is_none()).then_some(())?;
                write_timestamp(&mut out, micros, utc).then_some(())?;
            }
            T::Uuid => out = text.to_ascii_lowercase(),
            _ => return None,
        }
        Some(out)
    };
    let text = match value {
        ValueRef::Text(_) => value.as_str().ok().and_then(written),
        _ => None,
    };
    // Text that is not UTF-8 has no `Value`, so it counts as unlike itself.
    text.map_or_else(|| Sql::try_from(value).unwrap_or(Sql::Null), Sql::Text)
}

// Dates and times.

/// Days since 1970-01-01, after Howard Hinnant's `days_from_civil`.
fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let year = if month <= 2 { year - 1 } else { year };
    let era = year.div_euclid(400);
    let of_era = year - era * 400;
    let of_year = (153 * ((month + 9) % 12) + 2) / 5 + day - 1;
    era * 146_097 + of_era * 365 + of_era / 4 - of_era / 100 + of_year - 719_468
}

fn civil_from_days(days: i64) -> (i64, i64, i64) {
    let days = days + 719_468;
    let era = days.div_euclid(146_097);
    let of_era = days - era * 146_097;
    let year_of_era = (of_era - of_era / 1460 + of_era / 36_524 - of_era / 146_096) / 365;
    let of_year = of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let shifted = (5 * of_year + 2) / 153;
    let day = of_year - (153 * shifted + 2) / 5 + 1;
    let month = if shifted < 10 { shifted + 3 } else { shifted - 9 };
    (year_of_era + era * 400 + i64::from(month <= 2), month, day)
}

fn digits(text: &[u8]) -> Option<i64> {
    text.iter().try_fold(0, |n, b| b.is_ascii_digit().then(|| n * 10 + i64::from(b - b'0')))
}

/// Exactly `YYYY-MM-DD`, so that dates also sort as text.
pub fn parse_date(text: &str) -> Option<i32> {
    let b = text.as_bytes();
    if b.len() != 10 || b[4] != b'-' || b[7] != b'-' {
        return None;
    }
    let (y, m, d) = (digits(&b[..4])?, digits(&b[5..7])?, digits(&b[8..])?);
    let days = days_from_civil(y, m, d);
    (civil_from_days(days) == (y, m, d)).then_some(days as i32)
}

/// `false` if the year does not have four digits, which could not be read back.
pub fn write_date(out: &mut String, days: i64) -> bool {
    let (year, month, day) = civil_from_days(days);
    if !(0..=9999).contains(&year) {
        return false;
    }
    // Dates are most of what is written here, so all ten bytes at once.
    let digit = |v: i64| b'0' + (v % 10) as u8;
    let text = [
        digit(year / 1000),
        digit(year / 100),
        digit(year / 10),
        digit(year),
        b'-',
        digit(month / 10),
        digit(month),
        b'-',
        digit(day / 10),
        digit(day),
    ];
    out.push_str(std::str::from_utf8(&text).unwrap_or_default());
    true
}

/// `HH:MM[:SS[.ffffff]]` as microseconds of the day.
pub fn parse_time(text: &str) -> Option<i64> {
    let b = text.as_bytes();
    if b.len() < 5 || b[2] != b':' {
        return None;
    }
    let (hour, minute) = (digits(&b[..2])?, digits(&b[3..5])?);
    let (second, fraction) = match &b[5..] {
        [] => (0, 0),
        [b':', a, z, rest @ ..] => {
            let fraction = match rest {
                [] => 0,
                [b'.', more @ ..] if !more.is_empty() => {
                    // Zeros beyond microseconds say nothing; anything else would be lost.
                    let (kept, lost) = more.split_at(more.len().min(6));
                    if lost.iter().any(|b| *b != b'0') {
                        return None;
                    }
                    digits(kept)? * 10_i64.pow(6 - kept.len() as u32)
                }
                _ => return None,
            };
            (digits(&[*a, *z])?, fraction)
        }
        _ => return None,
    };
    (hour < 24 && minute < 60 && second < 60)
        .then(|| (hour * 3600 + minute * 60 + second) * 1_000_000 + fraction)
}

pub fn write_time(out: &mut String, micros: i64) {
    let (seconds, fraction) = (micros / 1_000_000, micros % 1_000_000);
    push_digits(out, (seconds / 3600) as u128, 2);
    for part in [seconds / 60 % 60, seconds % 60] {
        out.push(':');
        push_digits(out, part as u128, 2);
    }
    if fraction != 0 {
        out.push('.');
        push_digits(out, fraction as u128, 6);
    }
}

/// Microseconds since 1970 of `YYYY-MM-DD[ T]HH:MM[:SS[.f]]`, and the offset if it names one.
pub fn parse_timestamp(text: &str) -> Option<(i64, Option<i64>)> {
    let date = parse_date(text.get(..10)?)?;
    let rest = text.get(10..)?;
    let rest = rest.strip_prefix(' ').or_else(|| rest.strip_prefix('T'))?;
    let zone_at = rest.find(['Z', '+', '-']);
    let (time, zone) = rest.split_at(zone_at.unwrap_or(rest.len()));
    let offset = match zone.as_bytes() {
        [] => None,
        [b'Z'] => Some(0),
        [sign @ (b'+' | b'-'), h1, h2, b':', m1, m2] => {
            let (h, m) = (digits(&[*h1, *h2])?, digits(&[*m1, *m2])?);
            let by = (h * 3600 + m * 60) * 1_000_000;
            (h < 24 && m < 60).then_some(Some(if *sign == b'-' { -by } else { by }))?
        }
        _ => return None,
    };
    let time = parse_time(time.strip_suffix(' ').unwrap_or(time))?;
    Some((i64::from(date) * DAY + time - offset.unwrap_or(0), offset))
}

pub fn write_timestamp(out: &mut String, micros: i64, utc: bool) -> bool {
    if !write_date(out, micros.div_euclid(DAY)) {
        return false;
    }
    out.push(' ');
    write_time(out, micros.rem_euclid(DAY));
    if utc {
        out.push_str("+00:00");
    }
    true
}

/// A stored value as microseconds, or `None` if it is not one of this form.
pub fn micros(value: ValueRef, form: Form) -> Option<i64> {
    let scaled = |unit: i64| match value {
        ValueRef::Integer(v) => v.checked_mul(unit),
        ValueRef::Real(v) => {
            let micros = (v * unit as f64).round();
            // Refuses what microseconds cannot tell apart from the stored number.
            (micros.abs() < 9e18 && micros / unit as f64 == v).then_some(micros as i64)
        }
        _ => None,
    };
    match form {
        Form::Local | Form::Utc => {
            let (micros, offset) = parse_timestamp(value.as_str().ok()?)?;
            (form == Form::Utc || offset.is_none()).then_some(micros)
        }
        Form::UnixSeconds => scaled(1_000_000),
        Form::UnixMillis => scaled(1_000),
        Form::UnixMicros => scaled(1),
        Form::JulianDay => {
            let day = match value {
                ValueRef::Integer(v) => v as f64,
                ValueRef::Real(v) => v,
                _ => return None,
            };
            // To the millisecond, as SQLite's own date functions do.
            let millis = ((day - 2_440_587.5) * 86_400_000.0).round();
            (millis.abs() < 9e15).then_some(millis as i64 * 1000)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn digits_are_written_as_format_writes_them() {
        let large = i128::from(u64::MAX);
        let ends = [0, 1, -1, 9, 10, -100, large - 1, large, large + 1, i128::MAX, i128::MIN + 1];
        for v in ends.into_iter().chain((0..2000).map(|i| (i - 1000) * 7919)) {
            for width in [1usize, 2, 4, 20, 39] {
                let mut out = String::new();
                push_digits(&mut out, v.unsigned_abs(), width);
                assert_eq!(out, format!("{:0width$}", v.unsigned_abs()));
            }
        }
    }

    #[test]
    fn reals_read_as_the_decimal_their_shortest_text_says() {
        let odd = [0.0, -0.0, 0.1 + 0.2, 1e15, 1e-7, f64::INFINITY, f64::NAN, -99.995];
        let many = (-200_000i64..200_000).map(|i| i as f64 * 0.01 + (i % 7) as f64 * 0.001);
        for v in odd.into_iter().chain(many) {
            for (precision, scale) in [(10, 2), (4, 2), (38, 10), (20, 0)] {
                let text = parse_decimal(&v.to_string(), precision, scale);
                let short = short_decimal(v, precision, scale);
                assert!(short.is_none() || short == text, "{v} ({precision},{scale})");
            }
        }
        assert_eq!(short_decimal(12.5, 10, 2), Some(1250));
        assert_eq!(short_decimal(1.005, 10, 2), None);
    }

    #[test]
    fn every_type_written_is_read_back_and_keeps_its_values() {
        let types = [
            T::Bool,
            T::Int16,
            T::Int32,
            T::Int64,
            T::Float32,
            T::Float64,
            T::Decimal { precision: 38, scale: 9 },
            T::Decimal { precision: 5, scale: -2 },
            T::NumericText,
            T::Text,
            T::Binary,
            T::Date,
            T::Time,
            T::Timestamp { utc: false },
            T::Timestamp { utc: true },
            T::Uuid,
            T::Json,
        ];
        for ty in types {
            assert_eq!(of(&name(&ty)), Some(ty.clone()), "{}", name(&ty));
        }
        for ty in [T::Decimal { precision: 10, scale: 2 }, T::NumericText, T::Uuid, T::Json] {
            assert_eq!(affinity(&name(&ty)), Affinity::Text, "{ty:?} would become a float");
        }
    }

    #[test]
    fn declarations_from_other_systems_mean_what_they_say() {
        assert_eq!(of("int"), Some(T::Int64));
        assert_eq!(of("UNSIGNED BIG INT"), Some(T::Int64));
        assert_eq!(of("varchar(10)"), Some(T::Text));
        assert_eq!(of("decimal(10, 2)"), Some(T::Decimal { precision: 10, scale: 2 }));
        assert_eq!(of("NUMERIC"), Some(T::NumericText));
        assert_eq!(of("numeric(50,2)"), Some(T::NumericText));
        assert_eq!(of("timestamp(6) with time zone"), Some(T::Timestamp { utc: true }));
        for unknown in ["", "STRING", "INTERVAL", "POINT", "ANY"] {
            assert_eq!(of(unknown), None, "{unknown}");
        }
    }

    #[test]
    fn decimals_are_exact_or_refused() {
        let text = |v, s| {
            let mut out = String::new();
            write_decimal(&mut out, v, s);
            out
        };
        assert_eq!(text(-5, 3), "-0.005");
        assert_eq!(text(12, -2), "1200");
        assert_eq!(text(0, -2), "0");
        for (v, s) in [(-5, 3), (12, -2), (0, 0), (10i128.pow(38) - 1, 9), (100, 2)] {
            assert_eq!(parse_decimal(&text(v, s), 38, s), Some(v));
        }
        assert_eq!(parse_decimal("1.50", 3, 2), Some(150));
        assert_eq!(parse_decimal("1.505", 10, 2), None);
        assert_eq!(parse_decimal("100", 2, 0), None);
        assert_eq!(parse_decimal("1250", 5, -2), None);
        for bad in ["", "1.", ".5", "1e3", "NaN", " 1"] {
            assert_eq!(parse_decimal(bad, 38, 2), None, "{bad:?}");
        }
    }

    #[test]
    fn decimal_text_orders_by_value() {
        let ordered = ["-10", "-9", "-1.51", "-1.5", "-0.5", "0", "0.1", "1.05", "1.5", "9", "10"];
        for pair in ordered.windows(2) {
            assert_eq!(decimal_order(pair[0], pair[1]), Ordering::Less, "{pair:?}");
            assert_eq!(decimal_order(pair[1], pair[0]), Ordering::Greater, "{pair:?}");
        }
        assert_eq!(decimal_order("1.50", "1.5"), Ordering::Equal);
    }

    #[test]
    fn numeric_columns_are_known_to_change_what_they_cannot_keep() {
        assert!(number_keeps("123456789012.345"));
        assert!(number_keeps("9223372036854775807"));
        assert!(!number_keeps("9223372036854775808.5"));
        assert!(!number_keeps("0.1234567890123456"));
        for kept in ["123", "-1", "a1", "1a", "", "2001-02-03", "inf", "nan", "0x10"] {
            assert!(text_keeps(kept), "{kept}");
        }
        for changed in ["0123", "1.50", " 1", "1e3", "+1", "-0"] {
            assert!(!text_keeps(changed), "{changed}");
        }
    }

    #[test]
    fn dates_and_times_round_trip_at_the_edges() {
        for days in [0, -1, -25_567, -719_162, 2_932_896] {
            let mut out = String::new();
            assert!(write_date(&mut out, days));
            assert_eq!(parse_date(&out), Some(days as i32), "{out}");
        }
        assert_eq!(parse_date("2001-02-29"), None);
        assert_eq!(parse_date("2001-2-3"), None);
        assert!(!write_date(&mut String::new(), 2_932_897));
        for micros in [0, -1, 1_500_000, -62_135_596_800_000_000, 253_402_300_799_999_999] {
            for utc in [false, true] {
                let mut out = String::new();
                assert!(write_timestamp(&mut out, micros, utc));
                let expected = Some((micros, utc.then_some(0)));
                assert_eq!(parse_timestamp(&out), expected, "{out}");
            }
        }
        let hour = 3_600_000_000;
        assert_eq!(parse_timestamp("1970-01-01T01:00+01:00"), Some((0, Some(hour))));
        assert_eq!(parse_timestamp("1970-01-01 00:00:00Z"), Some((0, Some(0))));
        assert_eq!(parse_timestamp("1970-01-01 00:00:00.0000001"), None);
        assert_eq!(parse_timestamp("1970-01-01"), None);
        assert_eq!(parse_time("24:00:00"), None);
    }

    #[test]
    fn numbers_become_times_only_when_nothing_is_lost() {
        assert_eq!(micros(ValueRef::Integer(2), Form::UnixSeconds), Some(2_000_000));
        assert_eq!(micros(ValueRef::Real(1.5), Form::UnixSeconds), Some(1_500_000));
        assert_eq!(micros(ValueRef::Real(1e-9), Form::UnixSeconds), None);
        assert_eq!(micros(ValueRef::Integer(i64::MAX), Form::UnixMillis), None);
        assert_eq!(micros(ValueRef::Real(2_440_588.0), Form::JulianDay), Some(DAY / 2));
        assert_eq!(micros(ValueRef::Text(b"2001"), Form::UnixSeconds), None);
    }
}
