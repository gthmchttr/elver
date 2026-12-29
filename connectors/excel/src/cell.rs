//! One cell of a sheet, what type a column of them has, and how a cell becomes a value.
//!
//! A spreadsheet cell is one of few things: empty, true or false, a number (a double, or a whole
//! number in old `.xls` files), text, a date or time held as a serial number with a format that
//! says so, or an error like `#DIV/0!`. Nothing else in the file says what a column means, so
//! types are worked out from the cells themselves, as in CSV, and a user can set them with
//! `types`. A value that does not fit is a bad row, never rounded, cut or turned into null.

use elver_files::cursor::Key;
use elver_files::source::Guess as GuessTrait;
use elver_files::value::{civil, decimal, Bad, Number, Reader, TextGuess, DAY, NULL_KEY};
use elver_sdk::protocol::ColumnType as T;
use elver_sdk::rows::Column;

/// What a date or time cell is, from its format and value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Date,
    Time,
    Timestamp,
    /// An elapsed time, from a format like `[h]:mm:ss`. It may pass a day.
    Duration,
}

/// A date or time cell: microseconds since 1970 (or since midnight, for a time), and the serial
/// number it came from, for a column the user declared a number.
#[derive(Debug, Clone, Copy)]
pub struct Moment {
    pub micros: i64,
    pub kind: Kind,
    pub serial: f64,
}

#[derive(Debug, Clone)]
pub enum Cell {
    Empty,
    Bool(bool),
    Int(i64),
    Number(f64),
    Text(String),
    Moment(Moment),
    /// Like `#DIV/0!`, as the file spells it.
    Error(String),
    /// A value that cannot be loaded at all, and why. It is kept so that the row can be
    /// rejected with the reason, and so that other columns of the row still load.
    Bad(Bad),
}

impl Cell {
    pub fn is_empty(&self) -> bool {
        matches!(self, Self::Empty)
    }

    /// The plain text of the value, as a `text` column or a saved bad row would have it.
    /// `None` for empty and for a value that cannot be loaded.
    pub fn shown(&self, utc: bool) -> Option<String> {
        Some(match self {
            Self::Empty | Self::Bad(_) => return None,
            Self::Bool(v) => v.to_string(),
            Self::Int(v) => v.to_string(),
            Self::Number(v) => shown_number(*v),
            Self::Text(v) => v.clone(),
            Self::Moment(m) => shown_moment(m, utc),
            Self::Error(v) => v.clone(),
        })
    }

    pub fn json(&self) -> serde_json::Value {
        use serde_json::Value;
        match self {
            Self::Empty | Self::Bad(_) => Value::Null,
            Self::Bool(v) => Value::Bool(*v),
            Self::Int(v) => Value::from(*v),
            Self::Number(v) => serde_json::Number::from_f64(*v).map_or(Value::Null, Value::Number),
            Self::Text(v) | Self::Error(v) => Value::String(v.clone()),
            Self::Moment(m) => Value::String(shown_moment(m, false)),
        }
    }
}

/// A double with the fewest digits that read back to it, without a trailing `.0`: a cell that
/// holds 42 says `42`, as Excel shows it.
pub fn shown_number(v: f64) -> String {
    if v == 0.0 {
        return if v.is_sign_negative() { "-0".into() } else { "0".into() };
    }
    if v.fract() == 0.0 && v.abs() < 1e16 {
        return format!("{}", v as i64);
    }
    let shown = ryu_format(v);
    // 1e+300 cannot be taken for a code, as 1e300 can. This is what the CSV connector writes.
    match shown.split_once('e') {
        Some((digits, e)) if !e.starts_with('-') => format!("{digits}e+{e}"),
        _ => shown,
    }
}

fn ryu_format(v: f64) -> String {
    // The shortest text that reads back to the same double. `Display` for f64 is that, except
    // that it never uses an exponent, which makes very large and small numbers long.
    if (1e-4..1e16).contains(&v.abs()) {
        return v.to_string();
    }
    let shown = format!("{v:e}");
    // Rust writes 1e300 and 1.5e-7; a point is kept so that it reads as a number with one.
    match shown.split_once('e') {
        Some((digits, e)) if !digits.contains('.') => format!("{digits}.0e{e}"),
        _ => shown,
    }
}

/// A number as plain decimal text without an exponent, for `numeric`.
fn plain_number(v: f64) -> String {
    if v == 0.0 {
        return if v.is_sign_negative() { "-0".into() } else { "0".into() };
    }
    let shown = ryu_format(v);
    Number::parse(shown.as_bytes()).map_or(shown.clone(), |n| n.plain())
}

fn two(v: u32) -> String {
    format!("{v:02}")
}

pub fn shown_date(days: i64) -> String {
    let (year, month, day) = civil(days);
    let year =
        if (0..=9999).contains(&year) { format!("{year:04}") } else { format!("{year:+05}") };
    format!("{year}-{}-{}", two(month), two(day))
}

pub fn shown_time(micros: i64) -> String {
    let seconds = micros.div_euclid(1_000_000);
    let part = micros.rem_euclid(1_000_000);
    let mut out = format!(
        "{}:{}:{}",
        two((seconds / 3600) as u32),
        two((seconds / 60 % 60) as u32),
        two((seconds % 60) as u32)
    );
    if part > 0 {
        out += &format!(".{part:06}");
    }
    out
}

fn shown_moment(m: &Moment, utc: bool) -> String {
    match m.kind {
        Kind::Date => shown_date(m.micros.div_euclid(DAY)),
        Kind::Time | Kind::Duration => {
            if m.micros < 0 {
                format!("-{}", shown_time(-m.micros))
            } else {
                shown_time(m.micros)
            }
        }
        Kind::Timestamp => {
            let day = shown_date(m.micros.div_euclid(DAY));
            let time = shown_time(m.micros.rem_euclid(DAY));
            format!("{day}T{time}{}", if utc { "Z" } else { "" })
        }
    }
}

/// Days from 1970-01-01 to 1900-01-01, and to 1904-01-01.
const DAYS_1900: i64 = -25_567;
const DAYS_1904: i64 = -24_107;

/// The last serial Excel holds: 9999-12-31, in each date system.
const MAX_SERIAL_1900: f64 = 2_958_465.0;
const MAX_SERIAL_1904: f64 = 2_957_003.0;

/// A serial number as a date or time. The 1900 system counts a 29 February 1900 that never was:
/// serial 59 is 28 February, 60 is that day, and 61 is 1 March.
pub fn moment(serial: f64, is_1904: bool, duration: bool) -> Result<Moment, Bad> {
    if !serial.is_finite() {
        return Err("a date or time that is not a number");
    }
    if duration {
        let micros = (serial * DAY as f64).round();
        if micros.abs() > i64::MAX as f64 {
            return Err("a duration too long to hold");
        }
        return Ok(Moment { micros: micros as i64, kind: Kind::Duration, serial });
    }
    let max = if is_1904 { MAX_SERIAL_1904 } else { MAX_SERIAL_1900 };
    if serial < 0.0 {
        return Err("a date before the first one Excel holds, which it shows as ####");
    }
    if serial >= max + 1.0 {
        return Err("a date after 9999-12-31, which Excel cannot hold");
    }
    if !is_1904 && (60.0..61.0).contains(&serial) {
        return Err("29 February 1900, a day that never was but Excel counts");
    }
    let whole = serial.floor();
    let mut micros = ((serial - whole) * DAY as f64).round() as i64;
    let mut days = whole as i64;
    if micros >= DAY {
        micros -= DAY;
        days += 1;
    }
    // Serial 1 is 1900-01-01 and serial 0 the day before it, shown as 1900-01-00. From
    // 1 March 1900 on, the day that never was is counted, so one more comes off.
    let epoch = if is_1904 {
        DAYS_1904
    } else if days >= 61 {
        DAYS_1900 - 2
    } else {
        DAYS_1900 - 1
    };
    let date = epoch + days;
    let kind = if days == 0 {
        Kind::Time
    } else if micros == 0 {
        Kind::Date
    } else {
        Kind::Timestamp
    };
    let micros = if kind == Kind::Time { micros } else { date * DAY + micros };
    Ok(Moment { micros, kind, serial })
}

/// The serial number of a date, in the 1900 system that written workbooks use. `None` for a day
/// Excel cannot hold.
pub fn date_serial(days: i64) -> Option<f64> {
    if !(DAYS_1900..=DAYS_1900 + 2_958_464).contains(&days) {
        return None;
    }
    // 1900-01-01 is serial 1; from 1 March 1900 the day that never was is counted too.
    let serial = days - DAYS_1900 + 1 + i64::from(days >= DAYS_1900 + 59);
    Some(serial as f64)
}

/// The serial number of a timestamp, if reading it back gives the same microsecond. A double
/// holds fewer digits the further from 1900 it is, so some times cannot be held exactly.
pub fn timestamp_serial(micros: i64) -> Option<f64> {
    let days = micros.div_euclid(DAY);
    let serial = date_serial(days)? + micros.rem_euclid(DAY) as f64 / DAY as f64;
    match moment(serial, false, false) {
        Ok(back) if back.micros == micros => Some(serial),
        _ => None,
    }
}

/// A date or time as an ODS file spells it, like `2024-01-02T03:04:05` or `2024-01-02`.
pub fn iso_moment(text: &str) -> Result<Moment, Bad> {
    let bad = "a date or time that cannot be read";
    let (date, time) = match text.split_once(['T', ' ']) {
        Some((date, time)) => (Some(date), Some(time)),
        None if text.contains(':') => (None, Some(text)),
        None => (Some(text), None),
    };
    let days = match date {
        Some(date) => {
            let mut parts = date.split('-');
            let (Some(year), Some(month), Some(day), None) =
                (parts.next(), parts.next(), parts.next(), parts.next())
            else {
                return Err(bad);
            };
            let (Ok(year), Ok(month), Ok(day)) =
                (year.parse::<i64>(), month.parse::<u32>(), day.parse::<u32>())
            else {
                return Err(bad);
            };
            days_from_civil(year, month, day).ok_or(bad)?
        }
        None => 0,
    };
    let clock = match time {
        Some(time) => iso_clock(time).ok_or(bad)?,
        None => 0,
    };
    let kind = match (date, time) {
        (Some(_), Some(_)) => Kind::Timestamp,
        (Some(_), None) => Kind::Date,
        _ => Kind::Time,
    };
    let micros = if kind == Kind::Time { clock } else { days * DAY + clock };
    let serial = days as f64 - DAYS_1900 as f64 + 1.0 + clock as f64 / DAY as f64;
    Ok(Moment { micros, kind, serial })
}

fn iso_clock(text: &str) -> Option<i64> {
    let text = text.strip_suffix('Z').unwrap_or(text);
    let (main, part) = match text.split_once('.') {
        Some((main, part)) => (main, Some(part)),
        None => (text, None),
    };
    let mut parts = main.split(':');
    let (hour, minute, second) = (parts.next()?, parts.next()?, parts.next().unwrap_or("0"));
    if parts.next().is_some() {
        return None;
    }
    let (hour, minute, second) =
        (hour.parse::<i64>().ok()?, minute.parse::<i64>().ok()?, second.parse::<i64>().ok()?);
    if !(0..=59).contains(&minute) || !(0..=60).contains(&second) || hour < 0 {
        return None;
    }
    let mut micros = (hour * 3600 + minute * 60 + second) * 1_000_000;
    if let Some(part) = part {
        if part.is_empty() || !part.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        let kept = &part[..part.len().min(6)];
        if part[kept.len()..].bytes().any(|b| b != b'0') {
            return None;
        }
        micros += kept.parse::<i64>().ok()? * 10i64.pow(6 - kept.len() as u32);
    }
    Some(micros)
}

/// A duration as an ODS file spells it, like `PT1H30M` or `P2DT3H`.
pub fn iso_duration(text: &str) -> Result<Moment, Bad> {
    let bad = "a duration that cannot be read";
    let (negative, text) = match text.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, text.strip_prefix('+').unwrap_or(text)),
    };
    let Some(text) = text.strip_prefix('P') else { return Err(bad) };
    let (days, clock) = match text.split_once('T') {
        Some((days, clock)) => (days, Some(clock)),
        None => (text, None),
    };
    let mut micros: i128 = 0;
    if !days.is_empty() {
        // Years and months have no fixed length, so a duration with them cannot be loaded.
        let Some(days) = days.strip_suffix('D') else { return Err(bad) };
        micros += i128::from(days.parse::<i64>().map_err(|_| bad)?) * i128::from(DAY);
    }
    if let Some(clock) = clock {
        let mut rest = clock;
        for (unit, each) in [('H', 3_600_000_000i128), ('M', 60_000_000), ('S', 1_000_000)] {
            if let Some(at) = rest.find(unit) {
                let (value, after) = rest.split_at(at);
                rest = &after[1..];
                let (whole, part) = match value.split_once('.') {
                    Some((whole, part)) => (whole, Some(part)),
                    None => (value, None),
                };
                micros += i128::from(whole.parse::<i64>().map_err(|_| bad)?) * each;
                if let Some(part) = part {
                    if unit != 'S' || part.is_empty() {
                        return Err(bad);
                    }
                    let kept = &part[..part.len().min(6)];
                    if part[kept.len()..].bytes().any(|b| b != b'0') {
                        return Err("a duration finer than microseconds");
                    }
                    micros += i128::from(kept.parse::<i64>().map_err(|_| bad)?)
                        * 10i128.pow(6 - kept.len() as u32);
                }
            }
        }
        if !rest.is_empty() {
            return Err(bad);
        }
    }
    let micros = i64::try_from(if negative { -micros } else { micros })
        .map_err(|_| "a duration too long to hold")?;
    Ok(Moment { micros, kind: Kind::Duration, serial: micros as f64 / DAY as f64 })
}

/// Days since 1970-01-01, or `None` for a day that never was.
fn days_from_civil(year: i64, month: u32, day: u32) -> Option<i64> {
    let leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
    let length = match month {
        4 | 6 | 9 | 11 => 30,
        2 if leap => 29,
        2 => 28,
        1..=12 => 31,
        _ => return None,
    };
    if day == 0 || day > length {
        return None;
    }
    // The same counting as `civil` in elver-files, the other way round.
    let y = year - i64::from(month <= 2);
    let era = y.div_euclid(400);
    let of_era = y.rem_euclid(400);
    let of_year = (153 * i64::from((month + 9) % 12) + 2) / 5 + i64::from(day) - 1;
    let of_era = of_era * 365 + of_era / 4 - of_era / 100 + of_year;
    Some(era * 146_097 + of_era - 719_468)
}

/// What the cells of a column say about its type.
pub struct Guess {
    bool: bool,
    /// Numbers, and whether every one is a whole number that a bigint holds.
    number: bool,
    whole: bool,
    date: bool,
    time: bool,
    timestamp: bool,
    duration: bool,
    text: TextGuess,
    any_text: bool,
    /// Every text is NaN or an infinity, which a number column can hold.
    special_text: bool,
}

impl Default for Guess {
    fn default() -> Self {
        Self {
            bool: false,
            number: false,
            whole: true,
            date: false,
            time: false,
            timestamp: false,
            duration: false,
            text: TextGuess::default(),
            any_text: false,
            special_text: false,
        }
    }
}

impl Guess {
    pub fn add(&mut self, cell: &Cell) {
        match cell {
            Cell::Empty | Cell::Error(_) | Cell::Bad(_) => {}
            Cell::Bool(_) => self.bool = true,
            Cell::Int(_) => self.number = true,
            Cell::Number(v) => {
                self.number = true;
                if whole(*v).is_none() {
                    self.whole = false;
                }
            }
            Cell::Text(v) => {
                if !self.any_text {
                    self.special_text = true;
                }
                self.any_text = true;
                self.special_text &= matches!(v.as_str(), "NaN" | "Infinity" | "-Infinity");
                self.text.add(v.as_bytes());
            }
            Cell::Moment(m) => match m.kind {
                Kind::Date => self.date = true,
                Kind::Time => self.time = true,
                Kind::Timestamp => self.timestamp = true,
                Kind::Duration => self.duration = true,
            },
        }
    }
}

impl GuessTrait for Guess {
    fn join(&mut self, other: &Self) {
        self.bool |= other.bool;
        self.whole &= other.whole;
        self.number |= other.number;
        self.date |= other.date;
        self.time |= other.time;
        self.timestamp |= other.timestamp;
        self.duration |= other.duration;
        self.text.join(&other.text);
        self.special_text = match (self.any_text, other.any_text) {
            (true, true) => self.special_text && other.special_text,
            (true, false) => self.special_text,
            (false, true) => other.special_text,
            (false, false) => false,
        };
        self.any_text |= other.any_text;
    }

    fn ty(&self) -> T {
        let moments = self.date || self.time || self.timestamp || self.duration;
        if self.any_text {
            let text = self.text.ty();
            let others = self.bool || self.number || moments;
            if !others {
                return text;
            }
            // Text that says the same as the cells beside it does not change the type: a column
            // of dates with one written as text is still dates. Anything else mixes kinds.
            return match (text, self.bool, self.number, moments) {
                (T::Bool, true, false, false) => T::Bool,
                (T::Int64, false, true, false) if self.whole => T::Int64,
                (T::Int64 | T::Float64, false, true, false) => T::Float64,
                (T::Date, false, false, true)
                    if self.date && !self.time && !self.timestamp && !self.duration =>
                {
                    T::Date
                }
                (T::Timestamp { utc: false }, false, false, true)
                    if (self.date || self.timestamp) && !self.time && !self.duration =>
                {
                    T::Timestamp { utc: false }
                }
                _ if self.number && !self.bool && !moments && self.special_text => T::Float64,
                _ => T::Text,
            };
        }
        match (self.bool, self.number, moments) {
            (true, false, false) => T::Bool,
            (false, true, false) if self.whole => T::Int64,
            (false, true, false) => T::Float64,
            (false, false, true) => {
                if (self.time || self.duration) && !self.date && !self.timestamp {
                    T::Time
                } else if self.date && !self.time && !self.timestamp && !self.duration {
                    T::Date
                } else if (self.date || self.timestamp) && !self.time && !self.duration {
                    T::Timestamp { utc: false }
                } else {
                    T::Text
                }
            }
            _ => T::Text,
        }
    }
}

fn kind_of(cell: &Cell) -> Bad {
    match cell {
        Cell::Bool(_) => "true or false, unlike the first rows",
        Cell::Int(_) | Cell::Number(_) => "a number, unlike the first rows",
        Cell::Moment(_) => "a date or time, unlike the first rows",
        Cell::Text(_) => "text, unlike the first rows",
        _ => "a value of another kind, unlike the first rows",
    }
}

fn whole(v: f64) -> Option<i64> {
    (v.fract() == 0.0 && (-9_223_372_036_854_775_808.0..9_223_372_036_854_775_808.0).contains(&v))
        .then_some(v as i64)
}

/// The value as a whole number, days or microseconds, for the types that hold those.
fn as_int(cell: &Cell, reader: &Reader) -> Result<i64, Bad> {
    let strict = reader.strict;
    match (&reader.ty, cell) {
        (T::Int16 | T::Int32 | T::Int64, Cell::Int(v)) => Ok(*v),
        (T::Int16 | T::Int32 | T::Int64, Cell::Number(v)) => whole(*v).ok_or("not a whole number"),
        (T::Date, Cell::Moment(m)) => match m.kind {
            Kind::Date => Ok(m.micros.div_euclid(DAY)),
            Kind::Timestamp if m.micros.rem_euclid(DAY) == 0 => Ok(m.micros.div_euclid(DAY)),
            Kind::Timestamp => Err("a date and time, and the time would be lost"),
            Kind::Time | Kind::Duration => Err("a time, not a date"),
        },
        (T::Date, Cell::Int(v)) if !strict => {
            Ok(moment(*v as f64, false, false)?.micros.div_euclid(DAY))
        }
        (T::Date, Cell::Number(v)) if !strict => {
            let m = moment(*v, false, false)?;
            if m.micros.rem_euclid(DAY) == 0 && m.kind != Kind::Time {
                Ok(m.micros.div_euclid(DAY))
            } else {
                Err("a serial number that is not a whole day")
            }
        }
        (T::Time, Cell::Moment(m)) => match m.kind {
            Kind::Time => Ok(m.micros),
            Kind::Duration if (0..=DAY).contains(&m.micros) => Ok(m.micros),
            Kind::Duration => Err("a duration longer than a day, which a time cannot hold"),
            Kind::Date | Kind::Timestamp if !strict => Ok(m.micros.rem_euclid(DAY)),
            Kind::Date | Kind::Timestamp => Err(kind_of(cell)),
        },
        (T::Time, Cell::Int(v)) if !strict => {
            Ok(moment(*v as f64, false, false)?.micros.rem_euclid(DAY))
        }
        (T::Time, Cell::Number(v)) if !strict => {
            Ok(moment(*v, false, false)?.micros.rem_euclid(DAY))
        }
        (T::Timestamp { .. }, Cell::Moment(m)) => match m.kind {
            Kind::Date | Kind::Timestamp => Ok(m.micros),
            Kind::Time | Kind::Duration => Err("a time with no date, not a timestamp"),
        },
        (T::Timestamp { .. }, Cell::Int(v)) if !strict => {
            Ok(moment(*v as f64, false, false)?.micros)
        }
        (T::Timestamp { .. }, Cell::Number(v)) if !strict => Ok(moment(*v, false, false)?.micros),
        _ => Err(kind_of(cell)),
    }
}

/// Appends the cell to its column, or nothing at all if it does not fit.
pub fn read(
    cell: &Cell,
    reader: &Reader,
    scratch: &mut Vec<u8>,
    out: &mut Column,
) -> Result<(), Bad> {
    match cell {
        Cell::Empty => {
            if !reader.nullable {
                return Err(NULL_KEY);
            }
            out.append_null();
            return Ok(());
        }
        Cell::Bad(why) => return Err(why),
        Cell::Error(_) => return Err("a spreadsheet error value, such as #DIV/0!"),
        Cell::Text(v) => return reader.read(v.as_bytes(), scratch, out),
        _ => {}
    }
    match &reader.ty {
        T::Text => {
            let shown = cell.shown(false).ok_or("a value that cannot be loaded")?;
            append_text(out, &shown)
        }
        T::Json => {
            let shown = match cell {
                Cell::Moment(_) => {
                    serde_json::Value::String(cell.shown(false).unwrap_or_default()).to_string()
                }
                _ => cell.shown(false).ok_or("a value that cannot be loaded")?,
            };
            append_text(out, &shown)
        }
        T::Bool => match cell {
            Cell::Bool(v) => append_bool(out, *v),
            Cell::Int(v) if !reader.strict && matches!(v, 0 | 1) => append_bool(out, *v == 1),
            Cell::Number(v) if !reader.strict && matches!(v, 0.0 | 1.0) => {
                append_bool(out, *v == 1.0)
            }
            _ => Err(kind_of(cell)),
        },
        T::Int16 => {
            let v = as_int(cell, reader)?;
            append_int16(out, i16::try_from(v).map_err(|_| "too large for smallint")?)
        }
        T::Int32 => {
            let v = as_int(cell, reader)?;
            append_int32(out, i32::try_from(v).map_err(|_| "too large for int")?)
        }
        T::Int64 => append_int64(out, as_int(cell, reader)?),
        T::Date => {
            let v = as_int(cell, reader)?;
            append_date(out, i32::try_from(v).map_err(|_| "a date too far away to hold")?)
        }
        T::Time => append_time(out, as_int(cell, reader)?),
        T::Timestamp { .. } => append_timestamp(out, as_int(cell, reader)?),
        T::Float32 => {
            let v = as_float(cell, reader)?;
            let v = v as f32;
            if v.is_infinite() && as_float(cell, reader)?.is_finite() {
                return Err("too large for real");
            }
            append_float32(out, v)
        }
        T::Float64 => append_float64(out, as_float(cell, reader)?),
        T::Decimal { precision, scale } => {
            let text = as_number_text(cell, reader)?;
            append_decimal(out, decimal(text.as_bytes(), *precision, *scale)?)
        }
        T::NumericText => {
            let text = as_number_text(cell, reader)?;
            append_text(out, &plain_number_text(&text))
        }
        T::Binary | T::Uuid => Err(kind_of(cell)),
    }
}

fn plain_number_text(text: &str) -> String {
    if text == "-0" {
        return text.into();
    }
    Number::parse(text.as_bytes()).map_or_else(|| text.into(), |n| n.plain())
}

fn as_float(cell: &Cell, reader: &Reader) -> Result<f64, Bad> {
    match cell {
        Cell::Int(v) => Ok(*v as f64),
        Cell::Number(v) => Ok(*v),
        Cell::Moment(m) if !reader.strict => Ok(m.serial),
        _ => Err(kind_of(cell)),
    }
}

fn as_number_text(cell: &Cell, reader: &Reader) -> Result<String, Bad> {
    match cell {
        Cell::Int(v) => Ok(v.to_string()),
        Cell::Number(v) => Ok(plain_number(*v)),
        Cell::Moment(m) if !reader.strict => Ok(plain_number(m.serial)),
        _ => Err(kind_of(cell)),
    }
}

fn append_text(out: &mut Column, v: &str) -> Result<(), Bad> {
    match out {
        Column::Text(b) => {
            b.append_value(v);
            Ok(())
        }
        _ => Err("a value that cannot be loaded"),
    }
}

fn append_bool(out: &mut Column, v: bool) -> Result<(), Bad> {
    match out {
        Column::Bool(b) => {
            b.append_value(v);
            Ok(())
        }
        _ => Err("a value that cannot be loaded"),
    }
}

fn append_int16(out: &mut Column, v: i16) -> Result<(), Bad> {
    match out {
        Column::Int16(b) => {
            b.append_value(v);
            Ok(())
        }
        _ => Err("a value that cannot be loaded"),
    }
}

fn append_int32(out: &mut Column, v: i32) -> Result<(), Bad> {
    match out {
        Column::Int32(b) => {
            b.append_value(v);
            Ok(())
        }
        _ => Err("a value that cannot be loaded"),
    }
}

fn append_int64(out: &mut Column, v: i64) -> Result<(), Bad> {
    match out {
        Column::Int64(b) => {
            b.append_value(v);
            Ok(())
        }
        _ => Err("a value that cannot be loaded"),
    }
}

fn append_float32(out: &mut Column, v: f32) -> Result<(), Bad> {
    match out {
        Column::Float32(b) => {
            b.append_value(v);
            Ok(())
        }
        _ => Err("a value that cannot be loaded"),
    }
}

fn append_float64(out: &mut Column, v: f64) -> Result<(), Bad> {
    match out {
        Column::Float64(b) => {
            b.append_value(v);
            Ok(())
        }
        _ => Err("a value that cannot be loaded"),
    }
}

fn append_decimal(out: &mut Column, v: i128) -> Result<(), Bad> {
    match out {
        Column::Decimal(b) => {
            b.append_value(v);
            Ok(())
        }
        _ => Err("a value that cannot be loaded"),
    }
}

fn append_date(out: &mut Column, v: i32) -> Result<(), Bad> {
    match out {
        Column::Date(b) => {
            b.append_value(v);
            Ok(())
        }
        _ => Err("a value that cannot be loaded"),
    }
}

fn append_time(out: &mut Column, v: i64) -> Result<(), Bad> {
    match out {
        Column::Time(b) => {
            b.append_value(v);
            Ok(())
        }
        _ => Err("a value that cannot be loaded"),
    }
}

fn append_timestamp(out: &mut Column, v: i64) -> Result<(), Bad> {
    match out {
        Column::Timestamp(b) => {
            b.append_value(v);
            Ok(())
        }
        _ => Err("a value that cannot be loaded"),
    }
}

/// The value of a cursor column, `None` if it is null.
pub fn key<'a>(
    cell: &'a Cell,
    reader: &Reader,
    scratch: &'a mut Vec<u8>,
) -> Result<Option<Key<'a>>, Bad> {
    match cell {
        Cell::Empty => return Ok(None),
        Cell::Bad(why) => return Err(why),
        Cell::Error(_) => return Err("a spreadsheet error value, such as #DIV/0!"),
        _ => {}
    }
    match &reader.ty {
        T::Text => {
            if let Cell::Text(v) = cell {
                return Ok(Some(Key::Text(v)));
            }
            let shown = cell.shown(false).ok_or("a value that cannot be loaded")?;
            scratch.clear();
            scratch.extend_from_slice(shown.as_bytes());
            let bytes: &'a [u8] = scratch;
            Ok(Some(Key::Text(std::str::from_utf8(bytes).map_err(|_| "not valid UTF-8")?)))
        }
        T::Decimal { .. } | T::NumericText => {
            let text = match cell {
                Cell::Text(v) => v.clone(),
                _ => as_number_text(cell, reader)?,
            };
            if let T::Decimal { precision, scale } = reader.ty {
                decimal(text.as_bytes(), precision, scale)?;
            }
            scratch.clear();
            scratch.extend_from_slice(text.as_bytes());
            let bytes: &'a [u8] = scratch;
            Ok(Some(Key::Number(Number::parse(bytes).ok_or("not a number")?)))
        }
        T::Int16 | T::Int32 | T::Int64 | T::Date | T::Timestamp { .. } => {
            if let Cell::Text(v) = cell {
                return Key::parse(reader, v.as_bytes()).map(Some);
            }
            Ok(Some(Key::Int(as_int(cell, reader)?)))
        }
        _ => Err("a cursor must be a whole number, a decimal, a date, a timestamp or text"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn serials() {
        let day = |serial, is_1904| moment(serial, is_1904, false).unwrap().micros.div_euclid(DAY);
        assert_eq!(shown_date(day(1.0, false)), "1900-01-01");
        assert_eq!(shown_date(day(59.0, false)), "1900-02-28");
        assert!(moment(60.0, false, false).is_err());
        assert_eq!(shown_date(day(61.0, false)), "1900-03-01");
        assert_eq!(shown_date(day(1.0, true)), "1904-01-02");
        assert_eq!(shown_date(day(43831.0, true)), "2024-01-02");
        assert_eq!(moment(0.5, false, false).unwrap().kind, Kind::Time);
        assert_eq!(date_serial(day(45351.0, false)), Some(45351.0));
        assert_eq!(shown_date(day(45351.0, false)), "2024-02-29");
    }

    #[test]
    fn iso() {
        let m = iso_moment("2024-01-02T03:04:05.123456").unwrap();
        assert_eq!(shown_moment(&m, false), "2024-01-02T03:04:05.123456");
        assert_eq!(iso_duration("PT1H30M").unwrap().micros, 5_400_000_000);
        assert_eq!(iso_duration("P2DT3H").unwrap().micros, 183_600_000_000);
    }
    fn reader(ty: T, strict: bool) -> Reader {
        Reader { ty, strict, nullable: true }
    }

    fn column(ty: &T) -> Column {
        use elver_sdk::arrow::array::*;
        use elver_sdk::arrow::datatypes::*;
        match ty {
            T::Bool => Column::Bool(BooleanBuilder::new()),
            T::Int16 => Column::Int16(Int16Builder::new()),
            T::Int32 => Column::Int32(Int32Builder::new()),
            T::Int64 => Column::Int64(Int64Builder::new()),
            T::Float32 => Column::Float32(Float32Builder::new()),
            T::Float64 => Column::Float64(Float64Builder::new()),
            T::Decimal { precision, scale } => Column::Decimal(
                Decimal128Builder::new().with_data_type(DataType::Decimal128(*precision, *scale)),
            ),
            T::NumericText | T::Text | T::Json => Column::Text(StringBuilder::new()),
            T::Binary => Column::Binary(BinaryBuilder::new()),
            T::Date => Column::Date(Date32Builder::new()),
            T::Time => Column::Time(Time64MicrosecondBuilder::new()),
            T::Timestamp { utc } => {
                Column::Timestamp(TimestampMicrosecondBuilder::new().with_data_type(
                    DataType::Timestamp(TimeUnit::Microsecond, utc.then(|| "UTC".into())),
                ))
            }
            T::Uuid => Column::Uuid(FixedSizeBinaryBuilder::new(16)),
        }
    }

    fn loads(cell: &Cell, ty: T, strict: bool) -> bool {
        let mut out = column(&ty);
        read(cell, &reader(ty, strict), &mut vec![], &mut out).is_ok()
    }

    #[test]
    fn shown_and_json() {
        assert_eq!(Cell::Int(42).shown(false).as_deref(), Some("42"));
        assert_eq!(Cell::Error("#N/A".into()).shown(false).as_deref(), Some("#N/A"));
        assert_eq!(Cell::Int(42).json(), serde_json::json!(42));
        assert_eq!(shown_number(-0.0), "-0");
        assert_eq!(shown_number(0.0), "0");
        let duration = Moment { micros: -5_400_000_000, kind: Kind::Duration, serial: -0.0625 };
        assert_eq!(shown_moment(&duration, false), "-01:30:00");
        assert_eq!(shown_date(-719_162), "0001-01-01");
    }

    #[test]
    fn moment_edges() {
        assert!(moment(f64::NAN, false, false).is_err());
        assert!(moment(-1.0, false, false).is_err());
        assert!(moment(3_000_000.0, false, false).is_err());
        assert_eq!(moment(1.5, false, true).unwrap().micros, 129_600_000_000);
        assert!(moment(1e300, false, true).is_err());
        // A fraction that rounds up to a whole day carries into the next one.
        let m = moment(0.9999999999999999, false, false).unwrap();
        assert_eq!(shown_moment(&m, false), "1900-01-01");
        assert_eq!(date_serial(-25_568), None);
        assert!(timestamp_serial(253_402_300_799_999_999).is_none());
    }

    #[test]
    fn iso_edges() {
        assert_eq!(iso_moment("2024-01-02").unwrap().kind, Kind::Date);
        assert_eq!(iso_moment("03:04:05").unwrap().kind, Kind::Time);
        assert!(iso_moment("2024-02-30").is_err());
        assert!(iso_moment("2024/01/02").is_err());
        assert!(iso_moment("2024-01-02T25:61:00").is_err());
        assert!(iso_moment("2024-01-02T03:04:05.1234567").is_err());
        assert_eq!(iso_duration("-PT30M").unwrap().micros, -1_800_000_000);
        assert_eq!(iso_duration("PT0.5S").unwrap().micros, 500_000);
        assert!(iso_duration("P1Y").is_err());
        assert!(iso_duration("PT1.5H").is_err());
        assert!(iso_duration("PT0.1234567S").is_err());
        assert!(iso_duration("soon").is_err());
        assert!(iso_duration("P999999999999999999D").is_err());
    }

    #[test]
    fn guesses() {
        let guess = |cells: &[Cell]| {
            let mut guess = Guess::default();
            cells.iter().for_each(|c| guess.add(c));
            guess.ty()
        };
        let moment = |kind| Cell::Moment(Moment { micros: 0, kind, serial: 1.0 });
        assert_eq!(guess(&[Cell::Bool(true), Cell::Text("false".into())]), T::Bool);
        assert_eq!(guess(&[Cell::Int(1), Cell::Text("2".into())]), T::Int64);
        assert_eq!(guess(&[Cell::Number(1.5), Cell::Text("2".into())]), T::Float64);
        assert_eq!(guess(&[moment(Kind::Date), Cell::Text("2024-01-02".into())]), T::Date);
        assert_eq!(
            guess(&[moment(Kind::Timestamp), Cell::Text("2024-01-02 03:04:05".into())]),
            T::Timestamp { utc: false }
        );
        assert_eq!(
            guess(&[moment(Kind::Date), moment(Kind::Timestamp)]),
            T::Timestamp { utc: false }
        );
        assert_eq!(guess(&[moment(Kind::Time), moment(Kind::Date)]), T::Text);
        assert_eq!(guess(&[Cell::Number(1.0), Cell::Text("NaN".into())]), T::Float64);
        assert_eq!(guess(&[Cell::Bool(true), Cell::Number(1.0)]), T::Text);
        // Joining guesses from two files keeps what fits both.
        let (mut a, mut b) = (Guess::default(), Guess::default());
        a.add(&Cell::Number(1.0));
        b.add(&Cell::Number(1.5));
        a.join(&b);
        assert_eq!(a.ty(), T::Float64);
    }

    #[test]
    fn conversions() {
        let date = Cell::Moment(Moment { micros: 19_782 * DAY, kind: Kind::Date, serial: 45351.0 });
        let stamp = Cell::Moment(Moment {
            micros: 19_782 * DAY + 3_600_000_000,
            kind: Kind::Timestamp,
            serial: 45351.041666666664,
        });
        let long = Cell::Moment(Moment { micros: 2 * DAY, kind: Kind::Duration, serial: 2.0 });
        // Declared types convert; inferred ones refuse another kind.
        assert!(loads(&Cell::Int(1), T::Bool, false));
        assert!(loads(&Cell::Number(0.0), T::Bool, false));
        assert!(!loads(&Cell::Int(2), T::Bool, false));
        assert!(!loads(&Cell::Bool(true), T::Int64, true));
        assert!(loads(&Cell::Int(42), T::Float64, true));
        assert!(loads(&date, T::Float64, false));
        assert!(loads(&date, T::Decimal { precision: 12, scale: 2 }, false));
        assert!(loads(&Cell::Number(1.5), T::NumericText, true));
        assert!(loads(&Cell::Int(42), T::NumericText, true));
        assert!(!loads(&Cell::Number(1.5), T::Binary, false));
        assert!(!loads(&Cell::Number(1e300), T::Float32, false));
        assert!(loads(&stamp, T::Json, true));
        assert!(loads(&Cell::Bool(true), T::Json, true));
        // Dates and times from serials and from each other.
        assert!(loads(&Cell::Int(45351), T::Date, false));
        assert!(!loads(&Cell::Number(45351.5), T::Date, false));
        assert!(!loads(&stamp, T::Date, false));
        assert!(loads(&date, T::Timestamp { utc: true }, true));
        assert!(!loads(&long, T::Time, true));
        assert!(loads(&stamp, T::Time, false));
        assert!(!loads(&stamp, T::Time, true));
        assert!(loads(&Cell::Number(0.5), T::Time, false));
        assert!(loads(&Cell::Int(45351), T::Timestamp { utc: false }, false));
        assert!(loads(&Cell::Number(45351.5), T::Timestamp { utc: false }, false));
        assert!(loads(&Cell::Int(1), T::Time, false));
        let time = Cell::Moment(Moment { micros: 1, kind: Kind::Time, serial: 0.0 });
        assert!(!loads(&time, T::Date, false));
        assert!(!loads(&time, T::Timestamp { utc: false }, false));
        // Null in a column that needs a value, and error cells.
        let mut out = column(&T::Text);
        let required = Reader { ty: T::Text, strict: true, nullable: false };
        assert!(read(&Cell::Empty, &required, &mut vec![], &mut out).is_err());
        assert!(!loads(&Cell::Error("#DIV/0!".into()), T::Text, true));
        assert!(!loads(&Cell::Bad("broken"), T::Text, true));
    }

    #[test]
    fn keys() {
        let mut scratch = vec![];
        let text = Cell::Number(42.0);
        assert!(matches!(
            key(&text, &reader(T::Text, true), &mut scratch),
            Ok(Some(Key::Text("42")))
        ));
        let decimal = Cell::Number(1.5);
        assert!(key(
            &decimal,
            &reader(T::Decimal { precision: 12, scale: 2 }, false),
            &mut scratch
        )
        .is_ok());
        assert!(key(&Cell::Empty, &reader(T::Int64, true), &mut scratch).unwrap().is_none());
        assert!(key(&Cell::Bad("broken"), &reader(T::Int64, true), &mut scratch).is_err());
        assert!(key(&Cell::Error("#N/A".into()), &reader(T::Int64, true), &mut scratch).is_err());
        assert!(key(&Cell::Bool(true), &reader(T::Bool, true), &mut scratch).is_err());
    }
}
