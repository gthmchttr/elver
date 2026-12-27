//! Values as the binary log holds them, which is how the server stores them.
//!
//! What comes out is the same that a query for the column gives. Where only the server knows how it
//! prints something, it is asked.

use crate::binlog::length_of;
use crate::catalog::Column;
use crate::decode::{Moment, Raw};
use crate::jsonb;
use crate::rows::{decimal_size, ty, Cell, Stored};
use crate::time;
use crate::types::is_geometry;
use crate::wire::{garbled, Version, LONGEST};
use elver_sdk::protocol::ColumnType as T;
use elver_sdk::Result;
use std::io::{Read, Write};

/// How the server has to be asked for the text of values.
#[derive(Debug, Clone, PartialEq)]
pub enum Ask {
    /// With the bytes as a literal between these.
    Each(String, &'static str),
    /// As numbers of this type.
    Numbers(String),
}

#[derive(Debug, Clone, PartialEq)]
enum How {
    Int {
        unsigned: bool,
    },
    Float,
    Decimal {
        precision: usize,
        scale: usize,
    },
    Bit,
    Year,
    Date,
    Time,
    Moment,
    /// Text whose bytes are UTF-8 already.
    Text,
    Latin1,
    /// Filled up with zeros to this length.
    Bytes(usize),
    Compressed,
    Names(Vec<String>),
    Json,
    Geometry,
    Uuid,
    Inet4,
}

/// How to read the values of one column in one version of a table.
#[derive(Debug, Clone)]
pub struct Values {
    stored: Stored,
    how: How,
    /// The column is not text but read as such.
    as_text: bool,
    /// Bytes, which then come as digits.
    hex: bool,
    /// A decimal too long for a number here.
    long: bool,
    /// Numbers get zeros in front up to this length.
    zeros: usize,
    fraction: usize,
    pub ask: Option<Ask>,
}

/// The number in brackets behind the name of a type.
pub fn length(ty: &str) -> Option<usize> {
    ty.split_once('(')?.1.split([',', ')']).next()?.parse().ok()
}

/// The names in the type of an ENUM or SET.
pub fn names(ty: &str) -> Vec<String> {
    let mut names = vec![];
    let mut rest = ty.chars().peekable();
    while let Some(c) = rest.next() {
        if c != '\'' {
            continue;
        }
        let mut name = String::new();
        while let Some(c) = rest.next() {
            match c {
                '\'' if rest.next_if_eq(&'\'').is_none() => break,
                // The server writes these few with a backslash.
                '\\' => name.push(match rest.next() {
                    Some('0') => '\0',
                    Some('n') => '\n',
                    Some('r') => '\r',
                    Some(other) => other,
                    None => break,
                }),
                other => name.push(other),
            }
        }
        names.push(name);
    }
    names
}

pub fn is_text(kind: &str) -> bool {
    matches!(kind, "char" | "varchar" | "tinytext" | "text" | "mediumtext" | "longtext")
}

pub fn is_bytes(kind: &str) -> bool {
    matches!(kind, "binary" | "varbinary" | "tinyblob" | "blob" | "mediumblob" | "longblob")
}

impl Values {
    /// `None` if the column cannot be stored like that, so it is not the same column.
    pub fn new(column: &Column, read_as: &T, stored: Stored, version: Version) -> Option<Self> {
        let kind = &*column.kind;
        let is = |types: &[u8]| types.contains(&stored.ty);
        let unsigned = column.ty.contains("unsigned");
        let fraction = column.fraction.unwrap_or(0) as usize;
        let mut ask = None;
        let how = match kind {
            "tinyint" if is(&[ty::TINY]) => How::Int { unsigned },
            "smallint" if is(&[ty::SHORT]) => How::Int { unsigned },
            "mediumint" if is(&[ty::INT24]) => How::Int { unsigned },
            "int" if is(&[ty::LONG]) => How::Int { unsigned },
            "bigint" if is(&[ty::LONGLONG]) => How::Int { unsigned },
            "decimal" if is(&[ty::DECIMAL]) => {
                let [precision, scale] = stored.meta.to_le_bytes();
                let same = (Some(precision.into()), Some(scale.into()));
                if (column.precision, column.scale) != same {
                    return None;
                }
                How::Decimal { precision: precision.into(), scale: scale.into() }
            }
            "float" if is(&[ty::FLOAT]) => How::Float,
            "double" if is(&[ty::DOUBLE]) => How::Float,
            "bit" if is(&[ty::BIT]) => How::Bit,
            "year" if is(&[ty::YEAR]) => How::Year,
            "date" if is(&[ty::DATE]) => How::Date,
            "time" if is(&[ty::TIME]) && usize::from(stored.meta) == fraction => How::Time,
            "datetime" if is(&[ty::DATETIME]) && usize::from(stored.meta) == fraction => {
                How::Moment
            }
            "timestamp" if is(&[ty::TIMESTAMP]) && usize::from(stored.meta) == fraction => {
                How::Moment
            }
            // Of tables from before MySQL 5.6 and MariaDB 10.1. The log does not say how many digits
            // of a second they have.
            "time" if is(&[ty::OLD_TIME]) && fraction == 0 => How::Time,
            "datetime" if is(&[ty::OLD_DATETIME]) && fraction == 0 => How::Moment,
            "timestamp" if is(&[ty::OLD_TIMESTAMP]) && fraction == 0 => How::Moment,
            "enum" | "set" if is(&[ty::ENUM, ty::SET]) => How::Names(names(&column.ty)),
            "json" if is(&[ty::JSON]) => How::Json,
            "uuid" if is(&[ty::STRING]) => How::Uuid,
            "inet4" if is(&[ty::STRING]) => How::Inet4,
            "inet6" if is(&[ty::STRING]) => {
                ask = Some(Ask::Each("INET6_NTOA(X'".into(), "')"));
                How::Bytes(16)
            }
            "vector" if is(&[ty::VECTOR, ty::VARCHAR, ty::STRING, ty::BLOB]) => {
                let name = if version.is_maria() { "VEC_ToText" } else { "VECTOR_TO_STRING" };
                ask = Some(Ask::Each(format!("{name}(X'"), "')"));
                How::Bytes(0)
            }
            kind if is_geometry(kind) && is(&[ty::GEOMETRY, ty::BLOB]) => {
                if *read_as == T::Text {
                    ask = Some(Ask::Each("ST_AsText(X'".into(), "')"));
                    How::Bytes(0)
                } else {
                    How::Geometry
                }
            }
            _ if is(&[ty::BLOB_COMPRESSED, ty::VARCHAR_COMPRESSED]) => {
                match column.charset.as_deref() {
                    None | Some("utf8mb4" | "utf8mb3" | "utf8" | "ascii") => {}
                    Some(charset) => ask = Some(Ask::Each(format!("_{charset} X'"), "'")),
                }
                How::Compressed
            }
            kind if is_bytes(kind) && is(&[ty::STRING, ty::VARCHAR, ty::BLOB]) => {
                let filled = if kind == "binary" { length(&column.ty)? } else { 0 };
                How::Bytes(filled)
            }
            // Also types that came later, if they are stored as text.
            _ if is(&[ty::STRING, ty::VARCHAR, ty::BLOB]) => match column.charset.as_deref()? {
                "utf8mb4" | "utf8mb3" | "utf8" | "ascii" => How::Text,
                "latin1" => How::Latin1,
                charset => {
                    ask = Some(Ask::Each(format!("_{charset} X'"), "'"));
                    How::Bytes(0)
                }
            },
            _ => return None,
        };
        let as_text = *read_as == T::Text && !is_text(kind);
        if as_text && how == How::Float {
            // Zeros in front are added here.
            let ty = column.ty.replace(" zerofill", "").replace(" unsigned", "");
            ask = Some(Ask::Numbers(ty));
        }
        let zerofill = as_text && column.ty.contains("zerofill");
        let zeros = match (kind, zerofill) {
            (_, false) => 0,
            ("decimal", _) => {
                let [precision, scale] = stored.meta.to_le_bytes().map(usize::from);
                precision + usize::from(scale > 0)
            }
            ("float", _) => length(&column.ty).unwrap_or(12),
            ("double", _) => length(&column.ty).unwrap_or(22),
            _ => length(&column.ty).unwrap_or(0),
        };
        let long = !matches!(read_as, T::Decimal { .. });
        Some(Self { stored, how, as_text, hex: is_bytes(kind), long, zeros, fraction, ask })
    }

    /// The value of a cell that has one. `scratch` holds it if it is not in the log as it is. What
    /// the server has to be asked about comes as the bytes or number to ask about.
    #[inline]
    pub fn read<'a>(&self, bytes: &'a [u8], scratch: &'a mut Vec<u8>) -> Result<Raw<'a>> {
        scratch.clear();
        let value = match &self.how {
            How::Int { unsigned } => int(bytes, *unsigned)?,
            How::Float => match bytes.len() {
                4 => Raw::Float(f32::from_le_bytes(bytes.try_into().map_err(|_| garbled())?)),
                _ => Raw::Double(f64::from_le_bytes(bytes.try_into().map_err(|_| garbled())?)),
            },
            How::Decimal { precision, scale } if self.long => {
                decimal(bytes, *precision, *scale, scratch)?;
                Raw::Bytes(scratch)
            }
            How::Decimal { precision, scale } => {
                Raw::Decimal(unscaled(bytes, *precision, *scale)?, *scale as u8)
            }
            How::Bit if self.as_text => {
                let number = bytes.iter().fold(0u64, |all, b| all << 8 | u64::from(*b));
                match i64::try_from(number) {
                    Ok(number) => Raw::Int(number),
                    Err(_) => Raw::Unsigned(number),
                }
            }
            How::Bit | How::Bytes(0) | How::Text => Raw::Bytes(bytes),
            How::Bytes(length) if bytes.len() >= *length => Raw::Bytes(bytes),
            How::Bytes(length) => {
                scratch.extend(bytes);
                scratch.resize(*length, 0);
                Raw::Bytes(scratch)
            }
            How::Year => match bytes[0] {
                0 if self.as_text => Raw::Bytes(b"0000"),
                0 => Raw::Int(0),
                year => Raw::Int(1900 + i64::from(year)),
            },
            How::Date => {
                let [a, b, c] = bytes.try_into().map_err(|_| garbled())?;
                let packed = u32::from_le_bytes([a, b, c, 0]);
                let (day, month) = ((packed & 31) as u8, (packed >> 5 & 15) as u8);
                Raw::Moment(Moment { year: (packed >> 9) as u16, month, day, micros: 0 })
            }
            How::Time => Raw::Time(self.time(bytes)?),
            How::Moment => Raw::Moment(self.moment(bytes)?),
            How::Latin1 if bytes.is_ascii() => Raw::Bytes(bytes),
            How::Latin1 => {
                latin1(bytes, scratch);
                Raw::Bytes(scratch)
            }
            How::Compressed => match bytes.split_first() {
                None => Raw::Bytes(bytes),
                Some((0, plain)) => Raw::Bytes(plain),
                Some((head, packed)) => {
                    inflated(*head, packed, scratch)?;
                    Raw::Bytes(scratch)
                }
            },
            How::Names(names) => {
                self.named(names, bytes, scratch)?;
                Raw::Bytes(scratch)
            }
            How::Json => {
                jsonb::print(&jsonb::read(bytes)?, scratch)?;
                Raw::Bytes(scratch)
            }
            // The number of its coordinate system comes first.
            How::Geometry => Raw::Bytes(bytes.get(4..).ok_or_else(garbled)?),
            How::Uuid => {
                uuid(bytes, scratch)?;
                Raw::Bytes(scratch)
            }
            How::Inet4 => {
                let part = |i: usize| bytes.get(i).copied().unwrap_or(0);
                _ = write!(scratch, "{}.{}.{}.{}", part(0), part(1), part(2), part(3));
                Raw::Bytes(scratch)
            }
        };
        Ok(value)
    }

    /// What `CAST(column AS CHAR)` or `HEX(column)` gives for a value that is not text itself.
    pub fn text(&self, value: Raw, out: &mut Vec<u8>) -> Result<()> {
        let start = out.len();
        match value {
            Raw::Int(v) => _ = write!(out, "{v}"),
            Raw::Unsigned(v) => _ = write!(out, "{v}"),
            Raw::Moment(Moment { year, month, day, micros }) => {
                _ = write!(out, "{year:04}-{month:02}-{day:02}");
                if self.how == How::Moment {
                    out.push(b' ');
                    clock(micros, self.fraction, out);
                }
            }
            Raw::Time(v) => clock(v, self.fraction, out),
            Raw::Bytes(v) if self.hex => {
                v.iter().for_each(|b| _ = write!(out, "{b:02X}"));
            }
            Raw::Bytes(v) => out.extend(v),
            Raw::Float(_) | Raw::Double(_) | Raw::Decimal(..) => return Err(garbled()),
        }
        let written = out.len() - start;
        if written < self.zeros {
            out.splice(start..start, std::iter::repeat_n(b'0', self.zeros - written));
        }
        Ok(())
    }

    /// Appends a number that the server printed, with the zeros that belong in front.
    pub fn filled(&self, printed: &[u8], out: &mut Vec<u8>) {
        out.extend(std::iter::repeat_n(b'0', self.zeros.saturating_sub(printed.len())));
        out.extend(printed);
    }

    /// Whether [`text`](Self::text) has to turn the value into text.
    pub fn as_text(&self) -> bool {
        self.as_text
    }

    fn time(&self, bytes: &[u8]) -> Result<i64> {
        if self.stored.ty == ty::OLD_TIME {
            let [a, b, c] = bytes.try_into().map_err(|_| garbled())?;
            let number = i64::from(i32::from_le_bytes([0, a, b, c]) >> 8);
            let seconds = |n: i64| (n / 10_000 * 60 + n / 100 % 100) * 60 + n % 100;
            return Ok(number.signum() * seconds(number.abs()) * 1_000_000);
        }
        // A number whose lowest three bytes are the fraction. Zero is in the middle.
        let digits = bytes.len() - 3;
        let all = big_endian(bytes)? - (1 << (23 + 8 * digits));
        let (whole, fraction) = (all >> (8 * digits), all & ((1 << (8 * digits)) - 1));
        // Below zero, what is cut off counts from the next higher number.
        let negative = all < 0 && fraction != 0;
        let unit = [0, 10_000, 100, 1][digits.min(3)];
        let packed = match negative {
            true => ((whole + 1) << 24) + (fraction - (1 << (8 * digits))) * unit,
            false => (whole << 24) + fraction * unit,
        };
        Ok(unpacked_time(packed))
    }

    fn moment(&self, bytes: &[u8]) -> Result<Moment> {
        let little = |bytes: &[u8]| bytes.iter().rev().fold(0, |all, b| all << 8 | u64::from(*b));
        match self.stored.ty {
            ty::OLD_DATETIME => {
                let number = little(bytes);
                let (date, clock) = (number / 1_000_000, (number % 1_000_000) as i64);
                let seconds = (clock / 10_000 * 60 + clock / 100 % 100) * 60 + clock % 100;
                Ok(Moment {
                    year: (date / 10_000) as u16,
                    month: (date / 100 % 100) as u8,
                    day: (date % 100) as u8,
                    micros: seconds * 1_000_000,
                })
            }
            ty::DATETIME => {
                let (whole, fraction) = bytes.split_at(5);
                Ok(unpacked(big_endian(whole)? - 0x80_0000_0000, micros(fraction)?))
            }
            _ => {
                let old = self.stored.ty == ty::OLD_TIMESTAMP;
                let (whole, fraction) = bytes.split_at(4);
                let seconds = if old { little(whole) as i64 } else { big_endian(whole)? };
                let fraction = micros(fraction)?;
                // Zero is no moment but the date that is none.
                if seconds == 0 && fraction == 0 {
                    return Ok(Moment::default());
                }
                let (year, month, day) = time::civil(seconds / 86_400);
                let micros = seconds % 86_400 * 1_000_000 + fraction;
                Ok(Moment { year: year as u16, month, day, micros })
            }
        }
    }

    fn named(&self, names: &[String], bytes: &[u8], out: &mut Vec<u8>) -> Result<()> {
        let number = bytes.iter().rev().fold(0u64, |all, b| all << 8 | u64::from(*b));
        if self.stored.ty == ty::ENUM {
            // Zero is what became of a value that is none of them.
            if let Some(i) = (number as usize).checked_sub(1) {
                out.extend(names.get(i).ok_or_else(garbled)?.bytes());
            }
            return Ok(());
        }
        for i in (0..64).filter(|i| number >> i & 1 == 1) {
            if !out.is_empty() {
                out.push(b',');
            }
            out.extend(names.get(i).ok_or_else(garbled)?.bytes());
        }
        Ok(())
    }
}

/// What to give the server in place of a value that it has to print.
pub fn asked(value: Raw, ask: &Ask, out: &mut Vec<u8>) -> Result<()> {
    match (ask, value) {
        (Ask::Each(before, after), Raw::Bytes(v)) => {
            out.extend(before.bytes());
            v.iter().for_each(|b| _ = write!(out, "{b:02X}"));
            out.extend(after.bytes());
        }
        // All of its digits, because the highest one must not get higher. The server reads numbers in
        // quotes more exactly than those without.
        (Ask::Numbers(_), Raw::Float(v)) => _ = write!(out, "\"{:e}\"", f64::from(v)),
        (Ask::Numbers(_), Raw::Double(v)) => _ = write!(out, "\"{v:e}\""),
        _ => return Err(garbled()),
    }
    Ok(())
}

#[inline]
fn int(bytes: &[u8], unsigned: bool) -> Result<Raw<'static>> {
    let mut all = [0; 8];
    all.get_mut(..bytes.len()).ok_or_else(garbled)?.copy_from_slice(bytes);
    let number = u64::from_le_bytes(all);
    let unused = 64 - 8 * bytes.len() as u32;
    Ok(match (unsigned, i64::try_from(number)) {
        (true, Err(_)) => Raw::Unsigned(number),
        (true, Ok(number)) => Raw::Int(number),
        (false, _) => Raw::Int((number << unused) as i64 >> unused),
    })
}

fn big_endian(bytes: &[u8]) -> Result<i64> {
    match bytes.len() {
        0..=7 => Ok(bytes.iter().fold(0, |all, b| all << 8 | i64::from(*b))),
        _ => Err(garbled()),
    }
}

/// The fraction of a second behind a moment.
fn micros(bytes: &[u8]) -> Result<i64> {
    let unit = [0, 10_000, 100, 1].get(bytes.len()).ok_or_else(garbled)?;
    Ok(big_endian(bytes)? * unit)
}

/// Year times 13 plus month, then day, hour, minute and second.
pub fn unpacked(packed: i64, micros: i64) -> Moment {
    let (date, clock) = (packed >> 17, packed & 0x1_ffff);
    let months = date >> 5;
    let seconds = ((clock >> 12) * 60 + (clock >> 6 & 63)) * 60 + (clock & 63);
    Moment {
        year: (months / 13) as u16,
        month: (months % 13) as u8,
        day: (date & 31) as u8,
        micros: seconds * 1_000_000 + micros,
    }
}

pub fn unpacked_time(packed: i64) -> i64 {
    let all = packed.checked_abs().unwrap_or(0);
    let (clock, micros) = (all >> 24, all & 0xff_ffff);
    let seconds = ((clock >> 12) * 60 + (clock >> 6 & 63)) * 60 + (clock & 63);
    packed.signum() * (seconds * 1_000_000 + micros)
}

/// Hours, minutes and seconds with this many digits of a fraction.
pub fn clock(micros: i64, digits: usize, out: &mut Vec<u8>) {
    out.extend(if micros < 0 { &b"-"[..] } else { b"" });
    let (seconds, fraction) =
        (micros.unsigned_abs() / 1_000_000, micros.unsigned_abs() % 1_000_000);
    _ = write!(out, "{:02}:{:02}:{:02}", seconds / 3600, seconds / 60 % 60, seconds % 60);
    if digits > 0 {
        let fraction = format!("{fraction:06}");
        _ = write!(out, ".{}", &fraction[..digits.min(6)]);
    }
}

/// Hands over the digits of a decimal, up to nine at a time and how many they are, those behind the
/// point last. Returns whether it is below zero.
fn digits(
    bytes: &[u8],
    precision: usize,
    scale: usize,
    mut take: impl FnMut(u32, usize),
) -> Result<bool> {
    let (before, behind) = decimal_size(precision, scale);
    if scale > precision || bytes.len() != before + behind || bytes.is_empty() {
        return Err(garbled());
    }
    // The first bit is turned around, so that bytes sort like numbers, and so is all of a number
    // below zero.
    let negative = bytes[0] & 0x80 == 0;
    let turn = if negative { 0xff } else { 0 };
    let (whole, first) = (precision - scale, (precision - scale) % 9);
    let (groups, last) = (whole / 9 + scale / 9, scale % 9);
    let mut at = 0;
    for i in 0..groups + 2 {
        let count = if i == 0 {
            first
        } else if i > groups {
            last
        } else {
            9
        };
        let size = if count == 9 { 4 } else { count.div_ceil(2) };
        let mut number = 0;
        for byte in &bytes[at..at + size] {
            let sign = if at == 0 { 0x80 } else { 0 };
            number = number << 8 | u32::from(byte ^ turn ^ sign);
            at += 1;
        }
        take(number, count);
    }
    Ok(negative)
}

fn unscaled(bytes: &[u8], precision: usize, scale: usize) -> Result<i128> {
    const TENS: [u64; 10] =
        [1, 10, 100, 1000, 10_000, 100_000, 1_000_000, 10_000_000, 100_000_000, 1_000_000_000];
    let (mut all, mut small) = (0i128, 0u64);
    // 64 bits at a time are much faster than 128.
    let fits = precision <= 18;
    let negative = digits(bytes, precision, scale, |number, count| match fits {
        true => small = small.wrapping_mul(TENS[count]).wrapping_add(number.into()),
        false => all = all.wrapping_mul(TENS[count].into()).wrapping_add(number.into()),
    })?;
    let all = if fits { i128::from(small) } else { all };
    Ok(if negative { -all } else { all })
}

/// Appends a decimal as text.
pub fn decimal(bytes: &[u8], precision: usize, scale: usize, out: &mut Vec<u8>) -> Result<()> {
    let mut all = String::with_capacity(precision);
    let negative = digits(bytes, precision, scale, |number, count| {
        if count > 0 {
            _ = std::fmt::Write::write_fmt(&mut all, format_args!("{number:0count$}"));
        }
    })?;
    let (whole, fraction) = all.split_at_checked(precision - scale).ok_or_else(garbled)?;
    let whole = whole.trim_start_matches('0');
    out.extend(if negative { &b"-"[..] } else { b"" });
    out.extend(if whole.is_empty() { b"0" } else { whole.as_bytes() });
    if scale > 0 {
        out.push(b'.');
        out.extend(fraction.bytes());
    }
    Ok(())
}

/// What MySQL calls latin1 is Windows-1252, with a character for every byte.
fn latin1(bytes: &[u8], out: &mut Vec<u8>) {
    const HIGH: [char; 32] = [
        '€', '\u{81}', '‚', 'ƒ', '„', '…', '†', '‡', 'ˆ', '‰', 'Š', '‹', 'Œ', '\u{8d}', 'Ž',
        '\u{8f}', '\u{90}', '‘', '’', '“', '”', '•', '–', '—', '˜', '™', 'š', '›', 'œ', '\u{9d}',
        'ž', 'Ÿ',
    ];
    for byte in bytes {
        let c = match byte {
            0x80..=0x9f => HIGH[usize::from(byte - 0x80)],
            _ => char::from(*byte),
        };
        out.extend(c.encode_utf8(&mut [0; 4]).bytes());
    }
}

/// What MariaDB made of a compressed column.
fn inflated(head: u8, packed: &[u8], out: &mut Vec<u8>) -> Result<()> {
    if head >> 4 != 8 {
        return Err(garbled());
    }
    let (length, packed) = packed.split_at_checked((head & 7).into()).ok_or_else(garbled)?;
    let length = length_of(length)?;
    let raw = head & 8 != 0;
    let reader: Box<dyn Read> = match raw {
        true => Box::new(flate2::read::DeflateDecoder::new(packed)),
        false => Box::new(flate2::read::ZlibDecoder::new(packed)),
    };
    let read = reader.take(length.min(LONGEST) as u64 + 1).read_to_end(out);
    match read {
        Ok(read) if read == length => Ok(()),
        _ => Err(crate::binlog::damaged("a compressed value is damaged")),
    }
}

/// MariaDB turns the parts of some UUIDs around, so that those made one after the other sort.
fn uuid(bytes: &[u8], out: &mut Vec<u8>) -> Result<()> {
    let mut id = [0; 16];
    id.get_mut(..bytes.len()).ok_or_else(garbled)?.copy_from_slice(bytes);
    if id[6] & 0x80 != 0 && id[8] & 0x80 == 0 {
        let stored = id;
        // Node, sequence, then the time from its highest part to its lowest.
        id[..4].copy_from_slice(&stored[12..]);
        id[4..6].copy_from_slice(&stored[10..12]);
        id[6..8].copy_from_slice(&stored[8..10]);
        id[8..10].copy_from_slice(&stored[6..8]);
        id[10..].copy_from_slice(&stored[..6]);
    }
    for (i, byte) in id.iter().enumerate() {
        out.extend(if matches!(i, 4 | 6 | 8 | 10) { &b"-"[..] } else { b"" });
        _ = write!(out, "{byte:02x}");
    }
    Ok(())
}

/// Whether `cell` has a value or null.
pub fn is_there(cell: &Cell) -> bool {
    matches!(cell, Cell::Null | Cell::Value(_))
}

/// The highest moment that MariaDB has, which stands for "still" in tables with old versions: of a
/// `timestamp(6)`, or the number of a transaction.
pub fn is_forever(cell: &Cell) -> bool {
    match cell {
        Cell::Value(v) if v.len() == 7 => {
            matches!(v[..4], [0x7f | 0xff, 0xff, 0xff, 0xff]) && v[4..] == [0x0f, 0x42, 0x3f]
        }
        Cell::Value(v) => v.len() == 8 && v.iter().all(|b| *b == 0xff),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A value as it would be read as text.
    fn text(column: &str, stored: (u8, u16), bytes: &[u8]) -> Result<String> {
        let kind = column.split(['(', ' ']).next().unwrap();
        let column = serde_json::json!({ "name": "c", "kind": kind, "ty": column });
        let column: Column = serde_json::from_value(column).unwrap();
        let stored = Stored { ty: stored.0, meta: stored.1 };
        let version = Version::read("8.4.0").unwrap();
        let values = Values::new(&column, &T::Text, stored, version).unwrap();
        let (mut scratch, mut out) = (vec![], vec![]);
        let raw = values.read(bytes, &mut scratch)?;
        values.text(raw, &mut out)?;
        Ok(String::from_utf8(out).unwrap())
    }

    #[test]
    fn times_of_old_tables() {
        let bytes = |n: i64, size: usize| n.to_le_bytes()[..size].to_vec();
        for (kind, ty, value, expected) in [
            ("time", ty::OLD_TIME, bytes(-8_385_959, 3), "-838:59:59"),
            ("time", ty::OLD_TIME, bytes(10_203, 3), "01:02:03"),
            ("datetime", ty::OLD_DATETIME, bytes(20_240_229_235_959, 8), "2024-02-29 23:59:59"),
            ("datetime", ty::OLD_DATETIME, bytes(0, 8), "0000-00-00 00:00:00"),
            ("timestamp", ty::OLD_TIMESTAMP, bytes(1_700_000_000, 4), "2023-11-14 22:13:20"),
            ("timestamp", ty::OLD_TIMESTAMP, bytes(0, 4), "0000-00-00 00:00:00"),
        ] {
            assert_eq!(text(kind, (ty, 0), &value).unwrap(), expected);
        }
    }

    #[test]
    fn names_that_the_table_lacks_are_refused() {
        let names = "enum('a','it''s','b\\\\n')";
        assert_eq!(text(names, (ty::ENUM, 0x100), &[2]).unwrap(), "it's");
        assert_eq!(text(names, (ty::ENUM, 0x100), &[3]).unwrap(), "b\\n");
        assert_eq!(text(names, (ty::ENUM, 0x100), &[0]).unwrap(), "");
        assert!(text(names, (ty::ENUM, 0x100), &[4]).is_err());
        assert_eq!(text("set('a','b')", (ty::SET, 0x100), &[3]).unwrap(), "a,b");
        assert!(text("set('a','b')", (ty::SET, 0x100), &[4]).is_err());
    }

    #[test]
    fn a_compressed_value_is_as_long_as_it_says() {
        use std::io::Write;
        let mut zlib = flate2::write::ZlibEncoder::new(vec![], flate2::Compression::fast());
        zlib.write_all(&[b'x'; 1000]).unwrap();
        let packed = zlib.finish().unwrap();
        let value = |length: u16| [&[0x82][..], &length.to_be_bytes(), &packed].concat();
        let read = |bytes: &[u8]| text("varchar(9)", (ty::VARCHAR_COMPRESSED, 2000), bytes);
        assert_eq!(read(&value(1000)).unwrap().len(), 1000);
        assert_eq!(read(b"\0plain").unwrap(), "plain");
        assert_eq!(read(b"").unwrap(), "");
        for bad in [value(999), value(1001), vec![0x82, 1], vec![0x42, 0, 1], vec![0x87]] {
            assert!(read(&bad).is_err(), "{:?}", &bad[..2.min(bad.len())]);
        }
    }
}
