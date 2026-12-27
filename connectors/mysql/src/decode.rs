//! From MySQL's binary rows to Arrow.

use crate::time::{self, DAY_MICROS};
use crate::wire::{garbled, Sent, Values};
use elver_sdk::rows::{is_json, Column};
use elver_sdk::{Error, Result};

const NOT_UTF8: Bad = Bad::Value("text that is not UTF-8");
const NOT_JSON: Bad = Bad::Value("text that is not JSON");
const NOT_BOOL: Bad = Bad::Value(
    "a number other than 0 and 1 in a column that is read as true or false; set `types` to \
     smallint for this column to read numbers",
);
const ZERO_DATE: Bad = Bad::Value(
    "a date without a day or month, such as 0000-00-00; set `zero_dates: as_null` to read it as null",
);
const NOT_A_TIME: Bad = Bad::Value(
    "a time below 0 or of 24 hours and more; set `types` to text for this column to read it",
);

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

/// A value as the server wrote it.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Raw<'a> {
    Int(i64),
    /// Above the highest signed number.
    Unsigned(u64),
    Float(f32),
    Double(f64),
    Bytes(&'a [u8]),
    Moment(Moment),
    /// Microseconds.
    Time(i64),
    /// The digits, and how many of them are behind the point.
    Decimal(i128, u8),
}

#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub struct Moment {
    pub year: u16,
    pub month: u8,
    pub day: u8,
    pub micros: i64,
}

impl Moment {
    fn days(self) -> Option<i32> {
        time::days(self.year, self.month, self.day)
    }
}

/// The next value of a row, which is not null.
#[inline]
pub fn next<'a>(values: &mut Values<'a>, sent: Sent) -> Result<Raw<'a>> {
    let Sent { ty, unsigned } = sent;
    Ok(match ty {
        // The names in the protocol are TINY, SHORT, YEAR, LONG, INT24 and LONGLONG.
        1 => {
            let value = values.array()?;
            Raw::Int(if unsigned { value[0].into() } else { i8::from_le_bytes(value).into() })
        }
        2 | 13 => {
            let value = values.array()?;
            Raw::Int(if unsigned || ty == 13 {
                u16::from_le_bytes(value).into()
            } else {
                i16::from_le_bytes(value).into()
            })
        }
        3 | 9 => {
            let value = values.array()?;
            Raw::Int(if unsigned {
                u32::from_le_bytes(value).into()
            } else {
                i32::from_le_bytes(value).into()
            })
        }
        8 => {
            let value = i64::from_le_bytes(values.array()?);
            match unsigned && value < 0 {
                true => Raw::Unsigned(value as u64),
                false => Raw::Int(value),
            }
        }
        4 => Raw::Float(f32::from_le_bytes(values.array()?)),
        5 => Raw::Double(f64::from_le_bytes(values.array()?)),
        // TIMESTAMP, DATE and DATETIME
        7 | 10 | 12 => Raw::Moment(moment(values)?),
        11 => Raw::Time(time(values)?),
        _ => Raw::Bytes(values.bytes()?.ok_or_else(garbled)?),
    })
}

/// Hours, minutes and seconds.
fn clock(bytes: &[u8]) -> i64 {
    let [hours, minutes, seconds] = [0, 1, 2].map(|i| i64::from(bytes[i]));
    ((hours * 60 + minutes) * 60 + seconds) * 1_000_000
}

fn micros(bytes: &[u8]) -> i64 {
    u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]).into()
}

/// What is zero at the end is left out.
fn moment(values: &mut Values) -> Result<Moment> {
    let [length] = values.array()?;
    let bytes = values.take(length.into())?;
    let mut out = Moment::default();
    if let [a, b, month, day, ..] = *bytes {
        (out.year, out.month, out.day) = (u16::from_le_bytes([a, b]), month, day);
    }
    match length {
        0 | 4 => {}
        7 => out.micros = clock(&bytes[4..]),
        11 => out.micros = clock(&bytes[4..]) + micros(&bytes[7..]),
        _ => return Err(garbled()),
    }
    Ok(out)
}

fn time(values: &mut Values) -> Result<i64> {
    let [length] = values.array()?;
    let bytes = values.take(length.into())?;
    let below = match length {
        0 => return Ok(0),
        8 | 12 => bytes[0] != 0,
        _ => return Err(garbled()),
    };
    let days = u32::from_le_bytes([bytes[1], bytes[2], bytes[3], bytes[4]]);
    let mut time = i64::from(days) * DAY_MICROS + clock(&bytes[5..]);
    if length == 12 {
        time += micros(&bytes[8..]);
    }
    Ok(if below { -time } else { time })
}

/// How to read the values of one column.
#[derive(Debug, Clone)]
pub struct Reader {
    /// Dates that are none are read as null.
    pub zero_is_null: bool,
    /// The server has not made sure that it is JSON.
    pub check_json: bool,
    /// A number whose zeros at the end only fill up the column.
    pub trim: bool,
    /// The server writes zeros in front of numbers.
    pub zerofill: bool,
}

impl Reader {
    /// Appends one value, or nothing if it is bad.
    #[inline]
    pub fn read(&self, value: Raw, to: &mut Column) -> std::result::Result<(), Bad> {
        match (to, value) {
            (Column::Int64(b), Raw::Int(v)) => b.append_value(v),
            (Column::Int32(b), Raw::Int(v)) => b.append_value(v.try_into().map_err(odd)?),
            (Column::Int16(b), Raw::Int(v)) => b.append_value(v.try_into().map_err(odd)?),
            (Column::Bool(b), Raw::Int(v @ 0..=1)) => b.append_value(v == 1),
            (Column::Bool(_), Raw::Int(_)) => return Err(NOT_BOOL),
            (Column::Bool(b), Raw::Bytes([v @ 0..=1])) => b.append_value(*v == 1),
            (Column::Text(b), Raw::Bytes(v)) => {
                let text = std::str::from_utf8(v).map_err(|_| NOT_UTF8)?;
                if self.check_json && !is_json(text) {
                    return Err(NOT_JSON);
                }
                let text = match self.trim {
                    true => text.trim_end_matches('0').trim_end_matches('.'),
                    false => text,
                };
                let text = match text.trim_start_matches('0') {
                    _ if !self.zerofill => text,
                    // One stays before the point.
                    digits if digits.is_empty() || digits.starts_with('.') => {
                        &text[(text.len() - digits.len()).saturating_sub(1)..]
                    }
                    digits => digits,
                };
                b.append_value(text);
            }
            (Column::Binary(b), Raw::Bytes(v)) => b.append_value(v),
            (Column::Decimal(b), Raw::Bytes(v)) => b.append_value(unscaled(v)?),
            (Column::Decimal(b), Raw::Decimal(v, _)) => b.append_value(v),
            (Column::Decimal(b), Raw::Int(v)) => b.append_value(v.into()),
            (Column::Decimal(b), Raw::Unsigned(v)) => b.append_value(v.into()),
            (Column::Float32(b), Raw::Float(v)) => b.append_value(v),
            (Column::Float64(b), Raw::Double(v)) => b.append_value(v),
            (Column::Date(b), Raw::Moment(v)) => match v.days() {
                Some(days) => b.append_value(days),
                None if self.zero_is_null => b.append_null(),
                None => return Err(ZERO_DATE),
            },
            (Column::Timestamp(b), Raw::Moment(v)) => match v.days() {
                Some(days) => b.append_value(i64::from(days) * DAY_MICROS + v.micros),
                None if self.zero_is_null => b.append_null(),
                None => return Err(ZERO_DATE),
            },
            (Column::Time(b), Raw::Time(v)) if (0..DAY_MICROS).contains(&v) => b.append_value(v),
            (Column::Time(_), Raw::Time(_)) => return Err(NOT_A_TIME),
            (Column::Uuid(b), Raw::Bytes(v)) => {
                let uuid = uuid(v).ok_or(Bad::Value("text that is not a UUID"))?;
                b.append_value(uuid).map_err(odd)?;
            }
            _ => return Err(garbled().into()),
        }
        Ok(())
    }
}

fn odd<E>(_: E) -> Bad {
    garbled().into()
}

/// The digits of a decimal without its point. The server writes all that belong to its scale.
fn unscaled(text: &[u8]) -> Result<i128> {
    let (below, digits) = match text {
        [b'-', digits @ ..] => (true, digits),
        _ => (false, text),
    };
    let mut value = 0u128;
    // 64 bits at a time are much faster than 128.
    for part in digits.chunks(19) {
        let (mut some, mut scale) = (0u64, 1u64);
        for digit in part.iter().filter(|d| **d != b'.') {
            if !digit.is_ascii_digit() {
                return Err(garbled());
            }
            some = some * 10 + u64::from(digit - b'0');
            scale *= 10;
        }
        let more = value.checked_mul(scale.into()).and_then(|v| v.checked_add(some.into()));
        value = more.ok_or_else(garbled)?;
    }
    let value = i128::try_from(value).map_err(|_| garbled())?;
    Ok(if below { -value } else { value })
}

fn uuid(text: &[u8]) -> Option<[u8; 16]> {
    let mut out = [0; 16];
    let mut digits = text.iter().filter(|d| **d != b'-');
    let mut digit = || (*digits.next()? as char).to_digit(16).map(|d| d as u8);
    for byte in &mut out {
        *byte = digit()? << 4 | digit()?;
    }
    (digits.next().is_none() && text.len() == 36).then_some(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read(ty: u8, unsigned: bool, bytes: &[u8]) -> Raw<'_> {
        let mut values = Values(bytes);
        let value = next(&mut values, Sent { ty, unsigned }).unwrap();
        assert!(values.0.is_empty());
        value
    }

    #[test]
    fn numbers_keep_their_sign_and_size() {
        assert_eq!(read(1, false, &[255]), Raw::Int(-1));
        assert_eq!(read(1, true, &[255]), Raw::Int(255));
        assert_eq!(read(2, true, &[255, 255]), Raw::Int(65_535));
        assert_eq!(read(13, false, &[0x6b, 8]), Raw::Int(2155));
        assert_eq!(read(9, false, &[0, 0, 0x80, 0xff]), Raw::Int(-8_388_608));
        assert_eq!(read(3, true, &[255; 4]), Raw::Int(4_294_967_295));
        assert_eq!(read(8, true, &[255; 8]), Raw::Unsigned(u64::MAX));
        assert_eq!(read(8, false, &[255; 8]), Raw::Int(-1));
        for (text, expected) in [
            ("-0.10", -10),
            ("99999999999999999999999999999999999999", 10i128.pow(38) - 1),
            ("-12345678901234567890.123456789012345678", -12345678901234567890123456789012345678),
        ] {
            assert_eq!(unscaled(text.as_bytes()).unwrap(), expected);
        }
        assert!(unscaled(b"1e5").is_err());
        assert!(unscaled(&[b'9'; 80]).is_err());
    }

    #[test]
    fn dates_and_times() {
        assert_eq!(read(12, false, &[0]), Raw::Moment(Moment::default()));
        let moment = Moment { year: 2024, month: 2, day: 3, micros: 3_723_000_005 };
        let bytes = [11, 0xe8, 7, 2, 3, 1, 2, 3, 5, 0, 0, 0];
        assert_eq!(read(7, false, &bytes), Raw::Moment(moment));
        assert_eq!(read(11, false, &[0]), Raw::Time(0));
        let bytes = [12, 1, 1, 0, 0, 0, 1, 0, 0, 5, 0, 0, 0];
        assert_eq!(read(11, false, &bytes), Raw::Time(-(25 * 3_600_000_000 + 5)));
        assert!(next(&mut Values(&[3, 0, 0, 0]), Sent { ty: 12, unsigned: false }).is_err());
    }

    #[test]
    fn uuids_have_one_form() {
        let text = b"00112233-4455-6677-8899-aabbccddeeff";
        assert_eq!(uuid(text).unwrap()[15], 0xff);
        assert_eq!(uuid(&text[1..]), None);
        assert_eq!(uuid(b"0011223344556677-8899-aabbccddeeff----"), None);
    }
}
