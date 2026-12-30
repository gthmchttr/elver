//! JSON: which columns there are, and values as exactly what they say.

pub mod parse;
pub mod write;

use crate::escape::unescape;
use crate::source::Guess;
use crate::value::{decimal, exact_float, integer, special_float, Bad, Reader, TextGuess, UTF8};
use elver_sdk::protocol::ColumnType;
use elver_sdk::rows::Column;
use parse::{Kind, Value};

/// What a column contains, as far as looked at.
pub struct Seen {
    bools: bool,
    numbers: bool,
    texts: bool,
    /// NaN and the infinities, which JSON can only write as text.
    special: bool,
    nested: bool,
    whole: bool,
    exact: bool,
    dates: TextGuess,
}

impl Default for Seen {
    fn default() -> Self {
        Self {
            bools: false,
            numbers: false,
            texts: false,
            special: false,
            nested: false,
            whole: true,
            exact: true,
            dates: TextGuess::dates(),
        }
    }
}

impl Seen {
    pub fn add(&mut self, buf: &[u8], value: &Value, scratch: &mut Vec<u8>) {
        let bytes = &buf[value.start as usize..value.end as usize];
        match value.kind {
            Kind::Missing | Kind::Null => {}
            Kind::True | Kind::False => self.bools = true,
            Kind::Nested => self.nested = true,
            Kind::Number => {
                self.numbers = true;
                self.whole &= integer(bytes, true).is_ok();
                self.exact &= exact_float(bytes).is_ok();
            }
            Kind::Text { .. } if special_float(bytes, true).is_some() => self.special = true,
            Kind::Text { escaped } => {
                self.texts = true;
                // Dates have nothing to escape, though some programs escape the slash anyway.
                let plain =
                    if escaped && unescape(bytes, scratch).is_ok() { scratch } else { bytes };
                self.dates.add(plain);
            }
        }
    }
}

impl Guess for Seen {
    fn join(&mut self, other: &Self) {
        self.bools |= other.bools;
        self.numbers |= other.numbers;
        self.texts |= other.texts;
        self.special |= other.special;
        self.nested |= other.nested;
        self.whole &= other.whole;
        self.exact &= other.exact;
        self.dates.join(&other.dates);
    }

    fn ty(&self) -> ColumnType {
        let texts = self.texts || (self.special && !self.numbers);
        match (self.bools, self.numbers, texts, self.nested) {
            (true, false, false, false) if !self.special => ColumnType::Bool,
            (false, true, false, false) if self.whole && !self.special => ColumnType::Int64,
            (false, true, false, false) if self.exact => ColumnType::Float64,
            (false, true, false, false) => ColumnType::NumericText,
            (false, false, true, false) if self.special => ColumnType::Text,
            (false, false, true, false) => self.dates.ty(),
            // Different kinds, or nothing but null. This holds whatever is there and may come.
            _ => ColumnType::Json,
        }
    }
}

/// What [`Value`]s are places in.
#[derive(Debug, Clone, Copy)]
pub struct Doc<'a> {
    pub buf: &'a [u8],
    /// The same as text, if all of it is valid. Checking once is far cheaper than per value.
    pub text: Option<&'a str>,
}

impl<'a> Doc<'a> {
    /// `None` if it is not UTF-8.
    #[inline]
    pub fn text(&self, start: u32, end: u32) -> Option<&'a str> {
        let (start, end) = (start as usize, end as usize);
        match self.text {
            Some(text) => text.get(start..end),
            None => std::str::from_utf8(&self.buf[start..end]).ok(),
        }
    }

    /// Appends a value, or nothing at all if it does not fit.
    #[inline]
    pub fn read(
        &self,
        value: &Value,
        reader: &Reader,
        scratch: &mut Vec<u8>,
        out: &mut Column,
    ) -> Result<(), Bad> {
        let (start, end) = (value.start, value.end);
        let bytes = &self.buf[start as usize..end as usize];
        // Inferred types take only the kind of value they were inferred from.
        let strict = reader.strict;
        match (&reader.ty, value.kind) {
            // Where the user asks for json, null is the value null, as a missing key says enough. The
            // sink writes it that way too.
            (ColumnType::Json, Kind::Null) if !strict => {
                let Column::Text(out) = out else { unreachable!("json is text") };
                out.append_value("null");
            }
            (_, Kind::Missing | Kind::Null) => reader.null(out)?,
            (ColumnType::Json, kind) => {
                let Column::Text(out) = out else { unreachable!("json is text") };
                // With its quotes.
                let quote = u32::from(matches!(kind, Kind::Text { .. }));
                out.append_value(self.text(start - quote, end + quote).ok_or(UTF8)?);
            }
            (ColumnType::Text, Kind::Text { escaped: false }) => {
                let Column::Text(out) = out else { unreachable!("text is text") };
                out.append_value(self.text(start, end).ok_or(UTF8)?);
            }
            (ty, Kind::Text { escaped }) => {
                let number = matches!(ty, ColumnType::Float64 | ColumnType::NumericText);
                if strict && number && special_float(bytes, true).is_none() {
                    return Err("text, not a number");
                }
                if strict && matches!(ty, ColumnType::Int64 | ColumnType::Bool) {
                    return Err("text, unlike the first rows");
                }
                if *ty == ColumnType::Binary && bytes.starts_with(br"\\") {
                    // `\\x00ff`, where the first backslash is there for the second.
                    return reader.read(&bytes[1..], scratch, out);
                }
                if escaped {
                    let mut plain = std::mem::take(scratch);
                    let read = unescape(bytes, &mut plain)
                        .and_then(|()| reader.read(&plain, &mut vec![], out));
                    *scratch = plain;
                    return read;
                }
                reader.read(bytes, scratch, out)?;
            }
            (ColumnType::Int64, Kind::Number) if strict => reader.read(bytes, scratch, out)?,
            (ColumnType::Float64, Kind::Number) if strict => {
                let Column::Float64(out) = out else { unreachable!("double is double") };
                out.append_value(exact_float(bytes)?);
            }
            (ColumnType::NumericText, Kind::Number) => {
                let far = |_| "an exponent out of reach";
                reader.read(bytes, scratch, out).map_err(far)?;
            }
            (ColumnType::Bool, Kind::True | Kind::False) => reader.read(bytes, scratch, out)?,
            (_, Kind::Nested) if strict || reader.ty != ColumnType::Text => {
                return Err("an object or a list, which only json and text can hold");
            }
            (ColumnType::Text, _) if strict => return Err("not text, unlike the first rows"),
            (ColumnType::Uuid | ColumnType::Binary, _) => return Err("not text"),
            (ColumnType::Int16 | ColumnType::Int32 | ColumnType::Int64, Kind::Number)
                if integer(bytes, true).is_err() =>
            {
                // Many programs write 7 as 7.0 once a column has nulls in it.
                let whole =
                    decimal(bytes, 38, 0).map_err(|_| "not a whole number, or too large")?;
                reader.read(whole.to_string().as_bytes(), scratch, out)?;
            }
            _ => reader.read(bytes, scratch, out)?,
        }
        Ok(())
    }
}
