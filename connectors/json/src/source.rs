//! Reading JSON: which columns there are, and values as exactly what they say.

use crate::config::{Read, ENDINGS};
use crate::input::{geojson_records, next_line, records, Place, Record, Wrong};
use crate::parse::{unescape, Issue, Keys, Kind};
use elver_files::cursor::Key;
use elver_files::input::{bad, preamble, Head, Part};
use elver_files::source::{self, At, Format, Guess, Looked, Opened};
use elver_files::value::{
    decimal, exact_float, integer, special_float, Bad, Reader, TextGuess, NULL_KEY, UTF8,
};
use elver_sdk::protocol::{ColumnType, Field};
use elver_sdk::rows::Column;
use elver_sdk::{Cancel, Result};
use std::ops::ControlFlow::{Break, Continue};
use std::ops::Range;

#[derive(Clone)]
pub struct Json {
    pub config: Read,
}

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
    fn add(&mut self, record: &Record, column: usize, scratch: &mut Vec<u8>) {
        let value = &record.values[column];
        let bytes = &record.buf[value.start as usize..value.end as usize];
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

impl source::Row for Record<'_> {
    #[inline]
    fn wrong(&self, all: bool) -> Option<String> {
        Some(match self.wrong.as_ref()? {
            Wrong::Syntax(why) => format!("not valid JSON: {why}"),
            Wrong::Issue(Issue::NotAnObject) => "not an object, so it has no columns".into(),
            Wrong::Issue(Issue::Twice(key)) => format!("the key {key:?} is there twice"),
            Wrong::Issue(Issue::Unknown(key)) if all => format!(
                "the key {key:?} was not in the first rows, so there is no column for it; set its \
                 type in types, or a higher sample_rows"
            ),
            Wrong::Issue(Issue::Unknown(_)) => return None,
            Wrong::Geo(why) => why.clone(),
        })
    }

    fn place(&self, part: &Part) -> Result<At> {
        let (unit, n) = match self.place {
            Place::Line(line) => ("line", part.line(line)?),
            Place::Record(n) => ("record", n),
        };
        Ok(At { unit, first: n, last: n })
    }

    fn raw(&self) -> &[u8] {
        self.raw
    }

    fn pick(&self, columns: &[(usize, &str)]) -> Vec<u8> {
        let mut out = b"{".to_vec();
        for (i, name) in columns {
            let value = &self.values[*i];
            if value.kind == Kind::Missing {
                continue;
            }
            if out.len() > 1 {
                out.push(b',');
            }
            out.extend(serde_json::Value::from(*name).to_string().bytes());
            out.push(b':');
            let quote = usize::from(matches!(value.kind, Kind::Text { .. }));
            out.extend(&self.buf[value.start as usize - quote..value.end as usize + quote]);
        }
        out.push(b'}');
        out
    }

    #[inline]
    fn read(
        &self,
        column: usize,
        reader: &Reader,
        scratch: &mut Vec<u8>,
        out: &mut Column,
    ) -> Result<(), Bad> {
        let value = &self.values[column];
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
            (_, Kind::Missing | Kind::Null) if !reader.nullable => {
                return Err(NULL_KEY);
            }
            (_, Kind::Missing | Kind::Null) => out.append_null(),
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

    fn key<'a>(
        &'a self,
        column: usize,
        reader: &Reader,
        scratch: &'a mut Vec<u8>,
    ) -> Result<Option<Key<'a>>, Bad> {
        let value = &self.values[column];
        let bytes = &self.buf[value.start as usize..value.end as usize];
        let bytes = match value.kind {
            Kind::Missing | Kind::Null => return Ok(None),
            Kind::Text { escaped: true } => {
                unescape(bytes, scratch)?;
                scratch
            }
            _ => bytes,
        };
        Key::parse(reader, bytes).map(Some)
    }
}

impl Json {
    fn keys(&self, columns: &[Field]) -> Keys {
        let mut keys = Keys::default();
        for c in columns {
            keys.add(&c.name);
        }
        keys
    }

    pub fn cuts(&self, part: &Part, pieces: u64, cancel: &Cancel) -> Result<Vec<Range<u64>>> {
        let range = &part.range;
        let step = (range.end - range.start).div_ceil(pieces.max(1)).max(1);
        let mut cuts = vec![range.start];
        for i in 1..pieces {
            // One byte back, as a line may start right there.
            let cut = next_line(part, (range.start + i * step).min(range.end) - 1, cancel)?;
            if cut >= range.end {
                break;
            }
            if cut > cuts[cuts.len() - 1] {
                cuts.push(cut);
            }
        }
        let ends = cuts.iter().skip(1).copied().chain([range.end]);
        Ok(cuts.iter().copied().zip(ends).map(|(a, b)| a..b).collect())
    }
}

impl Format for Json {
    const NAME: &'static str = "JSON";
    const ENDINGS: &'static [&'static str] = &ENDINGS;
    const HEADER: bool = false;
    const RAW: &'static str = "json";
    type Guess = Seen;
    type Row<'a> = Record<'a>;

    fn look(&self, file: &Opened, sample: u64, cancel: &Cancel) -> Result<Looked<Seen>> {
        let name = &file.entry.name;
        let head = preamble(&file.after(Head::default()), 0).map_err(|e| e.context(name))?;
        let part = file.after(head);
        let mut keys = Keys::growing();
        let mut seen: Vec<Seen> = vec![];
        let (mut rows, mut last, mut counted) = (0, 0, true);
        let (mut first_wrong, mut good) = (None, false);
        let mut scratch = vec![];
        let geojson = self.config.geojson(name);
        if geojson && !self.config.records.is_empty() {
            return Err(elver_sdk::Error::config(
                "records and a .geojson file cannot be set together; GeoJSON features are the \
                 records, or set format: json",
            ));
        }
        let mut look = |record: &Record, _: &Keys| {
            if rows >= sample {
                counted = false;
                return Ok(Break(()));
            }
            rows += 1;
            last = record.until;
            // Wrong rows are reported when they are read.
            if let Some(why) = source::Row::wrong(record, true) {
                if first_wrong.is_none() {
                    first_wrong = Some({
                        let at = source::Row::place(record, &part)?;
                        format!("{} {}: {why}", at.unit, at.first)
                    });
                }
                return Ok(Continue(()));
            }
            good = true;
            seen.resize_with(record.values.len(), Seen::default);
            seen.iter_mut().enumerate().for_each(|(i, s)| s.add(record, i, &mut scratch));
            Ok(Continue(()))
        };
        let whole = if geojson {
            geojson_records(&part, &self.config.geometry, &mut keys, cancel, &mut look)?
        } else {
            records(&part, &self.config.records, self.config.list(), &mut keys, cancel, &mut look)?
        };
        if let Some(why) = first_wrong.filter(|_| !good) {
            let hint = if whole {
                ""
            } else {
                "; a file has one object on each line, or a list of objects. If the list is inside \
                 an object, set records to the keys that lead to it, like data.items"
            };
            return Err(bad(format!("{name}, {why}{hint}")));
        }
        if !counted {
            rows = file.estimate(rows, last);
        }
        let mut names = keys.names().to_vec();
        names.truncate(seen.len());
        let columns = (rows > 0).then(|| names.into_iter().zip(seen).collect());
        Ok(Looked { head, columns, rows, whole })
    }

    fn split(
        &self,
        file: &Opened,
        range: Range<u64>,
        pieces: u64,
        cancel: &Cancel,
    ) -> Result<Vec<Range<u64>>> {
        if self.config.geojson(&file.entry.name) {
            // A collection is read from start to end, as a list is.
            return Ok(vec![range]);
        }
        self.cuts(&file.after(Head { bytes: range.start, lines: 0 }), pieces, cancel)
    }

    fn rows(
        &self,
        part: &Part,
        _: usize,
        columns: &[Field],
        cancel: &Cancel,
        mut each: impl FnMut(&Record<'_>) -> Result<()>,
    ) -> Result<()> {
        let mut keys = self.keys(columns);
        if self.config.geojson(&part.name) {
            geojson_records(part, &self.config.geometry, &mut keys, cancel, |record, _| {
                each(record)?;
                Ok(Continue(()))
            })?;
        } else {
            records(
                part,
                &self.config.records,
                self.config.list(),
                &mut keys,
                cancel,
                |record, _| {
                    each(record)?;
                    Ok(Continue(()))
                },
            )?;
        }
        Ok(())
    }
}
