//! Fixed-width lines: each column is at the same place in every line, counted in characters.

use crate::config::{self, FixedOut, FIXED};
use elver_files::cursor::Key;
use elver_files::input::{bad, preamble, Head, Part};
use elver_files::lines::{self, Line};
use elver_files::source::{self, At, Format, Looked, Opened};
use elver_files::text;
use elver_files::value::{Bad, Reader, TextGuess};
use elver_files::write::{Cells, Target};
use elver_sdk::arrow::record_batch::RecordBatch;
use elver_sdk::protocol::{ColumnType, Field};
use elver_sdk::rows::Column;
use elver_sdk::{Cancel, Result};
use std::ops::ControlFlow::{Break, Continue};
use std::ops::Range;

fn blank(c: char) -> bool {
    matches!(c, ' ' | '\t')
}

#[derive(Clone)]
pub struct Fixed {
    pub config: config::Fixed,
}

/// Where the columns of one line are.
#[derive(Default)]
struct Places {
    /// Bytes of each column, which may lie beyond the end of the line. Unused if the line is
    /// ASCII, where they are the characters.
    bytes: Vec<(usize, usize)>,
}

pub struct FixedRow<'a> {
    config: &'a config::Fixed,
    raw: &'a [u8],
    /// Empty if the line is not UTF-8.
    text: &'a str,
    invalid: bool,
    /// Where the columns are, in bytes.
    at: &'a [(usize, usize)],
    /// How many characters the line has, and where the last column ends in bytes.
    length: usize,
    end: usize,
    /// Lines of the part before this one.
    number: u64,
}

impl<'a> FixedRow<'a> {
    fn new(config: &'a config::Fixed, line: &Line<'a>, places: &'a mut Places) -> Self {
        let raw = line.content();
        let text = match line.text {
            Some(all) => all.get(line.start..line.start + raw.len()),
            None => std::str::from_utf8(raw).ok(),
        };
        let (invalid, text) = (text.is_none(), text.unwrap_or_default());
        let total = config.spans.last().map_or(0, |s| s.1);
        let (at, length, end) = if text.is_ascii() {
            (&config.spans[..], text.len(), total)
        } else {
            let mut rest = text.chars();
            let mut seen = 0;
            // Asked for in the order in which they are in the line.
            let mut byte = |character: usize| {
                if character > seen {
                    rest.nth(character - seen - 1);
                    seen = character;
                }
                text.len() - rest.as_str().len()
            };
            places.bytes.clear();
            places.bytes.extend(config.spans.iter().map(|(a, b)| (byte(*a), byte(*b))));
            let end = byte(total);
            (&places.bytes[..], text.chars().count(), end)
        };
        Self { config, raw, text, invalid, at, length, end, number: line.number }
    }

    /// The text of a column as it is loaded, `None` if the line ends before it.
    #[inline]
    fn value(&self, column: usize, trim: bool) -> Option<&'a str> {
        if self.config.spans[column].0 >= self.length {
            return None;
        }
        let (start, end) = self.at[column];
        let value = &self.text[start..end.min(self.text.len())];
        Some(if trim { value.trim_matches(blank) } else { value })
    }

    /// The value, `None` if it is null. Only text keeps its blanks, if at all.
    #[inline]
    fn loaded(&self, column: usize, ty: &ColumnType) -> Option<&'a str> {
        let value = self.value(column, self.config.trim || *ty != ColumnType::Text)?;
        (!self.config.nulls.matches(value.as_bytes(), false)).then_some(value)
    }
}

impl source::Row for FixedRow<'_> {
    #[inline]
    fn wrong(&self, _: bool) -> Option<String> {
        if self.invalid {
            return Some("not valid UTF-8, so where its columns are is not known".into());
        }
        let spans = &self.config.spans;
        if self.length < spans.last().map_or(0, |s| s.1) && !self.config.keep_short {
            let inside = spans.iter().position(|(a, b)| (*a + 1..*b).contains(&self.length))?;
            return Some(format!(
                "the line ends inside column {:?}; set short_rows: keep if its last column is \
                 not filled with blanks",
                self.config.names[inside]
            ));
        }
        let after = &self.text[self.end.min(self.text.len())..];
        if !self.config.ignore_long && !after.trim_start_matches(blank).is_empty() {
            return Some("something follows the last column".into());
        }
        None
    }

    fn place(&self, part: &Part) -> Result<At> {
        let line = part.line(self.number)?;
        Ok(At { unit: "line", first: line, last: line })
    }

    fn raw(&self) -> &[u8] {
        self.raw
    }

    fn pick(&self, columns: &[(usize, &str)]) -> Vec<u8> {
        let mut out = String::new();
        for (i, _) in columns {
            let (start, end) = self.config.spans[*i];
            let value = self.value(*i, false).unwrap_or_default();
            out.push_str(value);
            out.extend(std::iter::repeat_n(' ', end - start - value.chars().count()));
        }
        out.into_bytes()
    }

    #[inline]
    fn read(
        &self,
        column: usize,
        reader: &Reader,
        scratch: &mut Vec<u8>,
        out: &mut Column,
    ) -> Result<(), Bad> {
        let Some(value) = self.loaded(column, &reader.ty) else { return reader.null(out) };
        match (out, &reader.ty) {
            (Column::Text(out), ColumnType::Text) => {
                out.append_value(value);
                Ok(())
            }
            (out, _) => reader.read(value.as_bytes(), scratch, out),
        }
    }

    fn key<'a>(
        &'a self,
        column: usize,
        reader: &Reader,
        _: &'a mut Vec<u8>,
    ) -> Result<Option<Key<'a>>, Bad> {
        let value = self.loaded(column, &reader.ty);
        value.map(|v| Key::parse(reader, v.as_bytes())).transpose()
    }
}

impl Format for Fixed {
    const NAME: &'static str = "fixed-width";
    const ENDINGS: &'static [&'static str] = &FIXED;
    const HEADER: bool = true;
    const RAW: &'static str = "fixed";
    type Guess = TextGuess;
    type Row<'a> = FixedRow<'a>;

    fn look(&self, file: &Opened, sample: u64, cancel: &Cancel) -> Result<Looked<TextGuess>> {
        let config = &self.config;
        let head = preamble(&file.after(Head::default()), config.skip)
            .map_err(|e| e.context(&file.entry.name))?;
        let mut guesses = vec![TextGuess::default(); config.names.len()];
        let (mut rows, mut last, mut counted) = (0, 0, true);
        let mut places = Places::default();
        lines::each(&file.after(head), cancel, |line| {
            if line.content().is_empty() {
                return Ok(Continue(()));
            }
            if rows >= sample {
                counted = false;
                return Ok(Break(()));
            }
            rows += 1;
            last = line.until;
            let row = FixedRow::new(config, line, &mut places);
            // Wrong rows are reported when they are read.
            if source::Row::wrong(&row, false).is_none() {
                for (column, guess) in guesses.iter_mut().enumerate() {
                    if let Some(value) = row.loaded(column, &ColumnType::Int64) {
                        guess.add(value.as_bytes());
                    }
                }
            }
            Ok(Continue(()))
        })?;
        if !counted {
            rows = file.estimate(rows, last);
        }
        let columns = (rows > 0 || config.header)
            .then(|| config.names.iter().cloned().zip(guesses).collect());
        Ok(Looked { head, columns, rows, whole: false })
    }

    fn split(
        &self,
        file: &Opened,
        range: Range<u64>,
        pieces: u64,
        cancel: &Cancel,
    ) -> Result<Vec<Range<u64>>> {
        lines::cut(&file.after(Head { bytes: range.start, lines: 0 }), pieces, cancel)
    }

    fn rows(
        &self,
        part: &Part,
        _: usize,
        _: &[Field],
        cancel: &Cancel,
        mut each: impl FnMut(&FixedRow<'_>) -> Result<()>,
    ) -> Result<()> {
        let mut places = Places::default();
        lines::each(part, cancel, |line| {
            // A row of nulls is as long as any other, so an empty line is no row.
            if !line.content().is_empty() {
                each(&FixedRow::new(&self.config, line, &mut places))?;
            }
            Ok(Continue(()))
        })
    }

    fn header(&self, _: &str, columns: &[(usize, &str)]) -> Option<Vec<u8>> {
        let mut out = String::new();
        for (i, name) in columns {
            let (start, end) = self.config.spans[*i];
            out.push_str(name);
            out.extend(std::iter::repeat_n(
                ' ',
                (end - start).saturating_sub(name.chars().count()),
            ));
        }
        out.push('\n');
        self.config.header.then(|| out.into())
    }
}

#[derive(Debug, Clone)]
pub struct Writer {
    config: FixedOut,
}

/// A place in every line.
struct Slot<'a> {
    /// `None` for a gap.
    column: Option<(usize, &'a str)>,
    width: usize,
    /// Numbers end where the column does, everything else begins where it does.
    right: bool,
}

/// How wide the widest value of a type is, if there is one.
fn widest(ty: &ColumnType) -> Option<usize> {
    use ColumnType::*;
    Some(match ty {
        Bool => 5,
        Int16 => 6,
        Int32 => 11,
        Int64 => 20,
        Float32 => 17,
        Float64 => 25,
        Decimal { precision, scale } => {
            let digits = usize::from(*precision);
            let places = usize::from(scale.unsigned_abs());
            match scale {
                0.. => digits.max(places + 1) + usize::from(places > 0) + 1,
                _ => digits + places + 1,
            }
        }
        Date => 14,
        Time => 15,
        Timestamp { utc } => 29 + usize::from(*utc),
        Uuid => 36,
        Text | Json | Binary | NumericText => return None,
    })
}

fn numeric(ty: &ColumnType) -> bool {
    use ColumnType::*;
    matches!(ty, Int16 | Int32 | Int64 | Float32 | Float64 | Decimal { .. } | NumericText)
}

fn length(text: &[u8]) -> usize {
    // Bytes that continue a character do not count.
    text.iter().filter(|b| **b & 0xC0 != 0x80).count()
}

fn refuse<T>(column: &str, why: &str) -> Result<T> {
    Err(bad(format!("column {column:?}: {why}")))
}

/// Puts `text`, which is in `out` from `start` on, in its place in a column.
fn align(out: &mut Vec<u8>, start: usize, characters: usize, width: usize, right: bool) {
    let pad = width - characters;
    out.resize(out.len() + pad, b' ');
    if right && pad > 0 {
        let end = out.len() - pad;
        out.copy_within(start..end, start + pad);
        out[start..start + pad].fill(b' ');
    }
}

impl Writer {
    pub fn new(config: FixedOut) -> Result<Self> {
        Ok(Self { config })
    }

    fn slots<'a>(&self, names: &'a [String], columns: &[Target]) -> Result<Vec<Slot<'a>>> {
        let header = |name: &str| if self.config.header { name.chars().count() } else { 0 };
        let slot = |i: usize, width| {
            let column = Some((i, names[i].as_str()));
            Slot { column, width, right: numeric(&columns[i].ty) }
        };
        let Some(layout) = &self.config.layout else {
            let widths = columns.iter().zip(names).enumerate().map(|(i, (target, name))| {
                match widest(&target.ty) {
                    Some(width) => Ok(slot(i, width.max(header(name)))),
                    None => refuse(name, "its values have no widest one; set columns with widths"),
                }
            });
            return widths.collect();
        };
        // Exactly the columns of the files, or some would be missing without anyone noticing.
        let written = |name: &String| layout.iter().any(|(n, _)| n.as_ref() == Some(name));
        if let Some(name) = names.iter().find(|n| !written(n)) {
            return refuse(name, "columns gives it no width");
        }
        let find = |(name, width): &(Option<String>, usize)| {
            let Some(name) = name else {
                return Ok(Slot { column: None, width: *width, right: false });
            };
            match names.iter().position(|n| n == name) {
                Some(i) => Ok(slot(i, *width)),
                None => refuse(name, "columns names it, but it is not among the columns written"),
            }
        };
        layout.iter().map(find).collect()
    }
}

impl text::Format for Writer {
    const ENDINGS: &'static [&'static str] = &FIXED;
    const HEADER: bool = true;

    fn ending(&self) -> &'static str {
        FIXED[0]
    }

    fn start(&self, names: &[String], columns: &[Target], out: &mut Vec<u8>) -> Result<()> {
        let slots = self.slots(names, columns)?;
        if !self.config.header {
            return Ok(());
        }
        for Slot { column, width, right } in slots {
            let name = column.map_or("", |c| c.1);
            let characters = name.chars().count();
            if characters > width {
                return refuse(name, "its name is wider than its column, so no header can hold it");
            }
            if name.contains(['\n', '\r']) || name.starts_with('\u{feff}') {
                return refuse(name, "a header cannot hold this name");
            }
            let start = out.len();
            out.extend_from_slice(name.as_bytes());
            align(out, start, characters, width, right);
        }
        out.push(b'\n');
        Ok(())
    }

    fn rows(
        &self,
        names: &[String],
        batch: &RecordBatch,
        targets: &[Target],
        out: &mut Vec<u8>,
        mut full: impl FnMut(&mut Vec<u8>) -> Result<()>,
    ) -> Result<()> {
        let cells: Vec<_> = targets.iter().map(|t| Cells::of(t, batch)).collect();
        let slots = self.slots(names, targets)?;
        let null = self.config.null.as_bytes();
        for row in 0..batch.num_rows() {
            for (at, Slot { column, width, right }) in slots.iter().enumerate() {
                let (width, start) = (*width, out.len());
                let Some((i, name)) = *column else {
                    out.resize(start + width, b' ');
                    continue;
                };
                let cells = &cells[i];
                if cells.is_null(row) {
                    out.extend_from_slice(null);
                } else {
                    if let Cells::Text(a) = cells {
                        let value = a.value(row).as_bytes();
                        let edge = |b: Option<&u8>| matches!(b, Some(b' ' | b'\t'));
                        if edge(value.first()) || edge(value.last()) {
                            return refuse(
                                name,
                                "a value begins or ends with a blank, which a \
                                                 reader would take for filling",
                            );
                        }
                        if memchr::memchr2(b'\n', b'\r', value).is_some() {
                            return refuse(name, "a value contains a line break");
                        }
                        // It would be taken for the mark that says a file is UTF-8.
                        if at == 0 && value.starts_with("\u{feff}".as_bytes()) {
                            return refuse(name, "a value begins with a byte order mark");
                        }
                        out.extend_from_slice(value);
                    } else {
                        cells.show(row, b' ', out)?;
                    }
                    if out[start..] == *null {
                        let why = if null.is_empty() {
                            "empty text would be read as null; set null to another text"
                        } else {
                            "a value is the same as the text for null"
                        };
                        return refuse(name, why);
                    }
                }
                let written = &out[start..];
                // Never more characters than bytes, so most need no count.
                let characters = if written.len() <= width && written.is_ascii() {
                    written.len()
                } else {
                    length(written)
                };
                if characters > width {
                    let why = format!(
                        "a value is {characters} characters wide, more than the {width} of its \
                         column; set a larger width in columns"
                    );
                    return refuse(name, &why);
                }
                align(out, start, characters, width, *right);
            }
            out.push(b'\n');
            full(out)?;
        }
        Ok(())
    }
}
