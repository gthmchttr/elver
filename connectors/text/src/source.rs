//! Reading CSV: the header, what the first rows look like, and every row.

use crate::config::{Kind, Read, ENDINGS};
use crate::input::{rows, Row};
use crate::line::{self, Columns, Line, Shape};
use crate::split::split;
use crate::token::Dialect;
use crate::value;
use elver_files::cursor::Key;
use elver_files::input::{preamble, Head, Part};
use elver_files::list::Entry;
use elver_files::source::{self, At, Format, Guess, Looked, Opened};
use elver_files::value::{Bad, Reader, TextGuess, NULL_KEY};
use elver_sdk::protocol::{ColumnType, Field};
use elver_sdk::rows::Column;
use elver_sdk::{Cancel, Error, ErrorClass, Result};
use std::ops::ControlFlow::{Break, Continue};
use std::ops::Range;

#[derive(Clone)]
pub struct Text {
    pub config: Read,
}

#[derive(Default)]
pub struct Guessed(TextGuess);

impl Guess for Guessed {
    fn join(&mut self, other: &Self) {
        self.0.join(&other.0);
    }
    fn ty(&self) -> ColumnType {
        self.0.ty()
    }
}

pub struct CsvRow<'a> {
    row: &'a Row<'a>,
    /// Fields in every other row.
    width: usize,
    config: &'a Read,
    delimiter: u8,
}

impl source::Row for CsvRow<'_> {
    #[inline]
    fn wrong(&self, _: bool) -> Option<String> {
        let found = self.row.fields.len();
        if self.row.torn {
            Some("text after a closing quote".into())
        } else if found > self.width || (found < self.width && !self.config.short_rows) {
            let s = if found == 1 { "" } else { "s" };
            Some(format!("{found} field{s}, but the other rows have {}", self.width))
        } else {
            None
        }
    }

    fn place(&self, part: &Part) -> Result<At> {
        let first = part.line(self.row.line)?;
        // The last line of a file may lack its line break.
        let more = (self.row.until.lines - self.row.line).saturating_sub(1);
        Ok(At { unit: "line", first, last: first + more })
    }

    fn raw(&self) -> &[u8] {
        self.row.raw
    }

    fn pick(&self, columns: &[(usize, &str)]) -> Vec<u8> {
        let fields = columns.iter().map(|(i, _)| {
            let Some(f) = self.row.fields.get(*i) else { return &[][..] };
            let quote = usize::from(f.quoted);
            &self.row.buf[f.start as usize - quote..f.end as usize + quote]
        });
        fields.collect::<Vec<_>>().join(&self.delimiter)
    }

    #[inline]
    fn read(
        &self,
        column: usize,
        reader: &Reader,
        scratch: &mut Vec<u8>,
        out: &mut Column,
    ) -> Result<(), Bad> {
        let Some(field) = self.row.fields.get(column) else {
            if !reader.nullable {
                return Err(NULL_KEY);
            }
            out.append_null();
            return Ok(());
        };
        value::read(reader, self.row, field, &self.config.nulls, scratch, out)
    }

    fn key<'a>(
        &'a self,
        column: usize,
        reader: &Reader,
        scratch: &'a mut Vec<u8>,
    ) -> Result<Option<Key<'a>>, Bad> {
        let Some(field) = self.row.fields.get(column) else { return Ok(None) };
        let bytes = self.row.bytes(field);
        if self.config.nulls.matches(bytes, field.quoted) {
            return Ok(None);
        }
        let bytes = if field.doubled {
            value::unescape(self.row, field, scratch);
            scratch
        } else {
            bytes
        };
        Key::parse(reader, bytes).map(Some)
    }
}

/// A row of a line format, decoded.
pub struct LineRow<'a> {
    line: &'a Line<'a>,
    config: &'a Read,
}

impl source::Row for LineRow<'_> {
    fn wrong(&self, all: bool) -> Option<String> {
        match &self.line.wrong {
            Some((why, only_all)) if all || !only_all => Some(why.clone()),
            _ => None,
        }
    }
    fn place(&self, part: &Part) -> Result<At> {
        Ok(At { unit: "line", first: part.line(self.line.line)?, last: part.line(self.line.line)? })
    }
    fn raw(&self) -> &[u8] {
        self.line.raw
    }
    fn pick(&self, columns: &[(usize, &str)]) -> Vec<u8> {
        match self.config.kind {
            Kind::Logfmt => {
                let mut out = vec![];
                for (i, name) in columns {
                    let Some(Some(field)) = self.line.fields.get(*i) else { continue };
                    if !out.is_empty() {
                        out.push(b' ');
                    }
                    out.extend_from_slice(name.as_bytes());
                    out.push(b'=');
                    crate::format::logfmt_value(self.line.bytes(field), field.quoted, &mut out);
                }
                out
            }
            _ => {
                let mut out = vec![];
                for (i, _) in columns {
                    let value = self
                        .line
                        .fields
                        .get(*i)
                        .and_then(|f| *f)
                        .map(|f| self.line.bytes(&f))
                        .unwrap_or(&[]);
                    out.extend_from_slice(value);
                    if let Some(width) = self.config.widths.get(*i) {
                        let chars = String::from_utf8_lossy(value).chars().count();
                        out.extend(std::iter::repeat_n(b' ', width.saturating_sub(chars)));
                    }
                }
                out
            }
        }
    }
    fn read(
        &self,
        column: usize,
        reader: &Reader,
        scratch: &mut Vec<u8>,
        out: &mut Column,
    ) -> Result<(), Bad> {
        let Some(Some(field)) = self.line.fields.get(column) else {
            if !reader.nullable {
                return Err(NULL_KEY);
            }
            out.append_null();
            return Ok(());
        };
        let bytes = self.line.bytes(field);
        if self.config.nulls.matches(bytes, field.quoted) {
            if !reader.nullable {
                return Err(NULL_KEY);
            }
            out.append_null();
            return Ok(());
        }
        if let (Column::Text(out), ColumnType::Text) = (&mut *out, &reader.ty) {
            let text = std::str::from_utf8(bytes).map_err(|_| elver_files::value::UTF8)?;
            out.append_value(text);
            return Ok(());
        }
        reader.read(bytes, scratch, out)
    }
    fn key<'a>(
        &'a self,
        column: usize,
        reader: &Reader,
        scratch: &'a mut Vec<u8>,
    ) -> Result<Option<Key<'a>>, Bad> {
        let Some(Some(field)) = self.line.fields.get(column) else { return Ok(None) };
        let bytes = self.line.bytes(field);
        if self.config.nulls.matches(bytes, field.quoted) {
            return Ok(None);
        }
        let _ = scratch;
        Key::parse(reader, bytes).map(Some)
    }
}

/// A row of whichever format the stream is in.
pub enum AnyRow<'a> {
    Csv(CsvRow<'a>),
    Line(LineRow<'a>),
}

impl source::Row for AnyRow<'_> {
    fn wrong(&self, all: bool) -> Option<String> {
        match self {
            AnyRow::Csv(row) => row.wrong(all),
            AnyRow::Line(row) => row.wrong(all),
        }
    }
    fn place(&self, part: &Part) -> Result<At> {
        match self {
            AnyRow::Csv(row) => row.place(part),
            AnyRow::Line(row) => row.place(part),
        }
    }
    fn raw(&self) -> &[u8] {
        match self {
            AnyRow::Csv(row) => row.raw(),
            AnyRow::Line(row) => row.raw(),
        }
    }
    fn pick(&self, columns: &[(usize, &str)]) -> Vec<u8> {
        match self {
            AnyRow::Csv(row) => row.pick(columns),
            AnyRow::Line(row) => row.pick(columns),
        }
    }
    fn read(
        &self,
        column: usize,
        reader: &Reader,
        scratch: &mut Vec<u8>,
        out: &mut Column,
    ) -> Result<(), Bad> {
        match self {
            AnyRow::Csv(row) => row.read(column, reader, scratch, out),
            AnyRow::Line(row) => row.read(column, reader, scratch, out),
        }
    }
    fn key<'a>(
        &'a self,
        column: usize,
        reader: &Reader,
        scratch: &'a mut Vec<u8>,
    ) -> Result<Option<Key<'a>>, Bad> {
        match self {
            AnyRow::Csv(row) => row.key(column, reader, scratch),
            AnyRow::Line(row) => row.key(column, reader, scratch),
        }
    }
}

impl Text {
    fn shape(&self) -> Shape<'_> {
        match self.config.kind {
            Kind::Fixed => {
                Shape::Fixed { widths: &self.config.widths, short_rows: self.config.short_rows }
            }
            _ => Shape::Logfmt,
        }
    }

    /// Looking at a fixed-width or logfmt file: its columns and what the first rows say.
    fn look_lines(&self, file: &Opened, sample: u64, cancel: &Cancel) -> Result<Looked<Guessed>> {
        let (config, entry) = (&self.config, &file.entry);
        let skipped = preamble(&file.after(Head::default()), config.skip_rows)
            .map_err(|e| e.context(&entry.name))?;
        let mut columns = match config.kind {
            Kind::Logfmt => Columns::Growing(vec![], false),
            _ => Columns::Known(config.columns.clone().unwrap_or_default()),
        };
        let mut guesses: Vec<Guessed> = vec![];
        let (mut head, mut count, mut counted) = (skipped, 0u64, true);
        let mut last = 0u64;
        let mut first = true;
        let mut names: Option<Vec<String>> = config.columns.clone();
        line::lines(
            &file.after(skipped),
            &self.shape(),
            &mut columns,
            Some(sample.max(1)),
            cancel,
            |row| {
                let is_first = first;
                first = false;
                last = row.until.bytes;
                if is_first && config.kind == Kind::Fixed && config.header {
                    head = Head {
                        bytes: skipped.bytes + row.until.bytes,
                        lines: skipped.lines + row.until.lines,
                    };
                    if names.is_none() {
                        names = Some(self.fixed_header(entry, row)?);
                    }
                    return Ok(Continue(()));
                }
                if config.kind == Kind::Fixed && names.is_none() {
                    names = Some((1..=config.widths.len()).map(|i| format!("column{i}")).collect());
                }
                if row.blank() {
                    return Ok(Continue(()));
                }
                if count >= sample {
                    counted = false;
                    return Ok(Break(()));
                }
                let width = match config.kind {
                    Kind::Logfmt => row.fields.len(),
                    _ => names.as_ref().map_or(0, Vec::len),
                };
                guesses.resize_with(width, Guessed::default);
                if row.wrong.is_none() {
                    for (field, guess) in row.fields.iter().zip(&mut guesses) {
                        if let Some(field) = field {
                            let bytes = row.bytes(field);
                            if !config.nulls.matches(bytes, field.quoted) {
                                guess.0.add(bytes);
                            }
                        }
                    }
                }
                count += 1;
                Ok(Continue(()))
            },
        )?;
        let names = match config.kind {
            Kind::Logfmt => {
                let names = columns.names().to_vec();
                (!names.is_empty()).then_some(names)
            }
            _ => names.or_else(|| {
                Some((1..=config.widths.len()).map(|i| format!("column{i}")).collect())
            }),
        };
        guesses.resize_with(names.as_ref().map_or(0, Vec::len), Guessed::default);
        if !counted {
            count = file.estimate(count, skipped.bytes + last - head.bytes);
        }
        let columns = names.map(|n| n.into_iter().zip(guesses).collect());
        Ok(Looked { head, columns, rows: count, whole: false })
    }

    fn fixed_header(&self, entry: &Entry, row: &Line) -> Result<Vec<String>> {
        let mut names: Vec<String> = vec![];
        for (i, field) in row.fields.iter().enumerate() {
            let name = field
                .map(|f| String::from_utf8_lossy(row.bytes(&f)).into_owned())
                .unwrap_or_default();
            let name = if name.is_empty() { format!("column{}", i + 1) } else { name };
            if names.contains(&name) {
                return Err(Error::new(
                    ErrorClass::Schema,
                    format!(
                        "{}: two columns are both called {name:?}; name them yourself with columns",
                        entry.name
                    ),
                ));
            }
            names.push(name);
        }
        Ok(names)
    }
}

impl Format for Text {
    const NAME: &'static str = "text";
    const ENDINGS: &'static [&'static str] = &ENDINGS;
    fn has_header(&self) -> bool {
        // Logfmt rows say their own columns, like JSON; the others say them once.
        self.config.kind != Kind::Logfmt
    }
    fn raw(&self) -> &'static str {
        self.config.kind.name()
    }
    type Guess = Guessed;
    type Row<'a> = AnyRow<'a>;

    fn look(&self, file: &Opened, sample: u64, cancel: &Cancel) -> Result<Looked<Guessed>> {
        if !matches!(self.config.kind, Kind::Csv | Kind::Tsv) {
            return self.look_lines(file, sample, cancel);
        }
        let (config, entry) = (&self.config, &file.entry);
        let skipped = preamble(&file.after(Head::default()), config.skip_rows)
            .map_err(|e| e.context(&entry.name))?;
        let mut names = config.columns.clone();
        let mut guesses = vec![];
        let (mut head, mut count, mut counted) = (skipped, 0, true);
        let mut scratch = vec![];
        let mut last = 0;
        rows(&file.after(skipped), config.dialect(&entry.name), cancel, |row| {
            let first = last == 0;
            last = row.until.bytes;
            if first && config.header {
                names = Some(self.header(entry, row)?);
                head = Head {
                    bytes: skipped.bytes + row.until.bytes,
                    lines: skipped.lines + row.until.lines,
                };
                return Ok(Continue(()));
            }
            let width = row.fields.len();
            let names =
                names.get_or_insert_with(|| (1..=width).map(|i| format!("column{i}")).collect());
            guesses.resize_with(names.len(), Guessed::default);
            if count >= sample {
                counted = false;
                return Ok(Break(()));
            }
            // Wrong rows are reported when they are read, with their line.
            let whole = width == names.len() || (config.short_rows && width < names.len());
            if !row.torn && whole && !(names.len() > 1 && row.blank()) {
                for (field, guess) in row.fields.iter().zip(&mut guesses) {
                    if !config.nulls.matches(row.bytes(field), field.quoted) {
                        value::unescape(row, field, &mut scratch);
                        guess.0.add(&scratch);
                    }
                }
            }
            count += 1;
            Ok(Continue(()))
        })?;
        guesses.resize_with(names.as_ref().map_or(0, Vec::len), Guessed::default);
        if !counted {
            count = file.estimate(count, skipped.bytes + last - head.bytes);
        }
        let columns = names.map(|n| n.into_iter().zip(guesses).collect());
        Ok(Looked { head, columns, rows: count, whole: false })
    }

    fn split(
        &self,
        file: &Opened,
        range: Range<u64>,
        pieces: u64,
        cancel: &Cancel,
    ) -> Result<Vec<Range<u64>>> {
        match self.config.kind {
            // One row per line, so any line break is a place to cut.
            Kind::Csv => {
                split(&file.file, range, self.config.dialect(&file.entry.name), pieces, cancel)
            }
            _ => line::split_lines(&file.file, range, pieces, cancel),
        }
    }

    fn rows(
        &self,
        part: &Part,
        width: usize,
        columns: &[Field],
        cancel: &Cancel,
        mut each: impl FnMut(&AnyRow<'_>) -> Result<()>,
    ) -> Result<()> {
        match self.config.kind {
            Kind::Csv | Kind::Tsv => {
                let dialect = self.config.dialect(&part.name);
                rows(part, dialect, cancel, |row| {
                    // An empty line is no row, unless a row is one column that may be null.
                    if row.fields.len() == width || !row.blank() {
                        let row = CsvRow {
                            row,
                            width,
                            config: &self.config,
                            delimiter: dialect.delimiter,
                        };
                        each(&AnyRow::Csv(row))?;
                    }
                    Ok(Continue(()))
                })
            }
            Kind::Fixed => {
                let mut known = Columns::Known(vec![]);
                line::lines(part, &self.shape(), &mut known, None, cancel, |row| {
                    if !row.blank() {
                        each(&AnyRow::Line(LineRow { line: row, config: &self.config }))?;
                    }
                    Ok(Continue(()))
                })
            }
            Kind::Logfmt => {
                let names = columns.iter().map(|f| f.name.clone()).collect();
                let mut known = Columns::Known(names);
                line::lines(part, &self.shape(), &mut known, None, cancel, |row| {
                    if !row.blank() {
                        each(&AnyRow::Line(LineRow { line: row, config: &self.config }))?;
                    }
                    Ok(Continue(()))
                })
            }
        }
    }

    fn header(&self, file: &str, columns: &[(usize, &str)]) -> Option<Vec<u8>> {
        match self.config.kind {
            Kind::Logfmt => return None,
            Kind::Fixed => {
                if !self.config.header {
                    return None;
                }
                let mut out = vec![];
                for (i, name) in columns {
                    out.extend_from_slice(name.as_bytes());
                    if let Some(width) = self.config.widths.get(*i) {
                        let chars = name.chars().count();
                        out.extend(std::iter::repeat_n(b' ', width.saturating_sub(chars)));
                    }
                }
                out.push(b'\n');
                return Some(out);
            }
            Kind::Csv | Kind::Tsv => {}
        }
        let Dialect { delimiter, quote } = self.config.dialect(file);
        let name = |(_, name): &(usize, &str)| match quote.map(char::from) {
            Some(q) if name.contains([q, delimiter.into(), '\n', '\r']) => {
                format!("{q}{}{q}", name.replace(q, &format!("{q}{q}")))
            }
            _ => String::from(*name),
        };
        let names: Vec<_> = columns.iter().map(name).collect();
        let line = names.join(&char::from(delimiter).to_string()) + "\n";
        self.config.header.then(|| line.into())
    }
}

impl Text {
    fn header(&self, entry: &Entry, row: &Row) -> Result<Vec<String>> {
        let failed =
            |why: String| Err(Error::new(ErrorClass::Schema, format!("{}: {why}", entry.name)));
        if row.torn {
            return failed("the header has text after a closing quote".into());
        }
        let mut names: Vec<String> = vec![];
        let mut scratch = vec![];
        for (i, field) in row.fields.iter().enumerate() {
            value::unescape(row, field, &mut scratch);
            let Ok(name) = std::str::from_utf8(&scratch) else {
                return failed("the header is not valid UTF-8".into());
            };
            if name.contains('\r') && !field.quoted {
                return failed("lines end with CR only, as on very old Macs; convert them".into());
            }
            let name = if name.is_empty() { format!("column{}", i + 1) } else { name.into() };
            if let Some(other) = names.iter().position(|n| *n == name) {
                let (a, b) = (other + 1, i + 1);
                return failed(format!(
                    "columns {a} and {b} are both called {name:?}; name them yourself with \
                     header: false, skip_rows: {} and columns",
                    self.config.skip_rows + row.until.lines
                ));
            }
            names.push(name);
        }
        let single =
            names.len() == 1 && self.config.delimiter.is_none() && self.config.kind == Kind::Csv;
        if let Some(other) = [';', '\t', '|'].into_iter().find(|c| single && names[0].contains(*c))
        {
            return failed(format!(
                "there seems to be one column, but its name contains {other:?}; set \
                 delimiter: {other:?}, or delimiter: \",\" if this is right"
            ));
        }
        Ok(names)
    }
}
