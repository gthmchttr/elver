//! Reading CSV: the header, what the first rows look like, and every row.

use crate::config::{Read, ENDINGS};
use crate::input::{rows, Row};
use crate::split::split;
use crate::value;
use elver_files::cursor::Key;
use elver_files::input::{preamble, Head, Part};
use elver_files::list::Entry;
use elver_files::source::{self, Format, Guess, Looked, Opened};
use elver_files::value::{Bad, Reader, TextGuess};
use elver_sdk::protocol::{ColumnType, Field};
use elver_sdk::rows::Column;
use elver_sdk::{Cancel, Error, ErrorClass, Result};
use std::ops::ControlFlow::{Break, Continue};
use std::ops::Range;

#[derive(Clone)]
pub struct Csv {
    pub config: Read,
}

#[derive(Default)]
pub struct Text(TextGuess);

impl Guess for Text {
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
    nulls: &'a value::Nulls,
}

impl source::Row for CsvRow<'_> {
    #[inline]
    fn wrong(&self, _: bool) -> Option<String> {
        let found = self.row.fields.len();
        if self.row.torn {
            Some("text after a closing quote".into())
        } else if found != self.width {
            Some(format!("{found} fields, but the other rows have {}", self.width))
        } else {
            None
        }
    }

    fn place(&self, part: &Part) -> Result<String> {
        Ok(format!("line {}", part.line(self.row.line)?))
    }

    #[inline]
    fn read(
        &self,
        column: usize,
        reader: &Reader,
        scratch: &mut Vec<u8>,
        out: &mut Column,
    ) -> Result<(), Bad> {
        value::read(reader, self.row, &self.row.fields[column], self.nulls, scratch, out)
    }

    fn key<'a>(
        &'a self,
        column: usize,
        reader: &Reader,
        scratch: &'a mut Vec<u8>,
    ) -> Result<Option<Key<'a>>, Bad> {
        let field = &self.row.fields[column];
        let bytes = self.row.bytes(field);
        if self.nulls.matches(bytes, field.quoted) {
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

impl Format for Csv {
    const NAME: &'static str = "CSV";
    const ENDINGS: &'static [&'static str] = &ENDINGS;
    const HEADER: bool = true;
    type Guess = Text;
    type Row<'a> = CsvRow<'a>;

    fn look(&self, file: &Opened, sample: u64, cancel: &Cancel) -> Result<Looked<Text>> {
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
            guesses.resize_with(names.len(), Text::default);
            if count >= sample {
                counted = false;
                return Ok(Break(()));
            }
            // Wrong rows are reported when they are read, with their line.
            if !row.torn && width == names.len() && !(width > 1 && row.blank()) {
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
        guesses.resize_with(names.as_ref().map_or(0, Vec::len), Text::default);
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
        split(&file.file, range, self.config.dialect(&file.entry.name), pieces, cancel)
    }

    fn rows(
        &self,
        part: &Part,
        width: usize,
        _: &[Field],
        cancel: &Cancel,
        mut each: impl FnMut(&CsvRow<'_>) -> Result<()>,
    ) -> Result<()> {
        rows(part, self.config.dialect(&part.name), cancel, |row| {
            // An empty line is no row, unless a row is one column that may be null.
            if row.fields.len() == width || !row.blank() {
                each(&CsvRow { row, width, nulls: &self.config.nulls })?;
            }
            Ok(Continue(()))
        })
    }
}

impl Csv {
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
        let single = names.len() == 1 && self.config.delimiter.is_none();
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
