//! logfmt: `key=value key2="quoted \"value\"" flag` on each line. A key that cannot stand without
//! quotes is in them too.

use crate::config::{self, check_logfmt_sink, LOGFMT};
use elver_files::cursor::Key;
use elver_files::escape::{escape, quoted, unescape};
use elver_files::input::{bad, preamble, Head, Part};
use elver_files::keys::Keys;
use elver_files::lines::{self, Line};
use elver_files::source::{self, At, Format, Looked, Opened};
use elver_files::text;
use elver_files::value::{Bad, Reader, TextGuess, UTF8};
use elver_files::write::{Cells, Target};
use elver_sdk::arrow::record_batch::RecordBatch;
use elver_sdk::protocol::{ColumnType, Field};
use elver_sdk::rows::Column;
use elver_sdk::{Cancel, Result};
use serde_json::Value as Json;
use std::ops::ControlFlow::{Break, Continue};
use std::ops::Range;

const ONES: u64 = 0x0101_0101_0101_0101;

/// A key and its `=`, in quotes if it cannot stand without.
fn usual(name: &str) -> Vec<u8> {
    let mut out = vec![];
    if !name.is_empty() && !name.bytes().any(ends_key) {
        out.extend_from_slice(name.as_bytes());
    } else {
        quoted(name.as_bytes(), &mut out);
    }
    out.push(b'=');
    out
}

/// Spaces and control characters separate, and `=` and `"` mean something.
fn ends_key(b: u8) -> bool {
    b <= b' ' || b == b'=' || b == b'"'
}

/// The first space or control character from `at` on, or the end. Eight bytes at a time.
#[inline]
fn blank_from(line: &[u8], mut at: usize) -> usize {
    while let Some(part) = line.get(at..).and_then(|b| b.first_chunk::<8>()) {
        let x = u64::from_le_bytes(*part);
        // The top bit of every byte below 0x21. A borrow can set more only above the first.
        let hit = x.wrapping_sub(ONES * 0x21) & !x & (ONES * 0x80);
        if hit != 0 {
            return at + hit.trailing_zeros() as usize / 8;
        }
        at += 8;
    }
    let rest = line.get(at..).unwrap_or_default();
    at + rest.iter().position(|b| *b <= b' ').unwrap_or(rest.len())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
enum Kind {
    /// The line does not have this key.
    #[default]
    Missing,
    /// A key without `=`, which is true.
    Bare,
    Plain,
    /// Without the quotes. `escaped`: with at least one backslash.
    Quoted {
        escaped: bool,
    },
}

/// Where a value is in its line.
#[derive(Debug, Clone, Copy, Default)]
pub struct Value {
    start: u32,
    end: u32,
    kind: Kind,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Wrong {
    Syntax(&'static str),
    Twice(String),
    /// A key that has no column. A word without `=` may be any text, so it is not repeated.
    Unknown(Option<String>),
}

/// From the quote at `start` on: where the closing one is, and whether there are escapes before it.
#[inline]
fn closing(line: &[u8], start: usize) -> Result<(usize, bool), &'static str> {
    const OPEN: &str = "a quote is never closed";
    let (mut at, mut escaped) = (start + 1, false);
    loop {
        at += memchr::memchr2(b'"', b'\\', &line[at..]).ok_or(OPEN)?;
        if line[at] == b'"' {
            return Ok((at, escaped));
        }
        escaped = true;
        at += escape(line, at).unwrap_or(Err(OPEN))?;
    }
}

/// Takes a line apart. `values` gets one entry for each known key. The first problem counts, but
/// a key without a column must not hide another.
fn parse(line: &[u8], keys: &mut Keys, values: &mut Vec<Value>, keep_last: bool) -> Option<Wrong> {
    values.clear();
    values.resize(keys.names().len(), Value::default());
    let mut wrong: Option<Wrong> = None;
    let (mut at, mut n) = (0, 0);
    loop {
        while line.get(at).is_some_and(|b| *b <= b' ') {
            at += 1;
        }
        if at == line.len() {
            return wrong;
        }
        // The column, and the key if it has none.
        let (column, value) = match keys.expected(n, &line[at..]) {
            Some((column, length)) => {
                at += length;
                (Ok(column), true)
            }
            // A key in quotes, for the few names that need them.
            None if line[at] == b'"' => {
                let (end, _) = match closing(line, at) {
                    Ok(found) => found,
                    Err(why) => return Some(Wrong::Syntax(why)),
                };
                if line.get(end + 1) != Some(&b'=') {
                    return Some(Wrong::Syntax("text in quotes where a key is expected"));
                }
                let mut key = vec![];
                if let Err(why) = unescape(&line[at + 1..end], &mut key) {
                    return Some(Wrong::Syntax(why));
                }
                at = end + 2;
                let unknown = || Some(String::from_utf8_lossy(&key).into_owned());
                (keys.find(n, &key).ok_or_else(unknown), true)
            }
            None => {
                let rest = &line[at..];
                let length = rest.iter().position(|b| ends_key(*b)).unwrap_or(rest.len());
                let after = rest.get(length).copied();
                if length == 0 || after == Some(b'"') {
                    return Some(Wrong::Syntax("a quote or = where a key is expected"));
                }
                let key = &rest[..length];
                let value = after == Some(b'=');
                at += length + usize::from(value);
                let unknown = || value.then(|| String::from_utf8_lossy(key).into_owned());
                (keys.find(n, key).ok_or_else(unknown), value)
            }
        };
        let mut found = Value { start: at as u32, end: at as u32, kind: Kind::Bare };
        if value && line.get(at) == Some(&b'"') {
            let (end, escaped) = match closing(line, at) {
                Ok(found) => found,
                Err(why) => return Some(Wrong::Syntax(why)),
            };
            let kind = Kind::Quoted { escaped };
            found = Value { start: at as u32 + 1, end: end as u32, kind };
            at = end + 1;
            if line.get(at).is_some_and(|b| *b > b' ') {
                return Some(Wrong::Syntax("something follows a closing quote"));
            }
        } else if value {
            let end = blank_from(line, at);
            found = Value { start: at as u32, end: end as u32, kind: Kind::Plain };
            at = end;
        }
        match column {
            Ok(column) => {
                if column == values.len() {
                    values.push(Value::default());
                }
                if values[column].kind != Kind::Missing && !keep_last {
                    wrong = Some(Wrong::Twice(keys.names()[column].clone()));
                }
                values[column] = found;
            }
            Err(key) => {
                wrong.get_or_insert(Wrong::Unknown(key));
            }
        }
        n += 1;
    }
}

#[derive(Clone)]
pub struct Logfmt {
    pub config: config::Logfmt,
}

pub struct LogfmtRow<'a> {
    config: &'a config::Logfmt,
    line: &'a [u8],
    /// The line as text, if it is UTF-8.
    text: Option<&'a str>,
    values: &'a [Value],
    wrong: Option<Wrong>,
    /// Lines of the part before this one.
    number: u64,
}

impl<'a> LogfmtRow<'a> {
    fn new(
        config: &'a config::Logfmt,
        line: &Line<'a>,
        keys: &mut Keys,
        values: &'a mut Vec<Value>,
    ) -> Self {
        let content = line.content();
        let text = match line.text {
            Some(all) => all.get(line.start..line.start + content.len()),
            None => std::str::from_utf8(content).ok(),
        };
        let wrong = parse(content, keys, values, config.keep_last);
        Self { config, line: content, text, values, wrong, number: line.number }
    }

    fn bytes(&self, value: Value) -> &'a [u8] {
        &self.line[value.start as usize..value.end as usize]
    }

    /// The value without quotes and escapes, `None` if it is null.
    #[inline]
    fn plain<'s>(&self, column: usize, scratch: &'s mut Vec<u8>) -> Result<Option<&'s [u8]>, Bad>
    where
        'a: 's,
    {
        let value = self.values[column];
        let quoted = matches!(value.kind, Kind::Quoted { .. });
        let bytes: &[u8] = match value.kind {
            Kind::Missing => return Ok(None),
            Kind::Bare => return Ok(Some(b"true")),
            Kind::Quoted { escaped: true } => {
                unescape(self.bytes(value), scratch)?;
                scratch
            }
            _ => self.bytes(value),
        };
        Ok((!self.config.nulls.matches(bytes, quoted)).then_some(bytes))
    }
}

impl source::Row for LogfmtRow<'_> {
    #[inline]
    fn wrong(&self, all: bool) -> Option<String> {
        Some(match self.wrong.as_ref()? {
            Wrong::Syntax(why) => format!("not valid logfmt: {why}"),
            Wrong::Twice(key) => {
                format!("the key {key:?} is there twice; set duplicate_keys: last to take the last")
            }
            Wrong::Unknown(_) if !all => return None,
            Wrong::Unknown(key) => {
                let what = match key {
                    Some(key) => format!("the key {key:?} was"),
                    None => "a word without = was".into(),
                };
                format!(
                    "{what} not in the first rows, so there is no column for it; set its type in \
                     types, or a higher sample_rows"
                )
            }
        })
    }

    fn place(&self, part: &Part) -> Result<At> {
        let line = part.line(self.number)?;
        Ok(At { unit: "line", first: line, last: line })
    }

    fn raw(&self) -> &[u8] {
        self.line
    }

    fn pick(&self, columns: &[(usize, &str)]) -> Vec<u8> {
        let mut out = vec![];
        for (i, name) in columns {
            let value = self.values[*i];
            if value.kind == Kind::Missing {
                continue;
            }
            if !out.is_empty() {
                out.push(b' ');
            }
            if value.kind == Kind::Bare {
                out.extend_from_slice(name.as_bytes());
                continue;
            }
            out.extend(usual(name));
            let quote = usize::from(matches!(value.kind, Kind::Quoted { .. }));
            out.extend(&self.line[value.start as usize - quote..value.end as usize + quote]);
        }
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
        let value = self.values[column];
        // The usual case, checked as text once for the whole line.
        if let (
            Column::Text(out),
            ColumnType::Text,
            Kind::Plain | Kind::Quoted { escaped: false },
        ) = (&mut *out, &reader.ty, value.kind)
        {
            let quoted = value.kind != Kind::Plain;
            if !self.config.nulls.matches(self.bytes(value), quoted) {
                let range = value.start as usize..value.end as usize;
                let text = self.text.and_then(|t| t.get(range)).ok_or(UTF8);
                out.append_value(text.or_else(|_| utf8(self.bytes(value)))?);
                return Ok(());
            }
        }
        if let Kind::Quoted { escaped: true } = value.kind {
            let mut plain = std::mem::take(scratch);
            let read = match self.plain(column, &mut plain) {
                Ok(Some(bytes)) => reader.read(bytes, &mut vec![], out),
                Ok(None) => reader.null(out),
                Err(why) => Err(why),
            };
            *scratch = plain;
            return read;
        }
        match self.plain(column, &mut vec![])? {
            Some(bytes) => reader.read(bytes, scratch, out),
            None => reader.null(out),
        }
    }

    fn key<'a>(
        &'a self,
        column: usize,
        reader: &Reader,
        scratch: &'a mut Vec<u8>,
    ) -> Result<Option<Key<'a>>, Bad> {
        let value = self.plain(column, scratch)?;
        value.map(|v| Key::parse(reader, v)).transpose()
    }
}

fn utf8(bytes: &[u8]) -> Result<&str, Bad> {
    std::str::from_utf8(bytes).map_err(|_| UTF8)
}

impl Format for Logfmt {
    const NAME: &'static str = "logfmt";
    const ENDINGS: &'static [&'static str] = &LOGFMT;
    const HEADER: bool = false;
    const RAW: &'static str = "logfmt";
    type Guess = TextGuess;
    type Row<'a> = LogfmtRow<'a>;

    fn look(&self, file: &Opened, sample: u64, cancel: &Cancel) -> Result<Looked<TextGuess>> {
        let name = &file.entry.name;
        let head = preamble(&file.after(Head::default()), self.config.skip)
            .map_err(|e| e.context(name))?;
        let part = file.after(head);
        let mut keys = Keys::growing(usual);
        let mut guesses: Vec<TextGuess> = vec![];
        let (mut rows, mut last, mut counted) = (0, 0, true);
        let (mut first_wrong, mut good) = (None, false);
        let (mut values, mut scratch) = (vec![], vec![]);
        lines::each(&part, cancel, |line| {
            if line.content().iter().all(|b| *b <= b' ') {
                return Ok(Continue(()));
            }
            if rows >= sample {
                counted = false;
                return Ok(Break(()));
            }
            rows += 1;
            last = line.until;
            let row = LogfmtRow::new(&self.config, line, &mut keys, &mut values);
            // Wrong rows are reported when they are read.
            if let Some(why) = source::Row::wrong(&row, true) {
                if first_wrong.is_none() {
                    let at = source::Row::place(&row, &part)?;
                    first_wrong = Some(format!("{} {}: {why}", at.unit, at.first));
                }
                return Ok(Continue(()));
            }
            good = true;
            guesses.resize_with(row.values.len(), TextGuess::default);
            for (column, guess) in guesses.iter_mut().enumerate() {
                if let Ok(Some(value)) = row.plain(column, &mut scratch) {
                    guess.add(value);
                }
            }
            Ok(Continue(()))
        })?;
        // With no good row, what could be read of the bad ones gives the columns, so that they are
        // reported like any other bad rows. With not even that, this is some other kind of file.
        if !good {
            if let Some(why) = first_wrong.filter(|_| keys.names().is_empty()) {
                return Err(bad(format!("{name}, {why}")));
            }
            guesses.resize_with(keys.names().len(), TextGuess::default);
        }
        if !counted {
            rows = file.estimate(rows, last);
        }
        let columns = (rows > 0).then(|| keys.names().iter().cloned().zip(guesses).collect());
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
        columns: &[Field],
        cancel: &Cancel,
        mut each: impl FnMut(&LogfmtRow<'_>) -> Result<()>,
    ) -> Result<()> {
        let mut keys = Keys::new(usual);
        for column in columns {
            keys.add(&column.name);
        }
        let mut values = vec![];
        lines::each(part, cancel, |line| {
            if line.content().iter().any(|b| *b > b' ') {
                each(&LogfmtRow::new(&self.config, line, &mut keys, &mut values))?;
            }
            Ok(Continue(()))
        })
    }
}

#[derive(Debug, Clone)]
pub struct Writer {
    /// Write null as an empty value instead of leaving its key out, so that every line names
    /// every column.
    every_key: bool,
}

impl Writer {
    pub fn new(config: &Json, every_key: bool) -> Result<Self> {
        check_logfmt_sink(config)?;
        Ok(Self { every_key })
    }
}

/// Appends text, in quotes if a reader needs them.
fn text_value(text: &[u8], out: &mut Vec<u8>) {
    let plain = !text.is_empty() && blank_from(text, 0) == text.len();
    if plain && memchr::memchr2(b'"', b'=', text).is_none() {
        out.extend_from_slice(text);
    } else {
        quoted(text, out);
    }
}

impl text::Format for Writer {
    const ENDINGS: &'static [&'static str] = &LOGFMT;
    const HEADER: bool = false;

    fn ending(&self) -> &'static str {
        LOGFMT[0]
    }

    fn start(&self, names: &[String], _: &[Target], _: &mut Vec<u8>) -> Result<()> {
        // A byte order mark at the start of a file is left out by readers.
        match names.iter().find(|n| n.starts_with('\u{feff}')) {
            Some(name) => {
                Err(bad(format!("column {name:?}: a key cannot begin with a byte order mark")))
            }
            None => Ok(()),
        }
    }

    fn rows(
        &self,
        names: &[String],
        batch: &RecordBatch,
        targets: &[Target],
        out: &mut Vec<u8>,
        mut full: impl FnMut(&mut Vec<u8>) -> Result<()>,
    ) -> Result<()> {
        let keys: Vec<_> = names.iter().map(|n| usual(n)).collect();
        let columns: Vec<_> = targets.iter().map(|t| Cells::of(t, batch)).zip(&keys).collect();
        for row in 0..batch.num_rows() {
            let start = out.len();
            for (cells, key) in &columns {
                let null = cells.is_null(row);
                if null && !self.every_key {
                    continue;
                }
                if out.len() > start {
                    out.push(b' ');
                }
                out.extend_from_slice(key);
                if null {
                    continue;
                }
                if let Cells::Text(a) = cells {
                    text_value(a.value(row).as_bytes(), out);
                } else {
                    cells.show(row, b'T', out)?;
                }
            }
            // A line with nothing on it is no row. An empty value without quotes is null.
            if out.len() == start {
                out.extend_from_slice(keys.first().map_or(&b"\"\"="[..], |k| k));
            }
            out.push(b'\n');
            full(out)?;
        }
        Ok(())
    }
}
