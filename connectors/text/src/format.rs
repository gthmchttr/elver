//! Writes batches as CSV text that reads back to exactly the same values.

use crate::config::{Align, Kind, Write as Settings, ENDINGS};
use elver_files::text;
use elver_files::write::{Cells, Target};
use elver_sdk::arrow::record_batch::RecordBatch;
use elver_sdk::{Error, Result};

/// One logfmt value: bare if it can be, else quoted with escapes. `quoted` forces quotes, as
/// empty text must not read back as null.
pub fn logfmt_value(value: &[u8], quoted: bool, out: &mut Vec<u8>) {
    let bare = !quoted
        && !value.is_empty()
        && value.iter().all(|b| !matches!(b, b' ' | b'\t' | b'=' | b'"' | b'\\') && *b >= 0x20);
    if bare {
        out.extend_from_slice(value);
        return;
    }
    out.push(b'"');
    for &b in value {
        match b {
            b'"' => out.extend_from_slice(b"\\\""),
            b'\\' => out.extend_from_slice(b"\\\\"),
            b'\n' => out.extend_from_slice(b"\\n"),
            b'\r' => out.extend_from_slice(b"\\r"),
            b'\t' => out.extend_from_slice(b"\\t"),
            0x00..=0x1f => out.extend_from_slice(format!("\\u{b:04x}").as_bytes()),
            _ => out.push(b),
        }
    }
    out.push(b'"');
}

#[derive(Debug, Clone)]
pub struct Format {
    kind: Kind,
    widths: Vec<usize>,
    align: Align,
    delimiter: u8,
    quote: Option<u8>,
    header: bool,
    null: Vec<u8>,
    /// Characters that need quotes around the value.
    special: [bool; 256],
    /// A number or date could be mistaken for something else, because the delimiter occurs in them
    /// or null is written as text.
    risky: bool,
}

impl Format {
    pub fn new(s: &Settings) -> Self {
        let mut special = [false; 256];
        for b in [s.delimiter, s.quote.unwrap_or(b'\n'), b'\n', b'\r'] {
            special[usize::from(b)] = true;
        }
        let occurs = |b: u8| b.is_ascii_alphanumeric() || b" +-.:\\".contains(&b);
        let risky = !s.null.is_empty() || occurs(s.delimiter) || s.quote.is_some_and(occurs);
        let null = s.null.clone().into_bytes();
        Self {
            kind: s.kind,
            widths: s.widths.clone(),
            align: s.align,
            delimiter: s.delimiter,
            quote: s.quote,
            header: s.header,
            null,
            special,
            risky,
        }
    }

    fn text(&self, text: &[u8], out: &mut Vec<u8>) {
        let Some(quote_char) = self.quote else {
            // No quoting, as TSV is usually written; rows() refuses what cannot be held.
            out.extend_from_slice(text);
            return;
        };
        // Outside quotes, nothing at all is null, a mark at the start of a file disappears, and
        // many programs drop spaces at either end.
        let edge = |b: Option<&u8>| b.is_none_or(|b| matches!(b, b' ' | b'\t' | 0xef));
        let quote = edge(text.first())
            || edge(text.last())
            || text == self.null
            || text.iter().any(|b| self.special[usize::from(*b)]);
        if !quote {
            out.extend_from_slice(text);
            return;
        }
        out.push(quote_char);
        let mut rest = text;
        while let Some(at) = memchr::memchr(quote_char, rest) {
            out.extend_from_slice(&rest[..=at]);
            out.push(quote_char);
            rest = &rest[at + 1..];
        }
        out.extend_from_slice(rest);
        out.push(quote_char);
    }

    /// Puts quotes around the value from `start` on if it needs them.
    fn protect(&self, start: usize, out: &mut Vec<u8>) {
        let Some(quote_char) = self.quote else { return };
        let value = &out[start..];
        if value == self.null || value.iter().any(|b| self.special[usize::from(*b)]) {
            let value = out.split_off(start);
            out.push(quote_char);
            for b in value {
                if b == quote_char {
                    out.push(b);
                }
                out.push(b);
            }
            out.push(quote_char);
        }
    }
}

impl Format {
    fn cell(&self, cells: &Cells, row: usize, out: &mut Vec<u8>) -> Result<()> {
        if cells.is_null(row) {
            out.extend_from_slice(&self.null);
        } else if let Cells::Text(a) = cells {
            out.extend_from_slice(a.value(row).as_bytes());
        } else {
            cells.show(row, b' ', out)?;
        }
        Ok(())
    }

    fn rows_fixed(
        &self,
        names: &[String],
        batch: &RecordBatch,
        targets: &[Target],
        out: &mut Vec<u8>,
        mut full: impl FnMut(&mut Vec<u8>) -> Result<()>,
    ) -> Result<()> {
        if self.widths.len() != names.len() {
            return Err(Error::config(format!(
                "widths has {} columns but the stream has {}",
                self.widths.len(),
                names.len()
            )));
        }
        if self.header {
            for (name, width) in names.iter().zip(&self.widths) {
                if name.chars().count() > *width && name != names.last().unwrap() {
                    return Err(Error::config(format!(
                        "the column name {name:?} is wider than its width of {width}; \
                         widen it, or set header: false"
                    )));
                }
            }
        }
        let columns: Vec<_> = targets.iter().map(|t| Cells::of(t, batch)).collect();
        let mut value = vec![];
        for row in 0..batch.num_rows() {
            for (i, cells) in columns.iter().enumerate() {
                value.clear();
                self.cell(cells, row, &mut value)?;
                let width = self.widths[i];
                let last = i + 1 == columns.len();
                let text = String::from_utf8_lossy(&value);
                let chars = text.chars().count();
                if value.iter().any(|b| matches!(b, b'\n' | b'\r')) {
                    return Err(Error::fatal(format!(
                        "a value in column {:?} holds a line break, which fixed-width cannot hold",
                        names[i]
                    )));
                }
                if matches!(value.first(), Some(b' ' | b'\t'))
                    || matches!(value.last(), Some(b' ' | b'\t'))
                {
                    return Err(Error::fatal(format!(
                        "a value in column {:?} begins or ends with a space, which fixed-width \
                         reading trims away",
                        names[i]
                    )));
                }
                if !last && chars > width {
                    return Err(Error::fatal(format!(
                        "a value in column {:?} is {chars} characters, wider than its width of \
                         {width}; widen widths, as cutting it would lose data",
                        names[i]
                    )));
                }
                let pad = if last { 0 } else { width - chars };
                if self.align == Align::Right {
                    out.extend(std::iter::repeat_n(b' ', pad));
                }
                out.extend_from_slice(&value);
                if self.align == Align::Left {
                    out.extend(std::iter::repeat_n(b' ', pad));
                }
            }
            out.push(b'\n');
            full(out)?;
        }
        Ok(())
    }

    fn rows_logfmt(
        &self,
        names: &[String],
        batch: &RecordBatch,
        targets: &[Target],
        out: &mut Vec<u8>,
        mut full: impl FnMut(&mut Vec<u8>) -> Result<()>,
    ) -> Result<()> {
        for name in names {
            if name.is_empty()
                || name.bytes().any(|b| matches!(b, b' ' | b'\t' | b'=' | b'"') || b < 0x20)
            {
                return Err(Error::config(format!(
                    "the column name {name:?} cannot be a logfmt key; keys hold no spaces or ="
                )));
            }
        }
        let columns: Vec<_> = targets.iter().map(|t| Cells::of(t, batch)).collect();
        let mut value = vec![];
        for row in 0..batch.num_rows() {
            for (i, cells) in columns.iter().enumerate() {
                if i > 0 {
                    out.push(b' ');
                }
                out.extend_from_slice(names[i].as_bytes());
                out.push(b'=');
                if cells.is_null(row) {
                    out.extend_from_slice(&self.null);
                    continue;
                }
                value.clear();
                self.cell(cells, row, &mut value)?;
                // Empty text and a value that reads as null must be quoted to stay themselves.
                let quoted = value.is_empty() || value == self.null;
                logfmt_value(&value, quoted, out);
            }
            out.push(b'\n');
            full(out)?;
        }
        Ok(())
    }
}

impl text::Format for Format {
    const ENDINGS: &'static [&'static str] = &ENDINGS;
    fn has_header(&self) -> bool {
        self.kind != Kind::Logfmt
    }

    fn ending(&self) -> &'static str {
        match self.kind {
            Kind::Csv => ".csv",
            Kind::Tsv => ".tsv",
            Kind::Fixed => ".txt",
            Kind::Logfmt => ".logfmt",
        }
    }

    fn start(&self, names: &[String], out: &mut Vec<u8>) {
        match self.kind {
            Kind::Logfmt => return,
            Kind::Fixed => {
                if !self.header {
                    return;
                }
                for (i, (name, width)) in names.iter().zip(&self.widths).enumerate() {
                    let last = i + 1 == names.len();
                    let shown: String =
                        if last { name.clone() } else { name.chars().take(*width).collect() };
                    let pad = if last { 0 } else { width.saturating_sub(shown.chars().count()) };
                    if self.align == Align::Right {
                        out.extend(std::iter::repeat_n(b' ', pad));
                    }
                    out.extend_from_slice(shown.as_bytes());
                    if self.align == Align::Left {
                        out.extend(std::iter::repeat_n(b' ', pad));
                    }
                }
                out.push(b'\n');
                return;
            }
            Kind::Csv | Kind::Tsv => {}
        }
        if !self.header {
            return;
        }
        for (i, name) in names.iter().enumerate() {
            if i > 0 {
                out.push(self.delimiter);
            }
            self.text(name.as_bytes(), out);
        }
        out.push(b'\n');
    }

    fn rows(
        &self,
        names: &[String],
        batch: &RecordBatch,
        targets: &[Target],
        out: &mut Vec<u8>,
        mut full: impl FnMut(&mut Vec<u8>) -> Result<()>,
    ) -> Result<()> {
        match self.kind {
            Kind::Fixed => return self.rows_fixed(names, batch, targets, out, full),
            Kind::Logfmt => return self.rows_logfmt(names, batch, targets, out, full),
            Kind::Csv | Kind::Tsv => {}
        }
        let columns: Vec<_> = targets.iter().map(|t| Cells::of(t, batch)).collect();
        if self.quote.is_none() {
            // Without quotes, a delimiter or line break in a value would change the rows, and a
            // value that reads as null would not read back as itself.
            let bad = |value: &[u8]| {
                value.iter().any(|b| *b == self.delimiter || matches!(b, b'\n' | b'\r'))
            };
            if self.header && names.iter().any(|n| bad(n.as_bytes())) {
                return Err(Error::config(
                    "a column name holds a tab or line break, which tsv without a quote cannot hold; set quote",
                ));
            }
            let mut value = vec![];
            for row in 0..batch.num_rows() {
                for (i, cells) in columns.iter().enumerate() {
                    if cells.is_null(row) {
                        continue;
                    }
                    value.clear();
                    self.cell(cells, row, &mut value)?;
                    if bad(&value) || value == self.null {
                        return Err(Error::fatal(format!(
                            "a value in column {:?} holds a tab or line break, or reads as null, \
                             which tsv without a quote cannot hold; set quote to write it",
                            names[i]
                        )));
                    }
                }
            }
        }
        for row in 0..batch.num_rows() {
            for (i, cells) in columns.iter().enumerate() {
                if i > 0 {
                    out.push(self.delimiter);
                }
                if cells.is_null(row) {
                    out.extend_from_slice(&self.null);
                } else if let Cells::Text(a) = cells {
                    self.text(a.value(row).as_bytes(), out);
                } else {
                    let start = out.len();
                    cells.show(row, b' ', out)?;
                    if self.risky {
                        self.protect(start, out);
                    }
                }
            }
            out.push(b'\n');
            full(out)?;
        }
        Ok(())
    }
}
