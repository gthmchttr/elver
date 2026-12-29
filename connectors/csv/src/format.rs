//! Writes batches as CSV text that reads back to exactly the same values.

use crate::config::{Write as Settings, ENDINGS};
use elver_files::text;
use elver_files::write::{Cells, Target};
use elver_sdk::arrow::record_batch::RecordBatch;
use elver_sdk::Result;

#[derive(Debug, Clone)]
pub struct Format {
    delimiter: u8,
    quote: u8,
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
        for b in [s.delimiter, s.quote, b'\n', b'\r'] {
            special[usize::from(b)] = true;
        }
        let occurs = |b: u8| b.is_ascii_alphanumeric() || b" +-.:\\".contains(&b);
        let risky = !s.null.is_empty() || occurs(s.delimiter) || occurs(s.quote);
        let null = s.null.clone().into_bytes();
        Self { delimiter: s.delimiter, quote: s.quote, header: s.header, null, special, risky }
    }

    fn text(&self, text: &[u8], out: &mut Vec<u8>) {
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
        out.push(self.quote);
        let mut rest = text;
        while let Some(at) = memchr::memchr(self.quote, rest) {
            out.extend_from_slice(&rest[..=at]);
            out.push(self.quote);
            rest = &rest[at + 1..];
        }
        out.extend_from_slice(rest);
        out.push(self.quote);
    }

    /// Puts quotes around the value from `start` on if it needs them.
    fn protect(&self, start: usize, out: &mut Vec<u8>) {
        let value = &out[start..];
        if value == self.null || value.iter().any(|b| self.special[usize::from(*b)]) {
            let value = out.split_off(start);
            out.push(self.quote);
            for b in value {
                if b == self.quote {
                    out.push(b);
                }
                out.push(b);
            }
            out.push(self.quote);
        }
    }
}

impl text::Format for Format {
    const ENDINGS: &'static [&'static str] = &ENDINGS;
    const HEADER: bool = true;

    fn ending(&self) -> &'static str {
        ".csv"
    }

    fn start(&self, names: &[String], _: &[Target], out: &mut Vec<u8>) -> Result<()> {
        if !self.header {
            return Ok(());
        }
        for (i, name) in names.iter().enumerate() {
            if i > 0 {
                out.push(self.delimiter);
            }
            self.text(name.as_bytes(), out);
        }
        out.push(b'\n');
        Ok(())
    }

    fn rows(
        &self,
        _: &[String],
        batch: &RecordBatch,
        targets: &[Target],
        out: &mut Vec<u8>,
        mut full: impl FnMut(&mut Vec<u8>) -> Result<()>,
    ) -> Result<()> {
        let columns: Vec<_> = targets.iter().map(|t| Cells::of(t, batch)).collect();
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
