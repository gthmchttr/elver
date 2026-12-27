//! Reads the rows of one file, or of a byte range of it.

use crate::split::FAR_ROW;
use crate::token::{Dialect, Field, Next, Tokenizer};
use elver_files::input::{bad, read_full, Compression, Head, Part, BUFFER, MAX_ROW};
use elver_sdk::{Cancel, Error, Result};
use std::ops::ControlFlow;

/// Never skipped as one bad row: everything after it is missing too.
fn unclosed(part: &Part, line: u64) -> Error {
    match part.line(line) {
        Ok(n) => bad(format!("a quote is never closed, in the row starting at line {n}")),
        Err(e) => e,
    }
}

/// One row, valid only while its buffer is.
pub struct Row<'a> {
    pub buf: &'a [u8],
    /// The buffer as text, if all of it is valid. Checking once is far cheaper than per field.
    text: Option<&'a str>,
    pub fields: &'a [Field],
    pub torn: bool,
    /// Line breaks between the start of the part and this row.
    pub line: u64,
    /// Bytes and line breaks from the start of the part to the end of this row.
    pub until: Head,
    /// All of it, without the end of the line.
    pub raw: &'a [u8],
}

impl<'a> Row<'a> {
    pub fn bytes(&self, f: &Field) -> &'a [u8] {
        &self.buf[f.start as usize..f.end as usize]
    }
    /// `None` if it is not UTF-8.
    pub fn text(&self, f: &Field) -> Option<&'a str> {
        let (start, end) = (f.start as usize, f.end as usize);
        match self.text {
            Some(text) => text.get(start..end),
            None => std::str::from_utf8(&self.buf[start..end]).ok(),
        }
    }
    /// A line with nothing on it.
    pub fn blank(&self) -> bool {
        matches!(self.fields, [f] if !f.quoted && f.start == f.end)
    }
}

/// Calls `each` for every row until it breaks. Fails if the part does not end where a row ends.
pub fn rows(
    part: &Part,
    dialect: Dialect,
    cancel: &Cancel,
    mut each: impl FnMut(&Row) -> Result<ControlFlow<()>>,
) -> Result<()> {
    let named = |e: Error| e.context(&part.name);
    let mut input = part.open().map_err(named)?;
    let mut buf = vec![0; BUFFER];
    let mut fields = Vec::with_capacity(64);
    // The buffer holds `filled` bytes, read from `consumed` bytes into the part on.
    let (mut filled, mut consumed, mut lines) = (0, 0u64, 0u64);
    loop {
        cancel.check()?;
        let room = buf.len() - filled;
        let n = read_full(&mut input, &mut buf[filled..]).map_err(|e| named(part.failed(e)))?;
        filled += n;
        let last = n < room;
        let data = &buf[..filled];
        let text = match std::str::from_utf8(data) {
            Ok(text) => Some(text),
            // Cut in the middle of a character, which the next round completes.
            Err(e) if e.error_len().is_none() => std::str::from_utf8(&data[..e.valid_up_to()]).ok(),
            Err(_) => None,
        };
        let mut t = Tokenizer::new(data, dialect);
        loop {
            let (line, start) = (lines + t.lines, t.pos);
            match t.row(&mut fields, last) {
                Next::Row { torn } => {
                    let until = Head { bytes: consumed + t.pos as u64, lines: lines + t.lines };
                    let raw = &data[start..t.pos];
                    let raw = raw.strip_suffix(b"\n").unwrap_or(raw);
                    let raw = raw.strip_suffix(b"\r").unwrap_or(raw);
                    let row = Row { buf: data, text, fields: &fields, torn, line, until, raw };
                    if each(&row)?.is_break() {
                        return Ok(());
                    }
                }
                Next::Unfinished { in_quotes: true } if last => {
                    if part.compression == Compression::None && part.range.end < part.size {
                        if part.file.is_far() {
                            return Err(named(Error::config(format!(
                                "a quoted value is longer than {} MB, so several lanes cannot \
                                 share this file; set parallelism to 1",
                                FAR_ROW >> 20
                            ))));
                        }
                        return Err(named(Error::fatal("split in the middle of a row")));
                    }
                    return Err(named(unclosed(part, line)));
                }
                Next::Unfinished { .. } => break,
                Next::End if last => {
                    return part.complete(consumed + filled as u64).map_err(named);
                }
                Next::End => break,
            }
        }
        lines += t.lines;
        let done = t.pos;
        consumed += done as u64;
        filled -= done;
        buf.copy_within(done..done + filled, 0);
        if filled == buf.len() {
            if filled >= MAX_ROW {
                return Err(named(unclosed(part, lines)));
            }
            buf.resize(filled * 2, 0);
        }
    }
}
