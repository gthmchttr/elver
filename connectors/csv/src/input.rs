//! Reads the rows of one file, or of a byte range of it, whatever it is compressed with.

use crate::token::{Dialect, Field, Next, Tokenizer};
use elver_sdk::{Cancel, Error, ErrorClass, Result};
use std::cell::OnceCell;
use std::fs::File;
use std::io::{ErrorKind, Read};
use std::ops::{ControlFlow, Range};
use std::os::unix::fs::FileExt;
use std::sync::Arc;

/// Fits the second level cache of most processors.
const BUFFER: usize = 512 << 10;
/// A quote that is never closed would otherwise pull the whole rest of the file into memory.
pub const MAX_ROW: usize = 128 << 20;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Compression {
    None,
    Gzip,
    Zstd,
}

impl Compression {
    /// By content, because names lie and no text starts like this.
    pub fn of(file: &File) -> Result<Self> {
        let mut magic = [0; 4];
        let n = read_full(&mut At { file, at: 0, end: 4 }, &mut magic)?;
        Ok(match &magic[..n] {
            [0x1f, 0x8b, ..] => Self::Gzip,
            [0x28, 0xb5, 0x2f, 0xfd] => Self::Zstd,
            // Not a text file in UTF-8. Say so instead of finding strange characters.
            [0xff, 0xfe, ..] | [0xfe, 0xff, ..] => {
                return Err(bad("the file is UTF-16; convert it to UTF-8 first"))
            }
            _ => Self::None,
        })
    }
}

pub fn bad(why: impl Into<String>) -> Error {
    Error::new(ErrorClass::BadData, why)
}

/// A range of a file that several threads may read at the same time.
pub struct At<F> {
    pub file: F,
    pub at: u64,
    pub end: u64,
}

impl<F: std::borrow::Borrow<File>> Read for At<F> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let left = usize::try_from(self.end - self.at).unwrap_or(usize::MAX);
        let want = buf.len().min(left);
        let n = self.file.borrow().read_at(&mut buf[..want], self.at)?;
        self.at += n as u64;
        Ok(n)
    }
}

pub fn read_full(from: &mut impl Read, buf: &mut [u8]) -> std::io::Result<usize> {
    let mut filled = 0;
    while filled < buf.len() {
        match from.read(&mut buf[filled..]) {
            Ok(0) => break,
            Ok(n) => filled += n,
            Err(e) if e.kind() == ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    Ok(filled)
}

/// What to read. For compressed files the range must be the whole content from `start` on, and
/// counts decompressed bytes.
pub struct Part {
    /// For messages.
    pub name: String,
    pub file: Arc<File>,
    pub compression: Compression,
    pub range: Range<u64>,
    pub size: u64,
    pub head: Head,
    lines_before: OnceCell<u64>,
}

/// Everything before the first row of data: a byte order mark, skipped lines and the header.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Head {
    pub bytes: u64,
    pub lines: u64,
}

impl Part {
    pub fn new(
        name: &str,
        file: Arc<File>,
        compression: Compression,
        range: Range<u64>,
        size: u64,
        head: Head,
    ) -> Self {
        let lines_before = OnceCell::new();
        Self { name: name.into(), file, compression, range, size, head, lines_before }
    }

    /// The line number in the file, from 1. Earlier line breaks are only counted when it is
    /// asked for, because most loads have no bad row.
    pub fn line(&self, within: u64) -> Result<u64> {
        if self.range.start == self.head.bytes {
            return Ok(self.head.lines + within + 1);
        }
        if let Some(before) = self.lines_before.get() {
            return Ok(before + within + 1);
        }
        let mut input = At { file: &*self.file, at: 0, end: self.range.start };
        let (mut buf, mut before) = (vec![0; BUFFER], 0);
        loop {
            let n = read_full(&mut input, &mut buf)?;
            before += memchr::memchr_iter(b'\n', &buf[..n]).count() as u64;
            if n == 0 {
                return Ok(self.lines_before.get_or_init(|| before) + within + 1);
            }
        }
    }

    /// Never skipped as one bad row: everything after it is missing too.
    fn unclosed(&self, line: u64) -> Error {
        match self.line(line) {
            Ok(n) => bad(format!("a quote is never closed, in the row starting at line {n}")),
            Err(e) => e,
        }
    }

    fn open(&self) -> Result<Box<dyn Read>> {
        let Range { start, end } = self.range;
        let whole = At { file: self.file.clone(), at: 0, end: u64::MAX };
        let mut out: Box<dyn Read> = match self.compression {
            Compression::None => {
                return Ok(Box::new(At { file: self.file.clone(), at: start, end }))
            }
            // Both formats may consist of several pieces, one after the other.
            Compression::Gzip => Box::new(flate2::read::MultiGzDecoder::new(whole)),
            Compression::Zstd => Box::new(zstd::Decoder::new(whole)?),
        };
        let skipped = std::io::copy(&mut out.by_ref().take(start), &mut std::io::sink())
            .map_err(broken_archive)?;
        if skipped < start {
            return Err(Error::new(ErrorClass::Transient, "the file became shorter"));
        }
        Ok(out)
    }
}

fn broken_archive(e: std::io::Error) -> Error {
    match e.kind() {
        ErrorKind::UnexpectedEof | ErrorKind::InvalidData | ErrorKind::InvalidInput => {
            bad("the compressed data is damaged or cut short")
        }
        _ => e.into(),
    }
}

/// The byte order mark and the lines to skip.
pub fn preamble(part: &Part, skip: u64) -> Result<Head> {
    const MARK: &[u8] = b"\xef\xbb\xbf";
    let mut input = part.open()?;
    let mut buf = vec![0; 64 << 10];
    let mut n = read_full(&mut input, &mut buf).map_err(broken_archive)?;
    let start = if buf[..n].starts_with(MARK) { MARK.len() } else { 0 };
    let mut head = Head { bytes: start as u64, lines: 0 };
    let (mut before, mut from) = (0, start);
    while head.lines < skip && n > 0 {
        let left = usize::try_from(skip - head.lines).unwrap_or(usize::MAX);
        let mut found = (0, n);
        for i in memchr::memchr_iter(b'\n', &buf[from..n]).take(left) {
            found = (found.0 + 1, from + i + 1);
        }
        head.lines += found.0;
        // Without enough lines all of the file is skipped.
        head.bytes = before + if head.lines == skip { found.1 } else { n } as u64;
        before += n as u64;
        n = read_full(&mut input, &mut buf).map_err(broken_archive)?;
        from = 0;
    }
    Ok(head)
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
    let compressed = part.compression != Compression::None;
    let mut buf = vec![0; BUFFER];
    let mut fields = Vec::with_capacity(64);
    // The buffer holds `filled` bytes, read from `consumed` bytes into the part on.
    let (mut filled, mut consumed, mut lines) = (0, 0u64, 0u64);
    loop {
        cancel.check()?;
        let room = buf.len() - filled;
        let n = read_full(&mut input, &mut buf[filled..])
            .map_err(|e| named(if compressed { broken_archive(e) } else { e.into() }))?;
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
            let line = lines + t.lines;
            match t.row(&mut fields, last) {
                Next::Row { torn } => {
                    let until = Head { bytes: consumed + t.pos as u64, lines: lines + t.lines };
                    let row = Row { buf: data, text, fields: &fields, torn, line, until };
                    if each(&row)?.is_break() {
                        return Ok(());
                    }
                }
                Next::Unfinished { in_quotes: true } if last => {
                    if !compressed && part.range.end < part.size {
                        return Err(named(Error::fatal("split in the middle of a row")));
                    }
                    return Err(named(part.unclosed(line)));
                }
                Next::Unfinished { .. } => break,
                Next::End if last => {
                    let expected = part.range.end - part.range.start;
                    if !compressed && consumed + filled as u64 != expected {
                        let why = "became shorter while it was read";
                        return Err(named(Error::new(ErrorClass::Transient, why)));
                    }
                    return Ok(());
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
                return Err(named(part.unclosed(lines)));
            }
            buf.resize(filled * 2, 0);
        }
    }
}
