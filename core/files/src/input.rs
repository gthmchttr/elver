//! Reads a file, or a byte range of it, whatever it is compressed with.

use crate::handle::Handle;
use elver_sdk::{Error, ErrorClass, Result};
use std::cell::OnceCell;
use std::io::{ErrorKind, Read};
use std::ops::Range;

/// Fits the second level cache of most processors.
pub const BUFFER: usize = 512 << 10;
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
    pub fn of(file: &Handle) -> Result<Self> {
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

impl<F: std::borrow::Borrow<Handle>> Read for At<F> {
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
/// counts decompressed bytes. If nobody knows how much there is, it has no end.
pub struct Part {
    /// For messages.
    pub name: String,
    pub file: Handle,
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
        file: Handle,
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
        let mut input = self.file.reader(0..self.range.start);
        let (mut buf, mut before) = (vec![0; BUFFER], 0);
        loop {
            let n = read_full(&mut input, &mut buf)?;
            before += memchr::memchr_iter(b'\n', &buf[..n]).count() as u64;
            if n == 0 {
                return Ok(self.lines_before.get_or_init(|| before) + within + 1);
            }
        }
    }

    /// What comes before the first row of the file, without a byte order mark. `None` if nothing
    /// does, or far too much.
    pub fn header(&self) -> Result<Option<Vec<u8>>> {
        let Head { bytes, .. } = self.head;
        if bytes > BUFFER as u64 {
            return Ok(None);
        }
        let head = Head::default();
        let (file, range) = (self.file.clone(), 0..bytes);
        let start = Self::new(&self.name, file, self.compression, range, self.size, head);
        let mut out = vec![];
        start.open()?.take(bytes).read_to_end(&mut out).map_err(|e| self.failed(e))?;
        let out = out.strip_prefix(MARK).unwrap_or(&out);
        Ok((!out.is_empty()).then(|| out.into()))
    }

    pub fn open(&self) -> Result<Box<dyn Read>> {
        let Range { start, end } = self.range;
        let whole = self.file.reader(match self.compression {
            Compression::None => start..end,
            _ => 0..u64::MAX,
        });
        let mut out: Box<dyn Read> = match self.compression {
            Compression::None => return Ok(whole),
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

    pub fn failed(&self, e: std::io::Error) -> Error {
        if self.compression == Compression::None {
            e.into()
        } else {
            broken_archive(e)
        }
    }

    /// Call at the end of the input, with the bytes that were read.
    pub fn complete(&self, read: u64) -> Result<()> {
        let short = read != self.range.end.saturating_sub(self.range.start);
        // Without an end, only the server knew how much there is.
        let known = self.compression == Compression::None && self.range.end < u64::MAX;
        if known && short {
            return Err(Error::new(ErrorClass::Transient, "became shorter while it was read"));
        }
        Ok(())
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

const MARK: &[u8] = b"\xef\xbb\xbf";

/// The byte order mark and the lines to skip.
pub fn preamble(part: &Part, skip: u64) -> Result<Head> {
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
