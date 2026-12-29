//! Formats with one row on each line: where a file can be cut, and its lines.

use crate::input::{bad, read_full, At, Compression, Part, BUFFER, MAX_ROW};
use elver_sdk::{Cancel, Result};
use std::io::Read;
use std::ops::{ControlFlow, Range};

/// A line, valid only while its buffer is.
pub struct Line<'a> {
    pub buf: &'a [u8],
    /// The buffer as text, if all of it is valid. Checking once is far cheaper than per value.
    pub text: Option<&'a str>,
    /// Where it is in `buf`, with its line break.
    pub start: usize,
    pub end: usize,
    /// Lines of the part before this one.
    pub number: u64,
    /// Bytes from the start of the part to the end of this line.
    pub until: u64,
}

impl<'a> Line<'a> {
    /// Without the line break, LF or CRLF.
    #[inline]
    pub fn content(&self) -> &'a [u8] {
        let line = &self.buf[self.start..self.end];
        let line = line.strip_suffix(b"\n").unwrap_or(line);
        line.strip_suffix(b"\r").unwrap_or(line)
    }
}

/// `data` as text. One that ends in the middle of a character counts up to there.
pub fn valid_text(data: &[u8]) -> Option<&str> {
    match std::str::from_utf8(data) {
        Ok(text) => Some(text),
        // Cut in the middle of a character, which the next round completes.
        Err(e) if e.error_len().is_none() => std::str::from_utf8(&data[..e.valid_up_to()]).ok(),
        Err(_) => None,
    }
}

/// The lines of a part, from its first on.
pub struct Lines<'a> {
    part: &'a Part,
    input: Box<dyn Read>,
    /// The buffer holds `filled` bytes, read from `consumed` bytes into the part on.
    buf: Vec<u8>,
    filled: usize,
    consumed: u64,
    /// Nothing follows what is in the buffer.
    last: bool,
}

/// Calls `each` for every line of a part until it breaks. The last may lack its line break. Errors
/// of its own name the file.
pub fn each(
    part: &Part,
    cancel: &Cancel,
    each: impl FnMut(&Line) -> Result<ControlFlow<()>>,
) -> Result<()> {
    Lines::open(part)?.each(cancel, each)
}

impl<'a> Lines<'a> {
    pub fn open(part: &'a Part) -> Result<Self> {
        let input = part.open().map_err(|e| e.context(&part.name))?;
        let (buf, filled, consumed, last) = (vec![0; BUFFER], 0, 0, false);
        Ok(Self { part, input, buf, filled, consumed, last })
    }

    /// Reads until the buffer is full or the part ends.
    fn fill(&mut self) -> Result<()> {
        let part = self.part;
        if self.filled == self.buf.len() {
            if self.filled >= MAX_ROW {
                return Err(bad("a record or value is larger than 128 MB").context(&part.name));
            }
            self.buf.resize(self.filled * 2, 0);
        }
        let room = self.buf.len() - self.filled;
        let n = read_full(&mut self.input, &mut self.buf[self.filled..])
            .map_err(|e| part.failed(e).context(&part.name))?;
        self.filled += n;
        self.last = n < room;
        if self.last {
            let read = self.consumed + self.filled as u64;
            part.complete(read).map_err(|e| e.context(&part.name))?;
        }
        Ok(())
    }

    /// The first byte that is not white space, `None` if there is none. No line is used up.
    pub fn first_byte(&mut self, cancel: &Cancel) -> Result<Option<u8>> {
        let mut seen = 0;
        loop {
            let found = self.buf[seen..self.filled].iter().find(|b| !b" \t\r\n".contains(b));
            if found.is_some() || self.last {
                return Ok(found.copied());
            }
            seen = self.filled;
            cancel.check()?;
            self.fill()?;
        }
    }

    /// Like [`each`].
    pub fn each(
        mut self,
        cancel: &Cancel,
        mut each: impl FnMut(&Line) -> Result<ControlFlow<()>>,
    ) -> Result<()> {
        let mut number = 0;
        loop {
            cancel.check()?;
            // What `first_byte` read is used before more is.
            if !self.last {
                self.fill()?;
            }
            let data = &self.buf[..self.filled];
            let text = valid_text(data);
            let mut start = 0;
            while start < data.len() {
                let end = match memchr::memchr(b'\n', &data[start..]) {
                    Some(i) => start + i + 1,
                    None if self.last => data.len(),
                    None => break,
                };
                let until = self.consumed + end as u64;
                if each(&Line { buf: data, text, start, end, number, until })?.is_break() {
                    return Ok(());
                }
                number += 1;
                start = end;
            }
            if self.last {
                return Ok(());
            }
            self.buf.copy_within(start..self.filled, 0);
            self.consumed += start as u64;
            self.filled -= start;
        }
    }
}

/// Where the first line after `at` starts, or the end of the part.
fn next_line(part: &Part, mut at: u64, cancel: &Cancel) -> Result<u64> {
    let mut from = At { file: &part.file, at, end: part.range.end };
    let mut buf = vec![0; 64 << 10];
    loop {
        cancel.check()?;
        let n = read_full(&mut from, &mut buf)?;
        if let Some(i) = memchr::memchr(b'\n', &buf[..n]) {
            return Ok(at + i as u64 + 1);
        }
        at += n as u64;
        if n < buf.len() {
            return Ok(part.range.end);
        }
    }
}

/// At most `pieces` ranges that together cover a part that is not compressed, each beginning
/// where a line does. It must begin at one.
pub fn cut(part: &Part, pieces: u64, cancel: &Cancel) -> Result<Vec<Range<u64>>> {
    debug_assert!(part.compression == Compression::None);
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
