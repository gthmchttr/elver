//! Records of a file, or of a byte range of it: one on each line, or in a list anywhere in one
//! large document. Only one record at a time has to fit in memory.

use crate::parse::{Broken, Issue, Keys, Parser, Value};
use elver_files::input::{bad, read_full, Compression, Part, BUFFER, MAX_ROW};
use elver_sdk::{Cancel, Error, ErrorClass, Result};
use std::io::Read;
use std::ops::ControlFlow::{self, Break, Continue};

/// Valid only while its buffer is.
pub struct Record<'a> {
    pub buf: &'a [u8],
    /// The buffer as text, if all of it is valid. Checking once is far cheaper than per value.
    text: Option<&'a str>,
    /// One for each known key.
    pub values: &'a [Value],
    pub wrong: Option<Wrong>,
    pub place: Place,
    /// Bytes from the start of the part to the end of this record.
    pub until: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Wrong {
    Syntax(&'static str),
    Issue(Issue),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Place {
    /// Line breaks between the start of the part and this record.
    Line(u64),
    /// From 1.
    Record(u64),
}

impl<'a> Record<'a> {
    /// `None` if it is not UTF-8.
    #[inline]
    pub fn text(&self, start: u32, end: u32) -> Option<&'a str> {
        let (start, end) = (start as usize, end as usize);
        match self.text {
            Some(text) => text.get(start..end),
            None => std::str::from_utf8(&self.buf[start..end]).ok(),
        }
    }
}

fn valid_text(data: &[u8]) -> Option<&str> {
    match std::str::from_utf8(data) {
        Ok(text) => Some(text),
        // Cut in the middle of a character, which the next round completes.
        Err(e) if e.error_len().is_none() => std::str::from_utf8(&data[..e.valid_up_to()]).ok(),
        Err(_) => None,
    }
}

type Flow = Result<ControlFlow<()>>;

/// Calls `each` for every record until it breaks. `path` leads to the list with the records. If
/// it is empty, a file that starts with a list is that list, and any other has records on lines.
/// Returns whether the records were in a list.
pub fn records(
    part: &Part,
    path: &[String],
    keys: &mut Keys,
    cancel: &Cancel,
    each: impl FnMut(&Record, &Keys) -> Flow,
) -> Result<bool> {
    let run = || {
        let mut input = Input::new(part, cancel)?;
        // A later part is never one of a list, which is not split.
        let first = part.range.start == part.head.bytes;
        let list = !path.is_empty() || (first && input.peek()? == Some(b'['));
        if list {
            let mut walk = Walk { input, keys, each, values: vec![], record: 0 };
            // Each line may be a document of its own.
            while walk.input.peek()?.is_some() && walk.find(path)?.is_continue() {}
        } else {
            lines(input, keys, each)?;
        }
        Ok(list)
    };
    run().map_err(|e: Error| e.context(&part.name))
}

struct Input<'a> {
    part: &'a Part,
    cancel: &'a Cancel,
    from: Box<dyn Read>,
    /// Holds `filled` bytes, read from `consumed` bytes into the part on. What is before `pos` is
    /// done.
    buf: Vec<u8>,
    filled: usize,
    pos: usize,
    consumed: u64,
    last: bool,
}

impl<'a> Input<'a> {
    fn new(part: &'a Part, cancel: &'a Cancel) -> Result<Self> {
        let (from, buf) = (part.open()?, vec![0; BUFFER]);
        Ok(Self { part, cancel, from, buf, filled: 0, pos: 0, consumed: 0, last: false })
    }

    fn data(&self) -> &[u8] {
        &self.buf[..self.filled]
    }

    /// Makes room and reads on. Afterwards `pos` is 0.
    fn more(&mut self) -> Result<()> {
        self.cancel.check()?;
        self.buf.copy_within(self.pos..self.filled, 0);
        self.consumed += self.pos as u64;
        self.filled -= self.pos;
        self.pos = 0;
        if self.filled == self.buf.len() {
            if self.filled >= MAX_ROW {
                return Err(bad("a record or value is larger than 128 MB"));
            }
            self.buf.resize(self.filled * 2, 0);
        }
        let room = self.buf.len() - self.filled;
        let n = read_full(&mut self.from, &mut self.buf[self.filled..])
            .map_err(|e| self.part.failed(e))?;
        self.filled += n;
        self.last = n < room;
        if self.last {
            self.part.complete(self.consumed + self.filled as u64)?;
        }
        Ok(())
    }

    /// The next byte that is not white space, `None` at the end.
    fn peek(&mut self) -> Result<Option<u8>> {
        loop {
            let mut p = Parser { buf: &self.buf[..self.filled], pos: self.pos };
            p.space();
            self.pos = p.pos;
            match self.data().get(self.pos) {
                Some(b) => return Ok(Some(*b)),
                None if self.last => return Ok(None),
                None => self.more()?,
            }
        }
    }
}

fn lines(
    mut input: Input,
    keys: &mut Keys,
    mut each: impl FnMut(&Record, &Keys) -> Flow,
) -> Result<()> {
    let (mut line, mut values) = (0, vec![]);
    // White space at the start was skipped to see what the file is.
    line += memchr::memchr_iter(b'\n', &input.buf[..input.pos]).count() as u64;
    loop {
        let data = &input.buf[..input.filled];
        let text = valid_text(data);
        while input.pos < data.len() {
            let end = match memchr::memchr(b'\n', &data[input.pos..]) {
                Some(i) => input.pos + i + 1,
                None if input.last => data.len(),
                None => break,
            };
            let place = Place::Line(line);
            line += 1;
            let mut p = Parser { buf: &data[..end], pos: input.pos };
            input.pos = end;
            p.space();
            if p.pos == end {
                continue;
            }
            let wrong = match p.record(keys, &mut values) {
                Ok(issue) => {
                    p.space();
                    let more = Wrong::Syntax("something follows the value on the same line");
                    (p.pos < end).then_some(more).or(issue.map(Wrong::Issue))
                }
                Err(Broken::Unfinished) => {
                    Some(Wrong::Syntax("not valid JSON: the line ends in the middle of a value"))
                }
                Err(Broken::Wrong(why)) => Some(Wrong::Syntax(why)),
            };
            let until = input.consumed + end as u64;
            let record = Record { buf: data, text, values: &values, wrong, place, until };
            if each(&record, keys)?.is_break() {
                return Ok(());
            }
        }
        if input.last {
            return Ok(());
        }
        input.more()?;
    }
}

/// Goes through a document that need not fit in memory.
struct Walk<'a, F> {
    input: Input<'a>,
    keys: &'a mut Keys,
    each: F,
    values: Vec<Value>,
    record: u64,
}

impl<F: FnMut(&Record, &Keys) -> Flow> Walk<'_, F> {
    /// Nothing after such a place can be understood, so it is never just one bad row.
    fn broken(&self, why: &str) -> Error {
        bad(format!("not valid JSON after record {}: {why}", self.record))
    }

    fn cut_short(&self) -> Error {
        bad(format!("the file ends inside a value, after record {}", self.record))
    }

    /// Runs one step of the parser, with more input if it needs it.
    fn step<T>(&mut self, step: impl Fn(&mut Parser) -> Result<T, Broken>) -> Result<T> {
        loop {
            let mut p = Parser { buf: self.input.data(), pos: self.input.pos };
            match step(&mut p) {
                Ok(done) => {
                    self.input.pos = p.pos;
                    return Ok(done);
                }
                Err(Broken::Unfinished) if self.input.last => return Err(self.cut_short()),
                Err(Broken::Unfinished) => self.input.more()?,
                Err(Broken::Wrong(why)) => return Err(self.broken(why)),
            }
        }
    }

    fn next(&mut self) -> Result<u8> {
        self.input.peek()?.ok_or_else(|| self.cut_short())
    }

    /// After a value in an object or a list: is there another?
    fn another(&mut self, close: u8) -> Result<bool> {
        let next = self.next()?;
        if next != b',' && next != close {
            return Err(self.broken("a comma or the end of a value is expected"));
        }
        self.input.pos += 1;
        if next == b',' && self.next()? == close {
            return Err(self.broken("a value is expected after a comma"));
        }
        Ok(next == b',')
    }

    /// Enters an object or a list. Is there anything in it?
    fn enter(&mut self, close: u8) -> Result<bool> {
        self.input.pos += 1;
        let empty = self.next()? == close;
        self.input.pos += usize::from(empty);
        Ok(!empty)
    }

    fn find(&mut self, path: &[String]) -> Flow {
        let Some((name, rest)) = path.split_first() else { return self.list() };
        if self.next()? != b'{' {
            return Err(self.lost(name, "is not in an object"));
        }
        let mut found = false;
        let mut more = self.enter(b'}')?;
        while more {
            if self.key()? != *name {
                self.skip(1)?;
            } else if std::mem::replace(&mut found, true) {
                return Err(self.lost(name, "is there twice"));
            } else if self.find(rest)?.is_break() {
                return Ok(Break(()));
            }
            more = self.another(b'}')?;
        }
        if !found {
            return Err(self.lost(name, "is missing"));
        }
        Ok(Continue(()))
    }

    fn lost(&self, name: &str, why: &str) -> Error {
        let why = format!("records: {name:?} {why}, after record {}", self.record);
        Error::new(ErrorClass::Schema, why)
    }

    fn key(&mut self) -> Result<String> {
        self.next()?;
        self.step(|p| {
            let key = p.key()?;
            let mut name = vec![];
            let raw = &p.buf[key.start as usize..key.end as usize];
            crate::parse::unescape(raw, &mut name).map_err(Broken::Wrong)?;
            String::from_utf8(name).map_err(|_| Broken::Wrong("a key is not valid UTF-8"))
        })
    }

    /// A value nobody asked for. It may be large, so it is taken apart rather than held in memory.
    fn skip(&mut self, depth: u32) -> Result<()> {
        let close = match self.next()? {
            _ if depth > 128 => return Err(self.broken("values nested more than 128 deep")),
            b'{' => b'}',
            b'[' => b']',
            _ => {
                // A number at the end of the input needs no more after it, but then an object or
                // list is still open, and that is an error too.
                return self.step(|p| p.value()).map(drop);
            }
        };
        let mut more = self.enter(close)?;
        while more {
            if close == b'}' {
                self.key()?;
            }
            self.skip(depth + 1)?;
            more = self.another(close)?;
        }
        Ok(())
    }

    fn list(&mut self) -> Flow {
        if self.next()? != b'[' {
            let why = "the records are not in a list";
            return Err(Error::new(ErrorClass::Schema, why));
        }
        let mut more = self.enter(b']')?;
        while more {
            // As many records as the buffer holds.
            let data = &self.input.buf[..self.input.filled];
            let text = valid_text(data);
            loop {
                let mut p = Parser { buf: data, pos: self.input.pos };
                p.space();
                let wrong = match p.record(self.keys, &mut self.values) {
                    Ok(issue) => issue.map(Wrong::Issue),
                    Err(Broken::Unfinished) if self.input.last => return Err(self.cut_short()),
                    Err(Broken::Unfinished) => {
                        self.input.more()?;
                        break;
                    }
                    Err(Broken::Wrong(why)) => return Err(self.broken(why)),
                };
                self.input.pos = p.pos;
                self.record += 1;
                let record = Record {
                    buf: data,
                    text,
                    values: &self.values,
                    wrong,
                    place: Place::Record(self.record),
                    until: self.input.consumed + p.pos as u64,
                };
                if (self.each)(&record, self.keys)?.is_break() {
                    return Ok(Break(()));
                }
                // The usual case, without looking for more input.
                p.space();
                if data.get(p.pos) == Some(&b',') && data.get(p.pos + 1).is_some() {
                    self.input.pos = p.pos + 1;
                    continue;
                }
                more = self.another(b']')?;
                break;
            }
        }
        Ok(Continue(()))
    }
}

/// Where the first line after `at` starts, or `end`. A line break inside a value is always
/// written as an escape, so there is no doubt.
pub fn next_line(part: &Part, at: u64, cancel: &Cancel) -> Result<u64> {
    debug_assert!(part.compression == Compression::None);
    let mut from = elver_files::input::At { file: &*part.file, at, end: part.range.end };
    let mut buf = vec![0; 64 << 10];
    let mut at = at;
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
