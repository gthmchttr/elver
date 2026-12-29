//! A pull parser for the XML in workbooks, which programs write and no person does. A sheet is
//! hundreds of megabytes of it, and this is several times as fast as a library that owns every
//! event. No document type is accepted, so no entity can grow.

use crate::sheet::bad_data;
use elver_sdk::{Error, Result};
use memchr::{memchr, memchr3};
use std::borrow::Cow;
use std::io::{ErrorKind, Read};

/// One tag or one run of text. Longer ones are not from a spreadsheet.
const MAX_TOKEN: usize = 16 << 20;
const BLOCK: usize = 64 << 10;

pub enum Event<'a> {
    Start(Tag<'a>),
    End(&'a str),
    /// With its entities replaced. One element may have several.
    Text(Cow<'a, str>),
    Eof,
}

/// The inside of a start tag.
#[derive(Clone, Copy)]
pub struct Tag<'a> {
    pub name: &'a str,
    attributes: &'a str,
}

impl<'a> Tag<'a> {
    /// The name without its prefix.
    pub fn local(&self) -> &'a str {
        local(self.name)
    }

    pub fn attributes(&self) -> Attributes<'a> {
        Attributes(self.attributes)
    }

    pub fn attribute(&self, name: &str) -> Result<Option<Cow<'a, str>>> {
        match self.attributes().find(|(n, _)| *n == name) {
            Some((_, value)) => decode(value).map(Some),
            None => Ok(None),
        }
    }
}

pub fn local(name: &str) -> &str {
    name.rsplit_once(':').map_or(name, |(_, local)| local)
}

/// Names and values as written: entities are replaced by [`decode`].
pub struct Attributes<'a>(&'a str);

impl<'a> Iterator for Attributes<'a> {
    type Item = (&'a str, &'a str);

    fn next(&mut self) -> Option<Self::Item> {
        let (name, rest) = self.0.split_once('=')?;
        let rest = rest.trim_ascii_start();
        let quote = rest.chars().next().filter(|c| matches!(c, '"' | '\''))?;
        let (value, rest) = rest[1..].split_once(quote)?;
        self.0 = rest;
        Some((name.trim_ascii(), value))
    }
}

/// Replaces entities and writes line ends as XML reads them.
pub fn decode(text: &str) -> Result<Cow<'_, str>> {
    if memchr::memchr2(b'&', b'\r', text.as_bytes()).is_none() {
        return Ok(Cow::Borrowed(text));
    }
    let broken =
        || bad_data("the workbook is damaged: its XML has an entity that cannot be read".into());
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(at) = memchr::memchr2(b'&', b'\r', rest.as_bytes()) {
        out += &rest[..at];
        if rest.as_bytes()[at] == b'\r' {
            rest = &rest[at + 1..];
            if !rest.starts_with('\n') {
                out.push('\n');
            }
            continue;
        }
        let (entity, after) = rest[at + 1..].split_once(';').ok_or_else(broken)?;
        out.push(match entity {
            "amp" => '&',
            "lt" => '<',
            "gt" => '>',
            "quot" => '"',
            "apos" => '\'',
            _ => {
                let number = entity.strip_prefix('#').ok_or_else(broken)?;
                let code = match number.strip_prefix('x') {
                    Some(hex) => u32::from_str_radix(hex, 16),
                    None => number.parse(),
                };
                code.ok().and_then(char::from_u32).ok_or_else(broken)?
            }
        });
        rest = after;
    }
    out += rest;
    Ok(Cow::Owned(out))
}

pub struct Xml<R> {
    from: R,
    buffer: Vec<u8>,
    at: usize,
    filled: usize,
    ended: bool,
    /// The name of an empty element, whose end comes next.
    closing: Option<(usize, usize)>,
}

#[derive(Clone, Copy)]
enum Token {
    Text,
    Tag,
    /// A comment or a processing instruction.
    Skip,
    Data,
}

impl<R: Read> Xml<R> {
    pub fn new(from: R) -> Self {
        let buffer = vec![0; BLOCK];
        Self { from, buffer, at: 0, filled: 0, ended: false, closing: None }
    }

    /// Reads more, keeping what has not been taken. False at the end.
    fn fill(&mut self) -> Result<bool> {
        if self.ended {
            return Ok(false);
        }
        if self.at > 0 {
            self.buffer.copy_within(self.at..self.filled, 0);
            self.filled -= self.at;
            self.at = 0;
        }
        if self.filled == self.buffer.len() {
            if self.filled >= MAX_TOKEN {
                return Err(bad_data(
                    "the workbook is damaged: its XML has a tag or a text of more than 16 MB"
                        .into(),
                ));
            }
            self.buffer.resize(self.filled * 2, 0);
        }
        loop {
            match self.from.read(&mut self.buffer[self.filled..]) {
                Ok(0) => self.ended = true,
                Ok(n) => self.filled += n,
                Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                Err(e) => return Err(broken(e)),
            }
            return Ok(!self.ended);
        }
    }

    /// What the token at the start of `rest` is and how long, if all of it is there.
    fn token(rest: &[u8]) -> Option<(Token, usize)> {
        let until = |end: &[u8]| memchr::memmem::find(rest, end).map(|i| i + end.len());
        if rest.first() != Some(&b'<') {
            return memchr(b'<', rest).map(|i| (Token::Text, i));
        }
        match rest.get(1)? {
            b'?' => until(b"?>").map(|n| (Token::Skip, n)),
            b'!' if rest.starts_with(b"<!--") => until(b"-->").map(|n| (Token::Skip, n)),
            b'!' if rest.starts_with(b"<![CDATA[") => until(b"]]>").map(|n| (Token::Data, n)),
            _ => {
                let mut i = 1;
                loop {
                    i += memchr3(b'>', b'"', b'\'', &rest[i..])?;
                    if rest[i] == b'>' {
                        return Some((Token::Tag, i + 1));
                    }
                    i += 2 + memchr(rest[i], &rest[i + 1..])?;
                }
            }
        }
    }

    pub fn next(&mut self) -> Result<Event<'_>> {
        if let Some((start, end)) = self.closing.take() {
            return Ok(Event::End(utf8(&self.buffer[start..end])?));
        }
        let (token, length) = loop {
            let rest = &self.buffer[self.at..self.filled];
            match Self::token(rest) {
                Some((Token::Skip, n)) => self.at += n,
                Some(found) => break found,
                None => {
                    if !self.fill()? {
                        if self.buffer[self.at..self.filled].trim_ascii().is_empty() {
                            return Ok(Event::Eof);
                        }
                        return Err(bad_data(
                            "the workbook is damaged: its XML ends in the middle".into(),
                        ));
                    }
                }
            }
        };
        let start = self.at;
        self.at += length;
        let whole = &self.buffer[start..start + length];
        Ok(match token {
            Token::Text => Event::Text(decode(utf8(whole)?)?),
            Token::Data => Event::Text(Cow::Borrowed(utf8(&whole[9..length - 3])?)),
            Token::Skip => unreachable!("skipped above"),
            Token::Tag => {
                let inside = utf8(&whole[1..length - 1])?;
                if inside.starts_with('!') {
                    return Err(bad_data(
                        "the workbook is damaged: its XML declares a document type".into(),
                    ));
                }
                if let Some(name) = inside.strip_prefix('/') {
                    return Ok(Event::End(name.trim_ascii_end()));
                }
                let (inside, empty) = match inside.strip_suffix('/') {
                    Some(inside) => (inside, true),
                    None => (inside, false),
                };
                let end = inside.find(|c: char| c.is_ascii_whitespace()).unwrap_or(inside.len());
                if empty {
                    self.closing = Some((start + 1, start + 1 + end));
                }
                Event::Start(Tag { name: &inside[..end], attributes: &inside[end..] })
            }
        })
    }

    /// Passes over the rest of the element that just began.
    pub fn skip(&mut self) -> Result<()> {
        let mut depth = 0usize;
        loop {
            match self.next()? {
                Event::Start(_) => depth += 1,
                Event::End(_) if depth == 0 => return Ok(()),
                Event::End(_) => depth -= 1,
                Event::Text(_) => {}
                Event::Eof => {
                    return Err(bad_data(
                        "the workbook is damaged: its XML ends in the middle".into(),
                    ))
                }
            }
        }
    }
}

fn utf8(bytes: &[u8]) -> Result<&str> {
    std::str::from_utf8(bytes)
        .map_err(|_| bad_data("the workbook is damaged: its XML is not UTF-8".into()))
}

/// What the zip library could not unpack.
fn broken(e: std::io::Error) -> Error {
    bad_data(format!("the workbook is damaged: {e}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Gives a few bytes at a time, so that every token is cut somewhere.
    struct Slow<'a>(&'a [u8]);

    impl Read for Slow<'_> {
        fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
            let n = buf.len().min(3).min(self.0.len());
            buf[..n].copy_from_slice(&self.0[..n]);
            self.0 = &self.0[n..];
            Ok(n)
        }
    }

    fn events(xml: &str) -> Result<Vec<String>> {
        let mut xml = Xml::new(Slow(xml.as_bytes()));
        let mut out = vec![];
        loop {
            out.push(match xml.next()? {
                Event::Start(tag) => {
                    let mut all = format!("+{}", tag.name);
                    for (name, value) in tag.attributes() {
                        all += &format!(" {name}={}", decode(value)?);
                    }
                    all
                }
                Event::End(name) => format!("-{name}"),
                Event::Text(text) => format!("'{text}'"),
                Event::Eof => return Ok(out),
            });
        }
    }

    #[test]
    fn tags_text_and_entities() {
        let xml = "<?xml version=\"1.0\"?><!-- a > b --><x:a b='1>2' c = \"&lt;&#65;&#x42;\">\
                   t&amp;u\r\nv\rw<![CDATA[<&>]]><e/></x:a >\n";
        let got = events(xml).unwrap();
        let expected =
            ["+x:a b=1>2 c=<AB", "'t&u\nv\nw'", "'<&>'", "+e", "-e", "-x:a"].map(String::from);
        assert_eq!(got, expected);
    }

    #[test]
    fn what_is_not_accepted() {
        for xml in ["<!DOCTYPE a><a/>", "<a>&nbsp;</a>", "<a>&amp</a>", "<a", "<a b=\"1"] {
            assert!(events(xml).is_err(), "{xml}");
        }
        let long = format!("<a>{}</a>", "x".repeat(MAX_TOKEN + 1));
        assert!(Xml::new(long.as_bytes()).skip().is_err());
    }
}
