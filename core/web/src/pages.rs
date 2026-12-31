//! The rows of an answer, and the address of the next one.

use crate::api::{day_of, fill, Layout, Pages, Stream, Texts};
use crate::client::{Answer, Client};
use crate::parts::{day, Job, Mark, Part};
use elver_files::escape::unescape;
use elver_files::json::parse::{usual, Issue, Kind, Parser, Value};
use elver_files::json::Seen;
use elver_files::keys::Keys;
use elver_sdk::{Cancel, Error, ErrorClass, Result};
use reqwest::Url;
use serde_json::value::RawValue;
use std::borrow::Cow;
use std::collections::{BTreeMap, HashSet};
use std::fs::File;
use std::os::unix::fs::FileExt;
use std::sync::Mutex;

type Object<'a> = BTreeMap<Cow<'a, str>, &'a RawValue>;

/// A path that begins with a key of the row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Place {
    pub key: usize,
    pub rest: Vec<String>,
}

impl Place {
    /// `None` if the row does not have it.
    pub fn find(&self, buf: &[u8], values: &[Value]) -> Option<Value> {
        let mut at = *values.get(self.key)?;
        for name in &self.rest {
            if at.kind != Kind::Nested {
                break;
            }
            at = member(buf, at, name)?;
        }
        (at.kind != Kind::Missing).then_some(at)
    }
}

fn member(buf: &[u8], object: Value, name: &str) -> Option<Value> {
    let mut p = Parser { buf, pos: object.start as usize };
    if buf.get(p.pos) == Some(&b'[') {
        // A number in a path, as in `name.0.text`, is a place in a list.
        let mut skip: usize = name.parse().ok()?;
        p.pos += 1;
        loop {
            p.space();
            let value = p.value().ok()?;
            if skip == 0 {
                return Some(value);
            }
            skip -= 1;
            p.space();
            if buf.get(p.pos) != Some(&b',') {
                return None;
            }
            p.pos += 1;
        }
    }
    let mut keys = Keys::new(usual);
    keys.add(name);
    let mut values = vec![];
    p.record(&mut keys, &mut values).ok()?;
    values.first().copied()
}

/// A value as text, without quotes.
pub fn plain(buf: &[u8], value: Value) -> Option<String> {
    let bytes = &buf[value.start as usize..value.end as usize];
    match value.kind {
        Kind::Text { escaped: true } => {
            let mut out = vec![];
            unescape(bytes, &mut out).ok()?;
            String::from_utf8(out).ok()
        }
        Kind::Missing | Kind::Null | Kind::Nested => None,
        _ => String::from_utf8(bytes.into()).ok(),
    }
}

/// What is at a path like `data.items`. `None` if there is nothing, or null.
fn at<'a>(text: &'a str, path: &str) -> Option<&'a str> {
    let mut text = text;
    for name in path.split('.').filter(|n| !n.is_empty()) {
        text = serde_json::from_str::<Object>(text).ok()?.get(name)?.get();
    }
    (!matches!(text, "" | "null")).then_some(text)
}

fn word(text: &str) -> Option<String> {
    crate::api::text(&serde_json::from_str(text).ok()?).filter(|t| !t.is_empty())
}

/// Writes the rows of an answer one after the other, and returns where each begins.
fn rows(answer: &str, stream: &Stream, out: &mut Vec<u8>) -> Result<Vec<usize>> {
    let wrong = |why: &str| {
        let place = if stream.rows.is_empty() { "its top" } else { &stream.rows };
        Err(Error::new(ErrorClass::Schema, format!("the answer has {why} at {place}")))
    };
    let Some(text) = at(answer, &stream.rows) else {
        // Null means no rows, and a key that is not there a wrong path.
        let none = stream.rows.is_empty() || named(answer, &stream.rows);
        return if none { Ok(vec![]) } else { wrong("nothing") };
    };
    let mut starts = vec![];
    match stream.layout {
        Layout::List => {
            let Ok(list) = serde_json::from_str::<Vec<&RawValue>>(text) else {
                return wrong("no list");
            };
            for row in list {
                starts.push(out.len());
                out.extend(row.get().bytes());
                out.push(b'\n');
            }
        }
        Layout::Columns => {
            let Ok(columns) = serde_json::from_str::<BTreeMap<Cow<str>, Vec<&RawValue>>>(text)
            else {
                return wrong("no object with a list for each column");
            };
            let count = columns.values().next().map_or(0, Vec::len);
            if columns.values().any(|c| c.len() != count) {
                return wrong("lists of different lengths");
            }
            for i in 0..count {
                starts.push(out.len());
                for (n, (name, values)) in columns.iter().enumerate() {
                    out.push(if n == 0 { b'{' } else { b',' });
                    out.extend(serde_json::Value::from(&**name).to_string().bytes());
                    out.push(b':');
                    out.extend(values[i].get().bytes());
                }
                out.extend(b"}\n");
            }
        }
    }
    Ok(starts)
}

/// Whether the answer has the key that a path ends in.
fn named(answer: &str, path: &str) -> bool {
    let (parent, name) = path.rsplit_once('.').unwrap_or(("", path));
    let object = at(answer, parent).and_then(|t| serde_json::from_str::<Object>(t).ok());
    object.is_some_and(|o| o.contains_key(name))
}

/// Rows in the temporary file.
#[derive(Debug, Clone, Copy)]
pub struct Block {
    pub part: usize,
    pub start: u64,
    pub length: usize,
    pub rows: u64,
}

/// What was fetched, in a file that has no name and is gone with the process.
pub struct Spool {
    file: File,
    end: Mutex<u64>,
}

impl Spool {
    pub fn new() -> Result<Self> {
        let file = tempfile::tempfile()
            .map_err(|e| Error::fatal(format!("cannot make a temporary file: {e}")))?;
        Ok(Self { file, end: Mutex::new(0) })
    }

    fn add(&self, part: usize, rows: u64, bytes: &[u8]) -> Result<Block> {
        let start = {
            let mut end = self.end.lock().unwrap();
            *end += bytes.len() as u64;
            *end - bytes.len() as u64
        };
        self.file
            .write_all_at(bytes, start)
            .map_err(|e| Error::fatal(format!("cannot write a temporary file: {e}")))?;
        Ok(Block { part, start, length: bytes.len(), rows })
    }

    pub fn read(&self, block: &Block) -> Result<Vec<u8>> {
        let mut bytes = vec![0; block.length];
        self.file
            .read_exact_at(&mut bytes, block.start)
            .map_err(|e| Error::fatal(format!("cannot read a temporary file: {e}")))?;
        Ok(bytes)
    }
}

pub struct Fetch<'a> {
    pub client: &'a Client,
    pub stream: &'a Stream,
    pub parts: &'a [Part],
    /// Keys that are known beforehand.
    pub keys: &'a [String],
    /// Of `days` or `since`.
    pub field: Option<&'a Place>,
    pub spool: &'a Spool,
    pub repeats: bool,
    /// Find the highest value of `since`.
    pub mark: bool,
    /// Only the first page.
    pub first: bool,
    pub cancel: &'a Cancel,
}

pub struct Got {
    pub blocks: Vec<Block>,
    pub keys: Keys,
    /// For each key, if there are no columns in the description.
    pub seen: Vec<Seen>,
    pub last: Option<Mark>,
    /// There is a next page, and nothing in the description says to ask for it.
    pub more: bool,
}

impl Fetch<'_> {
    fn address(&self, job: &Job) -> Result<Url> {
        let mut values: Texts = self.parts[job.part].values.clone();
        if let Some(days) = &job.days {
            values.insert("from".into(), day(*days.start()));
            values.insert("to".into(), day(*days.end()));
        }
        if let Some(since) = &job.since {
            values.insert("since".into(), since.text.clone());
        }
        let unknown = || Error::config("a {name} in path has no value");
        let encode = |value: &str| {
            let safe = |b: u8| b.is_ascii_alphanumeric() || b"-_.~".contains(&b);
            let one = |b: u8| if safe(b) { char::from(b).into() } else { format!("%{b:02X}") };
            value.bytes().map(one).collect::<String>()
        };
        let path = fill(&self.stream.path, &values, encode).ok_or_else(unknown)?;
        let base = self.client.url.as_str().trim_end_matches('/');
        let slash = if path.is_empty() || path.starts_with('/') { "" } else { "/" };
        let mut url = Url::parse(&format!("{base}{slash}{path}"))
            .map_err(|_| Error::config("path does not make an address"))?;
        for (name, template) in &self.stream.params {
            match fill(template, &values, str::to_owned) {
                Some(value) => drop(url.query_pairs_mut().append_pair(name, &value)),
                None if template.contains("{since}") => {}
                None => return Err(unknown()),
            }
        }
        Ok(url)
    }

    /// Requests everything of a job, page after page.
    pub fn job(&self, job: &Job) -> Result<Got> {
        let mut keys = Keys::growing(usual);
        self.keys.iter().for_each(|k| _ = keys.add(k));
        let mut got =
            Got { blocks: vec![], keys, seen: vec![], last: job.since.clone(), more: false };
        let first = self.address(job)?;
        let mut url = first.clone();
        let mut asked = HashSet::new();
        let (mut skipped, mut number) = (0, 0);
        if let Some(Pages::Number { param, first }) = &self.stream.pages {
            number = *first;
            set(&mut url, param, &number.to_string());
        }
        let mut before = vec![];
        loop {
            if !asked.insert(url.to_string()) {
                return Err(again());
            }
            let answer = self.client.get(&url, self.cancel)?;
            let text = std::str::from_utf8(&answer.body).unwrap_or_default();
            let mut bytes = vec![];
            let starts = rows(text, self.stream, &mut bytes)?;
            if !starts.is_empty() && bytes == before {
                return Err(again());
            }
            got.more = self.stream.pages.is_none() && answer.next.is_some();
            let next = self.next(&answer, text, &url)?;
            let count = starts.len() as u64;
            let kept = self.keep(job, &bytes, &starts, &mut got)?;
            before = bytes;
            if kept.1 > 0 {
                got.blocks.push(self.spool.add(job.part, kept.1, &kept.0)?);
            }
            url = match &self.stream.pages {
                _ if self.first => return Ok(got),
                Some(Pages::Offset { param }) if count > 0 => {
                    skipped += count;
                    let mut url = first.clone();
                    set(&mut url, param, &skipped.to_string());
                    url
                }
                Some(Pages::Number { param, .. }) if count > 0 => {
                    number += 1;
                    let mut url = first.clone();
                    set(&mut url, param, &number.to_string());
                    url
                }
                Some(Pages::Token { param, .. }) if next.is_some() => {
                    let mut url = first.clone();
                    set(&mut url, param, &next.unwrap_or_default());
                    url
                }
                Some(Pages::Link(_) | Pages::Header) if next.is_some() => {
                    self.client.follow(&url, &next.unwrap_or_default())?
                }
                _ => return Ok(got),
            };
        }
    }

    /// The token or the address of the next page.
    fn next(&self, answer: &Answer, text: &str, url: &Url) -> Result<Option<String>> {
        let path = match &self.stream.pages {
            Some(Pages::Header) => {
                return answer
                    .next
                    .as_deref()
                    .map(|n| Ok(self.client.follow(url, n)?.into()))
                    .transpose()
            }
            Some(Pages::Link(path) | Pages::Token { at: path, .. }) => path,
            _ => return Ok(None),
        };
        let Some(next) = at(text, path) else { return Ok(None) };
        if next.starts_with(['{', '[']) {
            let why = format!("the answer has no text at {path}, where the next page should be");
            return Err(Error::new(ErrorClass::Schema, why));
        }
        // Many say false or an empty text on the last page.
        Ok(word(next).filter(|w| w != "false"))
    }

    /// The rows that belong to the job, and their number.
    fn keep(
        &self,
        job: &Job,
        bytes: &[u8],
        starts: &[usize],
        got: &mut Got,
    ) -> Result<(Vec<u8>, u64)> {
        let (mut out, mut count) = (Vec::with_capacity(bytes.len()), 0);
        let (mut values, mut scratch) = (vec![], vec![]);
        for (i, start) in starts.iter().enumerate() {
            let end = starts.get(i + 1).copied().unwrap_or(bytes.len());
            let mut p = Parser { buf: bytes, pos: *start };
            let issue = p
                .record(&mut got.keys, &mut values)
                .map_err(|_| Error::fatal("a row is not valid JSON"))?;
            let sound = !matches!(issue, Some(Issue::NotAnObject));
            if sound && self.stream.columns.is_empty() {
                got.seen.resize_with(values.len().max(got.seen.len()), Seen::default);
                got.seen.iter_mut().zip(&values).for_each(|(s, v)| s.add(bytes, v, &mut scratch));
            }
            if sound && !self.wanted(job, bytes, &values, &mut got.last)? {
                continue;
            }
            out.extend_from_slice(&bytes[*start..end]);
            count += 1;
        }
        Ok((out, count))
    }

    /// Some APIs answer with more than they were asked for, which would load rows twice.
    fn wanted(
        &self,
        job: &Job,
        buf: &[u8],
        values: &[Value],
        last: &mut Option<Mark>,
    ) -> Result<bool> {
        let Some(place) = self.field else { return Ok(true) };
        let value = place.find(buf, values).and_then(|v| plain(buf, v));
        let bad = |what: &str| {
            let days = self.stream.days.as_ref().map(|d| &d.field);
            let field = days.or(self.stream.since.as_ref().map(|s| &s.field));
            Error::new(
                ErrorClass::BadData,
                format!("a row has no {what} at {}", field.map_or("", |f| f)),
            )
        };
        if let Some(days) = &job.days {
            let day = value.and_then(|v| day_of(&v)).ok_or_else(|| bad("date"))?;
            return Ok(days.contains(&day));
        }
        if !self.mark {
            return Ok(true);
        }
        let mark = value.and_then(|v| Mark::parse(&v));
        let mark = mark.ok_or_else(|| bad("whole number or time"))?;
        if mark.time && !self.repeats {
            return Err(Error::config(
                "since goes by a time, and several rows can have the same; so that none is \
                 missing or loaded twice, use write: merge with a key, or a number that only grows",
            ));
        }
        let old = job.since.as_ref();
        let new =
            old.is_none_or(|o| mark.order > o.order || (self.repeats && mark.order == o.order));
        if last.as_ref().is_none_or(|l| mark.order > l.order) {
            *last = Some(mark);
        }
        Ok(new)
    }
}

fn again() -> Error {
    Error::fatal(
        "the same page came twice, so the pages would never end or rows would be loaded twice; \
         check pages in the description",
    )
}

/// Replaces a parameter, or adds it.
fn set(url: &mut Url, name: &str, value: &str) {
    let others: Vec<_> = url
        .query_pairs()
        .filter(|(n, _)| n != name)
        .map(|(n, v)| (n.into_owned(), v.into_owned()))
        .collect();
    url.query_pairs_mut().clear().extend_pairs(others).append_pair(name, value);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_number_is_a_place_in_a_list() {
        let buf = br#"[{"text": "a"}, {"text": "b"}]"#;
        let list = Value { kind: Kind::Nested, start: 0, end: buf.len() as _ };
        let second = member(buf, list, "1").unwrap();
        assert_eq!(plain(buf, member(buf, second, "text").unwrap()).as_deref(), Some("b"));
        for missing in ["2", "text"] {
            assert!(member(buf, list, missing).is_none());
        }
    }
}
