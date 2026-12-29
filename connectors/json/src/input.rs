//! Records of a file, or of a byte range of it: one on each line, or in a list anywhere in one
//! large document. Only one record at a time has to fit in memory.

use crate::geo;
use crate::parse::{unescape, Broken, Issue, Keys, Kind, Parser, Value};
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
    /// All of it, without what is around it.
    pub raw: &'a [u8],
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Wrong {
    Syntax(&'static str),
    Issue(Issue),
    /// A GeoJSON feature that is not a row: why, in words a user can act on.
    Geo(String),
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
    list: Option<bool>,
    keys: &mut Keys,
    cancel: &Cancel,
    mut each: impl FnMut(&Record, &Keys) -> Flow,
) -> Result<bool> {
    // What `each` says is complete. Everything else needs the name of the file.
    let mut failed = None;
    let each = |record: &Record, keys: &Keys| {
        each(record, keys).or_else(|e| {
            failed = Some(e);
            Ok(Break(()))
        })
    };
    let run = || {
        let mut input = Input::new(part, cancel)?;
        // A later part is never one of a list, which is not split.
        let first = part.range.start == part.head.bytes;
        let list = list.unwrap_or(!path.is_empty() || (first && input.peek()? == Some(b'[')));
        if list {
            let mut walk = Walk { input, keys, each, values: vec![], record: 0, geometry: "" };
            // Each line may be a document of its own.
            while walk.input.peek()?.is_some() && walk.find(path)?.is_continue() {}
        } else {
            // From the start again, as white space before the first record can have lines too.
            if input.consumed > 0 {
                input = Input::new(part, cancel)?;
            }
            input.pos = 0;
            lines(input, keys, each)?;
        }
        Ok(list)
    };
    let list = run().map_err(|e: Error| e.context(&part.name))?;
    failed.map_or(Ok(list), Err)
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
    /// The bytes of one GeoJSON document, kept while it is not known to be a collection whose
    /// features stream past. `None` once it is, or if it grew past a record.
    capture: Option<Vec<u8>>,
    capture_from: u64,
}

impl<'a> Input<'a> {
    fn new(part: &'a Part, cancel: &'a Cancel) -> Result<Self> {
        let (from, buf) = (part.open()?, vec![0; BUFFER]);
        Ok(Self {
            part,
            cancel,
            from,
            buf,
            filled: 0,
            pos: 0,
            consumed: 0,
            last: false,
            capture: None,
            capture_from: 0,
        })
    }

    fn data(&self) -> &[u8] {
        &self.buf[..self.filled]
    }

    /// Makes room and reads on. Afterwards `pos` is 0.
    fn more(&mut self) -> Result<()> {
        self.cancel.check()?;
        if let Some(capture) = &mut self.capture {
            let start = self.capture_from.saturating_sub(self.consumed) as usize;
            if start < self.pos {
                capture.extend_from_slice(&self.buf[start..self.pos]);
            }
            if capture.len() > MAX_ROW {
                // Too large to be one row. A collection may still stream on without it.
                self.capture = None;
            }
        }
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

impl Input<'_> {
    fn start_capture(&mut self) {
        self.capture = Some(vec![]);
        self.capture_from = self.consumed + self.pos as u64;
    }

    /// The captured document, from its first byte to `pos`. `None` if it outgrew a record.
    fn take_capture(&mut self) -> Option<Vec<u8>> {
        let mut capture = self.capture.take()?;
        let start = self.capture_from.saturating_sub(self.consumed) as usize;
        capture.extend_from_slice(&self.buf[start..self.pos]);
        (capture.len() <= MAX_ROW).then_some(capture)
    }
}

fn lines(
    mut input: Input,
    keys: &mut Keys,
    mut each: impl FnMut(&Record, &Keys) -> Flow,
) -> Result<()> {
    let (mut line, mut values) = (0, vec![]);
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
            let raw = data[p.pos..end].trim_ascii_end();
            let wrong = match p.record(keys, &mut values) {
                Ok(issue) => {
                    p.space();
                    let more = Wrong::Syntax("something follows the value on the same line");
                    (p.pos < end).then_some(more).or(issue.map(Wrong::Issue))
                }
                Err(Broken::Unfinished) => {
                    Some(Wrong::Syntax("the line ends in the middle of a value"))
                }
                Err(Broken::Wrong(why)) => Some(Wrong::Syntax(why)),
            };
            let until = input.consumed + end as u64;
            let record = Record { buf: data, text, values: &values, wrong, place, until, raw };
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
    /// The column a GeoJSON geometry goes in.
    geometry: &'a str,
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
                let start = p.pos;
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
                    raw: &data[start..p.pos],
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

/// GeoJSON records: the features of a FeatureCollection, streamed one at a time, or a single
/// Feature or geometry as one row. Several such documents may follow each other, as with
/// `records`. Only one feature at a time has to fit in memory; a collection never does.
pub fn geojson_records(
    part: &Part,
    geometry: &str,
    keys: &mut Keys,
    cancel: &Cancel,
    mut each: impl FnMut(&Record, &Keys) -> Flow,
) -> Result<bool> {
    let mut failed = None;
    let each = |record: &Record, keys: &Keys| {
        each(record, keys).or_else(|e| {
            failed = Some(e);
            Ok(Break(()))
        })
    };
    let run = || {
        let input = Input::new(part, cancel)?;
        let mut walk = Walk { input, keys, each, values: vec![], record: 0, geometry };
        while let Some(first) = walk.input.peek()? {
            if first != b'{' {
                let why = "not a GeoJSON object: a file holds a FeatureCollection, a Feature \
                           or a geometry";
                return Err(Error::new(ErrorClass::Schema, why));
            }
            if walk.document()?.is_break() {
                break;
            }
        }
        Ok(true)
    };
    let whole = run().map_err(|e: Error| e.context(&part.name))?;
    failed.map_or(Ok(whole), Err)
}

const MISSING_VALUE: Value = Value { start: 0, end: 0, kind: Kind::Missing };
const NULL_VALUE: Value = Value { start: 0, end: 0, kind: Kind::Null };

/// One feature object, from its `{` to its `}`. Its properties are the columns, its geometry
/// goes in the `geometry` column as the JSON object it is, and its `id`, if it has one, in a
/// column of that name. Foreign members are left out.
fn feature(
    p: &mut Parser,
    keys: &mut Keys,
    values: &mut Vec<Value>,
    geometry: &str,
) -> Result<Option<Wrong>, Broken> {
    values.clear();
    values.resize(keys.names().len(), MISSING_VALUE);
    let mut wrong: Option<Wrong> = None;
    // A key without a column is not an error if columns were chosen, so it must not hide one.
    let complain = |wrong: &mut Option<Wrong>, why: String| {
        if matches!(wrong, None | Some(Wrong::Issue(Issue::Unknown(_)))) {
            *wrong = Some(Wrong::Geo(why));
        }
    };
    let mut seen_type = false;
    let (mut geom, mut id) = (None, None);
    let (mut seen_geom, mut seen_id, mut seen_props) = (false, false, false);
    p.pos += 1; // the {
    p.space();
    if p.buf.get(p.pos) == Some(&b'}') {
        p.pos += 1;
    } else {
        loop {
            let key = p.key()?;
            let raw = &p.buf[key.start as usize..key.end as usize];
            let mut name = vec![];
            unescape(raw, &mut name).map_err(Broken::Wrong)?;
            let name = String::from_utf8_lossy(&name).into_owned();
            p.space();
            match name.as_str() {
                "type" => {
                    let value = p.value()?;
                    if std::mem::replace(&mut seen_type, true) {
                        complain(&mut wrong, "the key \"type\" is there twice".into());
                    }
                    let text = match value.kind {
                        Kind::Text { .. } => {
                            let raw = &p.buf[value.start as usize..value.end as usize];
                            let mut out = vec![];
                            unescape(raw, &mut out).map_err(Broken::Wrong)?;
                            String::from_utf8_lossy(&out).into_owned()
                        }
                        _ => String::new(),
                    };
                    if text != "Feature" {
                        complain(
                            &mut wrong,
                            format!("a feature has \"type\": \"Feature\", not {text:?}"),
                        );
                    }
                }
                "geometry" => {
                    let value = p.value()?;
                    if std::mem::replace(&mut seen_geom, true) {
                        complain(&mut wrong, "the key \"geometry\" is there twice".into());
                    }
                    match value.kind {
                        Kind::Null => geom = Some(value),
                        Kind::Nested if p.buf[value.start as usize] == b'{' => {
                            let raw = &p.buf[value.start as usize..value.end as usize];
                            if let Err(why) = geo::check(raw) {
                                complain(&mut wrong, why);
                            }
                            geom = Some(value);
                        }
                        _ => complain(
                            &mut wrong,
                            "the geometry of a feature is an object or null".into(),
                        ),
                    }
                }
                "properties" => {
                    if std::mem::replace(&mut seen_props, true) {
                        complain(&mut wrong, "the key \"properties\" is there twice".into());
                    }
                    if p.buf.get(p.pos) == Some(&b'{') {
                        if let Some(issue) = p.record(keys, values)? {
                            if wrong.is_none() {
                                wrong = Some(Wrong::Issue(issue));
                            }
                        }
                    } else {
                        let value = p.value()?;
                        if value.kind != Kind::Null {
                            complain(
                                &mut wrong,
                                "the properties of a feature are an object or null".into(),
                            );
                        }
                    }
                }
                "id" => {
                    let value = p.value()?;
                    if std::mem::replace(&mut seen_id, true) {
                        complain(&mut wrong, "the key \"id\" is there twice".into());
                    }
                    match value.kind {
                        Kind::Text { .. } | Kind::Number => id = Some(value),
                        _ => complain(&mut wrong, "the id of a feature is text or a number".into()),
                    }
                }
                // A foreign member: checked as JSON, and left out.
                _ => {
                    p.value()?;
                }
            }
            p.space();
            match p.buf.get(p.pos) {
                Some(b',') => {
                    p.pos += 1;
                    p.space();
                }
                Some(b'}') => {
                    p.pos += 1;
                    break;
                }
                None => return Err(Broken::Unfinished),
                _ => return Err(Broken::Wrong("a comma or a closing } is expected")),
            }
        }
    }
    if !seen_type {
        complain(&mut wrong, "a feature has no \"type\": \"Feature\"".into());
    }
    // The geometry column is always there, null where a feature has none. The id column only
    // where some feature has an id.
    let mut put =
        |values: &mut Vec<Value>, keys: &mut Keys, name: &str, value: Value, why: String| {
            if let Some(at) = keys.at(name) {
                values.resize(keys.names().len(), MISSING_VALUE);
                if values[at].kind != Kind::Missing {
                    complain(&mut wrong, why);
                } else {
                    values[at] = value;
                }
            } else if value.kind != Kind::Null && wrong.is_none() {
                wrong = Some(Wrong::Issue(Issue::Unknown(name.into())));
            }
        };
    put(
        values,
        keys,
        geometry,
        geom.unwrap_or(NULL_VALUE),
        format!(
            "a property is also called {geometry:?}, so the geometry has nowhere to go; set \
             geometry to another column name"
        ),
    );
    if let Some(id) = id {
        put(
            values,
            keys,
            "id",
            id,
            "a property is also called \"id\", so the feature id has nowhere to go".into(),
        );
    }
    values.resize(keys.names().len(), MISSING_VALUE);
    Ok(wrong)
}

impl<F: FnMut(&Record, &Keys) -> Flow> Walk<'_, F> {
    /// One GeoJSON document. A collection streams its features; anything else is one row, held
    /// whole while it is read, as a record is.
    fn document(&mut self) -> Flow {
        self.input.start_capture();
        let (mut ty, mut features, mut twice) = (None::<String>, false, false);
        let mut more = self.enter(b'}')?;
        while more {
            let name = self.key()?;
            match name.as_str() {
                "features" if !features => {
                    features = true;
                    self.input.capture = None;
                    if self.features()?.is_break() {
                        return Ok(Break(()));
                    }
                }
                "features" => {
                    twice = true;
                    self.skip(1)?;
                }
                "type" => {
                    let value = self.step(|p| p.value())?;
                    let text = match value.kind {
                        Kind::Text { .. } => {
                            // The value is in the buffer the step just used.
                            let raw = &self.input.data()[value.start as usize..value.end as usize];
                            let mut out = vec![];
                            unescape(raw, &mut out).map_err(|why| self.broken(why))?;
                            String::from_utf8_lossy(&out).into_owned()
                        }
                        _ => String::new(),
                    };
                    if ty.replace(text).is_some() {
                        twice = true;
                    }
                }
                _ => self.skip(1)?,
            }
            more = self.another(b'}')?;
        }
        let until = self.input.consumed + self.input.pos as u64;
        if features {
            if twice || ty.as_deref() != Some("FeatureCollection") {
                let why = "a document with \"features\" must have \"type\": \
                           \"FeatureCollection\", once";
                return Err(Error::new(ErrorClass::Schema, why));
            }
            return Ok(Continue(()));
        }
        let Some(buf) = self.input.take_capture() else {
            return Err(bad("a GeoJSON document is larger than 128 MB"));
        };
        self.record += 1;
        let wrong = match ty.as_deref() {
            Some("Feature") => {
                let mut p = Parser { buf: &buf, pos: 0 };
                p.space();
                match feature(&mut p, self.keys, &mut self.values, self.geometry) {
                    Ok(wrong) => wrong,
                    Err(Broken::Wrong(why)) => Some(Wrong::Syntax(why)),
                    Err(Broken::Unfinished) => Some(Wrong::Syntax("the feature ends early")),
                }
            }
            Some(name) if geo::is_geometry_type(name) => {
                self.values.clear();
                self.values.resize(self.keys.names().len(), MISSING_VALUE);
                let wrong = geo::check(&buf).err().map(Wrong::Geo);
                if let Some(at) = self.keys.at(self.geometry) {
                    self.values.resize(self.keys.names().len(), MISSING_VALUE);
                    self.values[at] = Value { start: 0, end: buf.len() as u32, kind: Kind::Nested };
                }
                wrong
            }
            Some("FeatureCollection") => {
                let why = "a FeatureCollection has no \"features\" list";
                return Err(Error::new(ErrorClass::Schema, why));
            }
            _ => {
                let why = "not a GeoJSON object: its \"type\" is not \"FeatureCollection\", \
                           \"Feature\" or a geometry type";
                return Err(Error::new(ErrorClass::Schema, why));
            }
        };
        self.values.resize(self.keys.names().len(), MISSING_VALUE);
        let record = Record {
            buf: &buf,
            text: valid_text(&buf),
            values: &self.values,
            wrong,
            place: Place::Record(self.record),
            until,
            raw: &buf,
        };
        (self.each)(&record, self.keys)
    }

    /// The list of features of a collection, one row each.
    fn features(&mut self) -> Flow {
        if self.next()? != b'[' {
            let why = "the \"features\" of a FeatureCollection are not a list";
            return Err(Error::new(ErrorClass::Schema, why));
        }
        let mut more = self.enter(b']')?;
        while more {
            loop {
                let data = &self.input.buf[..self.input.filled];
                let text = valid_text(data);
                let mut p = Parser { buf: data, pos: self.input.pos };
                p.space();
                let start = p.pos;
                let found = if data.get(start) == Some(&b'{') {
                    feature(&mut p, self.keys, &mut self.values, self.geometry)
                } else {
                    match p.value() {
                        Ok(_) => {
                            self.values.clear();
                            self.values.resize(self.keys.names().len(), MISSING_VALUE);
                            Ok(Some(Wrong::Geo("a feature is not an object".into())))
                        }
                        Err(broken) => Err(broken),
                    }
                };
                match found {
                    Ok(wrong) => {
                        self.input.pos = p.pos;
                        self.record += 1;
                        self.values.resize(self.keys.names().len(), MISSING_VALUE);
                        let record = Record {
                            buf: data,
                            text,
                            values: &self.values,
                            wrong,
                            place: Place::Record(self.record),
                            until: self.input.consumed + p.pos as u64,
                            raw: &data[start..p.pos],
                        };
                        if (self.each)(&record, self.keys)?.is_break() {
                            return Ok(Break(()));
                        }
                    }
                    Err(Broken::Unfinished) if self.input.last => return Err(self.cut_short()),
                    Err(Broken::Unfinished) => {
                        self.input.more()?;
                        continue;
                    }
                    Err(Broken::Wrong(why)) => return Err(self.broken(why)),
                }
                break;
            }
            more = self.another(b']')?;
        }
        Ok(Continue(()))
    }
}

/// Where the first line after `at` starts, or `end`. A line break inside a value is always
/// written as an escape, so there is no doubt.
pub fn next_line(part: &Part, at: u64, cancel: &Cancel) -> Result<u64> {
    debug_assert!(part.compression == Compression::None);
    let mut from = elver_files::input::At { file: &part.file, at, end: part.range.end };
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Read as Config;
    use crate::source::Json;
    use elver_files::input::Head;
    use std::io::Write;
    use std::ops::Range;

    struct Random(u64);
    impl Random {
        fn below(&mut self, n: usize) -> usize {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            (self.0 % n as u64) as usize
        }
    }

    fn part(content: &[u8], range: Range<u64>) -> Part {
        let mut file = tempfile::tempfile().unwrap();
        file.write_all(content).unwrap();
        let size = content.len() as u64;
        Part::new("t", file.into(), Compression::None, range, size, Head::default())
    }

    /// Every record's place, problem and values.
    fn read(part: &Part, path: &[&str]) -> Result<Vec<String>> {
        let path: Vec<String> = path.iter().map(|p| p.to_string()).collect();
        let mut keys = Keys::growing();
        let mut out = vec![];
        records(part, &path, None, &mut keys, &Cancel::default(), |r, keys| {
            let place = match r.place {
                Place::Line(line) => part.line(line)?,
                Place::Record(n) => n,
            };
            let values = r.values.iter().zip(keys.names()).filter(|(v, _)| v.end > 0);
            let values: Vec<_> = values.map(|(v, n)| (n, r.text(v.start, v.end))).collect();
            out.push(format!("{place} {:?} {values:?}", r.wrong));
            Ok(Continue(()))
        })?;
        Ok(out)
    }

    fn line(random: &mut Random) -> String {
        let text = ["", "}\\n{", "\\\"", "x", "é", "\\\\", "],["][random.below(7)];
        match random.below(12) {
            0 => "".into(),
            1 => "  \t".into(),
            2 => "{\"a\": tru".into(),
            3 => "[1, 2]".into(),
            4 => "{\"a\": 1} {\"a\": 2}".into(),
            n => format!("{{\"a\": {n}, \"b\": \"{text}\", \"c\": [{{\"d\": \"{text}\"}}]}}"),
        }
    }

    #[test]
    fn pieces_of_lines_equal_the_whole() {
        let mut random = Random(3);
        let mut split_up = 0;
        for _ in 0..3_000 {
            // A list as the first line would make the whole file a list.
            let mut text = "{\"a\": 0}\n".to_string();
            for _ in 0..random.below(12) {
                text += &line(&mut random);
                text += ["\n", "\r\n"][random.below(2)];
            }
            if random.below(3) == 0 {
                text += "{\"a\": 5}";
            }
            let size = text.len() as u64;
            let whole = part(text.as_bytes(), 0..size);
            let expected = read(&whole, &[]).unwrap();
            let cancel = Cancel::default();
            let json = Json {
                config: Config {
                    records: vec![],
                    format: Default::default(),
                    geometry: "geometry".into(),
                },
            };
            let cuts = json.cuts(&whole, 1 + random.below(9) as u64, &cancel).unwrap();
            assert_eq!((cuts[0].start, cuts[cuts.len() - 1].end), (0, size));
            assert!(cuts.windows(2).all(|w| w[0].end == w[1].start && w[0].start < w[0].end));
            split_up += usize::from(cuts.len() > 1);
            let pieces = cuts.iter().map(|r| read(&part(text.as_bytes(), r.clone()), &[]));
            let pieces: Result<Vec<_>> = pieces.collect();
            assert_eq!(pieces.unwrap().concat(), expected, "{text:?} {cuts:?}");
        }
        assert!(split_up > 1_500, "{split_up}");
    }

    const DOCUMENT: &str = r#" {"meta": {"data": [1, {"items": 2}], "n": -1.5e3}, "x": "]}",
        "data": {"more": [[], {}], "items": [ {"a": 1}, 7 , {"a": "é", "b": [{}]},{} ], "z": null} }
        {"data": {"items": []}} {"data": {"items": [{"b": false}]}} "#;

    #[test]
    fn a_list_inside_documents() {
        let read =
            |text: &str, path: &[&str]| read(&part(text.as_bytes(), 0..text.len() as u64), path);
        let not = r#"Some(Issue(NotAnObject))"#;
        assert_eq!(
            read(DOCUMENT, &["data", "items"]).unwrap(),
            [
                r#"1 None [("a", Some("1"))]"#.to_string(),
                format!("2 {not} []"),
                r#"3 None [("a", Some("é")), ("b", Some("[{}]"))]"#.into(),
                "4 None []".into(),
                r#"5 None [("b", Some("false"))]"#.into(),
            ]
        );
        for (text, path, why) in [
            (r#"{"a": [], "a": []}"#, &["a"][..], "twice"),
            (r#"{"b": []}"#, &["a"], "missing"),
            (r#"[]"#, &["a"], "not in an object"),
            (r#"{"a": {}}"#, &["a"], "not in a list"),
            (r#"{"a": null}"#, &["a"], "not in a list"),
            (r#"{"a": [{}] "b": 1}"#, &["a"], "after record 1"),
            (r#"{"a": [{},]}"#, &["a"], "a value is expected"),
            (r#"{"a": [{}]}}"#, &["a"], "not in an object"),
            (r#"[{}] x"#, &[], "not in a list"),
            (r#"[{} {}]"#, &[], "after record 1"),
            (r#"[{"a": 01}]"#, &[], "leading zeros"),
        ] {
            let e = read(text, path).expect_err(text);
            assert!(e.message.contains(why), "{text}: {e}");
        }
        let deep = format!("{{\"b\": {}, \"a\": []}}", "[".repeat(100_000));
        assert!(read(&deep, &["a"]).unwrap_err().message.contains("128 deep"));
    }

    /// A file that ends too early must never pass for a shorter list.
    #[test]
    fn every_cut_through_a_document_is_an_error() {
        let one = DOCUMENT.find("        {\"data\": {\"items\": []}}").unwrap();
        let text = DOCUMENT[..one].trim();
        for cut in 1..text.len() {
            let bytes = &text.as_bytes()[..cut];
            assert!(read(&part(bytes, 0..cut as u64), &["data", "items"]).is_err(), "{cut}");
        }
        let list = "[{\"a\": 1}, {\"a\": 2}]";
        for cut in 1..list.len() {
            assert!(read(&part(&list.as_bytes()[..cut], 0..cut as u64), &[]).is_err(), "{cut}");
        }
    }

    /// Records, white space and values around the list, all across the edges of the buffer.
    #[test]
    fn a_document_much_larger_than_the_buffer() {
        let mut random = Random(9);
        let mut text = format!("{{\"skip\": [{}0], \"list\": [", "\"some text\", ".repeat(100_000));
        let mut expected = vec![];
        for i in 1..=30_000 {
            let pad = "é".repeat(random.below(60));
            text += &format!("{}{{\"n\": {i}, \"t\": \"{pad}\"}}", if i > 1 { " ,\n" } else { "" });
            expected.push(format!("{i} None [(\"n\", Some(\"{i}\")), (\"t\", Some({pad:?}))]"));
            if i % 10_000 == 0 {
                text += &" ".repeat(700_000);
            }
        }
        // One record larger than the buffer.
        let huge = "x".repeat(3 << 20);
        text += &format!(", {{\"t\": \"{huge}\"}}], \"after\": \"{huge}\"}}");
        let mut found = read(&part(text.as_bytes(), 0..text.len() as u64), &["list"]).unwrap();
        assert!(found.pop().unwrap().len() > 3 << 20);
        assert!(found == expected);
    }
}
