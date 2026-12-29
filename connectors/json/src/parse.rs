//! Finds the keys and values of one JSON object, without changing or copying anything.
//!
//! Everything RFC 8259 forbids is refused, also inside nested values, which are only checked here
//! and otherwise left as they are.

use std::collections::HashMap;

/// Objects and lists inside each other, including the record itself.
const MAX_DEPTH: u32 = 128;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    /// The object does not have this key.
    Missing,
    Null,
    True,
    False,
    Number,
    /// Without the quotes. `escaped`: with at least one backslash.
    Text {
        escaped: bool,
    },
    /// An object or a list.
    Nested,
}

/// Where a value is in the buffer.
#[derive(Debug, Clone, Copy)]
pub struct Value {
    pub start: u32,
    pub end: u32,
    pub kind: Kind,
}

const MISSING: Value = Value { start: 0, end: 0, kind: Kind::Missing };

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Broken {
    /// The input ends too early. More of it may help.
    Unfinished,
    Wrong(&'static str),
}

type Found<T> = Result<T, Broken>;

/// Why a record that is valid JSON is not a row all the same.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Issue {
    NotAnObject,
    Twice(String),
    Unknown(String),
}

/// The keys that are known, and which column each belongs to.
#[derive(Debug, Clone, Default)]
pub struct Keys {
    names: Vec<String>,
    /// The same as nearly every program writes them, with quotes and a colon right after. Empty if
    /// there is something to escape.
    usual: Vec<Vec<u8>>,
    at: HashMap<Vec<u8>, usize>,
    /// The column of each key of the last object, as most are written in the same order.
    order: Vec<usize>,
    /// New keys become new columns.
    grow: bool,
}

impl Keys {
    /// Takes every key it sees.
    pub fn growing() -> Self {
        Self { grow: true, ..Self::default() }
    }

    pub fn add(&mut self, name: &str) -> usize {
        let next = self.names.len();
        let at = *self.at.entry(name.into()).or_insert(next);
        if at == next {
            self.names.push(name.into());
            let plain = special(name.as_bytes(), 0).is_none();
            self.usual.push(if plain { format!("\"{name}\":").into() } else { vec![] });
            self.order.push(at);
        }
        at
    }

    pub fn names(&self) -> &[String] {
        &self.names
    }

    /// The column of a key, if it is known. New keys become columns only while growing.
    pub fn at(&mut self, name: &str) -> Option<usize> {
        if self.grow {
            Some(self.add(name))
        } else {
            self.at.get(name.as_bytes()).copied()
        }
    }

    /// Is this the key that was the `n`th in the last object? Returns its column, and the length
    /// up to and including the colon.
    #[inline]
    fn expected(&self, n: usize, input: &[u8]) -> Option<(usize, usize)> {
        let at = *self.order.get(n)?;
        let usual = &self.usual[at];
        (!usual.is_empty() && input.starts_with(usual)).then_some((at, usual.len()))
    }

    /// The column of the `n`th key of an object.
    fn find(&mut self, n: usize, key: &[u8]) -> Option<usize> {
        let at = match self.at.get(key) {
            Some(at) => *at,
            None if self.grow => self.add(std::str::from_utf8(key).ok()?),
            None => return None,
        };
        if let Some(known) = self.order.get_mut(n) {
            *known = at;
        }
        Some(at)
    }
}

/// Reads `buf` from `pos` on.
pub struct Parser<'a> {
    pub buf: &'a [u8],
    pub pos: usize,
}

const LOW: u64 = 0x7F7F_7F7F_7F7F_7F7F;
const ONES: u64 = 0x0101_0101_0101_0101;

/// The first quote, backslash or control character from `at` on, looking at eight bytes at a time.
#[inline]
pub fn special(buf: &[u8], mut at: usize) -> Option<usize> {
    let zero = |y: u64| !(((y & LOW) + LOW) | y | LOW);
    while let Some(part) = buf.get(at..).and_then(|b| b.first_chunk::<8>()) {
        let x = u64::from_le_bytes(*part);
        // The top bit of each byte that is `"`, `\`, or below 0x20.
        let hit = zero(x ^ (ONES * u64::from(b'"')))
            | zero(x ^ (ONES * u64::from(b'\\')))
            | zero(x & (ONES * 0xE0));
        if hit != 0 {
            return Some(at + hit.trailing_zeros() as usize / 8);
        }
        at += 8;
    }
    let rest = buf.get(at..)?;
    rest.iter().position(|b| matches!(b, b'"' | b'\\' | 0..=0x1f)).map(|i| at + i)
}

impl<'a> Parser<'a> {
    #[inline]
    fn peek(&self) -> Found<u8> {
        self.buf.get(self.pos).copied().ok_or(Broken::Unfinished)
    }

    #[inline]
    pub fn space(&mut self) {
        while let Some(b' ' | b'\t' | b'\n' | b'\r') = self.buf.get(self.pos) {
            self.pos += 1;
        }
    }

    /// Skips the opening quote and returns what is before the closing one.
    #[inline]
    pub fn string(&mut self) -> Found<Value> {
        let start = self.pos + 1;
        let mut at = start;
        let mut escaped = false;
        loop {
            let i = special(self.buf, at).ok_or(Broken::Unfinished)?;
            match self.buf[i] {
                b'"' => {
                    self.pos = i + 1;
                    let kind = Kind::Text { escaped };
                    return Ok(Value { start: start as u32, end: i as u32, kind });
                }
                b'\\' => {
                    escaped = true;
                    at = match self.buf.get(i + 1) {
                        Some(b'"' | b'\\' | b'/' | b'b' | b'f' | b'n' | b'r' | b't') => i + 2,
                        Some(b'u') => {
                            let digits = &self.buf[i + 2..self.buf.len().min(i + 6)];
                            if !digits.iter().all(u8::is_ascii_hexdigit) {
                                return Err(Broken::Wrong("four digits must follow \\u"));
                            }
                            i + 2 + digits.len()
                        }
                        Some(_) => return Err(Broken::Wrong("an unknown escape after a \\")),
                        None => return Err(Broken::Unfinished),
                    }
                }
                _ => return Err(Broken::Wrong("a line break or control character inside text")),
            }
        }
    }

    #[inline]
    fn number(&mut self) -> Found<()> {
        const NOT: Broken = Broken::Wrong("not a number as JSON writes them");
        let buf = self.buf;
        let digits = |mut at: usize| {
            let start = at;
            while buf.get(at).is_some_and(u8::is_ascii_digit) {
                at += 1;
            }
            match buf.get(at) {
                None => Err(Broken::Unfinished),
                _ if at == start => Err(NOT),
                Some(next) => Ok((at, *next)),
            }
        };
        let start = self.pos + usize::from(buf[self.pos] == b'-');
        let (mut at, mut next) = digits(start)?;
        if at > start + 1 && buf[start] == b'0' {
            return Err(Broken::Wrong("a number with leading zeros"));
        }
        if next == b'.' {
            (at, next) = digits(at + 1)?;
        }
        if matches!(next, b'e' | b'E') {
            let sign = matches!(buf.get(at + 1), Some(b'+' | b'-'));
            (at, _) = digits(at + 1 + usize::from(sign))?;
        }
        self.pos = at;
        Ok(())
    }

    fn word(&mut self, word: &[u8]) -> Found<()> {
        let rest = &self.buf[self.pos..];
        if rest.starts_with(word) {
            self.pos += word.len();
            Ok(())
        } else if word.starts_with(rest) {
            Err(Broken::Unfinished)
        } else {
            Err(Broken::Wrong("a value is expected"))
        }
    }

    /// Any value. A number at the very end of the buffer is unfinished, as more digits may follow.
    #[inline]
    pub fn value(&mut self) -> Found<Value> {
        let start = self.pos;
        let kind = match self.peek()? {
            b'"' => return self.string(),
            b'-' | b'0'..=b'9' => {
                self.number()?;
                Kind::Number
            }
            b'{' | b'[' => {
                self.nested()?;
                Kind::Nested
            }
            b't' => {
                self.word(b"true")?;
                Kind::True
            }
            b'f' => {
                self.word(b"false")?;
                Kind::False
            }
            b'n' => {
                self.word(b"null")?;
                Kind::Null
            }
            _ => return Err(Broken::Wrong("a value is expected")),
        };
        Ok(Value { start: start as u32, end: self.pos as u32, kind })
    }

    /// Checks an object or a list, however deep, without recursion.
    fn nested(&mut self) -> Found<()> {
        // One bit for each level, set for an object. The lowest is the innermost.
        let (mut objects, mut depth) = (0u128, 0);
        loop {
            // Here a value is expected.
            let open = self.peek()?;
            if matches!(open, b'{' | b'[') {
                depth += 1;
                if depth >= MAX_DEPTH {
                    return Err(Broken::Wrong("values nested more than 128 deep"));
                }
                objects = objects << 1 | u128::from(open == b'{');
                self.pos += 1;
                self.space();
                let next = self.peek()?;
                // Only an empty one may end right here.
                if next != b'}' && next != b']' {
                    if open == b'{' {
                        self.key()?;
                    }
                    continue;
                }
            } else {
                self.value()?;
            }
            // Here a value has ended, or an empty object or list is about to.
            loop {
                self.space();
                let object = objects & 1 == 1;
                match self.peek()? {
                    b'}' if object => {}
                    b']' if !object => {}
                    b',' => {
                        self.pos += 1;
                        self.space();
                        if object {
                            self.key()?;
                        }
                        break;
                    }
                    _ => return Err(Broken::Wrong("a comma or the end of a value is expected")),
                }
                self.pos += 1;
                objects >>= 1;
                depth -= 1;
                if depth == 0 {
                    return Ok(());
                }
            }
        }
    }

    /// A key and its colon, up to the value.
    #[inline]
    pub fn key(&mut self) -> Found<Value> {
        if self.peek()? != b'"' {
            return Err(Broken::Wrong("a key in quotes is expected"));
        }
        let key = self.string()?;
        self.space();
        if self.peek()? != b':' {
            return Err(Broken::Wrong("a colon is expected after a key"));
        }
        self.pos += 1;
        self.space();
        Ok(key)
    }

    /// A whole record. `values` gets one entry for each known key.
    pub fn record(&mut self, keys: &mut Keys, values: &mut Vec<Value>) -> Found<Option<Issue>> {
        values.clear();
        values.resize(keys.names.len(), MISSING);
        if self.peek()? != b'{' {
            self.value()?;
            return Ok(Some(Issue::NotAnObject));
        }
        self.pos += 1;
        self.space();
        if self.peek()? == b'}' {
            self.pos += 1;
            return Ok(None);
        }
        let mut issue = None;
        let mut n = 0;
        loop {
            let at = match keys.expected(n, &self.buf[self.pos..]) {
                Some((at, length)) => {
                    self.pos += length;
                    self.space();
                    Ok(at)
                }
                None => {
                    let key = self.key()?;
                    let raw = &self.buf[key.start as usize..key.end as usize];
                    let mut name = vec![];
                    unescape(raw, &mut name).map_err(Broken::Wrong)?;
                    keys.find(n, &name).ok_or(name)
                }
            };
            let value = self.value()?;
            match at {
                Ok(at) => {
                    if at == values.len() {
                        values.push(MISSING);
                    }
                    if values[at].kind != Kind::Missing {
                        issue = Some(Issue::Twice(keys.names[at].clone()));
                    }
                    values[at] = value;
                }
                Err(name) if issue.is_none() => {
                    issue = Some(Issue::Unknown(String::from_utf8_lossy(&name).into()));
                }
                Err(_) => {}
            }
            n += 1;
            self.space();
            match self.peek()? {
                b',' => {
                    self.pos += 1;
                    self.space();
                }
                b'}' => {
                    self.pos += 1;
                    return Ok(issue);
                }
                _ => return Err(Broken::Wrong("a comma or a closing } is expected")),
            }
        }
    }
}

/// Is this one JSON value and nothing else?
pub fn valid(text: &str) -> bool {
    // Something must follow a number.
    let ended = text.bytes().last().is_some_and(|b| b.is_ascii_digit());
    if ended {
        return valid(&format!("{text} "));
    }
    let mut p = Parser { buf: text.as_bytes(), pos: 0 };
    p.space();
    let value = p.value();
    p.space();
    value.is_ok() && p.pos == text.len()
}

/// Replaces the escapes in a string that the parser has accepted. It fails for half of a pair,
/// which stands for no character.
pub fn unescape(raw: &[u8], out: &mut Vec<u8>) -> Result<(), &'static str> {
    const HALF: &str = "a \\u escape that is only half a character";
    out.clear();
    let mut rest = raw;
    let hex = |b: &[u8]| {
        let digits = std::str::from_utf8(b.get(..4)?).ok()?;
        u32::from_str_radix(digits, 16).ok()
    };
    while let Some(at) = memchr::memchr(b'\\', rest) {
        out.extend_from_slice(&rest[..at]);
        let (escape, after) = (rest[at + 1], &rest[at + 2..]);
        rest = after;
        out.push(match escape {
            b'b' => 8,
            b'f' => 12,
            b'n' => b'\n',
            b'r' => b'\r',
            b't' => b'\t',
            b'u' => {
                let mut code = hex(after).ok_or(HALF)?;
                rest = &after[4..];
                if (0xD800..0xDC00).contains(&code) {
                    let low = rest.strip_prefix(b"\\u").and_then(hex).ok_or(HALF)?;
                    let low = low.checked_sub(0xDC00).filter(|l| *l < 0x400).ok_or(HALF)?;
                    code = 0x10000 + ((code - 0xD800) << 10) + low;
                    rest = &rest[6..];
                }
                let c = char::from_u32(code).ok_or(HALF)?;
                out.extend_from_slice(c.encode_utf8(&mut [0; 4]).as_bytes());
                continue;
            }
            other => other,
        });
    }
    out.extend_from_slice(rest);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::value::RawValue;

    struct Random(u64);
    impl Random {
        fn below(&mut self, n: usize) -> usize {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            (self.0 % n as u64) as usize
        }
    }

    /// Another parser's opinion: the keys and raw values of an object.
    fn expected(text: &str) -> Option<Vec<(String, String)>> {
        struct Pairs(Vec<(String, String)>);
        impl<'de> serde::Deserialize<'de> for Pairs {
            fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
                struct V;
                impl<'de> serde::de::Visitor<'de> for V {
                    type Value = Pairs;
                    fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                        f.write_str("an object")
                    }
                    fn visit_map<A: serde::de::MapAccess<'de>>(
                        self,
                        mut map: A,
                    ) -> Result<Pairs, A::Error> {
                        let mut out = vec![];
                        while let Some((k, v)) = map.next_entry::<String, Box<RawValue>>()? {
                            out.push((k, v.get().into()));
                        }
                        Ok(Pairs(out))
                    }
                }
                d.deserialize_map(V)
            }
        }
        serde_json::from_str::<Pairs>(text).ok().map(|p| p.0)
    }

    /// `keys` knows the records before this one, which must not matter.
    fn found(text: &str, keys: &mut Keys) -> Option<Vec<(String, String)>> {
        let mut p = Parser { buf: text.as_bytes(), pos: 0 };
        let mut values = vec![];
        p.space();
        let issue = p.record(keys, &mut values).ok()?;
        p.space();
        if p.pos < text.len() || issue == Some(Issue::NotAnObject) {
            return None;
        }
        if matches!(issue, Some(Issue::Twice(_))) {
            return Some(vec![]);
        }
        let raw = |v: &Value| {
            let quote = usize::from(matches!(v.kind, Kind::Text { .. }));
            text[v.start as usize - quote..v.end as usize + quote].to_string()
        };
        let pairs = keys.names().iter().cloned().zip(&values);
        let mut pairs: Vec<_> =
            pairs.filter(|(_, v)| v.kind != Kind::Missing).map(|(k, v)| (k, raw(v))).collect();
        pairs.sort();
        Some(pairs)
    }

    fn compare(text: &str, keys: &mut Keys) -> bool {
        let (mut theirs, ours) = (expected(text), found(text, keys));
        if let Some(pairs) = &mut theirs {
            pairs.sort();
            let mut names: Vec<_> = pairs.iter().map(|p| &p.0).collect();
            names.dedup();
            if names.len() < pairs.len() {
                pairs.clear(); // the same key twice
            }
        }
        assert_eq!(ours, theirs, "{text:?}");
        ours.is_some()
    }

    fn value(random: &mut Random, depth: usize, out: &mut String) {
        let texts =
            ["", "a", "\\\"", "\\\\", "é\u{1F389}", "\\u00e9", "\\n", "{", "]", ",", "12345678"];
        let numbers =
            ["0", "-0", "1", "-17.25", "1e5", "2E-3", "1.5e+300", "123456789012345678901"];
        let space = |r: &mut Random, out: &mut String| {
            out.push_str(["", "", "", " ", "\t", " \r\n "][r.below(6)]);
        };
        space(random, out);
        match random.below(if depth > 4 { 5 } else { 7 }) {
            0 => out.push_str("null"),
            1 => out.push_str(["true", "false"][random.below(2)]),
            2 => out.push_str(numbers[random.below(numbers.len())]),
            3 | 4 => {
                out.push('"');
                (0..random.below(6)).for_each(|_| out.push_str(texts[random.below(texts.len())]));
                out.push('"');
            }
            5 => {
                out.push('[');
                for i in 0..random.below(4) {
                    out.push_str(if i > 0 { "," } else { "" });
                    value(random, depth + 1, out);
                }
                space(random, out);
                out.push(']');
            }
            _ => object(random, depth + 1, out),
        }
        space(random, out);
    }

    fn object(random: &mut Random, depth: usize, out: &mut String) {
        let keys = ["a", "b", "long key with spaces", "\\u0061b", "", "é", "c"];
        out.push('{');
        for i in 0..random.below(5) {
            out.push_str(if i > 0 { ", " } else { "" });
            out.push_str(&format!("\"{}\" :", keys[random.below(keys.len())]));
            value(random, depth, out);
        }
        out.push('}');
    }

    #[test]
    fn agrees_with_another_parser_on_valid_and_damaged_records() {
        let mut random = Random(0x9E37_79B9_7F4A_7C15);
        let (mut good, mut bad) = (0, 0);
        let mut keys = Keys::growing();
        for _ in 0..60_000 {
            let mut text = String::new();
            object(&mut random, 0, &mut text);
            assert!(compare(&text, &mut keys), "{text:?}");
            // Take something out, or put something in where it may not belong.
            let mut chars: Vec<char> = text.chars().collect();
            for _ in 0..1 + random.below(2) {
                let at = random.below(chars.len());
                if random.below(2) == 0 && chars.len() > 1 {
                    chars.remove(at);
                } else {
                    let add = b"\"\\{}[],:01.e-+u \n\x01tn"[random.below(20)];
                    chars.insert(at, add.into());
                }
            }
            let damaged: String = chars.iter().collect();
            if compare(&damaged, &mut keys) {
                good += 1;
            } else {
                bad += 1;
            }
        }
        assert!(good > 5_000 && bad > 20_000, "{good} {bad}");
    }

    /// With less input the parser asks for more, and never says something else.
    #[test]
    fn every_cut_is_unfinished() {
        let mut random = Random(77);
        for _ in 0..2_000 {
            let mut text = String::new();
            object(&mut random, 0, &mut text);
            for cut in 0..text.len() {
                let mut p = Parser { buf: &text.as_bytes()[..cut], pos: 0 };
                let mut keys = Keys::growing();
                let got = p.record(&mut keys, &mut vec![]);
                assert_eq!(got, Err(Broken::Unfinished), "{:?}", &text[..cut]);
            }
        }
    }

    #[test]
    fn escapes_read_as_another_parser_reads_them() {
        let mut random = Random(5);
        let parts =
            ["a", "\\u0041", "\\ud83c\\udf89", "\\ud83c", "\\udf89", "\\n", "\\/", "\\\\", "é"];
        for _ in 0..20_000 {
            let raw: String =
                (0..random.below(6)).map(|_| parts[random.below(parts.len())]).collect();
            let theirs: Option<String> = serde_json::from_str(&format!("\"{raw}\"")).ok();
            let mut out = vec![];
            let ours = unescape(raw.as_bytes(), &mut out).ok();
            assert_eq!(ours.map(|()| String::from_utf8(out).unwrap()), theirs, "{raw:?}");
        }
    }

    #[test]
    fn deep_values_end_in_an_error_and_not_in_a_crash() {
        let nest = |n: usize| format!("{}1{}", "[".repeat(n), "]".repeat(n));
        assert!(valid(&nest(127)));
        assert!(!valid(&nest(128)));
        assert!(!valid(&"[{\"a\":".repeat(100_000)));
    }
}
