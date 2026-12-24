//! YAML text to a tree that remembers where everything was written.

use crate::error::{shown, Pos, Problems};
use saphyr_parser::{Event, Parser, ScalarStyle, Span};
use serde_json::{Number, Value};
use std::collections::HashSet;

/// Far more than any pipeline needs; stops a hostile file from exhausting the stack.
const MAX_DEPTH: usize = 32;

pub(crate) struct Node {
    pub pos: Pos,
    pub kind: Kind,
}

pub(crate) enum Kind {
    Scalar(Scalar),
    List(Vec<Node>),
    Map(Vec<(Key, Node)>),
    /// Already reported, so later checks stay quiet about it.
    Bad,
}

pub(crate) struct Scalar {
    pub value: Value,
    /// The characters of the value, so `1.10` stays `1.10` where a name is wanted.
    pub text: String,
    /// Neither quoted nor a block, so it may be a number or a boolean.
    pub plain: bool,
}

pub(crate) struct Key {
    pub pos: Pos,
    pub text: String,
}

/// YAML does not allow braces in an unquoted value inside `{ }`, which would refuse
/// `{ url: ${PG_URL} }`. So the characters of each `${...}` that YAML reads as structure are
/// swapped for private-use ones before parsing, and back afterwards. Every swap is one character
/// for one, so positions do not move, and no environment value is involved yet.
const MASKS: [(char, char); 8] = [
    ('{', '\u{e000}'),
    ('}', '\u{e001}'),
    ('[', '\u{e002}'),
    (']', '\u{e003}'),
    (',', '\u{e004}'),
    (':', '\u{e005}'),
    ('#', '\u{e006}'),
    (' ', '\u{e007}'),
];

fn mask(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(at) = rest.find('$') {
        out.push_str(&rest[..=at]);
        rest = &rest[at + 1..];
        // `$${x}` is a literal `${x}` and needs the same protection.
        if let Some(r) = rest.strip_prefix('$') {
            out.push('$');
            rest = r;
        }
        if !rest.starts_with('{') {
            continue;
        }
        let line = &rest[..rest.find('\n').unwrap_or(rest.len())];
        // Only what reads like a variable, so an unclosed one cannot swallow a later brace.
        let after = line[1..].trim_start_matches(|c: char| c.is_ascii_alphanumeric() || c == '_');
        let like_a_variable = after.starts_with(['}', ':', '-', '.']);
        if let Some(end) = line.find('}').filter(|_| like_a_variable) {
            let masked = |c| MASKS.iter().find(|m| m.0 == c).map_or(c, |m| m.1);
            out.extend(line[..=end].chars().map(masked));
            rest = &rest[end + 1..];
        }
    }
    out.push_str(rest);
    out
}

fn unmask(text: &str) -> String {
    text.chars().map(|c| MASKS.iter().find(|m| m.1 == c).map_or(c, |m| m.0)).collect()
}

fn pos(span: Span) -> Pos {
    Some((span.start.line(), span.start.col() + 1))
}

/// `None` if the text could not be read at all.
pub(crate) fn parse(text: &str, problems: &mut Problems) -> Option<Node> {
    if text.chars().any(|c| MASKS.iter().any(|m| m.1 == c)) {
        problems.add(None, "the file contains private-use characters (U+E000 to U+E007)");
        return None;
    }
    let masked = mask(text);
    let mut reader = Reader { events: Parser::new_from_str(&masked), problems };
    let mut root = None;
    loop {
        match reader.next()? {
            (Event::StreamEnd, _) => break,
            (Event::DocumentStart(_), span) => {
                if root.is_some() {
                    reader.problems.add(pos(span), "only one document is allowed: remove `---`");
                    break;
                }
                let first = reader.next()?;
                root = Some(reader.node(first, 0)?);
            }
            _ => {}
        }
    }
    Some(root.unwrap_or(Node { pos: None, kind: Kind::Bad }))
}

struct Reader<'a, 'p> {
    events: Parser<'a, saphyr_parser::StrInput<'a>>,
    problems: &'p mut Problems,
}

impl<'a> Reader<'a, '_> {
    fn next(&mut self) -> Option<(Event<'a>, Span)> {
        match self.events.next()? {
            Ok(event) => Some(event),
            Err(e) => {
                let at = Some((e.marker().line(), e.marker().col() + 1));
                // The parser may quote a character of the file after a backtick.
                let why = e.info().split(": `").next().unwrap_or_default().to_owned();
                let hint = if why.contains("anchor") || why.contains("alias") {
                    ". To mean every stream, write \"*\" in quotes"
                } else {
                    ""
                };
                self.problems.add(at, format!("this is not valid YAML: {why}{hint}"));
                None
            }
        }
    }

    fn node(&mut self, (event, span): (Event<'a>, Span), depth: usize) -> Option<Node> {
        let at = pos(span);
        if depth > MAX_DEPTH {
            self.problems.add(at, "the file is nested too deeply");
            return None;
        }
        let (anchor, tag, kind) = match event {
            Event::Scalar(raw, style, anchor, tag) => {
                let text = unmask(&raw);
                let plain = style == ScalarStyle::Plain;
                let value = if plain { resolve(&text) } else { Value::String(text.clone()) };
                (anchor, tag.is_some(), Kind::Scalar(Scalar { value, text, plain }))
            }
            Event::SequenceStart(anchor, tag) => {
                let mut items = vec![];
                loop {
                    match self.next()? {
                        (Event::SequenceEnd, _) => break,
                        event => items.push(self.node(event, depth + 1)?),
                    }
                }
                (anchor, tag.is_some(), Kind::List(items))
            }
            Event::MappingStart(anchor, tag) => {
                let mut entries = vec![];
                let mut seen = HashSet::new();
                loop {
                    let event = self.next()?;
                    if matches!(event.0, Event::MappingEnd) {
                        break;
                    }
                    let key = self.node(event, depth + 1)?;
                    let event = self.next()?;
                    let value = self.node(event, depth + 1)?;
                    match key.kind {
                        Kind::Scalar(k) if seen.insert(k.text.clone()) => {
                            entries.push((Key { pos: key.pos, text: k.text }, value));
                        }
                        Kind::Scalar(k) => {
                            let why = format!("key{} is written twice", shown(&k.text));
                            self.problems.add(key.pos, why);
                        }
                        Kind::Bad => {}
                        _ => self.problems.add(key.pos, "a key must be a name, not a list or map"),
                    }
                }
                (anchor, tag.is_some(), Kind::Map(entries))
            }
            // The only other event that can start a value.
            _ => {
                let why = "YAML aliases (*name) are not supported; to mean every stream, \
                           write \"*\" in quotes";
                self.problems.add(at, why);
                return Some(Node { pos: at, kind: Kind::Bad });
            }
        };
        if anchor != 0 {
            self.problems.add(at, "YAML anchors (&name) are not supported; use `defaults:`");
        }
        if tag {
            self.problems.add(at, "YAML tags (!name) are not supported");
        }
        Some(Node { pos: at, kind })
    }
}

/// The YAML 1.2 core schema: only `true` and `false` are booleans, and `010` is ten.
/// What JSON cannot hold exactly stays text.
fn resolve(text: &str) -> Value {
    match text {
        "" | "~" | "null" | "Null" | "NULL" => return Value::Null,
        "true" | "True" | "TRUE" => return true.into(),
        "false" | "False" | "FALSE" => return false.into(),
        _ => {}
    }
    for (prefix, radix) in [("0o", 8), ("0x", 16)] {
        if let Some(digits) = text.strip_prefix(prefix) {
            let digits = Some(digits).filter(|d| d.chars().all(|c| c.is_digit(radix)));
            let n = digits.and_then(|d| u64::from_str_radix(d, radix).ok());
            return n.map_or_else(|| text.into(), Value::from);
        }
    }
    let unsigned = text.strip_prefix(['+', '-']).unwrap_or(text);
    if !unsigned.is_empty() && unsigned.bytes().all(|b| b.is_ascii_digit()) {
        let n = text.parse::<i64>().map(Value::from);
        let n = n.or_else(|_| text.parse::<u64>().map(Value::from));
        return n.unwrap_or_else(|_| text.into());
    }
    let numeric = unsigned.starts_with(|c: char| c.is_ascii_digit() || c == '.')
        && unsigned.bytes().all(|b| b.is_ascii_digit() || b"+-.eE".contains(&b));
    let float = text.parse().ok().filter(|_| numeric).and_then(Number::from_f64);
    float.map_or_else(|| text.into(), Value::Number)
}
