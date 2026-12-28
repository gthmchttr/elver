//! Reading the line formats: fixed-width columns and logfmt `key=value` pairs.
//!
//! Both are one row per line, so a file can be cut at any line break. Values are decoded into a
//! scratch buffer (logfmt unescaping, fixed-width trimming) and fields point into it, which lets
//! the rest of the connector treat them like CSV fields.

use elver_files::handle::Handle;
use elver_files::input::{read_full, Head, Part, BUFFER, MAX_ROW};
use elver_sdk::{Cancel, Error, Result};
use std::collections::HashMap;
use std::ops::ControlFlow;
use std::ops::Range;

/// Where a decoded value is in the scratch buffer.
#[derive(Debug, Clone, Copy)]
pub struct Field {
    pub start: u32,
    pub end: u32,
    /// The value was in quotes, so it is text even if it looks like null.
    pub quoted: bool,
}

/// One line, decoded. Valid only while its buffers are.
pub struct Line<'a> {
    pub raw: &'a [u8],
    pub buf: &'a [u8],
    /// One per column; `None` is a column the line does not have.
    pub fields: &'a [Option<Field>],
    /// Why the line is broken, and whether that only matters if every column is wanted.
    pub wrong: Option<(String, bool)>,
    /// Line breaks between the start of the part and this line.
    pub line: u64,
    pub until: Head,
}

impl Line<'_> {
    pub fn bytes(&self, f: &Field) -> &[u8] {
        &self.buf[f.start as usize..f.end as usize]
    }
    pub fn blank(&self) -> bool {
        self.raw.is_empty()
    }
}

/// The columns a line format reads into: fixed names, or logfmt keys as they appear.
pub enum Columns {
    /// Exactly these, in this order. A logfmt key that is not one of them is unknown.
    Known(Vec<String>),
    /// Logfmt keys in the order first seen; the list grows while looking at a file, until the
    /// sample is full and it is frozen.
    Growing(Vec<String>, bool),
}

impl Columns {
    pub fn names(&self) -> &[String] {
        match self {
            Columns::Known(names) | Columns::Growing(names, _) => names,
        }
    }
    fn freeze(&mut self) {
        if let Columns::Growing(_, frozen) = self {
            *frozen = true;
        }
    }
    fn at(&mut self, key: &str) -> Option<usize> {
        match self {
            Columns::Known(names) => names.iter().position(|n| n == key),
            Columns::Growing(names, frozen) => match names.iter().position(|n| n == key) {
                Some(i) => Some(i),
                None if *frozen => None,
                None => {
                    names.push(key.into());
                    Some(names.len() - 1)
                }
            },
        }
    }
}

/// How one line is decoded.
pub enum Shape<'a> {
    Fixed { widths: &'a [usize], short_rows: bool },
    Logfmt,
}

/// Calls `each` for every line of the part until it breaks.
pub fn lines(
    part: &Part,
    shape: &Shape,
    columns: &mut Columns,
    // Freeze growing columns after this many rows, as a sample does.
    freeze_after: Option<u64>,
    cancel: &Cancel,
    mut each: impl FnMut(&Line) -> Result<ControlFlow<()>>,
) -> Result<()> {
    let named = |e: Error| e.context(&part.name);
    let mut input = part.open().map_err(named)?;
    let mut buf = vec![0; BUFFER];
    let (mut filled, mut consumed, mut line_no) = (0usize, 0u64, 0u64);
    let mut seen = 0u64;
    let mut scratch: Vec<u8> = vec![];
    let mut fields: Vec<Option<Field>> = vec![];
    loop {
        cancel.check()?;
        let room = buf.len() - filled;
        let n = read_full(&mut input, &mut buf[filled..]).map_err(|e| named(part.failed(e)))?;
        filled += n;
        let last = n < room;
        let data = &buf[..filled];
        let mut start = 0;
        loop {
            let end = match memchr::memchr(b'\n', &data[start..]) {
                Some(at) => start + at + 1,
                None if last && start < data.len() => data.len(),
                None => break,
            };
            let raw = &data[start..end];
            let raw = raw.strip_suffix(b"\n").unwrap_or(raw);
            let raw = raw.strip_suffix(b"\r").unwrap_or(raw);
            if freeze_after.is_some_and(|sample| seen >= sample) {
                columns.freeze();
            }
            if !raw.is_empty() {
                seen += 1;
            }
            let wrong = decode(shape, raw, columns, &mut scratch, &mut fields);
            let until = Head { bytes: consumed + end as u64, lines: line_no + 1 };
            let line = Line { raw, buf: &scratch, fields: &fields, wrong, line: line_no, until };
            if each(&line)?.is_break() {
                return Ok(());
            }
            line_no += 1;
            start = end;
        }
        consumed += start as u64;
        filled -= start;
        buf.copy_within(start..start + filled, 0);
        if last {
            return part.complete(consumed + filled as u64).map_err(named);
        }
        if filled == buf.len() {
            if filled >= MAX_ROW {
                return Err(named(elver_files::input::bad(format!(
                    "a line is longer than {} MB",
                    MAX_ROW >> 20
                ))));
            }
            buf.resize(filled * 2, 0);
        }
    }
}

fn put(scratch: &mut Vec<u8>, bytes: &[u8], quoted: bool) -> Field {
    let start = scratch.len() as u32;
    scratch.extend_from_slice(bytes);
    Field { start, end: scratch.len() as u32, quoted }
}

/// Decodes one line into `scratch` and `fields`. Returns why it is broken, if it is.
fn decode(
    shape: &Shape,
    raw: &[u8],
    columns: &mut Columns,
    scratch: &mut Vec<u8>,
    fields: &mut Vec<Option<Field>>,
) -> Option<(String, bool)> {
    scratch.clear();
    fields.clear();
    match shape {
        Shape::Fixed { widths, short_rows } => fixed(raw, widths, *short_rows, scratch, fields),
        Shape::Logfmt => logfmt(raw, columns, scratch, fields),
    }
}

/// Column boundaries in characters: where each column starts, in bytes. The last column runs to
/// the end of the line, so its width only says where it starts.
fn starts(raw: &[u8], widths: &[usize]) -> Vec<usize> {
    let text = String::from_utf8_lossy(raw);
    let mut bounds: Vec<usize> = text.char_indices().map(|(i, _)| i).collect();
    bounds.push(text.len());
    let mut at = 0;
    widths
        .iter()
        .map(|w| {
            let start = bounds.get(at).copied().unwrap_or(raw.len());
            at += w;
            start.min(raw.len())
        })
        .collect()
}

fn fixed(
    raw: &[u8],
    widths: &[usize],
    short_rows: bool,
    scratch: &mut Vec<u8>,
    fields: &mut Vec<Option<Field>>,
) -> Option<(String, bool)> {
    let starts = starts(raw, widths);
    let chars = String::from_utf8_lossy(raw).chars().count();
    let reaches_last = chars >= widths[..widths.len() - 1].iter().sum::<usize>();
    for (i, &start) in starts.iter().enumerate() {
        let end = starts.get(i + 1).copied().unwrap_or(raw.len());
        if start >= raw.len() && !(start == raw.len() && end == raw.len()) {
            fields.push(None);
            continue;
        }
        let slice = &raw[start.min(raw.len())..end.max(start).min(raw.len())];
        let slice = trim(slice);
        fields.push(Some(put(scratch, slice, false)));
    }
    if !reaches_last && !short_rows && !raw.is_empty() {
        let want: usize = widths[..widths.len() - 1].iter().sum();
        return Some((
            format!("the line ends after {chars} characters, before the last column at {want}"),
            false,
        ));
    }
    None
}

fn trim(mut bytes: &[u8]) -> &[u8] {
    while matches!(bytes.first(), Some(b' ' | b'\t')) {
        bytes = &bytes[1..];
    }
    while matches!(bytes.last(), Some(b' ' | b'\t')) {
        bytes = &bytes[..bytes.len() - 1];
    }
    bytes
}

fn logfmt(
    raw: &[u8],
    columns: &mut Columns,
    scratch: &mut Vec<u8>,
    fields: &mut Vec<Option<Field>>,
) -> Option<(String, bool)> {
    fields.resize(columns.names().len(), None);
    let mut seen: HashMap<String, ()> = HashMap::new();
    let mut wrong = None;
    let mut rest = raw;
    loop {
        rest = trim_start(rest);
        if rest.is_empty() {
            break;
        }
        let key_end =
            rest.iter().position(|b| matches!(b, b'=' | b' ' | b'\t')).unwrap_or(rest.len());
        let key = &rest[..key_end];
        if key.is_empty() {
            wrong = Some(("a value with no key before it".into(), false));
            break;
        }
        let Ok(key) = std::str::from_utf8(key) else {
            wrong = Some(("a key that is not valid UTF-8".into(), false));
            break;
        };
        let key = key.to_string();
        rest = &rest[key_end..];
        // A bare key, as in `debug`, stands for true.
        let (value, quoted) = if rest.first() == Some(&b'=') {
            rest = &rest[1..];
            match value(rest, scratch) {
                Ok((field, left)) => {
                    rest = left;
                    (Some(field), field.quoted)
                }
                Err(why) => {
                    wrong = Some((why, false));
                    break;
                }
            }
        } else {
            (Some(put(scratch, b"true", false)), false)
        };
        let _ = quoted;
        if seen.insert(key.clone(), ()).is_some() {
            wrong = Some((format!("the key {key:?} is there twice"), false));
            break;
        }
        match columns.at(&key) {
            Some(i) => {
                if i >= fields.len() {
                    fields.resize(i + 1, None);
                }
                fields[i] = value;
            }
            None => {
                if wrong.is_none() {
                    wrong = Some((
                        format!(
                            "the key {key:?} was not in the first rows, so there is no column \
                             for it; set its type in types, or a higher sample_rows"
                        ),
                        true,
                    ));
                }
            }
        }
    }
    wrong
}

fn trim_start(mut bytes: &[u8]) -> &[u8] {
    while matches!(bytes.first(), Some(b' ' | b'\t')) {
        bytes = &bytes[1..];
    }
    bytes
}

/// One logfmt value at the start of `rest`: bare up to a space, or quoted with escapes.
fn value<'a>(rest: &'a [u8], scratch: &mut Vec<u8>) -> Result<(Field, &'a [u8]), String> {
    if rest.first() != Some(&b'"') {
        let end = rest.iter().position(|b| matches!(b, b' ' | b'\t')).unwrap_or(rest.len());
        return Ok((put(scratch, &rest[..end], false), &rest[end..]));
    }
    let start = scratch.len() as u32;
    let mut i = 1;
    loop {
        match rest.get(i) {
            None => return Err("a quote is never closed".into()),
            Some(b'"') => {
                let left = &rest[i + 1..];
                if !left.is_empty() && !matches!(left[0], b' ' | b'\t') {
                    return Err("text after a closing quote".into());
                }
                let field = Field { start, end: scratch.len() as u32, quoted: true };
                return Ok((field, left));
            }
            Some(b'\\') => {
                i += 1;
                let Some(&esc) = rest.get(i) else {
                    return Err("a quote is never closed".into());
                };
                match esc {
                    b'n' => scratch.push(b'\n'),
                    b'r' => scratch.push(b'\r'),
                    b't' => scratch.push(b'\t'),
                    b'"' => scratch.push(b'"'),
                    b'\\' => scratch.push(b'\\'),
                    b'u' => {
                        let hex = rest.get(i + 1..i + 5).ok_or("a \\u escape needs four digits")?;
                        let hex = std::str::from_utf8(hex)
                            .map_err(|_| "a \\u escape needs four digits")?;
                        let n = u32::from_str_radix(hex, 16)
                            .map_err(|_| "a \\u escape needs four digits")?;
                        let c = char::from_u32(n).ok_or("that \\u escape is not a character")?;
                        let mut buf = [0; 4];
                        scratch.extend_from_slice(c.encode_utf8(&mut buf).as_bytes());
                        i += 4;
                    }
                    other => {
                        return Err(format!("\\{} is not an escape logfmt knows", other as char))
                    }
                }
                i += 1;
            }
            Some(&b) => {
                scratch.push(b);
                i += 1;
            }
        }
    }
}

/// At most `pieces` ranges covering `range`, each beginning at a line break.
pub fn split_lines(
    file: &Handle,
    range: Range<u64>,
    pieces: u64,
    cancel: &Cancel,
) -> Result<Vec<Range<u64>>> {
    let step = (range.end - range.start).div_ceil(pieces.max(1)).max(1);
    let mut cuts = vec![range.start];
    for i in 1..pieces {
        let wanted = range.start + i * step;
        if wanted >= range.end {
            break;
        }
        // The first line break at or after `wanted`; the cut is just after it.
        let mut at = wanted;
        let cut = loop {
            cancel.check()?;
            let mut buf = [0; 8192];
            let want = ((range.end - at).min(buf.len() as u64)) as usize;
            if want == 0 {
                break range.end;
            }
            let n = file.read_at(&mut buf[..want], at)?;
            if n == 0 {
                break range.end;
            }
            match memchr::memchr(b'\n', &buf[..n]) {
                Some(found) => break at + found as u64 + 1,
                None => at += n as u64,
            }
        };
        if cut >= range.end {
            break;
        }
        if cut > *cuts.last().unwrap() {
            cuts.push(cut);
        }
    }
    let ends = cuts.iter().skip(1).copied().chain([range.end]);
    Ok(cuts.iter().copied().zip(ends).map(|(a, b)| a..b).collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn decode_fixed(raw: &str, widths: &[usize]) -> (Vec<Option<String>>, Option<String>) {
        let (mut scratch, mut fields) = (vec![], vec![]);
        let mut columns = Columns::Known(vec![]);
        let wrong = decode(
            &Shape::Fixed { widths, short_rows: false },
            raw.as_bytes(),
            &mut columns,
            &mut scratch,
            &mut fields,
        );
        let values = fields
            .iter()
            .map(|f| {
                f.map(|f| {
                    String::from_utf8(scratch[f.start as usize..f.end as usize].to_vec()).unwrap()
                })
            })
            .collect();
        (values, wrong.map(|(why, _)| why))
    }

    fn decode_logfmt(raw: &str) -> (Vec<String>, Vec<Option<String>>, Option<String>) {
        let (mut scratch, mut fields) = (vec![], vec![]);
        let mut columns = Columns::Growing(vec![], false);
        let wrong = decode(&Shape::Logfmt, raw.as_bytes(), &mut columns, &mut scratch, &mut fields);
        let values = fields
            .iter()
            .map(|f| {
                f.map(|f| {
                    String::from_utf8(scratch[f.start as usize..f.end as usize].to_vec()).unwrap()
                })
            })
            .collect();
        (columns.names().to_vec(), values, wrong.map(|(why, _)| why))
    }

    #[test]
    fn fixed_columns_are_trimmed_and_the_last_runs_on() {
        let (values, wrong) = decode_fixed("  Ada   36  a long note here", &[8, 4, 5]);
        assert_eq!(
            values,
            [Some("Ada".into()), Some("36".into()), Some("a long note here".into())]
        );
        assert_eq!(wrong, None);
    }

    #[test]
    fn fixed_widths_count_characters_not_bytes() {
        let (values, _) = decode_fixed("héllo   x", &[8, 1]);
        assert_eq!(values, [Some("héllo".into()), Some("x".into())]);
    }

    #[test]
    fn a_short_fixed_line_is_wrong_unless_allowed() {
        let (_, wrong) = decode_fixed("Ada", &[8, 4, 5]);
        assert!(wrong.unwrap().contains("before the last column"));
        let (mut scratch, mut fields) = (vec![], vec![]);
        let mut columns = Columns::Known(vec![]);
        let wrong = decode(
            &Shape::Fixed { widths: &[8, 4, 5], short_rows: true },
            b"Ada",
            &mut columns,
            &mut scratch,
            &mut fields,
        );
        assert_eq!(wrong, None);
        assert_eq!(fields.len(), 3);
    }

    #[test]
    fn logfmt_pairs_quotes_escapes_and_bare_keys() {
        let (names, values, wrong) = decode_logfmt(
            r#"level=info msg="a \"quoted\" line\nnext" debug count=3 empty= quoted="""#,
        );
        assert_eq!(names, ["level", "msg", "debug", "count", "empty", "quoted"]);
        assert_eq!(
            values,
            [
                Some("info".into()),
                Some("a \"quoted\" line\nnext".into()),
                Some("true".into()),
                Some("3".into()),
                Some("".into()),
                Some("".into())
            ]
        );
        assert_eq!(wrong, None);
    }

    #[test]
    fn logfmt_refuses_duplicates_and_broken_quotes() {
        assert!(decode_logfmt("a=1 a=2").2.unwrap().contains("twice"));
        assert!(decode_logfmt("a=\"never").2.unwrap().contains("never closed"));
        assert!(decode_logfmt("a=\"x\"y").2.unwrap().contains("after a closing quote"));
        assert!(decode_logfmt("a=\"\\q\"").2.unwrap().contains("not an escape"));
    }
}
