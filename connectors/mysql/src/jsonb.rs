//! MySQL's binary JSON, printed as the server prints it, and the changes to a document that it logs
//! in place of a whole one.

use crate::decode::Moment;
use crate::stored;
use crate::wire::garbled;
use elver_sdk::{Error, Result};
use std::borrow::Cow;
use std::io::Write;

/// The server allows no more levels.
const DEPTH: usize = 101;

#[derive(Debug, Clone, PartialEq)]
pub enum Json<'a> {
    Null,
    Bool(bool),
    Int(i64),
    Unsigned(u64),
    Double(f64),
    Text(&'a [u8]),
    /// A value of another type of MySQL: its number, and its bytes.
    Other(u8, &'a [u8]),
    Array(Vec<Json<'a>>),
    /// Sorted as the server does: by the length of the key first.
    Object(Vec<(Cow<'a, [u8]>, Json<'a>)>),
}

struct Reader {
    /// Bytes that may still be read. Parts of a damaged document may contain each other, which would
    /// make it endless.
    left: usize,
}

fn at<const N: usize>(bytes: &[u8], place: usize) -> Result<[u8; N]> {
    bytes.get(place..).and_then(|b| b.first_chunk()).copied().ok_or_else(garbled)
}

/// Bytes after their length, which takes 7 bits of each byte.
fn sized(bytes: &[u8]) -> Result<(&[u8], &[u8])> {
    let mut length = 0u64;
    for (i, byte) in bytes.iter().enumerate().take(5) {
        length |= u64::from(byte & 0x7f) << (7 * i);
        if byte & 0x80 == 0 {
            return bytes[i + 1..].split_at_checked(length as usize).ok_or_else(garbled);
        }
    }
    Err(garbled())
}

/// The document in a column. No bytes at all stand for null, which `UPDATE IGNORE` may leave.
pub fn read(bytes: &[u8]) -> Result<Json<'_>> {
    match bytes.split_first() {
        None => Ok(Json::Null),
        Some((ty, rest)) => Reader { left: bytes.len() }.value(*ty, rest, DEPTH),
    }
}

impl Reader {
    fn charge<'a>(&mut self, bytes: &'a [u8]) -> Result<&'a [u8]> {
        self.left = self.left.checked_sub(bytes.len()).ok_or_else(garbled)?;
        Ok(bytes)
    }

    fn value<'a>(&mut self, ty: u8, bytes: &'a [u8], depth: usize) -> Result<Json<'a>> {
        self.charge(&[ty])?;
        Ok(match ty {
            0..=3 => self.container(ty, bytes, depth.checked_sub(1).ok_or_else(garbled)?)?,
            4 => match at(bytes, 0)? {
                [0] => Json::Null,
                [1] => Json::Bool(true),
                [2] => Json::Bool(false),
                _ => return Err(garbled()),
            },
            5 => Json::Int(i16::from_le_bytes(at(bytes, 0)?).into()),
            6 => Json::Unsigned(u16::from_le_bytes(at(bytes, 0)?).into()),
            7 => Json::Int(i32::from_le_bytes(at(bytes, 0)?).into()),
            8 => Json::Unsigned(u32::from_le_bytes(at(bytes, 0)?).into()),
            9 => Json::Int(i64::from_le_bytes(at(bytes, 0)?)),
            10 => Json::Unsigned(u64::from_le_bytes(at(bytes, 0)?)),
            11 => Json::Double(f64::from_le_bytes(at(bytes, 0)?)),
            12 => Json::Text(self.charge(sized(bytes)?.0)?),
            15 => {
                let [ty] = at(bytes, 0)?;
                Json::Other(ty, self.charge(sized(&bytes[1..])?.0)?)
            }
            _ => return Err(garbled()),
        })
    }

    /// The number of members, the size of it all, where each key is, where each value is, and then
    /// what they point to. Large containers have numbers of 4 bytes instead of 2.
    fn container<'a>(&mut self, ty: u8, bytes: &'a [u8], depth: usize) -> Result<Json<'a>> {
        let (large, is_object) = (ty & 1 == 1, ty < 2);
        let width = if large { 4 } else { 2 };
        let number = |place: usize| -> Result<usize> {
            Ok(match large {
                true => u32::from_le_bytes(at(bytes, place)?) as usize,
                false => u16::from_le_bytes(at(bytes, place)?).into(),
            })
        };
        let (count, size) = (number(0)?, number(width)?);
        let bytes = bytes.get(..size).ok_or_else(garbled)?;
        let keys = 2 * width;
        let values = keys + if is_object { count * (width + 2) } else { 0 };
        if values + count * (1 + width) > size {
            return Err(garbled());
        }
        let value = |all: &mut Self, i: usize| {
            let place = values + i * (1 + width);
            let ty = bytes[place];
            // Small ones are in place of where they would be.
            let here = matches!(ty, 4..=6) || (large && matches!(ty, 7 | 8));
            let place = if here { place + 1 } else { number(place + 1)? };
            all.value(ty, bytes.get(place..).ok_or_else(garbled)?, depth)
        };
        if !is_object {
            return Ok(Json::Array((0..count).map(|i| value(self, i)).collect::<Result<_>>()?));
        }
        let key = |i: usize| {
            let place = keys + i * (width + 2);
            let (start, length) = (number(place)?, u16::from_le_bytes(at(bytes, place + width)?));
            bytes.get(start..).and_then(|b| b.get(..length.into())).ok_or_else(garbled)
        };
        let mut member = |i: usize| {
            let key = self.charge(key(i)?)?;
            Ok((Cow::Borrowed(key), value(self, i)?))
        };
        Ok(Json::Object((0..count).map(&mut member).collect::<Result<_>>()?))
    }
}

// Changes.

/// A step of a path such as `$.a[1]`.
enum Step<'a> {
    Key(Cow<'a, [u8]>),
    Place(usize),
    /// Counted from the end.
    Last(usize),
}

impl Step<'_> {
    /// The place in an array of this length, if it has one. Otherwise where a new one goes.
    fn place(&self, length: usize) -> std::result::Result<usize, usize> {
        match self {
            Self::Place(i) if *i < length => Ok(*i),
            Self::Last(i) => length.checked_sub(*i).and_then(|n| n.checked_sub(1)).ok_or(0),
            _ => Err(length),
        }
    }
}

fn steps(path: &[u8]) -> Result<Vec<Step<'_>>> {
    let mut rest = path.strip_prefix(b"$").ok_or_else(garbled)?;
    let mut steps = vec![];
    while let Some((first, after)) = rest.split_first() {
        let end = match (first, after.first()) {
            (b'.', Some(b'"')) => {
                // A quoted key is JSON text itself.
                let mut escaped = false;
                let end = after[1..].iter().position(|b| {
                    let ends = *b == b'"' && !escaped;
                    escaped = *b == b'\\' && !escaped;
                    ends
                });
                let end = end.ok_or_else(garbled)? + 2;
                let key: String = serde_json::from_slice(&after[..end]).map_err(|_| garbled())?;
                steps.push(Step::Key(Cow::Owned(key.into_bytes())));
                end
            }
            (b'.', Some(_)) => {
                let end = after.iter().position(|b| b".[".contains(b)).unwrap_or(after.len());
                steps.push(Step::Key(Cow::Borrowed(&after[..end])));
                end
            }
            (b'[', _) => {
                let end = after.iter().position(|b| *b == b']').ok_or_else(garbled)?;
                let place = std::str::from_utf8(&after[..end]).map_err(|_| garbled())?;
                let number = |n: &str| n.parse().map_err(|_| garbled());
                steps.push(match place.strip_prefix("last") {
                    Some("") => Step::Last(0),
                    Some(before) => Step::Last(number(before.trim_start_matches(['-', ' ']))?),
                    None => Step::Place(number(place)?),
                });
                end + 1
            }
            _ => return Err(garbled()),
        };
        rest = &after[end..];
    }
    Ok(steps)
}

/// Where a key is among others, or where it belongs.
fn find(members: &[(Cow<[u8]>, Json)], key: &[u8]) -> std::result::Result<usize, usize> {
    members.binary_search_by(|(k, _)| (k.len(), &**k).cmp(&(key.len(), key)))
}

/// Applies what an update logged about a document.
pub fn change<'a>(document: &mut Json<'a>, changes: &'a [u8]) -> Result<()> {
    let elsewhere = || Error::fatal("the log changes a part of a JSON document that is not there");
    let mut rest = changes;
    while let Some((operation, after)) = rest.split_first() {
        let (path, after) = length_coded(after)?;
        let steps = steps(path)?;
        let value = match operation {
            0 | 1 => {
                let (value, after) = length_coded(after)?;
                rest = after;
                Some(read(value)?)
            }
            2 => {
                rest = after;
                None
            }
            _ => return Err(garbled()),
        };
        let Some((last, steps)) = steps.split_last() else {
            // The whole of it.
            *document = value.ok_or_else(garbled)?;
            continue;
        };
        let mut parent = &mut *document;
        for step in steps {
            parent = match (step, parent) {
                (Step::Key(key), Json::Object(members)) => {
                    let place = find(members, key).map_err(|_| elsewhere())?;
                    &mut members[place].1
                }
                (step, Json::Array(items)) => {
                    let place = step.place(items.len()).map_err(|_| elsewhere())?;
                    &mut items[place]
                }
                _ => return Err(elsewhere()),
            };
        }
        match (last, parent, operation, value) {
            (Step::Key(key), Json::Object(members), _, value) => {
                match (find(members, key), value) {
                    (Ok(place), Some(value)) if *operation == 0 => members[place].1 = value,
                    (Err(place), Some(value)) if *operation == 1 => {
                        members.insert(place, (Cow::Owned(key.to_vec()), value));
                    }
                    (Ok(place), None) => drop(members.remove(place)),
                    _ => return Err(elsewhere()),
                }
            }
            (step, Json::Array(items), _, value) => match (step.place(items.len()), value) {
                (Ok(place), Some(value)) if *operation == 0 => items[place] = value,
                (Ok(place) | Err(place), Some(value)) if *operation == 1 => {
                    items.insert(place, value);
                }
                (Ok(place), None) => drop(items.remove(place)),
                _ => return Err(elsewhere()),
            },
            _ => return Err(elsewhere()),
        }
    }
    Ok(())
}

fn length_coded(bytes: &[u8]) -> Result<(&[u8], &[u8])> {
    let mut values = crate::wire::Values(bytes);
    let value = values.bytes()?.ok_or_else(garbled)?;
    Ok((value, values.0))
}

// Text.

/// Appends a document as `CAST(document AS CHAR)` gives it.
pub fn print(document: &Json, out: &mut Vec<u8>) -> Result<()> {
    match document {
        Json::Null => out.extend(b"null"),
        Json::Bool(v) => out.extend(if *v { &b"true"[..] } else { b"false" }),
        Json::Int(v) => _ = write!(out, "{v}"),
        Json::Unsigned(v) => _ = write!(out, "{v}"),
        Json::Double(v) => double(*v, out),
        Json::Text(v) => quoted(v, out),
        Json::Other(ty, v) => other(*ty, v, out)?,
        Json::Array(items) => {
            out.push(b'[');
            for (i, item) in items.iter().enumerate() {
                out.extend(if i > 0 { &b", "[..] } else { b"" });
                print(item, out)?;
            }
            out.push(b']');
        }
        Json::Object(members) => {
            out.push(b'{');
            for (i, (key, value)) in members.iter().enumerate() {
                out.extend(if i > 0 { &b", "[..] } else { b"" });
                quoted(key, out);
                out.extend(b": ");
                print(value, out)?;
            }
            out.push(b'}');
        }
    }
    Ok(())
}

fn quoted(text: &[u8], out: &mut Vec<u8>) {
    out.push(b'"');
    for byte in text {
        match byte {
            b'"' | b'\\' => out.extend([b'\\', *byte]),
            8 => out.extend(b"\\b"),
            9 => out.extend(b"\\t"),
            10 => out.extend(b"\\n"),
            12 => out.extend(b"\\f"),
            13 => out.extend(b"\\r"),
            0..0x20 => _ = write!(out, "\\u{byte:04x}"),
            _ => out.push(*byte),
        }
    }
    out.push(b'"');
}

/// The fewest digits that mean this number, with a power of ten only if it is very large or small.
fn double(value: f64, out: &mut Vec<u8>) {
    let text = format!("{value:e}");
    let (digits, power) = text.split_once('e').unwrap_or((&text, "0"));
    let power: i32 = power.parse().unwrap_or(0);
    let (sign, digits) = digits.strip_prefix('-').map_or(("", digits), |d| ("-", d));
    out.extend(sign.bytes());
    if (-15..15).contains(&power) {
        let digits = digits.replace('.', "");
        let before = power + 1;
        if before <= 0 {
            out.extend(b"0.");
            out.extend(std::iter::repeat_n(b'0', before.unsigned_abs() as usize));
            out.extend(digits.bytes());
        } else {
            let before = before as usize;
            out.extend(digits.bytes().chain(std::iter::repeat(b'0')).take(before));
            out.push(b'.');
            match digits.get(before..) {
                Some(behind) if !behind.is_empty() => out.extend(behind.bytes()),
                _ => out.push(b'0'),
            }
        }
        return;
    }
    out.extend(digits.bytes());
    _ = write!(out, "e{power}");
}

fn other(ty: u8, value: &[u8], out: &mut Vec<u8>) -> Result<()> {
    use crate::rows::ty::*;
    let packed = || at(value, 0).map(i64::from_le_bytes);
    match ty {
        // With the number of its digits, and of those behind the point.
        DECIMAL => {
            let [precision, scale] = at(value, 0)?;
            stored::decimal(&value[2..], precision.into(), scale.into(), out)?;
        }
        DATE | OLD_DATETIME | OLD_TIMESTAMP => {
            let packed = packed()?;
            let Moment { year, month, day, micros } =
                stored::unpacked(packed >> 24, packed & 0xff_ffff);
            _ = write!(out, "\"{year:04}-{month:02}-{day:02}");
            if ty != DATE {
                out.push(b' ');
                stored::clock(micros, 6, out);
            }
            out.push(b'"');
        }
        OLD_TIME => {
            out.push(b'"');
            stored::clock(stored::unpacked_time(packed()?), 6, out);
            out.push(b'"');
        }
        _ => {
            _ = write!(out, "\"base64:type{ty}:");
            base64(value, out);
            out.push(b'"');
        }
    }
    Ok(())
}

fn base64(bytes: &[u8], out: &mut Vec<u8>) {
    const DIGITS: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    for three in bytes.chunks(3) {
        let all = three.iter().chain(&[0, 0]).take(3).fold(0, |all, b| all << 8 | usize::from(*b));
        for i in 0..4 {
            out.push(if i <= three.len() { DIGITS[all >> (18 - 6 * i) & 63] } else { b'=' });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn printed(document: &Json) -> String {
        let mut out = vec![];
        print(document, &mut out).unwrap();
        String::from_utf8(out).unwrap()
    }

    #[test]
    fn numbers_look_as_the_server_prints_them() {
        for (value, text) in [
            (0.0, "0.0"),
            (-0.0, "-0.0"),
            (1.0, "1.0"),
            (0.1, "0.1"),
            (123.456, "123.456"),
            (1e14, "100000000000000.0"),
            (1e15, "1e15"),
            (-1.5e300, "-1.5e300"),
            (1e-15, "0.000000000000001"),
            (1e-16, "1e-16"),
        ] {
            assert_eq!(printed(&Json::Double(value)), text);
        }
        assert_eq!(printed(&Json::Text(b"\"\\\n\x01")), r#""\"\\\n\u0001""#);
        assert_eq!(printed(&Json::Other(252, b"abcd")), r#""base64:type252:YWJjZA==""#);
        // Moments that no server writes.
        for ty in [10, 11, 12] {
            for value in [i64::MIN, -1, i64::MAX] {
                printed(&Json::Other(ty, &value.to_le_bytes()));
            }
        }
        assert!(print(&Json::Other(246, &[1]), &mut vec![]).is_err());
        assert!(print(&Json::Other(246, &[5, 9, 0]), &mut vec![]).is_err());
    }

    /// An operation, a path and maybe a value.
    fn step(operation: u8, path: &str, value: Option<&[u8]>) -> Vec<u8> {
        let sized = |b: &[u8]| [&[b.len() as u8], b].concat();
        [vec![operation], sized(path.as_bytes()), value.map(sized).unwrap_or_default()].concat()
    }

    #[test]
    fn parts_change_only_where_they_are() {
        let start = || {
            let items = vec![Json::Int(1), Json::Int(2), Json::Int(3)];
            Json::Object(vec![
                (Cow::Borrowed(b"a"), Json::Array(items)),
                (Cow::Borrowed(b"k y"), Json::Null),
            ])
        };
        let seven = &[5, 7, 0][..];
        for (step, expected) in [
            (step(0, "$.a[1]", Some(seven)), r#"{"a": [1, 7, 3], "k y": null}"#),
            (step(0, "$.a[last]", Some(seven)), r#"{"a": [1, 2, 7], "k y": null}"#),
            (step(1, "$.a[last-1]", Some(seven)), r#"{"a": [1, 7, 2, 3], "k y": null}"#),
            (step(1, "$.a[9]", Some(seven)), r#"{"a": [1, 2, 3, 7], "k y": null}"#),
            (step(2, "$.a[0]", None), r#"{"a": [2, 3], "k y": null}"#),
            (step(2, r#"$."k y""#, None), r#"{"a": [1, 2, 3]}"#),
            (step(1, "$.b", Some(seven)), r#"{"a": [1, 2, 3], "b": 7, "k y": null}"#),
            (step(0, "$", Some(seven)), "7"),
        ] {
            let mut document = start();
            change(&mut document, &step).unwrap();
            assert_eq!(printed(&document), expected);
        }
        for step in [
            step(0, "$.b", Some(seven)),
            step(1, "$.a", Some(seven)),
            step(2, "$.a[3]", None),
            step(2, "$.a[last-3]", None),
            step(2, "$.a[last-18446744073709551615]", None),
            step(2, "$.a[18446744073709551616]", None),
            step(2, "$.a.b", None),
            step(2, "$.b.c", None),
            step(2, "$", None),
            step(2, "$.a[", None),
            step(2, "$.\"a", None),
            step(2, "a", None),
            step(3, "$.a", None),
            vec![0, 200],
        ] {
            change(&mut start(), &step).unwrap_err();
        }
    }

    #[test]
    fn a_document_cannot_be_larger_than_its_bytes() {
        // Every member of this array is the same long text.
        let (count, text) = (1000u16, 5000u16);
        let place = 4 + count * 3;
        let mut bytes = vec![2];
        bytes.extend([count.to_le_bytes(), (place + 2 + text).to_le_bytes()].concat());
        (0..count).for_each(|_| bytes.extend([&[12][..], &place.to_le_bytes()].concat()));
        bytes.extend([(text & 0x7f) as u8 | 0x80, (text >> 7) as u8]);
        bytes.resize(bytes.len() + usize::from(text), b'x');
        assert!(read(&bytes).is_err());
        // An array that contains itself.
        assert!(read(&[2, 1, 0, 7, 0, 2, 0, 0]).is_err());
    }
}
