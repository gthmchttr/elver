//! Values as JSON that reads back to exactly the same.

use super::parse::{valid, Kind, Parser};
use crate::escape::quoted;
use crate::input::bad;
use crate::write::{Cells, Target};
use elver_sdk::arrow::record_batch::RecordBatch;
use elver_sdk::protocol::ColumnType;
use elver_sdk::Result;

/// A column of a batch, and what stands before its values in an object.
pub struct Part<'a> {
    pub cells: Cells<'a>,
    pub ty: &'a ColumnType,
    pub key: Vec<u8>,
}

pub fn columns<'a>(
    names: &[String],
    batch: &'a RecordBatch,
    targets: &'a [Target],
) -> Vec<Part<'a>> {
    let part = |(name, target): (&String, &'a Target)| {
        let mut key = vec![];
        quoted(name.as_bytes(), &mut key);
        key.push(b':');
        Part { cells: Cells::of(target, batch), ty: &target.ty, key }
    };
    names.iter().zip(targets).map(part).collect()
}

/// Appends a row as an object.
pub fn object(columns: &[Part], row: usize, out: &mut Vec<u8>) -> Result<()> {
    let mut brace = b'{';
    for Part { cells, ty, key } in columns {
        let null = cells.is_null(row);
        // `"key": null` is the JSON value null, which is something else.
        if null && **ty == ColumnType::Json {
            continue;
        }
        out.push(brace);
        brace = b',';
        out.extend_from_slice(key);
        if null {
            out.extend(b"null");
        } else {
            value(cells, ty, row, out)?;
        }
    }
    out.extend(if brace == b'{' { &b"{}"[..] } else { b"}" });
    Ok(())
}

fn is_number(text: &str) -> bool {
    let ended = format!("{text} ");
    let mut p = Parser { buf: ended.as_bytes(), pos: 0 };
    p.value().is_ok_and(|v| v.kind == Kind::Number) && p.pos == text.len()
}

/// What stands for a number that JSON lacks.
pub fn nonfinite(cells: &Cells, row: usize) -> Option<&'static [u8]> {
    let value = match cells {
        Cells::Float32(a) | Cells::Widened(a) => f64::from(a.value(row)),
        Cells::Float64(a) => a.value(row),
        _ => return None,
    };
    if value.is_nan() {
        Some(b"\"NaN\"")
    } else if value.is_infinite() {
        Some(if value > 0.0 { b"\"Infinity\"" } else { b"\"-Infinity\"" })
    } else {
        None
    }
}

/// Appends a value that is not null.
pub fn value(cells: &Cells, ty: &ColumnType, row: usize, out: &mut Vec<u8>) -> Result<()> {
    match cells {
        Cells::Text(a) => {
            let text = a.value(row);
            match ty {
                ColumnType::Json => {
                    if !valid(text) {
                        return Err(bad("a value of a json column is not valid JSON"));
                    }
                    // Only between values, as inside text a line break is always escaped.
                    let one_line = |b| if matches!(b, b'\n' | b'\r') { b' ' } else { b };
                    out.extend(text.bytes().map(one_line));
                }
                ColumnType::NumericText if is_number(text) => out.extend(text.as_bytes()),
                _ => quoted(text.as_bytes(), out),
            }
        }
        // Twice the digits, and a backslash that needs another.
        Cells::Binary(_) => {
            out.extend(b"\"\\");
            cells.show(row, b'T', out)?;
            out.push(b'"');
        }
        Cells::Date(_) | Cells::Time(_) | Cells::Timestamp(..) | Cells::Uuid(_) => {
            out.push(b'"');
            cells.show(row, b'T', out)?;
            out.push(b'"');
        }
        _ => match nonfinite(cells, row) {
            Some(name) => out.extend(name),
            None => cells.show(row, b'T', out)?,
        },
    }
    Ok(())
}
