//! The fields of a row as values.

use crate::input::Row;
use crate::token::Field;
use elver_files::value::{Bad, Nulls, Reader, UTF8};
use elver_sdk::protocol::ColumnType;
use elver_sdk::rows::Column;
use std::fmt::Write;

/// Appends the value to its column, or nothing at all if it does not fit.
#[inline]
pub fn read(
    reader: &Reader,
    row: &Row,
    field: &Field,
    nulls: &Nulls,
    scratch: &mut Vec<u8>,
    out: &mut Column,
) -> Result<(), Bad> {
    let bytes = row.bytes(field);
    if nulls.matches(bytes, field.quoted) {
        return reader.null(out);
    }
    if let (Column::Text(out), ColumnType::Text) = (&mut *out, &reader.ty) {
        let text = row.text(field).ok_or(UTF8)?;
        if field.doubled {
            let mut rest = text;
            // `doubled` promises that quotes come in pairs. One of each pair is kept.
            let quote = char::from(row.buf[field.start as usize - 1]);
            while let Some(at) = rest.find(quote) {
                out.write_str(&rest[..=at]).map_err(|_| "too long")?;
                rest = &rest[at + 2..];
            }
            out.append_value(rest);
        } else {
            out.append_value(text);
        }
        return Ok(());
    }
    if field.doubled {
        // Rare: no other type has quotes in it, unless the quote is a digit or the like.
        let mut plain = vec![];
        unescape(row, field, &mut plain);
        return reader.read(&plain, scratch, out);
    }
    reader.read(bytes, scratch, out)
}

/// The content with every doubled quote written once.
pub fn unescape(row: &Row, field: &Field, out: &mut Vec<u8>) {
    out.clear();
    let mut rest = row.bytes(field);
    let quote = row.buf[(field.start as usize).saturating_sub(1)];
    while let Some(at) = memchr::memchr(quote, rest).filter(|_| field.doubled) {
        out.extend_from_slice(&rest[..=at]);
        rest = &rest[at + 2..];
    }
    out.extend_from_slice(rest);
}
