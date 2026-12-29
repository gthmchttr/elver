//! Writes batches as JSON that reads back to exactly the same values.

use crate::config::{Shape, ENDINGS};
use crate::geo;
use crate::parse::{special, valid, Kind, Parser};
use elver_files::input::bad;
use elver_files::text;
use elver_files::write::{Cells, Target};
use elver_sdk::arrow::record_batch::RecordBatch;
use elver_sdk::protocol::ColumnType;
use elver_sdk::{Error, Result};

#[derive(Debug, Clone)]
pub struct Format {
    pub shape: Shape,
    /// The column a GeoJSON geometry comes from.
    pub geometry: String,
}

/// Appends text in quotes.
fn quoted(text: &[u8], out: &mut Vec<u8>) {
    out.push(b'"');
    let mut from = 0;
    while let Some(at) = special(text, from) {
        out.extend_from_slice(&text[from..at]);
        match text[at] {
            c @ (b'"' | b'\\') => out.extend([b'\\', c]),
            b'\n' => out.extend(b"\\n"),
            b'\r' => out.extend(b"\\r"),
            b'\t' => out.extend(b"\\t"),
            c => out.extend(format!("\\u{c:04x}").as_bytes()),
        }
        from = at + 1;
    }
    out.extend_from_slice(&text[from..]);
    out.push(b'"');
}

fn is_number(text: &str) -> bool {
    let ended = format!("{text} ");
    let mut p = Parser { buf: ended.as_bytes(), pos: 0 };
    p.value().is_ok_and(|v| v.kind == Kind::Number) && p.pos == text.len()
}

fn nonfinite(cells: &Cells, row: usize) -> Option<&'static [u8]> {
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
fn value(cells: &Cells, ty: &ColumnType, row: usize, out: &mut Vec<u8>) -> Result<()> {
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

impl Format {
    /// Rows as GeoJSON features. The geometry column holds the geometry object as JSON, a
    /// column called `id` becomes the feature id, and every other column is a property.
    fn feature_rows(
        &self,
        names: &[String],
        batch: &RecordBatch,
        targets: &[Target],
        out: &mut Vec<u8>,
        mut full: impl FnMut(&mut Vec<u8>) -> Result<()>,
    ) -> Result<()> {
        let mut keys = vec![];
        for name in names {
            let mut key = vec![];
            quoted(name.as_bytes(), &mut key);
            key.push(b':');
            keys.push(key);
        }
        let columns: Vec<_> =
            targets.iter().map(|t| Cells::of(t, batch)).zip(targets).zip(&keys).collect();
        let geometry = names.iter().position(|n| *n == self.geometry);
        if geometry.is_none() && self.geometry != "geometry" {
            let why = format!("geometry names column {:?}, which is not loaded", self.geometry);
            return Err(Error::config(why));
        }
        let id = names.iter().position(|n| n == "id");
        for row in 0..batch.num_rows() {
            if !out.is_empty() {
                out.extend(b",\n");
            }
            out.extend(b"{\"type\":\"Feature\"");
            if let Some(at) = id {
                let ((cells, target), _) = &columns[at];
                if !cells.is_null(row) {
                    out.extend(b",\"id\":");
                    feature_id(cells, &target.ty, row, out)?;
                }
            }
            out.extend(b",\"geometry\":");
            match geometry {
                Some(at) => {
                    let ((cells, target), _) = &columns[at];
                    geometry_value(cells, &target.ty, &self.geometry, row, out)?;
                }
                None => out.extend(b"null"),
            }
            out.extend(b",\"properties\":{");
            let mut brace = b'\0';
            for (at, ((cells, target), key)) in columns.iter().enumerate() {
                if Some(at) == geometry || Some(at) == id {
                    continue;
                }
                let null = cells.is_null(row);
                if null && target.ty == ColumnType::Json {
                    continue;
                }
                if brace != b'\0' {
                    out.push(b',');
                }
                brace = b',';
                out.extend_from_slice(key);
                if null {
                    out.extend(b"null");
                } else {
                    value(cells, &target.ty, row, out)?;
                }
            }
            out.extend(b"}}");
            full(out)?;
        }
        Ok(())
    }
}

/// The geometry of a feature: the JSON object in the column, checked, or null.
fn geometry_value(
    cells: &Cells,
    ty: &ColumnType,
    name: &str,
    row: usize,
    out: &mut Vec<u8>,
) -> Result<()> {
    if cells.is_null(row) {
        out.extend(b"null");
        return Ok(());
    }
    let Cells::Text(a) = cells else {
        return Err(bad(format!(
            "the geometry column {name:?} is {ty:?}; a GeoJSON geometry is a json or text \
             column holding the geometry object"
        )));
    };
    if !matches!(ty, ColumnType::Json | ColumnType::Text) {
        return Err(bad(format!(
            "the geometry column {name:?} is {ty:?}; a GeoJSON geometry is a json or text \
             column holding the geometry object"
        )));
    }
    let text = a.value(row);
    if text.trim() == "null" {
        out.extend(b"null");
        return Ok(());
    }
    geo::check(text.as_bytes())
        .map_err(|why| bad(format!("the geometry column {name:?}: {why}")))?;
    let one_line = |b| if matches!(b, b'\n' | b'\r') { b' ' } else { b };
    out.extend(text.bytes().map(one_line));
    Ok(())
}

/// The id of a feature: text or a number, as RFC 7946 allows.
fn feature_id(cells: &Cells, ty: &ColumnType, row: usize, out: &mut Vec<u8>) -> Result<()> {
    match ty {
        ColumnType::Bool | ColumnType::Binary | ColumnType::Json => {
            Err(bad(format!("the id column is {ty:?}; a GeoJSON feature id is text or a number")))
        }
        ColumnType::Float32 | ColumnType::Float64 if nonfinite(cells, row).is_some() => {
            Err(bad("the id column holds NaN or an infinity; a GeoJSON feature id is text or a \
                     finite number"))
        }
        _ => value(cells, ty, row, out),
    }
}

impl text::Format for Format {
    const ENDINGS: &'static [&'static str] = &ENDINGS;
    const HEADER: bool = false;

    fn ending(&self) -> &'static str {
        match self.shape {
            Shape::Lines => ".ndjson",
            Shape::Array => ".json",
            Shape::Geojson => ".geojson",
        }
    }

    fn start(&self, _: &[String], out: &mut Vec<u8>) {
        match self.shape {
            Shape::Lines => {}
            Shape::Array => out.extend(b"[\n"),
            Shape::Geojson => out.extend(b"{\"type\":\"FeatureCollection\",\"features\":[\n"),
        }
    }

    fn between(&self) -> &'static [u8] {
        match self.shape {
            Shape::Lines => b"",
            Shape::Array | Shape::Geojson => b",\n",
        }
    }

    fn end(&self) -> &'static [u8] {
        match self.shape {
            Shape::Lines => b"",
            Shape::Array => b"\n]\n",
            Shape::Geojson => b"\n]}\n",
        }
    }

    fn rows(
        &self,
        names: &[String],
        batch: &RecordBatch,
        targets: &[Target],
        out: &mut Vec<u8>,
        mut full: impl FnMut(&mut Vec<u8>) -> Result<()>,
    ) -> Result<()> {
        if self.shape == Shape::Geojson {
            return self.feature_rows(names, batch, targets, out, full);
        }
        let mut keys = vec![];
        for name in names {
            let mut key = vec![];
            quoted(name.as_bytes(), &mut key);
            key.push(b':');
            keys.push(key);
        }
        let columns: Vec<_> =
            targets.iter().map(|t| Cells::of(t, batch)).zip(targets).zip(&keys).collect();
        for row in 0..batch.num_rows() {
            if !out.is_empty() {
                out.extend(self.between());
            }
            let mut brace = b'{';
            for ((cells, target), key) in &columns {
                let null = cells.is_null(row);
                // `"key": null` is the JSON value null, which is something else.
                if null && target.ty == ColumnType::Json {
                    continue;
                }
                out.push(brace);
                brace = b',';
                out.extend_from_slice(key);
                if null {
                    out.extend(b"null");
                } else {
                    value(cells, &target.ty, row, out)?;
                }
            }
            out.extend(if brace == b'{' { &b"{}"[..] } else { b"}" });
            if self.shape == Shape::Lines {
                out.push(b'\n');
            }
            full(out)?;
        }
        Ok(())
    }
}
