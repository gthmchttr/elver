//! Writes batches as JSON that reads back to exactly the same values.

use crate::config::{Shape, ENDINGS};
use crate::geo;
use elver_files::input::bad;
use elver_files::json::write::{columns, nonfinite, object, value, Part};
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
        let columns = columns(names, batch, targets);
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
                let Part { cells, ty, .. } = &columns[at];
                if !cells.is_null(row) {
                    out.extend(b",\"id\":");
                    feature_id(cells, ty, row, out)?;
                }
            }
            out.extend(b",\"geometry\":");
            match geometry {
                Some(at) => {
                    let Part { cells, ty, .. } = &columns[at];
                    geometry_value(cells, ty, &self.geometry, row, out)?;
                }
                None => out.extend(b"null"),
            }
            out.extend(b",\"properties\":{");
            let mut brace = b'\0';
            for (at, Part { cells, ty, key }) in columns.iter().enumerate() {
                if Some(at) == geometry || Some(at) == id {
                    continue;
                }
                let null = cells.is_null(row);
                if null && **ty == ColumnType::Json {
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
                    value(cells, ty, row, out)?;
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

    fn start(&self, _: &[String], _: &[Target], out: &mut Vec<u8>) -> Result<()> {
        match self.shape {
            Shape::Lines => {}
            Shape::Array => out.extend(b"[\n"),
            Shape::Geojson => out.extend(b"{\"type\":\"FeatureCollection\",\"features\":[\n"),
        }
        Ok(())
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
        let columns = columns(names, batch, targets);
        for row in 0..batch.num_rows() {
            if !out.is_empty() {
                out.extend(self.between());
            }
            object(&columns, row, out)?;
            if self.shape == Shape::Lines {
                out.push(b'\n');
            }
            full(out)?;
        }
        Ok(())
    }
}
