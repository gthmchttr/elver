//! JSON as the tests read and write it, without any code of the connector.

// Each test program uses its own part of this.
#![allow(dead_code)]

use elver_sdk::protocol::{ColumnType as T, Error, Result};
use elver_testkit::data::{Cell, Row, TableDef};
use elver_testkit::files::{content, Format};
use elver_testkit::text;
use serde_json::json;
use serde_json::value::RawValue;
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;

/// A value as JSON text.
pub fn write_cell(ty: &T, cell: &Cell) -> String {
    let quoted = |s: String| json!(s).to_string();
    match (ty, cell) {
        (_, Cell::Null) => "null".into(),
        (T::Bool, Cell::Bool(v)) => v.to_string(),
        (T::Date, Cell::Int(v)) => quoted(text::date(*v)),
        (T::Time, Cell::Int(v)) => quoted(text::time(*v)),
        (T::Timestamp { utc }, Cell::Int(v)) => quoted(text::timestamp(*v, ' ', *utc)),
        (_, Cell::Int(v)) => v.to_string(),
        (_, Cell::Float(v)) if !f64::from_bits(*v).is_finite() => {
            quoted(f64::from_bits(*v).to_string().replace("inf", "Infinity"))
        }
        (T::Float32, Cell::Float(v)) => (f64::from_bits(*v) as f32).to_string(),
        (_, Cell::Float(v)) => f64::from_bits(*v).to_string(),
        (T::Decimal { scale, .. }, Cell::Decimal(v)) => text::decimal(v, *scale),
        (T::Uuid, Cell::Bytes(b)) => quoted(text::hex(b)),
        (_, Cell::Bytes(b)) => quoted(format!("\\x{}", text::hex(b))),
        (T::NumericText | T::Json, Cell::Text(v)) => v.clone(),
        (_, Cell::Text(v)) => quoted(v.clone()),
        other => panic!("{other:?}"),
    }
}

fn read_text(ty: &T, raw: &str) -> Option<Cell> {
    let text = serde_json::from_str::<String>(raw).ok();
    let text = text.as_deref();
    Some(match ty {
        T::Bool => Cell::Bool(raw.parse().ok()?),
        T::Int16 | T::Int32 | T::Int64 => Cell::Int(raw.parse().ok()?),
        T::Float32 => Cell::float(text.unwrap_or(raw).parse::<f32>().ok()?.into()),
        T::Float64 => Cell::float(text.unwrap_or(raw).parse().ok()?),
        T::Decimal { scale, .. } => text::parse_decimal(raw, *scale)?,
        T::NumericText => Cell::text(text.unwrap_or(raw)),
        T::Json => Cell::text(raw),
        T::Text => Cell::text(text?),
        T::Binary => Cell::Bytes(text::unhex(text?.strip_prefix("\\x")?)?),
        T::Uuid => Cell::Bytes(text::unhex(&text?.replace('-', ""))?),
        T::Date => text::parse_date(text?)?,
        T::Time => text::parse_time(text?)?,
        T::Timestamp { utc } => text::parse_timestamp(text?, 'T', *utc)?,
    })
}

pub fn read_cell(ty: &T, raw: &str) -> Result<Cell> {
    // A json column has no key where there is no value.
    if raw == "null" && *ty != T::Json {
        return Ok(Cell::Null);
    }
    // The value itself would make the message useless when it is large.
    read_text(ty, raw).ok_or_else(|| Error::fatal(format!("the file has a bad {ty:?}")))
}

pub fn to_line(table: &TableDef, row: &Row) -> String {
    let pair = |(f, c): (&elver_sdk::protocol::Field, &Cell)| {
        format!("{}: {}", json!(f.name), write_cell(&f.ty, c))
    };
    let there =
        |(f, c): &(&elver_sdk::protocol::Field, &Cell)| f.ty != T::Json || **c != Cell::Null;
    let pairs: Vec<_> = table.schema.fields.iter().zip(row).filter(there).map(pair).collect();
    format!("{{{}}}\n", pairs.join(", "))
}

type Object = HashMap<String, Box<RawValue>>;

/// The rows of several files, as cells of `table`. A key that a file lacks is null there, but some
/// file must have it, and none may have others.
pub fn read_files(table: &TableDef, files: &[PathBuf]) -> Result<Vec<Row>> {
    let (mut rows, mut seen) = (vec![], HashSet::new());
    for path in files {
        let text = content(path)?;
        let not = |e: serde_json::Error| Error::fatal(format!("{}: {e}", path.display()));
        let objects: Vec<Object> = if text.starts_with('[') {
            serde_json::from_str(&text).map_err(not)?
        } else {
            assert!(text.is_empty() || text.ends_with('\n'));
            text.lines().map(|l| serde_json::from_str(l).map_err(not)).collect::<Result<_>>()?
        };
        for object in objects {
            if let Some(name) = object.keys().find(|n| table.column(n).is_none()) {
                return Err(Error::fatal(format!("unexpected key {name:?}")));
            }
            let cell = |f: &elver_sdk::protocol::Field| {
                object.get(&f.name).map_or(Ok(Cell::Null), |v| read_cell(&f.ty, v.get()))
            };
            rows.push(table.schema.fields.iter().map(cell).collect::<Result<Row>>()?);
            seen.extend(object.into_keys());
        }
    }
    match table.schema.fields.iter().find(|f| !rows.is_empty() && !seen.contains(&f.name)) {
        Some(f) => Err(Error::fatal(format!("key {:?} is missing", f.name))),
        None => Ok(rows),
    }
}

/// Files with an object on each line, or with one list of objects.
#[derive(Clone)]
pub struct Json {
    pub array: bool,
}

impl Json {
    fn file(&self, lines: &[String]) -> Vec<u8> {
        let text = if self.array { format!("[{}]", lines.join(",")) } else { lines.concat() };
        text.into_bytes()
    }
}

impl Format for Json {
    fn extension(&self) -> &'static str {
        "json"
    }
    fn encode(&self, table: &TableDef, rows: &[Row]) -> Result<Vec<u8>> {
        Ok(self.file(&rows.iter().map(|r| to_line(table, r)).collect::<Vec<_>>()))
    }
    fn read(&self, table: &TableDef, files: &[PathBuf]) -> Result<Vec<Row>> {
        read_files(table, files)
    }
    fn corrupt(&self, _: &TableDef) -> Result<Vec<u8>> {
        Ok(self.file(&["{\"id\": \"twelve\", \"v\": \"torn\"}\n".into()]))
    }
    fn sink_settings(&self) -> serde_json::Value {
        json!({"format": if self.array { "array" } else { "lines" }})
    }
    fn needs_types(&self) -> bool {
        true
    }
}
