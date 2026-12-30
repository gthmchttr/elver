//! JSON as the tests read and write it, without any code of the connector.

// Each test program uses its own part of this.
#![allow(dead_code)]

use elver_sdk::protocol::{Error, Result};
use elver_testkit::data::{Cell, Row, TableDef};
use elver_testkit::files::{content, Format};
use elver_testkit::json::{read_cell, to_line};
use serde_json::json;
use serde_json::value::RawValue;
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;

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
