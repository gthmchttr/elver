//! CSV as the tests read and write it, without any code of the connector.

// Each test program uses its own part of this.
#![allow(dead_code)]

use elver_sdk::protocol::{ColumnType as T, Error, Result};
use elver_testkit::data::{Cell, Row, TableDef};
use elver_testkit::files::{content, Format};
use elver_testkit::text;
use std::collections::HashSet;
use std::path::PathBuf;

/// A field: null is empty, and empty text is `""`.
pub type Raw = Option<String>;

pub fn write_cell(ty: &T, cell: &Cell) -> Raw {
    Some(match (ty, cell) {
        (_, Cell::Null) => return None,
        (T::Bool, Cell::Bool(v)) => v.to_string(),
        (T::Date, Cell::Int(v)) => text::date(*v),
        (T::Time, Cell::Int(v)) => text::time(*v),
        (T::Timestamp { utc }, Cell::Int(v)) => text::timestamp(*v, 'T', *utc),
        (_, Cell::Int(v)) => v.to_string(),
        (T::Float32, Cell::Float(v)) => (f64::from_bits(*v) as f32).to_string(),
        (_, Cell::Float(v)) => f64::from_bits(*v).to_string(),
        (T::Decimal { scale, .. }, Cell::Decimal(v)) => text::decimal(v, *scale),
        (T::Uuid, Cell::Bytes(b)) => text::uuid(b),
        (_, Cell::Bytes(b)) => format!("\\x{}", text::hex(b)),
        (_, Cell::Text(v)) => v.clone(),
        other => panic!("{other:?}"),
    })
}

fn read_text(ty: &T, v: &str) -> Option<Cell> {
    Some(match ty {
        T::Bool => Cell::Bool(v.parse().ok()?),
        T::Int16 | T::Int32 | T::Int64 => Cell::Int(v.parse().ok()?),
        T::Float32 => Cell::float(v.parse::<f32>().ok()?.into()),
        T::Float64 => Cell::float(v.parse().ok()?),
        T::Decimal { scale, .. } => text::parse_decimal(v, *scale)?,
        T::Text | T::NumericText | T::Json => Cell::text(v),
        T::Binary => Cell::Bytes(text::unhex(v.strip_prefix("\\x")?)?),
        T::Uuid => Cell::Bytes(text::unhex(&v.replace('-', ""))?),
        T::Date => text::parse_date(v)?,
        T::Time => text::parse_time(v)?,
        T::Timestamp { utc } => text::parse_timestamp(v, ' ', *utc)?,
    })
}

pub fn read_cell(ty: &T, raw: &Raw) -> Result<Cell> {
    let Some(v) = raw else { return Ok(Cell::Null) };
    // The value itself would make the message useless when it is large.
    read_text(ty, v).ok_or_else(|| Error::fatal(format!("the file has a bad {ty:?}")))
}

pub fn to_line(fields: &[Raw]) -> String {
    let field = |f: &Raw| match f {
        None => String::new(),
        Some(v) if !v.is_empty() && v.bytes().all(|b| b.is_ascii_alphanumeric()) => v.clone(),
        Some(v) => format!("\"{}\"", v.replace('"', "\"\"")),
    };
    fields.iter().map(field).collect::<Vec<_>>().join(",") + "\n"
}

/// One character at a time, as simple as can be, and checked against another parser.
pub fn from_text(text: &str) -> Vec<Vec<Raw>> {
    let mut rows: Vec<Vec<Raw>> = vec![];
    let mut chars = text.chars().peekable();
    while chars.peek().is_some() {
        let mut row = vec![];
        loop {
            let mut field = String::new();
            let quoted = chars.next_if_eq(&'"').is_some();
            if quoted {
                loop {
                    match chars.next().expect("a quote is never closed") {
                        '"' if chars.next_if_eq(&'"').is_some() => field.push('"'),
                        '"' => break,
                        c => field.push(c),
                    }
                }
            }
            while let Some(c) = chars.next_if(|c| !matches!(c, ',' | '\n')) {
                assert!(!quoted, "text after a closing quote");
                field.push(c);
            }
            row.push((quoted || !field.is_empty()).then_some(field));
            if chars.next().is_none_or(|c| c == '\n') {
                break;
            }
        }
        rows.push(row);
    }
    let mut other = csv::ReaderBuilder::new().has_headers(false).from_reader(text.as_bytes());
    let other: Vec<Vec<String>> =
        other.records().map(|r| r.unwrap().iter().map(String::from).collect()).collect();
    let plain = |r: &Vec<Raw>| r.iter().map(|f| f.clone().unwrap_or_default()).collect();
    assert_eq!(rows.iter().map(plain).collect::<Vec<Vec<_>>>(), other, "the parsers disagree");
    rows
}

/// The rows of several files with headers, as cells of `table`. A column that a file lacks is null
/// there, but some file must have it, and none may have others.
pub fn read_files(table: &TableDef, files: &[PathBuf]) -> Result<Vec<Row>> {
    let (mut rows, mut seen) = (vec![], HashSet::new());
    for path in files {
        let mut all = from_text(&content(path)?).into_iter();
        let header = all.next().ok_or_else(|| Error::fatal("no header"))?;
        let header: Vec<String> = header.into_iter().map(Option::unwrap_or_default).collect();
        if let Some(name) = header.iter().find(|n| table.column(n).is_none()) {
            return Err(Error::fatal(format!("unexpected column {name:?}")));
        }
        for row in all {
            assert_eq!(row.len(), header.len(), "a torn row in {}", path.display());
            let cell = |f: &elver_sdk::protocol::Field| {
                let at = header.iter().position(|n| *n == f.name);
                at.map_or(Ok(Cell::Null), |i| read_cell(&f.ty, &row[i]))
            };
            rows.push(table.schema.fields.iter().map(cell).collect::<Result<Row>>()?);
        }
        seen.extend(header);
    }
    match table.schema.fields.iter().find(|f| !seen.contains(&f.name)) {
        Some(f) => Err(Error::fatal(format!("column {:?} is missing", f.name))),
        None => Ok(rows),
    }
}

fn raw(table: &TableDef, row: &Row) -> Vec<Raw> {
    row.iter().zip(&table.schema.fields).map(|(c, f)| write_cell(&f.ty, c)).collect()
}

/// Files with a header.
#[derive(Clone)]
pub struct Csv {
    pub file_rows: u64,
}

impl Csv {
    fn file(table: &TableDef, rows: &[Vec<Raw>]) -> Vec<u8> {
        let header: Vec<Raw> = table.schema.fields.iter().map(|f| Some(f.name.clone())).collect();
        let lines: String = std::iter::once(&header).chain(rows).map(|r| to_line(r)).collect();
        lines.into_bytes()
    }
}

impl Format for Csv {
    fn extension(&self) -> &'static str {
        "csv"
    }
    fn encode(&self, table: &TableDef, rows: &[Row]) -> Result<Vec<u8>> {
        let rows: Vec<_> = rows.iter().map(|r| raw(table, r)).collect();
        Ok(Self::file(table, &rows))
    }
    fn read(&self, table: &TableDef, files: &[PathBuf]) -> Result<Vec<Row>> {
        read_files(table, files)
    }
    fn corrupt(&self, table: &TableDef) -> Result<Vec<u8>> {
        Ok(Self::file(table, &[vec![Some("twelve".into()), Some("torn".into())]]))
    }
    fn sink_settings(&self) -> serde_json::Value {
        serde_json::json!({"max_file_rows": self.file_rows})
    }
    fn needs_types(&self) -> bool {
        true
    }
    fn changes_in_place(&self) -> bool {
        true
    }
}
