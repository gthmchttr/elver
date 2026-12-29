//! Logfmt and fixed-width files as the tests read and write them, without any code of the
//! connector.

// Each test program uses its own part of this.
#![allow(dead_code)]

use elver_sdk::protocol::{ColumnType as T, Error, Result};
use elver_testkit::data::{Cell, Row, TableDef};
use elver_testkit::files::{content, Format};
use elver_testkit::text;
use serde_json::{json, Value};
use std::path::PathBuf;

pub fn write_cell(ty: &T, cell: &Cell) -> Option<String> {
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
        T::Timestamp { utc } => {
            text::parse_timestamp(v, 'T', *utc).or_else(|| text::parse_timestamp(v, ' ', *utc))?
        }
    })
}

pub fn read_cell(ty: &T, raw: Option<&str>) -> Result<Cell> {
    let Some(v) = raw else { return Ok(Cell::Null) };
    read_text(ty, v).ok_or_else(|| Error::fatal(format!("the file has a bad {ty:?}")))
}

fn is_word(text: &str) -> bool {
    !text.is_empty() && text.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

/// A word as it is, anything else in quotes.
fn word(text: &str) -> String {
    match is_word(text) {
        true => text.into(),
        false => serde_json::to_string(text).unwrap(),
    }
}

/// One logfmt line.
pub fn to_line(pairs: &[(&str, Option<String>)]) -> String {
    let pair = |(key, value): &(&str, Option<String>)| {
        value.as_ref().map(|value| format!("{}={}", word(key), word(value)))
    };
    let found: Vec<_> = pairs.iter().filter_map(pair).collect();
    // A row without any value needs something on its line.
    match found.is_empty() {
        true => format!("{}=\n", word(pairs[0].0)),
        false => found.join(" ") + "\n",
    }
}

/// Reads text in quotes, from the quote on.
fn quoted(chars: &mut std::iter::Peekable<std::str::Chars>) -> String {
    let mut quoted = String::from(chars.next().unwrap());
    loop {
        let c = chars.next().expect("a quote is never closed");
        quoted.push(c);
        match c {
            '"' => break,
            '\\' => quoted.push(chars.next().expect("an escape")),
            _ => {}
        }
    }
    serde_json::from_str(&quoted).expect("text as JSON writes it")
}

/// One character at a time, as simple as can be: the keys and values of one line.
pub fn from_line(line: &str) -> Vec<(String, Option<String>)> {
    let mut out = vec![];
    let mut chars = line.chars().peekable();
    loop {
        while chars.next_if(|c| *c <= ' ').is_some() {}
        if chars.peek().is_none() {
            return out;
        }
        let mut key = String::new();
        if chars.peek() == Some(&'"') {
            key = quoted(&mut chars);
        }
        while let Some(c) = chars.next_if(|c| *c > ' ' && *c != '=') {
            key.push(c);
        }
        if chars.next_if_eq(&'=').is_none() {
            out.push((key, Some("true".into())));
            continue;
        }
        let value = if chars.peek() == Some(&'"') {
            Some(quoted(&mut chars))
        } else {
            let mut plain = String::new();
            while let Some(c) = chars.next_if(|c| *c > ' ') {
                plain.push(c);
            }
            // Empty without quotes is null.
            Some(plain).filter(|p| !p.is_empty())
        };
        out.push((key, value));
    }
}

#[derive(Clone)]
pub struct Logfmt {
    pub file_rows: u64,
}

impl Format for Logfmt {
    fn extension(&self) -> &'static str {
        "logfmt"
    }
    fn encode(&self, table: &TableDef, rows: &[Row]) -> Result<Vec<u8>> {
        let line = |row: &Row| {
            let fields = table.schema.fields.iter().zip(row);
            let pairs: Vec<_> =
                fields.map(|(f, c)| (f.name.as_str(), write_cell(&f.ty, c))).collect();
            to_line(&pairs)
        };
        Ok(rows.iter().map(line).collect::<String>().into_bytes())
    }
    fn read(&self, table: &TableDef, files: &[PathBuf]) -> Result<Vec<Row>> {
        let mut rows = vec![];
        for path in files {
            for line in content(path)?.split_terminator('\n') {
                let pairs = from_line(line);
                if let Some((key, _)) = pairs.iter().find(|(k, _)| table.column(k).is_none()) {
                    return Err(Error::fatal(format!("unexpected key {key:?}")));
                }
                let cell = |f: &elver_sdk::protocol::Field| {
                    let found = pairs.iter().find(|(k, _)| *k == f.name);
                    read_cell(&f.ty, found.and_then(|(_, v)| v.as_deref()))
                };
                rows.push(table.schema.fields.iter().map(cell).collect::<Result<Row>>()?);
            }
        }
        Ok(rows)
    }
    fn corrupt(&self, _: &TableDef) -> Result<Vec<u8>> {
        Ok(b"id=twelve v=\"torn\n".to_vec())
    }
    fn source_settings(&self) -> Value {
        json!({"format": "logfmt"})
    }
    fn sink_settings(&self) -> Value {
        json!({"format": "logfmt", "max_file_rows": self.file_rows})
    }
    fn needs_types(&self) -> bool {
        true
    }
    fn changes_in_place(&self) -> bool {
        true
    }
}

/// What the fixed-width files write for null, so that empty text stays apart.
pub const NULL: &str = "<null>";

/// Fixed-width files of the columns `id` and `v`, which the tests of loads and crashes use.
#[derive(Clone)]
pub struct Fixed {
    pub file_rows: u64,
    pub width: usize,
}

impl Fixed {
    fn columns(&self) -> Value {
        json!([{"id": 20}, {"_": 1}, {"v": self.width}])
    }

    fn line(&self, id: &str, v: &str) -> String {
        format!("{id:>20} {v:<width$}\n", width = self.width)
    }
}

impl Format for Fixed {
    fn extension(&self) -> &'static str {
        "fwf"
    }
    fn encode(&self, table: &TableDef, rows: &[Row]) -> Result<Vec<u8>> {
        let names: Vec<_> = table.schema.fields.iter().map(|f| f.name.as_str()).collect();
        if names != ["id", "v"] {
            return Err(Error::fatal(format!("these tests know no widths for {names:?}")));
        }
        let text = |i: usize, row: &Row| {
            write_cell(&table.schema.fields[i].ty, &row[i]).unwrap_or_else(|| NULL.into())
        };
        let lines = rows.iter().map(|row| self.line(&text(0, row), &text(1, row)));
        Ok(lines.collect::<String>().into_bytes())
    }
    fn read(&self, table: &TableDef, files: &[PathBuf]) -> Result<Vec<Row>> {
        let mut rows = vec![];
        for path in files {
            for line in content(path)?.split_terminator('\n') {
                let chars: Vec<char> = line.chars().collect();
                assert_eq!(chars.len(), 21 + self.width, "{line:?}");
                let text = |from: usize, to: usize| {
                    chars[from..to].iter().collect::<String>().trim_matches(' ').to_string()
                };
                let cell = |i: usize, v: String| {
                    read_cell(&table.schema.fields[i].ty, Some(v.as_str()).filter(|v| *v != NULL))
                };
                rows.push(vec![cell(0, text(0, 20))?, cell(1, text(21, chars.len()))?]);
            }
        }
        Ok(rows)
    }
    fn corrupt(&self, _: &TableDef) -> Result<Vec<u8>> {
        Ok(self.line("twelve", "torn").into_bytes())
    }
    fn source_settings(&self) -> Value {
        json!({"format": "fixed", "columns": self.columns(), "null": NULL})
    }
    fn sink_settings(&self) -> Value {
        let mut settings = self.source_settings();
        settings["max_file_rows"] = self.file_rows.into();
        settings
    }
    fn needs_types(&self) -> bool {
        true
    }
    fn changes_in_place(&self) -> bool {
        true
    }
}
