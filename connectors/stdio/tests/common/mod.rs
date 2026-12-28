//! Stdin and stdout as the tests make and read them, without any code of the
//! connector: a file stands in for each stream, passed on an extra descriptor as
//! the runner passes the real ones. Successive documents append to the output
//! file, as successive runs append to a pipe; a replace truncates it, as it does
//! a redirected file.

#![allow(dead_code)]

use elver_sdk::protocol::{ColumnType as T, Error, Result};
use elver_testkit::conformance::{Change, Harness, Sandbox, Staged};
use elver_testkit::data::{Cell, Row, TableDef};
use elver_testkit::files::type_name;
use elver_testkit::text;
use serde_json::value::RawValue;
use serde_json::{json, Map, Value};
use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::io::Write as _;
use std::os::unix::io::AsRawFd;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Mutex;

#[derive(Clone, Copy, PartialEq)]
pub enum Format {
    Csv,
    JsonLines,
    JsonArray,
}

impl Format {
    fn name(self) -> &'static str {
        match self {
            Self::Csv => "csv",
            Self::JsonLines | Self::JsonArray => "json",
        }
    }
}

pub struct StdioHarness {
    pub format: Format,
}

impl Harness for StdioHarness {
    fn command(&self) -> Command {
        Command::new(env!("CARGO_BIN_EXE_elver-connector-stdio"))
    }
    fn sandbox(&self, dir: &Path) -> Result<Box<dyn Sandbox>> {
        let input = dir.join("stdin");
        let output = dir.join("stdout");
        std::fs::write(&input, b"")?;
        std::fs::write(&output, b"")?;
        Ok(Box::new(Streams {
            format: self.format,
            dir: dir.into(),
            input,
            output,
            current: Mutex::default(),
            guards: Mutex::default(),
        }))
    }
    fn ephemeral_sink(&self) -> Option<String> {
        Some(
            "stdout keeps no schema, state or receipt between runs, and a commit \
             to it can be seen part way"
                .into(),
        )
    }
}

struct Streams {
    format: Format,
    dir: PathBuf,
    input: PathBuf,
    output: PathBuf,
    current: Mutex<Option<(TableDef, Vec<Row>)>>,
    /// Descriptors handed to connector processes, kept open until they have started.
    guards: Mutex<Vec<File>>,
}

impl Streams {
    fn pass(&self, command: &mut Command) {
        let input = File::open(&self.input).expect("stdin file");
        let output = OpenOptions::new().append(true).open(&self.output).expect("stdout file");
        for file in [&input, &output] {
            let flags = rustix::io::fcntl_getfd(file).expect("fd flags");
            rustix::io::fcntl_setfd(file, flags - rustix::io::FdFlags::CLOEXEC).expect("inherit");
        }
        command
            .env("ELVER_STDIN_FD", input.as_raw_fd().to_string())
            .env("ELVER_STDOUT_FD", output.as_raw_fd().to_string())
            .env("ELVER_STDIO_MODE", "data")
            .env("ELVER_STDIN_OFFSET", "0")
            .env("ELVER_STDOUT_OFFSET", "0")
            .env("ELVER_STDOUT_APPEND", "1");
        self.guards.lock().unwrap().extend([input, output]);
    }

    fn write_input(&self, bytes: &[u8]) -> Result<()> {
        // Rename, so a connector that already opened stdin keeps the old snapshot.
        let new = self.dir.join(".stdin-new");
        std::fs::write(&new, bytes)?;
        std::fs::rename(new, &self.input)?;
        Ok(())
    }
}

impl Sandbox for Streams {
    fn prepare_command(&self, command: &mut Command) {
        self.pass(command);
    }
    fn source_settings(&self) -> Value {
        let current = self.current.lock().unwrap();
        let (stream, types, key) = match &*current {
            Some((table, _)) => {
                let types: Map<String, Value> = table
                    .schema
                    .fields
                    .iter()
                    .map(|f| (f.name.clone(), json!(type_name(&f.ty))))
                    .collect();
                (table.name.clone(), Value::Object(types), json!(table.key))
            }
            None => ("stdin".into(), json!({}), json!([])),
        };
        json!({"stream": stream, "format": self.format.name(), "types": types, "key": key})
    }
    fn sink_settings(&self) -> Value {
        match self.format {
            Format::Csv => json!({"format": "csv"}),
            Format::JsonLines => json!({"format": "json", "json_format": "lines"}),
            Format::JsonArray => json!({"format": "json", "json_format": "array"}),
        }
    }
    fn seed(&self, table: &TableDef, rows: &[Row]) -> Result<()> {
        *self.current.lock().unwrap() = Some((table.clone(), rows.to_vec()));
        self.write_input(&encode(self.format, table, rows))
    }
    fn apply(&self, table: &TableDef, changes: &[Change]) -> Result<()> {
        let mut current = self.current.lock().unwrap();
        let (_, rows) = current.as_mut().expect("seeded");
        for change in changes {
            let (gone, new) = change.parts();
            if let Some(gone) = gone {
                rows.retain(|r| table.key_of(r) != table.key_of(gone));
            }
            rows.extend(new.cloned());
        }
        let bytes = encode(self.format, table, rows);
        drop(current);
        self.write_input(&bytes)
    }
    fn read_target(&self, table: &TableDef) -> Result<Option<Vec<Row>>> {
        let bytes = std::fs::read(&self.output)?;
        if bytes.is_empty() {
            // An empty JSON-lines document is zero rows, and looks like nothing.
            return Ok((self.format == Format::JsonLines).then(Vec::new));
        }
        decode(self.format, table, &bytes)
    }
    fn corrupt(&self, table: &TableDef) -> Result<Staged> {
        let current = self.current.lock().unwrap();
        let (_, rows) = current.as_ref().expect("seeded");
        let mut bytes = encode(self.format, table, rows);
        match self.format {
            Format::Csv => bytes.extend(b"twelve,torn\n"),
            Format::JsonLines => bytes.extend(b"{\"id\":\"twelve\",\"v\":\"torn\"}\n"),
            Format::JsonArray => {
                // Inside the array, before its closing bracket.
                bytes.pop();
                bytes.extend(b",{\"id\":\"twelve\",\"v\":\"torn\"}]");
            }
        }
        drop(current);
        self.write_input(&bytes)?;
        Ok(Staged::Done)
    }
    fn lose_position(&self, _table: &TableDef) -> Result<Staged> {
        Ok(Staged::Impossible("stdin has no position".into()))
    }
}

// ---- values as text, independently of the connector ----

fn shown(ty: &T, cell: &Cell) -> Option<String> {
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

fn read_shown(ty: &T, v: &str) -> Option<Cell> {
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

fn encode(format: Format, table: &TableDef, rows: &[Row]) -> Vec<u8> {
    match format {
        Format::Csv => {
            let mut out = String::new();
            let header: Vec<Option<String>> =
                table.schema.fields.iter().map(|f| Some(f.name.clone())).collect();
            out += &csv_line(&header);
            for row in rows {
                let fields: Vec<Option<String>> =
                    row.iter().zip(&table.schema.fields).map(|(c, f)| shown(&f.ty, c)).collect();
                out += &csv_line(&fields);
            }
            out.into_bytes()
        }
        Format::JsonLines | Format::JsonArray => {
            let lines: Vec<String> = rows.iter().map(|r| json_row(table, r)).collect();
            match format {
                Format::JsonLines => lines.concat().into_bytes(),
                _ => format!(
                    "[{}]",
                    lines.iter().map(|l| l.trim_end()).collect::<Vec<_>>().join(",")
                )
                .into_bytes(),
            }
        }
    }
}

fn csv_line(fields: &[Option<String>]) -> String {
    let field = |f: &Option<String>| match f {
        None => String::new(),
        Some(v) if !v.is_empty() && v.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_') => {
            v.clone()
        }
        Some(v) => format!("\"{}\"", v.replace('"', "\"\"")),
    };
    fields.iter().map(field).collect::<Vec<_>>().join(",") + "\n"
}

fn json_row(table: &TableDef, row: &Row) -> String {
    let mut pairs = vec![];
    for (field, cell) in table.schema.fields.iter().zip(row) {
        if field.ty == T::Json && *cell == Cell::Null {
            continue;
        }
        let value = match shown(&field.ty, cell) {
            None => "null".into(),
            Some(v) => match &field.ty {
                T::Bool | T::Int16 | T::Int32 | T::Int64 | T::Decimal { .. } => v,
                T::Float32 | T::Float64 => match v.as_str() {
                    "inf" => "\"Infinity\"".into(),
                    "-inf" => "\"-Infinity\"".into(),
                    "NaN" => "\"NaN\"".into(),
                    _ => v,
                },
                T::NumericText | T::Json => v,
                _ => json!(v).to_string(),
            },
        };
        pairs.push(format!("{}:{}", json!(field.name), value));
    }
    format!("{{{}}}\n", pairs.join(","))
}

fn decode(format: Format, table: &TableDef, bytes: &[u8]) -> Result<Option<Vec<Row>>> {
    match format {
        Format::Csv => decode_csv(table, bytes),
        Format::JsonLines | Format::JsonArray => decode_json(format, table, bytes),
    }
}

fn decode_csv(table: &TableDef, bytes: &[u8]) -> Result<Option<Vec<Row>>> {
    let text = std::str::from_utf8(bytes).map_err(|_| Error::fatal("stdout is not UTF-8"))?;
    let header: Vec<Option<String>> =
        table.schema.fields.iter().map(|f| Some(f.name.clone())).collect();
    let mut rows = vec![];
    let mut seen = false;
    for record in csv_records(text)? {
        if record == header {
            seen = true;
            continue;
        }
        if !seen {
            return Ok(None);
        }
        if record.len() != header.len() {
            return Err(Error::fatal("a torn row on stdout"));
        }
        let row = table
            .schema
            .fields
            .iter()
            .zip(&record)
            .map(|(f, v)| match v {
                None => Ok(Cell::Null),
                Some(v) => read_shown(&f.ty, v)
                    .ok_or_else(|| Error::fatal(format!("stdout has a bad {:?}", f.ty))),
            })
            .collect::<Result<Row>>()?;
        rows.push(row);
    }
    Ok(seen.then_some(rows))
}

/// One character at a time, as simple as can be.
fn csv_records(text: &str) -> Result<Vec<Vec<Option<String>>>> {
    let mut rows = vec![];
    let mut chars = text.chars().peekable();
    while chars.peek().is_some() {
        let mut row = vec![];
        loop {
            let mut field = String::new();
            let quoted = chars.next_if_eq(&'"').is_some();
            if quoted {
                loop {
                    match chars.next() {
                        None => return Err(Error::fatal("a quote on stdout is never closed")),
                        Some('"') if chars.next_if_eq(&'"').is_some() => field.push('"'),
                        Some('"') => break,
                        Some(c) => field.push(c),
                    }
                }
            }
            while let Some(c) = chars.next_if(|c| !matches!(c, ',' | '\n' | '\r')) {
                if quoted {
                    return Err(Error::fatal("text after a closing quote on stdout"));
                }
                field.push(c);
            }
            row.push((quoted || !field.is_empty()).then_some(field));
            match chars.next() {
                Some(',') => continue,
                Some('\r') => {
                    chars.next_if_eq(&'\n');
                    break;
                }
                _ => break,
            }
        }
        rows.push(row);
    }
    Ok(rows)
}

fn decode_json(format: Format, table: &TableDef, bytes: &[u8]) -> Result<Option<Vec<Row>>> {
    let text = std::str::from_utf8(bytes).map_err(|_| Error::fatal("stdout is not UTF-8"))?;
    type Object = HashMap<String, Box<RawValue>>;
    let objects: Vec<Object> = match format {
        Format::JsonLines => text
            .lines()
            .filter(|l| !l.trim().is_empty())
            .map(|l| serde_json::from_str(l).map_err(|e| Error::fatal(format!("stdout: {e}"))))
            .collect::<Result<_>>()?,
        _ => {
            let stream = serde_json::Deserializer::from_str(text).into_iter::<Vec<Object>>();
            let mut all = vec![];
            for array in stream {
                all.extend(array.map_err(|e| Error::fatal(format!("stdout: {e}")))?);
            }
            all
        }
    };
    // A document for another table has other keys.
    let names: Vec<&str> = table.schema.fields.iter().map(|f| f.name.as_str()).collect();
    if objects.iter().any(|o| o.keys().any(|k| !names.contains(&k.as_str()))) {
        return Ok(None);
    }
    let mut rows = vec![];
    for object in &objects {
        let row = table
            .schema
            .fields
            .iter()
            .map(|f| {
                let Some(raw) = object.get(&f.name) else { return Ok(Cell::Null) };
                let raw = raw.get();
                if raw == "null" && f.ty != T::Json {
                    return Ok(Cell::Null);
                }
                let unquoted = serde_json::from_str::<String>(raw).ok();
                let value = unquoted.as_deref().unwrap_or(raw);
                read_shown(&f.ty, value)
                    .ok_or_else(|| Error::fatal(format!("stdout has a bad {:?}", f.ty)))
            })
            .collect::<Result<Row>>()?;
        rows.push(row);
    }
    Ok(Some(rows))
}

/// Writes bytes to a file, for the end-to-end tests.
pub fn put(path: &Path, bytes: &[u8]) {
    let mut file = File::create(path).expect("create");
    file.write_all(bytes).expect("write");
}
