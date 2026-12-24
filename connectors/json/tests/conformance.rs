//! The conformance suite, with files prepared and read without the connector's code.

mod common;

use common::{put, read_files, to_line, visible};
use elver_sdk::protocol::{ColumnType, Result};
use elver_testkit::conformance::{self, Change, Harness, Options, Sandbox, Staged};
use elver_testkit::data::{Cell, Row, TableDef};
use serde_json::{json, Map, Value};
use std::fs;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU32, Ordering::SeqCst};
use std::sync::Mutex;

struct Json {
    array: bool,
}

impl Harness for Json {
    fn command(&self) -> Command {
        Command::new(env!("CARGO_BIN_EXE_elver-connector-json"))
    }
    fn sandbox(&self, dir: &Path) -> Result<Box<dyn Sandbox>> {
        Ok(Box::new(Files {
            array: self.array,
            source: dir.join("in"),
            sink: dir.join("out"),
            seeded: Mutex::default(),
            next: AtomicU32::new(0),
        }))
    }
}

/// Each source table is a folder of files, and so is each target.
struct Files {
    array: bool,
    source: PathBuf,
    sink: PathBuf,
    /// Types and keys, by table, as a user would set them.
    seeded: Mutex<(Map<String, Value>, Map<String, Value>)>,
    next: AtomicU32,
}

fn type_name(ty: &ColumnType) -> String {
    match ty {
        ColumnType::Bool => "bool".into(),
        ColumnType::Int16 => "smallint".into(),
        ColumnType::Int32 => "int".into(),
        ColumnType::Int64 => "bigint".into(),
        ColumnType::Float32 => "real".into(),
        ColumnType::Float64 => "double".into(),
        ColumnType::Decimal { precision, scale } => format!("decimal({precision},{scale})"),
        ColumnType::NumericText => "numeric".into(),
        ColumnType::Text => "text".into(),
        ColumnType::Binary => "binary".into(),
        ColumnType::Date => "date".into(),
        ColumnType::Time => "time".into(),
        ColumnType::Timestamp { utc: false } => "timestamp".into(),
        ColumnType::Timestamp { utc: true } => "timestamptz".into(),
        ColumnType::Uuid => "uuid".into(),
        ColumnType::Json => "json".into(),
    }
}

impl Files {
    fn add(&self, table: &TableDef, lines: &[String]) -> Result<()> {
        let text = if self.array { format!("[{}]", lines.join(",")) } else { lines.concat() };
        let n = self.next.fetch_add(1, SeqCst);
        put(&self.source.join(&table.name).join(format!("{n:05}.json")), text.as_bytes())
    }

    /// Rewrites every file without the rows of this key.
    fn delete(&self, table: &TableDef, row: &Row) -> Result<()> {
        for path in visible(&self.source.join(&table.name))? {
            let mut rows = read_files(table, std::slice::from_ref(&path))?;
            let before = rows.len();
            rows.retain(|r| table.key_of(r) != table.key_of(row));
            if rows.len() < before {
                let lines: Vec<_> = rows.iter().map(|r| to_line(table, r)).collect();
                fs::remove_file(path)?;
                self.add(table, &lines)?;
            }
        }
        Ok(())
    }
}

impl Sandbox for Files {
    fn source_settings(&self) -> Value {
        let seeded = self.seeded.lock().unwrap();
        json!({"path": self.source, "types": seeded.0, "key": seeded.1})
    }
    fn sink_settings(&self) -> Value {
        json!({"path": self.sink, "format": if self.array { "array" } else { "lines" }})
    }
    fn seed(&self, table: &TableDef, rows: &[Row]) -> Result<()> {
        let fields = table.schema.fields.iter();
        let types: Map<_, _> = fields.map(|f| (f.name.clone(), json!(type_name(&f.ty)))).collect();
        let mut seeded = self.seeded.lock().unwrap();
        seeded.0.insert(table.name.clone(), types.into());
        seeded.1.insert(table.name.clone(), json!(table.key));
        // Two files, so that every read has several.
        let rows: Vec<_> = rows.iter().map(|r| to_line(table, r)).collect();
        let (first, second) = rows.split_at(rows.len() / 3);
        self.add(table, first)?;
        self.add(table, second)
    }
    fn apply(&self, table: &TableDef, changes: &[Change]) -> Result<()> {
        for change in changes {
            let (gone, new) = match change {
                Change::Insert(row) => (None, Some(row)),
                Change::Update(row) => (Some(row), Some(row)),
                Change::Delete(row) => (Some(row), None),
                Change::Rekey { from, to } => (Some(from), Some(to)),
            };
            if let Some(row) = gone {
                self.delete(table, row)?;
            }
            if let Some(row) = new {
                self.add(table, &[to_line(table, row)])?;
            }
        }
        Ok(())
    }
    fn read_target(&self, table: &TableDef) -> Result<Option<Vec<Row>>> {
        let folder = self.sink.join(&table.name);
        // A reader that opens one file after the other must notice if the folder is swapped.
        loop {
            let look =
                || -> std::io::Result<_> { Ok((fs::metadata(&folder)?.ino(), visible(&folder)?)) };
            let before = match look() {
                Ok(before) => before,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
                Err(e) => return Err(e.into()),
            };
            if before.1.is_empty() {
                return Ok(None);
            }
            let rows = read_files(table, &before.1);
            if look().is_ok_and(|after| after == before) {
                return rows.map(Some);
            }
        }
    }
    fn corrupt(&self, table: &TableDef) -> Result<Staged> {
        self.add(table, &["{\"id\": \"twelve\", \"v\": \"torn\"}\n".into()])?;
        Ok(Staged::Done)
    }
    fn lose_position(&self, table: &TableDef) -> Result<Staged> {
        // A file that was loaded is written again, with one row more.
        let path = visible(&self.source.join(&table.name))?.remove(0);
        let mut rows = read_files(table, std::slice::from_ref(&path))?;
        rows.push(vec![Cell::Int(777), Cell::text("late")]);
        let lines: Vec<_> = rows.iter().map(|r| to_line(table, r)).collect();
        put(&path, lines.concat().as_bytes())?;
        Ok(Staged::Done)
    }
}

#[test]
fn lines_conform() {
    conformance::run(&Json { array: false }, &Options::default()).assert();
}

#[test]
fn lists_conform() {
    conformance::run(&Json { array: true }, &Options::default()).assert();
}
