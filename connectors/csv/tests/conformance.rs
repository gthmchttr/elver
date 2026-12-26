//! The conformance suite, with files prepared and read without the connector's code.

mod common;

use common::{from_text, put, read_files, to_line, visible, write_cell, Raw};
use elver_sdk::protocol::{ColumnType, Result};
use elver_testkit::conformance::{self, Change, Harness, Options, Sandbox, Staged};
use elver_testkit::data::{Row, TableDef};
use serde_json::{json, Map, Value};
use std::fs;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU32, Ordering::SeqCst};
use std::sync::Mutex;

struct Csv {
    file_rows: u64,
}

impl Harness for Csv {
    fn command(&self) -> Command {
        Command::new(env!("CARGO_BIN_EXE_elver-connector-csv"))
    }
    fn sandbox(&self, dir: &Path) -> Result<Box<dyn Sandbox>> {
        Ok(Box::new(Files {
            source: dir.join("in"),
            sink: dir.join("out"),
            seeded: Mutex::default(),
            next: AtomicU32::new(0),
            file_rows: self.file_rows,
        }))
    }
}

/// Each source table is a folder of files, and so is each target.
struct Files {
    source: PathBuf,
    sink: PathBuf,
    /// Types and keys, by table, as a user would set them.
    seeded: Mutex<(Map<String, Value>, Map<String, Value>)>,
    next: AtomicU32,
    file_rows: u64,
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

fn raw(table: &TableDef, row: &Row) -> Vec<Raw> {
    row.iter().zip(&table.schema.fields).map(|(c, f)| write_cell(&f.ty, c)).collect()
}

impl Files {
    fn add(&self, table: &TableDef, rows: &[Vec<Raw>]) -> Result<()> {
        let header: Vec<Raw> = table.schema.fields.iter().map(|f| Some(f.name.clone())).collect();
        let text: String = std::iter::once(&header).chain(rows).map(|r| to_line(r)).collect();
        let n = self.next.fetch_add(1, SeqCst);
        put(&self.source.join(&table.name).join(format!("{n:05}.csv")), text.as_bytes())
    }

    /// Rewrites every file without the rows of this key.
    fn delete(&self, table: &TableDef, row: &Row) -> Result<()> {
        let key: Vec<_> = table.key.iter().filter_map(|k| table.column(k)).collect();
        let gone = raw(table, row);
        for path in visible(&self.source.join(&table.name))? {
            let mut rows = from_text(&fs::read_to_string(&path)?);
            let before = rows.len();
            rows.retain(|r| key.iter().any(|i| r[*i] != gone[*i]));
            if rows.len() < before {
                put(&path, rows.iter().map(|r| to_line(r)).collect::<String>().as_bytes())?;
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
        json!({"path": self.sink, "max_file_rows": self.file_rows})
    }
    fn seed(&self, table: &TableDef, rows: &[Row]) -> Result<()> {
        let fields = table.schema.fields.iter();
        let types: Map<_, _> = fields.map(|f| (f.name.clone(), json!(type_name(&f.ty)))).collect();
        let mut seeded = self.seeded.lock().unwrap();
        seeded.0.insert(table.name.clone(), types.into());
        seeded.1.insert(table.name.clone(), json!(table.key));
        // Two files, so that every read has several.
        let rows: Vec<_> = rows.iter().map(|r| raw(table, r)).collect();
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
                self.add(table, &[raw(table, row)])?;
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
        self.add(table, &[vec![Some("twelve".into()), Some("torn".into())]])?;
        Ok(Staged::Done)
    }
    fn lose_position(&self, table: &TableDef) -> Result<Staged> {
        // A file that was loaded is written again, with one row more.
        let path = visible(&self.source.join(&table.name))?.remove(0);
        let text = fs::read_to_string(&path)? + "777,late\n";
        put(&path, text.as_bytes())?;
        Ok(Staged::Done)
    }
}

#[test]
fn conforms() {
    conformance::run(&Csv { file_rows: 1_000_000 }, &Options::default()).assert();
}

/// Every load has several files, which must appear together.
#[test]
fn conforms_with_many_files() {
    conformance::run(&Csv { file_rows: 3 }, &Options::default()).assert();
}
