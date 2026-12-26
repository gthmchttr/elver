//! The conformance suite, with files prepared and read without the connector's code.

mod common;

use common::{encode_rows, put, read_files, visible};
use elver_sdk::protocol::Result;
use elver_testkit::conformance::{self, Change, Harness, Options, Sandbox, Staged};
use elver_testkit::data::{Cell, Row, TableDef};
use serde_json::{json, Map, Value};
use std::fs;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU32, Ordering::SeqCst};
use std::sync::Mutex;

/// Rows in each row group, in the files read and in those written.
struct Parquet {
    group: usize,
}

impl Harness for Parquet {
    fn command(&self) -> Command {
        Command::new(env!("CARGO_BIN_EXE_elver-connector-parquet"))
    }
    fn sandbox(&self, dir: &Path) -> Result<Box<dyn Sandbox>> {
        Ok(Box::new(Files {
            group: self.group,
            source: dir.join("in"),
            sink: dir.join("out"),
            keys: Mutex::default(),
            next: AtomicU32::new(0),
        }))
    }
}

/// Each source table is a folder of files, and so is each target.
struct Files {
    group: usize,
    source: PathBuf,
    sink: PathBuf,
    /// By table, as a user would set them.
    keys: Mutex<Map<String, Value>>,
    next: AtomicU32,
}

impl Files {
    fn add(&self, table: &TableDef, rows: &[Row]) -> Result<()> {
        let n = self.next.fetch_add(1, SeqCst);
        let path = self.source.join(&table.name).join(format!("{n:05}.parquet"));
        put(&path, &encode_rows(table, rows, self.group)?)
    }

    /// Rewrites every file without the rows of this key.
    fn delete(&self, table: &TableDef, row: &Row) -> Result<()> {
        for path in visible(&self.source.join(&table.name))? {
            let mut rows = read_files(table, std::slice::from_ref(&path))?;
            let before = rows.len();
            rows.retain(|r| table.key_of(r) != table.key_of(row));
            if rows.len() < before {
                fs::remove_file(path)?;
                self.add(table, &rows)?;
            }
        }
        Ok(())
    }
}

impl Sandbox for Files {
    fn source_settings(&self) -> Value {
        json!({"path": self.source, "key": *self.keys.lock().unwrap()})
    }
    fn sink_settings(&self) -> Value {
        json!({"path": self.sink, "row_group_rows": self.group, "max_file_rows": self.group})
    }
    fn seed(&self, table: &TableDef, rows: &[Row]) -> Result<()> {
        self.keys.lock().unwrap().insert(table.name.clone(), json!(table.key));
        // Two files, so that every read has several.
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
                self.add(table, std::slice::from_ref(row))?;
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
        // A file has types, so a value can only be wrong in a way they do not say: a key of null.
        let mut loose = table.clone();
        loose.schema.fields.iter_mut().for_each(|f| f.nullable = true);
        self.add(&loose, &[vec![Cell::Null; table.schema.fields.len()]])?;
        Ok(Staged::Done)
    }
    fn lose_position(&self, table: &TableDef) -> Result<Staged> {
        // A file that was loaded is written again, with one row more.
        let path = visible(&self.source.join(&table.name))?.remove(0);
        let mut rows = read_files(table, std::slice::from_ref(&path))?;
        rows.push(vec![Cell::Int(777), Cell::text("late")]);
        put(&path, &encode_rows(table, &rows, self.group)?)?;
        Ok(Staged::Done)
    }
}

#[test]
fn files_conform() {
    conformance::run(&Parquet { group: 100_000 }, &Options::default()).assert();
}

#[test]
fn files_with_many_row_groups_conform() {
    conformance::run(&Parquet { group: 7 }, &Options::default()).assert();
}
