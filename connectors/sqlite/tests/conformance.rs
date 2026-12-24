//! The whole conformance suite, with SQLite prepared and read by SQL of its own, so that the
//! connector never grades itself.

use elver_sdk::protocol::{ColumnType as T, Error, Field, Result, Role};
use elver_testkit::conformance::{self, Change, Harness, Options, Sandbox, Staged};
use elver_testkit::data::{Cell, Row, TableDef};
use rusqlite::types::Value;
use rusqlite::{params_from_iter, Connection};
use serde_json::json;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Duration;

fn quote(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

fn failed(e: rusqlite::Error) -> Error {
    Error::fatal(e.to_string())
}

struct Sqlite {
    /// Whether sinks write a database that keeps a write-ahead log. Sources always read one, so
    /// that the suite can change it while it is being read.
    wal: bool,
}

impl Harness for Sqlite {
    fn command(&self) -> Command {
        Command::new(env!("CARGO_BIN_EXE_elver-connector-sqlite"))
    }
    fn sandbox(&self, dir: &Path) -> Result<Box<dyn Sandbox>> {
        let path = dir.join("warehouse.db");
        if self.wal {
            open(&path).and_then(|c| wal(&c)).map_err(failed)?;
        }
        Ok(Box::new(File(path)))
    }
    fn cannot_hold(&self, _: Role, _: &T, value: &Cell) -> Option<String> {
        match value {
            Cell::Float(bits) if f64::from_bits(*bits).is_nan() => {
                Some("SQLite stores NaN as null".into())
            }
            _ => None,
        }
    }
}

fn open(path: &Path) -> rusqlite::Result<Connection> {
    let connection = Connection::open(path)?;
    connection.busy_timeout(Duration::from_secs(10))?;
    Ok(connection)
}

fn wal(connection: &Connection) -> rusqlite::Result<()> {
    connection.query_row("PRAGMA journal_mode = WAL", [], |_| Ok(()))
}

/// What a sink calls the column of each type.
fn declared(ty: &T) -> String {
    match ty {
        T::Bool => "BOOLEAN",
        T::Int16 => "SMALLINT",
        T::Int32 => "INT4",
        T::Int64 => "INTEGER",
        T::Float32 => "FLOAT4",
        T::Float64 => "DOUBLE",
        T::Decimal { precision, scale } => return format!("DECIMAL_TEXT({precision},{scale})"),
        T::NumericText => "NUMERIC_TEXT",
        T::Text => "TEXT",
        T::Binary => "BLOB",
        T::Date => "DATE",
        T::Time => "TIME",
        T::Timestamp { utc: false } => "DATETIME",
        T::Timestamp { utc: true } => "TIMESTAMPTZ",
        T::Uuid => "UUID_TEXT",
        T::Json => "JSON_TEXT",
    }
    .into()
}

/// A parameter and the expression that turns it into a stored value.
fn bind(ty: &T, cell: &Cell) -> (String, Value) {
    let value = match cell {
        Cell::Null => Value::Null,
        Cell::Bool(v) => Value::Integer((*v).into()),
        Cell::Int(v) => Value::Integer(*v),
        Cell::Float(bits) => Value::Real(f64::from_bits(*bits)),
        Cell::Decimal(unscaled) => {
            let T::Decimal { scale, .. } = ty else { panic!("a decimal in {ty:?}") };
            Value::Text(decimal_text(unscaled, *scale as usize))
        }
        Cell::Text(v) => Value::Text(v.clone()),
        Cell::Bytes(v) if *ty == T::Uuid => {
            let hex: String = v.iter().map(|b| format!("{b:02x}")).collect();
            let parts = [&hex[..8], &hex[8..12], &hex[12..16], &hex[16..20], &hex[20..]];
            Value::Text(parts.join("-"))
        }
        Cell::Bytes(v) => Value::Blob(v.clone()),
    };
    // Whole seconds and the rest of them, for numbers below zero too.
    let seconds = "((?1 - ((?1 % 1000000) + 1000000) % 1000000) / 1000000)";
    let fraction = "printf('.%06d', ((?1 % 1000000) + 1000000) % 1000000)";
    let sql = match ty {
        _ if value == Value::Null => "?1".into(),
        T::Date => "date(?1 * 86400, 'unixepoch')".into(),
        T::Time => format!("time({seconds}, 'unixepoch') || {fraction}"),
        T::Timestamp { utc } => {
            let zone = if *utc { "+00:00" } else { "" };
            format!("datetime({seconds}, 'unixepoch') || {fraction} || '{zone}'")
        }
        _ => "?1".into(),
    };
    (sql, value)
}

fn decimal_text(unscaled: &str, scale: usize) -> String {
    let (sign, digits) = match unscaled.strip_prefix('-') {
        Some(digits) => ("-", digits),
        None => ("", unscaled),
    };
    let digits = format!("{digits:0>width$}", width = scale + 1);
    let (whole, fraction) = digits.split_at(digits.len() - scale);
    let dot = if fraction.is_empty() { "" } else { "." };
    format!("{sign}{whole}{dot}{fraction}")
}

fn insert(connection: &Connection, table: &TableDef, rows: &[Row]) -> rusqlite::Result<()> {
    for row in rows {
        let bound = table.schema.fields.iter().zip(row).map(|(f, c)| bind(&f.ty, c));
        let (values, params): (Vec<_>, Vec<_>) = bound.unzip();
        let values: Vec<_> = values
            .iter()
            .enumerate()
            .map(|(i, v)| v.replace("?1", &format!("?{}", i + 1)))
            .collect();
        let sql = format!("INSERT INTO {} VALUES ({})", quote(&table.name), values.join(", "));
        connection.prepare_cached(&sql)?.execute(params_from_iter(params))?;
    }
    Ok(())
}

fn delete(connection: &Connection, table: &TableDef, row: &Row) -> rusqlite::Result<()> {
    let mut condition = vec![];
    let mut params = vec![];
    for key in &table.key {
        let i = table.column(key).expect("a key column");
        let (value, param) = bind(&table.schema.fields[i].ty, &row[i]);
        params.push(param);
        let value = value.replace("?1", &format!("?{}", params.len()));
        condition.push(format!("{} = {value}", quote(key)));
    }
    let sql = format!("DELETE FROM {} WHERE {}", quote(&table.name), condition.join(" AND "));
    connection.execute(&sql, params_from_iter(params)).map(drop)
}

fn transaction(
    path: &Path,
    change: impl FnOnce(&Connection) -> rusqlite::Result<()>,
) -> Result<()> {
    let run = || {
        let connection = open(path)?;
        connection.execute_batch("BEGIN IMMEDIATE")?;
        change(&connection)?;
        connection.execute_batch("COMMIT")
    };
    run().map_err(failed)
}

struct File(PathBuf);

impl Sandbox for File {
    fn source_settings(&self) -> serde_json::Value {
        json!({ "path": self.0 })
    }
    fn sink_settings(&self) -> serde_json::Value {
        json!({ "path": self.0 })
    }

    fn seed(&self, table: &TableDef, rows: &[Row]) -> Result<()> {
        open(&self.0).and_then(|c| wal(&c)).map_err(failed)?;
        let column = |f: &Field| {
            let not_null = if f.nullable { "" } else { " NOT NULL" };
            // Not `INTEGER`, whose key column would be the row id and refuse all but integers.
            let ty = if f.ty == T::Int64 { "BIGINT".into() } else { declared(&f.ty) };
            format!("{} {ty}{not_null}", quote(&f.name))
        };
        let mut parts: Vec<_> = table.schema.fields.iter().map(column).collect();
        if !table.key.is_empty() {
            let key: Vec<_> = table.key.iter().map(|k| quote(k)).collect();
            parts.push(format!("PRIMARY KEY ({})", key.join(", ")));
        }
        let create = format!("CREATE TABLE {} ({})", quote(&table.name), parts.join(", "));
        transaction(&self.0, |connection| {
            connection.execute_batch(&create)?;
            insert(connection, table, rows)
        })
    }

    fn apply(&self, table: &TableDef, changes: &[Change]) -> Result<()> {
        transaction(&self.0, |connection| {
            for change in changes {
                match change {
                    Change::Insert(row) => insert(connection, table, std::slice::from_ref(row))?,
                    Change::Delete(row) => delete(connection, table, row)?,
                    Change::Update(row) | Change::Rekey { from: row, .. } => {
                        delete(connection, table, row)?;
                        let new = match change {
                            Change::Rekey { to, .. } => to,
                            _ => row,
                        };
                        insert(connection, table, std::slice::from_ref(new))?;
                    }
                }
            }
            Ok(())
        })
    }

    fn read_target(&self, table: &TableDef) -> Result<Option<Vec<Row>>> {
        if !self.0.exists() {
            return Ok(None);
        }
        let connection = open(&self.0).map_err(failed)?;
        let columns = || -> rusqlite::Result<Vec<(String, String)>> {
            connection
                .prepare("SELECT name, type FROM pragma_table_xinfo(?1)")?
                .query_map([&table.name], |r| Ok((r.get(0)?, r.get(1)?)))?
                .collect()
        };
        connection.execute_batch("BEGIN").map_err(failed)?;
        let columns = columns().map_err(failed)?;
        if columns.is_empty() {
            return Ok(None);
        }
        for field in &table.schema.fields {
            let Some(column) = columns.iter().find(|c| c.0 == field.name) else {
                return Err(Error::fatal(format!("the target lacks column {:?}", field.name)));
            };
            if column.1 != declared(&field.ty) {
                let why = format!("column {:?} is declared {}", field.name, column.1);
                return Err(Error::fatal(why));
            }
        }
        if columns.len() != table.schema.fields.len() {
            return Err(Error::fatal(format!("the target has other columns: {columns:?}")));
        }
        let select: Vec<_> = table.schema.fields.iter().map(shown).collect();
        let sql = format!("SELECT {} FROM {}", select.join(", "), quote(&table.name));
        let rows = || -> rusqlite::Result<Vec<Vec<Value>>> {
            connection
                .prepare(&sql)?
                .query_map([], |r| (0..select.len()).map(|i| r.get(i)).collect())?
                .collect()
        };
        let row = |row: Vec<Value>| {
            let cells = row.into_iter().zip(&table.schema.fields);
            cells.map(|(v, f)| cell(&f.ty, v)).collect::<Result<Row>>()
        };
        rows().map_err(failed)?.into_iter().map(row).collect::<Result<_>>().map(Some)
    }

    fn corrupt(&self, table: &TableDef) -> Result<Staged> {
        let sql = format!("INSERT INTO {} VALUES ('not a number', 'bad')", quote(&table.name));
        transaction(&self.0, |c| c.execute_batch(&sql))?;
        Ok(Staged::Done)
    }
    fn lose_position(&self, _table: &TableDef) -> Result<Staged> {
        Ok(Staged::Impossible("SQLite keeps no change log".into()))
    }
}

/// An expression that reads a column as the simplest value that says everything about it. Text
/// that is not written as expected comes out as null or as something else.
fn shown(field: &Field) -> String {
    let c = quote(&field.name);
    let micros = |text: &str| {
        format!(
            "unixepoch(substr({text}, 1, 19)) * 1000000 + CASE WHEN substr({text}, 20, 1) = '.' \
             THEN CAST(substr({text}, 21, 6) AS INTEGER) ELSE 0 END"
        )
    };
    match field.ty {
        T::Date => format!("unixepoch({c}) / 86400"),
        T::Time => micros(&format!("('1970-01-01 ' || {c})")),
        T::Timestamp { utc: false } => micros(&c),
        T::Timestamp { utc: true } => format!(
            "CASE WHEN substr({c}, -6) = '+00:00' THEN {} WHEN {c} IS NOT NULL THEN 'no zone' END",
            micros(&c)
        ),
        T::Uuid => format!("unhex(replace({c}, '-', ''))"),
        _ => c,
    }
}

fn cell(ty: &T, value: Value) -> Result<Cell> {
    Ok(match (ty, value) {
        (_, Value::Null) => Cell::Null,
        (T::Bool, Value::Integer(v @ (0 | 1))) => Cell::Bool(v == 1),
        (T::Int16 | T::Int32 | T::Int64 | T::Date | T::Time, Value::Integer(v)) => Cell::Int(v),
        (T::Timestamp { .. }, Value::Integer(v)) => Cell::Int(v),
        (T::Float32 | T::Float64, Value::Real(v)) => Cell::float(v),
        (T::Decimal { scale, .. }, Value::Text(v)) => {
            let fraction = v.split_once('.').map_or(0, |(_, f)| f.len());
            if fraction != *scale as usize {
                return Err(Error::fatal(format!("decimal {v} does not have scale {scale}")));
            }
            let unscaled: i128 = v.replace('.', "").parse().map_err(|_| Error::fatal("decimal"))?;
            Cell::decimal(unscaled)
        }
        (T::NumericText | T::Text | T::Json, Value::Text(v)) => Cell::Text(v),
        (T::Binary | T::Uuid, Value::Blob(v)) => Cell::Bytes(v),
        (_, other) => return Err(Error::fatal(format!("a {ty:?} column holds {other:?}"))),
    })
}

#[test]
fn conformance() {
    conformance::run(&Sqlite { wal: false }, &Options::default()).assert();
}

#[test]
fn conformance_with_a_write_ahead_log() {
    conformance::run(&Sqlite { wal: true }, &Options::default()).assert();
}
