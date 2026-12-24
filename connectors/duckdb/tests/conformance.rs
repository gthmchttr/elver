//! The whole conformance suite, with DuckDB prepared and read by DuckDB itself.

mod support;

use duckdb::types::Value;
use duckdb::Connection;
use elver_sdk::protocol::{ColumnType as T, Error, Result};
use elver_testkit::conformance::{self, Change, Harness, Options, Sandbox, Staged};
use elver_testkit::data::{Cell, Row, TableDef};
use serde_json::json;
use std::path::{Path, PathBuf};
use std::process::Command;

fn quote(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

struct DuckDb;

impl Harness for DuckDb {
    fn command(&self) -> Command {
        Command::new(env!("CARGO_BIN_EXE_elver-connector-duckdb"))
    }
    fn sandbox(&self, dir: &Path) -> Result<Box<dyn Sandbox>> {
        let path = dir.join("warehouse.db");
        support::write(&path, |_| Ok(())).map_err(failed)?;
        Ok(Box::new(File(path)))
    }
    fn reads_as(&self, ty: &T, value: &Cell) -> (T, Cell) {
        // DuckDB has no type for decimal numbers of any size, so a column of them is text.
        match ty {
            T::NumericText => (T::Text, value.clone()),
            _ => (ty.clone(), value.clone()),
        }
    }
}

fn failed(e: duckdb::Error) -> Error {
    Error::fatal(e.to_string())
}

/// What the column of each type is called in DuckDB.
fn duck(ty: &T) -> String {
    match ty {
        T::Bool => "BOOLEAN",
        T::Int16 => "SMALLINT",
        T::Int32 => "INTEGER",
        T::Int64 => "BIGINT",
        T::Float32 => "FLOAT",
        T::Float64 => "DOUBLE",
        T::Decimal { precision, scale } => return format!("DECIMAL({precision},{scale})"),
        T::NumericText | T::Text => "VARCHAR",
        T::Binary => "BLOB",
        T::Date => "DATE",
        T::Time => "TIME",
        T::Timestamp { utc: false } => "TIMESTAMP",
        T::Timestamp { utc: true } => "TIMESTAMP WITH TIME ZONE",
        T::Uuid => "UUID",
        T::Json => "JSON",
    }
    .into()
}

/// A parameter and the expression that turns it into a column's value.
fn bind(ty: &T, cell: &Cell) -> (String, Value) {
    let value = match cell {
        Cell::Null => Value::Null,
        Cell::Bool(v) => Value::Boolean(*v),
        Cell::Int(v) => Value::BigInt(*v),
        Cell::Float(bits) => Value::Double(f64::from_bits(*bits)),
        Cell::Decimal(unscaled) => {
            let T::Decimal { scale, .. } = ty else { panic!("a decimal in {ty:?}") };
            Value::Text(decimal_text(unscaled, *scale as usize))
        }
        Cell::Text(v) => Value::Text(v.clone()),
        Cell::Bytes(v) if *ty == T::Uuid => {
            Value::Text(v.iter().map(|b| format!("{b:02x}")).collect())
        }
        Cell::Bytes(v) => Value::Blob(v.clone()),
    };
    let sql = match ty {
        T::Date => "DATE '1970-01-01' + CAST(? AS INTEGER)".into(),
        T::Time => "CAST(make_timestamp(CAST(? AS BIGINT)) AS TIME)".into(),
        T::Timestamp { utc: false } => "make_timestamp(CAST(? AS BIGINT))".into(),
        T::Timestamp { utc: true } => "make_timestamptz(CAST(? AS BIGINT))".into(),
        _ => format!("CAST(? AS {})", duck(ty)),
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

fn insert(connection: &Connection, table: &TableDef, rows: &[Row]) -> support::Result<()> {
    for row in rows {
        let bound = table.schema.fields.iter().zip(row).map(|(f, c)| bind(&f.ty, c));
        let (values, params): (Vec<_>, Vec<_>) = bound.unzip();
        let sql = format!("INSERT INTO {} VALUES ({})", quote(&table.name), values.join(", "));
        connection.prepare_cached(&sql)?.execute(duckdb::params_from_iter(params))?;
    }
    Ok(())
}

fn delete(connection: &Connection, table: &TableDef, row: &Row) -> support::Result<()> {
    let mut condition = vec![];
    let mut params = vec![];
    for key in &table.key {
        let i = table.column(key).expect("a key column");
        let (value, param) = bind(&table.schema.fields[i].ty, &row[i]);
        condition.push(format!("{} = {value}", quote(key)));
        params.push(param);
    }
    let sql = format!("DELETE FROM {} WHERE {}", quote(&table.name), condition.join(" AND "));
    connection.execute(&sql, duckdb::params_from_iter(params)).map(drop)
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
        let column = |f: &elver_sdk::protocol::Field| {
            let not_null = if f.nullable { "" } else { " NOT NULL" };
            format!("{} {}{not_null}", quote(&f.name), duck(&f.ty))
        };
        let mut parts: Vec<_> = table.schema.fields.iter().map(column).collect();
        if !table.key.is_empty() {
            let key: Vec<_> = table.key.iter().map(|k| quote(k)).collect();
            parts.push(format!("PRIMARY KEY ({})", key.join(", ")));
        }
        let create = format!("CREATE TABLE {} ({})", quote(&table.name), parts.join(", "));
        support::write(&self.0, |connection| {
            connection.execute_batch(&create)?;
            insert(connection, table, rows)
        })
        .map_err(failed)
    }

    fn apply(&self, table: &TableDef, changes: &[Change]) -> Result<()> {
        support::write(&self.0, |connection| {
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
        .map_err(failed)
    }

    fn read_target(&self, table: &TableDef) -> Result<Option<Vec<Row>>> {
        let found = support::read(&self.0, |connection| {
            let sql = format!(
                "SELECT column_name, data_type FROM duckdb_columns() WHERE schema_name = 'main' \
                 AND table_name = '{}'",
                table.name
            );
            let columns = support::rows(connection, &sql)?;
            if columns.is_empty() {
                return Ok(None);
            }
            let select: Vec<_> = table.schema.fields.iter().map(shown).collect();
            let sql = format!("SELECT {} FROM {}", select.join(", "), quote(&table.name));
            // Missing columns fail here.
            let rows = if columns.len() == table.schema.fields.len() {
                support::rows(connection, &sql)?
            } else {
                vec![]
            };
            Ok(Some((columns, rows)))
        })
        .map_err(failed)?;
        let Some((columns, rows)) = found else { return Ok(None) };
        for field in &table.schema.fields {
            let name = Value::Text(field.name.clone());
            let Some(column) = columns.iter().find(|c| c[0] == name) else {
                return Err(Error::fatal(format!("the target lacks column {:?}", field.name)));
            };
            let expected = Value::Text(duck(&field.ty));
            if column[1] != expected {
                let why = format!("column {:?} is {:?}, not {expected:?}", field.name, column[1]);
                return Err(Error::fatal(why));
            }
        }
        if columns.len() != table.schema.fields.len() {
            return Err(Error::fatal(format!("the target has other columns: {columns:?}")));
        }
        let row = |row: Vec<Value>| {
            let cells = row.into_iter().zip(&table.schema.fields);
            cells.map(|(v, f)| cell(&f.ty, v)).collect::<Result<Row>>()
        };
        rows.into_iter().map(row).collect::<Result<_>>().map(Some)
    }

    fn corrupt(&self, _table: &TableDef) -> Result<Staged> {
        Ok(Staged::Impossible("DuckDB checks every value against its column's type".into()))
    }
    fn lose_position(&self, _table: &TableDef) -> Result<Staged> {
        Ok(Staged::Impossible("DuckDB keeps no change log".into()))
    }
}

/// An expression that reads a column as the simplest value that says everything about it.
fn shown(field: &elver_sdk::protocol::Field) -> String {
    let name = quote(&field.name);
    match field.ty {
        T::Int16 | T::Int32 | T::Int64 => format!("CAST({name} AS BIGINT)"),
        T::Float32 | T::Float64 => format!("CAST({name} AS DOUBLE)"),
        T::Decimal { .. } | T::Json => format!("CAST({name} AS VARCHAR)"),
        T::Date => format!("CAST(date_diff('day', DATE '1970-01-01', {name}) AS BIGINT)"),
        T::Time | T::Timestamp { .. } => format!("epoch_us({name})"),
        T::Uuid => format!("unhex(replace(CAST({name} AS VARCHAR), '-', ''))"),
        _ => name,
    }
}

fn cell(ty: &T, value: Value) -> Result<Cell> {
    Ok(match (ty, value) {
        (_, Value::Null) => Cell::Null,
        (_, Value::Boolean(v)) => Cell::Bool(v),
        (_, Value::BigInt(v)) => Cell::Int(v),
        (_, Value::Double(v)) => Cell::float(v),
        (T::Decimal { scale, .. }, Value::Text(v)) => {
            let fraction = v.split_once('.').map_or(0, |(_, f)| f.len());
            if fraction != *scale as usize {
                return Err(Error::fatal(format!("decimal {v} does not have scale {scale}")));
            }
            let unscaled: i128 = v.replace('.', "").parse().map_err(|_| Error::fatal("decimal"))?;
            Cell::decimal(unscaled)
        }
        (_, Value::Text(v)) => Cell::Text(v),
        (_, Value::Blob(v)) => Cell::Bytes(v),
        (_, other) => return Err(Error::fatal(format!("unexpected value {other:?}"))),
    })
}

#[test]
fn conformance() {
    conformance::run(&DuckDb, &Options::default()).assert();
}
