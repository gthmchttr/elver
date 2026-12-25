//! Opening a database file, and what its errors mean.

use duckdb::{AccessMode, Config, Connection};
use elver_sdk::{Error, ErrorClass, Result};
use serde_json::Value;
use std::path::{Path, PathBuf};

/// The name a file is attached under if its own would be mistaken for a schema.
const ALIAS: &str = "_elver_db";

#[derive(Debug, Clone)]
pub struct Settings {
    pub path: PathBuf,
    memory_limit: Option<String>,
    threads: Option<i64>,
}

impl Settings {
    pub fn new(config: &Value) -> Result<Self> {
        let text = |name: &str| config[name].as_str().map(String::from);
        let path = text("path").unwrap_or_default();
        if path.is_empty() || path.starts_with(':') {
            return Err(Error::config("path must name a database file"));
        }
        let threads = config["threads"].as_i64();
        if threads.is_some_and(|t| t < 1) {
            return Err(Error::config("threads must be at least 1"));
        }
        Ok(Self { path: path.into(), memory_limit: text("memory_limit"), threads })
    }

    fn config(&self, mode: AccessMode) -> Result<Config> {
        let build = || -> duckdb::Result<Config> {
            let mut config = Config::default()
                .access_mode(mode)?
                // Rows are never relied on to keep their order, and DuckDB is faster without.
                .with("preserve_insertion_order", "false")?
                // Nothing is ever downloaded behind the user's back.
                .with("autoinstall_known_extensions", "false")?;
            if let Some(limit) = &self.memory_limit {
                config = config.max_memory(limit)?;
            }
            if let Some(threads) = self.threads {
                config = config.threads(threads)?;
            }
            Ok(config)
        };
        // Only the two settings come from the user; the rest cannot fail.
        build().map_err(|e| Error::config(format!("memory_limit must be a size such as 4GB: {e}")))
    }
}

/// An open database file. While it is open for writing no other process can open it, and while it
/// is open for reading no other process can change it.
pub struct Db {
    /// What `current_database()` answers, which every catalog query filters on.
    pub catalog: String,
    first: Connection,
    /// Run on each new connection.
    setup: String,
}

impl Db {
    /// `schemas` are names that will be used as schema names, besides those in the file.
    pub fn open(settings: &Settings, write: bool, schemas: &[&str]) -> Result<Self> {
        let path = &settings.path;
        let context = |e: Error| e.context(format!("database {}", path.display()));
        if !write && !path.exists() {
            return Err(context(Error::config("there is no such file")));
        }
        let mode = || match write {
            true => AccessMode::ReadWrite,
            false => AccessMode::ReadOnly,
        };
        let first = Connection::open_with_flags(path, settings.config(mode())?)
            .map_err(|e| context(failed(e)))?;
        let mut db = Self { catalog: String::new(), first, setup: String::new() };
        db.prepare_session().map_err(context)?;

        // `name.table` is ambiguous if the file and a schema are both called `name`.
        let clash = schemas.iter().any(|s| s.eq_ignore_ascii_case(&db.catalog))
            || db.has_schema_named_like_catalog().map_err(context)?;
        if clash {
            drop(db);
            db = Self::attach(settings, path, write).map_err(context)?;
        }
        Ok(db)
    }

    fn attach(settings: &Settings, path: &Path, write: bool) -> Result<Self> {
        let config = settings.config(AccessMode::ReadWrite)?;
        let first = Connection::open_in_memory_with_flags(config).map_err(failed)?;
        let path = path.to_str().ok_or_else(|| Error::config("the path is not UTF-8"))?;
        let read_only = if write { "" } else { " (READ_ONLY)" };
        let attach = format!("ATTACH {} AS {ALIAS}{read_only}", literal(path));
        first.execute_batch(&attach).map_err(failed)?;
        let mut db = Self { catalog: String::new(), first, setup: format!("USE {ALIAS};") };
        db.prepare_session()?;
        Ok(db)
    }

    fn prepare_session(&mut self) -> Result<()> {
        // Timestamps with a zone are then exported as instants in UTC.
        self.first.execute_batch("SET GLOBAL TimeZone = 'UTC'").map_err(failed)?;
        self.first.execute_batch(&self.setup).map_err(failed)?;
        let name = self.first.query_row("SELECT current_database()", [], |r| r.get(0));
        self.catalog = name.map_err(failed)?;
        Ok(())
    }

    fn has_schema_named_like_catalog(&self) -> Result<bool> {
        let sql = "SELECT count(*) FROM duckdb_schemas() \
                   WHERE database_name = $1 AND lower(schema_name) = lower($1)";
        let count: i64 =
            self.first.query_row(sql, [&self.catalog], |r| r.get(0)).map_err(failed)?;
        Ok(count > 0)
    }

    /// Another connection to the same open database.
    pub fn connect(&self) -> Result<Connection> {
        let connection = self.first.try_clone().map_err(failed)?;
        connection.execute_batch(&self.setup).map_err(failed)?;
        Ok(connection)
    }
}

/// A string as written in SQL.
pub fn literal(text: &str) -> String {
    format!("'{}'", text.replace('\'', "''"))
}

/// Every column of every row, as text.
pub fn query(
    connection: &Connection,
    sql: &str,
    params: &[&str],
) -> Result<Vec<Vec<Option<String>>>> {
    let run = || -> duckdb::Result<_> {
        let mut statement = connection.prepare(sql)?;
        let mut rows = statement.query(duckdb::params_from_iter(params))?;
        let mut all = vec![];
        while let Some(row) = rows.next()? {
            let columns = row.as_ref().column_count();
            all.push((0..columns).map(|i| row.get(i)).collect::<duckdb::Result<Vec<_>>>()?);
        }
        Ok(all)
    };
    run().map_err(failed)
}

/// DuckDB reports what kind of error it is only in the message.
pub fn failed(e: duckdb::Error) -> Error {
    let message = match e {
        duckdb::Error::DuckDBFailure(_, Some(message)) => message,
        other => other.to_string(),
    };
    explain(message)
}

fn explain(message: String) -> Error {
    use ErrorClass::{BadData, Cancelled, Config, Fatal, Transient};
    let has = |what: &str| message.contains(what);
    let (class, advice) = if has("Could not set lock on file") || has("Conflicting lock") {
        (Transient, "another process has the database open; close it there or try again later: ")
    } else if has("No space left on device") || has("Disk quota exceeded") {
        (Fatal, "the disk is full; free some space and run again: ")
    } else if has("Out of Memory") {
        (Fatal, "DuckDB ran out of memory or temporary space; raise memory_limit: ")
    } else if has("INTERRUPT") {
        (Cancelled, "")
    } else if has("Constraint Error") || has("Conversion Error") || has("Out of Range Error") {
        (BadData, "")
    } else if has("Conflict on") || has("write-write conflict") {
        (Transient, "")
    } else if has("is not a valid DuckDB database") || has("Cannot open database") {
        (Config, "")
    } else {
        (Fatal, "")
    };
    let message = if class == BadData { without_values(&message) } else { message };
    Error::new(class, format!("{advice}{message}"))
}

/// Errors end up in logs, where the user's data has no place. DuckDB shows values in quotes or as
/// bare numbers, and may repeat a part of the statement.
fn without_values(message: &str) -> String {
    let message = message.split("\n\nLINE ").next().unwrap_or_default();
    // `duplicate key "id: 1, b: x"`: only the first name is certain, as values may hold anything.
    let (from, to) = match (message.find(['"', '\'']), message.rfind(['"', '\''])) {
        (Some(from), Some(to)) if from < to => (from, to),
        _ => return without_numbers(message),
    };
    let name = message[from + 1..to].split_once(": ").map(|(name, _)| name);
    let shown = match name.filter(|_| message[..from].ends_with("key ")) {
        Some(name) => format!("\"{name}: ...\""),
        None => "...".into(),
    };
    let (before, after) = (without_numbers(&message[..from]), without_numbers(&message[to + 1..]));
    format!("{before}{shown}{after}")
}

fn without_numbers(text: &str) -> String {
    let word = |w: &str| {
        let number = w.trim_start_matches(['(', '-', '+', '.']);
        if number.starts_with(|c: char| c.is_ascii_digit()) { "..." } else { w }.to_string()
    };
    text.split(' ').map(word).collect::<Vec<_>>().join(" ")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn errors_are_classed_by_what_the_user_can_do() {
        let class = |m: &str| explain(m.into()).class;
        let held = "IO Error: Could not set lock on file \"a.db\": Conflicting lock is held";
        assert_eq!(class(held), ErrorClass::Transient);
        let full = explain("IO Error: Could not write file: No space left on device".into());
        assert_eq!(full.class, ErrorClass::Fatal);
        assert!(full.message.starts_with("the disk is full"));
        assert_eq!(class("Constraint Error: NOT NULL"), ErrorClass::BadData);
    }

    #[test]
    fn errors_name_columns_but_never_show_values() {
        let c = Connection::open_in_memory().unwrap();
        let tables =
            "CREATE TABLE t (id INTEGER PRIMARY KEY, v VARCHAR NOT NULL, d DECIMAL(4,2)); \
             CREATE TABLE two (a INTEGER, b VARCHAR, PRIMARY KEY (a, b)); \
             CREATE TABLE child (id INTEGER REFERENCES t (id)); \
             CREATE TABLE small (n INTEGER CHECK (n < 10)); \
             CREATE TABLE text (v VARCHAR); INSERT INTO text VALUES ('it''s 70707'); \
             INSERT INTO t VALUES (70707, 'x', 1); INSERT INTO two VALUES (1, 'x, y: 70707')";
        c.execute_batch(tables).unwrap();
        for (sql, says) in [
            ("INSERT INTO t VALUES (70707, 'y', 1)", "key \"id: ...\""),
            ("INSERT INTO two VALUES (1, 'x, y: 70707')", "key \"a: ...\""),
            ("INSERT INTO child VALUES (170707)", "key \"id: ...\""),
            ("INSERT INTO t VALUES (1, NULL, 1)", "t.v"),
            ("INSERT INTO small VALUES (70707)", "CHECK"),
            ("INSERT INTO t SELECT v::INTEGER, v, 1 FROM text", "INT32"),
            ("INSERT INTO t SELECT 1, 'x', id FROM t", "DECIMAL(4,2)"),
            ("SELECT CAST(id AS TINYINT) FROM t", "INT8"),
            ("SELECT CAST(v AS DATE) FROM text", "date"),
            ("SELECT id * 7070770707707070::BIGINT * 1000 FROM t", "INT64"),
        ] {
            let e = failed(c.execute_batch(sql).unwrap_err());
            assert_eq!(e.class, ErrorClass::BadData, "{e}");
            assert!(e.message.contains(says), "{sql}: {e}");
            assert!(!e.message.contains("707") && !e.message.contains("it's"), "{sql}: {e}");
        }
    }
}
