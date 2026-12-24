//! DuckDB used directly, so that no test lets the connector grade itself.

use duckdb::types::Value;
use duckdb::{AccessMode, Config, Connection};
use std::path::{Path, PathBuf};

pub type Result<T> = duckdb::Result<T>;

fn config(mode: AccessMode) -> Result<Config> {
    Config::default().access_mode(mode)?.threads(1)
}

fn open(path: &Path, mode: AccessMode) -> Result<Connection> {
    let connection = Connection::open_with_flags(path, config(mode)?)?;
    connection.execute_batch("SET TimeZone = 'UTC'")?;
    Ok(connection)
}

fn held(e: &duckdb::Error) -> bool {
    e.to_string().contains("Could not set lock")
}

fn beside(path: &Path, suffix: &str) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(suffix);
    name.into()
}

/// Copies the file and its log as they are on disk, or fails if either changed meanwhile.
fn snapshot(path: &Path) -> std::io::Result<PathBuf> {
    let copy = beside(path, ".copy");
    let wal = beside(path, ".wal");
    let state = || {
        let of = |p: &Path| std::fs::metadata(p).ok().map(|m| (m.len(), m.modified().ok()));
        (of(path), of(&wal))
    };
    let before = state();
    std::fs::copy(path, &copy)?;
    let copied_wal = beside(&copy, ".wal");
    let _ = std::fs::remove_file(&copied_wal);
    if before.1.is_some() {
        std::fs::copy(&wal, &copied_wal)?;
    }
    if state() != before {
        return Err(std::io::Error::other("the database is being written"));
    }
    Ok(copy)
}

/// What the file holds. DuckDB lets no one else open a file that a writer holds, so then a copy
/// taken while it is not writing is read instead: what anyone would find if the writer died now.
pub fn read<T>(path: &Path, look: impl Fn(&Connection) -> Result<T>) -> Result<T> {
    match open(path, AccessMode::ReadOnly) {
        Err(e) if held(&e) => {
            let copy =
                snapshot(path).map_err(|e| duckdb::Error::InvalidParameterName(e.to_string()))?;
            look(&open(&copy, AccessMode::ReadWrite)?)
        }
        opened => look(&opened?),
    }
}

/// Changes the file in one transaction. While a reader holds it nobody may write it, so then a
/// changed copy takes its place, as when a pipeline publishes a new file under a reader.
pub fn write(path: &Path, change: impl Fn(&Connection) -> Result<()>) -> Result<()> {
    let run = |connection: Connection| -> Result<()> {
        connection.execute_batch("BEGIN")?;
        change(&connection)?;
        connection.execute_batch("COMMIT; CHECKPOINT")?;
        connection.close().map_err(|e| e.1)
    };
    match open(path, AccessMode::ReadWrite) {
        Err(e) if held(&e) => {
            let io = |e: std::io::Error| duckdb::Error::InvalidParameterName(e.to_string());
            let copy = snapshot(path).map_err(io)?;
            run(open(&copy, AccessMode::ReadWrite)?)?;
            std::fs::rename(&copy, path).map_err(io)?;
            let _ = std::fs::remove_file(beside(path, ".wal"));
            Ok(())
        }
        opened => run(opened?),
    }
}

/// Every row of a query, one value per column.
pub fn rows(connection: &Connection, sql: &str) -> Result<Vec<Vec<Value>>> {
    let mut statement = connection.prepare(sql)?;
    let mut rows = statement.query([])?;
    let mut all = vec![];
    while let Some(row) = rows.next()? {
        let columns = row.as_ref().column_count();
        all.push((0..columns).map(|i| row.get(i)).collect::<Result<Vec<_>>>()?);
    }
    Ok(all)
}

pub fn quote(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}
