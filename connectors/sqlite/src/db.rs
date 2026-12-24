//! Opening a database file, the SQL functions every connection has, and what errors mean.

use crate::types::{self, Form};
use elver_sdk::protocol::ColumnType as T;
use elver_sdk::{Error, ErrorClass, Result};
use rusqlite::ffi;
use rusqlite::functions::FunctionFlags;
use rusqlite::types::ValueRef;
use rusqlite::{Connection, OpenFlags};
use serde_json::Value;
use std::path::PathBuf;
use std::time::Duration;

/// Orders exact decimal text by the number it stands for.
pub const DECIMAL_ORDER: &str = "ELVER_DECIMAL";

#[derive(Debug, Clone)]
pub struct Settings {
    pub path: PathBuf,
    pub busy_timeout: Duration,
}

impl Settings {
    pub fn new(config: &Value) -> Result<Self> {
        let path = config["path"].as_str().unwrap_or_default();
        // These name databases that are not files, and would be gone with the process.
        if path.is_empty() || path.starts_with(':') || path.starts_with("file:") {
            return Err(Error::config("path must name a database file"));
        }
        let seconds = config["busy_timeout"].as_i64().unwrap_or(10);
        let seconds = u64::try_from(seconds)
            .map_err(|_| Error::config("busy_timeout must not be negative"))?;
        Ok(Self { path: path.into(), busy_timeout: Duration::from_secs(seconds) })
    }

    pub fn context(&self, e: Error) -> Error {
        e.context(format!("database {}", self.path.display()))
    }

    /// A connection to a file that must exist, unless `create`. The journal mode is never changed.
    pub fn open(&self, create: bool) -> Result<Connection> {
        if !create && !self.path.exists() {
            return Err(self.context(Error::config("there is no such file")));
        }
        // Read-write where the file allows it, so that the log of a crashed writer can be
        // recovered. Sources forbid themselves to change anything with `query_only`.
        let mut flags = OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX;
        if create {
            flags |= OpenFlags::SQLITE_OPEN_CREATE;
        }
        let open = || -> rusqlite::Result<Connection> {
            let connection = Connection::open_with_flags(&self.path, flags)?;
            connection.busy_timeout(self.busy_timeout)?;
            register(&connection)?;
            Ok(connection)
        };
        open().map_err(|e| self.context(failed(e)))
    }
}

fn register(connection: &Connection) -> rusqlite::Result<()> {
    let flags = FunctionFlags::SQLITE_UTF8 | FunctionFlags::SQLITE_DETERMINISTIC;
    connection.create_collation(DECIMAL_ORDER, types::decimal_order)?;
    connection.create_scalar_function("elver_micros", 2, flags, |c| {
        let value = c.get_raw(0);
        let form = Form::from_code(c.get(1)?);
        match (value, form) {
            (ValueRef::Null, _) => Ok(None),
            (value, Some(form)) => match types::micros(value, form) {
                Some(micros) => Ok(Some(micros)),
                None => Err(user_error("elver: a value is not a time of the column's type")),
            },
            _ => Err(user_error("elver: unknown time form")),
        }
    })?;
    let check = |name: &str, test: fn(ValueRef) -> bool| {
        connection.create_scalar_function(name, 1, flags, move |c| {
            Ok(matches!(c.get_raw(0), ValueRef::Null) || test(c.get_raw(0)))
        })
    };
    connection.create_scalar_function("elver_rescale", 2, flags, |c| {
        let scale: i64 = c.get(1)?;
        Ok(types::canonical(c.get_raw(0), &T::Decimal { precision: 38, scale: scale as i8 }))
    })?;
    connection.create_scalar_function("elver_canonical", 2, flags, |c| {
        let declared: String = c.get(1)?;
        let ty = types::of(&declared).unwrap_or(T::Text);
        Ok(types::canonical(c.get_raw(0), &ty))
    })?;
    check("elver_is_date", |v| v.as_str().is_ok_and(|s| types::parse_date(s).is_some()))?;
    check("elver_is_decimal", |v| match v {
        ValueRef::Integer(_) => true,
        ValueRef::Text(_) => v.as_str().is_ok_and(types::is_decimal),
        _ => false,
    })?;
    check("elver_keeps_number", |v| v.as_str().map_or(true, types::number_keeps))?;
    check("elver_keeps_text", |v| v.as_str().map_or(true, types::text_keeps))?;
    Ok(())
}

fn user_error(message: &str) -> rusqlite::Error {
    rusqlite::Error::UserFunctionError(message.into())
}

/// Every column of every row, as text.
pub fn query(
    connection: &Connection,
    sql: &str,
    params: &[&str],
) -> Result<Vec<Vec<Option<String>>>> {
    let run = || -> rusqlite::Result<_> {
        let mut statement = connection.prepare(sql)?;
        let columns = statement.column_count();
        let mut rows = statement.query(rusqlite::params_from_iter(params))?;
        let mut all = vec![];
        while let Some(row) = rows.next()? {
            let text = |i| {
                Ok(match row.get_ref(i)? {
                    ValueRef::Null => None,
                    ValueRef::Integer(v) => Some(v.to_string()),
                    ValueRef::Real(v) => Some(v.to_string()),
                    ValueRef::Text(v) | ValueRef::Blob(v) => {
                        Some(String::from_utf8_lossy(v).into_owned())
                    }
                })
            };
            all.push((0..columns).map(text).collect::<rusqlite::Result<Vec<_>>>()?);
        }
        Ok(all)
    };
    run().map_err(failed)
}

pub fn failed(e: rusqlite::Error) -> Error {
    use ffi::ErrorCode as C;
    use ErrorClass::{BadData, Cancelled, Config, Fatal, Schema, Transient};
    let code = e.sqlite_error_code();
    let message = e.to_string();
    let (class, advice) = match code {
        Some(C::DatabaseBusy | C::DatabaseLocked | C::FileLockingProtocolFailed) => (
            Transient,
            "another program is using the database; close it there or try again later: ",
        ),
        Some(C::SchemaChanged) => (Transient, ""),
        Some(C::ConstraintViolation | C::TypeMismatch | C::TooBig) => (BadData, ""),
        Some(C::DiskFull) => (Fatal, "the disk is full; free some space and run again: "),
        Some(C::OutOfMemory) => (Fatal, "SQLite ran out of memory: "),
        Some(C::OperationInterrupted) => (Cancelled, ""),
        Some(C::NotADatabase) => (Config, "the file is not a SQLite database: "),
        Some(C::DatabaseCorrupt) => (Fatal, "the database is damaged: "),
        Some(
            C::CannotOpen | C::PermissionDenied | C::ReadOnly | C::AuthorizationForStatementDenied,
        ) => (Config, "check that the file and its directory can be read and written: "),
        _ if message.contains("no such column") || message.contains("no such table") => {
            (Schema, "")
        }
        _ if message.contains("no such collation") || message.contains("no such function") => (
            Schema,
            "the database uses a collation or function that only your own program defines: ",
        ),
        _ => (Fatal, ""),
    };
    Error::new(class, format!("{advice}{message}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn errors_are_classed_by_what_the_user_can_do() {
        let class =
            |code| failed(rusqlite::Error::SqliteFailure(ffi::Error::new(code), None)).class;
        assert_eq!(class(ffi::SQLITE_BUSY), ErrorClass::Transient);
        assert_eq!(class(ffi::SQLITE_CONSTRAINT), ErrorClass::BadData);
        assert_eq!(class(ffi::SQLITE_NOTADB), ErrorClass::Config);
        assert_eq!(class(ffi::SQLITE_FULL), ErrorClass::Fatal);
    }
}
