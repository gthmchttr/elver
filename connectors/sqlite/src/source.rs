//! The source. Every partition is read by a connection of its own, and all of them, together with
//! the one that answers questions, hold a read transaction on the same version of the database
//! from the moment the read is opened. See [`connections`].

use crate::db::{self, Settings, DECIMAL_ORDER};
use crate::types::{self, Form};
use elver_sdk::arrow::datatypes::SchemaRef;
use elver_sdk::protocol::{
    Bound, ColumnType as T, CursorBounds, CursorValue, Field, OpenSpec, Partition, ReadMode,
    ReadSpec, Schema, StreamId, StreamInfo, StreamPlan, Window,
};
use elver_sdk::reject::json_object;
use elver_sdk::rows::{is_json, Column as Builder};
use elver_sdk::sql::{condition, not_own, quote, Cursor, Where};
use elver_sdk::{
    ByStream, Cancel, Config, Error, ErrorClass, LaneWriter, Raw, Reject, Result, Snapshot, Source,
};
use rusqlite::config::DbConfig;
use rusqlite::types::{Value as Sql, ValueRef};
use rusqlite::Connection;
use serde_json::{json, Value};
use std::collections::{HashMap, VecDeque};
use std::sync::{Condvar, Mutex};
use std::time::{Duration, Instant};

/// Columns looked at in one query, to stay under SQLite's limit of 2000.
const SNIFFED_TOGETHER: usize = 300;
/// Every integer up to here is exact as a floating point number.
const EXACT: i64 = 1 << 53;

pub struct SqliteSource {
    settings: Settings,
    types: ByStream<Types>,
    filters: ByStream<Option<Where>>,
    readers: u32,
}

/// By lower-case `table.column`, or `column` for every table that has it.
type Types = HashMap<String, (T, Form)>;

fn id(table: &str) -> StreamId {
    StreamId { namespace: None, name: table.into() }
}

/// A table or view as it is in the file.
struct Relation {
    name: String,
    columns: Vec<Column>,
    key: Vec<String>,
    /// A name for the row id that no column has taken. Views and `WITHOUT ROWID` tables have none.
    rowid: Option<&'static str>,
    filter: Option<Where>,
}

struct Column {
    name: String,
    declared: String,
    ty: T,
    form: Form,
    nullable: bool,
}

impl SqliteSource {
    pub fn new(config: &Config, readers: u32) -> Result<Self> {
        let settings = Settings::new(config.all()?)?;
        let (types, filters) = (config.each(Self::types)?, config.each(Where::read)?);
        Ok(Self { settings, types, filters, readers })
    }

    fn types(config: &Value) -> Result<Types> {
        let mut types = HashMap::new();
        let given = match &config["types"] {
            Value::Null => None,
            Value::Object(given) => Some(given),
            _ => {
                return Err(Error::config(
                    "types must map \"column\" or \"table.column\" to a type",
                ))
            }
        };
        for (column, ty) in given.into_iter().flatten() {
            let named = types::named(ty.as_str().unwrap_or_default()).map_err(|e| {
                Error::config(format!(
                    "types: {column:?} has an unknown type; {}; for times stored as numbers there \
                     are also unix_seconds, unix_millis, unix_micros and julian_day",
                    e.message
                ))
            })?;
            types.insert(column.to_ascii_lowercase(), named);
        }
        Ok(types)
    }

    fn open_read(&self) -> Result<Connection> {
        let connection = self.settings.open(false)?;
        // Whatever happens, a source changes nothing.
        connection.execute_batch("PRAGMA query_only = ON").map_err(db::failed)?;
        Ok(connection)
    }
}

/// `count` connections that are all inside a read transaction on the same version of the database.
///
/// Separate connections do not share one: a commit between two of them would show in one and not the
/// other. So a further connection asks `PRAGMA data_version` before and after they start reading,
/// which changes if anyone committed in between, and if so all of them start again. Without a
/// write-ahead log their shared locks then keep everyone from committing until the read is over;
/// with one, writers carry on and these connections keep seeing the old version. Nothing about the
/// database is changed either way.
fn connections(source: &SqliteSource, count: usize, cancel: &Cancel) -> Result<Vec<Connection>> {
    let context = |e| source.settings.context(db::failed(e));
    let monitor = source.open_read()?;
    let all = (0..count).map(|_| source.open_read()).collect::<Result<Vec<_>>>()?;
    // Waiting inside an attempt would deadlock with a writer that waits for the ones already in.
    for connection in all.iter().chain([&monitor]) {
        connection.busy_timeout(Duration::ZERO).map_err(context)?;
    }
    let version = || monitor.query_row("PRAGMA data_version", [], |r| r.get::<_, i64>(0));
    let deadline = Instant::now() + source.settings.busy_timeout;
    let mut wait = Duration::from_micros(100);
    loop {
        cancel.check()?;
        let attempt = || -> rusqlite::Result<bool> {
            let before = version()?;
            for connection in &all {
                connection.execute_batch("BEGIN")?;
                // The transaction only starts to see a version when it first reads.
                connection.query_row("SELECT count(*) FROM sqlite_schema", [], |_| Ok(()))?;
            }
            Ok(version()? == before)
        };
        let failed = match attempt() {
            Ok(true) => break,
            Ok(false) => None,
            Err(e) => Some(db::failed(e)),
        };
        for connection in all.iter().filter(|c| !c.is_autocommit()) {
            connection.execute_batch("ROLLBACK").map_err(context)?;
        }
        match failed {
            Some(e) if e.class != ErrorClass::Transient => {
                return Err(source.settings.context(e));
            }
            failed if Instant::now() >= deadline => {
                let why = "other programs never stopped changing it long enough to start reading";
                let e = failed.unwrap_or_else(|| Error::new(ErrorClass::Transient, why));
                return Err(source.settings.context(e));
            }
            _ => std::thread::sleep(wait),
        }
        wait = (wait * 2).min(Duration::from_millis(50));
    }
    for connection in &all {
        connection.busy_timeout(source.settings.busy_timeout).map_err(context)?;
    }
    Ok(all)
}

/// Every table and view that is the user's own.
fn relations(connection: &Connection) -> Result<Vec<String>> {
    let sql = format!(
        "SELECT name FROM pragma_table_list WHERE schema = 'main' AND type <> 'shadow' \
         AND name NOT LIKE 'sqlite\\_%' ESCAPE '\\' AND {} ORDER BY name",
        not_own("lower(name)")
    );
    Ok(db::query(connection, &sql, &[])?.into_iter().flatten().flatten().collect())
}

fn missing(name: &str) -> Error {
    Error::config(format!("there is no table or view {}", quote(name)))
}

impl SqliteSource {
    fn describe(&self, connection: &Connection, name: &str) -> Result<Relation> {
        let found = "SELECT name, type, wr FROM pragma_table_list WHERE schema = 'main' \
                     AND lower(name) = lower($1)";
        let found = db::query(connection, found, &[name])?;
        let Some([Some(name), Some(kind), Some(without_rowid)]) = found.first().map(|r| &r[..])
        else {
            return Err(missing(name));
        };
        let columns = "SELECT name, type, \"notnull\", pk FROM pragma_table_xinfo($1, 'main') \
                       WHERE hidden <> 1 ORDER BY cid";
        let rows = db::query(connection, columns, &[name])?;
        let text = |row: &[Option<String>], i: usize| row[i].clone().unwrap_or_default();

        let mut key: Vec<(i64, String)> = vec![];
        for row in &rows {
            let place: i64 = text(row, 3).parse().unwrap_or(0);
            if place > 0 {
                key.push((place, text(row, 0)));
            }
        }
        key.sort();
        let key: Vec<String> = key.into_iter().map(|k| k.1).collect();
        let has_rowid = kind == "table" && without_rowid == "0";
        // `INTEGER PRIMARY KEY` is the row id itself, which is never null.
        let index = "SELECT name FROM pragma_index_list($1) WHERE origin = 'pk'";
        let is_rowid =
            has_rowid && key.len() == 1 && db::query(connection, index, &[name])?.is_empty();

        let set = self.types.of(&id(name))?;
        let mut columns = vec![];
        let mut unknown = vec![];
        for row in &rows {
            let (column, declared) = (text(row, 0), text(row, 1));
            let full = format!("{name}.{column}").to_ascii_lowercase();
            let overridden = set.get(&full).or_else(|| set.get(&column.to_ascii_lowercase()));
            let (ty, form) = match overridden {
                Some((ty, form)) => (ty.clone(), *form),
                None => {
                    let ty = types::of(&declared).unwrap_or_else(|| {
                        unknown.push(columns.len());
                        T::Text
                    });
                    let form = Form::of(&ty);
                    (ty, form)
                }
            };
            let alias = is_rowid && key[0] == column && declared.eq_ignore_ascii_case("integer");
            // A view cannot promise anything.
            let nullable = kind == "view" || !(alias || text(row, 2) == "1");
            columns.push(Column { name: column, declared, ty, form, nullable });
        }
        let filter = self.filters.of(&id(name))?.clone();
        if let Some(filter) = &filter {
            check(connection, name, filter)?;
        }
        let names: Vec<&str> = unknown.iter().map(|&i| columns[i].name.as_str()).collect();
        let types = sniff(connection, name, &names, filter.as_ref())?;
        // A table with no rows at all gives no evidence for an undeclared column:
        // guessing text now would make a later load of numbers fail against a
        // target made from the guess. Rows that are all null still guess text.
        let empty = types.iter().any(Option::is_none) && {
            let narrowed =
                filter.as_ref().map_or_else(String::new, |f| format!(" WHERE {}", f.sql()));
            let sql = format!("SELECT EXISTS (SELECT 1 FROM {}{narrowed})", quote(name));
            db::query(connection, &sql, &[])?.first().is_some_and(|r| r[0].as_deref() == Some("0"))
        };
        for (i, ty) in unknown.into_iter().zip(types) {
            columns[i].ty = match ty {
                Some(ty) => ty,
                None if empty => {
                    let why = format!(
                        "column {:?} of {} has no declared type and the table has no rows, \
                         so its type is not known; give it one, as in types: {{{}: text}}",
                        columns[i].name,
                        quote(name),
                        columns[i].name
                    );
                    return Err(Error::new(ErrorClass::Schema, why));
                }
                None => T::Text,
            };
        }

        let taken = |n: &str| columns.iter().any(|c| c.name.eq_ignore_ascii_case(n));
        let rowid = ["rowid", "_rowid_", "oid"].into_iter().find(|n| !taken(n));
        let (name, rowid) = (name.clone(), rowid.filter(|_| has_rowid));
        Ok(Relation { name, columns, key, rowid, filter })
    }
}

/// The types of columns whose declaration says nothing, from the values they hold.
/// Only rows a filter leaves count, as those are the rows that will be read.
/// `None` for a column with no value that is not null.
pub fn sniff(
    connection: &Connection,
    table: &str,
    columns: &[&str],
    filter: Option<&Where>,
) -> Result<Vec<Option<T>>> {
    let mut types = vec![];
    for some in columns.chunks(SNIFFED_TOGETHER) {
        let looks: Vec<String> = some
            .iter()
            .map(|column| {
                let c = quote(column);
                // One bit for each kind of value found.
                format!(
                    "max(typeof({c}) = 'integer') * 1 + max(typeof({c}) = 'real') * 2 \
                     + max(typeof({c}) = 'text') * 4 + max(typeof({c}) = 'blob') * 8 \
                     + max(typeof({c}) = 'integer' AND {c} NOT BETWEEN -{EXACT} AND {EXACT}) * 16"
                )
            })
            .collect();
        let narrowed = filter.map_or_else(String::new, |f| format!(" WHERE {}", f.sql()));
        let sql = format!("SELECT {} FROM {}{narrowed}", looks.join(", "), quote(table));
        let found = db::query(connection, &sql, &[])?.into_iter().next().unwrap_or_default();
        // Text mixed with anything stays text, and what is not text is then a bad row.
        types.extend(found.into_iter().map(|bits| {
            match bits.and_then(|b| b.parse::<u8>().ok()).unwrap_or(0) {
                0 => None,
                1 | 17 => Some(T::Int64),
                2 | 3 => Some(T::Float64),
                // Integers that would lose digits next to fractions.
                18 | 19 => Some(T::NumericText),
                8 => Some(T::Binary),
                _ => Some(T::Text),
            }
        }));
    }
    Ok(types)
}

/// Is this a condition for the rows of the table?
fn check(connection: &Connection, table: &str, filter: &Where) -> Result<()> {
    // Otherwise a wrong name in double quotes is a text, and then no row may fit.
    let quoted = DbConfig::SQLITE_DBCONFIG_DQS_DML;
    connection.set_db_config(quoted, false).map_err(db::failed)?;
    let checked = filter.check(&quote(table), |sql| {
        let statement = connection.prepare(sql).map_err(db::failed)?;
        match statement.parameter_count() {
            0 => Ok(()),
            _ => Err(Error::config("it has parameters, which nothing gives a value")),
        }
    });
    connection.set_db_config(quoted, true).map_err(db::failed)?;
    checked
}

impl Relation {
    /// `condition`, for the rows that are read at all.
    fn narrowed(&self, condition: &str) -> String {
        Where::and(self.filter.as_ref(), condition)
    }

    fn column(&self, name: &str) -> Result<&Column> {
        let exact = self.columns.iter().find(|c| c.name == name);
        exact.ok_or_else(|| {
            let why = format!("{} has no column {name:?}", quote(&self.name));
            Error::new(ErrorClass::Schema, why)
        })
    }

    fn schema(&self) -> Schema {
        let field = |c: &Column| Field::new(&c.name, c.ty.clone(), c.nullable);
        Schema { fields: self.columns.iter().map(field).collect() }
    }
}

impl Source for SqliteSource {
    fn check(&self, _cancel: &Cancel) -> Result<()> {
        let connection = self.open_read()?;
        relations(&connection).map(drop).map_err(|e| self.settings.context(e))
    }

    fn discover(&self, cancel: &Cancel) -> Result<Vec<StreamInfo>> {
        let connection = self.open_read()?;
        let interrupt = connection.get_interrupt_handle();
        let _guard = cancel.on_cancel(move || interrupt.interrupt());
        connection.execute_batch("BEGIN").map_err(db::failed)?;
        let mut found = vec![];
        // One for all streams may be about any table, one that a stream has for itself only that.
        let all = self.types.all();
        let set = self.types.iter().flat_map(|(who, types)| {
            types.keys().map(move |column| {
                let own = !all.is_some_and(|all| all.contains_key(column));
                (who.filter(|w| own && w.name != "*"), column)
            })
        });
        let mut unused: Vec<_> = set.collect();
        for name in relations(&connection).map_err(|e| self.settings.context(e))? {
            cancel.check()?;
            let relation = match self.describe(&connection, &name) {
                Ok(relation) => relation,
                Err(e) if e.class == ErrorClass::Schema => {
                    // A view over a table that has gone must not hide all the others.
                    eprintln!("{} is not listed: {}", quote(&name), e.message);
                    continue;
                }
                Err(e) => return Err(self.settings.context(e)),
            };
            for c in &relation.columns {
                let full = format!("{name}.{}", c.name).to_ascii_lowercase();
                unused.retain(|(who, column)| {
                    let known = **column == full || **column == c.name.to_ascii_lowercase();
                    !known || who.is_some_and(|w| w.name != name)
                });
            }
            let filter = relation.filter.as_ref();
            let filter = filter.map(|f| f.told(check(&connection, &name, f))).transpose()?;
            // How many a filter leaves only reading them would tell.
            let est_rows = relation.rowid.filter(|_| filter.is_none()).and_then(|rowid| {
                let sql = format!("SELECT max({rowid}) FROM {}", quote(&name));
                let max = db::query(&connection, &sql, &[]).ok()?.pop()?.pop()?;
                Some(max.map_or(0, |m| m.parse::<i64>().unwrap_or(0).max(0) as u64))
            });
            found.push(StreamInfo {
                schema: relation.schema(),
                id: StreamId { namespace: None, name },
                primary_key: relation.key,
                est_rows,
                est_bytes: None,
                filter,
                resume: Default::default(),
                loses: None,
            });
        }
        if let Some((_, column)) = unused.first() {
            return Err(Error::config(format!("types: there is no column {column:?}")));
        }
        Ok(found)
    }

    fn open(&self, spec: &OpenSpec, cancel: &Cancel) -> Result<Box<dyn Snapshot>> {
        if spec.mode != ReadMode::Table {
            return Err(Error::config("SQLite keeps no change log to continue from"));
        }
        let mut pool = connections(self, self.readers as usize + 1, cancel)?;
        let guard = pool.pop().ok_or_else(|| Error::fatal("no connection"))?;
        let interrupt = guard.get_interrupt_handle();
        let hook = cancel.on_cancel(move || interrupt.interrupt());
        let mut relations = vec![];
        let mut bounds = vec![];
        for stream in &spec.streams {
            let id = &stream.stream;
            if let Some(n) = id.namespace.as_deref().filter(|n| !n.eq_ignore_ascii_case("main")) {
                return Err(Error::config(format!(
                    "SQLite has no schema {n:?}; name the table only"
                )));
            }
            let relation = self.describe(&guard, &id.name).map_err(|e| self.settings.context(e))?;
            if let Some(filter) = &relation.filter {
                check(&guard, &relation.name, filter)?;
            }
            bounds.push(match &stream.cursor {
                Some(cursor) => Some(cursor_bounds(&guard, &relation, cursor)?),
                None => None,
            });
            relations.push(relation);
        }
        drop(hook);
        Ok(Box::new(View {
            guard: Mutex::new(Some(guard)),
            pool: Mutex::new(pool.into()),
            returned: Condvar::new(),
            relations,
            bounds,
        }))
    }
}

// Cursors.

fn cursor_kind(column: &Column) -> Result<Cursor> {
    Cursor::of(&column.ty).ok_or_else(|| Cursor::refused(&column.name, &column.declared))
}

fn one(connection: &Connection, sql: &str) -> Result<Sql> {
    connection.query_row(sql, [], |r| r.get(0)).map_err(|e| {
        let e = db::failed(e);
        match e.message.contains("elver:") {
            true => Error::new(ErrorClass::BadData, e.message),
            false => e,
        }
    })
}

fn count(connection: &Connection, relation: &Relation, condition: &str) -> Result<i64> {
    let rows = relation.narrowed(condition);
    let sql = format!("SELECT count(*) FROM {} WHERE {rows}", quote(&relation.name));
    connection.query_row(&sql, [], |r| r.get(0)).map_err(db::failed)
}

/// Whether any decimal in the column is stored as text, which decides how they are compared.
fn stored_as_text(connection: &Connection, relation: &Relation, column: &str) -> Result<bool> {
    let rows = relation.narrowed(&format!("typeof({}) = 'text'", quote(column)));
    let sql = format!("SELECT EXISTS (SELECT 1 FROM {} WHERE {rows})", quote(&relation.name));
    connection.query_row(&sql, [], |r| r.get(0)).map_err(db::failed)
}

fn decimal_as_text(column: &str) -> String {
    format!("CAST({} AS TEXT) COLLATE {DECIMAL_ORDER}", quote(column))
}

fn cursor_bounds(
    connection: &Connection,
    relation: &Relation,
    cursor: &str,
) -> Result<CursorBounds> {
    let column = relation.column(cursor)?;
    let kind = cursor_kind(column)?;
    let c = quote(&column.name);
    let from = match &relation.filter {
        Some(filter) => format!("FROM {} WHERE {}", quote(&relation.name), filter.sql()),
        None => format!("FROM {}", quote(&relation.name)),
    };
    let kinds = format!(
        "SELECT count(*) - count({c}), sum(typeof({c}) = 'integer'), sum(typeof({c}) = 'real'), \
         sum(typeof({c}) = 'text'), sum(typeof({c}) = 'blob') {from}"
    );
    let found: [i64; 5] = connection
        .query_row(&kinds, [], |r| {
            let n = |i| r.get::<_, Option<i64>>(i).map(Option::unwrap_or_default);
            Ok([n(0)?, n(1)?, n(2)?, n(3)?, n(4)?])
        })
        .map_err(db::failed)?;
    let [nulls, integers, reals, texts, blobs] = found;

    let wrong = |what: &str| {
        let why = format!("cursor column {cursor:?} holds {what}, so rows cannot be put in order");
        Err(Error::new(ErrorClass::BadData, why))
    };
    let number = integers + reals;
    let mixed = match kind {
        Cursor::Int => reals + texts + blobs > 0,
        Cursor::Decimal => blobs > 0 || (reals > 0 && texts > 0),
        Cursor::Date | Cursor::Text => number + blobs > 0,
        Cursor::Timestamp { .. } => blobs > 0,
    };
    if mixed {
        return wrong("values of the wrong kind");
    }
    let max = match kind {
        Cursor::Decimal if texts > 0 => {
            if count(connection, relation, &format!("NOT elver_is_decimal({c})"))? > 0 {
                return wrong("text that is not a number");
            }
            format!("SELECT max({}) {from}", decimal_as_text(&column.name))
        }
        Cursor::Date => {
            if count(connection, relation, &format!("NOT elver_is_date({c})"))? > 0 {
                return wrong("text that is not a date");
            }
            format!("SELECT max({c}) {from}")
        }
        Cursor::Timestamp { .. } => {
            format!("SELECT max(elver_micros({c}, {})) {from}", column.form.code())
        }
        _ => format!("SELECT max({c}) {from}"),
    };
    let max = match (kind, one(connection, &max)?) {
        (_, Sql::Null) => None,
        (Cursor::Int, Sql::Integer(v)) => Some(CursorValue::Int(v)),
        (Cursor::Decimal, Sql::Integer(v)) => Some(CursorValue::Decimal(v.to_string())),
        (Cursor::Decimal, Sql::Real(v)) if v.is_finite() => {
            Some(CursorValue::Decimal(v.to_string()))
        }
        (Cursor::Decimal, Sql::Text(v)) => Some(CursorValue::Decimal(v)),
        (Cursor::Date, Sql::Text(v)) => types::parse_date(&v).map(CursorValue::Date),
        (Cursor::Timestamp { utc }, Sql::Integer(micros)) => {
            Some(CursorValue::TimestampMicros { micros, utc })
        }
        (Cursor::Text, Sql::Text(v)) => Some(CursorValue::Text(v)),
        _ => return wrong("a value that is not finite or not text"),
    };
    // Times and numbers written as text can be equal without being the same text.
    let exact = match kind {
        Cursor::Int | Cursor::Date | Cursor::Text => true,
        Cursor::Decimal => texts == 0,
        Cursor::Timestamp { .. } => false,
    };
    Ok(CursorBounds {
        max,
        unique: exact && unique(connection, relation, &column.name)?,
        has_nulls: nulls > 0,
    })
}

/// Does SQLite keep two rows from having the same value, as it compares the column?
fn unique(connection: &Connection, relation: &Relation, column: &str) -> Result<bool> {
    // A row id that is the primary key has no index of its own.
    let alias = relation.rowid.is_some() && relation.key == [column] && {
        let found = relation.column(column)?;
        let index = "SELECT name FROM pragma_index_list($1) WHERE origin = 'pk'";
        found.declared.eq_ignore_ascii_case("integer")
            && db::query(connection, index, &[&relation.name])?.is_empty()
    };
    if alias {
        return Ok(true);
    }
    let indexes = "SELECT name FROM pragma_index_list($1) WHERE \"unique\" AND NOT partial";
    for index in db::query(connection, indexes, &[&relation.name])?.into_iter().flatten().flatten()
    {
        let columns = "SELECT name, coll FROM pragma_index_xinfo($1) WHERE key";
        let columns = db::query(connection, columns, &[&index])?;
        let [only] = &columns[..] else { continue };
        if only[0].as_deref() != Some(column) {
            continue;
        }
        // Unique under another collation says nothing about the column's own.
        let collation =
            connection.column_metadata(Some("main"), &relation.name, column).map_err(db::failed)?.1;
        let collation =
            collation.map_or_else(|| "BINARY".into(), |c| c.to_string_lossy().into_owned());
        if only[1].as_deref().is_some_and(|c| c.eq_ignore_ascii_case(&collation)) {
            return Ok(true);
        }
    }
    Ok(false)
}

/// A value bound to a partition's statement, as it travels in the partition.
fn param(value: &Value) -> Result<Sql> {
    let bad = || Error::fatal("unreadable partition");
    Ok(match value {
        Value::String(s) => Sql::Text(s.clone()),
        Value::Number(n) => Sql::Integer(n.as_i64().ok_or_else(bad)?),
        // Bits, because a number in JSON need not come back as it went.
        Value::Object(o) => {
            Sql::Real(f64::from_bits(o.get("real").and_then(Value::as_u64).ok_or_else(bad)?))
        }
        _ => return Err(bad()),
    })
}

/// The rows a window selects, as a condition with `?` for each of `params`.
fn inside(
    connection: &Connection,
    relation: &Relation,
    window: &Window,
    params: &mut Vec<Value>,
) -> Result<String> {
    let column = relation.column(&window.cursor)?;
    let kind = cursor_kind(column)?;
    let c = quote(&column.name);
    let text = kind == Cursor::Decimal && stored_as_text(connection, relation, &column.name)?;
    let compared = match kind {
        Cursor::Decimal if text => decimal_as_text(&column.name),
        Cursor::Timestamp { .. } => format!("elver_micros({c}, {})", column.form.code()),
        _ => c.clone(),
    };
    let value = |bound: &Bound| {
        let value = match (kind, &bound.value) {
            (Cursor::Int, CursorValue::Int(v)) => json!(v),
            (Cursor::Decimal, CursorValue::Decimal(v)) if text => json!(v),
            (Cursor::Decimal, CursorValue::Decimal(v)) => match v.parse::<i64>() {
                Ok(v) => json!(v),
                Err(_) => match v.parse::<f64>() {
                    Ok(v) => json!({ "real": v.to_bits() }),
                    Err(_) => return Ok(None),
                },
            },
            (Cursor::Date, CursorValue::Date(days)) => {
                let mut out = String::new();
                if !types::write_date(&mut out, (*days).into()) {
                    return Ok(None);
                }
                json!(out)
            }
            (Cursor::Timestamp { utc }, CursorValue::TimestampMicros { micros, utc: of })
                if utc == *of =>
            {
                json!(micros)
            }
            (Cursor::Text, CursorValue::Text(v)) => json!(v),
            _ => return Ok(None),
        };
        params.push(value);
        Ok(Some("?".into()))
    };
    condition(window, &c, &compared, value)
}

// Reading.

/// One open read of one or more streams.
struct View {
    /// Answers questions during planning.
    guard: Mutex<Option<Connection>>,
    /// Connections that no partition is using.
    /// Handed out in turn, so that none sits unused.
    pool: Mutex<VecDeque<Connection>>,
    returned: Condvar,
    relations: Vec<Relation>,
    bounds: Vec<Option<CursorBounds>>,
}

fn poisoned<G>(_: std::sync::PoisonError<G>) -> Error {
    Error::fatal("a read failed badly")
}

impl View {
    fn relation(&self, stream: usize) -> Result<&Relation> {
        self.relations.get(stream).ok_or_else(|| Error::fatal("no such stream"))
    }

    fn take(&self, cancel: &Cancel) -> Result<Connection> {
        let mut pool = self.pool.lock().map_err(poisoned)?;
        loop {
            cancel.check()?;
            if let Some(connection) = pool.pop_front() {
                return Ok(connection);
            }
            let wait = self.returned.wait_timeout(pool, Duration::from_millis(50));
            pool = wait.map_err(poisoned)?.0;
        }
    }

    fn put_back(&self, connection: Connection) {
        if let Ok(mut pool) = self.pool.lock() {
            pool.push_back(connection);
            self.returned.notify_one();
        }
    }

    /// Ranges of row ids that cover the table, each as a condition and its two ends.
    fn ranges(
        &self,
        connection: &Connection,
        relation: &Relation,
        wanted: u32,
    ) -> Result<Vec<(String, Vec<Value>)>> {
        let whole = || Ok(vec![("1".into(), vec![])]);
        let Some(rowid) = relation.rowid.filter(|_| wanted > 1) else { return whole() };
        let table = quote(&relation.name);
        // One at a time each is found at once; together they scan the table.
        let sql = format!(
            "SELECT (SELECT min({rowid}) FROM {table}), (SELECT max({rowid}) FROM {table})"
        );
        let ends: (Option<i64>, Option<i64>) =
            connection.query_row(&sql, [], |r| Ok((r.get(0)?, r.get(1)?))).map_err(db::failed)?;
        let (Some(first), Some(last)) = ends else { return whole() };
        let (first, last) = (i128::from(first), i128::from(last));
        let wanted = i128::from(wanted);
        let step = (last - first + wanted) / wanted;
        let from = (0..wanted).map(|i| first + i * step).take_while(|from| *from <= last);
        let range = |from: i128| {
            let to = (from + step - 1).min(last);
            let condition = format!("{rowid} BETWEEN ? AND ?");
            (condition, vec![json!(from as i64), json!(to as i64)])
        };
        Ok(from.map(range).collect())
    }
}

impl Snapshot for View {
    fn bounds(&self, stream: usize) -> Option<CursorBounds> {
        self.bounds.get(stream).cloned().flatten()
    }

    fn plan(&self, stream: usize, spec: &ReadSpec) -> Result<StreamPlan> {
        let relation = self.relation(stream)?;
        let columns: Vec<&Column> = match &spec.columns {
            Some(names) => names.iter().map(|n| relation.column(n)).collect::<Result<_>>()?,
            None => relation.columns.iter().collect(),
        };
        let selected: Vec<String> = columns
            .iter()
            .map(|c| {
                let name = quote(&c.name);
                // JSON in SQLite's binary form is turned back into text.
                match c.ty {
                    T::Json => format!(
                        "CASE WHEN typeof({name}) = 'blob' AND json_valid({name}, 8) \
                         THEN json({name}) ELSE {name} END"
                    ),
                    _ => name,
                }
            })
            .collect();
        let guard = self.guard.lock().map_err(poisoned)?;
        let guard = guard.as_ref().ok_or_else(|| Error::fatal("the read is finished"))?;
        let mut bound = vec![];
        let window = spec.window.as_ref();
        let window = window.map(|w| inside(guard, relation, w, &mut bound)).transpose()?;
        let select = format!("SELECT {} FROM {}", selected.join(", "), quote(&relation.name));
        let ranges = self.ranges(guard, relation, spec.target_partitions)?;
        let partition = |(index, (range, mut params)): (usize, (String, Vec<Value>))| {
            let rows = match &window {
                Some(window) => relation.narrowed(&format!("{range} AND {window}")),
                None => relation.narrowed(&range),
            };
            let sql = format!("{select} WHERE {rows}");
            params.extend(bound.clone());
            let types: Vec<_> = columns.iter().map(|c| json!(c.form.code())).collect();
            let descriptor = json!({ "sql": sql, "params": params, "forms": types });
            Partition { index: index as u32, descriptor }
        };
        let field = |c: &&Column| Field::new(&c.name, c.ty.clone(), c.nullable);
        Ok(StreamPlan {
            schema: Schema { fields: columns.iter().map(field).collect() },
            changes: false,
            key: relation.key.clone(),
            partitions: ranges.into_iter().enumerate().map(partition).collect(),
        })
    }

    fn read(
        &self,
        stream: usize,
        partition: &Partition,
        schema: SchemaRef,
        out: &mut LaneWriter,
        cancel: &Cancel,
    ) -> Result<()> {
        let connection = self.take(cancel)?;
        let interrupt = connection.get_interrupt_handle();
        let hook = cancel.on_cancel(move || interrupt.interrupt());
        let relation = self.relation(stream)?;
        let done = read(&connection, relation, partition, &schema, out, cancel);
        drop(hook);
        self.put_back(connection);
        done
    }

    /// Everything is read, so writers that wait for these locks can go on.
    fn finish(&self) -> Result<elver_sdk::protocol::ReadEnd> {
        self.guard.lock().map_err(poisoned)?.take();
        self.pool.lock().map_err(poisoned)?.clear();
        Ok(Default::default())
    }
}

fn read(
    connection: &Connection,
    relation: &Relation,
    partition: &Partition,
    schema: &SchemaRef,
    out: &mut LaneWriter,
    cancel: &Cancel,
) -> Result<()> {
    let bad = || Error::fatal("unreadable partition");
    let descriptor = &partition.descriptor;
    let sql = descriptor["sql"].as_str().ok_or_else(bad)?;
    let params = descriptor["params"].as_array().ok_or_else(bad)?;
    let params = params.iter().map(param).collect::<Result<Vec<_>>>()?;
    let forms = descriptor["forms"].as_array().ok_or_else(bad)?;

    // The types of the lane, in the order selected.
    let mut columns: Vec<(&Column, T, Form)> = vec![];
    for (field, form) in schema.fields().iter().zip(forms) {
        let column = relation.column(field.name())?;
        let form = form.as_i64().and_then(Form::from_code).ok_or_else(bad)?;
        columns.push((column, column.ty.clone(), form));
    }

    let mut statement = connection.prepare(sql).map_err(db::failed)?;
    let mut found = statement.query(rusqlite::params_from_iter(params)).map_err(db::failed)?;
    let mut rows = out.rows();
    let mut seen = 0u64;
    let mut scratch = String::new();
    while let Some(row) = found.next().map_err(db::failed)? {
        seen += 1;
        if seen.is_multiple_of(4096) {
            cancel.check()?;
        }
        let mut wrong = None;
        for (i, (builder, (column, ty, form))) in
            rows.columns().iter_mut().zip(&columns).enumerate()
        {
            let value = row.get_ref(i).map_err(db::failed)?;
            if !append(builder, value, ty, *form, &mut scratch) {
                wrong = Some((value.data_type(), *column));
                break;
            }
        }
        let reject = match wrong {
            Some((found, column)) => Some(
                Reject::new(format!(
                    "a value of SQLite type {found} that is not a valid {:?}; the `types` setting \
                     can give the column another type",
                    column.ty
                ))
                .column(&column.name),
            ),
            None => rows.missing().map(|i| Reject::missing(&columns[i].0.name)),
        };
        let Some(mut reject) = reject else {
            rows.end_row()?;
            continue;
        };
        if rows.keeps_rejected() {
            let mut fields = vec![];
            for (i, (column, ..)) in columns.iter().enumerate() {
                let value = row.get_ref(i).map_err(db::failed)?;
                fields.push((column.name.as_str(), shown(value)));
            }
            let bytes = json_object(fields).into();
            reject = reject.raw(Raw { format: "json", bytes, header: None });
        }
        rows.reject_row(reject.of(&relation.name))?;
    }
    cancel.check()?;
    rows.finish()
}

/// A value of a rejected row. Those that are not text are written as in SQL.
fn shown(value: ValueRef) -> Value {
    let hex = |bytes: &[u8]| -> String { bytes.iter().map(|b| format!("{b:02x}")).collect() };
    match value {
        ValueRef::Null => Value::Null,
        ValueRef::Integer(v) => v.into(),
        ValueRef::Real(v) => v.to_string().into(),
        ValueRef::Text(v) => match std::str::from_utf8(v) {
            Ok(text) => text.into(),
            Err(_) => format!("CAST(x'{}' AS TEXT)", hex(v)).into(),
        },
        ValueRef::Blob(v) => format!("x'{}'", hex(v)).into(),
    }
}

/// Adds one value, or returns `false` if it is not of the column's type. Nothing is ever changed to
/// make it fit.
fn append(
    builder: &mut Builder,
    value: ValueRef,
    ty: &T,
    form: Form,
    scratch: &mut String,
) -> bool {
    use std::fmt::Write;
    use ValueRef::{Blob, Integer, Null, Real, Text};
    if value == Null {
        builder.append_null();
        return true;
    }
    let text = || value.as_str().ok();
    // An integer counts as a floating point number only if it keeps every digit.
    let float = || match value {
        Real(v) => Some(v),
        Integer(v) => Some(v as f64).filter(|f| *f as i128 == i128::from(v)),
        _ => None,
    };
    macro_rules! put {
        ($b:ident, $value:expr) => {
            match $value {
                Some(v) => {
                    $b.append_value(v);
                    true
                }
                None => false,
            }
        };
    }
    match builder {
        Builder::Bool(b) => put!(
            b,
            match value {
                Integer(v @ (0 | 1)) => Some(v == 1),
                _ => None,
            }
        ),
        Builder::Int16(b) => put!(b, value.as_i64().ok().and_then(|v| i16::try_from(v).ok())),
        Builder::Int32(b) => put!(b, value.as_i64().ok().and_then(|v| i32::try_from(v).ok())),
        Builder::Int64(b) => put!(b, value.as_i64().ok()),
        Builder::Float64(b) => put!(b, float()),
        Builder::Float32(b) => {
            put!(
                b,
                float().map(|v| (v, v as f32)).filter(|(v, s)| f64::from(*s) == *v).map(|v| v.1)
            )
        }
        Builder::Decimal(b) => {
            let T::Decimal { precision, scale } = *ty else { return false };
            let parsed = |text: &str| types::parse_decimal(text, precision, scale);
            let number = match value {
                Integer(v) => {
                    scratch.clear();
                    let _ = write!(scratch, "{v}");
                    parsed(scratch)
                }
                Real(v) => types::short_decimal(v, precision, scale).or_else(|| {
                    // The shortest text that gives this number back.
                    scratch.clear();
                    let _ = write!(scratch, "{v}");
                    parsed(scratch)
                }),
                _ => text().and_then(parsed),
            };
            put!(b, number)
        }
        Builder::Text(b) => match (ty, value) {
            (T::Text, _) => put!(b, text()),
            (T::NumericText, Integer(v)) => put!(b, Some(v.to_string())),
            (T::NumericText, Real(v)) => {
                put!(b, Some(v).filter(|v| v.is_finite()).map(|v| v.to_string()))
            }
            (T::NumericText, _) => put!(b, text().filter(|t| types::is_decimal(t))),
            (T::Json, Integer(v)) => put!(b, Some(v.to_string())),
            (T::Json, Real(v)) => {
                put!(b, Some(v).filter(|v| v.is_finite()).map(|v| format!("{v:?}")))
            }
            (T::Json, _) => put!(b, text().filter(|t| is_json(t))),
            _ => false,
        },
        Builder::Binary(b) => put!(
            b,
            match value {
                Blob(v) => Some(v),
                _ => None,
            }
        ),
        Builder::Date(b) => put!(b, text().and_then(types::parse_date)),
        Builder::Time(b) => put!(b, text().and_then(types::parse_time)),
        Builder::Timestamp(b) => put!(b, types::micros(value, form)),
        Builder::Uuid(b) => {
            let bytes = match value {
                Blob(v) => <[u8; 16]>::try_from(v).ok(),
                Text(_) => text().and_then(parse_uuid),
                _ => None,
            };
            bytes.is_some_and(|v| b.append_value(v).is_ok())
        }
    }
}

/// `8-4-4-4-12` hex digits, or 32 of them.
fn parse_uuid(text: &str) -> Option<[u8; 16]> {
    let b = text.as_bytes();
    let hyphens = b.len() == 36 && [8, 13, 18, 23].iter().all(|i| b[*i] == b'-');
    if !(b.len() == 32 || hyphens) {
        return None;
    }
    let mut digits = b.iter().filter(|b| !(hyphens && **b == b'-'));
    let mut out = [0; 16];
    for byte in &mut out {
        let mut nibble = || char::from(*digits.next()?).to_digit(16);
        *byte = (nibble()? << 4 | nibble()?) as u8;
    }
    digits.next().is_none().then_some(out)
}
