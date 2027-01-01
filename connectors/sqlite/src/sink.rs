//! The sink: the SDK's shared SQL sink, and how SQLite differs.
//!
//! SQLite lets one connection write at a time, so there is one: it opens a write transaction when
//! the first rows arrive, stages or appends them in it, and commits data, state and receipts
//! together. Until then readers see nothing.

use crate::db::{self, Settings, DECIMAL_ORDER};
use crate::types::{self, Affinity};
use crate::{ddl, source};
use elver_sdk::arrow::array::*;
use elver_sdk::arrow::datatypes::*;
use elver_sdk::arrow::record_batch::RecordBatch;
use elver_sdk::protocol::{
    ColumnType as T, Field as Column, Schema, SchemaChange, Slot, StreamId, StreamLoad, DELETED,
};
use elver_sdk::sql::{
    alteration, definitions, literal, quote, Apply, Dialect, SqlTarget, Stage, Table,
};
use elver_sdk::{file, Cancel, Error, ErrorClass, Result, Sink, StageWriter, Target};
use rusqlite::types::ValueRef;
use rusqlite::{Connection, ErrorCode, Statement};
use std::collections::HashMap;
use std::fs::{File, TryLockError};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

pub struct SqliteSink(pub Settings);

impl Sink for SqliteSink {
    fn check(&self, _cancel: &Cancel) -> Result<()> {
        file::check(&self.0.path, || {
            let connection = self.0.open(false)?;
            writable(&connection).map_err(|e| self.0.context(e))
        })
    }

    fn lock(
        &self,
        pipeline: &str,
        streams: &[StreamId],
        run_id: &str,
        _cancel: &Cancel,
    ) -> Result<Box<dyn Target>> {
        let target = SqlTarget::open(self.dialect()?, pipeline, streams, run_id);
        Ok(Box::new(target.map_err(|e| self.0.context(e))?))
    }
}

/// Takes the write lock and gives it back, which fails if another program holds it.
fn writable(connection: &Connection) -> Result<()> {
    connection.execute_batch("BEGIN IMMEDIATE; ROLLBACK").map_err(db::failed)
}

impl SqliteSink {
    fn dialect(&self) -> Result<Sqlite> {
        let connection = self.0.open(true)?;
        // `EXTRA` also syncs the directory when the journal is deleted, without which a power cut
        // can undo the last commit. Foreign keys are checked at the commit instead: enforcing them
        // while a replace empties a table would delete or clear rows in other tables. Renaming
        // the old way leaves views and foreign keys pointing at the name, not at the old table.
        connection
            .execute_batch(
                "PRAGMA synchronous = EXTRA; PRAGMA fullfsync = ON; PRAGMA foreign_keys = OFF; \
                 PRAGMA legacy_alter_table = ON; PRAGMA cache_size = -65536",
            )
            .map_err(|e| self.0.context(db::failed(e)))?;
        let shared = Shared {
            connection,
            busy_timeout: self.0.busy_timeout,
            open: false,
            direct_rows: 0,
            references: None,
        };
        Ok(Sqlite {
            shared: Arc::new(Mutex::new(shared)),
            settings: self.0.clone(),
            lock: None,
            targets: vec![],
        })
    }
}

/// The one connection that writes.
struct Shared {
    connection: Connection,
    busy_timeout: Duration,
    /// A write transaction was started and neither committed nor rolled back by us.
    open: bool,
    direct_rows: u64,
    /// Broken foreign keys by referencing table, before this load changed anything.
    references: Option<HashMap<String, u64>>,
}

impl Shared {
    /// SQLite rolls a transaction back by itself after some errors. Carrying on would then commit
    /// each further statement on its own.
    fn intact(&self) -> Result<()> {
        if self.open && self.connection.is_autocommit() {
            return Err(Error::fatal("SQLite rolled back the transaction, so nothing was loaded"));
        }
        Ok(())
    }

    fn wait(&self, timeout: Duration) -> Result<()> {
        self.connection.busy_timeout(timeout).map_err(db::failed)
    }

    fn start(&mut self) -> Result<()> {
        self.intact()?;
        if !self.open {
            // The write lock at once, so that a busy database fails before any rows are staged.
            self.connection.execute_batch("BEGIN IMMEDIATE").map_err(db::failed)?;
            self.open = true;
            // Only moving pages from memory to the file needs a further lock now. If a reader is in
            // the way SQLite keeps them in memory, but would first wait, and again for every page.
            self.wait(Duration::ZERO)?;
        }
        Ok(())
    }
}

fn locked(shared: &Mutex<Shared>) -> Result<MutexGuard<'_, Shared>> {
    shared.lock().map_err(|_| Error::fatal("a write failed badly"))
}

struct Sqlite {
    shared: Arc<Mutex<Shared>>,
    settings: Settings,
    /// Held for as long as the targets are locked. The operating system takes it back if the
    /// process dies.
    lock: Option<File>,
    targets: Vec<String>,
}

/// A table as the catalog describes it.
struct Info {
    name: String,
    sql: String,
    columns: Vec<InfoColumn>,
    without_rowid: bool,
}

struct InfoColumn {
    name: String,
    declared: String,
    /// What a load must fit.
    ty: T,
    /// Whether a load may leave the column out or send null.
    nullable: bool,
    not_null: bool,
    in_key: bool,
    generated: bool,
    /// The row id under another name: null there means "choose a number".
    alias: bool,
}

impl Info {
    fn column(&self, name: &str) -> Option<&InfoColumn> {
        self.columns.iter().find(|c| c.name.eq_ignore_ascii_case(name))
    }

    fn schema(&self) -> Schema {
        let column = |c: &InfoColumn| Column::new(&c.name, c.ty.clone(), c.nullable);
        Schema { fields: self.columns.iter().map(column).collect() }
    }
}

fn info(connection: &Connection, table: &str) -> Result<Option<Info>> {
    let found = "SELECT type, name, sql FROM sqlite_schema WHERE type IN ('table', 'view') \
                 AND lower(name) = lower($1)";
    let found = db::query(connection, found, &[table])?;
    let Some([Some(kind), Some(name), sql]) = found.first().map(|r| &r[..]) else {
        return Ok(None);
    };
    if kind == "view" {
        let why = format!("{} is a view, so nothing can be loaded into it", quote(name));
        return Err(Error::new(ErrorClass::Schema, why));
    }
    let without_rowid = "SELECT wr FROM pragma_table_list WHERE schema = 'main' AND name = $1";
    let without_rowid = db::query(connection, without_rowid, &[name])?;
    let without_rowid = without_rowid.first().is_some_and(|r| r[0].as_deref() == Some("1"));
    let columns = "SELECT name, type, \"notnull\", pk, hidden, dflt_value IS NOT NULL \
                   FROM pragma_table_xinfo($1, 'main') WHERE hidden <> 1 ORDER BY cid";
    let rows = db::query(connection, columns, &[name])?;
    let index = "SELECT name FROM pragma_index_list($1) WHERE origin = 'pk'";
    let keys = rows.iter().filter(|r| r[3].as_deref() != Some("0")).count();
    let has_alias =
        !without_rowid && keys == 1 && db::query(connection, index, &[name])?.is_empty();

    let mut columns = vec![];
    let mut unknown = vec![];
    for row in rows {
        let text = |i: usize| row[i].clone().unwrap_or_default();
        let (declared, not_null, in_key) = (text(1), text(2) == "1", text(3) != "0");
        let generated = text(4) != "0";
        let alias = has_alias && in_key && declared.eq_ignore_ascii_case("integer");
        let ty = types::of(&declared).unwrap_or_else(|| {
            unknown.push(columns.len());
            T::Text
        });
        let nullable = !not_null || text(5) == "1" || generated || alias;
        let name = text(0);
        columns.push(InfoColumn {
            name,
            declared,
            ty,
            nullable,
            not_null,
            in_key,
            generated,
            alias,
        });
    }
    let names: Vec<&str> = unknown.iter().map(|&i| columns[i].name.as_str()).collect();
    for (i, ty) in unknown.into_iter().zip(source::sniff(connection, name, &names, None)?) {
        // An empty column of a target says nothing yet; text is what a load must fit.
        columns[i].ty = ty.unwrap_or(T::Text);
    }
    let sql = sql.clone().unwrap_or_default();
    Ok(Some(Info { name: name.clone(), sql, columns, without_rowid }))
}

/// Whether the table says what happens on a conflict, which would let rows vanish or be replaced
/// without a word. Statements then say `OR ABORT`.
fn decides_conflicts(sql: &str) -> bool {
    let words = sql.split_whitespace().collect::<Vec<_>>().join(" ");
    words.to_ascii_lowercase().contains("on conflict")
}

/// A statement that refuses to skip or replace rows, whatever the table says.
fn strict(sql: String, table: &str) -> String {
    if !decides_conflicts(table) {
        return sql;
    }
    let sql = sql.replacen("INSERT INTO ", "INSERT OR ABORT INTO ", 1);
    match sql.strip_prefix("UPDATE ") {
        Some(rest) => format!("UPDATE OR ABORT {rest}"),
        None => sql,
    }
}

/// What would change a value of type `from` on its way into a column declared like `into`.
fn changed_by(into: &InfoColumn, from: &T, value: &str) -> Option<String> {
    if matches!(types::affinity(&into.declared), Affinity::Text | Affinity::Blob) {
        return None;
    }
    match from {
        T::Decimal { .. } | T::NumericText => Some(format!("NOT elver_keeps_number({value})")),
        T::Text | T::Json => Some(format!("NOT elver_keeps_text({value})")),
        _ => None,
    }
}

fn refused(table: &str, column: &InfoColumn) -> Error {
    let why = if column.alias {
        format!(
            "column {:?} of {} is its row id, so SQLite would replace a null with a number",
            column.name,
            quote(table)
        )
    } else {
        format!(
            "column {:?} of {} is declared {:?}, in which SQLite would change some of these values; \
             declare it TEXT or drop the table",
            column.name,
            quote(table),
            column.declared
        )
    };
    Error::new(ErrorClass::BadData, why)
}

impl Sqlite {
    fn info(&self, table: &Table) -> Result<Option<Info>> {
        let shared = locked(&self.shared)?;
        shared.intact()?;
        info(&shared.connection, &table.name)
    }

    fn existing(&self, table: &Table) -> Result<Info> {
        self.info(table)?.ok_or_else(|| Error::fatal(format!("{} has gone", table.sql())))
    }

    fn number(&mut self, sql: &str, params: &[&str]) -> Result<u64> {
        let rows = self.query(sql, params)?;
        let number = rows.first().and_then(|r| r.first()?.as_deref()?.parse().ok());
        number.ok_or_else(|| Error::fatal(format!("no number from: {sql}")))
    }

    fn any(&mut self, table: &Table, condition: &str) -> Result<bool> {
        let sql = format!("SELECT EXISTS (SELECT 1 FROM {} WHERE {condition})", table.sql());
        Ok(self.number(&sql, &[])? > 0)
    }

    /// Runs a statement and returns how many rows it changed itself, triggers not counted.
    fn change(&mut self, sql: &str) -> Result<u64> {
        let shared = locked(&self.shared)?;
        shared.intact()?;
        let changed = shared.connection.execute(sql, []).map_err(db::failed)?;
        Ok(changed as u64)
    }

    /// Refuses values that the target's columns would not keep as they are.
    fn check_values(&mut self, load: &Apply) -> Result<(Info, Info)> {
        let (target, staged) = (self.existing(&load.target)?, self.existing(&load.staged)?);
        for assign in &load.columns {
            let (Some(into), Some(from)) =
                (target.column(&assign.column), staged.column(&assign.column))
            else {
                continue;
            };
            if into.generated {
                let why = format!(
                    "column {:?} of {} is generated by the table, so it cannot be loaded; \
                     leave it out of the load, as in columns: [...] without it",
                    into.name,
                    quote(&target.name)
                );
                return Err(Error::new(ErrorClass::Schema, why));
            }
            let value = quote(&from.name);
            let mut wrong = changed_by(into, &from.ty, &value);
            if into.alias {
                // A delete carries nothing but its key.
                let kept = match load.changes && load.key.contains(&assign.column) {
                    false if staged.column(DELETED).is_some() => {
                        format!(" AND NOT {}", quote(DELETED))
                    }
                    _ => String::new(),
                };
                wrong = Some(format!("{value} IS NULL{kept}"));
            }
            if let Some(wrong) = wrong {
                if self.any(&load.staged, &wrong)? {
                    return Err(refused(&target.name, into));
                }
            }
        }
        Ok((target, staged))
    }

    /// Keys are compared as stored. A key column that another program filled may write the same
    /// value another way, and a merge would then add the row a second time.
    fn check_keys(&mut self, load: &Apply, target: &Info, staged: &Info) -> Result<()> {
        for key in &load.key {
            let Some(column) = target.column(key) else { continue };
            let text = matches!(types::affinity(&column.declared), Affinity::Text);
            let written = match column.ty {
                T::Decimal { .. } | T::NumericText => text,
                T::Date | T::Time | T::Timestamp { .. } | T::Uuid => true,
                _ => false,
            };
            let c = quote(&column.name);
            let declared = literal(&column.declared);
            let odd = format!("{c} IS NOT elver_canonical({c}, {declared})");
            if written && self.any(&load.target, &odd)? {
                let why = format!(
                    "key column {:?} of {} holds values written another way than Elver writes them, \
                     so rows cannot be matched by it",
                    column.name,
                    quote(&target.name)
                );
                return Err(Error::new(ErrorClass::Schema, why));
            }
        }
        // The same value written two ways in one load, as text keys 1.50 and 1.5:
        // removing duplicates compares them as written, so both would be inserted.
        if let [key] = &load.key[..] {
            if let Some(column) = staged.column(key) {
                let written = matches!(
                    column.ty,
                    T::Decimal { .. }
                        | T::NumericText
                        | T::Date
                        | T::Time
                        | T::Timestamp { .. }
                        | T::Uuid
                );
                if written {
                    let c = quote(&column.name);
                    let declared = literal(&column.declared);
                    let sql = format!(
                        "SELECT count(*) FROM (SELECT 1 FROM {} GROUP BY \
                         elver_canonical({c}, {declared}) HAVING count(DISTINCT {c}) > 1)",
                        load.staged.sql()
                    );
                    if self.number(&sql, &[])? > 0 {
                        let why = format!(
                            "key column {key:?} of this load holds the same value written \
                             two ways, so rows cannot be matched by it"
                        );
                        return Err(Error::new(ErrorClass::BadData, why));
                    }
                }
            }
        }
        Ok(())
    }

    /// Two staged keys that differ, but that the target's collation takes for one.
    fn check_collations(&mut self, load: &Apply) -> Result<()> {
        let mut terms = vec![];
        let mut any = false;
        {
            let shared = locked(&self.shared)?;
            for key in &load.key {
                let found = shared.connection.column_metadata(
                    Some("main"),
                    load.target.name.as_str(),
                    key.as_str(),
                );
                let collation = found.map_err(db::failed)?.1;
                let collation = collation.map(|c| c.to_string_lossy().into_owned());
                match collation.filter(|c| !c.eq_ignore_ascii_case("binary")) {
                    Some(c) => {
                        any = true;
                        terms.push(format!("{} COLLATE {}", quote(key), quote(&c)));
                    }
                    None => terms.push(quote(key)),
                }
            }
        }
        if !any {
            return Ok(());
        }
        let sql = format!(
            "SELECT count(*) FROM (SELECT 1 FROM {} GROUP BY {} HAVING count(*) > 1)",
            load.staged.sql(),
            terms.join(", ")
        );
        if self.number(&sql, &[])? == 0 {
            return Ok(());
        }
        let why = format!(
            "{} takes some keys of this load for the same row, although they differ, because its \
             key column has a collation such as NOCASE",
            load.target.sql()
        );
        Err(Error::new(ErrorClass::BadData, why))
    }

    /// Builds the table anew with other column types, keeping everything else it was declared with.
    fn rebuild(&mut self, table: &Table, widens: &[(&str, &T)]) -> Result<()> {
        let info = self.existing(table)?;
        let unable = |why: String| {
            let why = format!(
                "SQLite cannot change {}: {why}; change it yourself or drop it",
                table.sql()
            );
            Error::new(ErrorClass::Schema, why)
        };
        let temporary = table.sibling(format!("_elver_rebuild_{}", info.name));
        let mut sql = info.sql.clone();
        for (column, ty) in widens {
            sql = ddl::retype(&sql, column, &types::name(ty))
                .ok_or_else(|| unable(format!("column {column:?} is not in its statement")))?;
        }
        let sql = ddl::renamed(&sql, &temporary.name)
            .ok_or_else(|| unable("its statement cannot be read".into()))?;

        let mut selected = vec![];
        let mut names = vec![];
        for c in info.columns.iter().filter(|c| !c.generated) {
            let name = quote(&c.name);
            let widened = widens.iter().find(|(w, _)| w.eq_ignore_ascii_case(&c.name));
            let becomes_text = widened.is_some_and(|(_, ty)| {
                types::affinity(&types::name(ty)) == Affinity::Text
                    && types::affinity(&c.declared) != Affinity::Text
            });
            // SQLite writes a floating point number with 15 digits, which may not be all of it.
            let lost =
                format!("typeof({name}) = 'real' AND CAST(CAST({name} AS TEXT) AS REAL) <> {name}");
            if becomes_text && self.any(table, &lost)? {
                return Err(unable(format!(
                    "column {:?} holds numbers that text would cut off",
                    c.name
                )));
            }
            selected.push(match widened {
                Some((_, T::Decimal { scale, .. })) => format!("elver_rescale({name}, {scale})"),
                _ => name.clone(),
            });
            names.push(name);
        }
        // Row ids are kept: other things, such as full text indexes, may refer to them.
        let rowid = ["rowid", "_rowid_", "oid"].into_iter().find(|n| info.column(n).is_none());
        if let Some(rowid) = rowid.filter(|_| !info.without_rowid) {
            if !info.columns.iter().any(|c| c.alias) {
                selected.push(rowid.into());
                names.push(rowid.into());
            }
        }

        let attached = "SELECT sql FROM sqlite_schema WHERE type IN ('index', 'trigger') \
                        AND lower(tbl_name) = lower($1) AND sql IS NOT NULL";
        let attached = self.query(attached, &[&info.name])?;
        let has_sequence = "SELECT count(*) FROM sqlite_schema WHERE name = 'sqlite_sequence'";
        let sequence = match self.number(has_sequence, &[])? {
            0 => None,
            _ => {
                let sql = "SELECT seq FROM sqlite_sequence WHERE name = $1";
                self.query(sql, &[&info.name])?.pop().and_then(|mut r| r.pop()?)
            }
        };

        self.execute(&sql, &[])?;
        let copy = format!(
            "INSERT INTO {} ({}) SELECT {} FROM {}",
            temporary.sql(),
            names.join(", "),
            selected.join(", "),
            table.sql()
        );
        self.execute(&strict(copy, &info.sql), &[])?;
        self.drop_table(table)?;
        let original = table.sibling(&info.name);
        self.rename(&temporary, &original)?;
        for statement in attached.into_iter().flatten().flatten() {
            self.execute(&statement, &[])?;
        }
        if let Some(sequence) = sequence {
            let sql = "UPDATE sqlite_sequence SET seq = max(seq, CAST($1 AS INTEGER)) \
                       WHERE name = $2";
            self.execute(sql, &[&sequence, &info.name])?;
        }
        Ok(())
    }

    /// Broken references, for every table with a foreign key from or to a target.
    fn broken_references(&mut self) -> Result<HashMap<String, u64>> {
        let sql =
            "SELECT DISTINCT m.name, lower(m.name), lower(f.\"table\") FROM sqlite_schema m, \
                   pragma_foreign_key_list(m.name) f WHERE m.type = 'table' \
                   AND m.name NOT LIKE '\\_elver\\_%' ESCAPE '\\'";
        let mut broken = HashMap::new();
        for row in self.query(sql, &[])? {
            let [Some(child), Some(from), Some(to)] = &row[..] else { continue };
            if !(self.targets.contains(from) || self.targets.contains(to)) {
                continue;
            }
            let count = "SELECT count(*) FROM pragma_foreign_key_check($1)";
            broken.insert(child.clone(), self.number(count, &[child])?);
        }
        Ok(broken)
    }
}

impl Dialect for Sqlite {
    fn execute(&mut self, sql: &str, params: &[&str]) -> Result<()> {
        let shared = locked(&self.shared)?;
        shared.intact()?;
        let done = shared.connection.execute(sql, rusqlite::params_from_iter(params));
        done.map(drop).map_err(db::failed)
    }

    fn query(&mut self, sql: &str, params: &[&str]) -> Result<Vec<Vec<Option<String>>>> {
        let shared = locked(&self.shared)?;
        shared.intact()?;
        db::query(&shared.connection, sql, params)
    }

    /// One lock for the whole database: it has one writer anyway, and a second run would only wait.
    fn lock(&mut self, targets: &[Table]) -> Result<()> {
        let path = self.settings.path.canonicalize()?;
        let mut name = path.into_os_string();
        name.push("-elver-lock");
        let file = File::options().write(true).create(true).truncate(false).open(&name)?;
        match file.try_lock() {
            Ok(()) => {}
            Err(TryLockError::WouldBlock) => {
                let why = "another Elver run is loading into this database; try again later";
                return Err(Error::new(ErrorClass::Transient, why));
            }
            Err(TryLockError::Error(e)) => return Err(e.into()),
        }
        self.lock = Some(file);
        // As SQLite's `lower` does it, which `broken_references` compares with.
        self.targets = targets.iter().map(|t| t.name.to_ascii_lowercase()).collect();
        writable(&locked(&self.shared)?.connection)
    }

    fn type_name(&self, ty: &T) -> String {
        types::name(ty)
    }

    fn describe(&mut self, table: &Table) -> Result<Option<Schema>> {
        Ok(self.info(table)?.map(|i| i.schema()))
    }

    fn tables(&mut self, like: &Table) -> Result<Vec<Table>> {
        let sql = "SELECT name FROM sqlite_schema WHERE type = 'table' \
                   AND lower(substr(name, 1, length($1))) = lower($1)";
        let rows = self.query(sql, &[&like.name])?;
        Ok(rows.into_iter().flatten().flatten().map(|name| like.sibling(name)).collect())
    }

    fn writer(&mut self, stage: &Stage, _: Slot, cancel: &Cancel) -> Result<Box<dyn StageWriter>> {
        // Rows appended straight into the user's table meet its declarations here.
        let target = match stage.direct {
            true => Some(self.existing(&stage.table)?),
            false => None,
        };
        if let Some(target) = &target {
            for field in &stage.schema.fields {
                if target.column(&field.name).is_some_and(|c| c.generated) {
                    let why = format!(
                        "column {:?} of {} is generated by the table, so it cannot be loaded; \
                         leave it out of the load, as in columns: [...] without it",
                        field.name,
                        quote(&target.name)
                    );
                    return Err(Error::new(ErrorClass::Schema, why));
                }
            }
        }
        let names: Vec<_> = stage.schema.fields.iter().map(|f| quote(&f.name)).collect();
        let checks = stage
            .schema
            .fields
            .iter()
            .map(|f| {
                let column = target.as_ref()?.column(&f.name)?;
                let numbers =
                    !matches!(types::affinity(&column.declared), Affinity::Text | Affinity::Blob);
                let check = match f.ty {
                    _ if column.alias => Check::NotNull,
                    T::Decimal { .. } | T::NumericText if numbers => Check::Number,
                    T::Text | T::Json if numbers => Check::Text,
                    _ => return None,
                };
                Some((check, refused(&stage.table.name, column)))
            })
            .collect();
        // One row for each statement: SQLite runs that faster than a list of many.
        let insert = format!(
            "INSERT INTO {} ({}) VALUES ({})",
            stage.table.sql(),
            names.join(", "),
            vec!["?"; names.len()].join(", ")
        );
        let insert = strict(insert, target.as_ref().map_or("", |t| &t.sql));
        let shared = locked(&self.shared)?;
        let interrupt = shared.connection.get_interrupt_handle();
        Ok(Box::new(Lane {
            shared: self.shared.clone(),
            insert,
            checks,
            direct: stage.direct,
            cancel: cancel.clone(),
            _interrupt: cancel.on_cancel(move || interrupt.interrupt()),
            written: 0,
        }))
    }

    fn resolve(&mut self, stream: &StreamId) -> Result<Table> {
        if let Some(n) = stream.namespace.as_deref().filter(|n| !n.eq_ignore_ascii_case("main")) {
            return Err(Error::config(format!(
                "SQLite has no schema {n:?}; give the stream a target name without one"
            )));
        }
        Ok(Table { namespace: None, name: stream.name.clone() })
    }

    fn ignores_case(&self) -> bool {
        true
    }

    fn begin(&mut self) -> Result<()> {
        locked(&self.shared)?.start()?;
        if locked(&self.shared)?.references.is_none() {
            let broken = self.broken_references()?;
            locked(&self.shared)?.references = Some(broken);
        }
        Ok(())
    }

    fn commit(&mut self) -> Result<()> {
        let before = locked(&self.shared)?.references.clone().unwrap_or_default();
        for (table, now) in self.broken_references()? {
            if now > before.get(&table).copied().unwrap_or(0) {
                let why = format!(
                    "this load would leave rows in {} whose foreign key points to nothing",
                    quote(&table)
                );
                return Err(Error::new(ErrorClass::BadData, why));
            }
        }
        let mut shared = locked(&self.shared)?;
        shared.intact()?;
        shared.wait(shared.busy_timeout)?;
        if let Err(e) = shared.connection.execute_batch("COMMIT") {
            return Err(uncommitted(e, !shared.connection.is_autocommit()));
        }
        (shared.open, shared.references) = (false, None);
        Ok(())
    }

    fn rollback(&mut self) -> Result<()> {
        let mut shared = locked(&self.shared)?;
        if !shared.connection.is_autocommit() {
            shared.connection.execute_batch("ROLLBACK").map_err(db::failed)?;
        }
        (shared.open, shared.references, shared.direct_rows) = (false, None, 0);
        shared.wait(shared.busy_timeout)?;
        Ok(())
    }

    fn create_stage(&mut self, stage: &Stage) -> Result<()> {
        locked(&self.shared)?.start()?;
        self.create_table(&stage.table, &stage.schema, &[])
    }

    fn alter(
        &mut self,
        table: &Table,
        _now: &Schema,
        _new: &Schema,
        changes: &[SchemaChange],
    ) -> Result<()> {
        let schema_error = |e: Error| match e.class {
            ErrorClass::Fatal => {
                let why = format!("SQLite cannot change {}: {}", table.sql(), e.message);
                Error::new(ErrorClass::Schema, why)
            }
            _ => e,
        };
        let mut widens = vec![];
        for change in changes {
            match change {
                SchemaChange::Widen { column, to } => {
                    widens.push((column.as_str(), to));
                    continue;
                }
                // A key column cannot always allow null, and then refuses one that turns up.
                SchemaChange::AllowNull { column }
                    if self
                        .existing(table)?
                        .column(column)
                        .is_none_or(|c| !c.not_null || c.in_key) =>
                {
                    continue
                }
                _ => {}
            }
            let sql = format!("ALTER TABLE {} {}", table.sql(), alteration(change, types::name));
            self.execute(&sql, &[]).map_err(schema_error)?;
        }
        if !widens.is_empty() {
            self.rebuild(table, &widens).map_err(schema_error)?;
        }
        Ok(())
    }

    fn direct(&self, _load: &StreamLoad) -> bool {
        true
    }

    fn finish_direct(&mut self, _target: &Table) -> Result<u64> {
        Ok(std::mem::take(&mut locked(&self.shared)?.direct_rows))
    }

    fn append(&mut self, load: &Apply) -> Result<()> {
        let (target, _) = self.check_values(load)?;
        let count = format!("SELECT count(*) FROM {}", load.staged.sql());
        let expected = self.number(&count, &[])?;
        let added = self.change(&strict(load.insert(), &target.sql))?;
        if added != expected {
            let why = format!(
                "{} took {added} of {expected} rows: a trigger or constraint on it skips rows",
                load.target.sql()
            );
            return Err(Error::new(ErrorClass::BadData, why));
        }
        Ok(())
    }

    fn merge(&mut self, load: &Apply) -> Result<()> {
        let (target, staged) = self.check_values(load)?;
        self.check_keys(load, &target, &staged)?;
        self.execute(&load.remove_duplicates(), &[])?;
        self.check_collations(load)?;
        let steps = [load.delete(), load.update(), Some(load.insert_missing())];
        for sql in steps.into_iter().flatten() {
            self.execute(&strict(sql, &target.sql), &[])?;
        }
        Ok(())
    }

    /// Only a table that is nothing but the columns we would give it can be dropped without losing
    /// something. Views and foreign keys name their tables, so they find the new one.
    fn can_swap(&mut self, _: &Table, target: &Table) -> Result<bool> {
        let info = self.existing(target)?;
        let extras = "SELECT (SELECT count(*) FROM pragma_index_list($1)) + (SELECT count(*) \
                      FROM sqlite_schema WHERE type = 'trigger' AND lower(tbl_name) = lower($1))";
        let columns = definitions(&info.schema(), &[], types::name);
        let plain = format!("CREATE TABLE {} ({columns})", quote(&info.name));
        Ok(self.number(extras, &[&info.name])? == 0 && info.sql == plain)
    }

    /// Under the old name exactly as it was written.
    fn swap(&mut self, new: &Table, target: &Table) -> Result<()> {
        let old = self.info(target)?.map(|old| target.sibling(old.name));
        self.drop_table(target)?;
        self.rename(new, old.as_ref().unwrap_or(target))
    }

    /// A delete trigger with `RAISE(IGNORE)` would keep rows a replace must remove.
    fn clear(&mut self, target: &Table) -> Result<()> {
        let count = format!("SELECT count(*) FROM {}", target.sql());
        let before = self.number(&count, &[])?;
        let deleted = self.change(&format!("DELETE FROM {}", target.sql()))?;
        let left = self.number(&count, &[])?;
        if deleted != before || left != 0 {
            let why = format!(
                "{} kept {left} of {before} rows a replace had to delete: a trigger on it \
                 skips deletes",
                target.sql()
            );
            return Err(Error::new(ErrorClass::BadData, why));
        }
        Ok(())
    }

    fn cast(&self, value: &str, from: &T, to: &T) -> String {
        match (from, to) {
            (T::Decimal { .. }, T::Decimal { scale, .. }) => {
                format!("elver_rescale({value}, {scale})")
            }
            (T::Int16 | T::Int32 | T::Int64, T::NumericText) => format!("CAST({value} AS TEXT)"),
            // SQLite's types belong to values, which already fit.
            _ => value.into(),
        }
    }

    fn sort_key(&self, column: &str, ty: &T) -> String {
        match ty {
            T::Decimal { .. } | T::NumericText => {
                format!("CAST({column} AS TEXT) COLLATE {DECIMAL_ORDER}")
            }
            _ => column.into(),
        }
    }
}

#[derive(Clone, Copy)]
enum Check {
    Number,
    Text,
    NotNull,
}

/// Inserts one lane's rows through the one connection.
struct Lane {
    shared: Arc<Mutex<Shared>>,
    insert: String,
    /// By column: what the target would change, and the error to give then.
    checks: Vec<Option<(Check, Error)>>,
    direct: bool,
    cancel: Cancel,
    _interrupt: elver_sdk::cancel::HookGuard,
    written: u64,
}

impl StageWriter for Lane {
    fn write(&mut self, batch: RecordBatch) -> Result<()> {
        self.cancel.check()?;
        let columns = batch.columns().iter().zip(batch.schema_ref().fields());
        // Which values are null is looked up once for the batch, not through the array each time.
        let columns: Vec<_> = columns
            .map(|(c, f)| Ok((Values::new(c.as_ref(), f.data_type())?, c.nulls())))
            .collect::<Result<_>>()?;
        let mut shared = locked(&self.shared)?;
        shared.intact()?;
        let mut scratch = String::new();
        let mut added = 0;
        {
            let mut statement =
                shared.connection.prepare_cached(&self.insert).map_err(db::failed)?;
            for row in 0..batch.num_rows() {
                for (i, ((values, nulls), check)) in columns.iter().zip(&self.checks).enumerate() {
                    let value = Some(row).filter(|&r| nulls.is_none_or(|n| n.is_valid(r)));
                    if let Some((check, refused)) = check {
                        let passes = match value {
                            Some(row) => values.passes(*check, row),
                            None => !matches!(check, Check::NotNull),
                        };
                        if !passes {
                            return Err(refused.clone());
                        }
                    }
                    values.bind(&mut statement, i + 1, value, &mut scratch)?;
                }
                added += statement.raw_execute().map_err(db::failed)? as u64;
            }
        }
        if self.direct {
            shared.direct_rows += added;
        }
        self.written += batch.num_rows() as u64;
        Ok(())
    }

    fn finish(self: Box<Self>) -> Result<u64> {
        Ok(self.written)
    }
}

/// One column of a batch.
enum Values<'a> {
    Bool(&'a BooleanArray),
    Int16(&'a Int16Array),
    Int32(&'a Int32Array),
    Int64(&'a Int64Array),
    Float32(&'a Float32Array),
    Float64(&'a Float64Array),
    Decimal(&'a Decimal128Array, i8),
    Text(&'a StringArray),
    Binary(&'a BinaryArray),
    Date(&'a Date32Array),
    Time(&'a Time64MicrosecondArray),
    Timestamp(&'a TimestampMicrosecondArray, bool),
    Uuid(&'a FixedSizeBinaryArray),
}

/// What a failed `COMMIT` means. `open` says that the transaction is still there.
fn uncommitted(e: rusqlite::Error, open: bool) -> Error {
    // SQLite needs space only before the step that makes a commit final, so a full disk is as good
    // a proof that nothing was committed as a transaction that is still open.
    let certain = open || e.sqlite_error_code() == Some(ErrorCode::DiskFull);
    let e = db::failed(e);
    match certain {
        true => e,
        false => Error::new(ErrorClass::CommitUnknown, e.message),
    }
}

fn unstorable(what: &str) -> Error {
    Error::new(ErrorClass::BadData, what)
}

impl<'a> Values<'a> {
    fn new(column: &'a dyn Array, ty: &DataType) -> Result<Self> {
        Ok(match ty {
            DataType::Boolean => Self::Bool(column.as_boolean()),
            DataType::Int16 => Self::Int16(column.as_primitive()),
            DataType::Int32 => Self::Int32(column.as_primitive()),
            DataType::Int64 => Self::Int64(column.as_primitive()),
            DataType::Float32 => Self::Float32(column.as_primitive()),
            DataType::Float64 => Self::Float64(column.as_primitive()),
            DataType::Decimal128(_, scale) => Self::Decimal(column.as_primitive(), *scale),
            DataType::Utf8 => Self::Text(column.as_string()),
            DataType::Binary => Self::Binary(column.as_binary()),
            DataType::Date32 => Self::Date(column.as_primitive()),
            DataType::Time64(TimeUnit::Microsecond) => Self::Time(column.as_primitive()),
            DataType::Timestamp(TimeUnit::Microsecond, zone) => {
                Self::Timestamp(column.as_primitive(), zone.is_some())
            }
            DataType::FixedSizeBinary(16) => Self::Uuid(column.as_fixed_size_binary()),
            other => return Err(Error::fatal(format!("{other} is not a lane type"))),
        })
    }

    /// Whether a column of the target keeps this value as it is.
    fn passes(&self, check: Check, row: usize) -> bool {
        match (check, self) {
            (Check::Number, Self::Text(a)) => types::number_keeps(a.value(row)),
            (Check::Number, Self::Decimal(a, scale)) => {
                let mut text = String::new();
                types::write_decimal(&mut text, a.value(row), *scale);
                types::number_keeps(&text)
            }
            (Check::Text, Self::Text(a)) => types::text_keeps(a.value(row)),
            _ => true,
        }
    }

    fn bind(
        &self,
        statement: &mut Statement,
        parameter: usize,
        row: Option<usize>,
        scratch: &mut String,
    ) -> Result<()> {
        let float = |v: f64| {
            // SQLite stores it as null.
            if v.is_nan() {
                return Err(unstorable("SQLite cannot store NaN"));
            }
            Ok(ValueRef::Real(v))
        };
        let unwritable = || unstorable("a date or time is outside the years 0000 to 9999");
        scratch.clear();
        // `None` is a null.
        let value = if let Some(row) = row {
            match self {
                Self::Bool(a) => ValueRef::Integer(a.value(row).into()),
                Self::Int16(a) => ValueRef::Integer(a.value(row).into()),
                Self::Int32(a) => ValueRef::Integer(a.value(row).into()),
                Self::Int64(a) => ValueRef::Integer(a.value(row)),
                Self::Float32(a) => float(a.value(row).into())?,
                Self::Float64(a) => float(a.value(row))?,
                Self::Decimal(a, scale) => {
                    types::write_decimal(scratch, a.value(row), *scale);
                    ValueRef::Text(scratch.as_bytes())
                }
                Self::Text(a) => ValueRef::Text(a.value(row).as_bytes()),
                Self::Binary(a) => ValueRef::Blob(a.value(row)),
                Self::Date(a) => {
                    if !types::write_date(scratch, a.value(row).into()) {
                        return Err(unwritable());
                    }
                    ValueRef::Text(scratch.as_bytes())
                }
                Self::Time(a) => {
                    let micros = a.value(row);
                    if !(0..86_400_000_000).contains(&micros) {
                        return Err(unstorable("a time of day is outside the day"));
                    }
                    types::write_time(scratch, micros);
                    ValueRef::Text(scratch.as_bytes())
                }
                Self::Timestamp(a, utc) => {
                    if !types::write_timestamp(scratch, a.value(row), *utc) {
                        return Err(unwritable());
                    }
                    ValueRef::Text(scratch.as_bytes())
                }
                Self::Uuid(a) => {
                    use std::fmt::Write;
                    for (i, byte) in a.value(row).iter().enumerate() {
                        let hyphen = if matches!(i, 4 | 6 | 8 | 10) { "-" } else { "" };
                        let _ = write!(scratch, "{hyphen}{byte:02x}");
                    }
                    ValueRef::Text(scratch.as_bytes())
                }
            }
        } else {
            ValueRef::Null
        };
        let bound = statement.raw_bind_parameter(parameter, value);
        bound.map_err(db::failed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rusqlite::ffi;

    #[test]
    fn only_a_commit_that_may_have_happened_is_unknown() {
        let class = |code, open| {
            let e = rusqlite::Error::SqliteFailure(ffi::Error::new(code), None);
            uncommitted(e, open).class
        };
        assert_eq!(class(ffi::SQLITE_FULL, false), ErrorClass::Fatal);
        assert_eq!(class(ffi::SQLITE_BUSY, true), ErrorClass::Transient);
        // Such as when the journal cannot be deleted, which is what makes a commit final.
        assert_eq!(class(ffi::SQLITE_IOERR_DELETE, false), ErrorClass::CommitUnknown);
    }
}
