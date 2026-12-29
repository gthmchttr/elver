//! The sink: the SDK's shared SQL sink, and how SQL Server differs.

use crate::catalog::{self, bracketed, named, Relation};
use crate::connection::{code, garbled, Connection};
use crate::encode::Rows;
use crate::settings::{Settings, SCHEMA};
use crate::table::{self, Fit};
use crate::types::{self, Chosen, EXACT};
use elver_sdk::arrow::record_batch::RecordBatch;
use elver_sdk::cancel::HookGuard;
use elver_sdk::protocol::{ColumnType as T, Field, Schema, SchemaChange, Slot, StreamId, DELETED};
use elver_sdk::sql::{hash, list, quote, Apply, Dialect, SqlTarget, Stage, Table, Tally};
use elver_sdk::{ByStream, Cancel, Error, ErrorClass, Result, Sink, StageWriter, Target};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// How long to wait for a load of the same table to end. A process that was killed is noticed
/// within a second or two; for one that is alive, waiting is up to the runner.
const PATIENCE: Duration = Duration::from_secs(3);
/// From how many rows on an append takes the table for itself, if that keeps no reader waiting.
const LARGE: u64 = 100_000;
/// The longest name of a table, schema or column, in units of UTF-16.
const NAME: usize = 128;

pub struct SqlServerSink {
    pub settings: Settings,
    /// Seconds to wait for others to release a table.
    pub timeouts: ByStream<i64>,
}

impl Sink for SqlServerSink {
    fn check(&self, cancel: &Cancel) -> Result<()> {
        Connection::open(&self.settings, cancel).map(drop)
    }

    fn lock(
        &self,
        pipeline: &str,
        streams: &[StreamId],
        run_id: &str,
        cancel: &Cancel,
    ) -> Result<Box<dyn Target>> {
        let timeouts = streams.iter().map(|s| self.timeouts.of(s).copied());
        let timeout = timeouts.collect::<Result<Vec<_>>>()?.into_iter().max().unwrap_or(300);
        let mut connection = Connection::open(&self.settings, cancel)?;
        let guard = connection.cut_on(cancel)?;
        connection.batch(&format!("SET LOCK_TIMEOUT {}", timeout * 1000))?;
        let sql = "SELECT is_read_committed_snapshot_on, \
                   CAST(CASE delayed_durability WHEN 2 THEN 1 ELSE 0 END AS bit), \
                   CAST(CASE DATABASEPROPERTYEX(name, 'Updateability') WHEN 'READ_WRITE' THEN 1 \
                    ELSE 0 END AS bit) FROM sys.databases WHERE database_id = DB_ID()";
        let row = connection.query(sql, &[])?.into_iter().next().ok_or_else(garbled)?;
        let is = |i: usize| row.get(i).is_some_and(|v| v.as_deref() == Some("1"));
        let (has_versions, is_lazy, is_writable) = (is(0), is(1), is(2));
        if !is_writable {
            let why = format!("the database {} can only be read", quote(&connection.database));
            return Err(Error::config(why));
        }
        let ignores_case = catalog::ignores_case(&mut connection)?;
        let db = Db {
            settings: self.settings.clone(),
            connection,
            has_versions,
            is_lazy,
            ignores_case,
            locks: vec![],
            stages: HashMap::new(),
            cancel: cancel.clone(),
            _guard: guard,
        };
        Ok(Box::new(SqlTarget::open(db, pipeline, streams, run_id)?))
    }
}

struct Db {
    /// For the connections of lanes.
    settings: Settings,
    /// Holds the locks and commits.
    connection: Connection,
    /// Others can read what was there before while rows change.
    has_versions: bool,
    /// The database never waits for the disk when it commits, whatever a transaction says.
    is_lazy: bool,
    ignores_case: bool,
    /// The names of the locks.
    locks: Vec<String>,
    /// For the staging tables made over this very connection. Whatever restarts the server ends the
    /// connection too, and these with it.
    stages: HashMap<Table, Arc<Staged>>,
    cancel: Cancel,
    _guard: HookGuard,
}

/// What lanes share about a staging table.
#[derive(Default)]
struct Staged {
    tally: Mutex<Tally>,
    /// Held while moving rows into it, which wants the table alone. Two that begin at the same time
    /// would keep each other from that.
    turn: Mutex<()>,
}

fn poisoned() -> Error {
    Error::fatal("a lane failed badly")
}

/// With parameters as this server writes them.
fn native(sql: &str) -> String {
    elver_sdk::sql::named(sql, |n| format!("@P{n}"))
}

fn bad_data(why: impl Into<String>) -> Error {
    Error::new(ErrorClass::BadData, why)
}

/// A staged value of a key as the target compares it.
struct Key {
    column: String,
    /// In the type and collation of the target.
    value: String,
    /// Different bytes may be the same for the server.
    is_vague: bool,
}

impl Db {
    fn is(&mut self, sql: &str) -> Result<bool> {
        Ok(self.connection.value(sql, &[])?.is_some_and(|v| v != "0"))
    }

    fn holds_locks(&mut self) -> Result<()> {
        for name in &self.locks {
            let sql = "SELECT APPLOCK_MODE('public', @P1, 'Session')";
            if self.connection.value(sql, &[name])?.as_deref() != Some("Exclusive") {
                return Err(Error::config(
                    "the lock on the target was lost. A proxy that hands each transaction to \
                     another connection does this; connect to the server directly",
                ));
            }
        }
        Ok(())
    }

    /// Runs a statement and says how many rows it changed itself, whatever triggers did.
    fn change(&mut self, sql: &str) -> Result<u64> {
        let rows = self.connection.query(&format!("{sql}; SELECT ROWCOUNT_BIG()"), &[])?;
        let count = rows.into_iter().next_back().into_iter().flatten().flatten().next();
        count.and_then(|v| v.parse().ok()).ok_or_else(garbled)
    }

    fn tally(&self, table: &Table) -> Result<Option<u64>> {
        let Some(stage) = self.stages.get(table) else { return Ok(None) };
        Ok(stage.tally.lock().map_err(|_| poisoned())?.rows())
    }

    /// Reads each value as what the column of the target holds, or fails if one would change on the
    /// way.
    fn guard(&mut self, load: &Apply) -> Result<(Apply, Relation)> {
        let relation = catalog::find(&mut self.connection, &load.target)?;
        let mut load = load.clone();
        let mut checks = vec![];
        for assign in &mut load.columns {
            let column = relation.column(&assign.column)?;
            let Fit { value, changes } = table::fit(column, &assign.value)?;
            checks.extend(changes.map(|when| (column, when)));
            assign.value = value;
        }
        if checks.is_empty() {
            return Ok((load, relation));
        }
        let cases = checks.iter().enumerate();
        let cases: Vec<_> = cases.map(|(i, (_, when))| format!("WHEN {when} THEN {i}")).collect();
        // Asked for the first row only, the server would not use all its processors.
        let sql = format!(
            "SELECT min(CASE {} END) FROM {} AS _elver_s",
            cases.join(" "),
            load.staged.sql()
        );
        let Some(found) = self.connection.value(&sql, &[])? else { return Ok((load, relation)) };
        let column = found.parse().ok().and_then(|i: usize| checks.get(i)).ok_or_else(garbled)?.0;
        Err(bad_data(format!(
            "a value of column {:?} does not fit {} without a change",
            column.name,
            table::full_type(column)
        )))
    }

    /// Two keys that differ may be the same for the server. Then one row would take the place of
    /// the other, and which one would be chance.
    fn check_keys(&mut self, load: &Apply, keys: &[Key]) -> Result<()> {
        if !keys.iter().any(|k| k.is_vague) {
            return Ok(());
        }
        let staged = load.staged.sql();
        let which = if load.changes { format!("WHERE \"{DELETED}\" = 0") } else { String::new() };
        let values: Vec<_> = keys.iter().map(|k| k.value.as_str()).collect();
        let sql = format!(
            "SELECT TOP (1) 1 FROM {staged} AS _elver_s {which} GROUP BY {} HAVING count_big(*) > 1",
            values.join(", ")
        );
        let names: Vec<_> = keys.iter().filter(|k| k.is_vague).map(|k| quote(&k.column)).collect();
        let error = |whose: &str| {
            bad_data(format!(
                "{whose} have different keys in {} that are the same for SQL Server, which ignores \
                 spaces and zero bytes at the end, and what the collation of the column ignores. \
                 The collation {EXACT} tells all other texts apart",
                names.join(" and ")
            ))
        };
        if self.is(&sql)? {
            return Err(error("two rows of the load"));
        }
        if load.fresh {
            return Ok(());
        }
        let differs = keys.iter().filter(|k| k.is_vague).map(|k| {
            let (old, new) = (format!("_elver_t.{}", quote(&k.column)), &k.value);
            let bytes = |v: &str| format!("CAST({v} AS varbinary(max))");
            format!("DATALENGTH({old}) <> DATALENGTH({new}) OR {} <> {}", bytes(&old), bytes(new))
        });
        let sql = format!(
            "SELECT TOP (1) 1 {} AND ({}) OPTION (MAXDOP 1)",
            both(load, keys, true),
            differs.collect::<Vec<_>>().join(" OR ")
        );
        match self.is(&sql)? {
            true => Err(error("a row of the load and one of the target")),
            false => Ok(()),
        }
    }

    /// Adds rows, also to columns whose numbers the server would choose.
    fn insert(&mut self, load: &Apply, relation: &Relation, sql: &str) -> Result<u64> {
        let given = |c: &catalog::Column| load.columns.iter().any(|a| a.column == c.name);
        if !relation.columns.iter().any(|c| c.is_identity && given(c)) {
            return self.change(sql);
        }
        let table = relation.table.sql();
        self.connection.batch(&format!("SET IDENTITY_INSERT {table} ON"))?;
        let done = self.change(sql);
        if !self.connection.is_lost() {
            self.connection.batch(&format!("SET IDENTITY_INSERT {table} OFF"))?;
        }
        done
    }

    /// Says what the columns hold, where the server has no type for it.
    fn mark_columns<'a>(
        &mut self,
        table: &Table,
        fields: impl Iterator<Item = (&'a str, &'a T)>,
    ) -> Result<()> {
        for (name, ty) in fields {
            if let Some(mark) = types::mark(ty) {
                self.connection.batch(&table::mark(table, name, mark))?;
            }
        }
        Ok(())
    }
}

/// Moves all staged rows. With the whole table locked, that takes less time and log.
fn insert(load: &Apply, alone: bool) -> String {
    format!(
        "INSERT INTO {}{} ({}) SELECT {} FROM {} AS _elver_s",
        load.target.sql(),
        if alone { " WITH (TABLOCK)" } else { "" },
        load.names(),
        load.values(),
        load.staged.sql()
    )
}

/// Where the keys of staged rows, or of those that are `kept`, meet the target.
fn both(load: &Apply, keys: &[Key], kept: bool) -> String {
    let same = keys.iter().map(|k| format!("_elver_t.{} = {}", quote(&k.column), k.value));
    let which = match (load.changes, kept) {
        (false, _) => String::new(),
        (true, kept) => format!("AND _elver_s.\"{DELETED}\" = {}", u8::from(!kept)),
    };
    format!(
        "FROM {} AS _elver_t JOIN {} AS _elver_s ON {} WHERE 1 = 1 {which}",
        load.target.sql(),
        load.staged.sql(),
        same.collect::<Vec<_>>().join(" AND ")
    )
}

/// The name of the lock of a table. It must stay the same between versions of this program.
fn lock_name(table: &Table) -> String {
    format!("elver:{:016x}", hash(&table.label().to_lowercase()))
}

impl Dialect for Db {
    fn execute(&mut self, sql: &str, params: &[&str]) -> Result<()> {
        match params {
            [] => self.connection.batch(sql),
            _ => self.connection.execute(&native(sql), params).map(drop),
        }
    }

    fn query(&mut self, sql: &str, params: &[&str]) -> Result<Vec<Vec<Option<String>>>> {
        self.connection.query(&native(sql), params)
    }

    /// Belongs to the connection, and outlives its transactions. If the client dies, the server
    /// first rolls back what it was doing. So whoever gets the lock next sees everything that a run
    /// before it has committed.
    fn lock(&mut self, targets: &[Table]) -> Result<()> {
        let deadline = Instant::now() + PATIENCE;
        let sql = "DECLARE @got int; EXEC @got = sp_getapplock @Resource = @P1, @LockMode = \
                   'Exclusive', @LockOwner = 'Session', @LockTimeout = 0; SELECT @got";
        for table in targets {
            let name = lock_name(table);
            loop {
                let got = self.connection.value(sql, &[&name])?;
                match got.as_deref().and_then(|v| v.parse::<i32>().ok()) {
                    Some(0..) => break,
                    Some(-1) => {}
                    _ => return Err(Error::fatal("the server refuses to lock the target")),
                }
                self.cancel.check()?;
                if Instant::now() > deadline {
                    let why = format!("{} is being loaded by another run", table.label());
                    return Err(Error::new(ErrorClass::Transient, why));
                }
                std::thread::sleep(Duration::from_millis(50));
            }
            self.locks.push(name);
        }
        Ok(())
    }

    fn type_name(&self, ty: &T) -> String {
        types::name(ty)
    }

    fn describe(&mut self, table: &Table) -> Result<Option<Schema>> {
        let Some(found) = catalog::look_for(&mut self.connection, table)? else { return Ok(None) };
        if found.is_view {
            let why = format!("{} is a view; load into a table", table.label());
            return Err(Error::config(why));
        }
        // What the server fills in may be left out of a load, so it is not required.
        let field = |c: &catalog::Column| {
            Ok(Field::new(&c.name, types::read(c, &Chosen::new())?, c.nullable || c.is_filled))
        };
        let fields = found.columns.iter().map(field).collect::<Result<_>>()?;
        Ok(Some(Schema { fields }))
    }

    fn exists(&mut self, table: &Table) -> Result<bool> {
        self.is(&format!("SELECT CAST(OBJECT_ID({}) AS bigint)", named(table)))
    }

    fn tables(&mut self, like: &Table) -> Result<Vec<Table>> {
        let length = like.name.encode_utf16().count();
        let sql = format!(
            "SELECT t.name FROM sys.tables AS t JOIN sys.schemas AS s ON s.schema_id = \
             t.schema_id WHERE s.name = @P1 AND LEFT(t.name, {length}) = @P2"
        );
        let schema = like.namespace.as_deref().unwrap_or_default();
        let rows = self.connection.query(&sql, &[schema, &like.name])?;
        Ok(rows.into_iter().flatten().flatten().map(|name| like.sibling(name)).collect())
    }

    fn writer(&mut self, stage: &Stage, _: Slot, cancel: &Cancel) -> Result<Box<dyn StageWriter>> {
        let staged = self.stages.get(&stage.table).cloned();
        let staged = staged.ok_or_else(|| Error::fatal("the staging table is not there"))?;
        staged.tally.lock().map_err(|_| poisoned())?.start();
        let mut connection = Connection::open(&self.settings, cancel)?;
        let guard = connection.cut_on(cancel)?;
        let short = table::create_short(SHORT, &catalog::find(&mut connection, &stage.table)?);
        Ok(Box::new(Lane {
            connection,
            table: bracketed(&stage.table),
            schema: stage.schema.clone(),
            rows: 0,
            staged,
            short,
            waiting: None,
            cancel: cancel.clone(),
            _guard: guard,
        }))
    }

    fn resolve(&mut self, stream: &StreamId) -> Result<Table> {
        let schema = stream.namespace.clone().unwrap_or_else(|| SCHEMA.into());
        for (what, name) in [("table", &stream.name), ("schema", &schema)] {
            if name.encode_utf16().count() > NAME {
                let why = format!("{what} name {name:?} is longer than {NAME} characters");
                return Err(Error::new(ErrorClass::Schema, why));
            }
        }
        if self.connection.value("SELECT SCHEMA_ID(@P1)", &[&schema])?.is_none() {
            self.connection.batch(&format!("CREATE SCHEMA {}", quote(&schema)))?;
        }
        Ok(Table { namespace: Some(schema), name: stream.name.clone() })
    }

    fn ignores_case(&self) -> bool {
        self.ignores_case
    }

    fn begin(&mut self) -> Result<()> {
        self.connection.batch("BEGIN TRANSACTION")
    }

    fn commit(&mut self) -> Result<()> {
        self.holds_locks()?;
        let sql = "COMMIT TRANSACTION WITH (DELAYED_DURABILITY = OFF)";
        let unknown = |e: Error| Error::new(ErrorClass::CommitUnknown, e.message);
        if let Err(e) = self.connection.batch(sql) {
            // A server that lives on and gives a reason did not commit.
            let is_refused = !self.connection.is_lost() && code(&e) != 0;
            return Err(if is_refused { e } else { unknown(e) });
        }
        match self.is_lazy {
            true => self.connection.batch("EXEC sys.sp_flush_log").map_err(unknown),
            false => Ok(()),
        }
    }

    fn rollback(&mut self) -> Result<()> {
        self.connection.batch("IF @@TRANCOUNT > 0 ROLLBACK")
    }

    fn create_receipts(&mut self, table: &Table) -> Result<()> {
        // Together with the number they are as long as an index allows.
        let name = |length: u32| format!("nvarchar({length}) COLLATE {EXACT} NOT NULL");
        let (pipeline, target, run) = (name(255), name(520), name(64));
        self.connection.batch(&format!(
            "CREATE TABLE {} (\"pipeline\" {pipeline}, \"target\" {target}, \"run_id\" {run}, \
             \"chunk\" bigint NOT NULL, \"last\" bit NOT NULL, \"rows\" bigint NOT NULL, \
             \"state\" nvarchar(max) NOT NULL, \"seq\" bigint NOT NULL, \
             \"committed_at\" datetimeoffset(6) NOT NULL, \
             PRIMARY KEY NONCLUSTERED (\"pipeline\", \"target\", \"run_id\", \"chunk\"))",
            table.sql()
        ))
    }

    fn create_table(&mut self, table: &Table, schema: &Schema, key: &[String]) -> Result<()> {
        self.connection.batch(&table::create(table, schema, key))?;
        self.mark_columns(table, schema.fields.iter().map(|f| (&*f.name, &f.ty)))
    }

    /// A heap, which several lanes can fill at the same time.
    fn create_stage(&mut self, stage: &Stage) -> Result<()> {
        if stage.key.is_empty() {
            self.create_table(&stage.table, &stage.schema, &[])?;
        } else {
            let target = catalog::look_for(&mut self.connection, &stage.target)?;
            let sql = table::create_stage(stage, target.as_ref());
            self.connection.batch(&sql)?;
        }
        self.stages.insert(stage.table.clone(), Arc::default());
        Ok(())
    }

    fn rename(&mut self, from: &Table, to: &Table) -> Result<()> {
        let sql =
            format!("EXEC sp_rename {}, {}, 'OBJECT'", named(from), catalog::literal(&to.name));
        self.connection.batch(&sql)
    }

    /// The target gets the rows of the new table and stays the table it is. With another table under
    /// its name, readers that come at this very moment would be told that there is none.
    fn swap(&mut self, new: &Table, target: &Table) -> Result<()> {
        if !self.exists(target)? {
            return self.rename(new, target);
        }
        let (new, target) = (new.sql(), target.sql());
        self.connection.batch(&format!("TRUNCATE TABLE {target}"))?;
        self.connection.batch(&format!("ALTER TABLE {new} SWITCH TO {target}"))?;
        self.connection.batch(&format!("DROP TABLE {new}"))
    }

    fn alter(
        &mut self,
        table: &Table,
        _: &Schema,
        _: &Schema,
        changes: &[SchemaChange],
    ) -> Result<()> {
        let relation = catalog::find(&mut self.connection, table)?;
        for sql in table::alterations(&relation, changes)? {
            self.connection.batch(&sql)?;
        }
        self.mark_columns(
            table,
            changes.iter().filter_map(|c| match c {
                SchemaChange::AddColumn { field } => Some((&*field.name, &field.ty)),
                SchemaChange::Widen { column, to } => Some((&**column, to)),
                SchemaChange::AllowNull { .. } => None,
            }),
        )
    }

    /// Counting reads the whole table. [`commit`](Self::commit) proves that the lock was never lost.
    fn staged(&mut self, stage: &Stage) -> Result<Option<u64>> {
        self.tally(&stage.table)
    }

    fn append(&mut self, load: &Apply) -> Result<()> {
        let (load, relation) = self.guard(load)?;
        // Nobody else is kept waiting that would not be anyway. For many rows, the server locks the
        // whole table sooner or later.
        let is_large = self.tally(&load.staged)?.is_some_and(|rows| rows >= LARGE);
        let is_heap = !relation.indexes.iter().any(|i| i.is_clustered);
        let alone = relation.rows == Some(0)
            || load.target.name.starts_with("_elver_")
            || (is_large && is_heap && self.has_versions);
        let moved = self.insert(&load, &relation, &insert(&load, alone))?;
        match self.tally(&load.staged)? {
            Some(staged) if staged != moved => {
                let why = format!("refusing to commit: {staged} rows were staged, {moved} moved");
                Err(Error::fatal(why))
            }
            _ => Ok(()),
        }
    }

    fn merge(&mut self, load: &Apply) -> Result<()> {
        let staged = load.staged.sql();
        // Rows whose keys only the server takes for the same stay, for `check_keys` to find.
        let stage = catalog::find(&mut self.connection, &load.staged)?;
        let mut same = vec![];
        for name in &load.key {
            same.push(quote(name));
            if types::is_vague(&stage.column(name)?.kind) {
                same.push(format!("DATALENGTH({})", quote(name)));
            }
        }
        self.change(&format!(
            "WITH _elver_d AS (SELECT row_number() OVER (PARTITION BY {} ORDER BY {}) AS _elver_n \
             FROM {staged}) DELETE FROM _elver_d WHERE _elver_n > 1",
            same.join(", "),
            load.newest_first
        ))?;

        let (load, relation) = self.guard(load)?;
        let keys = load.columns.iter().filter(|c| load.key.contains(&c.column));
        let keys = keys.map(|assign| {
            let column = relation.column(&assign.column)?;
            let is_vague = types::is_vague(&column.kind);
            Ok(Key { column: assign.column.clone(), value: assign.value.clone(), is_vague })
        });
        let keys: Vec<Key> = keys.collect::<Result<_>>()?;
        let kept = |and: &str| match load.changes {
            true => format!(" {and} _elver_s.\"{DELETED}\" = 0"),
            false => String::new(),
        };
        if load.fresh {
            self.check_keys(&load, &keys)?;
            // Sorting the rows afterwards takes far less time than keeping them in order.
            let key = relation.indexes.iter().find(|i| i.is_primary).ok_or_else(garbled)?;
            let table = load.target.sql();
            let name = quote(&key.name);
            self.connection.batch(&format!("ALTER TABLE {table} DROP CONSTRAINT {name}"))?;
            self.change(&(insert(&load, true) + &kept("WHERE")))?;
            return self.connection.batch(&table::add_key(&load.target, key));
        }

        // Each staged row is looked up in the target, and the server must know that it finds one at
        // most. It learns how many there are, too.
        if table::fits_index(&stage, &load.key) {
            let unique =
                if load.changes && keys.iter().any(|k| k.is_vague) { "" } else { "UNIQUE " };
            let name = quote(&format!("{}_key", load.staged.name));
            let index =
                format!("CREATE {unique}CLUSTERED INDEX {name} ON {staged} ({})", list(&load.key));
            // Two keys differ only in what the server ignores.
            let done = self.connection.batch(&index);
            if done.as_ref().is_err_and(|e| code(e) == 1505) {
                return Err(bad_data(format!(
                    "two keys in {} differ only in spaces or zero bytes at the end, which SQL \
                     Server ignores",
                    list(&load.key)
                )));
            }
            done?;
        }
        if load.changes {
            let both = both(&load, &keys, false);
            self.change(&format!("DELETE _elver_t {both} OPTION (MAXDOP 1)"))?;
        }
        self.check_keys(&load, &keys)?;
        let rest = load.columns.iter().filter(|c| !load.key.contains(&c.column));
        let set: Vec<_> =
            rest.map(|c| format!("_elver_t.{} = {}", quote(&c.column), c.value)).collect();
        if !set.is_empty() {
            let both = both(&load, &keys, true);
            let sql = format!("UPDATE _elver_t SET {} {both} OPTION (MAXDOP 1)", set.join(", "));
            self.change(&sql)?;
        }
        let same = keys.iter().map(|k| format!("_elver_t.{} = {}", quote(&k.column), k.value));
        let sql = format!(
            "{} WHERE NOT EXISTS (SELECT 1 FROM {} AS _elver_t WHERE {}){} OPTION (MAXDOP 1)",
            insert(&load, false),
            load.target.sql(),
            same.collect::<Vec<_>>().join(" AND "),
            kept("AND")
        );
        self.insert(&load, &relation, &sql)?;

        // An index may leave rows out without an error, if the user made it so.
        if table::drops_rows(&mut self.connection, &relation)? {
            let all = format!("SELECT count_big(*) FROM {staged} AS _elver_s{}", kept("WHERE"));
            let there = format!(
                "SELECT count_big(*) FROM {staged} AS _elver_s WHERE EXISTS (SELECT 1 FROM {} AS \
                 _elver_t WHERE {}){}",
                load.target.sql(),
                keys.iter()
                    .map(|k| format!("_elver_t.{} = {}", quote(&k.column), k.value))
                    .collect::<Vec<_>>()
                    .join(" AND "),
                kept("AND")
            );
            if self.connection.value(&all, &[])? != self.connection.value(&there, &[])? {
                return Err(bad_data(
                    "an index of the target with IGNORE_DUP_KEY left out rows of this load",
                ));
            }
        }
        Ok(())
    }

    /// Only if the new table is the same in everything but its rows, and nothing but queries refers
    /// to the old one.
    fn can_swap(&mut self, new: &Table, target: &Table) -> Result<bool> {
        let old = catalog::find(&mut self.connection, target)?;
        let new = catalog::find(&mut self.connection, new)?;
        Ok(table::same_columns(&old, &new) && !table::is_special(&mut self.connection, &old, &new)?)
    }

    fn clear(&mut self, target: &Table) -> Result<()> {
        let relation = catalog::find(&mut self.connection, target)?;
        let sql = format!(
            "SELECT DISTINCT OBJECT_SCHEMA_NAME(parent_object_id) + N'.' + \
             OBJECT_NAME(parent_object_id), CAST(CASE WHEN delete_referential_action = 0 THEN 0 \
             ELSE 1 END AS bit) FROM sys.foreign_keys WHERE referenced_object_id = {} \
             AND parent_object_id <> referenced_object_id",
            relation.id
        );
        let others = self.connection.query(&sql, &[])?;
        let changed = others.iter().filter(|o| o[1].as_deref() == Some("1"));
        let changed: Vec<_> = changed.filter_map(|o| o[0].clone()).collect();
        if !changed.is_empty() {
            return Err(Error::config(format!(
                "replacing {} would delete or change the rows of {} that refer to it with ON \
                 DELETE; use merge, or change those foreign keys",
                target.label(),
                changed.join(", ")
            )));
        }
        // Faster, but nobody can read the old rows meanwhile, and nobody else is told.
        let quick = !self.has_versions
            && others.is_empty()
            && relation.tracked.is_none()
            && !table::keeps_rows(&mut self.connection, &relation)?;
        let what = if quick { "TRUNCATE TABLE" } else { "DELETE FROM" };
        self.connection.batch(&format!("{what} {}", target.sql()))
    }

    fn now(&self) -> &str {
        "SYSDATETIMEOFFSET()"
    }

    fn count_of(&self, what: &str) -> String {
        format!("count_big({what})")
    }

    fn as_text(&self, value: &str) -> String {
        format!("CAST({value} AS nvarchar(max))")
    }

    /// Nulls are below everything.
    fn newest(&self, value: &str) -> String {
        format!("{value} DESC")
    }

    /// The server turns a number into a wider one by itself.
    fn cast(&self, value: &str, _: &T, to: &T) -> String {
        match to {
            T::NumericText => format!("CAST({value} AS varchar(max))"),
            _ => value.into(),
        }
    }

    fn sort_key(&self, column: &str, ty: &T) -> String {
        if types::is_long_number(ty) {
            table::number_order(column)
        } else {
            column.into()
        }
    }
}

/// Writes into a staging table. The server takes longer to load a column without a
/// limit as one with a limit, or to copy the one to the other. So rows with short values take the
/// way through a temporary table.
struct Lane {
    connection: Connection,
    table: String,
    schema: Schema,
    rows: u64,
    staged: Arc<Staged>,
    /// Makes the temporary table. `None` if all columns have limits anyway.
    short: Option<String>,
    /// Rows in it, once it was made.
    waiting: Option<u64>,
    cancel: Cancel,
    _guard: HookGuard,
}

/// The temporary table of a lane. Only its connection sees it, and it ends with that.
const SHORT: &str = "#_elver_short";
/// For fewer rows at a time it is not worth it.
const MANY: usize = 1000;
/// How many rows wait there at most, except for one batch.
const WAITING: u64 = 200_000;

impl Lane {
    /// Moves what waits.
    fn flush(&mut self) -> Result<()> {
        let Some(waiting @ 1..) = self.waiting else { return Ok(()) };
        let _turn = self.staged.turn.lock().map_err(|_| poisoned())?;
        let (table, connection) = (&self.table, &mut self.connection);
        let sql = format!("INSERT INTO {table} WITH (TABLOCK) SELECT * FROM {SHORT}");
        let moved = connection.execute(&sql, &[])?;
        if moved != waiting {
            return Err(Error::fatal(format!("{waiting} rows were loaded, but {moved} moved")));
        }
        connection.batch(&format!("TRUNCATE TABLE {SHORT}"))?;
        self.waiting = Some(0);
        Ok(())
    }
}

impl StageWriter for Lane {
    fn write(&mut self, batch: RecordBatch) -> Result<()> {
        self.cancel.check()?;
        let rows = Rows::new(&batch, &self.schema);
        let mut rest: Vec<_> = (0..batch.num_rows()).collect();
        if let Some(create) = self.short.as_ref().filter(|_| rest.len() >= MANY) {
            let short;
            (short, rest) = rows.split(rest, table::SHORT);
            if self.waiting.is_none() {
                self.connection.batch(create)?;
            }
            let more = short.len() as u64;
            self.connection.load(SHORT, &rows, short)?;
            self.waiting = Some(self.waiting.unwrap_or(0) + more);
        }
        self.connection.load(&self.table, &rows, rest)?;
        self.rows += batch.num_rows() as u64;
        match self.waiting {
            Some(WAITING..) => self.flush(),
            _ => Ok(()),
        }
    }

    fn finish(mut self: Box<Self>) -> Result<u64> {
        self.flush()?;
        self.staged.tally.lock().map_err(|_| poisoned())?.finish(self.rows);
        Ok(self.rows)
    }
}
