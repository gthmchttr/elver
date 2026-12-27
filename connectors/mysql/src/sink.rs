//! The sink: the SDK's shared SQL sink, and how MySQL and MariaDB differ.

use crate::catalog::{self, Column, Relation, ROW};
use crate::encode::{Form, Rows};
use crate::load::{self, Loader};
use crate::settings::Settings;
use crate::table::{self, LOADED};
use crate::types;
use crate::wire::{code, was_stopped, Connection, Version};
use elver_sdk::arrow::record_batch::RecordBatch;
use elver_sdk::cancel::HookGuard;
use elver_sdk::protocol::{
    ColumnType as T, Field, Schema, SchemaChange, Slot, StreamId, StreamLoad,
};
use elver_sdk::sql::{
    hash, literal, quote, Apply, Ddl, Dialect, SqlTarget, Stage, Swap, Table, Tally,
};
use elver_sdk::{ByStream, Cancel, Error, ErrorClass, Result, Sink, StageWriter, Target};
use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

/// How long to wait for a load of the same table to end. A process that was killed is noticed
/// within a second or two; for one that is alive, waiting is up to the runner.
const PATIENCE: Duration = Duration::from_secs(3);
/// Seconds that a statement which changes a table waits at once. Everybody who comes after it
/// waits too, so others get a turn in between.
const ROUND: i64 = 5;
/// The longest name of a table, database or column, in characters.
const NAME: usize = 64;
/// Bits of a row's number that count the rows of one partition.
const ROW_BITS: u32 = 40;

pub struct MySqlSink {
    pub settings: Settings,
    pub tables: ByStream<Options>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Bulk {
    Auto,
    LoadData,
    Insert,
}

/// What each table may have for itself.
#[derive(Debug, Clone, Copy)]
pub struct Options {
    /// New JSON columns are text, which keeps every byte.
    pub json_as_text: bool,
    pub bulk: Bulk,
    /// Seconds to wait for others to release a table.
    pub lock_timeout: i64,
}

impl Sink for MySqlSink {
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
        let options: Vec<Options> =
            streams.iter().map(|s| self.tables.of(s).copied()).collect::<Result<_>>()?;
        let mut connection = Connection::open(&self.settings, cancel)?;
        let first = connection
            .query("SELECT @@GLOBAL.local_infile, @@lower_case_table_names", &[])?
            .pop()
            .unwrap_or_default();
        let is_on = |i: usize| first.get(i).cloned().flatten().is_some_and(|v| v != "0");
        let (local_infile, ignores_case) = (is_on(0), is_on(1));
        if !local_infile && options.iter().any(|o| o.bulk == Bulk::LoadData) {
            return Err(Error::config(
                "the server does not allow LOAD DATA LOCAL; set its variable local_infile to ON, \
                 or `bulk` to auto or insert",
            ));
        }
        if !local_infile && options.iter().any(|o| o.bulk == Bulk::Auto) {
            eprintln!(
                "the server does not allow LOAD DATA LOCAL, so rows go in with INSERT, which is \
                 slower; set its variable local_infile to ON for speed"
            );
        }
        let lock_timeout = options.iter().map(|o| o.lock_timeout).max().unwrap_or(300);
        connection.execute(&format!(
            "SET lock_wait_timeout = {lock_timeout}, innodb_lock_wait_timeout = {lock_timeout}"
        ))?;
        if connection.version.is_maria() {
            // Otherwise a merge into a table without a fitting index reads it once per row.
            connection.execute("SET join_cache_level = 4, join_buffer_size = 33554432, join_buffer_space_limit = 134217728")?;
        }
        let canceller = connection.canceller();
        let db = Db {
            settings: connection.same_server(),
            version: connection.version,
            shared: Arc::new(Mutex::new(Shared { connection, rows: None })),
            default: self.settings.database().map(Into::into),
            streams: streams.iter().cloned().zip(options).collect(),
            options: HashMap::new(),
            local_infile,
            ignores_case,
            lock_timeout,
            cancel: cancel.clone(),
            lock: None,
            data: None,
            direct: Mutex::new(None),
            tallies: HashMap::new(),
            _guard: cancel.on_cancel(move || canceller.cancel()),
        };
        Ok(Box::new(SqlTarget::open(db, pipeline, streams, run_id)?))
    }
}

/// The connection that holds the locks and commits. Lanes share it while they append directly.
struct Shared {
    connection: Connection,
    /// How many rows a `LOAD DATA` into the target was sent, while one is under way.
    rows: Option<u64>,
}

struct Db {
    shared: Arc<Mutex<Shared>>,
    /// For the connections of lanes, to the very same server.
    settings: Settings,
    version: Version,
    /// The database of streams that name none.
    default: Option<String>,
    streams: HashMap<StreamId, Options>,
    options: HashMap<Table, Options>,
    local_infile: bool,
    ignores_case: bool,
    lock_timeout: i64,
    cancel: Cancel,
    /// The name of one of the locks.
    lock: Option<String>,
    /// The first one asked for: if a load goes straight into its target, that is this one.
    data: Option<Table>,
    /// Whether the append under way goes straight into its target, once that was decided.
    direct: Mutex<Option<bool>>,
    /// For the staging tables made over this very connection. Whatever restarts the server ends the
    /// connection too, and these with it.
    tallies: HashMap<Table, Arc<Mutex<Tally>>>,
    _guard: HookGuard,
}

fn poisoned() -> Error {
    Error::fatal("a lane failed badly while it used the connection")
}

fn share(shared: &Mutex<Shared>) -> Result<MutexGuard<'_, Shared>> {
    shared.lock().map_err(|_| poisoned())
}

/// The name of the lock of a table. It must stay the same between versions of this program.
fn lock_name(table: &Table) -> String {
    format!("elver:{:016x}", hash(&table.label().to_lowercase()))
}

/// The error of a statement that makes a load visible. Unless the server lives on and says what is
/// wrong with the statement, only a look at the tables can tell what became of it.
fn undecided(connection: &Connection, e: Error) -> Error {
    if !connection.is_lost() && !was_stopped(&e) && e.class != ErrorClass::Fatal {
        return e;
    }
    Error::new(ErrorClass::CommitUnknown, e.message)
}

/// A staged value of a key as the target compares it, if that is not by its bytes.
struct Key<'a> {
    column: &'a Column,
    /// In the character set and collation of the target.
    value: String,
    collation: Option<&'a str>,
}

impl Db {
    fn shared(&self) -> Result<MutexGuard<'_, Shared>> {
        share(&self.shared)
    }

    fn one(&self, sql: &str, params: &[&str]) -> Result<Option<String>> {
        let rows = self.shared()?.connection.query(sql, params)?;
        Ok(rows.into_iter().next().and_then(|r| r.into_iter().next()).flatten())
    }

    fn is(&self, sql: &str, params: &[&str]) -> Result<bool> {
        Ok(self.one(sql, params)?.is_some_and(|v| v != "0"))
    }

    fn look_for(&self, table: &Table) -> Result<Option<Relation>> {
        catalog::look_for(&mut self.shared()?.connection, table)
    }

    fn find(&self, table: &Table) -> Result<Relation> {
        catalog::find(&mut self.shared()?.connection, table)
    }

    /// The names of types in this table.
    fn names(&self, table: &Table) -> impl Fn(&T) -> String {
        let as_text = self.options.get(table).is_some_and(|o| o.json_as_text);
        let version = self.version;
        move |ty| types::name(ty, version, as_text)
    }

    fn form(&self, table: &Table) -> Form {
        let insert = self.options.get(table).is_some_and(|o| o.bulk == Bulk::Insert);
        if insert || !self.local_infile {
            Form::Values
        } else {
            Form::Lines
        }
    }

    fn shown(&self, table: &Table) -> Result<String> {
        let rows =
            self.shared()?.connection.query(&format!("SHOW CREATE TABLE {}", table.sql()), &[])?;
        let shown = rows.into_iter().flatten().nth(1).flatten();
        shown.ok_or_else(|| Error::fatal(format!("{} cannot be read", table.label())))
    }

    fn holds_lock(&self) -> Result<()> {
        let Some(name) = &self.lock else { return Ok(()) };
        if self.is("SELECT IS_USED_LOCK($1) = CONNECTION_ID()", &[name])? {
            return Ok(());
        }
        Err(Error::config(
            "the lock on the target was lost. A proxy that hands each transaction to another \
             connection does this; connect to the server directly",
        ))
    }

    /// Runs a statement that changes tables. It has to wait until nobody uses them.
    fn patiently(&self, sql: &str, rounds: Duration) -> Result<()> {
        let mut shared = self.shared()?;
        let db = &mut shared.connection;
        db.execute(&format!("SET lock_wait_timeout = {}", ROUND.min(self.lock_timeout)))?;
        let deadline = Instant::now() + rounds;
        let done = loop {
            let done = db.execute(sql);
            let again = done.as_ref().is_err_and(|e| code(e) == 1205);
            if !again || Instant::now() >= deadline || self.cancel.check().is_err() {
                break done;
            }
            std::thread::sleep(Duration::from_secs(1));
        };
        // Whoever uses the connection next finds out if this failed.
        let _ = db.execute(&format!("SET lock_wait_timeout = {}", self.lock_timeout));
        done.map(drop)
    }

    fn change(&self, sql: &str) -> Result<()> {
        self.patiently(sql, Duration::from_secs(self.lock_timeout as u64))
    }

    fn tally(&self, table: &Table) -> Result<Option<u64>> {
        let Some(tally) = self.tallies.get(table) else { return Ok(None) };
        Ok(tally.lock().map_err(|_| poisoned())?.rows())
    }

    /// Does every column of the load go into one that keeps its values as they are?
    fn takes(&self, relation: &Relation, fields: &[Field]) -> bool {
        fields.iter().all(|f| {
            let column = relation.columns.iter().find(|c| c.name == f.name);
            column.is_some_and(|c| table::is_exact(c, &f.ty))
        })
    }

    fn goes_direct(&self, load: &StreamLoad) -> Result<bool> {
        let Some(target) = &self.data else { return Ok(false) };
        if self.form(target) == Form::Values {
            return Ok(false);
        }
        let Some(relation) = self.look_for(target)? else { return Ok(false) };
        Ok(relation.has_snapshots && self.takes(&relation, &load.lane_schema()?.fields))
    }

    /// Runs one step of a load, and refuses if the server would change a value to make it fit.
    fn apply(&self, sql: &str) -> Result<u64> {
        let mut shared = self.shared()?;
        let done = shared.connection.execute(sql)?;
        match load::warning(&mut shared.connection, done)? {
            Some(e) => Err(e),
            None => Ok(done.rows),
        }
    }

    /// Makes every value fit the type of its column, or fails. The server fails by itself if a value
    /// is too long or too large, but it rounds without a word.
    fn guard(&self, load: &Apply) -> Result<(Apply, Relation)> {
        let relation = self.find(&load.target)?;
        if !relation.has_snapshots {
            let why = format!(
                "table {} has a storage engine without transactions, so a load could be left half \
                 done; convert it with ALTER TABLE ... ENGINE=InnoDB",
                load.target.label()
            );
            return Err(Error::config(why));
        }
        let staged = self.find(&load.staged)?;
        let mut load = load.clone();
        for assign in &mut load.columns {
            let column = relation.column(&assign.column)?;
            let value = assign.value.clone();
            let digits = |c: &Column| c.fraction.unwrap_or(0);
            let scale = |c: &Column| c.scale.unwrap_or(0);
            let from = staged.columns.iter().find(|c| c.name == assign.column);
            let bad = match &*column.kind {
                "datetime" | "timestamp" | "time" if digits(column) < 6 => {
                    let unit = 10u32.pow(6 - digits(column));
                    Some(format!("MICROSECOND({value}) % {unit} <> 0"))
                }
                "decimal" if from.is_some_and(|f| scale(f) > scale(column)) => {
                    Some(format!("ROUND({value}, {}) <> {value}", scale(column)))
                }
                "float" | "double" if column.scale.is_some() => {
                    Some(format!("ROUND({value}, {}) <> {value}", scale(column)))
                }
                // A small number would mean a year of this or the last century.
                "year" => Some(format!("{value} NOT BETWEEN 1901 AND 2155 AND {value} <> 0")),
                _ => None,
            };
            if let Some(bad) = bad {
                let sql =
                    format!("SELECT 1 FROM {} AS _elver_s WHERE {bad} LIMIT 1", load.staged.sql());
                if self.is(&sql, &[])? {
                    let why = format!(
                        "a value of column {:?} does not fit {} without a change",
                        column.name, column.ty
                    );
                    return Err(Error::new(ErrorClass::BadData, why));
                }
            }
            assign.value = match &*column.kind {
                "vector" if self.version.is_maria() => format!("VEC_FromText({value})"),
                "vector" => format!("STRING_TO_VECTOR({value})"),
                kind if types::is_geometry(kind) && self.version.is_maria() => {
                    format!("ST_GeomFromWKB({value})")
                }
                kind if types::is_geometry(kind) => format!(
                    "ST_GeomFromWKB({value}, {}, 'axis-order=long-lat')",
                    column.srid.unwrap_or(0)
                ),
                _ => value,
            };
        }
        Ok((load, relation))
    }

    /// The columns that identify a row, and how the target compares them.
    fn keys<'a>(&self, load: &Apply, relation: &'a Relation) -> Result<Vec<Key<'a>>> {
        let mut keys = vec![];
        for assign in load.columns.iter().filter(|c| load.key.contains(&c.column)) {
            let column = relation.column(&assign.column)?;
            let mut key = Key { column, value: assign.value.clone(), collation: None };
            if let (Some(charset), Some(collation)) = (&column.charset, &column.collation) {
                if charset != "utf8mb4" || !types::is_exact(collation) {
                    let value = &assign.value;
                    key.value = format!("CONVERT({value} USING {charset}) COLLATE {collation}");
                    key.collation = Some(collation);
                }
                if !charset.starts_with("utf8") {
                    let value = &assign.value;
                    let sql = format!(
                        "SELECT 1 FROM {} AS _elver_s WHERE \
                         CAST(CONVERT(CONVERT({value} USING {charset}) USING utf8mb4) AS BINARY) \
                         <> CAST({value} AS BINARY) LIMIT 1",
                        load.staged.sql()
                    );
                    if self.is(&sql, &[])? {
                        let why = format!(
                            "key column {:?} has letters that its character set {charset} does \
                             not have",
                            column.name
                        );
                        return Err(Error::new(ErrorClass::BadData, why));
                    }
                }
            }
            keys.push(key);
        }
        Ok(keys)
    }

    /// Two keys that differ may be the same for the target. Which one wins would be chance.
    fn check_keys(&self, load: &Apply, keys: &[Key]) -> Result<()> {
        let named = |k: &Key| k.collation.map(|c| format!("{:?} ({c})", k.column.name));
        let named: Vec<_> = keys.iter().filter_map(named).collect();
        if named.is_empty() {
            return Ok(());
        }
        let values: Vec<_> = keys.iter().map(|k| k.value.as_str()).collect();
        let sql = format!(
            "SELECT 1 FROM {} AS _elver_s GROUP BY {} HAVING count(*) > 1 LIMIT 1",
            load.staged.sql(),
            values.join(", ")
        );
        if !self.is(&sql, &[])? {
            return Ok(());
        }
        let why = format!(
            "two rows have different keys that are the same for the target, because of the \
             collation of {}; give the column the collation {}",
            named.join(" and "),
            types::exact(self.version)
        );
        Err(Error::new(ErrorClass::BadData, why))
    }

    /// Whether `ON DUPLICATE KEY UPDATE` changes the rows with these keys and no others.
    fn upserts(&self, load: &Apply, relation: &Relation) -> Result<bool> {
        let key = &relation.primary_key;
        let same = key.len() == load.key.len() && key.iter().all(|k| load.key.contains(k));
        let whole = |i: &catalog::Index| i.columns.iter().all(|c| c.1.is_none());
        let mut unique = relation.indexes.iter().filter(|i| i.unique);
        let only = unique.next().is_some_and(whole) && unique.next().is_none();
        // It counts as an insert first, which these would notice.
        let loaded = |c: &Column| load.columns.iter().any(|a| a.column == c.name);
        let complete = relation.columns.iter().all(|c| c.nullable || c.filled || loaded(c));
        Ok(same && only && complete && !self.has_triggers(&load.target)?)
    }

    fn has_triggers(&self, table: &Table) -> Result<bool> {
        let sql = "SELECT count(*) FROM information_schema.triggers \
                   WHERE event_object_schema = $1 AND event_object_table = $2";
        self.is(sql, &[table.namespace.as_deref().unwrap_or_default(), &table.name])
    }

    /// Tables that refer to this one, or that it refers to.
    fn related(&self, table: &Table, which: &str) -> Result<Option<String>> {
        let sql = format!(
            "SELECT GROUP_CONCAT(DISTINCT constraint_schema, '.', table_name SEPARATOR ', ') \
             FROM information_schema.referential_constraints WHERE {which}"
        );
        self.one(&sql, &[table.namespace.as_deref().unwrap_or_default(), &table.name])
    }
}

impl Dialect for Db {
    fn execute(&mut self, sql: &str, params: &[&str]) -> Result<()> {
        self.shared()?.connection.run(sql, params).map(drop)
    }

    fn query(&mut self, sql: &str, params: &[&str]) -> Result<Vec<Vec<Option<String>>>> {
        self.shared()?.connection.query(sql, params)
    }

    /// Belongs to the connection. If its client dies, the server first ends what it is doing. So
    /// whoever gets the lock next sees everything that a run before it has committed.
    fn lock(&mut self, targets: &[Table]) -> Result<()> {
        let deadline = Instant::now() + PATIENCE;
        for table in targets {
            let name = lock_name(table);
            while !self.is("SELECT GET_LOCK($1, 0)", &[&name])? {
                self.cancel.check()?;
                if Instant::now() > deadline {
                    let holder = self.one("SELECT IS_USED_LOCK($1)", &[&name])?;
                    let holder = holder.map_or("another".into(), |id| format!("connection {id}"));
                    return Err(Error::new(
                        ErrorClass::Transient,
                        format!("{} is being loaded by another run ({holder})", table.label()),
                    ));
                }
                std::thread::sleep(Duration::from_millis(50));
            }
            self.lock = Some(name);
        }
        Ok(())
    }

    fn type_name(&self, ty: &T) -> String {
        types::name(ty, self.version, false)
    }

    fn describe(&mut self, table: &Table) -> Result<Option<Schema>> {
        let Some(found) = self.look_for(table)? else { return Ok(None) };
        if found.is_view {
            let why = format!("{} is a view; load into a table", table.label());
            return Err(Error::config(why));
        }
        // What the server fills in may be left out of a load, so it is not required.
        let field = |c: &Column| {
            Ok(Field::new(&c.name, types::read(c, &types::Chosen::new())?, c.nullable || c.filled))
        };
        let fields = found.columns.iter().map(field).collect::<Result<_>>()?;
        Ok(Some(Schema { fields }))
    }

    fn exists(&mut self, table: &Table) -> Result<bool> {
        let found = self.tables_named(table, "table_name = $2")?;
        Ok(found.iter().any(|t| t.name == table.name || self.ignores_case))
    }

    fn tables(&mut self, like: &Table) -> Result<Vec<Table>> {
        let length = like.name.chars().count();
        self.tables_named(like, &format!("LEFT(table_name, {length}) = $2"))
    }

    fn writer(
        &mut self,
        stage: &Stage,
        slot: Slot,
        cancel: &Cancel,
    ) -> Result<Box<dyn StageWriter>> {
        let schema = stage.schema.clone();
        if stage.direct {
            let mut shared = self.shared()?;
            if shared.rows.is_none() {
                shared.connection.start_load(&load::load_data(&stage.table, &schema, None))?;
                shared.rows = Some(0);
            }
            let shared = self.shared.clone();
            return Ok(Box::new(Direct { shared, schema, rows: 0, cancel: cancel.clone() }));
        }
        let numbered = is_numbered(stage);
        if slot.partition >> (63 - ROW_BITS) > 0 {
            return Err(Error::fatal("too many partitions"));
        }
        let tally = self.tallies.get(&stage.table).cloned();
        if let Some(tally) = &tally {
            tally.lock().map_err(|_| poisoned())?.start();
        }
        let connection = Connection::open(&self.settings, cancel)?;
        let guard = connection.cut_on(cancel)?;
        let number = numbered.then_some(ROW);
        let form = self.form(&stage.target);
        Ok(Box::new(Lane {
            loader: Loader::new(connection, form, &stage.table, &schema, number)?,
            schema,
            next: numbered.then_some((i64::from(slot.partition) << ROW_BITS) + 1),
            tally,
            cancel: cancel.clone(),
            _guard: guard,
        }))
    }

    fn resolve(&mut self, stream: &StreamId) -> Result<Table> {
        let database = stream.namespace.clone().or(self.default.clone()).ok_or_else(|| {
            let why = format!("write the database before {:?}, or set `database`", stream.name);
            Error::config(why)
        })?;
        for (what, name) in [("table", &stream.name), ("database", &database)] {
            if name.chars().count() > NAME {
                let why = format!("{what} name {name:?} is longer than {NAME} characters");
                return Err(Error::new(ErrorClass::Schema, why));
            }
        }
        let sql = "SELECT count(*) FROM information_schema.schemata WHERE schema_name = $1";
        if !self.is(sql, &[&database])? {
            let create = "CREATE DATABASE IF NOT EXISTS";
            let sql = format!("{create} {} CHARACTER SET utf8mb4", quote(&database));
            self.execute(&sql, &[])?;
        }
        let table = Table { namespace: Some(database), name: stream.name.clone() };
        if let Some(options) = self.streams.get(stream) {
            self.options.insert(table.clone(), *options);
        }
        self.data.get_or_insert_with(|| table.clone());
        Ok(table)
    }

    /// Columns never depend on case.
    fn ignores_case(&self) -> bool {
        true
    }

    fn ignores_case_of_tables(&self) -> bool {
        self.ignores_case
    }

    fn ddl(&self) -> Ddl {
        Ddl::Separate
    }

    fn begin(&mut self) -> Result<()> {
        self.execute("START TRANSACTION", &[])
    }

    fn commit(&mut self) -> Result<()> {
        *self.direct.lock().map_err(|_| poisoned())? = None;
        self.holds_lock()?;
        let mut shared = self.shared()?;
        let done = shared.connection.execute("COMMIT");
        done.map(drop).map_err(|e| undecided(&shared.connection, e))
    }

    fn rollback(&mut self) -> Result<()> {
        *self.direct.lock().map_err(|_| poisoned())? = None;
        let mut shared = self.shared()?;
        if shared.rows.take().is_some() {
            // Whatever the server thinks of the rows, they go.
            let _ = shared.connection.end_load();
        }
        let end = |shared: &mut Shared| shared.connection.execute("ROLLBACK").map(drop);
        // A request to stop may arrive after what it was meant for has ended.
        end(&mut shared).or_else(|e| if was_stopped(&e) { end(&mut shared) } else { Err(e) })
    }

    fn create_receipts(&mut self, table: &Table) -> Result<()> {
        let ty = |t| self.type_name(&t);
        let (text, int, bool) = (ty(T::Text), ty(T::Int64), ty(T::Bool));
        let time = ty(T::Timestamp { utc: true });
        // As long as an index allows.
        let name = "VARCHAR(255)";
        let sql = format!(
            "CREATE TABLE {} (\"pipeline\" {name} NOT NULL, \"target\" {name} NOT NULL, \
             \"run_id\" {name} NOT NULL, \"chunk\" {int} NOT NULL, \"last\" {bool} NOT NULL, \
             \"rows\" {int} NOT NULL, \"state\" {text} NOT NULL, \"seq\" {int} NOT NULL, \
             \"committed_at\" {time} NOT NULL, \
             PRIMARY KEY (\"pipeline\", \"target\", \"run_id\", \"chunk\")) {}",
            table.sql(),
            table::options(self.version)
        );
        self.execute(&sql, &[])
    }

    fn create_table(&mut self, table: &Table, schema: &Schema, key: &[String]) -> Result<()> {
        let names = self.names(table);
        let sql = table::create(&table.sql(), schema, key, self.version, names);
        self.execute(&sql, &[])
    }

    /// One that may become the target is made like it, with its indexes and defaults. Any other has
    /// numbers that lanes give to the rows: MariaDB does not let several write at the same time if
    /// the server gives them.
    fn create_stage(&mut self, stage: &Stage) -> Result<()> {
        let target = self.look_for(&stage.target)?;
        let name = stage.table.sql();
        let sql = match &target {
            Some(target) if stage.durable && self.same_shape(target, &stage.schema) => {
                format!("CREATE TABLE {name} LIKE {}", stage.target.sql())
            }
            _ if stage.durable => {
                let names = self.names(&stage.target);
                table::create(&name, &stage.schema, &[], self.version, names)
            }
            _ => {
                let number = if is_numbered(stage) { ROW } else { POSITION };
                let ty = |f: &Field| self.staged_type(stage, target.as_ref(), f);
                let null = |f: &Field| if f.nullable { "NULL" } else { "NOT NULL" };
                let column = |f: &Field| format!("{} {} {}", quote(&f.name), ty(f), null(f));
                let mut parts: Vec<_> = stage.schema.fields.iter().map(column).collect();
                if number == ROW {
                    parts.insert(0, format!("\"{ROW}\" BIGINT NOT NULL"));
                }
                parts.push(format!("PRIMARY KEY (\"{number}\")"));
                let options = table::options(self.version);
                format!("CREATE TABLE {name} ({}) {options}", parts.join(", "))
            }
        };
        self.execute(&sql, &[])?;
        self.tallies.insert(stage.table.clone(), Arc::default());
        Ok(())
    }

    /// Somebody may still read a table that was replaced. The next run drops it then.
    fn drop_table(&mut self, table: &Table) -> Result<()> {
        let sql = format!("DROP TABLE IF EXISTS {}", table.sql());
        match self.patiently(&sql, Duration::ZERO) {
            Err(e) if code(&e) == 1205 => Ok(()),
            done => done,
        }
    }

    fn rename(&mut self, from: &Table, to: &Table) -> Result<()> {
        self.change(&format!("RENAME TABLE {} TO {}", from.sql(), to.sql()))
    }

    fn alter(
        &mut self,
        table: &Table,
        _: &Schema,
        _: &Schema,
        changes: &[SchemaChange],
    ) -> Result<()> {
        let relation = self.find(table)?;
        let shown = self.shown(table)?;
        let steps = table::alterations(&relation, &shown, changes, self.names(table));
        let steps = steps
            .ok_or_else(|| Error::fatal(format!("the columns of {} are unclear", table.label())))?;
        if steps.is_empty() {
            return Ok(());
        }
        // Together they copy the table only once.
        self.change(&format!("ALTER TABLE {} {}", table.sql(), steps.join(", ")))
    }

    fn direct(&self, load: &StreamLoad) -> bool {
        let Ok(mut direct) = self.direct.lock() else { return false };
        // Asked again for every lane, when the connection is already busy loading. An error will
        // come up again in the next step.
        *direct.get_or_insert_with(|| self.goes_direct(load).unwrap_or(false))
    }

    fn finish_direct(&mut self, _: &Table) -> Result<u64> {
        let mut shared = self.shared()?;
        let rows = shared.rows.take();
        let rows = rows.ok_or_else(|| Error::fatal("the rows were not loaded to the end"))?;
        let done = shared.connection.end_load()?;
        load::check(&mut shared.connection, done, rows)?;
        Ok(rows)
    }

    /// Counting reads the whole table. [`commit`](Self::commit) proves that the lock was never lost.
    fn staged(&mut self, stage: &Stage) -> Result<Option<u64>> {
        self.tally(&stage.table)
    }

    fn append(&mut self, load: &Apply) -> Result<()> {
        let (load, _) = self.guard(load)?;
        let moved = self.apply(&load.insert())?;
        match self.tally(&load.staged)? {
            Some(staged) if staged != moved => {
                let why = format!("refusing to commit: {staged} rows were staged, {moved} moved");
                Err(Error::fatal(why))
            }
            _ => Ok(()),
        }
    }

    fn merge(&mut self, load: &Apply) -> Result<()> {
        self.execute(&load.remove_duplicates(), &[])?;
        let (load, relation) = self.guard(load)?;
        let keys = self.keys(&load, &relation)?;
        self.check_keys(&load, &keys)?;
        let (target, staged) = (load.target.sql(), load.staged.sql());
        if load.fresh {
            return self.apply(&load.insert_missing()).map(drop);
        }
        let same = |k: &Key| format!("_elver_t.{} = {}", quote(&k.column.name), k.value);
        let same = keys.iter().map(same).collect::<Vec<_>>().join(" AND ");
        // Read the staged rows first and look each of them up, or the server may choose to read all
        // of the target. It knows nothing about a table that was just filled.
        let first = &keys.first().ok_or_else(|| Error::fatal("a merge without a key"))?.column.name;
        let is_first = |i: &catalog::Index| i.columns.first().is_some_and(|c| c.0 == *first);
        let both = match relation.indexes.iter().any(is_first) {
            true => format!("{staged} AS _elver_s STRAIGHT_JOIN {target} AS _elver_t ON {same}"),
            false => format!("{target} AS _elver_t JOIN {staged} AS _elver_s ON {same}"),
        };
        if load.changes {
            self.apply(&format!(
                "DELETE _elver_t FROM {both} WHERE _elver_s.\"{}\"",
                elver_sdk::protocol::DELETED
            ))?;
        }
        let rest = load.columns.iter().filter(|c| !load.key.contains(&c.column));
        let kept = load.kept().replacen(" AND", " WHERE", 1);
        if rest.clone().next().is_some() {
            if self.upserts(&load, &relation)? {
                let set = rest.map(|c| format!("{} = {}", quote(&c.column), c.value));
                let set = set.collect::<Vec<_>>().join(", ");
                let insert = load.insert();
                let sql = format!("{insert}{kept} ON DUPLICATE KEY UPDATE {set}");
                return self.apply(&sql).map(drop);
            }
            let set = rest.map(|c| format!("_elver_t.{} = {}", quote(&c.column), c.value));
            let set = set.collect::<Vec<_>>().join(", ");
            self.apply(&format!("UPDATE {both} SET {set}{kept}"))?;
        }
        self.apply(&format!(
            "{} LEFT JOIN {target} AS _elver_t ON {same} WHERE _elver_t.{} IS NULL{}",
            load.insert(),
            quote(first),
            load.kept()
        ))?;
        Ok(())
    }

    /// Only if the new table is the same in everything but its rows, and nothing but queries refers
    /// to the old one.
    fn can_swap(&mut self, new: &Table, target: &Table) -> Result<bool> {
        let relation = self.find(target)?;
        let ours = relation.comment.is_empty() || relation.comment.starts_with(LOADED);
        if !ours || !relation.has_snapshots {
            return Ok(false);
        }
        let shown = self.shown(target)?;
        // The history of a table with versions would be gone.
        if shown.contains("PARTITION BY") || shown.contains("WITH SYSTEM VERSIONING") {
            return Ok(false);
        }
        if table::normalized(&shown) != table::normalized(&self.shown(new)?) {
            return Ok(false);
        }
        let referred = "(unique_constraint_schema = $1 AND referenced_table_name = $2) \
                        OR (constraint_schema = $1 AND table_name = $2)";
        Ok(!self.has_triggers(target)? && self.related(target, referred)?.is_none())
    }

    /// All of them or none, also if the server dies meanwhile.
    fn publish(&mut self, swaps: &[Swap]) -> Result<()> {
        self.holds_lock()?;
        let rename = |from: &Table, to: &Table| format!("{} TO {}", from.sql(), to.sql());
        let mut renames = vec![];
        for swap in swaps {
            renames.extend(swap.old.as_ref().map(|old| rename(&swap.target, old)));
            renames.push(rename(&swap.new, &swap.target));
        }
        let sql = format!("RENAME TABLE {}", renames.join(", "));
        let done = self.change(&sql);
        let shared = self.shared()?;
        done.map_err(|e| undecided(&shared.connection, e))
    }

    fn mark(&mut self, table: &Table, token: &str) -> Result<()> {
        let comment = literal(&format!("{LOADED}{token}"));
        self.change(&format!("ALTER TABLE {} COMMENT = {comment}", table.sql()))
    }

    fn marked(&mut self, table: &Table) -> Result<Option<String>> {
        let found = self.look_for(table)?;
        Ok(found.and_then(|r| r.comment.strip_prefix(LOADED).map(Into::into)))
    }

    /// Row by row: `TRUNCATE` would be a commit of its own.
    fn clear(&mut self, target: &Table) -> Result<()> {
        let reaches = "unique_constraint_schema = $1 AND referenced_table_name = $2 \
                       AND delete_rule IN ('CASCADE', 'SET NULL', 'SET DEFAULT') \
                       AND NOT (constraint_schema = $1 AND table_name = $2)";
        if let Some(others) = self.related(target, reaches)? {
            return Err(Error::config(format!(
                "replacing {} would delete or change the rows of {others} that refer to it with ON \
                 DELETE; use merge, or change those foreign keys",
                target.label()
            )));
        }
        self.execute(&format!("DELETE FROM {}", target.sql()), &[])
    }

    fn as_text(&self, value: &str) -> String {
        format!("CAST({value} AS CHAR)")
    }

    /// Nulls are below everything.
    fn newest(&self, value: &str) -> String {
        format!("{value} DESC")
    }

    /// The server turns a number into a wider one by itself.
    fn cast(&self, value: &str, _: &T, _: &T) -> String {
        value.into()
    }
}

/// Core's column of a merge, which says where a row was in the load.
const POSITION: &str = "_elver_pos";

/// Whether lanes give each row a number, because it has none yet.
fn is_numbered(stage: &Stage) -> bool {
    !stage.durable && stage.key.is_empty()
}

impl Db {
    fn tables_named(&self, like: &Table, which: &str) -> Result<Vec<Table>> {
        let sql = format!(
            "SELECT table_name FROM information_schema.tables WHERE table_schema = $1 AND {which}"
        );
        let database = like.namespace.as_deref().unwrap_or_default();
        let rows = self.shared()?.connection.query(&sql, &[database, &like.name])?;
        Ok(rows.into_iter().flatten().flatten().map(|name| like.sibling(name)).collect())
    }

    /// Whether the rows of a load can be put into a copy of this table that then takes its place.
    fn same_shape(&self, target: &Relation, schema: &Schema) -> bool {
        let takes_null = |f: &Field| {
            !f.nullable || target.columns.iter().any(|c| c.name == f.name && c.nullable)
        };
        target.has_snapshots
            && !target.is_view
            && target.columns.len() == schema.fields.len()
            && self.takes(target, &schema.fields)
            && schema.fields.iter().all(takes_null)
    }

    /// A key gets the length that it has in the target, so that a longer one is refused at once.
    fn staged_type(&self, stage: &Stage, target: Option<&Relation>, f: &Field) -> String {
        // Whatever the target makes of it, here every byte stays.
        let whole = types::name(&f.ty, self.version, true);
        if !stage.key.contains(&f.name) || !types::is_long(&f.ty) {
            return whole;
        }
        let Some(target) = target else {
            let keys = stage.schema.fields.iter().filter(|o| stage.key.contains(&o.name));
            let others: Vec<_> = keys.filter(|o| o.name != f.name).map(|o| &o.ty).collect();
            return types::key_name(&f.ty, &others, self.version);
        };
        let column = target.columns.iter().find(|c| c.name == f.name);
        let limited =
            column.filter(|c| ["char", "varchar", "binary", "varbinary"].contains(&&*c.kind));
        match limited.and_then(|c| c.ty.split_once('(')) {
            Some((_, length)) if f.ty == T::Binary => format!("VARBINARY({length}"),
            Some((_, length)) => format!("VARCHAR({length}"),
            None => whole,
        }
    }
}

/// Writes into a staging table.
struct Lane {
    loader: Loader,
    schema: Schema,
    /// The number of the next row, if they get one.
    next: Option<i64>,
    tally: Option<Arc<Mutex<Tally>>>,
    cancel: Cancel,
    _guard: HookGuard,
}

impl StageWriter for Lane {
    fn write(&mut self, batch: RecordBatch) -> Result<()> {
        self.cancel.check()?;
        self.loader.write(&batch, &self.schema, self.next)?;
        self.next = self.next.map(|n| n + batch.num_rows() as i64);
        Ok(())
    }

    fn finish(self: Box<Self>) -> Result<u64> {
        let rows = self.loader.finish()?;
        if let Some(tally) = &self.tally {
            tally.lock().map_err(|_| poisoned())?.finish(rows);
        }
        Ok(rows)
    }
}

/// Writes into the target, over the connection that commits. Lanes take turns, a batch at a time.
struct Direct {
    shared: Arc<Mutex<Shared>>,
    schema: Schema,
    rows: u64,
    cancel: Cancel,
}

impl StageWriter for Direct {
    fn write(&mut self, batch: RecordBatch) -> Result<()> {
        self.cancel.check()?;
        let mut buffer = vec![];
        let rows = Rows::new(&batch, &self.schema, Form::Lines);
        (0..batch.num_rows()).try_for_each(|i| rows.write(i, None, &mut buffer))?;
        let mut shared = share(&self.shared)?;
        let Some(sent) = shared.rows else {
            return Err(Error::fatal("another lane of this load failed"));
        };
        shared.connection.load(&buffer)?;
        shared.rows = Some(sent + batch.num_rows() as u64);
        self.rows += batch.num_rows() as u64;
        Ok(())
    }

    fn finish(self: Box<Self>) -> Result<u64> {
        Ok(self.rows)
    }
}
