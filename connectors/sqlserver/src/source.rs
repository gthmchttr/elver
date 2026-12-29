//! The source: whole tables, cursor windows and changes, all read as they were at one moment.

use crate::catalog::{self, Column, Relation};
use crate::changes;
use crate::connection::{code, garbled, Connection};
use crate::decode::{self, Bad, Reader};
use crate::settings::{Settings, SCHEMA};
use crate::types::{self, Chosen, EXACT};
use elver_sdk::arrow::datatypes::SchemaRef;
use elver_sdk::protocol::{
    Bound, ColumnType as T, CursorBounds, CursorValue, Field, Filter, OpenSpec, Partition, ReadEnd,
    ReadMode, ReadSpec, Schema, StreamId, StreamInfo, StreamOpen, StreamPlan, Window, DELETED,
    SEQUENCE,
};
use elver_sdk::reject::json_object;
use elver_sdk::rows::Column as Builder;
use elver_sdk::sql::{condition, cuts, quote, Cursor, Table, Where};
use elver_sdk::{
    ByStream, Cancel, Error, ErrorClass, LaneWriter, Raw, Reject, Result, Snapshot, Source,
};
use serde_json::{json, Value};
use std::sync::{Condvar, Mutex, MutexGuard};
use std::time::{Duration, Instant};
use tiberius::ColumnData;

/// The most connections that read at the same time.
pub const LANES: usize = 8;
/// A table with fewer rows is read by one connection.
const SPLIT: u64 = 100_000;
/// About how many rows a part has at least.
const PART: u64 = 25_000;
/// Milliseconds to wait for a lock that others may be in the way of. Meanwhile, they wait for us.
const PATIENCE: u32 = 5000;
/// The same for further locks. If others have the second table and want the first, one side has to
/// give in, and that should be us, and soon.
const HASTE: u32 = 300;
/// How long to try again if others are in the way: until there is another way, or none.
const TRIES: Duration = Duration::from_secs(15);
const MORE_TRIES: Duration = Duration::from_secs(30);

pub struct SqlServerSource {
    pub settings: Settings,
    pub consistency: Consistency,
    pub options: ByStream<Options>,
}

/// How all rows are from the same moment.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Consistency {
    /// The server keeps old versions of rows.
    Snapshot,
    /// Nobody else may write meanwhile.
    Lock,
    /// They are not.
    None,
}

#[derive(Debug, Clone)]
pub struct Options {
    pub filter: Option<Where>,
    pub types: Chosen,
}

/// A table and how it is read.
#[derive(Clone)]
pub struct Stream {
    pub relation: Relation,
    options: Options,
    /// The type of each column, in the same order.
    pub types: Vec<T>,
}

impl Stream {
    fn new(relation: Relation, options: &Options) -> Result<Self> {
        let types = relation.columns.iter().map(|c| types::read(c, &options.types));
        let types = types
            .collect::<Result<_>>()
            .map_err(|e| e.context(format!("table {}", relation.table.label())))?;
        Ok(Self { relation, options: options.clone(), types })
    }

    pub fn column(&self, name: &str) -> Result<(&Column, &T)> {
        let column = self.relation.column(name)?;
        let at = self.relation.columns.iter().position(|c| c.name == name).ok_or_else(garbled)?;
        Ok((column, &self.types[at]))
    }

    /// Those with these names, or all.
    pub fn columns(&self, names: &Option<Vec<String>>) -> Result<Vec<(&Column, &T)>> {
        match names {
            Some(names) => names.iter().map(|n| self.column(n)).collect(),
            None => Ok(self.relation.columns.iter().zip(&self.types).collect()),
        }
    }

    pub fn sql(&self) -> String {
        self.relation.table.sql()
    }

    /// What it is read from: a table in memory has versions of its own.
    fn from(&self, consistency: Consistency) -> String {
        match self.relation.in_memory && consistency == Consistency::Snapshot {
            true => format!("{} WITH (SNAPSHOT)", self.sql()),
            false => self.sql(),
        }
    }

    fn narrowed(&self, condition: &str) -> String {
        Where::and(self.options.filter.as_ref(), condition)
    }

    pub fn schema(&self, names: &Option<Vec<String>>) -> Result<Schema> {
        let field = |(c, ty): (&Column, &T)| Field::new(&c.name, ty.clone(), c.nullable);
        Ok(Schema { fields: self.columns(names)?.into_iter().map(field).collect() })
    }

    /// Whether several connections may read it at the same time.
    fn splits(&self) -> bool {
        self.relation.rows.unwrap_or(0) >= SPLIT && split_by(&self.relation).is_some()
    }

    /// Values that the user would take for something else.
    fn check_values(&self) -> Result<()> {
        let table = self.relation.table.label();
        for c in &self.relation.columns {
            if c.is_masked {
                return Err(Error::config(format!(
                    "column {:?} of table {table} is masked, so what this user reads are not its \
                     values. GRANT UNMASK to the user, or leave the column out",
                    c.name
                )));
            }
            if c.is_encrypted {
                return Err(Error::config(format!(
                    "column {:?} of table {table} is encrypted with a key that only its clients \
                     have; leave it out",
                    c.name
                )));
            }
        }
        Ok(())
    }

    /// What reading loses, for `plan`.
    fn loses(&self) -> Option<String> {
        let columns = self.relation.columns.iter().zip(&self.types);
        let cut: Vec<_> =
            columns.filter(|(c, ty)| types::is_cut(c, ty)).map(|(c, _)| quote(&c.name)).collect();
        (!cut.is_empty()).then(|| {
            format!(
                "times are read in microseconds, so the seventh digit after the second is cut in \
                 {}; `types` can have them read as text, with all digits",
                cut.join(", ")
            )
        })
    }
}

impl SqlServerSource {
    fn table(&self, stream: &StreamId) -> Table {
        let schema = stream.namespace.clone().unwrap_or_else(|| SCHEMA.into());
        Table { namespace: Some(schema), name: stream.name.clone() }
    }
}

impl Source for SqlServerSource {
    fn check(&self, cancel: &Cancel) -> Result<()> {
        let mut db = Connection::open(&self.settings, cancel)?;
        let _guard = db.cut_on(cancel)?;
        How::find(&mut db, self.consistency).map(drop)
    }

    fn discover(&self, cancel: &Cancel) -> Result<Vec<StreamInfo>> {
        let mut db = Connection::open(&self.settings, cancel)?;
        let _guard = db.cut_on(cancel)?;
        let tracking = changes::Tracking::find(&mut db, self.consistency)?;
        let mut found = vec![];
        for relation in catalog::list(&mut db)? {
            let table = &relation.table;
            let id = StreamId { namespace: table.namespace.clone(), name: table.name.clone() };
            if relation.columns.is_empty() {
                eprintln!("{} is not listed: nobody may see its columns", table.label());
                continue;
            }
            let mut stream = Stream::new(relation, self.options.of(&id)?)?;
            let filter = stream.options.filter.clone();
            let filter = filter.map(|f| f.told(estimate(&mut db, &mut stream))).transpose()?;
            let no_resume = Some(changes::NOT_NARROWED.to_string());
            found.push(StreamInfo {
                id,
                schema: stream.schema(&None)?,
                resume: tracking.resume(&stream),
                loses: stream.loses(),
                primary_key: stream.relation.primary_key,
                est_rows: stream.relation.rows,
                est_bytes: stream.relation.bytes,
                filter: filter.map(|f| Filter { no_resume, ..f }),
            });
        }
        Ok(found)
    }

    fn open(&self, spec: &OpenSpec, cancel: &Cancel) -> Result<Box<dyn Snapshot>> {
        let db = Connection::open(&self.settings, cancel)?;
        let _guard = db.cut_on(cancel)?;
        let mut tables = vec![];
        for stream in &spec.streams {
            tables.push((self.table(&stream.stream), self.options.of(&stream.stream)?.clone()));
        }
        let open = Open { settings: &self.settings, tables, consistency: self.consistency, cancel };
        if let ReadMode::Resume { position, max_rows } = &spec.mode {
            return changes::open(open, db, position.as_ref(), *max_rows);
        }
        let view = View::open(open, db, LANES)?;
        let streams = spec.streams.iter().zip(&view.streams);
        let bounds = view.pool.with(cancel, |db| {
            let one = |(wanted, stream): (&StreamOpen, &Stream)| {
                check(db, stream)?;
                let from = stream.from(view.how.consistency);
                let cursor = wanted.cursor.as_ref();
                cursor.map(|c| cursor_bounds(db, stream, &from, c)).transpose()
            };
            streams.map(one).collect::<Result<Vec<_>>>()
        })?;
        Ok(Box::new(View { bounds, ..view }))
    }
}

/// Is the filter a condition for the rows?
fn check(db: &mut Connection, stream: &Stream) -> Result<()> {
    let Some(filter) = &stream.options.filter else { return Ok(()) };
    // Looks at the statement and runs nothing.
    let sql = "SELECT TOP (1) error_message \
               FROM sys.dm_exec_describe_first_result_set(@P1, NULL, 0)";
    filter.check(&stream.sql(), |select| match db.value(sql, &[select])? {
        None => Ok(()),
        Some(why) => Err(Error::config(why)),
    })
}

/// Checks the filter, and has the server guess how much it leaves.
fn estimate(db: &mut Connection, stream: &mut Stream) -> Result<()> {
    check(db, stream)?;
    let sql = format!("SELECT 1 FROM {} WHERE {}", stream.sql(), stream.narrowed("1 = 1"));
    // Not everybody may see plans.
    let mut left = None;
    if db.batch("SET SHOWPLAN_ALL ON").is_ok() {
        let planned = db.rows(&sql, &[], |row| {
            let number = row.nth(8);
            if let (None, Some(ColumnData::F32(rows))) = (left, number) {
                left = rows;
            }
            Ok(())
        });
        db.batch("SET SHOWPLAN_ALL OFF")?;
        planned?;
    }
    let relation = &mut stream.relation;
    let all = relation.rows.unwrap_or(0) as f64;
    let left = left.map(|left| f64::from(left).min(all));
    let share = |bytes: u64| left.map(|left| (bytes as f64 * left / all.max(1.0)) as u64);
    relation.bytes = relation.bytes.and_then(share);
    relation.rows = left.map(|left| left as u64);
    Ok(())
}

// One moment.

/// Connections that all see the same moment.
pub struct Pool {
    idle: Mutex<Idle>,
    given: Condvar,
}

struct Idle {
    connections: Vec<Connection>,
    /// Also those in use. One that failed does not come back.
    alive: usize,
}

impl Pool {
    fn lock(&self) -> Result<MutexGuard<'_, Idle>> {
        self.idle.lock().map_err(|_| Error::fatal("an earlier read failed badly"))
    }

    fn take(&self, cancel: &Cancel) -> Result<Connection> {
        let mut idle = self.lock()?;
        loop {
            cancel.check()?;
            if let Some(connection) = idle.connections.pop() {
                return Ok(connection);
            }
            if idle.alive == 0 {
                let why = "all connections of this read were lost";
                return Err(Error::new(ErrorClass::Transient, why));
            }
            let waited = self.given.wait_timeout(idle, Duration::from_millis(100));
            idle = waited.map_err(|_| Error::fatal("an earlier read failed badly"))?.0;
        }
    }

    /// Lends one that nobody else uses.
    pub fn with<T>(
        &self,
        cancel: &Cancel,
        f: impl FnOnce(&mut Connection) -> Result<T>,
    ) -> Result<T> {
        let mut connection = self.take(cancel)?;
        let guard = connection.cut_on(cancel)?;
        let done = f(&mut connection);
        drop(guard);
        let mut idle = self.lock()?;
        match done.is_ok() {
            true => idle.connections.push(connection),
            // Its transaction has ended, and with it the moment that it sees.
            false => idle.alive -= 1,
        }
        self.given.notify_all();
        done
    }

    pub fn end(&self) -> Result<()> {
        self.lock()?.connections.clear();
        Ok(())
    }
}

/// How this database can be read as it was at one moment.
#[derive(Debug, Clone, Copy)]
pub struct How {
    pub consistency: Consistency,
    /// Nobody can keep the primary server from writing, so only one connection sees one moment.
    is_copy: bool,
}

impl How {
    pub fn find(db: &mut Connection, wanted: Consistency) -> Result<Self> {
        let sql = "SELECT snapshot_isolation_state, is_read_only, \
                   CAST(CASE WHEN replica_id IS NOT NULL AND \
                    DATABASEPROPERTYEX(name, 'Updateability') = 'READ_ONLY' THEN 1 ELSE 0 END AS bit) \
                   FROM sys.databases WHERE database_id = DB_ID()";
        let row = db.query(sql, &[])?.into_iter().next().ok_or_else(garbled)?;
        let is = |i: usize| row.get(i).is_some_and(|v| v.as_deref() == Some("1"));
        let (allowed, is_read_only, is_copy) = (is(0), is(1), is(2));
        let consistency = match wanted {
            // Nothing changes there.
            _ if is_read_only && !is_copy => Consistency::None,
            Consistency::Snapshot if !allowed && !is_copy => {
                return Err(Error::config(format!(
                    "the database {0} does not let its rows be read as they were at one moment, \
                     so rows could be missing or be there twice. Allow it with: ALTER DATABASE \
                     {0} SET ALLOW_SNAPSHOT_ISOLATION ON. Or set `consistency` to lock, which \
                     keeps others from writing to the tables while they are read, or to none",
                    quote(&db.database)
                )))
            }
            // Its locks would not reach those who write.
            _ if is_copy => Consistency::Snapshot,
            wanted => wanted,
        };
        Ok(Self { consistency, is_copy })
    }
}

/// What to read, and how.
pub struct Open<'a> {
    pub settings: &'a Settings,
    pub tables: Vec<(Table, Options)>,
    pub consistency: Consistency,
    pub cancel: &'a Cancel,
}

/// One open read of one or more streams, as they were at one moment.
pub struct View {
    pub streams: Vec<Stream>,
    bounds: Vec<Option<CursorBounds>>,
    pub pool: Pool,
    pub how: How,
    /// Keeps others from writing, if nothing else can.
    keeper: Mutex<Option<Connection>>,
    /// Set if changes are read.
    pub changes: Option<changes::Changes>,
}

fn lock_tables(db: &mut Connection, streams: &[Stream]) -> Result<()> {
    db.batch("BEGIN TRANSACTION")?;
    let locked = streams.iter().enumerate().try_for_each(|(i, s)| {
        let wait = if i == 0 { PATIENCE } else { HASTE };
        // A shared lock, until the transaction ends.
        db.batch(&format!(
            "SET LOCK_TIMEOUT {wait}; SELECT TOP (1) 1 AS x FROM {} WITH (TABLOCK, HOLDLOCK)",
            s.sql()
        ))
    });
    if locked.is_err() && !db.is_lost() {
        db.batch("IF @@TRANCOUNT > 0 ROLLBACK")?;
    }
    locked
}

/// Starts a transaction on each connection, between two moments without a single write.
///
/// Snapshots that are taken one after the other do not agree. So a connection of its own keeps
/// everybody from writing until all have theirs, which takes milliseconds. One connection alone
/// needs no lock.
fn begin(
    lanes: &mut [Connection],
    coordinator: Option<&mut Connection>,
    streams: &[Stream],
    how: How,
) -> Result<()> {
    let snapshot = how.consistency == Consistency::Snapshot;
    let in_memory = streams.iter().any(|s| s.relation.in_memory);
    // Tables in memory refuse a transaction of this kind, and are asked for a snapshot themselves.
    let isolation = if snapshot && !in_memory { "SNAPSHOT" } else { "READ COMMITTED" };
    let mut locked = None;
    if let Some(db) = coordinator.filter(|_| snapshot) {
        lock_tables(db, streams)?;
        locked = Some(db);
    }
    let mut start = || -> Result<()> {
        for db in lanes.iter_mut() {
            db.batch(&format!(
                "SET LOCK_TIMEOUT {PATIENCE}; SET TRANSACTION ISOLATION LEVEL {isolation}; BEGIN \
                 TRANSACTION"
            ))?;
            // The first look at any of them decides which moment it is.
            for s in streams {
                db.batch(&format!("SELECT TOP (1) 1 AS x FROM {}", s.from(how.consistency)))?;
            }
            db.batch("SET LOCK_TIMEOUT -1")?;
        }
        Ok(())
    };
    let started = start();
    if let Some(db) = locked {
        db.batch("COMMIT")?;
    }
    if started.is_err() {
        for db in lanes.iter_mut().filter(|db| !db.is_lost()) {
            db.batch("IF @@TRANCOUNT > 0 ROLLBACK")?;
        }
    }
    started
}

/// Waited too long or for each other, or the table was changed since the snapshot was taken.
fn is_busy(e: &Error) -> bool {
    matches!(code(e), 1205 | 1222 | 3957..=3961)
}

/// Tries again while others are in the way.
fn patiently(limit: Duration, cancel: &Cancel, mut f: impl FnMut() -> Result<()>) -> Result<()> {
    let start = Instant::now();
    loop {
        let done = f();
        cancel.check()?;
        if start.elapsed() > limit || !done.as_ref().is_err_and(is_busy) {
            return done;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
}

impl View {
    /// `most` is how many connections may read at the same time.
    pub fn open(open: Open, mut db: Connection, most: usize) -> Result<Self> {
        let Open { settings, tables, consistency, cancel } = open;
        let how = How::find(&mut db, consistency)?;
        let find = |db: &mut Connection| -> Result<Vec<Stream>> {
            let find = |(table, options): &(Table, Options)| {
                let stream = Stream::new(catalog::find(db, table)?, options)?;
                stream.check_values()?;
                Ok(stream)
            };
            tables.iter().map(find).collect()
        };
        let streams = find(&mut db)?;
        let in_memory = streams.iter().filter(|s| s.relation.in_memory).count();
        if in_memory > 0 && in_memory < streams.len() && how.consistency == Consistency::Snapshot {
            return Err(Error::config(
                "tables in memory and others cannot be read as they were at the same moment; load \
                 them apart",
            ));
        }

        let mut keeper = None;
        if how.consistency == Consistency::Lock {
            let mut other = Connection::open(settings, cancel)?;
            let guard = other.cut_on(cancel)?;
            patiently(MORE_TRIES, cancel, || lock_tables(&mut other, &streams))
                .map_err(|e| e.context("the tables cannot be locked"))?;
            drop(guard);
            keeper = Some(other);
        }

        let cores = std::thread::available_parallelism().map_or(1, |n| n.get());
        let parts = streams.iter().map(|s| if s.splits() { LANES } else { 1 }).sum::<usize>();
        let mut wanted = parts.min(most).min(cores.max(2));
        if how.is_copy || in_memory > 0 {
            wanted = 1;
        }
        let mut lanes = vec![db];
        let mut coordinator = None;
        if wanted > 1 {
            let others = std::thread::scope(|scope| {
                let open = || Connection::open(settings, cancel);
                let all: Vec<_> = (0..wanted).map(|_| scope.spawn(open)).collect();
                all.into_iter()
                    .map(|t| t.join().map_err(|_| Error::fatal("a thread failed"))?)
                    .collect::<Result<Vec<_>>>()
            });
            lanes.extend(others?);
            coordinator = lanes.pop();
        }
        let guards = lanes.iter().chain(&coordinator).map(|db| db.cut_on(cancel));
        let guards = guards.collect::<Result<Vec<_>>>()?;
        let start = |lanes: &mut [Connection], coordinator: &mut Option<Connection>| {
            patiently(TRIES, cancel, || begin(lanes, coordinator.as_mut(), &streams, how))
        };
        match start(&mut lanes, &mut coordinator) {
            Err(e) if is_busy(&e) && coordinator.is_some() => {
                eprintln!(
                    "reading over one connection, to see all rows at one moment: others kept the \
                     tables locked"
                );
                lanes.truncate(1);
                start(&mut lanes, &mut None)?;
            }
            started => started?,
        }
        drop(guards);
        // Something may have changed since the first look.
        let streams = find(&mut lanes[0])?;
        let alive = lanes.len();
        let idle = Mutex::new(Idle { connections: lanes, alive });
        let pool = Pool { idle, given: Condvar::new() };
        let keeper = Mutex::new(keeper);
        Ok(Self { streams, bounds: vec![], pool, how, keeper, changes: None })
    }

    fn stream(&self, stream: usize) -> Result<&Stream> {
        self.streams.get(stream).ok_or_else(|| Error::fatal("no such stream"))
    }

    /// Statements that together read what is asked, one for each partition.
    fn partitions(&self, stream: &Stream, spec: &ReadSpec) -> Result<Vec<String>> {
        let window = spec.window.as_ref().map(|w| inside(stream, w)).transpose()?;
        let window = window.map(|w| format!(" AND {w}")).unwrap_or_default();
        let alone = self.pool.lock()?.alive == 1;
        let wanted = if alone { 1 } else { spec.target_partitions };
        let ranges = self.pool.with(&Cancel::default(), |db| ranges(db, stream, wanted))?;
        let columns = stream.columns(&spec.columns)?;
        let selected = columns.iter().map(|(c, ty)| types::select(c, ty, &quote(&c.name)));
        let (selected, from) =
            (selected.collect::<Vec<_>>().join(", "), stream.from(self.how.consistency));
        let read = |range: String| {
            let rows = stream.narrowed(&format!("{range}{window}"));
            format!("SELECT {selected} FROM {from} WHERE {rows}")
        };
        Ok(ranges.into_iter().map(read).collect())
    }

    /// Sends what one statement selects into a lane.
    fn copy(
        &self,
        db: &mut Connection,
        stream: &Stream,
        sql: &str,
        schema: &SchemaRef,
        copied: Option<i64>,
        out: &mut LaneWriter,
    ) -> Result<()> {
        let fields = schema.fields();
        // What says that a row is a change does not come from the server then.
        let sent = fields.len() - if copied.is_some() { 2 } else { 0 };
        let mut is_text = vec![];
        let mut readers = vec![];
        for field in fields {
            // Those that say what became of a row.
            if [DELETED, SEQUENCE].contains(&&**field.name()) {
                readers.push(Reader::default());
                is_text.push(false);
                continue;
            }
            let (column, ty) = stream.column(field.name())?;
            let checked = column.is_json || column.kind == "json";
            readers.push(Reader::new(*ty == T::Json && !checked));
            is_text.push(matches!(ty, T::Text | T::Json | T::NumericText));
        }
        let mut rows = out.rows();
        let mut values = vec![];
        db.rows(sql, &[], |row| {
            values.clear();
            values.extend(row);
            if values.len() != sent {
                return Err(garbled());
            }
            let mut bad = None;
            for (i, (value, to)) in values.iter().zip(rows.columns()).enumerate() {
                match readers[i].read(value, to) {
                    Ok(()) => {}
                    Err(Bad::Read(e)) => return Err(e),
                    Err(Bad::Value(why)) => {
                        bad = Some(Reject::new(why).column(fields[i].name()));
                        break;
                    }
                }
            }
            if let (Some(number), [.., Builder::Bool(deleted), Builder::Int64(numbers)]) =
                (copied, rows.columns())
            {
                deleted.append_value(false);
                numbers.append_value(number);
            }
            let missing = || rows.missing().map(|i| Reject::missing(fields[i].name()));
            let Some(mut reject) = bad.or_else(missing) else { return rows.end_row() };
            if rows.keeps_rejected() {
                let shown = values.iter().zip(&is_text).map(|(v, t)| decode::printed(v, *t));
                let shown = json_object(fields.iter().map(|f| f.name().as_str()).zip(shown));
                reject = reject.raw(Raw { format: "json", bytes: shown.into(), header: None });
            }
            rows.reject_row(reject.of(stream.relation.table.label()))
        })?;
        rows.finish()
    }
}

impl Snapshot for View {
    fn bounds(&self, stream: usize) -> Option<CursorBounds> {
        self.bounds.get(stream).cloned().flatten()
    }

    fn plan(&self, stream: usize, spec: &ReadSpec) -> Result<StreamPlan> {
        let (index, stream) = (stream, self.stream(stream)?);
        let key = stream.relation.primary_key.clone();
        let schema = stream.schema(&spec.columns)?;
        if self.changes.is_some() && spec.window.is_some() {
            return Err(Error::config("changes cannot be narrowed to a window of a cursor"));
        }
        let is_missing = |k: &&String| schema.fields.iter().all(|f| f.name != **k);
        if let Some(k) = key.iter().find(is_missing).filter(|_| self.changes.is_some()) {
            return Err(Error::config(format!(
                "{} is read as changes, so key column {k:?} is needed",
                stream.relation.table.label()
            )));
        }
        let statements = match self.changes.as_ref().and_then(|c| c.since(index)) {
            Some(since) => since.statements(stream, &spec.columns)?,
            None => self.partitions(stream, spec)?,
        };
        let partition = |(index, sql): (usize, String)| Partition {
            index: index as u32,
            descriptor: json!({ "sql": sql }),
        };
        Ok(StreamPlan {
            schema,
            changes: self.changes.is_some(),
            key,
            partitions: statements.into_iter().enumerate().map(partition).collect(),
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
        let sql = partition.descriptor.get("sql").and_then(Value::as_str);
        let sql = sql.ok_or_else(|| Error::fatal("unreadable partition"))?;
        let stream = self.stream(stream)?;
        let copied = self.changes.as_ref().and_then(|c| c.copied());
        self.pool.with(cancel, |db| self.copy(db, stream, sql, &schema, copied, out))
    }

    /// The runner may still take long to commit. Do not keep the server from cleaning up until then.
    fn finish(&self) -> Result<ReadEnd> {
        let end = match &self.changes {
            Some(changes) => self.pool.with(&Cancel::default(), |db| changes.end(db))?,
            None => ReadEnd::default(),
        };
        self.pool.end()?;
        let mut keeper =
            self.keeper.lock().map_err(|_| Error::fatal("an earlier read failed badly"))?;
        // Proves that its lock was there all the time.
        keeper.take().map_or(Ok(()), |mut db| db.batch("COMMIT"))?;
        Ok(end)
    }
}

// Cursors.

/// How the values of a cursor column are compared.
///
/// Texts are, whatever their collation, by their code points. Spaces at the end do not count here,
/// so something else comes after them, which is lower than what a text continues with. A
/// `datetime` is compared as it is read.
fn compared(column: &Column, kind: Cursor) -> String {
    let name = quote(&column.name);
    match kind {
        Cursor::Text => format!("(CAST({name} AS nvarchar(max)) COLLATE {EXACT} + NCHAR(1))"),
        _ if column.kind == "datetime" => format!("CAST({name} AS datetime2(3))"),
        _ => name,
    }
}

fn cursor_kind(column: &Column, ty: &T) -> Result<Cursor> {
    if column.kind == "timestamp" {
        return Err(Error::config(format!(
            "column {:?} is a rowversion, which cannot be a cursor: a row whose transaction \
             commits late would never be read. Follow the changes instead, with `read: resume`",
            column.name
        )));
    }
    let kind = match ty {
        // Only text itself has the order of its text.
        T::Text if !types::is_text(&column.kind) => None,
        T::NumericText => None,
        _ => Cursor::of(ty),
    };
    kind.ok_or_else(|| Cursor::refused(&column.name, &column.ty()))
}

fn cursor_bounds(
    db: &mut Connection,
    stream: &Stream,
    from: &str,
    cursor: &str,
) -> Result<CursorBounds> {
    let (column, ty) = stream.column(cursor)?;
    let kind = cursor_kind(column, ty)?;
    let max = format!("max({})", compared(column, kind));
    let shown = match kind {
        Cursor::Date => format!("DATEDIFF(day, '1970-01-01', {max})"),
        // Finer digits are cut, as they are when the column is read.
        Cursor::Timestamp { .. } => format!("DATEDIFF_BIG(microsecond, '1970-01-01', {max})"),
        Cursor::Text => format!("CAST({max} AS varbinary(max))"),
        Cursor::Int => max,
        Cursor::Decimal => {
            format!("CAST({} AS nvarchar(50))", types::select(column, ty, &max))
        }
    };
    // Both answers come straight from an index if there is one.
    let sql = format!("SELECT {shown} FROM {from} WHERE {}", stream.narrowed("1 = 1"));
    let max = db.value(&sql, &[])?;
    let is_null = stream.narrowed(&format!("{} IS NULL", quote(cursor)));
    let sql = format!("SELECT TOP (1) 1 FROM {from} WHERE {is_null}");
    let has_nulls = column.nullable && db.value(&sql, &[])?.is_some();
    let value = |mut v: String| {
        if kind == Cursor::Text {
            v.pop();
        }
        kind.value(v)
    };
    Ok(CursorBounds {
        max: max.map(value).transpose()?,
        unique: stream.relation.is_unique(cursor),
        has_nulls,
    })
}

/// The last microsecond of the year 9999.
const LAST: i64 = 253_402_300_799_999_999;

/// The rows a window selects, as a condition.
fn inside(stream: &Stream, window: &Window) -> Result<String> {
    let (column, ty) = stream.column(&window.cursor)?;
    let kind = cursor_kind(column, ty)?;
    let mut window = window.clone();
    if types::is_cut(column, ty) {
        // What was read as this microsecond may be anywhere inside it.
        let next = |bound: &mut Bound| {
            if let CursorValue::TimestampMicros { micros, .. } = &mut bound.value {
                *micros += 1;
                // Nothing comes after the last one.
                bound.inclusive ^= *micros <= LAST;
            }
        };
        window.lower.iter_mut().filter(|b| !b.inclusive).for_each(next);
        window.upper.iter_mut().filter(|b| b.inclusive).for_each(next);
    }
    let is_number = |v: &str| v.bytes().all(|b| b.is_ascii_digit() || b"+-.".contains(&b));
    let value = |bound: &Bound| -> Result<Option<String>> {
        Ok(Some(match (kind, &bound.value) {
            (Cursor::Int, CursorValue::Int(v)) => v.to_string(),
            (Cursor::Decimal, CursorValue::Decimal(v)) if is_number(v) => v.clone(),
            (Cursor::Date, CursorValue::Date(v)) => {
                format!("CAST('{}' AS date)", decode::date((*v).into()))
            }
            (Cursor::Timestamp { utc: a }, CursorValue::TimestampMicros { micros, utc: b })
                if a == *b =>
            {
                let mut text = decode::timestamp((*micros).min(LAST));
                if *micros > LAST {
                    text.push('9');
                }
                match &*column.kind {
                    "datetimeoffset" => format!("CAST('{text}+00:00' AS datetimeoffset(7))"),
                    _ => format!("CAST('{text}' AS datetime2(7))"),
                }
            }
            (Cursor::Text, CursorValue::Text(v)) => {
                let bytes = v.encode_utf16().chain([1]).flat_map(u16::to_le_bytes);
                let digits: String = bytes.map(|b| format!("{b:02X}")).collect();
                format!("CAST(0x{digits} AS nvarchar(max))")
            }
            _ => return Ok(None),
        }))
    };
    condition(&window, &quote(&column.name), &compared(column, kind), value)
}

// Partitions.

/// The column whose ranges divide a table: the first of the key by which its rows are sorted, or of
/// another index without nulls.
fn split_by(relation: &Relation) -> Option<&Column> {
    let mut indexes: Vec<_> = relation.indexes.iter().filter(|i| !i.is_partial).collect();
    indexes.sort_by_key(|i| (!i.is_clustered, !i.is_primary, !i.is_unique));
    let columns = indexes.iter().filter_map(|i| i.columns.first());
    let columns = columns.filter_map(|name| relation.columns.iter().find(|c| c.name == *name));
    let sorted = |c: &&Column| {
        matches!(
            &*c.kind,
            "tinyint"
                | "smallint"
                | "int"
                | "bigint"
                | "decimal"
                | "numeric"
                | "date"
                | "datetime2"
                | "datetimeoffset"
                | "uniqueidentifier"
                | "char"
                | "varchar"
                | "nchar"
                | "nvarchar"
        ) && !c.nullable
    };
    // Without versions of its own, a view may be anything.
    columns.filter(|_| !relation.is_view).find(sorted)
}

/// Numbers that divide the range between the two that a statement selects, if they fit.
fn even(db: &mut Connection, sql: &str, parts: u32) -> Result<Option<Vec<i64>>> {
    let ends = db.query(sql, &[])?.into_iter().flatten().flatten();
    let ends: Vec<i64> = ends.filter_map(|v| v.parse().ok()).collect();
    let [min, max] = ends[..] else { return Ok(None) };
    Ok(Some(cuts(min, max, parts)))
}

/// Conditions that divide a table into about even parts.
fn ranges(db: &mut Connection, stream: &Stream, wanted: u32) -> Result<Vec<String>> {
    let whole = vec!["1 = 1".to_string()];
    let relation = &stream.relation;
    let rows = relation.rows.unwrap_or(0);
    let Some(column) = split_by(relation).filter(|_| wanted > 1 && rows >= SPLIT) else {
        return Ok(whole);
    };
    // More parts than lanes, so that gaps between the numbers cost little.
    let parts = (u64::from(wanted) * 4).min(rows / PART) as u32;
    let (table, c) = (stream.sql(), quote(&column.name));
    if column.kind.ends_with("int") || ["decimal", "numeric"].contains(&&*column.kind) {
        let sql = format!(
            "SELECT TRY_CAST(min({c}) AS bigint), TRY_CAST(max({c}) AS bigint) FROM {table}"
        );
        if let Some(borders) = even(db, &sql, parts)? {
            let borders: Vec<_> = borders.iter().map(i64::to_string).collect();
            return Ok(elver_sdk::sql::ranges(&c, &borders));
        }
    }
    // The server already knows about 200 values with about as many rows between any two of them.
    let (ty, collation) = (column.ty(), column.collation.as_deref());
    let shown = types::select(column, &T::Text, &format!("CAST(h.range_high_key AS {ty})"));
    let sql = format!(
        "SELECT {shown}, CAST(h.range_rows + h.equal_rows AS bigint) FROM sys.stats AS s \
         JOIN sys.stats_columns AS k ON k.object_id = s.object_id AND k.stats_id = s.stats_id \
         AND k.stats_column_id = 1 \
         JOIN sys.columns AS c ON c.object_id = k.object_id AND c.column_id = k.column_id \
         CROSS APPLY sys.dm_db_stats_histogram(s.object_id, s.stats_id) AS h \
         WHERE s.object_id = {} AND c.name = @P1 AND s.has_filter = 0 AND s.stats_id = \
         (SELECT min(i.index_id) FROM sys.index_columns AS i WHERE i.object_id = c.object_id \
          AND i.column_id = c.column_id AND i.key_ordinal = 1) ORDER BY h.step_number",
        relation.id
    );
    let steps: Vec<(String, u64)> = db
        .query(&sql, &[&column.name])?
        .into_iter()
        .filter_map(|step| match &step[..] {
            [Some(value), Some(rows)] => Some((value.clone(), rows.parse().ok()?)),
            _ => None,
        })
        .collect();
    let literal = |v: &str| match collation {
        Some(collation) => format!("CAST({} COLLATE {collation} AS {ty})", catalog::literal(v)),
        None => format!("CAST('{v}' AS {ty})"),
    };
    let part = steps.iter().map(|s| s.1).sum::<u64>() / u64::from(parts) + 1;
    let (mut borders, mut before) = (vec![], 0);
    for (value, rows) in &steps {
        if before >= part {
            borders.push(literal(value));
            before = 0;
        }
        before += rows;
    }
    // What comes at even times is told in a few long steps.
    if borders.len() < 2 && column.kind.starts_with("date") {
        let second = |f: &str| format!("DATEDIFF_BIG(second, '1970-01-01', {f}({c}))");
        let sql = format!("SELECT {}, {} FROM {table}", second("min"), second("max"));
        let times = even(db, &sql, parts)?.unwrap_or_default();
        let time = |t: i64| format!("CAST('{}' AS {ty})", decode::timestamp(t * 1_000_000));
        borders = times.into_iter().map(time).collect();
    }
    // Parts only have every row once if their borders ascend for the server.
    let ascend = borders.windows(2).map(|pair| format!("{} < {}", pair[0], pair[1]));
    let ascend: Vec<_> = ascend.chain(["1 = 1".into()]).collect();
    let sql = format!("SELECT CASE WHEN {} THEN 1 ELSE 0 END", ascend.join(" AND "));
    match db.value(&sql, &[])?.as_deref() {
        Some("1") => Ok(elver_sdk::sql::ranges(&c, &borders)),
        _ => Ok(whole),
    }
}
