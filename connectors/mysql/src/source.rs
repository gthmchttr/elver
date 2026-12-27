//! The source: whole tables and cursor windows, all read as they were at one moment. Changes are in
//! [`cdc`].

use crate::catalog::{self, Column, Relation};
use crate::cdc::{self, Outlook};
use crate::decode::{Bad, Reader};
use crate::raw;
use crate::settings::Settings;
use crate::time;
use crate::types::{self, Chosen};
use crate::wire::{code, garbled, Connection};
use elver_sdk::arrow::datatypes::SchemaRef;
use elver_sdk::protocol::{
    Bound, ColumnType as T, CursorBounds, CursorValue, Field, Filter, OpenSpec, Partition, ReadEnd,
    ReadMode, ReadSpec, Schema, StreamId, StreamInfo, StreamOpen, StreamPlan, Window,
};
use elver_sdk::sql::{condition, cuts, quote, Cursor, Table, Where};
use elver_sdk::{
    ByStream, Cancel, Error, ErrorClass, LaneWriter, Reject, Result, Snapshot, Source,
};
use serde_json::{json, Value};
use std::sync::{Condvar, Mutex, MutexGuard};
use std::time::Duration;

/// The most connections that read at the same time.
pub const LANES: usize = 8;
/// A table with fewer rows is read by one connection.
const SPLIT: u64 = 100_000;
/// About how many rows a part has at least.
const PART: u64 = 25_000;
/// For keys other than whole numbers, finding the borders means reading the whole index.
const SPLIT_BY_INDEX: u64 = 1_000_000;
/// Seconds to wait for a lock that others may be in the way of. Meanwhile, they wait for us.
const PATIENCE: u32 = 5;

pub struct MySqlSource {
    pub settings: Settings,
    pub options: ByStream<Options>,
}

#[derive(Debug, Clone)]
pub struct Options {
    pub filter: Option<Where>,
    pub types: Chosen,
    pub zero_is_null: bool,
}

/// A table and how it is read.
pub struct Stream {
    pub relation: Relation,
    pub options: Options,
    /// The type of each column, in the same order.
    types: Vec<T>,
}

impl Stream {
    pub fn new(relation: Relation, options: &Options) -> Result<Self> {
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

    /// How to read the values of a column.
    pub fn reader(&self, column: &Column, ty: &T) -> Reader {
        Reader {
            zero_is_null: self.options.zero_is_null,
            trim: *ty == T::NumericText && types::is_widest(column),
            zerofill: *ty == T::NumericText && column.ty.contains("zerofill"),
            check_json: *ty == T::Json && column.kind != "json" && !column.is_json,
        }
    }

    fn sql(&self) -> String {
        self.relation.table.sql()
    }

    fn narrowed(&self, condition: &str) -> String {
        Where::and(self.options.filter.as_ref(), condition)
    }

    pub fn schema(&self, names: &Option<Vec<String>>) -> Result<Schema> {
        let field = |(c, ty): (&Column, &T)| {
            // Dates that are none become null.
            let dates = matches!(ty, T::Date | T::Timestamp { .. });
            Field::new(&c.name, ty.clone(), c.nullable || (dates && self.options.zero_is_null))
        };
        let fields = match names {
            Some(names) => {
                names.iter().map(|n| self.column(n).map(field)).collect::<Result<_>>()?
            }
            None => self.relation.columns.iter().zip(&self.types).map(field).collect(),
        };
        Ok(Schema { fields })
    }

    /// Whether several connections may read it at the same time.
    fn splits(&self) -> bool {
        self.relation.rows.unwrap_or(0) >= SPLIT && split_by(&self.relation).is_some()
    }
}

impl MySqlSource {
    fn table(&self, stream: &StreamId) -> Result<Table> {
        let database = stream.namespace.as_deref().or(self.settings.database());
        let database = database.ok_or_else(|| {
            Error::config(format!("write the database before {:?}, or set `database`", stream.name))
        })?;
        Ok(Table { namespace: Some(database.into()), name: stream.name.clone() })
    }
}

impl Source for MySqlSource {
    fn check(&self, cancel: &Cancel) -> Result<()> {
        Connection::open(&self.settings, cancel).map(drop)
    }

    fn discover(&self, cancel: &Cancel) -> Result<Vec<StreamInfo>> {
        let mut db = Connection::open(&self.settings, cancel)?;
        let _guard = db.cut_on(cancel)?;
        let mut found = vec![];
        let mut outlook = Outlook::new(&mut db, cancel)?;
        for relation in catalog::list(&mut db, self.settings.database())? {
            // Those of the database that was asked for need no more than their name.
            let namespace = match self.settings.database() {
                Some(_) => None,
                None => relation.table.namespace.clone(),
            };
            let id = StreamId { namespace, name: relation.table.name.clone() };
            if relation.columns.is_empty() {
                let why = "a view whose tables are gone or not allowed";
                eprintln!("{} is not listed: {why}", relation.table.label());
                continue;
            }
            let mut stream = Stream::new(relation, self.options.of(&id)?)?;
            let filter = stream.options.filter.clone();
            let filter = filter.map(|f| f.told(estimate(&mut db, &mut stream))).transpose()?;
            let no_resume = Some(cdc::NO_WHERE.to_string());
            let resume = outlook.of(&mut db, &stream.relation, &stream.options)?;
            found.push(StreamInfo {
                id,
                schema: stream.schema(&None)?,
                primary_key: stream.relation.primary_key,
                est_rows: stream.relation.rows,
                est_bytes: stream.relation.bytes,
                filter: filter.map(|f| Filter { no_resume, ..f }),
                resume,
                loses: None,
            });
        }
        Ok(found)
    }

    fn open(&self, spec: &OpenSpec, cancel: &Cancel) -> Result<Box<dyn Snapshot>> {
        let db = Connection::open(&self.settings, cancel)?;
        let _guard = db.cut_on(cancel)?;
        let mut tables = vec![];
        for stream in &spec.streams {
            tables.push((self.table(&stream.stream)?, self.options.of(&stream.stream)?.clone()));
        }
        match &spec.mode {
            ReadMode::Table => {}
            ReadMode::Resume { position: None, .. } => {
                return cdc::first_copy(db, &tables, cancel);
            }
            ReadMode::Resume { position: Some(position), max_rows } => {
                return cdc::changes(db, &tables, position, *max_rows, cancel);
            }
        }
        let view = View::open(db, &tables, None, cancel)?;
        let streams = spec.streams.iter().zip(&view.streams);
        let bounds = view.pool.with(cancel, |db| {
            let one = |(wanted, stream): (&StreamOpen, &Stream)| {
                check(db, stream)?;
                let cursor = wanted.cursor.as_ref();
                cursor.map(|c| cursor_bounds(db, stream, c)).transpose()
            };
            streams.map(one).collect::<Result<Vec<_>>>()
        })?;
        Ok(Box::new(View { bounds, ..view }))
    }
}

/// Is the filter a condition for the rows?
fn check(db: &mut Connection, stream: &Stream) -> Result<()> {
    let Some(filter) = &stream.options.filter else { return Ok(()) };
    filter.check(&stream.sql(), |sql| match db.check(sql)? {
        0 => Ok(()),
        _ => Err(Error::config("it has parameters, which nothing gives a value")),
    })
}

/// Checks the filter, and has the server guess how much it leaves.
fn estimate(db: &mut Connection, stream: &mut Stream) -> Result<()> {
    check(db, stream)?;
    let (kind, at) = if db.version.is_maria() { ("", 8) } else { ("FORMAT=TRADITIONAL ", 9) };
    let rows = stream.narrowed("1 = 1");
    let sql = format!("EXPLAIN {kind}SELECT 1 FROM {} WHERE {rows}", stream.sql());
    // MySQL also says how many of the rows it looks at will be left, in percent.
    let plan = db.query(&sql, &[])?;
    let number = |i: usize| plan.first()?.get(i)?.as_ref()?.parse::<f64>().ok();
    let share = if db.version.is_maria() { 100.0 } else { number(10).unwrap_or(100.0) };
    let relation = &mut stream.relation;
    if let (Some(left), Some(all), 1) = (number(at), relation.rows, plan.len()) {
        let left = (left * share / 100.0).min(all as f64);
        relation.bytes = relation.bytes.map(|b| (b as f64 * left / (all as f64).max(1.0)) as u64);
        relation.rows = Some(left as u64);
    }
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
            // Rows may still be on their way.
            false => idle.alive -= 1,
        }
        self.given.notify_all();
        done
    }
}

/// One open read of one or more streams, as they were at one moment.
pub struct View {
    pub streams: Vec<Stream>,
    bounds: Vec<Option<CursorBounds>>,
    pub pool: Pool,
    /// Keeps others from writing to tables that have no snapshots.
    keeper: Mutex<Option<Connection>>,
}

/// Why connections could not start at the same moment.
enum Missed {
    /// Somebody was in the way.
    Busy,
    /// The user may not lock tables, as the server says.
    NotAllowed(Error),
    Failed(Error),
}

impl From<Error> for Missed {
    fn from(e: Error) -> Self {
        match code(&e) {
            // Waited too long, or the table was changed since the snapshot was taken.
            1205 | 1412 => Self::Busy,
            _ => Self::Failed(e),
        }
    }
}

fn lock_tables<'a>(
    db: &mut Connection,
    relations: impl Iterator<Item = &'a Relation>,
) -> std::result::Result<(), Missed> {
    let tables: Vec<_> = relations.map(|r| format!("{} READ", r.table.sql())).collect();
    db.execute(&format!("SET lock_wait_timeout = {PATIENCE}"))?;
    match db.execute(&format!("LOCK TABLES {}", tables.join(", "))) {
        Ok(_) => Ok(()),
        Err(e) if e.class == ErrorClass::Config => Err(Missed::NotAllowed(e)),
        Err(e) => Err(e.into()),
    }
}

/// Runs while nobody can write to the tables.
pub type Note<'a> = &'a mut dyn FnMut(&mut Connection) -> Result<()>;

/// Keeps the tables from being changed until the transaction of this connection ends.
pub fn hold<'a>(db: &mut Connection, tables: impl Iterator<Item = &'a Table>) -> Result<()> {
    for table in tables {
        db.query(&format!("SELECT 1 FROM {} LIMIT 0", table.sql()), &[])?;
    }
    Ok(())
}

/// Starts a transaction on each connection, between two moments without a single write.
///
/// Snapshots that are taken one after the other do not agree. So a connection of its own keeps
/// everybody from writing until all have theirs, which takes milliseconds. One connection alone
/// needs no lock.
///
/// Each also touches every table, which keeps it from being changed or dropped until the read ends.
fn begin(
    lanes: &mut [Connection],
    mut coordinator: Option<&mut Connection>,
    relations: &[Relation],
    note: Option<Note>,
) -> std::result::Result<(), Missed> {
    let mut lockable = relations.iter().filter(|r| r.has_snapshots).peekable();
    if let Some(db) = coordinator.as_mut().filter(|_| lockable.peek().is_some()) {
        // Only then InnoDB also waits for transactions that were prepared and left alone.
        db.execute(&format!(
            "SET autocommit = 0, innodb_table_locks = 1, innodb_lock_wait_timeout = {PATIENCE}"
        ))?;
        lock_tables(db, lockable)?;
    }
    let mut start = || -> Result<()> {
        for db in lanes.iter_mut() {
            db.execute(&format!("SET lock_wait_timeout = {PATIENCE}"))?;
            db.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")?;
            db.execute("START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY")?;
        }
        for db in lanes.iter_mut() {
            hold(db, relations.iter().map(|r| &r.table))?;
        }
        Ok(())
    };
    let mut started = start();
    if let Some(db) = coordinator {
        if let (Ok(()), Some(note)) = (&started, note) {
            started = note(db);
        }
        db.execute("UNLOCK TABLES")?;
        db.execute("COMMIT")?;
    }
    if started.is_err() {
        for db in lanes.iter_mut().filter(|db| !db.is_lost()) {
            db.execute("ROLLBACK")?;
        }
    }
    Ok(started?)
}

impl View {
    /// `note` needs a moment without writes, so without a lock there is no view.
    pub fn open(
        mut db: Connection,
        tables: &[(Table, Options)],
        mut note: Option<Note>,
        cancel: &Cancel,
    ) -> Result<Self> {
        let find = |db: &mut Connection| -> Result<Vec<Stream>> {
            let find = |(table, options): &(Table, Options)| {
                Stream::new(catalog::find(db, table)?, options)
            };
            tables.iter().map(find).collect()
        };
        let streams = find(&mut db)?;
        let relations: Vec<Relation> = streams.iter().map(|s| s.relation.clone()).collect();
        let settings = db.same_server();

        let mut keeper = None;
        if relations.iter().any(|r| !r.has_snapshots) {
            let mut other = Connection::open(&settings, cancel)?;
            let without: Vec<_> = relations.iter().filter(|r| !r.has_snapshots).collect();
            lock_tables(&mut other, without.iter().copied()).map_err(|e| {
                let names: Vec<_> = without.iter().map(|r| r.table.label()).collect();
                let why = "must be locked while it is read, because its storage engine keeps no \
                           old versions of rows as InnoDB does";
                let (class, more) = match e {
                    Missed::Busy => (ErrorClass::Transient, "others are using it".to_string()),
                    Missed::NotAllowed(e) => (ErrorClass::Config, e.message),
                    Missed::Failed(e) => return e,
                };
                Error::new(class, format!("table {} {why}: {more}", names.join(", ")))
            })?;
            keeper = Some(other);
        }

        let cores = std::thread::available_parallelism().map_or(1, |n| n.get());
        let parts = streams.iter().map(|s| if s.splits() { LANES } else { 1 }).sum::<usize>();
        let wanted = parts.min(LANES).min(cores.max(2));
        let mut lanes = vec![db];
        let mut coordinator = None;
        if wanted > 1 || note.is_some() {
            let others = std::thread::scope(|scope| {
                let open = || Connection::open(&settings, cancel);
                // One more for the lock.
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
        let mut attempt = 0;
        loop {
            cancel.check()?;
            attempt += 1;
            let alone = match begin(
                &mut lanes,
                coordinator.as_mut(),
                &relations,
                note.as_mut().map(|n| &mut **n as Note),
            ) {
                Ok(()) => break,
                Err(Missed::Failed(e)) => return Err(e),
                Err(Missed::Busy) if attempt < 3 => {
                    std::thread::sleep(Duration::from_secs(1));
                    continue;
                }
                Err(Missed::NotAllowed(e)) if note.is_some() => return Err(cdc::not_lockable(e)),
                Err(Missed::Busy) if note.is_some() || coordinator.is_none() => {
                    let why = "others kept the tables from being locked, such as a long \
                               transaction or a change of a table; try again later";
                    return Err(Error::new(ErrorClass::Transient, why));
                }
                Err(Missed::Busy) => "others kept the tables locked".to_string(),
                Err(Missed::NotAllowed(e)) => {
                    format!("{}. GRANT LOCK TABLES to the user to read faster", e.message)
                }
            };
            eprintln!("reading over one connection, to see all rows at one moment: {alone}");
            (coordinator, attempt) = (None, 0);
            lanes.truncate(1);
        }
        drop(guards);
        // Nothing changes these tables from here on, but something may have since the first look.
        let streams = find(&mut lanes[0])?;
        let alive = lanes.len();
        let idle = Mutex::new(Idle { connections: lanes, alive });
        let pool = Pool { idle, given: Condvar::new() };
        Ok(Self { streams, bounds: vec![], pool, keeper: Mutex::new(keeper) })
    }

    pub fn stream(&self, stream: usize) -> Result<&Stream> {
        self.streams.get(stream).ok_or_else(|| Error::fatal("no such stream"))
    }

    /// Statements that together read what is asked, one for each partition.
    pub fn partitions(&self, stream: &Stream, spec: &ReadSpec) -> Result<Vec<Partition>> {
        let columns = match &spec.columns {
            Some(names) => names.iter().map(|n| stream.column(n)).collect::<Result<Vec<_>>>()?,
            None => stream.relation.columns.iter().zip(&stream.types).collect(),
        };
        let window = spec.window.as_ref().map(|w| inside(stream, w)).transpose()?;
        let window = window.map(|w| format!(" AND {w}")).unwrap_or_default();
        let alone = self.pool.lock()?.alive == 1;
        let wanted = if alone { 1 } else { spec.target_partitions };
        let (selected, ranges) = self.pool.with(&Cancel::default(), |db| {
            let selected = columns.iter().map(|(c, ty)| types::select(c, ty, db.version));
            Ok((selected.collect::<Vec<_>>(), ranges(db, stream, wanted)?))
        })?;
        let partition = |(index, range): (usize, String)| {
            let rows = stream.narrowed(&format!("{range}{window}"));
            let (selected, table) = (selected.join(", "), stream.sql());
            let sql = format!("SELECT {selected} FROM {table} WHERE {rows}");
            Partition { index: index as u32, descriptor: json!({ "sql": sql }) }
        };
        Ok(ranges.into_iter().enumerate().map(partition).collect())
    }

    /// Reads one partition. `sequence` is the number that all rows get if they are changes.
    pub fn read_part(
        &self,
        stream: usize,
        partition: &Partition,
        schema: &SchemaRef,
        sequence: Option<i64>,
        out: &mut LaneWriter,
        cancel: &Cancel,
    ) -> Result<()> {
        let sql = partition.descriptor.get("sql").and_then(Value::as_str);
        let sql = sql.ok_or_else(|| Error::fatal("unreadable partition"))?;
        let stream = self.stream(stream)?;
        self.pool.with(cancel, |db| self.copy(db, stream, sql, schema, sequence, out))
    }

    /// Sends what one statement selects into a lane.
    fn copy(
        &self,
        db: &mut Connection,
        stream: &Stream,
        sql: &str,
        schema: &SchemaRef,
        sequence: Option<i64>,
        out: &mut LaneWriter,
    ) -> Result<()> {
        let extra = if sequence.is_some() { 2 } else { 0 };
        let fields = schema.fields();
        let fields = &fields[..fields.len().checked_sub(extra).ok_or_else(garbled)?];
        let reader = |f: &elver_sdk::arrow::datatypes::FieldRef| {
            let (column, ty) = stream.column(f.name())?;
            Ok(stream.reader(column, ty))
        };
        let readers = fields.iter().map(reader).collect::<Result<Vec<_>>>()?;
        let sent = db.start(sql)?;
        if sent.len() != fields.len() {
            return Err(garbled());
        }
        let mut rows = out.rows();
        while let Some(row) = db.next()? {
            let mut bad = None;
            let mut to = readers.iter().zip(rows.columns()).zip(fields);
            raw::each(row, &sent, |value| {
                let ((reader, to), field) = to.next().ok_or_else(garbled)?;
                let Some(value) = value else {
                    to.append_null();
                    return Ok(true);
                };
                match reader.read(value, to) {
                    Ok(()) => return Ok(true),
                    Err(Bad::Read(e)) => return Err(e),
                    Err(Bad::Value(why)) => bad = Some(Reject::new(why).column(field.name())),
                }
                Ok(false)
            })?;
            if let Some(sequence) = sequence {
                cdc::end_change(&mut rows.columns()[fields.len()..], false, sequence);
            }
            let missing = || rows.missing().map(|i| Reject::missing(fields[i].name()));
            let Some(mut reject) = bad.or_else(missing) else {
                rows.end_row()?;
                continue;
            };
            if rows.keeps_rejected() {
                reject = reject.raw(raw::row(fields, &sent, row)?);
            }
            rows.reject_row(reject.of(stream.relation.table.label()))?;
        }
        rows.finish()
    }
}

impl Snapshot for View {
    fn bounds(&self, stream: usize) -> Option<CursorBounds> {
        self.bounds.get(stream).cloned().flatten()
    }

    fn plan(&self, stream: usize, spec: &ReadSpec) -> Result<StreamPlan> {
        let stream = self.stream(stream)?;
        Ok(StreamPlan {
            schema: stream.schema(&spec.columns)?,
            changes: false,
            key: stream.relation.primary_key.clone(),
            partitions: self.partitions(stream, spec)?,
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
        self.read_part(stream, partition, &schema, None, out, cancel)
    }

    /// The runner may still take long to commit. Do not keep the server from cleaning up until then.
    fn finish(&self) -> Result<ReadEnd> {
        self.pool.lock()?.connections.clear();
        self.keeper.lock().map_err(|_| Error::fatal("an earlier read failed badly"))?.take();
        Ok(ReadEnd::default())
    }
}

// Cursors.

/// A text is compared by its bytes, unless its collation does the same.
fn compared(column: &Column, kind: Cursor) -> String {
    let name = quote(&column.name);
    let text = matches!(&*column.kind, "char" | "varchar") || column.kind.ends_with("text");
    match (kind, &column.collation) {
        (Cursor::Text, Some(c)) if text && types::is_exact(c) => name,
        (Cursor::Text, _) => format!("CAST(CAST({name} AS CHAR CHARACTER SET utf8mb4) AS BINARY)"),
        _ => name,
    }
}

fn cursor_kind(column: &Column, ty: &T) -> Result<Cursor> {
    let kind = match (ty, &*column.kind) {
        (T::Text, "binary" | "varbinary" | "vector") => None,
        (T::Text, kind) if kind.ends_with("blob") => None,
        // As text, numbers would not have their order.
        (T::Text, _) if column.collation.is_none() => None,
        _ => Cursor::of(ty),
    };
    kind.ok_or_else(|| Cursor::refused(&column.name, &column.ty))
}

fn cursor_bounds(db: &mut Connection, stream: &Stream, cursor: &str) -> Result<CursorBounds> {
    let (column, ty) = stream.column(cursor)?;
    let kind = cursor_kind(column, ty)?;
    let max = format!("max({})", compared(column, kind));
    let shown = match kind {
        Cursor::Date => format!("DATEDIFF({max}, '1970-01-01')"),
        Cursor::Timestamp { .. } => format!("TIMESTAMPDIFF(MICROSECOND, '1970-01-01', {max})"),
        Cursor::Text => format!("HEX({max})"),
        Cursor::Int | Cursor::Decimal => format!("CAST({max} AS CHAR)"),
    };
    // Both answers come straight from an index if there is one.
    let (table, c) = (stream.sql(), quote(cursor));
    let sql = format!("SELECT {shown} FROM {table} WHERE {}", stream.narrowed("1 = 1"));
    let max = db.query(&sql, &[])?.into_iter().flatten().flatten().next();
    let sql =
        format!("SELECT 1 FROM {table} WHERE {} LIMIT 1", stream.narrowed(&format!("{c} IS NULL")));
    let has_nulls = column.nullable && !db.query(&sql, &[])?.is_empty();
    let value = |v: String| match kind {
        Cursor::Text => kind.value(unhex(&v)?),
        _ => kind.value(v),
    };
    Ok(CursorBounds {
        max: max.map(value).transpose()?,
        unique: stream.relation.is_unique(cursor),
        has_nulls,
    })
}

fn unhex(digits: &str) -> Result<String> {
    let digit = |b: u8| (b as char).to_digit(16).map(|d| d as u8).ok_or_else(garbled);
    let pairs = digits.as_bytes().as_chunks::<2>().0.iter();
    let bytes = pairs.map(|p| Ok(digit(p[0])? << 4 | digit(p[1])?)).collect::<Result<Vec<_>>>()?;
    String::from_utf8(bytes)
        .map_err(|_| Error::new(ErrorClass::BadData, "a cursor holds text that is not UTF-8"))
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02X}")).collect()
}

/// The rows a window selects, as a condition.
fn inside(stream: &Stream, window: &Window) -> Result<String> {
    let (column, ty) = stream.column(&window.cursor)?;
    let kind = cursor_kind(column, ty)?;
    let compared = compared(column, kind);
    let c = quote(&column.name);
    let is_number = |v: &str| v.bytes().all(|b| b.is_ascii_digit() || b"+-.".contains(&b));
    let value = |bound: &Bound| -> Result<Option<String>> {
        Ok(Some(match (kind, &bound.value) {
            (Cursor::Int, CursorValue::Int(v)) => v.to_string(),
            (Cursor::Decimal, CursorValue::Decimal(v)) if is_number(v) => v.clone(),
            (Cursor::Date, CursorValue::Date(v)) => format!("DATE '{}'", time::date((*v).into())),
            (Cursor::Timestamp { utc: a }, CursorValue::TimestampMicros { micros, utc: b })
                if a == *b =>
            {
                format!("TIMESTAMP '{}'", time::moment(*micros))
            }
            (Cursor::Text, CursorValue::Text(v)) if compared == c => format!(
                "_utf8mb4 X'{}' COLLATE {}",
                hex(v.as_bytes()),
                column.collation.as_deref().unwrap_or("utf8mb4_bin")
            ),
            (Cursor::Text, CursorValue::Text(v)) => format!("X'{}'", hex(v.as_bytes())),
            _ => return Ok(None),
        }))
    };
    condition(window, &c, &compared, value)
}

// Partitions.

/// The column whose ranges divide a table: the first of the key by which its rows are sorted, or of
/// another index without nulls.
fn split_by(relation: &Relation) -> Option<&Column> {
    if relation.is_view {
        return None;
    }
    if relation.row.is_some() {
        return relation.row.as_ref();
    }
    let first = relation.primary_key.first();
    let indexed = relation.indexes.iter().filter(|i| i.unique).filter_map(|i| i.columns.first());
    let indexed = indexed.filter(|(_, part)| part.is_none()).map(|(name, _)| name);
    let columns = first.into_iter().chain(indexed);
    let columns = columns.filter_map(|name| relation.columns.iter().find(|c| c.name == *name));
    let sorted = |c: &&Column| match &*c.kind {
        "tinyint" | "smallint" | "mediumint" | "int" | "bigint" | "decimal" | "date"
        | "datetime" | "timestamp" | "char" | "varchar" | "binary" | "varbinary" => true,
        // Others sort in ways that their text does not show.
        _ => false,
    };
    columns.filter(|c| !c.nullable).find(sorted)
}

/// Conditions that divide a table into about even parts.
fn ranges(db: &mut Connection, stream: &Stream, wanted: u32) -> Result<Vec<String>> {
    let whole = vec!["1 = 1".to_string()];
    let rows = stream.relation.rows.unwrap_or(0);
    let Some(column) = split_by(&stream.relation).filter(|_| wanted > 1 && rows >= SPLIT) else {
        return Ok(whole);
    };
    // More parts than lanes, so that gaps between the numbers cost little.
    let parts = (u64::from(wanted) * 4).min(rows / PART) as u32;
    let (table, c) = (stream.sql(), quote(&column.name));
    if column.kind.ends_with("int") {
        let sql = format!("SELECT min({c}), max({c}) FROM {table}");
        let ends = db.query(&sql, &[])?.into_iter().flatten().flatten();
        // Above the highest signed number this gives nothing.
        let ends: Vec<i64> = ends.filter_map(|v| v.parse().ok()).collect();
        if let [min, max] = ends[..] {
            let borders: Vec<_> = cuts(min, max, parts).iter().map(i64::to_string).collect();
            return Ok(elver_sdk::sql::ranges(&c, &borders));
        }
    }
    if rows < SPLIT_BY_INDEX {
        return Ok(whole);
    }
    let bytes = matches!(&*column.kind, "char" | "varchar" | "binary" | "varbinary");
    let shown = if bytes { format!("HEX({c})") } else { format!("CAST({c} AS CHAR)") };
    let literal = |v: String| match (&column.charset, &column.collation) {
        (Some(charset), Some(collation)) if bytes => {
            format!("_{charset} X'{v}' COLLATE {collation}")
        }
        _ if bytes => format!("X'{v}'"),
        _ if column.kind == "decimal" => v,
        _ => format!("'{v}'"),
    };
    let mut borders: Vec<String> = vec![];
    for _ in 1..parts {
        let after = borders.last().map(|b| format!(" WHERE {c} > {b}")).unwrap_or_default();
        let offset = rows / u64::from(parts);
        let sql =
            format!("SELECT {shown} FROM {table}{after} ORDER BY {c} LIMIT 1 OFFSET {offset}");
        match db.query(&sql, &[])?.into_iter().flatten().flatten().next() {
            Some(border) => borders.push(literal(border)),
            None => break,
        }
    }
    Ok(elver_sdk::sql::ranges(&c, &borders))
}
