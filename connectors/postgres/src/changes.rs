//! What logical replication sends, from the stream to the lanes.
//!
//! A lane may only start once it is clear that the read will succeed, and several lanes must not
//! hold up one stream. So everything up to the chosen end is written to a temporary file for each
//! table first.
//!
//! **Values that are not in the log.** If an update leaves a large value as it was, the log only
//! says so. The value must then come from the table, as some later moment shows it. For that the
//! window grows until it includes everything that this moment shows. A row whose last change in the
//! window lacks a value is then read whole from the table; earlier changes of the same row that
//! lack one are left out, because nobody knows any more what they were.

use crate::catalog::Relation;
use crate::cdc::{end_of_log, position_lost, Lsn, Tracked};
use crate::decode::{Bad, Fields, Reader, SIGNATURE};
use crate::raw;
use crate::text;
use crate::types::Shape;
use crate::wire::{array, garbled, Connection};
use elver_sdk::arrow::datatypes::SchemaRef;
use elver_sdk::protocol::ColumnType;
use elver_sdk::rows::{Column as Builder, Rows};
use elver_sdk::sql::{literal, quote};
use elver_sdk::{Cancel, Error, ErrorClass, LaneWriter, Reject, Result};
use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::io::{BufRead, BufReader, BufWriter, Read, Seek, Write};
use std::sync::Mutex;
use std::time::{Duration, Instant};

/// The server drops a client that says nothing for a minute, by default.
const HEARTBEAT: Duration = Duration::from_secs(10);
/// Rows converted, looked up and written together.
const BATCH: usize = 1000;
const BATCH_BYTES: usize = 4 << 20;

/// The columns of a table at some point in the log.
struct Version {
    stream: usize,
    /// Name, type and type modifier.
    columns: Vec<(String, u32, i32)>,
    /// Where the key is.
    key: Vec<usize>,
    /// The log says which row an update changed, even if it changed the key.
    identified: bool,
}

/// The last change of a row, if the log does not hold all of it.
struct Incomplete {
    sequence: i64,
    transaction: u32,
}

struct Transaction {
    /// Where its commit is in the log.
    commit: Lsn,
    id: u32,
}

/// Everything read from the log so far.
pub struct Log<'a> {
    tracked: &'a [Tracked],
    /// By table number. `None` for one that nobody asked for.
    current: HashMap<u32, Option<usize>>,
    versions: Vec<Version>,
    spools: Vec<BufWriter<File>>,
    incomplete: HashMap<(usize, Vec<u8>), Incomplete>,
    /// Changes that lack a value and were followed by another of the same row.
    superseded: HashSet<i64>,
    sequence: i64,
    rows: u64,
    /// Announced, but not yet read, because it is behind the end that was asked for.
    next: Option<Transaction>,
}

/// The fields of a message.
struct Message<'a>(&'a [u8]);

impl<'a> Message<'a> {
    fn take(&mut self, bytes: usize) -> Result<&'a [u8]> {
        let (taken, rest) = self.0.split_at_checked(bytes).ok_or_else(garbled)?;
        self.0 = rest;
        Ok(taken)
    }
    fn byte(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }
    fn u16(&mut self) -> Result<u16> {
        Ok(u16::from_be_bytes(self.take(2)?.try_into().map_err(|_| garbled())?))
    }
    fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_be_bytes(self.take(4)?.try_into().map_err(|_| garbled())?))
    }
    fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_be_bytes(self.take(8)?.try_into().map_err(|_| garbled())?))
    }
    fn text(&mut self) -> Result<String> {
        let end = self.0.iter().position(|b| *b == 0).ok_or_else(garbled)?;
        let text = self.take(end)?;
        self.take(1)?;
        String::from_utf8(text.to_vec()).map_err(|_| garbled())
    }
    fn tuple(&mut self) -> Result<Vec<Value<'a>>> {
        let count = self.u16()?;
        let value = |m: &mut Self| {
            Ok(match m.byte()? {
                b'n' => Value::Null,
                b'u' => Value::Unchanged,
                b't' => {
                    let length = m.u32()? as usize;
                    Value::Text(m.take(length)?)
                }
                _ => return Err(garbled()),
            })
        };
        (0..count).map(|_| value(self)).collect()
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Value<'a> {
    Null,
    Unchanged,
    Text(&'a [u8]),
}

fn put_value(out: &mut Vec<u8>, value: Option<&[u8]>) {
    match value {
        None => out.extend(u32::MAX.to_be_bytes()),
        Some(v) => {
            out.extend((v.len() as u32).to_be_bytes());
            out.extend(v);
        }
    }
}

/// Values in a row, each with its length. Also how a key is remembered.
fn values(packed: &[u8]) -> Result<Vec<Option<&[u8]>>> {
    let (mut m, mut all) = (Message(packed), vec![]);
    while !m.0.is_empty() {
        all.push(match m.u32()? {
            u32::MAX => None,
            length => Some(m.take(length as usize)?),
        });
    }
    Ok(all)
}

fn spool_failed(e: std::io::Error) -> Error {
    let why = format!("cannot keep changes in the temporary directory: {e}. Set TMPDIR to another");
    Error::fatal(why)
}

impl<'a> Log<'a> {
    pub fn new(tracked: &'a [Tracked], sequence: i64) -> Result<Self> {
        let spool = |_| tempfile::tempfile().map(BufWriter::new).map_err(spool_failed);
        Ok(Self {
            tracked,
            current: HashMap::new(),
            versions: vec![],
            spools: tracked.iter().map(spool).collect::<Result<_>>()?,
            incomplete: HashMap::new(),
            superseded: HashSet::new(),
            sequence,
            rows: 0,
            next: None,
        })
    }

    /// The last sequence number used.
    pub fn sequence(&self) -> i64 {
        self.sequence
    }

    /// Reads every transaction whose commit is before `end`, or as many as reach `max_rows`.
    /// Returns where to go on, and whether there is more before `end`.
    pub fn read(
        &mut self,
        stream: &mut Connection,
        db: &mut Connection,
        end: Lsn,
        max_rows: Option<u64>,
    ) -> Result<(Lsn, bool)> {
        let mut last_end = Lsn(0);
        let mut open: Option<Transaction> = None;
        if let Some(next) = self.next.take() {
            if next.commit >= end {
                self.next = Some(next);
                return Ok((end, false));
            }
            open = Some(next);
        }
        let mut spoke = report(stream, true)?;
        let (mut seen, mut moved) = (Lsn(0), Instant::now());
        loop {
            if !stream.ready() {
                // The server answers with how far it is.
                if spoke.elapsed() > Duration::from_millis(20) {
                    spoke = report(stream, true)?;
                }
                if moved.elapsed() > Duration::from_secs(5) && open.is_none() {
                    // The end may lie within a record that nobody makes complete. Writing another
                    // one does. A standby cannot, but there it also cannot happen.
                    let sql = "SELECT pg_logical_emit_message(true, 'elver', '') \
                               WHERE NOT pg_is_in_recovery()";
                    db.batch(sql)?;
                    moved = Instant::now();
                }
                std::thread::sleep(Duration::from_micros(500));
                continue;
            }
            if spoke.elapsed() > HEARTBEAT {
                spoke = report(stream, false)?;
            }
            let body = match stream.message()? {
                (b'd', body) => body,
                (b'E', body) => return Err(crate::wire::server_error(body)),
                (b'c' | b'C' | b'Z', _) => return Err(garbled()),
                _ => continue,
            };
            let mut m = Message(body);
            match m.byte()? {
                b'k' => {
                    let at = Lsn(m.u64()?);
                    m.u64()?;
                    if m.byte()? != 0 {
                        spoke = report(stream, false)?;
                    }
                    if at > seen {
                        (seen, moved) = (at, Instant::now());
                    }
                    if at >= end && open.is_none() {
                        return Ok((end.max(last_end), false));
                    }
                    continue;
                }
                b'w' => drop(m.take(24)?),
                _ => return Err(garbled()),
            }
            moved = Instant::now();
            match m.byte()? {
                b'B' => {
                    let commit = Lsn(m.u64()?);
                    m.u64()?;
                    let transaction = Transaction { commit, id: m.u32()? };
                    if commit >= end {
                        self.next = Some(transaction);
                        return Ok((end.max(last_end), false));
                    }
                    open = Some(transaction);
                }
                b'C' => {
                    m.take(9)?;
                    last_end = Lsn(m.u64()?);
                    open = None;
                    if max_rows.is_some_and(|max| self.rows >= max) {
                        return Ok(match last_end < end {
                            true => (last_end, true),
                            false => (last_end, false),
                        });
                    }
                }
                b'R' => self.relation(&mut m, db)?,
                b'T' => {
                    let count = m.u32()?;
                    m.byte()?;
                    for _ in 0..count {
                        if let Some(version) = self.version(m.u32()?)? {
                            let table = &self.tracked[self.versions[version].stream];
                            return Err(position_lost(format!(
                                "{} was emptied with TRUNCATE, and the log does not say which rows \
                                 it had",
                                table.table().sql()
                            )));
                        }
                    }
                }
                kind @ (b'I' | b'U' | b'D') => {
                    let transaction = open.as_ref().ok_or_else(garbled)?.id;
                    if let Some(version) = self.version(m.u32()?)? {
                        self.change(kind, version, &mut m, transaction)?;
                    }
                }
                // Types by name, origins, messages: nothing that changes a row.
                _ => {}
            }
        }
    }

    fn version(&self, table: u32) -> Result<Option<usize>> {
        // The server describes each table before its first change.
        self.current.get(&table).copied().ok_or_else(garbled)
    }

    /// Remembers what a table looks like from here on.
    fn relation(&mut self, m: &mut Message, db: &mut Connection) -> Result<()> {
        let table = m.u32()?;
        let (_, _, _, count) = (m.text()?, m.text()?, m.byte()?, m.u16()?);
        let (mut columns, mut identity) = (vec![], vec![]);
        for _ in 0..count {
            identity.push(m.byte()? & 1 == 1);
            columns.push((m.text()?, m.u32()?, m.u32()? as i32));
        }
        let is = |t: &Tracked| t.oid == table || t.files.iter().any(|f| f.0 == table);
        let stream = match self.tracked.iter().position(is) {
            Some(stream) => Some(stream),
            // A partition that is new. If it is gone again already, its rows are too.
            None => {
                let roots: Vec<_> = self.tracked.iter().map(|t| t.oid.to_string()).collect();
                let sql = "SELECT n::text FROM unnest($1::oid[]) WITH ORDINALITY AS t(root, n) \
                           WHERE EXISTS (SELECT FROM pg_partition_tree(root) WHERE relid = $2::oid)";
                let roots = format!("{{{}}}", roots.join(","));
                let found = db.query(sql, &[&roots, &table.to_string()])?.pop();
                let n =
                    found.and_then(|row| row.into_iter().next().flatten()?.parse::<usize>().ok());
                n.map(|n| n - 1)
            }
        };
        let Some(stream) = stream else {
            self.current.insert(table, None);
            return Ok(());
        };
        let place = |k: &String| columns.iter().position(|c| c.0 == *k);
        let key = self.tracked[stream].key.iter().map(place).collect::<Option<Vec<_>>>();
        let key = key.ok_or_else(|| {
            let name = self.tracked[stream].table().sql();
            position_lost(format!("{name} had a key column renamed or dropped"))
        })?;
        let identified = key.iter().all(|i| identity[*i]);
        self.current.insert(table, Some(self.versions.len()));
        self.versions.push(Version { stream, columns, key, identified });
        Ok(())
    }

    fn change(
        &mut self,
        kind: u8,
        version: usize,
        m: &mut Message,
        transaction: u32,
    ) -> Result<()> {
        let (mut old, mut new) = (None, None);
        while !m.0.is_empty() {
            match m.byte()? {
                b'K' | b'O' => old = Some(m.tuple()?),
                b'N' => new = Some(m.tuple()?),
                _ => return Err(garbled()),
            }
        }
        if let (Some(old), Some(new)) = (&old, &mut new) {
            for (new, old) in new.iter_mut().zip(old) {
                if let (Value::Unchanged, Value::Text(_)) = (&new, old) {
                    *new = *old;
                }
            }
        }
        // Without it, an update of the key looks like any other.
        if kind == b'U' && old.is_none() && !self.versions[version].identified {
            return Err(self.other_identity(version));
        }
        let old_key = old.as_ref().map(|t| self.key(version, t)).transpose()?;
        let new_key = new.as_ref().map(|t| self.key(version, t)).transpose()?;
        match (kind, &old_key, &new_key) {
            (b'D', Some(key), _) => self.emit(version, key, None, transaction)?,
            (b'U', Some(key), Some(other)) if key != other => {
                self.emit(version, key, None, transaction)?;
            }
            (b'I' | b'U', _, Some(_)) => {}
            _ => return Err(garbled()),
        }
        match (new, new_key) {
            (Some(new), Some(key)) => self.emit(version, &key, Some(&new), transaction),
            _ => Ok(()),
        }
    }

    fn other_identity(&self, version: usize) -> Error {
        let name = self.tracked[self.versions[version].stream].table().sql();
        position_lost(format!(
            "{name} had another replica identity for a while, so the log does not say which rows \
             changed"
        ))
    }

    fn key(&self, version: usize, tuple: &[Value]) -> Result<Vec<u8>> {
        let mut key = vec![];
        for i in &self.versions[version].key {
            match tuple.get(*i) {
                Some(Value::Text(v)) => put_value(&mut key, Some(v)),
                _ => return Err(self.other_identity(version)),
            }
        }
        Ok(key)
    }

    /// Writes one row down: `None` for one that was deleted.
    fn emit(
        &mut self,
        version: usize,
        key: &[u8],
        tuple: Option<&[Value]>,
        transaction: u32,
    ) -> Result<()> {
        let stream = self.versions[version].stream;
        self.sequence += 1;
        self.rows += 1;
        let sequence = self.sequence;
        if !self.incomplete.is_empty() {
            if let Some(earlier) = self.incomplete.remove(&(stream, key.to_vec())) {
                self.superseded.insert(earlier.sequence);
            }
        }
        let mut record = vec![0; 4];
        record.extend((version as u32).to_be_bytes());
        record.extend(sequence.to_be_bytes());
        match tuple {
            None => {
                record.push(b'D');
                record.extend(key);
            }
            Some(tuple) if tuple.contains(&Value::Unchanged) => {
                record.push(b'U');
                record.extend(key);
                let incomplete = Incomplete { sequence, transaction };
                self.incomplete.insert((stream, key.to_vec()), incomplete);
            }
            Some(tuple) => {
                record.push(b'I');
                for value in tuple {
                    match value {
                        Value::Text(v) => put_value(&mut record, Some(v)),
                        _ => put_value(&mut record, None),
                    }
                }
            }
        }
        let length = u32::try_from(record.len() - 4).map_err(|_| garbled())?;
        record[..4].copy_from_slice(&length.to_be_bytes());
        self.spools[stream].write_all(&record).map_err(spool_failed)
    }

    /// Does `past` show the last change of every row that lacks a value? Always true if none does.
    pub fn is_covered(&self, past: Option<&Past>) -> bool {
        let Some(past) = past else { return self.incomplete.is_empty() };
        self.incomplete.values().all(|i| past.seen.shows(i.transaction))
    }

    /// Fails if some change was logged while the table looked different in a way that the table, as
    /// it is now, does not tell. Marks columns whose first appearance in the log is still to come.
    pub fn check_versions(&self, relations: &[Relation], now: &mut [Tracked]) -> Result<()> {
        for (stream, was) in self.tracked.iter().enumerate() {
            let relation = &relations[stream];
            let name = was.table().sql();
            let lost = |why: String| Err(position_lost(format!("{name} {why}")));
            let mut seen: HashSet<&str> = HashSet::new();
            for version in self.versions.iter().filter(|v| v.stream == stream) {
                for (column, oid, modifier) in &version.columns {
                    let current = relation.columns.iter().find(|c| c.name == *column);
                    let same = current
                        .is_none_or(|c| crate::cdc::same_values((*oid, *modifier), c.declared));
                    if !same {
                        return lost(format!(
                            "had another type for column {column:?} for a while, which converted \
                             rows without a trace in the log"
                        ));
                    }
                    if current.is_none() && was.columns.iter().all(|c| c.name != *column) {
                        return lost(format!(
                            "had a column {column:?} that was renamed or dropped"
                        ));
                    }
                }
                for column in &was.columns {
                    let logged = version.columns.iter().any(|c| c.0 == column.name);
                    let current = relation.columns.iter().find(|c| c.name == column.name);
                    let new = column.fresh && !seen.contains(&*column.name);
                    if !logged && !new && current.is_some_and(|c| c.generated.is_none()) {
                        let column = &column.name;
                        return lost(format!(
                            "had column {column:?} under another name for a while"
                        ));
                    }
                }
                seen.extend(version.columns.iter().map(|c| &*c.0));
            }
            for column in &mut now[stream].columns {
                let old = was.columns.iter().find(|c| c.number == column.number);
                column.fresh = old.is_none_or(|c| c.fresh) && !seen.contains(&*column.name);
            }
        }
        Ok(())
    }
}

/// Tells the server that this client lives. Never that it is done with anything: that would let go
/// of changes that no destination has yet.
fn report(stream: &mut Connection, answer: bool) -> Result<Instant> {
    let mut status = vec![b'r'];
    status.extend([0; 32]);
    status.push(u8::from(answer));
    stream.send(b'd', &status)?;
    Ok(Instant::now())
}

/// Which transactions one moment shows.
struct Seen {
    /// Those below this number had ended, except those in `running`.
    limit: u64,
    running: HashSet<u64>,
}

impl Seen {
    /// Reads what Postgres writes as `10:20:10,14,15`.
    fn new(snapshot: &str) -> Option<Self> {
        let mut parts = snapshot.split(':').skip(1);
        let limit = parts.next()?.parse().ok()?;
        let running = parts.next()?.split(',').filter_map(|n| n.parse().ok()).collect();
        Some(Self { limit, running })
    }

    /// The log has only the lower half of a transaction's number.
    fn shows(&self, transaction: u32) -> bool {
        let behind = (self.limit as u32).wrapping_sub(transaction) as i32;
        behind > 0 && !self.running.contains(&(self.limit - behind as u64))
    }
}

/// The tables as they were at one moment after the changes that lack values.
pub struct Past {
    db: Connection,
    seen: Seen,
    /// Everything that this moment shows was committed before.
    pub until: Lsn,
}

impl Past {
    pub fn open(settings: &crate::settings::Settings, cancel: &Cancel) -> Result<Self> {
        let mut db = Connection::open(settings, cancel)?;
        db.batch("SET search_path = ''; BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")?;
        let snapshot = crate::cdc::one(&mut db, "SELECT pg_current_snapshot()::text")?;
        let until = end_of_log(&mut db)?;
        let seen = snapshot.as_deref().and_then(Seen::new).ok_or_else(garbled)?;
        Ok(Self { db, seen, until })
    }
}

/// Everything a lane needs, once the log was read.
pub struct Changes {
    relations: Vec<Relation>,
    versions: Vec<Version>,
    spools: Vec<Mutex<File>>,
    superseded: HashSet<i64>,
    /// Converts values as the first copy did.
    db: Mutex<Connection>,
    past: Mutex<Option<Past>>,
}

/// A column of the lane.
struct Output<'a> {
    name: &'a str,
    shape: Shape,
    scale: i8,
    /// What turns printed values into what the first copy read, if that is needed.
    convert: Option<String>,
}

/// One row on its way to a lane.
struct Change {
    sequence: i64,
    deleted: bool,
    /// In the order of the lane's columns.
    values: Vec<Option<Vec<u8>>>,
}

impl Changes {
    pub fn new(
        log: Log,
        relations: Vec<Relation>,
        past: Option<Past>,
        db: Connection,
    ) -> Result<Self> {
        let spool = |w: BufWriter<File>| {
            let mut file = w.into_inner().map_err(|e| spool_failed(e.into_error()))?;
            file.rewind().map_err(spool_failed)?;
            Ok(Mutex::new(file))
        };
        Ok(Self {
            relations,
            versions: log.versions,
            spools: log.spools.into_iter().map(spool).collect::<Result<_>>()?,
            superseded: log.superseded,
            db: Mutex::new(db),
            past: Mutex::new(past),
        })
    }

    pub fn relation(&self, stream: usize) -> Result<&Relation> {
        self.relations.get(stream).ok_or_else(|| Error::fatal("no such stream"))
    }

    pub fn read(
        &self,
        stream: usize,
        key: &[String],
        schema: &SchemaRef,
        out: &mut LaneWriter,
        cancel: &Cancel,
    ) -> Result<()> {
        let relation = self.relation(stream)?;
        let fields = schema.fields();
        let output = |f: &'_ std::sync::Arc<elver_sdk::arrow::datatypes::Field>| {
            let column = relation.column(f.name())?;
            let (ty, shape) = column.ty.read();
            let convert = column.ty.needs_server().then(|| {
                format!(
                    "SELECT ({})::text FROM (SELECT t::{} AS v, n \
                     FROM unnest($1::text[]) WITH ORDINALITY AS u(t, n) OFFSET 0) AS x ORDER BY n",
                    column.ty.select("v"),
                    column.ty.name
                )
            });
            let scale = if let ColumnType::Decimal { scale, .. } = ty { scale } else { 0 };
            Ok(Output { name: &column.name, shape, scale, convert })
        };
        let columns = &fields[..fields.len() - 2];
        let columns = columns.iter().map(output).collect::<Result<Vec<_>>>()?;
        // Where each of them is in each version of the table, and in a key.
        let place = |v: &Version| -> Vec<Option<usize>> {
            columns.iter().map(|o| v.columns.iter().position(|c| c.0 == o.name)).collect()
        };
        let places: Vec<_> = self.versions.iter().map(place).collect();
        let in_key: Vec<_> = columns.iter().map(|o| key.iter().position(|k| k == o.name)).collect();

        let guard = |db: &Connection| db.cut_on(cancel);
        let _db = guard(&*self.db.lock().map_err(|_| garbled())?)?;
        let _past = self.past.lock().map_err(|_| garbled())?.as_ref().map(|p| guard(&p.db));
        let mut file = self.spools[stream].lock().map_err(|_| garbled())?;
        let mut spool = BufReader::with_capacity(1 << 20, &mut *file);
        let mut rows = out.rows();
        let (mut batch, mut bytes, mut partial, mut record) = (vec![], 0, vec![], vec![]);
        loop {
            let mut length = [0; 4];
            let end = spool.fill_buf().map_err(spool_failed)?.is_empty();
            if !end {
                spool.read_exact(&mut length).map_err(spool_failed)?;
                record.resize(u32::from_be_bytes(length) as usize, 0);
                spool.read_exact(&mut record).map_err(spool_failed)?;
                let mut m = Message(&record);
                let (version, sequence, kind) = (m.u32()? as usize, m.u64()? as i64, m.byte()?);
                if kind == b'U' {
                    if !self.superseded.contains(&sequence) {
                        partial.push((sequence, m.0.to_vec()));
                    }
                } else {
                    let deleted = kind == b'D';
                    let found = values(m.0)?;
                    let place = if deleted { &in_key } else { &places[version] };
                    let value = |at: &Option<usize>| {
                        at.and_then(|i| found.get(i).copied().flatten()).map(<[u8]>::to_vec)
                    };
                    let values = place.iter().map(value).collect();
                    bytes += record.len();
                    batch.push(Change { sequence, deleted, values });
                }
            }
            if batch.len() >= BATCH || bytes > BATCH_BYTES || (end && !batch.is_empty()) {
                cancel.check()?;
                self.send(relation, &columns, std::mem::take(&mut batch), &mut rows)?;
                bytes = 0;
            }
            if partial.len() >= BATCH || (end && !partial.is_empty()) {
                cancel.check()?;
                self.look_up(relation, key, schema, std::mem::take(&mut partial), &mut rows)?;
            }
            if end {
                return rows.finish();
            }
        }
    }

    fn send(
        &self,
        relation: &Relation,
        columns: &[Output],
        mut batch: Vec<Change>,
        rows: &mut Rows,
    ) -> Result<()> {
        for (i, column) in columns.iter().enumerate() {
            let Some(sql) = &column.convert else { continue };
            let present = |c: &&mut Change| c.values[i].is_some();
            let waiting: Vec<&mut Change> = batch.iter_mut().filter(present).collect();
            // What is not text will be rejected with its row.
            let text = |c: &&mut Change| {
                c.values[i].as_deref().and_then(|v| std::str::from_utf8(v).ok()).map(String::from)
            };
            let texts: Vec<_> = waiting.iter().map(text).collect();
            let texts = array(texts.iter().map(|t| t.as_deref()));
            let mut db = self.db.lock().map_err(|_| garbled())?;
            let converted = db.query(sql, &[&texts])?;
            if converted.len() != waiting.len() {
                return Err(garbled());
            }
            for (change, row) in waiting.into_iter().zip(converted) {
                if let Some(value) = row.into_iter().next().flatten() {
                    change.values[i] = Some(value.into_bytes());
                }
            }
        }
        for change in batch {
            let mut bad = None;
            let (to, extra) = rows.columns().split_at_mut(columns.len());
            for ((value, column), to) in change.values.iter().zip(columns).zip(to) {
                let Some(value) = value else {
                    to.append_null();
                    continue;
                };
                match text::read(value, column.scale, column.shape, to) {
                    Ok(()) => {}
                    Err(Bad::Read(e)) => return Err(e),
                    Err(Bad::Value(why)) => {
                        bad = Some(Reject::new(why).column(column.name));
                        break;
                    }
                }
            }
            end_change(extra, change.deleted, change.sequence);
            match bad {
                None => rows.end_row()?,
                Some(mut reject) => {
                    if rows.keeps_rejected() {
                        let names = columns.iter().map(|c| c.name);
                        let values = change.values.iter().map(Option::as_deref);
                        reject = reject.raw(raw::printed(relation, names.zip(values))?);
                    }
                    rows.reject_row(reject.of(relation.table.label()))?;
                }
            }
        }
        Ok(())
    }

    /// Reads whole rows from the past, by key.
    fn look_up(
        &self,
        relation: &Relation,
        key: &[String],
        schema: &SchemaRef,
        partial: Vec<(i64, Vec<u8>)>,
        rows: &mut Rows,
    ) -> Result<()> {
        let columns = schema.fields().len() - 2;
        let fields = &schema.fields()[..columns];
        let mut keys: Vec<Vec<Option<String>>> = vec![vec![]; key.len()];
        for (_, packed) in &partial {
            for (all, value) in keys.iter_mut().zip(values(packed)?) {
                let text = value.map(|v| String::from_utf8(v.to_vec()));
                let bad = |_| {
                    let table = relation.table.label();
                    let why = format!("{table}: a value of its key is not valid UTF-8 text");
                    Error::new(ErrorClass::BadData, why)
                };
                all.push(text.transpose().map_err(bad)?);
            }
        }
        let mut lists: Vec<String> =
            keys.iter().map(|k| literal(&array(k.iter().map(Option::as_deref)))).collect();
        let sequences: Vec<_> = partial.iter().map(|p| p.0.to_string()).collect();
        lists.push(literal(&array(sequences.iter().map(|s| Some(&**s)))));
        let lists: Vec<_> = lists.iter().map(|l| format!("{l}::text[]")).collect();
        let names: Vec<_> = (0..key.len()).map(|i| format!("k{i}")).collect();
        let mut select = vec![];
        let mut readers = vec![];
        for field in fields {
            let column = relation.column(field.name())?;
            let (ty, shape) = column.ty.read();
            readers.push(Reader::new(&ty, shape));
            select.push(column.ty.select(&format!("t.{}", quote(&column.name))));
        }
        let mut same = vec![];
        for (k, name) in key.iter().zip(&names) {
            same.push(format!("t.{} = u.{name}::{}", quote(k), relation.column(k)?.ty.name));
        }
        let sql = format!(
            "COPY (SELECT {}, u.s::int8 FROM unnest({}) AS u({}, s) JOIN {} AS t ON {}) \
             TO STDOUT (FORMAT binary)",
            select.join(", "),
            lists.join(", "),
            names.join(", "),
            relation.table.sql(),
            same.join(" AND ")
        );
        let mut past = self.past.lock().map_err(|_| garbled())?;
        let db = &mut past.as_mut().ok_or_else(garbled)?.db;
        db.start_copy(&sql)?;
        let (mut first, mut found) = (true, 0);
        while let Some(mut row) = db.copied()? {
            if first {
                first = false;
                if row.len() < 19 || !row.starts_with(SIGNATURE) {
                    return Err(garbled());
                }
                row = &row[19..];
                if row.is_empty() {
                    continue;
                }
            }
            if row == [0xff, 0xff] {
                continue;
            }
            found += 1;
            let mut fields = Fields::new(row, columns + 1)?;
            let mut bad = None;
            let (to, extra) = rows.columns().split_at_mut(columns);
            for ((reader, to), f) in readers.iter().zip(to).zip(schema.fields()) {
                match fields.next()? {
                    _ if bad.is_some() => {}
                    None => to.append_null(),
                    Some(value) => match reader.read(value, to) {
                        Ok(()) => {}
                        Err(Bad::Read(e)) => return Err(e),
                        Err(Bad::Value(why)) => {
                            bad = Some(Reject::new(why).column(f.name()));
                        }
                    },
                }
            }
            let sequence = fields.next()?.and_then(|v| v.try_into().ok()).ok_or_else(garbled)?;
            let sequence = i64::from_be_bytes(sequence);
            end_change(extra, false, sequence);
            match bad {
                None => rows.end_row()?,
                Some(mut reject) => {
                    if rows.keeps_rejected() {
                        let lane = &schema.fields()[..columns];
                        reject = reject.raw(raw::copied(relation, lane, row)?);
                    }
                    rows.reject_row(reject.of(relation.table.label()))?;
                }
            }
        }
        if found != partial.len() {
            return Err(Error::fatal(format!(
                "{} rows of {} that the log says exist were not found",
                partial.len() - found,
                relation.table.sql()
            )));
        }
        Ok(())
    }
}

/// The two columns at the end of every row that is a change.
pub fn end_change(extra: &mut [Builder], is_deleted: bool, number: i64) {
    if let [Builder::Bool(deleted), Builder::Int64(sequence)] = extra {
        deleted.append_value(is_deleted);
        sequence.append_value(number);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_transactions_that_had_ended_are_shown() {
        let seen = Seen::new("10:20:10,14").unwrap();
        assert!(seen.shows(9) && seen.shows(11) && seen.shows(19));
        assert!(!seen.shows(10) && !seen.shows(14) && !seen.shows(20) && !seen.shows(21));
        assert!(Seen::new("5:5:").unwrap().shows(4));
        // Just after the lower half started again.
        let seen = Seen::new("4294967290:4294967300:4294967291,4294967298").unwrap();
        assert!(seen.shows(u32::MAX) && seen.shows(1) && seen.shows(3));
        assert!(!seen.shows(4_294_967_291) && !seen.shows(2) && !seen.shows(4));
    }
}
