//! Changes from the binary log.
//!
//! **First read.** Under a lock that keeps everybody from writing to the tables, the connections
//! start their view of them, and the end of the log is noted: the one shows exactly what the other
//! has up to there. The lock is held for milliseconds, and all rows are copied afterwards.
//!
//! **Later reads.** Everything committed up to one point is written to temporary files first, whole
//! transactions in commit order, and the lanes read those. The server keeps no record of its
//! readers, so it deletes its log when its own settings say so, whoever still needs it.
//!
//! **Places.** A place is a file of the log and an offset, which mean something on one server only.
//! That it still has the same log is seen from when the file was made and from the checksum of the
//! last event that was read. Another server is asked for what comes after the transactions that
//! were read, by their global ids (GTIDs).

use crate::binlog::{self, kind, Dump, From, Place};
use crate::catalog::{self, Column, Relation};
use crate::changes::{Changes, Decided, Log};
use crate::ddl;
use crate::gtid::{self, Gtid};
use crate::settings::Settings;
use crate::source::{hold, Options, Stream, View};
use crate::wire::{code, garbled, Connection, Version};
use elver_sdk::arrow::datatypes::SchemaRef;
use elver_sdk::protocol::{Partition, ReadEnd, ReadSpec, StreamPlan};
use elver_sdk::rows::Column as Builder;
use elver_sdk::sql::{literal, Table};
use elver_sdk::{Cancel, Error, ErrorClass, LaneWriter, Result, Snapshot};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashMap;
use std::time::{Duration, Instant, SystemTime};

/// How long to wait for others to finish what they began.
const PATIENCE: Duration = Duration::from_secs(10);
/// The server takes a place in 32 bits.
const FARTHEST: u64 = u32::MAX as u64;

pub const NO_WHERE: &str =
    "`where` cannot be used with `read: resume`: if a row stops fulfilling the condition, the log \
     says so only as a change like any other, and the target would keep the row. Leave out the \
     condition, or read with a cursor";

/// Where to go on. It is all that is remembered between two reads.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct Position {
    /// Whose log `place` is in. Empty if only `gtid` says where to go on.
    server: String,
    place: Place,
    /// When that file of the log was made, in seconds since 1970.
    stamp: u32,
    /// Where the last event before `place` starts, and its checksum.
    last: Option<(u64, u32)>,
    /// Where the first transaction starts that was prepared with `XA PREPARE` but not decided yet.
    prepared: Option<Place>,
    /// How the last ones of those were decided.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    decided: Vec<Decided>,
    /// Every transaction up to `place`.
    gtid: Option<Gtid>,
    /// Of the last change that was handed over.
    sequence: i64,
    #[serde(serialize_with = "pack", deserialize_with = "unpack")]
    streams: Vec<Tracked>,
}

fn pack<S: serde::Serializer>(streams: &[Tracked], to: S) -> Result<S::Ok, S::Error> {
    let text = |t: &Tracked| serde_json::to_string(t).map_err(serde::ser::Error::custom);
    to.collect_seq(streams.iter().map(text).collect::<Result<Vec<_>, _>>()?)
}

fn unpack<'de, D: serde::Deserializer<'de>>(from: D) -> Result<Vec<Tracked>, D::Error> {
    let one = |text: &String| serde_json::from_str(text).map_err(serde::de::Error::custom);
    Vec::<String>::deserialize(from)?.iter().map(one).collect()
}

/// A table as it was at a position.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Tracked {
    pub database: String,
    pub name: String,
    pub key: Vec<String>,
    /// All of them, in the order of the table.
    pub columns: Vec<Column>,
    /// Columns that MariaDB hides behind these.
    pub hidden: usize,
    pub has_history: bool,
    /// A transaction that was undone left nothing in it.
    pub has_undo: bool,
}

impl Tracked {
    pub fn new(relation: &Relation) -> Result<Self> {
        Ok(Self {
            database: relation.table.namespace.clone().unwrap_or_default(),
            name: relation.table.name.clone(),
            key: relation.identity().ok_or_else(|| Error::config(no_key(relation)))?,
            columns: relation.stored(),
            hidden: relation.indexes.iter().filter(|i| i.is_hidden_column).count(),
            has_history: relation.has_history,
            has_undo: relation.has_snapshots,
        })
    }

    pub fn label(&self) -> String {
        Table { namespace: Some(self.database.clone()), name: self.name.clone() }.label()
    }
}

pub fn position_lost(why: impl Into<String>) -> Error {
    Error::new(ErrorClass::PositionLost, why)
}

// What a server needs.

/// The settings of the server that say what is in its log.
pub struct Server {
    version: Version,
    settings: HashMap<String, String>,
}

impl Server {
    pub fn look(db: &mut Connection) -> Result<Self> {
        let names =
            "'log_bin', 'binlog_format', 'binlog_row_image', 'binlog_expire_logs_seconds', \
                     'binlog_expire_logs_auto_purge', 'expire_logs_days', 'max_binlog_total_size', \
                     'gtid_mode', 'server_uuid', 'server_id', 'log_replica_updates', \
                     'log_slave_updates', 'binlog_storage_engine', 'gtid_slave_pos'";
        let sql = format!("SHOW GLOBAL VARIABLES WHERE variable_name IN ({names})");
        let pair = |row: Vec<Option<String>>| {
            let mut row = row.into_iter().map(Option::unwrap_or_default);
            Some((row.next()?.to_lowercase(), row.next()?))
        };
        let settings = db.query(&sql, &[])?.into_iter().filter_map(pair).collect();
        Ok(Self { version: db.version, settings })
    }

    fn get(&self, name: &str) -> &str {
        self.settings.get(name).map_or("", |v| v)
    }

    /// Which server it is, as far as its log is concerned.
    fn id(&self) -> String {
        // The `server_uid` of MariaDB may change with the network, as it does in containers. The
        // other number at least differs between replicas, and the log itself is looked at too.
        let name = if self.version.is_maria() { "server_id" } else { "server_uuid" };
        self.get(name).to_string()
    }

    fn has_gtids(&self) -> bool {
        self.version.is_maria() || self.get("gtid_mode") == "ON"
    }

    /// Fails with what to do if the log does not have what it takes.
    fn check(&self) -> Result<()> {
        let maria = self.version.is_maria();
        let managed = "Managed services have settings for it, and some need backups to be on. \
                       Without it, use a cursor column";
        if self.get("log_bin") != "ON" {
            let fix = match maria {
                true => "Set log_bin and binlog_format = ROW in the file with its settings",
                false => "Remove skip-log-bin or disable-log-bin from the file with its settings",
            };
            return Err(Error::config(format!(
                "reading changes needs the binary log, which this server does not write. {fix} and \
                 restart it. {managed}"
            )));
        }
        // A setting that is no longer there has the only value that was left.
        for (name, wanted) in
            [("binlog_format", &["ROW"][..]), ("binlog_row_image", &["FULL", "FULL_NODUP"])]
        {
            let is = self.get(name);
            if !is.is_empty() && !wanted.contains(&is) {
                return Err(Error::config(format!(
                    "reading changes needs {name} = {}, and this server has {is}. Run SET GLOBAL \
                     {name} = '{0}', which holds for sessions that start afterwards, and put it into \
                     the file with its settings. {managed}",
                    wanted[0]
                )));
            }
        }
        if self.get("binlog_storage_engine").eq_ignore_ascii_case("innodb") {
            return Err(Error::config(
                "this server keeps its binary log in InnoDB (binlog_storage_engine), which has no \
                 places that Elver could remember. Remove the setting and restart the server, or \
                 use a cursor column",
            ));
        }
        Ok(())
    }

    /// A replica whose log lacks what it gets from its own source.
    fn check_replica(&self, db: &mut Connection) -> Result<()> {
        let logs = [self.get("log_replica_updates"), self.get("log_slave_updates")];
        if logs.contains(&"ON") {
            return Ok(());
        }
        let maria = self.version.is_maria();
        if maria && self.get("gtid_slave_pos").is_empty() {
            return Ok(());
        }
        let sql = if maria { "SHOW ALL SLAVES STATUS" } else { "SHOW REPLICA STATUS" };
        // Not every user may ask.
        if db.query(sql, &[]).is_ok_and(|rows| rows.is_empty()) {
            return Ok(());
        }
        Err(Error::config(
            "this server is a replica that does not write what it gets into its own binary log. Set \
             log_replica_updates (log_slave_updates in MariaDB) and restart it, or read from its \
             source",
        ))
    }

    /// How long the server remembers changes.
    fn retention(&self) -> String {
        let number = |name: &str| self.get(name).parse::<f64>().unwrap_or(0.0);
        let seconds = match number("binlog_expire_logs_seconds") {
            0.0 => number("expire_logs_days") * 86_400.0,
            seconds => seconds,
        };
        let forever = seconds == 0.0 || self.get("binlog_expire_logs_auto_purge") == "OFF";
        let time = match seconds {
            s if s >= 172_800.0 => format!("for {} days", (s / 86_400.0) as u64),
            s if s >= 7200.0 => format!("for {} hours", (s / 3600.0) as u64),
            s => format!("for {} minutes", (s / 60.0) as u64),
        };
        let size = match number("max_binlog_total_size") {
            0.0 => String::new(),
            size => format!(", and up to {} MB of it", (size / 1e6) as u64),
        };
        match (forever, &*size) {
            (true, "") => "the server keeps its log until somebody deletes it".into(),
            (true, _) => format!("the server keeps its log{}", &size[4..]),
            _ => format!(
                "the server keeps its log {time}{size}; if the next load comes later, everything \
                 must be read again"
            ),
        }
    }
}

/// Where the log ends, and which databases it leaves out.
struct End {
    place: Place,
    only: String,
    without: String,
}

fn end_of_log(db: &mut Connection) -> Result<End> {
    let maria = db.version.is_maria();
    let old = maria || db.version.number < (8, 2, 0);
    let sql = if old { "SHOW MASTER STATUS" } else { "SHOW BINARY LOG STATUS" };
    let rows = db.query(sql, &[]).map_err(|e| match code(&e) {
        1227 => {
            let right = if maria { "BINLOG MONITOR" } else { "REPLICATION CLIENT" };
            Error::config(format!(
                "{}. Reading changes needs this right: GRANT {right} ON *.* TO the user",
                e.message
            ))
        }
        _ => e,
    })?;
    let mut row =
        rows.into_iter().next().unwrap_or_default().into_iter().map(Option::unwrap_or_default);
    let mut next = || row.next().unwrap_or_default();
    let (file, offset) = (next(), next().parse().map_err(|_| garbled())?);
    Ok(End { place: Place { file, offset }, only: next(), without: next() })
}

impl End {
    /// Databases that the server is set to leave out of its log.
    fn check(&self, relation: &Relation) -> Result<()> {
        let database = relation.table.namespace.as_deref().unwrap_or_default();
        let has = |list: &str| list.split(',').any(|d| d.eq_ignore_ascii_case(database));
        if (self.only.is_empty() || has(&self.only)) && !has(&self.without) {
            return Ok(());
        }
        Err(Error::config(format!(
            "changes of {} are not in the binary log: the server leaves out its database, as \
             binlog_do_db or binlog_ignore_db say",
            relation.table.label()
        )))
    }
}

fn no_key(relation: &Relation) -> String {
    format!(
        "cannot read changes of {}: nothing identifies its rows; add a primary key, or a unique \
         index on NOT NULL columns",
        relation.table.label()
    )
}

/// Why changes of a table cannot be read, whatever the server is set to.
fn refused(relation: &Relation, options: &Options) -> Option<String> {
    let name = relation.table.label();
    if relation.is_view {
        return Some(format!(
            "cannot read changes of {name}: it is a view; read the tables below it"
        ));
    }
    if options.filter.is_some() {
        return Some(NO_WHERE.into());
    }
    if relation.columns.iter().any(|c| c.is_end && c.kind == "bigint") {
        return Some(format!(
            "cannot read changes of {name}: it is versioned by numbers of transactions, and the \
             server logs statements instead of rows for such tables; version it by timestamps, or \
             read with a cursor or in full"
        ));
    }
    if let Some(cascade) = &relation.cascades {
        return Some(format!(
            "cannot read changes of {name}: {cascade} deletes or updates its rows without a trace in \
             the binary log. Make it ON DELETE RESTRICT and ON UPDATE RESTRICT, or read with a \
             cursor or in full"
        ));
    }
    relation.identity().is_none().then(|| no_key(relation))
}

/// Explains why others cannot be kept from writing for the moment that a first read needs.
pub fn not_lockable(e: Error) -> Error {
    Error::config(format!(
        "{}. To read changes, the tables must be locked for a moment: GRANT LOCK TABLES on them to \
         the user",
        e.message
    ))
}

/// What the server and this user lack for all tables, or how long the log is kept.
pub struct Outlook {
    server: Result<(String, End)>,
    /// By database, whether its tables may be locked.
    lockable: HashMap<String, Option<String>>,
}

impl Outlook {
    pub fn new(db: &mut Connection, cancel: &Cancel) -> Result<Self> {
        let mut look = || -> Result<(String, End)> {
            let server = Server::look(db)?;
            server.check()?;
            server.check_replica(db)?;
            let end = end_of_log(db)?;
            // Only trying shows whether the user may read the log.
            stamp(&db.same_server(), &end.place, cancel)?;
            Ok((server.retention(), end))
        };
        let server = look();
        match server {
            Err(e) if e.class != ErrorClass::Config => Err(e),
            server => Ok(Self { server, lockable: HashMap::new() }),
        }
    }

    pub fn of(
        &mut self,
        db: &mut Connection,
        relation: &Relation,
        options: &Options,
    ) -> Result<elver_sdk::protocol::Resume> {
        let refuse =
            |why: String| Ok(elver_sdk::protocol::Resume { refused: Some(why), note: None });
        let (note, end) = match &self.server {
            Ok(found) => found,
            Err(e) => return refuse(e.message.clone()),
        };
        if let Some(why) = refused(relation, options) {
            return refuse(why);
        }
        if let Err(e) = end.check(relation) {
            return refuse(e.message);
        }
        let database = relation.table.namespace.clone().unwrap_or_default();
        if !self.lockable.contains_key(&database) {
            // The server looks at rights first. There is no such table to be locked.
            let none = Table { namespace: Some(database.clone()), name: "_elver_none".into() };
            let tried = db.execute(&format!("LOCK TABLES {} READ", none.sql()));
            let why = match tried {
                Err(e) if matches!(code(&e), 1044 | 1142) => Some(not_lockable(e).message),
                Err(e) if db.is_lost() => return Err(e),
                Err(_) => None,
                Ok(_) => db.execute("UNLOCK TABLES").map(|_| None)?,
            };
            self.lockable.insert(database.clone(), why);
        }
        match self.lockable.get(&database).cloned().flatten() {
            Some(why) => refuse(why),
            None => Ok(elver_sdk::protocol::Resume { refused: None, note: Some(note.clone()) }),
        }
    }
}

fn check_all(server: &Server, end: &End, streams: &[Stream]) -> Result<()> {
    server.check()?;
    for stream in streams {
        end.check(&stream.relation)?;
        if let Some(why) = refused(&stream.relation, &stream.options) {
            return Err(Error::config(why));
        }
    }
    Ok(())
}

/// When a file of the log was made.
fn stamp(settings: &Settings, place: &Place, cancel: &Cancel) -> Result<u32> {
    let mut dump = Dump::open(settings, From::Place(place), cancel)?;
    while dump.stamp.is_none() && dump.next(&mut |_, _| Ok(()))? {}
    dump.stamp.ok_or_else(garbled)
}

/// Every transaction up to a place, by its global id. `None` if the server cannot tell.
fn gtids_at(
    db: &mut Connection,
    server: &Server,
    place: &Place,
    cancel: &Cancel,
) -> Result<Option<Gtid>> {
    let mut one = |sql: &str| -> Result<String> {
        Ok(db.query(sql, &[])?.into_iter().flatten().flatten().next().unwrap_or_default())
    };
    if server.version.is_maria() {
        let sql = format!("SELECT BINLOG_GTID_POS({}, {})", literal(&place.file), place.offset);
        let last: gtid::Last = one(&sql)?.parse()?;
        return Ok(Some(Gtid::MariaDb(last)));
    }
    if !server.has_gtids() {
        return Ok(None);
    }
    // A transaction that is in the log up to there either counts as executed, or is about to.
    let owned = "SELECT @@global.gtid_owned";
    let waiting = one(owned)?;
    let ids = |owned: &str| -> Vec<String> {
        let mut source = String::new();
        let part = |part: &str| {
            let (before, number) = part.split('#').next().unwrap_or_default().rsplit_once(':')?;
            if !before.is_empty() {
                source = before.to_string();
            }
            Some(format!("{source}:{number}"))
        };
        owned.split(',').map(str::trim).filter_map(part).collect()
    };
    let waiting = ids(&waiting);
    let started = Instant::now();
    while !waiting.is_empty() && ids(&one(owned)?).iter().any(|id| waiting.contains(id)) {
        if started.elapsed() > PATIENCE {
            return Ok(None);
        }
        cancel.check()?;
        std::thread::sleep(Duration::from_millis(5));
    }
    let mut set: gtid::Set = one("SELECT @@global.gtid_executed")?.parse()?;
    // Those that came after the place are in the log behind it.
    let end = end_of_log(db)?.place;
    let mut dump = Dump::open(&db.same_server(), From::Place(place), cancel)?;
    while !dump.place.reaches(&end) {
        let more = dump.next(&mut |_, event| {
            match event.kind {
                kind::GTID => set.remove(&gtid::plain(event.body)?),
                kind::GTID_TAGGED => set.remove(&gtid::tagged(event.body)?),
                _ => {}
            }
            Ok(())
        })?;
        if !more {
            break;
        }
    }
    Ok(Some(Gtid::MySql(set)))
}

// The first read.

/// Copies all rows as they were at one place in the log.
pub fn first_copy(
    mut db: Connection,
    tables: &[(Table, Options)],
    cancel: &Cancel,
) -> Result<Box<dyn Snapshot>> {
    let server = Server::look(&mut db)?;
    server.check()?;
    server.check_replica(&mut db)?;
    let settings = db.same_server();
    let mut end = end_of_log(&mut db)?;
    // Before anybody has to wait: whether the user may read the log at all.
    stamp(&settings, &end.place, cancel)?;
    for (table, options) in tables {
        let relation = catalog::find(&mut db, table)?;
        if let Some(why) = refused(&relation, options) {
            return Err(Error::config(why));
        }
    }
    let mut note = |db: &mut Connection| {
        end = end_of_log(db)?;
        Ok(())
    };
    let view = View::open(db, tables, Some(&mut note), cancel)?;
    check_all(&server, &end, &view.streams)?;
    let place = end.place;
    let now = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH);
    let gtid = view.pool.with(cancel, |db| gtids_at(db, &server, &place, cancel))?;
    let position = Position {
        server: server.id(),
        stamp: stamp(&settings, &place, cancel)?,
        place,
        last: None,
        prepared: None,
        decided: vec![],
        gtid,
        // A later full copy again starts above everything before it.
        sequence: now.map_or(0, |t| t.as_micros() as i64),
        streams: view.streams.iter().map(|s| Tracked::new(&s.relation)).collect::<Result<_>>()?,
    };
    Ok(Box::new(FirstCopy { view, position }))
}

struct FirstCopy {
    view: View,
    position: Position,
}

/// How changes of a stream look.
fn plan(stream: &Stream, key: &[String], spec: &ReadSpec) -> Result<StreamPlan> {
    let schema = stream.schema(&spec.columns)?;
    if spec.window.is_some() {
        return Err(Error::config("changes cannot be narrowed to a window of a cursor"));
    }
    if let Some(k) = key.iter().find(|k| schema.fields.iter().all(|f| f.name != **k)) {
        let table = stream.relation.table.label();
        return Err(Error::config(format!(
            "{table} is read as changes, so key column {k:?} is needed"
        )));
    }
    Ok(StreamPlan { schema, changes: true, key: key.to_vec(), partitions: vec![] })
}

impl Snapshot for FirstCopy {
    fn plan(&self, stream: usize, spec: &ReadSpec) -> Result<StreamPlan> {
        let source = self.view.stream(stream)?;
        let plan = plan(source, &self.position.streams[stream].key, spec)?;
        Ok(StreamPlan { partitions: self.view.partitions(source, spec)?, ..plan })
    }

    fn read(
        &self,
        stream: usize,
        partition: &Partition,
        schema: SchemaRef,
        out: &mut LaneWriter,
        cancel: &Cancel,
    ) -> Result<()> {
        let sequence = Some(self.position.sequence);
        self.view.read_part(stream, partition, &schema, sequence, out, cancel)
    }

    fn finish(&self) -> Result<ReadEnd> {
        self.view.finish()?;
        end(&self.position, false)
    }
}

fn end(position: &Position, more: bool) -> Result<ReadEnd> {
    let position = serde_json::to_value(position).map_err(|_| garbled())?;
    Ok(ReadEnd { position: Some(position), more })
}

/// The two columns at the end of every row that is a change.
pub fn end_change(extra: &mut [Builder], is_deleted: bool, number: i64) {
    if let [Builder::Bool(deleted), Builder::Int64(sequence)] = extra {
        deleted.append_value(is_deleted);
        sequence.append_value(number);
    }
}

// Later reads.

/// The tables as they are now, and where the log ends that made them so.
fn now(db: &mut Connection, tables: &[(Table, Options)]) -> Result<(Vec<Stream>, End)> {
    // While they are held nobody can change their columns, and whoever did has logged it.
    db.execute("START TRANSACTION READ ONLY")?;
    let look = |db: &mut Connection| {
        for (table, _) in tables {
            catalog::find(db, table)?;
        }
        hold(db, tables.iter().map(|(t, _)| t))?;
        let find =
            |(table, options): &(Table, Options)| Stream::new(catalog::find(db, table)?, options);
        let streams = tables.iter().map(find).collect::<Result<_>>()?;
        Ok((streams, end_of_log(db)?))
    };
    let found = look(db);
    if !db.is_lost() {
        db.execute("COMMIT")?;
    }
    found
}

/// Whether another server can go on after the transactions that were read.
fn check_other(db: &mut Connection, position: &Position, server: &Server) -> Result<Gtid> {
    let lost = |why: &str| position_lost(format!("this is another server than before, and {why}"));
    let Some(gtid) = position.gtid.clone().filter(|_| server.has_gtids()) else {
        return Err(lost(
            "without global transaction ids nobody knows where its log goes on. Set gtid_mode = ON on \
             all servers to be able to change between them",
        ));
    };
    if position.prepared.is_some() {
        return Err(lost("a transaction was prepared with XA PREPARE and not decided yet"));
    }
    let behind = || {
        Error::new(
            ErrorClass::Transient,
            "this server lacks transactions that were loaded from another one. Try again once it \
             caught up. If it never will, load everything again",
        )
    };
    let mut value = |sql: &str| -> Result<String> {
        Ok(db.query(sql, &[])?.into_iter().flatten().flatten().next().unwrap_or_default())
    };
    match &gtid {
        Gtid::MySql(set) if !server.version.is_maria() => {
            let ours = literal(&set.to_string());
            if value(&format!("SELECT GTID_SUBSET({ours}, @@global.gtid_executed)"))? != "1" {
                return Err(behind());
            }
            if value(&format!("SELECT GTID_SUBSET(@@global.gtid_purged, {ours})"))? != "1" {
                return Err(lost("it already deleted log that is still needed"));
            }
        }
        // The server itself says if log is missing.
        Gtid::MariaDb(ours) if server.version.is_maria() => {
            let has: gtid::Last = value("SELECT @@global.gtid_binlog_pos")?.parse()?;
            if ours.is_ahead_of(&has) {
                return Err(behind());
            }
        }
        _ => return Err(lost("it is of another kind")),
    }
    Ok(gtid)
}

/// The transactions that wait for a decision. `None` if this user may not know.
fn prepared(db: &mut Connection) -> Result<Option<Vec<Vec<u8>>>> {
    // The format, the lengths of both parts of the name, and the name as `0x...`.
    let maria = db.version.is_maria();
    let sql = if maria { "XA RECOVER FORMAT = 'SQL'" } else { "XA RECOVER CONVERT XID" };
    let rows = match db.query(sql, &[]) {
        Ok(rows) => rows,
        Err(e) if db.is_lost() => return Err(e),
        // MySQL has a right for it, XA_RECOVER_ADMIN.
        Err(_) => return Ok(None),
    };
    let one = |mut row: Vec<Option<String>>| {
        let name = row.pop()??;
        if maria {
            return Some(ddl::xid(&name));
        }
        let number = |i: usize| row.get(i)?.as_ref()?.parse::<usize>().ok();
        let digits = name.strip_prefix("0x")?;
        let (global, branch) = digits.split_at_checked(2 * number(1)?)?;
        Some(ddl::xid(&format!("X'{global}',X'{branch}',{}", number(0)?)))
    };
    // One that cannot be read would count as lost.
    Ok(rows.into_iter().map(one).collect())
}

/// Reads what was committed since `position`.
pub fn changes(
    mut db: Connection,
    tables: &[(Table, Options)],
    position: &Value,
    max_rows: Option<u64>,
    cancel: &Cancel,
) -> Result<Box<dyn Snapshot>> {
    let old: Position = serde_json::from_value(position.clone())
        .map_err(|_| position_lost("the saved position was not written by this connector"))?;
    let server = Server::look(&mut db)?;
    server.check()?;
    server.check_replica(&mut db)?;
    let prepared = prepared(&mut db)?;
    let (streams, end) = now(&mut db, tables)?;
    check_all(&server, &end, &streams)?;
    // The streams asked for, in that order, as they were at the position.
    let mut tracked = vec![];
    for table in streams.iter().map(|s| &s.relation.table) {
        let is =
            |t: &&Tracked| Some(&t.database) == table.namespace.as_ref() && t.name == table.name;
        tracked.push(old.streams.iter().find(is).cloned().ok_or_else(|| {
            position_lost(format!("{} was not read up to the saved position", table.label()))
        })?);
    }
    let target = end.place;
    let id = server.id();
    let elsewhere = old.server != id;
    let gtid = if elsewhere { Some(check_other(&mut db, &old, &server)?) } else { None };

    let ignores_case = catalog::ignores_case(&mut db)?;
    let mut log =
        Log::new(&tracked, old.sequence, old.gtid.clone(), old.decided.clone(), ignores_case)?;
    let settings = db.same_server();
    let mut dump = match &gtid {
        Some(gtid) => Dump::open(&settings, From::After(gtid), cancel)?,
        None => {
            log.skip_until(&old.place);
            let last = old.last.map(|(offset, _)| Place { offset, ..old.place.clone() });
            let from = old.prepared.as_ref().or(last.as_ref()).unwrap_or(&old.place);
            Dump::open(&settings, From::Place(from), cancel)?
        }
    };
    let mut proof = Proof { old: &old, made: elsewhere, seen: elsewhere || old.last.is_none() };
    let mut waiting = (dump.place.clone(), Instant::now());
    let mut more = false;
    let complete = loop {
        cancel.check()?;
        if dump.place.reaches(&target) && proof.holds() && log.is_between() {
            break true;
        }
        if !dump.next(&mut |place, event| log.event(place, &event))? {
            // The log goes on from here, but another server may have left out transactions that
            // were read before, so only their ids say how far this is.
            if elsewhere {
                break true;
            }
            if dump.place.reaches(&target) && !proof.holds() {
                return Err(another_log());
            }
            if waiting.0 != dump.place {
                waiting = (dump.place.clone(), Instant::now());
            }
            if waiting.1.elapsed() > PATIENCE {
                let why = "the log of the server ends before the place that it says it is at";
                return Err(Error::new(ErrorClass::Transient, why));
            }
            // What was just written may take a moment to be shown to readers.
            std::thread::sleep(Duration::from_millis(20));
            dump = Dump::open(&settings, From::Place(&dump.place), cancel)?;
            continue;
        }
        proof.look(&dump)?;
        let enough = max_rows.is_some_and(|max| log.rows() >= max);
        if enough && log.can_stop() && proof.holds() && dump.place.offset <= FARTHEST {
            more = !dump.place.reaches(&target);
            break !more;
        }
    };
    let reached = dump.place.reaches(&target);
    if let Some(prepared) = prepared.filter(|_| reached) {
        log.forget(&prepared);
    }
    let mut position = Position {
        server: if reached || !complete || !elsewhere { id } else { String::new() },
        place: dump.place.clone(),
        stamp: dump.stamp.unwrap_or(old.stamp),
        last: dump.last,
        prepared: log.prepared(),
        decided: log.decided(),
        gtid: log.gtid(),
        sequence: log.sequence(),
        streams: tracked.clone(),
    };
    drop(dump);
    if complete {
        position.streams =
            streams.iter().map(|s| Tracked::new(&s.relation)).collect::<Result<_>>()?;
        if position.gtid.is_none() && reached {
            position.gtid = gtids_at(&mut db, &server, &position.place, cancel)?;
        }
    }
    let changes = Changes::new(log, streams, complete, db)?;
    Ok(Box::new(Later { changes, position, more }))
}

/// Makes sure that the log is the one that was read before.
struct Proof<'a> {
    old: &'a Position,
    /// The file was made when it should.
    made: bool,
    /// The last event that was read is where it was.
    seen: bool,
}

impl Proof<'_> {
    fn look(&mut self, dump: &Dump) -> Result<()> {
        if self.holds() {
            return Ok(());
        }
        let Some(stamp) = dump.stamp else { return Ok(()) };
        if dump.place.file == self.old.place.file {
            self.made = stamp == self.old.stamp;
            self.seen |= dump.last == self.old.last && dump.place == self.old.place;
        }
        if !self.holds() && (!self.made || dump.place.reaches(&self.old.place)) {
            return Err(another_log());
        }
        Ok(())
    }

    fn holds(&self) -> bool {
        self.made && self.seen
    }
}

fn another_log() -> Error {
    position_lost(
        "the server has another binary log than before: it was reset, lost its end in a crash, or \
         was restored from a backup",
    )
}

struct Later {
    changes: Changes,
    position: Position,
    more: bool,
}

impl Snapshot for Later {
    fn plan(&self, stream: usize, spec: &ReadSpec) -> Result<StreamPlan> {
        let source = self.changes.stream(stream)?;
        let plan = plan(source, &source.relation.identity().unwrap_or_default(), spec)?;
        // One after the other, because the order of changes counts. Without any, the sink need not
        // stage them.
        let whole = Partition { index: 0, descriptor: Value::Null };
        let partitions = self.changes.has_any(stream)?.then_some(whole);
        Ok(StreamPlan { partitions: partitions.into_iter().collect(), ..plan })
    }

    fn read(
        &self,
        stream: usize,
        _: &Partition,
        schema: SchemaRef,
        out: &mut LaneWriter,
        cancel: &Cancel,
    ) -> Result<()> {
        self.changes.read(stream, &schema, out, cancel)
    }

    fn finish(&self) -> Result<ReadEnd> {
        end(&self.position, self.more)
    }
}

/// Fails if an event cannot be left out.
pub fn check_unknown(event: &binlog::Event) -> Result<()> {
    if binlog::can_be_ignored(event) {
        return Ok(());
    }
    Err(binlog::damaged(&format!(
        "it has an event of the unknown kind {}; look for a newer version of this connector",
        event.kind
    )))
}
