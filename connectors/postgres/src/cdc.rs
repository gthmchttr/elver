//! Changes from the write-ahead log, through logical replication.
//!
//! **First read.** A temporary slot is created together with a snapshot, and all rows are copied
//! from that snapshot. Only once they are copied is the slot made to last, so a copy that dies
//! leaves nothing behind that would keep the server from deleting its log.
//!
//! **Later reads.** Everything committed up to one point is written to temporary files first, whole
//! transactions in commit order, and the lanes read those. The slot itself only moves in
//! [`acknowledge`].
//!
//! **Names.** `elver_<tables>_<random>`, where `<tables>` is a hash of the tables read. Until its
//! position was acknowledged once, the name ends in `_new`: such a slot belongs to a run that is
//! still going, which then holds a lock on its name, or to one that died before it committed.

use crate::catalog::{self, Column, Relation, UNIQUE};
use crate::changes::{end_change, Changes, Log, Past};
use crate::settings::Settings;
use crate::source::{self, chosen, infinite, View};
use crate::wire::{code, garbled, Connection};
use elver_sdk::arrow::datatypes::SchemaRef;
use elver_sdk::protocol::{Field, Partition, ReadEnd, ReadSpec, Schema, StreamId, StreamPlan};
use elver_sdk::sql::{hash, list, literal, quote, Infinite, Table};
use elver_sdk::{ByStream, Cancel, Error, ErrorClass, LaneWriter, Result, Snapshot};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::hash::{BuildHasher, Hasher};
use std::sync::Mutex;
use std::time::{Duration, Instant};

/// How long to wait for a connection that died to let go of the slot.
const PATIENCE: Duration = Duration::from_secs(15);

#[derive(Debug, Clone)]
pub struct Options {
    pub infinite: ByStream<Infinite>,
    /// Made by the user. By default Elver makes its own.
    pub publication: Option<String>,
    /// Rows of partitions that were dropped stay in the destination.
    pub keep_dropped_partitions: ByStream<bool>,
}

pub type Read<'a> = (&'a Settings, &'a Options, &'a [Table], &'a Cancel);

/// Where the next read continues, and what it must find unchanged there. Stored by the runner.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Position {
    /// Of the server, given to it when it was created.
    pub system: String,
    /// Goes up when a standby takes over or a backup is restored.
    pub timeline: u32,
    pub slot: String,
    /// Everything committed before this place in the log was read.
    pub lsn: Lsn,
    /// The last sequence number used.
    pub sequence: i64,
    pub publication: String,
    /// Each as text. The position is stored for every stream, and held in memory as JSON values, which
    /// take many times the space for each column.
    #[serde(serialize_with = "pack", deserialize_with = "unpack")]
    pub streams: Vec<Tracked>,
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
    pub schema: Option<String>,
    pub name: String,
    pub oid: u32,
    /// Identifies its place in the publication, which changes if it was taken out in between.
    pub member: String,
    pub key: Vec<String>,
    pub columns: Vec<Known>,
    /// How many columns it ever had, dropped ones included.
    pub numbered: i16,
    /// What holds its rows, itself or its partitions, with the file each is in.
    pub files: Vec<(u32, u32)>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Known {
    pub number: i16,
    pub name: String,
    /// Type and modifier, as declared.
    pub ty: (u32, i32),
    /// The transaction that last changed it.
    pub changed: u32,
    /// Added so late that the log may still lack it for a while.
    pub fresh: bool,
}

impl Tracked {
    pub fn table(&self) -> Table {
        Table { namespace: self.schema.clone(), name: self.name.clone() }
    }
}

/// A place in the log, written as Postgres does: `16/B374D848`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct Lsn(pub u64);

impl std::fmt::Display for Lsn {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:X}/{:X}", self.0 >> 32, self.0 as u32)
    }
}

impl std::str::FromStr for Lsn {
    type Err = Error;
    fn from_str(s: &str) -> Result<Self> {
        let half = |s: &str| u32::from_str_radix(s, 16).map(u64::from).map_err(|_| garbled());
        let (high, low) = s.split_once('/').ok_or_else(garbled)?;
        Ok(Self(half(high)? << 32 | half(low)?))
    }
}

impl Serialize for Lsn {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.collect_str(self)
    }
}

impl<'de> Deserialize<'de> for Lsn {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        String::deserialize(d)?.parse().map_err(serde::de::Error::custom)
    }
}

pub fn position_lost(why: impl Into<String>) -> Error {
    Error::new(ErrorClass::PositionLost, why)
}

/// The first value of the first row.
pub fn one(db: &mut Connection, sql: &str) -> Result<Option<String>> {
    Ok(db.simple(sql)?.into_iter().flatten().next().flatten())
}

/// The log up to here is on disk, and everything visible to others was written before.
pub fn end_of_log(db: &mut Connection) -> Result<Lsn> {
    let sql = "SELECT CASE WHEN pg_is_in_recovery() THEN pg_last_wal_replay_lsn() \
               ELSE pg_current_wal_flush_lsn() END::text";
    one(db, sql)?.ok_or_else(garbled)?.parse()
}

fn tables_hash(tables: &[Table]) -> String {
    let mut names: Vec<String> = tables.iter().map(Table::sql).collect();
    names.sort();
    let hash = hash(&names.join(","));
    format!("{:08x}", hash ^ hash >> 32 & 0xffff_ffff).split_off(8)
}

fn random() -> String {
    format!("{:08x}", std::hash::RandomState::new().build_hasher().finish() as u32)
}

/// Fails with what to do if this server cannot do logical replication.
fn check_server(db: &mut Connection) -> Result<()> {
    let level = one(db, "SHOW wal_level")?.unwrap_or_default();
    // From version 19 the server raises the level by itself while there is a logical slot.
    if level == "logical" || (db.version >= 19 && level == "replica") {
        return Ok(());
    }
    Err(Error::config(format!(
        "reading changes needs wal_level = logical, and this server has {level}. Run ALTER SYSTEM \
         SET wal_level = 'logical' and restart Postgres; managed services have a setting for it, \
         such as rds.logical_replication. Without it, use a cursor column"
    )))
}

/// Explains errors of commands that need the right to replicate.
fn replication_error(e: Error, user: &str) -> Error {
    let advice = match code(&e) {
        "42501" => format!(
            "give the user the right with ALTER ROLE {} REPLICATION (on Amazon RDS: GRANT \
             rds_replication TO ...)",
            quote(user)
        ),
        "53400" | "53300" => {
            "raise max_replication_slots and max_wal_senders, or drop slots that nobody uses: \
             SELECT * FROM pg_replication_slots"
                .into()
        }
        "28000" => "allow this user to connect to this database in pg_hba.conf".into(),
        _ => return e,
    };
    Error::config(format!("{}. To read changes, {advice}", e.message))
}

/// The columns that identify a row in the log. A delete carries no others.
fn key(db: &mut Connection, relation: &Relation) -> Result<Vec<String>> {
    let name = relation.table.sql();
    let refuse = |why: String| Err(Error::config(format!("cannot read changes of {name}: {why}")));
    match relation.kind {
        'r' | 'p' => {}
        'v' | 'm' => return refuse("it is a view; read the tables below it".into()),
        _ => return refuse("its rows live in another system".into()),
    }
    let columns = |which: &str| {
        format!(
            "(SELECT array_to_json(array_agg(a.attname ORDER BY k)) FROM pg_index i, \
             generate_series(0, i.indnkeyatts - 1) AS k, pg_attribute a WHERE i.indexrelid = ( \
                 SELECT i.indexrelid FROM pg_index i WHERE i.indrelid = c.oid AND {UNIQUE} \
                 AND {which} AND NOT EXISTS (SELECT FROM generate_series(0, i.indnkeyatts - 1) AS k \
                     JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = i.indkey[k] \
                     WHERE NOT a.attnotnull) \
                 ORDER BY i.indisreplident AND c.relreplident = 'i' DESC, i.indisprimary DESC, \
                     i.indnkeyatts, i.indexrelid LIMIT 1) \
             AND a.attrelid = c.oid AND a.attnum = i.indkey[k])::text"
        )
    };
    let sql = format!(
        "WITH RECURSIVE parts(oid) AS (SELECT $1::oid UNION ALL \
             SELECT inhrelid FROM parts JOIN pg_inherits ON inhparent = oid) \
         SELECT c.oid::regclass::text, c.relkind::text, c.relpersistence::text, \
             c.relreplident::text, {}, {}, {} \
         FROM parts JOIN pg_class c USING (oid) ORDER BY c.oid <> $1::oid",
        columns("true"),
        columns("i.indisprimary"),
        columns("i.indisreplident")
    );
    let mut key: Option<Vec<String>> = None;
    for row in db.query(&sql, &[&relation.oid.to_string()])? {
        let value = |i: usize| row[i].as_deref().unwrap_or_default();
        let columns = |i: usize| -> Vec<String> {
            row[i].as_deref().and_then(|v| serde_json::from_str(v).ok()).unwrap_or_default()
        };
        let (part, kind, identity) = (value(0), value(1), value(3));
        if value(2) != "p" {
            return refuse(format!("{part} is unlogged, so its changes are not in the log"));
        }
        if key.is_some() && relation.kind == 'r' {
            return refuse(format!("{part} inherits from it; read each of them on its own"));
        }
        if kind == "f" {
            return refuse(format!("the rows of its partition {part} live in another system"));
        }
        if key.is_none() {
            let any = columns(4);
            if any.is_empty() {
                let fix = "add a primary key, or a unique index on NOT NULL columns and ALTER \
                           TABLE ... REPLICA IDENTITY USING INDEX";
                return refuse(format!("nothing identifies its rows; {fix}"));
            }
            key = Some(any);
        }
        if kind == "p" {
            continue; // holds no rows itself
        }
        let mut wanted = key.clone().unwrap_or_default();
        let mut logged = match identity {
            "f" => continue,
            "d" => columns(5),
            "i" => columns(6),
            _ => vec![],
        };
        wanted.sort();
        logged.sort();
        if logged.is_empty() {
            return refuse(format!(
                "updates and deletes of {part} do not say which row they are about; give it a \
                 primary key, or set ALTER TABLE {part} REPLICA IDENTITY FULL"
            ));
        }
        if logged != wanted {
            return refuse(format!("the replica identity of {part} differs from the table's key"));
        }
    }
    key.ok_or_else(|| Error::config(format!("there is no table {name}")))
}

/// Which publication, and a value for each table that changes if it is taken out and put back.
fn members(db: &mut Connection, publication: &str, relations: &[Relation]) -> Result<Vec<String>> {
    let gone = || Error::config(format!("there is no publication {}", quote(publication)));
    let sql = "SELECT (pubinsert AND pubupdate AND pubdelete AND pubtruncate)::text, \
               pubviaroot::text FROM pg_publication WHERE pubname = $1";
    let row = db.query(sql, &[publication])?.pop().ok_or_else(gone)?;
    if row[0].as_deref() != Some("true") {
        return Err(Error::config(format!(
            "publication {0} leaves out some kinds of change. Run ALTER PUBLICATION {0} SET \
             (publish = 'insert, update, delete, truncate')",
            quote(publication)
        )));
    }
    let mut found = vec![];
    for relation in relations {
        let table = relation.table.sql();
        if relation.kind == 'p' && row[1].as_deref() == Some("true") {
            return Err(Error::config(format!(
                "publication {0} would hide it when a single partition of {table} is emptied. Run \
                 ALTER PUBLICATION {0} SET (publish_via_partition_root = false)",
                quote(publication)
            )));
        }
        let sql = "SELECT p.xmin || coalesce(' table ' || r.oid, ' schema ' || s.oid, \
                       CASE WHEN p.puballtables THEN ' all' END), \
                   (r.prqual IS NOT NULL OR r.prattrs IS NOT NULL)::text \
                   FROM pg_publication p JOIN pg_class c ON c.oid = $2::oid \
                   LEFT JOIN pg_publication_rel r ON r.prpubid = p.oid AND r.prrelid = c.oid \
                   LEFT JOIN pg_publication_namespace s \
                       ON s.pnpubid = p.oid AND s.pnnspid = c.relnamespace \
                   WHERE p.pubname = $1";
        let row = db.query(sql, &[publication, &relation.oid.to_string()])?.pop();
        let row = row.ok_or_else(gone)?;
        let Some(member) = row[0].clone() else {
            return Err(Error::config(format!(
                "publication {0} does not include {table}. Run ALTER PUBLICATION {0} ADD TABLE \
                 {table}",
                quote(publication)
            )));
        };
        if row[1].as_deref() == Some("true") {
            return Err(Error::config(format!(
                "publication {} includes only some rows or columns of {table}",
                quote(publication)
            )));
        }
        found.push(member);
    }
    Ok(found)
}

/// Makes the publication, or completes it, unless the user has one.
fn publish(db: &mut Connection, options: &Options, relations: &[Relation]) -> Result<String> {
    if let Some(name) = &options.publication {
        return Ok(name.clone());
    }
    let tables: Vec<Table> = relations.iter().map(|r| r.table.clone()).collect();
    let name = format!("elver_{}", tables_hash(&tables));
    let exists = "SELECT FROM pg_publication WHERE pubname = $1";
    if members(db, &name, relations).is_ok() {
        return Ok(name);
    }
    let list: Vec<_> = tables.iter().map(Table::sql).collect();
    let list = list.join(", ");
    let sql = if db.query(exists, &[&name])?.is_empty() {
        let generated = match db.version >= 18 {
            true => ", publish_generated_columns = stored",
            false => "",
        };
        format!(
            "CREATE PUBLICATION {} FOR TABLE {list} WITH \
             (publish = 'insert, update, delete, truncate'{generated})",
            quote(&name)
        )
    } else {
        format!("ALTER PUBLICATION {} SET TABLE {list}", quote(&name))
    };
    match db.batch(&sql) {
        // Another run may have been faster.
        Err(_) if members(db, &name, relations).is_ok() => Ok(name),
        Err(e) if code(&e) == "42501" => Err(Error::config(format!(
            "{}. Reading changes needs a publication, which only the owner of the tables can make. \
             Ask them to run: {sql}; then name it in the setting `publication`",
            e.message
        ))),
        Err(e) => Err(e),
        Ok(()) => Ok(name),
    }
}

/// Removes slots of runs that died before their first commit, and points out others that nobody
/// may need any more.
fn clear_slots(db: &mut Connection, hash: &str) -> Result<()> {
    let sql =
        "SELECT slot_name::text, pg_size_pretty(pg_wal_lsn_diff(CASE WHEN pg_is_in_recovery() \
                   THEN pg_last_wal_replay_lsn() ELSE pg_current_wal_lsn() END, restart_lsn)) \
               FROM pg_replication_slots WHERE starts_with(slot_name, $1) AND NOT active \
               AND NOT temporary AND database = current_database()";
    for row in db.query(sql, &[&format!("elver_{hash}_")])? {
        let mut row = row.into_iter().map(Option::unwrap_or_default);
        let (slot, kept) = (row.next().unwrap_or_default(), row.next().unwrap_or_default());
        if !slot.ends_with("_new") {
            eprintln!(
                "replication slot {slot} for the same tables also exists and keeps {kept} of log on \
                 the server. If no other pipeline uses it, run: SELECT \
                 pg_drop_replication_slot('{slot}')"
            );
            continue;
        }
        let name = literal(&slot);
        let free = format!("SELECT pg_try_advisory_lock(hashtextextended({name}, 0))::text");
        if one(db, &free)?.as_deref() == Some("true") {
            // Losing a race to do this is fine.
            let _ = db.batch(&format!("SELECT pg_drop_replication_slot({name})"));
            db.batch(&format!("SELECT pg_advisory_unlock(hashtextextended({name}, 0))"))?;
        }
    }
    Ok(())
}

/// The server's identity and its timeline.
fn identify(replication: &mut Connection) -> Result<(String, u32)> {
    let row = replication.simple("IDENTIFY_SYSTEM")?.pop().unwrap_or_default();
    let mut row = row.into_iter().flatten();
    let system = row.next().ok_or_else(garbled)?;
    let timeline = row.next().and_then(|t| t.parse().ok()).ok_or_else(garbled)?;
    Ok((system, timeline))
}

fn track(
    db: &mut Connection,
    relation: &Relation,
    member: String,
    key: Vec<String>,
) -> Result<Tracked> {
    let known = |c: &Column| Known {
        number: c.number,
        name: c.name.clone(),
        ty: c.declared,
        changed: c.changed,
        fresh: false,
    };
    let oid = relation.oid.to_string();
    let pair = |row: Vec<Option<String>>| {
        let mut row = row.into_iter().map(|v| v.and_then(|v| v.parse().ok()));
        let (a, b) = (row.next().flatten(), row.next().flatten());
        a.zip(b).ok_or_else(garbled)
    };
    // A table without partitions is not in its own tree.
    let files = "SELECT oid::text, coalesce(pg_relation_filenode(oid), 0)::text FROM pg_class \
                 WHERE relkind <> 'p' AND (oid = $1::oid \
                 OR oid IN (SELECT relid FROM pg_partition_tree($1::oid) WHERE isleaf)) \
                 ORDER BY pg_class.oid";
    let numbered = "SELECT relnatts::text FROM pg_class WHERE oid = $1::oid";
    let numbered = db.query(numbered, &[&oid])?.into_iter().flatten().flatten().next();
    Ok(Tracked {
        schema: relation.table.namespace.clone(),
        name: relation.table.name.clone(),
        oid: relation.oid,
        member,
        key,
        columns: relation.columns.iter().map(known).collect(),
        numbered: numbered.and_then(|n| n.parse().ok()).ok_or_else(garbled)?,
        files: db.query(files, &[&oid])?.into_iter().map(pair).collect::<Result<_>>()?,
    })
}

/// What the tables are now, in the form a position keeps.
fn track_all(
    db: &mut Connection,
    publication: &str,
    relations: &[Relation],
) -> Result<Vec<Tracked>> {
    let members = members(db, publication, relations)?;
    let track = |(relation, member): (&Relation, String)| {
        let key = key(db, relation)?;
        track(db, relation, member, key)
    };
    relations.iter().zip(members).map(track).collect()
}

/// Generated columns that are not in the log cannot follow their table.
fn plan(
    relation: &Relation,
    key: &[String],
    spec: &ReadSpec,
    published: bool,
) -> Result<StreamPlan> {
    let columns = chosen(relation, &spec.columns)?;
    if spec.window.is_some() {
        return Err(Error::config("changes cannot be narrowed to a window of a cursor"));
    }
    if let Some(k) = key.iter().find(|k| columns.iter().all(|c| c.name != **k)) {
        let why =
            format!("{} is read as changes, so key column {k:?} is needed", relation.table.sql());
        return Err(Error::config(why));
    }
    for c in &columns {
        let missing = match c.generated {
            Some('s') => !published,
            Some(_) => true,
            None => false,
        };
        if missing {
            return Err(Error::config(format!(
                "column {:?} of {} is computed by Postgres and not in its log; leave it out of the \
                 selected columns",
                c.name,
                relation.table.sql()
            )));
        }
    }
    Ok(StreamPlan {
        schema: Schema {
            fields: columns
                .iter()
                .map(|c| Field::new(&c.name, c.read_type(), c.nullable))
                .collect(),
        },
        changes: true,
        key: key.to_vec(),
        partitions: vec![],
    })
}

/// Does the publication carry stored generated columns?
fn publishes_generated(db: &mut Connection, publication: &str) -> Result<bool> {
    if db.version < 18 {
        return Ok(false);
    }
    let sql = "SELECT pubgencols::text FROM pg_publication WHERE pubname = $1";
    Ok(db.query(sql, &[publication])?.into_iter().flatten().flatten().any(|v| v == "s"))
}

/// Copies all rows as they were when the slot was made.
pub fn first_copy((settings, options, tables, cancel): Read) -> Result<Box<dyn Snapshot>> {
    let mut db = Connection::open(settings, cancel)?;
    let _guard = db.cut_on(cancel)?;
    db.batch("SET search_path = ''")?;
    check_server(&mut db)?;
    let mut relations: Vec<Relation> =
        tables.iter().map(|t| catalog::find(&mut db, t)).collect::<Result<_>>()?;
    // A setting that does not fit fails before anything is made on the server.
    infinite(&mut db, &options.infinite, &mut relations)?;
    // Before publishing: a published table without an identity refuses its users' updates.
    for relation in &relations {
        key(&mut db, relation)?;
    }
    let publication = publish(&mut db, options, &relations)?;
    members(&mut db, &publication, &relations)?;
    let whole: Vec<Table> = relations.iter().map(|r| r.table.clone()).collect();
    let hash = tables_hash(&whole);
    clear_slots(&mut db, &hash)?;

    let settings = db.same_server();
    let explain = |e| replication_error(e, &settings.server.user);
    let mut replication = Connection::replication(&settings, cancel).map_err(explain)?;
    let _guard = replication.cut_on(cancel)?;
    let (system, timeline) = identify(&mut replication)?;
    let slot = format!("elver_{hash}_{}", random());
    let temporary = format!("{slot}_tmp");
    // Waits for transactions that are already running to end.
    let created = replication.simple(&format!(
        "CREATE_REPLICATION_SLOT {temporary} TEMPORARY LOGICAL pgoutput (SNAPSHOT 'export')"
    ));
    let row = created.map_err(explain)?.pop().unwrap_or_default();
    let mut row = row.into_iter().skip(1).flatten();
    let lsn: Lsn = row.next().ok_or_else(garbled)?.parse()?;
    let snapshot = row.next().ok_or_else(garbled)?;
    let (snapshot, mut relations) = source::snapshot(&mut db, &whole, Some(&snapshot))?;
    infinite(&mut db, &options.infinite, &mut relations)?;
    let streams = track_all(&mut db, &publication, &relations)?;
    let generated = publishes_generated(&mut db, &publication)?;
    let position = Position {
        system,
        timeline,
        slot,
        lsn,
        // Every change takes more than one byte of log, so counting on from here never overtakes
        // the log, and a later full copy again starts above everything before it.
        sequence: lsn.0 as i64,
        publication,
        streams,
    };
    let view = View { settings, snapshot, relations, bounds: vec![], db: Mutex::new(db) };
    let slot = Mutex::new((replication, Some(temporary)));
    Ok(Box::new(FirstCopy { view, slot, position, generated }))
}

struct FirstCopy {
    view: View,
    /// The connection that owns the temporary slot, and its name until it was made to last.
    slot: Mutex<(Connection, Option<String>)>,
    position: Position,
    generated: bool,
}

impl Snapshot for FirstCopy {
    fn plan(&self, stream: usize, spec: &ReadSpec) -> Result<StreamPlan> {
        let relation = self.view.relation(stream)?;
        let plan = plan(relation, &self.position.streams[stream].key, spec, self.generated)?;
        Ok(StreamPlan { partitions: self.view.partitions(relation, spec)?, ..plan })
    }

    fn read(
        &self,
        stream: usize,
        partition: &Partition,
        schema: SchemaRef,
        out: &mut LaneWriter,
        cancel: &Cancel,
    ) -> Result<()> {
        let columns = schema.fields().len() - 2;
        let relation = self.view.relation(stream)?;
        self.view.copy(relation, partition, (&schema, columns), out, cancel, |extra| {
            end_change(extra, false, self.position.sequence);
        })
    }

    /// From here on the slot outlives this process, because the destination may soon hold a
    /// position that needs it.
    fn finish(&self) -> Result<ReadEnd> {
        let mut slot =
            self.slot.lock().map_err(|_| Error::fatal("an earlier read failed badly"))?;
        if let Some(temporary) = slot.1.clone() {
            let db = &mut slot.0;
            let new = literal(&format!("{}_new", self.position.slot));
            // Tells other runs that this slot is not abandoned, for as long as this process lives.
            db.batch(&format!("SELECT pg_advisory_lock(hashtextextended({new}, 0))"))?;
            let copy = format!(
                "SELECT pg_copy_logical_replication_slot({}, {new}, false)",
                literal(&temporary)
            );
            db.batch(&copy).map_err(|e| replication_error(e, &self.view.settings.server.user))?;
            slot.1 = None;
            let drop = format!("SELECT pg_drop_replication_slot({})", literal(&temporary));
            slot.0.batch(&drop)?;
        }
        let position = serde_json::to_value(&self.position).map_err(|_| garbled())?;
        Ok(ReadEnd { position: Some(position), more: false })
    }
}

fn read_position(position: &Value) -> Result<Position> {
    serde_json::from_value(position.clone())
        .map_err(|_| position_lost("the saved position was not written by this connector"))
}

/// The slot of a position as it is now.
struct Slot {
    name: String,
    confirmed: Lsn,
    lost: bool,
}

fn find_slot(db: &mut Connection, name: &str) -> Result<Vec<Slot>> {
    let sql = "SELECT slot_name::text, coalesce(confirmed_flush_lsn, '0/0')::text, \
               coalesce(wal_status = 'lost', false)::text FROM pg_replication_slots \
               WHERE slot_name::text IN ($1::text, $1::text || '_new') ORDER BY slot_name";
    let slot = |row: Vec<Option<String>>| {
        let mut row = row.into_iter().map(Option::unwrap_or_default);
        let mut next = || row.next().unwrap_or_default();
        Ok(Slot { name: next(), confirmed: next().parse()?, lost: next() == "true" })
    };
    db.query(sql, &[name])?.into_iter().map(slot).collect()
}

/// Repeats what fails only because another connection still has the slot.
pub fn patiently<R>(cancel: &Cancel, mut try_it: impl FnMut() -> Result<R>) -> Result<R> {
    let deadline = Instant::now() + PATIENCE;
    loop {
        match try_it() {
            Err(e) if code(&e) == "55006" && Instant::now() < deadline => {
                cancel.check()?;
                std::thread::sleep(Duration::from_millis(20));
            }
            done => return done,
        }
    }
}

/// Lets the server delete the log up to `position`. Repeating it, or giving an older position,
/// changes nothing.
pub fn acknowledge(settings: &Settings, position: &Value, cancel: &Cancel) -> Result<()> {
    let position = read_position(position)?;
    let mut db = Connection::open(settings, cancel)?;
    let _guard = db.cut_on(cancel)?;
    let found = find_slot(&mut db, &position.slot)?;
    let (name, new) = (literal(&position.slot), literal(&format!("{}_new", position.slot)));
    let (has, has_new) = (
        found.iter().any(|s| s.name == position.slot),
        found.iter().any(|s| s.name != position.slot),
    );
    if found.is_empty() {
        // The next read reports it, with what to do.
        eprintln!("replication slot {} is gone", position.slot);
        return Ok(());
    }
    // The destination has a position now, so the slot is no longer anybody's left-over. Slots
    // cannot be renamed.
    let mut slot = &name;
    if has_new && !has {
        match db.batch(&format!("SELECT pg_copy_logical_replication_slot({new}, {name}, false)")) {
            Ok(()) => {}
            // Without a free place for a second slot it keeps its name. It works all the same.
            Err(e) => {
                eprintln!("replication slot {new} keeps its name: {}", e.message);
                slot = &new;
            }
        }
    }
    if has_new && slot == &name {
        patiently(cancel, || db.batch(&format!("SELECT pg_drop_replication_slot({new})")))?;
    }
    let lsn = position.lsn;
    let advance = format!(
        "SELECT pg_replication_slot_advance(slot_name, '{lsn}') FROM pg_replication_slots \
         WHERE slot_name = {slot} AND confirmed_flush_lsn < '{lsn}' \
         AND wal_status IS DISTINCT FROM 'lost'"
    );
    patiently(cancel, || db.batch(&advance))
}

/// Ends what a slot keeps, once its position is no use to anyone. Otherwise it would fill the disk
/// of a user who does not know about it.
fn drop_slot(db: &mut Connection, slot: &str, cancel: &Cancel) {
    let sql = format!("SELECT pg_drop_replication_slot({})", literal(slot));
    match patiently(cancel, || db.batch(&sql)) {
        Ok(()) => eprintln!("dropped replication slot {slot}, because its position is lost"),
        Err(e) => eprintln!("drop replication slot {slot} yourself: {}", e.message),
    }
}

/// Reads what was committed since `position`.
pub fn changes(read: Read, position: &Value, max_rows: Option<u64>) -> Result<Box<dyn Snapshot>> {
    let mut useless = None;
    let done = follow(read, position, max_rows, &mut useless);
    if let (Err(e), Some(slot)) = (&done, useless) {
        if e.class == ErrorClass::PositionLost {
            // After the connections above are closed, or the slot would still be in use.
            let (settings, _, _, cancel) = read;
            drop_slot(&mut Connection::open(settings, cancel)?, &slot, cancel);
        }
    }
    done
}

/// `useless` names the slot that nobody needs any more if the position turns out to be lost.
fn follow(
    (settings, options, tables, cancel): Read,
    position: &Value,
    max_rows: Option<u64>,
    useless: &mut Option<String>,
) -> Result<Box<dyn Snapshot>> {
    let mut old = read_position(position)?;
    let mut db = Connection::open(settings, cancel)?;
    let _guard = db.cut_on(cancel)?;
    db.batch("SET search_path = ''")?;
    check_server(&mut db)?;
    let slots = find_slot(&mut db, &old.slot)?;
    let Some(slot) = slots.into_iter().next() else {
        return Err(position_lost(format!(
            "replication slot {} no longer exists. Elver itself drops it after an error like this \
             one; look for the first",
            old.slot
        )));
    };
    if slot.lost {
        let why = format!(
            "the server deleted log that replication slot {} still needed, because it grew beyond \
             max_slot_wal_keep_size or the slot was not used for too long",
            slot.name
        );
        *useless = Some(slot.name);
        return Err(position_lost(why));
    }
    if slot.confirmed > old.lsn {
        // Not dropped: a newer position uses it.
        return Err(position_lost(format!(
            "the log was already released up to {}, and this position is at {}",
            slot.confirmed, old.lsn
        )));
    }

    let settings = db.same_server();
    let explain = |e| replication_error(e, &settings.server.user);
    let mut replication = Connection::replication(&settings, cancel).map_err(explain)?;
    let _guard = replication.cut_on(cancel)?;
    let (system, timeline) = identify(&mut replication)?;
    same_history(&mut replication, &old, &system, timeline)?;

    // The streams asked for, in that order, as they were at the position.
    let mut tracked = vec![];
    for table in tables {
        let schema = table.namespace.as_deref().unwrap_or("public");
        let is = |t: &&Tracked| t.schema.as_deref() == Some(schema) && t.name == table.name;
        let Some(found) = old.streams.iter().find(is) else {
            let name = table.sql();
            return Err(position_lost(format!("{name} was not read up to the saved position")));
        };
        tracked.push(found.clone());
    }
    *useless = Some(slot.name.clone());

    let end = end_of_log(&mut db)?.max(old.lsn);
    let mut log = Log::new(&tracked, old.sequence)?;
    let mut window = (end, false);
    let mut past = None;
    if end > old.lsn {
        patiently(cancel, || {
            replication.start_copy(&format!(
                "START_REPLICATION SLOT {} LOGICAL {} (proto_version '1', publication_names {})",
                quote(&slot.name),
                old.lsn,
                literal(&quote(&old.publication))
            ))
        })
        .map_err(|e| {
            // 58P01: the file is gone. 55000: the slot was invalidated a moment ago.
            let gone = ["58P01", "55000"].contains(&code(&e));
            if gone {
                position_lost(e.message)
            } else {
                e
            }
        })?;
        window = log.read(&mut replication, &mut db, end, max_rows)?;
        let deadline = Instant::now() + PATIENCE;
        while !log.is_covered(past.as_ref()) {
            if past.is_some() {
                if Instant::now() > deadline {
                    let why = "rows change faster than their large values can be looked up";
                    return Err(Error::new(ErrorClass::Transient, why));
                }
                // The commit of a change may take a moment to show after it was logged.
                std::thread::sleep(Duration::from_millis(5));
            }
            let seen = Past::open(&settings, cancel)?;
            let until = seen.until.max(window.0);
            window = log.read(&mut replication, &mut db, until, None)?;
            past = Some(seen);
        }
    }
    drop(replication);

    // The catalog is read after the end of the window, so it knows every column in it.
    db.batch("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")?;
    let mut relations = vec![];
    for was in &tracked {
        let table = was.table();
        let found = catalog::look_for(&mut db, &table)?;
        // Before the publication is looked at, which does not have a new table of this name.
        let found = found.filter(|relation| relation.oid == was.oid).ok_or_else(|| {
            position_lost(format!("{} was dropped, renamed or created again", table.sql()))
        })?;
        relations.push(found);
    }
    infinite(&mut db, &options.infinite, &mut relations)?;
    let mut now = track_all(&mut db, &old.publication, &relations)?;
    for ((was, now), relation) in tracked.iter().zip(&now).zip(&relations) {
        same_table(&mut db, was, now, relation)?;
        let gone = was.files.iter().find(|f| now.files.iter().all(|n| n.0 != f.0));
        let id = StreamId { namespace: was.schema.clone(), name: was.name.clone() };
        let keep = *options.keep_dropped_partitions.of(&id)?;
        if let (Some((gone, _)), false) = (gone, keep) {
            // With the setting this position can be used again.
            *useless = None;
            return Err(position_lost(format!(
                "{} lost a partition (number {gone}), whose rows left without a trace in the log. \
                 If they should stay in the destination, set keep_dropped_partitions",
                was.table().sql()
            )));
        }
    }
    log.check_versions(&relations, &mut now)?;
    db.batch("ROLLBACK")?;

    old.streams = now;
    (old.system, old.timeline, old.lsn, old.sequence) =
        (system, timeline, window.0, log.sequence());
    let generated = publishes_generated(&mut db, &old.publication)?;
    Ok(Box::new(Later {
        changes: Changes::new(log, relations, past, db)?,
        position: old,
        generated,
        more: window.1,
    }))
}

/// Is what was read before still part of this server's past? A standby that took over, or a backup
/// that was restored, may lack the end of it.
fn same_history(db: &mut Connection, old: &Position, system: &str, timeline: u32) -> Result<()> {
    if old.system != system {
        return Err(position_lost("this is another Postgres server than the one read before"));
    }
    if old.timeline == timeline {
        return Ok(());
    }
    let row = db.simple(&format!("TIMELINE_HISTORY {timeline}"))?.pop().unwrap_or_default();
    // Lines of: timeline, where it was left, why.
    let history = row.into_iter().nth(1).flatten().unwrap_or_default();
    let left = history.lines().find_map(|line| {
        let mut words = line.split_whitespace();
        let timeline: u32 = words.next()?.parse().ok()?;
        (timeline == old.timeline).then(|| words.next()?.parse::<Lsn>().ok())?
    });
    match left {
        Some(left) if old.lsn <= left => Ok(()),
        _ => Err(position_lost(
            "the server was replaced or restored, and lacks changes that were already read",
        )),
    }
}

/// Is the difference between two readings of a table all in its rows' changes? If not, going on
/// would silently miss it.
fn same_table(
    db: &mut Connection,
    was: &Tracked,
    now: &Tracked,
    relation: &Relation,
) -> Result<()> {
    let name = relation.table.sql();
    let lost = |why: String| Err(position_lost(format!("{name} {why}")));
    if was.member != now.member {
        return lost("was taken out of the publication for a while".into());
    }
    if was.key != now.key {
        return lost(format!("has another key now: {}", list(&now.key)));
    }
    let mut altered = false;
    for (known, c) in now.columns.iter().zip(&relation.columns) {
        let column = &known.name;
        let Some(old) = was.columns.iter().find(|c| c.number == known.number) else {
            if c.backfilled {
                return lost(format!(
                    "got column {column:?} with a default, which filled old rows without a trace in \
                     the log"
                ));
            }
            if was.columns.iter().any(|c| c.name == *column) {
                return lost(format!(
                    "had column {column:?} replaced by a new one, which emptied it in old rows \
                     without a trace in the log"
                ));
            }
            altered = true;
            continue;
        };
        if old.name != *column {
            return lost(format!("had column {:?} renamed to {column:?}", old.name));
        }
        if !same_values(old.ty, known.ty) {
            return lost(format!(
                "had the type of column {column:?} changed, which converted old rows without a \
                 trace in the log"
            ));
        }
        altered |= old.changed != known.changed;
    }
    if altered {
        // A column that came and went may have had the name of one that is there now.
        let sql = "SELECT FROM pg_attribute WHERE attrelid = $1::oid AND attisdropped \
                   AND attnum > $2::int4 LIMIT 1";
        let gone = db.query(sql, &[&now.oid.to_string(), &was.numbered.to_string()])?;
        let file =
            |f: &(u32, u32)| now.files.iter().find(|n| n.0 == f.0).is_some_and(|n| n.1 != f.1);
        if !gone.is_empty() || was.files.iter().any(file) {
            return lost("had columns changed in a way that may have changed old rows too".into());
        }
    }
    let has = |t: &Tracked, part: u32| t.files.iter().any(|f| f.0 == part);
    for (part, _) in now.files.iter().filter(|p| !has(was, p.0)) {
        if attached_with_rows(db, now.oid, *part)? {
            return lost(format!(
                "got a partition (number {part}) that already had rows, which are not in the log"
            ));
        }
    }
    Ok(())
}

/// Do two types show every value of the first alike, without the table being rewritten?
pub fn same_values((a, a_mod): (u32, i32), (b, b_mod): (u32, i32)) -> bool {
    use crate::types::{NUMERIC, TEXT, VARCHAR};
    let longer = b_mod == -1 || (a_mod != -1 && b_mod >= a_mod);
    match (a, b) {
        _ if (a, a_mod) == (b, b_mod) => true,
        (VARCHAR, TEXT) => true,
        (TEXT, VARCHAR) => b_mod == -1,
        (VARCHAR, VARCHAR) => longer,
        // More digits, but as many decimals.
        (NUMERIC, NUMERIC) => {
            b_mod == -1 || (a_mod != -1 && (a_mod - 4) & 0x7ff == (b_mod - 4) & 0x7ff && longer)
        }
        _ => false,
    }
}

/// A partition is usually created as one, and then everything in it is in the log. If it was a
/// table before, look for rows older than the moment it was attached.
fn attached_with_rows(db: &mut Connection, root: u32, part: u32) -> Result<bool> {
    // Rows can also have come with a partition that has partitions itself.
    let sql = "SELECT i.xmin::text, i.cmin::text, $2::oid::regclass::text FROM pg_inherits i \
               WHERE inhrelid IN (SELECT relid FROM pg_partition_ancestors($2::oid)) \
               AND inhrelid IN (SELECT relid FROM pg_partition_tree($1::oid)) \
               AND inhrelid <> $1::oid";
    for row in db.query(sql, &[&root.to_string(), &part.to_string()])? {
        let row: Vec<String> = row.into_iter().flatten().collect();
        let [attached, command, table] = &row[..] else { return Err(garbled()) };
        // A negative age is one of more than two billion transactions.
        let older = format!(
            "SELECT 'yes' FROM {table} WHERE age(xmin) > age('{attached}'::xid) OR age(xmin) < 0 \
             OR (xmin = '{attached}'::xid AND cmin::text::int8 < {command}) LIMIT 1"
        );
        if one(db, &older)?.is_some() {
            return Ok(true);
        }
    }
    Ok(false)
}

struct Later {
    changes: Changes,
    position: Position,
    generated: bool,
    more: bool,
}

impl Snapshot for Later {
    fn plan(&self, stream: usize, spec: &ReadSpec) -> Result<StreamPlan> {
        let relation = self.changes.relation(stream)?;
        let plan = plan(relation, &self.position.streams[stream].key, spec, self.generated)?;
        // The changes of a table are one sequence. Without any, the sink need not stage them.
        let partition = Partition { index: 0, descriptor: Value::Null };
        let partitions = self.changes.has_any(stream)?.then_some(partition);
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
        self.changes.read(stream, &self.position.streams[stream].key, &schema, out, cancel)
    }

    fn finish(&self) -> Result<ReadEnd> {
        let position = serde_json::to_value(&self.position).map_err(|_| garbled())?;
        Ok(ReadEnd { position: Some(position), more: self.more })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_position_is_read_whole_or_refused() {
        let lsn: Lsn = "16/B374D848".parse().unwrap();
        assert_eq!((lsn.0, lsn.to_string()), (0x16_B374_D848, "16/B374D848".into()));
        for bad in ["", "16", "16/", "x/1", "1/FFFFFFFFF"] {
            assert!(bad.parse::<Lsn>().is_err(), "{bad}");
        }
    }
}
