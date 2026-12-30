//! What the binary log holds, from the events to the lanes.
//!
//! A lane may only start once it is clear that the read will succeed, and several lanes must not
//! hold up one stream. So everything up to the chosen end is written to a temporary file for each
//! table first, as the log has it. The lanes turn it into rows.
//!
//! **Columns.** An event says how the values of a row are written, but not what its columns are
//! called, unless the server has `binlog_row_metadata = FULL`. Rows from before the first change of
//! a table in this part of the log have the columns that the last position remembers, and those
//! from after the last one have the columns that the table has now. In between, only names tell.
//! Whatever does not fit is an error, never a guess.

use crate::binlog::{kind, Event, Place, Query};
use crate::catalog::Column;
use crate::cdc::{check_unknown, end_change, position_lost, Tracked};
use crate::ddl::{self, Effect, Followed, Step, Touch};
use crate::decode::{Bad, Raw, Reader};
use crate::gtid::{self, Gtid, Id};
use crate::jsonb;
use crate::raw;
use crate::rows::{Cell, Change, Header, Map, Rows, Stored};
use crate::source::Stream;
use crate::stored::{self, Ask, Values};
use crate::wire::{code, garbled, Connection, Values as Bytes, Version as ServerVersion};
use elver_sdk::arrow::datatypes::SchemaRef;
use elver_sdk::protocol::ColumnType as T;
use elver_sdk::reject::json_object;
use elver_sdk::spool::Spool;
use elver_sdk::{Cancel, Error, LaneWriter, Raw as Original, Reject, Result};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, VecDeque};
use std::sync::Mutex;

/// Changes that are converted together where the server has to be asked.
const BATCH: usize = 4 << 20;
/// Values that the server is asked about at once.
const ASKED: usize = 1000;

/// A table as rows in the log have it.
struct Version {
    stream: usize,
    /// How often its columns were changed before, in this part of the log.
    changed: usize,
    /// What they were called then.
    names: Vec<String>,
    map: Map,
}

/// A transaction that was not yet read to its end.
struct Open {
    start: Place,
    id: Option<Id>,
    /// Rows follow, and something ends them.
    is_inside: bool,
    /// Its statement did nothing.
    no_change: bool,
    /// Where it starts in each file, and the numbers before it.
    before: Mark,
    savepoints: Vec<(String, Mark)>,
}

#[derive(Clone)]
struct Mark {
    ends: Vec<u64>,
    sequence: i64,
    rows: u64,
}

/// A transaction that waits for `XA COMMIT` or `XA ROLLBACK`.
struct Prepared {
    start: Place,
    /// The server started once more since then.
    is_old: bool,
    rows: u64,
    /// By stream.
    spools: Vec<(usize, Spool)>,
}

/// How a prepared transaction with rows ended. If MariaDB dies after it logged that, but before it
/// did it, then the transaction is prepared again, and somebody has to decide once more.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Decided {
    /// Its name in hexadecimal digits.
    xid: String,
    counts: bool,
}

/// So many are remembered. A connection can only be about to end one.
const REMEMBERED: usize = 256;

/// Something that a statement did to columns.
struct Touched {
    touch: Touch,
    /// How often the columns were changed before.
    before: usize,
    /// The server refused values that do not fit.
    strict: bool,
}

/// Everything read from the log so far.
pub struct Log<'a> {
    tracked: &'a [Tracked],
    followed: Followed,
    /// By the number that the log gives a table, with what it says about it. `None` for one that
    /// nobody asked for.
    tables: HashMap<u64, (Vec<u8>, Option<usize>)>,
    versions: Vec<Version>,
    spools: Vec<Spool>,
    /// What statements did to the columns of each table.
    touched: Vec<Vec<Touched>>,
    changed: Vec<usize>,
    /// The names of their columns after that.
    names: Vec<Vec<String>>,
    open: Option<Open>,
    prepared: HashMap<Vec<u8>, Prepared>,
    /// The last ones that were decided.
    decided: Vec<Decided>,
    /// What starts before this was read before. Only prepared transactions still matter.
    skip: Option<Place>,
    gtid: Option<Gtid>,
    sequence: i64,
    rows: u64,
}

/// What comes before the rows in a record: the version, the number of the first change, and what
/// kind it is.
fn head(version: usize, sequence: i64, change: Change, partial: bool) -> [u8; 14] {
    let mut head = [0; 14];
    head[..4].copy_from_slice(&(version as u32).to_le_bytes());
    head[4..12].copy_from_slice(&sequence.to_le_bytes());
    (head[12], head[13]) = (change as u8, u8::from(partial));
    head
}

impl<'a> Log<'a> {
    pub fn new(
        tracked: &'a [Tracked],
        sequence: i64,
        gtid: Option<Gtid>,
        decided: Vec<Decided>,
        ignores_case: bool,
    ) -> Result<Self> {
        let tables = tracked.iter().map(|t| (t.database.clone(), t.name.clone())).collect();
        Ok(Self {
            tracked,
            followed: Followed { tables, ignores_case },
            tables: HashMap::new(),
            versions: vec![],
            spools: tracked.iter().map(|_| Spool::new()).collect::<Result<_>>()?,
            touched: tracked.iter().map(|_| vec![]).collect(),
            changed: vec![0; tracked.len()],
            names: tracked
                .iter()
                .map(|t| t.columns.iter().map(|c| c.name.clone()).collect())
                .collect(),
            open: None,
            prepared: HashMap::new(),
            decided,
            skip: None,
            gtid,
            sequence,
            rows: 0,
        })
    }

    pub fn skip_until(&mut self, place: &Place) {
        self.skip = Some(place.clone());
    }

    /// The number of the last change.
    pub fn sequence(&self) -> i64 {
        self.sequence
    }

    pub fn rows(&self) -> u64 {
        self.rows
    }

    pub fn gtid(&self) -> Option<Gtid> {
        self.gtid.clone()
    }

    /// Whether no transaction is open.
    pub fn is_between(&self) -> bool {
        self.open.is_none()
    }

    /// Whether the read may end here. After a change of a table only the end of the log will do,
    /// because only that is known to have the columns that the table has now.
    pub fn can_stop(&self) -> bool {
        self.is_between() && self.changed.iter().all(|n| *n == 0)
    }

    /// Where the first transaction starts that is prepared but not decided.
    pub fn prepared(&self) -> Option<Place> {
        let starts = self.prepared.values().map(|p| &p.start);
        starts.reduce(|a, b| if a.reaches(b) { b } else { a }).cloned()
    }

    pub fn decided(&self) -> Vec<Decided> {
        self.decided.clone()
    }

    /// Forgets prepared transactions that the server lost when it died, which it does if it had
    /// only logged them. `known` are those that it had before the end of this log.
    pub fn forget(&mut self, known: &[Vec<u8>]) {
        self.prepared.retain(|xid, p| !p.is_old || known.contains(xid));
    }

    fn mark(&self) -> Mark {
        let ends = self.spools.iter().map(Spool::end).collect();
        Mark { ends, sequence: self.sequence, rows: self.rows }
    }

    fn undo(&mut self, to: &Mark) -> Result<()> {
        for (spool, end) in self.spools.iter_mut().zip(&to.ends) {
            spool.truncate(*end)?;
        }
        (self.sequence, self.rows) = (to.sequence, to.rows);
        Ok(())
    }

    /// Undoes what a transaction did, as far as the server did so too.
    fn roll_back(&mut self, to: &Mark) -> Result<()> {
        for ((spool, end), table) in self.spools.iter().zip(&to.ends).zip(self.tracked) {
            if spool.end() > *end && !table.has_undo {
                return Err(position_lost(format!(
                    "a transaction that changed {} was undone, but its storage engine cannot undo \
                     anything, and the log does not say what it kept",
                    table.label()
                )));
            }
        }
        self.undo(to)
    }

    fn is_skipped(&self, place: &Place) -> bool {
        self.skip.as_ref().is_some_and(|until| !place.reaches(until))
    }

    /// Takes in one event, which starts at `place` or is packed into one that does.
    pub fn event(&mut self, place: &Place, event: &Event) -> Result<()> {
        match event.kind {
            kind::GTID => return self.begin(place, Some(gtid::plain(event.body)?), false, false),
            kind::GTID_TAGGED => {
                return self.begin(place, Some(gtid::tagged(event.body)?), false, false);
            }
            kind::ANONYMOUS_GTID => return self.begin(place, None, false, false),
            kind::MARIA_GTID => {
                let start = gtid::maria(event.body, event.server)?;
                return self.begin(place, Some(start.id), !start.alone, start.no_change);
            }
            // A new file. If the server died, it may lack the end of a transaction in the last one.
            kind::FORMAT => {
                // The time in it is only set by a server that starts.
                if event.body.get(52..56).is_some_and(|time| time != [0; 4]) {
                    self.prepared.values_mut().for_each(|p| p.is_old = true);
                }
                return self.abandon();
            }
            kind::PREVIOUS_GTIDS | kind::MARIA_GTID_LIST => return Ok(()),
            _ => {}
        }
        if self.open.is_none() && self.is_skipped(place) {
            // Reading started within a transaction, to look at its end once more.
            return Ok(());
        }
        match event.kind {
            kind::QUERY => self.query(&Query::read(event.body)?),
            kind::QUERY_COMPRESSED => self.query(&Query::read(&Query::inflated(event.body)?)?),
            kind::TABLE_MAP => self.map(event.body),
            kind::XID => self.commit(),
            kind::XA_PREPARE => self.prepare(event.body),
            other if crate::rows::change(other).is_some() => self.change(event),
            _ => check_unknown(event),
        }
    }

    fn begin(
        &mut self,
        place: &Place,
        id: Option<Id>,
        is_inside: bool,
        no_change: bool,
    ) -> Result<()> {
        self.abandon()?;
        let before = self.mark();
        let savepoints = vec![];
        self.open =
            Some(Open { start: place.clone(), id, is_inside, no_change, before, savepoints });
        Ok(())
    }

    /// Drops a transaction that has no end.
    fn abandon(&mut self) -> Result<()> {
        match self.open.take() {
            Some(open) => self.undo(&open.before),
            None => Ok(()),
        }
    }

    fn open(&mut self) -> Result<&mut Open> {
        let why = "it has a change that belongs to no transaction";
        self.open.as_mut().ok_or_else(|| crate::binlog::damaged(why))
    }

    fn query(&mut self, query: &Query) -> Result<()> {
        let step = ddl::step(&query.sql);
        match step {
            Step::Begin | Step::XaBegin => self.open()?.is_inside = true,
            Step::Commit => self.commit()?,
            Step::Rollback => {
                let before = self.open()?.before.clone();
                self.roll_back(&before)?;
                self.commit()?;
            }
            Step::Savepoint(name) => {
                let mark = self.mark();
                self.open()?.savepoints.push((name, mark));
            }
            Step::RollbackTo(name) => {
                let savepoints = &mut self.open()?.savepoints;
                // Names of savepoints ignore case.
                let is = |s: &(String, Mark)| s.0.to_lowercase() == name.to_lowercase();
                let found = savepoints.iter().rposition(is).ok_or_else(|| {
                    position_lost(format!(
                        "the log goes back to savepoint {name:?}, which it lacks"
                    ))
                })?;
                savepoints.truncate(found + 1);
                let mark = savepoints[found].1.clone();
                self.roll_back(&mark)?;
            }
            Step::XaEnd => {}
            Step::XaCommit(xid) => self.decide(&xid, true)?,
            Step::XaRollback(xid) => self.decide(&xid, false)?,
            Step::Statement(rows_follow) => {
                let open = self.open()?;
                open.is_inside |= rows_follow;
                let (is_inside, no_change) = (open.is_inside, open.no_change);
                let start = open.start.clone();
                if !no_change && !self.is_skipped(&start) {
                    self.statement(query)?;
                }
                if !is_inside {
                    self.commit()?;
                }
            }
        }
        Ok(())
    }

    fn statement(&mut self, query: &Query) -> Result<()> {
        for effect in ddl::effects(query, &self.followed) {
            match effect {
                Effect::Lost(stream, why) => {
                    return Err(position_lost(format!("{} {why}", self.tracked[stream].label())));
                }
                Effect::Altered(stream, touched, strict) => {
                    let (before, names) = (self.changed[stream], &mut self.names[stream]);
                    for touch in touched {
                        let repeated = touch.repeat(names);
                        if repeated {
                            self.changed[stream] = before + 1;
                        }
                        if repeated || matches!(touch, Touch::Default(_)) {
                            self.touched[stream].push(Touched { touch, before, strict });
                        }
                    }
                }
            }
        }
        Ok(())
    }

    fn commit(&mut self) -> Result<()> {
        let open = self.open.take().ok_or_else(garbled)?;
        if self.is_skipped(&open.start) {
            return self.undo(&open.before);
        }
        match (&mut self.gtid, &open.id) {
            (Some(gtid), Some(id)) => gtid.add(id)?,
            // It has no name, so another server could not tell whether it was read.
            _ => self.gtid = None,
        }
        Ok(())
    }

    /// Puts the rows of a transaction aside until it is decided.
    fn prepare(&mut self, body: &[u8]) -> Result<()> {
        let mut values = Bytes(body);
        let [at_once] = values.array()?;
        if at_once != 0 {
            return self.commit();
        }
        let [format, global, branch] = [(); 3].map(|()| values.array().map(u32::from_le_bytes));
        let (global, branch) = (values.take(global? as usize)?, values.take(branch? as usize)?);
        let xid = ddl::xid_of(format?, global, branch);
        let (before, start) = {
            let open = self.open()?;
            (open.before.clone(), open.start.clone())
        };
        let mut spools = vec![];
        for (stream, spool) in self.spools.iter_mut().enumerate() {
            if spool.end() == before.ends[stream] {
                continue;
            }
            let mut aside = Spool::new()?;
            spool.each(before.ends[stream], |record| aside.push(&[record]))?;
            spools.push((stream, aside));
        }
        let rows = self.rows - before.rows;
        self.undo(&before)?;
        if !spools.is_empty() {
            self.prepared.insert(xid, Prepared { start, is_old: false, rows, spools });
        }
        self.commit()
    }

    /// Ends a prepared transaction.
    fn decide(&mut self, xid: &[u8], counts: bool) -> Result<()> {
        let prepared = self.prepared.remove(xid);
        if self.open.as_ref().is_some_and(|o| self.is_skipped(&o.start)) {
            return self.commit();
        }
        let xid: String = xid.iter().map(|b| format!("{b:02x}")).collect();
        let before = self.decided.iter().position(|d| d.xid == xid);
        match (prepared, before) {
            (Some(prepared), before) => {
                // The name is used once more.
                before.map(|n| self.decided.remove(n));
                if self.decided.len() >= REMEMBERED {
                    self.decided.remove(0);
                }
                self.decided.push(Decided { xid, counts });
                if counts {
                    self.add(prepared)?;
                }
            }
            (None, Some(n)) if self.decided[n].counts != counts => {
                let [first, then] =
                    if counts { ["ROLLBACK", "COMMIT"] } else { ["COMMIT", "ROLLBACK"] };
                return Err(position_lost(format!(
                    "the server died while it ended a prepared transaction with XA {first}, and \
                     then it was ended with XA {then}, so what the log says about it is not what \
                     happened"
                )));
            }
            _ => {}
        }
        self.commit()
    }

    /// Adds the rows of a prepared transaction, which counts from now on.
    fn add(&mut self, prepared: Prepared) -> Result<()> {
        self.rows += prepared.rows;
        let mut last = self.sequence;
        for (stream, mut aside) in prepared.spools {
            let (to, mut shift) = (&mut self.spools[stream], None);
            let mut first = last;
            aside.each(0, |record| {
                let (head, rest) = record.split_at_checked(14).ok_or_else(garbled)?;
                let number = i64::from_le_bytes(head[4..12].try_into().map_err(|_| garbled())?);
                // They were numbered one after the other, together with those of other tables.
                let shift = *shift.get_or_insert(self.sequence - number + 1);
                let number = number + shift;
                first = first.max(number + rest.len() as i64);
                to.push(&[&head[..4], &number.to_le_bytes(), &head[12..], rest])
            })?;
            last = last.max(first);
        }
        self.sequence = last;
        Ok(())
    }

    /// Remembers what a table looks like. The log repeats it before every statement.
    fn map(&mut self, body: &[u8]) -> Result<()> {
        let (number, map) = Map::read(body)?;
        if self.tables.get(&number).is_some_and(|(known, _)| known == body) {
            return Ok(());
        }
        let same = |a: &str, b: &str| match self.followed.ignores_case {
            true => a.to_lowercase() == b.to_lowercase(),
            false => a == b,
        };
        let is = |t: &Tracked| same(&t.database, &map.database) && same(&t.name, &map.table);
        let version = self.tracked.iter().position(is).map(|stream| {
            let (changed, names) = (self.changed[stream], self.names[stream].clone());
            self.versions.push(Version { stream, changed, names, map });
            self.versions.len() - 1
        });
        self.tables.insert(number, (body.to_vec(), version));
        Ok(())
    }

    fn change(&mut self, event: &Event) -> Result<()> {
        self.open()?;
        let header = Header::read(event)?;
        let Some((_, version)) = self.tables.get(&header.table) else {
            // The end of every statement has this number, which stands for no table.
            return Err(crate::binlog::damaged("it changes a table that it did not name before"));
        };
        let Some(mut version) = *version else { return Ok(()) };
        let stream = self.versions[version].stream;
        if self.versions[version].changed != self.changed[stream] {
            // The server gave it the same number and the same types as before the change.
            let Version { map, .. } = &self.versions[version];
            let map = map.clone();
            let (changed, names) = (self.changed[stream], self.names[stream].clone());
            self.versions.push(Version { stream, changed, names, map });
            version = self.versions.len() - 1;
            if let Some(known) = self.tables.get_mut(&header.table) {
                known.1 = Some(version);
            }
        }
        let mut inflated = vec![];
        let rest = match crate::rows::change(event.kind) {
            Some((_, _, true)) => {
                let at = header.rows_at()?;
                let mut rows = vec![];
                crate::binlog::inflate(&header.rest[at..], &mut rows)?;
                inflated.extend_from_slice(&header.rest[..at]);
                inflated.extend(rows);
                &inflated[..]
            }
            _ => header.rest,
        };
        let count = self.count(version, header.change, header.partial, rest)?;
        self.rows += count;
        let head = head(version, self.sequence + 1, header.change, header.partial);
        // An update may turn into two changes. No row takes less than a byte before and after.
        self.sequence += rest.len() as i64;
        self.spools[stream].push(&[&head, rest])
    }

    /// Goes through the rows once, so that a lane finds nothing that it cannot read.
    fn count(&self, version: usize, change: Change, partial: bool, rest: &[u8]) -> Result<u64> {
        let Version { stream, map, .. } = &self.versions[version];
        let mut rows = Rows::new(change, partial, rest)?;
        let (mut before, mut after) = (vec![], vec![]);
        let mut count = 0;
        while rows.next(&map.columns, &mut before, &mut after)? {
            count += 1;
            // What is missing after an update is as it was before. A delete needs its key only.
            let whole = match change {
                Change::Insert => after.iter().all(stored::is_there),
                Change::Update => before.iter().all(stored::is_there),
                Change::Delete => true,
            };
            if !whole {
                return Err(position_lost(format!(
                    "{} was changed by a session that had binlog_row_image set to {}, so the log \
                     lacks a part of its rows",
                    self.tracked[*stream].label(),
                    if change == Change::Update { "MINIMAL or NOBLOB" } else { "MINIMAL" }
                )));
            }
        }
        Ok(count)
    }
}

// What changed about the columns.

/// Whether all values of a column are the same after the server converted them.
fn keeps_values(old: &Column, new: &Column) -> bool {
    let (a, b) = (&*old.kind, &*new.kind);
    let unsigned = |c: &Column| c.ty.contains("unsigned");
    let rank = |kind: &str, all: &[&str]| all.iter().position(|k| *k == kind);
    let ints = ["tinyint", "smallint", "mediumint", "int", "bigint"];
    let texts = ["tinytext", "text", "mediumtext", "longtext"];
    let blobs = ["tinyblob", "blob", "mediumblob", "longblob"];
    let length = |c: &Column| stored::length(&c.ty).unwrap_or(0);
    // Every character of every other set is in this one.
    let charset = old.charset == new.charset || new.charset.as_deref() == Some("utf8mb4");
    if let Some((x, y)) = rank(a, &ints).zip(rank(b, &ints)) {
        return match (unsigned(old), unsigned(new)) {
            (a, b) if a == b => y >= x,
            (unsigned, _) => unsigned && y > x,
        };
    }
    if let Some((x, y)) = rank(a, &texts).zip(rank(b, &texts)) {
        return charset && (y > x || (x == y && (old.charset == new.charset || b == "longtext")));
    }
    if let Some((x, y)) = rank(a, &blobs).zip(rank(b, &blobs)) {
        return y >= x;
    }
    match (a, b) {
        ("char" | "varchar", "varchar") | ("char", "char") => charset && length(new) >= length(old),
        ("char" | "varchar", "longtext") => charset,
        ("binary" | "varbinary", "varbinary") => length(new) >= length(old),
        ("binary" | "varbinary", "longblob") => true,
        ("decimal", "decimal") => {
            old.scale == new.scale
                && new.precision >= old.precision
                && (unsigned(old) || !unsigned(new))
        }
        ("time" | "datetime" | "timestamp", _) if a == b => new.fraction >= old.fraction,
        ("enum" | "set", _) if a == b => {
            let new = stored::names(&new.ty);
            stored::names(&old.ty).iter().all(|name| new.contains(name))
        }
        _ => a == b && old.ty == new.ty && charset,
    }
}

/// What differs apart from what does not change a value.
fn is_same(old: &Column, new: &Column) -> bool {
    let plain = |c: &Column| Column {
        comment: String::new(),
        filled: false,
        is_json: false,
        name: c.name.to_lowercase(),
        ..c.clone()
    };
    plain(old) == plain(new)
}

fn is_name(a: &str, b: &str) -> bool {
    a.to_lowercase() == b.to_lowercase()
}

/// Fails unless the change of the columns left the rows as they were, or can be repeated.
fn check_columns(
    was: &Tracked,
    now: &Tracked,
    touched: &[Touched],
    names: &[String],
) -> Result<()> {
    let name = was.label();
    let lost = |why: String| Err(position_lost(format!("{name} {why}")));
    if was.has_history != now.has_history || was.has_undo != now.has_undo {
        return lost("became a table of another kind".into());
    }
    let find = |t: &Tracked, name: &str| t.columns.iter().find(|c| is_name(&c.name, name)).cloned();
    let of = |column: &str| -> Vec<&Touched> {
        let is = |t: &&Touched| match &t.touch {
            Touch::Added(n, _) | Touch::Dropped(n) | Touch::Changed(n, _) | Touch::Default(n) => {
                is_name(n, column)
            }
            Touch::AllText => find(was, column).is_some_and(|c| c.charset.is_some()),
        };
        touched.iter().filter(is).collect()
    };
    let mut columns: Vec<&String> = was.columns.iter().map(|c| &c.name).collect();
    columns.extend(now.columns.iter().map(|c| &c.name).filter(|n| find(was, n).is_none()));
    for column in columns {
        let (old, new) = (find(was, column), find(now, column));
        let (defaults, steps): (Vec<_>, Vec<_>) =
            of(column).into_iter().partition(|t| matches!(t.touch, Touch::Default(_)));
        let steps: Vec<_> = steps.iter().map(|t| (&t.touch, t.strict)).collect();
        match (old, new, &steps[..]) {
            // Nobody wants it any more.
            (_, None, [.., (Touch::Dropped(_), _)]) => {}
            (Some(old), Some(new), []) if is_same(&old, &new) => {}
            (Some(old), Some(new), [(Touch::Changed(..) | Touch::AllText, strict)]) => {
                if old.generated || new.generated {
                    return lost(format!(
                        "had column {column:?} changed, which the server computes, and the log does \
                         not have its new values"
                    ));
                }
                if !keeps_values(&old, &new) {
                    return lost(format!(
                        "had the type of column {column:?} changed from {} to {}, which may have \
                         converted old rows without a trace in the log",
                        old.ty, new.ty
                    ));
                }
                if old.nullable && !new.nullable && !strict {
                    return lost(format!(
                        "had column {column:?} set to NOT NULL, which may have filled old rows \
                         without a trace in the log"
                    ));
                }
            }
            (None, Some(new), [(Touch::Added(..), _)]) => {
                // One that has no default any more may have had one when it was added.
                if !defaults.is_empty() || new.filled || new.generated || !new.nullable {
                    return lost(format!(
                        "got column {column:?} with a value, which filled old rows without a trace \
                         in the log"
                    ));
                }
            }
            (_, _, []) => return Err(unlogged(was)),
            _ => {
                return lost(format!(
                    "had column {column:?} changed several times, and the log does not say what \
                     that made of old rows"
                ))
            }
        }
    }
    let now = now.columns.iter().map(|c| &c.name);
    match now.len() == names.len() && now.zip(names).all(|(a, b)| is_name(a, b)) {
        true => Ok(()),
        false => Err(unlogged(was)),
    }
}

fn unlogged(table: &Tracked) -> Error {
    position_lost(format!(
        "{} has other columns than the log says, so somebody changed it in a session that did not \
         write to the log",
        table.label()
    ))
}

/// The columns of a version, in their order in the log.
fn columns_of(
    version: &Version,
    was: &Tracked,
    now: &Tracked,
    touched: &[Touched],
) -> Result<Vec<Column>> {
    let column = |name: &String| {
        let find = |t: &Tracked| t.columns.iter().find(|c| is_name(&c.name, name)).cloned();
        let (old, new) = (find(was), find(now));
        // Most change once at most. If this comes later, it still is what it was.
        let later = |t: &Touched| {
            let is = match &t.touch {
                Touch::Changed(n, _) => is_name(n, name),
                Touch::AllText => old.as_ref().is_some_and(|c| c.charset.is_some()),
                _ => false,
            };
            is && t.before >= version.changed
        };
        let is_old = version.changed == 0 || touched.iter().any(later);
        let found = if is_old { old.or(new) } else { new.or(old) };
        // It came and went, so nobody asks for it.
        found.unwrap_or_else(|| Column { name: name.clone(), ..Column::default() })
    };
    let columns: Vec<Column> = version.names.iter().map(column).collect();
    let hidden = version.map.columns.len().checked_sub(columns.len() + hidden_ends(now));
    let expected = was.hidden.min(now.hidden)..=was.hidden.max(now.hidden);
    if !hidden.is_some_and(|hidden| expected.contains(&hidden)) {
        return Err(unlogged(was));
    }
    if let Some(names) = &version.map.names {
        if !names.iter().zip(&columns).all(|(a, b)| is_name(a, &b.name)) {
            return Err(unlogged(was));
        }
    }
    Ok(columns)
}

/// In a table that keeps its old rows: from when until when a row is valid.
fn hidden_ends(table: &Tracked) -> usize {
    match table.has_history && !table.columns.iter().any(|c| c.is_end) {
        true => 2,
        false => 0,
    }
}

/// Everything a lane needs, once the log was read.
pub struct Changes {
    streams: Vec<Stream>,
    versions: Vec<(Version, Vec<Column>)>,
    spools: Vec<Mutex<Spool>>,
    keys: Vec<Vec<String>>,
    /// Answers what only the server knows.
    db: Mutex<Connection>,
}

/// A column of the lane.
struct Output<'a> {
    name: &'a str,
    ty: &'a T,
    reader: Reader,
}

/// One version of a table, as a lane reads it.
struct Lane {
    stored: Vec<Stored>,
    /// Where each column of the lane is, and how to read it.
    places: Vec<Option<(usize, Values)>>,
    key: Vec<usize>,
    /// Where a table that keeps its old rows has the end of each.
    end: Option<usize>,
}

/// A change of one row.
struct Row<'r, 'a> {
    lane: &'r Lane,
    deleted: bool,
    sequence: i64,
    cells: &'r [Cell<'a>],
    /// The same row before, for what is there as a change only.
    before: &'r [Cell<'a>],
}

/// Values that the server prints, for each column of the lane.
struct Asked {
    questions: Vec<Vec<Vec<u8>>>,
    answers: Vec<VecDeque<String>>,
}

#[derive(Default)]
struct Scratch {
    value: Vec<u8>,
    text: Vec<u8>,
}

impl Changes {
    /// `complete` says that the log was read up to the moment that shows `streams`.
    pub fn new(log: Log, streams: Vec<Stream>, complete: bool, db: Connection) -> Result<Self> {
        let now = streams.iter().map(|s| Tracked::new(&s.relation)).collect::<Result<Vec<_>>>()?;
        if let Some((was, now)) = log.tracked.iter().zip(&now).find(|(was, now)| was.key != now.key)
        {
            let (name, key) = (was.label(), now.key.join(", "));
            return Err(position_lost(format!("{name} has another key now: {key}")));
        }
        if complete {
            for (i, (was, now)) in log.tracked.iter().zip(&now).enumerate() {
                check_columns(was, now, &log.touched[i], &log.names[i])?;
            }
        }
        let mut versions = vec![];
        for version in log.versions {
            let i = version.stream;
            let columns = columns_of(&version, &log.tracked[i], &now[i], &log.touched[i])?;
            versions.push((version, columns));
        }
        let keys = now.into_iter().map(|t| t.key).collect();
        let spools = log.spools.into_iter().map(Mutex::new).collect();
        Ok(Self { streams, versions, spools, keys, db: Mutex::new(db) })
    }

    pub fn has_any(&self, stream: usize) -> Result<bool> {
        let spool = self.spools.get(stream).ok_or_else(|| Error::fatal("no such stream"))?;
        Ok(spool.lock().map_err(|_| garbled())?.end() > 0)
    }

    pub fn stream(&self, stream: usize) -> Result<&Stream> {
        self.streams.get(stream).ok_or_else(|| Error::fatal("no such stream"))
    }

    /// How to read this version of the table into these columns.
    fn lane(&self, version: usize, outputs: &[Output], server: ServerVersion) -> Result<Lane> {
        let (version, columns) = &self.versions[version];
        let stream = &self.streams[version.stream];
        let name = stream.relation.table.label();
        let find =
            |name: &str| columns.iter().position(|c| c.name.to_lowercase() == name.to_lowercase());
        let place = |o: &Output| -> Result<Option<(usize, Values)>> {
            let Some(at) = find(o.name) else { return Ok(None) };
            let stored = version.map.columns[at];
            let now = stream.relation.column(o.name)?;
            let values = Values::new(&columns[at], o.ty, stored, server);
            match values.filter(|_| is_same(&columns[at], now) || keeps_values(&columns[at], now)) {
                Some(values) => Ok(Some((at, values))),
                None if matches!(stored.ty, 7 | 11 | 12) => Err(position_lost(format!(
                    "column {:?} of {name} has the old format for times, whose digits of a second \
                     the log does not explain. Run ALTER TABLE {name} FORCE",
                    o.name
                ))),
                None => Err(position_lost(format!(
                    "column {:?} of {name} had another type for a while, which converted rows \
                     without a trace in the log",
                    o.name
                ))),
            }
        };
        let key = self.keys[version.stream].iter().map(|k| {
            find(k).ok_or_else(|| position_lost(format!("{name} had another key for a while")))
        });
        let explicit = columns.iter().position(|c| c.is_end);
        let implicit = stream.relation.has_history.then_some(columns.len() + 1);
        Ok(Lane {
            stored: version.map.columns.clone(),
            places: outputs.iter().map(place).collect::<Result<_>>()?,
            key: key.collect::<Result<_>>()?,
            end: explicit.or(implicit),
        })
    }

    pub fn read(
        &self,
        stream: usize,
        schema: &SchemaRef,
        out: &mut LaneWriter,
        cancel: &Cancel,
    ) -> Result<()> {
        let source = self.stream(stream)?;
        let fields = schema.fields();
        let output = |f: &'_ elver_sdk::arrow::datatypes::FieldRef| -> Result<Output<'_>> {
            let (column, ty) = source.column(f.name())?;
            Ok(Output { name: &column.name, ty, reader: source.reader(column, ty) })
        };
        let outputs = fields[..fields.len() - 2].iter().map(output).collect::<Result<Vec<_>>>()?;
        let server = self.db.lock().map_err(|_| garbled())?.version;
        let mut lanes = HashMap::new();
        for (i, (version, _)) in self.versions.iter().enumerate() {
            if version.stream == stream {
                lanes.insert(i, self.lane(i, &outputs, server)?);
            }
        }
        // By column of the lane, how to ask about its values.
        let asks: Vec<Option<Ask>> = (0..outputs.len())
            .map(|i| {
                let ask = |lane: &Lane| lane.places[i].as_ref()?.1.ask.clone();
                lanes.values().find_map(ask)
            })
            .collect();
        let asks_any = asks.iter().any(Option::is_some);
        let _guard = self.db.lock().map_err(|_| garbled())?.cut_on(cancel)?;

        let mut spool = self.spools[stream].lock().map_err(|_| garbled())?;
        let mut records = spool.records(0)?;
        let mut rows = out.rows();
        let mut scratch = Scratch::default();
        let mut asked = Asked {
            questions: outputs.iter().map(|_| vec![]).collect(),
            answers: outputs.iter().map(|_| VecDeque::new()).collect(),
        };
        let mut batch: Vec<Vec<u8>> = vec![];
        let mut size = 0;
        loop {
            let record = records.next()?;
            let ended = record.is_none();
            if let Some(record) = record {
                if !asks_any {
                    each(&lanes, record, &mut |row| {
                        send(&row, &outputs, &mut asked, &mut scratch, &mut rows, source)
                    })?;
                    continue;
                }
                size += record.len();
                batch.push(record.to_vec());
            }
            if size > BATCH || ended {
                cancel.check()?;
                for record in &batch {
                    each(&lanes, record, &mut |row| collect(&row, &mut asked, &mut scratch))?;
                }
                self.ask(&asks, &mut asked)?;
                for record in &batch {
                    each(&lanes, record, &mut |row| {
                        send(&row, &outputs, &mut asked, &mut scratch, &mut rows, source)
                    })?;
                }
                batch.clear();
                size = 0;
            }
            if ended {
                return rows.finish();
            }
        }
    }

    /// Has the server print the values that were collected.
    fn ask(&self, asks: &[Option<Ask>], asked: &mut Asked) -> Result<()> {
        let mut db = self.db.lock().map_err(|_| garbled())?;
        for (i, ask) in asks.iter().enumerate() {
            let Some(ask) = ask else { continue };
            let questions = std::mem::take(&mut asked.questions[i]);
            let mut rest = &questions[..];
            while !rest.is_empty() {
                let mut size = 0;
                let fits = rest.iter().take(ASKED).take_while(|q| {
                    size += q.len();
                    size <= BATCH
                });
                let (part, more) = rest.split_at(fits.count().max(1));
                rest = more;
                let values = String::from_utf8(part.join(&b", "[..])).map_err(|_| garbled())?;
                let sql = match ask {
                    Ask::Each(..) => format!("SELECT {values}"),
                    Ask::Numbers(ty) => format!(
                        "SELECT CAST(v AS CHAR) FROM JSON_TABLE('[{values}]', '$[*]' COLUMNS \
                         (n FOR ORDINALITY, v {ty} PATH '$')) AS t ORDER BY n"
                    ),
                };
                let answers = db.query(&sql, &[]).map_err(|e| match code(&e) {
                    1153 => Error::config(format!(
                        "a value is too long to have the server convert it to UTF-8. Raise \
                         max_allowed_packet of the server to more than {} MB",
                        sql.len() >> 20
                    )),
                    _ => e,
                })?;
                let answers = answers.into_iter().flatten();
                let start = asked.answers[i].len();
                asked.answers[i]
                    .extend(answers.map(|a| a.ok_or_else(garbled)).collect::<Result<Vec<_>>>()?);
                if asked.answers[i].len() - start != part.len() {
                    return Err(garbled());
                }
            }
        }
        Ok(())
    }
}

/// Goes through the changes of one record.
fn each(
    lanes: &HashMap<usize, Lane>,
    record: &[u8],
    take: &mut dyn FnMut(Row) -> Result<()>,
) -> Result<()> {
    let mut values = Bytes(record);
    let version = u32::from_le_bytes(values.array()?) as usize;
    let mut sequence = i64::from_le_bytes(values.array()?);
    let [change, partial] = values.array()?;
    let change = match change {
        0 => Change::Insert,
        1 => Change::Update,
        _ => Change::Delete,
    };
    let lane = lanes.get(&version).ok_or_else(garbled)?;
    let mut rows = Rows::new(change, partial != 0, values.0)?;
    let (mut before, mut after) = (vec![], vec![]);
    while rows.next(&lane.stored, &mut before, &mut after)? {
        let current = |cells: &[Cell]| {
            lane.end.is_none_or(|end| cells.get(end).is_some_and(stored::is_forever))
        };
        let was = change != Change::Insert && current(&before);
        for (new, old) in after.iter_mut().zip(&before) {
            if *new == Cell::Missing {
                *new = *old;
            }
        }
        let is = change != Change::Delete && current(&after);
        // Rows of the past, which a table may keep, come and go without anybody seeing it.
        let moved = lane.key.iter().any(|k| before.get(*k) != after.get(*k));
        if was && (!is || moved) {
            take(Row { lane, deleted: true, sequence, cells: &before, before: &before })?;
            sequence += 1;
        }
        if is && (was || change == Change::Insert) {
            take(Row { lane, deleted: false, sequence, cells: &after, before: &before })?;
            sequence += 1;
        }
    }
    Ok(())
}

impl<'a> Row<'_, 'a> {
    /// The value for one column of the lane. A deleted row only has its key.
    fn value<'v>(
        &'v self,
        column: usize,
        scratch: &'v mut Scratch,
    ) -> Result<Option<(&'v Values, Raw<'v>)>> {
        let Some((at, values)) = &self.lane.places[column] else { return Ok(None) };
        if self.deleted && !self.lane.key.contains(at) {
            return Ok(None);
        }
        let raw = match self.cells[*at] {
            Cell::Null => return Ok(None),
            Cell::Missing => {
                return Err(position_lost("the log lacks the key of a row that was deleted"))
            }
            Cell::Value(bytes) => values.read(bytes, &mut scratch.value)?,
            Cell::Changes(changes) => {
                let Some(Cell::Value(before)) = self.before.get(*at) else { return Err(garbled()) };
                let mut document = jsonb::read(before)?;
                jsonb::change(&mut document, changes)?;
                scratch.value.clear();
                jsonb::print(&document, &mut scratch.value)?;
                Raw::Bytes(&scratch.value)
            }
        };
        if !values.as_text() || values.ask.is_some() {
            return Ok(Some((values, raw)));
        }
        scratch.text.clear();
        values.text(raw, &mut scratch.text)?;
        Ok(Some((values, Raw::Bytes(&scratch.text))))
    }
}

/// Notes what the server has to be asked about a row.
fn collect(row: &Row, asked: &mut Asked, scratch: &mut Scratch) -> Result<()> {
    for (column, questions) in asked.questions.iter_mut().enumerate() {
        if let Some((Values { ask: Some(ask), .. }, value)) = row.value(column, scratch)? {
            let mut question = vec![];
            stored::asked(value, ask, &mut question)?;
            questions.push(question);
        }
    }
    Ok(())
}

/// Hands a row to the lane.
fn send(
    row: &Row,
    outputs: &[Output],
    asked: &mut Asked,
    scratch: &mut Scratch,
    rows: &mut elver_sdk::Rows,
    source: &Stream,
) -> Result<()> {
    let keeps_rejected = rows.keeps_rejected();
    let (to, extra) = rows.columns().split_at_mut(outputs.len());
    let mut bad = None;
    let mut printed = vec![];
    for (i, (output, to)) in outputs.iter().zip(to).enumerate() {
        let answer;
        let value = match row.value(i, scratch)? {
            Some((values, _)) if values.ask.is_some() => {
                answer = asked.answers[i].pop_front().ok_or_else(garbled)?;
                let mut text = answer.into_bytes();
                std::mem::swap(&mut scratch.value, &mut text);
                scratch.text.clear();
                // Zeros in front, which the server leaves out here.
                match row.lane.places[i].as_ref().filter(|(_, v)| v.as_text()) {
                    Some((_, values)) => {
                        values.filled(&scratch.value, &mut scratch.text);
                        Some(Raw::Bytes(&scratch.text))
                    }
                    None => Some(Raw::Bytes(&scratch.value)),
                }
            }
            Some((_, value)) => Some(value),
            None => None,
        };
        if keeps_rejected {
            printed.push((output.name, value.map_or(serde_json::Value::Null, raw::printed)));
        }
        let Some(value) = value else {
            if bad.is_none() {
                to.append_null();
            }
            continue;
        };
        if bad.is_some() {
            continue;
        }
        match output.reader.read(value, to) {
            Ok(()) => {}
            Err(Bad::Read(e)) => return Err(e),
            Err(Bad::Value(why)) => bad = Some(Reject::new(why).column(output.name)),
        }
    }
    end_change(extra, row.deleted, row.sequence);
    match bad {
        None => rows.end_row(),
        Some(mut reject) => {
            if keeps_rejected {
                let bytes = json_object(printed).into();
                reject = reject.raw(Original { format: "json", bytes, header: None });
            }
            rows.reject_row(reject.of(source.relation.table.label()))
        }
    }
}

#[cfg(test)]
mod tests;
