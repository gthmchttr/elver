//! Changes since the last read, through Change Tracking.
//!
//! The server counts the transactions that changed a tracked table, and remembers for some days
//! which keys each of them touched. A read asks for the keys since its last count and joins them to
//! the table: what is not there any more was deleted. All of that happens in one snapshot, so rows,
//! keys and the new count belong together.
//!
//! What the server does not say, but would lose changes, is found by comparing the table with what
//! it was at the last position: another log, another database, a table that was emptied, and columns
//! that came with values of their own.

use crate::catalog::{self, Column, Relation, Tracked};
use crate::connection::{garbled, Connection};
use crate::source::{Consistency, How, Open, Stream, View, LANES};
use crate::types;
use elver_sdk::protocol::{ReadEnd, Resume};
use elver_sdk::sql::{quote, Table};
use elver_sdk::{Error, ErrorClass, Result, Snapshot};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::time::SystemTime;

pub const NOT_NARROWED: &str = "changes cannot be narrowed by `where`, because a row that an \
                                update moves out of it would stay in the destination; read with a \
                                cursor or in full, or leave `where` out";

const OTHER: &str =
    "the database is not the one that was read before, or was restored from a backup";

/// Where the next read continues, and what it must find unchanged there. Stored by the runner.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Position {
    /// Everything up to this count was read.
    version: i64,
    /// The number of a change is twice its count, and this much more.
    offset: i64,
    /// Changes when a backup of the database is restored.
    fork: String,
    /// Each as text. The position is stored for every stream, and held in memory as JSON values,
    /// which take many times the space for each column.
    tables: Vec<String>,
}

/// A table as it was at a position.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Past {
    schema: Option<String>,
    name: String,
    log: i64,
    since: i64,
    modified: String,
    columns: Vec<Known>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Known {
    id: i32,
    name: String,
    kind: String,
    length: i32,
    precision: u8,
    scale: u8,
}

impl Known {
    fn new(c: &Column) -> Self {
        Self {
            id: c.id,
            name: c.name.clone(),
            kind: c.kind.clone(),
            length: c.length,
            precision: c.precision,
            scale: c.scale,
        }
    }

    /// Whether every value that the column had then is still the same.
    fn is_kept_by(&self, c: &Column) -> bool {
        const INTS: [&str; 4] = ["tinyint", "smallint", "int", "bigint"];
        let size = |kind: &str| INTS.iter().position(|i| *i == kind);
        if let (Some(old), Some(new)) = (size(&self.kind), size(&c.kind)) {
            return old <= new;
        }
        let whole = |precision: u8, scale: u8| i16::from(precision) - i16::from(scale);
        self.kind == c.kind
            && match &*self.kind {
                "varchar" | "nvarchar" | "varbinary" => {
                    c.length == -1 || (self.length != -1 && self.length <= c.length)
                }
                // Shorter ones get spaces or zeros at the end.
                "char" | "nchar" | "binary" => self.length == c.length,
                "decimal" | "numeric" | "time" | "datetime2" | "datetimeoffset" => {
                    self.scale <= c.scale
                        && whole(self.precision, self.scale) <= whole(c.precision, c.scale)
                }
                _ => true,
            }
    }
}

fn position_lost(why: impl Into<String>) -> Error {
    Error::new(ErrorClass::PositionLost, why)
}

/// What the database says about changes, to tell before a load.
pub struct Tracking {
    /// Why this database cannot be read at one moment.
    refused: Option<String>,
    /// How long it remembers changes, if it does.
    kept: Option<String>,
    database: String,
    user: String,
}

impl Tracking {
    pub fn find(db: &mut Connection, consistency: Consistency) -> Result<Self> {
        let refused = match consistency {
            Consistency::None => Some(
                "changes need a consistent view; set `consistency` to snapshot or lock".to_string(),
            ),
            wanted => match How::find(db, wanted) {
                Err(e) if e.class == ErrorClass::Config => Some(e.message),
                found => found.map(|_| None)?,
            },
        };
        let sql = "SELECT CASE is_auto_cleanup_on WHEN 1 THEN \
                   CONCAT(retention_period, ' ', LOWER(retention_period_units_desc)) END \
                   FROM sys.change_tracking_databases WHERE database_id = DB_ID()";
        let kept = db.query(sql, &[])?.into_iter().next();
        let kept = kept.map(|row| row.into_iter().next().flatten());
        let kept = kept.map(|kept| kept.unwrap_or_else(|| "as long as nobody deletes them".into()));
        let user = db.value("SELECT USER_NAME()", &[])?.unwrap_or_default();
        Ok(Self { refused, kept, database: db.database.clone(), user })
    }

    pub fn resume(&self, stream: &Stream) -> Resume {
        match self.refusal(&stream.relation) {
            Some(why) => Resume { refused: Some(why), note: None },
            None => Resume {
                refused: None,
                note: self.kept.as_ref().map(|kept| {
                    format!(
                        "the server remembers them for {kept}; load more often than that, or \
                         everything has to be read again. Several changes of a row between two \
                         loads arrive as one"
                    )
                }),
            },
        }
    }

    /// Why this table's changes cannot be read, with what to do.
    fn refusal(&self, relation: &Relation) -> Option<String> {
        let table = relation.table.sql();
        let refused = |why: String| Some(format!("cannot read changes of {table}: {why}"));
        if relation.is_view {
            return refused("it is a view; read the tables below it".into());
        }
        if relation.in_memory {
            return refused("the server does not track those of tables in memory".into());
        }
        if relation.primary_key.is_empty() {
            return refused(format!(
                "it has no primary key, which the server needs to track them. Add one with: ALTER \
                 TABLE {table} ADD PRIMARY KEY (...)"
            ));
        }
        let mut missing = vec![];
        if self.kept.is_none() {
            missing.push(format!(
                "ALTER DATABASE {} SET CHANGE_TRACKING = ON (CHANGE_RETENTION = 7 DAYS, \
                 AUTO_CLEANUP = ON)",
                quote(&self.database)
            ));
        }
        match &relation.tracked {
            None => missing.push(format!("ALTER TABLE {table} ENABLE CHANGE_TRACKING")),
            Some(tracked) if !tracked.is_allowed => missing
                .push(format!("GRANT VIEW CHANGE TRACKING ON {table} TO {}", quote(&self.user))),
            Some(_) => {}
        }
        if missing.is_empty() {
            return self.refused.clone();
        }
        let more = self.refused.as_ref().map(|why| format!(". Also, {why}")).unwrap_or_default();
        refused(format!("the server does not show them. Run: {}{more}", missing.join("; ")))
    }
}

/// The changes that one open read finds.
pub struct Changes {
    /// For each stream, unless this is the first read, which takes all rows.
    since: Vec<Since>,
    /// The number of all rows of a first read. Every later change has a higher one.
    copied: i64,
    end: ReadEnd,
}

/// The changes of one table after one count, up to another.
pub struct Since {
    /// The number of the table.
    id: i64,
    after: i64,
    upto: i64,
    /// Whether there are more after that.
    is_cut: bool,
    /// As in the position.
    offset: i64,
}

fn number(db: &mut Connection, sql: &str) -> Result<Option<i64>> {
    db.value(sql, &[])?.map(|v| v.parse().map_err(|_| garbled())).transpose()
}

/// Opens the streams for a read that continues at `position`, or that begins without one.
pub fn open(
    open: Open,
    mut db: Connection,
    position: Option<&Value>,
    max_rows: Option<u64>,
) -> Result<Box<dyn Snapshot>> {
    if open.tables.iter().any(|(_, options)| options.filter.is_some()) {
        return Err(Error::config(NOT_NARROWED));
    }
    let cancel = open.cancel;
    let tracking = Tracking::find(&mut db, open.consistency)?;
    for (table, _) in &open.tables {
        let relation = catalog::find(&mut db, table)?;
        if let Some(why) = tracking.refusal(&relation) {
            // Without tracking there is no position either.
            let lost = position.is_some() && relation.tracked.is_none();
            return Err(if lost { position_lost(why) } else { Error::config(why) });
        }
    }
    let past = position.map(read_position).transpose()?;
    let lanes = if past.is_some() { 1 } else { LANES };
    let settings = open.settings;
    let mut view = View::open(open, db, lanes)?;
    let outside = || current(&mut Connection::open(settings, cancel)?);
    let changes = view.pool.with(cancel, |db| find(db, &view.streams, past, max_rows, outside))?;
    view.changes = Some(changes);
    Ok(Box::new(view))
}

fn read_position(position: &Value) -> Result<(Position, Vec<Past>)> {
    let odd = |e| position_lost(format!("the position is not one of this connector: {e}"));
    let position: Position = serde_json::from_value(position.clone()).map_err(odd)?;
    let past = position.tables.iter().map(|t| serde_json::from_str(t).map_err(odd));
    let past = past.collect::<Result<_>>()?;
    Ok((position, past))
}

fn current(db: &mut Connection) -> Result<i64> {
    number(db, "SELECT CHANGE_TRACKING_CURRENT_VERSION()")?.ok_or_else(garbled)
}

/// Everything here happens inside the snapshot, but `outside` asks for the count as it is by now.
fn find(
    db: &mut Connection,
    streams: &[Stream],
    past: Option<(Position, Vec<Past>)>,
    max_rows: Option<u64>,
    outside: impl FnOnce() -> Result<i64>,
) -> Result<Changes> {
    let now = current(db)?;
    let sql = "SELECT CAST(recovery_fork_guid AS nvarchar(36)) FROM sys.database_recovery_status \
               WHERE database_id = DB_ID()";
    let fork = db.value(sql, &[])?.unwrap_or_default();

    let known = past.as_ref().map(|(position, _)| position);
    if known.is_some_and(|p| p.fork != fork) {
        return Err(position_lost(OTHER));
    }
    // A snapshot that begins right after the server has started may have a count of zero.
    let least = known.map_or(1, |p| p.version);
    if now < least {
        if outside()? >= least {
            let why = "the server has just started and does not know yet how much has changed";
            return Err(Error::new(ErrorClass::Transient, why));
        }
        if known.is_some() {
            return Err(position_lost(OTHER));
        }
    }

    // With the time as its number, a copy after a lost position is newer than all that was read
    // before, even if the server counts from the start again.
    let copied = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH);
    let copied = copied.map_or(0, |t| t.as_micros() as i64);
    let offset = known.map_or(copied - now * 2 - 1, |p| p.offset);

    let mut since = vec![];
    let mut upto = now;
    if let Some((position, past)) = past {
        if past.len() != streams.len() {
            return Err(position_lost("other tables were read before"));
        }
        for stream in streams {
            let table = &stream.relation.table;
            let past = past.iter().find(|p| p.schema == table.namespace && p.name == table.name);
            let past = past.ok_or_else(|| {
                position_lost(format!("table {} was not read before", table.label()))
            })?;
            compare(db, stream, past, position.version)?;
        }
        for stream in streams {
            let Some(rows) = max_rows else { continue };
            // Transactions are never cut.
            let (table, after) = (stream.sql(), position.version);
            let sql = format!(
                "SELECT max(v) FROM (SELECT TOP ({}) SYS_CHANGE_VERSION AS v \
                 FROM CHANGETABLE(CHANGES {table}, {after}) AS c ORDER BY SYS_CHANGE_VERSION) AS f \
                 HAVING count_big(*) >= {rows}",
                rows.max(1)
            );
            upto = upto.min(number(db, &sql)?.unwrap_or(now));
        }
        let one = |s: &Stream| Since {
            id: s.relation.id,
            after: position.version,
            upto,
            is_cut: upto < now,
            offset,
        };
        since = streams.iter().map(one).collect();
    }
    let tables = streams.iter().map(|s| {
        let tracked = s.relation.tracked.clone().ok_or_else(|| {
            Error::new(ErrorClass::Transient, "tracking was switched off just now")
        })?;
        let Tracked { log, since, modified, .. } = tracked;
        let Table { namespace: schema, name } = s.relation.table.clone();
        let columns = s.relation.columns.iter().map(Known::new).collect();
        serde_json::to_string(&Past { schema, name, log, since, modified, columns })
            .map_err(|e| Error::fatal(format!("cannot write the position: {e}")))
    });
    let position = Position { version: upto, offset, fork, tables: tables.collect::<Result<_>>()? };
    let position = serde_json::to_value(position)
        .map_err(|e| Error::fatal(format!("cannot write the position: {e}")))?;
    Ok(Changes { since, copied, end: ReadEnd { position: Some(position), more: upto < now } })
}

/// Fails if a table has changes since `version` that its log does not show.
fn compare(db: &mut Connection, stream: &Stream, past: &Past, version: i64) -> Result<()> {
    let relation = &stream.relation;
    let lost = |why: &str| Err(position_lost(format!("table {}: {why}", relation.table.label())));
    let tracked = relation.tracked.as_ref().ok_or_else(garbled)?;
    if tracked.log != past.log {
        return lost("tracking was switched off since the last load, or the table is a new one");
    }
    let emptied = "it was emptied with TRUNCATE since the last load";
    if tracked.since != past.since {
        return lost(emptied);
    }
    if oldest(db, relation.id)? > version {
        return lost(
            "the server has forgotten some of the changes since the last load. Load more often, or \
             have it keep them for longer with ALTER DATABASE CURRENT SET CHANGE_TRACKING \
             (CHANGE_RETENTION = 14 DAYS)",
        );
    }
    let table = relation.table.sql();
    // Rows that did not change since.
    let unchanged = |which: &str| {
        format!(
            "SELECT TOP (1) 1 FROM {table} AS t WHERE {which} AND NOT EXISTS (SELECT 1 FROM \
             CHANGETABLE(CHANGES {table}, {version}) AS c WHERE {})",
            same_key(relation)
        )
    };
    // The count is the same as before if nothing else happened. Then only the time shows it, which
    // also changes for other reasons, and that no row is left from before.
    if tracked.since == version
        && tracked.modified != past.modified
        && db.value(&unchanged("1 = 1"), &[])?.is_none()
    {
        return lost(emptied);
    }
    for column in &relation.columns {
        let known = past.columns.iter().find(|k| k.id == column.id && k.name == column.name);
        let why = match known {
            Some(known) if known.is_kept_by(column) => continue,
            Some(_) => "has another type since the last load, which may have changed its values",
            None => {
                let filled = format!("t.{} IS NOT NULL", quote(&column.name));
                if db.value(&unchanged(&filled), &[])?.is_none() {
                    continue;
                }
                "was added since the last load and has values in rows that did not change"
            }
        };
        return lost(&format!("column {:?} {why}", column.name));
    }
    Ok(())
}

/// The oldest count after which the server knows all changes.
fn oldest(db: &mut Connection, table: i64) -> Result<i64> {
    let sql = format!("SELECT CHANGE_TRACKING_MIN_VALID_VERSION({table})");
    number(db, &sql)?.ok_or_else(|| {
        Error::new(ErrorClass::Transient, "tracking of the changes was switched off just now")
    })
}

fn same_key(relation: &Relation) -> String {
    let same = relation.primary_key.iter().map(|k| format!("t.{0} = c.{0}", quote(k)));
    same.collect::<Vec<_>>().join(" AND ")
}

impl Changes {
    /// `None` if the stream is read as a whole.
    pub fn since(&self, stream: usize) -> Option<&Since> {
        self.since.get(stream)
    }

    /// The number of every row, if the streams are read as a whole.
    pub fn copied(&self) -> Option<i64> {
        self.since.is_empty().then_some(self.copied)
    }

    pub fn end(&self, db: &mut Connection) -> Result<ReadEnd> {
        for since in &self.since {
            if oldest(db, since.id)? > since.after {
                let why = "the server forgot changes while they were read";
                return Err(Error::new(ErrorClass::Transient, why));
            }
        }
        // A database may tell others what is not on the disk yet. If the server died now, it would
        // forget that and count on from an earlier number, but the position would stay.
        let sql = "SELECT CASE WHEN delayed_durability <> 0 AND \
                   DATABASEPROPERTYEX(name, 'Updateability') = 'READ_WRITE' THEN 1 END \
                   FROM sys.databases WHERE database_id = DB_ID()";
        if db.value(sql, &[])?.is_some() {
            db.batch("EXEC sys.sp_flush_log")?;
        }
        Ok(self.end.clone())
    }
}

impl Since {
    /// Statements that together read the changes.
    ///
    /// The number of a change comes from its count twice, plus one. For the database `a`, `A` and
    /// `a ` are the same key, but not where the row goes. So where a key is written in another way
    /// now, which the log shows, the row is also deleted under its old name, right before.
    /// The log only shows the first way since a count. So if there are more changes than are read
    /// now, a row that has some on both sides is deleted if it is written in another way by then.
    pub fn statements(&self, stream: &Stream, names: &Option<Vec<String>>) -> Result<Vec<String>> {
        let relation = &stream.relation;
        let columns = stream.columns(names)?;
        let is_key = |c: &Column| relation.primary_key.contains(&c.name);
        let of = |alias: &str, c: &Column| format!("{alias}.{}", quote(&c.name));
        let first = quote(relation.primary_key.first().ok_or_else(garbled)?);
        let (table, same) = (relation.table.sql(), same_key(relation));
        // Without its operation, the server puts the changes of a key together in any order, and
        // shows any way to write it.
        let first_way = |alias: &str| format!("{alias}.SYS_CHANGE_OPERATION IS NOT NULL");
        let from = |join: &str| {
            format!(
                "FROM CHANGETABLE(CHANGES {table}, {}) AS c {join} JOIN {table} AS t ON {same} \
                 WHERE c.SYS_CHANGE_VERSION <= {} AND {}",
                self.after,
                self.upto,
                first_way("c")
            )
        };
        let now = columns.iter().map(|(c, ty)| match is_key(c) {
            true => types::select(c, ty, &format!("ISNULL({}, {})", of("t", c), of("c", c))),
            false => types::select(c, ty, &of("t", c)),
        });
        let mut statements = vec![format!(
            "SELECT {}, CAST(CASE WHEN t.{first} IS NULL THEN 1 ELSE 0 END AS bit), \
             c.SYS_CHANGE_VERSION * 2 + CAST({} AS bigint) {}",
            now.collect::<Vec<_>>().join(", "),
            self.offset + 1,
            from("LEFT")
        )];
        let bytes = |alias: &str, c: &Column| format!("CAST({} AS varbinary(max))", of(alias, c));
        let keys = relation.columns.iter().filter(|c| is_key(c));
        let vague = keys.filter(|c| types::is_text(&c.kind) || c.kind == "varbinary");
        let differs = vague.map(|c| {
            format!(
                "{} <> {} OR DATALENGTH({}) <> DATALENGTH({})",
                bytes("t", c),
                bytes("c", c),
                of("t", c),
                of("c", c)
            )
        });
        let differs = differs.collect::<Vec<_>>().join(" OR ");
        if !differs.is_empty() {
            let before = columns.iter().map(|(c, ty)| match is_key(c) {
                true => types::select(c, ty, &of("c", c)),
                false => "NULL".into(),
            });
            let before = before.collect::<Vec<_>>().join(", ");
            statements.push(format!(
                "SELECT {before}, CAST(1 AS bit), c.SYS_CHANGE_VERSION * 2 + CAST({} AS bigint) \
                 {} AND ({differs})",
                self.offset,
                from("INNER")
            ));
            if self.is_cut {
                statements.push(format!(
                    "SELECT {before}, CAST(1 AS bit), CAST({4} AS bigint) \
                     FROM CHANGETABLE(CHANGES {table}, {0}) AS c \
                     JOIN CHANGETABLE(CHANGES {table}, {1}) AS t ON {same} \
                     WHERE {2} AND {3} AND ({differs})",
                    self.after,
                    self.upto,
                    first_way("c"),
                    first_way("t"),
                    self.upto * 2 + self.offset
                ));
            }
        }
        Ok(statements)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn column(kind: &str, length: i32, precision: u8, scale: u8) -> Column {
        Column { kind: kind.into(), length, precision, scale, ..Column::default() }
    }

    #[test]
    fn wider_columns_keep_their_values() {
        let kept = |a: &Column, b: &Column| Known::new(a).is_kept_by(b);
        for (narrow, wide) in [
            (column("tinyint", 1, 3, 0), column("bigint", 8, 19, 0)),
            (column("nvarchar", 20, 0, 0), column("nvarchar", 40, 0, 0)),
            (column("varbinary", 20, 0, 0), column("varbinary", -1, 0, 0)),
            (column("decimal", 9, 5, 2), column("decimal", 9, 8, 3)),
            (column("datetime2", 6, 19, 0), column("datetime2", 8, 27, 7)),
        ] {
            assert!(kept(&narrow, &wide) && kept(&wide, &wide), "{narrow:?}");
            assert!(!kept(&wide, &narrow), "{wide:?}");
        }
        assert!(!kept(&column("char", 2, 0, 0), &column("char", 4, 0, 0)));
        assert!(!kept(&column("datetime", 8, 23, 3), &column("datetime2", 8, 27, 7)));
        assert!(!kept(&column("decimal", 9, 5, 2), &column("decimal", 9, 5, 3)));
        assert!(kept(&column("bit", 1, 1, 0), &column("bit", 1, 1, 0)));
    }

    #[test]
    fn positions_of_others_are_lost() {
        for odd in [serde_json::json!({"lsn": "0/0"}), serde_json::json!(5)] {
            assert_eq!(read_position(&odd).unwrap_err().class, ErrorClass::PositionLost);
        }
        let odd = serde_json::json!({"version": 1, "offset": 0, "fork": "", "tables": ["{}"]});
        assert_eq!(read_position(&odd).unwrap_err().class, ErrorClass::PositionLost);
    }
}
