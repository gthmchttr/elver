//! The source: whole tables and cursor windows, all read from one exported snapshot.

use crate::catalog::{self, Column, Relation};
use crate::cdc;
use crate::decode::{Bad, Fields, Reader, SIGNATURE};
use crate::raw;
use crate::settings::Settings;
use crate::types::{BPCHAR, TEXT, VARCHAR};
use crate::wire::{garbled, literal, Connection};
use elver_sdk::arrow::datatypes::SchemaRef;
use elver_sdk::cancel::HookGuard;
use elver_sdk::protocol::{
    Bound, ColumnType as T, CursorBounds, CursorValue, Field, OpenSpec, Partition, ReadEnd,
    ReadMode, ReadSpec, Schema, StreamId, StreamInfo, StreamPlan, Window,
};
use elver_sdk::rows;
use elver_sdk::sql::{quote, Table};
use elver_sdk::{Cancel, Error, ErrorClass, LaneWriter, Reject, Result, Snapshot, Source};
use serde_json::{json, Value};
use std::sync::{Mutex, MutexGuard};

/// Partitions are not cut finer than this many blocks of 8 kB.
const BLOCKS: u64 = 4;

pub struct PostgresSource {
    pub settings: Settings,
    pub changes: cdc::Options,
}

impl Source for PostgresSource {
    fn check(&self, cancel: &Cancel) -> Result<()> {
        Connection::open(&self.settings, cancel).map(drop)
    }

    fn discover(&self, cancel: &Cancel) -> Result<Vec<StreamInfo>> {
        let mut db = Connection::open(&self.settings, cancel)?;
        let _guard = db.cut_on(cancel)?;
        let info = |r: Relation| {
            let field = |c: &Column| Field::new(&c.name, c.read_type(), c.nullable);
            StreamInfo {
                schema: Schema { fields: r.columns.iter().map(field).collect() },
                id: StreamId { namespace: r.table.namespace, name: r.table.name },
                primary_key: r.primary_key,
                est_rows: r.rows,
                est_bytes: r.bytes,
            }
        };
        Ok(catalog::list(&mut db)?.into_iter().map(info).collect())
    }

    fn open(&self, spec: &OpenSpec, cancel: &Cancel) -> Result<Box<dyn Snapshot>> {
        let tables: Vec<Table> = spec.streams.iter().map(|s| (&s.stream).into()).collect();
        if let ReadMode::Resume { position, max_rows } = &spec.mode {
            let read = (&self.settings, &self.changes, &tables[..], cancel);
            return match position {
                None => cdc::first_copy(read),
                Some(position) => cdc::changes(read, position, *max_rows),
            };
        }
        let mut db = Connection::open(&self.settings, cancel)?;
        let _guard = db.cut_on(cancel)?;
        let (snapshot, relations) = snapshot(&mut db, &tables, None)?;
        let mut bounds = vec![];
        for (stream, relation) in spec.streams.iter().zip(&relations) {
            let cursor = stream.cursor.as_ref();
            bounds.push(cursor.map(|c| cursor_bounds(&mut db, relation, c)).transpose()?);
        }
        let settings = db.same_server();
        Ok(Box::new(View { settings, snapshot, relations, bounds, db: Mutex::new(db) }))
    }

    fn acknowledge(&self, position: &Value, cancel: &Cancel) -> Result<()> {
        cdc::acknowledge(&self.settings, position, cancel)
    }
}

/// Starts a transaction that sees one moment, on this connection and on every other that takes
/// over the snapshot named by the result. `from` is a snapshot to take over instead of a new one.
pub fn snapshot(
    db: &mut Connection,
    tables: &[Table],
    from: Option<&str>,
) -> Result<(String, Vec<Relation>)> {
    let begin = "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY";
    for _ in 0..10 {
        let names: Vec<Relation> =
            tables.iter().map(|t| catalog::find(db, t)).collect::<Result<_>>()?;
        db.batch(begin)?;
        if let Some(from) = from {
            db.batch(&format!("SET TRANSACTION SNAPSHOT {}", literal(from)))?;
        }
        // Emptying or replacing a table does not respect snapshots: the rows would be gone for this
        // one too. The lock keeps that from happening from here on. Taking it before the snapshot,
        // which only the first query does, means it did not happen in between either.
        let lockable = names.iter().filter(|r| matches!(r.kind, 'r' | 'p' | 'v'));
        for relation in lockable {
            db.batch(&format!("LOCK TABLE {} IN ACCESS SHARE MODE", relation.table.sql()))?;
        }
        // The others cannot be locked by name, but reading them does it.
        for relation in names.iter().filter(|r| r.kind == 'm') {
            db.batch(&format!("SELECT FROM {} LIMIT 0", relation.table.sql()))?;
        }
        let relations: Vec<Relation> =
            tables.iter().map(|t| catalog::find(db, t)).collect::<Result<_>>()?;
        let same = names.iter().zip(&relations).all(|(a, b)| a.oid == b.oid);
        if same && !replaced(db, &relations)? {
            let sql = "SELECT pg_export_snapshot()";
            let name = db.simple(sql)?.into_iter().flatten().flatten().next();
            return Ok((name.ok_or_else(garbled)?, relations));
        }
        db.batch("ROLLBACK")?;
        if from.is_some() {
            break;
        }
    }
    let why = "a table was emptied or replaced at the moment reading began";
    Err(Error::new(ErrorClass::Transient, why))
}

/// Was the storage of any of these swapped after the snapshot was taken? The catalog as the
/// snapshot shows it then differs from the catalog as it is.
fn replaced(db: &mut Connection, relations: &[Relation]) -> Result<bool> {
    let oids: Vec<_> = relations.iter().map(|r| r.oid.to_string()).collect();
    let sql = "SELECT FROM pg_class c WHERE relfilenode <> 0 \
               AND relfilenode IS DISTINCT FROM pg_relation_filenode(c.oid) \
               AND (c.oid = ANY ($1::oid[]) OR c.oid IN (SELECT p.relid \
                    FROM unnest($1::oid[]) AS t, pg_partition_tree(t) AS p)) LIMIT 1";
    Ok(!db.query(sql, &[&format!("{{{}}}", oids.join(","))])?.is_empty())
}

/// What a column can be compared as, if it can be a cursor.
#[derive(Clone, Copy)]
enum Cursor {
    Int,
    Decimal,
    Date,
    Timestamp { utc: bool },
    Text,
    Uuid,
}

fn cursor_kind(column: &Column) -> Result<Cursor> {
    Ok(match (column.read_type(), column.ty.oid) {
        (T::Int16 | T::Int32 | T::Int64, _) => Cursor::Int,
        (T::Decimal { .. }, _) | (_, crate::types::NUMERIC) => Cursor::Decimal,
        (T::Date, _) => Cursor::Date,
        (T::Timestamp { utc }, _) => Cursor::Timestamp { utc },
        (_, TEXT | VARCHAR | BPCHAR) => Cursor::Text,
        (T::Uuid, _) => Cursor::Uuid,
        _ => {
            return Err(Error::config(format!(
                "column {:?} of type {} cannot be a cursor; use a number, date, timestamp, uuid or \
                 text column",
                column.name, column.ty.name
            )))
        }
    })
}

fn cursor_bounds(db: &mut Connection, relation: &Relation, cursor: &str) -> Result<CursorBounds> {
    let column = relation.column(cursor)?;
    let kind = cursor_kind(column)?;
    let (table, c) = (relation.table.sql(), quote(cursor));
    let shown = match kind {
        Cursor::Date => {
            "CASE WHEN isfinite(v) THEN (v - DATE '1970-01-01')::text ELSE 'infinity' END"
        }
        Cursor::Timestamp { .. } => {
            "CASE WHEN isfinite(v) THEN (extract(epoch FROM v) * 1000000)::int8::text \
             ELSE 'infinity' END"
        }
        Cursor::Int => "v::int8::text",
        _ => "v::text",
    };
    // Both answers come straight from an index if there is one.
    let sql = format!(
        "SELECT (SELECT {shown} FROM (SELECT {c} AS v FROM {table} WHERE {c} IS NOT NULL \
         ORDER BY {c} DESC LIMIT 1) AS newest), {}::text",
        match column.nullable {
            true => format!("EXISTS (SELECT FROM {table} WHERE {c} IS NULL)"),
            false => "false".into(),
        }
    );
    let row = db.query(&sql, &[])?.pop().unwrap_or_default();
    let [max, nulls] = <[_; 2]>::try_from(row).map_err(|_| garbled())?;
    let endless = |v: &str| ["infinity", "Infinity", "-Infinity", "NaN"].contains(&v);
    let max = max.map(|v| -> Result<CursorValue> {
        if !matches!(kind, Cursor::Text) && endless(&v) {
            let why = format!("cursor column {cursor:?} holds {v}, which no window can end at");
            return Err(Error::new(ErrorClass::BadData, why));
        }
        let number = v.parse::<i64>().map_err(|_| garbled());
        Ok(match kind {
            Cursor::Int => CursorValue::Int(number?),
            Cursor::Decimal => CursorValue::Decimal(v),
            Cursor::Date => CursorValue::Date(number? as i32),
            Cursor::Timestamp { utc } => CursorValue::TimestampMicros { micros: number?, utc },
            Cursor::Text | Cursor::Uuid => CursorValue::Text(v),
        })
    });
    Ok(CursorBounds {
        max: max.transpose()?,
        unique: relation.unique.iter().any(|u| u == cursor),
        has_nulls: nulls.as_deref() == Some("true"),
    })
}

/// The rows a window selects, as a condition.
fn condition(relation: &Relation, window: &Window) -> Result<String> {
    let column = relation.column(&window.cursor)?;
    let kind = cursor_kind(column)?;
    let c = quote(&column.name);
    let value = |bound: &Bound| -> Result<String> {
        let micros = |micros: i64| {
            // Adding an interval keeps every digit, which a number of seconds would not.
            let days = micros.div_euclid(86_400_000_000);
            let rest = micros.rem_euclid(86_400_000_000);
            format!("TIMESTAMP '1970-01-01' + INTERVAL '{days} days {rest} microseconds'")
        };
        Ok(match (kind, &bound.value) {
            (Cursor::Int, CursorValue::Int(v)) => format!("('{v}'::int8)"),
            (Cursor::Decimal, CursorValue::Decimal(v)) => format!("({}::numeric)", literal(v)),
            (Cursor::Date, CursorValue::Date(v)) => format!("(DATE '1970-01-01' + ({v}))"),
            (Cursor::Timestamp { utc: false }, CursorValue::TimestampMicros { micros: v, .. }) => {
                format!("({})", micros(*v))
            }
            (Cursor::Timestamp { utc: true }, CursorValue::TimestampMicros { micros: v, .. }) => {
                format!("(({}) AT TIME ZONE 'UTC')", micros(*v))
            }
            (Cursor::Text, CursorValue::Text(v)) => match column.ty.oid {
                BPCHAR => format!("({}::bpchar)", literal(v)),
                _ => format!("({}::text)", literal(v)),
            },
            (Cursor::Uuid, CursorValue::Text(v)) => format!("({}::uuid)", literal(v)),
            (_, other) => {
                let why = format!("cursor {:?} cannot be compared with {other:?}", window.cursor);
                return Err(Error::config(why));
            }
        })
    };
    let mut range = vec![];
    if let Some(bound) = &window.lower {
        let op = if bound.inclusive { ">=" } else { ">" };
        range.push(format!("{c} {op} {}", value(bound)?));
    }
    if let Some(bound) = &window.upper {
        let op = if bound.inclusive { "<=" } else { "<" };
        range.push(format!("{c} {op} {}", value(bound)?));
    }
    Ok(match (range.is_empty(), window.include_nulls) {
        (true, true) => "true".into(),
        (true, false) => format!("{c} IS NOT NULL"),
        (false, false) => format!("({})", range.join(" AND ")),
        (false, true) => format!("(({}) OR {c} IS NULL)", range.join(" AND ")),
    })
}

/// Conditions on `ctid`, the place of a row in its table, that divide a relation. For a partitioned
/// table the same range applies to every partition, so its cuts are chosen from all their sizes.
/// Whatever has no such places, or no dependable ones, is read whole.
fn ranges(db: &mut Connection, relation: &Relation, wanted: u32) -> Result<Vec<String>> {
    let whole = vec!["true".to_string()];
    if wanted <= 1 || !matches!(relation.kind, 'r' | 'p' | 'm') {
        return Ok(whole);
    }
    let sql = "WITH RECURSIVE parts(oid) AS (SELECT $1::oid UNION ALL \
                   SELECT inhrelid FROM parts JOIN pg_inherits ON inhparent = oid) \
               SELECT coalesce(pg_relation_size(c.oid) / current_setting('block_size')::int8, 0)::text, \
                   (a.amname = 'heap' AND n.nspname NOT LIKE '\\_timescaledb%')::text \
               FROM parts JOIN pg_class c USING (oid) JOIN pg_namespace n ON n.oid = c.relnamespace \
               LEFT JOIN pg_am a ON a.oid = c.relam WHERE c.relkind <> 'p'";
    let mut sizes = vec![];
    for row in db.query(sql, &[&relation.oid.to_string()])? {
        if row[1].as_deref() != Some("true") {
            return Ok(whole);
        }
        sizes.push(row[0].as_deref().and_then(|v| v.parse::<u64>().ok()).unwrap_or(0));
    }
    let cuts = cuts(&sizes, wanted);
    let range = |i: usize| {
        let from = (i > 0).then(|| format!("ctid >= '({},0)'::tid", cuts[i - 1]));
        // The last one is open, for rows at the end that the sizes did not include.
        let to = cuts.get(i).map(|to| format!("ctid < '({to},0)'::tid"));
        let both: Vec<_> = from.into_iter().chain(to).collect();
        if both.is_empty() {
            "true".into()
        } else {
            both.join(" AND ")
        }
    };
    Ok((0..=cuts.len()).map(range).collect())
}

/// Block numbers between `wanted` ranges, such that each range holds about as many blocks when it is
/// applied to all tables of these sizes.
fn cuts(sizes: &[u64], wanted: u32) -> Vec<u64> {
    let total: u64 = sizes.iter().sum();
    let largest = sizes.iter().max().copied().unwrap_or(0);
    let wanted = u64::from(wanted).min(total / BLOCKS).max(1);
    let below = |cut: u64| sizes.iter().map(|s| (*s).min(cut)).sum::<u64>();
    let mut cuts = vec![];
    for i in 1..wanted {
        let goal = total * i / wanted;
        let (mut low, mut high) = (0, largest);
        while low < high {
            let middle = (low + high) / 2;
            if below(middle) < goal {
                low = middle + 1;
            } else {
                high = middle;
            }
        }
        if low > cuts.last().copied().unwrap_or(0) && low < largest {
            cuts.push(low);
        }
    }
    cuts
}

/// Columns to read, all or the selected ones.
pub fn chosen<'a>(relation: &'a Relation, names: &Option<Vec<String>>) -> Result<Vec<&'a Column>> {
    match names {
        Some(names) => names.iter().map(|n| relation.column(n)).collect(),
        None => Ok(relation.columns.iter().collect()),
    }
}

/// One open read of one or more streams, as they were at one moment.
pub struct View {
    pub settings: Settings,
    /// The name under which other connections find the snapshot, while `db` is open.
    pub snapshot: String,
    pub relations: Vec<Relation>,
    pub bounds: Vec<Option<CursorBounds>>,
    pub db: Mutex<Connection>,
}

impl View {
    pub fn db(&self) -> Result<MutexGuard<'_, Connection>> {
        self.db.lock().map_err(|_| Error::fatal("an earlier read failed badly"))
    }

    pub fn relation(&self, stream: usize) -> Result<&Relation> {
        self.relations.get(stream).ok_or_else(|| Error::fatal("no such stream"))
    }

    /// Statements that together read what is asked, one for each partition.
    pub fn partitions(&self, relation: &Relation, spec: &ReadSpec) -> Result<Vec<Partition>> {
        let columns = chosen(relation, &spec.columns)?;
        let selected: Vec<_> = columns.iter().map(|c| c.ty.select(&quote(&c.name))).collect();
        let window = spec.window.as_ref().map(|w| condition(relation, w)).transpose()?;
        let window = window.map(|w| format!(" AND {w}")).unwrap_or_default();
        let (selected, table) = (selected.join(", "), relation.table.sql());
        let ranges = ranges(&mut *self.db()?, relation, spec.target_partitions)?;
        let partition = |(index, range): (usize, String)| {
            let sql = format!("SELECT {selected} FROM {table} WHERE {range}{window}");
            Partition { index: index as u32, descriptor: json!({ "sql": sql }) }
        };
        Ok(ranges.into_iter().enumerate().map(partition).collect())
    }

    /// Copies what one statement selects into a lane. `extra` completes each row.
    pub fn copy(
        &self,
        relation: &Relation,
        partition: &Partition,
        (schema, columns): (&SchemaRef, usize),
        out: &mut LaneWriter,
        cancel: &Cancel,
        extra: impl Fn(&mut [rows::Column]),
    ) -> Result<()> {
        let sql = partition.descriptor.get("sql").and_then(Value::as_str);
        let sql = sql.ok_or_else(|| Error::fatal("unreadable partition"))?;
        let fields = &schema.fields()[..columns];
        let readers = fields.iter().map(|f| {
            let (ty, shape) = relation.column(f.name())?.ty.read();
            Ok(Reader::new(&ty, shape))
        });
        let readers = readers.collect::<Result<Vec<_>>>()?;

        let (mut db, _guard) = self.lane(relation, cancel)?;
        db.start_copy(&format!("COPY ({sql}) TO STDOUT (FORMAT binary)"))?;
        let mut rows = out.rows();
        let mut first = true;
        while let Some(mut row) = db.copied()? {
            if first {
                first = false;
                if row.len() < 19 || !row.starts_with(SIGNATURE) {
                    return Err(garbled());
                }
                // Today the header is a message of its own, which nothing promises.
                row = &row[19..];
                if row.is_empty() {
                    continue;
                }
            }
            if row == [0xff, 0xff] {
                continue; // the end is announced once more by the protocol
            }
            let mut values = Fields::new(row, columns)?;
            let mut bad = None;
            let (to, more) = rows.columns().split_at_mut(columns);
            for ((reader, to), field) in readers.iter().zip(to).zip(fields) {
                match values.next()? {
                    None => to.append_null(),
                    Some(value) => match reader.read(value, to) {
                        Ok(()) => {}
                        Err(Bad::Read(e)) => return Err(e),
                        Err(Bad::Value(why)) => {
                            bad = Some((field.name(), why));
                            break;
                        }
                    },
                }
            }
            let reject = match bad {
                Some((column, why)) => Some(Reject::new(why).column(column)),
                None => {
                    extra(more);
                    rows.missing().map(|i| Reject::missing(fields[i].name()))
                }
            };
            let Some(mut reject) = reject else {
                rows.end_row()?;
                continue;
            };
            if rows.keeps_rejected() {
                reject = reject.raw(raw::copied(relation, fields, row)?);
            }
            rows.reject_row(reject.of(relation.table.label()))?;
        }
        rows.finish()
    }

    /// A connection of its own that sees the same moment.
    fn lane(&self, relation: &Relation, cancel: &Cancel) -> Result<(Connection, HookGuard)> {
        let mut db = Connection::open(&self.settings, cancel)?;
        let guard = db.cut_on(cancel)?;
        db.batch(&format!(
            "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY; SET TRANSACTION SNAPSHOT {}",
            literal(&self.snapshot)
        ))?;
        // Names inside values, such as those of tables, are then always complete. A view may call
        // functions that need the path.
        if matches!(relation.kind, 'r' | 'p' | 'm') {
            db.batch("SET LOCAL search_path = ''")?;
        }
        Ok((db, guard))
    }
}

impl Snapshot for View {
    fn bounds(&self, stream: usize) -> Option<CursorBounds> {
        self.bounds.get(stream).cloned().flatten()
    }

    fn plan(&self, stream: usize, spec: &ReadSpec) -> Result<StreamPlan> {
        let relation = self.relation(stream)?;
        let columns = chosen(relation, &spec.columns)?;
        let field = |c: &&Column| Field::new(&c.name, c.read_type(), c.nullable);
        // Without all of its columns the key says nothing.
        let has = |k: &String| columns.iter().any(|c| c.name == *k);
        let whole = relation.primary_key.iter().all(has);
        Ok(StreamPlan {
            schema: Schema { fields: columns.iter().map(field).collect() },
            changes: false,
            key: if whole { relation.primary_key.clone() } else { vec![] },
            partitions: self.partitions(relation, spec)?,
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
        let columns = schema.fields().len();
        let relation = self.relation(stream)?;
        self.copy(relation, partition, (&schema, columns), out, cancel, |_| {})
    }

    /// The runner may still take long to commit. Do not keep the server from cleaning up until then.
    fn finish(&self) -> Result<ReadEnd> {
        self.db()?.batch("ROLLBACK")?;
        Ok(ReadEnd::default())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cuts_divide_all_tables_evenly() {
        let share = |sizes: &[u64], wanted| {
            let cuts = cuts(sizes, wanted);
            let edges: Vec<u64> = [0].into_iter().chain(cuts).chain([u64::MAX]).collect();
            let below = |cut: u64| sizes.iter().map(|s| (*s).min(cut)).sum::<u64>();
            edges.windows(2).map(|w| below(w[1]) - below(w[0])).collect::<Vec<_>>()
        };
        assert_eq!(share(&[1000], 4), [250; 4]);
        assert_eq!(share(&[500, 500], 4), [250; 4]);
        // One large and many small tables: the small ones share the first range.
        let shares = share(&[1000, 10, 10, 10, 10], 4);
        assert_eq!((shares.len(), shares.iter().sum::<u64>()), (4, 1040));
        assert!(shares.iter().all(|s| (250..=270).contains(s)), "{shares:?}");
        assert_eq!(share(&[], 4), [0]);
        assert_eq!(share(&[0], 4), [0]);
        assert_eq!(share(&[3], 4), [3]);
    }
}
