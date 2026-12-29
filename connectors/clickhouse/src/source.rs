//! The source: whole tables and cursor windows. A MergeTree table is read as the set of parts it
//! had when the read opened: parts never change, so naming them is a snapshot. A query keeps the
//! parts it started with, so only a part that was merged or changed before that is lost; then the
//! read fails as transient and the runner tries again, rather than mixing views.
//!
//! Engines that combine rows when they merge, such as ReplacingMergeTree, need `FINAL`, which looks
//! at all parts together. They, other engines and views are read in one query each, as they are at
//! that moment.

use crate::catalog::{self, Relation};
use crate::client::{literal, quote, sql, Client};
use crate::settings::Settings;
use crate::types::{self, Column};
use elver_sdk::arrow::ipc::reader::StreamReader;
use elver_sdk::protocol::{
    Bound, ColumnType as T, CursorBounds, CursorValue, OpenSpec, Partition, ReadMode, ReadSpec,
    Resume, Schema, StreamId, StreamInfo, StreamPlan,
};
use elver_sdk::sql::{condition, Cursor, Where};
use elver_sdk::{ByStream, Cancel, Error, ErrorClass, LaneWriter, Result, Snapshot, Source};
use serde_json::json;
use std::collections::HashSet;

pub const NO_RESUME: &str =
    "ClickHouse keeps no change log for a table; read with a cursor or in full";

/// About how many rows one partition of a read holds at least.
const PART_ROWS: u64 = 100_000;

pub struct ClickhouseSource {
    pub settings: Settings,
    pub filters: ByStream<Option<Where>>,
}

impl ClickhouseSource {
    fn database(&self, stream: &StreamId) -> String {
        stream.namespace.clone().unwrap_or_else(|| self.settings.database().into())
    }

    fn relation(
        &self,
        client: &mut Client,
        cancel: &Cancel,
        stream: &StreamId,
    ) -> Result<Relation> {
        let database = self.database(stream);
        catalog::relation(client, cancel, &database, &stream.name)?.ok_or_else(|| {
            Error::new(
                ErrorClass::Schema,
                format!("table {database}.{} does not exist", stream.name),
            )
        })
    }
}

impl Source for ClickhouseSource {
    fn check(&self, cancel: &Cancel) -> Result<()> {
        Client::new(self.settings.clone()).check(cancel)
    }

    fn discover(&self, cancel: &Cancel) -> Result<Vec<StreamInfo>> {
        let mut client = Client::new(self.settings.clone());
        let named = self.settings.named_database().then(|| self.settings.database());
        let mut out = vec![];
        for (database, name) in catalog::list(&mut client, cancel, named)? {
            let Some(relation) = catalog::relation(&mut client, cancel, &database, &name)? else {
                continue;
            };
            let namespace = (database != self.settings.database()).then(|| database.clone());
            let id = StreamId { namespace, name: name.clone() };
            let filter = match self.filters.of(&id)? {
                Some(filter) => {
                    let checked = check_filter(&mut client, cancel, &relation, filter);
                    Some(filter.told(checked)?)
                }
                None => None,
            };
            out.push(StreamInfo {
                id,
                schema: Schema { fields: relation.readable().map(|c| c.field.clone()).collect() },
                primary_key: unique_key(&relation),
                est_rows: relation.est_rows,
                est_bytes: relation.est_bytes,
                filter,
                resume: Resume::default(),
                loses: None,
            });
        }
        Ok(out)
    }

    fn open(&self, spec: &OpenSpec, cancel: &Cancel) -> Result<Box<dyn Snapshot>> {
        if matches!(spec.mode, ReadMode::Resume { .. }) {
            return Err(Error::config(format!(
                "cannot continue from a saved position: {NO_RESUME}"
            )));
        }
        let mut client = Client::new(self.settings.clone());
        let mut streams = vec![];
        for open in &spec.streams {
            let relation = self.relation(&mut client, cancel, &open.stream)?;
            let filter = self.filters.of(&open.stream)?.clone();
            if let Some(filter) = &filter {
                check_filter(&mut client, cancel, &relation, filter)?;
            }
            let bounds = match &open.cursor {
                Some(cursor) => {
                    Some(bounds(&mut client, cancel, &relation, filter.as_ref(), cursor)?)
                }
                None => None,
            };
            let parts = if relation.is_merge_tree() && !relation.is_folding() {
                let database = relation.table.namespace.as_deref().unwrap_or_default();
                Some(catalog::parts(&mut client, cancel, database, &relation.table.name)?)
            } else {
                None
            };
            streams.push(Stream { relation, filter, bounds, parts });
        }
        Ok(Box::new(Snapshot_ { settings: self.settings.clone(), streams }))
    }
}

struct Stream {
    relation: Relation,
    filter: Option<Where>,
    bounds: Option<CursorBounds>,
    /// The parts of the snapshot, for a table that can be read part by part.
    parts: Option<Vec<(String, u64)>>,
}

struct Snapshot_ {
    settings: Settings,
    streams: Vec<Stream>,
}

impl Snapshot for Snapshot_ {
    fn bounds(&self, stream: usize) -> Option<CursorBounds> {
        self.streams[stream].bounds.clone()
    }

    fn plan(&self, stream: usize, spec: &ReadSpec) -> Result<StreamPlan> {
        let stream = &self.streams[stream];
        let columns = chosen(&stream.relation, &spec.columns)?;
        let schema = Schema { fields: columns.iter().map(|c| c.field.clone()).collect() };
        let window = match &spec.window {
            Some(window) => {
                let column = stream.relation.column(&window.cursor)?;
                let name = quote(&window.cursor);
                let value = |bound: &Bound| bound_sql(column, bound).map(Some);
                condition(window, &name, &name, value)?
            }
            None => "1 = 1".into(),
        };
        let condition = Where::and(stream.filter.as_ref(), &window);
        let names: Vec<&str> = columns.iter().map(|c| c.field.name.as_str()).collect();
        let partitions = match &stream.parts {
            None => vec![Partition {
                index: 0,
                descriptor: json!({ "condition": condition, "columns": names }),
            }],
            Some(parts) => split(parts, spec.target_partitions.max(1))
                .into_iter()
                .enumerate()
                .map(|(index, units)| Partition {
                    index: index as u32,
                    descriptor: json!({
                        "condition": condition,
                        "columns": names,
                        "units": units.iter().map(|(part, range)| match range {
                            Some((from, to)) => json!({ "part": part, "from": from, "to": to }),
                            None => json!({ "part": part }),
                        }).collect::<Vec<_>>(),
                    }),
                })
                .collect(),
        };
        Ok(StreamPlan { schema, changes: false, key: vec![], partitions })
    }

    fn read(
        &self,
        stream: usize,
        partition: &Partition,
        _schema: elver_sdk::arrow::datatypes::SchemaRef,
        out: &mut LaneWriter,
        cancel: &Cancel,
    ) -> Result<()> {
        let stream = &self.streams[stream];
        let descriptor = &partition.descriptor;
        let names: Vec<String> = descriptor["columns"]
            .as_array()
            .map(|all| all.iter().filter_map(|n| n.as_str().map(String::from)).collect())
            .unwrap_or_default();
        let columns: Vec<Column> = names
            .iter()
            .map(|name| stream.relation.column(name).cloned())
            .collect::<Result<_>>()?;
        let schema = Schema { fields: columns.iter().map(|c| c.field.clone()).collect() };
        let condition = descriptor["condition"].as_str().unwrap_or("1 = 1");
        let units = descriptor["units"].as_array().cloned().unwrap_or_default();
        let exprs = columns.iter().map(|c| c.expr()).collect::<Vec<_>>().join(", ");
        let mut statement =
            format!("SELECT {exprs} FROM {} WHERE {condition}", stream.relation.from());
        let mut parts = vec![];
        if stream.parts.is_some() {
            let (mut whole, mut any) = (vec![], vec![]);
            for unit in &units {
                let part = unit["part"].as_str().unwrap_or_default();
                parts.push(part);
                match (unit["from"].as_u64(), unit["to"].as_u64()) {
                    (Some(from), Some(to)) => any.push(format!(
                        "(_part = {} AND _part_offset >= {from} AND _part_offset < {to})",
                        literal(part)
                    )),
                    _ => whole.push(literal(part)),
                }
            }
            if !whole.is_empty() {
                any.push(format!("_part IN ({})", whole.join(", ")));
            }
            let of = if any.is_empty() { "1 = 0".into() } else { any.join(" OR ") };
            statement.push_str(&format!(" AND ({of})"));
        }
        let mut client = Client::new(self.settings.clone());
        client.select_arrow(cancel, &statement, |body| {
            // Returns once the query runs, and with it the parts are fixed.
            let reader = StreamReader::try_new(body, None).map_err(|e| interrupted(cancel, e))?;
            self.still_there(cancel, &stream.relation, &parts)?;
            for batch in reader {
                cancel.check()?;
                let batch = batch.map_err(|e| interrupted(cancel, e))?;
                types::send(batch, &columns, &schema, out)?;
            }
            Ok(())
        })
    }
}

impl Snapshot_ {
    /// Parts that are active now were so when the query started, as none ever comes back.
    fn still_there(&self, cancel: &Cancel, relation: &Relation, parts: &[&str]) -> Result<()> {
        if parts.is_empty() {
            return Ok(());
        }
        let database = relation.table.namespace.as_deref().unwrap_or_default();
        let mut client = Client::new(self.settings.clone());
        let now = catalog::parts(&mut client, cancel, database, &relation.table.name)?;
        let active: HashSet<&str> = now.iter().map(|(part, _)| part.as_str()).collect();
        if parts.iter().all(|part| active.contains(part)) {
            return Ok(());
        }
        Err(Error::new(
            ErrorClass::Transient,
            format!(
                "table {} changed while it was being read; reading it again gives one view",
                relation.table.label()
            ),
        ))
    }
}

/// A failure part-way through an Arrow stream: the server stopped the query, or the
/// table changed under it. Either way a fresh read may succeed.
fn interrupted(cancel: &Cancel, e: elver_sdk::arrow::error::ArrowError) -> Error {
    if cancel.is_set() {
        return Error::cancelled();
    }
    Error::new(
        ErrorClass::Transient,
        format!("the read was interrupted ({e}); reading again may succeed"),
    )
}

fn chosen(relation: &Relation, names: &Option<Vec<String>>) -> Result<Vec<Column>> {
    match names {
        None => Ok(relation.readable().cloned().collect()),
        Some(names) => names.iter().map(|name| relation.column(name).cloned()).collect(),
    }
}

/// EXPLAIN runs nothing but still resolves every name, which is what checking a
/// `where` needs.
fn check_filter(
    client: &mut Client,
    cancel: &Cancel,
    relation: &Relation,
    filter: &Where,
) -> Result<()> {
    let table = sql(&relation.table);
    filter.check(&table, |sql| client.query(cancel, &format!("EXPLAIN {sql}")).map(|_| ()))
}

fn bound_sql(column: &Column, bound: &Bound) -> Result<String> {
    let wrong = || {
        Error::config(format!(
            "cursor {:?} cannot be compared with {:?}",
            column.field.name, bound.value
        ))
    };
    Ok(match (&column.field.ty, &bound.value) {
        (T::Int16 | T::Int32 | T::Int64, CursorValue::Int(v)) => v.to_string(),
        (T::Decimal { .. } | T::NumericText, CursorValue::Decimal(v)) => {
            format!("CAST({} AS {})", literal(v), column.base)
        }
        (T::Date, CursorValue::Date(days)) => format!("CAST({days} AS Date32)"),
        (T::Timestamp { .. }, CursorValue::TimestampMicros { micros, .. }) => {
            format!("fromUnixTimestamp64Micro({micros})")
        }
        (T::Text, CursorValue::Text(v)) => literal(v),
        _ => return Err(wrong()),
    })
}

fn bounds(
    client: &mut Client,
    cancel: &Cancel,
    relation: &Relation,
    filter: Option<&Where>,
    cursor: &str,
) -> Result<CursorBounds> {
    let column = relation.column(cursor)?;
    // Numbers in text would be compared letter by letter.
    let number = column.field.ty != T::NumericText || column.base != "String";
    let kind = Cursor::of(&column.field.ty)
        .filter(|_| number)
        .ok_or_else(|| Cursor::refused(cursor, &column.named))?;
    let name = quote(cursor);
    let highest = match &column.field.ty {
        T::Date => format!("toInt32(max({name}))"),
        T::Timestamp { .. } => {
            let expr = column.expr().rsplit_once(" AS ").map(|(e, _)| e.to_string());
            format!("toUnixTimestamp64Micro(max({}))", expr.unwrap_or(name.clone()))
        }
        T::Decimal { .. } | T::NumericText => format!("toString(max({name}))"),
        _ => format!("max({name})"),
    };
    let nulls = if column.field.nullable { format!("countIf({name} IS NULL)") } else { "0".into() };
    let condition = Where::and(filter, "1 = 1");
    let statement =
        format!("SELECT {highest}, {nulls}, count() FROM {} WHERE {condition}", relation.from());
    let rows = client.query(cancel, &statement)?;
    let cell = |i: usize| rows.first().and_then(|r| r.get(i)).cloned().flatten();
    let rows = cell(2).and_then(|v| v.parse::<u64>().ok()).unwrap_or(0);
    let has_nulls = cell(1).and_then(|v| v.parse::<u64>().ok()).unwrap_or(0) > 0;
    let max = match (rows, cell(0)) {
        (0, _) | (_, None) => None,
        (_, Some(text)) => Some(kind.value(text)?),
    };
    Ok(CursorBounds { max, unique: false, has_nulls })
}

/// A part and which of its rows, or all.
type Unit = (String, Option<(u64, u64)>);

/// Parts in at most `target` partitions of similar size, cut by row offset where a part is large.
/// An empty table still gets one partition.
fn split(parts: &[(String, u64)], target: u32) -> Vec<Vec<Unit>> {
    let total: u64 = parts.iter().map(|(_, rows)| rows).sum();
    let each = total.div_ceil(u64::from(target.max(1))).max(PART_ROWS);
    let mut groups: Vec<Vec<Unit>> = vec![vec![]];
    let mut room = each;
    for (part, rows) in parts {
        let mut from = 0;
        while from < *rows {
            if room == 0 {
                groups.push(vec![]);
                room = each;
            }
            let to = (from + room).min(*rows);
            let range = (from > 0 || to < *rows).then_some((from, to));
            groups.last_mut().expect("never empty").push((part.clone(), range));
            room -= to - from;
            from = to;
        }
    }
    groups
}

/// The sorting key as column names, where the engine keeps one row for each, which `FINAL` shows.
/// In other tables it orders rows without making them unique, so there it is no key.
fn unique_key(relation: &Relation) -> Vec<String> {
    if !relation.engine.contains("ReplacingMergeTree") {
        return vec![];
    }
    // As ClickHouse prints it, if it is nothing but columns.
    let bare = |name: &str| name.trim().trim_matches('`').to_string();
    let key = relation.sorting_key.trim_start_matches('(').trim_end_matches(')');
    let key: Vec<String> = key.split(',').map(bare).collect();
    match key.iter().all(|name| relation.column(name).is_ok()) {
        true => key,
        false => vec![],
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parts_split_into_balanced_partitions() {
        let parts = vec![("a".into(), 250_000), ("b".into(), 10), ("c".into(), 0)];
        let groups = split(&parts, 2);
        assert_eq!(
            groups,
            [
                vec![("a".to_string(), Some((0, 125_005)))],
                vec![("a".into(), Some((125_005, 250_000))), ("b".into(), None)]
            ]
        );
        assert_eq!(split(&[], 4), [vec![]]);
        assert_eq!(split(&[("a".into(), 5)], 8).len(), 1);
    }
}
