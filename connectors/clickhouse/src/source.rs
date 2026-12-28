//! The source: whole tables and cursor windows. A MergeTree table is read as the set
//! of parts it had when the read opened — parts are immutable, so naming them is a
//! snapshot. If a merge, mutation or delete takes one of those parts away mid-read,
//! the read fails as transient and the runner tries again, rather than mixing views.
//! Other engines and views are read in one query each, as they are at that moment.

use crate::catalog::{self, Relation};
use crate::client::{literal, Client};
use crate::settings::Settings;
use crate::types::{self, Column};
use elver_sdk::arrow::ipc::reader::StreamReader;
use elver_sdk::protocol::{
    Bound, ColumnType as T, CursorBounds, CursorValue, OpenSpec, Partition, ReadMode, ReadSpec,
    Schema, StreamId, StreamInfo, StreamPlan,
};
use elver_sdk::sql::{condition, quote, Cursor, Where};
use elver_sdk::{ByStream, Cancel, Error, ErrorClass, LaneWriter, Result, Snapshot, Source};
use serde_json::json;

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
                schema: relation.schema(),
                // The sorting key orders rows; it does not make them unique,
                // which is why cursor bounds never claim uniqueness.
                primary_key: sorting_columns(&relation),
                est_rows: relation.est_rows,
                est_bytes: relation.est_bytes,
                filter,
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
            let parts = if relation.is_merge_tree() {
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
    /// The parts of the snapshot, for a MergeTree table.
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
                let compared = compared(column);
                let value = |bound: &Bound| bound_sql(column, bound).map(Some);
                condition(window, &quote(&window.cursor), &compared, value)?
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
                        "snapshot": true,
                        "condition": condition,
                        "columns": names,
                        "units": units.iter().map(|(part, from, to)| {
                            json!({ "part": part, "from": from, "to": to })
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
        let mut client = Client::new(self.settings.clone());
        if stream.parts.is_some() {
            self.still_there(&mut client, cancel, stream)?;
        }
        let exprs = columns.iter().map(|c| c.expr()).collect::<Vec<_>>().join(", ");
        let mut sql =
            format!("SELECT {exprs} FROM {} WHERE {condition}", stream.relation.table.sql());
        if descriptor["snapshot"].as_bool() == Some(true) && units.is_empty() {
            sql.push_str(" AND 1 = 0");
        }
        if !units.is_empty() {
            let of = units
                .iter()
                .map(|unit| {
                    let part = literal(unit["part"].as_str().unwrap_or_default());
                    let from = unit["from"].as_u64().unwrap_or(0);
                    let to = unit["to"].as_u64().unwrap_or(0);
                    format!("(_part = {part} AND _part_offset >= {from} AND _part_offset < {to})")
                })
                .collect::<Vec<_>>()
                .join(" OR ");
            sql.push_str(&format!(" AND ({of})"));
        }
        let read = client.select_arrow(cancel, &sql, |body| {
            let reader = StreamReader::try_new(body, None).map_err(|e| interrupted(cancel, e))?;
            for batch in reader {
                cancel.check()?;
                let batch = batch.map_err(|e| interrupted(cancel, e))?;
                types::send(batch, &columns, &schema, out)?;
            }
            Ok(())
        });
        read?;
        if stream.parts.is_some() {
            self.still_there(&mut client, cancel, stream)?;
        }
        Ok(())
    }
}

impl Snapshot_ {
    /// The snapshot's parts must all still be active, or the view may have changed.
    fn still_there(&self, client: &mut Client, cancel: &Cancel, stream: &Stream) -> Result<()> {
        let Some(parts) = &stream.parts else { return Ok(()) };
        let database = stream.relation.table.namespace.as_deref().unwrap_or_default();
        let now = catalog::parts(client, cancel, database, &stream.relation.table.name)?;
        let active: std::collections::HashSet<&str> =
            now.iter().map(|(part, _)| part.as_str()).collect();
        if parts.iter().all(|(part, _)| active.contains(part.as_str())) {
            return Ok(());
        }
        Err(Error::new(
            ErrorClass::Transient,
            format!(
                "table {} changed while it was being read; reading it again gives one view",
                stream.relation.table.label()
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
        None => Ok(relation.columns.clone()),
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
    let table = relation.table.sql();
    filter.check(&table, |sql| client.query(cancel, &format!("EXPLAIN {sql}")).map(|_| ()))
}

/// The expression a cursor column is compared as: the column itself, in its own type.
fn compared(column: &Column) -> String {
    quote(&column.field.name)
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
    let kind =
        Cursor::of(&column.field.ty).ok_or_else(|| Cursor::refused(cursor, &column.named))?;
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
    let sql = format!(
        "SELECT {highest}, {nulls}, count() FROM {} WHERE {condition}",
        relation.table.sql()
    );
    let rows = client.query(cancel, &sql)?;
    let cell = |i: usize| rows.first().and_then(|r| r.get(i)).cloned().flatten();
    let rows = cell(2).and_then(|v| v.parse::<u64>().ok()).unwrap_or(0);
    let has_nulls = cell(1).and_then(|v| v.parse::<u64>().ok()).unwrap_or(0) > 0;
    let max = match (rows, cell(0)) {
        (0, _) | (_, None) => None,
        (_, Some(text)) => Some(kind.value(text)?),
    };
    Ok(CursorBounds { max, unique: false, has_nulls })
}

/// Parts, split by row offset where one is large, grouped into about `target`
/// partitions of similar size. An empty table still gets one partition.
fn split(parts: &[(String, u64)], target: u32) -> Vec<Vec<(String, u64, u64)>> {
    let mut units: Vec<(String, u64, u64)> = vec![];
    for (part, rows) in parts {
        let mut from = 0;
        while from < *rows {
            let to = (from + PART_ROWS).min(*rows);
            units.push((part.clone(), from, to));
            from = to;
        }
        if *rows == 0 {
            units.push((part.clone(), 0, 0));
        }
    }
    if units.is_empty() {
        return vec![vec![]];
    }
    let total: u64 = units.iter().map(|(_, from, to)| to - from).sum();
    let wanted = (target as u64).min(units.len() as u64).max(1);
    let each = total.div_ceil(wanted).max(1);
    let mut groups: Vec<Vec<(String, u64, u64)>> = vec![];
    let mut group = vec![];
    let mut held = 0u64;
    for unit in units {
        held += unit.2 - unit.1;
        group.push(unit);
        if held >= each && (groups.len() as u64) < wanted - 1 {
            groups.push(std::mem::take(&mut group));
            held = 0;
        }
    }
    if !group.is_empty() {
        groups.push(group);
    }
    groups
}

/// The sorting key as column names, when it is nothing but columns.
fn sorting_columns(relation: &Relation) -> Vec<String> {
    let mut out = vec![];
    let key = relation
        .sorting_key
        .trim()
        .strip_prefix('(')
        .and_then(|k| k.strip_suffix(')'))
        .unwrap_or(&relation.sorting_key);
    for part in key.split(',') {
        let name = part.trim().trim_matches('"').trim_matches('`');
        if relation.columns.iter().all(|c| c.field.name != name) {
            return vec![];
        }
        out.push(name.to_string());
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parts_split_into_balanced_partitions() {
        let parts = vec![("a".into(), 250_000), ("b".into(), 10)];
        let groups = split(&parts, 2);
        assert_eq!(groups.len(), 2);
        let rows: u64 = groups.iter().flatten().map(|(_, f, t)| t - f).sum();
        assert_eq!(rows, 250_010);
        assert_eq!(split(&[], 4), vec![Vec::<(String, u64, u64)>::new()]);
        assert_eq!(split(&[("a".into(), 5)], 8).len(), 1);
    }
}
