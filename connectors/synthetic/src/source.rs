//! The generating source. A read is a pure function of the settings, so a snapshot needs no
//! locking and partitions are just row ranges.
//!
//! Resume generates in batches: the first read makes rows `0..rows`, the next makes the next
//! `rows`, and so on, with sequence ids continuing. From the second batch on, `update_rate` and
//! `delete_rate` of the batch are instead updates to and deletes of earlier rows, regenerated
//! with the batch number as a generation salt so their values change. The position carries the
//! seed and a fingerprint of the columns and rates; a position made under other settings fails
//! as lost rather than quietly generating different data under the same ids.

use crate::config::{Column, Gen, SourceConfig, Value};
use crate::generate::{cursor_cmp, cursor_value, hash64, splitmix, value};
use elver_sdk::arrow::datatypes::SchemaRef;
use elver_sdk::lane::LaneWriter;
use elver_sdk::protocol::{
    lane_schema, ColumnType, CursorBounds, CursorValue, ErrorClass, OpenSpec, Partition, ReadEnd,
    ReadMode, ReadSpec, Schema, StreamId, StreamInfo, StreamPlan, Window,
};
use elver_sdk::rows::{Column as ArrowColumn, Rows};
use elver_sdk::{ByStream, Cancel, Error, Result, Snapshot, Source};
use serde_json::{json, Value as Json};
use std::cmp::Ordering;
use std::collections::BTreeMap;

pub struct SyntheticSource {
    configs: ByStream<SourceConfig>,
    named: Vec<StreamId>,
}

impl SyntheticSource {
    pub fn new(configs: ByStream<SourceConfig>, named: Vec<StreamId>) -> Self {
        Self { configs, named }
    }

    fn streams(&self) -> Vec<StreamId> {
        if self.named.is_empty() {
            vec![StreamId { namespace: None, name: "generated".into() }]
        } else {
            self.named.clone()
        }
    }
}

impl Source for SyntheticSource {
    fn check(&self, _cancel: &Cancel) -> Result<()> {
        Ok(())
    }

    fn discover(&self, _cancel: &Cancel) -> Result<Vec<StreamInfo>> {
        self.streams()
            .iter()
            .map(|id| {
                let cfg = self.configs.of(id)?;
                Ok(StreamInfo {
                    id: id.clone(),
                    schema: cfg.schema(),
                    primary_key: cfg.key.clone(),
                    est_rows: Some(cfg.rows),
                    est_bytes: None,
                    filter: None,
                })
            })
            .collect()
    }

    fn open(&self, spec: &OpenSpec, _cancel: &Cancel) -> Result<Box<dyn Snapshot>> {
        let resume = matches!(spec.mode, ReadMode::Resume { .. });
        let (position, max_rows) = match &spec.mode {
            ReadMode::Table => (None, None),
            ReadMode::Resume { position, max_rows } => (position.clone(), *max_rows),
        };
        let saved = position.as_ref().map(parse_position).transpose()?;
        let mut budget = max_rows.unwrap_or(u64::MAX);
        let mut plans = Vec::new();
        let mut positions = BTreeMap::new();
        let mut more = false;
        for open in &spec.streams {
            let cfg = self.configs.of(&open.stream)?.clone();
            if let Some(cursor) = &open.cursor {
                check_cursor(&cfg, cursor)?;
            }
            let stream = open.stream.name.clone();
            if resume {
                let state =
                    saved.as_ref().and_then(|p| p.get(&stream)).cloned().unwrap_or_default();
                if (state.next > 0 || state.generation > 0)
                    && (state.seed != cfg.seed || state.fingerprint != cfg.fingerprint())
                {
                    return Err(Error::new(
                        ErrorClass::PositionLost,
                        format!(
                            "stream {stream:?} was generated under a different seed, columns or \
                             change rates; start again without a position to regenerate"
                        ),
                    ));
                }
                let (changes, end, truncated) = batch(&cfg, &stream, &state, budget);
                budget -= changes.len() as u64;
                more |= truncated;
                positions.insert(stream.clone(), end);
                plans.push(Plan::Changes { cfg, stream, changes });
            } else {
                plans.push(Plan::Table { cfg, stream, cursor: open.cursor.clone() });
            }
        }
        let end_position = resume.then(|| {
            let streams: serde_json::Map<String, Json> = positions
                .iter()
                .map(|(name, p)| {
                    (
                        name.clone(),
                        json!({
                            "seed": p.seed, "fingerprint": p.fingerprint, "next": p.next,
                            "generation": p.generation, "offset": p.offset, "seq": p.seq,
                        }),
                    )
                })
                .collect();
            json!({"synthetic": 1, "streams": streams})
        });
        Ok(Box::new(SyntheticSnapshot { plans, position: end_position, more }))
    }
}

fn check_cursor(cfg: &SourceConfig, cursor: &str) -> Result<()> {
    let Some(i) = cfg.column(cursor) else {
        return Err(Error::config(format!("cursor column {cursor:?} is not one of the columns")));
    };
    match cfg.columns[i].ty {
        ColumnType::Int16
        | ColumnType::Int32
        | ColumnType::Int64
        | ColumnType::Decimal { .. }
        | ColumnType::NumericText
        | ColumnType::Date
        | ColumnType::Timestamp { .. }
        | ColumnType::Text => Ok(()),
        ref ty => Err(Error::config(format!(
            "column {cursor:?} of type {ty:?} cannot be a cursor; use a whole number, decimal, \
             date, timestamp or text column"
        ))),
    }
}

#[derive(Clone, Default, Debug)]
struct Position {
    seed: i64,
    fingerprint: String,
    next: u64,
    generation: u64,
    offset: u64,
    seq: u64,
}

fn parse_position(v: &Json) -> Result<BTreeMap<String, Position>> {
    let lost = |why: &str| {
        Error::new(ErrorClass::PositionLost, format!("not a synthetic position: {why}"))
    };
    if v.get("synthetic").and_then(Json::as_u64) != Some(1) {
        return Err(lost("no synthetic marker"));
    }
    let streams = v.get("streams").and_then(Json::as_object).ok_or_else(|| lost("no streams"))?;
    let mut out = BTreeMap::new();
    for (name, p) in streams {
        let get = |k: &str| p.get(k).and_then(Json::as_u64);
        out.insert(
            name.clone(),
            Position {
                seed: p.get("seed").and_then(Json::as_i64).ok_or_else(|| lost("no seed"))?,
                fingerprint: p
                    .get("fingerprint")
                    .and_then(Json::as_str)
                    .ok_or_else(|| lost("no fingerprint"))?
                    .to_string(),
                next: get("next").ok_or_else(|| lost("no next"))?,
                generation: get("generation").unwrap_or(0),
                offset: get("offset").unwrap_or(0),
                seq: get("seq").unwrap_or(0),
            },
        );
    }
    Ok(out)
}

/// One change of a resumed batch.
#[derive(Clone)]
struct Change {
    row: u64,
    generation: u64,
    deleted: bool,
    seq: u64,
}

/// How many of a batch are new rows; the rest are updates and deletes of earlier ones.
fn fresh_rows(cfg: &SourceConfig, generation: u64) -> u64 {
    if generation == 0 {
        return cfg.rows;
    }
    let updates = (cfg.rows as f64 * cfg.update_rate).round() as u64;
    let deletes = (cfg.rows as f64 * cfg.delete_rate).round() as u64;
    cfg.rows.saturating_sub(updates + deletes)
}

/// The batch a position asks for, cut to `budget` changes. The end position points into the
/// same batch when it was cut, so the rest follows on the next read and nothing is skipped or
/// repeated.
fn batch(
    cfg: &SourceConfig,
    stream: &str,
    state: &Position,
    budget: u64,
) -> (Vec<Change>, Position, bool) {
    let generation = state.generation;
    let mut changes: Vec<Change> = Vec::new();
    if generation == 0 {
        // The first batch is the table itself, as upserts.
        for row in 0..cfg.rows {
            changes.push(Change { row, generation: 0, deleted: false, seq: 0 });
        }
    } else {
        for i in 0..fresh_rows(cfg, generation) {
            changes.push(Change { row: state.next + i, generation: 0, deleted: false, seq: 0 });
        }
        // Updates and deletes pick earlier rows deterministically. A row picked twice keeps the
        // later change, which the sequence order settles.
        let pick = |salt: u64, i: u64| -> u64 {
            let z = hash64(stream.as_bytes(), cfg.seed as u64 ^ salt);
            splitmix(z ^ generation.wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ i) % state.next.max(1)
        };
        let updates = (cfg.rows as f64 * cfg.update_rate).round() as u64;
        let deletes = (cfg.rows as f64 * cfg.delete_rate).round() as u64;
        for i in 0..updates {
            changes.push(Change {
                row: pick(0x7570_6461_7465, i),
                generation,
                deleted: false,
                seq: 0,
            });
        }
        for i in 0..deletes {
            changes.push(Change {
                row: pick(0x6465_6c65_7465, i),
                generation,
                deleted: true,
                seq: 0,
            });
        }
    }
    for (i, change) in changes.iter_mut().enumerate() {
        change.seq = state.seq + i as u64 + 1;
    }
    let total = changes.len() as u64;
    let from = state.offset.min(total);
    let take = budget.min(total - from);
    let truncated = from + take < total;
    let slice = changes[from as usize..(from + take) as usize].to_vec();
    let end = if truncated {
        Position { offset: from + take, ..state.clone() }
    } else {
        Position {
            seed: cfg.seed,
            fingerprint: cfg.fingerprint(),
            next: state.next + fresh_rows(cfg, generation),
            generation: generation + 1,
            offset: 0,
            seq: state.seq + total,
        }
    };
    (slice, end, truncated)
}

enum Plan {
    Table { cfg: SourceConfig, stream: String, cursor: Option<String> },
    Changes { cfg: SourceConfig, stream: String, changes: Vec<Change> },
}

struct SyntheticSnapshot {
    plans: Vec<Plan>,
    position: Option<Json>,
    more: bool,
}

impl Snapshot for SyntheticSnapshot {
    fn bounds(&self, stream: usize) -> Option<CursorBounds> {
        let Plan::Table { cfg, stream: name, cursor: Some(cursor) } = self.plans.get(stream)?
        else {
            return None;
        };
        let index = cfg.column(cursor)?;
        Some(bounds(cfg, name, index))
    }

    fn plan(&self, stream: usize, spec: &ReadSpec) -> Result<StreamPlan> {
        let plan = self
            .plans
            .get(stream)
            .ok_or_else(|| Error::config(format!("stream {stream} was not opened")))?;
        match plan {
            Plan::Table { cfg, .. } => {
                let columns = project(cfg, spec)?;
                let schema = Schema {
                    fields: columns.iter().map(|&i| cfg.schema().fields[i].clone()).collect(),
                };
                let key =
                    if cfg.key.iter().all(|k| columns.iter().any(|&i| cfg.columns[i].name == *k)) {
                        cfg.key.clone()
                    } else {
                        Vec::new()
                    };
                let partitions = ranges(cfg.rows, spec.target_partitions)
                    .iter()
                    .enumerate()
                    .map(|(index, (start, end))| Partition {
                        index: index as u32,
                        descriptor: json!({"start": start, "end": end, "columns": columns,
                            "window": spec.window.as_ref().map(window_json)}),
                    })
                    .collect();
                Ok(StreamPlan { schema, changes: false, key, partitions })
            }
            Plan::Changes { cfg, changes, .. } => {
                if cfg.key.is_empty() {
                    return Err(Error::config(
                        "resume needs a key: set key to the column that identifies a row",
                    ));
                }
                let columns = project(cfg, spec)?;
                for key in &cfg.key {
                    if !columns.iter().any(|&i| &cfg.columns[i].name == key) {
                        return Err(Error::config(format!(
                            "resume needs key column {key:?} among the columns read"
                        )));
                    }
                }
                // The plan's schema is the stream's own; the lane adds the two change columns.
                let schema = Schema {
                    fields: columns.iter().map(|&i| cfg.schema().fields[i].clone()).collect(),
                };
                lane_schema(&schema, &cfg.key, true)?;
                let partitions = ranges(changes.len() as u64, spec.target_partitions)
                    .iter()
                    .enumerate()
                    .map(|(index, (start, end))| Partition {
                        index: index as u32,
                        descriptor: json!({"start": start, "end": end, "columns": columns}),
                    })
                    .collect();
                Ok(StreamPlan { schema, changes: true, key: cfg.key.clone(), partitions })
            }
        }
    }

    fn read(
        &self,
        stream: usize,
        partition: &Partition,
        _schema: SchemaRef,
        out: &mut LaneWriter,
        cancel: &Cancel,
    ) -> Result<()> {
        let plan = self
            .plans
            .get(stream)
            .ok_or_else(|| Error::config(format!("stream {stream} was not opened")))?;
        let descriptor = &partition.descriptor;
        let start = descriptor.get("start").and_then(Json::as_u64).unwrap_or(0);
        let end = descriptor.get("end").and_then(Json::as_u64).unwrap_or(0);
        let columns: Vec<usize> = descriptor
            .get("columns")
            .and_then(Json::as_array)
            .map(|a| a.iter().filter_map(|v| v.as_u64().map(|n| n as usize)).collect())
            .unwrap_or_default();
        match plan {
            Plan::Table { cfg, stream: name, .. } => {
                let window = descriptor.get("window").filter(|w| !w.is_null());
                let cursor = window
                    .and_then(|w| w.get("cursor"))
                    .and_then(Json::as_str)
                    .and_then(|cursor| cfg.column(cursor));
                let mut rows = out.rows().limits(16_384, 4 << 20);
                for row in start..end {
                    if row % 4096 == 0 {
                        cancel.check()?;
                    }
                    if let (Some(w), Some(index)) = (window, cursor) {
                        let cell = value(cfg, name, row, 0, index);
                        if !in_window(&cfg.columns[index], &cell, w) {
                            continue;
                        }
                    }
                    for (slot, &column) in columns.iter().enumerate() {
                        append(&mut rows, slot, &value(cfg, name, row, 0, column));
                    }
                    rows.end_row()?;
                }
                rows.finish()
            }
            Plan::Changes { cfg, stream: name, changes } => {
                let mut rows = out.rows().limits(16_384, 4 << 20);
                let key: Vec<usize> =
                    cfg.key.iter().map(|k| cfg.column(k).expect("key checked")).collect();
                for change in &changes[start as usize..end as usize] {
                    cancel.check()?;
                    for (slot, &column) in columns.iter().enumerate() {
                        let cell = if change.deleted && !key.contains(&column) {
                            Value::Null
                        } else {
                            value(cfg, name, change.row, change.generation, column)
                        };
                        append(&mut rows, slot, &cell);
                    }
                    append(&mut rows, columns.len(), &Value::Bool(change.deleted));
                    append(&mut rows, columns.len() + 1, &Value::Int(i128::from(change.seq)));
                    rows.end_row()?;
                }
                rows.finish()
            }
        }
    }

    fn finish(&self) -> Result<ReadEnd> {
        Ok(ReadEnd { position: self.position.clone(), more: self.more })
    }
}

fn project(cfg: &SourceConfig, spec: &ReadSpec) -> Result<Vec<usize>> {
    match &spec.columns {
        None => Ok((0..cfg.columns.len()).collect()),
        Some(names) => names
            .iter()
            .map(|name| {
                cfg.column(name)
                    .ok_or_else(|| Error::config(format!("column {name:?} is not generated")))
            })
            .collect(),
    }
}

/// Row ranges, as even as they can be, never empty unless there is nothing to read.
fn ranges(rows: u64, target: u32) -> Vec<(u64, u64)> {
    let parts = u64::from(target.max(1)).min(rows.max(1));
    (0..parts).map(|i| (rows * i / parts, rows * (i + 1) / parts)).collect()
}

fn window_json(w: &Window) -> Json {
    let bound = |b: &Option<elver_sdk::protocol::Bound>| {
        b.as_ref().map(|b| json!({"value": cursor_json(&b.value), "inclusive": b.inclusive}))
    };
    json!({"cursor": w.cursor, "lower": bound(&w.lower), "upper": bound(&w.upper),
           "include_nulls": w.include_nulls})
}

fn cursor_json(v: &CursorValue) -> Json {
    match v {
        CursorValue::Int(n) => json!({"int": n}),
        CursorValue::Decimal(s) => json!({"decimal": s}),
        CursorValue::Date(d) => json!({"date": d}),
        CursorValue::TimestampMicros { micros, utc } => json!({"ts": micros, "utc": utc}),
        CursorValue::Text(s) => json!({"text": s}),
    }
}

fn cursor_from_json(v: &Json) -> Option<CursorValue> {
    if let Some(n) = v.get("int").and_then(Json::as_i64) {
        Some(CursorValue::Int(n))
    } else if let Some(s) = v.get("decimal").and_then(Json::as_str) {
        Some(CursorValue::Decimal(s.into()))
    } else if let Some(d) = v.get("date").and_then(Json::as_i64) {
        Some(CursorValue::Date(d as i32))
    } else if let Some(m) = v.get("ts").and_then(Json::as_i64) {
        Some(CursorValue::TimestampMicros {
            micros: m,
            utc: v.get("utc").and_then(Json::as_bool).unwrap_or(false),
        })
    } else {
        v.get("text").and_then(Json::as_str).map(|s| CursorValue::Text(s.into()))
    }
}

fn in_window(col: &Column, cell: &Value, window: &Json) -> bool {
    if *cell == Value::Null {
        return window.get("include_nulls").and_then(Json::as_bool).unwrap_or(false);
    }
    let Some(value) = cursor_value(col, cell) else { return false };
    for (name, lower) in [("lower", true), ("upper", false)] {
        let Some(bound) = window.get(name).filter(|b| !b.is_null()) else { continue };
        let Some(bound_value) = bound.get("value").and_then(cursor_from_json) else {
            return false;
        };
        let inclusive = bound.get("inclusive").and_then(Json::as_bool).unwrap_or(false);
        let Some(ord) = cursor_cmp(&value, &bound_value) else { return false };
        let inside = match (lower, inclusive) {
            (true, true) => ord != Ordering::Less,
            (true, false) => ord == Ordering::Greater,
            (false, true) => ord != Ordering::Greater,
            (false, false) => ord == Ordering::Less,
        };
        if !inside {
            return false;
        }
    }
    true
}

/// Cursor bounds. A sequence is monotonic, so its bound is arithmetic; anything else is found by
/// generating the one column for every row, which costs a scan of `rows` values.
fn bounds(cfg: &SourceConfig, stream: &str, index: usize) -> CursorBounds {
    let col = &cfg.columns[index];
    let unique_key = cfg.key.len() == 1 && cfg.key[0] == col.name;
    if cfg.rows == 0 {
        return CursorBounds { max: None, unique: unique_key, has_nulls: false };
    }
    if col.null_rate == 0.0 {
        match &col.gen {
            Gen::Sequence { step, .. } => {
                let last = if *step > 0 { cfg.rows - 1 } else { 0 };
                let cell = value(cfg, stream, last, 0, index);
                return CursorBounds {
                    max: cursor_value(col, &cell),
                    unique: true,
                    has_nulls: false,
                };
            }
            Gen::Constant(v) => {
                return CursorBounds {
                    max: cursor_value(col, v),
                    unique: cfg.rows == 1,
                    has_nulls: *v == Value::Null,
                };
            }
            _ => {}
        }
    }
    let mut max: Option<CursorValue> = None;
    let mut has_nulls = false;
    for row in 0..cfg.rows {
        let cell = value(cfg, stream, row, 0, index);
        if cell == Value::Null {
            has_nulls = true;
            continue;
        }
        if let Some(v) = cursor_value(col, &cell) {
            if max.as_ref().is_none_or(|m| cursor_cmp(&v, m) == Some(Ordering::Greater)) {
                max = Some(v);
            }
        }
    }
    CursorBounds { max, unique: unique_key && !has_nulls, has_nulls }
}

fn append(rows: &mut Rows<'_>, slot: usize, value: &Value) {
    match (&mut rows.columns()[slot], value) {
        (ArrowColumn::Bool(b), Value::Bool(v)) => b.append_value(*v),
        (ArrowColumn::Int16(b), Value::Int(v)) => b.append_value(*v as i16),
        (ArrowColumn::Int32(b), Value::Int(v)) => b.append_value(*v as i32),
        (ArrowColumn::Int64(b), Value::Int(v)) => b.append_value(*v as i64),
        (ArrowColumn::Float32(b), Value::Float(v)) => b.append_value(*v as f32),
        (ArrowColumn::Float64(b), Value::Float(v)) => b.append_value(*v),
        (ArrowColumn::Decimal(b), Value::Decimal(v)) => b.append_value(*v),
        (ArrowColumn::Text(b), Value::Text(v)) => b.append_value(v),
        (ArrowColumn::Binary(b), Value::Binary(v)) => b.append_value(v),
        (ArrowColumn::Date(b), Value::Date(v)) => b.append_value(*v),
        (ArrowColumn::Time(b), Value::Time(v)) => b.append_value(*v),
        (ArrowColumn::Timestamp(b), Value::Timestamp(v)) => b.append_value(*v),
        (ArrowColumn::Uuid(b), Value::Uuid(v)) => {
            let _ = b.append_value(*v);
        }
        (column, Value::Null) => column.append_null(),
        // Generation and the schema agree by construction; a mismatch is a bug, and a null in a
        // required column is rejected loudly by the lane rather than silently wrong data.
        (column, _) => column.append_null(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::parse_source;
    use serde_json::json;

    #[test]
    fn batches_continue_ids_and_mix_changes() {
        let cfg =
            parse_source(&json!({"rows": 10, "update_rate": 0.2, "delete_rate": 0.1})).unwrap();
        let (first, pos, more) = batch(&cfg, "generated", &Position::default(), u64::MAX);
        assert_eq!(first.len(), 10);
        assert!(!more);
        assert_eq!((pos.next, pos.generation), (10, 1));
        let (second, pos2, _) = batch(&cfg, "generated", &pos, u64::MAX);
        assert_eq!(second.len(), 10);
        assert_eq!(second.iter().filter(|c| c.deleted).count(), 1);
        assert_eq!(second.iter().filter(|c| c.generation > 0 && !c.deleted).count(), 2);
        assert_eq!(second.iter().filter(|c| c.generation == 0).count(), 7);
        assert!(second.iter().filter(|c| c.generation > 0).all(|c| c.row < 10));
        assert_eq!(pos2.next, 17);
        assert!(second.windows(2).all(|w| w[0].seq < w[1].seq));
    }

    #[test]
    fn a_cut_batch_continues_where_it_stopped() {
        let cfg = parse_source(&json!({"rows": 10})).unwrap();
        let (a, pos, more) = batch(&cfg, "generated", &Position::default(), 4);
        assert!(more);
        assert_eq!(a.len(), 4);
        let (b, pos, more) = batch(&cfg, "generated", &pos, 4);
        assert!(more);
        let (c, pos, more) = batch(&cfg, "generated", &pos, 4);
        assert!(!more);
        let rows: Vec<_> = a.iter().chain(&b).chain(&c).map(|c| c.row).collect();
        assert_eq!(rows, (0..10).collect::<Vec<_>>());
        assert_eq!(pos.next, 10);
    }

    #[test]
    fn sequence_bounds_are_analytic() {
        let cfg = parse_source(&json!({"rows": 5})).unwrap();
        let b = bounds(&cfg, "generated", 0);
        assert_eq!(b.max, Some(CursorValue::Int(5)));
        assert!(b.unique && !b.has_nulls);
    }

    #[test]
    fn ranges_cover_without_overlap() {
        assert_eq!(ranges(10, 3), vec![(0, 3), (3, 6), (6, 10)]);
        assert_eq!(ranges(0, 4), vec![(0, 0)]);
        assert_eq!(ranges(2, 8), vec![(0, 1), (1, 2)]);
    }
}

#[cfg(test)]
mod more_tests {
    use super::*;
    use crate::config::parse_source;
    use serde_json::json;

    #[test]
    fn bounds_for_constant_and_empty() {
        let cfg = parse_source(&json!({"rows": 10, "columns": [
            {"name": "id", "type": "int", "generate": {"constant": 7}}
        ]}))
        .unwrap();
        let b = bounds(&cfg, "s", 0);
        assert_eq!(b.max, Some(CursorValue::Int(7)));
        assert!(!b.unique);
        let empty = parse_source(&json!({"rows": 0})).unwrap();
        let b = bounds(&empty, "s", 0);
        assert_eq!(b.max, None);
        let descending = parse_source(&json!({"rows": 5, "columns": [
            {"name": "id", "type": "int", "generate": {"sequence": {"start": 50, "step": -10}}}
        ]}))
        .unwrap();
        assert_eq!(bounds(&descending, "s", 0).max, Some(CursorValue::Int(50)));
    }

    #[test]
    fn cursor_column_is_checked() {
        let cfg = parse_source(&json!({"columns": [
            {"name": "f", "type": "float"}, {"name": "id", "type": "int"}
        ]}))
        .unwrap();
        assert!(check_cursor(&cfg, "id").is_ok());
        assert!(check_cursor(&cfg, "f").is_err());
        assert!(check_cursor(&cfg, "nope").is_err());
    }

    #[test]
    fn windows_compare_every_cursor_type() {
        let cfg = parse_source(&json!({"columns": [
            {"name": "m", "type": "decimal(9,2)"},
            {"name": "d", "type": "date"},
            {"name": "s", "type": "text", "null_rate": 1.0}
        ]}))
        .unwrap();
        let window = |cursor: &str, lower: Json, include_nulls: bool| {
            json!({"cursor": cursor, "lower": {"value": lower, "inclusive": true},
                   "upper": null, "include_nulls": include_nulls})
        };
        assert!(in_window(
            &cfg.columns[0],
            &Value::Decimal(150),
            &window("m", json!({"decimal": "1.50"}), false)
        ));
        assert!(!in_window(
            &cfg.columns[0],
            &Value::Decimal(149),
            &window("m", json!({"decimal": "1.50"}), false)
        ));
        assert!(in_window(
            &cfg.columns[1],
            &Value::Date(10),
            &window("d", json!({"date": 10}), false)
        ));
        assert!(in_window(&cfg.columns[2], &Value::Null, &window("s", json!({"text": "a"}), true)));
        assert!(!in_window(
            &cfg.columns[2],
            &Value::Null,
            &window("s", json!({"text": "a"}), false)
        ));
    }

    #[test]
    fn bad_positions_are_lost() {
        assert_eq!(parse_position(&json!({})).unwrap_err().class, ErrorClass::PositionLost);
        assert!(parse_position(&json!({"synthetic": 1})).is_err());
        assert!(parse_position(&json!({"synthetic": 1, "streams": {"a": {}}})).is_err());
        let ok = parse_position(&json!({"synthetic": 1, "streams": {
            "a": {"seed": 1, "fingerprint": "x", "next": 5}
        }}))
        .unwrap();
        assert_eq!(ok["a"].next, 5);
    }
}
