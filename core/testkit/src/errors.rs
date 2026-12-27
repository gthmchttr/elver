//! Bad rows: what a source kept of them, and a load that commits some next to the data.

use crate::data::{Cell, Row, TableDef};
use crate::peer::{Capture, Feed};
use crate::{lock, unexpected};
use elver_protocol::{client::Client, *};
use serde_json::json;
use std::path::Path;

/// One bad row as a source describes it.
#[derive(Debug, Clone, PartialEq)]
pub struct Kept {
    pub source: Option<String>,
    pub line: Option<i64>,
    pub column: Option<String>,
    pub reason: String,
    pub raw: Option<String>,
    /// What comes before the first row of its file.
    pub header: Option<String>,
}

/// The rejected rows of the first stream, which must have been planned with `keep_rejected`.
pub fn kept(source: &Client, lanes: &Path) -> Result<Vec<Kept>> {
    let lane = LaneSpec::new(lanes, "kept")?;
    let capture = Capture::bind(&lane)?;
    let run_id = "testkit".to_string();
    let waiting = source.send(Request::ReadRejected { stream: 0, lane: lane.clone(), run_id })?;
    let rows = capture.accept(|| None).and_then(|s| capture.read(s, &errors_schema()));
    waiting.wait()?;
    std::fs::remove_file(&lane.path)?;
    let schema = errors_schema();
    let kept = |row: Row| {
        let at = |name: &str| {
            let at = schema.fields.iter().position(|f| f.name == name);
            row[at.expect("a column for rejected rows")].clone()
        };
        let text = |name| match at(name) {
            Cell::Text(t) => Some(t),
            _ => None,
        };
        let line = if let Cell::Int(n) = at("line") { Some(n) } else { None };
        let reason = text("reason").unwrap_or_default();
        let (source, column) = (text("source"), text("column_name"));
        let (raw, header) = (text("raw"), text("header"));
        Kept { source, line, column, reason, raw, header }
    };
    Ok(rows?.into_iter().map(kept).collect())
}

/// Saves one bad row in the way of a run whose data goes elsewhere, and returns it. Its contents
/// look like numbers and dates, but are texts.
pub fn keep(sink: &Client, lanes: &Path, stream: &str) -> Result<Row> {
    lock(sink, &[StreamId { namespace: None, name: stream.into() }], "r")?;
    let load = StreamLoad {
        schema: errors_schema(),
        mode: WriteMode::Replace,
        key: vec![],
        changes: false,
        dedup_cursor: None,
        alter: vec![],
        errors: true,
        chunks: false,
    };
    sink.call(Request::Prepare { streams: vec![load] })?;
    let cell = |field: &Field| match (&field.name[..], &field.ty) {
        (_, ColumnType::Int64) => Cell::Int(3),
        (_, ColumnType::Timestamp { .. }) => Cell::Int(1_700_000_000_000_000),
        ("column_name", _) => Cell::Null,
        ("raw", _) => Cell::text("007"),
        ("header", _) => Cell::text("2024-01-01\n"),
        _ => Cell::text("0123"),
    };
    let row: Row = errors_schema().fields.iter().map(cell).collect();
    let lane = LaneSpec::new(lanes, "keep")?;
    sink.call(Request::BindLane { lane: lane.clone() })?;
    let slot = Slot { chunk: 0, stream: 0, partition: 0 };
    let waiting = sink.send(Request::WriteLane { lane: lane.clone(), slot })?;
    let mut feed = Feed::connect(&lane, &errors_schema())?;
    feed.send(std::slice::from_ref(&row))?;
    feed.finish()?;
    waiting.wait()?;
    let _ = std::fs::remove_file(&lane.path);
    let streams = vec![StreamCommit { staged_rows: 1, state: json!({}) }];
    sink.call(Request::Commit(CommitSpec { chunk: 0, last: true, streams }))?;
    Ok(row)
}

/// Rows for one table, with bad rows for another that commit in the same step.
pub struct Both<'a> {
    pub table: &'a TableDef,
    pub mode: WriteMode,
    pub rows: &'a [Row],
    pub errors: &'a str,
    pub errors_mode: WriteMode,
    /// The ids of bad rows.
    pub bad: &'a [&'a str],
}

impl Both<'_> {
    /// Everything up to the commit, in the order of the real runner. The bad rows come while the
    /// others may already be in a transaction.
    pub fn stage(&self, sink: &Client, lanes: &Path, run_id: &str) -> Result<CommitSpec> {
        let id = |name: &str| StreamId { namespace: None, name: name.into() };
        let targets = lock(sink, &[id(&self.table.name), id(self.errors)], run_id)?;
        let load = |i: usize, schema: &Schema, mode, key: Vec<String>| -> Result<StreamLoad> {
            let mut alter = match &targets[i].schema {
                Some(now) => schema.changes_for(now)?,
                None => vec![],
            };
            if mode != WriteMode::Replace {
                alter.retain(|c| !matches!(c, SchemaChange::AllowNull { .. }));
            }
            let (schema, errors) = (schema.clone(), i == 1);
            Ok(StreamLoad {
                schema,
                mode,
                key,
                changes: false,
                alter,
                dedup_cursor: None,
                errors,
                chunks: false,
            })
        };
        let key = |mode, key: Vec<String>| if mode == WriteMode::Merge { key } else { vec![] };
        let schema = errors_schema();
        let streams = vec![
            load(0, &self.table.schema, self.mode, key(self.mode, self.table.key.clone()))?,
            load(1, &schema, self.errors_mode, key(self.errors_mode, vec![errors::ID.into()]))?,
        ];
        sink.call(Request::Prepare { streams })?;
        let bad: Vec<Row> = self.bad.iter().map(|id| bad_row(&schema, id, run_id)).collect();
        let mut streams = vec![];
        for (stream, schema, rows) in [(0, &self.table.schema, self.rows), (1, &schema, &bad[..])] {
            let lane = LaneSpec::new(lanes, &format!("{run_id}-{stream}"))?;
            sink.call(Request::BindLane { lane: lane.clone() })?;
            let slot = Slot { stream, partition: 0, chunk: 0 };
            let waiting = sink.send(Request::WriteLane { lane: lane.clone(), slot })?;
            let fed = Feed::connect(&lane, schema).and_then(|mut feed| {
                feed.send(rows)?;
                feed.finish()
            });
            match waiting.wait()? {
                Response::Written(w) if w.rows == rows.len() as u64 => {}
                other => return unexpected(other),
            }
            streams.push(StreamCommit { staged_rows: fed?, state: json!({}) });
        }
        Ok(CommitSpec { chunk: 0, last: true, streams })
    }

    pub fn load(&self, sink: &Client, lanes: &Path, run_id: &str) -> Result<()> {
        let commit = self.stage(sink, lanes, run_id)?;
        sink.call(Request::Commit(commit)).map(drop)
    }
}

fn bad_row(schema: &Schema, id: &str, run_id: &str) -> Row {
    let cell = |f: &Field| match (f.name.as_str(), &f.ty) {
        (errors::ID, _) => Cell::text(id),
        ("run_id", _) => Cell::text(run_id),
        ("raw", _) => Cell::text(format!("{{\"id\":\"{id}\"}}")),
        (_, ColumnType::Int64 | ColumnType::Timestamp { .. }) => Cell::Int(1),
        _ => Cell::text("x"),
    };
    schema.fields.iter().map(cell).collect()
}

/// A database as another client sees it.
pub struct Outside<'a> {
    pub sink: &'a dyn Fn() -> Client,
    /// Runs a statement and says whether it worked.
    pub run: &'a dyn Fn(&str) -> bool,
    /// The only value of a query, a whole number.
    pub number: &'a dyn Fn(&str) -> i64,
    pub lanes: &'a Path,
}

const MODES: [WriteMode; 3] = [WriteMode::Append, WriteMode::Merge, WriteMode::Replace];

fn two_rows(from: i64) -> Vec<Row> {
    (from..from + 2).map(|i| vec![Cell::Int(i), Cell::text("new")]).collect()
}

impl Outside<'_> {
    fn count(&self, table: &str) -> i64 {
        (self.number)(&format!("SELECT count(*) FROM {table}"))
    }

    /// Bad rows and data are saved together or not at all, however each of them is written, and
    /// whether the target is new, empty or in use.
    pub fn check_errors_commit_with_the_data(&self) {
        for (n, before) in [None, Some(0), Some(1)].into_iter().enumerate() {
            for (m, mode) in MODES.into_iter().enumerate() {
                for (e, errors_mode) in MODES.into_iter().enumerate() {
                    let (name, errors) = (format!("t{n}{m}{e}"), format!("e{n}{m}{e}"));
                    let what = format!("{before:?} {mode:?} {errors_mode:?}");
                    if let Some(rows) = before {
                        let sql = format!("CREATE TABLE {name} (id BIGINT PRIMARY KEY, v TEXT)");
                        assert!((self.run)(&sql), "{what}");
                        let sql = format!("INSERT INTO {name} VALUES (100, 'old')");
                        assert!(rows == 0 || (self.run)(&sql), "{what}");
                    }
                    let columns = [("id", ColumnType::Int64), ("v", ColumnType::Text)];
                    let table = TableDef::new(&name, &columns, &["id"]);
                    let load = |run: &str, from, bad: &[&str], commit: bool| {
                        let rows = two_rows(from);
                        let both = Both {
                            table: &table,
                            mode,
                            rows: &rows,
                            errors: &errors,
                            errors_mode,
                            bad,
                        };
                        let (sink, run) = ((self.sink)(), format!("{name}-{run}"));
                        let done = match commit {
                            true => both.load(&sink, self.lanes, &run),
                            false => both.stage(&sink, self.lanes, &run).map(drop),
                        };
                        done.unwrap_or_else(|e| panic!("{what} {run}: {e}"));
                    };
                    // Dies before its commit, which nothing below may show a trace of.
                    load("lost", 50, &["lost"], false);
                    load("1", 1, &["a", "b"], true);
                    load("lost2", 60, &["lost"], false);
                    load("2", 3, &["b", "c"], true);
                    let old = before.unwrap_or(0);
                    let rows = if mode == WriteMode::Replace { 2 } else { 4 + old };
                    assert_eq!(self.count(&name), rows, "{what}: rows");
                    let bad = match errors_mode {
                        WriteMode::Append => 4,
                        WriteMode::Merge => 3,
                        WriteMode::Replace => 2,
                    };
                    assert_eq!(self.count(&errors), bad, "{what}: bad rows");
                    assert_eq!(self.count(&format!("{errors} WHERE id = 'lost'")), 0, "{what}");
                }
            }
        }
    }

    /// What the user demands of a column stays, and a column no load knows gets its default.
    pub fn check_constraints_stay(&self) {
        for (n, filled) in [false, true].into_iter().enumerate() {
            for (m, mode) in [WriteMode::Append, WriteMode::Merge].into_iter().enumerate() {
                let (name, errors) = (format!("c{n}{m}"), format!("ce{n}{m}"));
                let what = format!("filled: {filled}, {mode:?}");
                // Both with as many columns as the source and with one more.
                for more in [false, true] {
                    let name = format!("{name}{}", if more { "x" } else { "" });
                    let extra = if more { ", w TEXT NOT NULL DEFAULT 'd'" } else { "" };
                    let sql = format!(
                        "CREATE TABLE {name} (id BIGINT PRIMARY KEY, v TEXT NOT NULL{extra})"
                    );
                    assert!((self.run)(&sql), "{what}");
                    let old = format!("INSERT INTO {name} (id, v) VALUES (100, 'old')");
                    assert!(!filled || (self.run)(&old), "{what}");
                    let columns = [("id", ColumnType::Int64), ("v", ColumnType::Text)];
                    let table = TableDef::new(&name, &columns, &["id"]);
                    let load = |run: &str, rows: &[Row]| {
                        let (table, errors) = (&table, &errors);
                        let both =
                            Both { table, mode, rows, errors, errors_mode: mode, bad: &[run] };
                        both.load(&(self.sink)(), self.lanes, &format!("{name}-{run}"))
                    };
                    load("good", &two_rows(1)).unwrap_or_else(|e| panic!("{what}: {e}"));
                    // Sources keep such rows away. One that gets here must not change the table.
                    load("null", &[vec![Cell::Int(9), Cell::Null]]).expect_err(&what);
                    let rows = 2 + i64::from(filled);
                    assert_eq!(self.count(&name), rows, "{what}");
                    let null = format!("INSERT INTO {name} (id, v) VALUES (8, NULL)");
                    assert!(!(self.run)(&null), "{what}: the constraint is gone");
                    if more {
                        assert_eq!(self.count(&format!("{name} WHERE w = 'd'")), rows, "{what}");
                    }
                }
            }
        }
    }
}
