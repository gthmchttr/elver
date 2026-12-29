//! A miniature database in one directory, supporting every feature. The reference connector, and,
//! with its `fault` setting, the broken ones the conformance suite must catch.
//!
//! Source: `log.json`, tables as of some offset plus a change log, trimmed once changes are
//! acknowledged, like a replication slot. Sink: `db.json`, tables and their receipts, replaced
//! atomically.

use elver_sdk::arrow::datatypes::SchemaRef;
use elver_sdk::arrow::record_batch::RecordBatch;
use elver_sdk::protocol::{self, *};
use elver_sdk::Target;
use elver_sdk::{convert, serve, Cancel, Connector, LaneWriter, Raw, Reject};
use elver_sdk::{Snapshot, Source, StageWriter};
use elver_testkit::data::{from_batch, to_batch, Cell, Row};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap};
use std::fs::File;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::{Arc, Mutex};
use std::time::Duration;

const UNFIT: &str = "a value does not fit its column";

fn content(row: &Row) -> Raw<'static> {
    let bytes = serde_json::to_vec(row).expect("cells are JSON");
    Raw { format: "json", bytes: bytes.into(), header: None }
}

fn parse<T: DeserializeOwned>(v: Value) -> Result<T> {
    serde_json::from_value(v).map_err(|e| Error::config(e.to_string()))
}
fn load<T: DeserializeOwned + Default>(path: &PathBuf) -> Result<T> {
    match std::fs::read(path) {
        Ok(b) => serde_json::from_slice(&b).map_err(|e| Error::fatal(e.to_string())),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(T::default()),
        Err(e) => Err(e.into()),
    }
}
fn store(path: &PathBuf, v: &impl Serialize) -> Result<()> {
    let tmp = path.with_extension("tmp");
    std::fs::write(&tmp, serde_json::to_vec(v).expect("serializable"))?;
    File::open(&tmp)?.sync_all()?;
    Ok(std::fs::rename(&tmp, path)?)
}

/// Keeps no receipts, and says so unless that is its fault.
fn forgets() -> bool {
    std::env::var_os("LEDGER_FORGETS").is_some()
}

struct Ledger;

impl Connector for Ledger {
    fn name(&self) -> &str {
        "ledger"
    }
    fn version(&self) -> &str {
        env!("CARGO_PKG_VERSION")
    }
    fn capabilities(&self) -> Capabilities {
        let common = vec![
            Setting::required("dir", SettingKind::Text, "Directory of the database").shared(),
            Setting::optional("password", SettingKind::Text, "Only checked, never used")
                .secret()
                .shared(),
            Setting::optional("fault", SettingKind::Text, "How to misbehave").shared(),
        ];
        let caps = Capabilities {
            source_settings: common.clone(),
            sink_settings: common,
            ..Capabilities::default()
        };
        if !forgets() {
            return caps;
        }
        let why = "there are no receipts";
        caps.limit(Feature::Chunks, why).limit(Feature::CommitTogether, why)
    }
    fn source(&self, config: &elver_sdk::Config) -> Result<Box<dyn Source>> {
        Ok(Box::new(parse::<Config>(config.all()?.clone())?))
    }
    fn sink(&self, config: &elver_sdk::Config) -> Result<Box<dyn elver_sdk::Sink>> {
        Ok(Box::new(parse::<Config>(config.all()?.clone())?))
    }
}

#[derive(Clone, Deserialize)]
struct Config {
    dir: PathBuf,
    password: Option<String>,
    fault: Option<String>,
}

impl Config {
    fn faulty(&self, name: &str) -> bool {
        self.fault.as_deref() == Some(name)
    }
    fn login(&self) -> Result<()> {
        if self.faulty("chatty") {
            println!("connecting");
        }
        if self.faulty("orphan") {
            // Longer than any check takes on a busy machine.
            std::process::Command::new("sleep").arg("30").spawn()?;
        }
        match &self.password {
            Some(p) => {
                if self.faulty("leak_secret") {
                    eprintln!("logging in with {p}");
                }
                match p.as_str() {
                    "right" => Ok(()),
                    _ => Err(Error::config(format!("login failed with {p}"))),
                }
            }
            None => Ok(()),
        }
    }
}

#[derive(Clone, Serialize, Deserialize)]
struct Def {
    schema: protocol::Schema,
    key: Vec<String>,
}

impl Def {
    fn at(&self, name: &str) -> Result<usize> {
        let at = self.schema.fields.iter().position(|f| f.name == name);
        at.ok_or_else(|| Error::new(ErrorClass::Schema, format!("no column {name:?}")))
    }
    fn key_of(&self, row: &Row) -> Row {
        self.key.iter().filter_map(|k| self.at(k).ok()).map(|i| row[i].clone()).collect()
    }
}

#[derive(Clone, Default, Serialize, Deserialize)]
struct Log {
    /// Offset of the first event still kept; everything before it is folded into `base`.
    first: u64,
    tables: HashMap<String, Def>,
    base: HashMap<String, Vec<Stored>>,
    events: Vec<Event>,
}

#[derive(Clone, Serialize, Deserialize)]
struct Stored {
    row: Row,
    #[serde(default)]
    corrupt: bool,
}

#[derive(Clone, Serialize, Deserialize)]
struct Event {
    stream: String,
    /// Complete, except that a delete only needs its key.
    row: Row,
    #[serde(default)]
    deleted: bool,
    #[serde(default)]
    corrupt: bool,
}

/// What a table holds after `events`.
fn replay<'a>(def: &Def, base: &[Stored], events: impl Iterator<Item = &'a Event>) -> Vec<Stored> {
    let mut rows = base.to_vec();
    for event in events {
        if !def.key.is_empty() {
            let key = def.key_of(&event.row);
            rows.retain(|s| def.key_of(&s.row) != key);
        }
        if !event.deleted {
            rows.push(Stored { row: event.row.clone(), corrupt: event.corrupt });
        }
    }
    rows
}

struct View {
    config: Config,
    streams: Vec<(String, Def)>,
    /// Table reads: the current rows of each stream.
    tables: Vec<Vec<Stored>>,
    /// Resumed reads: (sequence, event), per stream.
    changes: Option<Vec<Vec<(i64, Event)>>>,
    /// Whether they began with the tables as they were.
    is_copy: bool,
    bounds: Vec<Option<CursorBounds>>,
    end: ReadEnd,
}

#[derive(Serialize, Deserialize)]
struct Part {
    of: u32,
    columns: Vec<usize>,
    window: Option<Window>,
}

/// The cell a cursor bound stands for, in a column of this type.
fn bound_cell(value: &CursorValue, ty: &ColumnType) -> Result<Cell> {
    Ok(match (value, ty) {
        (CursorValue::Int(v), _) => Cell::Int(*v),
        (CursorValue::Date(v), _) => Cell::Int((*v).into()),
        (CursorValue::TimestampMicros { micros, .. }, _) => Cell::Int(*micros),
        (CursorValue::Text(v), _) => Cell::text(v.clone()),
        (CursorValue::Decimal(v), ColumnType::Decimal { scale, .. }) => {
            let (whole, part) = v.split_once('.').unwrap_or((v, ""));
            let digits = format!("{whole}{part:0<width$}", width = *scale as usize);
            Cell::decimal(digits.parse().map_err(|_| Error::config("bad decimal bound"))?)
        }
        (CursorValue::Decimal(v), _) => Cell::text(v.clone()),
    })
}

fn cursor_value(cell: &Cell, ty: &ColumnType) -> Option<CursorValue> {
    Some(match (cell, ty) {
        (Cell::Int(v), ColumnType::Date) => CursorValue::Date(*v as i32),
        (Cell::Int(v), ColumnType::Timestamp { utc }) => {
            CursorValue::TimestampMicros { micros: *v, utc: *utc }
        }
        (Cell::Int(v), _) => CursorValue::Int(*v),
        (Cell::Decimal(v), ColumnType::Decimal { scale, .. }) => {
            let (sign, digits) = v.strip_prefix('-').map_or(("", v.as_str()), |d| ("-", d));
            let digits = format!("{digits:0>width$}", width = *scale as usize + 1);
            let (whole, part) = digits.split_at(digits.len() - *scale as usize);
            let dot = if part.is_empty() { "" } else { "." };
            CursorValue::Decimal(format!("{sign}{whole}{dot}{part}"))
        }
        (Cell::Text(v), _) => CursorValue::Text(v.clone()),
        _ => return None,
    })
}

impl Source for Config {
    fn check(&self, _: &Cancel) -> Result<()> {
        self.login()
    }
    fn discover(&self, _: &Cancel) -> Result<Vec<StreamInfo>> {
        self.login()?;
        let log: Log = load(&self.dir.join("log.json"))?;
        let info = |(name, def): (String, Def)| StreamInfo {
            id: StreamId { namespace: None, name },
            schema: def.schema,
            primary_key: def.key,
            est_rows: None,
            est_bytes: None,
            filter: None,
            resume: Default::default(),
            loses: None,
        };
        Ok(log.tables.into_iter().map(info).collect())
    }
    fn open(&self, spec: &OpenSpec, _: &Cancel) -> Result<Box<dyn Snapshot>> {
        let log: Log = load(&self.dir.join("log.json"))?;
        let def = |s: &StreamOpen| {
            let name = s.stream.name.clone();
            let def = log.tables.get(&name).cloned();
            def.map(|d| (name.clone(), d))
                .ok_or_else(|| Error::config(format!("no table named {name:?}")))
        };
        let streams = spec.streams.iter().map(def).collect::<Result<Vec<_>>>()?;
        let base = |name: &str| log.base.get(name).map_or(&[][..], Vec::as_slice);
        let mut view = View {
            config: self.clone(),
            tables: vec![],
            changes: None,
            is_copy: false,
            bounds: vec![None; streams.len()],
            end: ReadEnd::default(),
            streams,
        };
        match &spec.mode {
            ReadMode::Table => {
                for (i, ((name, def), open)) in view.streams.iter().zip(&spec.streams).enumerate() {
                    let mine = log.events.iter().filter(|e| e.stream == *name);
                    let rows = replay(def, base(name), mine);
                    if let Some(cursor) = &open.cursor {
                        let at = def.at(cursor)?;
                        let ty = &def.schema.fields[at].ty;
                        let values = rows.iter().map(|s| &s.row[at]);
                        let max = values.clone().filter(|c| **c != Cell::Null);
                        view.bounds[i] = Some(CursorBounds {
                            max: max.max_by(|a, b| a.order(b)).and_then(|c| cursor_value(c, ty)),
                            unique: def.key == [cursor.clone()],
                            has_nulls: values.into_iter().any(|c| *c == Cell::Null),
                        });
                    }
                    view.tables.push(rows);
                }
            }
            ReadMode::Resume { position, max_rows } => {
                let from: Option<u64> = position.clone().map(parse).transpose()?;
                let last = log.first + log.events.len() as u64;
                let lost = from.filter(|f| *f < log.first && !self.faulty("skip_lost"));
                if let Some(from) = lost {
                    let why = format!("the log now starts at {}, after position {from}", log.first);
                    return Err(Error::new(ErrorClass::PositionLost, why));
                }
                let start = from.unwrap_or(log.first);
                let to = max_rows.map_or(last, |n| last.min(start + n));
                let changes = view.streams.iter().map(|(name, _)| {
                    // Without a position the tables as they were come first.
                    let old = base(name).iter().filter(|_| from.is_none()).map(|s| {
                        let (row, corrupt) = (s.row.clone(), s.corrupt);
                        (
                            log.first as i64,
                            Event { stream: name.clone(), row, deleted: false, corrupt },
                        )
                    });
                    let new = (log.first..).zip(&log.events);
                    let new = new.filter(|(o, e)| (start..to).contains(o) && e.stream == *name);
                    old.chain(new.map(|(o, e)| (o as i64 + 1, e.clone()))).collect()
                });
                view.changes = Some(changes.collect());
                view.is_copy = from.is_none();
                view.end = ReadEnd { position: Some(json!(to)), more: to < last };
            }
        }
        Ok(Box::new(view))
    }
    fn acknowledge(&self, position: &Value, _: &Cancel) -> Result<()> {
        let path = self.dir.join("log.json");
        let (mut log, upto): (Log, u64) = (load(&path)?, parse(position.clone())?);
        let done = upto.saturating_sub(log.first).min(log.events.len() as u64);
        let events: Vec<_> = log.events.drain(..done as usize).collect();
        for (name, def) in &log.tables {
            let mine = events.iter().filter(|e| e.stream == *name);
            let base = log.base.entry(name.clone()).or_default();
            *base = replay(def, base, mine);
        }
        log.first += done;
        store(&path, &log)
    }
}

impl Snapshot for View {
    fn bounds(&self, stream: usize) -> Option<CursorBounds> {
        self.bounds[stream].clone()
    }
    /// Deals rows out in turn, so changes to one row end up in different lanes on purpose.
    fn plan(&self, stream: usize, spec: &ReadSpec) -> Result<StreamPlan> {
        let def = &self.streams[stream].1;
        let columns = match &spec.columns {
            Some(names) => names.iter().map(|n| def.at(n)).collect::<Result<Vec<_>>>()?,
            None => (0..def.schema.fields.len()).collect(),
        };
        let fields = columns.iter().map(|&i| def.schema.fields[i].clone()).collect();
        let of = spec.target_partitions.max(1);
        let part = json!(Part { of, columns, window: spec.window.clone() });
        let partitions =
            (0..of).map(|index| Partition { index, descriptor: part.clone() }).collect();
        Ok(StreamPlan {
            schema: protocol::Schema { fields },
            changes: self.changes.is_some() && !(self.is_copy && self.config.faulty("plain_copy")),
            key: def.key.clone(),
            partitions,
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
        let part: Part = parse(partition.descriptor.clone())?;
        let (name, def) = &self.streams[stream];
        if self.config.faulty("ignore_cancel") {
            std::thread::sleep(Duration::from_secs(3));
        }
        // Looking at the table again, instead of at the view fixed by `open`.
        let live: Option<Vec<Stored>> = if self.config.faulty("live_view") {
            let log: Log = load(&self.config.dir.join("log.json"))?;
            let base = log.base.get(name).map_or(&[][..], Vec::as_slice);
            Some(replay(def, base, log.events.iter().filter(|e| e.stream == *name)))
        } else {
            None
        };
        let mut indexes = vec![partition.index];
        if self.config.faulty("duplicate_partition") && partition.index == 1 {
            indexes.push(0);
        }
        let mine = |i: usize| indexes.contains(&(i as u32 % part.of));
        let project = |row: &Row| part.columns.iter().map(|&c| row[c].clone()).collect::<Row>();
        let mut rows = vec![];
        if let Some(changes) = &self.changes {
            for (i, (sequence, event)) in changes[stream].iter().enumerate() {
                if !mine(i) {
                    continue;
                }
                if event.corrupt {
                    let reject = Reject::new(UNFIT).at("change", *sequence as u64);
                    out.reject(reject.raw(content(&project(&event.row))))?;
                    continue;
                }
                let mut row = project(&event.row);
                if !(self.is_copy && self.config.faulty("plain_copy")) {
                    row.extend([Cell::Bool(event.deleted), Cell::Int(*sequence)]);
                }
                rows.push(row);
            }
        } else {
            let window = match &part.window {
                Some(w) => {
                    let at = def.at(&w.cursor)?;
                    let ty = &def.schema.fields[at].ty;
                    let cell = |b: &Option<Bound>| {
                        let edge =
                            |b: &Bound| Ok::<_, Error>((bound_cell(&b.value, ty)?, b.inclusive));
                        b.as_ref().map(edge).transpose()
                    };
                    Some((at, cell(&w.lower)?, cell(&w.upper)?, w.include_nulls))
                }
                None => None,
            };
            let current = live.as_ref().unwrap_or(&self.tables[stream]);
            for (i, stored) in current.iter().enumerate() {
                let inside = window.as_ref().is_none_or(|(at, lower, upper, nulls)| {
                    let c = &stored.row[*at];
                    if *c == Cell::Null {
                        return *nulls;
                    }
                    lower.as_ref().is_none_or(|(v, eq)| c.order(v).is_gt() || (*eq && c == v))
                        && upper
                            .as_ref()
                            .is_none_or(|(v, eq)| c.order(v).is_lt() || (*eq && c == v))
                });
                if !mine(i) || !inside {
                    continue;
                }
                if stored.corrupt {
                    let reject = Reject::new(UNFIT).at("row", i as u64);
                    out.reject(reject.raw(content(&project(&stored.row))))?;
                    continue;
                }
                rows.push(project(&stored.row));
            }
        }
        if self.config.faulty("source_loses_row") && partition.index == 0 {
            rows.pop();
        }
        let lane = convert::from_arrow(&schema)?;
        for batch in rows.chunks(1000) {
            cancel.check()?;
            out.send(&to_batch(&lane, batch)?)?;
        }
        Ok(())
    }
    fn finish(&self) -> Result<ReadEnd> {
        Ok(self.end.clone())
    }
}

#[derive(Clone, Default, Serialize, Deserialize)]
struct Db {
    tables: HashMap<String, Table>,
}

#[derive(Clone, Default, Serialize, Deserialize)]
struct Table {
    schema: Option<protocol::Schema>,
    /// Rows of an appended history carry the deleted flag and sequence after the schema's columns.
    history: bool,
    rows: Vec<Row>,
    /// Chunks of an unfinished replace, by run.
    pending: Option<(String, Vec<Row>)>,
    /// With the pipeline that made the commit.
    receipts: Vec<(String, CommitReceipt)>,
}

/// Staged rows by chunk, stream and partition, so that order within a lane is kept.
type Staged = Arc<Mutex<BTreeMap<(u32, u32, u32), Vec<Row>>>>;

struct Locked {
    config: Config,
    names: Vec<String>,
    pipeline: String,
    run_id: String,
    loads: Mutex<Vec<StreamLoad>>,
    staged: Staged,
    _lock: File,
}

impl elver_sdk::Sink for Config {
    fn check(&self, _: &Cancel) -> Result<()> {
        self.login()
    }
    fn lock(
        &self,
        pipeline: &str,
        streams: &[StreamId],
        run_id: &str,
        _: &Cancel,
    ) -> Result<Box<dyn Target>> {
        self.login()?;
        let lock = File::create(self.dir.join("db.lock"))?;
        if !self.faulty("no_lock") {
            lock.try_lock().map_err(|e| {
                Error::new(ErrorClass::Transient, format!("database is locked: {e}"))
            })?;
        }
        Ok(Box::new(Locked {
            config: self.clone(),
            names: streams.iter().map(|s| s.name.clone()).collect(),
            pipeline: pipeline.into(),
            run_id: run_id.into(),
            loads: Mutex::default(),
            staged: Staged::default(),
            _lock: lock,
        }))
    }
}

/// A value of a narrower column, as the wider one holds it.
fn widen(cell: &Cell, from: &ColumnType, to: &ColumnType) -> Result<Cell> {
    let scale = |t: &ColumnType| match t {
        ColumnType::Decimal { scale, .. } => *scale as u32,
        _ => 0,
    };
    let number = |v: &str| v.parse::<i128>().map_err(|e| Error::fatal(e.to_string()));
    Ok(match (cell, to) {
        (Cell::Decimal(v), ColumnType::Decimal { .. }) => {
            Cell::decimal(number(v)? * 10i128.pow(scale(to) - scale(from)))
        }
        (Cell::Int(v), ColumnType::NumericText) => Cell::text(v.to_string()),
        (Cell::Decimal(v), ColumnType::NumericText) => {
            let value = CursorValue::Decimal(String::new());
            match cursor_value(&Cell::Decimal(v.clone()), from).unwrap_or(value) {
                CursorValue::Decimal(text) => Cell::Text(text),
                _ => return Err(Error::fatal("not a decimal")),
            }
        }
        _ => cell.clone(),
    })
}

impl Table {
    /// Applies the schema changes, rewriting the rows already there.
    fn alter(&mut self, load: &StreamLoad) -> Result<protocol::Schema> {
        let Some(old) = self.schema.clone() else {
            return Ok(load.schema.clone());
        };
        let mut new = old.clone();
        for change in &load.alter {
            match change {
                SchemaChange::AddColumn { field } => new.fields.push(field.clone()),
                SchemaChange::Widen { column, to } => {
                    new.fields.iter_mut().filter(|f| f.name == *column).for_each(|f| {
                        f.ty = to.clone();
                    });
                }
                SchemaChange::AllowNull { column } => {
                    new.fields.iter_mut().filter(|f| f.name == *column).for_each(|f| {
                        f.nullable = true;
                    });
                }
            }
        }
        let pending = self.pending.iter_mut().flat_map(|p| &mut p.1);
        for row in self.rows.iter_mut().chain(pending) {
            let extra = row.split_off(old.fields.len());
            for (i, field) in new.fields.iter().enumerate() {
                match old.fields.get(i) {
                    Some(was) => row[i] = widen(&row[i], &was.ty, &field.ty)?,
                    None => row.push(Cell::Null),
                }
            }
            row.extend(extra);
        }
        Ok(new)
    }
}

/// Staged rows, rearranged into the target's columns.
fn conform(rows: Vec<Row>, load: &StreamLoad, target: &protocol::Schema) -> Result<Vec<Row>> {
    let from = &load.schema.fields;
    let sources: Vec<_> =
        target.fields.iter().map(|f| from.iter().position(|s| s.name == f.name)).collect();
    rows.into_iter()
        .map(|row| {
            let mut out = Vec::with_capacity(row.len());
            for (field, source) in target.fields.iter().zip(&sources) {
                out.push(match source {
                    Some(i) => widen(&row[*i], &from[*i].ty, &field.ty)?,
                    None => Cell::Null,
                });
            }
            out.extend_from_slice(&row[from.len()..]);
            Ok(out)
        })
        .collect()
}

impl Locked {
    fn load(&self) -> Result<Db> {
        load(&self.config.dir.join("db.json"))
    }
    fn each<T>(&self, f: impl Fn(Table) -> T) -> Result<Vec<T>> {
        let mut db = self.load()?;
        Ok(self.names.iter().map(|n| f(db.tables.remove(n).unwrap_or_default())).collect())
    }
    fn ours(&self, receipt: &(String, CommitReceipt)) -> bool {
        receipt.0 == self.pipeline || self.config.faulty("any_pipeline")
    }
    fn stored(&self, mut receipt: CommitReceipt) -> CommitReceipt {
        if self.config.faulty("wrong_count") {
            receipt.rows += 1;
        }
        receipt
    }

    fn merge(&self, table: &mut Table, load: &StreamLoad, mut rows: Vec<Row>) -> Result<()> {
        let schema = table.schema.clone().unwrap_or_default();
        let def = Def { schema, key: load.key.clone() };
        let width = def.schema.fields.len();
        if load.changes {
            if !self.config.faulty("ignore_sequence") {
                rows.sort_by_key(|r| r[width + 1].clone());
            }
        } else if let Some(cursor) = &load.dedup_cursor {
            let at = def.at(cursor)?;
            rows.sort_by(|a, b| a[at].order(&b[at]));
        }
        // By key, the last row or delete wins.
        let mut latest = BTreeMap::new();
        for mut row in rows {
            let extra = row.split_off(width);
            let key = def.key_of(&row);
            if key.contains(&Cell::Null) {
                return Err(Error::new(ErrorClass::BadData, "cannot merge a row with a null key"));
            }
            let deleted = extra.first() == Some(&Cell::Bool(true));
            latest.insert(key, (!deleted).then_some(row));
        }
        // Columns the load does not have keep their values.
        let loaded = |name: &str| load.schema.fields.iter().any(|f| f.name == name);
        let names = def.schema.fields.iter().enumerate();
        let others: Vec<_> = names.filter(|(_, f)| !loaded(&f.name)).map(|(i, _)| i).collect();
        for old in table.rows.iter().filter(|_| !self.config.faulty("wipe_columns")) {
            if let Some(Some(new)) = latest.get_mut(&def.key_of(old)) {
                others.iter().for_each(|&i| new[i] = old[i].clone());
            }
        }
        table.rows.retain(|r| !latest.contains_key(&def.key_of(r)));
        table.rows.extend(latest.into_values().flatten());
        Ok(())
    }
}

impl Target for Locked {
    fn status(&self) -> Result<Vec<TargetStatus>> {
        self.each(|t| TargetStatus {
            schema: t.schema,
            last_commit: t.receipts.into_iter().rfind(|r| self.ours(r)).map(|r| self.stored(r.1)),
            at_most_once: forgets() && !self.config.faulty("forgets_silently"),
        })
    }
    fn lookup(&self, run_id: &str, chunk: u32) -> Result<Vec<Option<CommitReceipt>>> {
        let wanted = |r: &(String, CommitReceipt)| {
            self.ours(r) && r.1.run_id == run_id && r.1.chunk == chunk
        };
        self.each(|t| t.receipts.into_iter().find(wanted).map(|r| self.stored(r.1)))
    }
    fn prepare(&self, streams: &[StreamLoad], _: &[SchemaRef]) -> Result<()> {
        *self.loads.lock().unwrap() = streams.to_vec();
        Ok(())
    }
    fn writer(&self, slot: Slot, _: &Cancel) -> Result<Box<dyn StageWriter>> {
        let load = self.loads.lock().unwrap()[slot.stream as usize].clone();
        let schema = load.lane_schema()?;
        Ok(Box::new(Writer { slot, schema, staged: self.staged.clone(), rows: vec![] }))
    }
    fn commit(&self, spec: &CommitSpec) -> Result<Vec<CommitReceipt>> {
        let (mut db, receipts) = (self.load()?, spec.receipts(&self.run_id));
        let (mut staged, loads) = (self.staged.lock().unwrap(), self.loads.lock().unwrap());
        for (i, name) in self.names.iter().enumerate() {
            let key = (spec.chunk, i as u32);
            let lanes: Vec<_> = staged
                .range((key.0, key.1, 0)..=(key.0, key.1, u32::MAX))
                .map(|(k, _)| *k)
                .collect();
            let mut rows: Vec<Row> =
                lanes.iter().filter_map(|k| staged.remove(k)).flatten().collect();
            if rows.len() as u64 != spec.streams[i].staged_rows {
                return Err(Error::fatal("staging lost rows"));
            }
            if self.config.faulty("lose_row") {
                rows.pop();
            }
            let load = &loads[i];
            let table = db.tables.entry(name.clone()).or_default();
            let schema = table.alter(load)?;
            let rows = conform(rows, load, &schema)?;
            table.schema = Some(schema);
            match load.mode {
                WriteMode::Merge => self.merge(table, load, rows)?,
                WriteMode::Append => {
                    table.history |= load.changes;
                    table.rows.extend(rows);
                }
                WriteMode::Replace => {
                    let earlier = table.pending.take().filter(|p| p.0 == self.run_id);
                    let mut all =
                        earlier.map(|p| p.1).filter(|_| spec.chunk > 0).unwrap_or_default();
                    all.extend(rows);
                    if spec.last {
                        (table.rows, table.history) = (all, false);
                    } else {
                        table.pending = Some((self.run_id.clone(), all));
                    }
                }
            }
        }
        let path = self.config.dir.join("db.json");
        if self.config.faulty("non_atomic") {
            // Data first, receipts a moment later: the mistake this connector must be caught at.
            store(&path, &db)?;
            std::thread::sleep(Duration::from_millis(40));
        }
        for (i, name) in self.names.iter().enumerate() {
            if !forgets() && (i == 0 || !self.config.faulty("partial_receipts")) {
                db.tables
                    .entry(name.clone())
                    .or_default()
                    .receipts
                    .push((self.pipeline.clone(), receipts[i].clone()));
            }
        }
        store(&path, &db)?;
        if self.config.faulty("exit_after_commit") {
            std::process::abort();
        }
        Ok(receipts)
    }
    fn abort(&self) {
        self.staged.lock().unwrap().clear();
    }
}

struct Writer {
    slot: Slot,
    schema: protocol::Schema,
    staged: Staged,
    rows: Vec<Row>,
}

impl StageWriter for Writer {
    fn write(&mut self, batch: RecordBatch) -> Result<()> {
        self.rows.extend(from_batch(&self.schema, &batch));
        Ok(())
    }
    fn finish(self: Box<Self>) -> Result<u64> {
        let n = self.rows.len() as u64;
        let key = (self.slot.chunk, self.slot.stream, self.slot.partition);
        self.staged.lock().unwrap().insert(key, self.rows);
        Ok(n)
    }
}

fn main() -> ExitCode {
    serve(Ledger)
}
