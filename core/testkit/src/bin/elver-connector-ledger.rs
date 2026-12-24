//! A miniature database in one directory, for testing everything the simple fake cannot do.
//!
//! Source: `log.json`, a change log over several tables, trimmed once changes are acknowledged,
//! like a replication slot. Sink: `db.json`, many tables and their receipts, replaced atomically.

use elver_sdk::arrow::array::{Array, ArrayRef, AsArray, BooleanArray, Int64Array, StringArray};
use elver_sdk::arrow::datatypes::{Int64Type, SchemaRef};
use elver_sdk::arrow::record_batch::RecordBatch;
use elver_sdk::protocol::{self, *};
use elver_sdk::{serve, Cancel, Connector, LaneWriter, Snapshot, Source, StageWriter, Target};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap};
use std::fs::File;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::{Arc, Mutex};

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
            Setting::required("dir", SettingKind::Text, "Directory of the database"),
            Setting::optional("password", SettingKind::Text, "Only checked, never used").secret(),
            Setting::optional("fault", SettingKind::Text, "Where to fail"),
        ];
        Capabilities {
            source_settings: common.clone(),
            sink_settings: common,
            ..Capabilities::default()
        }
        .limit(Feature::ReadTable, "it only keeps a log of changes")
        .limit(Feature::Cursor, "the log has no column that only grows")
    }
    fn source(&self, config: Value) -> Result<Box<dyn Source>> {
        Ok(Box::new(parse::<Config>(config)?))
    }
    fn sink(&self, config: Value) -> Result<Box<dyn elver_sdk::Sink>> {
        Ok(Box::new(parse::<Config>(config)?))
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
}

#[derive(Clone, Default, Serialize, Deserialize)]
struct Log {
    /// Offset of the first event still kept.
    first: u64,
    events: Vec<Event>,
}

#[derive(Clone, Serialize, Deserialize)]
struct Event {
    stream: String,
    id: i64,
    /// `None` deletes the row.
    value: Option<String>,
    #[serde(default)]
    corrupt: bool,
}

struct View {
    streams: Vec<StreamId>,
    /// (offset, event)
    events: Vec<(u64, Event)>,
    end: ReadEnd,
}

fn schema() -> protocol::Schema {
    let id = Field::new("id", ColumnType::Int64, false);
    protocol::Schema { fields: vec![id, Field::new("value", ColumnType::Text, true)] }
}

impl Source for Config {
    fn check(&self, _: &Cancel) -> Result<()> {
        match &self.password {
            Some(p) if p != "right" => Err(Error::config(format!("login failed with {p}"))),
            _ => Ok(()),
        }
    }
    fn discover(&self, _: &Cancel) -> Result<Vec<StreamInfo>> {
        let log: Log = load(&self.dir.join("log.json"))?;
        let mut names: Vec<_> = log.events.into_iter().map(|e| e.stream).collect();
        names.sort();
        names.dedup();
        let info = |name| StreamInfo {
            id: StreamId { namespace: None, name },
            schema: schema(),
            primary_key: vec!["id".into()],
            est_rows: None,
            est_bytes: None,
        };
        Ok(names.into_iter().map(info).collect())
    }
    fn open(&self, spec: &OpenSpec, _: &Cancel) -> Result<Box<dyn Snapshot>> {
        let log: Log = load(&self.dir.join("log.json"))?;
        let (first, last) = (log.first, log.first + log.events.len() as u64);
        let ReadMode::Resume { position, max_rows } = &spec.mode else {
            unreachable!("declared as a limit");
        };
        let from = match position {
            Some(p) => parse(p.clone())?,
            None => 0,
        };
        if from < first {
            let why = format!("the log now starts at {first}, after position {from}");
            return Err(Error::new(ErrorClass::PositionLost, why));
        }
        let to = max_rows.map_or(last, |n| last.min(from + n));
        let events = (first..).zip(log.events).filter(|(o, _)| (from..to).contains(o)).collect();
        let streams = spec.streams.iter().map(|s| s.stream.clone()).collect();
        let end = ReadEnd { position: Some(json!(to)), more: to < last };
        Ok(Box::new(View { streams, events, end }))
    }
    fn acknowledge(&self, position: &Value, _: &Cancel) -> Result<()> {
        let path = self.dir.join("log.json");
        let (mut log, upto): (Log, u64) = (load(&path)?, parse(position.clone())?);
        let done = upto.saturating_sub(log.first).min(log.events.len() as u64);
        log.events.drain(..done as usize);
        log.first += done;
        store(&path, &log)
    }
}

impl Snapshot for View {
    /// Deals events out in turn, so changes to one row end up in different lanes on purpose.
    fn plan(&self, _: usize, spec: &ReadSpec) -> Result<StreamPlan> {
        let n = spec.target_partitions.max(1);
        let partitions = (0..n).map(|index| Partition { index, descriptor: json!(n) }).collect();
        Ok(StreamPlan { schema: schema(), changes: true, key: vec!["id".into()], partitions })
    }
    fn read(
        &self,
        stream: usize,
        partition: &Partition,
        schema: SchemaRef,
        out: &mut LaneWriter,
        _: &Cancel,
    ) -> Result<()> {
        let n: u64 = parse(partition.descriptor.clone())?;
        let name = &self.streams[stream].name;
        let mine = |o: &u64, e: &Event| o % n == u64::from(partition.index) && e.stream == *name;
        let mut rows = vec![];
        for (offset, event) in self.events.iter().filter(|(o, e)| mine(o, e)) {
            if event.corrupt {
                out.reject(format!("event {offset}: value is not text"))?;
            } else {
                rows.push((*offset as i64, event));
            }
        }
        let columns: Vec<ArrayRef> = vec![
            Arc::new(rows.iter().map(|r| Some(r.1.id)).collect::<Int64Array>()),
            Arc::new(rows.iter().map(|r| r.1.value.clone()).collect::<StringArray>()),
            Arc::new(rows.iter().map(|r| Some(r.1.value.is_none())).collect::<BooleanArray>()),
            Arc::new(rows.iter().map(|r| Some(r.0)).collect::<Int64Array>()),
        ];
        out.send(&RecordBatch::try_new(schema, columns).expect("valid"))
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
    rows: BTreeMap<i64, Option<String>>,
    /// Appended changes: (sequence, id, deleted).
    history: Vec<(i64, i64, bool)>,
    receipts: Vec<CommitReceipt>,
}

type Row = (i64, i64, bool, Option<String>); // sequence, id, deleted, value
type Staged = Arc<Mutex<HashMap<(u32, u32), Vec<Row>>>>; // by chunk and stream

struct Locked {
    config: Config,
    names: Vec<String>,
    run_id: String,
    loads: Mutex<Vec<StreamLoad>>,
    staged: Staged,
    _lock: File,
}

impl elver_sdk::Sink for Config {
    fn check(&self, cancel: &Cancel) -> Result<()> {
        Source::check(self, cancel)
    }
    fn lock(
        &self,
        _: &str,
        streams: &[StreamId],
        run_id: &str,
        _: &Cancel,
    ) -> Result<Box<dyn Target>> {
        let lock = File::create(self.dir.join("db.lock"))?;
        lock.try_lock()
            .map_err(|e| Error::new(ErrorClass::Transient, format!("database is locked: {e}")))?;
        Ok(Box::new(Locked {
            config: self.clone(),
            names: streams.iter().map(|s| s.name.clone()).collect(),
            run_id: run_id.into(),
            loads: Mutex::default(),
            staged: Staged::default(),
            _lock: lock,
        }))
    }
}

impl Locked {
    fn load(&self) -> Result<Db> {
        load(&self.config.dir.join("db.json"))
    }
    fn each<T>(&self, f: impl Fn(Table) -> T) -> Result<Vec<T>> {
        let mut db = self.load()?;
        Ok(self.names.iter().map(|n| f(db.tables.remove(n).unwrap_or_default())).collect())
    }
}

impl Target for Locked {
    fn status(&self) -> Result<Vec<TargetStatus>> {
        self.each(|mut t| TargetStatus { schema: t.schema, last_commit: t.receipts.pop() })
    }
    fn lookup(&self, run_id: &str, chunk: u32) -> Result<Vec<Option<CommitReceipt>>> {
        let wanted = |r: &CommitReceipt| r.run_id == run_id && r.chunk == chunk;
        self.each(|t| t.receipts.into_iter().find(wanted))
    }
    fn prepare(&self, streams: &[StreamLoad], _: &[SchemaRef]) -> Result<()> {
        *self.loads.lock().unwrap() = streams.to_vec();
        Ok(())
    }
    fn writer(&self, slot: Slot, _: &Cancel) -> Result<Box<dyn StageWriter>> {
        Ok(Box::new(Writer { slot, staged: self.staged.clone(), rows: vec![] }))
    }
    fn commit(&self, spec: &CommitSpec) -> Result<Vec<CommitReceipt>> {
        let (mut db, receipts) = (self.load()?, spec.receipts(&self.run_id));
        let (mut staged, loads) = (self.staged.lock().unwrap(), self.loads.lock().unwrap());
        for (i, name) in self.names.iter().enumerate() {
            let mut rows = staged.remove(&(spec.chunk, i as u32)).unwrap_or_default();
            if rows.len() as u64 != spec.streams[i].staged_rows {
                return Err(Error::fatal("staging lost rows"));
            }
            let table = db.tables.entry(name.clone()).or_default();
            table.schema = Some(loads[i].schema.clone());
            rows.sort();
            for (sequence, id, deleted, value) in rows {
                match (loads[i].mode, deleted) {
                    (WriteMode::Append, _) => table.history.push((sequence, id, deleted)),
                    (_, true) => drop(table.rows.remove(&id)),
                    (_, false) => drop(table.rows.insert(id, value)),
                }
            }
            if i == 0 || !self.config.faulty("partial_receipts") {
                table.receipts.push(receipts[i].clone());
            }
        }
        store(&self.config.dir.join("db.json"), &db)?;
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
    staged: Staged,
    rows: Vec<Row>,
}

impl StageWriter for Writer {
    fn write(&mut self, b: RecordBatch) -> Result<()> {
        let ids = b.column(0).as_primitive::<Int64Type>();
        let values = b.column(1).as_string::<i32>();
        let (deleted, seq) = (b.column(2).as_boolean(), b.column(3).as_primitive::<Int64Type>());
        self.rows.extend((0..b.num_rows()).map(|i| {
            let value = values.is_valid(i).then(|| values.value(i).to_string());
            (seq.value(i), ids.value(i), deleted.value(i), value)
        }));
        Ok(())
    }
    fn finish(self: Box<Self>) -> Result<u64> {
        let n = self.rows.len() as u64;
        let key = (self.slot.chunk, self.slot.stream);
        self.staged.lock().unwrap().entry(key).or_default().extend(self.rows);
        Ok(n)
    }
}

fn main() -> ExitCode {
    serve(Ledger)
}
